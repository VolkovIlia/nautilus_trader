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
Serve bounded exchange observations through an operator-configured T-Bank client.
"""

import asyncio
import hashlib
import json
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Literal
from zoneinfo import ZoneInfo

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.catalog_write import MINUTE
from nautilus_mcp.catalog_write import _validate
from nautilus_mcp.history import DAY_NS
from nautilus_mcp.history import ISS_INTERVALS
from nautilus_mcp.history import PERIOD_NS
from nautilus_mcp.history import Candle
from nautilus_mcp.history import Depth
from nautilus_mcp.history import Interval
from nautilus_mcp.history import IssueWindow
from nautilus_mcp.history import Nanos
from nautilus_mcp.history import Observation
from nautilus_mcp.history import Quote
from nautilus_mcp.history import Trade
from nautilus_mcp.history import _levels
from nautilus_mcp.option_model import Mark
from nautilus_mcp.option_model import OptionModel
from nautilus_mcp.option_model import Scenarios
from nautilus_mcp.option_model import estimate
from nautilus_mcp.snapshots import READ
from nautilus_mcp.snapshots import Uid
from nautilus_mcp.snapshots import _resolve
from nautilus_trader.adapters.russian import MoexCandleHistory
from nautilus_trader.adapters.russian import MoexFuturesDescription
from nautilus_trader.adapters.russian import MoexFuturesHistory
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import MoexOptionDescription
from nautilus_trader.adapters.russian import MoexOptionHistory
from nautilus_trader.adapters.russian import MoexSecurity
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import BarType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import TradeTick


if TYPE_CHECKING:
    from nautilus_mcp.server import Catalog
    from nautilus_mcp.server import Reference


Selection = Annotated[list[Uid], Field(min_length=1, max_length=8)]
MaxAge = Annotated[int, Field(strict=True, ge=1, le=60)]
SECOND = 1_000_000_000
MAX_CANDLES = 240
MAX_SUMMARY_CANDLES = 31 * 24
MAX_HOURLY_SPAN = 366 * DAY_NS
ISS_WINDOW_CONCURRENCY = 6
ISS_BATCH_TIMEOUT_SECS = 30
MAX_HISTORY_NS = 10 * DAY_NS
# Allow one more 12-hour partition when the first boundary is off the UTC grid.
MAX_HISTORY_REQUESTS = MAX_HISTORY_NS // (DAY_NS // 2) + 1

ISS_CANDLE_ROUTES = {
    ("Shares", "TQBR"): ("stock", "shares", "TQBR"),
    ("Etfs", "TQBR"): ("stock", "shares", "TQBR"),
    ("Etfs", "TQTF"): ("stock", "shares", "TQTF"),
    ("Bonds", "TQOB"): ("stock", "bonds", "TQOB"),
    ("Bonds", "TQCB"): ("stock", "bonds", "TQCB"),
    ("Futures", "SPBFUT"): ("futures", "forts", "RFUD"),
    ("Options", "SPBOPT"): ("futures", "options", "ROPD"),
}

MOSCOW = ZoneInfo("Europe/Moscow")
FIRST_DERIVATIVE_YEAR = 2015
MAX_DERIVATIVE_DAYS = 31


ExchangeDate = Annotated[str, Field(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")]


class Settlement(BaseModel):
    """
    Preserve signed ISS amounts in their original units.
    """

    trade_date: str
    settle_price: str | None
    swap_rate_rub: str | None
    swap_rate_curr: str | None
    open_position: str | None


class FuturesHistory(BaseModel):
    """
    Describe the RFUD series separately from the current broker listing.
    """

    uid: str
    instrument_id: str
    source: Literal["moex_iss"] = "moex_iss"
    board: Literal["RFUD"] = "RFUD"
    secid: str
    received_ns: str
    source_sha256: str
    rows: list[Settlement]


class OptionSettlement(BaseModel):
    """
    Separate exchange marks from traded closes.
    """

    trade_date: str
    settle_price: str | None
    theoretical_price: str | None
    open_position: str | None
    traded_close: str | None
    volume: str
    num_trades: str


class OptionHistory(BaseModel):
    """
    Identify the exchange series and the verified broker contract.
    """

    uid: str
    instrument_id: str
    source: Literal["moex_iss"] = "moex_iss"
    board: Literal["ROPD"] = "ROPD"
    secid: str
    received_ns: str
    source_sha256: str
    rows: list[OptionSettlement]


def futures_rows(history: MoexFuturesHistory) -> list[Settlement]:
    """
    Preserve daily ISS observations in exchange units.
    """
    return [
        Settlement(
            trade_date=day,
            settle_price=price,
            swap_rate_rub=rub,
            swap_rate_curr=curr,
            open_position=None if interest is None else str(interest),
        )
        for day, price, rub, curr, interest in history.rows
    ]


def option_rows(history: MoexOptionHistory) -> list[OptionSettlement]:
    """
    Preserve daily ISS observations in exchange units.
    """
    return [
        OptionSettlement(
            trade_date=day,
            settle_price=price,
            theoretical_price=theoretical,
            open_position=None if interest is None else str(interest),
            traded_close=close,
            volume=str(volume),
            num_trades=str(count),
        )
        for day, price, theoretical, interest, close, volume, count in history.rows
    ]


class ShareSession(BaseModel):
    """
    Preserve the two ISS dates, traded prices and exact session totals.
    """

    trade_date: str
    session_date: str
    open: str | None
    high: str | None
    low: str | None
    close: str | None
    volume: str
    num_trades: str
    turnover: str


class ShareHistory(BaseModel):
    """
    Return TQBR observations without identifying a broker contract.
    """

    source: Literal["moex_iss"] = "moex_iss"
    broker_verified: Literal[False] = False
    board: Literal["TQBR"] = "TQBR"
    trading_session: Literal[3] = 3
    secid: str
    start: str
    end: str
    received_ns: str
    source_sha256: str
    rows: list[ShareSession]


def _clearing_kind(value: str) -> Literal["tc", "mc"]:
    if value == "tc":
        return "tc"

    if value == "mc":
        return "mc"
    raise ValueError("Invalid ISS clearing kind")


class IndicativeFixing(BaseModel):
    """
    Distinguish the published clearing code and time from receipt.
    """

    trade_date: str
    trade_time: str
    clearing: Literal["tc", "mc"]
    rate: str
    received_ns: str
    source_sha256: str


class IndicativeRates(BaseModel):
    """
    Return dated MOEX indicative rates against RUB.
    """

    source: Literal["moex_iss"] = "moex_iss"
    base: str
    quote: Literal["RUB"] = "RUB"
    rows: list[IndicativeFixing]


class ExchangeContract(BaseModel):
    """
    Preserve current exchange fields independently of broker requirements.
    """

    source: Literal["moex_iss"] = "moex_iss"
    broker_verified: Literal[False] = False
    board: Literal["RFUD", "ROPD"]
    secid: str
    received_ns: str
    source_sha256: str
    min_step: str
    step_price: str
    last_trade_date: str
    last_delivery_date: str
    im_time_moscow: str | None
    initial_margin: str | None
    imnp: str | None
    imp: str | None
    imbuy: str | None
    strike: str | None
    option_type: str | None
    underlying_asset: str | None


class ExchangeHistory(BaseModel):
    """
    Return exchange observations without attributing them to a broker contract.
    """

    source: Literal["moex_iss"] = "moex_iss"
    broker_verified: Literal[False] = False
    board: Literal["RFUD", "ROPD"]
    secid: str
    start: str
    end: str
    received_ns: str
    source_sha256: str
    rows: list[Settlement] | list[OptionSettlement]


class ExchangeListing(BaseModel):
    """
    Report the security card and optional daily series checked against that issue.
    """

    source: Literal["moex_iss"] = "moex_iss"
    broker_verified: Literal[False] = False
    board: Literal["RFUD", "ROPD"]
    secid: str
    received_ns: str
    source_sha256: str
    face_unit: str
    contract_lot: str
    listed_from: str
    first_trade_date: str
    last_trade_date: str
    last_delivery_date: str
    asset_code: str | None = None
    quotation: str | None = None
    underlying_asset: str | None = None
    option_type: str | None = None
    strike: str | None = None
    expiration_time_moscow: str | None = None
    listed_till: str | None = None
    is_traded: bool | None = None
    history: ExchangeHistory | None = None


async def _describe(
    client: MoexHistoryClient,
    board: Literal["RFUD", "ROPD"],
    secid: str,
) -> tuple[MoexOptionDescription | MoexFuturesDescription, ExchangeListing]:
    card = (
        await client.futures_description(secid)
        if board == "RFUD"
        else await client.option_description(secid)
    )
    suffix = "SPBFUT" if board == "RFUD" else "SPBOPT"
    if str(card.instrument_id) != f"{secid}-{suffix}.MOEX" or not (
        0 < card.ts_event == card.ts_init <= time.time_ns()
    ):
        raise ValueError("Changed ISS card")

    listing = ExchangeListing(
        board=board,
        secid=secid,
        received_ns=str(card.ts_init),
        source_sha256=card.source_sha256,
        face_unit=card.face_unit,
        contract_lot=card.contract_lot,
        listed_from=card.listed_from,
        first_trade_date=card.first_trade_date,
        last_trade_date=card.last_trade_date,
        last_delivery_date=card.last_delivery_date,
    )

    if isinstance(card, MoexOptionDescription):
        listing.underlying_asset = card.underlying_asset
        listing.option_type = card.option_type
        listing.strike = card.strike
        listing.expiration_time_moscow = card.expiration_time
        listing.listed_till = card.listed_till
        listing.is_traded = card.is_traded
    else:
        listing.asset_code = card.asset_code
        listing.quotation = card.quotation
    return card, listing


async def _listing(
    client: MoexHistoryClient,
    board: Literal["RFUD", "ROPD"],
    secid: str,
    start: str | None,
    end: str | None,
) -> ExchangeListing:
    card, listing = await _describe(client, board, secid)
    if isinstance(card, MoexOptionDescription):
        first, last = card.listed_from, card.listed_till
    else:
        first, last = card.first_trade_date, card.last_trade_date

    if start is None or end is None:
        return listing

    if not first <= start <= end <= last:
        raise ValueError("Outside listing coverage")

    if isinstance(card, MoexOptionDescription):
        page = await client.option_history(secid, start, end)
        page.observations_for(card, time.time_ns())
        rows = option_rows(page)
    else:
        page = await client.futures_history(secid, start, end)
        page.observations_for(card, time.time_ns())
        rows = futures_rows(page)

    listing.history = ExchangeHistory(
        board=board,
        secid=secid,
        start=start,
        end=end,
        received_ns=str(page.received_ns),
        source_sha256=page.source_sha256,
        rows=rows,
    )

    return listing


class ExchangeBars(BaseModel):
    """
    Report the exchange issue, candle archive digest and observations.
    """

    listing: ExchangeListing
    interval: Interval
    archive_sha256: str
    rows: list[Candle]


def _exchange_bars(
    history: MoexCandleHistory,
    listing: ExchangeListing,
    kind: BarType,
    window: tuple[int, int],
    interval: Interval,
) -> ExchangeBars:
    start, end = window
    period = PERIOD_NS[interval]
    records = history.replay()
    if len(records) > (end - start) // period:
        raise ValueError("Unexpected candle count")

    earliest = start + 1
    received = int(listing.received_ns)
    now = time.time_ns()

    for bar in records:
        if (
            bar.bar_type != kind
            or not earliest <= bar.ts_event <= end
            or not max(received, bar.ts_event) <= bar.ts_init <= now
        ):
            raise ValueError("Unexpected exchange candle")
        earliest, received = bar.ts_event + period, bar.ts_init

    digest, _ = history.to_archive()

    return ExchangeBars(
        listing=listing,
        interval=interval,
        archive_sha256=digest,
        rows=[Candle.from_bar(bar) for bar in records],
    )


def _candle_window(
    start_ns: str,
    end_ns: str,
    interval: Interval,
    max_span: int | None = None,
) -> tuple[int, int, int]:
    start, end = int(start_ns), int(end_ns)
    period = PERIOD_NS[interval]

    if (
        start <= 0
        or start % MINUTE
        or (end - start) % period
        or not 0
        < end - start
        <= (max_span if max_span is not None else min(MAX_HISTORY_NS, MAX_CANDLES * period))
        or end > time.time_ns()
    ):
        raise ValueError("Invalid completed candle window")

    return start, end, period


SummaryRequest = IssueWindow | Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")]


def _summary_span(interval: Interval) -> int:
    return MAX_HOURLY_SPAN if interval == "1-HOUR" else MAX_SUMMARY_CANDLES * PERIOD_NS[interval]


def _listing_window(
    card: MoexFuturesDescription | MoexOptionDescription,
    interval: Interval,
    cutoff: int,
) -> tuple[int, int]:
    if isinstance(card, MoexOptionDescription):
        first, last = card.listed_from, card.listed_till
    else:
        first, last = card.first_trade_date, card.last_trade_date
    left = datetime.fromisoformat(first).replace(tzinfo=MOSCOW)
    right = datetime.fromisoformat(last).replace(tzinfo=MOSCOW) + timedelta(days=1)
    period = PERIOD_NS[interval]
    end = min(int(right.timestamp()) * SECOND, cutoff - cutoff % period)
    start = max(int(left.timestamp()) * SECOND, end - _summary_span(interval))
    return start, end


class BarSummary(BaseModel):
    """
    Aggregate observed candles only, in exchange price and contract units.
    """

    secid: str
    status: Literal["ok", "empty", "outside_listing", "unavailable", "timeout"]
    window_start_ns: str | None = None
    window_end_ns: str | None = None
    bars: int | None = None
    first_ns: str | None = None
    last_ns: str | None = None
    open: str | None = None
    high: str | None = None
    low: str | None = None
    close: str | None = None
    volume: str | None = None
    archive_sha256: str | None = None


class IssueSummaries(BaseModel):
    """
    Return exactly one short result per window in request order.
    """

    board: Literal["RFUD", "ROPD"]
    interval: Interval
    source: Literal["moex_iss"] = "moex_iss"
    broker_verified: Literal[False] = False
    results: list[BarSummary]


def _summarize(page: ExchangeBars) -> BarSummary:
    rows = page.rows

    result = BarSummary(
        secid=page.listing.secid,
        status="ok" if rows else "empty",
        bars=len(rows),
        archive_sha256=page.archive_sha256,
    )

    if rows:
        result.first_ns = rows[0].ts_event
        result.last_ns = rows[-1].ts_event
        result.open = rows[0].open
        result.high = max(rows, key=lambda row: Decimal(row.high)).high
        result.low = min(rows, key=lambda row: Decimal(row.low)).low
        result.close = rows[-1].close
        result.volume = str(sum(int(row.volume) for row in rows))
    return result


async def _issue_history(
    client: MoexHistoryClient,
    listing: ExchangeListing,
    kind: BarType,
    window: tuple[int, int],
    interval: Interval,
) -> MoexCandleHistory:
    market = "forts" if listing.board == "RFUD" else "options"
    return await client.history(
        MoexSecurity("futures", market, listing.board, listing.secid),
        RussianBarMapping(kind, 9, 0, "1"),
        datetime.fromtimestamp(window[0] // SECOND, UTC),
        datetime.fromtimestamp(window[1] // SECOND, UTC),
        max_pages=24 if interval == "1-HOUR" and window[1] - window[0] > 31 * DAY_NS else 8,
    )


async def _issue_bars(
    client: MoexHistoryClient,
    listing: ExchangeListing,
    kind: BarType,
    window: tuple[int, int],
    interval: Interval,
) -> ExchangeBars:
    history = await _issue_history(client, listing, kind, window, interval)
    return _exchange_bars(history, listing, kind, window, interval)


async def _issue_summary(
    client: MoexHistoryClient,
    board: Literal["RFUD", "ROPD"],
    interval: Interval,
    request: SummaryRequest,
    cutoff: int,
) -> BarSummary:
    secid = request if isinstance(request, str) else request.secid
    try:
        card, listing = await _describe(client, board, secid)
        if isinstance(request, str):
            start, end = _listing_window(card, interval, cutoff)
        else:
            start, end = int(request.start_ns), int(request.end_ns)
        try:
            card.check_bar_window(start, end, time.time_ns())
        except ValueError:
            return BarSummary(secid=secid, status="outside_listing")
        kind = BarType.from_str(f"{card.instrument_id}-{interval}-LAST-EXTERNAL")
        page = await _issue_bars(client, listing, kind, (start, end), interval)
        result = _summarize(page)
        result.window_start_ns = str(start)
        result.window_end_ns = str(end)
    except (OSError, ValueError, RuntimeError, TypeError, OverflowError):
        return BarSummary(secid=secid, status="unavailable")
    else:
        return result


class HistoricalBars(BaseModel):
    """
    Return exchange close times and actual download timestamps.
    """

    uid: str
    instrument_id: str
    source: Literal["tbank_sandbox", "moex_iss"]
    interval: Interval
    archive_sha256: str
    rows: list[Candle]


class CurrentQuote(Quote):
    """
    Return a level-one quote in the original quotation units.
    """

    uid: str
    instrument_id: str


class CurrentDepth(Depth):
    """
    Identify the listing behind a current exchange book.
    """

    uid: str
    instrument_id: str


class TradingStatus(BaseModel):
    """
    Distinguish broker permissions from exchange session observations.
    """

    uid: str
    instrument_id: str
    status_available: bool = True
    observed_at_ns: str | None
    source_status: str
    action: str
    is_trading: bool | None
    api_trading: bool
    limit_orders: bool
    market_orders: bool


class Close(Observation):
    """
    Retain the exchange closing price, close type and observation time.
    """

    uid: str
    instrument_id: str
    close_price: str
    close_type: str


class RecentTrades(BaseModel):
    """
    Describe the inclusive exchange-time window and any truncated prefix.
    """

    uid: str
    instrument_id: str
    start_ns: str
    end_ns: str
    truncated: bool
    trades: list[Trade]


TradeSource = Literal["tbank_sandbox", "tbank_cache"]
TRADE_PAGE_SIZE = 100
TRADE_MINUTES = 60


class TradeCursor(BaseModel, extra="forbid"):
    """
    Bind an event offset to one ordered set of exchange prints.
    """

    offset: Annotated[int, Field(strict=True, ge=0, le=1_000_000)]
    snapshot_sha256: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]


class TradeWindow(BaseModel):
    """
    Return a page of exchange events with original receipt times.
    """

    uid: str
    instrument_id: str
    source: TradeSource
    lot_size: str
    start_ns: str
    end_ns: str
    offset: int
    total: int
    next_page: TradeCursor | None
    snapshot_sha256: str
    trades: list[Trade]


def _trade(tick: TradeTick) -> Trade:
    return Trade(
        ts_event=str(tick.ts_event),
        ts_init=str(tick.ts_init),
        trade_id=str(tick.trade_id),
        price=str(tick.price),
        size=str(tick.size),
        aggressor_side=tick.aggressor_side.name,
    )


def _fresh(event: int, received: int, now: int, age: int) -> None:
    if not 0 < event <= received <= now or now - event > age * SECOND:
        raise ValueError("Stale or inconsistent market observation")


def register_market(
    server: FastMCP,
    catalog: "Catalog",
    client: TBankHistoryClient,
    lock: asyncio.Lock,
    trade_cache: Path | None = None,
) -> None:
    """
    Restrict broker reads to unique catalog listings with matching native lot sizes.
    """
    reader = _MarketReader(catalog, client, lock, trade_cache)
    server.add_tool(reader.history_trades, name="market.history_trades", annotations=READ)
    server.add_tool(reader.share_history, name="market.share_history", annotations=READ)
    server.add_tool(reader.indicative_rates, name="derivatives.indicative_rates", annotations=READ)
    server.add_tool(reader.iss_contract, name="derivatives.iss_contract", annotations=READ)
    server.add_tool(reader.iss_bars, name="derivatives.iss_bars", annotations=READ)
    server.add_tool(reader.iss_summary, name="derivatives.iss_summary", annotations=READ)
    server.add_tool(reader.iss_listing, name="derivatives.iss_listing", annotations=READ)
    server.add_tool(reader.iss_history, name="derivatives.iss_history", annotations=READ)
    server.add_tool(reader.option_model, name="derivatives.option_model", annotations=READ)
    server.add_tool(reader.option_history, name="derivatives.option_history", annotations=READ)
    server.add_tool(reader.futures_history, name="derivatives.futures_history", annotations=READ)
    server.add_tool(reader.history_bars, name="market.history_bars", annotations=READ)
    server.add_tool(reader.current_quotes, name="market.current_quotes", annotations=READ)
    server.add_tool(reader.current_depth, name="market.current_depth", annotations=READ)
    server.add_tool(reader.batch_status, name="market.batch_status", annotations=READ)
    server.add_tool(reader.session_close, name="market.session_close", annotations=READ)
    server.add_tool(reader.recent_trades, name="market.recent_trades", annotations=READ)


def _instrument_ids(
    provider: TBankInstrumentProvider,
    rows: list["Reference"],
) -> list[InstrumentId]:
    mappings = {uid: (key, lot) for key, uid, _, _, lot in provider.mappings}
    ids = []

    for row in rows:
        key, lot = mappings[row.uid]
        if str(key) != row.native_id or lot != row.broker_lot:
            raise ValueError("Catalog changed")
        ids.append(key)
    return ids


class _MarketReader:
    def __init__(
        self,
        catalog: "Catalog",
        client: TBankHistoryClient,
        lock: asyncio.Lock,
        trade_cache: Path | None = None,
    ) -> None:
        self._summary_lock = asyncio.Lock()
        self.trade_cache = trade_cache
        self.catalog = catalog
        self.client = client
        self.lock = lock

    @asynccontextmanager
    async def _selection(
        self,
        uids: list[str],
    ) -> AsyncGenerator[tuple[TBankInstrumentProvider, list[InstrumentId]]]:
        if len(set(uids)) != len(uids):
            raise ValueError("Duplicate market listing")
        rows = [_resolve(self.catalog, uid) for uid in uids]
        if any(not r.exact_native_grid or not r.broker_lot or r.is_index for r in rows):
            raise ValueError("Invalid native grid")

        if self.lock.locked():
            raise ValueError("Market data request in progress")

        async with self.lock:
            try:
                async with asyncio.timeout(30):
                    try:
                        direct = self.client.with_direct_lookups()
                        provider = await direct.moex_instruments_by_uid(uids)
                    except RuntimeError as e:
                        if str(e) == "T-Bank HTTP 404":
                            raise LookupError(
                                "Broker listing unavailable for UID selection",
                            ) from None
                        raise
                    yield provider, _instrument_ids(provider, rows)
            except (OSError, ValueError, RuntimeError, KeyError, TypeError) as e:
                if str(e) == "T-Bank order book unavailable: empty book without exchange timestamp":
                    raise ValueError(
                        "Empty book without exchange timestamp. Check market.batch_status.",
                    ) from None
                raise ValueError("Market observation unavailable or inconsistent") from None

    @asynccontextmanager
    async def _derivative(
        self,
        uid: str,
        start: str,
        end: str,
        family: Literal["Futures", "Options"],
        underlying_uid: str | None = None,
    ) -> AsyncGenerator[tuple[str, InstrumentId, TBankInstrumentProvider]]:
        board = "SPBFUT" if family == "Futures" else "SPBOPT"
        row = _resolve(self.catalog, uid)
        first = date.fromisoformat(start)
        last = date.fromisoformat(end)
        today = datetime.fromtimestamp(time.time_ns() // SECOND, MOSCOW).date()

        if (
            row.family != family
            or row.board != board
            or row.native_id != f"{row.ticker}-{board}.MOEX"
            or first.year < FIRST_DERIVATIVE_YEAR
            or not first <= last < today
            or (last - first).days >= MAX_DERIVATIVE_DAYS
        ):
            raise ValueError("Expected a matching derivative and up to 31 past Moscow dates")

        uids = [uid] if underlying_uid is None else [uid, underlying_uid]
        async with self._selection(uids) as (provider, ids):
            if underlying_uid is not None and provider.derivative_underlying_id(ids[0]) != ids[1]:
                raise ValueError("Underlying mismatch")
            window = provider.derivative_trading_window_ns(ids[0])
            if window is None:
                raise ValueError("Missing derivative lifecycle")
            activation, stop, expiry = window
            first_day = datetime.fromtimestamp(activation // SECOND, MOSCOW).date()
            last_day = datetime.fromtimestamp((min(stop, expiry) - 1) // SECOND, MOSCOW).date()
            if first < first_day or last > last_day:
                raise ValueError("Outside derivative lifecycle")
            yield row.ticker, ids[0], provider

    async def share_history(
        self,
        secid: Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")],
        start: ExchangeDate,
        end: ExchangeDate,
    ) -> ShareHistory:
        """
        Read MOEX TQBR session 3 totals for up to 31 past Moscow dates inclusive.

        Compare daily share volumes using exchange trading dates. Weekend activity may
        contribute to a later date. A SECID alone does not verify broker identity. The
        close is the traded CLOSE field, separate from LEGALCLOSEPRICE.

        """
        if self.lock.locked():
            raise ValueError("Market data request in progress")

        async with self.lock:
            try:
                history = await MoexHistoryClient(timeout_secs=12).share_history(secid, start, end)
            except (OSError, ValueError, RuntimeError, TypeError):
                raise ValueError("Invalid or unavailable MOEX share history") from None

        if history.secid != secid:
            raise ValueError("Changed ISS security")

        return ShareHistory(
            secid=secid,
            start=start,
            end=end,
            received_ns=str(history.received_ns),
            source_sha256=history.source_sha256,
            rows=[
                ShareSession(
                    trade_date=day,
                    session_date=session,
                    open=opening,
                    high=high,
                    low=low,
                    close=close,
                    volume=str(volume),
                    num_trades=str(count),
                    turnover=value,
                )
                for day, session, opening, high, low, close, volume, count, value in history.rows
            ],
        )

    async def indicative_rates(
        self,
        base: Annotated[str, Field(pattern=r"^[A-Z]{3}$")],
        start: ExchangeDate,
        end: ExchangeDate,
    ) -> IndicativeRates:
        """
        Read MOEX indicative rates against RUB for up to 31 Moscow dates.

        The current Moscow date includes only published fixings at receipt. Verify the
        applicable currency and clearing from the contract specification. These
        observations alone cannot authorize a price or margin adjustment.

        """
        if self.lock.locked():
            raise ValueError("Market data request in progress")

        async with self.lock:
            try:
                client = MoexHistoryClient(timeout_secs=12)
                rows = await client.indicative_rates(base, start, end)
            except (OSError, ValueError, RuntimeError, TypeError):
                raise ValueError("Invalid or unavailable MOEX indicative rates") from None

        if any(row.base_currency != base for row in rows):
            raise ValueError("Changed ISS currency")

        return IndicativeRates(
            base=base,
            rows=[
                IndicativeFixing(
                    trade_date=row.trade_date,
                    trade_time=row.trade_time,
                    clearing=_clearing_kind(row.clearing),
                    rate=row.rate,
                    received_ns=str(row.ts_init),
                    source_sha256=row.source_sha256,
                )
                for row in rows
            ],
        )

    async def iss_contract(
        self,
        board: Literal["RFUD", "ROPD"],
        secid: Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")],
    ) -> ExchangeContract:
        """
        Read the current MOEX grid, contract dates and margin fields.

        Check last_trade_date and im_time_moscow separately. Expired contracts and stale
        margin values may remain listed. Do not infer past terms, broker requirements or
        option payment treatment.

        """
        if self.lock.locked():
            raise ValueError("Market data request in progress")

        async with self.lock:
            try:
                client = MoexHistoryClient(timeout_secs=12)
                row = await client.contract_snapshot(board, secid)
            except (OSError, ValueError, RuntimeError, TypeError):
                raise ValueError("Invalid or unavailable MOEX contract") from None

        suffix = "SPBFUT" if board == "RFUD" else "SPBOPT"
        if row.board != board or str(row.instrument_id) != f"{secid}-{suffix}.MOEX":
            raise ValueError("Changed ISS contract")

        return ExchangeContract(
            board=board,
            secid=secid,
            received_ns=str(row.ts_init),
            source_sha256=row.source_sha256,
            min_step=row.min_step,
            step_price=row.step_price,
            last_trade_date=row.last_trade_date,
            last_delivery_date=row.last_delivery_date,
            im_time_moscow=row.im_time,
            initial_margin=row.initial_margin,
            imnp=row.imnp,
            imp=row.imp,
            imbuy=row.imbuy,
            strike=row.strike,
            option_type=row.option_type,
            underlying_asset=row.underlying_asset,
        )

    async def iss_listing(
        self,
        board: Literal["RFUD", "ROPD"],
        secid: Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")],
        start: ExchangeDate | None = None,
        end: ExchangeDate | None = None,
    ) -> ExchangeListing:
        """
        Read an RFUD or European premium ROPD card, including inactive series.

        Supply both dates for up to 31 past Moscow days checked against this issue.
        Check both receipt times before using history. The ROPD listed_till date bounds
        coverage. Neither the listing flag nor a card grants order entry.

        """
        if (start is None) != (end is None):
            raise ValueError("Supply both start and end or neither")

        if self.lock.locked():
            raise ValueError("Market data request in progress")

        async with self.lock:
            try:
                return await _listing(MoexHistoryClient(timeout_secs=12), board, secid, start, end)
            except (OSError, ValueError, RuntimeError, TypeError):
                raise ValueError("Invalid or unavailable MOEX listing or history") from None

    async def iss_summary(
        self,
        board: Literal["RFUD", "ROPD"],
        interval: Literal["1-MINUTE", "10-MINUTE", "1-HOUR"],
        windows: Annotated[list[SummaryRequest], Field(min_length=1, max_length=12)],
    ) -> IssueSummaries:
        """
        Compare up to 12 MOEX issue windows in one call without returning candle rows.

        Prefer windows=["MXZ6", "GDH7", "SiU6"] for a scan. The server resolves each
        listing and takes its latest completed intervals at a common cutoff. No lookup
        calls needed. For exact dates send objects with secid, start_ns and end_ns. Each
        (start_ns, end_ns] covers up to 366 days hourly or 744 intraday intervals within
        that listing. Pagination is automatic. Retry only failed windows. For custom
        hourly statistics, use research.run_python with data.iss_hourly directly. Never
        loop through individual candle pages.

        """
        if len(set(windows)) != len(windows):
            raise ValueError("Duplicate issue window")

        cutoff = time.time_ns()

        for item in windows:
            if isinstance(item, IssueWindow):
                _candle_window(item.start_ns, item.end_ns, interval, _summary_span(interval))

        if self._summary_lock.locked():
            raise ValueError("MOEX summary in progress")

        async with self._summary_lock:
            client = MoexHistoryClient(timeout_secs=8)
            slots = asyncio.Semaphore(ISS_WINDOW_CONCURRENCY)
            results = [
                BarSummary(secid=item if isinstance(item, str) else item.secid, status="timeout")
                for item in windows
            ]

            async def collect(index: int, item: SummaryRequest) -> None:
                async with slots:
                    results[index] = await _issue_summary(client, board, interval, item, cutoff)

            try:
                async with asyncio.timeout(ISS_BATCH_TIMEOUT_SECS), asyncio.TaskGroup() as group:
                    for index, item in enumerate(windows):
                        group.create_task(collect(index, item))
            except TimeoutError:
                pass
            return IssueSummaries(board=board, interval=interval, results=results)

    async def iss_bars(
        self,
        board: Literal["RFUD", "ROPD"],
        secid: Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")],
        interval: Literal["1-MINUTE", "10-MINUTE", "1-HOUR"],
        start_ns: Nanos,
        end_ns: Nanos,
    ) -> ExchangeBars:
        """
        Inspect a single short sample of up to 240 raw candles.

        For multi-window or long hourly analysis use research.run_python with
        data.iss_hourly or derivatives.iss_summary (366 days per issue, 12 windows).
        Avoid iterating this tool to assemble a dataset.

        Use UTC closes in (start, end] within the visible contract dates. Prices use
        exchange units and volume counts contracts. No historical tick grid is inferred.

        """
        start, end, _ = _candle_window(start_ns, end_ns, interval)

        if self.lock.locked():
            raise ValueError("Market data request in progress")

        async with self.lock:
            try:
                client = MoexHistoryClient(timeout_secs=12)
                card, listing = await _describe(client, board, secid)
                card.check_bar_window(start, end, time.time_ns())
                kind = BarType.from_str(f"{card.instrument_id}-{interval}-LAST-EXTERNAL")
                return await _issue_bars(client, listing, kind, (start, end), interval)
            except (OSError, ValueError, RuntimeError, TypeError, OverflowError):
                raise ValueError("Invalid or unavailable MOEX issue or candles") from None

    async def iss_history(
        self,
        board: Literal["RFUD", "ROPD"],
        secid: Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")],
        start: ExchangeDate,
        end: ExchangeDate,
    ) -> ExchangeHistory:
        """
        Pull MOEX daily RFUD or ROPD history by exchange code only.

        Request up to 31 past Moscow dates inclusive. Codes can be reused. No broker
        identity or lifecycle is verified. Do not bind these rows to orders.

        """
        if self.lock.locked():
            raise ValueError("Market data request in progress")

        async with self.lock:
            try:
                client = MoexHistoryClient(timeout_secs=12)
                if board == "RFUD":
                    history = await client.futures_history(secid, start, end)
                    rows = futures_rows(history)
                else:
                    history = await client.option_history(secid, start, end)
                    rows = option_rows(history)
            except (OSError, ValueError, RuntimeError, TypeError):
                raise ValueError("Invalid or unavailable MOEX daily history") from None

        if history.secid != secid:
            raise ValueError("Changed ISS security")

        return ExchangeHistory(
            board=board,
            secid=secid,
            start=start,
            end=end,
            received_ns=str(history.received_ns),
            source_sha256=history.source_sha256,
            rows=rows,
        )

    async def futures_history(
        self,
        uid: Uid,
        start: ExchangeDate,
        end: ExchangeDate,
    ) -> FuturesHistory:
        """
        Pull daily RFUD settlements and funding.

        Supply up to 31 past Moscow dates inclusive. SwapRate and SwapRateCurr are
        amounts under the contract specification. Zero alone cannot identify perpetuals.
        The UID selects the current SECID. Verify historical contract identity before
        replay, especially for reused tickers.

        """
        async with self._derivative(uid, start, end, "Futures") as (ticker, instrument_id, _):
            history = await MoexHistoryClient(timeout_secs=12).futures_history(
                ticker,
                start,
                end,
            )

            if history.secid != ticker:
                raise ValueError("Changed ISS security")

            return FuturesHistory(
                uid=uid,
                instrument_id=str(instrument_id),
                secid=history.secid,
                received_ns=str(history.received_ns),
                source_sha256=history.source_sha256,
                rows=futures_rows(history),
            )

    async def option_model(
        self,
        uid: Uid,
        underlying_uid: Uid,
        premium_source: Mark,
        scenarios: Scenarios,
    ) -> OptionModel:
        """
        Estimate retrospective European RUB equity option Greeks per share.

        Supply one scenario per Moscow date in increasing order. Enter annual continuous
        rates as fractions. Daily marks and the current listing can postdate
        valuation_ns. Never use these estimates as point-in-time signals. Missing marks
        or invalid model prices fail the entire request.

        """
        days = [scenario.trade_date() for scenario in scenarios]
        if days != sorted(set(days)):
            raise ValueError("Expected distinct increasing dates")

        if _resolve(self.catalog, underlying_uid).family != "Shares":
            raise ValueError("Expected a share underlying")
        async with self._derivative(uid, days[0], days[-1], "Options", underlying_uid) as selection:
            ticker, instrument_id, provider = selection
            history = await MoexHistoryClient(timeout_secs=12).option_history(
                ticker,
                days[0],
                days[-1],
            )

            if history.secid != ticker:
                raise ValueError("Changed ISS security")
            return estimate(provider, instrument_id, history, scenarios, premium_source)

    async def option_history(
        self,
        uid: Uid,
        start: ExchangeDate,
        end: ExchangeDate,
    ) -> OptionHistory:
        """
        Pull daily ROPD prices, volume and open interest.

        Supply up to 31 past Moscow dates inclusive. The traded close is null without
        trades. Settlement and theoretical prices are exchange marks.

        """
        async with self._derivative(uid, start, end, "Options") as (ticker, instrument_id, _):
            history = await MoexHistoryClient(timeout_secs=12).option_history(ticker, start, end)
            if history.secid != ticker:
                raise ValueError("Changed ISS security")

            return OptionHistory(
                uid=uid,
                instrument_id=str(instrument_id),
                secid=history.secid,
                received_ns=str(history.received_ns),
                source_sha256=history.source_sha256,
                rows=option_rows(history),
            )

    async def history_bars(
        self,
        uid: Uid,
        interval: Interval,
        start_ns: Nanos,
        end_ns: Nanos,
        source: Literal["tbank_sandbox", "moex_iss"] = "tbank_sandbox",
    ) -> HistoricalBars:
        """
        Pull up to 240 completed candles in (start,end] by UTC close.

        Use whole periods over at most ten days, with whole minute boundaries. ISS
        supports 1 or 10 minutes and 1 hour. Supported listings include shares, funds,
        bonds, futures and options on selected boards. T-Bank volumes use the current
        verified lot. Receipt times reflect this download. No replay delay, catalog
        writes or trading.

        """
        start, end, period = _candle_window(start_ns, end_ns, interval)
        row = _resolve(self.catalog, uid)
        iss = source == "moex_iss"
        security = None

        if iss:
            if interval not in ISS_INTERVALS:
                raise ValueError("Unsupported ISS interval")
            route = ISS_CANDLE_ROUTES.get((row.family, row.board))
            if route is None or row.native_id != f"{row.ticker}-{row.board}.MOEX":
                raise ValueError("Unsupported ISS listing")
            security = MoexSecurity(*route, row.ticker)

        left = datetime.fromtimestamp(start // SECOND, UTC)
        right = datetime.fromtimestamp(end // SECOND, UTC)
        async with self._selection([uid]) as (provider, ids):
            ((_, _, price, size, lot),) = provider.mappings
            kind = BarType.from_str(f"{ids[0]}-{interval}-LAST-EXTERNAL")
            mapping = RussianBarMapping(kind, price, size, "1" if iss else str(lot))

            if security is not None:
                if row.family in {"Futures", "Options"}:
                    window = provider.derivative_trading_window_ns(ids[0])
                    if window is None or start < window[0] or end > min(window[1], window[2]):
                        raise ValueError("Outside derivative lifecycle")
                history = await MoexHistoryClient(timeout_secs=12).history(
                    security,
                    mapping,
                    left,
                    right,
                    max_pages=8,
                )
            else:
                history = await self.client.history(
                    uid,
                    mapping,
                    left,
                    right,
                    max_requests=MAX_HISTORY_REQUESTS,
                )
            records = history.replay()
            if records:
                _validate(records, row, period)

            if len(records) > MAX_CANDLES or any(
                bar.bar_type != kind or not start < bar.ts_event <= end for bar in records
            ):
                raise ValueError("Unexpected candle coverage")
            digest, _ = history.to_archive()

            return HistoricalBars(
                uid=uid,
                instrument_id=str(ids[0]),
                source=source,
                interval=interval,
                archive_sha256=digest,
                rows=[Candle.from_bar(bar) for bar in records],
            )

    async def current_quotes(
        self,
        uids: Selection,
        max_age_seconds: MaxAge = 10,
    ) -> list[CurrentQuote]:
        """
        Read fresh sandbox exchange quotes for 1 to 8 catalog UIDs in order.

        Books are sampled sequentially. A stale or missing quote fails the batch.

        """
        async with self._selection(uids) as (provider, ids):
            quotes = await self.client.current_quotes(
                provider,
                ids,
                max_book_age_ns=max_age_seconds * SECOND,
            )
            now = time.time_ns()
            result = []

            for uid, key, quote in zip(uids, ids, quotes, strict=True):
                if quote.instrument_id != key:
                    raise ValueError("Unexpected quote instrument")
                _fresh(quote.ts_event, quote.ts_init, now, max_age_seconds)
                result.append(
                    CurrentQuote(
                        uid=uid,
                        instrument_id=str(key),
                        ts_event=str(quote.ts_event),
                        ts_init=str(quote.ts_init),
                        bid_price=str(quote.bid_price),
                        ask_price=str(quote.ask_price),
                        bid_size=str(quote.bid_size),
                        ask_size=str(quote.ask_size),
                    ),
                )
            return result

    async def current_depth(
        self,
        uid: Uid,
        depth: Annotated[int, Field(strict=True, ge=1, le=50)] = 10,
        max_age_seconds: MaxAge = 10,
    ) -> CurrentDepth:
        """
        Read up to 50 sandbox exchange levels per side.

        Counts and sequence are unavailable.

        """
        async with self._selection([uid]) as (provider, ids):
            book = await self.client.order_book_depth(
                provider,
                ids[0],
                depth,
                max_book_age_ns=max_age_seconds * SECOND,
            )

            if book.instrument_id != ids[0]:
                raise ValueError("Unexpected book instrument")
            _fresh(book.ts_event, book.ts_init, time.time_ns(), max_age_seconds)

            return CurrentDepth(
                uid=uid,
                instrument_id=str(book.instrument_id),
                ts_event=str(book.ts_event),
                ts_init=str(book.ts_init),
                bids=_levels(book.bids, book.bid_counts),
                asks=_levels(book.asks, book.ask_counts),
                flags=book.flags,
                sequence=str(book.sequence),
            )

    async def batch_status(
        self,
        uids: Selection,
        max_age_seconds: MaxAge = 10,
    ) -> list[TradingStatus]:
        """
        Read fresh sandbox trading flags for 1 to 8 UIDs.

        Account eligibility is separate. A missing option status grants no permissions.
        Check status_available before interpreting the flags.

        """
        rows = [_resolve(self.catalog, uid) for uid in uids]
        if any(row.board == "SPBOPT" for row in rows):
            ids, statuses = await self._option_status_snapshot(rows)
        else:
            async with self._selection(uids) as (provider, ids):
                statuses = await self.client.batched_trading_statuses(provider, ids)

        now = time.time_ns()
        result = []

        for uid, key, status in zip(uids, ids, statuses, strict=True):
            if status is None:
                result.append(
                    TradingStatus(
                        uid=uid,
                        instrument_id=str(key),
                        status_available=False,
                        observed_at_ns=None,
                        source_status="OMITTED_BY_BROKER",
                        action="UNKNOWN",
                        is_trading=None,
                        api_trading=False,
                        limit_orders=False,
                        market_orders=False,
                    ),
                )
                continue

            if status.instrument_id != key:
                raise ValueError("Unexpected trading status instrument")
            observed = status.observed_at_ns
            _fresh(observed, observed, now, max_age_seconds)
            event = status.to_instrument_status()
            result.append(
                TradingStatus(
                    uid=uid,
                    instrument_id=str(key),
                    observed_at_ns=str(observed),
                    source_status=status.source_status,
                    action=event.action.name,
                    is_trading=event.is_trading,
                    api_trading=status.api_trading,
                    limit_orders=status.limit_orders,
                    market_orders=status.market_orders,
                ),
            )
        return result

    async def _option_status_snapshot(
        self,
        rows: list["Reference"],
    ) -> tuple[list[InstrumentId], list]:
        # The sandbox can omit option definitions from GetInstrumentBy even
        # when the UID is present in the operator's typed option catalog.
        if len({row.uid for row in rows}) != len(rows):
            raise ValueError("Duplicate market listing")

        if any(not row.exact_native_grid or not row.broker_lot or row.is_index for row in rows):
            raise ValueError("Invalid native grid")

        if self.lock.locked():
            raise ValueError("Market data request in progress")
        mappings = [
            (
                RussianBarMapping(
                    BarType.from_str(f"{row.native_id}-1-MINUTE-LAST-EXTERNAL"),
                    9,
                    0,
                    str(row.broker_lot),
                ),
                row.uid,
            )
            for row in rows
        ]
        ids = [InstrumentId.from_str(str(row.native_id)) for row in rows]
        async with self.lock:
            try:
                async with asyncio.timeout(30):
                    return ids, await self.client.trading_status_snapshot(mappings)
            except (OSError, ValueError, RuntimeError, TypeError):
                raise ValueError("Trading status snapshot unavailable or inconsistent") from None

    async def session_close(self, uid: Uid) -> Close:
        """
        Read the last published sandbox exchange close.

        Check event time before use.

        """
        async with self._selection([uid]) as (provider, ids):
            row = await self.client.session_close(provider, ids[0])

            if row.instrument_id != ids[0] or not 0 < row.ts_event <= row.ts_init <= time.time_ns():
                raise ValueError("Invalid session close")

            return Close(
                uid=uid,
                instrument_id=str(ids[0]),
                ts_event=str(row.ts_event),
                ts_init=str(row.ts_init),
                close_price=str(row.close_price),
                close_type=row.close_type.name,
            )

    async def recent_trades(
        self,
        uid: Uid,
        lookback_seconds: Annotated[int, Field(strict=True, ge=1, le=900)] = 60,
        limit: Annotated[int, Field(strict=True, ge=1, le=100)] = 50,
    ) -> RecentTrades:
        """
        Read the latest sandbox exchange trades in the last 1 to 900 seconds.

        Return up to 100 prints in event order. An empty interval is valid.

        """
        async with self._selection([uid]) as (provider, ids):
            end_ns = time.time_ns() // 1000 * 1000
            start_ns = end_ns - lookback_seconds * SECOND
            end = datetime.fromtimestamp(end_ns // SECOND, UTC) + timedelta(
                microseconds=end_ns % SECOND // 1000,
            )
            ticks = await self.client.trades(
                provider,
                ids[0],
                end - timedelta(seconds=lookback_seconds),
                end,
                limit=limit + 1,
            )
            now = time.time_ns()
            previous = start_ns

            for tick in ticks:
                if (
                    tick.instrument_id != ids[0]
                    or not previous <= tick.ts_event <= end_ns
                    or not end_ns <= tick.ts_init <= now
                ):
                    raise ValueError("Inconsistent recent trades")
                previous = tick.ts_event

            return RecentTrades(
                uid=uid,
                instrument_id=str(ids[0]),
                start_ns=str(start_ns),
                end_ns=str(end_ns),
                truncated=len(ticks) > limit,
                trades=[_trade(tick) for tick in ticks[-limit:]],
            )

    async def history_trades(
        self,
        uid: Uid,
        start_ns: Nanos,
        end_ns: Nanos,
        page: TradeCursor | None = None,
        source: TradeSource = "tbank_sandbox",
    ) -> TradeWindow:
        """
        Page trades by UTC event time [start_ns, end_ns) across up to 60 minute buckets.

        Sandbox covers the current and previous 59 minutes. Cache requires archived
        completed minutes. Both verify the current broker lot. Repeat the same query
        with next_page as page for each subsequent page of up to 100.

        """
        start, end = int(start_ns), int(end_ns)
        first, last = start // MINUTE, (end - 1) // MINUTE
        now = time.time_ns()
        cached = source == "tbank_cache"

        if not 0 < start < end <= now or last - first >= TRADE_MINUTES:
            raise ValueError("Expected up to 60 UTC minute buckets through the present")

        if cached and (self.trade_cache is None or last >= now // MINUTE):
            raise ValueError("Expected a configured trade cache and completed minutes")

        if not cached and now // MINUTE - first >= TRADE_MINUTES:
            raise ValueError("Outside the broker trade window. Check market.trades or tbank_cache")

        offset = page.offset if page else 0

        async with self._selection([uid]) as (provider, ids):
            history = await self.client.trade_history_ns(
                provider,
                ids[0],
                start,
                end,
                cache_directory=self.trade_cache if cached else None,
                offline=cached,
            )
            ticks, total, digest = history.event_page(offset, TRADE_PAGE_SIZE)
            lot = str(_resolve(self.catalog, uid).broker_lot)

        identity = [source, uid, str(ids[0]), lot, start, end, total, digest]
        snapshot = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
        if page and page.snapshot_sha256 != snapshot:
            raise ValueError("Trade window changed. Restart from offset zero")

        if (offset and offset >= total) or len(ticks) != min(TRADE_PAGE_SIZE, total - offset):
            raise ValueError("Invalid trade page")
        previous = start
        received = time.time_ns()

        for tick in ticks:
            if (
                tick.instrument_id != ids[0]
                or not previous <= tick.ts_event < end
                or not tick.ts_event <= tick.ts_init <= received
            ):
                raise ValueError("Inconsistent historical trades")
            previous = tick.ts_event
        following = offset + len(ticks)

        return TradeWindow(
            uid=uid,
            instrument_id=str(ids[0]),
            source=source,
            lot_size=lot,
            start_ns=str(start),
            end_ns=str(end),
            offset=offset,
            total=total,
            next_page=TradeCursor(offset=following, snapshot_sha256=snapshot)
            if following < total
            else None,
            snapshot_sha256=snapshot,
            trades=[_trade(tick) for tick in ticks],
        )

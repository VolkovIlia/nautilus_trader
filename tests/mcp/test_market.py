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
Exercise broker market tools through the MCP transport without credentials.
"""

import asyncio
import json
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import market
from nautilus_mcp.server import Catalog

from nautilus_trader.adapters.russian import MoexContractSnapshot
from nautilus_trader.adapters.russian import MoexIndicativeRate
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import AggressorSide
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import BookOrder
from nautilus_trader.model import InstrumentClose
from nautilus_trader.model import InstrumentCloseType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import MarketStatusAction
from nautilus_trader.model import OrderBookDepth
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TradeId
from nautilus_trader.model import TradeTick


NOW = 1_800_000_000_000_000_001
KEY = InstrumentId.from_str("SBER-TQBR.MOEX")
OTHER = InstrumentId.from_str("OTHER-TQBR.MOEX")
BID = Price.from_str("99.000000001")
ASK = Price.from_str("99.000000002")
SIZE = Quantity.from_int(10)


@pytest.fixture
def feed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[FastMCP, Mock]:
    """
    Serve a native listing tied to a deterministic local snapshot.
    """
    monkeypatch.setattr(market, "time", SimpleNamespace(time_ns=lambda: NOW))

    share = {
        "ticker": "SBER",
        "uid": "share",
        "positionUid": "position-uid",
        "shareType": "SHARE_TYPE_COMMON",
        "classCode": "TQBR",
        "realExchange": "REAL_EXCHANGE_MOEX",
        "exchange": "moex",
        "isin": "RU0009029540",
        "currency": "rub",
        "lot": 10,
        "minPriceIncrement": {"nano": 1},
    }

    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([share]), NOW - 100)

    row = {
        "family": "Shares",
        "uid": "share",
        "ticker": "SBER",
        "figi": None,
        "board": "TQBR",
        "native_id": str(KEY),
        "broker_lot": 10,
        "broker_tick": "0.000000001",
        "api_trade_available": True,
        "exact_native_grid": True,
    }

    invalid = row | {"uid": "invalid", "native_id": "INVALID.MOEX", "exact_native_grid": False}
    other = row | {"uid": "other", "native_id": str(OTHER), "ticker": "OTHER"}
    path = tmp_path / "catalog.jsonl"
    path.write_text("\n".join(map(json.dumps, [row, other, invalid])), encoding="utf-8")
    broker = Mock(spec=TBankHistoryClient)
    broker.with_direct_lookups.return_value = broker
    broker.moex_instruments_by_uid = AsyncMock(return_value=provider)
    server = FastMCP("sandbox")
    market.register_market(server, Catalog(path), broker, asyncio.Lock())
    return server, broker


@pytest.mark.asyncio
async def test_market_observations(feed: tuple[FastMCP, Mock]) -> None:
    """
    Preserve exact units and UTC nanoseconds across MCP JSON encoding.
    """
    server, broker = feed
    event = NOW - 123

    broker.current_quotes = AsyncMock(
        return_value=[QuoteTick(KEY, BID, ASK, SIZE, SIZE, event, NOW)],
    )

    broker.order_book_depth = AsyncMock(
        return_value=OrderBookDepth(
            KEY,
            [BookOrder(OrderSide.BUY, BID, SIZE, 0)],
            [BookOrder(OrderSide.SELL, ASK, SIZE, 0)],
            [0],
            [0],
            0,
            0,
            event,
            NOW,
        ),
    )

    broker.session_close = AsyncMock(
        return_value=InstrumentClose(
            KEY,
            BID,
            InstrumentCloseType.END_OF_SESSION,
            NOW - 86400 * 10**9,
            NOW,
        ),
    )

    broker.batched_trading_statuses = AsyncMock(
        return_value=[
            SimpleNamespace(
                instrument_id=KEY,
                observed_at_ns=NOW,
                source_status="SECURITY_TRADING_STATUS_BREAK_IN_TRADING",
                api_trading=True,
                market_orders=False,
                limit_orders=True,
                to_instrument_status=lambda: InstrumentStatus(
                    KEY,
                    MarketStatusAction.PAUSE,
                    NOW,
                    NOW,
                    is_trading=False,
                ),
            ),
        ],
    )

    async with create_connected_server_and_client_session(server) as client:
        tools = (await client.list_tools()).tools
        assert len(tools) == 17
        assert {tool.name for tool in tools} == {
            "market.history_bars",
            "market.history_trades",
            "market.share_history",
            "market.current_quotes",
            "market.current_depth",
            "market.batch_status",
            "market.session_close",
            "market.recent_trades",
            "derivatives.futures_history",
            "derivatives.indicative_rates",
            "derivatives.iss_contract",
            "derivatives.iss_history",
            "derivatives.iss_bars",
            "derivatives.iss_summary",
            "derivatives.iss_listing",
            "derivatives.option_history",
            "derivatives.option_model",
        }

        for tool in tools:
            assert tool.annotations is not None
            assert tool.annotations.readOnlyHint
            assert tool.annotations.openWorldHint
            assert tool.outputSchema
        batch = {"uids": ["share"], "max_age_seconds": 3}
        quotes = await client.call_tool("market.current_quotes", batch)
        status = await client.call_tool("market.batch_status", batch)
        depth = await client.call_tool("market.current_depth", {"uid": "share", "depth": 1})
        close = await client.call_tool("market.session_close", {"uid": "share"})
    assert quotes.structuredContent is not None
    assert quotes.structuredContent["result"] == [
        {
            "uid": "share",
            "instrument_id": str(KEY),
            "ts_event": str(event),
            "ts_init": str(NOW),
            "bid_price": "99.000000001",
            "ask_price": "99.000000002",
            "bid_size": "10",
            "ask_size": "10",
        },
    ]
    broker.current_quotes.assert_awaited_once_with(
        broker.moex_instruments_by_uid.return_value,
        [KEY],
        max_book_age_ns=3_000_000_000,
    )
    assert status.structuredContent is not None
    flags = status.structuredContent["result"][0]
    assert flags["is_trading"] is False
    assert flags["api_trading"] is True
    assert flags["market_orders"] is False
    assert depth.structuredContent is not None
    assert depth.structuredContent["bids"][0]["price"] == str(BID)
    assert depth.structuredContent["asks"][0]["price"] == str(ASK)
    assert close.structuredContent is not None
    assert close.structuredContent["close_price"] == str(BID)
    assert close.structuredContent["close_type"] == "END_OF_SESSION"


@pytest.mark.asyncio
async def test_recent_trades(feed: tuple[FastMCP, Mock]) -> None:
    """
    Keep equal-time prints distinct and expose a truncated prefix.
    """
    server, broker = feed

    broker.trades = AsyncMock(
        return_value=[
            TradeTick(KEY, ASK, SIZE, AggressorSide.BUY, TradeId(str(i)), NOW - 2, NOW)
            for i in range(3)
        ],
    )

    params = {"uid": "share", "limit": 2, "lookback_seconds": 120}
    async with create_connected_server_and_client_session(server) as client:
        page = await client.call_tool("market.recent_trades", params)
        broker.trades.return_value = []
        empty = await client.call_tool("market.recent_trades", params)

        broker.trades.return_value = [
            TradeTick(KEY, ASK, SIZE, AggressorSide.BUY, TradeId("4"), NOW - 121 * 10**9, NOW),
        ]

        late = await client.call_tool("market.recent_trades", params)
    assert broker.trades.await_args is not None
    _, key, start, end = broker.trades.await_args.args
    assert key == KEY
    assert end - start == timedelta(seconds=120)
    assert broker.trades.await_args.kwargs == {"limit": 3}
    assert page.structuredContent is not None
    assert page.structuredContent["truncated"]
    assert page.structuredContent["end_ns"] == str(NOW - 1)
    assert [row["trade_id"] for row in page.structuredContent["trades"]] == ["1", "2"]
    assert empty.structuredContent is not None
    assert empty.structuredContent["trades"] == []
    assert not empty.structuredContent["truncated"]
    assert late.isError


@pytest.mark.asyncio
async def test_market_selection_limits(feed: tuple[FastMCP, Mock]) -> None:
    """
    Deny unknown, duplicate or unbounded selections before broker I/O.
    """
    server, broker = feed
    async with create_connected_server_and_client_session(server) as client:
        for name, params in [
            ("current_quotes", {"uids": ["share", "unknown"]}),
            ("batch_status", {"uids": ["share", "share"]}),
            ("current_quotes", {"uids": ["share"] * 9}),
            ("current_quotes", {"uids": []}),
            ("session_close", {"uid": "invalid"}),
            ("recent_trades", {"uid": "share", "limit": 101}),
            ("recent_trades", {"uid": "share", "lookback_seconds": 901}),
            ("current_depth", {"uid": "share", "depth": 51}),
            ("current_depth", {"uid": "share", "max_age_seconds": 0}),
            ("current_quotes", {"uids": ["share"], "max_age_seconds": 61}),
        ]:
            result = await client.call_tool(f"market.{name}", params)
            assert result.isError
    broker.moex_instruments_by_uid.assert_not_awaited()


@pytest.mark.asyncio
async def test_market_failures(feed: tuple[FastMCP, Mock]) -> None:
    """
    Reject missing, stale and mismatched observations without disclosing diagnostics.
    """
    server, broker = feed
    other = InstrumentId.from_str("OTHER.MOEX")

    broker.current_quotes = AsyncMock(
        side_effect=[
            [],
            [QuoteTick(KEY, BID, ASK, SIZE, SIZE, NOW - 11 * 10**9, NOW)],
            [QuoteTick(KEY, BID, ASK, SIZE, SIZE, NOW, NOW + 1)],
            [QuoteTick(other, BID, ASK, SIZE, SIZE, NOW, NOW)],
            RuntimeError("private diagnostic"),
        ],
    )

    async with create_connected_server_and_client_session(server) as client:
        for _ in range(5):
            result = await client.call_tool("market.current_quotes", {"uids": ["share"]})
            assert result.isError
            assert "private diagnostic" not in str(result.content)

        broker.moex_instruments_by_uid.return_value = SimpleNamespace(
            mappings=[(KEY, "share", 9, 0, 100)],
        )

        result = await client.call_tool("market.current_quotes", {"uids": ["share"]})
        assert result.isError
    assert broker.current_quotes.await_count == 5


@pytest.mark.asyncio
async def test_market_batch_order(feed: tuple[FastMCP, Mock]) -> None:
    """
    Preserve caller order when provider order differs.
    """
    server, broker = feed

    broker.moex_instruments_by_uid.return_value = SimpleNamespace(
        mappings=[(KEY, "share", 9, 0, 10), (OTHER, "other", 9, 0, 10)],
    )

    quotes = [QuoteTick(key, BID, ASK, SIZE, SIZE, NOW, NOW) for key in [OTHER, KEY]]
    broker.current_quotes = AsyncMock(side_effect=[quotes, quotes[::-1], quotes[:1]])
    args = {"uids": ["other", "share"]}
    async with create_connected_server_and_client_session(server) as client:
        batch = await client.call_tool("market.current_quotes", args)
        reversed_batch = await client.call_tool("market.current_quotes", args)
        partial = await client.call_tool("market.current_quotes", args)
    assert batch.structuredContent is not None
    assert [row["uid"] for row in batch.structuredContent["result"]] == args["uids"]
    assert broker.current_quotes.await_args is not None
    assert broker.current_quotes.await_args.args[1] == [OTHER, KEY]
    assert reversed_batch.isError
    assert partial.isError


@pytest.mark.asyncio
async def test_iss_summary_concurrency(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Start a full six-contract panel together and bound larger scans.
    """
    server, _ = feed
    windows = ["MXZ6", "GDH7", "SiU6", "CRU6", "CNYRUBF", "CRH7", "SRZ6"]
    ready = asyncio.Event()
    release = asyncio.Event()
    active = 0
    peak = 0
    cutoffs = set()

    async def collect(
        _client: object,
        _board: str,
        _interval: str,
        item: str,
        cutoff: int,
    ) -> market.BarSummary:
        nonlocal active, peak
        cutoffs.add(cutoff)
        active += 1
        peak = max(peak, active)
        if active == 6:
            ready.set()
        try:
            await release.wait()
            return market.BarSummary(secid=item, status="empty", bars=0)
        finally:
            active -= 1

    monkeypatch.setattr(market, "_issue_summary", collect)
    args = {"board": "RFUD", "interval": "1-HOUR", "windows": windows}
    async with (
        asyncio.timeout(5),
        create_connected_server_and_client_session(server) as client,
        asyncio.TaskGroup() as group,
    ):
        pending = group.create_task(client.call_tool("derivatives.iss_summary", args))
        await ready.wait()
        try:
            blocked = await client.call_tool("derivatives.iss_summary", args)
        finally:
            release.set()

    assert blocked.isError
    assert peak == 6
    assert len(cutoffs) == 1
    result = pending.result().structuredContent
    assert result is not None
    assert [row["secid"] for row in result["results"]] == windows


@pytest.mark.asyncio
async def test_concurrent_market_reads(feed: tuple[FastMCP, Mock]) -> None:
    """
    Reject a second read without opening another broker request.
    """
    server, broker = feed
    ready = asyncio.Event()
    release = asyncio.Event()

    async def delayed(*_args: object, **_kwargs: object) -> list[QuoteTick]:
        ready.set()
        await release.wait()
        return [QuoteTick(KEY, BID, ASK, SIZE, SIZE, NOW, NOW)]

    broker.current_quotes = AsyncMock(side_effect=delayed)
    async with (
        asyncio.timeout(5),
        create_connected_server_and_client_session(server) as client,
        asyncio.TaskGroup() as group,
    ):
        pending = group.create_task(client.call_tool("market.current_quotes", {"uids": ["share"]}))
        await ready.wait()
        try:
            blocked = await client.call_tool("market.session_close", {"uid": "share"})
        finally:
            release.set()
    assert not pending.result().isError
    assert blocked.isError
    broker.moex_instruments_by_uid.assert_awaited_once_with(["share"])


@pytest.mark.asyncio
async def test_empty_book_reports_no_timestamp(feed: tuple[FastMCP, Mock]) -> None:
    """
    Reject an empty book without inferring the session state.
    """
    server, broker = feed

    broker.order_book_depth = AsyncMock(
        side_effect=RuntimeError(
            "T-Bank order book unavailable: empty book without exchange timestamp",
        ),
    )

    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("market.current_depth", {"uid": "share"})
        assert result.isError
        broker.order_book_depth.assert_awaited_once()
        assert "market.batch_status" in str(result.content)
        assert not result.structuredContent


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["tbank_sandbox", "moex_iss"])
async def test_history_bars(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
    source: str,
) -> None:
    """
    Query completed candles without publishing a catalog or substituting a source.
    """
    server, broker = feed
    minute = 60 * 10**9
    end = 1_700_000_000_000_000_000 // minute * minute
    series = BarType.from_str(f"{KEY}-1-MINUTE-LAST-EXTERNAL")
    bar = Bar(series, BID, ASK, BID, ASK, SIZE, end, end + 123)
    history = Mock()
    history.replay.return_value = [bar]
    history.to_archive.return_value = ("a" * 64, b"")
    iss = Mock()
    iss.history = AsyncMock(return_value=history)
    monkeypatch.setattr(market, "MoexHistoryClient", Mock(return_value=iss))
    broker.history = AsyncMock(return_value=history)

    query = {
        "uid": "share",
        "start_ns": str(end - minute),
        "end_ns": str(end),
        "interval": "1-MINUTE",
        "source": source,
    }

    async with create_connected_server_and_client_session(server) as client:
        for override in [
            {"start_ns": str(end - 241 * minute)},
            {
                "end_ns": str((NOW // minute + 1) * minute),
                "start_ns": str(NOW // minute * minute),
            },
            {"uid": "invalid"},
            {"start_ns": str(end - 1)},
        ]:
            assert (await client.call_tool("market.history_bars", query | override)).isError
        broker.history.assert_not_awaited()
        iss.history.assert_not_awaited()
        response = await client.call_tool("market.history_bars", query)
        assert not response.isError, response.content
        assert response.structuredContent is not None
        data = response.structuredContent
        assert data["source"] == source
        assert data["rows"][0]["ts_init"] == str(end + 123)
        assert data["rows"][0]["close"] == str(ASK)
        assert iss.history.await_count == int(source == "moex_iss")
        assert broker.history.await_count == int(source == "tbank_sandbox")
        history.replay.return_value = [bar, bar]
        assert (await client.call_tool("market.history_bars", query)).isError
        history.replay.side_effect = RuntimeError("private diagnostic")
        failure = await client.call_tool("market.history_bars", query)
        assert failure.isError
        assert "private diagnostic" not in str(failure.content)


def _derivative_feed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    family: str,
    ticker: str,
    board: str,
    uid: str,
) -> tuple[FastMCP, Mock, Mock]:
    row = {
        "family": family,
        "uid": uid,
        "ticker": ticker,
        "figi": None,
        "board": board,
        "native_id": f"{ticker}-{board}.MOEX",
        "broker_lot": 1,
        "broker_tick": "0.01",
        "api_trade_available": True,
        "exact_native_grid": True,
    }

    path = tmp_path / "catalog.jsonl"
    path.write_text(json.dumps(row), encoding="utf-8")
    broker = Mock(spec=TBankHistoryClient)
    broker.with_direct_lookups.return_value = broker
    provider = Mock(spec=TBankInstrumentProvider)
    provider.mappings = [(InstrumentId.from_str(f"{ticker}-{board}.MOEX"), uid, 2, 0, 1)]
    broker.moex_instruments_by_uid = AsyncMock(return_value=provider)
    server = FastMCP("sandbox")
    market.register_market(server, Catalog(path), broker, asyncio.Lock())
    monkeypatch.setattr(market, "time", SimpleNamespace(time_ns=lambda: NOW))
    return server, broker, provider


@pytest.mark.asyncio
async def test_rfud_funding_amounts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Preserve signed daily funding, missing values, and the ISS receipt clock.
    """
    from nautilus_trader.adapters.russian import MoexFuturesHistory

    server, broker, provider = _derivative_feed(
        tmp_path,
        monkeypatch,
        family="Futures",
        ticker="USDRUBF",
        board="SPBFUT",
        uid="future",
    )
    raw = json.dumps(
        {
            "history": {
                "columns": [
                    "BOARDID",
                    "SECID",
                    "TRADEDATE",
                    "SETTLEPRICE",
                    "SWAPRATE",
                    "SWAPRATE_CURR",
                    "OPENPOSITION",
                ],
                "data": [
                    ["RFUD", "USDRUBF", "2026-12-28", 81.97, -0.12285, 0, 982728],
                    ["RFUD", "USDRUBF", "2026-12-29", 82, None, None, None],
                ],
            },
            "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 2, 100]]},
        },
    ).encode()
    client = Mock()
    history = MoexFuturesHistory.from_response(raw, NOW, "USDRUBF", "2026-12-28", "2026-12-29")
    client.futures_history = AsyncMock(return_value=history)
    monkeypatch.setattr(market, "MoexHistoryClient", Mock(return_value=client))
    query = {"uid": "future", "start": "2026-12-28", "end": "2026-12-29"}
    method = "derivatives.futures_history"
    async with create_connected_server_and_client_session(server) as session:
        for bad in [
            {"start": "2026-11-28"},
            {"end": "2026-12-27"},
            {"end": "2026-12-32"},
            {"uid": "unknown"},
            {"start": "2027-01-15", "end": "2027-01-16"},
        ]:
            assert (await session.call_tool(method, query | bad)).isError
        broker.moex_instruments_by_uid.assert_not_awaited()
        # Only the two requested Moscow dates overlap this listing.
        start_ns = 1_798_405_200_000_000_000
        stop_ns = start_ns + 2 * 86_400_000_000_000
        provider.derivative_trading_window_ns.return_value = None
        assert (await session.call_tool(method, query)).isError
        provider.derivative_trading_window_ns.return_value = (start_ns, stop_ns, NOW)

        for outside in [{"start": "2026-12-27"}, {"end": "2026-12-30"}]:
            assert (await session.call_tool(method, query | outside)).isError
        client.futures_history.assert_not_awaited()
        result = await session.call_tool(method, query)
        assert not result.isError, result.content
        data = result.structuredContent
        assert data is not None
        assert data["board"] == "RFUD"
        assert data["instrument_id"] == "USDRUBF-SPBFUT.MOEX"
        assert data["received_ns"] == str(NOW)
        assert data["source_sha256"] == history.source_sha256
        first, second = data["rows"]
        assert first["swap_rate_rub"] == "-0.12285"
        assert first["swap_rate_curr"] == "0"
        assert first["settle_price"] == "81.97"
        assert first["open_position"] == "982728"
        assert second["swap_rate_rub"] is second["open_position"] is None
        client.futures_history.assert_awaited_once_with("USDRUBF", query["start"], query["end"])
        client.futures_history.return_value = SimpleNamespace(secid="EURRUBF")
        assert (await session.call_tool(method, query)).isError
        client.futures_history.side_effect = RuntimeError("private diagnostic")
        failure = await session.call_tool(method, query)
        assert failure.isError
        assert "private diagnostic" not in str(failure.content)


@pytest.mark.asyncio
async def test_ropd_option_history(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Check listing scope and preserve zero activity without fabricating a traded price.
    """
    from nautilus_trader.adapters.russian import MoexOptionHistory

    server, broker, provider = _derivative_feed(
        tmp_path,
        monkeypatch,
        family="Options",
        ticker="SR280CA7",
        board="SPBOPT",
        uid="option",
    )
    raw = json.dumps(
        {
            "history": {
                "columns": [
                    "BOARDID",
                    "SECID",
                    "TRADEDATE",
                    "SETTLEPRICE",
                    "THEOR_PRICE",
                    "OPENPOSITION",
                    "CLOSE",
                    "VOLUME",
                    "NUMTRADES",
                ],
                "data": [
                    ["ROPD", "SR280CA7", "2026-12-29", 3.41, 3.54, 10, 0, 0, 0],
                    ["ROPD", "SR280CA7", "2026-12-30", 3.56, 4, 95844, 2.87, 2956, 15],
                ],
            },
            "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 2, 100]]},
        },
    ).encode()
    client = Mock()
    history = MoexOptionHistory.from_response(raw, NOW, "SR280CA7", "2026-12-29", "2026-12-30")
    client.option_history = AsyncMock(return_value=history)
    monkeypatch.setattr(market, "MoexHistoryClient", Mock(return_value=client))
    query = {"uid": "option", "start": "2026-12-29", "end": "2026-12-30"}
    method = "derivatives.option_history"
    async with create_connected_server_and_client_session(server) as session:
        assert (await session.call_tool("derivatives.futures_history", query)).isError
        broker.moex_instruments_by_uid.assert_not_awaited()
        provider.derivative_trading_window_ns.return_value = (1_798_405_200_000_000_000, NOW, NOW)
        assert (await session.call_tool(method, query | {"start": "2026-12-27"})).isError
        client.option_history.assert_not_awaited()
        result = await session.call_tool(method, query)
        assert not result.isError, result.content
        data = result.structuredContent
        assert data is not None
        assert data["board"] == "ROPD"
        assert data["instrument_id"] == "SR280CA7-SPBOPT.MOEX"
        assert data["received_ns"] == str(NOW)
        assert data["source_sha256"] == history.source_sha256
        first, second = data["rows"]
        assert first["theoretical_price"] == "3.54"
        assert first["traded_close"] is None
        assert first["volume"] == first["num_trades"] == "0"
        assert second["traded_close"] == "2.87"
        assert second["settle_price"] == "3.56"
        assert second["open_position"] == "95844"
        assert second["volume"] == "2956"
        assert second["num_trades"] == "15"
        client.option_history.assert_awaited_once_with("SR280CA7", query["start"], query["end"])


@pytest.mark.asyncio
async def test_history_trades(feed: tuple[FastMCP, Mock]) -> None:
    """
    Preserve equal-time prints and reject changed pages and invalid windows.
    """
    server, broker = feed
    ticks = [
        TradeTick(KEY, ASK, SIZE, AggressorSide.BUY, TradeId(str(i)), NOW - 2, NOW)
        for i in range(102)
    ]
    history = Mock()
    broker.trade_history_ns = AsyncMock(return_value=history)
    history.event_page.return_value = (ticks[:100], len(ticks), "a" * 64)
    query = {"uid": "share", "start_ns": str(NOW - 2), "end_ns": str(NOW - 1)}
    tool = "market.history_trades"
    async with create_connected_server_and_client_session(server) as client:
        for override in [
            {"start_ns": str(NOW - 1)},
            {"end_ns": str(NOW + 1)},
            {"source": "tbank_cache"},
            {"page": {"offset": 100}},
            {"start_ns": str(NOW - 60 * market.MINUTE)},
            {"uid": "invalid"},
        ]:
            assert (await client.call_tool(tool, query | override)).isError
        broker.trade_history_ns.assert_not_awaited()
        first = (await client.call_tool(tool, query)).structuredContent
        assert first is not None
        assert first["lot_size"] == "10"
        assert first["total"] == len(ticks)
        assert first["next_page"]["offset"] == 100
        assert broker.trade_history_ns.await_args is not None
        assert broker.trade_history_ns.await_args.args[1:] == (KEY, NOW - 2, NOW - 1)
        history.event_page.assert_called_once_with(0, 100)
        following = query | {"page": first["next_page"]}
        history.event_page.return_value = (ticks[100:], len(ticks), "a" * 64)
        last = (await client.call_tool(tool, following)).structuredContent
        assert last is not None
        assert last["next_page"] is None
        assert [row["trade_id"] for row in first["trades"] + last["trades"]] == [
            str(i) for i in range(len(ticks))
        ]
        assert (await client.call_tool(tool, following | {"end_ns": str(NOW)})).isError
        history.event_page.return_value = (ticks[100:], len(ticks), "b" * 64)
        assert (await client.call_tool(tool, following)).isError
        history.event_page.return_value = ([], 0, "c" * 64)
        empty = (await client.call_tool(tool, query)).structuredContent
        assert empty is not None
        assert empty["total"] == 0
        assert empty["next_page"] is None
        history.event_page.return_value = (ticks[:1], 1, "d" * 64)
        assert (
            await client.call_tool(tool, query | {"end_ns": str(NOW - 2), "start_ns": str(NOW - 3)})
        ).isError


@pytest.mark.asyncio
async def test_history_trade_cache(feed: tuple[FastMCP, Mock], tmp_path: Path) -> None:
    """
    Keep old trade reads offline and forbid incomplete minute buckets.
    """
    _, broker = feed
    server = FastMCP("cache")
    market.register_market(
        server,
        Catalog(tmp_path / "catalog.jsonl"),
        broker,
        asyncio.Lock(),
        tmp_path,
    )
    history = Mock()
    history.event_page.return_value = ([], 0, "a" * 64)
    broker.trade_history_ns = AsyncMock(return_value=history)
    start = NOW - 1 - 120 * market.MINUTE

    query = {
        "uid": "share",
        "start_ns": str(start),
        "end_ns": str(start + 60 * market.MINUTE),
        "source": "tbank_cache",
    }

    tool = "market.history_trades"
    async with create_connected_server_and_client_session(server) as client:
        for change in [
            {"end_ns": str(start + 60 * market.MINUTE + 1)},
            {"start_ns": str(NOW - 1), "end_ns": str(NOW)},
        ]:
            assert (await client.call_tool(tool, query | change)).isError
        broker.trade_history_ns.assert_not_awaited()
        assert not (await client.call_tool(tool, query)).isError
        assert broker.trade_history_ns.await_args is not None
        assert broker.trade_history_ns.await_args.kwargs == {
            "cache_directory": tmp_path,
            "offline": True,
        }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("family", "board", "route"),
    [
        ("Etfs", "TQBR", ("stock", "shares", "TQBR")),
        ("Etfs", "TQTF", ("stock", "shares", "TQTF")),
        ("Bonds", "TQOB", ("stock", "bonds", "TQOB")),
        ("Bonds", "TQCB", ("stock", "bonds", "TQCB")),
        ("Futures", "SPBFUT", ("futures", "forts", "RFUD")),
        ("Options", "SPBOPT", ("futures", "options", "ROPD")),
        ("Bonds", "TQBR", None),
        ("Currencies", "CETS", None),
        ("Options", "SPBFUT", None),
    ],
)
async def test_history_bars_iss_listing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    family: str,
    board: str,
    route: tuple[str, str, str] | None,
) -> None:
    """
    Preserve board identity and restrict reused derivative tickers to one contract.
    """
    server, broker, provider = _derivative_feed(
        tmp_path,
        monkeypatch,
        family=family,
        ticker="TEST",
        board=board,
        uid="test",
    )
    minute = 60 * 10**9
    end = NOW // minute * minute
    start = end - minute

    query = {
        "uid": "test",
        "interval": "1-MINUTE",
        "source": "moex_iss",
        "start_ns": str(start),
        "end_ns": str(end),
    }

    security = Mock(wraps=market.MoexSecurity)
    monkeypatch.setattr(market, "MoexSecurity", security)
    history = Mock()
    history.replay.return_value = []
    history.to_archive.return_value = ("b" * 64, b"")
    iss = Mock()
    iss.history = AsyncMock(return_value=history)
    monkeypatch.setattr(market, "MoexHistoryClient", Mock(return_value=iss))

    async with create_connected_server_and_client_session(server) as client:
        if route is None:
            assert (await client.call_tool("market.history_bars", query)).isError
            broker.moex_instruments_by_uid.assert_not_awaited()
            security.assert_not_called()
            return

        if family in {"Futures", "Options"}:
            for window in (
                None,
                (start + 1, end, end),
                (start, end - 1, end),
                (start, end, end - 1),
            ):
                provider.derivative_trading_window_ns.return_value = window
                assert (await client.call_tool("market.history_bars", query)).isError
            iss.history.assert_not_awaited()
            provider.derivative_trading_window_ns.return_value = (start, end, end)

        result = await client.call_tool("market.history_bars", query)
        assert not result.isError
        assert result.structuredContent is not None
        assert result.structuredContent["rows"] == []
        assert result.structuredContent["instrument_id"] == f"TEST-{board}.MOEX"
        security.assert_called_with(*route, "TEST")
        iss.history.assert_awaited_once()
        broker.history.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("at", [1_798_646_400_000_000_000, 1_800_000_000_000_000_001])
async def test_indicative_rates(
    at: int,
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Preserve currency, clearing and receipt through the read-only transport.
    """
    server, broker = feed
    client = Mock()
    monkeypatch.setattr(market, "MoexHistoryClient", lambda timeout_secs: client)
    body = (
        b'{"securities":{"columns":["tradedate","tradetime","secid","rate","clearing"],'
        b'"data":[["2026-12-30","19:00:00","USD/RUB",83.00280,"mc"]]},'
        b'"securities.cursor":{"columns":["INDEX","TOTAL","PAGESIZE"],"data":[[0,1,100]]}}'
    )
    day = "2026-12-30"
    rows = MoexIndicativeRate.from_response(body, at, "USD", day, day)
    client.indicative_rates = AsyncMock(return_value=rows)
    method = "derivatives.indicative_rates"
    query = {"base": "USD", "start": day, "end": day}
    async with create_connected_server_and_client_session(server) as session:
        assert (await session.call_tool(method, query | {"base": "../"})).isError
        client.indicative_rates.assert_not_awaited()
        result = await session.call_tool(method, query)
        data = result.structuredContent
        assert data is not None
        assert data["base"] == "USD"
        assert data["quote"] == "RUB"
        (row,) = data["rows"]
        assert row["clearing"] == "mc"
        assert row["rate"] == "83.00280"
        assert row["received_ns"] == str(at)
        assert row["source_sha256"] == rows[0].source_sha256
        assert (await session.call_tool(method, query | {"base": "CNY"})).isError
        client.indicative_rates.side_effect = RuntimeError("private diagnostic")
        result = await session.call_tool(method, query)
        assert result.isError
        assert "private diagnostic" not in str(result.content)
        broker.moex_instruments_by_uid.assert_not_awaited()


@pytest.mark.asyncio
async def test_exchange_contract(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Return exact margin fields without asserting broker identity.
    """
    server, broker = feed
    client = Mock()
    monkeypatch.setattr(market, "MoexHistoryClient", lambda timeout_secs: client)
    body = (
        b'{"securities":{"columns":["SECID","BOARDID","MINSTEP","STEPPRICE","LASTTRADEDATE",'
        b'"LASTDELDATE","IMTIME","INITIALMARGIN"],"data":[["SiH7","RFUD",1,1,"2027-03-18",'
        b'"2027-03-18","2026-12-30 06:50:03",13174.43]]}}'
    )
    received = 1_800_000_000_000_000_001
    row = MoexContractSnapshot.from_response(body, received, "RFUD", "SiH7")
    client.contract_snapshot = AsyncMock(return_value=row)
    method = "derivatives.iss_contract"
    query = {"board": "RFUD", "secid": "SiH7"}
    async with create_connected_server_and_client_session(server) as session:
        for bad in [{"secid": "../other"}, {"board": "SPBFUT"}]:
            assert (await session.call_tool(method, query | bad)).isError

        client.contract_snapshot.assert_not_awaited()
        result = await session.call_tool(method, query)
        data = result.structuredContent
        assert data is not None
        assert not data["broker_verified"]
        assert data["received_ns"] == str(received)
        assert data["source_sha256"] == row.source_sha256
        assert data["initial_margin"] == "13174.43"
        assert data["im_time_moscow"] == "2026-12-30 06:50:03"
        assert data["imbuy"] is None
        assert (await session.call_tool(method, query | {"board": "ROPD"})).isError
        client.contract_snapshot.side_effect = RuntimeError("private diagnostic")
        result = await session.call_tool(method, query)
        assert result.isError
        assert "private diagnostic" not in str(result.content)
        broker.moex_instruments_by_uid.assert_not_awaited()


@pytest.mark.asyncio
async def test_exchange_daily_history(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Keep exchange-only observations separate from UID-bound requests.
    """
    server, broker = feed
    broker.moex_instruments_by_uid.side_effect = RuntimeError("T-Bank HTTP 404")
    client = Mock()
    monkeypatch.setattr(market, "MoexHistoryClient", lambda timeout_secs: client)
    day = "2026-12-29"
    query = {"board": "ROPD", "secid": "SR280CA7", "start": day, "end": day}
    method = "derivatives.iss_history"
    metadata = {"received_ns": NOW, "source_sha256": "a" * 64}

    option = SimpleNamespace(
        secid="SR280CA7",
        rows=[(day, "3.56", "3.51", 100, None, 0, 0)],
        **metadata,
    )

    client.option_history = AsyncMock(return_value=option)

    future = SimpleNamespace(
        secid="USDRUBF",
        rows=[(day, "82", "-0.013", "0", 10)],
        **metadata,
    )

    client.futures_history = AsyncMock(return_value=future)

    async with create_connected_server_and_client_session(server) as session:
        for bad in [{"secid": "../other"}, {"board": "SPBFUT"}, {"start": "yesterday"}]:
            assert (await session.call_tool(method, query | bad)).isError
        client.option_history.assert_not_awaited()
        result = await session.call_tool(method, query)
        data = result.structuredContent
        assert data is not None
        assert not data["broker_verified"]
        assert "uid" not in data
        assert "instrument_id" not in data
        assert data["rows"][0]["traded_close"] is None
        assert data["source_sha256"] == option.source_sha256

        result = await session.call_tool(method, query | {"board": "RFUD", "secid": "USDRUBF"})
        assert result.structuredContent is not None
        assert result.structuredContent["rows"][0]["swap_rate_rub"] == "-0.013"
        assert (await session.call_tool(method, query | {"secid": "OTHER"})).isError
        client.option_history.side_effect = RuntimeError("private diagnostic")
        result = await session.call_tool(method, query)
        assert result.isError
        assert "private diagnostic" not in str(result.content)
        broker.moex_instruments_by_uid.assert_not_awaited()
        result = await session.call_tool("market.current_quotes", {"uids": ["share"]})
        assert result.isError
        assert "Broker listing unavailable" in str(result.content)
        client.option_history.assert_awaited_with("SR280CA7", day, day)


@pytest.mark.asyncio
async def test_history_source_limits(feed: tuple[FastMCP, Mock]) -> None:
    """
    Reject unsupported sources before lookup and cover shifted ten-day windows.
    """
    server, broker = feed
    minute = 60 * 10**9
    start = 1_700_000_040_000_000_000
    history = Mock()
    history.replay.return_value = []
    history.to_archive.return_value = ("e" * 64, b"")
    broker.history = AsyncMock(return_value=history)

    query = {
        "uid": "share",
        "start_ns": str(start),
        "end_ns": str(start + 240 * 60 * minute),
        "interval": "1-HOUR",
    }

    method = "market.history_bars"

    async with create_connected_server_and_client_session(server) as client:
        for bad in [
            {"interval": "4-HOUR", "end_ns": str(start + 244 * 60 * minute)},
            {"interval": "3-HOUR"},
            {"interval": "2-HOUR", "source": "moex_iss"},
            {"interval": "5-MINUTE", "source": "moex_iss", "end_ns": str(start + 5 * minute)},
        ]:
            assert (await client.call_tool(method, query | bad)).isError
        broker.moex_instruments_by_uid.assert_not_awaited()

        for interval in ["1-HOUR", "2-HOUR", "4-HOUR"]:
            result = await client.call_tool(method, query | {"interval": interval})
            assert not result.isError, result.content
            assert broker.history.await_args is not None
            assert broker.history.await_args.kwargs["max_requests"] == 21


@pytest.mark.asyncio
async def test_tqbr_daily_history(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Use the native ISS decoder and preserve decimal strings without a broker lookup.
    """
    from nautilus_trader.adapters.russian import MoexShareHistory

    server, broker = feed
    day = "2026-03-05"

    columns = [
        "BOARDID",
        "SECID",
        "TRADEDATE",
        "TRADE_SESSION_DATE",
        "TRADINGSESSION",
        "OPEN",
        "HIGH",
        "LOW",
        "CLOSE",
        "VOLUME",
        "NUMTRADES",
        "VALUE",
    ]

    raw = json.dumps(
        {
            "history": {
                "columns": columns,
                "data": [
                    [
                        "TQBR",
                        "SBER",
                        day,
                        day,
                        3,
                        311.45,
                        315.8,
                        311.22,
                        314.68,
                        21980101,
                        143132,
                        6901816206.31,
                    ],
                ],
            },
            "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 1, 100]]},
        },
    ).encode()
    page = MoexShareHistory.from_response(raw, NOW, "SBER", day, day)
    client = Mock(share_history=AsyncMock(return_value=page))
    monkeypatch.setattr(market, "MoexHistoryClient", lambda timeout_secs: client)
    query = {"secid": "SBER", "start": day, "end": day}
    method = "market.share_history"

    async with create_connected_server_and_client_session(server) as session:
        assert (await session.call_tool(method, query | {"secid": "../other"})).isError
        client.share_history.assert_not_awaited()
        result = await session.call_tool(method, query)
        data = result.structuredContent
        assert data is not None
        assert data["board"] == "TQBR"
        assert data["trading_session"] == 3
        assert not data["broker_verified"]
        assert data["received_ns"] == str(NOW)
        assert data["source_sha256"] == page.source_sha256
        assert data["rows"][0]["turnover"] == "6901816206.31"
        assert data["rows"][0]["volume"] == "21980101"
        assert data["rows"][0]["close"] == "314.68"
        assert (await session.call_tool(method, query | {"secid": "SBERP"})).isError
        client.share_history.side_effect = RuntimeError("private diagnostic")
        result = await session.call_tool(method, query)
        assert result.isError
        assert "private diagnostic" not in str(result.content)
        broker.moex_instruments_by_uid.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("board", ["RFUD", "ROPD"])
async def test_exchange_listing(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
    board: str,
) -> None:
    """
    Bind optional history to a single native issue and preserve both evidence clocks.
    """
    from nautilus_trader.adapters.russian import MoexFuturesDescription
    from nautilus_trader.adapters.russian import MoexFuturesHistory
    from nautilus_trader.adapters.russian import MoexOptionDescription
    from nautilus_trader.adapters.russian import MoexOptionHistory

    server, broker = feed
    client = Mock()
    monkeypatch.setattr(market, "MoexHistoryClient", Mock(return_value=client))
    day = "2026-12-29"
    columns = ["BOARDID", "SECID", "TRADEDATE", "SETTLEPRICE"]

    terms = {
        "face_unit": "RUB",
        "contract_lot": "10",
        "listed_from": "2026-12-01",
        "first_trade_date": "2026-12-01",
        "last_trade_date": "2027-01-13",
        "last_delivery_date": "2027-01-13",
        "source_sha256": "a" * 64,
        "ts_event": NOW - 10,
        "ts_init": NOW - 10,
    }

    if board == "ROPD":
        secid = "GK80CM7B"

        card = MoexOptionDescription(
            instrument_id=InstrumentId.from_str(f"{secid}-SPBOPT.MOEX"),
            underlying_asset="GMKN",
            option_type="P",
            strike="80",
            is_traded=False,
            listed_till=day,
            expiration_time="19:00:00",
            **terms,
        )

        client.option_description = AsyncMock(return_value=card)
        columns.extend(["THEOR_PRICE", "OPENPOSITION", "CLOSE", "VOLUME", "NUMTRADES"])
        values = [4, 10, 0, 0, 0]
        decoder = MoexOptionHistory.from_response
        query_history = client.option_history = AsyncMock()
    else:
        secid = "SiH7"

        card = MoexFuturesDescription(
            instrument_id=InstrumentId.from_str(f"{secid}-SPBFUT.MOEX"),
            asset_code="Si",
            quotation="RUB per contract",
            **terms,
        )

        client.futures_description = AsyncMock(return_value=card)
        columns.extend(["SWAPRATE", "SWAPRATE_CURR", "OPENPOSITION"])
        values = [None, None, 10]
        decoder = MoexFuturesHistory.from_response
        query_history = client.futures_history = AsyncMock()

    def history(code: str, receipt: int):
        raw = {
            "history": {"columns": columns, "data": [[board, code, day, 3, *values]]},
            "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 1, 100]]},
        }

        return decoder(json.dumps(raw).encode(), receipt, code, day, day)

    item = history(secid, NOW)
    query_history.return_value = item
    method = "derivatives.iss_listing"
    query = {"board": board, "secid": secid}
    window = {"start": day, "end": day}
    async with create_connected_server_and_client_session(server) as session:
        for bad in [{"start": day}, {"end": day}, {"secid": "../other"}, {"board": "TQBR"}]:
            assert (await session.call_tool(method, query | bad)).isError

        result = await session.call_tool(method, query)
        assert not result.isError, result.content
        data = result.structuredContent
        assert data is not None
        assert data["source_sha256"] == card.source_sha256
        assert data["received_ns"] == str(NOW - 10)
        assert not data["broker_verified"]
        assert data["contract_lot"] == "10"
        assert data.get("history") is None
        if board == "ROPD":
            assert data["is_traded"] is False
            assert data["listed_till"] == day
            assert data["strike"] == "80"
            assert data["expiration_time_moscow"] == "19:00:00"
            invalid = query | window | {"end": "2026-12-30"}
            assert (await session.call_tool(method, invalid)).isError
        else:
            assert data["asset_code"] == "Si"
            assert data.get("is_traded") is None

        query_history.assert_not_awaited()
        result = await session.call_tool(method, query | window)
        assert not result.isError, result.content
        data = result.structuredContent
        assert data is not None
        assert data["history"]["received_ns"] == str(NOW)
        assert data["history"]["source_sha256"] == item.source_sha256
        assert data["history"]["rows"][0]["trade_date"] == day

        for invalid_page in [history("OTHER", NOW), history(secid, NOW + 1)]:
            query_history.return_value = invalid_page
            assert (await session.call_tool(method, query | window)).isError
        query_history.side_effect = RuntimeError("private diagnostic")
        failure = await session.call_tool(method, query | window)
        assert failure.isError
        assert "private diagnostic" not in str(failure.content)
        broker.moex_instruments_by_uid.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("board", ["RFUD", "ROPD"])
async def test_issue_candles_without_broker(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
    board: str,
) -> None:
    """
    Only deliver candles within one visible exchange issue, even for an inactive option.
    """
    from nautilus_trader.adapters.russian import MoexFuturesDescription
    from nautilus_trader.adapters.russian import MoexOptionDescription

    server, broker = feed
    client = Mock()
    monkeypatch.setattr(market, "MoexHistoryClient", Mock(return_value=client))

    terms = {
        "face_unit": "RUB",
        "contract_lot": "10",
        "listed_from": "2026-12-01",
        "first_trade_date": "2026-12-01",
        "last_trade_date": "2027-01-13",
        "last_delivery_date": "2027-01-13",
        "source_sha256": "a" * 64,
        "ts_event": NOW - 10,
        "ts_init": NOW - 10,
    }

    if board == "ROPD":
        secid = "CR12.3CA7"
        key = InstrumentId.from_str(f"{secid}-SPBOPT.MOEX")

        card = MoexOptionDescription(
            instrument_id=key,
            underlying_asset="CNY",
            option_type="C",
            strike="12.3",
            is_traded=False,
            listed_till="2026-12-29",
            expiration_time="19:00:00",
            **terms,
        )

        client.option_description = AsyncMock(return_value=card)
    else:
        secid = "SiH7"
        key = InstrumentId.from_str(f"{secid}-SPBFUT.MOEX")

        card = MoexFuturesDescription(
            instrument_id=key,
            asset_code="Si",
            quotation="RUB per contract",
            **terms,
        )

        client.futures_description = AsyncMock(return_value=card)

    method = "derivatives.iss_bars"
    end = 1_798_538_400_000_000_000
    hour = 3600 * 10**9

    query = {
        "board": board,
        "secid": secid,
        "interval": "1-HOUR",
        "start_ns": str(end - hour),
        "end_ns": str(end),
    }

    history = Mock()
    kind = BarType.from_str(f"{key}-1-HOUR-LAST-EXTERNAL")
    bar = Bar(kind, BID, ASK, BID, ASK, SIZE, end, NOW)
    history.replay.return_value = [bar]
    history.to_archive.return_value = ("b" * 64, b"")
    client.history = AsyncMock(return_value=history)
    async with create_connected_server_and_client_session(server) as session:
        for bad in [
            {"secid": "OTHER"},
            {"interval": "5-MINUTE"},
            {"start_ns": str(end - 241 * hour)},
            {"start_ns": str(end - 800 * hour), "end_ns": str(end - 799 * hour)},
            {"start_ns": str(end - hour + 1)},
            {"end_ns": str(NOW + 1)},
        ]:
            assert (await session.call_tool(method, query | bad)).isError
        client.history.assert_not_awaited()
        result = await session.call_tool(method, query)
        assert not result.isError, result.content
        data = result.structuredContent
        assert data is not None
        assert data["archive_sha256"] == "b" * 64
        assert data["listing"]["source_sha256"] == card.source_sha256
        assert data["listing"]["broker_verified"] is False
        assert data["rows"][0]["close"] == str(ASK)
        assert data["rows"][0]["ts_init"] == str(NOW)

        window = {"secid": secid, "start_ns": str(end - 2 * hour), "end_ns": str(end)}

        batch = {
            "board": board,
            "interval": "1-HOUR",
            "windows": [window, window | {"secid": "OTHER"}],
        }

        method_batch = "derivatives.iss_summary"
        for invalid in [
            [window, window],
            [window | {"start_ns": str(end - (366 * 24 + 1) * hour)}],
        ]:
            assert (await session.call_tool(method_batch, batch | {"windows": invalid})).isError
        intraday = batch | {
            "interval": "1-MINUTE",
            "windows": [window | {"start_ns": str(end - 745 * 60 * 10**9)}],
        }
        assert (await session.call_tool(method_batch, intraday)).isError
        client.history.assert_awaited_once()
        first = Bar(kind, BID, ASK, BID, BID, SIZE, end - hour, NOW)
        history.replay.return_value = [first, bar]
        summary = await session.call_tool(method_batch, batch)
        assert not summary.isError, summary.content
        assert summary.structuredContent is not None
        good, bad = summary.structuredContent["results"]
        assert good["bars"] == 2
        assert good["first_ns"] == str(end - hour)
        assert good["last_ns"] == str(end)
        assert good["volume"] == "20"
        assert good["open"] == good["low"] == str(BID)
        assert good["high"] == good["close"] == str(ASK)
        assert good["archive_sha256"] == data["archive_sha256"]
        assert "rows" not in good
        assert bad["status"] == "unavailable"
        assert bad["secid"] == "OTHER"
        automatic = await session.call_tool(method_batch, batch | {"windows": [secid, "OTHER"]})
        assert automatic.structuredContent is not None
        resolved, missing = automatic.structuredContent["results"]
        assert resolved["bars"] == 2
        assert resolved["window_start_ns"] == str(1_796_072_400 * 10**9)
        assert resolved["window_end_ns"] == str(
            (1_798_578_000 if board == "ROPD" else 1_799_874_000) * 10**9,
        )
        assert missing["status"] == "unavailable"

        for invalid_codes in [[secid, secid], ["bad code"], ["RFUD/OTHER"]]:
            assert (
                await session.call_tool(method_batch, batch | {"windows": invalid_codes})
            ).isError
        history.replay.return_value = []
        empty_batch = await session.call_tool(method_batch, batch)
        assert empty_batch.structuredContent is not None
        assert empty_batch.structuredContent["results"][0]["status"] == "empty"

        for records in [
            [bar, bar],
            [Bar(kind, BID, ASK, BID, ASK, SIZE, end - hour, NOW)],
            [Bar(kind, BID, ASK, BID, ASK, SIZE, end, NOW + 1)],
            [Bar(kind, BID, ASK, BID, ASK, SIZE, end, NOW - 11)],
        ]:
            history.replay.return_value = records
            assert (await session.call_tool(method, query)).isError
        history.replay.return_value = []
        empty = await session.call_tool(method, query)
        assert empty.structuredContent is not None
        assert empty.structuredContent["rows"] == []
        client.history.side_effect = RuntimeError("private diagnostic")
        failure = await session.call_tool(method, query)
        assert failure.isError
        assert "private diagnostic" not in str(failure.content)
        broker.moex_instruments_by_uid.assert_not_awaited()


@pytest.mark.asyncio
async def test_missing_option_status_is_not_a_permission(
    feed: tuple[FastMCP, Mock],
    tmp_path: Path,
) -> None:
    """
    Distinguish an omitted option from a closed or tradable instrument.
    """
    _, broker = feed
    path = tmp_path / "catalog.jsonl"
    row = json.loads(path.read_text().splitlines()[0])
    options = [
        row
        | {
            "family": "Options",
            "board": "SPBOPT",
            "ticker": f"SR{i}",
            "uid": f"opt{i}",
            "native_id": f"SR{i}-SPBOPT.MOEX",
            "broker_lot": 1,
        }
        for i in range(4)
    ]
    path.write_text("\n".join(map(json.dumps, options)), encoding="utf-8")
    server = FastMCP()
    market.register_market(server, Catalog(path), broker, asyncio.Lock())
    broker.trading_status_snapshot = AsyncMock(return_value=[None] * 4)
    args = {"uids": [r["uid"] for r in options]}
    async with create_connected_server_and_client_session(server) as client:
        batch = await client.call_tool("market.batch_status", args)
        assert not batch.isError, batch.content
        assert batch.structuredContent is not None
        statuses = batch.structuredContent["result"]
        assert [r["uid"] for r in statuses] == args["uids"]
        assert all(
            not r["status_available"]
            and r["observed_at_ns"] is None
            and r["is_trading"] is None
            and not r["api_trading"]
            for r in statuses
        )
        assert (await client.call_tool("market.batch_status", {"uids": ["opt0", "opt0"]})).isError
    broker.moex_instruments_by_uid.assert_not_awaited()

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
Exercise sandbox subscription boundaries with local fixtures and disconnected nodes.
"""

import asyncio
import json
import threading
import time
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import recording
from nautilus_mcp import subscriptions
from nautilus_mcp.native_run import execute
from nautilus_mcp.research_data import DataSelection
from nautilus_mcp.research_data import resolve_data
from nautilus_mcp.research_data import snapshot_data
from nautilus_mcp.research_window import snapshot_window
from nautilus_mcp.server import Catalog
from nautilus_mcp.subscriptions import _Collector
from nautilus_mcp.subscriptions import _Request
from nautilus_mcp.subscriptions import register_subscriptions
from pydantic import SecretStr

from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.common import Environment
from nautilus_trader.common import LoggerConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.model import AggressorSide
from nautilus_trader.model import Bar
from nautilus_trader.model import BookOrder
from nautilus_trader.model import BookType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import MarketStatusAction
from nautilus_trader.model import OrderBookDepth
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TradeId
from nautilus_trader.model import TraderId
from nautilus_trader.model import TradeTick
from nautilus_trader.persistence import ParquetDataCatalog
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


KEY = InstrumentId.from_str("SBER-TQBR.MOEX")
BID = Price.from_str("99.000000001")
ASK = Price.from_str("99.000000002")
SIZE = Quantity.from_int(10)
TOOL = "market.subscriptions"
REQUEST = {"uid": "share", "limit": 1, "duration_seconds": 1}
type Feed = tuple[FastMCP, Mock, asyncio.Lock]


@pytest.fixture
def provider() -> TBankInstrumentProvider:
    """
    Prepare a one-listing native provider without discovery calls.
    """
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

    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([share]), time.time_ns())
    return provider


@pytest.fixture
def feed(tmp_path: Path, provider: TBankInstrumentProvider) -> Feed:
    """
    Attach a local catalog to a stub discovery client.
    """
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

    invalid = row | {
        "uid": "invalid",
        "native_id": "OTHER.MOEX",
        "exact_native_grid": False,
    }
    path = tmp_path / "catalog.jsonl"
    path.write_text("\n".join(map(json.dumps, [row, invalid])), encoding="utf-8")
    secret = tmp_path / "credentials"
    secret.write_text("test-only", encoding="utf-8")
    client = Mock(spec=TBankHistoryClient)
    client.with_direct_lookups.return_value = client
    client.moex_instruments_by_uid = AsyncMock(return_value=provider)
    server = FastMCP()
    lock = asyncio.Lock()
    register_subscriptions(server, Catalog(path), client, lock, secret)
    return server, client, lock


def _offline_node(actor: _Collector) -> LiveNode:
    # No data or execution factory can connect during an offline lifecycle test.
    return (
        LiveNode.builder("OFFLINE-MARKET", TraderId("MCP-001"), Environment.SANDBOX)
        .with_logging(LoggerConfig(bypass_logging=True))
        .with_reconciliation(reconciliation=False)
        .with_delay_post_stop_secs(0)
        .build()
    )


def test_node_setup(provider: TBankInstrumentProvider) -> None:
    """
    Build the real data factory for all three channels without connecting.
    """
    for channel in ("bars", "trades", "quotes"):
        request = _Request("share", channel, 1, 1, provider.snapshot_json(), SecretStr("test-only"))
        actor = _Collector(request)
        node = subscriptions._node(actor)
        try:
            assert node.environment == Environment.SANDBOX
            node.add_actor(actor)
        finally:
            node.dispose()
            del node


def _emit(actor: _Collector) -> None:
    now = time.time_ns()
    if actor.bar_type is not None:
        actor.on_bar(Bar(actor.bar_type, BID, ASK, BID, ASK, SIZE, now - 1, now))
    elif actor.request.channel == "quotes":
        actor.on_quote(QuoteTick(KEY, BID, ASK, SIZE, SIZE, now - 1, now))
    else:
        actor.on_trade(
            TradeTick(KEY, BID, SIZE, AggressorSide.BUY, TradeId("print-1"), now - 1, now),
        )


@pytest.mark.asyncio
async def test_exact_sample_and_restart(feed: Feed, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Deliver synthetic native events through repeated hosted actor lifecycles.
    """
    server, client, lock = feed
    start = _Collector.on_start
    owner = threading.get_ident()

    def emit(actor: _Collector) -> None:
        assert threading.get_ident() != owner
        start(actor)
        _emit(actor)
        _emit(actor)

    monkeypatch.setattr(subscriptions, "_node", _offline_node)
    monkeypatch.setattr(_Collector, "on_start", emit)
    async with create_connected_server_and_client_session(server) as session:
        for channel, field in [
            ("bars", "open"),
            ("trades", "price"),
            ("quotes", "bid_price"),
        ]:
            result = await session.call_tool(TOOL, REQUEST | {"channel": channel})
            assert result.structuredContent is not None, result
            data = result.structuredContent
            assert data["channel"] == channel
            assert data["instrument_id"] == str(KEY)
            assert data["stop_reason"] == "limit"
            assert len(data["observations"]) == 1
            event = data["observations"][0]
            assert event[field] == "99.000000001"
            assert int(event["ts_event"]) + 1 == int(event["ts_init"])
            assert "test-only" not in str(result)
            assert not lock.locked()
        client.moex_instruments_by_uid.assert_awaited_with(["share"])


@pytest.mark.asyncio
async def test_timeout(feed: Feed, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Report an empty observation window without implying trading inactivity.
    """
    server, _, _ = feed
    monkeypatch.setattr(subscriptions, "_node", _offline_node)
    async with create_connected_server_and_client_session(server) as session:
        result = await session.call_tool(TOOL, REQUEST)
    assert result.structuredContent is not None, result
    assert result.structuredContent["stop_reason"] == "timeout"
    assert result.structuredContent["observations"] == []


@pytest.mark.asyncio
async def test_scope_and_budget(feed: Feed) -> None:
    """
    Reject malformed or unauthorized calls before discovery.
    """
    server, client, lock = feed
    async with create_connected_server_and_client_session(server) as session:
        for override in [
            {"uid": "missing"},
            {"uid": "invalid"},
            {"channel": "other"},
            {"duration_seconds": 0},
            {"duration_seconds": 61},
            {"limit": 0},
            {"limit": 101},
            {"limit": True},
        ]:
            assert (await session.call_tool(TOOL, REQUEST | override)).isError
        async with lock:
            assert (await session.call_tool(TOOL, REQUEST)).isError
    client.moex_instruments_by_uid.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancellation_releases_worker(
    provider: TBankInstrumentProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Stop a hosted node before propagating cancellation and allow immediate reuse.
    """
    started = threading.Event()
    stopped = threading.Event()
    start = _Collector.on_start
    stop = _Collector.on_stop

    def begin(actor: _Collector) -> None:
        start(actor)
        started.set()

    def end(actor: _Collector) -> None:
        stop(actor)
        stopped.set()

    monkeypatch.setattr(subscriptions, "_node", _offline_node)
    monkeypatch.setattr(_Collector, "on_start", begin)
    monkeypatch.setattr(_Collector, "on_stop", end)
    request = _Request("share", "quotes", 60, 1, provider.snapshot_json(), SecretStr("test-only"))
    running = asyncio.create_task(subscriptions._stream(request))
    try:
        assert await asyncio.to_thread(started.wait, 3)
    finally:
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(running, 3)
    assert stopped.is_set()
    node = _offline_node(_Collector(request))
    node.dispose()


@pytest.mark.asyncio
async def test_stale_and_foreign_events(
    feed: Feed,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Discard a failed sample entirely and release the node on the original thread.
    """
    server, _, _ = feed
    start = _Collector.on_start
    monkeypatch.setattr(subscriptions, "_node", _offline_node)

    def wrong(actor: _Collector) -> None:
        start(actor)
        now = time.time_ns()
        other = InstrumentId.from_str("OTHER-TQBR.MOEX")
        actor.on_quote(QuoteTick(other, BID, ASK, SIZE, SIZE, now - 1, now))

    def stale(actor: _Collector) -> None:
        start(actor)
        now = time.time_ns()
        actor.on_quote(QuoteTick(KEY, BID, ASK, SIZE, SIZE, now - 61_000_000_000, now))

    def failed_start(actor: _Collector) -> None:
        raise RuntimeError("test-only")

    def ok(actor: _Collector) -> None:
        start(actor)
        _emit(actor)

    args = REQUEST | {"channel": "quotes"}
    async with create_connected_server_and_client_session(server) as session:
        for fail in (wrong, stale, failed_start):
            monkeypatch.setattr(_Collector, "on_start", fail)
            result = await session.call_tool(TOOL, args)
            assert result.isError
            assert "test-only" not in str(result)
        monkeypatch.setattr(_Collector, "on_start", ok)
        assert not (await session.call_tool(TOOL, args)).isError


@pytest.mark.asyncio
async def test_private_errors_and_busy_stream(
    feed: Feed,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Serialize streams while leaving snapshot access free and sanitize worker errors.
    """
    server, client, lock = feed
    ready = threading.Event()
    release = threading.Event()

    def fail(actor: _Collector) -> LiveNode:
        ready.set()
        release.wait(3)
        raise RuntimeError(f"/secret/path {actor.request.token.get_secret_value()}")

    monkeypatch.setattr(subscriptions, "_node", fail)
    async with create_connected_server_and_client_session(server) as session:
        pending = asyncio.create_task(session.call_tool(TOOL, REQUEST))
        try:
            assert await asyncio.to_thread(ready.wait, 2)
            assert not lock.locked()
            assert (await session.call_tool(TOOL, REQUEST)).isError
        finally:
            release.set()
        result = await pending
        assert result.isError
        assert "test-only" not in str(result)
        assert "/secret/path" not in str(result)
        client.moex_instruments_by_uid.assert_awaited_once()


def test_explicit_tbank_routing(
    provider: TBankInstrumentProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Avoid implicit venue routing for clients that require an explicit ID.
    """
    from nautilus_trader.adapters.russian import TBANK_CLIENT_ID

    for channel in ("quotes", "trades", "bars"):
        request = _Request("share", channel, 1, 1, provider.snapshot_json(), SecretStr("test-only"))
        actor = _Collector(request)
        start = Mock()
        stop = Mock()
        monkeypatch.setattr(_Collector, f"subscribe_{channel}", start)
        monkeypatch.setattr(_Collector, f"unsubscribe_{channel}", stop)
        actor.on_start()
        actor.on_stop()
        target = actor.bar_type if channel == "bars" else actor.instrument
        start.assert_called_once_with(target, client_id=TBANK_CLIENT_ID)
        stop.assert_called_once_with(target, client_id=TBANK_CLIENT_ID)


def _depth(key: InstrumentId, ns: int) -> OrderBookDepth:
    return OrderBookDepth(
        key,
        [BookOrder(OrderSide.BUY, BID, SIZE, 0)],
        [BookOrder(OrderSide.SELL, ASK, SIZE, 0)],
        [1],
        [2],
        0,
        1,
        ns - 1,
        ns,
    )


def test_record_depth_publication(tmp_path: Path, share_definition: dict) -> None:
    """
    Recover exact two-sided quotes from recorded native depth across flushes.
    """
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    key = shares[0].id

    state = {
        "series": {str(key): {"depth": 0, "quotes": 0, "last_ns": "0", "max_gap_ns": "0"}},
        "limit": 10,
    }

    actor = recording._DepthRecorder([key], tmp_path, state)
    actor.catalog.write_instruments(shares)
    now = time.time_ns()
    actor.on_book_depth(_depth(key, now - 100))
    actor.flush()
    actor.on_book_depth(_depth(key, now))
    actor.publish(tmp_path / "jobs.db")
    assert state["status"] == "published"
    assert state["series"][str(key)]["max_gap_ns"] == "100"
    root = tmp_path / "catalog-revisions" / state["data"]["catalog_revision"]
    catalog = ParquetDataCatalog(str(root))
    assert len(catalog.query_order_book_depths([str(key)])) == 2
    assert [(q.ts_init, q.bid_price, q.ask_price) for q in catalog.query_quotes([str(key)])] == [
        (now - 100, BID, ASK),
        (now, BID, ASK),
    ]
    actor.on_book_depth(_depth(key, now))
    assert actor.failed


@pytest.mark.asyncio
async def test_record_stop_empty_stream(
    feed: Feed,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Stopping at startup never publishes empty data or duplicates a stream.
    """
    _, client, lock = feed
    server = FastMCP()
    monkeypatch.setattr(
        subscriptions,
        "_data_node",
        lambda *_: (Mock(), Mock(book_stream_status_json=Mock(return_value="{}"))),
    )

    async def wait_for_stop(node, actor, stop):
        while not stop.is_set():
            await asyncio.sleep(0.01)

    monkeypatch.setattr(recording, "_observe", wait_for_stop)
    register_subscriptions(
        server,
        Catalog(tmp_path / "catalog.jsonl"),
        client,
        lock,
        tmp_path / "credentials",
        jobs=tmp_path / "jobs.db",
    )
    async with create_connected_server_and_client_session(server) as session:
        args = {"uids": ["share"], "idempotency_key": "one"}
        first = await session.call_tool("market.record_start", args)
        assert not first.isError, first.content
        pin = {"record_id": first.structuredContent["record_id"]}
        assert (await session.call_tool("market.record_start", args)).structuredContent[
            "record_id"
        ] == pin["record_id"]
        assert (await session.call_tool("market.record_start", args | {"limit": 99})).isError
        assert (
            await session.call_tool("market.record_start", args | {"idempotency_key": "two"})
        ).isError
        assert (await session.call_tool("market.record_status", pin | {"wait_seconds": 21})).isError
        waiting = asyncio.create_task(
            session.call_tool("market.record_status", pin | {"wait_seconds": 3}),
        )
        await asyncio.sleep(0.05)
        assert not waiting.done()
        await session.call_tool("market.record_stop", pin)
        stopped = await waiting
        assert stopped.structuredContent is not None
        assert stopped.structuredContent["status"] == "empty"

        for _ in range(100):
            out = (await session.call_tool("market.record_status", pin)).structuredContent
            if out["status"] == "empty":
                break
            await asyncio.sleep(0.01)
        assert out["status"] == "empty"
        assert "data" not in out


@pytest.mark.asyncio
@pytest.mark.parametrize("corrupt", [True, False])
async def test_record_recovery(tmp_path: Path, share_definition: dict, *, corrupt: bool) -> None:
    """
    Exclude a torn final flush and reject damaged committed data after restart.
    """
    jobs = tmp_path / "jobs.db"
    service = recording._Recording(jobs, Mock(), SecretStr("test-only"), Mock(), remote=False)
    record_id = "a" * 32
    root = service.directory(record_id)
    root.mkdir(parents=True)
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    key = shares[0].id

    state = {
        "status": "running",
        "record_id": record_id,
        "series": {str(key): {"depth": 0, "quotes": 0, "last_ns": "0", "max_gap_ns": "0"}},
        "limit": 10,
    }

    actor = recording._DepthRecorder([key], root, state)
    actor.catalog.write_instruments(shares)
    now = time.time_ns()
    for ts in (now - 200, now - 100):
        actor.on_book_depth(_depth(key, ts))
        actor.flush()
    actor.on_book_depth(_depth(key, now))
    recording._save(root, state)
    actor.catalog.write_order_book_depths([_depth(key, now)])
    status = await service.record_status(record_id)
    assert status["status"] == "interrupted"
    assert status["checkpoint_available"]
    assert status["series"][str(key)]["depth"] == 3

    if corrupt:
        (root / "capture" / next(iter(actor.files))).write_bytes(b"corrupt")
        with pytest.raises(ValueError, match="Cannot verify"):
            await service.record_stop(record_id)
        assert not (tmp_path / "catalog-revisions").exists()
        return
    result = await service.record_stop(record_id)
    assert result["status"] == "published"
    assert result["recovered"]
    assert result["checkpoint_depth"] == 2
    assert result["series"][str(key)]["depth"] == 2
    assert await service.record_stop(record_id) == result

    catalog = ParquetDataCatalog(
        str(tmp_path / "catalog-revisions" / result["data"]["catalog_revision"]),
    )

    assert [row.ts_init for row in catalog.query_order_book_depths([str(key)])] == [
        now - 200,
        now - 100,
    ]
    assert len(catalog.query_quotes([str(key)])) == 2


@pytest.mark.parametrize("offset", [50, 300])
def test_record_joint_trades(tmp_path: Path, share_definition: dict, offset: int) -> None:
    """
    Preserve both independent histories even when the feeds never overlap.
    """
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    key = shares[0].id

    state = {
        "series": {str(key): {"depth": 0, "quotes": 0, "last_ns": "0", "max_gap_ns": "0"}},
        "limit": 3,
    }

    actor = recording._DepthRecorder([key], tmp_path, state)
    actor.catalog.write_instruments(shares)
    start = time.time_ns() - 1000
    event = start - 20
    actor.on_book_depth(_depth(key, start))
    actor.flush()
    if offset > 200:
        actor.on_book_depth(_depth(key, start + 200))

    for index in range(2):
        actor.on_trade(
            TradeTick(
                key,
                BID,
                SIZE,
                AggressorSide.BUY,
                TradeId(f"print-{index}"),
                event,
                start + offset + index,
            ),
        )
        actor.flush()

    if offset < 200:
        actor.on_book_depth(_depth(key, start + offset))
        actor.on_book_depth(_depth(key, start + 200))
    jobs = tmp_path / "jobs.db"
    actor.publish(jobs)
    assert state["status"] == "published"
    assert state["checkpoint_depth"] == (3 if offset < 200 else 2)
    assert state["checkpoint_trades"] == 2
    assert state["series"][str(key)]["max_trade_gap_ns"] == "1"
    assert state["data"]["start_ns"] == str(start)
    assert state["data"]["end_ns"] == str(start + 200)
    assert len(state["streams"]) == 3
    root = tmp_path / "catalog-revisions" / state["data"]["catalog_revision"]
    for stream in state["streams"]:
        resolve_data(root, DataSelection.model_validate(stream), {str(key)})

    if offset > 200:
        assert state["joint_data"] is None
    else:
        selection = DataSelection.model_validate(state["joint_data"])
        assert {item.kind for item in selection.series} == {"trades", "depth", "quotes"}
        assert selection.start_ns == str(start + offset)
        assert selection.end_ns == str(start + offset + 1)
        data = resolve_data(root, selection, {str(key)})
        target = tmp_path / "worker"
        target.mkdir()
        snapshot_data(root, data, target)
        root = target
    catalog = ParquetDataCatalog(str(root))
    assert [
        (str(row.trade_id), row.ts_event, row.ts_init) for row in catalog.query_trades([str(key)])
    ] == [(f"print-{i}", event, start + offset + i) for i in range(2)]


def test_sparse_pair_publishes_separate_streams(tmp_path: Path, share_definition: dict) -> None:
    """
    Overlapping file bounds do not imply overlapping receipts.
    """
    other = {
        **share_definition,
        "ticker": "AFLT",
        "uid": "aflt",
        "positionUid": "aflt-pos",
        "isin": "RU0009062285",
    }

    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition, other]), 1)
    keys = [share.id for share in shares]
    state = {"series": {str(k): recording._empty_series() for k in keys}, "limit": 10}
    actor = recording._DepthRecorder(keys, tmp_path, state)
    actor.catalog.write_instruments(shares)
    start = time.time_ns() - 100
    for leg, offset in [(0, 0), (0, 10), (1, 20), (1, 30), (0, 40)]:
        actor.on_book_depth(_depth(keys[leg], start + offset))
    actor.publish(tmp_path / "jobs.db")
    assert state["status"] == "incomplete"
    assert "data" not in state
    assert len(state["streams"]) == 4
    assert recording._coverage(state)["no_common_depth"] is True
    for stream in state["streams"]:
        root = tmp_path / "catalog-revisions" / stream["catalog_revision"]
        resolve_data(root, DataSelection.model_validate(stream), set(map(str, keys)))


def test_record_trade_only_recovery(tmp_path: Path, share_definition: dict) -> None:
    """
    Recover a trade-only checkpoint without claiming complete book coverage.
    """
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    key = shares[0].id

    state = {
        "series": {str(key): {"depth": 0, "quotes": 0, "last_ns": "0", "max_gap_ns": "0"}},
        "limit": 1,
    }

    actor = recording._DepthRecorder([key], tmp_path, state)
    actor.catalog.write_instruments(shares)
    now = time.time_ns()
    actor.on_trade(
        TradeTick(key, BID, SIZE, AggressorSide.BUY, TradeId("print-1"), now - 2, now - 1),
    )
    assert actor.at_limit()
    actor.on_book_depth(_depth(key, now))
    actor.flush()
    jobs = tmp_path / "jobs.db"
    recording._recover(tmp_path, jobs)
    result = json.loads((tmp_path / "status.json").read_bytes())
    assert result["status"] == "incomplete"
    assert result["checkpoint_trades"] == 1
    assert result["checkpoint_depth"] == 0
    assert "data" not in result
    assert len(result["streams"]) == 1
    selection = DataSelection.model_validate(result["streams"][0])
    root = tmp_path / "catalog-revisions" / selection.catalog_revision
    resolve_data(root, selection, {str(key)})
    recording._recover(tmp_path, jobs)
    next(root.rglob("*.parquet")).write_bytes(b"damaged")
    with pytest.raises(ValueError, match="differs from checkpoint"):
        recording._recover(tmp_path, jobs)


@pytest.mark.asyncio
@pytest.mark.parametrize("stream_returns", [False, True])
async def test_record_rest_isolation(
    tmp_path: Path,
    share_definition: dict,
    *,
    stream_returns: bool,
) -> None:
    """
    Recover only verified snapshots and never publish them in the exchange panel.
    """
    provider, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    key = shares[0].id
    jobs = tmp_path / "jobs.db"

    state = {
        "series": {str(key): recording._empty_series()},
        "status": "running",
        "limit": 10,
    }

    actor = recording._DepthRecorder([key], tmp_path, state)
    client = Mock(spec=TBankHistoryClient)
    fallback = recording._Fallback(actor, provider, client)
    actor.fallback = fallback
    actor.catalog.write_instruments(shares)
    fallback.capture.catalog.write_instruments(shares)
    actor.last_stream[key] = time.monotonic() - 10
    recording._save(tmp_path, state)
    now = time.time_ns()

    client.order_book_depth = AsyncMock(
        side_effect=[
            RuntimeError("secret-token"),
            _depth(key, now - 90_000_000_000),
            _depth(key, now - 500),
            _depth(key, now - 500),
            _depth(key, now - 400),
        ],
    )

    await fallback.sample(actor, key)
    row = state["fallback"]["series"][str(key)]
    assert row["last_error"] == "snapshot_unavailable"
    assert "secret-token" not in json.dumps(state)
    await fallback.sample(actor, key)
    assert row["last_error"] == "invalid_or_stale_snapshot"
    await fallback.sample(actor, key)
    fallback.capture.flush()
    await fallback.sample(actor, key)
    await fallback.sample(actor, key)
    assert row["depth"] == 2
    assert row["unchanged_or_older"] == 1
    assert state["series"][str(key)]["depth"] == 0
    if stream_returns:
        actor.on_book_depth(_depth(key, now - 200))
        actor.flush()
    recording._recover(tmp_path, jobs)
    recovered = json.loads((tmp_path / "status.json").read_bytes())
    assert recovered["recovered"]
    assert recovered["fallback"]["checkpoint_depth"] == 1
    assert recovered["data_source"] == ("tbank_exchange_stream" if stream_returns else "tbank_rest")
    actor.publish(jobs)
    assert row["requests"] == 5
    assert row["last_outcome"] == "recorded"
    assert row["outcomes"] == {
        "snapshot_unavailable": 1,
        "invalid_or_stale_snapshot": 1,
        "unchanged_or_older": 1,
        "recorded": 2,
    }
    assert state["fallback"]["source"] == "tbank_rest"
    assert recording._coverage(state)["rest"]["depth_available"] is True
    assert ("depth_data" in state) is stream_returns
    if stream_returns:
        revision = state["depth_data"]["catalog_revision"]
        assert revision != state["fallback"]["depth_data"]["catalog_revision"]
    assert state["fallback"]["checkpoint_depth"] == 2
    assert state["status"] == "published"
    assert state["stream_status"] == ("published" if stream_returns else "empty")
    assert state["data_source"] == recovered["data_source"]
    root = tmp_path / "catalog-revisions"
    stream = ParquetDataCatalog(str(root / state["data"]["catalog_revision"]))
    rest = ParquetDataCatalog(str(root / state["fallback"]["data"]["catalog_revision"]))
    assert [r.ts_init for r in rest.query_quotes([str(key)])] == [now - 500, now - 400]
    assert [r.ts_init for r in stream.query_quotes([str(key)])] == (
        [now - 200] if stream_returns else [now - 500, now - 400]
    )


@pytest.mark.asyncio
async def test_record_stream_preempts_pending_rest(
    tmp_path: Path,
    provider: TBankInstrumentProvider,
) -> None:
    """
    Discard a pending REST response after a live exchange update.
    """
    state = {"series": {str(KEY): recording._empty_series()}, "limit": 5}
    actor = recording._DepthRecorder([KEY], tmp_path, state)
    client = Mock(spec=TBankHistoryClient)
    actor.last_stream[KEY] = time.monotonic() - 10

    async def snapshot(*args: object, **kwargs: object) -> OrderBookDepth:
        now = time.time_ns()
        actor.on_book_depth(_depth(KEY, now - 1))
        return _depth(KEY, now)

    client.order_book_depth = AsyncMock(side_effect=snapshot)
    actor.fallback = recording._Fallback(actor, provider, client)
    await actor.fallback.sample(actor, KEY)
    assert actor.count == 1
    assert actor.fallback.capture.count == 0
    assert not actor.quiet(KEY, time.monotonic())


def test_direct_exchange_feed(tmp_path: Path, share_definition: dict) -> None:
    """
    Forward fresh exchange depth only, preserve other sessions and stop on unlink.
    """
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    key = shares[0].id
    state = {"series": {str(key): recording._empty_series()}, "limit": 5}
    actor = recording._DepthRecorder([key], tmp_path, state)
    client = Mock(keys=[key])
    client.cache.instrument.return_value = shares[0]
    client.cache.instrument_status.return_value = None
    feed = tmp_path / "feed"
    feed.touch()
    link = tmp_path / "paper-a.ndjson"
    link.hardlink_to(feed)
    actor.feeds.update(10, client)
    client.subscribe_instrument_status.assert_not_called()
    first = time.time_ns()
    actor.on_book_depth(_depth(key, first))
    other = tmp_path / "other"
    other.touch()
    (tmp_path / "paper-b.ndjson").hardlink_to(other)
    actor.feeds.update(12, client)
    assert [next(iter(json.loads(line))) for line in feed.read_bytes().splitlines()] == [
        "listings",
        "beat",
        "quote",
        "beat",
    ]
    assert [next(iter(json.loads(line))) for line in other.read_bytes().splitlines()] == [
        "listings",
        "beat",
    ]
    link.unlink()
    actor.on_book_depth(_depth(key, time.time_ns()))
    assert not link.exists()
    assert len(feed.read_bytes().splitlines()) == 4
    assert len(other.read_bytes().splitlines()) == 3
    actor.diagnostics()
    reads = state["paper_feeds"]
    assert reads["attached"] == 2
    assert reads["active"] == 1
    assert reads["quote_writes"] == 2
    assert reads["depth_writes"] == 2
    header, _, update, _ = (json.loads(line) for line in feed.read_bytes().splitlines())
    assert header["book_type"] == "L2_MBP"
    assert update["depth"] == _depth(key, first).to_dict()
    assert int(reads["last_quote_write_ns"]) >= first
    assert reads["last_error"] is None
    with other.open("r+b") as output:
        output.truncate(128 * 1024**2 - 1)
    actor.feeds.send({"beat": time.time_ns()})
    actor.diagnostics()
    assert state["paper_feeds"]["last_error"] == "feed_limit"
    assert state["paper_feeds"]["active"] == 0
    assert other.stat().st_size == 128 * 1024**2 - 1


def test_forward_future_definitions(tmp_path: Path) -> None:
    """
    Subscribe once and relay a broker refresh without publishing it as a quote.
    """
    from test_paper_session import GOLD
    from test_paper_session import _definition

    from nautilus_trader.adapters.russian import TBANK_CLIENT_ID
    from nautilus_trader.model import FuturesContract

    initial = time.time_ns()
    first = FuturesContract.from_dict(_definition(GOLD, initial, initial))
    state = {"series": {str(GOLD): recording._empty_series()}, "limit": 5}
    actor = recording._DepthRecorder([GOLD], tmp_path, state)
    client = Mock(keys=[GOLD])
    client.cache.instrument.return_value = first
    client.cache.instrument_status.return_value = None
    feed = tmp_path / "feed"
    feed.touch()
    (tmp_path / "paper-contract.ndjson").hardlink_to(feed)
    actor.feeds.update(10, client)
    actor.feeds.update(12, client)
    client.subscribe_instrument.assert_called_once_with([GOLD], client_id=TBANK_CLIENT_ID)
    updated = FuturesContract.from_dict(_definition(GOLD, initial, time.time_ns(), "1450.00"))
    actor.on_instrument(updated)
    rows = [json.loads(line) for line in feed.read_bytes().splitlines()]
    assert rows[0]["listings"] == [first.to_dict()]
    assert rows[-1] == {"future": updated.to_dict()}
    assert state["series"][str(GOLD)]["depth"] == 0


@pytest.mark.asyncio
async def test_bad_funding_does_not_block_rest(tmp_path: Path) -> None:
    """
    Fail the paper trial on invalid evidence while the recorder keeps sampling.
    """
    from test_paper_session import GOLD

    key = GOLD
    state = {"series": {str(key): recording._empty_series()}, "limit": 5}
    actor = recording._DepthRecorder([key], tmp_path, state)
    actor.feeds.directory = tmp_path
    actor.feeds.futures = [key]
    (tmp_path / "GLDRUBF.json").write_text("bad")
    feed = tmp_path / "feed"
    feed.touch()
    (tmp_path / "paper-a.ndjson").hardlink_to(feed)
    actor.feeds.active[feed] = 1
    actor.last_stream[key] = time.monotonic() - 10
    client = Mock(spec=TBankHistoryClient)
    client.order_book_depth = AsyncMock(return_value=_depth(key, time.time_ns()))
    actor.fallback = recording._Fallback(actor, Mock(), client)
    task = asyncio.create_task(recording._poll_sources(actor, threading.Event()))
    try:
        async with asyncio.timeout(3):
            while not feed.stat().st_size or not actor.fallback.capture.count:
                await asyncio.sleep(0.01)
        assert not task.done()
        assert state["last_error"] == "invalid_paper_funding"
        assert json.loads(feed.read_bytes()) == {"funding_error": str(key)}
        assert actor.count == 0
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_clearing_panel_at_recording_boundary(tmp_path: Path) -> None:
    """
    Forward once to eligible workers and fail closed on conflicting evidence.
    """
    feeds = recording._PaperFeeds(tmp_path)
    feeds.futures = [KEY]
    feeds.directory = tmp_path
    at = time.time_ns()
    early = tmp_path / "early"
    late = tmp_path / "late"
    for path in (early, late):
        path.touch()
        path.with_suffix(".link").hardlink_to(path)
    feeds.active = {early: at, late: at + 1}
    mark = {"instrument": str(KEY), "price": "102.00"}
    panel = {"session": {"id": "first", "at": at, "marks": [mark]}, "terms": []}
    source = tmp_path / "clearing.json"
    source.write_text(json.dumps(panel))
    state = {}
    await feeds.funding(state)
    await feeds.funding(state)
    assert json.loads(early.read_text()) == {"clearing": panel}
    assert not late.read_bytes()
    mark["price"] = "103.00"
    source.write_text(json.dumps(panel))
    await feeds.funding(state)
    assert state["last_error"] == "invalid_paper_clearing"
    assert json.loads(early.read_text().splitlines()[-1]) == {"clearing_error": True}


def test_recorder_status_subscription() -> None:
    """
    Start and stop statuses with the books, including recordings without paper workers.
    """
    from nautilus_trader.adapters.russian import TBANK_CLIENT_ID

    client = Mock(keys=[KEY], fallback=None, progress={})
    client.feeds.futures = []
    recording._DepthRecorder.on_start(client)
    client.subscribe_instrument_status.assert_called_once_with([KEY], client_id=TBANK_CLIENT_ID)
    recording._DepthRecorder.on_stop(client)
    client.unsubscribe_instrument_status.assert_called_once_with([KEY], client_id=TBANK_CLIENT_ID)


@pytest.mark.parametrize("offset", [-1, 0, 1])
def test_sparse_recorded_status(tmp_path: Path, share_definition: dict, offset: int) -> None:
    """
    Keep a lone broker status separate from panel intersection and reject lookahead.
    """
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    key = shares[0].id
    state = {"series": {str(key): recording._empty_series()}, "limit": 2}
    actor = recording._DepthRecorder([key], tmp_path, state)
    actor.catalog.write_instruments(shares)
    start = time.time_ns() - 1000

    status = InstrumentStatus(
        key,
        MarketStatusAction.HALT,
        start - 10,
        start + offset,
        reason="broker",
        is_trading=False,
    )

    if offset >= 0:
        actor.on_book_depth(_depth(key, start))
    actor.on_instrument_status(status)
    actor.flush()
    if offset < 0:
        actor.on_book_depth(_depth(key, start))
    actor.on_book_depth(_depth(key, start + 100))
    actor.publish(tmp_path / "jobs.db")
    assert state["status"] == "published"
    assert state["data"]["start_ns"] == str(start)
    assert state["data"]["end_ns"] == str(start + 100)
    assert state["checkpoint_statuses"] == 1
    assert len(state["streams"]) == 3
    root = tmp_path / "catalog-revisions" / state["data"]["catalog_revision"]
    catalog = ParquetDataCatalog(str(root))
    assert catalog.query_instrument_statuses([str(key)])[0].to_dict() == status.to_dict()

    if offset >= 0:
        assert "replay_data" not in state
        return
    replay = DataSelection.model_validate(state["replay_data"])
    resolved = resolve_data(root, replay, {str(key)})
    assert resolved.start_ns == str(start - 1)
    assert resolved.end_ns == str(start + 100)
    assert {item.kind for item in resolved.series} == {"status", "quotes", "depth"}


class ObserveConfig(StrategyConfig):
    """
    Use native default strategy settings.
    """


class Observe(Strategy):
    """
    Observe the status actually available to a strategy at each receipt.
    """

    def on_start(self) -> None:
        """
        Subscribe to the recorded broker channels.
        """
        self.states = []
        self.subscribe_instrument_status(KEY)
        self.subscribe_quotes(KEY)

    def on_quote(self, quote: QuoteTick) -> None:
        """
        Read the status visible at quote delivery.
        """
        self.states.append(self.cache.instrument_status(quote.instrument_id).is_trading)

    def on_stop(self) -> None:
        """
        Require both observations in receipt order.
        """
        assert self.states == [False, True]


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_status_snapshot_replay(tmp_path: Path, share_definition: dict, mode: str) -> None:
    """
    Replay broker permissions at receipt time through native strategy callbacks.
    """
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    assert shares[0].id == KEY
    state = {"series": {str(KEY): recording._empty_series()}, "limit": 10}
    actor = recording._DepthRecorder([KEY], tmp_path, state)
    actor.catalog.write_instruments(shares)
    start = time.time_ns() - 1000
    for i, action in enumerate([MarketStatusAction.HALT, MarketStatusAction.TRADING]):
        received = start + i * 100
        actor.on_instrument_status(
            InstrumentStatus(KEY, action, start - 100 + i, received, is_trading=bool(i)),
        )
        actor.on_book_depth(
            OrderBookDepth(
                KEY,
                [BookOrder(OrderSide.BUY, Price.from_str("99.00"), Quantity.from_str("10"), 0)],
                [BookOrder(OrderSide.SELL, Price.from_str("99.01"), Quantity.from_str("10"), 0)],
                [1],
                [1],
                0,
                i + 1,
                received + 49,
                received + 50,
            ),
        )
        actor.flush()
    actor.publish(tmp_path / "jobs.db")
    replay = DataSelection.model_validate(state["replay_data"])
    root = tmp_path / "catalog-revisions" / replay.catalog_revision
    resolved = resolve_data(root, replay, {str(KEY)})
    worker = tmp_path / "worker"
    worker.mkdir()
    snapshot_data(root, resolved, worker)

    project = {
        "strategy_path": f"{__name__}:Observe",
        "config_path": f"{__name__}:ObserveConfig",
        "config": {},
    }

    result = execute(
        [project],
        worker,
        resolved.model_dump(),
        {"mode": mode, "book_type": "L2_MBP"},
    )
    assert result["metrics"]["iterations"] == 6
    path = next(
        path for path in root.rglob("*.parquet") if "status" in str(path.parent.parent.name)
    )
    hidden = path.with_suffix(".hidden")
    path.rename(hidden)
    with pytest.raises(ValueError, match="Invalid recording manifest"):
        resolve_data(root, DataSelection.model_validate(state["data"]), {str(KEY)})
    hidden.rename(path)
    (root / "recording.json").write_text("{}")
    with pytest.raises(ValueError, match="pinned revision"):
        resolve_data(root, replay, {str(KEY)})


@pytest.mark.asyncio
async def test_resume_recording(
    tmp_path: Path,
    share_definition: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Recover only the verified prefix and start a fresh segment with distinct boundaries.
    """
    provider, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    reader = AsyncMock(return_value=(provider.snapshot_json(), [KEY]))

    service = recording._Recording(
        tmp_path / "jobs.db",
        reader,
        SecretStr("test"),
        Mock(),
        remote=False,
    )

    previous = "c" * 32
    root = service.directory(previous)
    root.mkdir(parents=True)

    state = {
        "status": "running",
        "record_id": previous,
        "uids": ["share"],
        "series": {str(KEY): recording._empty_series()},
        "duration_seconds": 60,
        "limit": 10,
    }

    actor = recording._DepthRecorder([KEY], root, state)
    actor.catalog.write_instruments(shares)
    now = time.time_ns()
    actor.on_book_depth(_depth(KEY, now - 1000))
    actor.flush()
    actor.on_book_depth(_depth(KEY, now - 100))
    recording._save(root, state)
    assert (await service.record_list())["records"][0]["status"] == "interrupted"

    def run(folder: Path, progress: dict, _snapshot: str) -> None:
        capture = recording._DepthRecorder([KEY], folder, progress)
        capture.catalog.write_instruments(shares)
        capture.on_book_depth(_depth(KEY, now))
        capture.publish(service.jobs)
        recording._save(folder, progress)

    monkeypatch.setattr(service, "run", run)
    new = await service.record_resume(previous, "next", 30)
    await asyncio.to_thread(service.worker.join, 5)
    assert not service.worker.is_alive()
    old = await service.record_status(previous)
    assert old["recovered"]
    assert old["series"][str(KEY)]["depth"] == 1
    current = await service.record_status(new["record_id"])
    assert current["duration_seconds"] == 30
    assert current["previous_record_id"] == previous
    assert not current["continuity_confirmed"]
    assert current["receipt_gaps_ns"][str(KEY)] == {
        "depth": "1000",
        "quotes": "1000",
        "rest_quotes": None,
        "status": None,
        "trades": None,
        "rest_depth": None,
    }
    assert current["data"]["catalog_revision"] != old["data"]["catalog_revision"]
    assert await service.record_resume(previous, "next", 30) == current
    with pytest.raises(ValueError, match="conflict"):
        await service.record_resume(previous, "next", 31)
    with pytest.raises(ValueError, match="conflict"):
        await service.record_start(["share"], "next", 30, 10)
    reader.assert_awaited_once_with(["share"])
    reader.return_value = (provider.snapshot_json(), [InstrumentId.from_str("OTHER.MOEX")])
    with pytest.raises(ValueError, match="mapping changed"):
        await service.record_resume(previous, "changed")
    assert len((await service.record_list())["records"]) == 2


@pytest.mark.asyncio
async def test_record_list_owner(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Isolate recording discovery and continuation by authenticated caller.
    """
    service = recording._Recording(
        tmp_path / "jobs.db",
        Mock(),
        SecretStr("test"),
        Mock(),
        remote=True,
    )

    monkeypatch.setattr(recording, "principal", lambda **_: "first")

    for number in range(26):
        root = service.directory(f"{number:032x}")
        root.mkdir(parents=True)

        recording._save(root, {"status": "empty", "series": {str(KEY): recording._empty_series()}})
    stale = service.directory(f"{0:032x}")
    recording._save(
        stale,
        {
            "status": "incomplete",
            "series": {str(KEY): dict(recording._empty_series(), status=1)},
            "fallback": {
                "status": "empty",
                "series": {
                    str(KEY): dict(recording._empty_series(), last_outcome="stale_snapshot"),
                },
            },
        },
    )
    (root / "status.json").write_text("{")
    first = await service.record_list()
    second = await service.record_list(first["next_offset"])
    assert len(first["records"]) == 25
    assert len(second["records"]) == 1
    assert second["next_offset"] is None
    all_rows = first["records"] + second["records"]
    assert len({row["record_id"] for row in all_rows}) == 26
    assert sum(row["status"] == "unreadable" for row in all_rows) == 1
    (incomplete,) = (row for row in all_rows if row["status"] == "incomplete")
    assert incomplete["coverage"] == {
        "missing_depth": [str(KEY)],
        "replay_available": False,
        "rest": {
            "missing_depth": [str(KEY)],
            "last_outcomes": {str(KEY): "stale_snapshot"},
        },
    }
    monkeypatch.setattr(recording, "principal", lambda **_: "second")
    assert not (await service.record_list())["records"]
    with pytest.raises(ValueError, match="Unknown recording"):
        await service.record_resume("0" * 32, "private")
    monkeypatch.setattr(recording, "principal", lambda **_: None)
    with pytest.raises(ValueError, match="permission"):
        await service.record_list()


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [1, 5])
async def test_slow_snapshot_does_not_block_panel(
    tmp_path: Path,
    provider: TBankInstrumentProvider,
    limit: int,
) -> None:
    """
    Keep a second listing live while the first is stalled, then fence late responses.
    """
    other = InstrumentId.from_str("AFLT-TQBR.MOEX")
    keys = [KEY, other]
    state = {"series": {str(k): recording._empty_series() for k in keys}, "limit": limit}
    actor = recording._DepthRecorder(keys, tmp_path, state)
    actor.last_stream = dict.fromkeys(keys, time.monotonic() - 10)
    client = Mock(spec=TBankHistoryClient)
    second = asyncio.Event()
    release = asyncio.Event()
    starts = {}

    async def request(
        _provider: object,
        key: InstrumentId,
        *args: object,
        **kwargs: object,
    ) -> OrderBookDepth:
        assert key not in starts
        starts[key] = time.monotonic()
        if key == KEY:
            await release.wait()
        else:
            second.set()
        return _depth(key, time.time_ns())

    client.order_book_depth = AsyncMock(side_effect=request)
    actor.fallback = recording._Fallback(actor, provider, client)
    stop = threading.Event()
    task = asyncio.create_task(actor.fallback.poll(actor, stop))
    try:
        async with asyncio.timeout(3):
            await second.wait()
            assert starts[other] - starts[KEY] >= 0.45
            assert actor.fallback.capture.count == 1
            if limit > 1:
                actor.on_book_depth(_depth(KEY, time.time_ns()))
                release.set()
                await asyncio.sleep(0)
            stop.set()
            await task
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    rows = state["fallback"]["series"]
    first = rows[str(KEY)]
    assert first["outcomes"] == ({"cancelled": 1} if limit == 1 else {"preempted": 1})
    assert "last_error" not in first
    assert int(first["last_duration_ns"]) > 0
    assert int(first["last_request_ns"]) < int(rows[str(other)]["last_request_ns"])
    assert rows[str(other)]["outcomes"] == {"recorded": 1}
    assert actor.fallback.capture.count == 1
    assert actor.count == int(limit > 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    ["match", "duplicate", "reverse", "legs", "late", "earlier_funding"],
)
async def test_intraday_paper_panels(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    """
    Forward each due session once in order and never expose future marks to a reader.
    """
    at = time.time_ns()
    clock = Mock()
    clock.time_ns.return_value = at
    monkeypatch.setattr(recording, "time", clock)
    feeds = recording._PaperFeeds(tmp_path)
    feeds.futures = [KEY]
    feeds.directory = tmp_path
    early, late = tmp_path / "early", tmp_path / "late"
    for path in (early, late):
        path.touch()
        path.with_suffix(".reader").hardlink_to(path)
    feeds.active[early] = at - 5

    def panel(identity: str, offset: int) -> dict:
        marks = [{"instrument": str(KEY), "price": str(102 + offset)}]
        return {"session": {"id": identity, "at": at + offset, "marks": marks}, "terms": []}

    first, second = panel("intraday", 0), panel("evening", 2)
    panels = [first, second]
    source = tmp_path / "clearing.json"

    if case == "duplicate":
        second["session"]["id"] = first["session"]["id"]
    elif case == "reverse":
        panels.reverse()
    elif case == "legs":
        second["session"]["marks"] *= 2
        clock.time_ns.return_value = at + 2
    source.write_text(json.dumps({"panels": panels}))
    state = {}
    await feeds.funding(state)

    if case in {"duplicate", "reverse", "legs"}:
        assert json.loads(early.read_bytes()) == {"clearing_error": True}
        assert not feeds.cleared
        return

    assert json.loads(early.read_bytes()) == {"clearing": first}
    assert state["paper_clearing"]["forwarded_panels"] == 1
    feeds.active[late] = at + 1
    clock.time_ns.return_value = at + 2
    await feeds.funding(state)
    await feeds.funding(state)
    assert [json.loads(row)["clearing"] for row in early.read_text().splitlines()] == panels
    assert json.loads(late.read_bytes()) == {"clearing": second}
    assert state["paper_clearing"]["forwarded_panels"] == 2

    if case == "late":
        source.write_text(json.dumps(panel("retroactive", 1)))
        await feeds.funding(state)
        assert state["last_error"] == "invalid_paper_clearing"
        assert json.loads(late.read_text().splitlines()[-1]) == {"clearing_error": True}

    if case == "earlier_funding":
        with pytest.raises(ValueError, match="Out-of-order"):
            feeds._post(KEY, "day", {"funding": {"at": at + 1}})


@pytest.mark.asyncio
async def test_intraday_detached_reader(tmp_path: Path) -> None:
    """
    Never report delivery to a worker that removed its input link.
    """
    feeds = recording._PaperFeeds(tmp_path)
    feeds.futures = [KEY]
    feeds.directory = tmp_path
    at = time.time_ns()
    feeds.active[tmp_path / "detached"] = at
    session = {"id": "test", "at": at, "marks": [{"instrument": str(KEY)}]}
    (tmp_path / "clearing.json").write_text(json.dumps({"session": session, "terms": []}))
    state = {}
    await feeds.funding(state)
    assert not feeds.cleared
    assert not feeds.active
    assert "paper_clearing" not in state


class ObserveDepth(Strategy):
    """
    Observe the loss of executable asks after the final two-sided quote.
    """

    def on_start(self) -> None:
        """
        Subscribe to native depth and derived two-sided ticks.
        """
        self.sizes = []
        self.quotes = 0
        self.subscribe_book_depth(KEY, BookType.L2_MBP, depth=10)
        self.subscribe_quotes(KEY)

    def on_book_depth(self, depth: OrderBookDepth) -> None:
        """
        Record executable asks in receipt order.
        """
        self.sizes.append(sum(int(order.size) for order in depth.asks))
        if self.sizes[-1] == 0:
            self.submit_order(self.order_factory.market(KEY, OrderSide.BUY, SIZE))

    def on_quote(self, quote: QuoteTick) -> None:
        """
        Count only genuine two-sided ticks.
        """
        assert quote.instrument_id == KEY
        assert quote.ask_size == SIZE
        self.quotes += 1

    def on_stop(self) -> None:
        """
        Ensure the missing side did not produce another tick.
        """
        assert self.sizes == [10, 0]
        assert self.quotes == 1


def _snapshot(key: InstrumentId, ns: int, sequence: int, *, one_sided: bool) -> OrderBookDepth:
    return OrderBookDepth(
        key,
        [BookOrder(OrderSide.BUY, Price.from_str("99.00"), SIZE, 0)],
        [] if one_sided else [BookOrder(OrderSide.SELL, Price.from_str("99.01"), SIZE, 0)],
        [1],
        [] if one_sided else [1],
        0,
        sequence,
        ns - 1,
        ns,
    )


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_one_sided_tail(tmp_path: Path, share_definition: dict, mode: str) -> None:
    """
    Keep a final bid-only update in native L2 replay across separate Parquet files.
    """
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    state = {"series": {str(KEY): recording._empty_series()}, "limit": 10}
    actor = recording._DepthRecorder([KEY], tmp_path, state)
    actor.catalog.write_instruments(shares)
    start = time.time_ns() - 1000
    actor.on_instrument_status(
        InstrumentStatus(KEY, MarketStatusAction.TRADING, start, start, is_trading=True),
    )
    actor.on_book_depth(_snapshot(KEY, start + 10, 1, one_sided=False))
    actor.flush()
    actor.on_book_depth(_snapshot(KEY, start + 20, 2, one_sided=True))
    actor.publish(tmp_path / "jobs.db")
    assert state["data"]["end_ns"] == str(start + 10)
    replay = DataSelection.model_validate(state["replay_data"])
    assert replay.end_ns == str(start + 20)
    root = tmp_path / "catalog-revisions" / replay.catalog_revision
    resolved = resolve_data(root, replay, {str(KEY)})
    worker = tmp_path / "worker"
    worker.mkdir()
    snapshot_data(root, resolved, worker)

    project = {
        "strategy_path": f"{__name__}:ObserveDepth",
        "config_path": f"{__name__}:ObserveConfig",
        "config": {},
    }

    result = execute(
        [project],
        worker,
        resolved.model_dump(),
        {"mode": mode, "book_type": "L2_MBP"},
    )
    assert result["metrics"]["iterations"] == 4
    assert len(result["artifacts"]["orders"]) == 1
    assert not result["artifacts"]["fills"]

    assert result["metrics"]["denied_orders"] == 0
    assert result["metrics"]["rejected_orders"] == 1
    assert result["artifacts"]["order_events"][-1]["reason"] == f"No market for {KEY}"
    with pytest.raises(ValueError, match="No common coverage"):
        resolve_data(root, replay.model_copy(update={"end_ns": str(start + 21)}), {str(KEY)})


@pytest.mark.parametrize("late_quote", [False, True])
def test_one_sided_pair(
    tmp_path: Path,
    share_definition: dict,
    *,
    late_quote: bool,
) -> None:
    """
    Replay overlapping depth despite disjoint quotes and exclude future quotes.
    """
    other = {
        **share_definition,
        "ticker": "AFLT",
        "uid": "aflt",
        "positionUid": "aflt-pos",
        "isin": "RU0009062285",
    }

    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition, other]), 1)
    keys = [share.id for share in shares]
    state = {"series": {str(k): recording._empty_series() for k in keys}, "limit": 10}
    actor = recording._DepthRecorder(keys, tmp_path, state)
    actor.catalog.write_instruments(shares)
    start = time.time_ns() - 1000

    for key in keys:
        actor.on_instrument_status(
            InstrumentStatus(key, MarketStatusAction.TRADING, start, start, is_trading=True),
        )

    for i, key in enumerate(keys):
        actor.on_book_depth(_snapshot(key, start + 10, 1, one_sided=i == 1))
        actor.on_book_depth(_snapshot(key, start + 20, 2, one_sided=i == 0 or late_quote))

    if late_quote:
        actor.on_book_depth(_snapshot(keys[1], start + 30, 3, one_sided=False))
    actor.publish(tmp_path / "jobs.db")
    assert "data" not in state
    depth = DataSelection.model_validate(state["depth_data"])
    assert {item.kind for item in depth.series} == {"depth"}
    assert depth.start_ns == str(start + 10)
    assert depth.end_ns == str(start + 20)
    assert recording._coverage(state) == {"depth_available": True, "replay_available": True}
    replay = DataSelection.model_validate(state["replay_data"])
    assert replay.end_ns == str(start + 20)
    assert [item.instrument_id for item in replay.series if item.kind == "quotes"] == [
        str(key) for key in (keys[:1] if late_quote else keys)
    ]
    root = tmp_path / "catalog-revisions" / replay.catalog_revision
    books = resolve_data(root, depth, set(map(str, keys)))
    assert books.catalog_revision == replay.catalog_revision
    resolved = resolve_data(root, replay, set(map(str, keys)))
    worker = tmp_path / "worker"
    worker.mkdir()
    snapshot_data(root, resolved, worker)
    catalog = ParquetDataCatalog(str(worker))
    assert len(catalog.query_order_book_depths(list(map(str, keys)), start, start + 20)) == 4
    assert len(catalog.query_quotes(list(map(str, keys)))) == (1 if late_quote else 2)


@pytest.mark.asyncio
async def test_margin_history_without_paper(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Query both broker sides only after capture and while valid.
    """
    from nautilus_mcp import recorded_margin
    from nautilus_mcp.paper_limits import MARGIN_DEADLINE
    from test_paper_session import GOLD
    from test_paper_session import _definition

    from nautilus_trader.adapters.russian import TBANK_CLIENT_ID
    from nautilus_trader.model import FuturesContract

    service = recording._Recording(
        tmp_path / "jobs.db",
        Mock(),
        SecretStr("test"),
        Mock(),
        remote=True,
    )

    monkeypatch.setattr(recording, "principal", lambda **_: "first")
    record_id = "1" * 32
    root = service.directory(record_id)
    root.mkdir(parents=True)
    state = {"status": "empty", "limit": 5, "series": {str(GOLD): recording._empty_series()}}
    actor = recording._DepthRecorder([GOLD], root, state)
    client = Mock(keys=[GOLD])
    actor.feeds.update(10, client)
    client.subscribe_instrument.assert_called_once_with([GOLD], client_id=TBANK_CLIENT_ID)
    assert not actor.feeds.active
    stamp = time.time_ns() - 300_000_000_000
    clock = Mock()
    monkeypatch.setattr(recorded_margin, "time", clock)
    clock.time_ns.return_value = stamp + 10
    first = FuturesContract.from_dict(_definition(GOLD, stamp, stamp))
    actor.on_instrument(first)
    actor.on_instrument(first)
    second = _definition(GOLD, stamp, stamp + 100, "1450.00")
    second["info"][MARGIN_DEADLINE] = stamp + 200
    clock.time_ns.return_value = stamp + 110
    actor.on_instrument(FuturesContract.from_dict(second))
    recording._save(root, state)
    clock.time_ns.return_value = time.time_ns()
    server = FastMCP()
    method = "market.record_status"
    server.tool(name=method)(service.record_status)
    async with create_connected_server_and_client_session(server) as session:
        args = {"record_id": record_id}
        current = (await session.call_tool(method, args)).structuredContent
        latest = current["margin_observations"][str(GOLD)]
        assert latest["count"] == 2
        assert latest["buy_rub"] == "1450.00"

        for offset, buy in [
            (9, None),
            (10, "1000.00"),
            (109, "1000.00"),
            (110, "1450.00"),
            (200, "1450.00"),
            (201, None),
        ]:
            query = args | {"margin_at_ns": str(stamp + offset)}
            row = (await session.call_tool(method, query)).structuredContent
            assert row["unavailable"] == ([] if buy else [str(GOLD)])
            if not buy:
                assert row["contracts"] == {}
                continue
            receipt = row["contracts"][str(GOLD)]
            assert receipt["buy_rub"] == buy
            assert receipt["sell_rub"] == "2500.00"
            assert int(receipt["captured_ns"]) <= stamp + offset
        assert (await session.call_tool(method, query | {"wait_seconds": 1})).isError
        monkeypatch.setattr(recording, "principal", lambda **_: "second")
        assert (await session.call_tool(method, query)).isError


@pytest.mark.parametrize("provider_seconds", [None, 60, 120, 300])
def test_published_margin_integrity(tmp_path: Path, provider_seconds: int | None) -> None:
    """
    Recover the original receipt after capture time and admission bound changes.
    """
    from nautilus_mcp.paper_limits import MARGIN_DEADLINE
    from nautilus_mcp.paper_limits import MARGIN_KEY
    from nautilus_mcp.recorded_margin import MARGIN_RECEIPT
    from nautilus_mcp.recorded_margin import check_versions
    from nautilus_mcp.recorded_margin import publish_margins
    from nautilus_mcp.recorded_margin import record_margin
    from test_paper_session import GOLD
    from test_paper_session import _definition

    from nautilus_trader.model import FuturesContract

    stamp = time.time_ns() - 10**9
    row = _definition(GOLD, stamp, stamp)
    if provider_seconds is not None:
        row["info"][MARGIN_DEADLINE] = stamp + provider_seconds * 10**9
    contract = FuturesContract.from_dict(row)
    state = {}
    record_margin(tmp_path, state, contract)
    output = tmp_path / "snapshot"
    output.mkdir()
    catalog = ParquetDataCatalog(str(output))
    catalog.write_instruments([contract])
    publish_margins(tmp_path, output, state["margin_observations"])
    (published,) = catalog.instruments()
    check_versions([published], published.ts_init, published.ts_init, [])
    assert published.info[MARGIN_DEADLINE] == stamp + min(provider_seconds or 120, 120) * 10**9
    for side in ("buy", "sell"):
        damaged = published.to_dict()
        damaged["info"][MARGIN_KEY][side] = "1.00"
        damaged["info"][MARGIN_RECEIPT][side + "_rub"] = "1.00"
        with pytest.raises(ValueError, match="receipt"):
            check_versions([FuturesContract.from_dict(damaged)], stamp, stamp, [])

    for field in ("received_ns", "valid_through_ns", "buy_rub", "sha256"):
        damaged = published.to_dict()
        damaged["info"][MARGIN_RECEIPT][field] = "1"
        if field == "valid_through_ns":
            damaged["info"][MARGIN_DEADLINE] = 1
        with pytest.raises(ValueError, match="receipt"):
            check_versions([FuturesContract.from_dict(damaged)], stamp, stamp, [])


def test_margin_observation_integrity(tmp_path: Path) -> None:
    """
    Reject conflicting timestamps, modified rates and unsafe archive paths.
    """
    from nautilus_mcp.paper_limits import MARGIN_KEY
    from nautilus_mcp.recorded_margin import margin_at
    from nautilus_mcp.recorded_margin import publish_margins
    from nautilus_mcp.recorded_margin import record_margin
    from test_paper_session import GOLD
    from test_paper_session import _definition

    from nautilus_trader.model import FuturesContract

    stamp = time.time_ns()
    first = FuturesContract.from_dict(_definition(GOLD, stamp, stamp))
    state = {}
    record_margin(tmp_path, state, first)
    with pytest.raises(ValueError, match="Conflicting"):
        record_margin(
            tmp_path,
            state,
            FuturesContract.from_dict(_definition(GOLD, stamp, stamp, "12")),
        )
    output = tmp_path / "snapshot"
    output.mkdir()
    ParquetDataCatalog(str(output)).write_instruments([first])
    receipt = state["margin_observations"][str(GOLD)]
    with pytest.raises(ValueError, match="history differs"):
        publish_margins(tmp_path, output, {str(GOLD): dict(receipt, history_sha256="0" * 64)})
    catalog = ParquetDataCatalog(str(tmp_path / "margin"))
    row = catalog.instruments()[0].to_dict()
    row["info"][MARGIN_KEY]["buy"] = "1"
    damaged = tmp_path / "damaged"
    (damaged / "margin").mkdir(parents=True)
    ParquetDataCatalog(str(damaged / "margin")).write_instruments([FuturesContract.from_dict(row)])
    with pytest.raises(ValueError, match="receipt"):
        margin_at(damaged, [str(GOLD)], time.time_ns())
    linked = tmp_path / "linked"
    linked.mkdir()
    (linked / "margin").symlink_to(tmp_path / "margin", target_is_directory=True)
    with pytest.raises(ValueError, match="directory"):
        margin_at(linked, [str(GOLD)], time.time_ns())


@pytest.mark.parametrize(("mode", "chunk"), [("node", None), ("node", 2), ("engine", None)])
@pytest.mark.parametrize(("before", "after"), [(10, 30), (19, 20)])
def test_recording_margin_replay(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    chunk: int | None,
    before: int,
    after: int,
) -> None:
    """
    Replay broker receipts through the native cache and reject increases in a gap.
    """
    from nautilus_mcp import recorded_margin
    from nautilus_mcp.native_run import execute
    from test_paper_session import GOLD
    from test_paper_session import _definition

    from nautilus_trader.model import FuturesContract
    from nautilus_trader.model import InstrumentStatus
    from nautilus_trader.model import MarketStatusAction

    stamp = time.time_ns() - 300_000_000_000
    clock = Mock()
    monkeypatch.setattr(recorded_margin, "time", clock)
    state = {"series": {str(GOLD): recording._empty_series()}, "limit": 20}
    actor = recording._DepthRecorder([GOLD], tmp_path, state)
    initial = FuturesContract.from_dict(_definition(GOLD, stamp, stamp))
    actor.catalog.write_instruments([initial])
    clock.time_ns.return_value = stamp + 10
    recorded_margin.record_margin(tmp_path, state, initial)
    start = stamp + 20
    actor.on_instrument_status(
        InstrumentStatus(GOLD, MarketStatusAction.TRADING, start, start, is_trading=True),
    )
    actor.on_book_depth(_snapshot(GOLD, stamp + 30, 1, one_sided=False))
    change = stamp + 130_000_000_000
    actor.on_book_depth(_snapshot(GOLD, change + before, 2, one_sided=False))
    clock.time_ns.return_value = change + 20
    update = FuturesContract.from_dict(_definition(GOLD, stamp, change, "1450.00"))
    recorded_margin.record_margin(tmp_path, state, update)
    actor.on_book_depth(_snapshot(GOLD, change + after, 3, one_sided=False))
    actor.publish(tmp_path / "jobs.db")
    replay = DataSelection.model_validate(state["replay_data"])
    root = tmp_path / "catalog-revisions" / replay.catalog_revision
    resolved = resolve_data(root, replay, {str(GOLD)})
    assert any("margin coverage gap" in note for note in resolved.warnings)
    worker = tmp_path / "worker"
    worker.mkdir()
    snapshot_data(root, resolved, worker)
    early = replay.model_copy(update={"end_ns": str(change + before)})
    limited = tmp_path / "early"
    limited.mkdir()
    snapshot_window(root, resolve_data(root, early, {str(GOLD)}), limited)
    cut = ParquetDataCatalog(str(limited))
    assert [row.ts_init for row in cut.instruments()] == [stamp + 10]
    assert [row.ts_init for row in cut.query_order_book_depths()] == [stamp + 30, change + before]

    late = DataSelection(
        series=[item for item in replay.series if item.kind == "depth"],
        start_ns=str(change + after),
        end_ns=str(change + after),
        catalog_revision=replay.catalog_revision,
    )

    final = tmp_path / "late"
    final.mkdir()
    snapshot_window(root, resolve_data(root, late, {str(GOLD)}), final)
    tail = ParquetDataCatalog(str(final))
    assert [row.ts_init for row in tail.instruments()] == [change + 20]
    stale = cut.instruments()[0].to_dict()
    receipt = stale["info"][recorded_margin.MARGIN_RECEIPT]
    stale["ts_init"] = change + 40
    receipt["captured_ns"] = str(stale["ts_init"])
    receipt["sha256"] = recorded_margin._digest(initial.to_dict(), stale["ts_init"])
    with pytest.raises(ValueError, match="Nonmonotonic"):
        recorded_margin.check_versions(
            [tail.instruments()[0], FuturesContract.from_dict(stale)],
            change,
            change + 50,
            [],
        )
    assert [row.ts_init for row in tail.query_order_book_depths()] == [change + after]
    assert resolve_data(root, replay, {str(GOLD)}) == resolved

    clipped = tmp_path / "clipped"
    clipped.mkdir()
    with monkeypatch.context() as context:
        context.setattr(ParquetDataCatalog, "write_instruments", lambda *_: [])
        with pytest.raises(ValueError, match="Margin history changed"):
            snapshot_window(root, resolve_data(root, late, {str(GOLD)}), clipped)

    (tmp_path / "margin_replay.py").write_text("""
from nautilus_trader.trading import Strategy, StrategyConfig
from nautilus_trader.model import InstrumentId, OrderSide, Quantity

class Config(StrategyConfig):
    pass

class Probe(Strategy):
    def on_start(self):
        key = InstrumentId.from_str("GLDRUBF-SPBFUT.MOEX")
        info = self.cache.instrument(key).info
        assert info["nautilus.futures_margin_per_lot.v1"]["buy"] == "1000.00"
        self.subscribe_quotes(key)
        self.buy = []
        self.requested = []

    def on_data_response(self, response):
        self.requested.append(response.data.info["nautilus.futures_margin_per_lot.v1"]["buy"])

    def on_quote(self, quote):
        self.request_instrument(quote.instrument_id)
        current = self.cache.instrument(quote.instrument_id)
        self.buy.append(current.info["nautilus.futures_margin_per_lot.v1"]["buy"])
        order = self.order_factory.market(quote.instrument_id, OrderSide.BUY, Quantity.from_int(1))
        self.submit_order(order)

    def on_stop(self):
        assert self.buy == ["1000.00", "1000.00", "1450.00"], self.buy
        assert self.requested == self.buy, self.requested
""")
    monkeypatch.syspath_prepend(str(tmp_path))
    result = execute(
        [
            {
                "strategy_path": "margin_replay:Probe",
                "config_path": "margin_replay:Config",
                "config": {"order_id_tag": "001"},
            },
        ],
        worker,
        resolved.model_dump(),
        {"mode": mode, "account_type": "MARGIN", "book_type": "L2_MBP", "chunk_size": chunk},
    )
    assert result["metrics"]["total_fills"] == 2, result["artifacts"]["order_events"]
    assert result["metrics"]["denied_orders"] == 1
    assert "outside its admission window" in str(result["metrics"]["denial_reasons"])


@pytest.mark.parametrize(("mode", "chunk"), [("node", None), ("node", 2), ("engine", None)])
def test_pair_margin_account_events(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    chunk: int | None,
) -> None:
    """
    Publish one account event for a changed reservation and allow stale reductions.
    """
    from nautilus_mcp import recorded_margin
    from nautilus_mcp.native_run import execute
    from test_paper_session import GOLD
    from test_paper_session import SHARE
    from test_paper_session import _definition

    from nautilus_trader.model import FuturesContract
    from nautilus_trader.model import InstrumentStatus
    from nautilus_trader.model import MarketStatusAction

    stamp = time.time_ns() - 300_000_000_000
    clock = Mock()
    monkeypatch.setattr(recorded_margin, "time", clock)
    keys = [GOLD, SHARE]
    state = {"series": {str(k): recording._empty_series() for k in keys}, "limit": 50}
    actor = recording._DepthRecorder(keys, tmp_path, state)
    seeds = [FuturesContract.from_dict(_definition(k, stamp, stamp)) for k in keys]
    actor.catalog.write_instruments(seeds)
    start = stamp + 20
    clock.time_ns.return_value = stamp + 10

    for seed in seeds:
        recorded_margin.record_margin(tmp_path, state, seed)
        actor.on_instrument_status(
            InstrumentStatus(seed.id, MarketStatusAction.TRADING, start, start, is_trading=True),
        )

    change = stamp + 100_000_000_000
    for receipt in (change, change + 100):
        clock.time_ns.return_value = receipt + 10
        revised = FuturesContract.from_dict(_definition(GOLD, stamp, receipt, "1450.00"))
        recorded_margin.record_margin(tmp_path, state, revised)
    close = stamp + 130_000_000_000
    for n, at in enumerate([stamp + 30, change + 30, close, close + 100]):
        for i, key in enumerate(keys):
            actor.on_book_depth(_snapshot(key, at + i, n + 1, one_sided=False))
    actor.publish(tmp_path / "jobs.db")
    replay = DataSelection.model_validate(state["replay_data"])
    root = tmp_path / "catalog-revisions" / replay.catalog_revision
    resolved = resolve_data(root, replay, set(map(str, keys)))
    worker = tmp_path / "worker"
    worker.mkdir()
    snapshot_data(root, resolved, worker)
    (tmp_path / "pair_probe.py").write_text("""
from nautilus_trader.trading import Strategy, StrategyConfig
from nautilus_trader.model import Venue, OrderSide, InstrumentId, Quantity

class Config(StrategyConfig):
    pass

class Probe(Strategy):
    def on_start(self):
        symbols = ("GLDRUBF-SPBFUT.MOEX", "SBERF-SPBFUT.MOEX")
        self.keys = [InstrumentId.from_str(k) for k in symbols]
        self.counts = dict.fromkeys(self.keys, 0)
        self.subscribe_quotes(self.keys)

    def on_quote(self, quote):
        key = quote.instrument_id
        n = self.counts[key]
        self.counts[key] += 1
        if n == 1:
            account = self.cache.account_for_venue(Venue("MOEX"))
            assert str(account.balance_locked()) == "3950.00 RUB"
        if n in (0, 2):
            buy = (key == self.keys[0]) == (n == 0)
            side = OrderSide.BUY if buy else OrderSide.SELL
            self.submit_order(self.order_factory.market(key, side, Quantity.from_int(1)))
""")
    monkeypatch.syspath_prepend(str(tmp_path))
    result = execute(
        [
            {
                "strategy_path": "pair_probe:Probe",
                "config_path": "pair_probe:Config",
                "config": {"order_id_tag": "001"},
            },
        ],
        worker,
        resolved.model_dump(),
        {"mode": mode, "account_type": "MARGIN", "book_type": "L2_MBP", "chunk_size": chunk},
    )
    metrics = result["metrics"]
    assert metrics["total_fills"] == 4
    assert metrics["execution_valid"]
    assert metrics["open_positions"] == 0
    assert metrics["max_locked_balances"] == {"RUB": "3950.00"}
    rows = result["artifacts"]["account"]
    assert [row["locked"] for row in rows] == [
        "0.00",
        "1000.00",
        "3500.00",
        "3950.00",
        "2500.00",
        "0.00",
    ]
    assert rows[3]["free"] == "996050.00"
    assert {m["instrument_id"]: m["initial"] for m in rows[3]["margins"]} == {
        str(GOLD): "1450.00",
        str(SHARE): "2500.00",
    }

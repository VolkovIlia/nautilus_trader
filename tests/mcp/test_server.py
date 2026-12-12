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
Exercise both MCP transports and the native Parquet integration.
"""

import json
import sys
import time
from datetime import timedelta
from pathlib import Path

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from mcp import ClientSession
from mcp import StdioServerParameters
from mcp.client.stdio import stdio_client
from nautilus_mcp.remote import Settings
from nautilus_mcp.remote import build_server
from nautilus_mcp.server import MATRIX
from nautilus_mcp.server import Catalog


@pytest.fixture
def capture(tmp_path: Path) -> Path:
    """
    Write ambiguous catalog rows on three boards.
    """
    path = tmp_path / "catalog-grid.jsonl"
    rows = [
        {
            "family": "Shares",
            "uid": str(i),
            "ticker": "ABC",
            "figi": "F",
            "board": board,
            "native_id": f"ABC-{board}.MOEX",
            "broker_lot": 10,
            "broker_tick": "0.000000001",
            "api_trade_available": True,
            "exact_native_grid": i != 2,
        }
        for i, board in enumerate(["A", "B", "C"])
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    return path


def test_repeated_uid(capture: Path) -> None:
    """
    Reject duplicate identities before serving the catalog.
    """
    capture.write_text(capture.read_text(encoding="utf-8") * 2, encoding="utf-8")
    with pytest.raises(ValueError, match="duplicate UID"):
        Catalog(capture)


@pytest.mark.asyncio
async def test_stdio(capture: Path) -> None:
    """
    Check all base tools through an independent MCP client.
    """
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "nautilus_mcp.server", str(capture)],
    )

    async with (
        stdio_client(params) as streams,
        ClientSession(*streams, read_timeout_seconds=timedelta(seconds=15)) as client,
    ):
        await client.initialize()
        tools = (await client.list_tools()).tools
        assert {tool.name for tool in tools} == set(MATRIX["mcp"]["read"])
        for tool in tools:
            assert tool.annotations.readOnlyHint
            assert tool.outputSchema
        assert (await client.read_resource("nautilus://acceptance/matrix")).contents
        assert (await client.get_prompt("review_instrument", {"uid": "0"})).messages
        for name in ["system.version", "system.capabilities", "catalog.quality"]:
            result = await client.call_tool(name, {})
            assert result.structuredContent
            assert not result.isError
        query = {"key": "figi", "value": "F"}
        result = await client.call_tool("instruments.search", query)
        assert len(result.structuredContent["result"]) == 3
        assert (await client.call_tool("instruments.search", query | {"limit": 101})).isError
        for board, status in [
            (None, "ambiguous"),
            ("A", "resolved"),
            ("C", "invalid_grid"),
            ("X", "unknown"),
        ]:
            result = await client.call_tool("instruments.resolve", query | {"board": board})
            assert result.structuredContent["status"] == status
            if status == "resolved":
                assert result.structuredContent["instrument"]["broker_tick"] == "0.000000001"


@pytest.mark.asyncio
async def test_http_authorization(capture: Path) -> None:
    """
    Check issuer, audience, expiration, scope and reader restrictions.
    """
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public = capture.with_suffix(".pem")
    public.write_bytes(
        key.public_key().public_bytes(
            serialization.Encoding.PEM,
            serialization.PublicFormat.SubjectPublicKeyInfo,
        ),
    )

    settings = Settings(
        issuer="https://issuer.example",
        resource="https://api.example/mcp",
        public_key=public,
        certificate=public,
        private_key=public,
        catalog=capture,
        readers={"reader"},
    )

    app = build_server(settings).streamable_http_app()
    now = int(time.time())

    claims = {
        "iss": settings.issuer,
        "aud": settings.resource,
        "exp": now + 120,
        "iat": now,
        "sub": "reader",
        "client_id": "test",
        "scope": "read",
    }

    request = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "catalog.quality", "arguments": {}},
    }

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            headers={"Accept": "application/json, text/event-stream"},
        ) as client,
    ):
        assert (await client.post(settings.resource, json=request)).status_code == 401

        for override in [
            {"aud": "other"},
            {"iss": "other"},
            {"exp": now - 1},
            {"scope": "trade"},
            {"sub": "other"},
            {},
        ]:
            token = jwt.encode(claims | override, key, algorithm="RS256", headers={"typ": "at+jwt"})
            response = await client.post(
                settings.resource,
                json=request,
                headers={"Authorization": f"Bearer {token}"},
            )

            if override:
                assert response.status_code == 401
            else:
                assert response.status_code == 200
                assert response.json()["result"]["structuredContent"]["rows"] == 3


@pytest.mark.asyncio
async def test_history(capture: Path) -> None:
    """
    Check exact values and query boundaries through the native catalog.
    """
    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp.server import register

    from nautilus_trader.model import Bar
    from nautilus_trader.model import BarType
    from nautilus_trader.model import Price
    from nautilus_trader.model import Quantity
    from nautilus_trader.persistence import ParquetDataCatalog

    directory = capture.parent / "parquet"
    directory.mkdir()
    catalog = ParquetDataCatalog(str(directory))
    price = Price.from_str("103.27")
    bar_type = BarType.from_str("ABC-A.MOEX-1-MINUTE-LAST-EXTERNAL")
    start = 1700000000000000001
    catalog.write_bars(
        [
            Bar(
                bar_type,
                price,
                price,
                price,
                price,
                Quantity.from_str("10"),
                ts - 1,
                ts,
            )
            for ts in (start, start + 60000000000)
        ],
    )
    server = FastMCP("test")
    register(server, Catalog(capture), directory)
    async with create_connected_server_and_client_session(server) as client:
        tools = (await client.list_tools()).tools
        assert {t.name for t in tools} == set(MATRIX["mcp"]["read"] + MATRIX["mcp"]["parquet"])
        params = {"instrument_id": "ABC-A.MOEX", "interval": "1-MINUTE"}
        result = await client.call_tool("catalog.coverage", params)
        assert result.structuredContent["result"] == [[str(start), str(start + 60000000000)]]
        params.update(start_ns=str(start), end_ns=str(start + 60000000000))
        result = await client.call_tool("market.bars", params)
        assert not result.isError, result.content
        rows = result.structuredContent["result"]
        assert len(rows) == 1
        assert rows[0]["close"] == "103.27"
        assert rows[0]["ts_init"] == str(start)

        for override in [
            {"instrument_id": "../escape"},
            {"end_ns": str(start)},
            {"interval": "bad"},
        ]:
            assert (await client.call_tool("market.bars", params | override)).isError


def test_scoped_evidence(capture: Path) -> None:
    """
    Reject cross-environment and stale claims and detect modified evidence.
    """
    import hashlib

    from nautilus_mcp.evidence import Scope

    catalog = Catalog(capture)
    data = b"redacted test observation"
    digest = hashlib.sha256(data).hexdigest()
    artifact = capture.parent / digest
    artifact.write_bytes(data)
    scope = Scope.model_validate(
        {
            "account_alias": "fixture",
            "environment": "sandbox",
            "uid": "0",
            "board": "A",
            "native_id": "ABC-A.MOEX",
            "instrument_class": "share",
            "build_sha": "a" * 40,
            "catalog_sha256": catalog.quality.sha256,
            "results": {"instruments.resolve": {"status": "tested", "sha256": digest}},
        },
    )
    report = scope.report(catalog, capture.parent)
    assert "orders.market" in report["missing"]
    assert "instruments.resolve" not in report["missing"]
    with pytest.raises(ValueError, match="catalog generation"):
        scope.model_copy(update={"catalog_sha256": "b" * 64}).report(catalog, capture.parent)
    with pytest.raises(ValueError, match="identity"):
        scope.model_copy(update={"board": "B"}).report(catalog, capture.parent)
    scope.results["instruments.resolve"].status = "production_verified"
    with pytest.raises(ValueError, match="Status"):
        scope.report(catalog, capture.parent)
    scope.results["instruments.resolve"].status = "tested"
    artifact.write_bytes(b"changed")
    with pytest.raises(ValueError, match="digest"):
        scope.report(catalog, capture.parent)


@pytest.fixture
def reference_capture(capture: Path) -> Path:
    """
    Add index and derivative samples to the reference fixture.
    """
    row = json.loads(capture.read_bytes().splitlines()[0])
    index = dict(
        row,
        family="Indicatives",
        uid="idx",
        native_id="IMOEX-TQBR.MOEX",
        ticker="IMOEX",
        board="TQBR",
        exact_native_grid=False,
        broker_lot=None,
        broker_tick=None,
        api_trade_available=None,
        specification={
            "instrument_kind": "INSTRUMENT_TYPE_INDEX",
            "index_composition": [
                {"uid": "0", "ticker": "ABC", "class_code": "A", "weight": "1.000000001"},
            ],
        },
    )
    rows = [index]
    for uid, strike in [("low", "9.000000001"), ("high", "100.000000001")]:
        rows.append(
            dict(
                row,
                family="Options",
                uid=uid,
                native_id=f"{uid}-A.MOEX",
                ticker=uid,
                specification={
                    "basic_asset_position_uid": "underlying",
                    "basic_asset": "ABC",
                    "expiration_date": "2026-12-17T00:00:00Z",
                    "strike_price": {"currency": "rub", "amount": strike},
                },
            ),
        )
    rows.append(
        dict(
            row,
            family="Futures",
            uid="future",
            native_id="MX-A.MOEX",
            ticker="MX",
            specification={"basic_asset": "IMOEX", "expiration_date": "2026-12-17T00:00:00Z"},
        ),
    )
    with capture.open("a", encoding="utf-8") as file:
        for record in rows:
            file.write(json.dumps(record) + "\n")
    return capture


@pytest.mark.asyncio
async def test_catalog_reference_data(reference_capture: Path) -> None:
    """
    Distinguish index history from the trading grid and resolve exact contract chains.
    """
    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp.server import register

    server = FastMCP("test")
    register(server, Catalog(reference_capture))
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("instruments.resolve", {"key": "uid", "value": "idx"})
        assert result.structuredContent["status"] == "data_only"
        result = await client.call_tool("market.index", {"uid": "idx"})
        assert (
            result.structuredContent["specification"]["index_composition"][0]["weight"]
            == "1.000000001"
        )
        assert (await client.call_tool("market.index", {"uid": "0"})).isError
        result = await client.call_tool("instruments.specification", {"uid": "low"})
        assert result.structuredContent["specification"]["strike_price"]["amount"] == "9.000000001"
        result = await client.call_tool(
            "derivatives.chain",
            {"underlying": "underlying", "expiry": "2026-12-17"},
        )
        assert [x["uid"] for x in result.structuredContent["result"]] == ["low", "high"]
        result = await client.call_tool(
            "derivatives.chain",
            {"underlying": "IMOEX", "key": "broker_label", "family": "Futures"},
        )
        assert [x["uid"] for x in result.structuredContent["result"]] == ["future"]
        result = await client.call_tool(
            "derivatives.chain",
            {"underlying": "IMOEX", "family": "Futures"},
        )
        assert not result.structuredContent["result"]


@pytest.fixture
def event_catalog(tmp_path: Path) -> Path:
    """
    Write all supported event types to a separate native catalog.
    """
    from nautilus_trader.model import AggressorSide
    from nautilus_trader.model import BookOrder
    from nautilus_trader.model import InstrumentId
    from nautilus_trader.model import InstrumentStatus
    from nautilus_trader.model import MarketStatusAction
    from nautilus_trader.model import OptionGreeks
    from nautilus_trader.model import OrderBookDepth
    from nautilus_trader.model import OrderSide
    from nautilus_trader.model import Price
    from nautilus_trader.model import Quantity
    from nautilus_trader.model import QuoteTick
    from nautilus_trader.model import TradeId
    from nautilus_trader.model import TradeTick
    from nautilus_trader.persistence import ParquetDataCatalog

    directory = tmp_path / "events"
    directory.mkdir()
    catalog = ParquetDataCatalog(str(directory))
    symbol = InstrumentId.from_str("ABC-A.MOEX")
    start = 1_700_000_000_000_000_001
    price = Price.from_str("100.01")
    ask = Price.from_str("100.02")
    size = Quantity.from_str("10")
    catalog.write_quotes([QuoteTick(symbol, price, ask, size, size, start, start)])
    catalog.write_trades(
        [
            TradeTick(
                symbol,
                price,
                size,
                AggressorSide.BUY,
                TradeId.from_str(str(i)),
                start,
                start,
            )
            for i in [1, 2]
        ],
    )
    bids = [BookOrder(OrderSide.BUY, Price.from_str(str(100 - i)), size, i + 1) for i in range(10)]
    asks = [
        BookOrder(OrderSide.SELL, Price.from_str(str(101 + i)), size, i + 11) for i in range(10)
    ]
    catalog.write_order_book_depths(
        [OrderBookDepth(symbol, bids, asks, [1] * 10, [2] * 10, 9, 2**53 + 1, start, start)],
    )
    catalog.write_instrument_statuses(
        [
            InstrumentStatus(
                symbol,
                MarketStatusAction.HALT,
                start,
                start,
                reason="halt",
                is_trading=False,
            ),
        ],
    )
    catalog.write_option_greeks(
        [OptionGreeks(symbol, 0.5, 0.25, 0.75, -0.5, ts_event=start, ts_init=start)],
    )
    return directory


@pytest.mark.asyncio
async def test_events(capture: Path, event_catalog: Path) -> None:
    """
    Check exact archived events, concurrent prints, paging and request bounds.
    """
    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp.server import register

    server = FastMCP("test")
    register(server, Catalog(capture), event_catalog)
    start = 1_700_000_000_000_000_001
    query = {"instrument_id": "ABC-A.MOEX", "start_ns": str(start), "end_ns": str(start + 1)}

    async with create_connected_server_and_client_session(server) as client:
        for tool, field, expected in [
            ("market.quotes", "bid_price", "100.01"),
            ("market.trades", "price", "100.01"),
            ("market.depth", "sequence", str(2**53 + 1)),
            ("market.status", "is_trading", False),
            ("derivatives.greeks", "delta", 0.5),
        ]:
            response = await client.call_tool(tool, query)
            assert not response.isError, response.content
            rows = response.structuredContent["result"]
            assert rows[0][field] == expected
            assert rows[0]["ts_init"] == str(start)
            if tool == "market.depth":
                assert rows[0]["asks"][0]["count"] == 2

            if tool == "market.trades":
                assert {r["trade_id"] for r in rows} == {"1", "2"}
                second = await client.call_tool(tool, query | {"offset": 1})
                assert second.structuredContent["result"] == rows[1:]

        for override in [
            {"instrument_id": "../escape"},
            {"end_ns": str(start + 60_000_000_001)},
            {"offset": -1},
        ]:
            assert (await client.call_tool("market.quotes", query | override)).isError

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
Exercise both MCP transports and the native Parquet integration.
"""

import asyncio
import hashlib
import json
import sys
import time
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from mcp import ClientSession
from mcp import StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.types import CallToolResult
from nautilus_mcp.remote import Settings
from nautilus_mcp.remote import build_server
from nautilus_mcp.server import MATRIX
from nautilus_mcp.server import Catalog
from nautilus_mcp.server import SandboxReads
from pydantic import AnyUrl


def _content(result: CallToolResult) -> dict[str, Any]:
    assert not result.isError, result.content
    assert result.structuredContent is not None
    return result.structuredContent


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
            "exchange": "moex_weekend" if i == 0 else None,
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
            assert tool.annotations is not None
            assert tool.annotations.readOnlyHint
            assert tool.outputSchema
        assert (await client.read_resource(AnyUrl("nautilus://acceptance/matrix"))).contents
        assert (await client.get_prompt("review_instrument", {"uid": "0"})).messages
        for name in [
            "system.version",
            "system.capabilities",
            "system.configuration",
            "catalog.quality",
        ]:
            result = await client.call_tool(name, {})
            assert result.structuredContent
            assert not result.isError
        cfg = _content(await client.call_tool("system.configuration", {}))
        assert cfg["research_access"] == "not_configured"
        assert not cfg["research_worker_last_poll_ns"]
        query = {"key": "figi", "value": "F"}
        result = await client.call_tool("instruments.search", query)
        assert len(_content(result)["result"]) == 3
        assert (await client.call_tool("instruments.search", query | {"limit": 101})).isError
        for board, status in [
            (None, "ambiguous"),
            ("A", "resolved"),
            ("C", "invalid_grid"),
            ("X", "unknown"),
        ]:
            result = await client.call_tool("instruments.resolve", query | {"board": board})
            assert _content(result)["status"] == status
            if status == "resolved":
                assert _content(result)["instrument"]["broker_tick"] == "0.000000001"


@pytest.mark.asyncio
async def test_http_authorization(capture: Path, account_config: Path, event_catalog: Path) -> None:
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

    from nautilus_mcp.jobs import Queue
    from test_pnl import _finish
    from test_research_native import _outcome

    snapshot = capture.with_suffix(".snapshot")
    _finish(Queue(snapshot, "previous"), "one", 0, _outcome("1"))

    revision = "c" * 64
    published = capture.parent / "catalog-revisions" / revision
    await asyncio.to_thread(published.parent.mkdir)
    await asyncio.to_thread(event_catalog.rename, published)
    await asyncio.to_thread(event_catalog.mkdir)

    settings = Settings(
        parquet=event_catalog,
        issuer="https://issuer.example",
        resource="https://api.example/mcp",
        public_key=public,
        certificate=public,
        private_key=public,
        catalog=capture,
        readers={"reader", "analyst"},
        sandbox_accounts=account_config,
        researchers={"analyst"},
        job_archives={"previous": snapshot},
        jobs=capture.with_suffix(".db"),
        dataset="weekly",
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

        async def research_call(name, arguments, **extra: str):
            token = jwt.encode(claims | extra, key, algorithm="RS256", headers={"typ": "at+jwt"})
            reply = await client.post(
                settings.resource,
                json=request | {"params": {"name": name, "arguments": arguments}},
                headers={"Authorization": f"Bearer {token}"},
            )
            return reply.json()["result"]

        for subject, scope, expected in [
            ("reader", "read accounts", []),
            ("analyst", "read", []),
            ("analyst", "read accounts", ["paper", "remote"]),
        ]:
            visible = await research_call("accounts.list", {}, sub=subject, scope=scope)
            assert visible["structuredContent"]["result"] == expected

        args = {"trial": TRIAL, "idempotency_key": "request"}
        granted = {"sub": "analyst", "scope": "read research"}
        assert (await research_call("backtest.create", args, scope="read research"))["isError"]
        assert (await research_call("backtest.create", args, sub="analyst"))["isError"]

        worker = Queue(capture.with_suffix(".db"), "weekly")
        assert not worker.last_poll_ns()
        assert worker.claim() is None
        assert int(worker.last_poll_ns()) > 0
        assert not Queue(capture.with_suffix(".db"), "other").last_poll_ns()

        for claims_override in [
            {"scope": "read research"},
            {"sub": "analyst"},
            granted,
        ]:
            cfg = (await research_call("system.configuration", {}, **claims_override))[
                "structuredContent"
            ]

            archived = await research_call(
                "backtest.list",
                {"dataset": "previous"},
                **claims_override,
            )

            if claims_override == granted:
                assert archived["structuredContent"]["result"] == []
                assert cfg["research_archives"] == '["previous"]'
                assert cfg["research_access"] == "enabled"
                assert cfg["research_worker_last_poll_ns"] == worker.last_poll_ns()
            else:
                assert archived["isError"]
                assert cfg["research_archives"] == "[]"
                assert cfg["research_access"] == "permission_required"
                assert cfg["research"] == "disabled"
                assert not cfg["research_worker_last_poll_ns"]

        replay = {
            "streams": [{"kind": "status", "instrument_id": "ABC-A.MOEX"}],
            "start_ns": "1700000000000000001",
            "end_ns": "1700000000000000002",
        }

        ordinary = await research_call("market.replay", replay)
        assert ordinary["structuredContent"]["counts"] == [0]
        replay["catalog_revision"] = revision
        assert (await research_call("market.replay", replay, sub="analyst"))["isError"]
        assert (await research_call("market.replay", replay, scope="read research"))["isError"]
        visible = await research_call("market.replay", replay, **granted)
        assert visible["structuredContent"]["counts"] == [1]

        trial = await research_call("backtest.create", args, **granted)
        job_id = trial["structuredContent"]["job_id"]
        other = await research_call(
            "backtest.result",
            {"job_id": job_id},
            client_id="other",
            **granted,
        )
        assert other["isError"]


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
        available = _content(await client.call_tool("catalog.series", {}))["result"]
        assert available == [params | {"kind": "bars"}]
        summary = await client.call_tool("catalog.series", {"include_coverage": True})
        assert _content(summary)["result"] == [
            available[0]
            | {
                "coverage": {
                    "first_ns": str(start),
                    "last_ns": str(start + 60000000000),
                    "interval_count": 1,
                },
            },
        ]
        assert not _content(await client.call_tool("catalog.series", {"offset": 1}))["result"]
        assert not _content(await client.call_tool("catalog.series", {"kind": "trades"}))["result"]
        result = await client.call_tool("catalog.coverage", params)
        assert _content(result)["result"] == [[str(start), str(start + 60000000000)]]
        params.update(start_ns=str(start), end_ns=str(start + 60000000000))
        result = await client.call_tool("market.bars", params)
        assert not result.isError, result.content
        rows = _content(result)["result"]
        assert len(rows) == 1
        assert rows[0]["close"] == "103.27"
        assert rows[0]["ts_init"] == str(start)

        exported = _content(await client.call_tool("catalog.export", params))
        assert exported["count"] == 1
        assert hashlib.sha256(exported["jsonl"].encode()).hexdigest() == exported["sha256"]
        header, candle = map(json.loads, exported["jsonl"].splitlines())
        assert header["series"] == str(bar_type)
        assert candle == rows[0]
        full = params | {"end_ns": str(start + 60000000001)}
        cutoff = full | {"as_of_ns": params["end_ns"]}
        data = _content(await client.call_tool("research.data", cutoff))
        assert data["rows"] == rows
        assert data["max_lag_ns"] == "1"
        assert data["max_step_ns"] is None
        complete = full | {"as_of_ns": full["end_ns"]}
        dataset = _content(await client.call_tool("research.data", complete))
        assert len(dataset["rows"]) == 2
        assert dataset["gaps"] == 0
        assert dataset["max_step_ns"] == "60000000000"
        # The second candle closes at the boundary and arrives one nanosecond later.
        closed = params | {
            "time_basis": "close",
            "start_ns": str(start - 1),
            "end_ns": str(start + 60000000000 - 1),
        }
        assert (await client.call_tool("market.bars", closed)).isError
        assert (await client.call_tool("catalog.export", closed)).isError
        early = closed | {"as_of_ns": str(start + 60000000000)}
        assert _content(await client.call_tool("market.bars", early))["result"] == []
        assert (await client.call_tool("research.data", early)).isError
        late = closed | {"as_of_ns": str(start + 60000000001)}
        visible = _content(await client.call_tool("market.bars", late))["result"]
        assert visible == dataset["rows"][1:]
        selection = _content(await client.call_tool("research.data", late))
        assert selection["rows"] == visible
        assert selection["cutoff_ns"] == late["as_of_ns"]
        exported = _content(await client.call_tool("catalog.export", late))
        header, candle = map(json.loads, exported["jsonl"].splitlines())
        assert header["schema"] == "nautilus-moex-bars/v2"
        assert header["time_basis"] == "close"
        assert header["as_of_ns"] == late["as_of_ns"]
        assert candle == visible[0]
        assert hashlib.sha256(exported["jsonl"].encode()).hexdigest() == exported["sha256"]

        for invalid in [
            {"time_basis": "unknown"},
            {"as_of_ns": str(2**63)},
            {"end_ns": str(start + 86400 * 10**9)},
        ]:
            assert (await client.call_tool("market.bars", late | invalid)).isError

        empty = full | {"as_of_ns": str(start)}
        assert (await client.call_tool("research.data", empty)).isError
        for override in [
            {"instrument_id": "../escape"},
            {"end_ns": str(start)},
            {"interval": "bad"},
        ]:
            assert (await client.call_tool("market.bars", params | override)).isError

        # A revision in a later file cannot change a decision made before receipt.
        revision = start + 120000000000
        catalog.write_bars(
            [
                Bar(
                    bar_type,
                    price,
                    price,
                    price,
                    price,
                    Quantity.from_str("11"),
                    int(closed["end_ns"]),
                    revision,
                ),
            ],
        )
        before = late | {"as_of_ns": str(revision)}
        assert _content(await client.call_tool("market.bars", before))["result"] == visible
        conflict = late | {"as_of_ns": str(revision + 1)}
        for tool in ("market.bars", "catalog.export", "research.data"):
            assert (await client.call_tool(tool, conflict)).isError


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
    assert "instruments.resolve" in report["unverified"]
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


@pytest.mark.parametrize(
    ("environment", "status", "confirmed"),
    [
        ("sandbox", "sandbox_verified", False),
        ("production", "tested", False),
        ("production", "pending_external_event", False),
        ("production", "production_verified", True),
    ],
)
def test_option_evidence_requires_a_production_event(
    reference_capture: Path,
    environment: str,
    status: str,
    confirmed: bool,
) -> None:
    """
    Distinguish tool coverage from reviewed production settlement evidence.
    """
    import hashlib

    from nautilus_mcp.evidence import Scope

    catalog = Catalog(reference_capture)
    data = b"reviewed operation"
    digest = hashlib.sha256(data).hexdigest()
    (reference_capture.parent / digest).write_bytes(data)
    scope = Scope.model_validate(
        {
            "account_alias": "fixture",
            "environment": environment,
            "uid": "low",
            "board": "A",
            "native_id": "low-A.MOEX",
            "instrument_class": "option",
            "build_sha": "a" * 40,
            "catalog_sha256": catalog.quality.sha256,
            "results": {"derivatives.expiry": {"status": status, "sha256": digest}},
        },
    )
    report = scope.report(catalog, reference_capture.parent)
    pending = report["unconfirmed_production_events"]
    assert ("derivatives.expiry" not in pending) is confirmed
    assert "derivatives.delivery" in pending
    assert ("derivatives.expiry" in report["unverified"]) == (not status.endswith("_verified"))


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
        assert _content(result)["status"] == "data_only"
        result = await client.call_tool("market.index", {"uid": "idx"})
        assert _content(result)["specification"]["index_composition"][0]["weight"] == "1.000000001"
        assert (await client.call_tool("market.index", {"uid": "0"})).isError
        result = await client.call_tool("instruments.specification", {"uid": "low"})
        assert _content(result)["specification"]["strike_price"]["amount"] == "9.000000001"
        result = await client.call_tool(
            "derivatives.chain",
            {"underlying": "underlying", "expiry": "2026-12-17"},
        )
        assert [x["uid"] for x in _content(result)["result"]] == ["low", "high"]
        result = await client.call_tool(
            "derivatives.chain",
            {"underlying": "IMOEX", "key": "broker_label", "family": "Futures"},
        )
        assert [x["uid"] for x in _content(result)["result"]] == ["future"]
        result = await client.call_tool(
            "derivatives.chain",
            {"underlying": "IMOEX", "family": "Futures"},
        )
        assert not _content(result)["result"]


@pytest.fixture
def event_catalog(tmp_path: Path) -> Path:
    """
    Write all supported event types to a separate native catalog.
    """
    from nautilus_trader.model import AggressorSide
    from nautilus_trader.model import BookOrder
    from nautilus_trader.model import FundingRateUpdate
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
    catalog.write_funding_rate_updates(
        [
            FundingRateUpdate(
                symbol,
                Decimal("-0.000123456"),
                start,
                start,
                480,
                start + 28_800_000_000_000,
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
            ("derivatives.funding", "rate", "-0.000123456"),
        ]:
            response = await client.call_tool(tool, query)
            assert not response.isError, response.content
            rows = _content(response)["result"]
            assert rows[0][field] == expected
            assert rows[0]["ts_init"] == str(start)
            kind = tool.partition(".")[2]
            request = {"instrument_id": "ABC-A.MOEX", "kind": kind}
            available = await client.call_tool("catalog.series", {"kind": kind})
            assert _content(available)["result"] == [request | {"interval": None}]
            summary = await client.call_tool(
                "catalog.series",
                {"kind": kind, "include_coverage": True},
            )
            assert _content(summary)["result"] == [
                request
                | {
                    "interval": None,
                    "coverage": {
                        "first_ns": str(start),
                        "last_ns": str(start),
                        "interval_count": 1,
                    },
                },
            ]
            coverage = await client.call_tool("catalog.coverage", request)
            assert _content(coverage)["result"] == [[str(start), str(start)]]
            assert (
                await client.call_tool("catalog.coverage", request | {"interval": "1-HOUR"})
            ).isError

            if tool == "derivatives.funding":
                assert rows[0]["next_funding_ns"] == str(start + 28_800_000_000_000)
                assert rows[0]["interval"] == 480
                wide = query | {"end_ns": str(start + 31 * 86400 * 10**9)}
                assert _content(await client.call_tool(tool, wide))["result"] == rows
                assert (
                    await client.call_tool(tool, wide | {"end_ns": str(int(wide["end_ns"]) + 1)})
                ).isError

            if tool == "market.depth":
                assert rows[0]["asks"][0]["count"] == 2

            if tool == "market.trades":
                assert {r["trade_id"] for r in rows} == {"1", "2"}
                second = await client.call_tool(tool, query | {"offset": 1})
                assert _content(second)["result"] == rows[1:]

        for override in [
            {"instrument_id": "../escape"},
            {"end_ns": str(start + 60_000_000_001)},
            {"offset": -1},
        ]:
            assert (await client.call_tool("market.quotes", query | override)).isError


@pytest.mark.asyncio
async def test_replay_revision(tmp_path: Path, event_catalog: Path) -> None:
    """
    Replay pinned channels without mixing in the default catalog or inventing events.
    """
    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp.history import register_history

    from nautilus_trader.model import InstrumentId
    from nautilus_trader.model import Price
    from nautilus_trader.model import Quantity
    from nautilus_trader.model import QuoteTick
    from nautilus_trader.persistence import ParquetDataCatalog

    directory = tmp_path / "default"
    directory.mkdir()
    revision = "f" * 64
    target = tmp_path / "catalog-revisions" / revision
    await asyncio.to_thread(target.parent.mkdir)
    await asyncio.to_thread(event_catalog.rename, target)
    symbol = "ABC-A.MOEX"
    other = "XYZ-B.MOEX"
    start = 1_700_000_000_000_000_001
    price = Price.from_str("103.00")
    ask = Price.from_str("104.00")
    size = Quantity.from_str("10")
    catalog = ParquetDataCatalog(str(target))
    catalog.write_quotes(
        [
            QuoteTick(InstrumentId.from_str(other), price, ask, size, size, start - 1, start + i)
            for i in range(102)
        ],
    )
    server = FastMCP("test")
    register_history(server, directory, {symbol, other}, jobs=tmp_path / "jobs.db")
    query = {"instrument_id": symbol, "start_ns": str(start), "end_ns": str(start + 101)}
    streams = [
        {"instrument_id": symbol, "kind": kind} for kind in ("status", "trades", "depth", "quotes")
    ] + [{"instrument_id": other, "kind": kind} for kind in ("quotes", "depth")]

    params = {
        "streams": streams,
        "start_ns": str(start),
        "end_ns": str(start + 101),
        "catalog_revision": revision,
    }

    async with create_connected_server_and_client_session(server) as client:
        for tool in (
            "market.status",
            "market.trades",
            "market.depth",
            "market.quotes",
            "derivatives.greeks",
            "derivatives.funding",
        ):
            assert not _content(await client.call_tool(tool, query))["result"]
            assert _content(await client.call_tool(tool, query | {"catalog_revision": revision}))[
                "result"
            ]
        coverage = await client.call_tool(
            "catalog.coverage",
            streams[0] | {"catalog_revision": revision},
        )
        assert _content(coverage)["result"] == [[str(start), str(start)]]
        page = _content(await client.call_tool("market.replay", params))
        assert page["counts"] == [1, 2, 1, 1, 101, 0]
        assert page["catalog_revision"] == revision
        assert page["next_offset"] == 100
        assert len(page["events"]) == 100
        assert [x["stream"] for x in page["events"][:6]] == [0, 1, 1, 2, 3, 4]
        assert page["events"][0]["event"]["is_trading"] is False
        assert {x["event"]["trade_id"] for x in page["events"][1:3]} == {"1", "2"}
        assert page["events"][3]["event"]["sequence"] == str(2**53 + 1)
        second = _content(await client.call_tool("market.replay", params | {"offset": 100}))
        assert second["next_offset"] is None
        assert [int(r["event"]["ts_init"]) for r in second["events"]] == list(
            range(start + 95, start + 101),
        )

        for override in [
            {"streams": streams[:1] * 2},
            {"streams": []},
            {"streams": [{"instrument_id": "OTHER.MOEX", "kind": "quotes"}]},
            {"catalog_revision": "../escape"},
            {"catalog_revision": "a" * 64},
            {"end_ns": str(start + 60_000_000_001)},
        ]:
            assert (await client.call_tool("market.replay", params | override)).isError


TRIAL = {
    "instrument_id": "ABC-A.MOEX",
    "signal": "passive",
    "fast": 8,
    "slow": 24,
    "monday": "2026-11-23",
    "fee": "0.001",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("paired", [False, True])
async def test_weekly_stdio_restart(capture: Path, paired: bool) -> None:
    """
    Start and stop a real worker and reclaim an offline submission on reconnect.
    """
    from nautilus_mcp.jobs import Queue
    from nautilus_mcp.jobs import Trial

    root = Path(__file__).parents[2]
    worker = root / "examples" / "live" / "russian" / "weekly_worker.py"
    db = capture.with_suffix(".db")
    reference = capture.parent / "reference" if paired else None
    if reference is not None:
        reference.mkdir()
    queue = Queue(db, "weekly", reference_catalog=reference)
    catalog = capture.parent / "parquet"
    catalog.mkdir()

    params = StdioServerParameters(
        command=sys.executable,
        cwd=root / "nautilus-mcp",
        args=[
            "-m",
            "nautilus_mcp.server",
            str(capture),
            "--jobs",
            str(db),
            "--dataset",
            "weekly",
            "--parquet",
            str(catalog),
            "--weekly-worker",
            str(worker),
            *(["--reference-catalog", str(reference)] if reference else []),
        ],
    )

    async with stdio_client(params) as streams, ClientSession(*streams) as client:
        await client.initialize()
        async with asyncio.timeout(30):
            while not queue.last_poll_ns():
                await asyncio.sleep(0.1)
        cfg = _content(await client.call_tool("system.configuration", {}))
        assert cfg["research_access"] == "enabled"
        assert cfg["research_reference"] == ("required" if paired else "disabled")
        assert str(capture.parent) not in str(cfg)
        assert cfg["trading"] == "disabled"

    # No worker should consume the next job while disconnected.
    job = queue.command("test", "create", "create", Trial.model_validate(TRIAL))
    queue.command("test", "run", "run", job.job_id)
    await asyncio.sleep(1.5)
    assert queue.get("test", job.job_id).status == "queued"
    async with stdio_client(params) as streams, ClientSession(*streams) as client:
        await client.initialize()
        async with asyncio.timeout(30):
            while queue.get("test", job.job_id).status in {"queued", "running"}:
                await asyncio.sleep(0.1)
        # This empty catalog has no evidence to support a completed backtest.
        assert queue.get("test", job.job_id).status == "failed"
        assert queue.get("test", job.job_id).result is None


@pytest.mark.parametrize(
    "extra",
    [
        [],
        ["--jobs", "jobs", "--dataset", "weekly"],
        ["--jobs", "jobs", "--dataset", "weekly", "--parquet", ".", "--catalog-write"],
    ],
)
def test_weekly_worker_requires_read_only_queue(
    capture: Path,
    extra: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject incomplete or writable worker profiles before opening the queue.
    """
    from nautilus_mcp.server import main

    worker = Path(__file__).resolve().parents[2] / "examples/live/russian/weekly_worker.py"
    monkeypatch.chdir(capture.parent)
    monkeypatch.setattr(
        sys,
        "argv",
        ["nautilus-mcp", str(capture), "--weekly-worker", str(worker), *extra],
    )
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    assert not Path("jobs").exists()


@pytest.mark.asyncio
async def test_job_tools(capture: Path) -> None:
    """
    Check durable transitions, replayed replies, comparison and late cancellation.
    """
    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp.jobs import Outcome
    from nautilus_mcp.jobs import Queue
    from nautilus_mcp.server import register

    db = capture.with_suffix(".db")
    queue = Queue(db, "weekly")
    server = FastMCP("jobs")
    register(server, Catalog(capture), queue=queue)
    worker = Queue(db, "weekly")
    ids = []
    async with create_connected_server_and_client_session(server) as client:
        tools = (await client.list_tools()).tools
        assert {t.name for t in tools} == set(MATRIX["mcp"]["read"] + MATRIX["mcp"]["research"])

        for bad in [
            {"slow": 3},
            {"monday": "2026-11-24"},
            {"signal": "eval"},
            {"path": ".."},
            {"instrument_id": "ABC-C.MOEX"},
        ]:
            response = await client.call_tool(
                "backtest.create",
                {"trial": TRIAL | bad, "idempotency_key": "bad"},
            )
            assert response.isError

        for i in range(3):
            args = {"trial": TRIAL, "idempotency_key": f"create-{i}"}
            original = await client.call_tool("backtest.create", args)
            assert not original.isError
            job_id = _content(original)["job_id"]
            ids.append(job_id)
            cmd = {"job_id": job_id, "idempotency_key": f"run-{i}"}
            queued = await client.call_tool("backtest.run", cmd)
            assert _content(queued)["status"] == "queued"
            assert (
                await client.call_tool("backtest.create", args)
            ).structuredContent == original.structuredContent
            assert (await client.call_tool("backtest.stop", cmd)).isError
            assert Queue(db, "other").claim() is None
            claimed = worker.claim()
            assert claimed is not None
            job, lease = claimed
            assert job.job_id == job_id
            assert queue.claim() is None
            assert worker.active(job_id, lease)
            with pytest.raises(ValueError, match="Unknown job"):
                worker.get("someone-else", job_id)

            if i == 2:
                stopped = await client.call_tool(
                    "backtest.stop",
                    cmd | {"idempotency_key": "cancel"},
                )
                assert _content(stopped)["status"] == "cancelled"
                assert not worker.active(job_id, lease)
                assert not worker.finish(job_id, lease, None)
                continue

            result = Outcome(
                net_pnl_rub=f"0.00000000{i}",
                final_cash_rub=f"300000.00000000{i}",
                max_drawdown="0",
                iterations=300,
                closed_positions=1,
                orders=2,
                denied_orders=0,
            )

            assert worker.finish(job_id, lease, result)
            reply = await client.call_tool("backtest.result", {"job_id": job_id})
            assert _content(reply)["result"] == result.model_dump()
        compared = await client.call_tool("backtest.compare", {"left": ids[1], "right": ids[0]})
        assert _content(compared)["pnl_difference_rub"] == "0.000000001"


def test_reclaim_expired_job(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Fence the crashed process after a new worker takes over.
    """
    from nautilus_mcp.jobs import Queue
    from nautilus_mcp.jobs import Trial

    db = tmp_path / "jobs.db"
    queue = Queue(db, "v1")
    job = queue.command("owner", "create", "create", Trial.model_validate(TRIAL))
    queue.command("owner", "run", "run", job.job_id)
    claimed = queue.claim()
    assert claimed is not None
    _, old = claimed
    now = time.time()
    monkeypatch.setattr(time, "time", lambda: now + 301)
    worker = Queue(db, "v1")
    claimed = worker.claim()
    assert claimed is not None
    _, new = claimed
    assert not queue.finish(job.job_id, old, None)
    assert worker.finish(job.job_id, new, None)
    assert queue.get("owner", job.job_id).status == "failed"


def test_native_worker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Run a real weekly fold and reject a window containing only warmup bars.
    """
    from decimal import Decimal

    from nautilus_mcp.jobs import Outcome
    from nautilus_mcp.jobs import Queue
    from nautilus_mcp.jobs import Trial

    from nautilus_trader.model import Bar
    from nautilus_trader.model import Price
    from nautilus_trader.model import Quantity
    from nautilus_trader.persistence import ParquetDataCatalog

    monkeypatch.syspath_prepend(
        str(Path(__file__).resolve().parents[2] / "examples" / "live" / "russian"),
    )
    from examples.live.russian.weekly_backtest import instant
    from examples.live.russian.weekly_backtest import ns
    from examples.live.russian.weekly_backtest import run_fold
    from examples.live.russian.weekly_catalog import bar_type
    from examples.live.russian.weekly_catalog import listing
    from examples.live.russian.weekly_worker import check_data
    from examples.live.russian.weekly_worker import run_one

    instrument, _ = listing(
        "ABC",
        [
            {
                "uid": "share-abc",
                "positionUid": "position-abc",
                "exchange": "moex",
                "realExchange": "REAL_EXCHANGE_MOEX",
                "shareType": "SHARE_TYPE_COMMON",
                "ticker": "ABC",
                "classCode": "TQBR",
                "currency": "rub",
                "minPriceIncrement": {"units": "0", "nano": 10000000},
                "lot": 10,
            },
        ],
    )
    trial = Trial.model_validate(TRIAL | {"instrument_id": str(instrument.id)})
    root = tmp_path / "catalog"
    root.mkdir()
    catalog = ParquetDataCatalog(str(root))
    catalog.write_instruments([instrument])
    price = Price.from_str("100.00")
    size = Quantity.from_str("100000")
    start = instant(trial.monday.isoformat())
    bars = []

    for day in range(-7, 5):
        for hour in range(10, 19):
            ts = ns(start + timedelta(days=day, hours=hour))
            bars.append(
                Bar(bar_type(instrument.id), price, price, price, price, size, ts, ts + 10**9),
            )
    catalog.write_bars(bars)
    with pytest.raises(ValueError, match="Insufficient"):
        check_data(
            root,
            Trial.model_validate(
                TRIAL | {"instrument_id": str(instrument.id), "monday": "2026-11-30"},
            ),
        )
    queue = Queue(tmp_path / "jobs.db", "weekly")
    job = queue.command("test", "create", "create", trial)
    queue.command("test", "run", "run", job.job_id)
    assert run_one(queue, root)
    assert not run_one(queue, root)
    expected = run_fold(
        root,
        trial.instrument_id,
        trial.signal,
        trial.fast,
        trial.slow,
        trial.window(),
        Decimal(trial.fee),
    )
    assert queue.get("test", job.job_id).result == Outcome.model_validate(expected)

    digest = queue.get("test", job.job_id).input_sha256
    assert digest
    assert len(digest) == 64
    resumed = Queue(tmp_path / "jobs.db", "weekly")
    repeat = resumed.command("test", "same", "repeat", job.job_id)
    assert run_one(resumed, root)
    assert resumed.get("test", repeat.job_id).input_sha256 == digest

    # A new valid file outside the requested week still changes the input revision.
    later = ns(start + timedelta(days=14))
    catalog.write_bars(
        [Bar(bar_type(instrument.id), price, price, price, price, size, later, later)],
    )
    changed = resumed.command("test", "changed", "repeat", job.job_id)
    assert run_one(resumed, root)
    rejected = resumed.get("test", changed.job_id)
    assert rejected.status == "failed"
    assert rejected.result is None
    assert rejected.input_sha256 is None
    assert resumed.get("test", job.job_id).input_sha256 == digest
    revised = Queue(tmp_path / "jobs.db", "weekly-v2")
    fresh = revised.command("test", "new", "create", trial)
    revised.command("test", "enqueue", "run", fresh.job_id)
    assert run_one(revised, root)
    updated = revised.get("test", fresh.job_id)
    assert updated.status == "completed"
    assert updated.input_sha256
    assert updated.input_sha256 != digest


@pytest.mark.asyncio
async def test_sandbox_snapshots(capture: Path) -> None:
    """
    Check exact last prices, schedule selection, schema and sanitized failures.
    """
    from unittest.mock import AsyncMock

    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp.server import register

    from nautilus_trader.model import Price

    data = AsyncMock()
    ts = 1_700_000_000_000_000_001
    data.last_price.return_value = (Price.from_str("99.000000001"), ts, ts + 1)

    data.trading_schedule.return_value = (
        "d" * 64,
        ts,
        [
            (
                "2026-12-12T00:00:00Z",
                True,
                [("session", "2026-12-12T06:00:00Z", "2026-12-12T15:00:00Z")],
            ),
        ],
    )

    server = FastMCP("sandbox")
    register(server, Catalog(capture), sandbox=SandboxReads(market=data))
    async with create_connected_server_and_client_session(server) as client:
        tools = (await client.list_tools()).tools
        assert {t.name for t in tools} == set(MATRIX["mcp"]["read"] + MATRIX["mcp"]["snapshots"])

        for name in MATRIX["mcp"]["snapshots"]:
            assert (await client.call_tool(name, {"uid": "unknown"})).isError
        assert (await client.call_tool("instruments.schedule", {"uid": "1"})).isError
        assert (await client.call_tool("instruments.schedule", {"uid": "0", "days": 8})).isError
        assert (await client.call_tool("market.last_price", {"uid": "2"})).isError
        data.last_price.assert_not_awaited()
        data.trading_schedule.assert_not_awaited()
        price = await client.call_tool("market.last_price", {"uid": "0"})
        assert _content(price)["price"] == "99.000000001"
        assert _content(price)["ts_event"] == str(ts)
        calendar = await client.call_tool("instruments.schedule", {"uid": "0", "days": 3})
        assert _content(calendar)["exchange"] == "MOEX_WEEKEND"
        assert _content(calendar)["days"][0]["intervals"][0]["kind"] == "session"
        exchange, start, end = data.trading_schedule.await_args.args
        assert exchange == "moex_weekend"
        assert end - start == timedelta(days=2)
        data.last_price.side_effect = RuntimeError("private diagnostic")
        failure = await client.call_tool("market.last_price", {"uid": "0"})
        assert failure.isError
        assert "private diagnostic" not in str(failure.content)


@pytest.fixture
def account_config(tmp_path: Path) -> Path:
    """
    Provide private local and remote aliases without live credentials.
    """
    secret = tmp_path / "secret"
    secret.write_text("test-only", encoding="utf-8")
    config = tmp_path / "scope.toml"
    content = []
    for alias, local in [("paper", "true"), ("remote", "false")]:
        content.append(f"""
[accounts.{alias}]
broker_account="private-{alias}"
token_file={json.dumps(str(secret))}
local={local}
readers=["analyst"]
instruments=[]
""")
    config.write_text("".join(content), encoding="utf-8")
    return config


@pytest.mark.asyncio
async def test_account_tools(
    capture: Path,
    account_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Protect account identities, exact amounts and independent observation windows.
    """
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp import accounts
    from nautilus_mcp.server import register

    result = SimpleNamespace(
        windows_ns=((1, 2), (3, 4)),
        money_nanos=[("RUB", 2**63 + 1)],
        blocked_nanos=[("RUB", 1)],
        holdings=[("ABC-A.MOEX", "0", -20, 0)],
        currency_rows=[("cash", "1.000000001")],
        portfolio_value_nanos=None,
    )

    read = AsyncMock(return_value=result)
    monkeypatch.setattr(accounts, "TBankSandboxAccount", SimpleNamespace(read=read))
    server = FastMCP("sandbox")
    register(server, Catalog(capture), sandbox=SandboxReads(accounts=account_config))
    async with create_connected_server_and_client_session(server) as client:
        tools = (await client.list_tools()).tools
        assert {t.name for t in tools} == set(MATRIX["mcp"]["read"] + MATRIX["mcp"]["accounts"])
        visible = await client.call_tool("accounts.list", {})
        assert _content(visible)["result"] == ["paper"]

        for alias in ("remote", "unknown"):
            assert (await client.call_tool("accounts.balance", {"account": alias})).isError
        read.assert_not_awaited()
        query = {"account": "paper"}
        wallet = await client.call_tool("accounts.balance", query)
        assert _content(wallet)["money"][0]["nanos"] == str(2**63 + 1)
        assert _content(wallet)["blocked"][0]["nanos"] == "1"
        assert _content(wallet)["positions_end_ns"] == "2"
        assert "private-paper" not in str(wallet.content)
        holdings = await client.call_tool("positions.list", query)
        assert _content(holdings)["holdings"][0]["quantity"] == "-20"
        assert _content(holdings)["currencies"][0]["quantity"] == "1.000000001"
        value = await client.call_tool("portfolio.value", query)
        assert _content(value)["value"] is None
        read.side_effect = RuntimeError("test-only private-paper")
        error = await client.call_tool("positions.list", query)
        assert error.isError
        assert "test-only" not in str(error.content)


@pytest.mark.asyncio
async def test_sandbox_reconciliation(
    capture: Path,
    account_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject malformed or unauthorized baselines and compare exact quantities.
    """
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp import accounts
    from nautilus_mcp.server import register

    result = SimpleNamespace(
        windows_ns=((1, 2), (3, 4)),
        money_nanos=[("RUB", 2**80), ("USD", 0)],
        blocked_nanos=[("RUB", 0)],
        holdings=[("ABC-A.MOEX", "uid", -20, 0)],
        currency_rows=[("cash", "1.000000001")],
    )

    read = AsyncMock(return_value=result)
    monkeypatch.setattr(accounts, "TBankSandboxAccount", SimpleNamespace(read=read))
    server = FastMCP("sandbox")
    register(server, Catalog(capture), sandbox=SandboxReads(accounts=account_config))
    async with create_connected_server_and_client_session(server) as client:
        query = {"account": "paper"}
        wallet = (await client.call_tool("accounts.balance", query)).structuredContent
        positions = (await client.call_tool("positions.list", query)).structuredContent
        assert wallet is not None
        assert positions is not None
        result.windows_ns = ((5, 6), (7, 8))
        result.money_nanos.reverse()
        result.currency_rows = [("cash", "1.0000000010")]

        for name, baseline in [
            ("reconciliation.cash", wallet),
            ("reconciliation.positions", positions),
        ]:
            check = await client.call_tool(name, {"expected": baseline})
            assert check.structuredContent is not None
            assert check.structuredContent["matched"]
            assert check.structuredContent["portfolio_end_ns"] == "8"
            read.reset_mock()
            denied = await client.call_tool(name, {"expected": baseline | {"account": "remote"}})
            assert denied.isError
            read.assert_not_awaited()

        for rows in [wallet["money"] * 2, [{"currency": "RUB", "nanos": "1e3"}]]:
            assert (
                await client.call_tool(
                    "reconciliation.cash",
                    {"expected": wallet | {"money": rows}},
                )
            ).isError
        read.assert_not_awaited()
        result.money_nanos = [("RUB", 2**80 + 1)]
        result.blocked_nanos = [("RUB", 1)]
        result.holdings = [("ABC-A.MOEX", "uid", -19, 1)]
        result.currency_rows = [("cash", "1.000000002")]
        cash = (
            await client.call_tool("reconciliation.cash", {"expected": wallet})
        ).structuredContent
        assert cash is not None
        assert not cash["matched"]
        assert [(d["key"], d["expected"], d["observed"]) for d in cash["differences"]] == [
            ("RUB", str(2**80), str(2**80 + 1)),
            ("USD", "0", None),
            ("RUB", "0", "1"),
        ]
        diff = (
            await client.call_tool("reconciliation.positions", {"expected": positions})
        ).structuredContent
        assert diff is not None
        assert not diff["matched"]
        assert [d["field"] for d in diff["differences"]] == [
            "units",
            "blocked_units",
            "currency_units",
        ]


@pytest.mark.asyncio
async def test_research_grid(capture: Path) -> None:
    """
    Check atomic grid retries, temporal separation and exact candidate ranking.
    """
    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp.jobs import Outcome
    from nautilus_mcp.jobs import Queue
    from nautilus_mcp.server import register

    queue = Queue(capture.with_suffix(".db"), "research")
    server = FastMCP("analysis")
    register(server, Catalog(capture), queue=queue)
    async with create_connected_server_and_client_session(server) as client:
        dates = await client.call_tool(
            "research.split",
            {"monday": TRIAL["monday"], "training": 2, "evaluation": 1},
        )
        assert dates.structuredContent == {
            "training": ["2026-11-23", "2026-11-30"],
            "evaluation": ["2026-12-07"],
        }
        args = {"candidates": [TRIAL, TRIAL | {"fast": 9}], "weeks": 3, "idempotency_key": "grid"}
        for bad in [
            {"weeks": 33},
            {"candidates": [TRIAL, TRIAL]},
            {"candidates": [TRIAL, TRIAL | {"slow": 5}]},
        ]:
            assert (await client.call_tool("optimization.grid", args | bad)).isError
        assert queue.claim() is None
        response = await client.call_tool("optimization.grid", args)
        ids = _content(response)["job_ids"]
        assert len(ids) == 6
        assert (
            await client.call_tool("optimization.grid", args)
        ).structuredContent == response.structuredContent
        assert (await client.call_tool("optimization.grid", args | {"weeks": 2})).isError

        for job_id, pnl in zip(ids, ["1", "2", "-10", "0", "4", "5"], strict=True):
            claimed = queue.claim()
            assert claimed is not None
            job, lease = claimed
            assert job.job_id == job_id
            assert queue.finish(
                job_id,
                lease,
                Outcome(
                    net_pnl_rub=pnl,
                    final_cash_rub=str(300000 + int(pnl)),
                    max_drawdown="0",
                    iterations=300,
                    closed_positions=1,
                    orders=2,
                    denied_orders=0,
                ),
            )
        assert queue.claim() is None
        folds = await client.call_tool(
            "research.walk_forward",
            {"job_ids": ids[::-1], "training": 1},
        )
        assert _content(folds)["result"] == [
            {
                "training": [ids[0]],
                "training_pnl_rub": "1",
                "evaluation": ids[1],
                "evaluation_pnl_rub": "2",
            },
            {
                "training": [ids[4]],
                "training_pnl_rub": "4",
                "evaluation": ids[5],
                "evaluation_pnl_rub": "5",
            },
        ]

        for invalid in [ids[:-1], [*ids, ids[0]], [ids[0], ids[2]]]:
            assert (
                await client.call_tool("research.walk_forward", {"job_ids": invalid, "training": 1})
            ).isError
        stability = await client.call_tool("optimization.stability", {"job_ids": ids[:3]})
        assert _content(stability)["total_pnl_rub"] == "-7"
        assert _content(stability)["positive_weeks"] == 2
        sensitivity = await client.call_tool(
            "optimization.sensitivity",
            {"job_ids": [ids[1], ids[4]], "parameter": "fast"},
        )
        assert _content(sensitivity)["changes_rub"] == {ids[4]: "2"}
        assert (
            await client.call_tool(
                "optimization.sensitivity",
                {"job_ids": [ids[1], ids[4]], "parameter": "fee"},
            )
        ).isError


@pytest.mark.asyncio
async def test_sandbox_monitor(capture: Path, account_config: Path) -> None:
    """
    Limit logs to complete numeric health events in the caller's account scope.
    """
    import asyncio
    import time

    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp.monitoring import WINDOW
    from nautilus_mcp.server import register

    log = account_config.with_name("private.log")
    source = await asyncio.to_thread(account_config.read_text, encoding="utf-8")
    config = source.replace("instruments=[]", f"instruments=[]\nsoak_log={json.dumps(str(log))}")
    await asyncio.to_thread(account_config.write_text, config, encoding="utf-8")
    now = time.time_ns()

    sample = {
        "sample_ns": now,
        "uptime_secs": 1000,
        "rss_bytes": 100,
        "quotes": 5,
        "max_delay_ns": -2,
        "secret": "private",
    }

    await asyncio.to_thread(
        log.write_text,
        "private" * WINDOW
        + "\nsubscription gap: private\n"
        + json.dumps({"checkpoint": f"reconcile-soak-{now}", "audit_ns": 200})
        + "\n"
        + json.dumps(sample)
        + '\n{"sample_ns": "private"}',
    )
    server = FastMCP("sandbox")
    register(server, Catalog(capture), sandbox=SandboxReads(accounts=account_config))
    async with create_connected_server_and_client_session(server) as client:
        for tool in MATRIX["mcp"]["monitoring"]:
            denied = await client.call_tool(tool, {"account": "remote"})
            assert denied.isError
            assert "private" not in str(denied.content)
        query = {"account": "paper"}
        health = _content(await client.call_tool("node.diagnostics", query))
        assert health["truncated"]
        assert health["warnings"] == ["gap"]
        assert health["last_checkpoint"]["audit_ns"] == "200"
        metrics = await client.call_tool("monitoring.metrics", query)
        assert _content(metrics)["max_delay_ns"] == "-2"
        assert _content(metrics)["time_ns"] == str(now)
        events = await client.call_tool("monitoring.logs", {**query, "limit": 2})
        assert "private" not in str(events.content)
        assert len(_content(events)["result"]) == 2
        assert (await client.call_tool("monitoring.logs", {**query, "limit": 101})).isError

        await asyncio.to_thread(
            log.write_text,
            json.dumps({**sample, "sample_ns": 1, "quotes": 0})
            + '\n{"sample_ns": "private"}\n[ERROR] private\n',
        )
        warnings = await client.call_tool("monitoring.alerts", query)
        assert set(_content(warnings)["result"]) == {
            "empty_quote_window",
            "sample_clock_or_timeout",
            "missing_checkpoint",
            "error",
            "invalid",
        }
        await asyncio.to_thread(log.unlink)
        error = await client.call_tool("monitoring.metrics", query)
        assert error.isError
        assert "private" not in str(error.content)


@pytest.fixture
def journal_config(account_config: Path) -> Path:
    """
    Opt in only the local sandbox alias to native journal reconciliation.
    """
    text = account_config.read_text(encoding="utf-8").replace(
        "local=true",
        'local=true\ncash_journal="private.journal"',
    )
    account_config.write_text(text, encoding="utf-8")
    return account_config


@pytest.mark.asyncio
async def test_sandbox_order_dates_keep_conflicts_and_redact_errors(
    account_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Keep cancellation-window changes visible and deny access to other aliases.
    """
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp import accounts

    text = (await asyncio.to_thread(account_config.read_text, encoding="utf-8")).replace(
        "local=true",
        'local=true\norder_date_journal="private.journal"',
    )
    await asyncio.to_thread(account_config.write_text, text, encoding="utf-8")
    compare = AsyncMock(return_value=(41, 32, 19, 32))
    monkeypatch.setattr(
        accounts,
        "TBankHistoryClient",
        lambda *_: SimpleNamespace(compare_sandbox_order_dates=compare),
    )
    server = FastMCP("sandbox")
    accounts.register_accounts(server, account_config)
    async with create_connected_server_and_client_session(server) as client:
        tool = "reconciliation.order_dates"
        assert (await client.call_tool(tool, {"account": "other"})).isError
        compare.assert_not_awaited()
        reply = await client.call_tool(tool, {"account": "paper"})
        assert reply.structuredContent == {
            "account": "paper",
            "checked": 41,
            "changed": 32,
            "changed_within_cancel_window": 19,
            "changed_matching_cancelled_operation": 32,
            "authorizes_trading": False,
        }
        compare.side_effect = [(1, 0, 1, 0), (1, 0, 0, 1), RuntimeError("private account")]

        for _ in range(3):
            failed = await client.call_tool(tool, {"account": "paper"})
            assert failed.isError
            assert "private" not in str(failed.content)


@pytest.mark.asyncio
async def test_sandbox_journal_cash_requires_independent_agreement(
    journal_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Refuse a clean result on conflicting history even with identical wallet snapshots.
    """
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp import accounts

    wallet = SimpleNamespace(
        windows_ns=((1, 2), (3, 4)),
        money_nanos=[("RUB", 2**80)],
        blocked_nanos=[],
    )

    read = AsyncMock(return_value=wallet)
    monkeypatch.setattr(accounts, "TBankSandboxAccount", SimpleNamespace(read=read))
    monkeypatch.setattr(accounts, "preview_inventory", lambda _: (object(), {"uid": "fund"}))

    result = SimpleNamespace(
        wallet_rub_nanos=2**80,
        operations_rub_nanos=2**80,
        orders_rub_nanos=2**80,
        journal_has_conflict=False,
        amounts_match=True,
        commissions=[],
    )

    audit = AsyncMock(return_value=result)
    factory = AsyncMock(return_value=SimpleNamespace(audit_cash_balance=audit))
    monkeypatch.setattr(
        accounts,
        "TBankSandboxExecutionClientConfig",
        SimpleNamespace(from_provider=factory),
    )
    server = FastMCP("sandbox")
    accounts.register_accounts(server, journal_config)
    async with create_connected_server_and_client_session(server) as client:
        reply = await client.call_tool("accounts.balance", {"account": "paper"})
        expected = reply.structuredContent
        assert expected is not None

        async def compare() -> dict[str, Any]:
            check = await client.call_tool("reconciliation.cash", {"expected": expected})
            assert not check.isError
            assert check.structuredContent is not None
            assert "private" not in str(check)
            return check.structuredContent

        denied = await client.call_tool(
            "reconciliation.cash",
            {"expected": expected | {"account": "remote"}},
        )
        assert denied.isError
        factory.assert_not_awaited()
        clean = await compare()
        assert clean["matched"]
        assert clean["journal"]["wallet_rub_nanos"] == str(2**80)
        assert factory.await_args is not None
        assert factory.await_args.args[2] == Path("private.journal")
        result.journal_has_conflict = True
        assert not (await compare())["matched"]
        result.journal_has_conflict = False
        result.wallet_rub_nanos += 1
        assert not (await compare())["matched"]
        result.wallet_rub_nanos -= 1
        result.amounts_match = False
        result.commissions = [
            SimpleNamespace(
                order_fee_rub_nanos=fee,
                posted_fee_rub_nanos=posted,
                instrument_id="ABC.MOEX",
            )
            for fee, posted in [(100, 101), (101, 100)]
        ]
        disputed = await compare()
        assert not disputed["matched"]
        assert disputed["differences"] == []
        assert disputed["journal"]["disputed_by_instrument"] == {"ABC.MOEX": 2}
        assert disputed["journal"]["posted_fee_excess_rub_nanos"] == {"ABC.MOEX": "1"}
        assert disputed["journal"]["posted_fee_shortfall_rub_nanos"] == {"ABC.MOEX": "1"}
        result.commissions.append(
            SimpleNamespace(
                order_fee_rub_nanos=0,
                posted_fee_rub_nanos=2**80,
                instrument_id="ABC.MOEX",
            ),
        )
        totals = (await compare())["journal"]
        assert totals["posted_fee_excess_rub_nanos"] == {"ABC.MOEX": str(2**80 + 1)}
        assert totals["posted_fee_shortfall_rub_nanos"] == {"ABC.MOEX": "1"}
        audit.side_effect = RuntimeError("private token and journal")
        failed = await client.call_tool("reconciliation.cash", {"expected": expected})
        assert failed.isError
        assert "private" not in str(failed)


def test_concurrent_workers_pin_one_instrument_revision(tmp_path: Path) -> None:
    """
    Reject a conflicting result even if independent workers finish together.
    """
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from nautilus_mcp.jobs import Outcome
    from nautilus_mcp.jobs import Queue
    from nautilus_mcp.jobs import Trial

    queue = Queue(tmp_path / "jobs.db", "revision")
    trial = Trial.model_validate(TRIAL)
    owners = ["first", "second"]
    for owner in owners:
        job = queue.command(owner, "create", "create", trial)
        queue.command(owner, "run", "run", job.job_id)

    outcome = Outcome(
        net_pnl_rub="0",
        final_cash_rub="300000",
        max_drawdown="0",
        iterations=300,
        closed_positions=0,
        orders=0,
        denied_orders=0,
    )

    barrier = Barrier(2, timeout=10)

    def publish(digest: str) -> None:
        worker = Queue(queue.path, queue.dataset)
        claim = worker.claim()
        assert claim is not None
        current, lease = claim
        barrier.wait()
        assert worker.finish(current.job_id, lease, outcome, input_sha256=digest)

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(publish, ["a" * 64, "b" * 64]))

    results = [queue.command(owner, "create", "create", trial) for owner in owners]
    final = [queue.get(owner, job.job_id) for owner, job in zip(owners, results, strict=True)]
    assert sorted(job.status for job in final) == ["completed", "failed"]
    for job in final:
        if job.status == "completed":
            assert job.result == outcome
            assert job.input_sha256 in {"a" * 64, "b" * 64}
        else:
            assert job.result is None
            assert job.input_sha256 is None


@pytest.mark.asyncio
async def test_decimal_option_history(tmp_path: Path) -> None:
    """
    Preserve decimal strikes across listing, coverage, research and quote reads.
    """
    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp.history import register_history

    from nautilus_trader.model import Bar
    from nautilus_trader.model import BarType
    from nautilus_trader.model import InstrumentId
    from nautilus_trader.model import Price
    from nautilus_trader.model import Quantity
    from nautilus_trader.model import QuoteTick
    from nautilus_trader.persistence import ParquetDataCatalog

    identifier = "CR12.4CA7-SPBOPT.MOEX"
    excluded = "CR12.5CA7-SPBOPT.MOEX"
    price = Price.from_str("0.12")
    size = Quantity.from_int(1)
    start = 1_798_500_000_000_000_000
    catalog = ParquetDataCatalog(str(tmp_path))

    for name in (identifier, excluded):
        kind = BarType.from_str(f"{name}-1-HOUR-LAST-EXTERNAL")
        catalog.write_bars([Bar(kind, price, price, price, price, size, start, start)])
        symbol = InstrumentId.from_str(name)
        catalog.write_quotes([QuoteTick(symbol, price, price, size, size, start, start)])

    invalid = {
        "../CR12.4CA7-SPBOPT.MOEX",
        "CR12..4CA7-SPBOPT.MOEX",
        "CR12.4CA7-SPBOPT.RTS",
        "CR12.4CA7-TQBR.MOEX",
        "ABC.DEF-SPBOPT.MOEX",
    }

    server = FastMCP("options")
    register_history(server, tmp_path, invalid | {identifier})
    query = {"instrument_id": identifier, "interval": "1-HOUR"}
    window = {"start_ns": str(start), "end_ns": str(start + 1)}
    async with create_connected_server_and_client_session(server) as client:
        rows = _content(await client.call_tool("catalog.series", {}))["result"]
        assert rows == [query | {"kind": "bars"}]
        coverage = _content(await client.call_tool("catalog.coverage", query))
        assert coverage["result"] == [[str(start), str(start)]]
        bars = await client.call_tool(
            "research.data",
            query | window | {"as_of_ns": str(start + 1)},
        )
        assert _content(bars)["rows"][0]["close"] == "0.12"
        quotes = await client.call_tool("market.quotes", window | {"instrument_id": identifier})
        assert len(_content(quotes)["result"]) == 1

        later = start + 2 * 3_600_000_000_000
        bar_type = BarType.from_str(f"{identifier}-1-HOUR-LAST-EXTERNAL")
        catalog.write_bars([Bar(bar_type, price, price, price, price, size, later, later)])
        summary = await client.call_tool("catalog.series", {"include_coverage": True})
        assert _content(summary)["result"] == [
            rows[0]
            | {
                "coverage": {"first_ns": str(start), "last_ns": str(later), "interval_count": 2},
            },
        ]
        page = await client.call_tool("catalog.series", {"offset": 1, "include_coverage": True})
        assert _content(page)["result"] == []

        for name in invalid | {excluded}:
            result = await client.call_tool("catalog.coverage", query | {"instrument_id": name})
            assert result.isError


@pytest.mark.asyncio
async def test_revision_bars(tmp_path: Path) -> None:
    """
    Keep receipt cutoffs and export provenance when reading a pinned bar.
    """
    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session
    from nautilus_mcp.history import register_history

    from nautilus_trader.model import Bar
    from nautilus_trader.model import BarType
    from nautilus_trader.model import Price
    from nautilus_trader.model import Quantity
    from nautilus_trader.persistence import ParquetDataCatalog

    directory = tmp_path / "default"
    directory.mkdir()
    revision = "b" * 64
    target = tmp_path / "catalog-revisions" / revision
    target.mkdir(parents=True)
    catalog = ParquetDataCatalog(str(target))
    price = Price.from_str("103.27")
    bar_type = BarType.from_str("ABC-A.MOEX-1-MINUTE-LAST-EXTERNAL")
    start = 1_700_000_000_000_000_001
    catalog.write_bars(
        [
            Bar(bar_type, price, price, price, price, Quantity.from_str("10"), start - 1, start),
        ],
    )
    server = FastMCP("test")
    register_history(server, directory, {"ABC-A.MOEX"}, jobs=tmp_path / "jobs.db")

    args = {
        "instrument_id": "ABC-A.MOEX",
        "interval": "1-MINUTE",
        "start_ns": str(start),
        "end_ns": str(start + 1),
    }

    async with create_connected_server_and_client_session(server) as client:
        assert _content(await client.call_tool("market.bars", args))["result"] == []
        args["catalog_revision"] = revision
        rows = _content(await client.call_tool("market.bars", args))["result"]
        assert rows[0]["close"] == "103.27"
        exported = _content(await client.call_tool("catalog.export", args))
        header, candle = map(json.loads, exported["jsonl"].splitlines())
        assert header["catalog_revision"] == revision
        assert candle == rows[0]
        dataset = await client.call_tool("research.data", args | {"as_of_ns": str(start + 1)})
        assert _content(dataset)["rows"] == rows
        assert (await client.call_tool("research.data", args | {"as_of_ns": str(start)})).isError

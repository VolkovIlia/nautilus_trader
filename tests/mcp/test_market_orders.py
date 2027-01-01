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
Validate simulated market orders, positions and risk admission over MCP.
"""

import json
from pathlib import Path

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import market_orders
from nautilus_mcp.server import Catalog


SHARE = {
    "family": "Shares",
    "ticker": "SBER",
    "board": "TQBR",
    "uid": "share",
    "native_id": "SBER-TQBR.MOEX",
    "broker_lot": 10,
    "broker_tick": "0.01",
    "api_trade_available": False,
    "figi": None,
    "exact_native_grid": True,
    "specification": {"currency": "rub"},
}

QUOTE = {"uid": "share", "lots": 2, "bid": "100.00", "ask": "100.03", "commission_rub": "1.37"}
ROUND_TRIP = QUOTE | {"exit_bid": "110.00", "exit_ask": "110.03"}


def _server(path: Path, *rows: dict) -> FastMCP:
    source = path / "listings.jsonl"
    source.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
    server = FastMCP()
    market_orders.register_market_orders(server, Catalog(source))
    return server


@pytest.mark.asyncio
async def test_market_order_isolated_buy_and_covered_sale(tmp_path: Path) -> None:
    """
    Start each simulation flat.

    Seed the covered sale independently from prior purchases.

    """
    server = _server(tmp_path, SHARE)
    async with create_connected_server_and_client_session(server) as client:
        tools = (await client.list_tools()).tools
        assert {t.name for t in tools} == {"orders.market", "positions.long", "positions.short"}
        for tool in tools:
            assert tool.annotations is not None
            assert tool.annotations.readOnlyHint
            assert not tool.annotations.destructiveHint
            assert not tool.annotations.openWorldHint
            assert set(tool.inputSchema["properties"]) == {"order"}
            assert tool.outputSchema

        for side in ["BUY", "SELL", "BUY"]:
            result = await client.call_tool("orders.market", {"order": QUOTE | {"side": side}})
            assert not result.isError, result
            data = result.structuredContent
            assert data is not None
            assert data["environment"] == "backtest"
            assert data["account_type"] == "CASH"
            assert data["synthetic_quotes"]
            assert not data["broker_submitted"]
            assert data["instrument_id"] == "SBER-TQBR.MOEX"
            assert data["lot_size"] == 10
            assert data["lots"] == 2
            fills = data["fills"]
            assert fills[0]["units"] == 20
            assert fills[0]["price_rub"] == "100.03"
            assert fills[0]["side"] == "BUY"
            assert fills[0]["net_units"] == 20
            if side == "BUY":
                assert len(fills) == 1
                assert fills[0]["role"] == "entry"
                assert data["final_net_units"] == 20
                assert data["realized_pnl_rub"] == "-1.37"
            else:
                assert [f["role"] for f in fills] == ["seed", "exit"]
                assert fills[1]["side"] == "SELL"
                assert fills[1]["price_rub"] == "100.00"
                assert fills[1]["reduce_only"]
                assert data["final_net_units"] == 0
                assert data["realized_pnl_rub"] == "-3.34"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("position", "kind", "sides", "prices", "net", "pnl"),
    [
        ("long", "CASH", ["BUY", "SELL"], ["100.03", "110.00"], 20, "196.66"),
        ("short", "MARGIN", ["SELL", "BUY"], ["100.00", "110.03"], -20, "-203.34"),
    ],
)
async def test_native_round_trip(
    tmp_path: Path,
    position: str,
    kind: str,
    sides: list[str],
    prices: list[str],
    net: int,
    pnl: str,
) -> None:
    """
    Check entry, reduce-only exit, commissions and net portfolio result for both sides.
    """
    server = _server(tmp_path, SHARE)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(f"positions.{position}", {"order": ROUND_TRIP})

    assert not result.isError, result
    data = result.structuredContent
    assert data is not None
    assert data["environment"] == "backtest"
    assert data["synthetic_quotes"]
    assert not data["broker_submitted"]
    assert data["account_type"] == kind
    assert data["realized_pnl_rub"] == pnl
    assert data["final_net_units"] == 0
    fills = data["fills"]
    assert [f["role"] for f in fills] == ["entry", "exit"]
    assert [f["side"] for f in fills] == sides
    assert [f["price_rub"] for f in fills] == prices
    assert [f["units"] for f in fills] == [20, 20]
    assert [f["net_units"] for f in fills] == [net, 0]
    assert [f["commission_rub"] for f in fills] == ["1.37", "1.37"]
    assert [f["reduce_only"] for f in fills] == [False, True]


@pytest.mark.asyncio
async def test_native_risk_blocks_oversized_simulation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Tighten only the engine limit while keeping both orders inside the input grid.
    """
    monkeypatch.setattr(market_orders, "MAX_NOTIONAL_RUB", 2000)
    server = _server(tmp_path, SHARE)
    async with create_connected_server_and_client_session(server) as client:
        buy = QUOTE | {"side": "BUY"}
        denied = await client.call_tool("orders.market", {"order": buy})
        assert denied.isError
        assert denied.structuredContent is None
        allowed = await client.call_tool("orders.market", {"order": buy | {"lots": 1}})
        assert not allowed.isError, allowed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"uid": "unknown"},
        {"account": "real"},
        {"side": "SELL"},
        {"lots": 0},
        {"lots": 65},
        {"lots": True},
        {"bid": "0"},
        {"bid": "100.03"},
        {"ask": "100.031"},
        {"exit_bid": "110.04"},
        {"exit_ask": "110.031"},
        {"exit_ask": "9999999999"},
        {"commission_rub": "1.001"},
        {"commission_rub": -1},
        {"commission_rub": "1e2"},
        {"environment": "production"},
    ],
)
async def test_reject_unsafe_short_requests(tmp_path: Path, change: dict) -> None:
    """
    Reject malformed terms and any attempt to reroute synthetic orders.
    """
    server = _server(tmp_path, SHARE)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("positions.short", {"order": ROUND_TRIP | change})
    assert result.isError
    assert result.structuredContent is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rows",
    [
        [SHARE, SHARE | {"uid": "duplicate"}],
        [SHARE | {"family": "Futures"}],
        [SHARE | {"exact_native_grid": False}],
        [SHARE | {"specification": {"currency": "usd"}}],
    ],
)
async def test_require_unique_share_and_valid_grid(tmp_path: Path, rows: list[dict]) -> None:
    """
    Require distinct unambiguous listings with the operator's exact RUB share grid.
    """
    server = _server(tmp_path, *rows)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("positions.long", {"order": ROUND_TRIP})
    assert result.isError
    assert result.structuredContent is None


@pytest.mark.asyncio
async def test_fund_cash_simulations_use_native_lots_and_three_decimal_ticks(
    tmp_path: Path,
) -> None:
    """
    Verify cash fund fills, exact fees and the share-only short boundary.
    """
    fund = SHARE | {
        "family": "Etfs",
        "uid": "fund",
        "ticker": "SBMX",
        "native_id": "SBMX-TQBR.MOEX",
        "broker_lot": 1,
        "broker_tick": "0.001",
    }

    quote = {
        "uid": "fund",
        "lots": 2,
        "bid": "15.973",
        "ask": "15.998",
        "commission_rub": "0.02",
    }

    cycle = quote | {"exit_bid": "16.019", "exit_ask": "16.020"}
    async with create_connected_server_and_client_session(_server(tmp_path, fund)) as client:
        for tool, order, pnl in [
            ("orders.market", quote | {"side": "SELL"}, "-0.09"),
            ("positions.long", cycle, "0.002"),
        ]:
            result = await client.call_tool(tool, {"order": order})
            assert not result.isError, result
            data = result.structuredContent
            assert data is not None
            assert data["instrument_id"] == fund["native_id"]
            assert data["account_type"] == "CASH"
            assert not data["broker_submitted"]
            assert data["final_net_units"] == 0
            assert [fill["units"] for fill in data["fills"]] == [2, 2]
            assert data["fills"][1]["reduce_only"]
            assert data["realized_pnl_rub"] == pnl

        assert (await client.call_tool("positions.short", {"order": cycle})).isError
        off_grid = cycle | {"exit_bid": "16.0191"}
        assert (await client.call_tool("positions.long", {"order": off_grid})).isError

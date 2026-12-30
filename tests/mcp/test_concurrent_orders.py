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
Exercise concurrent native limit buy reservations through MCP.
"""

import json
from decimal import Decimal
from pathlib import Path

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import concurrent_orders
from nautilus_mcp.concurrent_orders import register_concurrent_orders
from nautilus_mcp.server import Catalog
from test_algorithm import SHARE

from nautilus_trader.common import Cache
from nautilus_trader.model import Currency
from nautilus_trader.model import Venue


TOOL = "orders.concurrent"
OTHER = SHARE | {"ticker": "VTBR", "uid": "other", "native_id": "VTBR-TQBR.MOEX", "broker_lot": 1}
FIRST = {"uid": "share", "lots": 1, "bid": "10", "ask": "11"}
SECOND = {"uid": "other", "lots": 2, "bid": "25", "ask": "26"}


def _server(path: Path, *rows: dict) -> FastMCP:
    source = path / "listings.jsonl"
    source.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
    server = FastMCP()
    register_concurrent_orders(server, Catalog(source))
    return server


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("cash", "expected", "locked"),
    [
        ("200", ["ACCEPTED", "ACCEPTED"], 150),
        ("150", ["ACCEPTED", "ACCEPTED"], 150),
        ("149.99", ["ACCEPTED", "DENIED"], 100),
        ("50", ["DENIED", "ACCEPTED"], 50),
        ("49.99", ["DENIED", "DENIED"], 0),
    ],
)
async def test_reserve_and_cancel(
    tmp_path: Path,
    cash: str,
    expected: list[str],
    locked: int,
) -> None:
    """
    Only reserve accepted orders and restore all funds after cancellation.
    """
    server = _server(tmp_path, SHARE, OTHER)
    async with create_connected_server_and_client_session(server) as client:
        (tool,) = (await client.list_tools()).tools
        assert tool.name == TOOL
        assert tool.annotations is not None
        assert tool.annotations.readOnlyHint
        assert set(tool.inputSchema["properties"]) == {"cash_rub", "orders"}
        result = await client.call_tool(TOOL, {"cash_rub": cash, "orders": [FIRST, SECOND]})
    assert not result.isError, result
    data = result.structuredContent
    assert data is not None
    assert data["synthetic_quote"] is True
    assert data["broker_submitted"] is False
    assert data["fee_rub"] == "0"
    assert data["cash_rub"] == cash
    orders = data["orders"]
    assert [o["order"] for o in orders] == [FIRST, SECOND]
    assert [o["instrument_id"] for o in orders] == [SHARE["native_id"], OTHER["native_id"]]
    assert [o["units"] for o in orders] == [10, 2]
    assert [Decimal(o["notional_rub"]) for o in orders] == [100, 50]
    assert [o["status"] for o in orders] == expected
    for order in orders:
        if order["status"] == "ACCEPTED":
            assert order["final_status"] == "CANCELED"
            assert order["denial_code"] is None
        else:
            assert order["final_status"] == "DENIED"
            assert order["denial_code"] == "NOTIONAL_EXCEEDS_FREE_BALANCE"
    assert Decimal(data["before_cancel"]["locked_rub"]) == locked
    assert Decimal(data["before_cancel"]["free_rub"]) == Decimal(cash) - locked
    assert Decimal(data["after_cancel"]["locked_rub"]) == 0
    assert Decimal(data["after_cancel"]["free_rub"]) == Decimal(cash)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("cash", "orders"),
    [
        ("0", [FIRST, SECOND]),
        ("200000000.01", [FIRST, SECOND]),
        ("150", [FIRST]),
        ("150", [FIRST, SECOND, FIRST]),
        ("150", [FIRST, FIRST]),
        ("150", [FIRST, SECOND | {"uid": "missing"}]),
        ("150", [FIRST, SECOND | {"lots": True}]),
        ("150", [FIRST, SECOND | {"bid": "25.001"}]),
        ("150", [FIRST, SECOND | {"ask": "25"}]),
        ("150", [FIRST, SECOND | {"side": "SELL"}]),
    ],
)
async def test_invalid_requests(tmp_path: Path, cash: str, orders: list[dict]) -> None:
    """
    Refuse unknown shares, duplicate orders, invalid quotes and unsafe inputs.
    """
    server = _server(tmp_path, SHARE, OTHER)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(TOOL, {"cash_rub": cash, "orders": orders})
    assert result.isError
    assert result.structuredContent is None


@pytest.mark.asyncio
async def test_reverse_priority(tmp_path: Path) -> None:
    """
    Preserve input priority when either order alone fits the available funds.
    """
    server = _server(tmp_path, SHARE, OTHER)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(TOOL, {"cash_rub": "100", "orders": [SECOND, FIRST]})
    assert not result.isError, result
    data = result.structuredContent
    assert data is not None
    assert [o["status"] for o in data["orders"]] == ["ACCEPTED", "DENIED"]
    assert Decimal(data["before_cancel"]["locked_rub"]) == Decimal(50)


@pytest.mark.asyncio
async def test_incomplete_reservation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Refuse to report success if even a nanoruble of the reservation is missing.
    """
    original = concurrent_orders._balance

    def incomplete(cache: Cache, venue: Venue, rub: Currency) -> concurrent_orders.Balance:
        balance = original(cache, venue, rub)
        if Decimal(balance.locked_rub):
            balance.locked_rub = "149.999999999"
            balance.free_rub = "0.000000001"
        return balance

    monkeypatch.setattr(concurrent_orders, "_balance", incomplete)
    server = _server(tmp_path, SHARE, OTHER)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(TOOL, {"cash_rub": "150", "orders": [FIRST, SECOND]})
    assert result.isError
    assert result.structuredContent is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("cash", "second", "locked"),
    [
        ("200.000000020", "ACCEPTED", "200.000000020"),
        ("200.000000019", "DENIED", "100.000000010"),
    ],
)
async def test_reserve_at_nanoruble_boundary(
    tmp_path: Path,
    cash: str,
    second: str,
    locked: str,
) -> None:
    """
    Reject the second bid when shared buying power is one nanoruble short.
    """
    grid = {"broker_tick": "0.000000001", "broker_lot": 10}
    server = _server(tmp_path, SHARE | grid, OTHER | grid)
    bid = {"lots": 1, "bid": "10.000000001", "ask": "10.000000002"}
    orders = [FIRST | bid, SECOND | bid]
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(TOOL, {"cash_rub": cash, "orders": orders})
    assert not result.isError, result
    data = result.structuredContent
    assert data is not None
    assert [row["status"] for row in data["orders"]] == ["ACCEPTED", second]
    assert Decimal(data["before_cancel"]["locked_rub"]) == Decimal(locked)
    assert Decimal(data["after_cancel"]["free_rub"]) == Decimal(cash)

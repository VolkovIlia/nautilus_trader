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
Check exact sandbox exposure and portfolio ratios across non-atomic observations.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.portfolio import register_portfolio

from nautilus_trader.model import InstrumentId


WINDOWS = {
    "account": "paper",
    "positions_start_ns": "1700000000000000001",
    "positions_end_ns": "1700000000000000002",
    "portfolio_start_ns": "1700000000000000003",
    "portfolio_end_ns": "1700000000000000004",
}


@pytest.mark.asyncio
async def test_portfolio_exposure_preserves_units() -> None:
    """
    Preserve blocked, signed and large quantities exactly.
    """
    data = SimpleNamespace(
        holdings=[
            (InstrumentId.from_str("ABC-TQBR.MOEX"), "a", 30, 10),
            (InstrumentId.from_str("XYZ-TQBR.MOEX"), "b", -(2**63), 0),
            (InstrumentId.from_str("ETF-TQTF.MOEX"), "c", 0, 0),
        ],
        currency_rows=[("cash", "1.000000001")],
        portfolio_value_nanos=("RUB", 3 * (2**63 + 1)),
        money_nanos=[("CNY", 10), ("RUB", 2**63 + 1)],
        blocked_nanos=[("CNY", 1), ("RUB", 0)],
    )

    observe = AsyncMock(return_value=(data, WINDOWS))
    server = FastMCP("sandbox")
    register_portfolio(server, observe)
    async with create_connected_server_and_client_session(server) as client:
        for tool in (await client.list_tools()).tools:
            assert tool.annotations is not None
            assert tool.annotations.readOnlyHint
            assert set(tool.inputSchema["properties"]) == {"account"}
            assert (await client.call_tool(tool.name, {"account": "../credentials"})).isError

        observe.assert_not_awaited()
        exposure = await client.call_tool("portfolio.exposure", {"account": "paper"})
        assert exposure.structuredContent == WINDOWS | {
            "securities": [
                {
                    "instrument_id": "ABC-TQBR.MOEX",
                    "uid": "a",
                    "side": "long",
                    "signed_units": "30",
                    "absolute_units": "30",
                    "blocked_units": "10",
                    "unblocked_units": "20",
                },
                {
                    "instrument_id": "XYZ-TQBR.MOEX",
                    "uid": "b",
                    "side": "short",
                    "signed_units": str(-(2**63)),
                    "absolute_units": str(2**63),
                    "blocked_units": "0",
                    "unblocked_units": str(-(2**63)),
                },
                {
                    "instrument_id": "ETF-TQTF.MOEX",
                    "uid": "c",
                    "side": "flat",
                    "signed_units": "0",
                    "absolute_units": "0",
                    "blocked_units": "0",
                    "unblocked_units": "0",
                },
            ],
            "currencies": [{"uid": "cash", "quantity": "1.000000001"}],
        }

        allocation = await client.call_tool("portfolio.allocation", {"account": "paper"})
        assert allocation.structuredContent == WINDOWS | {
            "long_securities": 1,
            "short_securities": 1,
            "flat_securities": 1,
            "blocked_securities": 1,
            "valuation_currency": "RUB",
            "portfolio_value_nanos": str(3 * (2**63 + 1)),
            "reported_money_nanos": str(2**63 + 1),
            "reported_money_to_value": {"numerator": "1", "denominator": "3"},
            "ratio_status": "available",
        }
        assert observe.await_count == 2

        observe.side_effect = ValueError("Unknown sandbox account")

        for name in ("portfolio.exposure", "portfolio.allocation"):
            assert (await client.call_tool(name, {"account": "other"})).isError
            observe.assert_awaited_with("other")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("valuation", "blocked", "status"),
    [
        (None, [], "missing_valuation"),
        (("RUB", 0), [], "nonpositive_valuation"),
        (("RUB", -1), [], "nonpositive_valuation"),
        (("CNY", 200), [], "missing_matching_wallet"),
        (("RUB", 200), [("RUB", 1)], "blocked_matching_currency"),
    ],
)
async def test_allocation_withholds_ambiguous_ratio(
    valuation: tuple[str, int] | None,
    blocked: list[tuple[str, int]],
    status: str,
) -> None:
    """
    Keep unavailable valuations distinct from zero cash.
    """
    data = SimpleNamespace(
        holdings=[],
        portfolio_value_nanos=valuation,
        money_nanos=[("RUB", 100)],
        blocked_nanos=blocked,
    )

    observe = AsyncMock(return_value=(data, WINDOWS))
    server = FastMCP("sandbox")
    register_portfolio(server, observe)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("portfolio.allocation", {"account": "paper"})
        assert result.structuredContent is not None
        assert result.structuredContent["reported_money_to_value"] is None
        assert result.structuredContent["ratio_status"] == status
        assert result.structuredContent["long_securities"] == 0
        assert result.structuredContent["short_securities"] == 0
        observe.assert_awaited_once_with("paper")

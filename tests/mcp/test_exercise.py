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
Check synthetic expiry through an in-memory MCP session and native Portfolio.
"""

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.exercise import register_exercise


CALL = {
    "kind": "Call",
    "action": "Exercise",
    "strike_rub": "200.01",
    "settlement_price_rub": "220.02",
    "premium_per_contract_rub": "20.05",
    "contracts": 2,
    "units_per_contract": 10,
    "settlement_fee_per_contract_rub": "0.55",
    "exercise_fee_per_contract_rub": "1.25",
}

PUT = CALL | {"kind": "Put", "action": "Assignment", "settlement_price_rub": "180.00"}
LAPSE = CALL | {"action": "Lapse", "exercise_fee_per_contract_rub": "0"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tool", "scenario", "payoff", "cash", "equity"),
    [
        ("exercise", CALL, "400.20", "1000000356.50", "1000000356.50"),
        ("exercise", PUT, "-400.20", "999999636.30", "999999636.30"),
        (
            "exercise",
            CALL | {"action": "Assignment"},
            "-400.20",
            "999999636.30",
            "999999636.30",
        ),
        (
            "exercise",
            CALL | {"kind": "Put", "settlement_price_rub": "0"},
            "4000.20",
            "1000003956.50",
            "1000003956.50",
        ),
        (
            "exercise",
            CALL | {"settlement_price_rub": "200.01"},
            "0.00",
            "999999956.30",
            "999999956.30",
        ),
        ("exercise", LAPSE, "0.00", "999999958.80", "999999958.80"),
        ("delivery", CALL, None, "999995956.10", "1000000356.50"),
        ("delivery", PUT, None, "999996036.30", "999999636.30"),
    ],
)
async def test_settlement(
    tool: str,
    scenario: dict,
    payoff: str | None,
    cash: str,
    equity: str,
) -> None:
    """
    Distinguish cash, explicit lapse even in the money, and incoming shares at strike.
    """
    server = FastMCP()
    register_exercise(server)
    async with create_connected_server_and_client_session(server) as client:
        for entry in (await client.list_tools()).tools:
            assert entry.annotations is not None
            assert entry.annotations.readOnlyHint
            assert not entry.annotations.openWorldHint
            assert set(entry.inputSchema["properties"]) == {"scenario"}
        response = await client.call_tool(f"derivatives.{tool}", {"scenario": scenario})

    assert not response.isError, response
    result = response.structuredContent
    assert result is not None
    assert result["scenario"] == scenario
    assert result["synthetic"] is True
    assert result["broker_submitted"] is False
    assert result["broker_confirmed"] is False
    assert result["signed_contracts"] == (-2 if scenario["action"] == "Assignment" else 2)
    assert result["posted_option_cash_rub"] == payoff
    assert result["opening_cash_rub"] == "1000000000.00"
    assert result["ending_cash_rub"] == cash
    assert result["ending_equity_rub"] == equity
    assert result["settlement"] == ("Security" if tool == "delivery" else "Cash")
    assert result["delivered_units"] == (20 if tool == "delivery" else 0)
    assert result["delivery_basis_rub"] == ("4000.20" if tool == "delivery" else "0.00")


@pytest.mark.asyncio
async def test_reject_unsupported_instructions() -> None:
    """
    Reject ambiguous inputs, oversized scenarios and delivery out of an empty inventory.
    """
    server = FastMCP()
    register_exercise(server)
    async with create_connected_server_and_client_session(server) as client:
        for update in (
            {"contracts": True},
            {"contracts": 65},
            {"units_per_contract": 101},
            {"strike_rub": "0"},
            {"premium_per_contract_rub": "0"},
            {"settlement_price_rub": 200.05},
            {"settlement_price_rub": "200.001"},
            {"settlement_price_rub": "100000"},
            {"exercise_fee_per_contract_rub": "-1"},
            {"action": "Lapse"},
            {"authorization_id": "unauthorized"},
            {"account": "production"},
            {"source_sha256": "a" * 64},
        ):
            response = await client.call_tool("derivatives.exercise", {"scenario": CALL | update})
            assert response.isError, update

        for scenario in (CALL | {"kind": "Put"}, PUT | {"kind": "Call"}, LAPSE):
            response = await client.call_tool("derivatives.delivery", {"scenario": scenario})
            assert response.isError, scenario

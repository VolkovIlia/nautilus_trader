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
Check independent funded scenarios with simulated broker calls.
"""

import json
from decimal import localcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import derivative_risk
from nautilus_mcp import scenarios
from nautilus_mcp.accounts import AccountFiles
from nautilus_mcp.accounts import Source
from nautilus_mcp.accounts import register_accounts
from nautilus_mcp.scenarios import register_scenarios
from pydantic import SecretStr
from test_derivative_risk import FUTURE
from test_derivative_risk import NOW
from test_derivative_risk import OPTION
from test_derivative_risk import _inventory
from test_derivative_risk import _rows
from test_previews import ORDER
from test_previews import _scope

from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.model import Money
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price


TOOL = "sandbox.scenarios"
SELL = ORDER | {"uid": "fund", "side": "SELL", "lots": 1, "price": "22.51"}
PAIR = {"name": "pair", "orders": [ORDER, SELL]}
SINGLE = {"name": "single", "orders": [ORDER]}
CAPS = {"max_purchase_rub": "1000.000000001", "max_gross_exposure_rub": "3000"}
REQUEST = {"account": "paper", "scenarios": [PAIR, SINGLE], "exposure": CAPS}
type Feed = tuple[FastMCP, Mock]


def _quote(lots: int = 2) -> SimpleNamespace:
    return SimpleNamespace(
        lots=lots,
        max_lots=3,
        principal=Money.from_str_exact("105.47 RUB"),
        commission=Money.from_str_exact("0.052735001 RUB"),
        estimated_cash_movement=Money.from_str_exact("105.522735001 RUB"),
        accrued_interest=None,
    )


@pytest.fixture
def feed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Feed:
    """
    Attach the scenarios tool to the configured account alias and native inventory.
    """
    factory = Mock(spec=TBankHistoryClient)
    sale = _quote(1)
    sale.principal = Money.from_str_exact("22.51 RUB")
    sale.estimated_cash_movement = Money.from_str_exact("22.457264999 RUB")
    factory.return_value.preview_cash_orders = AsyncMock(side_effect=[[_quote(), sale], [_quote()]])
    factory.return_value.preview_delivery_orders = AsyncMock(return_value=[_quote()])
    monkeypatch.setattr(scenarios, "TBankHistoryClient", factory)
    server = FastMCP()
    register_accounts(server, _scope(tmp_path))
    return server, factory


@pytest.mark.asyncio
async def test_alternatives_use_one_native_batch_each(feed: Feed) -> None:
    """
    Verify limits, costs, lots and sides independently for each scenario.
    """
    server, factory = feed
    async with create_connected_server_and_client_session(server) as client:
        tools = (await client.list_tools()).tools
        tool = next(t for t in tools if t.name == TOOL)
        assert tool.annotations is not None
        assert tool.annotations.readOnlyHint
        with localcontext() as context:
            context.prec = 4
            result = await client.call_tool(TOOL, REQUEST)
    assert not result.isError, result
    assert "private-paper" not in str(result)
    assert "test-only" not in str(result)
    data = result.structuredContent
    assert data is not None
    assert data["submitted"] is data["reserved"] is False
    assert data["exposure"] == CAPS
    pair, single = data["scenarios"]
    assert [pair["name"], single["name"]] == ["pair", "single"]
    assert int(pair["received_ns"]) <= int(single["started_ns"])
    assert pair["commission_rub"] == "0.105470002"
    assert single["commission_rub"] == "0.052735001"
    assert [r["cash_direction"] for r in pair["cash"]] == ["debit", "credit"]
    assert all(r["coverage_checked"] for r in pair["cash"])
    factory.assert_called_with("sandbox", "test-only", 12)
    first, second = factory.return_value.preview_cash_orders.await_args_list
    provider = first.args[0]
    assert first.args[1] == "private-paper"
    assert first.args[2] == [
        (provider.id_by_uid("share"), OrderSide.BUY, 2, Price.from_str("52.735")),
        (provider.id_by_uid("fund"), OrderSide.SELL, 1, Price.from_str("22.51")),
    ]
    assert second.args[2] == first.args[2][:1]
    assert first.kwargs == second.kwargs
    assert json.loads(first.kwargs["exposure_limits_json"]) == {
        "max_purchase_rub_nanos": 1_000_000_000_001,
        "max_gross_exposure_rub_nanos": 3_000_000_000_000,
    }
    factory.return_value.preview_delivery_orders.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["securities", "delivery"])
async def test_native_preview_value_limit(feed: Feed, route: str) -> None:
    """
    Route every cash leg to the bounded client and preserve the operator's precision.
    """
    server, factory = feed
    base = factory.return_value
    capped = base.with_cash_preview_value_limit.return_value
    exposure = CAPS | {"max_order_value_rub": "1000.000000009"}
    request = REQUEST | {"exposure": exposure}

    if route == "delivery":
        basket = {"name": "currency", "orders": [ORDER | {"uid": "cny", "price": "11.25"}]}
        request = request | {"account": "fx", "scenarios": [basket]}
        capped.preview_delivery_orders = AsyncMock(return_value=[_quote()])
    else:
        capped.preview_cash_orders = AsyncMock(side_effect=base.preview_cash_orders.side_effect)

    async with create_connected_server_and_client_session(server) as client:
        with localcontext() as context:
            context.prec = 4
            result = await client.call_tool(TOOL, request)

    assert not result.isError, result
    assert result.structuredContent is not None
    assert result.structuredContent["exposure"] == exposure
    assert base.with_cash_preview_value_limit.call_count == len(request["scenarios"])
    base.with_cash_preview_value_limit.assert_called_with(1_000_000_000_009)
    base.preview_cash_orders.assert_not_awaited()
    base.preview_delivery_orders.assert_not_awaited()


@pytest.mark.asyncio
async def test_delivery_route(feed: Feed) -> None:
    """
    Use native delivery coverage for currency lots.
    """
    server, factory = feed
    basket = {"name": "currency", "orders": [ORDER | {"uid": "cny", "price": "11.25"}]}
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(TOOL, {"account": "fx", "scenarios": [basket]})
    assert result.structuredContent is not None
    (row,) = result.structuredContent["scenarios"]
    assert row["route"] == "delivery"
    assert row["cash"][0]["price_unit"] == "rub_per_quote_nominal"
    factory.return_value.preview_delivery_orders.assert_awaited_once()
    factory.return_value.preview_cash_orders.assert_not_awaited()


@pytest.mark.asyncio
async def test_derivative_alternative(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Verify margin coverage, exchange closure and purchase cap rejection.
    """
    path = tmp_path / "secret"
    path.write_text("test-only", encoding="utf-8")

    source = Source(
        AccountFiles(
            broker_account=SecretStr("private"),
            token_file=path,
            instruments=_inventory(tmp_path),
            readers=set(),
        ),
    )

    factory = Mock(spec=TBankHistoryClient)
    factory.return_value.preview_derivative_orders = AsyncMock(side_effect=_rows)
    monkeypatch.setattr(derivative_risk, "TBankHistoryClient", factory)
    for module in (scenarios, derivative_risk):
        monkeypatch.setattr(module, "time", SimpleNamespace(time_ns=lambda: NOW))
    server = FastMCP()
    register_scenarios(server, {"paper": source}, lambda: ["paper"])
    plan = {"account": "paper", "scenarios": [{"name": "contracts", "orders": [FUTURE, OPTION]}]}
    async with create_connected_server_and_client_session(server) as client:
        async with source.lock:
            assert (await client.call_tool(TOOL, plan)).isError
        assert (await client.call_tool(TOOL, plan | {"exposure": CAPS})).isError
        result = await client.call_tool(TOOL, plan)
    assert result.structuredContent is not None
    (row,) = result.structuredContent["scenarios"]
    assert row["commission_rub"] == "0.000000002"
    assert row["derivative_observed_ns"] == str(NOW)
    assert row["derivatives"][0]["exchange_limit_orders"] is False
    assert row["derivatives"][1]["remaining_cash_rub"] == "43.999999998"
    factory.return_value.preview_derivative_orders.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"account": "hidden"},
        {"scenarios": []},
        {"scenarios": [PAIR, PAIR]},
        {"scenarios": [PAIR, SINGLE | {"orders": [ORDER, ORDER]}]},
        {"scenarios": [PAIR, SINGLE | {"orders": [ORDER | {"uid": "unknown"}]}]},
        {"scenarios": [PAIR, SINGLE | {"orders": [ORDER | {"price": "0"}]}]},
        {"exposure": CAPS | {"max_order_value_rub": "0"}},
        {"exposure": CAPS | {"max_order_value_rub": "1.0000000001"}},
        {"exposure": CAPS | {"max_order_value_rub": 1.0}},
        {"exposure": CAPS | {"max_purchase_rub": "0"}},
        {"exposure": CAPS | {"max_purchase_rub": 1.0}},
    ],
)
async def test_reject_before_reads(feed: Feed, change: dict) -> None:
    """
    Reject malformed or unauthorized alternatives before querying the broker.
    """
    server, factory = feed
    async with create_connected_server_and_client_session(server) as client:
        assert (await client.call_tool(TOOL, REQUEST | change)).isError
    factory.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault",
    ["incomplete", "quantity", "capacity", "currency", "broker", "commission", "timeout"],
)
async def test_failed_comparison_returns_no_partial_results(feed: Feed, fault: str) -> None:
    """
    Hide broker identity and discard earlier successful alternatives after any failure.
    """
    server, factory = feed
    row = _quote()
    if fault == "quantity":
        row.lots = 1
    elif fault == "capacity":
        row.max_lots = 0
    elif fault == "currency":
        row.commission = Money.from_str_exact("1 USD")
    elif fault == "commission":
        row.commission = Money.from_str_exact("-0.01 RUB")
    second: list[SimpleNamespace] | TimeoutError = [] if fault == "incomplete" else [row]
    if fault == "timeout":
        second = TimeoutError("private-paper test-only")

    factory.return_value.preview_cash_orders.side_effect = [
        [_quote()],
        RuntimeError("private-paper test-only") if fault == "broker" else second,
    ]

    request = REQUEST | {"scenarios": [SINGLE, SINGLE | {"name": "alternate"}]}
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(TOOL, request)
    assert result.isError
    assert result.structuredContent is None
    assert "private-paper" not in str(result)
    assert "test-only" not in str(result)
    assert "105.47" not in str(result)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "times",
    [
        [1, 2, 1],
        [1, 2, 30_000_000_003],
        [1, 2, 3, 2, 4],
    ],
)
async def test_invalid_observation_windows(
    feed: Feed,
    times: list[int],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Refuse stale, overlapping or backward clock readings.
    """
    server, _ = feed
    clock = Mock(side_effect=times)
    monkeypatch.setattr(scenarios, "time", SimpleNamespace(time_ns=clock))
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(TOOL, REQUEST)
    assert result.isError
    assert result.structuredContent is None
    assert clock.call_count == len(times)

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
Exercise the real native slicing algorithms through an in-memory MCP session.
"""

import json
from pathlib import Path

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.algorithm import register_algorithm
from nautilus_mcp.server import Catalog


TOOL = "orders.algorithm"

SHARE = {
    "family": "Shares",
    "ticker": "SBER",
    "board": "TQBR",
    "uid": "share",
    "native_id": "SBER-TQBR.MOEX",
    "broker_lot": 10,
    "broker_tick": "0.01",
    "api_trade_available": True,
    "figi": None,
    "exact_native_grid": True,
    "specification": {"currency": "rub"},
}

ORDER = {
    "uid": "share",
    "side": "BUY",
    "lots": 8,
    "bid": "274.01",
    "ask": "274.02",
    "interval_seconds": 2,
}

SPLIT = ORDER | {"algorithm": "SPLIT", "max_child_lots": 3}
TWAP = ORDER | {"algorithm": "TWAP", "horizon_seconds": 6}


def _server(path: Path, *rows: dict) -> FastMCP:
    source = path / "listings.jsonl"
    source.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
    server = FastMCP()
    register_algorithm(server, Catalog(source))
    return server


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["BUY", "SELL"])
@pytest.mark.parametrize(
    ("order", "expected"),
    [
        (SPLIT, [3, 3, 2]),
        (TWAP, [2, 2, 2, 2]),
        (TWAP | {"lots": 1}, [1]),
        (SPLIT | {"lots": 1}, [1]),
        (TWAP | {"lots": 64}, [21, 21, 21, 1]),
    ],
)
async def test_algorithm_native_slicing(
    tmp_path: Path,
    side: str,
    order: dict,
    expected: list[int],
) -> None:
    """
    Return real fill times, native MOEX units and covered inventory without a broker.
    """
    server = _server(tmp_path, SHARE)
    request = order | {"side": side}
    async with create_connected_server_and_client_session(server) as client:
        (tool,) = (await client.list_tools()).tools
        assert tool.name == TOOL
        assert tool.annotations is not None
        assert tool.annotations.readOnlyHint
        assert set(tool.inputSchema["properties"]) == {"order"}
        result = await client.call_tool(TOOL, {"order": request})

    assert not result.isError, result
    data = result.structuredContent
    assert data is not None
    assert data["order"]["algorithm"] == order["algorithm"]
    assert data["instrument_id"] == "SBER-TQBR.MOEX"
    assert data["lot_size"] == 10
    assert data["tick_rub"] == "0.01"
    assert data["fee_rub"] == "0"
    assert data["synthetic_quote"] is True
    assert data["broker_submitted"] is False
    total = sum(expected) * 10
    assert data["starting_units"] == (total if side == "SELL" else 0)
    assert data["ending_units"] == (total if side == "BUY" else 0)
    assert data["fills"] == [
        {
            "elapsed_ns": str(index * 2_000_000_000),
            "units": lots * 10,
            "lots": lots,
            "price_rub": ORDER["ask"] if side == "BUY" else ORDER["bid"],
        }
        for index, lots in enumerate(expected)
    ]


@pytest.mark.asyncio
async def test_repeated_simulations_keep_separate_state(tmp_path: Path) -> None:
    """
    Isolate successive engine lifetimes and retain exact per-listing precision.
    """
    server = _server(tmp_path, SHARE | {"broker_tick": "0.000000001", "broker_lot": 3})
    quote = {"ask": "10.000000002", "bid": "10.000000001"}

    async with create_connected_server_and_client_session(server) as client:
        for order in [SPLIT, TWAP, SPLIT]:
            result = await client.call_tool(TOOL, {"order": order | quote})
            assert not result.isError, result
            data = result.structuredContent
            assert data is not None
            assert data["ending_units"] == 24
            assert all(f["price_rub"] == quote["ask"] for f in data["fills"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"uid": "unknown"},
        {"algorithm": "other"},
        {"lots": True},
        {"lots": 65},
        {"lots": 0},
        {"bid": "1.001"},
        {"bid": "0"},
        {"ask": 1000.0},
        {"ask": "10000000"},
        {"ask": ORDER["bid"]},
        {"max_child_lots": 0},
        {"max_child_lots": None},
        {"horizon_seconds": 60},
        {"interval_seconds": 0},
        {"interval_seconds": 61},
        {"algorithm": "TWAP", "max_child_lots": None},
        {"algorithm": "TWAP", "horizon_seconds": 1, "max_child_lots": None},
        {"algorithm": "TWAP", "horizon_seconds": 3601, "max_child_lots": None},
        {"account": "broker"},
        {"environment": "production"},
        {"exec_algorithm_params": {"arbitrary": 1}},
    ],
)
async def test_reject_unsafe_parameters(tmp_path: Path, change: dict) -> None:
    """
    Reject invalid precision, routes, schedules and oversized plans.
    """
    server = _server(tmp_path, SHARE)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(TOOL, {"order": SPLIT | change})
    assert result.isError
    assert result.structuredContent is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rows",
    [
        [SHARE, SHARE | {"uid": "duplicate"}],
        [SHARE | {"family": "Futures"}],
        [SHARE | {"exact_native_grid": False}],
        [SHARE | {"broker_lot": None}],
        [SHARE | {"broker_tick": "0"}],
        [SHARE | {"native_id": "OTHER-TQBR.MOEX"}],
        [SHARE | {"specification": None}],
        [SHARE | {"specification": {"currency": "usd"}}],
    ],
)
async def test_require_exact_rub_share_grid(tmp_path: Path, rows: list[dict]) -> None:
    """
    Fail closed when the catalog does not establish a unique supported grid.
    """
    server = _server(tmp_path, *rows)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(TOOL, {"order": TWAP})
    assert result.isError
    assert result.structuredContent is None


@pytest.mark.asyncio
@pytest.mark.parametrize("order", [SPLIT, TWAP])
@pytest.mark.filterwarnings("error::pytest.PytestUnraisableExceptionWarning")
async def test_native_risk_denial_stays_on_engine_thread(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    order: dict,
) -> None:
    """
    Fail a real risk check, release the native engine and allow a fresh run.
    """
    import gc

    from nautilus_mcp import algorithm

    from nautilus_trader.backtest import BacktestEngineConfig
    from nautilus_trader.model import TradingState
    from nautilus_trader.risk import RiskEngineConfig

    def halted(*, bypass_logging: bool, run_analysis: bool) -> BacktestEngineConfig:
        return BacktestEngineConfig(
            bypass_logging=bypass_logging,
            run_analysis=run_analysis,
            risk_engine=RiskEngineConfig(initial_trading_state=TradingState.HALTED),
        )

    server = _server(tmp_path, SHARE)
    async with create_connected_server_and_client_session(server) as client:
        with monkeypatch.context() as patch:
            patch.setattr(algorithm, "BacktestEngineConfig", halted)
            denial = await client.call_tool(TOOL, {"order": order})
        assert denial.isError
        assert denial.structuredContent is None
        result = await client.call_tool(TOOL, {"order": order})
        assert not result.isError, result
    gc.collect()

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
Exercise the paper control surface with native node lifecycles and independent clients.
"""

import asyncio
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.paper import PaperDeployment
from nautilus_mcp.paper import register_paper
from nautilus_mcp.paper import run_paper_node

from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import TraderId
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


def _worker(path: Path) -> bool:
    node = (
        LiveNode.builder("PAPER", TraderId("PAPER-001"), Environment.SANDBOX)
        .with_reconciliation(False)
        .with_delay_post_stop_secs(0)
        .build()
    )
    try:
        node.add_strategy(Strategy(StrategyConfig()))
        end = time.time_ns() + 15_000_000_000
        return run_paper_node(node, PaperDeployment(path, "Strategy", "TEST.MOEX", end, end))
    finally:
        node.dispose()


def _expect_worker_failure(path: Path, error_type: type[Exception], message: str) -> None:
    # Consume the traceback on the node thread. Native nodes are thread-affine.
    with pytest.raises(error_type, match=message):
        _worker(path)


async def _wait(client, key: str, expected: str) -> dict:
    async with asyncio.timeout(10):
        while True:
            result = await client.call_tool("node.status", {})
            if not result.isError and result.structuredContent[key] == expected:
                return result.structuredContent
            await asyncio.sleep(0.1)


@pytest.mark.asyncio
async def test_paper_native_handle(tmp_path: Path) -> None:
    """
    Check state propagation, single start, retry fencing and native risk halt over MCP.
    """
    path = tmp_path / "paper.sqlite"
    server = FastMCP("paper")
    other = FastMCP("second")
    register_paper(server, path)
    register_paper(other, path)
    async with (
        create_connected_server_and_client_session(server) as first,
        create_connected_server_and_client_session(other) as second,
    ):
        assert (await first.call_tool("node.status", {})).isError
        assert not path.exists()
        worker = asyncio.create_task(asyncio.to_thread(_worker, path))
        ready = await _wait(first, "phase", "ready")
        args = {"deployment_id": ready["deployment_id"], "idempotency_key": "one"}
        assert (await first.call_tool("strategy.start", args | {"deployment_id": "0" * 32})).isError
        start, retry = await asyncio.gather(
            first.call_tool("strategy.start", args),
            second.call_tool("strategy.start", args),
        )
        assert not start.isError
        assert not retry.isError
        assert start.structuredContent == retry.structuredContent
        assert (await first.call_tool("node.stop", args)).isError
        await _wait(second, "phase", "running")
        halt = args | {"idempotency_key": "halt"}
        assert not (await second.call_tool("risk.halt", halt)).isError
        halted = await _wait(first, "trading_state", "HALTED")
        assert not halted["stale"]
        assert (await second.call_tool("strategy.start", args | {"idempotency_key": "two"})).isError
        stop = args | {"idempotency_key": "stop"}
        assert not (await first.call_tool("node.stop", stop)).isError
        assert await worker
        await _wait(second, "phase", "stopped")
        assert not (await second.call_tool("node.stop", stop)).isError
        assert (await first.call_tool("strategy.start", args | {"idempotency_key": "new"})).isError


@pytest.mark.asyncio
async def test_paper_halt_before_start(tmp_path: Path) -> None:
    """
    A pre-start halt closes the gate without starting a strategy.
    """
    path = tmp_path / "paper.sqlite"
    server = FastMCP("paper")
    register_paper(server, path)
    async with create_connected_server_and_client_session(server) as client:
        worker = asyncio.create_task(asyncio.to_thread(_worker, path))
        ready = await _wait(client, "phase", "ready")
        args = {"deployment_id": ready["deployment_id"], "idempotency_key": "prevent"}
        assert not (await client.call_tool("risk.halt", args)).isError
        assert not await worker
        assert (
            await client.call_tool("strategy.start", args | {"idempotency_key": "other"})
        ).isError


@pytest.mark.asyncio
async def test_paper_lost_control_stops_running_node(tmp_path: Path) -> None:
    """
    Simulate a lost deployment record while a native event loop is active.
    """
    path = tmp_path / "paper.sqlite"
    server = FastMCP("paper")
    register_paper(server, path)
    async with create_connected_server_and_client_session(server) as client:
        worker = asyncio.create_task(
            asyncio.to_thread(_expect_worker_failure, path, RuntimeError, "Paper control lost"),
        )
        ready = await _wait(client, "phase", "ready")
        args = {"deployment_id": ready["deployment_id"], "idempotency_key": "run"}
        assert not (await client.call_tool("strategy.start", args)).isError
        await _wait(client, "phase", "running")
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("DELETE FROM deployment")
        await asyncio.wait_for(worker, timeout=5)
        assert (await client.call_tool("strategy.start", args)).isError
        assert (await client.call_tool("node.status", {})).isError


@pytest.mark.asyncio
async def test_paper_rejects_stale_or_reused_deployment(tmp_path: Path) -> None:
    """
    An old authorization cannot start a second worker or reuse the original file.
    """
    path = tmp_path / "paper.sqlite"
    server = FastMCP("paper")
    register_paper(server, path)
    async with create_connected_server_and_client_session(server) as client:
        worker = asyncio.create_task(asyncio.to_thread(_worker, path))
        ready = await _wait(client, "phase", "ready")
        args = {"deployment_id": ready["deployment_id"], "idempotency_key": "stop"}
        assert not (await client.call_tool("node.stop", args)).isError
        assert not await worker
        await asyncio.to_thread(_expect_worker_failure, path, FileExistsError, "File exists")
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("UPDATE deployment SET phase='ready',requested='wait',observed=0")
        stale = await _wait(client, "phase", "ready")
        assert stale["stale"]
        assert (await client.call_tool("strategy.start", args | {"idempotency_key": "run"})).isError

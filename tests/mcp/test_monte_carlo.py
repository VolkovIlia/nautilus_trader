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
Check the empirical distribution of resampled weekly cash results.
"""

from decimal import Decimal
from pathlib import Path

import pytest
from mcp.server.auth.provider import AccessToken
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import jobs
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import Trial
from nautilus_mcp.research import register_research
from test_pnl import _finish
from test_research_native import CANDIDATE
from test_research_native import _outcome
from test_research_native import _server


@pytest.mark.asyncio
async def test_bootstrap_reproduces_exact_weekly_paths_after_restart(tmp_path: Path) -> None:
    """
    Preserve exact tiny losses, deterministic sampling and input ordering after restart.
    """
    queue = Queue(tmp_path / "jobs.db", "v1")
    first = _finish(queue, "first", 0, _outcome("-0.000000001"))
    second = _finish(queue, "second", 1, _outcome("0.000000001"))
    query = {"job_ids": [first, second], "seed": 0, "simulations": 100}
    async with create_connected_server_and_client_session(_server(queue)) as client:
        tools = (await client.list_tools()).tools
        tool = next(tool for tool in tools if tool.name == "research.monte_carlo")
        assert tool.annotations is not None
        assert tool.annotations.readOnlyHint
        result = await client.call_tool(tool.name, query)
        changed = await client.call_tool(tool.name, query | {"seed": 1})
    reopened = Queue(queue.path, queue.dataset)
    async with create_connected_server_and_client_session(_server(reopened)) as client:
        retried = await client.call_tool(tool.name, query | {"job_ids": [second, first]})

    # Each path has two draws. With seed zero the four sign patterns
    # occur 27 (--), 19 (-+), 31 (+-) and 23 (++) times.
    report = result.structuredContent
    assert report is not None, result.content
    assert retried.structuredContent == report
    assert report["dataset"] == queue.dataset
    assert report["job_ids"] == [first, second]
    assert report["seed"] == 0
    assert report["weeks"] == 2
    assert report["simulations"] == 100
    assert report["loss_paths"] == 27
    assert Decimal(report["observed_total_pnl_rub"]) == 0
    assert Decimal(report["total_pnl_p05_rub"]) == Decimal("-2E-9")
    assert Decimal(report["total_pnl_p50_rub"]) == 0
    assert Decimal(report["total_pnl_p95_rub"]) == Decimal("2E-9")
    assert Decimal(report["max_week_end_drawdown_p95_rub"]) == Decimal("2E-9")
    assert changed.structuredContent is not None
    assert changed.structuredContent["loss_paths"] == 21


@pytest.mark.asyncio
async def test_bootstrap_rejects_mixed_incomplete_or_unowned_weeks(tmp_path: Path) -> None:
    """
    Reject bad sample inputs and enforce dataset and principal boundaries.
    """
    queue = Queue(tmp_path / "jobs.db", "v1")
    first = _finish(queue, "first", 0, _outcome("0"))
    second = _finish(queue, "second", 1, _outcome("1"))
    denied = _outcome("1").model_copy(update={"denied_orders": 1})

    invalid = [
        _finish(queue, "gap", 2, _outcome("1")),
        _finish(queue, "foreign", 1, _outcome("1"), owner="other"),
        _finish(Queue(queue.path, "v2"), "dataset", 1, _outcome("1")),
        _finish(queue, "denied", 1, denied),
        _finish(queue, "failed", 1, None),
        _finish(queue, "rule", 1, _outcome("1"), changes={"fast": 4}),
        _finish(queue, "fee", 1, _outcome("1"), changes={"fee": "0.003"}),
        _finish(queue, "bad", 1, _outcome("1").model_copy(update={"net_pnl_rub": "NaN"})),
        first,
    ]

    trial = Trial.model_validate(CANDIDATE | {"monday": "2026-11-30"})
    invalid.extend(queue.enqueue("stdio", "pending", [trial]).job_ids)
    query = {"job_ids": [first, second], "seed": 5}
    async with create_connected_server_and_client_session(_server(queue)) as client:
        for arguments in [
            *({"job_ids": [first, other]} for other in invalid),
            {"job_ids": [first]},
            {"seed": -1},
            {"seed": 2**32},
            {"seed": True},
            {"simulations": 99},
            {"simulations": 10_001},
        ]:
            result = await client.call_tool("research.monte_carlo", query | arguments)
            assert result.isError
            assert result.structuredContent is None


@pytest.mark.asyncio
async def test_bootstrap_uses_nearest_rank_for_tail_paths(tmp_path: Path) -> None:
    """
    Report actual simulated outcomes at the requested percentile boundary.
    """
    queue = Queue(tmp_path / "jobs.db", "v1")
    ids = [_finish(queue, str(i), i, _outcome(pnl)) for i, pnl in enumerate(["-5", "3", "7"])]
    query = {"job_ids": ids, "seed": 5, "simulations": 100}
    async with create_connected_server_and_client_session(_server(queue)) as client:
        response = await client.call_tool("research.monte_carlo", query)

    # Five paths draw three losses. They occupy the bottom five total P&L
    # ranks and the top five drawdown ranks, so neither tail is interpolated.
    data = response.structuredContent
    assert data is not None, response.content
    assert data["total_pnl_p05_rub"] == "-15"
    assert data["total_pnl_p50_rub"] == "5"
    assert data["total_pnl_p95_rub"] == "17"
    assert data["max_week_end_drawdown_p95_rub"] == "10"


@pytest.mark.asyncio
async def test_bootstrap_requires_research_scope_on_every_call(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject a repeated request after its owner loses research permission.
    """
    queue = Queue(tmp_path / "jobs.db", "v1")
    server = FastMCP("weekly bootstrap")
    monkeypatch.setattr(server.settings, "auth", object())
    register_research(server, queue, {str(CANDIDATE["instrument_id"])})

    token = AccessToken(
        token="unused",
        subject="analyst",
        client_id="tool",
        scopes=["read", "research"],
        claims={"iss": "https://issuer.example"},
    )

    monkeypatch.setattr(jobs, "get_access_token", lambda: token)
    owner = jobs.research_principal(remote=True)
    ids = [_finish(queue, str(i), i, _outcome("0"), owner=owner) for i in range(2)]
    query = {"job_ids": ids, "seed": 2**32 - 1}
    async with create_connected_server_and_client_session(server) as client:
        response = await client.call_tool("research.monte_carlo", query)
        token.scopes = ["read"]
        denied = await client.call_tool("research.monte_carlo", query)
    assert response.structuredContent is not None, response.content
    assert response.structuredContent["simulations"] == 1000
    assert response.structuredContent["loss_paths"] == 0
    assert denied.isError
    assert denied.structuredContent is None

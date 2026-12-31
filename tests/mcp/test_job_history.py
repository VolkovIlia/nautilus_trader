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
Check durable experiment discovery and immutable replay across clients.
"""

import time
from pathlib import Path

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import Trial
from nautilus_mcp.jobs import register_jobs
from test_pnl import _finish
from test_research_native import CANDIDATE
from test_research_native import _outcome


def _server(queue: Queue) -> FastMCP:
    server = FastMCP("history")
    register_jobs(server, queue, {str(CANDIDATE["instrument_id"])}, remote=False)
    return server


@pytest.mark.asyncio
async def test_history_cursor_isolation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Preserve tied creation times and exclude other principals and revisions.
    """
    queue = Queue(tmp_path / "history.sqlite", "v1")
    stamp = time.time_ns()
    monkeypatch.setattr(time, "time_ns", lambda: stamp)
    ids = [_finish(queue, str(i), i, _outcome("0")) for i in range(3)]

    unrelated = [
        _finish(queue, "foreign", 2, _outcome("0"), owner="foreign"),
        _finish(Queue(queue.path, "v2"), "new", 2, _outcome("0")),
    ]

    async with create_connected_server_and_client_session(_server(queue)) as client:
        first = await client.call_tool("backtest.list", {"limit": 2})
        assert first.structuredContent is not None
        rows = first.structuredContent["result"]
        assert [row["job_id"] for row in rows] == sorted(ids, reverse=True)[:2]
        next_page = await client.call_tool("backtest.list", {"before": rows[-1]["job_id"]})
        assert next_page.structuredContent is not None
        assert [row["job_id"] for row in next_page.structuredContent["result"]] == [min(ids)]

        for cursor in unrelated:
            assert (await client.call_tool("backtest.list", {"before": cursor})).isError
            assert (
                await client.call_tool(
                    "backtest.repeat",
                    {"job_id": cursor, "idempotency_key": "bad"},
                )
            ).isError

        for bad in [{"limit": 65}, {"limit": 0}, {"status": "unknown"}]:
            assert (await client.call_tool("backtest.list", bad)).isError


@pytest.mark.asyncio
async def test_repeat_is_idempotent_after_restart(tmp_path: Path) -> None:
    """
    Keep old results unchanged even if the rerun differs.
    """
    queue = Queue(tmp_path / "history.sqlite", "v1")
    original = _finish(queue, "old", 0, _outcome("1"))
    other = _finish(queue, "other", 1, _outcome("1"))
    incomplete = queue.command("stdio", "new", "create", Trial.model_validate(CANDIDATE))
    args = {"job_id": original, "idempotency_key": "repeat"}
    async with create_connected_server_and_client_session(_server(queue)) as client:
        assert (
            await client.call_tool("backtest.repeat", args | {"job_id": incomplete.job_id})
        ).isError
        ticket = await client.call_tool("backtest.repeat", args)
        assert not ticket.isError
        assert ticket.structuredContent is not None
        new = ticket.structuredContent["job_id"]
        assert new != original
        assert ticket.structuredContent["status"] == "queued"
        claimed = queue.claim()
        assert claimed is not None
        job, lease = claimed
        assert job.job_id == new
        assert job.trial == queue.get("stdio", original).trial
        assert queue.finish(new, lease, _outcome("2"))
    async with create_connected_server_and_client_session(
        _server(Queue(queue.path, "v1")),
    ) as client:
        assert (
            await client.call_tool("backtest.repeat", args)
        ).structuredContent == ticket.structuredContent
        assert (await client.call_tool("backtest.repeat", args | {"job_id": other})).isError
        compared = await client.call_tool("backtest.compare", {"left": new, "right": original})
        assert compared.structuredContent is not None
        assert compared.structuredContent["pnl_difference_rub"] == "1"
        report = await client.call_tool("backtest.list", {"status": "created"})
        assert report.structuredContent is not None
        assert report.structuredContent["result"] == [incomplete.model_dump(mode="json")]
        assert queue.claim() is None

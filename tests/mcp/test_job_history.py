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
Check durable experiment discovery and immutable replay across clients.
"""

import asyncio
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


@pytest.mark.asyncio
async def test_archive_reads_are_scoped_and_immutable(tmp_path: Path) -> None:
    """
    Recover original jobs without exposing them to the new worker or other owners.
    """
    snapshot = tmp_path / "old ?#.sqlite"
    old = Queue(snapshot, "previous")
    first = _finish(old, "one", 0, _outcome("2"))
    second = _finish(old, "two", 0, _outcome("1"))
    hidden = _finish(old, "private", 0, _outcome("0"), owner="other")
    original = snapshot.read_bytes()
    queue = Queue(tmp_path / "active.db", "current", job_archives={"previous": snapshot})
    current = _finish(queue, "one", 0, _outcome("3"))
    revision = {"dataset": "previous"}

    async with create_connected_server_and_client_session(_server(queue)) as client:
        compact = revision | {"view": "status", "wait_seconds": 20}
        progress = await client.call_tool(
            "backtest.batch_result",
            compact | {"job_ids": [second, first]},
        )
        assert progress.structuredContent == {
            "result": [{"job_id": key, "status": "completed"} for key in [second, first]],
        }
        outcomes = await client.call_tool(
            "backtest.batch_result",
            compact | {"job_ids": [second, first], "view": "metrics"},
        )
        assert outcomes.structuredContent is not None
        assert [row["job_id"] for row in outcomes.structuredContent["result"]] == [second, first]
        assert all("trial" not in row for row in outcomes.structuredContent["result"])
        page = await client.call_tool("backtest.list", revision | {"limit": 1})
        assert page.structuredContent is not None
        assert [row["job_id"] for row in page.structuredContent["result"]] == [second]
        page = await client.call_tool("backtest.list", revision | {"before": second})
        assert page.structuredContent is not None
        assert [row["job_id"] for row in page.structuredContent["result"]] == [first]
        comparison = await client.call_tool(
            "backtest.compare",
            revision | {"left": first, "right": second},
        )
        assert comparison.structuredContent is not None
        assert comparison.structuredContent["pnl_difference_rub"] == "1"

        for job_id in (current, hidden):
            assert (
                await client.call_tool(
                    "backtest.batch_result",
                    compact | {"job_ids": [first, job_id]},
                )
            ).isError
            assert (
                await client.call_tool("backtest.result", revision | {"job_id": job_id})
            ).isError
            assert (
                await client.call_tool(
                    "backtest.batch_result",
                    revision | {"job_ids": [first, job_id]},
                )
            ).isError
        assert (await client.call_tool("backtest.result", {"job_id": first})).isError
        assert (await client.call_tool("backtest.list", {"dataset": str(snapshot)})).isError
        assert (
            await client.call_tool(
                "backtest.repeat",
                {"job_id": first, "idempotency_key": "repeat-old"},
            )
        ).isError
    assert queue.claim() is None
    assert snapshot.read_bytes() == original


def test_reject_unsafe_queue_snapshots(tmp_path: Path) -> None:
    """
    Reject missing files, revision aliases and live database sidecars.
    """
    snapshot = tmp_path / "old.db"
    active = tmp_path / "new.db"
    with pytest.raises(ValueError, match="frozen"):
        Queue(active, "new", job_archives={"old": snapshot})
    assert not snapshot.exists()
    _finish(Queue(snapshot, "old"), "one", 0, _outcome("1"))

    for label in ("new", "unknown", ""):
        with pytest.raises(ValueError, match=r"distinct|Missing archived"):
            Queue(active, "new", job_archives={label: snapshot})
    with pytest.raises(ValueError, match="distinct"):
        Queue(snapshot, "new", job_archives={"old": snapshot})
    queue = Queue(active, "new", job_archives={"old": snapshot})
    Path(f"{snapshot}-wal").touch()
    with pytest.raises(ValueError, match="frozen"):
        queue.revision("old").history("stdio", None, None, 1)


@pytest.mark.asyncio
async def test_compact_progress_and_wait(tmp_path: Path) -> None:
    """
    Return ordered states without trials and allow a worker to finish during a wait.
    """
    queue = Queue(tmp_path / "jobs.db", "v1")
    done = _finish(queue, "done", 0, _outcome("1"))
    hidden = _finish(queue, "hidden", 0, _outcome("1"), owner="other")
    (pending,) = queue.enqueue("stdio", "pending", [Trial.model_validate(CANDIDATE)]).job_ids
    method = "backtest.batch_result"
    args = {"job_ids": [pending, done], "view": "status"}

    async with create_connected_server_and_client_session(_server(queue)) as client:
        for bad in [
            {"job_ids": [done, hidden]},
            {"job_ids": [pending, pending]},
            {"wait_seconds": 21},
            {"wait_seconds": -1},
            {"view": "invalid"},
        ]:
            assert (await client.call_tool(method, args | bad)).isError

        first = await client.call_tool(method, args)
        assert first.structuredContent == {
            "result": [
                {"job_id": pending, "status": "queued"},
                {"job_id": done, "status": "completed"},
            ],
        }
        claimed = queue.claim()
        assert claimed is not None
        job, lease = claimed
        assert job.job_id == pending
        waiting = asyncio.create_task(client.call_tool(method, args | {"wait_seconds": 3}))
        await asyncio.sleep(0.1)
        assert not waiting.done()
        assert queue.finish(pending, lease, _outcome("2"))
        finished = await waiting
        assert finished.structuredContent == {
            "result": [{"job_id": key, "status": "completed"} for key in [pending, done]],
        }
        full = await client.call_tool("backtest.result", {"job_id": pending, "wait_seconds": 3})
        assert full.structuredContent == queue.get("stdio", pending).model_dump(mode="json")

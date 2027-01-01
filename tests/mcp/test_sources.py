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
Exercise immutable research Python sources through MCP and worker reads.
"""

import asyncio
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest
from mcp.server.auth.provider import AccessToken
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import jobs
from nautilus_mcp.jobs import Queue
from nautilus_mcp.sources import load_source
from nautilus_mcp.sources import register_sources


FILES = {"strategy.py": "raise AssertionError('Do not import')", "models.py": "# \u0410\u0411\n"}

PROJECT = {
    "name": "arb",
    "files": FILES,
    "strategy_path": "strategy:Strategy",
    "config_path": "models:Config",
    "idempotency_key": "arb-1",
}


def _server(queue: Queue, *, remote: bool = False) -> FastMCP:
    server = FastMCP()
    register_sources(server, queue, remote=remote)
    return server


@pytest.mark.asyncio
async def test_source_pinning(tmp_path: Path) -> None:
    """
    Recover exact Unicode revisions across restarts without executing user code.
    """
    queue = Queue(tmp_path / "jobs.db", "v1")
    async with create_connected_server_and_client_session(_server(queue)) as client:
        response = await client.call_tool("research.strategy_register", PROJECT)
        assert not response.isError
        first = response.structuredContent
        assert first is not None
        assert first["validation_status"] == "unvalidated"
        assert first["version"] == 1
        assert "files" not in first
        update = PROJECT | {"files": FILES | {"models.py": "# new"}, "idempotency_key": "arb-2"}
        second = (await client.call_tool("research.strategy_register", update)).structuredContent
        assert second is not None
        assert second["strategy_id"] == first["strategy_id"]
        assert second["version"] == 2
        assert second["source_sha256"] != first["source_sha256"]
    async with create_connected_server_and_client_session(_server(queue)) as client:
        retry = PROJECT | {"files": dict(reversed(list(FILES.items())))}
        assert (
            await client.call_tool("research.strategy_register", retry)
        ).structuredContent == first

        for changes in ({"description": "changed"}, {"name": "new"}, {"config_path": "models:New"}):
            assert (await client.call_tool("research.strategy_register", PROJECT | changes)).isError
        page = await client.call_tool("research.strategy_list", {"name": "arb", "limit": 1})
        assert page.structuredContent is not None
        assert page.structuredContent["result"] == [second]
        page = await client.call_tool("research.strategy_list", {"offset": 1})
        assert page.structuredContent is not None
        assert page.structuredContent["result"] == [first]
        pin = {"strategy_id": first["strategy_id"], "version": 1}
        old = await client.call_tool("research.strategy_get", pin)
        assert old.structuredContent == first | {"files": FILES}

        for version in (0, True, 3):
            assert (
                await client.call_tool("research.strategy_get", pin | {"version": version})
            ).isError

    assert load_source(queue, "stdio", **pin).files == FILES
    with closing(sqlite3.connect(queue.path)) as db, db:
        db.execute("""UPDATE research_sources SET files='{"models.py":"","strategy.py":""}'""")
    with pytest.raises(ValueError, match="checksum"):
        load_source(queue, "stdio", **pin)


@pytest.mark.asyncio
async def test_source_isolation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Scope IDs, version numbers and request keys to caller and dataset.
    """
    queue = Queue(tmp_path / "jobs.db", "v1")

    token = AccessToken(
        token="test",
        client_id="app",
        subject="alice",
        scopes=["read", "research"],
        claims={"iss": "issuer"},
    )

    monkeypatch.setattr(jobs, "get_access_token", lambda: token)
    async with create_connected_server_and_client_session(_server(queue, remote=True)) as client:
        first = (await client.call_tool("research.strategy_register", PROJECT)).structuredContent
        assert first is not None
        pin = {"strategy_id": first["strategy_id"], "version": 1}
        token.subject = "bob"
        assert (await client.call_tool("research.strategy_get", pin)).isError
        page = (await client.call_tool("research.strategy_list", {})).structuredContent
        assert page is not None
        assert page["result"] == []
        second = (await client.call_tool("research.strategy_register", PROJECT)).structuredContent
        assert second is not None
        assert second["strategy_id"] != first["strategy_id"]
        assert second["version"] == 1
        token.subject = "alice"
        token.scopes = ["read"]
        assert (await client.call_tool("research.strategy_get", pin)).isError
        assert (await client.call_tool("research.strategy_register", PROJECT)).isError
        assert (await client.call_tool("research.strategy_list", {})).isError
    token.scopes = ["read", "research"]
    revised = Queue(queue.path, "v2")
    async with create_connected_server_and_client_session(_server(revised, remote=True)) as client:
        assert (await client.call_tool("research.strategy_get", pin)).isError
        third = (await client.call_tool("research.strategy_register", PROJECT)).structuredContent
        assert third is not None
        assert third["strategy_id"] != first["strategy_id"]
        assert third["version"] == 1


@pytest.mark.asyncio
async def test_source_restrictions(tmp_path: Path) -> None:
    """
    Reject ambiguous file sets, excessive sizes and unresolved entrypoints.
    """
    queue = Queue(tmp_path / "jobs.db", "v1")
    async with create_connected_server_and_client_session(_server(queue)) as client:
        for bad in (
            "../x.py",
            r"..\x.py",
            "/root.py",
            "os.py",
            "Strategy.py",
            "__init__.py",
            "x.pyc",
            "NUL.py",
            "if.py",
            "sitecustomize.py",
            "nautilus_trader.py",
        ):
            args = PROJECT | {"files": FILES | {bad: ""}}
            assert (await client.call_tool("research.strategy_register", args)).isError

        for changes in (
            {"strategy_path": "absent:Foo"},
            {"config_path": "models:Foo()"},
            {"files": FILES | {"extra.py": "\u044e" * (256 * 1024)}},
            {"files": FILES | {"extra.py": "\x00"}},
            {"files": FILES | {f"m{i}.py": "" for i in range(31)}},
        ):
            assert (await client.call_tool("research.strategy_register", PROJECT | changes)).isError
        page = (await client.call_tool("research.strategy_list", {})).structuredContent
        assert page is not None
        assert page["result"] == []


def test_concurrent_registrations(tmp_path: Path) -> None:
    """
    Serialize independent server writes and deduplicate concurrent retries.
    """
    queue = Queue(tmp_path / "jobs.db", "v1")
    servers = [_server(queue) for _ in range(6)]

    def register(index: int) -> dict:
        args = PROJECT | {"idempotency_key": f"key-{index % 3}"}
        _, result = asyncio.run(servers[index].call_tool("research.strategy_register", args))
        assert isinstance(result, dict)
        return result

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(register, range(6)))

    assert results[:3] == results[3:]
    assert len({result["strategy_id"] for result in results}) == 1
    assert {result["version"] for result in results} == {1, 2, 3}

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
Exercise registered research projects and the shared worker queue through MCP.
"""

import asyncio
import hashlib
import json
import os
import sqlite3
import time
from collections.abc import Callable
from contextlib import closing
from functools import partial
from io import BytesIO
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import Mock
from unittest.mock import patch

import pytest
from mcp import ClientSession
from mcp.server.auth.provider import AccessToken
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import iss_analysis
from nautilus_mcp import jobs
from nautilus_mcp import native_child
from nautilus_mcp import research_worker
from nautilus_mcp.experiments import register_experiments
from nautilus_mcp.jobs import NativeResult
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import register_jobs
from nautilus_mcp.paper import register_paper
from test_research_data import HOUR
from test_research_data import KEY
from test_research_data import _write
from test_sources import FILES
from test_sources import PROJECT

from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.persistence import ParquetDataCatalog


IMAGE = "sha256:" + "1" * 64
DATA = {"series": [HOUR.model_dump()]}


@pytest.fixture
def queue(tmp_path: Path, share_definition: dict) -> Queue:
    """
    Prepare an operator-pinned worker image and one native market series.
    """
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    source = ParquetDataCatalog(str(tmp_path))
    source.write_instruments(shares)
    _write(source, HOUR, 10, 20, 30)
    return Queue(tmp_path / "jobs.db", "v1", native_image=IMAGE)


def _server(queue: Queue, *, remote: bool = False) -> FastMCP:
    server = FastMCP()
    register_jobs(server, queue, {KEY}, remote=remote)
    register_experiments(server, queue, queue.path.parent, {KEY}, remote=remote)
    return server


async def _call(client: ClientSession, name: str, args: dict) -> dict:
    response = await client.call_tool(name, args)
    assert not response.isError, response.content
    assert response.structuredContent is not None
    return response.structuredContent


async def _strategy(client: ClientSession) -> dict:
    source = await _call(client, "research.strategy_register", PROJECT)
    return {"strategy_id": source["strategy_id"], "version": 1, "config": {}}


@pytest.mark.asyncio
async def test_validation_cancellation(queue: Queue) -> None:
    """
    Queue validation without importing the project and fence cancelled workers.
    """
    async with create_connected_server_and_client_session(_server(queue)) as client:
        strategy = await _strategy(client)
        args = {"strategy": strategy, "idempotency_key": "validate"}
        job = await _call(client, "research.strategy_validate", args)
        assert job["status"] == "queued"
        assert await _call(client, "research.strategy_validate", args) == job
        assert queue.claim() is None

        claim = queue.claim(native=True)
        assert claim is not None
        claimed, lease = claim
        assert claimed.job_id == job["job_id"]
        assert queue.heartbeat(claimed.job_id, lease) == "stdio"
        status = await _call(
            client,
            "backtest.batch_result",
            {"job_ids": [claimed.job_id], "view": "status"},
        )
        assert status["result"] == [{"job_id": claimed.job_id, "status": "running"}]
        assert queue.heartbeat(claimed.job_id, "stale") is None
        command = {"job_id": claimed.job_id, "idempotency_key": "cancel"}
        stopped = await _call(client, "backtest.stop", command)
        assert stopped["status"] == "cancelled"
        assert not queue.interrupt_native(claimed.job_id, lease)
        assert queue.heartbeat(claimed.job_id, lease) is None
        assert not queue.finish_native(claimed.job_id, lease, NativeResult(metrics={}), {})
        assert queue.claim(native=True) is None


@pytest.mark.asyncio
async def test_native_job_artifacts(queue: Queue, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Publish native reports under one lease and isolate each owner.
    """
    token = AccessToken(
        token="test",
        client_id="app",
        subject="alice",
        scopes=["read", "research"],
        claims={"iss": "issuer"},
    )

    monkeypatch.setattr(jobs, "get_access_token", lambda: token)
    async with create_connected_server_and_client_session(_server(queue, remote=True)) as client:
        strategy = await _strategy(client)

        args = {
            "strategies": [strategy],
            "data": DATA,
            "settings": {"mode": "engine"},
            "idempotency_key": "create",
        }

        created = await _call(client, "backtest.create_v2", args)
        assert created["status"] == "created"
        assert created["trial"]["image"] == IMAGE
        assert created["trial"]["data"] == await _call(
            client,
            "research.preflight_v2",
            {"data": DATA},
        )
        assert await _call(client, "backtest.create_v2", args) == created
        assert (await client.call_tool("backtest.create_v2", args | {"settings": {}})).isError

        pin = {"job_id": created["job_id"]}
        command = pin | {"idempotency_key": "run"}
        assert (await _call(client, "backtest.run", command))["status"] == "queued"
        assert queue.claim() is None
        claim = queue.claim(native=True)
        assert claim is not None
        job, lease = claim
        assert job.job_id == created["job_id"]
        assert queue.claim(native=True) is None
        assert queue.heartbeat(job.job_id, lease)
        artifacts = {"fills": [{"foo": 1}, {"foo": 2}]}
        result = NativeResult(metrics={})
        assert queue.finish_native(job.job_id, lease, result, artifacts)
        assert not queue.finish_native(job.job_id, lease, result, {})
        assert (await _call(client, "backtest.result", pin))["status"] == "completed"

        request = pin | {"artifact": "fills", "limit": 1}
        first = await _call(client, "backtest.artifacts", request)
        second = await _call(client, "backtest.artifacts", request | {"offset": 1})
        assert first["rows"] == [{"foo": 1}]
        assert second["rows"] == [{"foo": 2}]
        assert first["total"] == second["total"] == 2
        content = json.dumps(artifacts["fills"], separators=(",", ":")).encode()
        assert first["sha256"] == second["sha256"] == hashlib.sha256(content).hexdigest()
        assert first["untrusted"] is True

        for changes in ({"offset": -1}, {"limit": 1001}, {"artifact": "missing"}):
            assert (await client.call_tool("backtest.artifacts", request | changes)).isError

        repeated = await _call(client, "backtest.repeat", pin | {"idempotency_key": "repeat"})
        assert repeated["status"] == "queued"
        assert repeated["job_id"] != job.job_id
        assert repeated["trial"] == created["trial"]
        batch = await _call(
            client,
            "backtest.batch_result",
            {"job_ids": [repeated["job_id"], job.job_id]},
        )
        assert [row["status"] for row in batch["result"]] == ["queued", "completed"]
        queued = await _call(client, "backtest.list", {"status": "queued"})
        assert queued["result"] == [repeated]

        token.subject = "bob"
        assert (await client.call_tool("backtest.artifacts", request)).isError
        assert (await client.call_tool("backtest.result", pin)).isError
        assert (await client.call_tool("backtest.create_v2", args)).isError


@pytest.mark.asyncio
async def test_native_preflight(queue: Queue) -> None:
    """
    Reject invalid versions, permissions and settings before claim.
    """
    async with create_connected_server_and_client_session(_server(queue)) as client:
        resolved = await _call(client, "research.preflight_v2", {"data": DATA})
        invalid = {"data": DATA, "settings": {"book_type": "L2_MBP"}}
        assert (await client.call_tool("research.preflight_v2", invalid)).isError
        assert resolved["start_ns"] == "10"
        assert resolved["end_ns"] == "30"
        strategy = await _strategy(client)

        args = {
            "strategies": [strategy],
            "data": DATA,
            "settings": {},
            "idempotency_key": "invalid",
        }

        other = {"series": [HOUR.model_dump() | {"instrument_id": "OTHER.MOEX"}]}
        assert (await client.call_tool("research.preflight_v2", {"data": other})).isError
        for changes in (
            {"data": other},
            {"strategies": [strategy | {"version": 2}]},
            {"settings": {"bogus": 1}},
        ):
            assert (await client.call_tool("backtest.create_v2", args | changes)).isError
        assert queue.claim(native=True) is None


@pytest.mark.asyncio
async def test_expired_worker(queue: Queue) -> None:
    """
    Reclaim expired work and reject stale heartbeats and results.
    """
    async with create_connected_server_and_client_session(_server(queue)) as client:
        args = {"strategy": await _strategy(client), "idempotency_key": "validate"}
        validation = await _call(client, "research.strategy_validate", args)
        other_image = Queue(queue.path, queue.dataset, native_image="sha256:" + "2" * 64)
        assert other_image.claim(native=True) is None
        claim = queue.claim(native=True)
        assert claim is not None
        job, lease = claim
        assert job.job_id == validation["job_id"]
        with closing(sqlite3.connect(queue.path)) as db, db:
            db.execute("UPDATE jobs SET expires=0 WHERE id=?", (job.job_id,))

        assert queue.heartbeat(job.job_id, lease) is None
        assert not queue.interrupt_native(job.job_id, lease)
        assert queue.claim() is None
        restart = Queue(queue.path, queue.dataset, native_image=IMAGE)
        retry = restart.claim(native=True)
        assert retry is not None
        resumed, next_lease = retry
        assert resumed.job_id == job.job_id
        assert next_lease != lease
        assert not queue.finish_native(job.job_id, lease, NativeResult(metrics={}), {})
        failure = NativeResult(metrics={}, error="ImportError")
        assert restart.finish_native(job.job_id, next_lease, failure, {})
        failed = await _call(client, "backtest.result", {"job_id": job.job_id})
        assert failed["status"] == "failed"
        assert failed["result"]["error"] == "ImportError"
        assert failed["result"]["untrusted"] is True


@pytest.mark.asyncio
async def test_interrupted_worker(queue: Queue, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Return interrupted validation to its pinned worker and fence stale deliveries.
    """
    async with create_connected_server_and_client_session(_server(queue)) as client:
        ref = await _strategy(client)
        args = {"strategy": ref, "idempotency_key": "interrupt"}
        pending = await _call(client, "research.strategy_validate", args)

    job_id = pending["job_id"]
    stopping = False
    staged = []

    def interrupted(root: Path, _queue: Queue, heartbeat: Callable, _timeout: int) -> None:
        nonlocal stopping
        staged.append(root)
        assert heartbeat() == "stdio"
        stopping = True
        heartbeat()
        pytest.fail("Interrupted worker kept running")

    monkeypatch.setattr(research_worker, "_run", interrupted)
    assert research_worker.work_once(queue, queue.path.parent, stopping=lambda: stopping)
    assert not staged[0].exists()
    assert not research_worker.work_once(queue, queue.path.parent, stopping=lambda: stopping)
    returned = queue.get("stdio", job_id)
    assert returned.status == "queued"
    assert returned.result is None
    other = Queue(queue.path, queue.dataset, native_image="sha256:" + "2" * 64)
    assert other.claim(native=True) is None
    job, lease = queue.claim(native=True)
    assert job.job_id == job_id
    assert not queue.interrupt_native(job_id, "stale")
    assert not Queue(queue.path, "another", native_image=IMAGE).interrupt_native(job_id, lease)
    assert queue.interrupt_native(job_id, lease)
    assert not queue.finish_native(job_id, lease, NativeResult(metrics={}), {})
    resumed, fresh = queue.claim(native=True)
    assert resumed.job_id == job_id
    assert fresh != lease
    assert not queue.interrupt_native(job_id, lease)
    assert queue.finish_native(job_id, fresh, NativeResult(metrics={"ok": True}), {})
    assert not queue.interrupt_native(job_id, fresh)
    assert queue.get("stdio", job_id).status == "completed"


@pytest.mark.asyncio
async def test_interrupt_live_feed(queue: Queue, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    End a paper session without silently shifting its observation window.
    """
    server = _server(queue)
    register_paper(server, queue.path.parent / "control", queue=queue)
    record_id = "d" * 32
    root = queue.path.parent / "recordings" / hashlib.sha256(b"stdio").hexdigest() / record_id
    root.mkdir(parents=True)

    state = {
        "status": "running",
        "source": "tbank_exchange_stream",
        "series": {"SBER-TQBR.MOEX": {}},
        "duration_seconds": 200,
        "started_ns": str(time.time_ns()),
    }

    (root / "status.json").write_text(json.dumps(state))
    async with create_connected_server_and_client_session(server) as client:
        args = {
            "strategy": await _strategy(client),
            "record_id": record_id,
            "idempotency_key": "interrupt",
        }

        pending = await _call(client, "paper.run_python", args)
    stopping = False

    def stop_live(
        _root: Path,
        _queue: Queue,
        heartbeat: Callable,
        _timeout: int,
        *,
        attach: Callable,
    ) -> None:
        nonlocal stopping
        attach()
        assert len(list(root.glob("paper-*.ndjson"))) == 1
        stopping = True
        heartbeat()
        pytest.fail("Paper session kept running")

    monkeypatch.setattr(research_worker, "_run", stop_live)
    assert research_worker.work_once(queue, queue.path.parent, stopping=lambda: stopping)
    assert not list(root.glob("paper-*.ndjson"))
    failed = queue.get("stdio", pending["job_id"])
    assert failed.status == "failed"
    assert failed.result.error == "Paper session interrupted by worker shutdown"
    assert queue.claim(native=True) is None


@pytest.mark.asyncio
async def test_worker_stages_only_approved_files(
    queue: Queue,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Stage registered modules as bytes and handle container startup failure.
    """
    seen = []

    def unavailable(root: Path, *_args: object) -> None:
        seen.append(root)
        assert sorted(path.name for path in root.iterdir()) == [
            "nautilus_mcp",
            "project",
            "request.json",
        ]

        for filename, source in FILES.items():
            assert (root / "project" / filename).read_text() == source
        params = json.loads((root / "request.json").read_bytes())
        assert params["data"] is None
        assert params["module_hashes"] == {
            name: hashlib.sha256(code.encode()).hexdigest() for name, code in FILES.items()
        }
        raise RuntimeError("Container unavailable")

    monkeypatch.setattr(research_worker, "_run", unavailable)
    async with create_connected_server_and_client_session(_server(queue)) as client:
        ref = await _strategy(client)
        job = await _call(
            client,
            "research.strategy_validate",
            {"strategy": ref, "idempotency_key": "check"},
        )
        assert research_worker.work_once(queue, queue.path.parent)
        result = await _call(client, "backtest.result", {"job_id": job["job_id"]})
        assert result["status"] == "failed"
        assert result["result"]["error"] == "Container unavailable"
        assert len(seen) == 1
        assert not seen[0].exists()
        assert not research_worker.work_once(queue, queue.path.parent)


@pytest.mark.parametrize(
    "reply",
    [
        b"not-json",
        b'{"metrics":{},"artifacts":{"orders":[1]}}',
        b'{"metrics":{"cash":NaN},"artifacts":{}}',
    ],
)
def test_invalid_worker_reply(reply: bytes) -> None:
    """
    Reject malformed or non-finite user output before publishing a result.
    """
    with pytest.raises(ValueError, match=r"validation error|JSON compliant"):
        research_worker._decode(reply)


@pytest.mark.asyncio
async def test_script_is_pinned_and_only_runs_in_child(
    queue: Queue,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Prepare only selected files, keep analysis distinct from simulated execution.
    """
    source = "raise RuntimeError('must never import on host')"
    args = {"script": source, "data": DATA, "idempotency_key": "analysis"}

    def isolated(root: Path, *_args: object) -> research_worker._Reply:
        assert (root / "analysis.py").read_text() == source
        assert list((root / "catalog").rglob("*.parquet"))
        assert not list((root / "project").iterdir())
        return research_worker._decode(
            b'{"metrics":{"execution_valid":true},"artifacts":{"table":[{"n":3}]}}',
        )

    monkeypatch.setattr(research_worker, "_run", isolated)
    async with create_connected_server_and_client_session(_server(queue)) as client:
        job = await _call(client, "research.run_python", args)
        assert job["status"] == "queued"
        assert await _call(client, "research.run_python", args) == job
        assert (
            await client.call_tool("research.run_python", args | {"script": "different"})
        ).isError
        assert queue.claim() is None
        assert research_worker.work_once(queue, queue.path.parent)
        pin = {"job_id": job["job_id"]}
        result = await _call(client, "backtest.result", pin)
        assert result["status"] == "completed"
        assert result["result"]["metrics"] == {"mode": "analysis", "execution_valid": None}
        assert (await _call(client, "backtest.artifacts", pin | {"artifact": "table"}))["rows"] == [
            {"n": 3},
        ]
        assert (
            await client.call_tool(
                "backtest.compare",
                {"left": job["job_id"], "right": job["job_id"]},
            )
        ).isError


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("left", "right", "expected"),
    [
        (
            {"closing_equity_nanos": "100000000000000000000000000001"},
            {"closing_equity_nanos": "100000000000000000000000000000"},
            "0.000000001",
        ),
        ({"final_equity": {"RUB": "980.10"}}, {"final_equity": {"RUB": "980.10"}}, "0"),
        ({"final_equity": {"RUB": "90.56"}}, {"final_equity": {"RUB": "99.11"}}, "-8.55"),
        ({"final_equity": None}, {"final_equity": {"RUB": "99.11"}}, None),
        ({"final_equity": {"RUB": "NaN"}}, {"final_equity": {"RUB": "1"}}, None),
    ],
)
async def test_compare_native_equity(
    queue: Queue,
    left: dict,
    right: dict,
    expected: str | None,
) -> None:
    """
    Compare terminal equity without converting mixed accounts or rounding nanos.
    """
    async with create_connected_server_and_client_session(_server(queue)) as client:
        strategy = await _strategy(client)
        ids = {}

        for side, metrics in (("left", left), ("right", right)):
            args = {
                "strategies": [strategy],
                "data": DATA,
                "settings": {"mode": "engine"},
                "idempotency_key": side,
            }

            created = await _call(client, "backtest.create_v2", args)
            ids[side] = created["job_id"]
            await _call(
                client,
                "backtest.run",
                {"job_id": ids[side], "idempotency_key": "run-" + side},
            )
            claim = queue.claim(native=True)
            assert claim
            job, lease = claim
            assert queue.finish_native(
                job.job_id,
                lease,
                NativeResult(metrics={"execution_valid": True, **metrics}),
                {},
            )
        assert (await _call(client, "backtest.compare", ids))["pnl_difference_rub"] == expected


def test_worker_rejects_missing_readiness() -> None:
    """
    Preserve startup errors and never attach on bare success or a partial marker.
    """

    def unexpected() -> None:
        pytest.fail("Attached before readiness")

    raw = b'{"metrics":{}, "artifacts":{}}'
    assert research_worker._read_reply(BytesIO(raw), None) == raw
    with pytest.raises(ValueError, match="Missing paper readiness"):
        research_worker._read_reply(BytesIO(raw), unexpected)
    with pytest.raises(ValueError, match="validation error"):
        research_worker._read_reply(BytesIO(research_worker.PAPER_READY.encode()[:-1]), unexpected)
    error = b'{"metrics":{}, "artifacts":{}, "error":"failed to import strategy"}'
    assert research_worker._read_reply(BytesIO(error), unexpected) == error


@pytest.mark.asyncio
async def test_forward_session(queue: Queue, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Forward jobs require an owned active recording and never expose its directory.
    """
    server = _server(queue)
    register_paper(server, queue.path.parent / "control", queue=queue)
    record_id = "f" * 32
    directory = queue.path.parent / "recordings" / hashlib.sha256(b"stdio").hexdigest() / record_id
    directory.mkdir(parents=True)

    state = {
        "status": "running",
        "source": "tbank_exchange_stream",
        "series": {"SBER-TQBR.MOEX": {}},
        "duration_seconds": 120,
        "started_ns": str(time.time_ns()),
    }

    async with create_connected_server_and_client_session(server) as client:
        args = {
            "strategy": await _strategy(client),
            "record_id": record_id,
            "idempotency_key": "live",
        }

        assert (await client.call_tool("paper.run_python", args)).isError
        (directory / "status.json").write_text(json.dumps(state))

        for changes in (
            {"record_id": "../bad"},
            {"seconds": 120},
            {"cash_rub": "0"},
            {"seconds": False},
        ):
            assert (await client.call_tool("paper.run_python", args | changes)).isError
        old = time.time_ns() - 10 * 10**9
        os.utime(directory / "status.json", ns=(old, old))
        assert (await client.call_tool("paper.run_python", args)).isError
        (directory / "status.json").write_text(json.dumps(state))

        job = await _call(client, "paper.run_python", args)
        assert len(job["trial"]["strategies"][0]["source_sha256"]) == 64
        assert job["status"] == "queued"
        assert queue.claim() is None

        def run(root: Path, *_args: object, attach: Callable[[], None]) -> research_worker._Reply:
            assert queue.paper_sha256 != queue.runner_sha256
            assert (root / "analysis.py").read_bytes() == Path(research_worker.__file__).with_name(
                "paper_session.py",
            ).read_bytes()
            assert not (root / "status.json").exists()
            assert not list(directory.glob("paper-*.ndjson"))
            payload = b'{"metrics":{}, "artifacts":{}}'
            output = BytesIO(research_worker.PAPER_READY.encode() + payload)
            assert research_worker._read_reply(output, attach) == payload
            assert (root / "feed").samefile(next(directory.glob("paper-*.ndjson")))
            assert (
                json.loads((root / "request.json").read_bytes())["data"]["paper"]["record_id"]
                == record_id
            )
            return research_worker._Reply(metrics={}, artifacts={})

        monkeypatch.setattr(research_worker, "_run", run)
        assert research_worker.work_once(queue, queue.path.parent)
        assert not list(directory.glob("paper-*.ndjson"))
        assert queue.get("stdio", job["job_id"]).result.metrics["mode"] == "paper"
        assert queue.get("stdio", job["job_id"]).result.metrics["worker_startup_ms"] >= 0
        abandoned = await _call(client, "paper.run_python", args | {"idempotency_key": "lost"})
        claimed, lease = queue.claim(native=True)
        assert claimed.job_id == abandoned["job_id"]

        with closing(sqlite3.connect(queue.path)) as db, db:
            db.execute("UPDATE jobs SET expires=0 WHERE id=?", (claimed.job_id,))

        assert queue.claim(native=True) is None
        expired = queue.get("stdio", claimed.job_id)
        assert expired.status == "failed"
        assert expired.result.error == "Paper session lease expired"
        assert queue.heartbeat(claimed.job_id, lease) is None
        state["duration_seconds"] = 86400
        (directory / "status.json").write_text(json.dumps(state))
        long_args = args | {"seconds": 3600, "idempotency_key": "hour"}
        long_job = await _call(client, "paper.run_python", long_args)
        with patch.object(research_worker, "_run", wraps=run) as worker:
            assert research_worker.work_once(queue, queue.path.parent)
            assert worker.call_args.args[-1] == 3720
        assert queue.get("stdio", long_job["job_id"]).status == "completed"
        capped = await _call(client, "paper.run_python", long_args | {"idempotency_key": "cap"})
        assert research_worker.work_once(queue, queue.path.parent, timeout=900)
        assert "time budget" in queue.get("stdio", capped["job_id"]).result.error
        assert not list(directory.glob("paper-*.ndjson"))
        late = await _call(client, "paper.run_python", args | {"idempotency_key": "late"})

        def delayed(*_args: object, attach: Callable[[], None]) -> None:
            state["started_ns"] = str(time.time_ns() - 86399 * 10**9)
            (directory / "status.json").write_text(json.dumps(state))
            attach()
            pytest.fail("Expired recording attached")

        monkeypatch.setattr(research_worker, "_run", delayed)
        assert research_worker.work_once(queue, queue.path.parent)
        assert "Insufficient recording time" in queue.get("stdio", late["job_id"]).result.error
        assert not list(directory.glob("paper-*.ndjson"))
        (directory / "status.json").unlink()
        assert await _call(client, "paper.run_python", args) == job
        assert (
            await client.call_tool(
                "backtest.repeat",
                {"job_id": job["job_id"], "idempotency_key": "repeat-live"},
            )
        ).isError


@pytest.mark.asyncio
async def test_repeat_preserves_archived_trial(queue: Queue) -> None:
    """
    Preserve archived JSON before catalog revisions were added to data selections.
    """
    async with create_connected_server_and_client_session(_server(queue)) as client:
        ref = await _strategy(client)
        created = await _call(
            client,
            "backtest.create_v2",
            {"strategies": [ref], "settings": {}, "data": DATA, "idempotency_key": "old"},
        )

    source_id = created["job_id"]
    queue.command("stdio", "run", "run", source_id)
    claim = queue.claim(native=True)
    assert claim
    job, lease = claim
    assert queue.finish_native(job.job_id, lease, NativeResult(metrics={}), {})

    original = created["trial"]
    del original["data"]["catalog_revision"]
    del original["strategies"][0]["source_sha256"]
    archived = json.dumps(original, sort_keys=True)

    with closing(sqlite3.connect(queue.path)) as db, db:
        db.execute("UPDATE jobs SET trial=? WHERE id=?", (archived, source_id))

    pin = f"{IMAGE}@{queue.runner_sha256}"

    current = Queue(
        queue.path,
        queue.dataset,
        native_image="sha256:" + "2" * 64,
        replay_images=frozenset({pin}),
    )

    repeated = current.command("stdio", "copy", "repeat", source_id)
    assert repeated.job_id != source_id
    assert current.command("stdio", "copy", "repeat", source_id) == repeated
    assert current.claim(native=True) is None
    with closing(sqlite3.connect(queue.path)) as db:
        rows = db.execute(
            "SELECT trial FROM jobs WHERE id IN (?,?)",
            (source_id, repeated.job_id),
        ).fetchall()
        assert rows == [(archived,), (archived,)]
    replay = queue.claim(native=True)
    assert replay
    assert replay[0].job_id == repeated.job_id


@pytest.mark.asyncio
@pytest.mark.parametrize("upgrade", [False, True])
async def test_backtest_replay_uses_original_worker(queue: Queue, *, upgrade: bool) -> None:
    """
    Retain the old immutable image for an existing job without routing new work to it.
    """
    async with create_connected_server_and_client_session(_server(queue)) as client:
        ref = await _strategy(client)
        created = await _call(
            client,
            "backtest.create_v2",
            {
                "strategies": [ref],
                "settings": {},
                "data": DATA,
                "idempotency_key": "old",
            },
        )
    new_image = "sha256:" + "2" * 64
    current = Queue(queue.path, queue.dataset, native_image=new_image)
    with pytest.raises(ValueError, match="Unavailable worker"):
        current.command("stdio", "run", "run", created["job_id"])

    with pytest.raises(ValueError, match="immutable worker"):
        Queue(
            queue.path,
            queue.dataset,
            native_image=new_image,
            replay_images=frozenset({IMAGE + "@bad"}),
        )

    wrong = Queue(
        queue.path,
        queue.dataset,
        native_image=new_image,
        replay_images=frozenset({f"{IMAGE}@{'0' * 64}"}),
    )

    with pytest.raises(ValueError, match="Unavailable worker"):
        wrong.command("stdio", "wrong", "run", created["job_id"])

    pin = f"{IMAGE}@{queue.runner_sha256}" if upgrade else IMAGE
    digest = "1" * 64 if upgrade else queue.runner_sha256
    with patch("nautilus_mcp.jobs.runner_digest", return_value=digest):
        migrated = Queue(
            queue.path,
            queue.dataset,
            native_image=new_image,
            replay_images=frozenset({pin}),
        )

    migrated.command("stdio", "run", "run", created["job_id"])
    assert migrated.claim(native=True) is None
    original, lease = queue.claim(native=True)
    assert queue.finish_native(original.job_id, lease, NativeResult(metrics={}), {})
    with pytest.raises(ValueError, match="Unavailable worker"):
        current.command("stdio", "repeat", "repeat", original.job_id)
    repeated = migrated.command("stdio", "repeat", "repeat", original.job_id)
    assert repeated.trial.image == IMAGE
    with pytest.raises(ValueError, match="Unavailable worker"):
        migrated.command("stdio", "create", "create", original.trial)
    assert migrated.claim(native=True) is None
    claimed, _lease = queue.claim(native=True)
    assert claimed.job_id == repeated.job_id
    async with create_connected_server_and_client_session(_server(migrated)) as client:
        new = await _call(
            client,
            "backtest.create_v2",
            {
                "strategies": [ref],
                "settings": {},
                "data": DATA,
                "idempotency_key": "new",
            },
        )
        assert new["trial"]["image"] == new_image


@pytest.mark.asyncio
@pytest.mark.parametrize("lock", ["writer", "reader"])
async def test_busy_claim(queue: Queue, lock: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Retry lock contention at BEGIN and COMMIT without stranding a job or a poll.
    """
    async with create_connected_server_and_client_session(_server(queue)) as client:
        ref = await _strategy(client)
        pending = await _call(
            client,
            "research.strategy_validate",
            {
                "strategy": ref,
                "idempotency_key": "contention",
            },
        )
    with closing(sqlite3.connect(queue.path)) as blocker, monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", partial(sqlite3.connect, timeout=0))
        blocker.execute("BEGIN IMMEDIATE" if lock == "writer" else "BEGIN")
        blocker.execute("SELECT id FROM jobs").fetchall()
        assert queue.claim(native=True) is None
        assert queue.claim() is None
        blocker.rollback()
    assert not queue.last_poll_ns()
    assert queue.get("stdio", pending["job_id"]).status == "queued"
    assert queue.claim() is None
    assert int(queue.last_poll_ns()) > 0
    claimed, lease = queue.claim(native=True)
    assert claimed.job_id == pending["job_id"]
    assert queue.finish_native(claimed.job_id, lease, NativeResult(metrics={}), {})


def test_claim_database_error(queue: Queue) -> None:
    """
    Keep a broken schema visible instead of reporting an empty queue.
    """
    with closing(sqlite3.connect(queue.path)) as db:
        db.execute("ALTER TABLE jobs RENAME TO missing_jobs")
    with pytest.raises(sqlite3.OperationalError, match="no such table"):
        queue.claim(native=True)


@pytest.mark.asyncio
async def test_hourly_analysis(queue: Queue, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Pin one panel, never rerun downloads on retry and reject corrupt worker inputs.
    """
    start = 1_767_225_600_000_000_000
    windows = [
        {"secid": secid, "start_ns": str(start), "end_ns": str(start + 180 * 86400 * 10**9)}
        for secid in ("MXZ6", "CRH7")
    ]

    args = {
        "script": "raise RuntimeError('child only')",
        "data": {"iss_hourly": windows},
        "idempotency_key": "hourly",
    }

    method = "research.run_python"
    card = Mock(instrument_id="MXZ6-SPBFUT.MOEX")
    describe = AsyncMock(return_value=(card, Mock()))
    history = Mock()
    history.replay.return_value = [Mock()]
    history.to_archive.return_value = ("2" * 64, b"tampered")
    fetch = AsyncMock(return_value=history)
    monkeypatch.setattr(iss_analysis, "_describe", describe)
    monkeypatch.setattr(iss_analysis, "_issue_history", fetch)
    async with create_connected_server_and_client_session(_server(queue)) as client:
        for bad in [[], windows * 4, [windows[0]] * 2, [windows[0] | {"start_ns": "1"}]]:
            assert (await client.call_tool(method, args | {"data": {"iss_hourly": bad}})).isError
        fetch.assert_not_awaited()
        job = await _call(client, method, args)
        assert job["status"] == "queued"
        assert [x["secid"] for x in job["trial"]["data"]["iss_hourly"]] == ["MXZ6", "CRH7"]
        assert await _call(client, method, args) == job
        assert (await client.call_tool(method, args | {"script": "changed"})).isError
        assert fetch.await_count == 2
        monkeypatch.setattr(research_worker, "_run", lambda *_: pytest.fail("unsafe execution"))
        assert research_worker.work_once(queue, queue.path.parent)
        result = await _call(client, "backtest.result", {"job_id": job["job_id"]})
        assert result["status"] == "failed"
        assert result["result"]["error"]
        retry = await _call(client, method, args | {"wait_seconds": 15})
        assert retry["job_id"] == job["job_id"]
        assert retry["status"] == "failed"
        assert retry["result"] == result["result"]
        assert retry["trial"] == {"data_sha256": job["trial"]["data"]["sha256"]}
        assert fetch.await_count == 2
        fetch.side_effect = ValueError("unavailable")

        reuse = {
            "script": "raise RuntimeError('another script')",
            "data": {"from_job_id": job["job_id"]},
            "idempotency_key": "retry",
        }

        next_job = await _call(client, method, reuse)
        assert next_job["trial"]["data"] == job["trial"]["data"]
        assert fetch.await_count == 2
        assert research_worker.work_once(queue, queue.path.parent)
        report = await _call(
            client,
            "backtest.batch_result",
            {"job_ids": [next_job["job_id"]], "view": "metrics"},
        )
        assert report["result"][0]["status"] == "failed"
        assert report["result"][0]["result"]["error"]
        assert (await client.call_tool(method, args | {"idempotency_key": "other"})).isError
        assert queue.claim(native=True) is None


@pytest.mark.asyncio
async def test_analysis_reuses_pinned_inputs(queue: Queue, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Run different scripts on the original receipts after the source has grown.
    """
    scripts = ["raise ValueError('first')", "raise ValueError('second')"]
    observed = []

    def isolated(root: Path, *_args: object) -> research_worker._Reply:
        catalog = ParquetDataCatalog(str(root / "catalog"))
        assert [row.ts_init for row in catalog.query_bars()] == [10, 20, 30]
        observed.append((root / "analysis.py").read_text())
        return research_worker._decode(b'{"metrics":{"n":3},"artifacts":{"table":[{"n":3}]}}')

    monkeypatch.setattr(research_worker, "_run", isolated)
    method = "research.run_python"
    source = {"script": scripts[0], "data": DATA, "idempotency_key": "first"}
    async with create_connected_server_and_client_session(_server(queue)) as client:
        original = await _call(client, method, source)
        assert research_worker.work_once(queue, queue.path.parent)
        _write(ParquetDataCatalog(str(queue.path.parent)), HOUR, 40, 50)
        pin = {"from_job_id": original["job_id"]}
        args = {"script": scripts[1], "data": pin, "idempotency_key": "second"}
        for invalid in [pin | DATA, {"from_job_id": "0" * 32}]:
            assert (await client.call_tool(method, args | {"data": invalid})).isError
        next_job = await _call(client, method, args)
        assert next_job == await _call(client, method, args)
        assert original["trial"]["data"] == next_job["trial"]["data"]
        assert research_worker.work_once(queue, queue.path.parent)
        assert observed == scripts
        ids = [next_job["job_id"], original["job_id"]]
        compact = await _call(client, "backtest.batch_result", {"job_ids": ids, "view": "metrics"})
        full = await _call(client, "backtest.batch_result", {"job_ids": ids})
        assert compact["result"] == [
            {
                "job_id": job["job_id"],
                "status": "completed",
                "result": job["result"],
                "data_sha256": original["trial"]["data"]["sha256"],
            }
            for job in full["result"]
        ]
        assert all(row["result"]["artifact_names"] == ["table"] for row in compact["result"])
        assert all(script not in json.dumps(compact) for script in scripts)
        trial = queue.get("stdio", original["job_id"]).trial
        foreign = queue.command("other", "private", "create", trial)
        denied = args | {"data": {"from_job_id": foreign.job_id}, "idempotency_key": "foreign"}
        assert (await client.call_tool(method, denied)).isError

    restricted = FastMCP()
    register_experiments(restricted, queue, queue.path.parent, set(), remote=False)
    async with create_connected_server_and_client_session(restricted) as client:
        assert (await client.call_tool(method, args | {"idempotency_key": "revoked"})).isError


@pytest.mark.asyncio
async def test_analysis_inline_outcome(queue: Queue, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Return results directly and resume waiting without duplicate jobs.
    """
    method = "research.run_python"
    args = {"script": "raise RuntimeError('child only')", "data": DATA, "idempotency_key": "one"}
    reply = research_worker._decode(b'{"metrics":{"n":3},"artifacts":{}}')
    monkeypatch.setattr(research_worker, "_run", lambda *_: reply)
    async with create_connected_server_and_client_session(_server(queue)) as client:
        for bad in [-1, 21, True]:
            assert (await client.call_tool(method, args | {"wait_seconds": bad})).isError
        assert queue.prior_analysis("stdio", "one") is None
        pending = await _call(client, method, args | {"wait_seconds": 1})
        assert pending["status"] == "queued"
        assert pending["result"] is None
        assert set(pending["trial"]) == {"data_sha256"}
        assert research_worker.work_once(queue, queue.path.parent)
        done = await _call(client, method, args | {"wait_seconds": 15})
        assert done["job_id"] == pending["job_id"]
        assert done["result"]["metrics"]["n"] == 3
        assert done["status"] == "completed"
        receipt = await _call(client, method, args)
        assert receipt["status"] == "queued"
        assert receipt["trial"]["script"] == args["script"]

        fresh = args | {"idempotency_key": "two", "wait_seconds": 5}
        task = asyncio.create_task(_call(client, method, fresh))
        async with asyncio.timeout(4):
            while not queue.prior_analysis("stdio", "two"):
                await asyncio.sleep(0.01)
            assert research_worker.work_once(queue, queue.path.parent)
            direct = await task
        assert direct["job_id"] != done["job_id"]
        assert direct["trial"] == done["trial"]
        assert direct["result"] == done["result"]
        assert args["script"] not in json.dumps(direct)
        assert queue.claim(native=True) is None


@pytest.mark.asyncio
async def test_hourly_tickers(queue: Queue, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Resolve a mixed panel once and keep the original close on retry.
    """
    card = Mock(
        instrument_id="MXZ6-SPBFUT.MOEX",
        first_trade_date="2025-12-01",
        last_trade_date="2026-01-03",
    )

    describe = AsyncMock(return_value=(card, Mock()))
    history = Mock()
    history.replay.return_value = [Mock()]
    history.to_archive.return_value = ("2" * 64, b"archive")
    fetch = AsyncMock(return_value=history)
    monkeypatch.setattr(iss_analysis, "_describe", describe)
    monkeypatch.setattr(iss_analysis, "_issue_history", fetch)
    window = {"secid": "CRH7", "start_ns": "1767225600000000000", "end_ns": "1767229200000000000"}

    args = {
        "script": "raise RuntimeError('child only')",
        "data": {"iss_hourly": ["MXZ6", window]},
        "idempotency_key": "mixed-hourly",
    }

    method = "research.run_python"
    async with create_connected_server_and_client_session(_server(queue)) as client:
        for bad in [["CRH7", window], ["bad ticker"]]:
            assert (await client.call_tool(method, args | {"data": {"iss_hourly": bad}})).isError
        describe.assert_not_awaited()
        job = await _call(client, method, args)
        first, second = job["trial"]["data"]["iss_hourly"]
        assert first["secid"] == "MXZ6"
        assert first["end_ns"] == "1767474000000000000"
        assert second.items() >= window.items()
        card.last_trade_date = "2026-01-04"
        assert await _call(client, method, args) == job
        changed = args | {"data": {"iss_hourly": ["GDH7", window]}}
        assert (await client.call_tool(method, changed)).isError
        assert fetch.await_count == describe.await_count == 2


@pytest.mark.asyncio
async def test_script_window(queue: Queue, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Even an unfiltered query in the child sees only the requested receipt.
    """

    def isolated(root: Path, *_args: object) -> research_worker._Reply:
        rows = ParquetDataCatalog(str(root / "catalog")).query_bars()
        assert [(row.ts_event, row.ts_init) for row in rows] == [(19, 20)]
        return research_worker._decode(b'{"metrics":{},"artifacts":{}}')

    monkeypatch.setattr(research_worker, "_run", isolated)
    async with create_connected_server_and_client_session(_server(queue)) as client:
        args = {
            "script": "raise RuntimeError('child only')",
            "data": DATA | {"start_ns": "20", "end_ns": "20"},
            "idempotency_key": "bounded",
        }

        job = await _call(client, "research.run_python", args)
        assert research_worker.work_once(queue, queue.path.parent)
        result = await _call(client, "backtest.result", {"job_id": job["job_id"]})
        assert result["status"] == "completed"


@pytest.mark.asyncio
async def test_analysis_reuses_legacy_window(queue: Queue, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Upgrade a previous job's warning without changing the selected inputs.
    """
    from nautilus_mcp import research_data

    args = {
        "script": "raise RuntimeError('child only')",
        "data": DATA | {"end_ns": "20"},
        "idempotency_key": "old-window",
    }

    method = "research.run_python"
    async with create_connected_server_and_client_session(_server(queue)) as client:
        with monkeypatch.context() as legacy:
            legacy.setattr(research_data, "WINDOW_WARNING", research_data.LEGACY_WINDOW_WARNING)
            original = await _call(client, method, args)

        reused = await _call(
            client,
            method,
            args
            | {
                "data": {"from_job_id": original["job_id"]},
                "idempotency_key": "new-window",
            },
        )
        old = original["trial"]["data"]
        new = reused["trial"]["data"]
        assert old["sha256"] == new["sha256"]
        assert research_data.LEGACY_WINDOW_WARNING in old["warnings"]
        assert research_data.WINDOW_WARNING in new["warnings"]
        assert research_data.LEGACY_WINDOW_WARNING not in new["warnings"]


@pytest.mark.asyncio
async def test_source_pins(queue: Queue) -> None:
    """
    Distinguish source revisions from config changes without fetching full trials.
    """
    async with create_connected_server_and_client_session(_server(queue)) as client:
        first = await _call(client, "research.strategy_register", PROJECT)
        second = await _call(
            client,
            "research.strategy_register",
            PROJECT
            | {
                "files": FILES | {"models.py": "# revision"},
                "idempotency_key": "arb-2",
            },
        )
        ids = []

        for i, source in enumerate((first, second, second)):
            ref = {
                "strategy_id": source["strategy_id"],
                "version": source["version"],
                "config": {"value": True if i == 2 else 1},
            }

            args = {
                "strategies": [ref],
                "data": DATA,
                "settings": {"mode": "engine"},
                "idempotency_key": f"create-{i}",
            }

            method = "backtest.create_v2"
            created = await _call(client, method, args)
            ref["source_sha256"] = source["source_sha256"]
            assert await _call(client, method, args) == created
            ids.append(created["job_id"])
            await _call(client, "backtest.run", {"job_id": ids[-1], "idempotency_key": f"run-{i}"})
            claim = queue.claim(native=True)
            assert claim
            job, lease = claim
            assert queue.finish_native(
                job.job_id,
                lease,
                NativeResult(
                    metrics={
                        "execution_valid": True,
                        "final_equity": {"RUB": "1000.00"},
                    },
                ),
                {},
            )
        compact = await _call(client, "backtest.batch_result", {"job_ids": ids, "view": "metrics"})
        assert [row["strategy_sources"] for row in compact["result"]] == [
            [source["source_sha256"]] for source in (first, second, second)
        ]

        for i in range(2):
            pair = await _call(client, "backtest.compare", {"left": ids[i], "right": ids[i + 1]})
            assert pair["same_strategy_sources"] == (i == 1)
            assert pair["same_strategy_configs"] == (i == 0)
            assert pair["pnl_difference_rub"] == "0"
            pair["left"]["trial"]["strategies"][0].pop("source_sha256")
            legacy = jobs.Job.model_validate(pair["left"])
            assert (
                jobs._compare_native(
                    legacy,
                    jobs.Job.model_validate(pair["right"]),
                ).same_strategy_sources
                is None
            )


@pytest.mark.asyncio
async def test_replaced_source(queue: Queue, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Reject a consistent replacement of both registry bytes and digest after submission.
    """
    monkeypatch.setattr(research_worker, "_run", lambda *_: pytest.fail("Started worker"))
    async with create_connected_server_and_client_session(_server(queue)) as client:
        ref = await _strategy(client)
        files = FILES | {"models.py": "# revision"}
        new = await _call(
            client,
            "research.strategy_register",
            PROJECT
            | {
                "files": files,
                "idempotency_key": "arb-2",
            },
        )
        method = "research.strategy_validate"
        wrong = ref | {"source_sha256": new["source_sha256"]}
        assert (
            await client.call_tool(method, {"strategy": wrong, "idempotency_key": "bad"})
        ).isError
        job = await _call(client, method, {"strategy": ref, "idempotency_key": "check"})
        with closing(sqlite3.connect(queue.path)) as db, db:
            db.execute(
                "UPDATE research_sources SET files=?,source_sha256=? WHERE version=1",
                (json.dumps(files), new["source_sha256"]),
            )
        assert research_worker.work_once(queue, queue.path.parent)
        result = await _call(client, "backtest.result", {"job_id": job["job_id"]})
        assert result["result"]["error"] == "Strategy source changed after submission"


@pytest.mark.parametrize("change", ["add", "remove", "modify"])
def test_child_checks_project(tmp_path: Path, change: str) -> None:
    """
    Reject unexpected staged files or content before imports.
    """
    project = tmp_path / "project"
    project.mkdir()
    module = project / "entry_pin_probe.py"
    module.write_bytes(b"# original")
    expected = {module.name: hashlib.sha256(module.read_bytes()).hexdigest()}

    if change == "add":
        (project / "unregistered.py").touch()
    elif change == "remove":
        module.unlink()
    else:
        module.write_bytes(b"# modified")
    with pytest.raises(ValueError, match="module"):
        native_child._add_project(tmp_path, expected)

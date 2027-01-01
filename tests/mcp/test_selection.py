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
Exercise selection with the example worker and scoped research identities.
"""

import asyncio
import json
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from mcp.server.auth.provider import AccessToken
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import jobs
from nautilus_mcp import paper
from test_paper import _wait
from test_registry import DATASET
from test_registry import INSTRUMENT
from test_registry import TRIAL
from test_registry import _call
from test_research_native import EXAMPLES
from test_research_native import _outcome

from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import TraderId


def _example(path: Path) -> None:
    from examples.live.russian.weekly_live import MOSCOW
    from examples.live.russian.weekly_live import _run_selected
    from examples.live.russian.weekly_live import bar_type

    args = SimpleNamespace(paper_control=path, paper_dataset=DATASET, output=path.parent)
    bars = bar_type(InstrumentId.from_str(INSTRUMENT))
    now = datetime.now(tz=MOSCOW)
    start = now + timedelta(seconds=30)
    stop = start + timedelta(seconds=10)
    node = (
        LiveNode.builder("PAPER", TraderId("PAPER-001"), Environment.SANDBOX)
        .with_reconciliation(False)
        .with_delay_post_stop_secs(0)
        .build()
    )
    try:
        strategy, candidate = _run_selected(node, args, bars, start, stop, stop)
        assert strategy is not None
        assert strategy.failure is None
        assert candidate == {"instrument": INSTRUMENT, "fast": 7, "slow": 23, "signal": "trend"}
    finally:
        node.dispose()


def _job(queue: jobs.Queue, owner: str, key: str, **changes: str) -> str:
    trial = jobs.Trial.model_validate(TRIAL | changes)
    ticket = queue.enqueue(owner, key, [trial])
    result = queue.claim()
    assert result is not None
    job, lease = result
    assert ticket.job_ids == [job.job_id]
    assert queue.finish(job.job_id, lease, _outcome("0"))
    return job.job_id


@pytest.mark.asyncio
async def test_selected_worker_isolates_owners_and_revisions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject unrelated research and preserve the original instrument, fees and owner.
    """
    monkeypatch.syspath_prepend(str(EXAMPLES))
    path = tmp_path / "control.sqlite"
    queue = jobs.Queue(tmp_path / "jobs.db", DATASET)
    server = FastMCP("paper")
    monkeypatch.setattr(server.settings, "auth", object())
    paper.register_paper(server, path, queue=queue, instruments={INSTRUMENT})
    other = FastMCP("different revision")
    monkeypatch.setattr(other.settings, "auth", object())
    paper.register_paper(
        other,
        path,
        queue=jobs.Queue(queue.path, "other-revision"),
        instruments={INSTRUMENT},
    )

    token = AccessToken(
        token="unused",
        subject="trader",
        client_id="client",
        scopes=["read", "strategy", "paper", "research"],
        claims={"iss": "https://issuer.example"},
    )

    active = token
    monkeypatch.setattr(jobs, "get_access_token", lambda: active)
    monkeypatch.setattr(paper, "get_access_token", lambda: active)
    owner = jobs.research_principal(remote=True)
    job_id = _job(queue, owner, "good")

    invalid = [
        _job(queue, owner, "foreign", instrument_id="OTHER-TQBR.MOEX"),
        _job(queue, owner, "fees", fee="0.001"),
        _job(queue, owner, "future", monday="2199-01-07"),
        _job(queue, "unrelated", "other"),
    ]

    async with (
        create_connected_server_and_client_session(server) as client,
        create_connected_server_and_client_session(other) as outdated,
    ):
        worker = asyncio.create_task(asyncio.to_thread(_example, path))
        ready = await _wait(client, "phase", "ready")
        target = {"deployment_id": ready["deployment_id"]}
        try:
            fixed = target | {
                "strategy": ready["strategy"],
                "instrument": ready["instrument"],
                "idempotency_key": "fixed",
            }
            assert (await client.call_tool("node.start", fixed)).isError
            request = target | {"signal": "trend", "idempotency_key": "register"}
            assert (await outdated.call_tool("strategy.register", request)).isError

            for scopes in (["read", "research"], ["read", "strategy", "paper"]):
                active = token.model_copy(update={"scopes": scopes})
                assert (await client.call_tool("strategy.register", request)).isError
            active = token
            registered = await _call(client, "strategy.register", request)
            params = target | {
                "registration_id": registered["registration_id"],
                "idempotency_key": "pick",
            }

            for bad in invalid:
                assert (
                    await client.call_tool("strategy.configure", params | {"job_id": bad})
                ).isError
            config = await _call(client, "strategy.configure", params | {"job_id": job_id})
            launch = target | {
                "configuration_id": config["configuration_id"],
                "idempotency_key": "launch",
            }
            assert (await outdated.call_tool("strategy.start", launch)).isError

            for change in (
                {"client_id": "second"},
                {"subject": "second"},
                {"claims": {"iss": "https://other.example"}},
                {"scopes": ["read", "strategy", "paper"]},
            ):
                active = token.model_copy(update=change)
                assert (await client.call_tool("strategy.start", launch)).isError
            assert (await _call(client, "node.status", {}))["dataset"] is None
            active = token
            await _call(client, "strategy.start", launch)
            await _wait(client, "phase", "running")
            assert (
                await client.call_tool("strategy.start", launch | {"configuration_id": "0" * 32})
            ).isError
        finally:
            active = token
            await _call(client, "node.stop", target | {"idempotency_key": "stop"})
            await worker
    evidence = json.loads((tmp_path / "selection.json").read_bytes())
    assert evidence["configuration"] == config
    assert evidence["candidate"]["instrument"] == INSTRUMENT


def test_only_instrument_can_be_supplied_to_configured_worker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject operator mistakes that would silently replace a frozen selection.
    """
    monkeypatch.syspath_prepend(str(EXAMPLES))
    from examples.live.russian.weekly_live import _selection

    candidate = tmp_path / "operator.json"

    args = SimpleNamespace(
        candidate=candidate,
        paper_dataset=DATASET,
        paper_control="paper",
        smoke=False,
    )

    candidate.write_text(
        json.dumps({"instrument": INSTRUMENT, "signal": "trend"}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="only the operator"):
        _selection(args)
    candidate.write_text(json.dumps({"instrument": INSTRUMENT}), encoding="utf-8")
    assert _selection(args) == ({"instrument": INSTRUMENT}, DATASET)
    args.smoke = True
    with pytest.raises(ValueError, match="non-smoke"):
        _selection(args)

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
Check Bayesian selection against completed training runs over MCP.
"""

from pathlib import Path

import pytest
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.bayesian import _improvement
from nautilus_mcp.jobs import Queue
from test_pnl import _finish
from test_research_native import CANDIDATE
from test_research_native import _outcome
from test_research_native import _server


TOOL = "optimization.bayesian"


def test_expected_improvement() -> None:
    """
    Compare two correlated observations with a direct two-by-two covariance inverse.
    """
    import math
    from statistics import NormalDist

    diagonal = 1.000001
    cross = math.exp(-0.5)
    left = math.exp(-2)
    right = math.exp(-0.5)
    delta = (right - left) / (diagonal - cross) - 1
    variance = 1 - (diagonal * (left**2 + right**2) - 2 * cross * left * right) / (
        diagonal**2 - cross**2
    )
    sigma = math.sqrt(variance)
    z = delta / sigma
    expected = delta * NormalDist().cdf(z) + sigma * NormalDist().pdf(z)
    assert _improvement([(4, 24), (12, 24)], [-1.0, 1.0], [(20, 24)]) == pytest.approx([expected])


@pytest.mark.asyncio
async def test_proposal_preserves_training_boundary(tmp_path: Path) -> None:
    """
    Reproduce a suggestion from training jobs after restart.
    """
    queue = Queue(tmp_path / "jobs.db", "weekly")
    ids = [
        _finish(queue, f"{fast}-{week}", week, _outcome(value), changes={"fast": fast})
        for fast, value in [(4, "1"), (12, "1.000000001")]
        for week in range(2)
    ]

    query = {
        "job_ids": ids,
        "candidates": [CANDIDATE | {"fast": fast} for fast in [3, 16]],
        "evaluation_start": "2026-12-07",
    }

    async with create_connected_server_and_client_session(_server(queue)) as client:
        tool = next(t for t in (await client.list_tools()).tools if t.name == TOOL)
        assert tool.annotations is not None
        assert tool.annotations.readOnlyHint
        response = await client.call_tool(TOOL, query)
        report = response.structuredContent
        assert report is not None, response.content
        assert report["job_ids"] == ids
        assert report["incumbent_pnl_rub"] == "2.000000002"
        assert report["incumbent"]["fast"] == 12
        assert report["candidate"]["fast"] == 16
        assert report["standardized_expected_improvement"] > 0
    queue = Queue(queue.path, queue.dataset)
    async with create_connected_server_and_client_session(_server(queue)) as client:
        query["job_ids"] = ids[::-1]
        query["candidates"] = [CANDIDATE | {"fast": fast} for fast in [16, 3]]
        assert (await client.call_tool(TOOL, query)).structuredContent == report
    assert queue.claim() is None


@pytest.mark.asyncio
async def test_invalid_training_grid(tmp_path: Path) -> None:
    """
    Reject incomplete, inconsistent or unauthorized training data.
    """
    queue = Queue(tmp_path / "jobs.db", "weekly")
    first = _finish(queue, "first", 0, _outcome("1"))
    other = {"fast": 4}
    second = _finish(queue, "second", 0, _outcome("1"), changes=other)
    late = _finish(queue, "late", 1, _outcome("1"), changes=other)
    foreign = _finish(queue, "foreign", 0, _outcome("1"), owner="other", changes=other)
    cash = _outcome("1")
    cash.final_cash_rub = "99999"
    wrong = _finish(queue, "wrong", 0, cash, changes=other)
    candidate = CANDIDATE | {"fast": 6}

    query = {
        "job_ids": [first, second],
        "candidates": [candidate],
        "evaluation_start": "2026-11-30",
    }

    async with create_connected_server_and_client_session(_server(queue)) as client:
        assert not (await client.call_tool(TOOL, query)).isError
        for invalid in [
            {"evaluation_start": "2026-11-23"},
            {"evaluation_start": "2026-11-29"},
            {"job_ids": [first, second, late], "evaluation_start": "2026-12-07"},
            {"job_ids": [first, foreign]},
            {"job_ids": [first, wrong]},
            {"candidates": [CANDIDATE]},
            {"candidates": [candidate, candidate]},
            {"candidates": [candidate | {"fee": "0.01"}]},
            {"candidates": [candidate | {"signal": "breakout"}]},
            {"candidates": [candidate | {"fast": 24}]},
            {"candidates": [candidate | {"instrument_id": "XYZ-TQBR.MOEX"}]},
        ]:
            assert (await client.call_tool(TOOL, query | invalid)).isError, invalid


def test_flat_dense_grid() -> None:
    """
    Return finite nonnegative scores when all 64 training outcomes coincide.
    """
    import math

    points = [(fast, slow) for fast in range(2, 10) for slow in range(11, 19)]
    pool = [(fast, slow) for fast in range(2, 10) for slow in range(19, 27)]
    scores = _improvement(points, [0.0] * len(points), pool)
    assert len(scores) == len(pool)
    assert all(math.isfinite(score) and score >= 0 for score in scores)
    assert max(scores) > min(scores)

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
Check precision, coverage and authorization of WeeklyCash close-to-close results.
"""

from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from mcp.server.auth.provider import AccessToken
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import jobs
from nautilus_mcp.jobs import Outcome
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import Trial
from nautilus_mcp.pnl import register_pnl
from test_research_native import CANDIDATE
from test_research_native import _claim
from test_research_native import _outcome


def _finish(
    queue: Queue,
    key: str,
    week: int,
    outcome: Outcome | None,
    *,
    owner: str = "stdio",
    changes: dict | None = None,
) -> str:
    trial = Trial.model_validate(CANDIDATE | (changes or {}))
    trial.monday += timedelta(weeks=week)
    (job_id,) = queue.enqueue(owner, key, [trial]).job_ids
    job, lease = _claim(queue)
    assert job.job_id == job_id
    assert queue.finish(job_id, lease, outcome)
    return job_id


@pytest.mark.asyncio
async def test_exact_week_end_drawdown(tmp_path: Path) -> None:
    """
    Start the high water mark at zero and preserve small losses and recoveries.
    """
    queue = Queue(tmp_path / "jobs.db", "one")
    server = FastMCP("cash")
    register_pnl(server, queue)
    values = ["-1E-9", "10.000000001", "-2.33", "-0.01", "2.36"]
    ids = [_finish(queue, str(i), i, _outcome(net)) for i, net in enumerate(values)]
    async with create_connected_server_and_client_session(server) as client:
        (tool,) = (await client.list_tools()).tools
        assert tool.name == "portfolio.pnl"
        assert tool.annotations is not None
        assert tool.annotations.readOnlyHint
        result = await client.call_tool(tool.name, {"job_ids": ids[::-1]})
        assert not result.isError, result.content
        data = result.structuredContent
        assert data is not None
        assert data["source"] == "weekly_cash_backtest"
        assert data["capital_reset_each_week"] is True
        assert Decimal(data["implied_weekly_starting_cash_rub"]) == 300000
        assert Decimal(data["max_week_end_drawdown_rub"]) == Decimal("2.34")
        assert Decimal(data["total_net_pnl_rub"]) == Decimal("10.02")
        weeks = data["weeks"]
        assert [row["job_id"] for row in weeks] == ids
        assert weeks[0]["drawdown_rub"] == "0.000000001"
        assert Decimal(weeks[-1]["drawdown_rub"]) == 0
        assert Decimal(weeks[-1]["final_cash_rub"]) == Decimal("300002.36")
        assert weeks[-1]["cumulative_net_pnl_rub"] == data["total_net_pnl_rub"]


@pytest.mark.asyncio
async def test_reject_incomplete_inconsistent_and_mixed_trials(tmp_path: Path) -> None:
    """
    Refuse missing weeks, duplicate selections, mixed configurations and bad amounts.
    """
    queue = Queue(tmp_path / "jobs.db", "one")
    server = FastMCP("cash")
    register_pnl(server, queue)
    first = _finish(queue, "first", 0, _outcome("1"))

    invalid = [
        [first, _finish(queue, "duplicate", 0, _outcome("1"))],
        [first, _finish(queue, "gap", 2, _outcome("1"))],
        [first, _finish(queue, "foreign", 1, _outcome("1"), owner="foreign")],
        [first, _finish(Queue(queue.path, "other"), "wrong", 1, _outcome("1"))],
        [first, _finish(queue, "failed", 1, None)],
        [first, first],
        [],
        [first] * 65,
    ]

    for key, value in (("fast", 5), ("fee", "0.003"), ("instrument_id", "OTHER.MOEX")):
        invalid.append([first, _finish(queue, key, 1, _outcome("1"), changes={key: value})])

    for index, change in enumerate(
        [
            {"denied_orders": 1},
            {"iterations": 0},
            {"final_cash_rub": "251000"},
            {"net_pnl_rub": "1e9999"},
            {"net_pnl_rub": "NaN"},
            {"max_drawdown": "NaN"},
            {"max_drawdown": "1.01"},
            {"commission_rub": "-1"},
            {"commission_rub": "Inf"},
            {"net_pnl_rub": "1E-17"},
            {"final_cash_rub": "-1"},
        ],
    ):
        outcome = _outcome("1").model_copy(update=change)
        invalid.append([first, _finish(queue, str(index), 1, outcome)])

    queued = queue.enqueue("stdio", "pending", [Trial.model_validate(CANDIDATE)])
    invalid.append(queued.job_ids)
    async with create_connected_server_and_client_session(server) as client:
        for ids in invalid:
            result = await client.call_tool("portfolio.pnl", {"job_ids": ids})
            assert result.isError
            assert result.structuredContent is None


@pytest.mark.asyncio
async def test_check_current_research_owner_and_permissions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Enforce both research scopes and the issuing authority, subject and client.
    """
    queue = Queue(tmp_path / "jobs.db", "one")
    server = FastMCP("cash")
    monkeypatch.setattr(server.settings, "auth", object())
    register_pnl(server, queue)

    token = AccessToken(
        token="unused",
        subject="analyst",
        client_id="tool",
        scopes=["read", "research"],
        claims={"iss": "https://issuer.example"},
    )

    monkeypatch.setattr(jobs, "get_access_token", lambda: token)
    owner = jobs.research_principal(remote=True)
    job_id = _finish(queue, "private", 0, _outcome("20"), owner=owner)
    async with create_connected_server_and_client_session(server) as client:
        query = {"job_ids": [job_id]}
        assert not (await client.call_tool("portfolio.pnl", query)).isError

        for change in (
            {"scopes": ["read"]},
            {"scopes": ["research"]},
            {"subject": "other"},
            {"client_id": "other"},
            {"claims": {"iss": "https://other.example"}},
        ):
            monkeypatch.setattr(
                jobs,
                "get_access_token",
                lambda change=change: token.model_copy(update=change),
            )
            result = await client.call_tool("portfolio.pnl", query)
            assert result.isError
            assert "300020" not in str(result)

        monkeypatch.setattr(jobs, "get_access_token", lambda: None)
        assert (await client.call_tool("portfolio.pnl", query)).isError


@pytest.mark.asyncio
async def test_weekly_metrics_distinguish_reset_cash_from_compounded_index(
    tmp_path: Path,
) -> None:
    """
    Check normalized returns of 1%, -2% and 4% against independent formulas.
    """
    queue = Queue(tmp_path / "jobs.db", "one")
    server = FastMCP("cash")
    register_pnl(server, queue)
    ids = []

    for i, net in enumerate(("3000", "-6000", "12000")):
        result = _outcome(net).model_copy(
            update={"commission_rub": "0.000000001", "max_drawdown": "0.03125"},
        )
        ids.append(_finish(queue, str(i), i, result))

    async with create_connected_server_and_client_session(server) as client:
        response = await client.call_tool("portfolio.pnl", {"job_ids": ids[::-1]})
        assert not response.isError, response.content
        data = response.structuredContent
        assert data is not None
        assert data["total_net_pnl_rub"] == "9000"
        assert data["total_commission_rub"] == "0.000000003"
        assert data["total_gross_pnl_rub"] == "9000.000000003"
        assert data["weeks"][1]["gross_pnl_rub"] == "-5999.999999999"
        assert data["max_intraweek_drawdown_fraction"] == "0.03125"
        assert data["max_week_end_drawdown_rub"] == "6000"

        metrics = data["metrics"]
        assert metrics["weeks_per_year"] == 52
        assert metrics["observations"] == 3
        assert metrics["risk_free_rate"] == 0
        assert metrics["annualized_sharpe_ratio"] == pytest.approx(52**0.5 / 3)
        assert metrics["annualized_sortino_ratio"] == pytest.approx((52 * 3) ** 0.5 / 2)
        cagr = (1.01 * 0.98 * 1.04) ** (52 / 3) - 1
        assert metrics["compounded_cagr"] == pytest.approx(cagr)
        assert metrics["compounded_max_drawdown_fraction"] == pytest.approx(0.02)
        assert metrics["compounded_calmar_ratio"] == pytest.approx(cagr / 0.02)


@pytest.mark.asyncio
async def test_old_cash_results_and_undefined_statistics(tmp_path: Path) -> None:
    """
    Preserve net cash when only some weeks report fees and ratios are undefined.
    """
    queue = Queue(tmp_path / "jobs.db", "one")
    server = FastMCP("cash")
    register_pnl(server, queue)
    prior = Outcome.model_validate(_outcome("0").model_dump(exclude={"commission_rub"}))
    first = _finish(queue, "old", 0, prior)
    second = _finish(queue, "new", 1, _outcome("0").model_copy(update={"commission_rub": "0"}))

    async with create_connected_server_and_client_session(server) as client:
        for ids in ([first], [first, second]):
            response = await client.call_tool("portfolio.pnl", {"job_ids": ids})
            assert not response.isError, response.content
            data = response.structuredContent
            assert data is not None
            assert data["total_commission_rub"] is None
            assert data["total_gross_pnl_rub"] is None
            assert data["weeks"][0]["commission_rub"] is None
            assert data["total_net_pnl_rub"] == "0"
            metrics = data["metrics"]
            assert metrics["annualized_sharpe_ratio"] is None
            assert metrics["annualized_sortino_ratio"] is None
            assert metrics["compounded_calmar_ratio"] is None
            assert metrics["compounded_cagr"] == (None if len(ids) == 1 else 0)


@pytest.mark.parametrize(("fee", "commission"), [("0.0005", "100.68"), ("0.0", "0")])
def test_native_commission_attribution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fee: str,
    commission: str,
) -> None:
    """
    Recover the same gross round-trip P&L with and without execution fees.
    """
    from nautilus_mcp.pnl import weekly_cash_results
    from test_registry import TRIAL
    from test_registry import _catalog
    from test_research_native import EXAMPLES

    monkeypatch.syspath_prepend(str(EXAMPLES))
    from examples.live.russian.weekly_backtest import run_fold

    root = tmp_path / "catalog"
    _catalog(root)
    trial = Trial.model_validate(TRIAL | {"fee": fee})
    report = run_fold(
        root,
        trial.instrument_id,
        trial.signal,
        trial.fast,
        trial.slow,
        trial.window(),
        Decimal(fee),
    )
    queue = Queue(tmp_path / "jobs.db", "one")
    job = _finish(queue, "native", 0, Outcome.model_validate(report), changes=trial.model_dump())
    results = weekly_cash_results(queue.batch("stdio", [job]))
    assert results.total_commission_rub is not None
    assert results.total_gross_pnl_rub is not None
    assert Decimal(results.total_commission_rub) == Decimal(commission)
    assert Decimal(results.total_gross_pnl_rub) == 400
    assert Decimal(results.total_net_pnl_rub) == 400 - Decimal(commission)
    assert results.metrics.annualized_sharpe_ratio is None
    assert results.metrics.compounded_calmar_ratio is None


@pytest.mark.asyncio
async def test_archive_analytics_match_original_revision(tmp_path: Path) -> None:
    """
    Recover identical reports while keeping all analysis within a single dataset.
    """
    from test_research_native import _server

    old = Queue(tmp_path / "old.db", "previous")
    ids = [_finish(old, str(i), i, _outcome(str(i))) for i in range(3)]
    alternative = _finish(old, "alternative", 0, _outcome("2"), changes={"fast": 7})
    active = Queue(tmp_path / "active.db", "new", job_archives={"previous": old.path})

    reports = [
        ("portfolio.pnl", {"job_ids": ids}),
        (
            "optimization.bayesian",
            {
                "job_ids": [ids[0], alternative],
                "candidates": [CANDIDATE | {"fast": 6}],
                "evaluation_start": "2026-11-30",
            },
        ),
        ("optimization.stability", {"job_ids": ids}),
        ("research.walk_forward", {"job_ids": ids, "training": 1}),
        ("research.monte_carlo", {"job_ids": ids, "seed": 3}),
        ("optimization.sensitivity", {"job_ids": [ids[0], alternative], "parameter": "fast"}),
    ]

    expected = []

    for queue in (old, active):
        server = _server(queue)
        register_pnl(server, queue)
        async with create_connected_server_and_client_session(server) as client:
            for index, (name, args) in enumerate(reports):
                result = await client.call_tool(name, args)
                if queue is old:
                    assert not result.isError, result.content
                    assert result.structuredContent is not None
                    expected.append(result.structuredContent)
                else:
                    assert result.isError
                    recovered = await client.call_tool(name, args | {"dataset": "previous"})
                    assert recovered.structuredContent == expected[index]

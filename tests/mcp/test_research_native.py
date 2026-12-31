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
Exercise paired research with authenticated job boundaries and the native weekly worker.
"""

import json
from argparse import Namespace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from mcp.server.auth.provider import AccessToken
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import jobs
from nautilus_mcp.jobs import Outcome
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import register_jobs
from nautilus_mcp.research import register_research


EXAMPLES = Path(__file__).resolve().parents[2] / "examples" / "live" / "russian"

CANDIDATE = {
    "instrument_id": "ABC-TQBR.MOEX",
    "monday": "2026-11-23",
    "fast": 8,
    "slow": 24,
    "signal": "trend",
    "fee": "0.001",
}

BASELINE = CANDIDATE | {"signal": "passive"}

EXPERIMENT = {
    "candidate": CANDIDATE,
    "baseline": BASELINE,
    "weeks": 2,
    "idempotency_key": "trend-vs-passive",
    "minimum_excess_rub": "0.000000001",
}

LOOKUP = {"hypothesis_key": EXPERIMENT["idempotency_key"]}


def _server(queue: Queue) -> FastMCP:
    server = FastMCP("weekly research")
    instruments = {"ABC-TQBR.MOEX"}
    register_jobs(server, queue, instruments, remote=False)
    register_research(server, queue, instruments)
    return server


def _claim(queue: Queue) -> tuple[jobs.Job, str]:
    claimed = queue.claim()
    assert claimed is not None
    return claimed


def _outcome(pnl: str) -> Outcome:
    return Outcome(
        net_pnl_rub=pnl,
        final_cash_rub=str(Decimal(300000) + Decimal(pnl)),
        max_drawdown="0",
        iterations=110,
        closed_positions=1,
        orders=2,
        denied_orders=0,
    )


def test_research_requires_complete_principal(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Refuse partial OAuth identities and isolate issuers, users and clients.
    """
    token = AccessToken(
        token="unused",
        subject="analyst",
        client_id="test",
        scopes=["read", "research"],
        claims={"iss": "https://issuer.example"},
    )

    monkeypatch.setattr(jobs, "get_access_token", lambda: token)
    owner = jobs.research_principal(remote=True)

    for change in (
        {"claims": None},
        {"claims": {}},
        {"scopes": ["read"]},
        {"scopes": ["research"]},
        {"client_id": ""},
        {"subject": None},
    ):
        monkeypatch.setattr(
            jobs,
            "get_access_token",
            lambda change=change: token.model_copy(update=change),
        )
        with pytest.raises(ValueError, match="Research permission required"):
            jobs.research_principal(remote=True)

    for change in (
        {"claims": {"iss": "https://another.example"}},
        {"subject": "another"},
        {"client_id": "another"},
    ):
        monkeypatch.setattr(
            jobs,
            "get_access_token",
            lambda change=change: token.model_copy(update=change),
        )
        assert jobs.research_principal(remote=True) != owner


@pytest.mark.asyncio
async def test_hypothesis_precommits_all_pairs(tmp_path: Path) -> None:
    """
    Recover exact paired results after restart without cherry-picking.
    """
    db = tmp_path / "jobs.db"
    queue = Queue(db, "v1")
    async with create_connected_server_and_client_session(_server(queue)) as client:
        for invalid in [
            {"weeks": 33},
            {"candidate": CANDIDATE | {"path": "arbitrary"}},
            {"candidate": BASELINE},
            {"candidate": BASELINE | {"slow": 32}},
            {"baseline": BASELINE | {"instrument_id": "XYZ-TQBR.MOEX"}},
            {"baseline": BASELINE | {"fee": "0.0"}},
            {"baseline": BASELINE | {"monday": "2026-11-30"}},
            {"minimum_excess_rub": "0.0000000001"},
            {"minimum_excess_rub": "NaN"},
        ]:
            assert (await client.call_tool("research.hypothesis", EXPERIMENT | invalid)).isError

        assert queue.claim() is None
        response = await client.call_tool("research.hypothesis", EXPERIMENT)
        assert response.structuredContent is not None
        ids = response.structuredContent["job_ids"]
        assert len(ids) == 4
        assert (await client.call_tool("research.evaluate", LOOKUP)).isError
        assert (
            await client.call_tool("research.hypothesis", EXPERIMENT)
        ).structuredContent == response.structuredContent
        changed = EXPERIMENT | {"minimum_excess_rub": "0"}
        assert (await client.call_tool("research.hypothesis", changed)).isError

        batch = await client.call_tool("backtest.batch_result", {"job_ids": ids[::-1]})
        assert batch.structuredContent is not None
        rows = batch.structuredContent["result"]
        assert [row["job_id"] for row in rows] == ids[::-1]
        assert all(row["status"] == "queued" for row in rows)

        for invalid_ids in [[], [ids[0], ids[0]], [ids[1], "0" * 32], ids * 17]:
            assert (
                await client.call_tool("backtest.batch_result", {"job_ids": invalid_ids})
            ).isError

    with pytest.raises(ValueError, match="Unknown hypothesis"):
        Queue(db, "v2").hypothesis("stdio", LOOKUP["hypothesis_key"])
    with pytest.raises(ValueError, match="Unknown hypothesis"):
        queue.hypothesis("other", LOOKUP["hypothesis_key"])
    with pytest.raises(ValueError, match="Unknown job"):
        queue.batch("other", ids)

    for job_id, pnl in zip(ids, ("2.000000001", "-1", "1", "0"), strict=True):
        job, lease = _claim(queue)
        assert job.job_id == job_id
        assert queue.finish(job_id, lease, _outcome(pnl))

    async with create_connected_server_and_client_session(_server(Queue(db, "v1"))) as client:
        report = (await client.call_tool("research.evaluate", LOOKUP)).structuredContent
        assert report is not None
        assert report["dataset"] == "v1"
        assert report["exceeded_threshold"] is False
        assert report["total_excess_rub"] == report["minimum_excess_rub"] == "0.000000001"
        assert report["outperforming_weeks"] == 1
        assert [row["excess_rub"] for row in report["weeks"]] == ["1.000000001", "-1"]
        assert [row["candidate_job_id"] for row in report["weeks"]] == ids[:2]
        assert [row["baseline_job_id"] for row in report["weeks"]] == ids[2:]

    upgraded = Queue(tmp_path / "active.db", "v2", job_archives={"v1": db})
    async with create_connected_server_and_client_session(_server(upgraded)) as client:
        assert (await client.call_tool("research.evaluate", LOOKUP)).isError
        recovered = await client.call_tool("research.evaluate", LOOKUP | {"dataset": "v1"})
        assert recovered.structuredContent == report


@pytest.mark.asyncio
async def test_hypothesis_rejects_partial_results_and_unpaired_grids(tmp_path: Path) -> None:
    """
    Prevent evaluation of an ordinary grid, incomplete pairs or abandoned work.
    """
    queue = Queue(tmp_path / "jobs.db", "v1")
    async with create_connected_server_and_client_session(_server(queue)) as client:
        response = await client.call_tool("research.hypothesis", EXPERIMENT)
        assert response.structuredContent is not None
        ids = response.structuredContent["job_ids"]
        for job_id in ids[:-1]:
            job, lease = _claim(queue)
            assert job.job_id == job_id
            assert queue.finish(job_id, lease, _outcome("1"))

        job, lease = _claim(queue)
        queue.command("stdio", "cancel", "stop", job.job_id)
        assert not queue.finish(job.job_id, lease, _outcome("0"))
        assert (await client.call_tool("research.evaluate", LOOKUP)).isError
        batch = await client.call_tool("backtest.batch_result", {"job_ids": ids})
        assert batch.structuredContent is not None
        assert batch.structuredContent["result"][-1]["status"] == "cancelled"
        grid = {"candidates": [CANDIDATE, BASELINE], "weeks": 2, "idempotency_key": "grid"}
        assert not (await client.call_tool("optimization.grid", grid)).isError
        assert (await client.call_tool("research.evaluate", {"hypothesis_key": "grid"})).isError


@pytest.mark.asyncio
async def test_hypothesis_rejects_failed_and_denied_jobs(tmp_path: Path) -> None:
    """
    Refuse to infer an effect from worker failures or denied execution.
    """
    queue = Queue(tmp_path / "jobs.db", "v1")
    async with create_connected_server_and_client_session(_server(queue)) as client:
        for index, result in enumerate(
            [None, _outcome("2").model_copy(update={"denied_orders": 1})],
        ):
            key = f"experiment-{index}"
            response = await client.call_tool(
                "research.hypothesis",
                EXPERIMENT | {"weeks": 1, "idempotency_key": key},
            )
            assert not response.isError

            for outcome in [result, _outcome("0")]:
                job, lease = _claim(queue)
                assert queue.finish(job.job_id, lease, outcome)
            assert (await client.call_tool("research.evaluate", {"hypothesis_key": key})).isError


@pytest.mark.asyncio
async def test_hypothesis_runs_native_weekly_worker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Run both strategies through the worker, Parquet and BacktestNode.
    """
    from nautilus_trader.model import Bar
    from nautilus_trader.model import Price
    from nautilus_trader.model import Quantity
    from nautilus_trader.persistence import ParquetDataCatalog

    monkeypatch.syspath_prepend(str(EXAMPLES))
    from examples.live.russian.weekly_backtest import check_reference
    from examples.live.russian.weekly_backtest import instant
    from examples.live.russian.weekly_backtest import ns
    from examples.live.russian.weekly_catalog import bar_type
    from examples.live.russian.weekly_catalog import listing
    from examples.live.russian.weekly_worker import run_one

    instrument, _ = listing(
        "ABC",
        [
            {
                "uid": "share-abc",
                "positionUid": "position-abc",
                "exchange": "moex",
                "realExchange": "REAL_EXCHANGE_MOEX",
                "shareType": "SHARE_TYPE_COMMON",
                "ticker": "ABC",
                "classCode": "TQBR",
                "currency": "rub",
                "minPriceIncrement": {"units": "0", "nano": 10000000},
                "lot": 10,
            },
        ],
    )
    assert str(instrument.id) == CANDIDATE["instrument_id"]
    root = tmp_path / "catalog"
    root.mkdir()
    catalog = ParquetDataCatalog(str(root))
    catalog.write_instruments([instrument])
    price = Price.from_str("100.00")
    size = Quantity.from_str("100000")
    start = instant(CANDIDATE["monday"])
    bars = []

    for day in range(-7, 5):
        for hour in range(10, 19):
            ts = ns(start + timedelta(days=day, hours=hour))
            bars.append(
                Bar(bar_type(instrument.id), price, price, price, price, size, ts, ts + 10**9),
            )
    catalog.write_bars(bars)
    comparison = tmp_path / "second"
    comparison.mkdir()
    reference = ParquetDataCatalog(str(comparison))
    reference.write_instruments([instrument])
    reference.write_bars(bars[1:])
    windows = (("2026-11-23", "2026-11-27"),)
    check_reference(root, root, str(instrument.id), windows)
    with pytest.raises(ValueError, match="candidate_only=1"):
        check_reference(root, comparison, str(instrument.id), windows)

    queue = Queue(tmp_path / "jobs.db", "native-v1")
    async with create_connected_server_and_client_session(_server(queue)) as client:
        response = await client.call_tool("research.hypothesis", EXPERIMENT | {"weeks": 1})
        assert not response.isError
        assert run_one(queue, root)
        assert run_one(queue, root)
        assert not run_one(queue, root)
        result = await client.call_tool("research.evaluate", LOOKUP)
        assert not result.isError
        report = result.structuredContent
        assert report is not None
        (week,) = report["weeks"]
        assert week["candidate_closed_positions"] == 0
        assert week["baseline_closed_positions"] == 1
        assert Decimal(week["candidate_pnl_rub"]) == 0
        assert Decimal(week["baseline_pnl_rub"]) < 0
        assert Decimal(report["total_excess_rub"]) == -Decimal(week["baseline_pnl_rub"])
        assert report["exceeded_threshold"] is True

    # A worker must reject the missing warmup bar even without a preflight call.
    trial = jobs.Trial.model_validate(CANDIDATE)
    strict = Queue(tmp_path / "jobs.db", "paired", reference_catalog=comparison)
    job = strict.command("owner", "create", "create", trial)
    strict.command("owner", "start", "run", job.job_id)
    assert run_one(strict, root)
    assert strict.get("owner", job.job_id).status == "failed"
    assert strict.get("owner", job.job_id).input_sha256 is None

    reference.write_bars(bars[:1])
    strict = Queue(tmp_path / "jobs.db", "paired-v2", reference_catalog=comparison)
    accepted = strict.command("owner", "complete", "create", trial)
    strict.command("owner", "run-complete", "run", accepted.job_id)
    assert run_one(strict, root)
    saved = strict.get("owner", accepted.job_id)
    assert saved.status == "completed"
    assert saved.input_sha256

    # A new reference file outside the requested fold also changes its identity.
    later = ns(start + timedelta(days=14))
    reference.write_bars(
        [Bar(bar_type(instrument.id), price, price, price, price, size, later, later)],
    )
    changed = strict.command("owner", "again", "repeat", saved.job_id)
    assert run_one(strict, root)
    assert strict.get("owner", changed.job_id).status == "failed"
    assert strict.get("owner", saved.job_id) == saved


@pytest.mark.asyncio
async def test_hypothesis_rejects_reordered_equivalent_rules(tmp_path: Path) -> None:
    """
    Compare groups independently of order and singleton mode.
    """
    queue = Queue(tmp_path / "jobs.sqlite", "v1")
    entry = ["fast_above_slow", {"rsi_above": 35}]

    signal = {
        "entry": {"mode": "all", "conditions": entry},
        "exit": {"mode": "any", "conditions": ["close_below_fast"]},
    }

    equivalent = {
        "entry": {"mode": "all", "conditions": entry[::-1]},
        "exit": {"mode": "all", "conditions": ["close_below_fast"]},
    }

    experiment = EXPERIMENT | {"candidate": CANDIDATE | {"signal": signal}}
    duplicate = experiment | {"baseline": BASELINE | {"signal": equivalent}}
    async with create_connected_server_and_client_session(_server(queue)) as client:
        assert (await client.call_tool("research.hypothesis", duplicate)).isError
        assert not (await client.call_tool("research.hypothesis", experiment)).isError


@pytest.mark.asyncio
async def test_partial_capture_keeps_diagnostics_and_rejects_research(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Prevent silent universe selection when a single historical listing fails.
    """
    from examples.live.russian import weekly_catalog

    async def capture(ticker: str, *args: object) -> dict[str, object]:
        if ticker == "BBB":
            raise ValueError("invalid tick")
        return {"count": 1, "ticker": ticker, "instrument_id": f"{ticker}-TQBR.MOEX"}

    monkeypatch.setattr(weekly_catalog, "capture", capture)
    reference = tmp_path / "shares.json"
    reference.write_text("[]", encoding="utf-8")

    args = Namespace(
        start="2026-01-01",
        end="2026-07-06",
        tickers=["AAA", "BBB"],
        reference=reference,
        output=tmp_path / "first",
        sandbox_token_file=None,
        confirm_missing_hours=False,
        history_cache=None,
    )

    with pytest.raises(RuntimeError, match="Incomplete weekly capture for BBB"):
        await weekly_catalog.build(args)
    manifest = json.loads((args.output / "universe.json").read_bytes())
    assert manifest["requested_tickers"] == args.tickers
    assert manifest["failures"] == {"BBB": "invalid tick"}
    with pytest.raises(ValueError, match="Incomplete weekly capture"):
        weekly_catalog.read_universe(args.output)

    args.output = tmp_path / "second"
    args.tickers = ["AAA", "CCC"]
    await weekly_catalog.build(args)
    records = weekly_catalog.read_universe(args.output)
    assert [row["ticker"] for row in records] == args.tickers
    path = args.output / "universe.json"
    complete = json.loads(path.read_bytes())
    for invalid in (records[:1], records[::-1], [records[0], records[0]]):
        path.write_text(json.dumps({**complete, "instruments": invalid}), encoding="utf-8")
        with pytest.raises(ValueError, match="requested universe"):
            weekly_catalog.read_universe(args.output)

    del complete["requested_tickers"]
    path.write_text(json.dumps(complete), encoding="utf-8")
    assert weekly_catalog.read_universe(args.output) == records


def test_reference_policy_cannot_be_removed_or_repointed(tmp_path: Path) -> None:
    """
    Keep independent workers from changing a dataset's verification policy.
    """
    path = tmp_path / "queue.sqlite"
    directory = tmp_path / "reference"
    directory.mkdir()
    Queue(path, "strict", reference_catalog=directory)
    Queue(path, "strict", reference_catalog=directory)
    with pytest.raises(ValueError, match="policy differs"):
        Queue(path, "strict")
    with pytest.raises(ValueError, match="policy differs"):
        Queue(path, "strict", reference_catalog=tmp_path)
    Queue(path, "unpaired")
    with pytest.raises(ValueError, match="policy differs"):
        Queue(path, "unpaired", reference_catalog=directory)


@pytest.mark.asyncio
async def test_confirm_hours_retains_sources_and_existing_disagreements(tmp_path: Path) -> None:
    """
    Query minutes only for missing hours and keep both independent archives.
    """
    from examples.live.russian.weekly_catalog import _confirm_hours
    from nautilus_trader.adapters.russian import MoexCandleHistory
    from nautilus_trader.adapters.russian import RussianBarMapping
    from nautilus_trader.adapters.russian import TBankCandleHistory
    from nautilus_trader.model import Bar
    from nautilus_trader.model import BarType
    from nautilus_trader.model import Price
    from nautilus_trader.model import Quantity

    kind = BarType.from_str("ABC-TQBR.MOEX-1-HOUR-LAST-EXTERNAL")
    minute = BarType.from_str("ABC-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL")
    instrument = Mock(id=kind.instrument_id, price_precision=2, size_precision=0, lot_size=10)
    broker = Mock(spec=TBankCandleHistory)
    broker.start = datetime(2026, 1, 17, 6, tzinfo=UTC)
    broker.end = broker.start + timedelta(hours=2)
    broker.instrument_id = "abc"
    broker.mapping = RussianBarMapping(kind, 2, 0, "10")
    at = int(broker.start.timestamp() + 3600) * 10**9
    price = Price.from_str("101.10")

    def bar(interval: BarType, close: int, size: int) -> Bar:
        return Bar(
            interval,
            price,
            price,
            price,
            price,
            Quantity.from_int(size),
            close,
            close + 10**9,
        )

    missing = bar(kind, at, 20)
    existing = bar(kind, at + 3600 * 10**9, 40)
    iss = Mock(spec=MoexCandleHistory)
    iss.replay.return_value = [missing, bar(kind, existing.ts_event, 30)]
    iss.to_archive.return_value = ("a" * 64, b"hourly")
    evidence = Mock(spec=TBankCandleHistory)
    evidence.to_archive.return_value = ("b" * 64, b"minute")
    evidence.replay.return_value = [bar(minute, at, 20)]
    client = Mock(history=AsyncMock(return_value=evidence))
    inputs = (client, instrument, broker, iss, [existing], tmp_path, None)
    bars, metadata = await _confirm_hours(*inputs)
    assert bars == [missing, existing]
    assert metadata["volume_mismatches"] == [existing.ts_event]
    assert metadata["minute_sha256_by_close_ns"] == {str(at): "b" * 64}
    assert (tmp_path / ("b" * 64 + ".tbhist")).read_bytes() == b"minute"
    assert (tmp_path / ("a" * 64 + ".isshist")).read_bytes() == b"hourly"
    client.history.assert_awaited_once()
    assert client.history.await_args.args[2:] == (broker.start, broker.end - timedelta(hours=1))
    evidence.replay.return_value = [bar(minute, at, 10)]
    with pytest.raises(ValueError, match="OHLCV"):
        await _confirm_hours(*inputs)


@pytest.mark.asyncio
async def test_hypothesis_pages_and_archive(tmp_path: Path) -> None:
    """
    Recover prior decisions in key order for a single owner and revision.
    """
    db = tmp_path / "jobs.db"
    queue = Queue(db, "v1")
    method = "research.hypotheses"
    async with create_connected_server_and_client_session(_server(queue)) as client:
        for key in ["tie", "capital", "best", "failed"]:
            args = EXPERIMENT | {"weeks": 1, "idempotency_key": key, "minimum_excess_rub": "1"}
            assert not (await client.call_tool("research.hypothesis", args)).isError

        page = await client.call_tool(method, {"limit": 1})
        assert page.structuredContent is not None
        (first,) = page.structuredContent["result"]
        assert first["hypothesis_key"] == "best"
        assert first["status"] == "pending"
        assert first["total_excess_rub"] is None

        for invalid in [0, 17, True]:
            assert (await client.call_tool(method, {"limit": invalid})).isError

    for index, net in enumerate(["1", "0", "2", "0", "2", "0", "0", "0"]):
        job, lease = _claim(queue)
        value = _outcome(net)
        if index == 2:
            value.final_cash_rub = "500002"
        assert queue.finish(job.job_id, lease, None if index == 6 else value)

    assert queue.hypotheses("other", None, 1) == []
    assert Queue(db, "v2").hypotheses("stdio", None, 1) == []
    active = Queue(tmp_path / "new.db", "new", job_archives={"v1": db})
    async with create_connected_server_and_client_session(_server(active)) as client:
        empty = await client.call_tool(method, {})
        assert empty.structuredContent == {"result": []}
        archived = await client.call_tool(method, {"dataset": "v1"})
        assert archived.structuredContent is not None
        records = archived.structuredContent["result"]
        assert [(row["hypothesis_key"], row["status"]) for row in records] == [
            ("best", "exceeded"),
            ("capital", "invalid"),
            ("failed", "invalid"),
            ("tie", "not_exceeded"),
        ]
        assert [row["total_excess_rub"] for row in records] == ["2", None, None, "1"]
        assert records[0]["job_ids"] == first["job_ids"]
        rest = await client.call_tool(method, {"dataset": "v1", "after": "best"})
        assert rest.structuredContent == {"result": records[1:]}
        invalid_report = await client.call_tool(
            "research.evaluate",
            {"hypothesis_key": "capital", "dataset": "v1"},
        )
        assert invalid_report.isError

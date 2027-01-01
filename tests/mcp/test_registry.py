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
Move a completed WeeklyCash trial through MCP into an offline native paper node.
"""

import asyncio
import time
from datetime import datetime
from datetime import timedelta
from pathlib import Path

import pytest
from mcp import ClientSession
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import register_jobs
from nautilus_mcp.paper import PaperDeployment
from nautilus_mcp.paper import register_paper
from test_paper import _sample
from test_paper import _wait
from test_research_native import EXAMPLES

from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import Bar
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import TraderId
from nautilus_trader.persistence import ParquetDataCatalog


INSTRUMENT = "ABC-TQBR.MOEX"
DATASET = "native-v1"

TRIAL = {
    "instrument_id": INSTRUMENT,
    "signal": "trend",
    "fast": 7,
    "slow": 23,
    "monday": "2024-11-18",
    "fee": "0.0005",
}


def _catalog(path: Path) -> None:
    from examples.live.russian.weekly_backtest import instant
    from examples.live.russian.weekly_backtest import ns
    from examples.live.russian.weekly_catalog import bar_type
    from examples.live.russian.weekly_catalog import listing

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
    path.mkdir()
    catalog = ParquetDataCatalog(str(path))
    catalog.write_instruments([instrument])
    series = bar_type(instrument.id)
    size = Quantity.from_str("100000")
    start = instant(TRIAL["monday"])
    bars = []

    for day in range(-7, 5):
        if (start + timedelta(days=day)).weekday() >= 5:
            continue

        for hour in range(10, 19):
            ts = ns(start + timedelta(days=day, hours=hour))
            price = Price.from_str(f"100.{len(bars):02d}")
            bars.append(Bar(series, price, price, price, price, size, ts, ts + 10**9))
    catalog.write_bars(bars)


async def _call(client: ClientSession, name: str, args: dict) -> dict:
    response = await client.call_tool(name, args)
    assert not response.isError, response.content
    assert response.structuredContent is not None
    return response.structuredContent


async def _backtest(client: ClientSession, queue: Queue, catalog: Path, trial: dict) -> str:
    from examples.live.russian.weekly_worker import run_one

    created = await _call(client, "backtest.create", {"trial": trial, "idempotency_key": "create"})
    job_id = created["job_id"]
    await _call(client, "backtest.run", {"job_id": job_id, "idempotency_key": "enqueue"})
    assert run_one(queue, catalog)
    job = await _call(client, "backtest.result", {"job_id": job_id})
    assert job["status"] == "completed"
    assert job["trial"] == trial
    assert job["result"]["closed_positions"] == 1
    assert job["result"]["denied_orders"] == 0
    return job_id


def _worker(path: Path, job_id: str, trial: dict) -> None:
    from nautilus_mcp.paper import run_configured_paper_node
    from nautilus_mcp.registry import Configuration

    from examples.live.russian.weekly_backtest import ns
    from examples.live.russian.weekly_catalog import bar_type
    from examples.live.russian.weekly_strategy import MOSCOW
    from examples.live.russian.weekly_strategy import WeeklyCash
    from examples.live.russian.weekly_strategy import WeeklyCashConfig

    built: list[WeeklyCash] = []

    def make_strategy(config: Configuration) -> WeeklyCash:
        assert config.job_id == job_id
        assert config.dataset == DATASET
        assert config.trial.model_dump(mode="json") == trial
        # Keep the node before the first trading session, without a market data client.
        today = datetime.now(tz=MOSCOW).replace(hour=0, minute=0, second=0, microsecond=0)
        monday = today + timedelta(days=7 - today.weekday())
        settings = WeeklyCashConfig.from_candidate(
            config.candidate(),
            bar_type(InstrumentId.from_str(INSTRUMENT)),
            first_trade=ns(monday),
            final_exit=ns(monday + timedelta(days=4, hours=16)),
            live=True,
        )
        strategy = WeeklyCash(settings)
        strategy.stop_node = node.handle().stop
        built.append(strategy)
        return strategy

    node = (
        LiveNode.builder("PAPER", TraderId("PAPER-001"), Environment.SANDBOX)
        .with_reconciliation(False)
        .with_delay_post_stop_secs(0)
        .build()
    )
    try:
        end = time.time_ns() + 20_000_000_000
        result = run_configured_paper_node(
            node,
            PaperDeployment(path, "WeeklyCash", INSTRUMENT, end, end),
            dataset=DATASET,
            factory=make_strategy,
        )
        (instance,) = built
        assert result is instance
        assert instance.activated
        assert instance.failure is None
        settings = instance.weekly_config
        assert str(settings.instrument_id) == INSTRUMENT
        assert settings.signal == trial["signal"]
        assert settings.fast == trial["fast"]
        assert settings.slow == trial["slow"]
    finally:
        node.dispose()


@pytest.mark.parametrize(
    "signal",
    [
        "trend",
        {
            "entry": {"mode": "all", "conditions": ["fast_above_slow", "close_above_channel"]},
            "exit": {"mode": "any", "conditions": ["fast_below_slow", {"rsi_below": 20}]},
        },
    ],
)
@pytest.mark.asyncio
async def test_registered_weekly_cash_runs_on_live_node(
    signal: str | dict,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Run BacktestNode and start exactly one matching paper strategy after configuration.
    """
    trial = TRIAL | {"signal": signal}
    monkeypatch.syspath_prepend(str(EXAMPLES))
    catalog = tmp_path / "catalog"
    _catalog(catalog)
    path = tmp_path / "paper.sqlite"
    queue = Queue(tmp_path / "jobs.sqlite", DATASET)
    server = FastMCP("weekly")
    register_jobs(server, queue, {INSTRUMENT}, remote=False)
    register_paper(server, path, queue=queue, instruments={INSTRUMENT})
    async with create_connected_server_and_client_session(server) as client:
        job_id = await _backtest(client, queue, catalog, trial)
        worker = asyncio.create_task(asyncio.to_thread(_worker, path, job_id, trial))
        ready = await _wait(client, "phase", "ready")
        target = {"deployment_id": ready["deployment_id"]}
        try:
            assert ready["dataset"] == DATASET
            assert ready["configuration_id"] is None
            start = target | {"idempotency_key": "premature"}
            assert (await client.call_tool("strategy.start", start)).isError
            register = target | {"signal": signal, "idempotency_key": "register"}
            registered = await _call(client, "strategy.register", register)
            assert await _call(client, "strategy.register", register) == registered
            assert registered["instrument_id"] == INSTRUMENT
            assert registered["signal"] == trial["signal"]
            conflict = register | {"signal": "passive"}
            assert (await client.call_tool("strategy.register", conflict)).isError
            other = await _call(
                client,
                "strategy.register",
                conflict | {"idempotency_key": "other"},
            )
            configure = target | {
                "registration_id": registered["registration_id"],
                "job_id": job_id,
                "idempotency_key": "configure",
            }
            wrong = configure | {"job_id": "0" * 32, "idempotency_key": "unknown"}
            assert (await client.call_tool("strategy.configure", wrong)).isError
            mismatch = configure | {
                "registration_id": other["registration_id"],
                "idempotency_key": "signal-mismatch",
            }
            assert (await client.call_tool("strategy.configure", mismatch)).isError
            configured = await _call(client, "strategy.configure", configure)
            assert await _call(client, "strategy.configure", configure) == configured
            assert configured["trial"] == trial
            assert configured["job_id"] == job_id
            assert configured["registration_id"] == registered["registration_id"]
            configuration_id = configured["configuration_id"]
            launch = target | {"configuration_id": configuration_id, "idempotency_key": "launch"}
            unknown = launch | {"configuration_id": "0" * 32, "idempotency_key": "unknown-config"}
            assert (await client.call_tool("strategy.start", unknown)).isError
            receipt = await _call(client, "strategy.start", launch)
            assert await _call(client, "strategy.start", launch) == receipt
            running = await _wait(client, "phase", "running")
            assert running["configuration_id"] == configuration_id
            assert running["strategy"] == "WeeklyCash"
            sample = await _sample(client, None)
            assert sample["state"] == "RUNNING"
            assert sample["orders_open"] == sample["positions_open"] == 0
        finally:
            await _call(client, "node.stop", target | {"idempotency_key": "stop"})
            await worker

        await _wait(client, "phase", "stopped")


@pytest.mark.parametrize(
    "conditions",
    [
        [],
        ["fast_above_slow"] * 2,
        ["execute()"],
        [{"rsi_above": True}],
        [{"rsi_below": 101}],
        [{"rsi_below": 20, "order": "buy"}],
        [{"rsi_above": i} for i in range(9)],
    ],
)
@pytest.mark.asyncio
async def test_invalid_signal_rejected_before_enqueue(tmp_path: Path, conditions: list) -> None:
    """
    Reject invalid expressions at the MCP boundary.
    """
    server = FastMCP("weekly")
    queue = Queue(tmp_path / "jobs.sqlite", DATASET)
    register_jobs(server, queue, {INSTRUMENT}, remote=False)

    signal = {
        "entry": {"mode": "all", "conditions": conditions},
        "exit": {"mode": "any", "conditions": ["close_below_fast"]},
    }

    args = {"trial": TRIAL | {"signal": signal}, "idempotency_key": "create"}
    async with create_connected_server_and_client_session(server) as client:
        assert (await client.call_tool("backtest.create", args)).isError
        assert not (await client.call_tool("backtest.create", args | {"trial": TRIAL})).isError

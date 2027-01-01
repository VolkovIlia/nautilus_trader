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
Exercise the paper control surface with native node lifecycles and independent clients.
"""

import asyncio
import json
import sqlite3
import time
import traceback
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
from decimal import Decimal
from multiprocessing import get_context
from pathlib import Path
from unittest.mock import Mock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.paper import PaperDeployment
from nautilus_mcp.paper import register_paper
from nautilus_mcp.paper import run_paper_node
from nautilus_mcp.paper_actor import ClosePosition
from nautilus_mcp.paper_actor import PaperActor

from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.common import Environment
from nautilus_trader.config import BacktestEngineConfig
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.live import LiveNode
from nautilus_trader.model import AccountId
from nautilus_trader.model import AccountType
from nautilus_trader.model import Bond
from nautilus_trader.model import ClientId
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import Currency
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import OrderAccepted
from nautilus_trader.model import OrderSide
from nautilus_trader.model import OrderStatus
from nautilus_trader.model import PositionId
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import StrategyId
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import TraderId
from nautilus_trader.model import TradingState
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


def _worker(path: Path) -> bool:
    node = (
        LiveNode.builder("PAPER", TraderId("PAPER-001"), Environment.SANDBOX)
        .with_reconciliation(False)
        .with_delay_post_stop_secs(0)
        .build()
    )
    try:
        strategy = Strategy(StrategyConfig())
        node.add_strategy(strategy)
        end = time.time_ns() + 15_000_000_000
        return run_paper_node(
            node,
            PaperDeployment(path, "Strategy", "TEST.MOEX", end, end),
            strategy,
        )
    finally:
        node.dispose()


def _expect_worker_failure(path: Path, error_type: type[Exception], message: str) -> None:
    # Consume the traceback on the node thread. Native nodes are thread-affine.
    with pytest.raises(error_type, match=message) as raised:
        _worker(path)

    # A failed final observation can chain the original supervision failure.
    # Release both sets of native references before this thread returns.
    error: BaseException | None = raised.value
    while error is not None:
        if error.__traceback__ is not None:
            traceback.clear_frames(error.__traceback__)
        error = error.__context__


async def _wait(client, key: str, expected: str) -> dict:
    async with asyncio.timeout(10):
        while True:
            result = await client.call_tool("node.status", {})
            if not result.isError and result.structuredContent[key] == expected:
                return result.structuredContent
            await asyncio.sleep(0.1)


@pytest.mark.asyncio
async def test_paper_native_handle(tmp_path: Path) -> None:
    """
    Check state propagation, single start, retry fencing and native risk halt over MCP.
    """
    path = tmp_path / "paper.sqlite"
    server = FastMCP("paper")
    other = FastMCP("second")
    register_paper(server, path)
    register_paper(other, path)
    async with (
        create_connected_server_and_client_session(server) as first,
        create_connected_server_and_client_session(other) as second,
    ):
        assert (await first.call_tool("node.status", {})).isError
        assert not path.exists()
        worker = asyncio.create_task(asyncio.to_thread(_worker, path))
        ready = await _wait(first, "phase", "ready")
        args = {"deployment_id": ready["deployment_id"], "idempotency_key": "one"}
        assert (await first.call_tool("strategy.start", args | {"deployment_id": "0" * 32})).isError
        start, retry = await asyncio.gather(
            first.call_tool("strategy.start", args),
            second.call_tool("strategy.start", args),
        )
        assert not start.isError
        assert not retry.isError
        assert start.structuredContent == retry.structuredContent
        assert (await first.call_tool("node.stop", args)).isError
        await _wait(second, "phase", "running")
        halt = args | {"idempotency_key": "halt"}
        assert not (await second.call_tool("risk.halt", halt)).isError
        halted = await _wait(first, "trading_state", "HALTED")
        assert not halted["stale"]
        assert (await second.call_tool("strategy.start", args | {"idempotency_key": "two"})).isError
        stop = args | {"idempotency_key": "stop"}
        assert not (await first.call_tool("node.stop", stop)).isError
        assert await worker
        await _wait(second, "phase", "stopped")
        assert not (await second.call_tool("node.stop", stop)).isError
        assert (await first.call_tool("strategy.start", args | {"idempotency_key": "new"})).isError


@pytest.mark.asyncio
async def test_paper_halt_before_start(tmp_path: Path) -> None:
    """
    A pre-start halt closes the gate without starting a strategy.
    """
    path = tmp_path / "paper.sqlite"
    server = FastMCP("paper")
    register_paper(server, path)
    async with create_connected_server_and_client_session(server) as client:
        worker = asyncio.create_task(asyncio.to_thread(_worker, path))
        ready = await _wait(client, "phase", "ready")
        args = {"deployment_id": ready["deployment_id"], "idempotency_key": "prevent"}
        assert not (await client.call_tool("risk.halt", args)).isError
        assert not await worker
        assert (
            await client.call_tool("strategy.start", args | {"idempotency_key": "other"})
        ).isError


@pytest.mark.asyncio
async def test_paper_lost_control_stops_running_node(tmp_path: Path) -> None:
    """
    Simulate a lost deployment record while a native event loop is active.
    """
    path = tmp_path / "paper.sqlite"
    server = FastMCP("paper")
    register_paper(server, path)
    async with create_connected_server_and_client_session(server) as client:
        worker = asyncio.create_task(
            asyncio.to_thread(_expect_worker_failure, path, RuntimeError, "Paper control lost"),
        )
        ready = await _wait(client, "phase", "ready")
        args = {"deployment_id": ready["deployment_id"], "idempotency_key": "run"}
        assert not (await client.call_tool("strategy.start", args)).isError
        await _wait(client, "phase", "running")
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("DELETE FROM deployment")
        await asyncio.wait_for(worker, timeout=5)
        assert (await client.call_tool("strategy.start", args)).isError
        assert (await client.call_tool("node.status", {})).isError


@pytest.mark.asyncio
async def test_paper_rejects_stale_or_reused_deployment(tmp_path: Path) -> None:
    """
    An old authorization cannot start a second worker or reuse the original file.
    """
    path = tmp_path / "paper.sqlite"
    server = FastMCP("paper")
    register_paper(server, path)
    async with create_connected_server_and_client_session(server) as client:
        worker = asyncio.create_task(asyncio.to_thread(_worker, path))
        ready = await _wait(client, "phase", "ready")
        args = {"deployment_id": ready["deployment_id"], "idempotency_key": "stop"}
        assert not (await client.call_tool("node.stop", args)).isError
        assert not await worker
        await asyncio.to_thread(_expect_worker_failure, path, FileExistsError, "File exists")
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("UPDATE deployment SET phase='ready',requested='wait',observed=0")
        stale = await _wait(client, "phase", "ready")
        assert stale["stale"]
        assert (await client.call_tool("strategy.start", args | {"idempotency_key": "run"})).isError


async def _sample(client, processed: str | None) -> dict:
    async with asyncio.timeout(6):
        while True:
            result = await client.call_tool("reports.strategy", {})
            if not result.isError:
                report = result.structuredContent
                if report["sample"]["processed_ns"] == processed:
                    assert not report["stale"]
                    assert report["pending_ns"] is None
                    return report["sample"]
            await asyncio.sleep(0.1)


@pytest.mark.asyncio
async def test_strategy_control(tmp_path: Path) -> None:
    """
    Run commands on the strategy thread and leave the node halted after strategy stop.
    """
    path = tmp_path / "paper.sqlite"
    server = FastMCP("paper")
    register_paper(server, path)
    async with create_connected_server_and_client_session(server) as client:
        worker = asyncio.create_task(asyncio.to_thread(_worker, path))
        ready = await _wait(client, "phase", "ready")
        args = {"deployment_id": ready["deployment_id"], "idempotency_key": "run"}
        try:
            assert (await client.call_tool("strategy.stop", args)).isError
            assert not (await client.call_tool("strategy.start", args)).isError
            initial = await _sample(client, None)
            assert initial["state"] == "RUNNING"
            assert initial["positions_open"] == initial["orders_open"] == 0
            assert initial["position"] is None
            assert initial["entry"] is None
            buy = {"version": "0" * 32, "units": 10, "limit_price": "100"}
            assert (
                await client.call_tool(
                    "orders.limit",
                    args | {"idempotency_key": "buy", "order": buy},
                )
            ).isError
            close = args | {"idempotency_key": "exit", "position_version": "1" * 32}
            assert (await client.call_tool("positions.close", close)).isError
            observed = initial

            for paused, state in [(True, "STOPPED"), (False, "RUNNING")]:
                params = args | {"idempotency_key": str(paused), "paused": paused}
                if not paused:
                    assert (
                        await client.call_tool("strategy.pause", params | {"pause_id": "0" * 32})
                    ).isError
                    params["pause_id"] = observed["pause_id"]
                response = await client.call_tool("strategy.pause", params)
                assert response.structuredContent is not None, response
                observed = await _sample(client, response.structuredContent["accepted_ns"])
                assert observed["state"] == state
                assert bool(observed["pause_id"]) is paused
                conflict = params | {"paused": not paused}
                assert (await client.call_tool("strategy.pause", conflict)).isError
            assert not (
                await client.call_tool("risk.halt", args | {"idempotency_key": "halt"})
            ).isError
            await _wait(client, "trading_state", "HALTED")

            for name, outcome in [("risk.cancel_owned", "no_orders"), ("strategy.stop", "stopped")]:
                params = args | {"idempotency_key": name}
                receipt = await client.call_tool(name, params)
                assert not receipt.isError, receipt
                assert receipt.structuredContent is not None
                assert (
                    await client.call_tool(name, params)
                ).structuredContent == receipt.structuredContent
                sample = await _sample(client, receipt.structuredContent["accepted_ns"])
                assert sample["outcome"] == outcome
            assert sample["state"] == "STOPPED"
            assert (
                await client.call_tool("strategy.start", args | {"idempotency_key": "again"})
            ).isError
            await _wait(client, "trading_state", "HALTED")
        finally:
            await client.call_tool("node.stop", args | {"idempotency_key": "done"})
            await worker


def test_paper_dispatch_guardrails() -> None:
    """
    Refuse to stop with local orders or positions and scope cancellation to the owner.
    """

    class Actor(PaperActor):
        @property
        def cache(self):
            return cache

    cache = Mock()
    cache.orders_total_count.return_value = 1
    cache.orders_open_count.return_value = 0
    cache.orders_emulated_count.return_value = 0
    cache.orders_inflight_count.return_value = 0
    cache.orders_closed_count.return_value = 0
    cache.positions_open_count.return_value = 0
    cache.positions_open.return_value = []
    cache.positions_closed_count.return_value = 0
    actor = Actor()
    target = Mock()
    actor.target = target
    target.portfolio.dated_positions.return_value = []
    actor.instrument = InstrumentId.from_str("TEST.MOEX")
    target.is_running.return_value = True
    target.is_exiting.return_value = False
    actor.mailbox.commands.put(("stop_strategy", time.time_ns()))
    actor.poll(None)
    assert actor.outcome == "busy"
    actor.mailbox.commands.put(("cancel_owned", 0))
    actor.poll(None)
    assert actor.outcome == "expired"
    target.cancel_all_orders.assert_not_called()
    actor.mailbox.commands.put(("cancel_owned", time.time_ns()))
    actor.poll(None)
    assert actor.outcome == "cancel_requested"
    target.cancel_all_orders.assert_called_once_with(actor.instrument, strategy_only=True)
    target.is_exiting.return_value = True
    actor.mailbox.commands.put(("cancel_owned", time.time_ns()))
    actor.poll(None)
    assert actor.outcome == "busy"
    target.cancel_all_orders.assert_called_once()
    target.is_exiting.return_value = False
    cache.orders_closed_count.return_value = 1
    cache.positions_open_count.return_value = 1
    actor.mailbox.commands.put(("stop_strategy", time.time_ns()))
    actor.poll(None)
    assert actor.outcome == "busy"
    target.stop.assert_not_called()
    cache.orders_total_count.assert_called_with(strategy_id=target.strategy_id)

    target.portfolio.dated_positions.return_value = [
        ("private-account", actor.instrument, "private-position", Decimal(1)),
    ]

    for generic in (0, 1):
        cache.positions_open_count.return_value = generic
        actor.mailbox.commands.put(("pause", time.time_ns()))
        actor.poll(None)
        sample = actor.mailbox.latest()
        assert sample.outcome == "busy"
        assert sample.positions_open == generic + 1
        assert sample.position is None
        assert sample.entry is None
        assert "private-" not in sample.model_dump_json()
    target.portfolio.dated_positions.assert_called_with(target.strategy_id)
    target.stop.assert_not_called()


def _simulation(
    base: int,
    instrument,
    actor: PaperActor,
    owner: Strategy,
    other: Strategy | None = None,
    *,
    delay_ns: int = 0,
) -> BacktestEngine:
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=instrument.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("100000 RUB")],
            base_currency=Currency.from_str("RUB"),
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(instrument)
        engine.add_actor(actor)
        engine.add_strategy(owner)
        if other is not None:
            engine.add_strategy(other)
        engine.add_data(
            [
                QuoteTick(
                    instrument.id,
                    Price.from_str("250.00"),
                    Price.from_str("250.01"),
                    Quantity.from_str("100"),
                    Quantity.from_str("100"),
                    ts - delay_ns,
                    ts,
                )
                for ts in (base, base + 1_000_000_000, base + 2_000_000_000)
            ],
        )
    except Exception:
        engine.dispose()
        raise
    else:
        return engine


def test_cancel_only_selected_strategy_on_shared_instrument(share_definition: dict) -> None:
    """
    Cancel a resting order without touching a second strategy on the same board.
    """
    base = 1_700_000_000_000_000_000
    _, (instrument,) = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), base)
    actor = PaperActor()

    class Passive(Strategy):
        def on_start(self) -> None:
            self.sent = False
            self.subscribe_quotes(instrument.id)

        def on_quote(self, quote: QuoteTick) -> None:
            assert quote.instrument_id == instrument.id

            if not self.sent:
                self.sent = True
                self.submit_order(
                    self.order_factory.limit(
                        instrument_id=instrument.id,
                        order_side=OrderSide.BUY,
                        quantity=Quantity.from_str("10"),
                        price=Price.from_str("249.00"),
                    ),
                )

        def on_order_accepted(self, event: OrderAccepted) -> None:
            assert event.strategy_id == self.strategy_id

            if self is actor.target:
                actor.mailbox.commands.put(("cancel_owned", time.time_ns()))

    class Other(Passive):
        pass

    owner = Passive()
    other = Other()
    actor.target = owner
    actor.instrument = instrument.id
    engine = _simulation(base, instrument, actor, owner, other)
    try:
        engine.run()
        sample = actor.mailbox.latest()
        assert sample is not None
        assert sample.outcome == "cancel_requested"
        assert sample.orders_open == 0
        assert sample.orders_closed == 1
        (closed,) = owner.cache.orders_closed(strategy_id=owner.strategy_id)
        assert closed.is_canceled
        assert other.cache.orders_open_count(strategy_id=other.strategy_id) == 1
    finally:
        engine.dispose()


@pytest.mark.parametrize("mode", ["close", "changed", "restricted", "no_quote"])
def test_scoped_reduce_only_exit(share_definition: dict, mode: str) -> None:
    """
    Execute a single version-bound close through the native risk and matching engines.
    """
    base = 1_700_000_000_000_000_000
    _, (instrument,) = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), base)
    actor = PaperActor()

    class Entry(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(instrument.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == base:
                self.submit_order(
                    self.order_factory.market(
                        instrument_id=instrument.id,
                        order_side=OrderSide.BUY,
                        quantity=Quantity.from_str("10"),
                    ),
                )
            elif quote.ts_init == base + 1_000_000_000:
                sample = actor.mailbox.latest()
                assert sample is not None
                assert sample.position is not None
                assert sample.position.signed_units == "10"
                version = "0" * 32 if mode == "changed" else sample.position.version
                actor.mailbox.commands.put((ClosePosition(version), time.time_ns()))
                if mode == "restricted":
                    actor.mailbox.restricted.set()

    owner = Entry()
    actor.target = owner
    actor.instrument = instrument.id
    delay = 6_000_000_000 if mode == "no_quote" else 0
    engine = _simulation(base, instrument, actor, owner, delay_ns=delay)
    try:
        engine.run()
        sample = actor.mailbox.latest()
        assert sample is not None
        if mode == "close":
            assert sample.outcome == "close_requested"
            assert sample.position is None
            assert sample.positions_closed == 1
            assert sample.orders_closed == 2
            orders = owner.cache.orders_closed(strategy_id=owner.strategy_id)
            (exit_order,) = (order for order in orders if order.is_sell)
            assert exit_order.is_reduce_only
            assert exit_order.filled_qty == Quantity.from_str("10")
        else:
            assert sample.outcome == mode
            assert sample.positions_open == 1
            assert sample.orders_total == 1
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_halt_prevents_resume_of_paused_strategy(tmp_path: Path) -> None:
    """
    Reject a valid resume token after an irreversible native halt.
    """
    path = tmp_path / "paper.sqlite"
    server = FastMCP("paper")
    register_paper(server, path)
    async with create_connected_server_and_client_session(server) as client:
        worker = asyncio.create_task(asyncio.to_thread(_worker, path))
        ready = await _wait(client, "phase", "ready")
        args = {"deployment_id": ready["deployment_id"], "idempotency_key": "start"}
        try:
            assert not (await client.call_tool("strategy.start", args)).isError
            await _sample(client, None)
            pause = args | {"paused": True, "idempotency_key": "pause"}
            accepted = await client.call_tool("strategy.pause", pause)
            assert accepted.structuredContent is not None
            sample = await _sample(client, accepted.structuredContent["accepted_ns"])
            assert sample["pause_id"]
            assert sample["state"] == "STOPPED"
            halt = args | {"idempotency_key": "halt"}
            assert not (await client.call_tool("risk.halt", halt)).isError
            await _wait(client, "trading_state", "HALTED")
            resume = args | {
                "idempotency_key": "resume",
                "pause_id": sample["pause_id"],
                "paused": False,
            }
            rejected = await client.call_tool("strategy.pause", resume)
            assert rejected.isError
            assert "restricted" in str(rejected.content)
            assert not (await client.call_tool("strategy.pause", pause)).isError
            stop = args | {"idempotency_key": "stop"}
            receipt = await client.call_tool("strategy.stop", stop)
            assert receipt.structuredContent is not None
            stopped = await _sample(client, receipt.structuredContent["accepted_ns"])
            assert stopped["pause_id"] is None
            assert stopped["state"] == "STOPPED"
        finally:
            await client.call_tool("node.stop", args | {"idempotency_key": "done"})
            await worker


def _paper_server(tmp_path: Path, instrument_id: InstrumentId) -> tuple[FastMCP, str, Path]:
    path = tmp_path / "paper.sqlite"
    deployment = "a" * 32
    server = FastMCP("paper")
    register_paper(server, path)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE control(sample TEXT,action TEXT,accepted INTEGER,sent INTEGER)")
        db.execute("INSERT INTO control DEFAULT VALUES")
        db.execute(
            "CREATE TABLE requests(principal TEXT,key TEXT,action TEXT,accepted INTEGER,PRIMARY KEY(principal,key))",
        )
        db.execute(
            "CREATE TABLE deployment(id TEXT, strategy TEXT, instrument TEXT, phase TEXT, requested TEXT, risk TEXT, observed INTEGER)",
        )
        db.execute(
            "INSERT INTO deployment VALUES(?,?,?,'running','start','ACTIVE',?)",
            (deployment, "Passive", str(instrument_id), time.time_ns()),
        )

    return server, deployment, path


async def _request_limit_close(
    server: FastMCP,
    deployment: str,
    price: str,
    units: int | None,
) -> None:
    async with create_connected_server_and_client_session(server) as client:
        report = await client.call_tool("reports.strategy", {})
        assert report.structuredContent is not None
        position = report.structuredContent["sample"]["position"]
        assert position["tick"] == "0.01"
        assert position["lot"] == "10"

        args = {
            "deployment_id": deployment,
            "idempotency_key": "close-limit",
            "position_version": position["version"],
        }

        for invalid in ("0", "249.999", "-10"):
            result = await client.call_tool("positions.close", args | {"limit_price": invalid})
            assert result.isError
        request = args | {"limit_price": price}
        for size in (0, 1, 11, 30):
            invalid_request = request | {"units": size}
            assert (await client.call_tool("positions.close", invalid_request)).isError
        assert (await client.call_tool("positions.close", args | {"units": 10})).isError

        if units is not None:
            request["units"] = units
        result = await client.call_tool("positions.close", request)
        assert not result.isError, result
        assert result.structuredContent is not None
        assert result.structuredContent["action"] == "close_limit"
        retry = await client.call_tool("positions.close", request)
        assert retry.structuredContent == result.structuredContent
        changed = request | {"units": 10 if units is None else 20}
        assert (await client.call_tool("positions.close", changed)).isError
        assert (await client.call_tool("positions.close", args)).isError
        assert (await client.call_tool("positions.close", args | {"limit_price": "249"})).isError


@pytest.mark.parametrize("signed", ["23", "-23"])
def test_paper_exit_requires_tradable_balance(signed: str) -> None:
    """
    Refuse a full odd-lot limit and prevent a market request for dust alone.
    """
    from nautilus_mcp.paper_actor import Exposure

    position = Exposure(version="a" * 32, signed_units=signed, lot="10", updated_ns="1")
    assert position.allows_exit(None, market=True)
    assert not position.allows_exit(10, market=True)
    assert not position.allows_exit(None)
    assert position.allows_exit(20)
    assert not position.allows_exit(23)
    assert not position.allows_exit(30)
    dust = position.model_copy(update={"signed_units": "3"})
    assert not dust.allows_exit(None, market=True)
    assert not dust.allows_exit(None)
    assert not dust.allows_exit(10)


@pytest.mark.parametrize("revision", ["lot", "tick"])
def test_paper_exit_version_tracks_listing(share_definition: dict, revision: str) -> None:
    """
    Reject a queued reduction if the board changes even when the size is still valid.
    """
    from nautilus_mcp.paper_actor import ClosePosition

    class Actor(PaperActor):
        @property
        def cache(self):
            return cache

    cache = Mock()
    cache.positions_open_count.return_value = 1
    cache.positions_open.return_value = [Mock(signed_qty=Decimal(20), ts_last=1)]
    actor = Actor()
    actor.target = Mock()
    _, (original,) = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    actor.instrument = original.id
    cache.instrument.return_value = original
    first = actor._exposure()
    assert first is not None
    request = ClosePosition(first.version, "250.00", 10)
    update = {"lot": 5} if revision == "lot" else {"minPriceIncrement": {"nano": 5_000_000}}
    _, (changed,) = TBankInstrumentProvider.from_shares(json.dumps([share_definition | update]), 2)
    cache.instrument.return_value = changed
    second = actor._exposure()
    assert second is not None
    assert second.version != first.version
    assert actor._close(request) == "changed"
    actor.target.reduce_position_limit.assert_not_called()


@pytest.mark.parametrize("family", ["common", "preferred", "fund"])
@pytest.mark.parametrize("units", [None, 10])
@pytest.mark.parametrize("price", ["250.00", "251.00"])
def test_paper_limit_close_uses_native_position(
    share_definition: dict,
    tmp_path: Path,
    family: str,
    price: str,
    units: int | None,
) -> None:
    """
    A price above the bid must rest even when a market exit could fill.
    """
    from nautilus_mcp.paper import _observe

    base = 1_700_000_000_000_000_000

    if family == "fund":
        row = {k: v for k, v in share_definition.items() if k != "shareType"} | {
            "ticker": "TESTFUND",
            "focusType": "fixed_income",
        }
        provider = TBankInstrumentProvider.from_listings(json.dumps([["fund", row]]), base)
        key = provider.id_by_uid(row["uid"])
        instrument = provider.load_reference(key, json.dumps({"instrument": row}), base)
    else:
        if family == "preferred":
            share_definition.update(ticker="SBERP", shareType="SHARE_TYPE_PREFERRED")
        _, (instrument,) = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), base)
    actor = PaperActor()
    server, deployment, path = _paper_server(tmp_path, instrument.id)

    class Passive(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(instrument.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == base:
                self.submit_order(
                    self.order_factory.market(
                        instrument.id,
                        OrderSide.BUY,
                        Quantity.from_str("10" if units is None else "20"),
                    ),
                )
            elif quote.ts_init == base + 1_000_000_000:
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
                asyncio.run(_request_limit_close(server, deployment, price, units))
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)

    owner = Passive()
    actor.target = owner
    actor.instrument = instrument.id
    engine = _simulation(base, instrument, actor, owner)
    try:
        engine.run()
        sample = actor.mailbox.latest()
        assert sample is not None
        assert sample.outcome == "close_requested"
        resting = int(price == "251.00")
        if units is None:
            assert sample.positions_open == resting
        else:
            assert sample.positions_open == 1
            assert sample.position is not None
            assert Decimal(sample.position.signed_units) == (20 if resting else 10)
        assert sample.orders_open == resting
        assert sample.orders_closed == 2 - resting
        orders = owner.cache.orders(strategy_id=owner.strategy_id)
        (exit_order,) = (order for order in orders if order.is_sell)
        assert exit_order.is_reduce_only
        assert exit_order.price == Price.from_str(price)
        assert exit_order.quantity == Quantity.from_str("10")
        assert str(exit_order.time_in_force) == "DAY"
        assert len({owner.cache.position_id(order.client_order_id) for order in orders}) == 1
    finally:
        engine.dispose()


async def _request_cancel(server: FastMCP, deployment: str, mode: str, count: int) -> None:
    async with create_connected_server_and_client_session(server) as client:
        response = await client.call_tool("reports.strategy", {})
        assert response.structuredContent is not None
        rows = response.structuredContent["sample"]["cancelable"]
        assert len(rows) == 3
        versions = [row["version"] for row in sorted(rows, key=lambda r: r["price"])]
        args = {"deployment_id": deployment, "idempotency_key": "cancel"}

        for invalid in [versions[:1], versions[:2], versions[:2] + versions[:1]]:
            assert (
                await client.call_tool("orders.cancel_all", args | {"order_versions": invalid})
            ).isError
        assert (
            await client.call_tool(
                "orders.batch_cancel",
                args | {"order_versions": versions[:1] * 2},
            )
        ).isError
        assert (await client.call_tool("orders.cancel", args | {"order_version": "0" * 32})).isError
        if mode == "changed":
            accepted = await client.call_tool(
                "orders.batch_cancel",
                args | {"order_versions": versions[:2]},
            )
            assert not accepted.isError
            return
        tool = f"orders.{mode}"
        params = (
            {"order_version": versions[0]} if count == 1 else {"order_versions": versions[:count]}
        )
        accepted = await client.call_tool(tool, args | params)
        assert not accepted.isError, accepted

        if count > 1:
            params = {"order_versions": list(reversed(versions[:count]))}
        retry = await client.call_tool(tool, args | params)
        assert retry.structuredContent == accepted.structuredContent
        assert (
            await client.call_tool("orders.cancel", args | {"order_version": versions[-1]})
        ).isError


@pytest.mark.parametrize(
    ("mode", "count"),
    [("cancel", 1), ("batch_cancel", 2), ("cancel_all", 3), ("changed", 0)],
)
def test_versioned_paper_cancel(
    share_definition: dict,
    tmp_path: Path,
    mode: str,
    count: int,
) -> None:
    """
    Dispatch MCP cancellations through the supervisor during a two-strategy simulation.
    """
    from nautilus_mcp.paper import _observe

    base = 1_700_000_000_000_000_000
    _, (instrument,) = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), base)
    actor = PaperActor()
    server, deployment, path = _paper_server(tmp_path, instrument.id)

    class Passive(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(instrument.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == base:
                for price in ["246.00", "247.00", "248.00"]:
                    self.submit_order(
                        self.order_factory.limit(
                            instrument_id=instrument.id,
                            order_side=OrderSide.BUY,
                            quantity=Quantity.from_str("10"),
                            price=Price.from_str(price),
                        ),
                    )
            elif self is actor.target and quote.ts_init == base + 1_000_000_000:
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
                asyncio.run(_request_cancel(server, deployment, mode, count))

                if mode == "changed":
                    first = min(
                        self.cache.orders_open(strategy_id=self.strategy_id),
                        key=lambda order: order.price,
                    )
                    self.modify_order(first.client_order_id, price=Price.from_str("245.00"))
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)

    class Other(Passive):
        pass

    owner = Passive()
    other = Other()
    actor.target = owner
    actor.instrument = instrument.id
    engine = _simulation(base, instrument, actor, owner, other)
    try:
        engine.run()
        sample = actor.mailbox.latest()
        assert sample is not None
        assert sample.outcome == ("cancel_requested" if count else "changed")
        if mode == "changed":
            assert {str(row.price) for row in sample.cancelable} == {"245.00", "247.00", "248.00"}
        assert sample.orders_open == 3 - count
        assert sample.orders_closed == count
        closed = owner.cache.orders_closed(strategy_id=owner.strategy_id)
        assert (
            sorted(str(order.price) for order in closed) == ["246.00", "247.00", "248.00"][:count]
        )
        assert all(order.is_canceled for order in closed)
        assert other.cache.orders_open_count(strategy_id=other.strategy_id) == 3
    finally:
        engine.dispose()


@pytest.mark.parametrize("side", ["buy", "sell"])
def test_amendment_retains_positive_lot_after_fills(side: str) -> None:
    """
    Reject a zero or odd remainder and a worse price for either side.
    """
    from nautilus_mcp.amendments import Amendment
    from nautilus_mcp.amendments import Terms

    terms = Terms.model_validate(
        {
            "side": side,
            "limit_price": "245.00",
            "total_units": "40",
            "remaining_units": "20",
            "lot": "10",
            "tick": "0.05",
            "price_precision": 2,
            "size_precision": 0,
        },
    )
    version = "a" * 32

    for units in ["10", "20", "25", "40", "50"]:
        with pytest.raises(ValueError, match=r"whole-lot|No paper"):
            Amendment(order_version=version, total_units=units).project(terms)
    better, worse = ("244.95", "245.05") if side == "buy" else ("245.05", "244.95")
    for price in ["0", "245.001", worse]:
        with pytest.raises(ValueError, match=r"price|aggressive"):
            Amendment(order_version=version, limit_price=price).project(terms)
    size, limit = Amendment(order_version=version, total_units="30", limit_price=better).project(
        terms,
    )
    assert size == Quantity.from_str("30")
    assert limit == Price.from_str(better)


@pytest.mark.parametrize("mode", ["modify", "halt", "stale"])
def test_modify_through_native_strategy(share_definition: dict, tmp_path: Path, mode: str) -> None:
    """
    Recheck risk restrictions and revisions after admission and before dispatch.
    """
    from nautilus_mcp.paper import _observe

    base = 1_700_000_000_000_000_000
    _, (instrument,) = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), base)
    actor = PaperActor()
    server, deployment, path = _paper_server(tmp_path, instrument.id)
    versions = []

    async def request() -> None:
        async with create_connected_server_and_client_session(server) as client:
            response = await client.call_tool("reports.strategy", {})
            assert response.structuredContent is not None
            (row,) = response.structuredContent["sample"]["cancelable"]
            assert row["amendment"]["total_units"] == "30"
            versions.append(row["version"])

            amendment = {
                "order_version": row["version"],
                "total_units": "20",
                "limit_price": "245.00",
            }

            args = {
                "deployment_id": deployment,
                "idempotency_key": "modify",
                "amendment": amendment,
            }

            for invalid in [
                {"order_version": "0" * 32},
                {"total_units": "15"},
                {"limit_price": "247.00"},
            ]:
                assert (
                    await client.call_tool(
                        "orders.modify",
                        args | {"amendment": amendment | invalid},
                    )
                ).isError
            receipt = await client.call_tool("orders.modify", args)
            assert not receipt.isError, receipt
            assert (
                await client.call_tool("orders.modify", args)
            ).structuredContent == receipt.structuredContent
            conflict = amendment | {"total_units": "10"}
            assert (await client.call_tool("orders.modify", args | {"amendment": conflict})).isError

    class Passive(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(instrument.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == base:
                self.submit_order(
                    self.order_factory.limit(
                        instrument.id,
                        OrderSide.BUY,
                        Quantity.from_str("30"),
                        Price.from_str("246.00"),
                    ),
                )
            elif quote.ts_init == base + 1_000_000_000:
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
                asyncio.run(request())

                if mode == "stale":
                    (order,) = self.cache.orders_open(strategy_id=self.strategy_id)
                    self.modify_order(order.client_order_id, price=Price.from_str("244.00"))
                _observe(
                    path,
                    deployment,
                    "running",
                    "HALTED" if mode == "halt" else "ACTIVE",
                    actor.mailbox,
                )

    owner = Passive()
    actor.target = owner
    actor.instrument = instrument.id
    engine = _simulation(base, instrument, actor, owner)
    try:
        engine.run()
        sample = actor.mailbox.latest()
        assert sample is not None
        assert (
            sample.outcome
            == {"modify": "modify_requested", "halt": "restricted", "stale": "changed"}[mode]
        )
        (row,) = sample.cancelable
        assert (row.version == versions[0]) == (mode == "halt")
        (order,) = owner.cache.orders_open(strategy_id=owner.strategy_id)
        assert str(order.price) == {"modify": "245.00", "halt": "246.00", "stale": "244.00"}[mode]
        assert str(order.quantity) == ("20" if mode == "modify" else "30")
    finally:
        engine.dispose()


async def _submit_directed(server: FastMCP, deployment: str, kind: str) -> None:
    async with create_connected_server_and_client_session(server) as client:
        response = await client.call_tool("reports.strategy", {})
        assert response.structuredContent is not None
        window = response.structuredContent["sample"]["entry"]
        if kind == "stale":
            assert window is None
            return
        assert window is not None
        assert Decimal(window["budget_rub"]) == Decimal(
            6000 if kind.startswith("linked_partial") else 3000,
        )
        args = {"deployment_id": deployment, "idempotency_key": "entry"}
        buy = {"version": window["version"], "units": 10, "limit_price": "249.00"}
        for invalid in [
            {"units": 1},
            {"units": 21 if kind.startswith("linked_partial") else 20},
            {"units": 30},
            {"limit_price": "249.001"},
            {"version": "0" * 32},
            {"max_order_rub": "10000"},
            {"units": True},
            {"limit_price": "600.00" if kind.startswith("linked_partial") else "300.00"},
        ]:
            assert (await client.call_tool("orders.limit", args | {"order": buy | invalid})).isError
        assert (
            await client.call_tool(
                "orders.stop_limit",
                args | {"order": buy | {"trigger_price": "249.00"}},
            )
        ).isError
        tool = "orders.limit"

        if kind in {"stop_limit", "triggered"}:
            tool = "orders.stop_limit"
            buy.update(trigger_price="251.00", limit_price="252.00")
        elif kind.startswith("linked"):
            tool = "orders.linked"
            buy.update(limit_price="251.00", stop_price="248.00", profit_price="253.00")
            if kind.startswith("linked_partial"):
                buy.update(limit_price="249.00", units=20)

            for invalid in [
                {"stop_price": "250.00"},
                {"profit_price": buy["limit_price"]},
                {"stop_price": "248.001"},
                {"profit_price": "501.00"},
                {"limit_price": "247.00"},
            ]:
                assert (await client.call_tool(tool, args | {"order": buy | invalid})).isError
        elif kind == "fill":
            buy.update(limit_price="251.00")
        receipt = await client.call_tool(tool, args | {"order": buy})
        assert not receipt.isError, receipt
        assert (
            await client.call_tool(tool, args | {"order": buy})
        ).structuredContent == receipt.structuredContent
        assert (
            await client.call_tool(tool, args | {"order": buy | {"limit_price": "253.00"}})
        ).isError


@pytest.mark.parametrize(
    "kind",
    [
        "limit",
        "stop_limit",
        "triggered",
        "fill",
        "halt",
        "stale",
        "linked_stop",
        "linked_profit",
        "linked_open",
        "linked_partial",
        "linked_partial_complete",
    ],
)
def test_directed_cash_entry(share_definition: dict, tmp_path: Path, kind: str) -> None:
    """
    Test paper entry permissions and dispatch through native cash risk.
    """
    from nautilus_mcp.entries import DirectedCash
    from nautilus_mcp.entries import DirectedConfig
    from nautilus_mcp.entries import EntryProfile
    from nautilus_mcp.paper import _observe

    base = 1_700_000_000_000_000_000
    _, (instrument,) = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), base)
    actor = PaperActor()
    server, deployment, path = _paper_server(tmp_path, instrument.id)

    profile = EntryProfile(
        instrument_id=str(instrument.id),
        starting_cash_rub="100000",
        max_loss_rub="6000" if kind.startswith("linked_partial") else "3000",
        max_order_rub="6000" if kind.startswith("linked_partial") else "5000",
        max_position_units=20,
        max_entries=1,
        open_ns=base,
        close_ns=base + 3_000_000_000,
    )

    completed = []

    class Probe(DirectedCash):
        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == base + 1_000_000_000:
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
                asyncio.run(_submit_directed(server, deployment, kind))
                completed.append(True)
                _observe(
                    path,
                    deployment,
                    "running",
                    "HALTED" if kind == "halt" else "ACTIVE",
                    actor.mailbox,
                )

    owner = Probe(DirectedConfig(profile=profile))
    actor.target = owner
    actor.instrument = instrument.id
    engine = _simulation(
        base,
        instrument,
        actor,
        owner,
        delay_ns=7_000_000_000 if kind == "stale" else 0,
    )
    try:
        if kind.startswith("linked_partial"):
            times = [base + 2_500_000_000]
            if kind == "linked_partial_complete":
                times.append(base + 2_900_000_000)
            size = Quantity.from_int(10)
            engine.add_data(
                [
                    QuoteTick(
                        instrument.id,
                        Price.from_str("248.99"),
                        Price.from_str("249.00"),
                        size,
                        size,
                        ts,
                        ts,
                    )
                    for ts in times
                ],
            )

        if kind in {"linked_stop", "linked_profit"}:
            bid = "247.00" if kind == "linked_stop" else "254.00"
            ask = "247.01" if kind == "linked_stop" else "254.01"
            size = Quantity.from_int(100)
            engine.add_data(
                [
                    QuoteTick(
                        instrument.id,
                        Price.from_str(bid),
                        Price.from_str(ask),
                        size,
                        size,
                        ts,
                        ts,
                    )
                    for ts in (base + 2_500_000_000, base + 2_900_000_000)
                ],
            )

        if kind == "triggered":
            ts = base + 2_500_000_000
            size = Quantity.from_int(100)
            engine.add_data(
                [
                    QuoteTick(
                        instrument.id,
                        Price.from_str("251.00"),
                        Price.from_str("251.01"),
                        size,
                        size,
                        ts,
                        ts,
                    ),
                    QuoteTick(
                        instrument.id,
                        Price.from_str("251.00"),
                        Price.from_str("251.01"),
                        size,
                        size,
                        ts + 300_000_000,
                        ts + 300_000_000,
                    ),
                ],
            )
        engine.run()
        sample = actor.mailbox.latest()
        assert completed == [True]
        assert sample is not None
        assert sample.entry is None
        if kind in {"halt", "stale"}:
            assert sample.orders_total == 0
            assert owner.remaining == 1
            return
        assert owner.remaining == 0
        assert sample.outcome == "submit_requested"
        if kind.startswith("linked"):
            assert sample.orders_total == 3
            assert not sample.cancelable
            _assert_linked(engine, kind)
            return
        assert sample.orders_total == 1
        assert sample.positions_open == int(kind in {"fill", "triggered"})
        assert sample.orders_open == int(kind not in {"fill", "triggered"})
        if kind == "stop_limit":
            assert sample.cancelable[0].trigger_price == "251.00"
    finally:
        engine.dispose()


def _assert_linked(engine: BacktestEngine, kind: str) -> None:
    orders = engine.cache.orders()
    assert len(orders) == 3
    if kind == "linked_partial":
        assert sorted((str(o.status), str(o.quantity)) for o in orders) == [
            ("ACCEPTED", "10"),
            ("ACCEPTED", "10"),
            ("PARTIALLY_FILLED", "20"),
        ]
        return
    active = kind in {"linked_open", "linked_partial_complete"}
    assert engine.cache.positions_open_count() == int(active)
    exits = {str(o.order_type): str(o.status) for o in orders if o.is_reduce_only}
    if active:
        assert exits == {"STOP_MARKET": "ACCEPTED", "LIMIT": "ACCEPTED"}
        units = "20" if kind == "linked_partial_complete" else "10"
        assert all(str(o.quantity) == units for o in orders)
    elif kind == "linked_stop":
        assert exits == {"STOP_MARKET": "FILLED", "LIMIT": "CANCELED"}
    else:
        assert exits == {"STOP_MARKET": "CANCELED", "LIMIT": "FILLED"}


async def _protect_directed(server: FastMCP, deployment: str, mode: str) -> None:
    async with create_connected_server_and_client_session(server) as client:
        response = await client.call_tool("reports.strategy", {})
        assert response.structuredContent is not None
        position = response.structuredContent["sample"]["position"]
        assert position["signed_units"] == "10"
        assert position["protection"]["bid"] == "250.00"

        args = {
            "deployment_id": deployment,
            "idempotency_key": "protect",
            "position_version": position["version"],
        }

        value = {"stop_loss": "248.00", "take_profit": "252.00", "trailing_stop": "2.00"}[mode]
        field = "trailing_offset" if mode == "trailing_stop" else "trigger_price"
        tool = f"orders.{mode}"
        for invalid in ["0", "250.00", "248.001", "501.00"]:
            assert (await client.call_tool(tool, args | {field: invalid})).isError
        params = args | {field: value}
        assert (await client.call_tool(tool, params | {"position_version": "0" * 32})).isError
        receipt = await client.call_tool(tool, params)
        assert not receipt.isError, receipt
        assert (await client.call_tool(tool, params)).structuredContent == receipt.structuredContent
        assert (await client.call_tool(tool, params | {"idempotency_key": "another"})).isError


@pytest.mark.parametrize("mode", ["stop_loss", "take_profit", "trailing_stop", "halt", "crossed"])
def test_directed_exit(share_definition: dict, tmp_path: Path, mode: str) -> None:
    """
    Trigger native reduce-only paper sells and verify the resulting position.
    """
    from nautilus_mcp.entries import DirectedCash
    from nautilus_mcp.entries import DirectedConfig
    from nautilus_mcp.entries import EntryProfile
    from nautilus_mcp.paper import _observe

    base = 1_700_000_000_000_000_000
    _, (instrument,) = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), base)
    actor = PaperActor()
    server, deployment, path = _paper_server(tmp_path, instrument.id)

    profile = EntryProfile(
        instrument_id=str(instrument.id),
        starting_cash_rub="100000",
        max_loss_rub="3000",
        max_order_rub="5000",
        max_position_units=20,
        max_entries=1,
        open_ns=base,
        close_ns=base + 5_000_000_000,
    )

    scenario = mode if mode in {"stop_loss", "take_profit", "trailing_stop"} else "stop_loss"
    sent = []
    observed = []
    reports = []

    class Probe(DirectedCash):
        def on_quote(self, quote: QuoteTick) -> None:
            elapsed = quote.ts_init - base
            if elapsed in {1_000_000_000, 2_050_000_000}:
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
                if elapsed == 1_000_000_000:
                    asyncio.run(_submit_directed(server, deployment, "fill"))
                else:
                    asyncio.run(_protect_directed(server, deployment, scenario))
                sent.append(elapsed)
                halted = mode == "halt" and elapsed == 2_050_000_000
                _observe(
                    path,
                    deployment,
                    "running",
                    "HALTED" if halted else "ACTIVE",
                    actor.mailbox,
                )
            elif elapsed == 2_850_000_000:
                observed.extend(self.cache.orders_open(strategy_id=self.strategy_id))
                reports.append(actor.mailbox.latest())

    owner = Probe(DirectedConfig(profile=profile))
    actor.target = owner
    actor.instrument = instrument.id
    engine = _simulation(base, instrument, actor, owner)
    try:
        bids = {
            "stop_loss": ["250.00", "247.00", "247.00"],
            "take_profit": ["250.00", "253.00", "253.00"],
            "trailing_stop": ["255.00", "252.00", "252.00"],
        }[scenario]
        size = Quantity.from_int(100)
        engine.add_data(
            [
                QuoteTick(
                    instrument.id,
                    Price.from_str(bid),
                    Price.from_decimal(Decimal(bid) + Decimal("0.01")),
                    size,
                    size,
                    ts,
                    ts,
                )
                for bid, ts in zip(
                    [bids[0], *bids],
                    [
                        base + 2_500_000_000,
                        base + 2_850_000_000,
                        base + 3_000_000_000,
                        base + 3_500_000_000,
                    ],
                    strict=True,
                )
            ],
        )
        ts = base + 2_050_000_000
        engine.add_data(
            [
                QuoteTick(
                    instrument.id,
                    Price.from_str("250.00"),
                    Price.from_str("250.01"),
                    size,
                    size,
                    ts,
                    ts,
                ),
            ],
        )

        if mode == "crossed":
            ts = base + 2_100_000_000
            engine.add_data(
                [
                    QuoteTick(
                        instrument.id,
                        Price.from_str("247.00"),
                        Price.from_str("247.01"),
                        size,
                        size,
                        ts,
                        ts,
                    ),
                ],
            )
        engine.run()
        assert sent == [1_000_000_000, 2_050_000_000]
        sample = actor.mailbox.latest()
        assert sample is not None
        if mode in {"halt", "crossed"}:
            assert sample.outcome == ("restricted" if mode == "halt" else "changed")
            assert sample.positions_open == 1
            assert sample.orders_total == 1
            assert not observed
            return
        (report,) = reports
        assert report is not None
        assert report.position is not None
        assert report.position.protection is None
        assert report.cancelable[0].reduce_only
        (exit_order,) = observed
        assert exit_order.is_reduce_only
        assert exit_order.is_sell
        assert exit_order.quantity == Quantity.from_int(10)
        assert sample.outcome == "submit_requested"
        assert sample.orders_total == sample.orders_closed == 2
        assert sample.positions_open == 0
        assert sample.positions_closed == 1
        assert sample.position is None
        closed = owner.cache.order(exit_order.client_order_id)
        assert closed is not None
        assert closed.filled_qty == Quantity.from_int(10)
        assert closed.ts_closed == base + 3_000_000_000
        assert closed.avg_px == Decimal(bids[1])
        if mode == "trailing_stop":
            assert closed.trigger_price == Price.from_str("253.00")
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_node_start_binds_the_fixed_paper_deployment(tmp_path: Path) -> None:
    """
    Start the actual paper LiveNode once, binding retries to its strategy and listing.
    """
    path = tmp_path / "paper.sqlite"
    server = FastMCP("paper")
    register_paper(server, path)
    async with create_connected_server_and_client_session(server) as client:
        worker = asyncio.create_task(asyncio.to_thread(_worker, path))
        ready = await _wait(client, "phase", "ready")
        args = {"deployment_id": ready["deployment_id"], "idempotency_key": "launch"}
        start = args | {"instrument": ready["instrument"], "strategy": ready["strategy"]}
        try:
            for change in [{"instrument": "OTHER.MOEX"}, {"strategy": "Other"}]:
                assert (await client.call_tool("node.start", start | change)).isError
            result = await client.call_tool("node.start", start)
            assert not result.isError
            await _wait(client, "phase", "running")
            retry = await client.call_tool("node.start", start)
            assert not retry.isError
            assert retry.structuredContent == result.structuredContent
            assert (await client.call_tool("strategy.start", args)).isError
            assert (await client.call_tool("node.start", start | {"strategy": "Other"})).isError
        finally:
            await client.call_tool("node.stop", args | {"idempotency_key": "stop"})
            assert await worker


@pytest.fixture
def bond_actor() -> PaperActor:
    """
    Attach a settled native holding and its acquisition to a paper actor.
    """
    cache = Mock()
    clock = Mock()
    clock.timestamp_ns.side_effect = time.time_ns

    class Actor(PaperActor):
        @property
        def cache(self):
            return cache

        @property
        def clock(self):
            return clock

    actor = Actor()
    actor.handle = Mock(is_running=True, is_stopping=False, trading_state=TradingState.ACTIVE)
    actor.stop_at_ns = time.time_ns() + 60_000_000_000
    actor.instrument = InstrumentId.from_str("RU000A105RF6-TQCB.MOEX")
    target = Mock(cache=cache, trader_id=TraderId("PAPER-001"), strategy_id=StrategyId("Debt-001"))
    target.is_running.return_value = True
    target.is_exiting.return_value = False
    target.state.return_value = "RUNNING"
    actor.target = target
    account = AccountId("MOEX-001")
    position = PositionId("private-cycle")
    units = Decimal(10)
    rub = Currency.from_str("RUB")

    cache.instrument.return_value = Mock(
        spec=Bond,
        id=actor.instrument,
        nominal_currency=rub,
        quote_currency=rub,
        lot_size=Decimal(10),
        size_precision=0,
        price_precision=2,
        price_increment=Price.from_str("0.05"),
        maturity_at=None,
    )

    cache.account_id.return_value = account
    cache.client_id.return_value = ClientId("MOEX")
    cache.position_exists.return_value = False
    cache.positions_open_count.return_value = 0
    cache.positions_closed_count.return_value = 0
    cache.orders_total_count.return_value = 1
    cache.orders_closed_count.return_value = 1
    cache.orders_open_count.return_value = 0
    cache.orders_emulated_count.return_value = 0
    cache.orders_inflight_count.return_value = 0

    cache.orders_for_position.return_value = [
        Mock(
            trader_id=target.trader_id,
            strategy_id=target.strategy_id,
            account_id=account,
            instrument_id=actor.instrument,
            client_order_id=ClientOrderId("private-entry"),
            side=OrderSide.BUY,
            filled_qty=Quantity.from_str("10"),
            ts_last=time.time_ns(),
            is_closed=True,
        ),
    ]

    portfolio = target.portfolio
    portfolio.dated_positions.return_value = [(account, actor.instrument, position, units)]
    portfolio.closable_bond_positions.return_value = [(position, units)]
    portfolio.available_bond_quantity.return_value = units
    portfolio.bond_clean_price.return_value = Price.from_str("99.05")

    portfolio.bond_order_requirements.return_value = Mock(
        currency=rub,
        title_required=units,
        settlement_ns=actor.stop_at_ns + 1,
        fee_bound_nanos=300_000_000,
        accrued_nanos=20_000_000_000,
    )

    return actor


@pytest.mark.asyncio
async def test_bond_gtd_exit_is_versioned_and_idempotent(
    bond_actor,
    tmp_path: Path,
) -> None:
    """
    Exercise the full MCP receipt and mailbox path without a broker.
    """
    from nautilus_mcp.paper import _observe

    actor = bond_actor
    server, deployment, path = _paper_server(tmp_path, actor.instrument)
    actor.poll(None)
    _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
    async with create_connected_server_and_client_session(server) as client:
        report = await client.call_tool("reports.strategy", {})
        assert report.structuredContent is not None
        sample = report.structuredContent["sample"]
        assert "private-" not in str(sample)
        assert "MOEX-001" not in str(sample)
        assert sample["position"] is None
        assert sample["entry"] is None
        opportunity = sample["bond_exit"]
        assert opportunity["clean_percent_tick"] == "0.05"
        assert opportunity["units"] == "10"
        assert opportunity["latest_expiry_ns"] == str(actor.stop_at_ns)

        args = {
            "deployment_id": deployment,
            "idempotency_key": "bond-exit",
            "position_version": opportunity["version"],
        }

        expiry = time.time_ns() + 30_000_000_000
        request = args | {"limit_price": "99.05", "expire_time_ns": str(expiry)}

        for invalid in (
            args,
            args | {"limit_price": "99.05"},
            args | {"expire_time_ns": str(expiry)},
            request | {"expire_time_ns": str(expiry + 60_000_000_000)},
            request | {"expire_time_ns": "1"},
            request | {"expire_time_ns": expiry},
            args | {"units": 10},
            request | {"units": 0},
            request | {"units": 1},
            request | {"units": 20},
            request | {"limit_price": "99.01"},
            request | {"limit_price": "0"},
            request | {"position_version": "0" * 32},
        ):
            assert (await client.call_tool("positions.close", invalid)).isError

        result = await client.call_tool("positions.close", request)
        assert not result.isError, result
        assert result.structuredContent is not None
        assert result.structuredContent["action"] == "close_bond_gtd"
        _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
        actor.poll(None)
        assert actor.outcome == "close_requested"
        _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
        retry = await client.call_tool("positions.close", request)
        assert retry.structuredContent == result.structuredContent

        for change in (
            {"idempotency_key": "stale-version"},
            {"units": 10},
            {"limit_price": "99.10"},
            {"expire_time_ns": str(expiry + 1)},
        ):
            assert (await client.call_tool("positions.close", request | change)).isError

    actor.target.close_position.assert_not_called()
    actor.target.close_position_limit.assert_called_once_with(
        AccountId("MOEX-001"),
        PositionId("private-cycle"),
        Price.from_str("99.05"),
        TimeInForce.GTD,
        expire_time=expiry,
    )


def _change_bond_state(actor, change: str) -> None:
    cache = actor.cache
    portfolio = actor.target.portfolio
    history = cache.orders_for_position.return_value
    if change == "different-cycle":
        history[0].client_order_id = ClientOrderId("replacement")
    elif change == "account":
        cache.account_id.return_value = AccountId("MOEX-002")
    elif change == "strategy":
        history[0].strategy_id = StrategyId("Other-001")
    elif change == "trader":
        history[0].trader_id = TraderId("OTHER-001")
    elif change == "instrument":
        actor.instrument = InstrumentId.from_str("OTHER.MOEX")
    elif change == "unsettled":
        portfolio.available_bond_quantity.return_value = Decimal(9)
    elif change == "wrong-title":
        portfolio.closable_bond_positions.return_value = [(PositionId("other"), Decimal(10))]
    elif change == "unavailable":
        portfolio.bond_clean_price.return_value = None
    elif change == "two-holdings":
        portfolio.dated_positions.return_value *= 2
    else:
        _change_bond_activity(actor, change)


def _change_bond_activity(actor, change: str) -> None:
    cache = actor.cache
    if change == "unfinished":
        cache.orders_total_count.return_value += 1
    elif change == "inflight":
        cache.orders_inflight_count.return_value = 1
    elif change == "ambiguous":
        cache.positions_open_count.return_value = 1
    elif change == "clock":
        actor.clock.timestamp_ns.side_effect = lambda: time.time_ns() + 40_000_000_000
    elif change == "halt":
        actor.mailbox.restricted.set()
    elif change == "missing":
        cache.orders_for_position.return_value = []
    elif change == "emulated":
        cache.orders_emulated_count.return_value = 1
    elif change == "no-route":
        cache.client_id.return_value = None
    else:
        raise AssertionError(change)


@pytest.mark.parametrize(
    "change",
    [
        "different-cycle",
        "missing",
        "emulated",
        "no-route",
        "account",
        "strategy",
        "trader",
        "instrument",
        "unsettled",
        "wrong-title",
        "unavailable",
        "two-holdings",
        "unfinished",
        "inflight",
        "ambiguous",
        "clock",
        "halt",
    ],
)
def test_bond_exit_rechecks_at_dispatch(bond_actor, change: str) -> None:
    """
    Reject a previously eligible request after ownership, settlement or time changes.
    """
    from nautilus_mcp.paper_bonds import BondClose

    actor = bond_actor
    actor.poll(None)
    version = actor.mailbox.latest().bond_exit.version

    request = BondClose(
        position_version=version,
        limit_price="99.05",
        expire_time_ns=str(time.time_ns() + 30_000_000_000),
    )

    actor.mailbox.commands.put((request, time.time_ns()))
    _change_bond_state(actor, change)
    actor.poll(None)
    assert actor.outcome in {"changed", "busy", "restricted"}
    actor.target.close_position.assert_not_called()
    actor.target.close_position_limit.assert_not_called()
    opportunity = actor.mailbox.latest().bond_exit
    if change == "different-cycle":
        assert opportunity.version != version
    elif change != "clock":
        assert opportunity is None


@pytest.mark.parametrize("change", ["settlement_ns", "fee_bound_nanos", "accrued_nanos", "missing"])
def test_bond_exit_requires_current_settlement(bond_actor, change: str) -> None:
    """
    Expiry cannot exceed settlement and the queued version binds settlement economics.
    """
    from nautilus_mcp.paper_bonds import BondClose

    actor = bond_actor
    preview = actor.target.portfolio.bond_order_requirements
    terms = preview.return_value
    terms.settlement_ns = actor.stop_at_ns - 10_000_000_000
    actor.poll(None)
    offer = actor.mailbox.latest().bond_exit
    assert offer.latest_expiry_ns == offer.settlement_ns == str(terms.settlement_ns)

    request = BondClose(
        position_version=offer.version,
        limit_price="99.05",
        expire_time_ns=offer.latest_expiry_ns,
    )

    now = time.time_ns()
    assert request.matches(offer, now)
    late = request.model_copy(update={"expire_time_ns": str(terms.settlement_ns + 1)})
    assert not late.matches(offer, now)
    actor.mailbox.commands.put((request, now))

    if change == "missing":
        preview.return_value = None
    else:
        setattr(terms, change, getattr(terms, change) + 1)
    actor.poll(None)
    assert actor.outcome == "changed"
    actor.target.close_position_limit.assert_not_called()


async def _close_paper_bond(
    server: FastMCP,
    deployment: str,
    expiry: int,
    units: int | None,
) -> None:
    async with create_connected_server_and_client_session(server) as client:
        report = await client.call_tool("reports.strategy", {})
        assert report.structuredContent is not None
        opportunity = report.structuredContent["sample"]["bond_exit"]
        assert opportunity["units"] == "10"
        assert Decimal(opportunity["fee_bound_rub"]) == Decimal("0.30")
        assert Decimal(opportunity["accrued_rub"]) == Decimal(20)
        assert int(opportunity["settlement_ns"]) == expiry + 30_000_000_000
        result = await client.call_tool(
            "positions.close",
            {
                "deployment_id": deployment,
                "position_version": opportunity["version"],
                "idempotency_key": "settled-exit",
                **({"units": units} if units is not None else {}),
                "limit_price": "99.00",
                "expire_time_ns": str(expiry),
            },
        )
        assert not result.isError, result


def _paper_bond_replay(share_definition: dict, base: int, board: str = "TQCB") -> tuple[Bond, str]:
    row = {key: value for key, value in share_definition.items() if key != "shareType"} | {
        "ticker": "RU000A105RF6",
        "isin": "RU000A105RF6",
        "classCode": board,
        "bondType": "BOND_TYPE_UNSPECIFIED",
        "nominal": {"currency": "rub", "units": "500"},
        "placementDate": "1970-01-01T00:00:00.000000001Z",
        "maturityDate": "2099-01-01T00:00:00Z",
    }
    provider = TBankInstrumentProvider.from_listings(json.dumps([["bond", row]]), base)
    key = provider.id_by_uid(share_definition["uid"])
    bond = provider.load_reference(key, json.dumps({"instrument": row}), base + 1)
    assert isinstance(bond, Bond)

    config = {
        "schema": "nautilus-bond-strategy-replay/v1",
        "dataset": "paper-bond",
        "strategy_id": "Passive-001",
        "client_id": "MOEX",
        "book_type": "L1_MBP",
        "opening": {"currency": "RUB", "amount_nanos": 10_000_000_000_000},
        "terms": json.loads(provider.bond_terms_json),
        "order_fee": {"currency": "RUB", "amount_nanos": 300_000_000},
        "fee_available_at": base,
        "fee_source_sha256": "a" * 64,
        "max_depth_age_ns": 2_000_000_000,
        "settlements": [
            {
                "instrument": str(key),
                "terms_id": row["uid"],
                "trade_at": base + second * 1_000_000_000,
                "settlement_at": base + (10 if second <= 2 else 90) * 1_000_000_000,
                "available_at": base,
                "accrual_source_sha256": "b" * 64,
                "accrued_per_bond": "2",
            }
            for second in (1, 2, 13, 14)
        ],
    }

    return bond, json.dumps(config)


@pytest.mark.parametrize("units", [None, 5])
def test_paper_bond_gtd_exit_through_native_strategy(
    units: int | None,
    share_definition: dict,
    tmp_path: Path,
) -> None:
    """
    Settle a purchase, close it from MCP and reconcile both dirty cash flows.
    """
    from nautilus_mcp.paper import _observe

    base = time.time_ns()
    second = 1_000_000_000
    listing = share_definition if units is None else share_definition | {"lot": 5}
    bond, config = _paper_bond_replay(listing, base)
    server, deployment, path = _paper_server(tmp_path, bond.id)
    actor = PaperActor()
    actor.instrument = bond.id
    actor.stop_at_ns = base + 80 * second
    actor.handle = Mock(is_running=True, is_stopping=False, trading_state=TradingState.ACTIVE)
    expiry = base + 60 * second

    class Passive(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(bond.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == base + second:
                self.submit_order(
                    self.order_factory.limit(
                        bond.id,
                        OrderSide.BUY,
                        Quantity.from_str("10"),
                        Price.from_str("98.00"),
                        time_in_force=TimeInForce.GTD,
                        expire_time=base + 9 * second,
                    ),
                    client_id=ClientId("MOEX"),
                )
            elif quote.ts_init == base + 13 * second:
                actor.poll(None)
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
                asyncio.run(_close_paper_bond(server, deployment, expiry, units))
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
                actor.poll(None)

    owner = Passive(StrategyConfig(strategy_id=StrategyId("Passive-001"), order_id_tag="001"))
    actor.target = owner
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_bond_strategy_replay_json(config, bond)
        engine.add_actor(actor)
        engine.add_strategy(owner)
        engine.add_data(
            [
                QuoteTick(
                    bond.id,
                    Price.from_str("97.99" if offset <= 2 else "99.00"),
                    Price.from_str("98.00" if offset <= 2 else "99.01"),
                    Quantity.from_str("10"),
                    Quantity.from_str("10"),
                    base + offset * second,
                    base + offset * second,
                )
                for offset in (1, 2, 13, 14)
            ],
        )
        engine.run(start=base, end=base + 91 * second)
        assert actor.outcome == "close_requested"
        orders = owner.cache.orders(strategy_id=owner.strategy_id)
        assert len(orders) == 2
        (sale,) = (order for order in orders if order.is_sell)
        assert sale.is_reduce_only
        assert sale.filled_qty == Quantity.from_str(str(units or 10))
        assert sale.time_in_force == TimeInForce.GTD
        assert sale.expire_time == expiry
        wallet = owner.cache.account(AccountId("MOEX-001"))
        assert wallet is not None

        if units is None:
            assert owner.portfolio.is_completely_net_flat()
            assert wallet.balance_total(Currency.from_str("RUB")) == Money.from_str("10049.40 RUB")
        else:
            assert owner.portfolio.available_bond_quantity(bond.id, AccountId("MOEX-001")) == 5
            assert wallet.balance_total(Currency.from_str("RUB")) == Money.from_str("7564.40 RUB")
    finally:
        engine.dispose()


async def _buy_paper_bond(server: FastMCP, deployment: str) -> None:
    async with create_connected_server_and_client_session(server) as client:
        response = await client.call_tool("reports.strategy", {})
        assert response.structuredContent is not None
        window = response.structuredContent["sample"]["entry"]
        assert Decimal(window["bond"]["cash_rub"]) == Decimal("4920.30")
        assert Decimal(window["bond"]["accrued_rub"]) == Decimal(20)
        args = {"deployment_id": deployment, "idempotency_key": "issue"}
        order = {"version": window["version"], "units": 10, "limit_price": "98.00"}
        for change in [{"units": 20}, {"limit_price": "98.01"}, {"limit_price": "97.99"}]:
            result = await client.call_tool("orders.limit", args | {"order": order | change})
            assert result.isError
        bracket = order | {"stop_price": "97.00", "profit_price": "99.00"}
        assert (await client.call_tool("orders.linked", args | {"order": bracket})).isError
        result = await client.call_tool("orders.limit", args | {"order": order})
        assert not result.isError


@pytest.mark.parametrize("board", ["TQOB", "TQCB"])
@pytest.mark.parametrize(
    "revision",
    ["same", "accrual", "gap", "stop", "over_budget", "halt", "expiry"],
)
def test_directed_bond_rechecks_reservation(
    share_definition: dict,
    tmp_path: Path,
    board: str,
    revision: str,
) -> None:
    """
    Reject late accrual changes and reconcile the native GTD purchase at settlement.
    """
    from nautilus_mcp.entries import BondWindow
    from nautilus_mcp.entries import DirectedCash
    from nautilus_mcp.entries import DirectedConfig
    from nautilus_mcp.entries import EntryProfile
    from nautilus_mcp.paper import _observe

    base = time.time_ns()
    second = 1_000_000_000
    bond, config = _paper_bond_replay(share_definition, base, board)
    server, deployment, path = _paper_server(tmp_path, bond.id)
    actor = PaperActor()
    actor.instrument = bond.id
    actor.stop_at_ns = base + 80 * second
    actor.handle = Mock(is_running=True, is_stopping=False, trading_state=TradingState.ACTIVE)

    profile = EntryProfile(
        instrument_id=str(bond.id),
        starting_cash_rub="10000.00",
        max_order_rub="5000.00",
        max_position_units=10,
        max_loss_rub="5000.00",
        max_entries=1,
        open_ns=base,
        close_ns=base + 9 * second,
        bond=BondWindow(fee_rub="0.30", stop_at_ns=base + 80 * second),
    )

    replay = json.loads(config)
    template = replay["settlements"][0]
    # The control timer samples at 250 ms intervals. A missed publication
    # invalidates the version even if the next quote is unchanged.
    revised_accrual = {"accrual": "2.1", "over_budget": "10"}.get(revision, "2")
    replay["settlements"] = [
        template
        | {
            "trade_at": base + offset * second,
            "accrued_per_bond": accrued,
        }
        for offset, accrued in enumerate(
            ("10", "2", revised_accrual, "2"),
            start=1,
        )
    ]

    if revision != "gap":
        replay["settlements"].extend(
            template | {"trade_at": base + 2 * second + step * 250_000_000} for step in (1, 2, 3)
        )
    observed = []

    class Passive(DirectedCash):
        def on_quote(self, quote: QuoteTick) -> None:
            def requirements(account: str, side: OrderSide, units: str):
                return self.portfolio.bond_order_requirements(
                    bond.id,
                    AccountId(account),
                    self.strategy_id,
                    side,
                    Quantity.from_str(units),
                    quote.ask_price,
                )

            if quote.ts_init == base + second:
                assert self.entry_window() is None
                assert requirements("MOEX-002", OrderSide.BUY, "10") is None
                assert requirements("MOEX-001", OrderSide.BUY, "1") is None
                sale = requirements("MOEX-001", OrderSide.SELL, "10")
                assert sale is not None
                assert sale.cash_required_nanos == 300_000_000
                assert sale.title_required == Decimal(10)
                assert sale.dirty_nanos == 5000 * 10**9
                observed.append("over budget")
            elif quote.ts_init == base + 2 * second:
                assert self.entry_window() is not None
                actor.poll(None)
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
                asyncio.run(_buy_paper_bond(server, deployment))
                observed.append("queued")
            elif quote.ts_init == base + 3 * second:
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
                if revision == "halt":
                    actor.mailbox.restricted.set()
                actor.poll(None)
                observed.append("revalidated")

    owner = Passive(
        DirectedConfig(
            profile=profile,
            strategy_id=StrategyId("Passive-001"),
            order_id_tag="001",
        ),
    )

    actor.target = owner
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_bond_strategy_replay_json(json.dumps(replay), bond)
        engine.add_actor(actor)
        engine.add_strategy(owner)
        engine.add_data(
            [
                QuoteTick(
                    bond.id,
                    Price.from_str("97.99"),
                    Price.from_str("98.01" if revision == "expiry" and offset == 4 else "98.00"),
                    Quantity.from_str("10"),
                    Quantity.from_str("10"),
                    base + offset * second,
                    base + offset * second,
                )
                for offset in (1, 2, 3, 4)
                if revision != "stop" or offset < 4
            ],
        )
        end = 4 if revision == "stop" else 11
        engine.run(start=base, end=base + end * second)
        assert observed == ["over budget", "queued", "revalidated"]
        orders = owner.cache.orders(strategy_id=owner.strategy_id)
        wallet = owner.cache.account(AccountId("MOEX-001"))
        assert wallet is not None

        if revision in {"stop", "expiry"}:
            assert actor.outcome == "submit_requested"
            (order,) = orders
            expected = OrderStatus.CANCELED if revision == "stop" else OrderStatus.EXPIRED
            assert order.status == expected
            assert order.filled_qty == Quantity.from_str("0")
            assert owner.portfolio.is_completely_net_flat()
            assert wallet.balance_free(Currency.from_str("RUB")) == Money.from_str("10000 RUB")
        elif revision != "same":
            assert actor.outcome == ("restricted" if revision == "halt" else "changed")
            assert not orders
            assert owner.remaining == 1
            assert wallet.balance_total(Currency.from_str("RUB")) == Money.from_str("10000 RUB")
        else:
            assert actor.outcome == "submit_requested"
            (order,) = orders
            assert order.filled_qty == Quantity.from_str("10")
            assert order.time_in_force == TimeInForce.GTD
            assert order.expire_time == profile.close_ns
            assert wallet.balance_total(Currency.from_str("RUB")) == Money.from_str("5079.70 RUB")
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("instrument", "stop_at_ns"),
    [
        ("SBER-TQBR.MOEX", 30),
        ("SU26238RMFS4-TQOB.MOEX", None),
        ("RU000A105RF6-TQCB.MOEX", None),
        ("RU000A105RF6-TQCB.MOEX", 20),
        ("SU26238RMFS4-TQOB.MOEX", 19),
    ],
)
def test_directed_profile_rejects_mismatched_settlement_window(
    instrument: str,
    stop_at_ns: int | None,
) -> None:
    """
    Reject a board mismatch or a worker deadline before delivery can occur.
    """
    from nautilus_mcp.entries import BondWindow
    from nautilus_mcp.entries import EntryProfile

    bond = BondWindow(fee_rub="0.30", stop_at_ns=stop_at_ns) if stop_at_ns else None
    with pytest.raises(ValueError, match=r"bond window|delivery window"):
        EntryProfile(
            instrument_id=instrument,
            starting_cash_rub="2000.00",
            max_order_rub="1000.00",
            max_position_units=1,
            max_loss_rub="1000.00",
            max_entries=1,
            open_ns=10,
            close_ns=20,
            bond=bond,
        )


@pytest.mark.asyncio
async def test_parallel_paper_control(tmp_path: Path) -> None:
    """
    Start and halt independent native workers without sharing idempotency records.
    """
    server = FastMCP("paper")
    register_paper(server, tmp_path)
    async with create_connected_server_and_client_session(server) as client:
        with ProcessPoolExecutor(max_workers=2, mp_context=get_context("spawn")) as pool:
            tasks = [
                asyncio.get_running_loop().run_in_executor(pool, _worker, tmp_path)
                for _ in range(2)
            ]

            async def wait_phases(phases: list[str]) -> list[dict]:
                async with asyncio.timeout(11):
                    while True:
                        reply = await client.call_tool("node.list", {})
                        if not reply.isError:
                            rows = reply.structuredContent["result"]
                            if [item["phase"] for item in rows] == phases:
                                return rows
                        await asyncio.sleep(0.1)

            rows = await wait_phases(["ready", "ready"])
            ids = [r["deployment_id"] for r in rows]
            assert len(set(ids)) == 2
            assert (await client.call_tool("node.status", {})).isError
            for key in ids:
                res = await client.call_tool(
                    "strategy.start",
                    {"deployment_id": key, "idempotency_key": "go"},
                )
                assert not res.isError
            await wait_phases(["running", "running"])
            assert not (
                await client.call_tool(
                    "node.stop",
                    {"deployment_id": ids[0], "idempotency_key": "stop"},
                )
            ).isError
            await wait_phases(["stopped", "running"])
            sibling = await client.call_tool("node.status", {"deployment_id": ids[1]})
            assert sibling.structuredContent["phase"] == "running"
            assert not (
                await client.call_tool(
                    "node.stop",
                    {"deployment_id": ids[1], "idempotency_key": "stop"},
                )
            ).isError
            assert all(await asyncio.gather(*tasks))
            await wait_phases(["stopped", "stopped"])


async def _submit_single_future(server: FastMCP, deployment: str) -> None:
    async with create_connected_server_and_client_session(server) as client:
        sample = (await client.call_tool("reports.strategy", {})).structuredContent["sample"]
        assert Decimal(sample["futures"]["buy_rub"]) == Decimal("961.97")
        assert Decimal(sample["futures"]["sell_rub"]) == Decimal("965.63")
        window = sample["entry"]
        assert window["futures"] == sample["futures"]
        order = {"version": window["version"], "units": 1, "limit_price": "9455.1"}
        args = {"deployment_id": deployment, "idempotency_key": "future"}

        for change in ({"units": 2}, {"limit_price": "9455.0"}):
            assert (
                await client.call_tool("orders.limit", args | {"order": order | change})
            ).isError
        response = await client.call_tool("orders.limit", args | {"order": order})
        assert not response.isError, response.content


async def _close_single_future(server: FastMCP, deployment: str) -> None:
    async with create_connected_server_and_client_session(server) as client:
        sample = (await client.call_tool("reports.strategy", {})).structuredContent["sample"]
        assert sample["position"]["signed_units"] == "1"
        assert sample["futures"]["initial_rub"] == "961.97"
        assert sample["futures"]["free_rub"] == "299033.30"
        result = await client.call_tool(
            "positions.close",
            {
                "deployment_id": deployment,
                "idempotency_key": "exit",
                "position_version": sample["position"]["version"],
                "limit_price": "9455.0",
                "units": 1,
            },
        )
        assert not result.isError, result.content


@pytest.mark.parametrize(
    "case",
    [
        "fill",
        "exit",
        "stale",
        "insufficient",
        "no_status",
        "missing",
        "multiplier",
        "paused",
        "stale_quote",
        "no_limit",
    ],
)
def test_directed_future(tmp_path: Path, case: str) -> None:
    """
    Run native margin admission, simulated fills and collateral accounting via MCP.
    """
    from nautilus_mcp.entries import DirectedConfig
    from nautilus_mcp.entries import EntryProfile
    from nautilus_mcp.paper import _observe
    from nautilus_mcp.paper_futures import DirectedFuture

    from nautilus_trader.model import AssetClass
    from nautilus_trader.model import FuturesContract
    from nautilus_trader.model import InstrumentStatus
    from nautilus_trader.model import MarketStatusAction
    from nautilus_trader.model import Symbol

    base = 1_700_000_000_000_000_000
    key = InstrumentId.from_str("GLDRUBF-SPBFUT.MOEX")
    rub = Currency.from_str("RUB")

    info = {
        "nautilus.futures_margin_per_lot.v1": {
            "instrument": str(key),
            "currency": "RUB",
            "lot_size": "1",
            "buy": "310000" if case == "insufficient" else "961.97",
            "sell": "965.63",
        },
    }

    one = Quantity.from_int(1)
    received = base - (121_000_000_000 if case == "stale" else 0)

    item = FuturesContract(
        key,
        Symbol("GLDRUBF"),
        AssetClass.COMMODITY,
        "GLD",
        base - 600_000_000_000,
        base + 600_000_000_000,
        rub,
        1,
        Price.from_str("0.1"),
        Quantity.from_int(2 if case == "multiplier" else 1),
        one,
        received,
        received,
        info={} if case == "missing" else info,
    )

    actor = PaperActor()
    server, deployment, path = _paper_server(tmp_path, key)

    profile = EntryProfile(
        instrument_id=str(key),
        starting_cash_rub="300000",
        max_loss_rub="15000",
        max_order_rub="15000",
        max_position_units=1,
        max_entries=1,
        open_ns=base,
        close_ns=base + 5_000_000_000,
    )

    windows = []

    class Probe(DirectedFuture):
        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == base + 1_000_000_000:
                windows.append(self.entry_window())

                if case in {"fill", "exit"}:
                    _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
                    asyncio.run(_submit_single_future(server, deployment))
                    _observe(path, deployment, "running", "ACTIVE", actor.mailbox)

            if case == "exit" and quote.ts_init == base + 3_000_000_000:
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)
                asyncio.run(_close_single_future(server, deployment))
                _observe(path, deployment, "running", "ACTIVE", actor.mailbox)

    owner = Probe(DirectedConfig(profile=profile))
    actor.target = owner
    actor.instrument = key
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=key.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=rub,
            starting_balances=[Money.from_str("300000 RUB")],
            fee_model=MakerTakerFeeModel(
                maker_rate=Decimal("0.0005"),
                taker_rate=Decimal("0.0005"),
            ),
        )
        engine.add_instrument(item)
        engine.add_actor(actor)
        engine.add_strategy(owner)
        if case != "no_status":
            engine.add_data(
                [
                    InstrumentStatus(
                        key,
                        MarketStatusAction.TRADING
                        if case != "paused"
                        else MarketStatusAction.PAUSE,
                        base,
                        base,
                        is_trading=case != "paused",
                        trading_event=InstrumentStatus.order_entry_event(
                            limit=case != "no_limit",
                            market=True,
                        ),
                    ),
                ],
            )
        engine.add_data(
            [
                QuoteTick(
                    key,
                    Price.from_str("9455.0"),
                    Price.from_str("9455.1"),
                    one,
                    one,
                    ts - (8_000_000_000 if case == "stale_quote" else 0),
                    ts,
                )
                for ts in (
                    base + 1,
                    base + 1_000_000_000,
                    base + 2_000_000_000,
                    base + 3_000_000_000,
                    base + 4_000_000_000,
                )
            ],
        )
        engine.run()
        assert len(windows) == 1

        if case == "fill":
            (order,) = engine.cache.orders()
            assert order.status == OrderStatus.FILLED, order.events()
            assert order.time_in_force == TimeInForce.IOC
            account = engine.cache.account_for_venue(key.venue)
            assert account.initial_margin(key).as_decimal() == Decimal("961.97")
            assert account.balance_free(rub).as_decimal() == Decimal("299033.30")
            assert account.balance_total(rub).as_decimal() == Decimal("299995.27")
            assert engine.cache.positions_open_count() == 1
        elif case == "exit":
            assert engine.cache.orders_total_count() == 2
            assert engine.cache.positions_open_count() == 0
            assert engine.cache.positions_closed_count() == 1
            account = engine.cache.account_for_venue(key.venue)
            assert account.total_initial_margin(rub).as_decimal() == 0
            assert account.balance_free(rub).as_decimal() == Decimal("299990.44")
        else:
            assert windows == [None]
            assert engine.cache.orders_total_count() == 0
    finally:
        engine.dispose()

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
Exercise the native live journal using isolated local run files.
"""

import asyncio
import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest

from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.backtest import BacktestNode
from nautilus_trader.backtest import BacktestRunConfig
from nautilus_trader.common import Environment
from nautilus_trader.core import UUID4
from nautilus_trader.live import DataClientConfig
from nautilus_trader.live import EventStoreConfig
from nautilus_trader.live import LiveExecutionEngineConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.live import LiveNodeBuilder
from nautilus_trader.live import LiveNodeConfig
from nautilus_trader.live.clients import DataClientFactory
from nautilus_trader.live.clients import MarketDataClient
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import MarketStatusAction
from nautilus_trader.model import Venue
from nautilus_trader.testkit.functions import eventually
from tests.unit.common.actor import LifecycleProbeStrategy


@pytest.mark.parametrize("run_id", ["", " ", "..", "../foreign", "other\\run", "D:run"])
def test_replay_id_must_identify_one_local_run(run_id: str) -> None:
    """
    Reject directory traversal before touching the filesystem.
    """
    with pytest.raises(ValueError, match="replay_from_run_id"):
        EventStoreConfig("journal", replay_from_run_id=run_id)


def test_event_store_requires_stable_instance_and_replay_load(tmp_path: Path) -> None:
    """
    Validate instance identity and load settings through both entry points.
    """
    assert LiveNodeConfig().event_store is None
    with pytest.raises(ValueError, match="base_dir"):
        EventStoreConfig("")
    with pytest.raises(ValueError, match="instance_id"):
        LiveNodeConfig(event_store=EventStoreConfig(str(tmp_path)))

    replay = EventStoreConfig(str(tmp_path), replay_from_run_id="previous")
    with pytest.raises(ValueError, match="load_state"):
        LiveNodeConfig(instance_id=UUID4(), event_store=replay, load_state=False)

    config = LiveNodeConfig(instance_id=UUID4(), event_store=replay)
    assert config.load_state
    assert config.event_store.base_dir == str(tmp_path)
    assert config.event_store.replay_from_run_id == "previous"
    with pytest.raises(RuntimeError, match="load_state"):
        LiveNodeBuilder.from_config("REPLAY", config).with_load_state(False).build()


def _crash_after_run_started(tmp_path: Path, instance: UUID4) -> Path:
    script = dedent("""
        import os
        import sys

        from nautilus_trader.common import DataActor, Environment
        from nautilus_trader.core import UUID4
        from nautilus_trader.live import EventStoreConfig, LiveExecutionEngineConfig, LiveNode, LiveNodeConfig

        class Crash(DataActor):
            def on_start(self):
                os._exit(73)

        config = LiveNodeConfig(
            environment=Environment.SANDBOX,
            instance_id=UUID4.from_str(sys.argv[2]),
            exec_engine=LiveExecutionEngineConfig(reconciliation=False),
            event_store=EventStoreConfig(sys.argv[1]),
        )
        node = LiveNode.build("RECOVERY", config)
        node.add_actor(Crash())
        node.run()
        """)
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path), str(instance)],
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 73, result.stderr
    (journal,) = (tmp_path / str(instance)).glob("*.redb")
    return journal


@pytest.mark.asyncio
async def test_offline_replay_seals_crash_without_starting_strategy(tmp_path: Path) -> None:
    """
    Recover a crashed child process without activating the trading strategy.
    """
    instance = UUID4()
    journal = await asyncio.to_thread(_crash_after_run_started, tmp_path, instance)

    config = LiveNodeConfig(
        environment=Environment.SANDBOX,
        instance_id=instance,
        event_store=EventStoreConfig(str(tmp_path), replay_from_run_id=journal.stem),
        delay_post_stop_secs=0,
    )

    LifecycleProbeStrategy.reset()
    node = LiveNodeBuilder.from_config("RECOVERY", config).build()
    try:
        node.add_strategy(LifecycleProbeStrategy())
        assert node.event_store_parent_run_id == journal.stem
        assert node.event_store_run_id is None
        assert not node.is_event_store_replay
        async with asyncio.timeout(10):
            await node.run_async()
        assert node.is_event_store_replay
        assert node.event_store_run_id is not None
        assert node.event_store_run_id != journal.stem
        assert LifecycleProbeStrategy.started == 0
    finally:
        node.dispose()
    del node
    assert len(list(journal.parent.glob("*.redb"))) == 2

    # Inspecting a crash must not acknowledge recovery on behalf of the trading node.
    trading = LiveNode.build(
        "RECOVERY",
        LiveNodeConfig(
            environment=Environment.SANDBOX,
            instance_id=instance,
            event_store=EventStoreConfig(str(tmp_path)),
        ),
    )
    try:
        assert trading.event_store_parent_run_id == journal.stem
    finally:
        trading.dispose()


@pytest.mark.asyncio
async def test_crashed_offline_inspection_preserves_trading_parent(tmp_path: Path) -> None:
    """
    A second process dies after loading the journal but before sealing its child.
    """
    instance = UUID4()
    journal = await asyncio.to_thread(_crash_after_run_started, tmp_path, instance)
    script = dedent("""
        import asyncio
        import os
        import sys

        from nautilus_trader.common import Environment
        from nautilus_trader.core import UUID4
        from nautilus_trader.live import EventStoreConfig, LiveNode, LiveNodeConfig

        async def inspect():
            config = LiveNodeConfig(
                environment=Environment.SANDBOX,
                instance_id=UUID4.from_str(sys.argv[2]),
                event_store=EventStoreConfig(sys.argv[1], replay_from_run_id=sys.argv[3]),
            )
            node = LiveNode.build("INSPECTION", config)
            await node.run_async()
            if node.is_event_store_replay and node.event_store_run_id != sys.argv[3]:
                os._exit(74)

        asyncio.run(inspect())
        """)
    result = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", script, str(tmp_path), str(instance), journal.stem],
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 74, result.stderr
    assert len(list(journal.parent.glob("*.redb"))) == 2

    config = LiveNodeConfig(
        environment=Environment.SANDBOX,
        instance_id=instance,
        event_store=EventStoreConfig(str(tmp_path)),
    )

    for _ in range(2):
        node = LiveNode.build("RECOVERY", config)
        try:
            assert node.event_store_parent_run_id == journal.stem
        finally:
            node.dispose()
        del node


@pytest.mark.asyncio
async def test_missing_recovered_parent_stops_startup_before_strategy(tmp_path: Path) -> None:
    """
    A missing predecessor must stop normal startup before any strategy runs.
    """
    instance = UUID4()
    journal = await asyncio.to_thread(_crash_after_run_started, tmp_path, instance)

    config = LiveNodeConfig(
        environment=Environment.SANDBOX,
        instance_id=instance,
        exec_engine=LiveExecutionEngineConfig(reconciliation=False),
        event_store=EventStoreConfig(str(tmp_path)),
        delay_post_stop_secs=0,
    )

    LifecycleProbeStrategy.reset()
    node = LiveNode.build("RECOVERY", config)
    try:
        node.add_strategy(LifecycleProbeStrategy())
        assert node.event_store_parent_run_id == journal.stem
        await asyncio.to_thread(journal.replace, tmp_path / "unavailable.redb")
        async with asyncio.timeout(10):
            with pytest.raises(RuntimeError, match="restore cache"):
                await node.run_async()
        assert LifecycleProbeStrategy.started == 0
        assert not node.is_running
    finally:
        node.dispose()


@pytest.mark.asyncio
async def test_live_restart_recovers_then_seals_without_reusing_parent(tmp_path: Path) -> None:
    """
    A normal restart starts the strategy once and clean shutdown ends the chain.
    """
    instance = UUID4()
    journal = await asyncio.to_thread(_crash_after_run_started, tmp_path, instance)

    config = LiveNodeConfig(
        environment=Environment.SANDBOX,
        instance_id=instance,
        exec_engine=LiveExecutionEngineConfig(reconciliation=False),
        event_store=EventStoreConfig(str(tmp_path)),
        delay_post_stop_secs=0,
    )

    LifecycleProbeStrategy.reset()
    node = LiveNode.build("RECOVERY", config)
    try:
        assert node.event_store_parent_run_id == journal.stem
        node.add_strategy(LifecycleProbeStrategy())
        handle = node.handle()
        task = asyncio.create_task(node.run_async())
        try:
            await eventually(lambda: handle.is_running or task.done(), timeout_secs=10)
        finally:
            handle.stop()
            async with asyncio.timeout(10):
                await task
        assert LifecycleProbeStrategy.started == 1
        assert not node.is_event_store_replay
        assert node.event_store_run_id is None
    finally:
        node.dispose()
    del node
    next_node = LiveNode.build("RECOVERY", config)
    try:
        assert next_node.event_store_parent_run_id is None
    finally:
        next_node.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", [False, True])
async def test_moex_status_gap_survives_offline_replay(tmp_path: Path, missing: bool) -> None:
    """
    Replay the status published by the data engine without reconnecting the feed.
    """
    instance = UUID4()
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")

    restricted = InstrumentId.from_str("SBMX-TQBR.MOEX")

    limit_only = InstrumentStatus(
        restricted,
        MarketStatusAction.TRADING,
        15,
        15,
        is_trading=True,
        trading_event=InstrumentStatus.order_entry_event(limit=True, market=False),
    )

    indication = InstrumentStatus(restricted, MarketStatusAction.NEW_PRICE_INDICATION, 16, 16)

    loss = InstrumentStatus(
        instrument,
        MarketStatusAction.NONE,
        20,
        25,
        reason="STATUS_UNAVAILABLE",
    )

    connections = []

    class StatusClient(MarketDataClient):
        async def _connect(self):
            connections.append("connect")
            self._handle_data(limit_only)
            self._handle_data(indication)
            self._handle_data(loss)

        async def _disconnect(self):
            connections.append("disconnect")

    class StatusFactory(DataClientFactory):
        @staticmethod
        def create(**kwargs: object) -> object:
            return StatusClient(**kwargs, venue=Venue("MOEX"))

    def build(run_id: str | None) -> LiveNode:
        config = LiveNodeConfig(
            environment=Environment.SANDBOX,
            instance_id=instance,
            event_store=EventStoreConfig(str(tmp_path), replay_from_run_id=run_id),
            exec_engine=LiveExecutionEngineConfig(reconciliation=False),
            delay_post_stop_secs=0,
        )

        return (
            LiveNodeBuilder.from_config("MOEX", config)
            .add_data_client("MOEX", StatusFactory, DataClientConfig())
            .build()
        )

    node = build(None)
    try:
        handle = node.handle()
        cache = node.cache
        task = asyncio.create_task(node.run_async())
        try:
            await eventually(lambda: cache.has_trading_status_gap(instrument), timeout_secs=5)
            assert cache.order_entry_permissions(restricted) == (True, False)
            assert cache.continuous_trading_session(restricted) == (True, 15, 15)
        finally:
            handle.stop()
            async with asyncio.timeout(10):
                await task
    finally:
        node.dispose()
    del node
    (journal,) = (tmp_path / str(instance)).glob("*.redb")
    replay = build("missing" if missing else journal.stem)
    try:
        async with asyncio.timeout(10):
            await replay.run_async()
        assert replay.is_event_store_replay is not missing
        assert replay.cache.has_trading_status_gap(instrument) is not missing
        assert replay.cache.instrument_status_count(instrument) == (0 if missing else 1)
        assert replay.cache.continuous_trading_session(restricted) == (
            None if missing else (True, 15, 15)
        )
        assert replay.cache.order_entry_permissions(restricted) == (
            None if missing else (True, False)
        )
    finally:
        replay.dispose()
    assert connections == ["connect", "disconnect"]

    if not missing:
        _check_backtest_node_status(instance, journal, instrument, restricted)


def _check_backtest_node_status(
    instance: UUID4,
    journal: Path,
    instrument: InstrumentId,
    restricted: InstrumentId | None = None,
) -> None:
    config = BacktestRunConfig(
        id="MOEX",
        venues=[],
        data=[],
        engine=BacktestEngineConfig(
            instance_id=instance,
            event_store=EventStoreConfig(
                str(journal.parent.parent),
                replay_from_run_id=journal.stem,
            ),
            run_analysis=False,
        ),
        dispose_on_completion=False,
        raise_exception=True,
    )

    node = BacktestNode([config])
    try:
        assert len(node.run()) == 1
        assert node.get_engine_cache("MOEX").has_trading_status_gap(instrument)
        assert node.get_engine_cache("MOEX").instrument_status_count(instrument) == 1
        if restricted is not None:
            cache = node.get_engine_cache("MOEX")
            assert (
                cache.instrument_status(restricted).action
                == MarketStatusAction.NEW_PRICE_INDICATION
            )
            assert cache.order_entry_permissions(restricted) == (True, False)
            assert cache.continuous_trading_session(restricted) == (True, 15, 15)
        child = node.get_event_store_run_id("MOEX")
        assert child
        assert child != journal.stem
    finally:
        node.dispose()


@pytest.mark.parametrize("streaming", [False, True])
def test_backtest_journal_restart_and_node_replay(tmp_path: Path, streaming: bool) -> None:
    """
    A closed simulation is readable before disposal and keeps its identity across reset.
    """
    instance = UUID4()
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")

    loss = InstrumentStatus(
        instrument,
        MarketStatusAction.NONE,
        20,
        25,
        reason="STATUS_UNAVAILABLE",
    )

    config = BacktestEngineConfig(
        instance_id=instance,
        event_store=EventStoreConfig(str(tmp_path)),
        run_analysis=False,
    )

    assert config.event_store.base_dir == str(tmp_path)
    engine = BacktestEngine(config)
    try:
        engine.add_data([loss], validate=False)
        engine.run(streaming=streaming)
        journal_id = engine.event_store_run_id
        assert journal_id

        if streaming:
            engine.end()
        assert engine.event_store_run_id == journal_id
        assert engine.cache.has_trading_status_gap(instrument)
        engine.reset()
        assert engine.event_store_run_id is None
        engine.run()
        assert engine.event_store_run_id != journal_id
    finally:
        engine.dispose()

    _check_backtest_node_status(
        instance,
        tmp_path / str(instance) / f"{journal_id}.redb",
        instrument,
    )


def test_backtest_journal_rejects_missing_source_and_mixed_data(tmp_path: Path) -> None:
    """
    Explicit inspection must never silently start a simulation.
    """
    with pytest.raises(ValueError, match="instance_id"):
        BacktestEngineConfig(event_store=EventStoreConfig(str(tmp_path)))
    with pytest.raises(ValueError, match="load_state"):
        BacktestEngineConfig(
            event_store=EventStoreConfig(str(tmp_path), replay_from_run_id="missing"),
            instance_id=UUID4(),
            load_state=False,
        )

    engine = BacktestEngine(
        BacktestEngineConfig(
            instance_id=UUID4(),
            event_store=EventStoreConfig(str(tmp_path), replay_from_run_id="missing"),
            run_analysis=False,
        ),
    )

    try:
        with pytest.raises(RuntimeError, match="event-store replay did not start"):
            engine.run()
        assert engine.run_id is None
        assert engine.event_store_run_id is None

        status = InstrumentStatus(
            InstrumentId.from_str("SBER-TQBR.MOEX"),
            MarketStatusAction.TRADING,
            1,
            1,
        )

        engine.add_data([status], validate=False)
        with pytest.raises(RuntimeError, match="cannot include"):
            engine.run()
        assert not engine.is_event_store_replay
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_backtest_cannot_acknowledge_a_live_crash(tmp_path: Path) -> None:
    """
    A simulation sharing the directory is inspectable but never a trading parent.
    """
    instance = UUID4()
    source = await asyncio.to_thread(_crash_after_run_started, tmp_path, instance)
    store = EventStoreConfig(str(tmp_path))
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")

    loss = InstrumentStatus(
        instrument,
        MarketStatusAction.NONE,
        20,
        25,
        reason="STATUS_UNAVAILABLE",
    )

    engine = BacktestEngine(
        BacktestEngineConfig(instance_id=instance, event_store=store, run_analysis=False),
    )

    try:
        engine.add_data([loss], validate=False)
        engine.run()
        simulation = engine.event_store_run_id
        assert simulation is not None
    finally:
        engine.dispose()

    replay = LiveNode.build(
        "INSPECT",
        LiveNodeConfig(
            environment=Environment.SANDBOX,
            instance_id=instance,
            event_store=EventStoreConfig(str(tmp_path), replay_from_run_id=simulation),
        ),
    )
    try:
        async with asyncio.timeout(10):
            await replay.run_async()
        assert replay.is_event_store_replay
        assert replay.cache.has_trading_status_gap(instrument)
    finally:
        replay.dispose()
    del replay

    trading = LiveNode.build(
        "TRADING",
        LiveNodeConfig(
            environment=Environment.SANDBOX,
            instance_id=instance,
            event_store=store,
            exec_engine=LiveExecutionEngineConfig(reconciliation=False),
            delay_post_stop_secs=0,
        ),
    )
    try:
        assert trading.event_store_parent_run_id == source.stem
        handle = trading.handle()
        cache = trading.cache
        task = asyncio.create_task(trading.run_async())
        try:
            await eventually(lambda: handle.is_running or task.done(), timeout_secs=10)
            assert handle.is_running
            assert not cache.has_trading_status_gap(instrument)
            assert cache.instrument_status_count(instrument) == 0
        finally:
            handle.stop()
            async with asyncio.timeout(10):
                await task
    finally:
        trading.dispose()


@pytest.mark.skipif(
    sys.platform != "linux",
    reason="Uses Linux file size limits for journal writes",
)
def test_live_journal_write_failure_stops_and_disconnects(tmp_path: Path) -> None:
    """
    Fail real journal I/O after startup without changing the test runner's file limits.
    """
    script = dedent("""
        import asyncio
        import resource
        import signal
        import sys

        from nautilus_trader.common import Environment
        from nautilus_trader.core import UUID4
        from nautilus_trader.live import (
            DataClientConfig, EventStoreConfig, LiveExecutionEngineConfig, LiveNodeBuilder,
            LiveNodeConfig,
        )
        from nautilus_trader.live.clients import DataClientFactory, MarketDataClient
        from nautilus_trader.model import InstrumentId, InstrumentStatus, MarketStatusAction, Venue

        connected = []

        class StatusClient(MarketDataClient):
            async def _connect(self):
                connected.append(self)

            async def _disconnect(self):
                connected.remove(self)

        class StatusFactory(DataClientFactory):
            @staticmethod
            def create(**kwargs):
                return StatusClient(**kwargs, venue=Venue("MOEX"))

        async def main():
            config = LiveNodeConfig(
                environment=Environment.SANDBOX,
                instance_id=UUID4(),
                event_store=EventStoreConfig(sys.argv[1]),
                exec_engine=LiveExecutionEngineConfig(reconciliation=False),
                delay_post_stop_secs=0,
            )
            node = (
                LiveNodeBuilder.from_config("MOEX", config)
                .add_data_client("MOEX", StatusFactory, DataClientConfig())
                .build()
            )
            handle = node.handle()
            task = asyncio.create_task(node.run_async())
            async with asyncio.timeout(10):
                while not handle.is_running and not task.done():
                    await asyncio.sleep(0.01)
            assert handle.is_running
            status = InstrumentStatus(
                InstrumentId.from_str("SBER-TQBR.MOEX"), MarketStatusAction.NONE, 20, 25,
                reason="STATUS_UNAVAILABLE",
            )
            limit = resource.getrlimit(resource.RLIMIT_FSIZE)
            signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
            resource.setrlimit(resource.RLIMIT_FSIZE, (1, limit[1]))
            try:
                connected[0]._handle_data(status)
                async with asyncio.timeout(10):
                    await task
            except RuntimeError as e:
                assert "event store halted" in str(e), e
            else:
                raise AssertionError("LiveNode completed successfully after journal failure")
            finally:
                resource.setrlimit(resource.RLIMIT_FSIZE, limit)

            assert not handle.is_running
            assert not connected
            node.dispose()

        asyncio.run(main())
        """)
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)],
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.asyncio
async def test_second_process_cannot_start_same_trading_journal(tmp_path: Path) -> None:
    """
    Hold ownership across the full run and release it on a clean stop.
    """
    instance = UUID4()

    config = LiveNodeConfig(
        environment=Environment.SANDBOX,
        instance_id=instance,
        exec_engine=LiveExecutionEngineConfig(reconciliation=False),
        event_store=EventStoreConfig(str(tmp_path)),
        delay_post_stop_secs=0,
    )

    contender = dedent("""
        import os
        import sys

        from nautilus_trader.common import DataActor, Environment
        from nautilus_trader.core import UUID4
        from nautilus_trader.live import EventStoreConfig, LiveExecutionEngineConfig, LiveNode, LiveNodeConfig

        class UnexpectedStart(DataActor):
            def on_start(self):
                os._exit(73)

        config = LiveNodeConfig(
            environment=Environment.SANDBOX,
            instance_id=UUID4.from_str(sys.argv[2]),
            exec_engine=LiveExecutionEngineConfig(reconciliation=False),
            event_store=EventStoreConfig(sys.argv[1]),
            delay_post_stop_secs=0,
        )
        node = LiveNode.build("CONTENDER", config)
        node.add_actor(UnexpectedStart())
        try:
            node.run()
        except RuntimeError as e:
            assert "cannot lock trading journal" in str(e), e
        else:
            raise AssertionError("second trading writer was admitted")
        finally:
            node.dispose()
        """)
    node = LiveNode.build("OWNER", config)
    try:
        handle = node.handle()
        task = asyncio.create_task(node.run_async())
        try:
            await eventually(lambda: handle.is_running or task.done(), timeout_secs=10)
            assert handle.is_running
            result = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-c", contender, str(tmp_path), str(instance)],
                capture_output=True,
                timeout=20,
                check=False,
            )
            assert result.returncode == 0, result.stderr
            assert handle.is_running
            assert len(list((tmp_path / str(instance)).glob("*.redb"))) == 1
        finally:
            handle.stop()
            async with asyncio.timeout(10):
                await task
    finally:
        node.dispose()
    del node
    restarted = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", contender, str(tmp_path), str(instance)],
        capture_output=True,
        timeout=20,
        check=False,
    )
    assert restarted.returncode == 73, restarted.stderr
    recovered = LiveNode.build("RECOVERED", config)
    try:
        assert recovered.event_store_parent_run_id is not None
    finally:
        recovered.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", ["unreadable", "renamed", "skip_restore", "wrong_environment"])
async def test_unsafe_trading_restart_cannot_start_strategy(tmp_path: Path, damage: str) -> None:
    """
    Reject ambiguous recovery before opening a child journal or starting a strategy.
    """
    instance = UUID4()
    journal = await asyncio.to_thread(_crash_after_run_started, tmp_path, instance)
    if damage == "unreadable":
        journal.write_bytes(b"damaged journal")
    elif damage == "renamed":
        journal = journal.rename(journal.with_name("misplaced.redb"))

    config = LiveNodeConfig(
        environment=Environment.LIVE if damage == "wrong_environment" else Environment.SANDBOX,
        instance_id=instance,
        exec_engine=LiveExecutionEngineConfig(reconciliation=False),
        event_store=EventStoreConfig(str(tmp_path)),
        load_state=damage != "skip_restore",
        delay_post_stop_secs=0,
    )

    LifecycleProbeStrategy.reset()
    node = LiveNode.build("RECOVERY", config)
    try:
        node.add_strategy(LifecycleProbeStrategy())
        reason = {
            "skip_restore": "requires load_state",
            "wrong_environment": "trading environment mismatch",
        }.get(damage, "cannot verify trading journal")
        async with asyncio.timeout(10):
            with pytest.raises(RuntimeError, match=reason):
                await node.run_async()
        assert not node.is_running
        assert LifecycleProbeStrategy.started == 0
        assert list(journal.parent.glob("*.redb")) == [journal]
    finally:
        node.dispose()

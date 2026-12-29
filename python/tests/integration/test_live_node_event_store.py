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
"""Exercise the native live journal using isolated local run files."""

import asyncio
import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest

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
    """Reject directory traversal before touching the filesystem."""
    with pytest.raises(ValueError, match="replay_from_run_id"):
        EventStoreConfig("journal", replay_from_run_id=run_id)


def test_event_store_requires_stable_instance_and_replay_load(tmp_path: Path) -> None:
    """Validate instance identity and load settings through both entry points."""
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
    """Recover a crashed child process without activating the trading strategy."""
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
    """A second process dies after loading the journal but before sealing its child."""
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
    """A missing predecessor must stop normal startup before any strategy runs."""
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
    """A normal restart starts the strategy once and clean shutdown ends the chain."""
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
    """Replay the status published by the data engine without reconnecting the feed."""
    instance = UUID4()
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    loss = InstrumentStatus(
        instrument, MarketStatusAction.NONE, 20, 25, reason="STATUS_UNAVAILABLE"
    )
    connections = []

    class StatusClient(MarketDataClient):
        async def _connect(self):
            connections.append("connect")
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
    finally:
        replay.dispose()
    assert connections == ["connect", "disconnect"]

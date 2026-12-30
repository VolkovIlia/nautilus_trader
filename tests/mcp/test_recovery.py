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
Exercise native crash recovery with broker connections disabled.
"""

import json
import subprocess
import sys
from pathlib import Path
from textwrap import dedent
from unittest.mock import Mock
from uuid import uuid4

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp._recover import _verify_fills
from nautilus_mcp.recovery import _compare
from nautilus_mcp.recovery import _Projection
from nautilus_mcp.recovery import register_recovery


def _record(
    root: Path,
    *,
    crash: bool,
    trade: bool = False,
    hedging: bool = False,
    expiration: str | None = None,
) -> Path:
    script = dedent("""
        import asyncio
        import os
        import sys

        from decimal import Decimal

        from nautilus_trader.adapters.sandbox import (
            SandboxExecutionClientConfig, SandboxExecutionClientFactory,
        )
        from nautilus_trader.common import Environment
        from nautilus_trader.config import ExecutionClientConfig
        from nautilus_trader.core import UUID4
        from nautilus_trader.execution import MakerTakerFeeModel
        from nautilus_trader.live import (
            DataClientConfig, EventStoreConfig, InstrumentResponse, LiveExecutionEngineConfig,
            LiveNodeBuilder, LiveNodeConfig,
        )
        from nautilus_trader.live.clients import (
            DataClientFactory, MarketDataClient, ExecutionClient, ExecutionClientFactory,
        )
        from nautilus_trader.model import (
            AccountBalance, AccountId, AccountType, Currency, Equity, InstrumentId, InstrumentStatus,
            MarketStatusAction, Money, OmsType, OrderSide, Price, Quantity, QuoteTick,
            Symbol, TraderId, Venue,
        )
        from nautilus_trader.trading import Strategy

        expiry = sys.argv[6]
        account = AccountId("TBANK_SANDBOX-test" if expiry else "MOEX-SANDBOX-001")
        instrument = InstrumentId.from_str("SR280CM7-SPBOPT.MOEX" if expiry else "SBER-TQBR.MOEX")
        restricted = InstrumentId.from_str("SBMX-TQBR.MOEX")

        class Client(MarketDataClient):
            async def _connect(self):
                definition = Equity(
                    restricted, Symbol("SBMX"), Currency.from_str("RUB"), 2,
                    Price.from_str("0.01"), 10, 10, lot_size=Quantity.from_str("1"),
                )
                self._handle_instrument(definition)
                if sys.argv[5] == "hedging":
                    self._handle_response(InstrumentResponse(
                        self.client_id, restricted, definition, UUID4(), 11,
                    ))
                self._handle_data(QuoteTick(
                    restricted, Price.from_str("10.00"), Price.from_str("10.01"),
                    Quantity.from_str("100"), Quantity.from_str("100"), 13, 13,
                ))
                self._handle_data(InstrumentStatus(
                    restricted, MarketStatusAction.TRADING, 15, 15, is_trading=True,
                    trading_event=InstrumentStatus.order_entry_event(limit=True, market=False),
                ))
                self._handle_data(InstrumentStatus(
                    instrument, MarketStatusAction.NONE, 20, 25, reason="STATUS_UNAVAILABLE",
                ))

            async def _disconnect(self):
                pass

        class Factory(DataClientFactory):
            @staticmethod
            def create(**kwargs):
                return Client(**kwargs, venue=Venue("MOEX"))

        class Clearing(ExecutionClient):
            async def _connect(self):
                cash = Money.from_str("100 RUB")
                self.generate_account_state(
                    [AccountBalance(cash, Money.from_str("0 RUB"), cash)],
                    [], True, 30,
                    info={"tbank.lifecycle.v1": {"operation:private": {
                        "instrument_id": str(instrument), "closed_quantity": "2",
                        "amount_nanos": expiry, "ts_event": 24,
                        "type": "OPERATION_TYPE_OPTION_EXPIRATION",
                    }}},
                )

            async def _disconnect(self):
                pass

        class ClearingFactory(ExecutionClientFactory):
            @staticmethod
            def create(**kwargs):
                return Clearing(
                    **kwargs, venue=Venue("MOEX"), account_id=account,
                    account_type=AccountType.MARGIN, base_currency=Currency.from_str("RUB"),
                    oms_type=OmsType.NETTING,
                )

        class Passive(Strategy):
            def on_start(self):
                self.submit_order(self.order_factory.limit(
                    instrument_id=restricted, order_side=OrderSide.BUY,
                    quantity=Quantity.from_str("1"), price=Price.from_str("10.01"),
                ))

        async def record():
            config = LiveNodeConfig(
                environment=Environment.SANDBOX,
                trader_id=TraderId("RECOVERY-001"),
                instance_id=UUID4.from_str(sys.argv[2]),
                event_store=EventStoreConfig(sys.argv[1]),
                exec_engine=LiveExecutionEngineConfig(reconciliation=False),
                delay_post_stop_secs=0,
            )
            builder = LiveNodeBuilder.from_config("MOEX", config).add_data_client(
                "MOEX", Factory, DataClientConfig()
            )
            if expiry:
                node = builder.add_exec_client(
                    "TBANK_SANDBOX", ClearingFactory, ExecutionClientConfig(),
                ).build()
            else:
                node = builder.add_simulated_exec_client(
                    "MOEX", SandboxExecutionClientFactory(), SandboxExecutionClientConfig(
                        venue=Venue("MOEX"), use_position_ids=True,
                        oms_type=OmsType.HEDGING if sys.argv[5] == "hedging" else OmsType.NETTING,
                        starting_balances=[Money.from_str("5000 RUB")],
                        fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
                        base_currency=Currency.from_str("RUB"), account_type=AccountType.CASH,
                    ),
                ).build()
            if sys.argv[4] == "trade":
                node.add_strategy(Passive())
            handle = node.handle()
            cache = node.cache
            task = asyncio.create_task(node.run_async())
            async with asyncio.timeout(10):
                while (
                    not cache.has_trading_status_gap(instrument)
                    or not cache.account(account)
                ):
                    if task.done():
                        await task
                        raise RuntimeError("Node stopped")
                    await asyncio.sleep(0.01)
            if sys.argv[4] == "trade":
                async with asyncio.timeout(5):
                    while not cache.positions_open():
                        await asyncio.sleep(0.01)
                assert len(cache.orders()) == 1
                assert len(cache.positions_open()) == 1
            if sys.argv[3] == "crash":
                # The event-store writer commits asynchronously after cache publication
                await asyncio.sleep(0.3)
                os._exit(73)
            handle.stop()
            await task
            node.dispose()

        asyncio.run(record())
        """)
    instance = str(uuid4())
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            script,
            str(root),
            instance,
            "crash" if crash else "clean",
            "trade" if trade else "none",
            "hedging" if hedging else "netting",
            expiration or "",
        ],
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == (73 if crash else 0), result.stderr
    (journal,) = (root / instance).glob("*.redb")
    return journal


def _settings(root: Path, journal: Path, **overrides: object) -> Path:
    fields = {
        "base_dir": str(root),
        "trader_id": "RECOVERY-001",
        "instance_id": journal.parent.name,
        "run_id": journal.stem,
        "instruments": ["SBER-TQBR.MOEX", "SBMX-TQBR.MOEX"],
        "local": True,
        "accounts": ["MOEX-SANDBOX-001"],
    }

    settings = root / "runs.toml"
    content = "\n".join(
        f"{key} = {json.dumps(value)}" for key, value in (fields | overrides).items()
    )
    settings.write_text(f"[runs.demo]\n{content}\n", encoding="utf-8")
    return settings


def _contents(journal: Path) -> dict[str, bytes]:
    return {path.name: path.read_bytes() for path in journal.parent.iterdir()}


@pytest.mark.asyncio
@pytest.mark.parametrize("hedging", [True, False], ids=["hedging", "netting"])
async def test_crashed_run_replays_and_restarts_without_touching_source(
    tmp_path: Path,
    hedging: bool,
) -> None:
    """
    Recover a real crash on separate copies and verify market status gaps survive.
    """
    journal = _record(tmp_path, crash=True, trade=True, hedging=hedging)
    before = _contents(journal)
    server = FastMCP()
    allowed = register_recovery(server, _settings(tmp_path, journal))
    assert allowed() == ["demo"]
    assert allowed(expiry=True) == []

    expected = {
        "alias": "demo",
        "accounts": 1,
        "orders": 1,
        "open_orders": 0,
        "positions": 1,
        "open_positions": 1,
        "instruments": 2,
        "status_gaps": ["SBER-TQBR.MOEX"],
        "broker_checked": False,
        "trading_enabled": False,
    }

    async with create_connected_server_and_client_session(server) as session:
        for tool in ("node.recovery", "reconciliation.restart"):
            response = await session.call_tool(tool, {"alias": "demo"})
            assert not response.isError, response

            if tool == "reconciliation.restart":
                expected.update(matched=True, differences=[])
            assert response.structuredContent == expected
            assert _contents(journal) == before


@pytest.mark.asyncio
async def test_sealed_run_cannot_claim_automatic_recovery(tmp_path: Path) -> None:
    """
    A normally stopped session permits replay but cannot be the automatic parent.
    """
    journal = _record(tmp_path, crash=False)
    before = _contents(journal)
    server = FastMCP()
    register_recovery(server, _settings(tmp_path, journal))
    async with create_connected_server_and_client_session(server) as session:
        result = await session.call_tool("node.recovery", {"alias": "demo"})
        assert not result.isError, result
        denied = await session.call_tool("reconciliation.restart", {"alias": "demo"})
        assert denied.isError
        assert "Recovery snapshot unavailable" in str(denied)
        assert journal.stem not in str(denied)
        assert _contents(journal) == before


@pytest.mark.asyncio
async def test_recovery_rejects_missing_scope_and_invalid_snapshots(tmp_path: Path) -> None:
    """
    Refuse to report missing records, corrupt and absent journals.
    """
    journal = _record(tmp_path, crash=True)

    for overrides in [{"instruments": ["UNKNOWN.MOEX"]}, {"accounts": ["TBANK-999"]}]:
        server = FastMCP()
        register_recovery(server, _settings(tmp_path, journal, **overrides))
        async with create_connected_server_and_client_session(server) as session:
            result = await session.call_tool("node.recovery", {"alias": "demo"})
            assert result.isError
            assert "Recovery snapshot unavailable" in str(result)

    server = FastMCP()
    register_recovery(server, _settings(tmp_path, journal))
    async with create_connected_server_and_client_session(server) as session:
        journal.write_bytes(b"corrupt")

        for _ in range(2):
            result = await session.call_tool("node.recovery", {"alias": "demo"})
            assert result.isError
            assert "Recovery snapshot unavailable" in str(result)
            assert str(tmp_path) not in str(result)
            journal.unlink(missing_ok=True)


@pytest.mark.asyncio
async def test_stdio_cannot_select_remote_reader_or_path(tmp_path: Path) -> None:
    """
    Reject missing local grants without exposing private operator paths.
    """
    journal = tmp_path / str(uuid4()) / "1898720017249863650-abcdef12.redb"
    server = FastMCP()
    allowed = register_recovery(
        server,
        _settings(tmp_path, journal, local=False, readers=["alice"]),
    )
    assert allowed() == []
    async with create_connected_server_and_client_session(server) as session:
        for tool in ("node.recovery", "reconciliation.restart"):
            for name in ("demo", "unknown", "../demo"):
                denied = await session.call_tool(tool, {"alias": name})
                assert denied.isError
                assert str(tmp_path) not in str(denied)
                if name != "../demo":
                    assert "Recovery access required" in str(denied)


@pytest.mark.parametrize(
    "change",
    [
        {"run_id": "../run"},
        {"instance_id": "../instance"},
        {"base_dir": "."},
        {"instruments": ["SBER-TQBR.MOEX"] * 2},
        {"instruments": ["EURUSD.SIM"]},
        {"expiry": True},
        {"expiry": True, "accounts": []},
        {"expiry": True, "accounts": ["TBANK_PRODUCTION-test"]},
        {"expiry": True, "accounts": ["TBANK_SANDBOX-a", "TBANK_SANDBOX-b"]},
        {"local": False},
    ],
)
def test_invalid_recovery_settings_are_redacted(tmp_path: Path, change: dict) -> None:
    """
    Require a canonical run identity and explicit permission before discovery.
    """
    journal = tmp_path / str(uuid4()) / "1898720017249863650-abcdef12.redb"
    with pytest.raises(ValueError, match=r"^Invalid private recovery settings$"):
        register_recovery(FastMCP(), _settings(tmp_path, journal, **change))


@pytest.mark.asyncio
async def test_recovery_rejects_linked_journal(tmp_path: Path) -> None:
    """
    Refuse to inspect a journal linked outside the immutable snapshot.
    """
    journal = _record(tmp_path, crash=True)
    outside = tmp_path / "outside.redb"
    journal.rename(outside)
    try:
        journal.hardlink_to(outside)
    except OSError:
        pytest.skip("Filesystem does not permit hard links")
    server = FastMCP()
    register_recovery(server, _settings(tmp_path, journal))
    async with create_connected_server_and_client_session(server) as session:
        result = await session.call_tool("node.recovery", {"alias": "demo"})
        assert result.isError
        assert "Recovery snapshot unavailable" in str(result)


def test_recovery_rejects_order_without_position_evidence() -> None:
    """
    Reject a shared omission even if two replay paths would agree on zero positions.
    """
    from nautilus_trader.model import OrderFilled
    from nautilus_trader.model import Quantity

    order = Mock()
    order.filled_qty = Quantity.from_str("1")
    fill = Mock(spec=OrderFilled)
    order.events.return_value = [fill]
    with pytest.raises(ValueError, match="Incomplete position projection"):
        _verify_fills([order], [])


def test_recovery_requires_all_units_across_position_cycles() -> None:
    """
    Reject a missing flip leg even when both projections contain the same trade ID.
    """
    from copy import copy

    from nautilus_trader.model import OrderFilled
    from nautilus_trader.model import Quantity

    order = Mock()
    order.filled_qty = Quantity.from_str("3")
    fill = Mock(spec=OrderFilled)
    fill.last_qty = order.filled_qty
    order.events.return_value = [fill]
    closed, opened = Mock(), Mock()
    closing, opening = copy(fill), copy(fill)
    closing.last_qty = Quantity.from_str("1")
    opening.last_qty = Quantity.from_str("2")
    closed.events.return_value = [closing]
    opened.events.return_value = [opening]
    _verify_fills([order], [closed, opened])
    with pytest.raises(ValueError, match="Incomplete position projection"):
        _verify_fills([order], [opened])
    with pytest.raises(ValueError, match="Incomplete position projection"):
        _verify_fills([order], [closed, opened, opened])


def test_matching_counts_do_not_hide_changed_order_events() -> None:
    """
    Report the affected category without leaking digests.
    """
    replay = _Projection(
        instruments=1,
        status_gaps=[],
        accounts=1,
        orders=1,
        open_orders=0,
        positions=1,
        open_positions=1,
        checks={"orders": "prior-digest"},
    )

    automatic = replay.model_copy(update={"checks": {"orders": "changed-digest"}})
    result = _compare("demo", replay, automatic)
    assert not result.matched
    assert result.differences == ["orders"]
    assert "digest" not in result.model_dump_json()


@pytest.mark.asyncio
@pytest.mark.parametrize("payment", ["0", "10000000001"])
async def test_expiry_preserves_explicit_sandbox_cash(tmp_path: Path, payment: str) -> None:
    """
    Recover a reported expiration without exposing account or operation IDs.
    """
    journal = _record(tmp_path, crash=True, expiration=payment)
    before = _contents(journal)
    instrument_id = "SR280CM7-SPBOPT.MOEX"
    path = _settings(
        tmp_path,
        journal,
        instruments=[instrument_id],
        accounts=["TBANK_SANDBOX-test"],
        expiry=True,
    )
    server = FastMCP()
    access = register_recovery(server, path)
    assert access(expiry=True) == ["demo"]
    async with create_connected_server_and_client_session(server) as client:
        request = {"alias": "demo", "instrument_id": instrument_id}
        result = await client.call_tool("derivatives.expiry", request)
        assert not result.isError, result
        assert result.structuredContent == {
            **request,
            "source": "sandbox_account_event",
            "ts_event_ns": "24",
            "contracts": "2",
            "amount_rub_nanos": payment,
            "broker_checked": False,
        }
        missing = await client.call_tool(
            "derivatives.expiry",
            request | {"instrument_id": "OTHER.MOEX"},
        )
        assert missing.isError
        assert "No matching expiration posting" in str(missing)
        summary = await client.call_tool("node.recovery", {"alias": "demo"})
        assert not summary.isError
        assert "amount_rub_nanos" not in str(summary)
        assert "private" not in str(summary)
        assert _contents(journal) == before


def test_expiry_repeated_snapshots_require_consistent_operation_identity() -> None:
    """
    Reject conflicting cash or identifiers across cumulative sandbox snapshots.
    """
    from nautilus_mcp._recover import _expiries

    from nautilus_trader.core import UUID4
    from nautilus_trader.model import AccountBalance
    from nautilus_trader.model import AccountId
    from nautilus_trader.model import AccountState
    from nautilus_trader.model import AccountType
    from nautilus_trader.model import Currency
    from nautilus_trader.model import Money

    first = "SR280CM7-SPBOPT.MOEX"
    second = "SR290CM7-SPBOPT.MOEX"
    cash = Money.from_str("100 RUB")

    def snapshot(key: str, instrument: str, amount: str) -> AccountState:
        row = {
            "instrument_id": instrument,
            "closed_quantity": "2",
            "amount_nanos": amount,
            "ts_event": 24,
            "type": "OPERATION_TYPE_OPTION_EXPIRATION",
        }

        return AccountState(
            AccountId("TBANK_SANDBOX-test"),
            AccountType.MARGIN,
            [AccountBalance(cash, Money.from_str("0 RUB"), cash)],
            [],
            True,
            UUID4(),
            30,
            31,
            Currency.from_str("RUB"),
            {"tbank.lifecycle.v1": {f"operation:{key}": row}},
        )

    event = snapshot("a", first, "0")
    assert _expiries([event, snapshot("a", first, "0")], [first]) == _expiries([event], [first])
    with pytest.raises(ValueError, match="Invalid expiration scope"):
        _expiries([event], [second])
    with pytest.raises(ValueError, match="Invalid expiration scope"):
        _expiries([event, snapshot("a", second, "0")], [first, second])
    with pytest.raises(ValueError, match="Conflicting expiration"):
        _expiries([event, snapshot("a", first, "1")], [first])
    with pytest.raises(ValueError, match="Conflicting expiration"):
        _expiries([event, snapshot("b", first, "0")], [first])

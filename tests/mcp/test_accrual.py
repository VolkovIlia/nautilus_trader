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
Exercise native bond valuation through MCP with deterministic sandbox and ISS data.
"""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import accrual
from nautilus_mcp.server import Catalog
from nautilus_mcp.server import SandboxReads
from nautilus_mcp.server import _register_sandbox

from nautilus_trader.adapters.russian import MoexBondBoard
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import InstrumentId


CODE = "RU000A105RF6"
KEY = InstrumentId.from_str(f"{CODE}-TQCB.MOEX")

BOND = {
    "ticker": CODE,
    "isin": CODE,
    "classCode": "TQCB",
    "bondType": "BOND_TYPE_UNSPECIFIED",
    "nominal": {"currency": "rub", "units": "500"},
    "placementDate": "1970-01-01T00:00:00.000000001Z",
    "maturityDate": "1971-01-01T00:00:00Z",
    "minPriceIncrement": {"nano": 10_000_000},
    "uid": "bond",
    "positionUid": "position-uid",
    "realExchange": "REAL_EXCHANGE_MOEX",
    "exchange": "moex",
    "currency": "rub",
    "lot": 10,
}


def _snapshot(*, settlement: bool = False) -> dict:
    amount = {"units": "0"} if settlement else {"units": "2", "nano": 1}
    day = "1970-01-02" if settlement else "1970-01-01"
    row = BOND | {"aciValue": {"currency": "rub", **amount}}
    if settlement:
        row.update(amortizationFlag=True, initialNominal={"currency": "rub", "units": "1000"})

    return {
        "environment": "Sandbox",
        "uid": "bond",
        "started_at": 100,
        "reference_at": 101,
        "available_at": 102,
        "reference": {"instrument": row},
        "calendar": {
            "accruedInterests": [
                {"date": f"{day}T00:00:00Z", "nominal": {"units": "500"}, "value": amount},
            ],
        },
    }


@pytest.fixture
def feed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[FastMCP, Mock]:
    """
    Attach a native instrument provider to sandbox transport doubles.
    """
    monkeypatch.setattr(accrual, "time", SimpleNamespace(time_ns=lambda: 103))

    row = {
        "family": "Bonds",
        "uid": "bond",
        "ticker": CODE,
        "board": "TQCB",
        "figi": None,
        "native_id": str(KEY),
        "specification": {"isin": CODE, "position_uid": "position-uid"},
        "broker_lot": 10,
        "broker_tick": "0.01",
        "api_trade_available": True,
        "exact_native_grid": True,
    }

    invalid = row | {
        "uid": "invalid",
        "native_id": "OTHER-TQCB.MOEX",
        "ticker": "OTHER",
        "exact_native_grid": False,
    }
    share = row | {
        "uid": "share",
        "family": "Shares",
        "native_id": "SHARE-TQCB.MOEX",
        "ticker": "SHARE",
    }
    path = tmp_path / "catalog.jsonl"
    path.write_text("\n".join(map(json.dumps, [row, invalid, share])), encoding="utf-8")
    provider = TBankInstrumentProvider.from_listings(json.dumps([["bond", BOND]]), 100)
    broker = Mock(spec=TBankHistoryClient)
    broker.with_direct_lookups.return_value = broker
    broker.moex_instruments_by_uid = AsyncMock(return_value=provider)
    broker.bond_accrual_snapshot = AsyncMock(return_value=json.dumps(_snapshot()))
    server = FastMCP("sandbox")
    _register_sandbox(server, Catalog(path), sandbox=SandboxReads(market=broker))
    return server, broker


@pytest.mark.asyncio
async def test_daily_accrual_per_bond_preserves_one_nanoruble(feed: tuple[FastMCP, Mock]) -> None:
    """
    Distinguish the unit accrual from a full lot, and expose no broker payload.
    """
    server, broker = feed
    async with create_connected_server_and_client_session(server) as client:
        for tool in (await client.list_tools()).tools:
            assert tool.annotations is not None
            assert tool.annotations.readOnlyHint
            assert tool.annotations.openWorldHint
            assert tool.outputSchema

        result = await client.call_tool("instruments.accrual", {"uid": "bond"})
        data = accrual.Accrual.model_validate(result.structuredContent)
        assert data.instrument_id == str(KEY)
        assert data.accrued_per_bond_nanos == "2000000001"
        assert data.nominal_per_bond_nanos == "500000000000"
        assert data.lot_size == 10
        assert data.currency == "RUB"
        assert data.accrual_date == "1970-01-01"
        assert data.basis == "moscow_day"
        assert data.reference_at_ns == "101"
        assert data.available_at_ns == data.effective_at_ns == "102"
        assert len(data.source_sha256) == 64
        assert "position-uid" not in str(result.content)
        broker.moex_instruments_by_uid.assert_awaited_once_with(["bond"])
        broker.bond_accrual_snapshot.assert_awaited_once_with(
            broker.moex_instruments_by_uid.return_value,
            KEY,
            board=None,
        )


@pytest.mark.asyncio
async def test_reject_unknown_uid_family_grid_and_basis_before_network(
    feed: tuple[FastMCP, Mock],
) -> None:
    """
    Reject instruments outside the operator's bond selection before discovery.
    """
    server, broker = feed

    async with create_connected_server_and_client_session(server) as client:
        for uid in ["unknown", "invalid", "share"]:
            for tool in [
                "instruments.accrual",
                "instruments.accrual_sources",
                "corporate_actions.amortization",
                "corporate_actions.redemption",
            ]:
                assert (await client.call_tool(tool, {"uid": uid})).isError

        assert (
            await client.call_tool("instruments.accrual", {"uid": "bond", "basis": "invalid"})
        ).isError
        broker.with_direct_lookups.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    ["calendar", "uid", "production", "future", "grid", "position", "transport"],
)
async def test_inconsistent_observation_fails_without_exposing_provider_details(
    feed: tuple[FastMCP, Mock],
    failure: str,
) -> None:
    """
    Reject conflicting and stale evidence and sanitize transport errors.
    """
    server, broker = feed
    snapshot = _snapshot()
    if failure == "uid":
        snapshot["uid"] = "private-uid"
    elif failure == "production":
        snapshot["environment"] = "Production"
    elif failure == "future":
        snapshot["available_at"] = 104
    elif failure in {"grid", "position"}:
        change = (
            {"positionUid": "private-uid"}
            if failure == "position"
            else {"minPriceIncrement": {"nano": 20_000_000}}
        )
        row = BOND | change
        broker.moex_instruments_by_uid.return_value = TBankInstrumentProvider.from_listings(
            json.dumps([["bond", row]]),
            100,
        )
        snapshot["reference"]["instrument"].update(change)
    elif failure == "calendar":
        snapshot["calendar"]["accruedInterests"][0]["value"]["nano"] = 2
    else:
        broker.bond_accrual_snapshot.side_effect = RuntimeError("private-uid")

    broker.bond_accrual_snapshot.return_value = json.dumps(snapshot)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("instruments.accrual", {"uid": "bond"})
        assert result.isError
        assert "private-uid" not in str(result.content)
        assert "unavailable or inconsistent" in str(result.content)
        assert ("Accrual sources disagree" in str(result.content)) == (failure == "calendar")


def _board(*, split: bool = False, trailing: bool = False) -> MoexBondBoard:
    columns = [
        "SECID",
        "BOARDID",
        "ISIN",
        "SECTYPE",
        "LOTSIZE",
        "MINSTEP",
        "STATUS",
        "FACEVALUE",
        "FACEUNIT",
        "ACCRUEDINT",
        "SETTLEDATE",
        "CURRENCYID",
    ]

    listing = [CODE, "TQCB", CODE, "8", 10, 0.01, "A", 600, "SUR", 0, "1970-01-02", "SUR"]
    payload = json.dumps({"securities": {"columns": columns, "data": [listing]}}).encode()
    board = MoexBondBoard.from_response(payload, 80, "TQCB")
    schedule = [("1970-01-01", 40), ("1970-01-02", 10)]
    if split:
        schedule.extend([("1970-06-01", 10), ("1971-01-01", 40)])
    else:
        schedule.append(("1971-01-01", 50))

    if trailing:
        schedule.append(("1971-02-01", 0))
    payments = [
        [
            CODE,
            "example",
            10000,
            day,
            600,
            1000,
            "RUB",
            pct,
            pct * 10,
            pct * 10 if pct else None,
            "amortization",
            CODE,
            "TQCB",
        ]
        for day, pct in schedule
    ]

    columns = [
        "isin",
        "name",
        "issuevalue",
        "amortdate",
        "facevalue",
        "initialfacevalue",
        "faceunit",
        "valueprc",
        "value",
        "value_rub",
        "data_source",
        "secid",
        "primary_boardid",
    ]

    response = json.dumps({"amortizations": {"columns": columns, "data": payments}}).encode()
    return board.with_amortization(KEY, response, 90)


@pytest.mark.asyncio
async def test_accrual_sources_preserve_conflicts_and_reject_identity_drift(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Keep a one-nanoruble discrepancy visible without authorizing a trade.
    """
    server, broker = feed
    board = _board()
    iss = Mock()
    iss.bond_board = AsyncMock(return_value=board)
    monkeypatch.setattr(accrual, "MoexHistoryClient", Mock(return_value=iss))

    row = {
        "uid": "bond",
        "instrument_id": str(KEY),
        "lot": "10",
        "tick": "0.01",
        "settlement": "1970-01-02",
        "reference_rub": "2.000000001",
        "calendar_rub": "2",
        "iss_rub": "2",
        "available_at_ns": "102",
    }

    broker.compare_bond_accrual = AsyncMock(return_value=row)
    name = "instruments.accrual_sources"
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(name, {"uid": "bond"})
        data = accrual.AccrualSources.model_validate(result.structuredContent)
        assert not data.sources_agree
        assert not data.authorizes_trading
        assert data.reference_rub == "2.000000001"
        assert data.calendar_rub == data.iss_rub == "2"
        broker.compare_bond_accrual.assert_awaited_once_with(board, KEY)
        assert data.next_day is data.next_day_rub is data.reference_matches_next_day is None

        following = row | {"next_day": "1970-01-03", "next_day_rub": "2.000000001"}
        broker.compare_bond_accrual.return_value = following
        request = {"uid": "bond", "include_next_day": True}
        result = await client.call_tool(name, request)
        broker.compare_bond_accrual.assert_awaited_with(board, KEY, include_next_day=True)
        data = accrual.AccrualSources.model_validate(result.structuredContent)
        assert data.next_day == "1970-01-03"
        assert data.reference_matches_next_day
        assert data.next_day_rub == data.reference_rub
        assert not data.sources_agree
        assert not data.authorizes_trading

        for invalid in ({"next_day": "1970-01-04"}, {"next_day_rub": "-0.01"}):
            broker.compare_bond_accrual.return_value = following | invalid
            assert (await client.call_tool(name, request)).isError

        broker.compare_bond_accrual.return_value = following | {"next_day_rub": "2"}
        result = await client.call_tool(name, request)
        data = accrual.AccrualSources.model_validate(result.structuredContent)
        assert data.reference_matches_next_day is False
        assert not data.sources_agree
        assert not data.authorizes_trading

        broker.compare_bond_accrual.return_value = row | {"reference_rub": "2.00"}
        result = await client.call_tool(name, {"uid": "bond"})
        data = accrual.AccrualSources.model_validate(result.structuredContent)
        assert data.sources_agree
        assert not data.authorizes_trading

        for field in ("uid", "instrument_id", "lot", "tick", "available_at_ns"):
            broker.compare_bond_accrual.return_value = row | {field: "999"}
            assert (await client.call_tool(name, {"uid": "bond"})).isError

        broker.compare_bond_accrual.side_effect = RuntimeError("private diagnostics")
        failure = await client.call_tool(name, {"uid": "bond"})
        assert failure.isError
        assert "private diagnostics" not in str(failure.content)


@pytest.mark.asyncio
async def test_amortization_reconciles_principal_at_settlement(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Retain the principal reduction at Moscow midnight and exact settlement accrual.
    """
    server, broker = feed
    board = _board()
    iss = Mock()
    iss.bond_board = AsyncMock(return_value=board)
    monkeypatch.setattr(accrual, "MoexHistoryClient", Mock(return_value=iss))
    snapshot = _snapshot(settlement=True)
    row = snapshot["reference"]["instrument"]
    provider = TBankInstrumentProvider.from_listings(json.dumps([["bond", row]]), 100)
    broker.discover_bond_board = AsyncMock(return_value=(provider, board))
    broker.bond_accrual_snapshot.return_value = json.dumps(snapshot)

    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("corporate_actions.amortization", {"uid": "bond"})
        schedule = accrual.Amortization.model_validate(result.structuredContent)
        assert schedule.basis == "settlement"
        assert schedule.accrual_date == "1970-01-02"
        assert schedule.nominal_per_bond_nanos == "500000000000"
        assert schedule.accrued_per_bond_nanos == "0"
        first, second = schedule.intervals
        assert first.nominal_per_bond_rub == "600"
        assert second.nominal_per_bond_rub == "500"
        assert first.effective_to_ns == second.effective_from_ns == schedule.effective_at_ns
        iss.bond_board.assert_awaited_once_with("TQCB", instrument_ids=[KEY])
        broker.bond_accrual_snapshot.assert_awaited_once_with(provider, KEY, board=board)
        result = await client.call_tool(
            "instruments.accrual",
            {"uid": "bond", "basis": "settlement"},
        )
        assert result.structuredContent == schedule.model_dump(exclude={"intervals"})


@pytest.mark.asyncio
async def test_snapshot_age_limit(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Enforce the capture budget even if the source returns an old response immediately.
    """
    server, _ = feed
    clock = SimpleNamespace(time_ns=lambda: 100 + accrual.MAX_AGE_NS)
    monkeypatch.setattr(accrual, "time", clock)

    async with create_connected_server_and_client_session(server) as client:
        fresh = await client.call_tool("instruments.accrual", {"uid": "bond"})
        clock.time_ns = lambda: 101 + accrual.MAX_AGE_NS
        stale = await client.call_tool("instruments.accrual", {"uid": "bond"})

        assert not fresh.isError
        assert stale.isError


@pytest.mark.asyncio
async def test_bond_requests_share_one_inflight_limit(feed: tuple[FastMCP, Mock]) -> None:
    """
    Prevent overlapping broker and ISS calls and release the lock after a failure.
    """
    server, broker = feed
    started, release = asyncio.Event(), asyncio.Event()

    async def block(*_args: object, **_kwargs: object) -> None:
        started.set()
        await release.wait()
        raise TimeoutError("private diagnostic")

    broker.bond_accrual_snapshot.side_effect = block

    async with (
        asyncio.timeout(5),
        create_connected_server_and_client_session(server) as client,
    ):
        task = asyncio.create_task(client.call_tool("instruments.accrual", {"uid": "bond"}))
        await started.wait()
        try:
            for tool in ("market.last_price", "market.current_depth"):
                concurrent = await client.call_tool(tool, {"uid": "bond"})
                assert concurrent.isError
                assert "in progress" in str(concurrent.content)
            blocked = await client.call_tool("corporate_actions.amortization", {"uid": "bond"})
        finally:
            release.set()
        failed = await task
        assert blocked.isError
        assert "in progress" in str(blocked.content)
        assert failed.isError
        assert "private diagnostic" not in str(failed.content)
        broker.with_direct_lookups.assert_called_once()
        broker.bond_accrual_snapshot.side_effect = None
        assert not (await client.call_tool("instruments.accrual", {"uid": "bond"})).isError


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {},
        {"instrumentId": "private-uid"},
        {"operationType": "OA"},
        {"payOneBond": {"currency": "rub", "units": "500"}},
        {"eventDate": "1970-06-01T00:00:00Z"},
        {"payDate": "1971-01-01T00:00:00Z"},
        {"realPayDate": "1971-01-02T00:00:00Z"},
        {"defaultDate": "1971-01-02T00:00:00Z"},
        None,
    ],
)
async def test_redemption_requires_iss_and_final_broker_event(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
    change: dict | None,
) -> None:
    """
    Require a matching final payment even when principal and accrual reconcile.
    """
    server, broker = feed
    board = _board(split=True)
    iss = Mock()
    iss.bond_board = AsyncMock(return_value=board)
    monkeypatch.setattr(accrual, "MoexHistoryClient", Mock(return_value=iss))
    snapshot = _snapshot(settlement=True)
    row = snapshot["reference"]["instrument"]
    if change is not None:
        row["maturityDate"] = "1971-01-02T00:00:00Z"

        event = {
            "instrumentId": "bond",
            "eventType": "EVENT_TYPE_MTY",
            "operationType": "OM",
            "execution": "E",
            "eventDate": "1971-01-01T00:00:00Z",
            "payDate": row["maturityDate"],
            "payOneBond": {"currency": "rub", "units": "400"},
        }

        snapshot["redemption"] = {"events": [event | change]}
    provider = TBankInstrumentProvider.from_listings(json.dumps([["bond", row]]), 100)
    broker.discover_bond_board = AsyncMock(return_value=(provider, board))
    broker.bond_accrual_snapshot.return_value = json.dumps(snapshot)

    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("corporate_actions.redemption", {"uid": "bond"})
        if change != {}:
            assert result.isError
            assert result.structuredContent is None
            assert "private-uid" not in str(result.content)
            if change is None:
                assert "No verified final repayment event" in str(result.content)
            return
        assert not result.isError, result
        data = accrual.Redemption.model_validate(result.structuredContent)
        assert data.event_date == "1971-01-01"
        assert data.scheduled_payment_date == "1971-01-02"
        assert data.reference_maturity_date == "1971-01-02"
        assert data.currency == "RUB"
        assert data.scheduled_per_bond_nanos == "400000000000"
        assert data.settlement.nominal_per_bond_nanos == "500000000000"
        assert data.settlement.lot_size == 10
        assert data.settlement.basis == "settlement"
        assert not data.cash_receipt_verified
        broker.bond_accrual_snapshot.assert_awaited_once_with(provider, KEY, board=board)


@pytest.mark.asyncio
async def test_redemption_uses_last_verified_payment_before_placeholder(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Distinguish the final event and planned cash date from trailing ISS dates.
    """
    server, broker = feed
    board = _board(trailing=True)
    iss = Mock()
    iss.bond_board = AsyncMock(return_value=board)
    monkeypatch.setattr(accrual, "MoexHistoryClient", Mock(return_value=iss))
    snapshot = _snapshot(settlement=True)
    row = snapshot["reference"]["instrument"]
    row["maturityDate"] = "1971-02-01T00:00:00Z"
    events = [
        {
            "instrumentId": "bond",
            "eventType": "EVENT_TYPE_MTY",
            "operationType": operation,
            "execution": "E",
            "eventNumber": number,
            "eventDate": f"{day}T00:00:00Z",
            "payDate": f"{payment}T00:00:00Z",
            "payOneBond": {"currency": "rub", "units": units},
        }
        for number, day, payment, units, operation in [
            (3, "1970-01-01", "1970-01-01", "400", "OA"),
            (1, "1970-01-02", "1970-01-02", "100", "CA"),
            (2, "1971-01-01", "1971-01-02", "500", "CM"),
        ]
    ]
    snapshot["redemption"] = {"events": events}
    provider = TBankInstrumentProvider.from_listings(json.dumps([["bond", row]]), 100)
    broker.discover_bond_board = AsyncMock(return_value=(provider, board))
    broker.bond_accrual_snapshot.return_value = json.dumps(snapshot)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("corporate_actions.redemption", {"uid": "bond"})
        assert not result.isError, result
        data = accrual.Redemption.model_validate(result.structuredContent)
        assert data.event_date == "1971-01-01"
        assert data.scheduled_payment_date == "1971-01-02"
        assert data.reference_maturity_date == "1971-02-01"
        assert data.scheduled_per_bond_nanos == "500000000000"
        events.pop(0)
        broker.bond_accrual_snapshot.return_value = json.dumps(snapshot)
        incomplete = await client.call_tool("corporate_actions.redemption", {"uid": "bond"})
        assert incomplete.isError
        assert incomplete.structuredContent is None

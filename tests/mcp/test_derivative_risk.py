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
Exercise the sandbox derivative tools with native instruments and a stub broker.
"""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import derivative_risk
from nautilus_mcp.accounts import AccountFiles
from nautilus_mcp.accounts import InstrumentFiles
from nautilus_mcp.accounts import Source
from nautilus_mcp.derivative_risk import register_derivative_risk
from pydantic import SecretStr

from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.core import UUID4
from nautilus_trader.model import AccountBalance
from nautilus_trader.model import AccountId
from nautilus_trader.model import AccountState
from nautilus_trader.model import AccountType
from nautilus_trader.model import Currency
from nautilus_trader.model import Money
from nautilus_trader.model import OrderSide
from nautilus_trader.model import PositionSide
from nautilus_trader.model import PositionStatusReport
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity


FUTURE = {"uid": "future", "side": "SELL", "lots": 2, "price": "102.01"}
OPTION = {"uid": "option", "side": "BUY", "lots": 1, "price": "1.25"}
MARGIN = {"account": "paper", "order": FUTURE}
LIMITS = {"account": "paper", "orders": [FUTURE, OPTION]}
NOW = 1_800_000_000_000_000_001
FEE = Money.from_str_exact("0.000000001 RUB")
type Feed = tuple[FastMCP, Source, Mock]


def _inventory(root: Path) -> list[InstrumentFiles]:
    share = {
        "ticker": "SBER",
        "uid": "share",
        "positionUid": "share-pos",
        "shareType": "SHARE_TYPE_COMMON",
        "classCode": "TQBR",
        "realExchange": "REAL_EXCHANGE_MOEX",
        "exchange": "moex",
        "isin": "RU0009029540",
        "currency": "rub",
        "lot": 10,
        "minPriceIncrement": {"nano": 10_000_000},
    }

    contract = {k: v for k, v in share.items() if k != "shareType"} | {
        "lot": 1,
        "isin": "",
        "assetType": "TYPE_SECURITY",
        "basicAsset": "SBER",
        "basicAssetSize": {"units": "100"},
        "firstTradeDate": "1970-01-01T00:00:00.000000001Z",
        "expirationDate": "2038-01-01T00:00:00Z",
        "initialMarginOnBuy": {"currency": "rub", "units": "10"},
        "initialMarginOnSell": {"currency": "rub", "units": "15"},
    }
    future = contract | {
        "uid": "future",
        "positionUid": "future-pos",
        "ticker": "TESTF",
        "classCode": "SPBFUT",
        "futuresType": "DELIVERY_TYPE_PHYSICAL_DELIVERY",
        "minPriceIncrementAmount": {"nano": 10_000_000},
    }
    option = contract | {
        "uid": "option",
        "positionUid": "option-pos",
        "ticker": "OPT",
        "classCode": "SPBOPT",
        "paymentType": "OPTION_PAYMENT_TYPE_PREMIUM",
        "settlementType": "OPTION_EXECUTION_TYPE_CASH_SETTLEMENT",
        "settlementCurrency": "rub",
        "strikePrice": {"units": "270", "currency": "rub"},
        "direction": "OPTION_DIRECTION_PUT",
        "style": "OPTION_STYLE_EUROPEAN",
    }
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["future", future], ["option", option], ["share", share]]),
        100,
    )
    selection = json.loads(provider.snapshot_json())["selection"]
    terms = root / "terms.json"
    terms.write_text(json.dumps(selection["terms"]), encoding="utf-8")
    files = []

    for index, row in enumerate(selection["entries"]):
        manifest = root / f"{index}.json"
        manifest.write_text(json.dumps(row["manifest"]), encoding="utf-8")
        files.append(InstrumentFiles(manifest=manifest, terms=terms))
    return files


@pytest.fixture
def feed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Feed:
    """
    Expose a single authorized alias, with no broker connectivity.
    """
    token = tmp_path / "secret"
    token.write_text("test-only", encoding="utf-8")

    source = Source(
        AccountFiles(
            broker_account=SecretStr("private"),
            token_file=token,
            instruments=_inventory(tmp_path),
            readers=set(),
        ),
    )

    factory = Mock(spec=TBankHistoryClient)

    factory.return_value.futures_order_margin = AsyncMock(
        return_value=SimpleNamespace(
            commission=FEE,
            notional=Money.from_str_exact("204.02 RUB"),
            broker_notional=Money.from_str_exact("204.02 RUB"),
            reference_margin=Money.from_str_exact("30 RUB"),
            order_margin=Money.from_str_exact("31 RUB"),
            required_cash=Money.from_str_exact("31.000000001 RUB"),
        ),
    )

    factory.return_value.option_order_premium = AsyncMock(
        return_value=SimpleNamespace(
            commission=FEE,
            contract_premium=Money.from_str_exact("125 RUB"),
            broker_premium=Money.from_str_exact("125 RUB"),
            cash_flow=Money.from_str_exact("-125.000000001 RUB"),
        ),
    )

    factory.return_value.preview_derivative_orders = AsyncMock()
    monkeypatch.setattr(derivative_risk, "TBankHistoryClient", factory)
    monkeypatch.setattr(derivative_risk, "time", SimpleNamespace(time_ns=lambda: NOW))
    server = FastMCP()
    register_derivative_risk(server, {"paper": source, "hidden": source}, lambda: ["paper"])
    return server, source, factory


@pytest.mark.asyncio
async def test_margin_and_premium(feed: Feed) -> None:
    """
    Route the supplied limit by configured family and preserve signed money exactly.
    """
    server, _, factory = feed
    async with create_connected_server_and_client_session(server) as client:
        future = await client.call_tool("risk.margin", MARGIN)
        option = await client.call_tool("risk.margin", MARGIN | {"order": OPTION})

    for result in (future, option):
        assert result.structuredContent is not None
        row = result.structuredContent
        assert row["coverage_checked"] is row["reserved"] is row["submitted"] is False
        assert row["commission_rub"] == "0.000000001"
        assert "private" not in str(result)
        assert "test-only" not in str(result)
    assert future.structuredContent is not None
    assert option.structuredContent is not None
    assert future.structuredContent["order"]["price_unit"] == "exchange_points"
    assert future.structuredContent["futures_margin"]["required_cash_rub"] == "31.000000001"
    assert future.structuredContent["option_premium"] is None
    assert option.structuredContent["order"]["price_unit"] == "rub"
    assert option.structuredContent["option_premium"]["cash_flow_rub"] == "-125.000000001"
    assert option.structuredContent["futures_margin"] is None
    factory.assert_called_with("sandbox", "test-only", 12)
    call = factory.return_value.futures_order_margin.await_args
    assert call.args[1:] == (
        "private",
        call.args[0].id_by_uid("future"),
        OrderSide.SELL,
        2,
        Price.from_str("102.01"),
    )
    assert call.kwargs == {"max_age_ns": 30_000_000_000}
    factory.return_value.preview_derivative_orders.assert_not_awaited()


def _rows(provider, account, requests, *, max_age_ns):
    assert account == "private"
    assert max_age_ns == 30_000_000_000
    assert requests == [
        (provider.id_by_uid("future"), OrderSide.SELL, 2, Price.from_str("102.01")),
        (provider.id_by_uid("option"), OrderSide.BUY, 1, Price.from_str("1.25")),
    ]
    return [
        SimpleNamespace(
            account_id="TBANK_SANDBOX-private",
            instrument_id=key,
            side=side,
            lots=lots,
            position_units=0,
            projected_units=units,
            max_lots=3,
            commission=FEE,
            required_cash=Money.from_str_exact(required),
            remaining_cash=Money.from_str_exact(remaining),
            observed_at_ns=NOW,
            exchange_limit_orders=units > 0,
        )
        for (key, side, lots, _), (units, required, remaining) in zip(
            requests,
            [
                (-2, "31.000000001 RUB", "168.999999999 RUB"),
                (1, "125.000000001 RUB", "43.999999998 RUB"),
            ],
            strict=True,
        )
    ]


@pytest.mark.asyncio
async def test_shared_wallet(feed: Feed) -> None:
    """
    Keep a closed exchange distinct from shared account coverage.
    """
    server, _, factory = feed
    preview = factory.return_value.preview_derivative_orders
    preview.side_effect = _rows
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("risk.limits", LIMITS)
    preview.assert_awaited_once()
    assert result.structuredContent is not None
    row = result.structuredContent
    assert row["observed_at_ns"] == str(NOW)
    assert row["coverage_checked"]
    assert row["submitted"] is row["reserved"] is False
    future, option = row["orders"]
    assert future["projected_units"] == "-2"
    assert future["exchange_limit_orders"] is False
    assert option["exchange_limit_orders"] is True
    assert option["remaining_cash_rub"] == "43.999999998"
    assert "private" not in str(result)


@pytest.mark.asyncio
async def test_out_of_scope_and_locked_requests(feed: Feed) -> None:
    """
    Reject unauthorized, concurrent and malformed requests before broker construction.
    """
    server, source, factory = feed
    async with create_connected_server_and_client_session(server) as client:
        for override in [
            {"uid": "unknown"},
            {"uid": "share"},
            {"price": "0"},
            {"price": 1.25},
            {"lots": True},
            {"side": "SHORT"},
            {"account": "private"},
        ]:
            request = MARGIN | {"order": FUTURE | override}
            assert (await client.call_tool("risk.margin", request)).isError

        for batch in [[], [FUTURE, FUTURE], [OPTION, FUTURE | {"uid": "unknown"}], [FUTURE] * 9]:
            assert (await client.call_tool("risk.limits", LIMITS | {"orders": batch})).isError

        for name, args in [("risk.margin", MARGIN), ("risk.limits", LIMITS)]:
            assert (await client.call_tool(name, args | {"account": "hidden"})).isError
            async with source.lock:
                assert (await client.call_tool(name, args)).isError
    factory.assert_not_called()


@pytest.mark.asyncio
async def test_inconsistent_rows_and_redaction(feed: Feed) -> None:
    """
    Reject partial, stale or mismatched batches without leaking broker diagnostics.
    """
    server, source, factory = feed
    preview = factory.return_value.preview_derivative_orders
    preview.side_effect = _rows
    async with create_connected_server_and_client_session(server) as client:
        assert not (await client.call_tool("risk.limits", LIMITS)).isError
        rows = _rows(*preview.await_args.args, **preview.await_args.kwargs)
        preview.side_effect = None
        for result in [rows[:1], rows[::-1], []]:
            preview.return_value = result
            assert (await client.call_tool("risk.limits", LIMITS)).isError

        for override in [
            {"account_id": "TBANK_PRODUCTION-private"},
            {"observed_at_ns": NOW - 1},
            {"lots": 3},
            {"max_lots": 0},
            {"commission": Money.from_str_exact("100 USD")},
        ]:
            preview.return_value = [SimpleNamespace(**(vars(rows[0]) | override)), rows[1]]
            assert (await client.call_tool("risk.limits", LIMITS)).isError
        preview.side_effect = RuntimeError("private test-only broker error")
        error = await client.call_tool("risk.limits", LIMITS)
        assert error.isError
        assert "private" not in str(error)
        assert "test-only" not in str(error)
        assert not source.lock.locked()


@pytest.mark.asyncio
@pytest.mark.parametrize("elapsed", [-1, 30_000_000_001])
async def test_clock_window(feed: Feed, monkeypatch: pytest.MonkeyPatch, elapsed: int) -> None:
    """
    Fail closed on a backward clock step or an expired native estimate.
    """
    server, source, factory = feed
    clock = Mock(side_effect=[NOW, NOW + elapsed])
    monkeypatch.setattr(derivative_risk.time, "time_ns", clock)
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("risk.margin", MARGIN)
    factory.return_value.futures_order_margin.assert_awaited_once()
    assert result.isError
    assert not source.lock.locked()


def _derivative_state(
    provider: TBankInstrumentProvider,
    *,
    at: int = NOW,
    account: str = "TBANK_SANDBOX-private",
    held: bool = True,
) -> tuple[AccountState, list[PositionStatusReport]]:
    identity = AccountId(account)

    balance = AccountBalance(
        Money.from_str_exact("110.000000001 RUB"),
        Money.from_str_exact("10.000000001 RUB"),
        Money.from_str_exact("100 RUB"),
    )

    state = AccountState(
        identity,
        AccountType.MARGIN,
        [balance],
        [],
        True,
        UUID4(),
        at,
        at,
        Currency.from_str("RUB"),
    )

    reports = [
        PositionStatusReport(
            identity,
            provider.id_by_uid(uid),
            side,
            Quantity.from_int(units),
            at,
            at,
        )
        for uid, side, units in [
            ("future", PositionSide.SHORT if held else PositionSide.FLAT, 2 if held else 0),
            ("option", PositionSide.LONG, 1),
            ("share", PositionSide.FLAT, 0),
        ]
    ]
    return state, reports


@pytest.mark.asyncio
async def test_collateral_native_wallet(feed: Feed) -> None:
    """
    Preserve a signed short future and nonzero guarantee to the nanounit.
    """
    server, source, factory = feed
    provider, _ = derivative_risk._inventory(source)
    state, reports = _derivative_state(provider)
    read = AsyncMock(return_value=(state, reports))
    factory.return_value.derivative_account_state = read
    name = "reconciliation.collateral"
    args = {"account": "paper"}
    async with create_connected_server_and_client_session(server) as client:
        first = await client.call_tool(name, args)
        result = first.structuredContent
        assert result is not None
        assert "private" not in str(first)
        assert result["differences"] is None
        assert result["signed_units"] == {
            str(r.instrument_id): str(r.signed_decimal_qty) for r in reports
        }
        assert result["signed_units"][str(provider.id_by_uid("future"))] == "-2"
        wallet = result["wallet"]
        assert wallet["locked_rub"] == "10.000000001"
        assert result["portfolio_received_ns"] == result["reconciled_ns"] == str(NOW)

        for baseline, changed in [
            (wallet, []),
            (
                wallet | {"locked_rub": "10", "free_rub": "100.000000001"},
                ["locked_rub", "free_rub"],
            ),
            (wallet | {"total_rub": "111.000000001", "free_rub": "101"}, ["total_rub", "free_rub"]),
        ]:
            response = await client.call_tool(name, args | {"expected": baseline})
            assert response.structuredContent is not None
            assert response.structuredContent["differences"] == changed
        assert read.await_count == 4

        for override in [
            {"account": "hidden"},
            {"free_rub": "99"},
            {"locked_rub": "10.0000000001"},
            {"total_rub": 110.0},
        ]:
            assert (await client.call_tool(name, args | {"expected": wallet | override})).isError
        assert (await client.call_tool(name, {"account": "hidden"})).isError
        async with source.lock:
            assert (await client.call_tool(name, args)).isError
        assert read.await_count == 4


@pytest.mark.asyncio
async def test_collateral_rejects_mismatched_evidence(feed: Feed) -> None:
    """
    Reject stale times, missing reports, other accounts and unattributed guarantees.
    """
    server, source, factory = feed
    provider, _ = derivative_risk._inventory(source)
    state, reports = _derivative_state(provider)
    other, foreign = _derivative_state(provider, account="TBANK_PRODUCTION-private")
    read = AsyncMock()
    factory.return_value.derivative_account_state = read
    async with create_connected_server_and_client_session(server) as client:
        for response in [
            (other, foreign),
            (state, foreign),
            (state, reports[1:]),
            (state, reports + reports),
            _derivative_state(provider, at=NOW - 1),
            _derivative_state(provider, at=NOW + 1),
            _derivative_state(provider, held=False),
        ]:
            read.return_value = response
            assert (
                await client.call_tool("reconciliation.collateral", {"account": "paper"})
            ).isError
        read.side_effect = RuntimeError("private collateral conflict")
        result = await client.call_tool("reconciliation.collateral", {"account": "paper"})
        assert result.isError
        assert "private" not in str(result.content)


def _capabilities(source: Source) -> dict:
    provider, _ = derivative_risk._inventory(source)

    return {
        "account_id": "TBANK_SANDBOX-private",
        "environment": "Sandbox",
        "uid": "future",
        "instrument_id": str(provider.id_by_uid("future")),
        "instrument_class": "future",
        "lot_size": 1,
        "started_at": NOW,
        "reference_at": NOW,
        "limits_at": NOW,
        "received_at": NOW,
        "own_funds": {"buy": 0, "market_buy": None, "sell": 2},
        "margin": {"buy": 3, "market_buy": 1, "sell": 4},
        "short_enabled": False,
        "exchange_limit_orders": False,
        "exchange_market_orders": False,
        "buy_available": True,
        "sell_available": True,
        "api_trade_available": True,
        "full_access": True,
        "within_derivative_lifetime": True,
    }


@pytest.mark.asyncio
async def test_leverage_separates_limits_and_opening(feed: Feed) -> None:
    """
    Distinguish zero and unknown limits and avoid rounding the opening multiple.
    """
    server, source, factory = feed
    api = factory.return_value
    api.instrument_capabilities = AsyncMock(return_value=json.dumps(_capabilities(source)))
    api.futures_order_margin.return_value.opening_leverage_ratio = (204_020_000_000, 31_000_000_000)
    args = {"account": "paper", "uid": "future"}
    opening = {"side": "SELL", "lots": 2, "price": "102.01"}
    async with create_connected_server_and_client_session(server) as client:
        caps = await client.call_tool("risk.leverage", args)
        assert caps.structuredContent is not None
        row = caps.structuredContent
        assert row["own_funds"] == {"buy": "0", "market_buy": None, "sell": "2"}
        assert row["margin"] == {"buy": "3", "market_buy": "1", "sell": "4"}
        assert row["opening"] is None
        assert row["short_enabled"] is False
        assert row["exchange_limit_orders"] is False
        assert row["limits_ns"] == str(NOW)
        api.futures_order_margin.assert_not_awaited()
        observed = await client.call_tool("risk.leverage", args | {"opening": opening})
        assert observed.structuredContent is not None
        assert observed.structuredContent["opening"] == {
            "order": opening,
            "notional_rub_nanos": "204020000000",
            "collateral_rub_nanos": "31000000000",
            "commission_rub": "0.000000001",
            "required_cash_rub": "31.000000001",
        }
        assert "private" not in str(observed)
        api.futures_order_margin.assert_awaited_once()


@pytest.mark.asyncio
async def test_leverage_rejects_mismatched_capabilities(feed: Feed) -> None:
    """
    Bind the quote to the configured account and listing before estimating margin.
    """
    server, source, factory = feed
    api = factory.return_value
    caps = _capabilities(source)
    api.instrument_capabilities = AsyncMock()

    args = {
        "account": "paper",
        "uid": "future",
        "opening": {"side": "BUY", "lots": 1, "price": "102.01"},
    }

    async with create_connected_server_and_client_session(server) as client:
        assert (await client.call_tool("risk.leverage", args | {"account": "hidden"})).isError
        async with source.lock:
            assert (await client.call_tool("risk.leverage", args)).isError
        api.instrument_capabilities.assert_not_awaited()
        for change in [
            {"environment": "Production"},
            {"account_id": "TBANK_SANDBOX-other"},
            {"uid": "share"},
            {"instrument_class": "share"},
            {"instrument_id": "OTHER.MOEX"},
            {"limits_at": NOW - 1},
            {"received_at": NOW + 1},
            {"margin": caps["margin"] | {"buy": -1}},
            {"lot_size": 0},
        ]:
            api.instrument_capabilities.return_value = json.dumps(caps | change)
            result = await client.call_tool("risk.leverage", args)
            assert result.isError
            assert "private" not in str(result.content)
        api.futures_order_margin.assert_not_awaited()

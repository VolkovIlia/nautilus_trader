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
Check the sandbox preview boundary without issuing broker requests.
"""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import accounts
from nautilus_mcp import previews
from nautilus_mcp.accounts import register_accounts

from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import Money
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price


ORDER = {"uid": "share", "side": "BUY", "lots": 2, "price": "52.735"}
REQUEST = {"account": "paper", "order": ORDER}


def _scope(tmp_path: Path) -> Path:
    share = {
        "ticker": "VTBR",
        "uid": "share",
        "positionUid": "position-uid",
        "shareType": "SHARE_TYPE_COMMON",
        "classCode": "TQBR",
        "realExchange": "REAL_EXCHANGE_MOEX",
        "exchange": "moex",
        "isin": "RU000A0JP5V6",
        "currency": "rub",
        "lot": 1,
        "minPriceIncrement": {"nano": 1_000_000},
    }

    fund = share | {
        "ticker": "SBMX",
        "uid": "fund",
        "positionUid": "position-fund",
        "focusType": "equity",
    }
    del fund["isin"], fund["shareType"]

    bond = {k: v for k, v in share.items() if k != "shareType"} | {
        "ticker": "SU26238RMFS4",
        "uid": "bond",
        "positionUid": "position-bond",
        "isin": "RU000A1038V6",
        "classCode": "TQOB",
        "bondType": "BOND_TYPE_UNSPECIFIED",
        "nominal": {"currency": "rub", "units": "1000"},
        "placementDate": "1970-01-01T00:00:00.000000001Z",
        "maturityDate": "2041-01-01T00:00:00Z",
    }

    currency = {
        "ticker": "CNYRUB_TOM",
        "uid": "cny",
        "positionUid": "position-cny",
        "classCode": "CETS",
        "isin": "",
        "isoCurrencyName": "cny",
        "lot": 1000,
        "nominal": {"currency": "cny", "units": "1", "nano": 0},
        "minPriceIncrement": {"nano": 2_500_000},
        "realExchange": "REAL_EXCHANGE_MOEX",
        "exchange": "moex",
        "currency": "rub",
    }

    secret = tmp_path / "secret"
    secret.write_text("test-only", encoding="utf-8")
    config = tmp_path / "scope.toml"
    content = []

    for alias, entries in [
        ("paper", [("share", share), ("fund", fund)]),
        ("fx", [("currency", currency)]),
        ("bonds", [("bond", bond)]),
        ("hidden", []),
        ("empty", []),
    ]:
        files = []

        if entries:
            provider = TBankInstrumentProvider.from_listings(json.dumps(entries), 100)
            (tmp_path / f"{alias}-snapshot.json").write_text(
                provider.snapshot_json(),
                encoding="utf-8",
            )
            snapshot = json.loads(provider.snapshot_json())["selection"]
            terms = tmp_path / f"{alias}-terms.json"
            terms.write_text(json.dumps(snapshot["terms"]), encoding="utf-8")
            for index, row in enumerate(snapshot["entries"]):
                manifest = tmp_path / f"{alias}-{index}.json"
                manifest.write_text(json.dumps(row["manifest"]), encoding="utf-8")
                files.append(
                    f"{{ manifest={json.dumps(str(manifest))}, terms={json.dumps(str(terms))} }}",
                )
        content.append(f"""
[accounts.{alias}]
broker_account="private-{alias}"
token_file={json.dumps(str(secret))}
local={str(alias != "hidden").lower()}
readers=[]
instruments=[{",".join(files)}]
""")
    config.write_text("".join(content), encoding="utf-8")
    return config


@pytest.fixture
def feed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[FastMCP, Mock]:
    """
    Build account tools with real provider manifests and a stub broker.
    """
    result = SimpleNamespace(
        lots=2,
        max_lots=3,
        principal=Money.from_str_exact("105.47 RUB"),
        commission=Money.from_str_exact("0.052735 RUB"),
        estimated_cash_movement=Money.from_str_exact("105.522735 RUB"),
        accrued_interest=None,
    )

    constructor = Mock(spec=TBankHistoryClient)
    constructor.return_value.preview_cash_order = AsyncMock(return_value=result)
    constructor.return_value.preview_delivery_order = AsyncMock(return_value=result)
    constructor.return_value.cash_order_price = AsyncMock(return_value=result)
    monkeypatch.setattr(previews, "TBankHistoryClient", constructor)
    server = FastMCP("sandbox")
    register_accounts(server, _scope(tmp_path))
    return server, constructor


@pytest.mark.asyncio
async def test_funded_preview(feed: tuple[FastMCP, Mock]) -> None:
    """
    Bind the real credentials and complete account scope only on the server.
    """
    server, constructor = feed
    async with create_connected_server_and_client_session(server) as client:
        tools = (await client.list_tools()).tools
        tool = next(t for t in tools if t.name == "orders.preview")
        assert tool.annotations is not None
        assert tool.annotations.readOnlyHint
        assert set(tool.inputSchema["properties"]) == {"account", "order", "mode"}
        result = await client.call_tool("orders.preview", REQUEST)
    assert not result.isError
    assert "private-paper" not in str(result)
    assert "test-only" not in str(result)
    data = result.structuredContent
    assert data is not None
    assert data["mode"] == "funded"
    assert data["coverage_checked"]
    assert not data["reserved"]
    assert not data["submitted"]
    assert data["max_lots"] == "3"
    assert data["commission_rub"] == "0.052735"
    assert data["estimated_cash_movement_rub"] == "105.522735"
    assert data["cash_direction"] == "debit"
    assert data["price_unit"] == "rub_per_unit"
    assert int(data["started_ns"]) <= int(data["received_ns"])
    constructor.assert_called_once_with("sandbox", "test-only", 12)
    call = constructor.return_value.preview_cash_order.await_args
    provider, account, key, side, lots, price = call.args
    assert isinstance(provider, TBankInstrumentProvider)
    assert {row[1] for row in provider.mappings} == {"share", "fund"}
    assert account == "private-paper"
    assert str(key) == "VTBR-TQBR.MOEX"
    assert side == OrderSide.BUY
    assert lots == 2
    assert price == Price.from_str("52.735")
    assert call.kwargs["max_age_ns"] == 30_000_000_000


@pytest.mark.asyncio
async def test_explicit_estimate_only(feed: tuple[FastMCP, Mock]) -> None:
    """
    Never downgrade a failed capacity check to a commission estimate.
    """
    server, constructor = feed
    broker = constructor.return_value
    broker.preview_cash_order.side_effect = RuntimeError("private-paper test-only")
    args = REQUEST | {"order": ORDER | {"uid": "fund", "side": "SELL"}}
    async with create_connected_server_and_client_session(server) as client:
        failure = await client.call_tool("orders.preview", args)
        assert failure.isError
        assert "private-paper" not in str(failure)
        assert "test-only" not in str(failure)
        broker.cash_order_price.assert_not_awaited()
        result = await client.call_tool("orders.preview", args | {"mode": "estimate"})
    assert not result.isError
    data = result.structuredContent
    assert data is not None
    assert data["mode"] == "estimate"
    assert not data["coverage_checked"]
    assert data["max_lots"] is None
    assert data["cash_direction"] == "credit"
    assert data["instrument_id"] == "SBMX-TQBR.MOEX"
    assert broker.cash_order_price.await_args.args[3] == OrderSide.SELL


@pytest.mark.asyncio
async def test_delivery_preview(feed: tuple[FastMCP, Mock]) -> None:
    """
    Route the configured CETS listing through the delivery preview.
    """
    server, constructor = feed
    args = {"account": "fx", "order": ORDER | {"uid": "cny", "price": "12.0025"}}
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("orders.preview", args)
        bad = await client.call_tool("orders.preview", args | {"mode": "estimate"})
    assert result.structuredContent is not None
    assert result.structuredContent["price_unit"] == "rub_per_quote_nominal"
    assert bad.isError
    broker = constructor.return_value
    assert broker.preview_delivery_order.await_count == 1
    broker.preview_cash_order.assert_not_awaited()
    broker.cash_order_price.assert_not_awaited()


@pytest.mark.asyncio
async def test_preview_scope_and_validation(feed: tuple[FastMCP, Mock]) -> None:
    """
    Reject alias, inventory, order shape and precision errors before creating a client.
    """
    server, constructor = feed
    async with create_connected_server_and_client_session(server) as client:
        for alias in ("hidden", "empty", "unknown", "fx"):
            assert (await client.call_tool("orders.preview", REQUEST | {"account": alias})).isError

        for override in [
            {"uid": "other"},
            {"side": "SHORT"},
            {"price": "0"},
            {"price": 0.1},
            {"price": "1e2"},
            {"price": "1.0000000001"},
            {"lots": 0},
            {"lots": True},
            {"lots": 1_000_001},
            {"submit": True},
        ]:
            args = REQUEST | {"order": ORDER | override}
            assert (await client.call_tool("orders.preview", args)).isError
    constructor.assert_not_called()


@pytest.mark.asyncio
async def test_cached_provider_is_authorized_per_request(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject a caller who loses account access after the first successful read.
    """
    server, constructor = feed
    async with create_connected_server_and_client_session(server) as client:
        warm = await client.call_tool("orders.preview", REQUEST)
        monkeypatch.setattr(accounts, "_authorized", lambda *_args, **_kwargs: False)
        denied = await client.call_tool("orders.preview", REQUEST)
    assert not warm.isError
    assert denied.isError
    assert constructor.call_count == 1


@pytest.mark.asyncio
async def test_inconsistent_preview(
    feed: tuple[FastMCP, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Fail closed on wrong lots, currency or a stale observation.
    """
    server, constructor = feed
    result = constructor.return_value.preview_cash_order.return_value
    async with create_connected_server_and_client_session(server) as client:
        result.lots = 1
        lots = await client.call_tool("orders.preview", REQUEST)
        result.lots = ORDER["lots"]
        result.commission = Money.from_str_exact("1 USD")
        currency = await client.call_tool("orders.preview", REQUEST)
        result.commission = Money.from_str_exact("0.052735 RUB")
        timestamps = iter([100, 30_000_000_101])
        monkeypatch.setattr(previews, "time", SimpleNamespace(time_ns=lambda: next(timestamps)))
        stale = await client.call_tool("orders.preview", REQUEST)
    assert lots.isError
    assert currency.isError
    assert stale.isError
    constructor.return_value.cash_order_price.assert_not_awaited()


@pytest.mark.asyncio
async def test_clean_bond_preview(feed: tuple[FastMCP, Mock]) -> None:
    """
    Preserve clean percentage and broker-reported accrued interest separately.
    """
    server, constructor = feed
    broker = constructor.return_value

    broker.preview_cash_order.return_value = SimpleNamespace(
        lots=2,
        max_lots=5,
        principal=Money.from_str_exact("1054.70 RUB"),
        commission=Money.from_str_exact("0.52735 RUB"),
        estimated_cash_movement=Money.from_str_exact("1057.227350001 RUB"),
        accrued_interest=Money.from_str_exact("2.000000001 RUB"),
    )

    args = {"account": "bonds", "order": ORDER | {"uid": "bond"}}
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("orders.preview", args)
    assert result.structuredContent is not None
    assert result.structuredContent["price_unit"] == "clean_percent"
    assert result.structuredContent["price"] == "52.735"
    assert result.structuredContent["accrued_interest_rub"] == "2.000000001"
    assert result.structuredContent["estimated_cash_movement_rub"] == "1057.227350001"


@pytest.mark.asyncio
@pytest.mark.parametrize("selection", ["bonds", "paper", "corrupt", "different_terms"])
async def test_bond_estimate_snapshot_scope(
    feed: tuple[FastMCP, Mock],
    tmp_path: Path,
    selection: str,
) -> None:
    """
    Reject changed inventories before a broker request and isolate funded checks.
    """
    _, constructor = feed
    config = tmp_path / "scope.toml"
    snapshot = tmp_path / "bonds-snapshot.json"
    if selection == "paper":
        snapshot = tmp_path / "paper-snapshot.json"
    elif selection == "corrupt":
        snapshot.write_text("{}", encoding="utf-8")
    elif selection == "different_terms":
        terms = tmp_path / "bonds-terms.json"
        data = json.loads(terms.read_text(encoding="utf-8"))
        data[0]["money"]["price_increment"] = "0.002"
        terms.write_text(json.dumps(data), encoding="utf-8")
    config.write_text(
        config.read_text(encoding="utf-8").replace(
            "[accounts.bonds]",
            f"[accounts.bonds]\nbond_estimate_snapshot={json.dumps(str(snapshot))}",
        ),
        encoding="utf-8",
    )
    server = FastMCP("sandbox")
    register_accounts(server, config)
    args = {"account": "bonds", "order": ORDER | {"uid": "bond"}}
    broker = constructor.return_value
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("orders.preview", args | {"mode": "estimate"})
        if selection == "bonds":
            assert not result.isError
            restored = broker.cash_order_price.await_args.args[0]
            assert restored.snapshot_json() == snapshot.read_text(encoding="utf-8")
        else:
            assert result.isError
            broker.cash_order_price.assert_not_awaited()
        funded = await client.call_tool("orders.preview", args)
        assert not funded.isError
        broker.preview_cash_order.assert_awaited_once()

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
Check retrospective option marks through MCP and the native valuation kernel.
"""

import asyncio
import json
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import market
from nautilus_mcp.server import Catalog

from nautilus_trader.adapters.russian import MoexOptionHistory
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import black_scholes_greeks


NOW = 1_640_916_000_000_000_000
CLOCK = 1_640_790_000_000_000_000
EXPIRY = 1_642_723_200_000_000_000
METHOD = "derivatives.option_model"
POINT = {"valuation_ns": str(CLOCK), "spot_rub": "275.68", "rate": "0.1", "dividend_yield": "0.05"}

QUERY = {
    "uid": "option",
    "underlying_uid": "share",
    "premium_source": "settle_price",
    "scenarios": [POINT],
}


def _provider() -> TBankInstrumentProvider:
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

    option = {
        "ticker": "SR280CA2",
        "uid": "option",
        "positionUid": "option-pos",
        "classCode": "SPBOPT",
        "realExchange": "REAL_EXCHANGE_MOEX",
        "exchange": "moex",
        "currency": "rub",
        "lot": 1,
        "minPriceIncrement": {"nano": 10_000_000},
        "basicAsset": "SBER",
        "assetType": "TYPE_SECURITY",
        "basicAssetPositionUid": "share-pos",
        "basicAssetSize": {"units": "100"},
        "paymentType": "OPTION_PAYMENT_TYPE_PREMIUM",
        "settlementType": "OPTION_EXECUTION_TYPE_CASH_SETTLEMENT",
        "settlementCurrency": "rub",
        "strikePrice": {"units": "280", "currency": "rub"},
        "direction": "OPTION_DIRECTION_CALL",
        "style": "OPTION_STYLE_EUROPEAN",
        "firstTradeDate": "2021-11-03T07:00:00Z",
        "lastTradeDate": "2022-01-20T16:00:00Z",
        "expirationDate": "2022-01-21T00:00:00Z",
    }

    return TBankInstrumentProvider.from_listings(
        json.dumps([["option", option], ["share", share]]),
        NOW,
    )


@pytest.fixture
def feed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FastMCP:
    """
    Supply a retained contract and a day without any option trades.
    """
    provider = _provider()
    path = tmp_path / "catalog.jsonl"
    rows = []

    for key, uid, _, _, lot in provider.mappings:
        ticker, board = str(key.symbol).split("-")
        rows.append(
            json.dumps(
                {
                    "family": "Options" if uid == "option" else "Shares",
                    "ticker": ticker,
                    "board": board,
                    "uid": uid,
                    "figi": None,
                    "native_id": str(key),
                    "broker_lot": lot,
                    "broker_tick": "0.01",
                    "api_trade_available": True,
                    "exact_native_grid": True,
                },
            ),
        )
    path.write_text("\n".join(rows), encoding="utf-8")
    raw = json.dumps(
        {
            "history": {
                "columns": [
                    "BOARDID",
                    "SECID",
                    "TRADEDATE",
                    "SETTLEPRICE",
                    "THEOR_PRICE",
                    "OPENPOSITION",
                    "CLOSE",
                    "VOLUME",
                    "NUMTRADES",
                ],
                "data": [["ROPD", "SR280CA2", "2021-12-29", 3.41, 3.54, 10, 0, 0, 0]],
            },
            "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 1, 100]]},
        },
    ).encode()
    marks = MoexOptionHistory.from_response(raw, NOW, "SR280CA2", "2021-12-29", "2021-12-29")
    broker = Mock(spec=TBankHistoryClient)
    broker.with_direct_lookups.return_value = broker
    broker.moex_instruments_by_uid = AsyncMock(return_value=provider)
    server = FastMCP("sandbox")
    market.register_market(server, Catalog(path), broker, asyncio.Lock())
    monkeypatch.setattr(market, "time", SimpleNamespace(time_ns=lambda: NOW))
    mock = Mock()
    mock.option_history = AsyncMock(return_value=marks)
    monkeypatch.setattr(market, "MoexHistoryClient", Mock(return_value=mock))
    return server


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("basis", "premium"),
    [("settle_price", "3.41"), ("theoretical_price", "3.54")],
)
async def test_mark_repricing(feed: FastMCP, basis: str, premium: str) -> None:
    """
    Reprice a premium per share without scaling the Greeks by the multiplier.
    """
    async with create_connected_server_and_client_session(feed) as session:
        result = await session.call_tool(METHOD, QUERY | {"premium_source": basis})
        assert not result.isError, result.content
        data = result.structuredContent
        assert data is not None
        assert data["retrospective"]
        assert data["direction"] == "CALL"
        assert data["underlying_id"] == "SBER-TQBR.MOEX"
        assert Decimal(data["multiplier"]) == 100
        assert int(data["expiration_ns"]) == EXPIRY
        (row,) = data["rows"]
        assert row["assumptions"] == POINT
        assert row["premium_rub"] == premium
        years = (EXPIRY - CLOCK) / (365 * 86400 * 10**9)
        expected = black_scholes_greeks(
            275.68,
            0.1,
            0.05,
            row["implied_volatility"],
            True,
            280,
            years,
            1.0,
        )
        assert expected.price == pytest.approx(float(premium), rel=1e-4)
        assert row["delta"] == pytest.approx(expected.delta, rel=1e-4)
        assert row["rho_per_point"] == pytest.approx(expected.rho, rel=1e-4)


@pytest.mark.asyncio
async def test_missing_or_unusable_mark_rejected(feed: FastMCP) -> None:
    """
    Never use a settlement as a substitute for an unavailable close.
    """
    async with create_connected_server_and_client_session(feed) as session:
        for bad in [
            {"premium_source": "traded_close"},
            {"underlying_uid": "option"},
            {"scenarios": [POINT, POINT]},
            {"scenarios": [POINT | {"spot_rub": "1000"}]},
            {"scenarios": [POINT | {"rate": "NaN"}]},
            {"scenarios": [POINT | {"spot_rub": False}]},
            {"scenarios": [POINT, POINT | {"valuation_ns": str(CLOCK + 86_400_000_000_000)}]},
        ]:
            assert (await session.call_tool(METHOD, QUERY | bad)).isError

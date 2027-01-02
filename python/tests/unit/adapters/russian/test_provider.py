# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Exercise T-Bank instrument discovery, replay and native data-client registration.
"""

import asyncio
import hashlib
import json
import runpy
import struct
import sys
import time
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from nautilus_trader.adapters.russian import TBANK_CLIENT_ID
from nautilus_trader.adapters.russian import MoexBondBoard
from nautilus_trader.adapters.russian import MoexContractSnapshot
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import MoexOptionDescription
from nautilus_trader.adapters.russian import MoexOptionHistory
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.adapters.russian import TBankBondCouponPosting
from nautilus_trader.adapters.russian import TBankCandleHistory
from nautilus_trader.adapters.russian import TBankCashTransferPosting
from nautilus_trader.adapters.russian import TBankDataClientConfig
from nautilus_trader.adapters.russian import TBankDataClientFactory
from nautilus_trader.adapters.russian import TBankDfa
from nautilus_trader.adapters.russian import TBankDividendPosting
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.adapters.russian import TBankOptionExpirationPosting
from nautilus_trader.adapters.russian import TBankOrderJournal
from nautilus_trader.adapters.russian import TBankOrderSubmission
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientConfig
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientFactory
from nautilus_trader.adapters.russian import TBankStructuredNote
from nautilus_trader.adapters.russian import TBankStructuredNotePrice
from nautilus_trader.adapters.russian import TBankTradeHistory
from nautilus_trader.adapters.russian import TBankVariationMarginPosting
from nautilus_trader.analysis import PortfolioAnalyzer
from nautilus_trader.backtest import BacktestDataConfig
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.backtest import BacktestNode
from nautilus_trader.backtest import BacktestRunConfig
from nautilus_trader.backtest import BacktestVenueConfig
from nautilus_trader.backtest import DatedCashModule
from nautilus_trader.backtest import DatedDividendModule
from nautilus_trader.common import Cache
from nautilus_trader.common import CacheConfig
from nautilus_trader.common import Environment
from nautilus_trader.common import GreeksCalculator
from nautilus_trader.common import netting_position_id
from nautilus_trader.core import UUID4
from nautilus_trader.data import DataEngineConfig
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.execution import OrderEmulatorConfig
from nautilus_trader.execution import StaticLatencyModel
from nautilus_trader.live import LiveNode
from nautilus_trader.live import LiveNodeBuilder
from nautilus_trader.live import LiveNodeConfig
from nautilus_trader.model import AccountBalance
from nautilus_trader.model import AccountId
from nautilus_trader.model import AccountState
from nautilus_trader.model import AccountType
from nautilus_trader.model import AggressorSide
from nautilus_trader.model import AssetClass
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import Bond
from nautilus_trader.model import BookAction
from nautilus_trader.model import BookOrder
from nautilus_trader.model import BookType
from nautilus_trader.model import ClientId
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import Commodity
from nautilus_trader.model import ContingencyType
from nautilus_trader.model import Currency
from nautilus_trader.model import CurrencyPair
from nautilus_trader.model import Equity
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import InstrumentClose
from nautilus_trader.model import InstrumentCloseType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import LimitOrder
from nautilus_trader.model import LiquiditySide
from nautilus_trader.model import MarginAccount
from nautilus_trader.model import MarketStatusAction
from nautilus_trader.model import Money
from nautilus_trader.model import NautilusDataType
from nautilus_trader.model import OmsType
from nautilus_trader.model import OptionChainSlice
from nautilus_trader.model import OptionGreeks
from nautilus_trader.model import OptionSeriesId
from nautilus_trader.model import OrderAccepted
from nautilus_trader.model import OrderBook
from nautilus_trader.model import OrderBookDelta
from nautilus_trader.model import OrderBookDeltas
from nautilus_trader.model import OrderBookDepth
from nautilus_trader.model import OrderCancelDenied
from nautilus_trader.model import OrderCanceled
from nautilus_trader.model import OrderCancelRejected
from nautilus_trader.model import OrderDenied
from nautilus_trader.model import OrderEmulated
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderInitialized
from nautilus_trader.model import OrderListId
from nautilus_trader.model import OrderModifyDenied
from nautilus_trader.model import OrderPendingCancel
from nautilus_trader.model import OrderRejected
from nautilus_trader.model import OrderReleased
from nautilus_trader.model import OrderSide
from nautilus_trader.model import OrderStatus
from nautilus_trader.model import OrderSubmitted
from nautilus_trader.model import OrderType
from nautilus_trader.model import OrderUpdated
from nautilus_trader.model import PortfolioSnapshot
from nautilus_trader.model import Position
from nautilus_trader.model import PositionId
from nautilus_trader.model import PositionOpened
from nautilus_trader.model import Price
from nautilus_trader.model import PriceType
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import RecordFlag
from nautilus_trader.model import StopLimitOrder
from nautilus_trader.model import StrategyId
from nautilus_trader.model import StrikeRange
from nautilus_trader.model import Symbol
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import TradeId
from nautilus_trader.model import TraderId
from nautilus_trader.model import TradeTick
from nautilus_trader.model import TradingState
from nautilus_trader.model import TrailingOffsetType
from nautilus_trader.model import TriggerType
from nautilus_trader.model import VenueOrderId
from nautilus_trader.persistence import DataCatalogConfig
from nautilus_trader.persistence import ParquetDataCatalog
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


ISS_INDEXED_NOMINAL = (
    "\u0418\u043d\u0434\u0435\u043a\u0441\u0438\u0440\u043e\u0432\u0430\u043d\u043d\u044b\u0439"
)
ISS_FIXED_NOMINAL = "\u0424\u0438\u043a\u0441\u0438\u0440\u043e\u0432\u0430\u043d\u043d\u044b\u0439"

BOND_COLUMNS = [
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

SHARE = {
    "ticker": "SBER",
    "uid": "share-uid",
    "positionUid": "position-uid",
    "shareType": "SHARE_TYPE_COMMON",
    "classCode": "TQBR",
    "realExchange": "REAL_EXCHANGE_MOEX",
    "exchange": "moex",
    "isin": "RU0009029540",
    "currency": "rub",
    "lot": 10,
    "minPriceIncrement": {"nano": 10_000_000},
}


@pytest.mark.parametrize(
    ("field", "replacement"),
    [
        ("shareType", "SHARE_TYPE_PREFERRED"),
        ("nominal", {"currency": "rub", "units": "30"}),
        ("assetUid", "different-asset"),
    ],
)
def test_share_refresh_rejects_revised_security_terms(field: str, replacement: object) -> None:
    """
    Reject a changed share class, nominal or asset under the same listing ID.
    """
    row = SHARE | {"assetUid": "asset", "nominal": {"currency": "rub", "units": "3"}}
    provider, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([row]), 100)
    same = row | {"nominal": {"currency": "rub", "units": "3", "nano": 0}, "buyAvailableFlag": True}
    assert provider.load_reference(equity.id, json.dumps({"instrument": same}), 101).id == equity.id

    with pytest.raises(ValueError, match="conflicts with catalog listing"):
        provider.load_reference(
            equity.id,
            json.dumps({"instrument": row | {field: replacement}}),
            102,
        )


def test_fund_refresh_rejects_revised_focus() -> None:
    """
    Reject a different investment focus under an unchanged fund listing.
    """
    row = {k: v for k, v in SHARE.items() if k != "shareType"} | {
        "ticker": "TESTFUND",
        "classCode": "TQBR",
        "focusType": "fixed_income",
        "lot": 1,
    }
    provider = TBankInstrumentProvider.from_listings(json.dumps([["fund", row]]), 100)
    instrument_id = provider.mappings[0][0]
    updated = row | {"buyAvailableFlag": False}
    assert (
        provider.load_reference(instrument_id, json.dumps({"instrument": updated}), 101).id
        == instrument_id
    )

    with pytest.raises(ValueError, match="conflicts with catalog listing"):
        provider.load_reference(
            instrument_id,
            json.dumps({"instrument": row | {"focusType": "equity"}}),
            102,
        )


@pytest.mark.parametrize(
    "flag",
    ["amortizationFlag", "floatingCouponFlag", "indexedNominalFlag", "subordinatedFlag"],
)
def test_bond_refresh_preserves_repayment_and_coupon_terms(flag: str) -> None:
    """
    Allow current accrual changes while requiring the original contract.
    """
    row = {k: v for k, v in SHARE.items() if k != "shareType"} | {
        "ticker": "TEST",
        "classCode": "TQCB",
        "bondType": "BOND_TYPE_UNSPECIFIED",
        "nominal": {"currency": "rub", "units": "1000"},
        "placementDate": "1970-01-01T00:00:00.000000001Z",
        "maturityDate": "1971-01-01T00:00:00Z",
        "amortizationFlag": False,
        "indexedNominalFlag": False,
        "subordinatedFlag": False,
        "floatingCouponFlag": False,
    }
    provider = TBankInstrumentProvider.from_listings(json.dumps([["bond", row]]), 100)
    instrument_id = provider.mappings[0][0]
    updated = row | {"aciValue": {"currency": "rub", "units": "2"}}
    assert (
        provider.load_reference(instrument_id, json.dumps({"instrument": updated}), 101).id
        == instrument_id
    )

    with pytest.raises(ValueError, match="conflicts with catalog listing"):
        provider.load_reference(
            instrument_id,
            json.dumps({"instrument": updated | {flag: True}}),
            102,
        )


@pytest.mark.asyncio
async def test_moex_shares_rejects_invalid_selections_before_broker_io() -> None:
    """
    Reject an invalid later share before fetching the first definition.
    """
    client = TBankHistoryClient("sandbox", "test-token")
    share = InstrumentId.from_str("SBER-TQBR.MOEX")
    with pytest.raises(RuntimeError, match="expected at least one share"):
        await client.moex_shares([])

    for other in (share, InstrumentId.from_str("SBER-TQBR.OTHER")):
        with pytest.raises(RuntimeError, match="invalid or duplicate MOEX instrument"):
            await client.moex_shares([share, other])


@pytest.mark.asyncio
async def test_direct_lookups_validate_later_boards_before_broker_io() -> None:
    """
    Reject missing boards in both public discovery methods.
    """
    client = TBankHistoryClient("sandbox", "test-token")
    direct = client.with_direct_lookups()
    assert direct is not client
    first = InstrumentId.from_str("SBER-TQBR.MOEX")
    invalid = InstrumentId.from_str("MISSING.MOEX")

    with pytest.raises(RuntimeError, match="board-qualified instrument required"):
        await direct.moex_shares([first, invalid])

    with pytest.raises(RuntimeError, match="board-qualified instrument required"):
        await direct.moex_instruments([("share", first), ("future", invalid)])


def test_broker_fx_requires_explicit_account_age_and_single_source() -> None:
    """
    Reject ambiguous or incomplete FX sources before starting network I/O.
    """
    history = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(ValueError, match="broker_fx_account"):
        history.moex_instruments([], broker_fx_account="account")
    with pytest.raises(ValueError, match="broker_fx_account"):
        history.moex_instruments([], max_fx_age_ns=10)
    with pytest.raises(ValueError, match="without bond_terms_json"):
        history.moex_instruments(
            [],
            bond_terms_json="[]",
            broker_fx_account="account",
            max_fx_age_ns=10,
        )


def test_bond_fx_refresh_requires_broker_observations_and_a_bounded_window() -> None:
    """
    Reject invalid live refresh policies before any connection or account access.
    """
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    saved = provider.snapshot_json()

    for window in (0, 120_000_000_001):
        with pytest.raises(ValueError, match="invalid bond FX age budget"):
            provider.with_bond_fx_refresh("account", window)
    with pytest.raises(ValueError, match="invalid instrument or path identifier"):
        provider.with_bond_fx_refresh("../account", 120_000_000_000)
    with pytest.raises(ValueError, match="broker FX bond catalog required"):
        provider.with_bond_fx_refresh("account", 120_000_000_000)
    assert provider.snapshot_json() == saved


@pytest.mark.asyncio
async def test_bond_board_preserves_denomination_and_requires_a_known_settlement_day() -> None:
    """
    Distinguish the quote currency from the nominal and reject incomplete board data.
    """
    row = [
        "TEST",
        "TQCB",
        "RU0009029540",
        "8",
        10,
        0.00001,
        "A",
        999.25,
        "USD",
        12.34,
        "1970-01-02",
        "SUR",
    ]

    def decode(rows):
        data = json.dumps({"securities": {"columns": BOND_COLUMNS, "data": rows}}).encode()
        return MoexBondBoard.from_response(data, 10, "TQCB")

    board = decode([row])
    item = InstrumentId.from_str("TEST-TQCB.MOEX")
    assert board.received_ns == 10
    assert len(board.source_sha256) == 64
    assert board.listings == [
        (
            item,
            "RU0009029540",
            "8",
            "A",
            10,
            "0.00001",
            ("999.25", "USD"),
            ("12.34", "RUB"),
            "1970-01-02",
        ),
    ]
    pending = ["PENDING", "TQCB", "RU0009029541", *row[3:10], None, row[11]]
    other = InstrumentId.from_str("PENDING-TQCB.MOEX")
    raw = json.dumps({"securities": {"columns": BOND_COLUMNS, "data": [pending, row]}}).encode()
    selected = MoexBondBoard.from_response(raw, 10, "TQCB", instrument_ids=[item])
    assert selected.listings == board.listings
    assert selected.source_sha256 != board.source_sha256
    with pytest.raises(ValueError, match="missing ISS settlement date"):
        decode([pending, row])
    with pytest.raises(ValueError, match="missing ISS settlement date"):
        MoexBondBoard.from_response(raw, 10, "TQCB", instrument_ids=[item, other])
    with pytest.raises(ValueError, match="duplicate ISS bond selection"):
        MoexBondBoard.from_response(raw, 10, "TQCB", instrument_ids=[item, item])
    with pytest.raises(RuntimeError, match="empty ISS bond selection"):
        await MoexHistoryClient().bond_board("TQCB", instrument_ids=[])
    with pytest.raises(ValueError, match="duplicate ISS bond"):
        decode([row, row])
    with pytest.raises(ValueError, match="row width"):
        decode([row[:-1]])
    with pytest.raises(ValueError, match="missing ISS numeric field"):
        decode([[*row[:9], None, *row[10:]]])
    with pytest.raises(ValueError, match="invalid ISS bond terms"):
        decode([[*row[:7], 0, *row[8:]]])
    with pytest.raises(RuntimeError, match="expired ISS settlement date"):
        await TBankHistoryClient("sandbox", "test-token").moex_board_bonds(board, [item])

    client = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match="stale ISS bond board"):
        await client.compare_bond_accrual(board, item)
    with pytest.raises(RuntimeError, match="expired ISS settlement date"):
        await client.screen_bond_board(board, [item])
    with pytest.raises(RuntimeError, match="expired ISS settlement date"):
        await client.screen_bond_board(
            board,
            [item],
            broker_fx_account="account",
            max_fx_age_ns=120_000_000_000,
        )
    with pytest.raises(ValueError, match="broker_fx_account"):
        client.screen_bond_board(board, [item], broker_fx_account="account", bond_terms_json="[]")
    with pytest.raises(ValueError, match="expected value"):
        client.screen_bond_board(board, [item], bond_terms_json="bad")
    with pytest.raises(RuntimeError, match="expired ISS settlement date"):
        await client.discover_bond_board(board, [item])
    with pytest.raises(RuntimeError, match="expired ISS settlement date"):
        await client.discover_bond_board(
            board,
            [item],
            broker_fx_account="account",
            max_fx_age_ns=120_000_000_000,
        )
    with pytest.raises(ValueError, match="broker_fx_account"):
        client.discover_bond_board(board, [item], max_fx_age_ns=120_000_000_000)
    with pytest.raises(ValueError, match="expected value"):
        client.discover_bond_board(board, [item], bond_terms_json="bad")
    with pytest.raises(ValueError, match="broker_fx_account"):
        client.moex_board_bonds(board, [item], broker_fx_account="account")
    with pytest.raises(ValueError, match="broker_fx_account"):
        client.moex_board_bonds(board, [item], max_fx_age_ns=120_000_000_000)
    with pytest.raises(ValueError, match="without bond_terms_json"):
        client.moex_board_bonds(
            board,
            [item],
            bond_terms_json="[]",
            broker_fx_account="account",
            max_fx_age_ns=120_000_000_000,
        )
    with pytest.raises(RuntimeError, match="expired ISS settlement date"):
        await client.moex_board_bonds(
            board,
            [item],
            broker_fx_account="account",
            max_fx_age_ns=120_000_000_000,
        )


def test_foreign_bond_terms_and_accrued_interest_use_independent_clocks() -> None:
    """
    Reject stale FX, future accruals and requests before catalog observation.
    """
    row = {k: v for k, v in SHARE.items() if k != "shareType"} | {
        "ticker": "TEST",
        "classCode": "TQCB",
        "bondType": "BOND_TYPE_UNSPECIFIED",
        "nominal": {"currency": "usd", "units": "1000"},
        "placementDate": "1970-01-01T00:00:00.000000001Z",
        "maturityDate": "1971-01-01T00:00:00Z",
    }
    listings = json.dumps([["bond", row]])

    publication = {
        "id": "fx-v1",
        "instrument": "TEST-TQCB.MOEX",
        "effective_from": 10,
        "effective_to": 120,
        "available_at": 80,
        "source_sha256": "a" * 64,
        "money": {
            "currency": "RUB",
            "lot_size": "10",
            "quantity_increment": "1",
            "price_increment": "0.01",
            "margin": {},
            "quotation": {
                "CleanPercent": {
                    "nominal": "1000",
                    "nominal_currency": "USD",
                    "nominal_fx": "90.25",
                },
            },
        },
    }

    terms = json.dumps([publication])
    with pytest.raises(ValueError, match="missing dated"):
        TBankInstrumentProvider.from_listings(listings, 100)

    for invalid in [{"available_at": 101}, {"effective_to": 100}, {"instrument": "OTHER.MOEX"}]:
        with pytest.raises(ValueError, match=r"missing published terms|missing dated"):
            TBankInstrumentProvider.from_listings(
                listings,
                100,
                bond_terms_json=json.dumps([publication | invalid]),
            )
    provider = TBankInstrumentProvider.from_listings(listings, 100, bond_terms_json=terms)
    with pytest.raises(ValueError, match="broker FX bond catalog required"):
        provider.with_bond_fx_refresh("account", 120_000_000_000)
    retained = json.loads(provider.bond_terms_json)
    assert len(retained) == 1
    assert retained[0]["id"] == "fx-v1"
    assert retained[0]["money"]["quotation"]["CleanPercent"]["nominal_fx"] == "90.25"
    instrument_id = provider.mappings[0][0]
    source = json.dumps({"instrument": row})

    for at in (99, 120):
        with pytest.raises(ValueError, match=r"predates catalog|missing published terms"):
            provider.load_reference(instrument_id, source, at)
    bond = provider.load_reference(instrument_id, source, 101)
    assert isinstance(bond, Bond)
    assert bond.nominal_currency == Currency.from_str("USD")
    assert bond.quote_currency == Currency.from_str("RUB")
    restored = Bond.from_json(bond.to_json(), terms)

    snapshot = {
        "environment": "Sandbox",
        "uid": row["uid"],
        "started_at": 100,
        "reference_at": 101,
        "available_at": 102,
        "reference": {"instrument": row | {"aciValue": {"currency": "usd", "units": "2"}}},
        "calendar": {
            "accruedInterests": [
                {
                    "date": "1970-01-01T00:00:00Z",
                    "nominal": {"units": "1000"},
                    "value": {"units": "180", "nano": 500_000_000},
                },
            ],
        },
    }

    marked, mark_json = provider.bond_mark(instrument_id, json.dumps(snapshot), Decimal(99))
    ref = ["TEST", "TQCB", row["isin"], "8", 10, 0.01, "A", 1000, "USD", 180.5, "1970-01-01", "SUR"]
    raw = json.dumps({"securities": {"columns": BOND_COLUMNS, "data": [ref]}}).encode()
    board = MoexBondBoard.from_response(raw, 99, "TQCB")
    _, settled = provider.bond_mark(instrument_id, json.dumps(snapshot), Decimal(99), board=board)
    assert json.loads(settled)["settlement_at"] == 102
    tomorrow = MoexBondBoard.from_response(raw.replace(b"1970-01-01", b"1970-01-02"), 99, "TQCB")
    later = json.dumps(snapshot).replace('"date": "1970-01-01', '"date": "1970-01-02')
    with pytest.raises(ValueError, match="missing published terms"):
        provider.bond_mark(instrument_id, later, Decimal(99), board=tomorrow)

    nominal = json.loads(later)
    entry = nominal["calendar"]["accruedInterests"][0]
    entry["value"] = {"units": "2"}
    with pytest.raises(ValueError, match="missing published terms"):
        provider.bond_mark(instrument_id, json.dumps(nominal), Decimal(99), board=tomorrow)

    def indicative(price="99", quantity="10"):
        return provider.bond_fx_valuation_nanos(
            instrument_id,
            json.dumps(nominal),
            Decimal(price),
            Decimal(quantity),
            board=tomorrow,
        )

    expected = marked.consideration_nanos(terms, mark_json, Decimal(10))
    assert indicative() == expected

    conflict = MoexBondBoard.from_response(
        raw.replace(b"1970-01-01", b"1970-01-02").replace(b"180.5", b"180.499999999"),
        99,
        "TQCB",
    )
    with pytest.raises(ValueError, match="broker accrual conflicts with ISS bond") as e:
        provider.bond_fx_valuation_nanos(
            instrument_id,
            json.dumps(nominal),
            Decimal(99),
            Decimal(10),
            board=conflict,
        )
    assert f"{instrument_id} on 1970-01-02" in str(e.value)
    assert "broker 180.5 RUB, ISS 180.499999999 RUB at 90.25 RUB/USD" in str(e.value)
    assert indicative() == expected

    for price, quantity in [("0", "10"), ("99.001", "10"), ("99", "-1"), ("99", "0.5")]:
        with pytest.raises(ValueError, match=r"positive price and quantity|explicit rounding"):
            indicative(price, quantity)

    entry["nominal"]["currency"] = "rub"
    with pytest.raises(ValueError, match="nominal mismatch"):
        indicative()
    entry["nominal"]["currency"] = "usd"
    for value in [
        {"units": "2", "currency": "rub"},
        {"units": "2", "nano": 1},
        {"units": "180", "nano": 500_000_000, "currency": "usd"},
    ]:
        entry["value"] = value
        with pytest.raises(ValueError, match="calendar and converted bond accrual disagree"):
            indicative()
    entry["value"] = {"units": "2", "currency": "USD"}
    assert indicative() == expected
    entry["date"] = "1970-01-01T00:00:00Z"
    with pytest.raises(ValueError, match="calendar and converted bond accrual disagree"):
        provider.bond_mark(instrument_id, json.dumps(nominal), Decimal(99))
    _, quote = provider.bond_mark(instrument_id, json.dumps(nominal), Decimal(99), board=board)
    assert marked.consideration_nanos(terms, quote, Decimal(10)) == expected

    zero_board = MoexBondBoard.from_response(raw.replace(b"180.5", b"0"), 99, "TQCB")
    zero = {"units": "0", "nano": 0}
    nominal["reference"]["instrument"]["aciValue"] = zero | {"currency": ""}
    entry["value"] = zero
    with pytest.raises(ValueError, match="unconfirmed foreign zero"):
        provider.bond_mark(instrument_id, json.dumps(nominal), Decimal(99), board=zero_board)
    entry["valuePercent"] = zero
    zero_snapshot = json.dumps(nominal)
    with pytest.raises(ValueError, match="currency mismatch"):
        provider.bond_mark(instrument_id, zero_snapshot, Decimal(99))
    with pytest.raises(ValueError, match="unconfirmed foreign zero"):
        provider.bond_mark(instrument_id, zero_snapshot, Decimal(99), board=board)
    _, quote = provider.bond_mark(instrument_id, zero_snapshot, Decimal(99), board=zero_board)
    assert marked.consideration_nanos(terms, quote, Decimal(10)) == (expected[0], 0, expected[0])
    assert provider.bond_fx_valuation_nanos(
        instrument_id,
        zero_snapshot,
        Decimal(99),
        Decimal(10),
        board=zero_board,
    ) == (expected[0], 0, expected[0])

    assert json.loads(mark_json)["trade_at"] == 102
    assert marked.consideration_nanos(terms, mark_json, Decimal(10)) == (
        893_475_000_000_000,
        1_805_000_000_000,
        895_280_000_000_000,
    )

    close = InstrumentClose(
        instrument_id,
        Price.from_str("99.00"),
        InstrumentCloseType.END_OF_SESSION,
        100,
        101,
    )

    assert provider.bond_close_valuation_nanos(
        close,
        json.dumps(snapshot),
        Decimal(10),
        max_close_age_ns=2,
    ) == marked.consideration_nanos(terms, mark_json, Decimal(10))
    with pytest.raises(ValueError, match="session close"):
        provider.bond_close_valuation_nanos(
            close,
            json.dumps(snapshot),
            Decimal(10),
            max_close_age_ns=1,
        )

    # The calendar can round to kopecks while the exact amount is 228.3325 RUB.
    rounded = json.loads(json.dumps(snapshot))
    rounded["reference"]["instrument"]["aciValue"]["nano"] = 530_000_000
    rounded["calendar"]["accruedInterests"][0]["value"] = {"units": "228", "nano": 330_000_000}
    with pytest.raises(ValueError, match="calendar and converted bond accrual disagree"):
        provider.bond_mark(instrument_id, json.dumps(rounded), Decimal(99))
    with pytest.raises(ValueError, match="calendar and converted bond accrual disagree"):
        provider.bond_close_valuation_nanos(
            close,
            json.dumps(rounded),
            Decimal(10),
            max_close_age_ns=2,
        )

    for change in ({"available_at": 100}, {"available_at": 120}, {"uid": "another"}):
        with pytest.raises(ValueError, match=r"chronology|missing published terms|identity"):
            provider.bond_mark(instrument_id, json.dumps(snapshot | change), Decimal(99))

    quote = {
        "instrument": str(instrument_id),
        "terms_id": "fx-v1",
        "trade_at": 102,
        "settlement_at": 110,
        "available_at": 102,
        "accrual_source_sha256": "b" * 64,
        "clean_percent": "99",
        "accrued_per_bond": "12.34",
    }

    assert restored.consideration_nanos(terms, json.dumps(quote), Decimal(10)) == (
        893_475_000_000_000,
        123_400_000_000,
        893_598_400_000_000,
    )

    for change in ({"available_at": 103}, {"settlement_at": 120}):
        with pytest.raises(ValueError, match=r"quotation chronology|missing published terms"):
            restored.consideration_nanos(terms, json.dumps(quote | change), Decimal(10))


@pytest.mark.parametrize("perpetual", [False, True])
def test_native_bond_instrument_api_and_catalog(tmp_path: Path, perpetual: bool) -> None:
    """
    Preserve bond identity, ticks and dated economics in the catalog.
    """
    row = {k: v for k, v in SHARE.items() if k != "shareType"} | {
        "ticker": "SU26238RMFS4",
        "isin": "RU000A1038V6",
        "classCode": "TQOB",
        "bondType": "BOND_TYPE_UNSPECIFIED",
        "nominal": {"currency": "rub", "units": "1000"},
        "placementDate": "1970-01-01T00:00:00.000000001Z",
        "perpetualFlag": perpetual,
        "minPriceIncrement": {"nano": 50_000_000},
    }

    if not perpetual:
        row["maturityDate"] = "1971-01-01T00:00:00Z"

    provider = TBankInstrumentProvider.from_listings(json.dumps([["bond", row]]), 100)
    instrument_id = provider.id_by_uid("share-uid")
    instrument = provider.load_reference(instrument_id, json.dumps({"instrument": row}), 101)
    assert isinstance(instrument, Bond)
    terms = provider.bond_terms_json
    fields = instrument.to_dict()
    assert fields["type"] == "Bond"
    restored = Bond.from_dict(fields, terms)
    assert fields == instrument.to_dict()
    assert restored == instrument
    assert hash(restored) == hash(instrument)
    with pytest.raises(ValueError, match="expected a Bond"):
        Bond.from_dict(fields | {"type": "Equity"}, terms)
    with pytest.raises(ValueError, match="disagrees"):
        Bond.from_dict(fields | {"lot_size": "20"}, terms)
    with pytest.raises(ValueError, match="ISIN"):
        Bond.from_dict(fields | {"isin": "invalid"}, terms)

    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([instrument])
    (stored,) = catalog.instruments([str(instrument_id)])
    assert isinstance(stored, Bond)
    assert stored.to_dict() == fields
    assert stored.isin == "RU000A1038V6"
    assert stored.symbol == instrument_id.symbol
    assert stored.venue == instrument_id.venue
    assert stored.quote_currency == stored.settlement_currency == Currency.from_str("RUB")
    assert stored.base_currency is None
    assert not stored.is_inverse
    assert not stored.is_quanto
    assert stored.activation_ns == 1
    assert stored.expiration_ns is None
    assert stored.maturity_at == (None if perpetual else 31_536_000_000_000_000)
    assert stored.price_precision == 2
    assert stored.size_precision == 0
    assert stored.size_increment == stored.multiplier == Quantity.from_int(1)
    assert stored.lot_size == Decimal(10)
    assert stored.make_qty(10) == stored.make_qty_from_decimal(Decimal("10.9"), round_down=True)
    assert stored.make_price(99.25) == stored.make_price_from_decimal(Decimal("99.25"))
    assert stored.next_bid_prices(99.27, 2) == [Decimal("99.25"), Decimal("99.20")]
    assert stored.next_ask_prices(99.27, 2) == [Decimal("99.30"), Decimal("99.35")]
    limit = Decimal("99.249999999999999999")
    assert stored.next_price_from_decimal(OrderSide.BUY, limit) == Price.from_str("99.20")
    assert stored.next_price_from_decimal(OrderSide.SELL, limit) == Price.from_str("99.25")
    with pytest.raises(ValueError, match="dated nominal"):
        stored.notional_value(stored.make_qty(10), stored.make_price(99.25))

    quote = {
        "instrument": str(instrument_id),
        "terms_id": json.loads(terms)[0]["id"],
        "trade_at": 102,
        "settlement_at": 110,
        "available_at": 102,
        "accrual_source_sha256": "b" * 64,
        "clean_percent": "99.25",
        "accrued_per_bond": "12.34",
    }

    payload = json.dumps(quote)
    assert stored.order_requirements(terms, payload, OrderSide.BUY, Decimal(10), 123) == (
        10_048_400_000_123,
        Decimal(0),
    )
    assert stored.order_requirements(terms, payload, OrderSide.SELL, Decimal(10), 123) == (
        123,
        Decimal(10),
    )
    with pytest.raises(ValueError, match="whole board lots"):
        stored.order_requirements(terms, payload, OrderSide.BUY, Decimal(9), 123)
    with pytest.raises(ValueError, match="nonnegative"):
        stored.order_requirements(terms, payload, OrderSide.BUY, Decimal(10), -1)

    if not perpetual:
        late = json.dumps(quote | {"settlement_at": stored.maturity_at})
        with pytest.raises(ValueError, match="lifecycle"):
            stored.order_requirements(terms, late, OrderSide.BUY, Decimal(10), 0)


def currency_listing(code: str, nominal: int) -> dict:
    """
    Build a typed CETS listing with an integral delivery quantity.
    """
    row: dict = SHARE.copy()
    del row["shareType"]
    return row | {
        "ticker": f"{code.upper()}RUB_TOM",
        "uid": code,
        "positionUid": f"position-{code}",
        "classCode": "CETS",
        "isin": "",
        "isoCurrencyName": code,
        "lot": 1000,
        "nominal": {"currency": code, "units": str(nominal), "nano": 0},
        "minPriceIncrement": {"nano": 2_500_000},
    }


@pytest.mark.asyncio
async def test_sandbox_providers_validate_combined_inventory_before_io(tmp_path: Path) -> None:
    """
    Reject conflicts across separately valid selections without opening a journal.
    """
    first, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    second = TBankInstrumentProvider.from_listings(
        json.dumps([["share", other], ["currency", currency_listing("kzt", 100)]]),
        200,
    )
    share, pair = (row[0] for row in second.mappings)
    path = tmp_path / "orders.journal"
    configure = TBankSandboxExecutionClientConfig.from_providers

    for selections, message in [
        ([], "empty sandbox"),
        ([(first, None), (second, [])], "empty sandbox"),
        ([(first, None), (first, None)], "duplicate reconciliation instrument"),
        ([(first, None), (second, [share])], "ambiguous position UID"),
        ([(first, None), (second, [pair])], "unsupported mixed"),
        ([(first, None), (second, [first.mappings[0][0]])], "unconfigured"),
    ]:
        with pytest.raises(RuntimeError, match=message):
            await configure("demo", "test-token", path, selections)
    assert not path.exists()


@pytest.mark.asyncio
async def test_sandbox_provider_rejects_invalid_selection_before_io(tmp_path: Path) -> None:
    """
    Reject invalid sandbox selections and budgets before broker I/O.
    """
    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    provider = TBankInstrumentProvider.from_listings(
        json.dumps(
            [["share", other], ["currency", currency_listing("kzt", 100)], ["share", SHARE]],
        ),
        100,
    )
    first, pair, last = (row[0] for row in provider.mappings)
    path = tmp_path / "orders.journal"
    configure = TBankSandboxExecutionClientConfig.from_provider

    for selection, message in [
        ([], "empty sandbox"),
        ([first, first], "duplicate requested"),
        ([first, last], "ambiguous position UID"),
        ([pair, last], "unsupported mixed"),
        ([InstrumentId.from_str("OTHER-TQBR.MOEX")], "unconfigured"),
    ]:
        with pytest.raises(RuntimeError, match=message):
            await configure("demo", "test-token", path, provider, selection)
    with pytest.raises(RuntimeError, match="ambiguous position UID"):
        await configure("demo", "test-token", path, provider)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await configure("../demo", "test-token", path, provider, [pair])
    with pytest.raises(RuntimeError, match="page limit"):
        await configure("demo", "test-token", path, provider, [pair], max_operation_pages=101)
    with pytest.raises(RuntimeError, match="snapshot age"):
        await configure("demo", "test-token", path, provider, [pair], max_age_ns=0)
    assert not path.exists()


@pytest.mark.asyncio
async def test_provider_filters_preserve_listing_order_and_reject_mismatched_ids() -> None:
    """
    Query local identities and reject an inconsistent batch before broker I/O.
    """
    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    provider = TBankInstrumentProvider.from_listings(
        json.dumps(
            [["share", other], ["currency", currency_listing("kzt", 100)], ["share", SHARE]],
        ),
        100,
    )
    first, pair, last = (row[0] for row in provider.mappings)
    assert provider.matching_ids({}) == [first, pair, last]
    assert provider.matching_ids({"ticker": "SBER", "family": "share"}) == [first, last]
    assert provider.matching_ids({"class_code": "TQBR", "exchange": "moex"}) == [last]
    assert provider.matching_ids({"family": "currency"}) == [pair]
    assert provider.matching_ids({"ticker": "sber"}) == []
    assert provider.matching_ids({"isin": "RU0009029540"}) == [first, last]
    assert provider.matching_ids({"position_uid": "position-uid", "class_code": "TQBR"}) == [last]
    assert provider.matching_ids({"uid": "kzt", "position_uid": "position-kzt"}) == [pair]
    assert provider.matching_ids({"figi": "share-uid"}) == []
    assert provider.matching_ids({"isin": "RU0009029540", "uid": "kzt"}) == []

    with pytest.raises(RuntimeError, match="outside filtered selection"):
        await provider.load("sandbox", "test-token", [first, last], filters={"uid": "other"})

    for invalid, reason in (
        ({"board": "TQBR"}, "unsupported T-Bank instrument filter"),
        ({"family": "stocks"}, "unknown instrument family"),
        ({"ticker": " SBER"}, "invalid manifest identity"),
    ):
        with pytest.raises(ValueError, match=reason):
            provider.matching_ids(invalid)

    with pytest.raises(RuntimeError, match="outside filtered selection"):
        await provider.load("sandbox", "test-token", [first, pair], filters={"family": "share"})

    assert await provider.load("sandbox", "test-token", filters={"family": "future"}) == []


def test_mixed_provider_preserves_quote_nominal_and_selection_order() -> None:
    """
    Price a multi-unit quote in RUB and reject changes to the deliverable.
    """
    fx = currency_listing("kzt", 100)
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["currency", fx], ["share", SHARE]]),
        100,
    )
    first, second = provider.mappings
    assert first[1:] == ("kzt", 4, 0, 1000)
    assert second[1:] == ("share-uid", 2, 0, 10)
    pair = provider.load_reference(first[0], json.dumps({"instrument": fx}), 101)
    assert isinstance(pair, CurrencyPair)
    assert pair.multiplier.as_decimal() == Decimal("0.01")
    amount = pair.notional_value(Quantity.from_int(10_000), Price.from_str("18.4525"))
    assert amount.as_decimal() == Decimal("1845.25")
    assert amount.currency == Currency.from_str("RUB")
    fx["nominal"]["currency"] = "amd"
    with pytest.raises(ValueError, match="conflicts with catalog"):
        provider.load_reference(first[0], json.dumps({"instrument": fx}), 101)


@pytest.mark.parametrize(("code", "units"), [("kzt", 100), ("xau", 1)])
def test_delivery_refresh_checks_broker_asset_identity(code: str, units: int) -> None:
    """
    Reject a changed or missing ISO code even when the nominal remains unchanged.
    """
    row = currency_listing(code, units)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    instrument_id = provider.mappings[0][0]

    for replacement in ("cny", None, ""):
        changed = row | {"isoCurrencyName": replacement}
        with pytest.raises(ValueError, match="delivery currency conflicts with catalog identity"):
            provider.load_reference(instrument_id, json.dumps({"instrument": changed}), 101)

    compact = {key: value for key, value in row.items() if key != "isoCurrencyName"}
    with pytest.raises(ValueError, match="conflicts with catalog"):
        provider.load_reference(instrument_id, json.dumps({"instrument": compact}), 101)

    upper = row | {
        "isoCurrencyName": code.upper(),
        "nominal": row["nominal"] | {"currency": code.upper()},
    }
    item = provider.load_reference(instrument_id, json.dumps({"instrument": upper}), 102)
    assert item.multiplier.as_decimal() == Decimal(1) / units


def test_delivery_preserves_multi_unit_lot_notional() -> None:
    """
    Distinguish a million-unit lot from a quote for ten thousand units.
    """
    row = currency_listing("uzs", 10_000) | {"lot": 1_000_000}
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    item = provider.load_reference(provider.mappings[0][0], json.dumps({"instrument": row}), 101)
    assert isinstance(item, CurrencyPair)
    assert item.multiplier.as_decimal() == Decimal("0.0001")
    assert item.lot_size == Quantity.from_int(1_000_000)
    amount = item.notional_value(item.lot_size, Price.from_str("65.0025"))
    assert amount.as_decimal() == Decimal("6500.25")
    assert amount.currency == Currency.from_str("RUB")


@pytest.mark.parametrize(
    ("code", "units", "reason"),
    [
        ("rub", 1, "deliverable asset cannot be its settlement currency"),
        ("xag", 100, "non-unit metal quote"),
        ("kzt", 3, "inexact deliverable multiplier"),
    ],
)
def test_delivery_rejects_unrepresentable_listing_before_registration(
    code: str,
    units: int,
    reason: str,
) -> None:
    """
    Reject self-delivery, non-unit metals and inexact native multipliers.
    """
    row = currency_listing(code, units)
    with pytest.raises(ValueError, match=reason):
        TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)


@pytest.mark.parametrize("code", ["xau", "xag", "xpt", "xpd"])
def test_metal_is_native_commodity(code: str) -> None:
    """
    Preserve the broker metal unit without FX or ounce conversions.
    """
    row = currency_listing(code, 1)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    item = provider.load_reference(provider.mappings[0][0], json.dumps({"instrument": row}), 100)
    assert isinstance(item, Commodity)
    assert item.multiplier.as_decimal() == Decimal(1)


@pytest.mark.parametrize(("code", "lot"), [("xau", 1), ("xag", 100), ("xpt", 1), ("xpd", 1)])
def test_metal_cash_delivery_reservation_and_sale(code: str, lot: int, tmp_path: Path) -> None:
    """
    Settle venue units on both legs and deny an uncovered second sale.
    """
    row = currency_listing(code, 1) | {"lot": lot}
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    item = provider.load_reference(provider.mappings[0][0], json.dumps({"instrument": row}), 100)
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([item])
    (item,) = catalog.instruments([str(item.id)])
    assert isinstance(item, Commodity)
    assert item.info["nautilus_delivery_currency"] == code.upper()
    asset = Currency.from_str(code.upper())
    rub = Currency.from_str("RUB")
    size = Quantity.from_int(lot)
    equity = {}
    balances = {}

    class MetalCycle(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(item.id)

        def on_quote(self, quote: QuoteTick) -> None:
            account = self.cache.account_for_venue(item.id.venue)

            balances[quote.ts_init] = (
                account.balance_total(rub).as_decimal(),
                account.balance_total(asset).as_decimal(),
                account.balance_locked(asset).as_decimal(),
            )

            if quote.ts_init == 3000:
                equity.update(self.portfolio.equity(venue=item.id.venue))

            if quote.ts_init <= 3000:
                buying = quote.ts_init == 1000
                self.submit_order(
                    self.order_factory.limit(
                        item.id,
                        OrderSide.BUY if buying else OrderSide.SELL,
                        size,
                        quote.ask_price if buying else Price.from_str("101.0000"),
                        time_in_force=TimeInForce.DAY,
                        post_only=False,
                    ),
                )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=item.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[
                Money.from_str("20000 RUB"),
                Money.from_decimal_exact(Decimal(0), asset),
            ],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(item)
        engine.add_strategy(MetalCycle(StrategyConfig()))
        engine.add_data(
            [
                QuoteTick(
                    item.id,
                    Price.from_str("99.0000" if ts < 4000 else "101.0000"),
                    Price.from_str("100.0000" if ts < 4000 else "102.0000"),
                    size,
                    size,
                    ts,
                    ts,
                )
                for ts in (1000, 2000, 3000, 4000, 5000)
            ],
        )
        engine.run()
        assert balances[2000] == (20000 - lot * 100, lot, 0)
        assert balances[3000] == (20000 - lot * 100, lot, lot)
        assert equity[rub].as_decimal() == 20000 - lot * 100
        assert equity[asset].as_decimal() == lot
        assert balances[5000] == (20000 + lot, 0, 0)
        statuses = [order.status for order in engine.cache.orders()]
        assert statuses.count(OrderStatus.FILLED) == 2
        assert statuses.count(OrderStatus.DENIED) == 1
        assert not engine.cache.positions_open()
        assert (
            engine.cache.get_xrate_in_window(item.id.venue, asset, rub, PriceType.ASK, 0, 5000)
            is None
        )
    finally:
        engine.dispose()


def test_mixed_provider_rejects_ambiguous_family() -> None:
    """
    Reject a mislabeled or ambiguous listing before client registration.
    """
    with pytest.raises(ValueError, match="listing family"):
        TBankInstrumentProvider.from_listings(json.dumps([["fund", SHARE]]), 100)
    with pytest.raises(ValueError, match="listing family"):
        TBankInstrumentProvider.from_listings(
            json.dumps([["share", SHARE | {"focusType": "equity"}]]),
            100,
        )


class _FuturesMarginProbe(Strategy):
    instrument_id: InstrumentId
    side: OrderSide
    submitted = False

    def on_start(self) -> None:
        self.subscribe_quotes(self.instrument_id)

    def on_quote(self, quote: QuoteTick) -> None:
        if self.submitted:
            return

        self.submitted = True
        self.submit_order(
            self.order_factory.limit(
                quote.instrument_id,
                self.side,
                Quantity.from_int(2),
                Price.from_str("20.00" if self.side == OrderSide.BUY else "110.00"),
                time_in_force=TimeInForce.DAY,
            ),
        )

    def on_order_accepted(self, event: OrderAccepted) -> None:
        self.modify_order(event.client_order_id, price=Price.from_str("75.00"))

    def on_order_updated(self, event: OrderUpdated) -> None:
        self.modify_order(event.client_order_id, quantity=Quantity.from_int(3))


def _check_futures_margin(future: FuturesContract, side: OrderSide) -> None:
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=future.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("21 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            default_leverage=Decimal(10),
        )
        engine.add_instrument(future)
        strategy = _FuturesMarginProbe(StrategyConfig())
        strategy.instrument_id = future.id
        strategy.side = side
        engine.add_strategy(strategy)
        size = Quantity.from_int(2)
        engine.add_data(
            [
                QuoteTick(
                    future.id,
                    Price.from_str("100.00"),
                    Price.from_str("100.01"),
                    size,
                    size,
                    ts,
                    ts,
                )
                for ts in (1000, 2000)
            ],
        )
        engine.run()
        account = engine.cache.account_for_venue(future.id.venue)

        for price in ("20.00", "100.00", "150.00"):
            mark = Price.from_str(price)
            assert account.calculate_initial_margin(future, size, mark) == Money.from_str("30 RUB")
            for direction, expected in [(OrderSide.BUY, "20.002"), (OrderSide.SELL, "30")]:
                required = account.calculate_initial_margin(
                    future,
                    size,
                    mark,
                    order_side=direction,
                )
                assert required.as_decimal() == Decimal(expected)
        (order,) = engine.cache.orders()
        if side == OrderSide.BUY:
            assert order.status == OrderStatus.ACCEPTED
            assert order.quantity == size
            assert order.price == Price.from_str("75.00")
            assert isinstance(order.events()[-1], OrderModifyDenied)
            assert account.initial_margin(future.id).as_decimal() == Decimal("20.002")
            assert account.balance_free().as_decimal() == Decimal("0.998")
        else:
            assert order.status == OrderStatus.DENIED
            assert account.balance_free().as_decimal() == Decimal(21)
    finally:
        engine.dispose()


def _future_listing(asset_type: str, underlying: str) -> dict:
    row: dict = SHARE.copy()
    del row["shareType"]
    row.update(
        ticker="TESTF",
        classCode="SPBFUT",
        lot=1,
        isin="",
        assetType=asset_type,
        basicAsset=underlying,
        basicAssetSize={"units": "100"},
        futuresType="DELIVERY_TYPE_PHYSICAL_DELIVERY",
        firstTradeDate="1970-01-01T00:00:00.000000001Z",
        expirationDate="1971-01-01T00:00:00Z",
        minPriceIncrementAmount={"nano": 10_000_000},
        initialMarginOnBuy={"currency": "rub", "units": "10", "nano": 1_000_000},
        initialMarginOnSell={"currency": "rub", "units": "15"},
    )
    return row


@pytest.mark.parametrize(
    ("last", "end"),
    [
        (None, 31_536_000_000_000_000),
        ("1970-12-31T16:00:00Z", 31_507_200_000_000_000),
        ("1971-01-01T21:00:00Z", 31_536_000_000_000_000),
    ],
)
def test_archived_future_trading_cutoff(last: str | None, end: int) -> None:
    """
    Preserve broker dates while limiting native matching to the trading window.
    """
    row = _future_listing("TYPE_SECURITY", "SBER")
    if last is not None:
        row["lastTradeDate"] = last
    provider = TBankInstrumentProvider.from_listings(json.dumps([["future", row]]), 100)
    restored = TBankInstrumentProvider.from_snapshot_json(provider.snapshot_json())
    key = restored.mappings[0][0]
    size = Quantity.from_int(1)
    quote = QuoteTick(key, Price.from_str("100.00"), Price.from_str("100.01"), size, size, 100, 101)
    future = restored.load_futures_reference(json.dumps({"instrument": row}), 101, quote)
    assert future.expiration_ns == end
    window = restored.derivative_trading_window_ns(key)
    if last is None:
        assert window is None
    else:
        assert window is not None
        assert window[2] == 31_536_000_000_000_000
        assert min(window[1:]) == end


def test_confirmed_future_margin_deadline(tmp_path: Path) -> None:
    """
    Expire additional exposure without releasing existing collateral.
    """
    row = _future_listing("TYPE_SECURITY", "SBER")
    row["lastTradeDate"] = "1970-12-31T12:00:00Z"
    start = 1_000_000_000
    listings = json.dumps([["future", row]])
    provider = TBankInstrumentProvider.from_listings(listings, start + 10)
    (mapping,) = provider.mappings
    key = mapping[0]

    columns = [
        "SECID",
        "BOARDID",
        "MINSTEP",
        "STEPPRICE",
        "LASTTRADEDATE",
        "LASTDELDATE",
        "IMTIME",
        "INITIALMARGIN",
    ]

    def snapshot(**changes: object) -> MoexContractSnapshot:
        fields = {
            "SECID": "TESTF",
            "BOARDID": "RFUD",
            "MINSTEP": 0.01,
            "STEPPRICE": 0.01,
            "LASTTRADEDATE": "1970-12-31",
            "LASTDELDATE": "1971-01-01",
            "IMTIME": "1970-01-01 03:00:01",
            "INITIALMARGIN": 15,
        }

        values = [changes.get(name, fields[name]) for name in columns]
        body = json.dumps({"securities": {"columns": columns, "data": [values]}})
        return MoexContractSnapshot.from_response(body.encode(), start + 15, "RFUD", "TESTF")

    def quote(ts: int) -> QuoteTick:
        return QuoteTick(
            key,
            Price.from_str("100.00"),
            Price.from_str("100.01"),
            Quantity.from_int(5),
            Quantity.from_int(5),
            ts,
            ts,
        )

    load = provider.load_confirmed_future
    ref = quote(start + 20)
    at = start + 30
    observed = snapshot()

    compare = provider.compare_futures_terms_json
    report = json.loads(compare(observed, at, 20, 30))
    assert report["instrument_id"] == str(key)
    assert report["conflicts"] == []
    assert report["deadline_ns"] == at
    assert report["exchange_source_sha256"] == observed.source_sha256
    assert report["broker_received_ns"] == start + 10
    assert report["exchange_received_ns"] == start + 15
    assert report["margin_published_ns"] == start
    assert isinstance(report["broker_buy_margin_rub"], str)
    assert Decimal(report["broker_buy_margin_rub"]) == Decimal("10.001")
    assert Decimal(report["exchange_tick_rub"]) == Decimal("0.01")
    different = snapshot(STEPPRICE=0.01001, INITIALMARGIN=None)
    issues = json.loads(compare(different, at, 15, 29))
    assert issues["conflicts"] == [
        "tick_value",
        "initial_margin",
        "stale_broker_reference",
        "stale_margin",
    ]
    assert Decimal(issues["exchange_tick_rub"]) == Decimal("0.01001")
    assert Decimal(issues["broker_tick_rub"]) == Decimal("0.01")
    assert issues["exchange_initial_margin_rub"] is None
    with pytest.raises(ValueError, match="observation clocks"):
        compare(observed, start + 14, 500, 100)
    with pytest.raises(ValueError, match="window mismatch"):
        compare(snapshot(LASTTRADEDATE="1970-12-30"), at, 500, 100)
    with pytest.raises(ValueError, match="grid mismatch"):
        provider.confirmed_futures_margin(different, at, 500, 100)

    for changes, reason in [
        ({"IMTIME": None}, "missing RFUD"),
        ({"INITIALMARGIN": 10.001}, "margin mismatch"),
        ({"STEPPRICE": 0.02}, "grid mismatch"),
        ({"MINSTEP": 0.02}, "grid mismatch"),
        ({"LASTTRADEDATE": "1970-12-30"}, "window mismatch"),
    ]:
        with pytest.raises(ValueError, match=reason):
            load(snapshot(**changes), ref, at, 500, 100)

    with pytest.raises(ValueError, match="observation clocks"):
        load(observed, ref, start + 19, 500, 100)
    with pytest.raises(ValueError, match="stale RFUD"):
        load(observed, ref, at, 500, 29)
    with pytest.raises(ValueError, match="stale RFUD"):
        load(observed, ref, at, 19, 100)

    with pytest.raises(ValueError, match="stale RFUD quote"):
        load(observed, quote(start + 1), at, 25, 100)

    future = load(observed, ref, at, 500, 100)
    window = provider.derivative_trading_window_ns(key)
    assert window is not None
    assert future.expiration_ns == window[1] < window[2]
    deadline = start + 100
    assert provider.confirmed_futures_margin(observed, at, 500, 100) == ("10.001", "15", deadline)
    assert provider.confirmed_futures_margin(observed, at, 20, 100)[2] == at
    assert future.ts_init == at
    assert future.info["nautilus.futures_margin_valid_through_ns.v1"] == deadline
    assert future.info["moex_rfud_source_sha256"] == observed.source_sha256
    assert future.info["moex_rfud_im_time_ns"] == start
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([future])
    (stored,) = catalog.instruments([str(key)])
    assert isinstance(stored, FuturesContract)
    assert stored.info == future.info
    assert stored.expiration_ns == window[1]
    denials = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(key)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init > deadline:
                (working,) = self.cache.orders_open(instrument_id=key)
                if quote.ts_init == deadline + 2:
                    account = self.cache.account_for_venue(key.venue)
                    assert account is not None
                    assert account.initial_margin(key).as_decimal() == Decimal("20.002")
                    self.modify_order(working.client_order_id, quantity=Quantity.from_int(1))
                    return

                self.modify_order(working.client_order_id, quantity=Quantity.from_int(3))

            self.submit_order(
                self.order_factory.limit(
                    key,
                    OrderSide.BUY,
                    Quantity.from_int(2),
                    Price.from_str("90.00"),
                    time_in_force=TimeInForce.DAY,
                ),
            )

        def on_order_denied(self, event: OrderDenied) -> None:
            denials.append(str(event.reason))

        def on_order_modify_denied(self, event: OrderModifyDenied) -> None:
            denials.append(str(event.reason))

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=key.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("1000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(stored)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data([quote(deadline + offset) for offset in range(3)])
        engine.run()
        assert len(denials) == 2
        assert all("outside its admission window" in reason for reason in denials)
        account = engine.cache.account_for_venue(key.venue)
        assert account is not None
        assert account.initial_margin(key).as_decimal() == Decimal("10.001")
        assert account.balance_free().as_decimal() == Decimal("989.999")
    finally:
        engine.dispose()


class _MarginHistoryProbe(Strategy):
    instrument_id: InstrumentId
    observations: list[tuple[int, int, Decimal]]
    balances: list[tuple[int, Decimal, Decimal]]

    def on_start(self) -> None:
        self.subscribe_quotes(self.instrument_id)
        self._observe(0)

    def on_quote(self, quote: QuoteTick) -> None:
        self._observe(quote.ts_init)
        if quote.ts_init == 200:
            self.submit_order(
                self.order_factory.limit(
                    self.instrument_id,
                    OrderSide.BUY,
                    Quantity.from_int(2),
                    Price.from_str("20.00"),
                    time_in_force=TimeInForce.DAY,
                ),
            )
        elif self.observations[0][1] == 101:
            account = self.cache.account_for_venue(self.instrument_id.venue)
            self.balances.append(
                (
                    quote.ts_init,
                    account.initial_margin(self.instrument_id).as_decimal(),
                    account.balance_free().as_decimal(),
                ),
            )

    def _observe(self, ts: int) -> None:
        contract = self.cache.instrument(self.instrument_id)
        assert isinstance(contract, FuturesContract)
        buy = contract.info["nautilus.futures_margin_per_lot.v1"]["buy"]
        self.observations.append((ts, contract.ts_init, Decimal(buy)))


def _margin_run(
    tmp_path: Path,
    start: int | None,
    chunk_size: int | None,
    *,
    balance: str,
    quotes: list[tuple[int, str]],
    definitions_first: bool,
) -> tuple[BacktestRunConfig, InstrumentId]:
    row = _future_listing("TYPE_SECURITY", "SBER")
    provider = TBankInstrumentProvider.from_listings(json.dumps([["future", row]]), 100)
    instrument_id = provider.mappings[0][0]
    size = Quantity.from_int(1)

    def quote(ts: int, ask: str = "100.01") -> QuoteTick:
        return QuoteTick(
            instrument_id,
            Price.from_str("100.00"),
            Price.from_str(ask),
            size,
            size,
            ts,
            ts,
        )

    first = provider.load_futures_reference(json.dumps({"instrument": row}), 101, quote(101))
    row["initialMarginOnBuy"]["units"] = "25"
    next_contract = provider.load_futures_reference(
        json.dumps({"instrument": row}),
        500,
        quote(500),
    )
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([first, next_contract])
    catalog.write_quotes([quote(ts, ask) for ts, ask in quotes])

    venue = BacktestVenueConfig(
        name="MOEX",
        oms_type=OmsType.NETTING,
        account_type=AccountType.MARGIN,
        book_type=BookType.L1_MBP,
        base_currency=Currency.from_str("RUB"),
        starting_balances=[balance],
        fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
    )

    streams = [NautilusDataType.QuoteTick, NautilusDataType.Instrument]
    if definitions_first:
        streams.reverse()

    config = BacktestRunConfig(
        venues=[venue],
        data=[
            BacktestDataConfig(
                data_type=kind,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=instrument_id,
            )
            for kind in streams
        ],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        start=start,
        end=800,
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    return config, instrument_id


@pytest.mark.parametrize("chunk_size", [None, 1])
def test_instrument_request_respects_margin_receipt_time(
    tmp_path: Path,
    chunk_size: int | None,
) -> None:
    """
    Query the same catalog before and after the broker's margin update.
    """
    base, key = _margin_run(
        tmp_path,
        150,
        chunk_size,
        balance="60 RUB",
        quotes=[(200, "100.01"), (600, "100.01")],
        definitions_first=True,
    )

    config = BacktestRunConfig(
        venues=base.venues,
        data=base.data,
        engine=BacktestEngineConfig(
            bypass_logging=True,
            run_analysis=False,
            catalogs=[DataCatalogConfig(path=str(tmp_path), read_only=True)],
        ),
        start=base.start,
        end=base.end,
        chunk_size=chunk_size,
        raise_exception=True,
    )

    observed = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(key)

        def on_quote(self, quote: QuoteTick) -> None:
            self.request_instrument(quote.instrument_id)

        def on_data_response(self, response):
            contract = response.data
            margin = contract.info["nautilus.futures_margin_per_lot.v1"]["buy"]
            observed.append((self.clock.timestamp_ns(), contract.ts_init, Decimal(margin)))

    node = BacktestNode([config])
    try:
        node.build()
        node.add_strategy(config.id, Reader(StrategyConfig()))
        assert len(node.run()) == 1
        assert observed == [(200, 101, Decimal("10.001")), (600, 500, Decimal("25.001"))]
    finally:
        node.dispose()


class _FuturesPositionProbe(Strategy):
    instrument_id: InstrumentId
    entry_type: OrderType
    balances: dict[int, tuple[Decimal, Decimal]]

    fill_margins: list[tuple[int, Decimal]]

    def on_order_filled(self, event: OrderFilled) -> None:
        account = self.cache.account_for_venue(self.instrument_id.venue)
        margin = account.initial_margin(self.instrument_id)
        self.fill_margins.append(
            (event.ts_event, margin.as_decimal() if margin is not None else Decimal(0)),
        )

    def on_start(self) -> None:
        self.subscribe_quotes(self.instrument_id)

    def on_quote(self, quote: QuoteTick) -> None:
        ts = quote.ts_init
        if ts == 200:
            if self.entry_type == OrderType.TRAILING_STOP_LIMIT:
                entry = self.order_factory.trailing_stop_limit(
                    self.instrument_id,
                    OrderSide.BUY,
                    Quantity.from_int(2),
                    price=None,
                    limit_offset=Decimal("0.99"),
                    trailing_offset=Decimal("0.99"),
                    trailing_offset_type=TrailingOffsetType.PRICE,
                    trigger_type=TriggerType.BID_ASK,
                    emulation_trigger=TriggerType.BID_ASK,
                    time_in_force=TimeInForce.DAY,
                )
            else:
                create = (
                    self.order_factory.limit_if_touched
                    if self.entry_type == OrderType.LIMIT_IF_TOUCHED
                    else self.order_factory.stop_limit
                )
                entry = create(
                    self.instrument_id,
                    OrderSide.BUY,
                    Quantity.from_int(2),
                    price=Price.from_str("101.00"),
                    trigger_price=Price.from_str("101.00"),
                    trigger_type=TriggerType.BID_ASK,
                    emulation_trigger=TriggerType.BID_ASK,
                    time_in_force=TimeInForce.DAY,
                )
            self.submit_order(entry)
            return

        account = self.cache.account_for_venue(self.instrument_id.venue)
        margin = account.initial_margin(self.instrument_id)

        self.balances[ts] = (
            margin.as_decimal() if margin is not None else Decimal(0),
            account.balance_free().as_decimal(),
        )

        if ts in (500, 600):
            closing = ts == 600
            self.submit_order(
                self.order_factory.limit(
                    self.instrument_id,
                    OrderSide.SELL if closing else OrderSide.BUY,
                    Quantity.from_int(2 if closing else 1),
                    Price.from_str("100.00" if closing else "90.00"),
                    reduce_only=closing,
                    time_in_force=TimeInForce.DAY,
                ),
            )


@pytest.mark.parametrize(
    "entry_type",
    [OrderType.STOP_LIMIT, OrderType.LIMIT_IF_TOUCHED, OrderType.TRAILING_STOP_LIMIT],
)
@pytest.mark.parametrize("chunk_size", [None, 1])
def test_futures_margin_survives_emulator_fill_and_reprices_before_risk(
    tmp_path: Path,
    chunk_size: int | None,
    entry_type: OrderType,
) -> None:
    """
    Revalue an emulated entry before a same-time quote, deny expansion and allow exit.
    """
    first_ask = "102.00" if entry_type == OrderType.LIMIT_IF_TOUCHED else "100.01"
    config, instrument_id = _margin_run(
        tmp_path,
        150,
        chunk_size,
        balance="60 RUB",
        quotes=[(200, first_ask), *[(ts, "101.00") for ts in (300, 400, 500, 600, 700)]],
        definitions_first=True,
    )
    node = BacktestNode([config])
    try:
        node.build()
        probe = _FuturesPositionProbe(StrategyConfig())
        probe.instrument_id = instrument_id
        probe.entry_type = entry_type
        probe.balances = {}
        probe.fill_margins = []
        node.add_strategy(config.id, probe)
        assert len(node.run()) == 1
        # Each quote displays one lot. Partial entry holds the outstanding
        # lot plus the filled lot. A reduce-only exit releases one at a time.
        assert probe.fill_margins == [
            (300, Decimal("20.002")),
            (300, Decimal("20.002")),
            (600, Decimal("25.001")),
            (600, Decimal(0)),
        ]
        assert probe.balances[400] == (Decimal("20.002"), Decimal("39.998"))
        assert probe.balances[500] == (Decimal("50.002"), Decimal("9.998"))
        assert probe.balances[600] == probe.balances[500]
        assert probe.balances[700] == (Decimal(0), Decimal(58))
        account = probe.cache.account_for_venue(instrument_id.venue)
        (revision,) = (event for event in account.events if event.ts_event == 500)
        assert revision.ts_init == 500
        assert revision.balances[0].locked.as_decimal() == Decimal("50.002")
        assert revision.balances[0].free.as_decimal() == Decimal("9.998")
        assert revision.margins[0].instrument_id == instrument_id
        assert revision.margins[0].initial.as_decimal() == Decimal("50.002")
        orders = sorted(probe.cache.orders(), key=lambda order: order.ts_init)
        assert [order.status for order in orders] == [
            OrderStatus.FILLED,
            OrderStatus.DENIED,
            OrderStatus.FILLED,
        ]
        assert any(isinstance(event, OrderReleased) for event in orders[0].events())
        assert not probe.cache.positions_open()
    finally:
        node.dispose()


class _ProtectiveFuturesProbe(Strategy):
    instrument_id: InstrumentId
    touched: bool
    held: bool

    def on_start(self) -> None:
        self.held = False
        self.subscribe_quotes(self.instrument_id)

    def on_quote(self, quote: QuoteTick) -> None:
        if quote.ts_init == 200:
            self.submit_order(
                self.order_factory.limit(
                    self.instrument_id,
                    OrderSide.SELL,
                    Quantity.from_int(2),
                    quote.bid_price,
                    time_in_force=TimeInForce.DAY,
                ),
            )
        elif quote.ts_init == 300:
            (target,) = self.cache.positions_open()
            assert target.is_short
            create = (
                self.order_factory.limit_if_touched
                if self.touched
                else self.order_factory.stop_limit
            )
            self.submit_order(
                create(
                    self.instrument_id,
                    OrderSide.BUY,
                    Quantity.from_int(1),
                    price=Price.from_str("101.00"),
                    trigger_price=Price.from_str("100.01" if self.touched else "101.00"),
                    time_in_force=TimeInForce.IOC,
                    trigger_type=TriggerType.BID_ASK,
                    emulation_trigger=TriggerType.BID_ASK,
                    reduce_only=True,
                ),
                position_id=target.id,
            )
        elif quote.ts_init == 350:
            self.held = any(order.status == OrderStatus.EMULATED for order in self.cache.orders())


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("touched", [True, False])
def test_futures_protective_ioc_releases_once_on_short_position(
    tmp_path: Path,
    chunk_size: int | None,
    touched: bool,
) -> None:
    """
    Cover one of two short contracts on the triggering quote.
    """
    before, after = ("101.00", "100.01") if touched else ("100.01", "101.00")
    config, instrument_id = _margin_run(
        tmp_path,
        150,
        chunk_size,
        balance="200 RUB",
        quotes=[(200, before), (300, before), (350, before), (400, after), (500, after)],
        definitions_first=True,
    )
    node = BacktestNode([config])
    try:
        node.build()
        probe = _ProtectiveFuturesProbe(StrategyConfig())
        probe.instrument_id = instrument_id
        probe.touched = touched
        node.add_strategy(config.id, probe)
        assert len(node.run()) == 1
        entry, cover = sorted(probe.cache.orders(), key=lambda order: order.ts_init)
        assert probe.held
        assert entry.status == cover.status == OrderStatus.FILLED
        assert cover.is_reduce_only
        assert [e.ts_event for e in cover.events() if isinstance(e, OrderReleased)] == [400]
        (position,) = probe.cache.positions_open()
        assert entry.position_id == cover.position_id == position.id
        assert position.is_short
        assert position.quantity == Quantity.from_int(1)
    finally:
        node.dispose()


class _FuturesReversalProbe(Strategy):
    instrument_id: InstrumentId
    long: bool
    exit_id: ClientOrderId
    margins: dict[int, Decimal]

    def on_start(self) -> None:
        self.subscribe_quotes(self.instrument_id)

    def on_quote(self, quote: QuoteTick) -> None:
        ts = quote.ts_init
        buy = OrderSide.BUY
        sell = OrderSide.SELL

        if ts == 200:
            self.submit_order(
                self.order_factory.limit(
                    self.instrument_id,
                    buy if self.long else sell,
                    Quantity.from_int(2),
                    quote.ask_price if self.long else quote.bid_price,
                    time_in_force=TimeInForce.DAY,
                ),
            )
            return

        account = self.cache.account_for_venue(self.instrument_id.venue)
        self.margins[ts] = account.initial_margin(self.instrument_id).as_decimal()
        if ts in (300, 650, 700):
            order = self.order_factory.limit(
                self.instrument_id,
                sell if self.long else buy,
                Quantity.from_int(2 if ts == 300 else 1),
                Price.from_str("110.00" if self.long else "90.00"),
                time_in_force=TimeInForce.DAY,
            )

            if ts == 300:
                self.exit_id = order.client_order_id
            self.submit_order(order)
        elif ts in (400, 500, 600):
            lots = {400: 3, 500: 4, 600: 2}[ts]
            self.modify_order(self.exit_id, quantity=Quantity.from_int(lots))
        elif ts == 750:
            orders = sorted(self.cache.orders_open(), key=lambda order: order.ts_init)
            assert [order.status for order in orders] == [
                OrderStatus.ACCEPTED,
                OrderStatus.ACCEPTED,
            ]
            price = quote.bid_price if self.long else quote.ask_price
            self.modify_orders([(order.client_order_id, None, price, None) for order in orders])


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("long", [True, False])
def test_futures_margin_offsets_exit_once_across_orders_and_amendments(
    tmp_path: Path,
    long: bool,
    chunk_size: int | None,
) -> None:
    """
    Cover two exit lots once and reserve only the excess on the opposite side.
    """
    times = (200, 300, 400, 450, 500, 550, 600, 650, 700, 750, 775)
    config, instrument_id = _margin_run(
        tmp_path,
        150,
        chunk_size,
        balance="70 RUB",
        quotes=[(ts, "100.01") for ts in times],
        definitions_first=True,
    )
    node = BacktestNode([config])
    try:
        node.build()
        probe = _FuturesReversalProbe(StrategyConfig())
        probe.instrument_id = instrument_id
        probe.long = long
        probe.margins = {}
        node.add_strategy(config.id, probe)
        assert len(node.run()) == 1
        held = Decimal("20.002") if long else Decimal(30)
        revised = Decimal("50.002") if long else Decimal(30)
        extra = Decimal(15) if long else Decimal("10.001")
        revised_extra = Decimal(15) if long else Decimal("25.001")
        assert probe.margins == {
            300: held,
            400: held,
            450: held + extra,
            500: revised + revised_extra,
            550: revised + revised_extra,
            600: revised + revised_extra,
            650: revised,
            700: revised + revised_extra,
            750: revised + revised_extra,
            775: revised_extra,
        }
        entry, exit_order, first, second = sorted(
            probe.cache.orders(),
            key=lambda order: order.ts_init,
        )
        assert entry.status == OrderStatus.FILLED
        assert exit_order.status == OrderStatus.FILLED
        assert exit_order.quantity == Quantity.from_int(2)
        assert [
            event.ts_event for event in exit_order.events() if isinstance(event, OrderModifyDenied)
        ] == [500]
        assert first.status == OrderStatus.FILLED
        assert second.status == OrderStatus.DENIED
        (position,) = probe.cache.positions_open()
        assert position.quantity == Quantity.from_int(1)
        assert position.is_short == long
        account = probe.cache.account_for_venue(instrument_id.venue)
        assert account.balance_free().as_decimal() == Decimal("69.98") - revised_extra
    finally:
        node.dispose()


class _MixedFuturesProbe(Strategy):
    contracts: tuple[FuturesContract, FuturesContract]

    def on_start(self) -> None:
        self.subscribe_quotes(self.contracts[0].id)

    def on_quote(self, quote: QuoteTick) -> None:
        if quote.ts_init != 300:
            return

        pair = self.order_factory.generate_order_list_id()
        trader = self.trader_id
        assert trader is not None
        self.submit_order_list(
            [
                LimitOrder(
                    trader_id=trader,
                    strategy_id=self.strategy_id,
                    instrument_id=contract.id,
                    client_order_id=self.order_factory.generate_client_order_id(),
                    order_side=OrderSide.BUY,
                    quantity=Quantity.from_int(1),
                    price=Price.from_str("90.00"),
                    time_in_force=TimeInForce.GTC,
                    post_only=False,
                    reduce_only=False,
                    quote_quantity=False,
                    init_id=UUID4(),
                    ts_init=self.clock.timestamp_ns(),
                    order_list_id=pair,
                )
                for contract in self.contracts
            ],
        )


@pytest.mark.parametrize("expensive_first", [False, True])
@pytest.mark.parametrize("balance", [55, 65])
def test_mixed_futures_margin_uses_each_contract_and_one_balance(
    expensive_first: bool,
    balance: int,
) -> None:
    """
    Two buy limits require 10 + 50 RUB regardless of the list representative.
    """

    def quote(instrument_id: InstrumentId, ts: int) -> QuoteTick:
        size = Quantity.from_int(2)

        return QuoteTick(
            instrument_id,
            Price.from_str("100.00"),
            Price.from_str("100.01"),
            size,
            size,
            ts,
            ts,
        )

    def contract(ticker: str, margin: int) -> FuturesContract:
        row = _future_listing("TYPE_SECURITY", "SBER")
        row["ticker"] = ticker
        row["initialMarginOnBuy"] = {"currency": "rub", "units": str(margin)}
        provider = TBankInstrumentProvider.from_listings(json.dumps([["future", row]]), 100)
        return provider.load_futures_reference(
            json.dumps({"instrument": row}),
            101,
            quote(provider.mappings[0][0], 101),
        )

    low, high = contract("TESTF", 10), contract("TESTG", 50)
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=low.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str(f"{balance} RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(low)
        engine.add_instrument(high)
        probe = _MixedFuturesProbe(StrategyConfig())
        probe.contracts = (high, low) if expensive_first else (low, high)
        engine.add_strategy(probe)
        engine.add_data([quote(item.id, ts) for ts in (200, 300, 400) for item in (low, high)])
        engine.run()
        account = engine.cache.account_for_venue(low.id.venue)
        status = OrderStatus.ACCEPTED if balance >= 60 else OrderStatus.DENIED
        assert [order.status for order in engine.cache.orders()] == [status, status]

        if balance >= 60:
            assert account.initial_margin(low.id).as_decimal() == Decimal(10)
            assert account.initial_margin(high.id).as_decimal() == Decimal(50)
            assert account.balance_free().as_decimal() == Decimal(balance - 60)
        else:
            assert account.initial_margin(low.id) is None
            assert account.initial_margin(high.id) is None
            assert account.balance_free().as_decimal() == Decimal(balance)
    finally:
        engine.dispose()


class _FuturesListReduction(Strategy):
    instrument_id: InstrumentId
    margins: dict[int, Decimal]

    def on_start(self) -> None:
        self.subscribe_quotes(self.instrument_id)

    def on_quote(self, quote: QuoteTick) -> None:
        if quote.ts_init == 550:
            self.submit_order_list(
                [
                    self.order_factory.limit(
                        self.instrument_id,
                        OrderSide.BUY,
                        Quantity.from_int(2),
                        Price.from_str(price),
                        time_in_force=TimeInForce.DAY,
                    )
                    for price in ("99.00", "98.00")
                ],
            )
            return

        account = self.cache.account_for_venue(self.instrument_id.venue)
        self.margins[quote.ts_init] = account.initial_margin(self.instrument_id).as_decimal()
        if quote.ts_init == 600:
            first, second = sorted(self.cache.orders_open(), key=lambda order: order.price)
            one = Quantity.from_int(1)
            self.modify_orders(
                [
                    (first.client_order_id, one, None, None),
                    (second.client_order_id, one, Price.from_str("97.00"), None),
                ],
            )


@pytest.mark.parametrize("chunk_size", [None, 1])
def test_futures_margin_released_after_order_list_reductions(
    tmp_path: Path,
    chunk_size: int | None,
) -> None:
    """
    Release excess margin after resizing two members of a futures order list.
    """
    config, instrument_id = _margin_run(
        tmp_path,
        150,
        chunk_size,
        balance="110 RUB",
        quotes=[(ts, "100.01") for ts in (550, 600, 700)],
        definitions_first=True,
    )
    node = BacktestNode([config])
    try:
        node.build()
        probe = _FuturesListReduction(StrategyConfig())
        probe.instrument_id = instrument_id
        probe.margins = {}
        node.add_strategy(config.id, probe)
        assert len(node.run()) == 1
        assert probe.margins == {600: Decimal("100.004"), 700: Decimal("50.002")}
        first, second = sorted(probe.cache.orders_open(), key=lambda order: order.price)
        assert first.order_list_id is not None
        assert first.order_list_id == second.order_list_id
        assert first.quantity == second.quantity == Quantity.from_int(1)
        assert first.price == Price.from_str("97.00")
        assert second.price == Price.from_str("98.00")
    finally:
        node.dispose()


class _TargetedFuturesExitProbe(Strategy):
    instrument_id: InstrumentId
    long: bool
    first: ClientOrderId

    def on_start(self) -> None:
        self.subscribe_quotes(self.instrument_id)

    def on_quote(self, quote: QuoteTick) -> None:
        ts = quote.ts_init
        if ts == 200:
            self.submit_order(
                self.order_factory.limit(
                    self.instrument_id,
                    OrderSide.BUY if self.long else OrderSide.SELL,
                    Quantity.from_int(2),
                    quote.ask_price if self.long else quote.bid_price,
                    time_in_force=TimeInForce.DAY,
                ),
            )
        elif ts == 500:
            self.cancel_order(self.first)
        elif ts in (300, 400, 600):
            (position,) = self.cache.positions_open()
            order = self.order_factory.limit(
                self.instrument_id,
                OrderSide.SELL if self.long else OrderSide.BUY,
                Quantity.from_int(2),
                Price.from_str("110.00" if self.long else "90.00"),
                time_in_force=TimeInForce.DAY,
                reduce_only=True,
            )

            if ts == 300:
                self.first = order.client_order_id
            self.submit_order(order, position_id=position.id)


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("long", [True, False])
def test_targeted_futures_exits_share_position_until_cancel(
    tmp_path: Path,
    long: bool,
    chunk_size: int | None,
) -> None:
    """
    Deny a competing exit until the first order releases the position.
    """
    config, instrument_id = _margin_run(
        tmp_path,
        150,
        chunk_size,
        balance="200 RUB",
        quotes=[(ts, "100.01") for ts in (200, 300, 400, 500, 600, 700)],
        definitions_first=True,
    )
    node = BacktestNode([config])
    try:
        node.build()
        probe = _TargetedFuturesExitProbe(StrategyConfig())
        probe.instrument_id = instrument_id
        probe.long = long
        node.add_strategy(config.id, probe)
        assert len(node.run()) == 1
        orders = sorted(probe.cache.orders(), key=lambda order: order.ts_init)
        assert [order.status for order in orders] == [
            OrderStatus.FILLED,
            OrderStatus.CANCELED,
            OrderStatus.DENIED,
            OrderStatus.ACCEPTED,
        ]
        assert "combined derivative exits" in str(orders[2].events()[-1].reason)
        (position,) = probe.cache.positions_open()
        assert position.quantity == Quantity.from_int(2)
        assert position.is_long == long
    finally:
        node.dispose()


class _FuturesExitPriorityProbe(Strategy):
    instrument_id: InstrumentId
    reduce_first: bool
    amend: bool

    def on_start(self) -> None:
        self.subscribe_quotes(self.instrument_id)

    def on_quote(self, quote: QuoteTick) -> None:
        ts = quote.ts_init
        if ts not in (200, 500, 550, 600):
            return

        if ts == 600 and self.amend:
            orders = sorted(self.cache.orders_open(), key=lambda order: order.ts_init)
            self.modify_orders(
                [(order.client_order_id, Quantity.from_int(2), None, None) for order in orders],
            )
            return

        entry = ts == 200
        self.submit_order(
            self.order_factory.limit(
                self.instrument_id,
                OrderSide.BUY if entry else OrderSide.SELL,
                Quantity.from_int(1 if self.amend and not entry else 2),
                quote.ask_price if entry else Price.from_str("110.00"),
                time_in_force=TimeInForce.DAY,
                reduce_only=ts in (600, 500 if self.reduce_first else 550),
            ),
        )


@pytest.mark.parametrize("reduce_first", [False, True])
@pytest.mark.parametrize("funded", [False, True])
@pytest.mark.parametrize("amend", [False, True])
def test_futures_margin_reserves_displaced_exit_once(
    tmp_path: Path,
    reduce_first: bool,
    funded: bool,
    amend: bool,
) -> None:
    """
    Two reduce-only exits may displace the ordinary sell only once.
    """
    config, instrument_id = _margin_run(
        tmp_path,
        150,
        1,
        balance="90 RUB" if funded else "60 RUB",
        quotes=[(ts, "100.01") for ts in (200, 300, 500, 550, 600, 700)],
        definitions_first=True,
    )
    node = BacktestNode([config])
    try:
        node.build()
        probe = _FuturesExitPriorityProbe(StrategyConfig())
        probe.instrument_id = instrument_id
        probe.reduce_first = reduce_first
        probe.amend = amend
        node.add_strategy(config.id, probe)
        assert len(node.run()) == 1
        orders = sorted(probe.cache.orders(), key=lambda order: order.ts_init)
        if amend:
            entry, first, second = orders
            assert entry.status == OrderStatus.FILLED

            for order in (first, second):
                assert order.status == OrderStatus.ACCEPTED
                assert order.quantity == Quantity.from_int(2 if funded else 1)
                assert isinstance(order.events()[-1], OrderModifyDenied) == (not funded)
        else:
            assert [order.status for order in orders] == [
                OrderStatus.FILLED,
                OrderStatus.ACCEPTED,
                OrderStatus.ACCEPTED if funded else OrderStatus.DENIED,
                OrderStatus.ACCEPTED if funded or reduce_first else OrderStatus.DENIED,
            ]
        account = probe.cache.account_for_venue(instrument_id.venue)
        expected = Decimal("80.002" if funded else "50.002")
        assert account.initial_margin(instrument_id).as_decimal() == expected
        assert account.balance_free().as_decimal() == Decimal("9.998")
    finally:
        node.dispose()


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("start", [None, 50, 150, 500, 550])
def test_backtest_node_replays_futures_margin(
    tmp_path: Path,
    start: int | None,
    chunk_size: int | None,
) -> None:
    """
    Expose the last known margin at startup and subsequent revisions on time.
    """
    config, instrument_id = _margin_run(
        tmp_path,
        start,
        chunk_size,
        balance="1000 RUB",
        quotes=[(ts, "100.01") for ts in (200, 400, 600, 700)],
        definitions_first=False,
    )
    node = BacktestNode([config])
    try:
        if start is None:
            with pytest.raises(RuntimeError, match="require a bounded run start"):
                node.build()
            return

        if start < 101:
            with pytest.raises(RuntimeError, match="no instrument definition available"):
                node.build()
            return
        node.build()
        probe = _MarginHistoryProbe(StrategyConfig())
        probe.instrument_id = instrument_id
        probe.observations = []
        probe.balances = []
        node.add_strategy(config.id, probe)
        assert len(node.run()) == 1
        old = (101, Decimal("10.001"))
        new = (500, Decimal("25.001"))
        expected = [(0, *old), (200, *old), (400, *old)] if start < 500 else [(0, *new)]
        assert probe.observations == [*expected, (600, *new), (700, *new)]
        if start < 500:
            assert probe.balances == [
                (400, Decimal("20.002"), Decimal("979.998")),
                (600, Decimal("50.002"), Decimal("949.998")),
                (700, Decimal("50.002"), Decimal("949.998")),
            ]
    finally:
        node.dispose()


@pytest.mark.parametrize(
    ("asset_type", "underlying"),
    [
        ("TYPE_SECURITY", "SBER"),
        # T-Bank names for the oil and gas index and zinc.
        (
            "TYPE_INDEX",
            "\u0418\u043d\u0434\u0435\u043a\u0441 "
            "\u043d\u0435\u0444\u0442\u0438 \u0438 \u0433\u0430\u0437\u0430",
        ),
        ("TYPE_COMMODITY", "\u0426\u0438\u043d\u043a"),
    ],
)
def test_archived_future_requires_matching_quote_and_both_margin_sides(
    asset_type: str,
    underlying: str,
    tmp_path: Path,
) -> None:
    """
    Reconstruct a futures definition without introducing current prices or margin.
    """
    row = _future_listing(asset_type, underlying)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["future", row]]), 100)
    instrument_id = provider.mappings[0][0]
    size = Quantity.from_int(1)

    quote = QuoteTick(
        instrument_id,
        Price.from_str("100.00"),
        Price.from_str("100.01"),
        size,
        size,
        100,
        101,
    )

    raw = json.dumps({"instrument": row})
    future = provider.load_futures_reference(raw, 101, quote)
    assert isinstance(future, FuturesContract)
    assert future.margin_init == Decimal("0.15")
    assert future.underlying == underlying
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([future])
    (stored,) = catalog.instruments([str(instrument_id)])
    assert isinstance(stored, FuturesContract)
    assert stored.underlying == underlying
    assert stored.id == instrument_id
    assert stored.margin_init == future.margin_init
    assert stored.info == future.info
    _check_futures_margin(stored, OrderSide.BUY)
    _check_futures_margin(stored, OrderSide.SELL)
    with pytest.raises(ValueError, match="available at observation"):
        provider.load_futures_reference(raw, 100, quote)
    with pytest.raises(ValueError, match="missing current futures margin"):
        provider.load_reference(instrument_id, raw, 101)
    row["initialMarginOnSell"] = {"currency": "usd", "units": "15"}
    with pytest.raises(ValueError, match="currency mismatch"):
        provider.load_futures_reference(json.dumps({"instrument": row}), 101, quote)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("lots", "price", "age", "error"),
    [
        (0, "100", 1, "lot count"),
        (-1, "100", 1, "lot count"),
        (2**63 - 1, "100", 1, "lot count"),
        (1, "0", 1, "limit price"),
        (1, "100", 0, "age budget"),
        (1, "100", 120_000_000_001, "age budget"),
    ],
)
async def test_delivery_preview_checks_inputs_before_broker_io(
    lots: int,
    price: str,
    age: int,
    error: str,
) -> None:
    """
    Reject malformed or overflowing requests without consulting a live account.
    """
    row = currency_listing("kzt", 100)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    client = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match=error):
        await client.preview_delivery_order(
            provider,
            "account",
            provider.mappings[0][0],
            OrderSide.BUY,
            lots,
            Price.from_str(price),
            max_age_ns=age,
        )


@pytest.mark.asyncio
async def test_delivery_orders_check_entire_selection_before_broker_io() -> None:
    """
    Reject repeated wallet claims and invalid later legs before any account request.
    """
    listings = [
        ["currency", currency_listing(code, nominal)]
        for code, nominal in (("cny", 1), ("kzt", 100))
    ]
    provider = TBankInstrumentProvider.from_listings(json.dumps(listings), 100)
    client = TBankHistoryClient("sandbox", "test-token")
    cny, kzt = (mapping[0] for mapping in provider.mappings)
    buy = (cny, OrderSide.BUY, 1, Price.from_str("12.3750"))
    sell = (cny, OrderSide.SELL, 1, Price.from_str("12.3800"))
    invalid = (kzt, OrderSide.BUY, 0, Price.from_str("14.0000"))

    with pytest.raises(ValueError, match="invalid production cash exposure limits"):
        await client.preview_delivery_orders(provider, "account", [buy], exposure_limits_json="{}")
    limits = {"max_purchase_rub_nanos": 0, "max_gross_exposure_rub_nanos": 1}
    with pytest.raises(RuntimeError, match="nonpositive production cash exposure"):
        await client.preview_delivery_orders(
            provider,
            "account",
            [buy],
            exposure_limits_json=json.dumps(limits),
        )
    with pytest.raises(RuntimeError, match="empty delivery"):
        await client.preview_delivery_orders(provider, "account", [])
    with pytest.raises(RuntimeError, match="duplicate snapshot"):
        await client.preview_delivery_orders(provider, "account", [buy, sell])
    with pytest.raises(RuntimeError, match="lot count"):
        await client.preview_delivery_orders(provider, "account", [buy, invalid])
    with pytest.raises(RuntimeError, match="age budget"):
        await client.preview_delivery_orders(provider, "account", [buy], max_age_ns=0)


def _premium_option_listing() -> dict:
    option = _future_listing("TYPE_SECURITY", "SBER")
    del option["futuresType"]
    del option["minPriceIncrementAmount"]
    option.update(
        ticker="OPT",
        classCode="SPBOPT",
        paymentType="OPTION_PAYMENT_TYPE_PREMIUM",
        settlementType="OPTION_EXECUTION_TYPE_CASH_SETTLEMENT",
        settlementCurrency="rub",
        strikePrice={"units": "270", "currency": "rub"},
        direction="OPTION_DIRECTION_PUT",
        style="OPTION_STYLE_EUROPEAN",
    )
    return option


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("option", [False, True])
@pytest.mark.parametrize(("partial", "max_exits"), [(False, 1), (True, 1), (True, 2)])
def test_contract_window_native_round_trip(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    chunk_size: int | None,
    option: bool,
    partial: bool,
    max_exits: int,
) -> None:
    """
    Run the same IOC strategy with native margin and premium accounting.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    from contract_window import ContractWindow
    from contract_window import ContractWindowConfig

    listing = _premium_option_listing() if option else _future_listing("TYPE_SECURITY", "SBER")
    family = "option" if option else "future"
    provider = TBankInstrumentProvider.from_listings(json.dumps([[family, listing]]), 100)
    key = provider.mappings[0][0]
    source = json.dumps({"instrument": listing})

    def quote(ts: int, bid: str, ask: str, size: int = 2) -> QuoteTick:
        return QuoteTick(
            key,
            Price.from_str(bid),
            Price.from_str(ask),
            Quantity.from_int(size),
            Quantity.from_int(2),
            ts,
            ts,
        )

    contract = (
        provider.load_reference(key, source, 101)
        if option
        else provider.load_futures_reference(source, 101, quote(101, "1.00", "1.01"))
    )
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([contract])
    catalog.write_quotes(
        [
            quote(200, "1.00", "1.01"),
            quote(300, "1.10", "1.11"),
            quote(400, "1.00", "1.01"),
            quote(500, "0.95", "0.96"),
            quote(600, "1.02", "1.03", 1 if partial else 2),
            quote(610, "1.02", "1.03"),
            quote(700, "1.03", "1.04"),
            quote(750, "1.04", "1.05"),
        ],
    )

    venue = BacktestVenueConfig(
        name="MOEX",
        oms_type=OmsType.NETTING,
        account_type=AccountType.MARGIN,
        book_type=BookType.L1_MBP,
        base_currency=Currency.from_str("RUB"),
        starting_balances=["10000 RUB"],
        fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
    )

    run = BacktestRunConfig(
        venues=[venue],
        data=[
            BacktestDataConfig(
                data_type=kind,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=key,
            )
            for kind in (NautilusDataType.Instrument, NautilusDataType.QuoteTick)
        ],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        start=150,
        end=800,
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    config = ContractWindowConfig(
        instrument_id=key,
        strategy_id=StrategyId("ContractWindow-001"),
        oms_type=OmsType.NETTING,
        first_trade=250,
        exit_from=500,
        lots=2,
        entry_cap=Price.from_str("1.01"),
        exit_floor=Price.from_str("1.00"),
        max_quote_age_ns=10,
        retry_interval_ns=50,
        max_exits=max_exits,
    )

    strategy = ContractWindow(config)
    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, strategy)
        assert len(node.run()) == 1
        cache = node.get_engine_cache(run.id)
        orders = sorted(cache.orders(), key=lambda o: o.ts_init)
        assert [o.ts_init for o in orders] == (
            [400, 600, 700] if partial and max_exits == 2 else [400, 600]
        )
        assert all(o.time_in_force == TimeInForce.IOC for o in orders)
        assert all(o.position_id == netting_position_id(key, strategy.strategy_id) for o in orders)
        assert orders[0].is_buy
        assert not orders[0].is_reduce_only
        assert all(o.is_sell and o.is_reduce_only for o in orders[1:])
        assert orders[0].filled_qty == Quantity.from_int(2)
        saved = strategy.save()
        assert strategy.entry_attempted
        assert strategy.last_quote_ns == 750

        if partial and max_exits == 1:
            (position,) = cache.positions_open()
            assert position.signed_qty == Decimal(1)
            assert orders[1].filled_qty == Quantity.from_int(1)
        else:
            assert sum(o.filled_qty.as_decimal() for o in orders[1:]) == Decimal(2)
            assert not cache.positions_open()
            assert len(cache.positions_closed()) == 1
    finally:
        node.dispose()

    restored = ContractWindow(config)
    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, restored)
        # A crash can leave a checkpoint older than the latest exit reports.
        checkpoint = saved
        if chunk_size == 1:
            checkpoint = saved | {
                "attempts": json.dumps(
                    [750, str(orders[0].client_order_id), [], None, False],
                ).encode(),
            }
        restored.load(checkpoint)
        assert restored.save() == checkpoint
        assert restored.entry_attempted
        assert restored.last_quote_ns == 750
        assert not restored._reconcile([])
        if chunk_size is None:
            assert not restored._reconcile(orders[:-1])
        assert restored._reconcile(orders)
        assert restored.save() == saved
        assert len(node.run()) == 1
        assert not node.get_engine_cache(run.id).orders()
    finally:
        node.dispose()


def _contract_group_run(
    tmp_path: Path,
    chunk_size: int | None,
    option_first: bool,
    cancel_second: bool,
    early: bool,
    *,
    quiet: bool = False,
    delay: int = 0,
    cancel_delay: int = 0,
) -> tuple[BacktestRunConfig, Any]:
    from contract_window import ContractGroupWindowConfig
    from contract_window import DayContract

    catalog = ParquetDataCatalog(str(tmp_path))
    legs = []
    data = []

    def quote(key: InstrumentId, ts: int, bid: str, ask: str, size: int = 2) -> QuoteTick:
        return QuoteTick(
            key,
            Price.from_str(bid),
            Price.from_str(ask),
            Quantity.from_int(size),
            Quantity.from_int(1 if early else 2),
            ts,
            ts,
        )

    for index, option in enumerate([option_first, not option_first]):
        listing = _premium_option_listing() if option else _future_listing("TYPE_SECURITY", "SBER")
        family = "option" if option else "future"
        listing["uid"] = f"{family}-uid"
        listing["positionUid"] = f"{family}-pos"
        provider = TBankInstrumentProvider.from_listings(json.dumps([[family, listing]]), 100)
        key = provider.mappings[0][0]
        source = json.dumps({"instrument": listing})
        native = (
            provider.load_reference(key, source, 101)
            if option
            else provider.load_futures_reference(source, 101, quote(key, 101, "1.00", "1.01"))
        )
        catalog.write_instruments([native])

        quotes = [
            quote(key, 200 + index, "1.04", "1.05"),
            quote(key, 300 + index * 10, "1.00", "1.05"),
            quote(key, 305 + index * 10, "1.00", "1.01" if early else "1.05"),
            quote(
                key,
                400 + index * 10,
                "1.00",
                "1.05" if early or (cancel_second and index) else "1.01",
            ),
            quote(key, 500 + index * 10, "1.01", "1.06"),
            quote(key, 600 + index * 10, "1.03", "1.06", 1),
            quote(key, 700 + index * 10, "1.04", "1.06"),
            quote(key, 800 + index * 10, "1.04", "1.06"),
        ]

        if quiet:
            # Nothing in the market data stream can initiate cancellation at the cutoff.
            quotes = [q for q in quotes if q.ts_event < 400 or q.ts_event >= 800]
        catalog.write_quotes(quotes)
        legs.append(DayContract(key, 2, Price.from_str("1.01"), Price.from_str("1.02")))
        data.extend(
            BacktestDataConfig(
                data_type=kind,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=key,
            )
            for kind in (NautilusDataType.Instrument, NautilusDataType.QuoteTick)
        )

    run = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.MARGIN,
                book_type=BookType.L1_MBP,
                liquidity_consumption=True,
                latency_model=(
                    StaticLatencyModel(
                        insert_latency_nanos=delay,
                        cancel_latency_nanos=cancel_delay,
                    )
                    if delay or cancel_delay
                    else None
                ),
                base_currency=Currency.from_str("RUB"),
                starting_balances=["10000 RUB"],
                fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            ),
        ],
        data=data,
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        start=150,
        end=900,
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    config = ContractGroupWindowConfig(
        contracts=tuple(legs),
        strategy_id=StrategyId("DayGroup-001"),
        oms_type=OmsType.NETTING,
        first_trade=250,
        exit_from=500,
        max_quote_age_ns=10,
        retry_interval_ns=50,
        max_exits=2,
    )

    return run, config


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("option_first", [False, True])
@pytest.mark.parametrize(("cancel_second", "early"), [(False, False), (True, False), (False, True)])
def test_contract_window_group_replay(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    chunk_size: int | None,
    option_first: bool,
    cancel_second: bool,
    early: bool,
) -> None:
    """
    Run grouped DAY entries and targeted IOC sales on a mixed native portfolio.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    from contract_window import ContractGroupWindow

    run, config = _contract_group_run(tmp_path, chunk_size, option_first, cancel_second, early)
    strategy = ContractGroupWindow(config)
    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, strategy)
        assert len(node.run()) == 1
        cache = node.get_engine_cache(run.id)
        orders = sorted(cache.orders(), key=lambda o: o.ts_init)
        assert [o.ts_init for o in orders if o.is_buy] == ([300] if early else [300, 310])
        assert [o.ts_init for o in orders if o.is_sell] == (
            [600] if early else [600, 700] if cancel_second else [600, 610, 700, 710]
        )
        assert all(o.is_closed for o in orders)
        assert orders[0].filled_qty == Quantity.from_int(1 if early else 2)
        if not early:
            assert orders[1].filled_qty == Quantity.from_int(0 if cancel_second else 2)

        for o in (order for order in orders if order.is_sell):
            assert o.is_reduce_only
            assert o.time_in_force == TimeInForce.IOC
            assert o.position_id == netting_position_id(o.instrument_id, strategy.strategy_id)
            assert o.filled_qty == Quantity.from_int(1)
        assert not cache.positions_open()
        saved = strategy.save()
    finally:
        node.dispose()

    restored = ContractGroupWindow(config)
    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, restored)
        with pytest.raises(RuntimeError, match="invalid DAY group"):
            restored.load(saved | {"cancels": b'{"foreign":600}'})
        restored.load(saved)
        assert restored.save() == saved
        assert len(node.run()) == 1
        assert not node.get_engine_cache(run.id).orders()
    finally:
        node.dispose()


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize(("delay", "settlement"), [(0, None), (250, 550), (250, None)])
def test_contract_window_cancels_without_quotes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    chunk_size: int | None,
    delay: int,
    settlement: int | None,
) -> None:
    """
    Expire both resting DAY orders or a late acceptance during a gap in quotes.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    from contract_window import ContractGroupWindow

    class SettlementTimer(Strategy):
        def on_start(self) -> None:
            # BacktestEngine releases delayed commands at the next settlement
            # point. This independent timer provides one without market data.
            self.clock.set_time_alert_ns("settle", 550)

    run, config = _contract_group_run(
        tmp_path,
        chunk_size,
        False,
        False,
        False,
        quiet=True,
        delay=delay,
    )
    strategy = ContractGroupWindow(config)
    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, strategy)
        if settlement is not None:
            node.add_strategy(run.id, SettlementTimer(StrategyConfig()))
        assert len(node.run()) == 1
        cache = node.get_engine_cache(run.id)
        orders = cache.orders()
        assert len(orders) == (1 if delay else 2)
        assert all(o.status == OrderStatus.CANCELED and o.is_buy for o in orders)
        if delay:
            assert orders[0].ts_accepted == (settlement or 800)
        canceled_at = orders[0].ts_accepted + 1 if delay else config.exit_from
        assert all(o.ts_last == canceled_at for o in orders)
        assert not cache.positions_open()
        saved = strategy.save()
        assert json.loads(saved["cancel-counts"]) == {str(o.client_order_id): 1 for o in orders}
        assert set(json.loads(saved["cancels"]).values()) == {canceled_at}
    finally:
        node.dispose()

    restored = ContractGroupWindow(config)
    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, restored)
        with pytest.raises(RuntimeError, match="cancellation limit mismatch"):
            restored.load(saved | {"cancel-limit": b"9"})
        with pytest.raises(RuntimeError, match="invalid DAY group cancellation counts"):
            restored.load(saved | {"cancel-counts": b"{}"})
        legacy = {
            key: value
            for key, value in saved.items()
            if key not in ("cancel-limit", "cancel-counts")
        }
        restored.load(legacy)
        assert restored.save() == saved
    finally:
        node.dispose()


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("cancel_delay", [None, 0, 50])
def test_contract_window_resume_during_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    chunk_size: int | None,
    cancel_delay: int | None,
) -> None:
    """
    Resume with one filled leg and another awaiting cancellation.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    from contract_window import ContractGroupWindow

    run, config = _contract_group_run(
        tmp_path,
        chunk_size,
        False,
        True,
        False,
        cancel_delay=cancel_delay or 0,
    )
    strategy = ContractGroupWindow(config)
    checkpoints: list[dict[str, bytes]] = []

    class Supervisor(Strategy):
        def on_start(self) -> None:
            self.clock.set_time_alert_ns("pause", 420)
            if cancel_delay is not None:
                self.clock.set_time_alert_ns("cancel", 520)
            self.clock.set_time_alert_ns("resume", 550)

        def on_time_event(self, event: Any) -> None:
            if event.name == "pause":
                strategy.stop()
            elif event.name == "cancel":
                # A native cancellation is newer than the strategy checkpoint.
                (working,) = self.cache.orders_open(strategy_id=strategy.strategy_id)
                strategy.cancel_order(working.client_order_id)
            elif event.name == "resume":
                working = self.cache.orders_open(strategy_id=strategy.strategy_id)
                assert len(working) == int(cancel_delay != 0)
                if working:
                    assert working[0].is_pending_cancel == bool(cancel_delay)
                assert json.loads(strategy.save()["cancels"]) == {}
                strategy.resume()
                checkpoints.append(strategy.save())

    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, strategy)
        node.add_strategy(run.id, Supervisor(StrategyConfig()))
        assert len(node.run()) == 1
        cache = node.get_engine_cache(run.id)
        orders = sorted(cache.orders(), key=lambda o: o.ts_init)
        assert [o.ts_init for o in orders if o.is_buy] == [300, 310]
        assert orders[0].status == OrderStatus.FILLED
        assert orders[1].status == OrderStatus.CANCELED
        assert not cache.positions_open()
        key = str(orders[1].client_order_id)
        assert len(checkpoints) == 1
        for saved in [*checkpoints, strategy.save()]:
            assert json.loads(saved["cancels"]) == {key: 520 if cancel_delay is not None else 550}
            assert json.loads(saved["cancel-counts"]) == {key: 1}
    finally:
        node.dispose()


@pytest.mark.parametrize(("quantity", "price"), [(1, "1.01"), (2, "1.00")])
def test_contract_window_declines_inconsistent_cached_entry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    quantity: int,
    price: str,
) -> None:
    """
    Refuse to extend a group with an incompatible cached buy under the same ID.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    from contract_window import ContractGroupWindow

    run, config = _contract_group_run(tmp_path, None, False, False, False, quiet=True)

    class PreviousEntry(ContractGroupWindow):
        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_event == 300:
                order = self.order_factory.limit(
                    quote.instrument_id,
                    OrderSide.BUY,
                    Quantity.from_int(quantity),
                    Price.from_str(price),
                    time_in_force=TimeInForce.DAY,
                    post_only=False,
                )
                self.submit_order(order)
                return
            super().on_quote(quote)

    strategy = PreviousEntry(config)
    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, strategy)
        assert len(node.run()) == 1
        cache = node.get_engine_cache(run.id)
        assert [o.ts_init for o in cache.orders()] == [300]
        assert not cache.positions_open()
    finally:
        node.dispose()


@pytest.mark.parametrize("option", [False, True])
@pytest.mark.parametrize("action", ["cancel", "batch", "all", "modify", "modifies"])
def test_pending_cancel_after_partial(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    option: bool,
    action: str,
) -> None:
    """
    Keep a single cancellation in flight while one lot fills before its acknowledgement.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    run, config = _contract_group_run(tmp_path, 1, option, False, True, cancel_delay=50)
    leg = config.contracts[0]
    observed = []

    class CancelDuringFill(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(leg.instrument_id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_event == 300:
                order = self.order_factory.limit(
                    leg.instrument_id,
                    OrderSide.BUY,
                    Quantity.from_int(leg.lots),
                    leg.entry_cap,
                    time_in_force=TimeInForce.DAY,
                    post_only=False,
                )
                self.submit_order(order)
                self.clock.set_time_alert_ns("cancel", 302)
            elif quote.ts_event == 305:
                (order,) = self.cache.orders()
                key = order.client_order_id
                assert order.status == OrderStatus.PENDING_CANCEL
                assert order.filled_qty == Quantity.from_int(1)
                assert self.cache.is_order_pending_cancel_local(key)
                price = Price.from_str("1.00")

                if action == "cancel":
                    self.cancel_order(key)
                elif action == "batch":
                    self.cancel_orders([key])
                elif action == "all":
                    self.cancel_all_orders(leg.instrument_id)
                elif action == "modify":
                    self.modify_order(key, price=price)
                else:
                    with pytest.raises(RuntimeError, match="BatchModifyOrders"):
                        self.modify_orders([(key, None, price, None)])
                observed.append(self.cache.order(key).events() == order.events())

        def on_time_event(self, event: Any) -> None:
            assert event.name == "cancel"
            (order,) = self.cache.orders()
            self.cancel_order(order.client_order_id)

    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, CancelDuringFill(StrategyConfig()))
        assert len(node.run()) == 1
        assert observed == [True]
        (order,) = node.get_engine_cache(run.id).orders()
        assert order.status == OrderStatus.CANCELED
        assert order.filled_qty == Quantity.from_int(1)
        assert sum(isinstance(e, OrderPendingCancel) for e in order.events()) == 1
    finally:
        node.dispose()


@pytest.mark.parametrize("wrong_size", [False, True])
@pytest.mark.parametrize("option", [False, True])
@pytest.mark.parametrize(("day", "resting"), [(True, True), (True, False), (False, False)])
def test_contract_window_leaves_mismatched_entry_and_position_untouched(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    wrong_size: bool,
    option: bool,
    day: bool,
    resting: bool,
) -> None:
    """
    Do not adopt a purchase with an incompatible quantity or limit price.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    from contract_window import ContractGroupWindow
    from contract_window import ContractWindow
    from contract_window import ContractWindowConfig

    run, group = _contract_group_run(tmp_path, 1, option, False, False, quiet=resting)
    leg = group.contracts[0]
    cap = leg.entry_cap if day else Price.from_str("1.05")
    previous = cap if wrong_size else Price.from_str("1.02" if day else "1.06")

    config = (
        group
        if day
        else ContractWindowConfig(
            instrument_id=leg.instrument_id,
            strategy_id=group.strategy_id,
            oms_type=OmsType.NETTING,
            first_trade=group.first_trade,
            exit_from=group.exit_from,
            lots=leg.lots,
            entry_cap=cap,
            exit_floor=leg.exit_floor,
            max_quote_age_ns=group.max_quote_age_ns,
            retry_interval_ns=group.retry_interval_ns,
            max_exits=group.max_exits,
        )
    )
    strategy = ContractGroupWindow(config) if day else ContractWindow(config)

    class PreviousEntry(Strategy):
        def on_start(self) -> None:
            self.clock.set_time_alert_ns("previous", 290)

        def on_time_event(self, event: Any) -> None:
            assert event.name == "previous"
            assert self.clock.timestamp_ns() == 290
            order = strategy.order_factory.limit(
                leg.instrument_id,
                OrderSide.BUY,
                Quantity.from_int(1 if wrong_size else leg.lots),
                previous,
                time_in_force=TimeInForce.DAY if day else TimeInForce.IOC,
                post_only=False,
            )
            strategy.submit_order(order)

    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, strategy)
        node.add_strategy(run.id, PreviousEntry(StrategyConfig()))
        assert len(node.run()) == 1
        cache = node.get_engine_cache(run.id)
        (entry,) = cache.orders()
        assert entry.status == (OrderStatus.ACCEPTED if resting else OrderStatus.FILLED)
        assert len(cache.positions_open()) == int(not resting)

        if day:
            assert json.loads(strategy.save()["cancels"]) == {}
    finally:
        node.dispose()


@pytest.mark.parametrize("dispatched", [False, True])
def test_contract_window_bounds_rejected_cancels(
    dispatched: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject both cancellations repeatedly while market data is silent.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    from contract_window import ContractGroupWindow

    calls: dict[ClientOrderId, list[int]] = {}

    class RejectingWindow(ContractGroupWindow):
        def cancel_order(
            self,
            client_order_id: ClientOrderId,
            client_id: ClientId | None = None,
            params: dict | None = None,
        ) -> None:
            assert client_id is None
            assert params is None
            order = self.cache.order(client_order_id)
            assert order is not None
            now = self.clock.timestamp_ns()
            calls.setdefault(client_order_id, []).append(now)

            args = (
                self.trader_id,
                self.strategy_id,
                order.instrument_id,
                client_order_id,
                "Rejected" if dispatched else "Not dispatched",
                UUID4(),
                now,
                now,
            )

            if dispatched:
                self.on_order_cancel_rejected(
                    OrderCancelRejected(*args, False, order.venue_order_id, order.account_id),
                )
            else:
                self.on_order_cancel_denied(
                    OrderCancelDenied(*args, order.venue_order_id, order.account_id),
                )

    run, config = _contract_group_run(tmp_path, None, False, False, False, quiet=True)
    strategy = RejectingWindow(config)
    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, strategy)
        assert len(node.run()) == 1
        assert len(calls) == 2
        assert all(times == [500, 550, 600] for times in calls.values())
        assert json.loads(strategy.save()["cancel-counts"]) == {str(key): 3 for key in calls}
    finally:
        node.dispose()


def test_contract_window_rejects_mismatched_and_invalid_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject a different account or policy and malformed attempts before replacing state.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    from contract_window import ContractWindow
    from contract_window import ContractWindowConfig

    def window(
        *,
        instrument: str = "TEST.MOEX",
        account: str = "TBANK-001",
        client: str = "TBANK",
        max_exits: int = 2,
        exit_floor: str = "1.00",
    ) -> ContractWindow:
        config = ContractWindowConfig(
            instrument_id=InstrumentId.from_str(instrument),
            strategy_id=StrategyId("ContractWindow-001"),
            oms_type=OmsType.NETTING,
            first_trade=250,
            exit_from=500,
            lots=2,
            entry_cap=Price.from_str("1.01"),
            exit_floor=Price.from_str(exit_floor),
            max_quote_age_ns=10,
            retry_interval_ns=50,
            max_exits=max_exits,
            account_id=AccountId(account),
            exec_client=ClientId(client),
        )

        assert config.cancel_algo_orders_on_start is False
        return ContractWindow(config)

    strategy = window()
    initial = strategy.save()
    saved = initial | {"attempts": b'[600, "O-1", ["O-2"], 605, false]'}

    for other in (
        window(account="TBANK-002"),
        window(client="OTHER"),
        window(max_exits=3),
        window(exit_floor="0.90"),
        window(instrument="OTHER.MOEX"),
    ):
        with pytest.raises(ValueError, match="configuration mismatch"):
            other.on_load(saved)

    for attempts in (
        b"invalid",
        b'[600, null, ["O-2"], 600, false]',
        b'[600, "O-1", ["O-1"], 600, false]',
        b'[600, "O-1", ["O-2", "O-2"], 600, false]',
        b'[600, "O-1", ["O-2"], true, false]',
        b'[600, "O-1", ["O-2"], null, false]',
        b'[600, "O-1", ["O-2", "O-3", "O-4"], 600, false]',
    ):
        with pytest.raises(ValueError, match="invalid contract window state"):
            strategy.on_load(initial | {"attempts": attempts})
        assert strategy.save() == initial
    strategy.load(saved)
    assert strategy.save() == saved
    with pytest.raises(ValueError, match="cannot overwrite"):
        strategy.on_load(initial)


class _TargetedDerivativePair(Strategy):
    future: InstrumentId
    option: InstrumentId
    option_first: bool
    day_entry: bool

    def on_start(self) -> None:
        self.subscribe_quotes(self.future)
        self.subscribe_quotes(self.option)

    def on_quote(self, quote: QuoteTick) -> None:
        if quote.instrument_id != self.future or quote.ts_init not in (300, 500):
            return

        closing = quote.ts_init == 500
        contracts = (self.option, self.future) if self.option_first else (self.future, self.option)
        for key in contracts:
            top = self.cache.quote(key)
            assert top is not None
            buy = (key == self.option) != closing
            day = self.day_entry and key == self.option and not closing
            order = self.order_factory.limit(
                key,
                OrderSide.BUY if buy else OrderSide.SELL,
                Quantity.from_int(1),
                top.ask_price if buy else top.bid_price,
                time_in_force=TimeInForce.DAY if day else TimeInForce.IOC,
                reduce_only=closing,
            )
            self.submit_order(order, position_id=netting_position_id(key, self.strategy_id))


@pytest.mark.parametrize(
    ("option_first", "day_entry"),
    [(False, False), (True, False), (False, True)],
)
@pytest.mark.parametrize("chunk_size", [None, 2])
def test_derivative_netting_targets_in_backtest_node(
    tmp_path: Path,
    option_first: bool,
    day_entry: bool,
    chunk_size: int | None,
) -> None:
    """
    Cover the short future and sell the premium option in either order.
    """
    future = _future_listing("TYPE_SECURITY", "SBER")
    option = _premium_option_listing()
    future.update(uid="future", positionUid="future-position")
    option.update(uid="option", positionUid="option-position")
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["future", future], ["option", option]]),
        100,
    )
    future_id, option_id = (row[0] for row in provider.mappings)

    def quote(key: InstrumentId, ts: int) -> QuoteTick:
        size = Quantity.from_int(2)
        bid, ask = ("100.00", "100.01") if key == future_id else ("1.00", "1.01")
        return QuoteTick(key, Price.from_str(bid), Price.from_str(ask), size, size, ts, ts)

    catalog = ParquetDataCatalog(str(tmp_path))
    contract = provider.load_futures_reference(
        json.dumps({"instrument": future}),
        101,
        quote(future_id, 101),
    )
    premium = provider.load_reference(option_id, json.dumps({"instrument": option}), 101)
    for instrument in (contract, premium):
        catalog.write_instruments([instrument])
        catalog.write_quotes([quote(instrument.id, ts) for ts in (200, 300, 400, 500, 600)])

    rub = Currency.from_str("RUB")

    venue = BacktestVenueConfig(
        name="MOEX",
        oms_type=OmsType.NETTING,
        account_type=AccountType.MARGIN,
        book_type=BookType.L1_MBP,
        base_currency=rub,
        starting_balances=["10000 RUB"],
        fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
    )

    keys = (option_id, future_id) if option_first else (future_id, option_id)

    config = BacktestRunConfig(
        venues=[venue],
        data=[
            BacktestDataConfig(
                data_type=kind,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=key,
            )
            for kind in (NautilusDataType.QuoteTick, NautilusDataType.Instrument)
            for key in keys
        ],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        start=150,
        end=800,
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    node = BacktestNode([config])
    try:
        node.build()
        strategy = _TargetedDerivativePair(StrategyConfig())
        strategy.future = future_id
        strategy.option = option_id
        strategy.option_first = option_first
        strategy.day_entry = day_entry
        node.add_strategy(config.id, strategy)
        assert len(node.run()) == 1
        cache = node.get_engine_cache(config.id)
        orders = cache.orders()
        assert len(orders) == 4
        for order in orders:
            assert order.status == OrderStatus.FILLED
            day = day_entry and order.instrument_id == option_id and not order.is_reduce_only
            assert order.time_in_force == (TimeInForce.DAY if day else TimeInForce.IOC)
            assert order.position_id == netting_position_id(
                order.instrument_id,
                strategy.strategy_id,
            )
        assert {(order.instrument_id, order.side, order.is_reduce_only) for order in orders} == {
            (future_id, OrderSide.SELL, False),
            (option_id, OrderSide.BUY, False),
            (future_id, OrderSide.BUY, True),
            (option_id, OrderSide.SELL, True),
        }
        assert not cache.positions_open()
        positions = cache.positions_closed()
        assert len(positions) == 2
        portfolio = node.get_engine_portfolio(config.id)

        for position in positions:
            expected = Decimal("-0.01") if position.instrument_id == future_id else Decimal(-1)
            assert position.realized_pnl.as_decimal() == expected
            assert portfolio.realized_pnl(position.instrument_id).as_decimal() == expected
        account = portfolio.account(future_id.venue)
        assert account.balance_total(rub).as_decimal() == Decimal("9998.99")
        assert account.balance_free(rub).as_decimal() == Decimal("9998.99")
    finally:
        node.dispose()


class _PremiumLimitProbe(Strategy):
    instrument_id: InstrumentId
    fills: list[Decimal]
    fill_times: list[int]
    denials: list[str]
    observations: list[tuple[int, int, Decimal, Decimal, Decimal]]
    trade_on_snapshot: bool = False

    def on_start(self) -> None:
        self.fills = []
        self.fill_times = []
        self.denials = []
        self.observations = []
        self.subscribe_portfolio_snapshots(AccountId("MOEX-001"))

        if not self.trade_on_snapshot:
            self.clock.set_time_alert_ns("buy", 103)

    def on_portfolio_snapshot(self, snapshot: PortfolioSnapshot) -> None:
        rub = Currency.from_str("RUB")
        account = snapshot.account_id
        equity = self.portfolio.equity(account_id=account)[rub]
        position = self.portfolio.net_position(self.instrument_id, account_id=account)
        self.observations.append(
            (
                snapshot.ts_event,
                self.clock.timestamp_ns(),
                position,
                snapshot.total_equity[0].as_decimal(),
                equity.as_decimal(),
            ),
        )

        if self.trade_on_snapshot and snapshot.ts_event == 104:
            self._buy()
        elif snapshot.ts_event == 105:
            self.unsubscribe_portfolio_snapshots(account)

    def on_time_event(self, _event) -> None:
        self._buy()

    def _buy(self) -> None:
        self.submit_order(
            self.order_factory.limit(
                self.instrument_id,
                OrderSide.BUY,
                Quantity.from_int(2),
                Price.from_str("1.00"),
                time_in_force=TimeInForce.DAY,
            ),
        )

    def on_order_denied(self, event) -> None:
        self.denials.append(event.reason)

    def on_order_filled(self, event) -> None:
        self.fills.append(event.last_qty.as_decimal())
        self.fill_times.append(event.ts_event)


def _premium_limit_replay(cash_nanos: int, first_ask: int = 105):
    option = _premium_option_listing()
    source = json.dumps([["option", option]])
    provider = TBankInstrumentProvider.from_listings(source, 100)
    key = provider.mappings[0][0]
    contract = provider.load_reference(key, json.dumps({"instrument": option}), 100)

    policy = {
        "instrument": str(key),
        "at": 101,
        "fee_per_unit": {"currency": "RUB", "amount_nanos": 10_000_000},
        "source_sha256": "a" * 64,
        "max_age_ns": 5,
    }

    session = {
        "instrument": str(key),
        "opens_at": 102,
        "closes_at": 107,
        "available_at": 101,
        "source_sha256": "b" * 64,
    }

    actions = [{"enable_auto_match": policy}, {"day_session": session}]

    for seq, at in enumerate((first_ask, 106), start=1):
        order = BookOrder(OrderSide.SELL, Price.from_str("1.00"), Quantity.from_int(1), seq)
        delta = OrderBookDelta(key, BookAction.ADD, order, 0, seq, at, at)
        actions.append({"market_delta": delta.to_dict()})

    samples = []

    for at in (104, 105, 110):
        mark = {
            "instrument": str(key),
            "terms_id": option["uid"],
            "source_sha256": "c" * 64,
            "observed_at": at,
            "available_at": at,
            "price": "2",
            "formula": "PriceDifferenceCurrentPointValue",
        }

        held = at >= 105 and cash_nanos >= 200_020_000_000
        samples.append({"at": at, "marks": [{"other": mark}] if held else []})

    replay = {
        "schema": "nautilus-mixed-strategy-replay/v1",
        "strategy_id": "OPTIONS-001",
        "instruments": [{"instrument": str(key), "treatment": "premium_option"}],
        "historical": {
            "schema": "nautilus-historical-mixed-replay/v1",
            "venue": "MOEX",
            "dataset": "premium",
            "opening_cash_nanos": str(cash_nanos),
            "terms": json.loads(provider.option_premium_terms_json),
            "actions": actions,
            "samples": samples,
            "max_mark_age_ns": 0,
        },
    }

    return contract, replay


@pytest.mark.parametrize("use_node", [False, True])
@pytest.mark.parametrize("funded", [False, True])
@pytest.mark.parametrize(
    ("trade_on_snapshot", "first_ask"),
    [(False, 105), (True, 105), (True, 104)],
)
def test_option_premium_risk_reserves_only_unfilled_contracts(
    use_node: bool,
    funded: bool,
    trade_on_snapshot: bool,
    first_ask: int,
) -> None:
    """
    Reserve the premium plus fees before matching and release each filled lot.
    """
    required = 200_020_000_000
    cash = required if funded else required - 1
    contract, replay = _premium_limit_replay(cash, first_ask)
    strategy = _PremiumLimitProbe(StrategyConfig(strategy_id=StrategyId("OPTIONS-001")))
    strategy.instrument_id = contract.id
    strategy.trade_on_snapshot = trade_on_snapshot
    config_json = json.dumps(replay)

    if use_node:
        config = BacktestRunConfig(
            venues=[],
            data=[],
            start=100,
            end=110,
            raise_exception=True,
            mixed_strategy=(config_json, [contract]),
        )

        node = BacktestNode([config])
        try:
            node.build()
            node.add_strategy(config.id, strategy)
            (result,) = node.run()
            report = json.loads(result.summary["mixed_run_reports_json"])["accounts"][0]
        finally:
            node.dispose()
    else:
        engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
        try:
            engine.add_mixed_strategy_replay_json(config_json, [contract])
            engine.add_strategy(strategy)
            engine.run(start=100, end=110)
            report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
        finally:
            engine.dispose()

    opening = Decimal(cash) / Decimal(1_000_000_000)
    marked = Decimal("300.01") if funded else opening
    assert strategy.observations == [
        (104, 104, Decimal(0), opening, opening),
        (105, 105, Decimal(int(funded)), marked, marked),
    ]
    assert report["complete"]
    samples = report["samples"][1:]
    reserves = [int(s["cash_order_reserve_nanos"]) for s in samples]
    balances = [int(s["cash_nanos"]) for s in samples]

    if funded:
        assert strategy.denials == []
        assert strategy.fills == [Decimal(1), Decimal(1)]
        assert strategy.fill_times == [first_ask, 106]
        assert balances == [required, required // 2, 0]
        # An order submitted from the sample cannot affect that same sample.
        assert reserves == [0 if trade_on_snapshot else required, required // 2, 0]
        assert [int(s["premium_option_value_nanos"]) for s in samples] == [
            0,
            200_000_000_000,
            400_000_000_000,
        ]
    else:
        assert strategy.fills == []
        assert len(strategy.denials) == 1
        assert "insufficient shared cash order collateral" in strategy.denials[0]
        assert reserves == [0, 0, 0]
        assert balances == [cash, cash, cash]


@pytest.mark.parametrize(
    ("funded", "reprice"),
    [(False, False), (True, False), (True, True)],
)
def test_option_premium_emulated_limit_reserves_at_release_and_fills(
    funded: bool,
    reprice: bool,
) -> None:
    """
    Check the premium and fees on release, then reserve only the outstanding lot.
    """
    contract, replay = _premium_limit_replay(200_020_000_000 if funded else 200_019_999_999)
    wire = json.dumps(replay)
    config = StrategyConfig(strategy_id=StrategyId("OPTIONS-001"))

    class TriggerProbe(_PremiumLimitProbe):
        def on_order_filled(self, event: OrderFilled) -> None:
            super().on_order_filled(event)
            if reprice and len(self.fills) == 1:
                self.modify_order(event.client_order_id, price=Price.from_str("0.99"))

        def _buy(self) -> None:
            self.submit_order(
                self.order_factory.limit_if_touched(
                    self.instrument_id,
                    OrderSide.BUY,
                    Quantity.from_int(2),
                    price=Price.from_str("1.00"),
                    trigger_price=Price.from_str("1.00"),
                    trigger_type=TriggerType.BID_ASK,
                    emulation_trigger=TriggerType.BID_ASK,
                    time_in_force=TimeInForce.DAY,
                ),
            )

    strategy = TriggerProbe(config)
    strategy.instrument_id = contract.id
    strategy.trade_on_snapshot = False

    quote = QuoteTick(
        contract.id,
        Price.from_str("0.99"),
        Price.from_str("1.00"),
        Quantity.from_int(1),
        Quantity.from_int(1),
        105,
        105,
    )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(wire, [contract])
        engine.add_strategy(strategy)
        engine.add_data([quote])
        engine.run(start=100, end=110)
        expected = json.loads(engine.mixed_run_reports_json())
        samples = expected["accounts"][0]["samples"]
        assert int(samples[1]["cash_order_reserve_nanos"]) == 0

        if not funded:
            assert strategy.fills == []
            assert len(strategy.denials) == 1
            assert "insufficient shared cash order collateral" in strategy.denials[0]
            return
        assert strategy.denials == []
        (order,) = strategy.cache.orders()
        if reprice:
            assert strategy.fill_times == [105]
            assert order.status == OrderStatus.EXPIRED
            assert order.price == Price.from_str("0.99")
            assert order.filled_qty == Quantity.from_int(1)
            assert int(samples[-1]["cash_nanos"]) == 100_010_000_000
            assert int(samples[-1]["cash_order_reserve_nanos"]) == 0
            return
        assert strategy.fill_times == [105, 106]
        assert int(samples[2]["cash_order_reserve_nanos"]) == 100_010_000_000
        assert [
            (type(event), event.ts_event)
            for event in order.events()
            if isinstance(event, (OrderReleased, OrderSubmitted, OrderAccepted, OrderFilled))
        ] == [
            (OrderReleased, 105),
            (OrderSubmitted, 105),
            (OrderAccepted, 105),
            (OrderFilled, 105),
            (OrderFilled, 106),
        ]
        assert order.status == OrderStatus.FILLED
        assert int(samples[-1]["cash_order_reserve_nanos"]) == 0
        assert int(samples[-1]["cash_nanos"]) == 0
    finally:
        engine.dispose()


@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("scenario", ["quiet", "boundary", "late", "cancel", "beyond"])
def test_native_moex_gtd_without_market_updates(queued: bool, scenario: str) -> None:
    """
    Expire resting orders once, after any crossing quote at the exact deadline.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    rub = Currency.from_str("RUB")

    class ExpiryProbe(Strategy):
        def on_start(self) -> None:
            self.expiries = []
            self.fills = []
            self.cancels = []
            self.clock.set_time_alert_ns("buy", 103)

        def on_time_event(self, event) -> None:
            if event.name == "cancel":
                self.cancel_order(self.submitted[0])
                return

            self.submitted = []

            for price in ["10.00", "9.00"]:
                order = self.order_factory.limit(
                    equity.id,
                    OrderSide.BUY,
                    Quantity.from_int(10),
                    Price.from_str(price),
                    time_in_force=TimeInForce.GTD,
                    expire_time=111 if scenario == "beyond" else 107,
                )

                self.submitted.append(order.client_order_id)

                self.submit_order(order)

            if scenario == "cancel":
                self.clock.set_time_alert_ns("cancel", 105)

        def on_order_expired(self, event) -> None:
            self.expiries.append(event.ts_event)

        def on_order_filled(self, event) -> None:
            self.fills.append(event.ts_event)

        def on_order_canceled(self, event) -> None:
            self.cancels.append(event.ts_event)

    strategy = ExpiryProbe(StrategyConfig(strategy_id=StrategyId("EXPIRY-001")))
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("20000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            use_message_queue=queued,
        )
        engine.add_instrument(equity)
        engine.add_strategy(strategy)

        if scenario in ("boundary", "late"):
            at = 107 if scenario == "boundary" else 108
            size = Quantity.from_int(10)
            bid = Price.from_str("9.99")
            ask = Price.from_str("10.00")
            engine.add_data([QuoteTick(equity.id, bid, ask, size, size, at, at)])

        engine.run(start=100, end=110)
        account = engine.cache.account_for_venue(equity.id.venue)
        assert account.balance_locked(rub).as_decimal() == (190 if scenario == "beyond" else 0)
        assert strategy.fills == ([107] if scenario == "boundary" else [])
        assert strategy.cancels == ([105] if scenario == "cancel" else [])
        expected = {"quiet": 2, "late": 2, "boundary": 1, "cancel": 1, "beyond": 0}
        assert strategy.expiries == [107] * expected[scenario]
    finally:
        engine.dispose()


@pytest.mark.parametrize("delay", [3, 4, 5])
@pytest.mark.parametrize("crossing", [False, True])
def test_native_moex_gtd_arrival_deadline(delay: int, crossing: bool) -> None:
    """
    Reject late arrivals before they can trade against an executable quote.
    """
    from nautilus_trader.execution import StaticLatencyModel

    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    rub = Currency.from_str("RUB")

    class ArrivalProbe(Strategy):
        def on_start(self) -> None:
            self.events = []
            self.clock.set_time_alert_ns("buy", 103)

        def on_time_event(self, _event) -> None:
            self.submit_order(
                self.order_factory.limit(
                    equity.id,
                    OrderSide.BUY,
                    Quantity.from_int(10),
                    Price.from_str("10.00" if crossing else "9.00"),
                    time_in_force=TimeInForce.GTD,
                    expire_time=107,
                ),
            )

        def on_order_accepted(self, event) -> None:
            self.events.append(("accepted", event.ts_event))

        def on_order_filled(self, event: OrderFilled) -> None:
            self.events.append(("filled", event.ts_event))

        def on_order_expired(self, event) -> None:
            self.events.append(("expired", event.ts_event))

        def on_order_rejected(self, event) -> None:
            self.events.append((str(event.reason), event.ts_event))

    strategy = ArrivalProbe(StrategyConfig(strategy_id=StrategyId("ARRIVAL-001")))
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("1000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            latency_model=StaticLatencyModel(base_latency_nanos=delay),
        )
        engine.add_instrument(equity)
        engine.add_strategy(strategy)
        size = Quantity.from_int(10)
        bid = Price.from_str("9.99")
        ask = Price.from_str("10.00")

        engine.add_data(
            [
                QuoteTick(equity.id, bid, ask, size, size, at, at)
                for at in (102, 106, 107, 108, 109)
            ],
        )
        engine.run(start=100, end=110)
        account = engine.cache.account_for_venue(equity.id.venue)
        assert account.balance_locked(rub).as_decimal() == 0
        assert account.balance_total(rub).as_decimal() == (900 if crossing and delay <= 4 else 1000)
        arrival = 103 + delay
        if arrival > 107:
            assert strategy.events == [("Order expired before venue admission", arrival)]
        else:
            terminal = ("filled", arrival) if crossing else ("expired", 107)
            assert strategy.events == [("accepted", arrival), terminal]
    finally:
        engine.dispose()


@pytest.mark.parametrize("managed", [False, True])
@pytest.mark.parametrize("at", [106, 107, 108])
@pytest.mark.parametrize("touched", [False, True])
def test_native_moex_gtd_local_market_release(managed: bool, at: int, touched: bool) -> None:
    """
    Never turn an expired local GTD instruction into a new GTC market order.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    rub = Currency.from_str("RUB")

    class TriggerProbe(Strategy):
        def on_start(self) -> None:
            self.events = []
            self.clock.set_time_alert_ns("buy", 103)

        def on_time_event(self, event) -> None:
            if event.name != "buy":
                return

            create = (
                self.order_factory.market_if_touched if touched else self.order_factory.stop_market
            )
            self.submit_order(
                create(
                    equity.id,
                    OrderSide.BUY,
                    Quantity.from_int(10),
                    trigger_price=Price.from_str("10.00"),
                    trigger_type=TriggerType.BID_ASK,
                    emulation_trigger=TriggerType.BID_ASK,
                    time_in_force=TimeInForce.GTD,
                    expire_time=107,
                ),
            )

        def on_order_emulated(self, event: OrderEmulated) -> None:
            self.events.append(("held", event.ts_event))

        def on_order_released(self, event: OrderReleased) -> None:
            self.events.append(("released", event.ts_event))

        def on_order_filled(self, event: OrderFilled) -> None:
            self.events.append(("filled", event.ts_event))

        def on_order_canceled(self, event) -> None:
            self.events.append(("canceled", event.ts_event))

    strategy = TriggerProbe(
        StrategyConfig(strategy_id=StrategyId("TRIGGER-001"), manage_gtd_expiry=managed),
    )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("1000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_strategy(strategy)
        size = Quantity.from_int(10)
        bid = Price.from_str("9.99")
        ask = Price.from_str("10.00")
        engine.add_data([QuoteTick(equity.id, bid, ask, size, size, at, at)])
        engine.run(start=100, end=110)
        account = engine.cache.account_for_venue(equity.id.venue)
        assert account.balance_total(rub).as_decimal() == (900 if at <= 107 else 1000)
        if at <= 107:
            assert strategy.events == [("held", 103), ("released", at), ("filled", at)]
        else:
            assert strategy.events == [("held", 103), ("canceled", 107 if managed else at)]
    finally:
        engine.dispose()


def _moex_fills(
    equity: Equity,
    data: list[Bar | QuoteTick],
    *,
    consume: bool,
) -> list[tuple[int, Decimal]]:
    class FillProbe(Strategy):
        def on_start(self) -> None:
            self.fills = []
            self.clock.set_time_alert_ns("buy", 103)

        def on_time_event(self, _event) -> None:
            self.submit_order(
                self.order_factory.limit(
                    equity.id,
                    OrderSide.BUY,
                    Quantity.from_int(20),
                    Price.from_str("10.00"),
                    time_in_force=TimeInForce.GTD,
                    expire_time=109,
                ),
            )

        def on_order_filled(self, event: OrderFilled) -> None:
            self.fills.append((event.ts_event, event.last_qty.as_decimal()))

    strategy = FillProbe(StrategyConfig(strategy_id=StrategyId("LOTS-001")))
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("20000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            liquidity_consumption=consume,
            bar_execution=True,
        )
        engine.add_instrument(equity)
        engine.add_strategy(strategy)
        for item in data:
            engine.add_data([item])
        engine.run(start=100, end=110)
    finally:
        engine.dispose()

    return strategy.fills


@pytest.mark.parametrize("quote_bars", [False, True])
@pytest.mark.parametrize("volume", [10, 20, 30, 40, 50, 60])
def test_native_moex_bar_execution_lots(quote_bars: bool, volume: int) -> None:
    """
    Allocate a flat bar across OHLC legs without generating odd-lot fills.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)

    data = []

    for side in ("BID", "ASK") if quote_bars else ("LAST",):
        price = Price.from_str("9.99" if side == "BID" else "10.00")
        kind = BarType.from_str(f"{equity.id}-1-MINUTE-{side}-EXTERNAL")
        bar = Bar(kind, price, price, price, price, Quantity.from_int(volume), 104, 104)
        data.append(bar)

    fills = _moex_fills(equity, data, consume=False)
    assert sum(size for _, size in fills) == min(volume, 20)
    assert all(size > 0 and size % 10 == 0 for _, size in fills)


@pytest.mark.parametrize("size", [1, 9, 10, 11, 20])
def test_native_moex_executable_quote_lot(size: int) -> None:
    """
    Reject malformed top-of-book sizes before they can produce partial lots.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    bid = Price.from_str("9.99")
    ask = Price.from_str("10.00")
    lot = Quantity.from_int(10)

    data = [
        QuoteTick(equity.id, bid, ask, lot, Quantity.from_int(size), 104, 104),
        QuoteTick(equity.id, bid, ask, lot, Quantity.from_int(20), 106, 106),
    ]

    fills = _moex_fills(equity, data, consume=True)
    if size == 10:
        assert fills == [(104, 10), (106, 10)]
    elif size == 20:
        assert fills == [(104, 20)]
    else:
        assert fills == [(106, 20)]


@pytest.mark.parametrize(
    ("algorithm", "params", "expected"),
    [
        ("SPLIT", {"max_child_qty": "35", "min_interval_secs": "1"}, [20, 30, 30]),
        ("TWAP", {"horizon_secs": "3", "interval_secs": "1"}, [20] * 4),
    ],
)
@pytest.mark.parametrize("quantity", [80, 81])
def test_native_moex_algorithm_lots(
    algorithm: str,
    params: dict[str, str],
    expected: list[int],
    quantity: int,
) -> None:
    """
    Reject an invalid total before the first fill and route only whole lots.
    """
    from nautilus_trader.model import ExecAlgorithmId
    from nautilus_trader.trading import ExecutionAlgorithmConfig
    from nautilus_trader.trading import SplitAlgorithm
    from nautilus_trader.trading import TwapAlgorithm

    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    algorithm_id = ExecAlgorithmId(algorithm)
    algorithm_type = SplitAlgorithm if algorithm == "SPLIT" else TwapAlgorithm

    class Probe(Strategy):
        def on_start(self) -> None:
            self.clock.set_time_alert_ns("buy", 1_500_000_000)

        def on_time_event(self, event) -> None:
            if event.name != "buy":
                return

            order = self.order_factory.market(
                instrument_id=equity.id,
                order_side=OrderSide.BUY,
                quantity=Quantity.from_int(quantity),
                exec_algorithm_id=algorithm_id,
                exec_algorithm_params=params,
            )
            self.submit_order(order)

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("20000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_exec_algorithm(
            algorithm_type(ExecutionAlgorithmConfig(exec_algorithm_id=algorithm_id)),
        )
        engine.add_strategy(Probe(StrategyConfig()))
        engine.add_data(
            [
                QuoteTick(
                    equity.id,
                    Price.from_str("10.00"),
                    Price.from_str("10.01"),
                    Quantity.from_int(100),
                    Quantity.from_int(100),
                    ts,
                    ts,
                )
                for ts in range(1_000_000_000, 8_000_000_000, 1_000_000_000)
            ],
        )
        engine.run()
        orders = engine.cache.orders()
        if quantity == 81:
            assert [order.status for order in orders] == [OrderStatus.DENIED]
            assert not engine.cache.positions_open()
        else:
            assert {order.status for order in orders} == {OrderStatus.FILLED}
            assert sorted(order.filled_qty.as_decimal() for order in orders) == expected
            assert len({order.exec_spawn_id for order in orders}) == 1
            assert [position.quantity for position in engine.cache.positions_open()] == [
                Quantity.from_int(quantity),
            ]
    finally:
        engine.dispose()


def _run_lot_probe(equity: Equity, strategy: Strategy, bypass: bool) -> Quantity:
    from nautilus_trader.risk import RiskEngineConfig

    engine = BacktestEngine(
        BacktestEngineConfig(
            bypass_logging=True,
            run_analysis=False,
            risk_engine=RiskEngineConfig(bypass=bypass),
        ),
    )

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("20000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_strategy(strategy)
        engine.run(start=100, end=110)
        return engine.cache.order(strategy.order.client_order_id).quantity
    finally:
        engine.dispose()


@pytest.mark.parametrize("field", ["price", "trigger_price"])
@pytest.mark.parametrize("route", ["submit", "amend", "held"])
def test_native_moex_price_grid(field: str, route: str) -> None:
    """
    Reject a price with the right precision but the wrong tick before routing.
    """
    row = SHARE | {"minPriceIncrement": {"nano": 50_000_000}}
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([row]), 100)
    invalid = Price.from_str("10.03")
    denials = []

    class PriceProbe(Strategy):
        def on_start(self) -> None:
            self.clock.set_time_alert_ns("buy", 103)

        def on_time_event(self, event) -> None:
            if event.name == "amend":
                self.modify_order(self.order.client_order_id, **{field: invalid})
                return

            values = {"price": Price.from_str("10.10"), "trigger_price": Price.from_str("10.05")}
            if route == "submit":
                values[field] = invalid

            self.order = self.order_factory.stop_limit(
                equity.id,
                OrderSide.BUY,
                Quantity.from_int(10),
                price=values["price"],
                trigger_price=values["trigger_price"],
                trigger_type=TriggerType.BID_ASK,
                emulation_trigger=TriggerType.BID_ASK if route == "held" else None,
            )
            self.submit_order(self.order)

            if route != "submit":
                self.clock.set_time_alert_ns("amend", 105)

        def on_order_denied(self, event) -> None:
            denials.append(("submit", str(event.reason)))

        def on_order_modify_denied(self, event) -> None:
            order = self.cache.order(event.client_order_id)
            assert order.price == Price.from_str("10.10")
            assert order.trigger_price == Price.from_str("10.05")
            denials.append(("amend", str(event.reason)))

    strategy = PriceProbe(StrategyConfig(strategy_id=StrategyId("GRID-001")))
    _run_lot_probe(equity, strategy, bypass=False)
    reason = f"PRICE_NOT_MULTIPLE_OF_TICK: field={field.upper()}, price=10.03, tick=0.05"
    assert denials == [("submit" if route == "submit" else "amend", reason)]


@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize(
    ("trade", "invalid"),
    [
        (False, "grid"),
        (True, "grid"),
        (False, "crossed"),
        (False, "empty"),
        (False, "future"),
        (True, "future"),
    ],
)
@pytest.mark.parametrize("cross", [False, True])
def test_native_moex_price_grid_local_trigger(
    cached: bool,
    trade: bool,
    cross: bool,
    invalid: str,
) -> None:
    """
    Ignore invalid triggers at submission and on subsequent updates.
    """
    row = SHARE | {"minPriceIncrement": {"nano": 50_000_000}}
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([row]), 100)
    source = equity

    if cross:
        other = row | {
            "ticker": "OTHER",
            "uid": "other",
            "positionUid": "other-position",
            "minPriceIncrement": {"nano": 20_000_000},
        }
        _, (source,) = TBankInstrumentProvider.from_shares(json.dumps([other]), 100)
    releases = []
    trigger = TriggerType.LAST_PRICE if trade else TriggerType.BID_ASK

    class TriggerProbe(Strategy):
        def on_start(self) -> None:
            if trade:
                self.subscribe_trades(source.id)
            else:
                self.subscribe_quotes(source.id)
            self.clock.set_time_alert_ns("buy", 103)

        def on_time_event(self, _event) -> None:
            self.submit_order(
                self.order_factory.stop_market(
                    equity.id,
                    OrderSide.BUY,
                    Quantity.from_int(10),
                    trigger_price=Price.from_str("10.02" if cross else "10.00"),
                    trigger_instrument_id=source.id if cross else None,
                    trigger_type=trigger,
                    emulation_trigger=trigger,
                ),
            )

        def on_order_released(self, event: OrderReleased) -> None:
            releases.append(event.ts_event)

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("20000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        if cross:
            engine.add_instrument(source)
        engine.add_strategy(TriggerProbe(StrategyConfig()))
        size = Quantity.from_int(20)
        ticks = []

        # For a cross trigger the first observation fits the target grid only.
        prices = ("10.05", "10.06") if cross else ("10.03", "10.05")
        for at, ask in [(102 if cached else 104, prices[0]), (106, prices[1])]:
            bad = at != 106
            price = Price.from_str(ask if invalid == "grid" else prices[1])
            event = at + 1 if bad and invalid == "future" else at

            if trade:
                ticks.append(
                    TradeTick(
                        source.id,
                        price,
                        size,
                        AggressorSide.BUY,
                        TradeId(str(at)),
                        event,
                        at,
                    ),
                )
            else:
                bid = Price.from_str("10.10" if bad and invalid == "crossed" else "9.90")
                volume = Quantity.from_int(0) if bad and invalid == "empty" else size
                ticks.append(
                    QuoteTick(source.id, bid, price, size, volume, event, at),
                )
        engine.add_data(ticks)
        engine.run(start=100, end=110)
        assert releases == [106]
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("bid", "ask"),
    [("9.99", "10.10"), ("10.05", "10.09"), ("10.10", "10.05"), ("10.05", "0.00")],
)
def test_native_moex_price_grid_portfolio(bid: str, ask: str) -> None:
    """
    Carry the previous valuation when either side is invalid, then recover.
    """
    row = SHARE | {"minPriceIncrement": {"nano": 50_000_000}}
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([row]), 100)
    size = Quantity.from_int(20)
    pnls = []

    class ValuationProbe(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(equity.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_event == 101:
                self.submit_order(
                    self.order_factory.limit(equity.id, OrderSide.BUY, size, quote.ask_price),
                )
            else:
                pnls.append(self.portfolio.unrealized_pnl(equity.id))

    engine = BacktestEngine(BacktestEngineConfig(run_analysis=False, bypass_logging=True))

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("20000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_strategy(ValuationProbe(StrategyConfig()))
        prices = [("9.95", "10.00"), ("9.95", "10.00"), (bid, ask), ("10.05", "10.10")]
        engine.add_data(
            [
                QuoteTick(equity.id, Price.from_str(b), Price.from_str(a), size, size, at, at)
                for at, (b, a) in enumerate(prices, 101)
            ],
        )
        engine.run(start=100, end=110)
        assert pnls == [Money.from_str(value) for value in ("-1 RUB", "-1 RUB", "1 RUB")]
    finally:
        engine.dispose()


@pytest.mark.parametrize("invalid", ["crossed", "empty_bid", "empty_ask", "future", "zero_ask"])
def test_native_moex_bad_quote_cannot_fill_limit(invalid: str) -> None:
    """
    Reject malformed quotes and fill only on the next usable market.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    size = Quantity.from_int(20)

    bad = QuoteTick(
        equity.id,
        Price.from_str("10.05" if invalid == "crossed" else "9.95"),
        Price.from_str("0.00" if invalid == "zero_ask" else "10.00"),
        Quantity.from_int(0) if invalid == "empty_bid" else size,
        Quantity.from_int(0) if invalid == "empty_ask" else size,
        105 if invalid == "future" else 104,
        104,
    )

    good = QuoteTick(
        equity.id,
        Price.from_str("9.95"),
        Price.from_str("10.00"),
        size,
        size,
        106,
        106,
    )

    assert _moex_fills(equity, [bad, good], consume=False) == [(106, 20)]


@pytest.mark.parametrize("bar", [False, True])
def test_native_moex_price_grid_matching(bar: bool) -> None:
    """
    An off-grid observation cannot execute a resting order.
    """
    row = SHARE | {"minPriceIncrement": {"nano": 50_000_000}}
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([row]), 100)
    size = Quantity.from_int(20)
    data = []

    for at, ask in [(104, "9.99"), (106, "10.00")]:
        price = Price.from_str(ask)

        if bar:
            kind = BarType.from_str(f"{equity.id}-1-MINUTE-LAST-EXTERNAL")
            data.append(Bar(kind, price, price, price, price, size, at, at))
        else:
            data.append(QuoteTick(equity.id, Price.from_str("9.95"), price, size, size, at, at))
    # Flat bar execution distributes two whole lots across the OHLC legs.
    expected = [(106, 10), (106, 10)] if bar else [(106, 20)]
    assert _moex_fills(equity, data, consume=False) == expected


@pytest.mark.parametrize("quantity", [1, 11, 20])
def test_native_moex_held_order_lot(quantity: int) -> None:
    """
    Reject an invalid local amendment before it can change a held order.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)

    class HeldProbe(Strategy):
        def on_start(self) -> None:
            self.denials = []
            self.clock.set_time_alert_ns("buy", 103)

        def on_time_event(self, event) -> None:
            if event.name == "amend":
                self.modify_order(self.order.client_order_id, quantity=Quantity.from_int(quantity))
                return

            self.order = self.order_factory.stop_limit(
                equity.id,
                OrderSide.BUY,
                Quantity.from_int(10),
                price=Price.from_str("10.00"),
                trigger_price=Price.from_str("10.00"),
                trigger_type=TriggerType.BID_ASK,
                emulation_trigger=TriggerType.BID_ASK,
            )
            self.submit_order(self.order)

        def on_order_emulated(self, _event: OrderEmulated) -> None:
            self.clock.set_time_alert_ns("amend", 105)

        def on_order_modify_denied(self, event) -> None:
            self.denials.append(str(event.reason))

    strategy = HeldProbe(StrategyConfig(strategy_id=StrategyId("LOTS-001")))
    final_quantity = _run_lot_probe(equity, strategy, bypass=False)
    assert final_quantity == Quantity.from_int(20 if quantity == 20 else 10)
    expected = (
        [] if quantity == 20 else [f"QUANTITY_NOT_MULTIPLE_OF_LOT: quantity={quantity}, lot=10"]
    )
    assert strategy.denials == expected


@pytest.mark.parametrize("bypass", [False, True])
@pytest.mark.parametrize(
    ("quantity", "amend", "quote"),
    [
        (1, False, False),
        (10, False, False),
        (11, False, False),
        (20, False, False),
        (1, True, False),
        (11, True, False),
        (20, True, False),
        (100, False, True),
    ],
)
def test_native_moex_order_lots(bypass: bool, quantity: int, amend: bool, quote: bool) -> None:
    """
    Enforce the listing lot at risk admission and on the simulated exchange.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    assert equity.lot_size == Quantity.from_int(10)
    assert equity.size_increment == Quantity.from_int(1)

    class Probe(Strategy):
        def on_start(self) -> None:
            self.accepted = []
            self.denied = []
            self.rejected = []
            self.modifications = []
            self.modify_denials = []
            self.clock.set_time_alert_ns("buy", 103)

        def on_time_event(self, event) -> None:
            if event.name == "amend":
                self.modify_order(self.order.client_order_id, quantity=Quantity.from_int(quantity))
                return

            self.order = self.order_factory.limit(
                equity.id,
                OrderSide.BUY,
                Quantity.from_int(10 if amend else quantity),
                Price.from_str("10.00"),
                time_in_force=TimeInForce.GTD,
                expire_time=109,
                quote_quantity=quote,
            )
            self.submit_order(self.order)

        def on_order_accepted(self, event) -> None:
            self.accepted.append(event.instrument_id)

            if amend:
                self.clock.set_time_alert_ns("amend", 105)

        def on_order_denied(self, event) -> None:
            self.denied.append(str(event.reason))

        def on_order_rejected(self, event) -> None:
            self.rejected.append(str(event.reason))

        def on_order_modify_denied(self, event) -> None:
            self.modify_denials.append(str(event.reason))

        def on_order_modify_rejected(self, event) -> None:
            self.modifications.append(str(event.reason))

    strategy = Probe(StrategyConfig(strategy_id=StrategyId("LOTS-001")))

    final_quantity = _run_lot_probe(equity, strategy, bypass)
    valid = quantity in (10, 20)
    reason = (
        "UNSUPPORTED_QUOTE_QUANTITY"
        if quote
        else f"QUANTITY_NOT_MULTIPLE_OF_LOT: quantity={quantity}, lot=10"
    )
    errors = [] if valid else [reason]
    assert strategy.accepted == ([equity.id] if valid or amend else [])
    assert strategy.denied == ([] if bypass or amend else errors)
    assert strategy.rejected == (errors if bypass and not amend else [])
    assert strategy.modifications == (errors if amend and bypass else [])
    assert strategy.modify_denials == (errors if amend and not bypass else [])
    assert final_quantity == Quantity.from_int(10 if amend and not valid else quantity)


@pytest.mark.parametrize(("lot", "quantity"), [(1, 1), (1, 10), (10, 1), (10, 10)])
def test_mixed_share_order_lot_and_recovery(lot: int, quantity: int) -> None:
    """
    Check the exchange lot on submission and recovery of a working order.
    """
    provider, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    terms = json.loads(provider.snapshot_json())["selection"]["terms"]
    terms[0]["money"]["lot_size"] = str(lot)

    policy = {
        "instrument": str(equity.id),
        "at": 101,
        "fee_per_unit": {"currency": "RUB", "amount_nanos": 0},
        "source_sha256": "b" * 64,
        "max_age_ns": 10,
    }

    replay = {
        "schema": "nautilus-mixed-strategy-replay/v1",
        "strategy_id": "LOTS-001",
        "instruments": [{"instrument": str(equity.id), "treatment": "stock"}],
        "historical": {
            "schema": "nautilus-historical-mixed-replay/v1",
            "venue": "MOEX",
            "dataset": "lot",
            "opening_cash_nanos": "20000000000000",
            "terms": terms,
            "actions": [
                {"enable_auto_match": policy},
                {"market_delta": OrderBookDelta.clear(equity.id, 1, 102, 102).to_dict()},
            ],
            "samples": [{"at": at, "marks": []} for at in (104, 110)],
            "max_mark_age_ns": 0,
        },
    }

    wire = json.dumps(replay)

    class LotProbe(Strategy):
        def on_start(self) -> None:
            self.denied = []
            self.accepted = []
            self.expired = []

            if self.clock.timestamp_ns() < 103:
                self.clock.set_time_alert_ns("buy", 103)

        def on_time_event(self, _event) -> None:
            self.submit_order(
                self.order_factory.limit(
                    equity.id,
                    OrderSide.BUY,
                    Quantity.from_int(quantity),
                    Price.from_str("10.00"),
                    time_in_force=TimeInForce.GTD,
                    expire_time=109,
                ),
            )

        def on_order_denied(self, event) -> None:
            self.denied.append(event.reason)

        def on_order_accepted(self, event) -> None:
            self.accepted.append(event.instrument_id)

        def on_order_expired(self, event) -> None:
            self.expired.append(event.instrument_id)

    config = StrategyConfig(strategy_id=StrategyId("LOTS-001"))
    original = LotProbe(config)
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(wire, [equity])
        engine.request_mixed_strategy_checkpoint(104)
        engine.add_strategy(original)
        engine.run(start=100, end=110)
        checkpoint, digest = engine.take_mixed_strategy_checkpoint()
        expected = json.loads(engine.mixed_run_reports_json())
    finally:
        engine.dispose()

    peak = expected["accounts"][0]["max_committed_collateral_nanos"]
    if lot != 10 or quantity != 10:
        assert peak == "0"
        assert original.accepted == original.expired == []
        assert len(original.denied) == 1
        reason = "lot size" if lot != 10 else "invalid dated cash order economics"
        assert reason in original.denied[0]
        return

    assert peak == "100000000000"
    assert original.accepted == original.expired == [equity.id]
    assert original.denied == []
    _, (changed,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE | {"lot": 1}]), 100)
    revision = json.loads(checkpoint)["revision"]

    for definition in (changed, equity):
        resumed = LotProbe(config)
        engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
        try:
            engine.add_strategy(resumed)
            args = (wire, [definition], checkpoint, digest, revision, 104, 110)
            if definition is changed:
                with pytest.raises(ValueError, match="lot size"):
                    engine.run_recovered_mixed_strategy_json(*args)
            else:
                engine.run_recovered_mixed_strategy_json(*args)
                assert resumed.accepted == []
                assert resumed.expired == [equity.id]
                assert json.loads(engine.mixed_run_reports_json()) == expected
        finally:
            engine.dispose()


@pytest.mark.parametrize("boundary", [104, 105])
@pytest.mark.parametrize("managed", [False, True])
def test_option_premium_checkpoint_restores_l2_observations(
    boundary: int,
    managed: bool,
) -> None:
    """
    Preserve visible L2 levels without treating them as executable orders.
    """
    contract, replay = _premium_limit_replay(200_020_000_000)
    wire = json.dumps(replay)
    bid = BookOrder(OrderSide.BUY, Price.from_str("0.98"), Quantity.from_int(20), 0)
    rows = []

    for at in (104, 105, 106):
        ask = BookOrder(OrderSide.SELL, Price.from_str("0.99"), Quantity.from_int(at), 0)
        rows.append(
            OrderBookDepth(
                contract.id,
                [bid],
                [ask],
                [1],
                [2],
                RecordFlag.F_SNAPSHOT.value | RecordFlag.F_LAST.value,
                at - 103,
                at - 1,
                at,
            ),
        )

    class DepthProbe(_PremiumLimitProbe):
        def on_start(self) -> None:
            self.trade_on_snapshot = self.clock.timestamp_ns() >= 104
            super().on_start()
            self.seen = []
            book = self.cache.order_book(self.instrument_id)
            self.initial = None

            if book is not None:
                self.initial = (
                    book.book_type,
                    book.sequence,
                    book.update_count,
                    book.ts_last,
                    book.best_bid_price(),
                    book.best_ask_price(),
                    book.best_ask_size(),
                )
            self.subscribe_book_depth(
                self.instrument_id,
                BookType.L2_MBP,
                depth=10,
                managed=managed,
            )

        def on_book_depth(self, event: OrderBookDepth) -> None:
            self.seen.append(event)

    config = StrategyConfig(strategy_id=StrategyId("OPTIONS-001"))
    original = DepthProbe(config)
    original.instrument_id = contract.id
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(wire, [contract])
        engine.request_mixed_strategy_checkpoint(boundary)
        engine.add_data(rows)
        engine.add_strategy(original)
        engine.run(start=100, end=110)
        expected = json.loads(engine.mixed_run_reports_json())
        checkpoint, digest = engine.take_mixed_strategy_checkpoint()
    finally:
        engine.dispose()

    assert original.seen == rows
    assert original.fill_times == [105, 106]

    resumed = DepthProbe(config)
    resumed.instrument_id = contract.id
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_strategy(resumed)
        engine.run_recovered_mixed_strategy_json(
            wire,
            [contract],
            checkpoint,
            digest,
            int(boundary == 105),
            boundary,
            110,
        )
        actual = json.loads(engine.mixed_run_reports_json())
    finally:
        engine.dispose()

    if managed:
        assert resumed.initial == (
            BookType.L2_MBP,
            boundary - 103,
            boundary - 103,
            boundary - 1,
            bid.price,
            Price.from_str("0.99"),
            Quantity.from_int(boundary),
        )
    else:
        assert resumed.initial is None
    assert resumed.seen == [row for row in rows if row.ts_init > boundary]
    assert resumed.fill_times == [at for at in original.fill_times if at > boundary]
    assert actual == expected


@pytest.mark.parametrize("boundary", [104, 105])
def test_option_premium_checkpoint_restores_trading_pause(boundary: int) -> None:
    """
    Recover a paused market before or after a denied order.
    """
    contract, replay = _premium_limit_replay(200_020_000_000)
    wire = json.dumps(replay)
    pause = InstrumentStatus(contract.id, MarketStatusAction.PAUSE, 104, 104, is_trading=False)
    reopen = InstrumentStatus(contract.id, MarketStatusAction.TRADING, 106, 106, is_trading=True)

    close = InstrumentClose(
        contract.id,
        Price.from_str("1.00"),
        InstrumentCloseType.END_OF_SESSION,
        101,
        103,
    )

    class SessionProbe(_PremiumLimitProbe):
        def on_start(self) -> None:
            self.trade_on_snapshot = self.clock.timestamp_ns() >= 104
            super().on_start()
            self.statuses = []
            self.initial_status = self.cache.instrument_status(self.instrument_id)
            self.initial_close = self.cache.instrument_close(self.instrument_id)
            self.subscribe_instrument_status(self.instrument_id)

        def on_instrument_status(self, event: InstrumentStatus) -> None:
            self.statuses.append(event)

        def on_portfolio_snapshot(self, snapshot: PortfolioSnapshot) -> None:
            if snapshot.ts_event == 105:
                self._buy()

    config = StrategyConfig(strategy_id=StrategyId("OPTIONS-001"))
    original = SessionProbe(config)
    original.instrument_id = contract.id
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(wire, [contract])
        engine.add_data([pause, reopen])
        engine.add_data([close])
        engine.request_mixed_strategy_checkpoint(boundary)
        engine.add_strategy(original)
        engine.run(start=100, end=110)
        expected = json.loads(engine.mixed_run_reports_json())
        checkpoint, digest = engine.take_mixed_strategy_checkpoint()
    finally:
        engine.dispose()

    assert original.statuses == [pause, reopen]
    assert len(original.denials) == 1
    assert "not trading" in original.denials[0]
    assert original.fill_times == [106]

    resumed = SessionProbe(config)
    resumed.instrument_id = contract.id
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_strategy(resumed)
        engine.run_recovered_mixed_strategy_json(
            wire,
            [contract],
            checkpoint,
            digest,
            json.loads(checkpoint)["revision"],
            boundary,
            110,
        )
        actual = json.loads(engine.mixed_run_reports_json())
    finally:
        engine.dispose()

    assert resumed.initial_status == pause
    assert resumed.initial_close == close
    assert resumed.statuses == [reopen]
    assert resumed.denials == (original.denials if boundary == 104 else [])
    assert resumed.fill_times == [106]
    assert actual == expected


@pytest.mark.parametrize("chunk_size", [None, 1])
def test_option_premium_checkpoint_restores_trades_and_bars(
    tmp_path: Path,
    chunk_size: int | None,
) -> None:
    """
    Restore trade and bar history before startup without replaying callbacks.
    """
    contract, replay = _premium_limit_replay(200_020_000_000)
    wire = json.dumps(replay)
    kind = BarType.from_str(f"{contract.id}-1-MINUTE-LAST-EXTERNAL")
    price = Price.from_str("1.00")
    size = Quantity.from_int(1)
    ticks = [
        TradeTick(contract.id, price, size, AggressorSide.BUY, TradeId(str(index)), at - 1, at)
        for index, at in enumerate([104, 105, 105, 106, 109], start=1)
    ]
    bars = [Bar(kind, price, price, price, price, size, at - 1, at) for at in [104, 105, 106, 108]]
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([contract])
    catalog.write_trades(ticks)
    catalog.write_bars(bars)
    source = DataCatalogConfig(path=str(tmp_path))

    feeds = [
        BacktestDataConfig(
            data_type=NautilusDataType.TradeTick,
            catalog=source,
            instrument_id=contract.id,
        ),
        BacktestDataConfig(
            data_type=NautilusDataType.Bar,
            catalog=source,
            bar_types=[str(kind)],
        ),
    ]

    class SignalProbe(_PremiumLimitProbe):
        def on_start(self) -> None:
            self.trade_on_snapshot = self.clock.timestamp_ns() >= 105
            super().on_start()
            self.initial_trades = self.cache.trades(self.instrument_id)
            self.initial_bars = self.cache.bars(kind)
            self.seen = []
            self.subscribe_trades(self.instrument_id)
            self.subscribe_bars(kind)

        def on_trade(self, event: TradeTick) -> None:
            self.seen.append(event)

        def on_bar(self, event: Bar) -> None:
            self.seen.append(event)

    config = StrategyConfig(strategy_id=StrategyId("OPTIONS-001"))
    original = SignalProbe(config)
    original.instrument_id = contract.id

    run = BacktestRunConfig(
        venues=[],
        data=feeds,
        chunk_size=chunk_size,
        start=100,
        end=110,
        raise_exception=True,
        dispose_on_completion=False,
        mixed_strategy=(wire, [contract]),
        mixed_checkpoint_at=105,
    )

    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, original)
        (result,) = node.run()
        expected = json.loads(result.summary["mixed_run_reports_json"])
        checkpoint, digest = node.take_mixed_strategy_checkpoint(run.id)
    finally:
        node.dispose()

    resumed = SignalProbe(config)
    resumed.instrument_id = contract.id

    restart = BacktestRunConfig(
        venues=[],
        data=[],
        start=105,
        end=110,
        raise_exception=True,
        mixed_strategy=(wire, [contract]),
        mixed_resume=(checkpoint, digest, 1),
    )

    node = BacktestNode([restart])
    try:
        node.build()
        node.add_strategy(restart.id, resumed)
        (result,) = node.run()
        actual = json.loads(result.summary["mixed_run_reports_json"])
    finally:
        node.dispose()

    assert original.fill_times == [105, 106]
    assert resumed.fill_times == [106]
    assert resumed.initial_trades == ticks[:3][::-1]
    assert resumed.initial_bars == bars[:2][::-1]
    assert len(resumed.seen) == 4
    assert resumed.seen == [row for row in original.seen if row.ts_init > 105]
    assert actual == expected


def test_option_premium_checkpoint_discards_failed_chunk(tmp_path: Path) -> None:
    """
    Discard the checkpoint if the next chunk repeats a sequence.
    """
    contract, replay = _premium_limit_replay(200_020_000_000)
    actions = replay["historical"]["actions"]
    actions[0] = {"enable_catalog_match": actions[0]["enable_auto_match"]}
    del actions[2:]
    order = BookOrder(OrderSide.SELL, Price.from_str("1.00"), Quantity.from_int(1), 1)
    flags = RecordFlag.F_LAST.value
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([contract])
    catalog.write_order_book_deltas(
        [
            OrderBookDelta(contract.id, BookAction.ADD, order, flags, 1, 105, 105),
            OrderBookDelta(contract.id, BookAction.UPDATE, order, flags, 1, 106, 106),
        ],
    )

    feed = BacktestDataConfig(
        data_type=NautilusDataType.OrderBookDelta,
        catalog=DataCatalogConfig(path=str(tmp_path)),
        instrument_id=contract.id,
    )

    run = BacktestRunConfig(
        venues=[],
        data=[feed],
        chunk_size=1,
        start=100,
        end=110,
        raise_exception=True,
        dispose_on_completion=False,
        mixed_strategy=(json.dumps(replay), [contract]),
        mixed_checkpoint_at=105,
    )

    strategy = _PremiumLimitProbe(StrategyConfig(strategy_id=StrategyId("OPTIONS-001")))
    strategy.instrument_id = contract.id
    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, strategy)
        with pytest.raises(RuntimeError, match="identity or chronology"):
            node.run()

        assert strategy.fill_times == [105]
        assert node.take_mixed_strategy_checkpoint(run.id) is None
    finally:
        node.dispose()


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("batch_deltas", [False, True])
@pytest.mark.parametrize("updated_size", [1, 2])
def test_option_premium_checkpoint_restores_public_and_executable_depth(
    tmp_path: Path,
    chunk_size: int | None,
    batch_deltas: bool,
    updated_size: int,
) -> None:
    """
    Keep a consumed ask visible and fill only newly available quantity.
    """
    contract, replay = _premium_limit_replay(200_020_000_000)
    actions = replay["historical"]["actions"]
    actions[0] = {"enable_catalog_match": actions[0]["enable_auto_match"]}
    del actions[2:]
    wire = json.dumps(replay)

    class DepthProbe(_PremiumLimitProbe):
        def on_start(self) -> None:
            self.trade_on_snapshot = self.clock.timestamp_ns() >= 105
            super().on_start()
            self.seen = []
            book = self.cache.order_book(self.instrument_id)
            self.initial = (book.sequence, book.best_ask_size()) if book else None
            self.subscribe_book_deltas(self.instrument_id, BookType.L3_MBO, managed=True)

        def on_book_deltas(self, deltas: OrderBookDeltas) -> None:
            self.seen.extend(delta.sequence for delta in deltas.deltas)

    rows = []

    for sequence, (side, action, price, size, order_id) in enumerate(
        [
            (OrderSide.BUY, BookAction.ADD, "0.99", 1, 2),
            (OrderSide.SELL, BookAction.ADD, "1.00", 1, 1),
            (OrderSide.SELL, BookAction.UPDATE, "1.00", updated_size, 1),
        ],
        start=1,
    ):
        order = BookOrder(side, Price.from_str(price), Quantity.from_int(size), order_id)
        at = 103 + sequence
        rows.append(
            OrderBookDelta(contract.id, action, order, RecordFlag.F_LAST.value, sequence, at, at),
        )

    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([contract])
    catalog.write_order_book_deltas(rows)

    feed = BacktestDataConfig(
        data_type=NautilusDataType.OrderBookDelta,
        catalog=DataCatalogConfig(path=str(tmp_path)),
        instrument_id=contract.id,
        batch_deltas=batch_deltas,
    )

    config = StrategyConfig(strategy_id=StrategyId("OPTIONS-001"))
    original = DepthProbe(config)
    original.instrument_id = contract.id

    run = BacktestRunConfig(
        venues=[],
        data=[feed],
        chunk_size=chunk_size,
        start=100,
        end=110,
        raise_exception=True,
        dispose_on_completion=False,
        mixed_strategy=(wire, [contract]),
        mixed_checkpoint_at=105,
    )

    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, original)
        (result,) = node.run()
        expected = json.loads(result.summary["mixed_run_reports_json"])
        checkpoint, digest = node.take_mixed_strategy_checkpoint(run.id)
    finally:
        node.dispose()

    resumed = DepthProbe(config)
    resumed.instrument_id = contract.id

    restart = BacktestRunConfig(
        venues=[],
        data=[],
        start=105,
        end=110,
        raise_exception=True,
        mixed_strategy=(wire, [contract]),
        mixed_resume=(checkpoint, digest, 1),
    )

    node = BacktestNode([restart])
    try:
        node.build()
        node.add_strategy(restart.id, resumed)
        (result,) = node.run()
        actual = json.loads(result.summary["mixed_run_reports_json"])
    finally:
        node.dispose()

    additional = [106] if updated_size == 2 else []
    assert original.seen == [1, 2, 3]
    assert original.fill_times == [105, *additional]
    assert resumed.initial == (2, Quantity.from_int(1))
    assert resumed.seen == [3]
    assert resumed.fill_times == additional
    assert resumed.fills == [Decimal(1)] * len(additional)
    assert actual == expected


@pytest.mark.parametrize(("use_node", "chunk_size"), [(False, None), (True, None), (True, 1)])
@pytest.mark.parametrize("held", [False, True])
def test_option_premium_checkpoint_restores_quotes_and_released_limit(
    tmp_path: Path,
    use_node: bool,
    held: bool,
    chunk_size: int | None,
) -> None:
    """
    Resume a local limit without replaying or reordering quotes.
    """
    contract, replay = _premium_limit_replay(200_020_000_000)
    wire = json.dumps(replay)
    at = 104 if held else 105
    revision = 0 if held else 1
    config = StrategyConfig(strategy_id=StrategyId("OPTIONS-001"))

    class RestartProbe(_PremiumLimitProbe):
        def on_start(self) -> None:
            super().on_start()
            self.subscribe_quotes(self.instrument_id)
            self.seen = []
            self.latest = self.cache.quote(self.instrument_id)

        def on_quote(self, quote: QuoteTick) -> None:
            self.seen.append(quote)

        def _buy(self) -> None:
            self.submit_order(
                self.order_factory.limit_if_touched(
                    self.instrument_id,
                    OrderSide.BUY,
                    Quantity.from_int(2),
                    price=Price.from_str("1.00"),
                    trigger_price=Price.from_str("1.00"),
                    trigger_type=TriggerType.BID_ASK,
                    emulation_trigger=TriggerType.BID_ASK,
                    time_in_force=TimeInForce.DAY,
                ),
            )

    def quote(ts: int, ask: str) -> QuoteTick:
        size = Quantity.from_int(1)

        return QuoteTick(
            contract.id,
            Price.from_str("0.99"),
            Price.from_str(ask),
            size,
            size,
            ts,
            ts,
        )

    rows = [
        quote(104, "1.01"),
        quote(105, "1.00"),
        quote(106, "1.03"),
        quote(106, "1.04"),
        quote(109, "1.05"),
    ]

    original = RestartProbe(config)
    original.instrument_id = contract.id
    original.trade_on_snapshot = True
    resumed = RestartProbe(config)
    resumed.instrument_id = contract.id
    resumed.trade_on_snapshot = True

    if use_node:
        catalog = ParquetDataCatalog(str(tmp_path))
        catalog.write_instruments([contract])
        catalog.write_quotes(rows)

        feed = BacktestDataConfig(
            data_type=NautilusDataType.QuoteTick,
            catalog=DataCatalogConfig(path=str(tmp_path)),
            instrument_id=contract.id,
        )

        run = BacktestRunConfig(
            venues=[],
            data=[feed],
            chunk_size=chunk_size,
            start=100,
            end=110,
            raise_exception=True,
            dispose_on_completion=False,
            mixed_strategy=(wire, [contract]),
            mixed_checkpoint_at=at,
        )

        node = BacktestNode([run])
        try:
            node.build()
            node.add_strategy(run.id, original)
            (result,) = node.run()
            expected = json.loads(result.summary["mixed_run_reports_json"])
            checkpoint, digest = node.take_mixed_strategy_checkpoint(run.id)
        finally:
            node.dispose()

        restart = BacktestRunConfig(
            venues=[],
            data=[],
            start=at,
            end=110,
            raise_exception=True,
            mixed_strategy=(wire, [contract]),
            mixed_resume=(checkpoint, digest, revision),
        )

        node = BacktestNode([restart])
        try:
            node.build()
            node.add_strategy(restart.id, resumed)
            (result,) = node.run()
            actual = json.loads(result.summary["mixed_run_reports_json"])
        finally:
            node.dispose()
    else:
        engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
        try:
            engine.add_mixed_strategy_replay_json(wire, [contract])
            engine.add_data(rows[:3])
            engine.add_data(rows[3:])
            engine.request_mixed_strategy_checkpoint(at)
            engine.add_strategy(original)

            engine.run(start=100, end=110)
            checkpoint, digest = engine.take_mixed_strategy_checkpoint()
            expected = json.loads(engine.mixed_run_reports_json())
        finally:
            engine.dispose()

        engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
        try:
            engine.add_strategy(resumed)
            engine.run_recovered_mixed_strategy_json(
                wire,
                [contract],
                checkpoint,
                digest,
                revision,
                at,
                110,
            )
            actual = json.loads(engine.mixed_run_reports_json())
        finally:
            engine.dispose()

    assert original.seen == rows
    assert resumed.latest == rows[revision]
    assert resumed.seen == rows[revision + 1 :]
    assert original.fill_times == [105, 106]
    assert resumed.fill_times == original.fill_times[revision:]
    assert resumed.denials == []
    assert actual == expected


@pytest.mark.parametrize("first_ask", [104, 105])
def test_option_premium_snapshot_restart_preserves_order_and_history(first_ask: int) -> None:
    """
    Recover the reservation or partial fill without publishing the trigger again.
    """
    contract, replay = _premium_limit_replay(200_020_000_000, first_ask)
    wire = json.dumps(replay)
    config = StrategyConfig(strategy_id=StrategyId("OPTIONS-001"))
    account = AccountId("MOEX-001")
    partial = first_ask == 104

    class RestartProbe(_PremiumLimitProbe):
        def on_start(self) -> None:
            super().on_start()
            rub = Currency.from_str("RUB")
            wallet = self.cache.account(account)
            self.locked = wallet.balance_locked(rub).as_decimal()
            self.cash = wallet.balance_total(rub).as_decimal()

    strategy = RestartProbe(config)
    strategy.instrument_id = contract.id
    strategy.trade_on_snapshot = True
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(wire, [contract])
        engine.request_mixed_strategy_checkpoint(104)
        engine.add_strategy(strategy)
        engine.run(start=100, end=110)
        checkpoint, digest = engine.take_mixed_strategy_checkpoint()
        expected = json.loads(engine.mixed_run_reports_json())
    finally:
        engine.dispose()

    resumed = RestartProbe(config)
    resumed.instrument_id = contract.id
    resumed.trade_on_snapshot = True
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_strategy(resumed)
        engine.run_recovered_mixed_strategy_json(
            wire,
            [contract],
            checkpoint,
            digest,
            int(partial),
            104,
            110,
        )
        history = engine.portfolio.snapshots(account)
        actual = json.loads(engine.mixed_run_reports_json())
    finally:
        engine.dispose()

    assert actual == expected
    assert resumed.cash == resumed.locked == Decimal("100.01" if partial else "200.02")
    assert resumed.denials == []
    assert resumed.fill_times == ([106] if partial else [105, 106])
    assert resumed.observations == strategy.observations[1:]
    assert [sample.ts_event for sample in history] == [100, 104, 105, 110]
    assert history[1].balances[0].locked.as_decimal() == 0
    assert history[1].total_equity[0].as_decimal() == Decimal("200.02")


@pytest.mark.parametrize(
    "change",
    [
        {"quotation": "CurrencyPerUnit"},
        {"quotation": {"Points": {"tick_value": "0.999999999"}}},
        {"lot_size": "2"},
        {"quantity_increment": "0.5"},
        {"price_increment": "0.02", "quotation": {"Points": {"tick_value": "2"}}},
    ],
)
def test_option_premium_risk_rejects_mismatched_terms_before_registration(change: dict) -> None:
    """
    Reject inconsistent dated terms before installing any native routes.
    """
    contract, replay = _premium_limit_replay(3_000_000_000)
    good = json.dumps(replay)
    replay["historical"]["terms"][0]["money"].update(change)
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        with pytest.raises(ValueError, match="premium option monetary tick or grid"):
            engine.add_mixed_strategy_replay_json(json.dumps(replay), [contract])
        engine.add_mixed_strategy_replay_json(good, [contract])
    finally:
        engine.dispose()


@pytest.mark.parametrize("family", ["future", "option"])
def test_derivative_underlying_id_requires_unique_verified_position(family: str) -> None:
    """
    Keep the broker's position link across restart and reject ticker-only matches.
    """
    row = (
        _premium_option_listing()
        if family == "option"
        else _future_listing("TYPE_SECURITY", "SBER")
    )
    row.update(
        uid="contract",
        positionUid="contract-position",
        basicAssetPositionUid=SHARE["positionUid"],
    )
    rows = [["share", SHARE], [family, row]]
    source = TBankInstrumentProvider.from_listings(json.dumps(rows), 100)
    share = source.id_by_uid(SHARE["uid"])
    contract = source.id_by_uid("contract")
    restored = TBankInstrumentProvider.from_snapshot_json(source.snapshot_json())
    for provider in (source, restored):
        assert provider.derivative_underlying_id(contract) == share
        reason = "missing option trading window" if family == "option" else "expected an option"
        with pytest.raises(ValueError, match=reason):
            provider.option_chain_trade_sources([contract])
        with pytest.raises(ValueError, match="expected a derivative"):
            provider.derivative_underlying_id(share)

    alias = SHARE | {"uid": "other", "classCode": "TQTF"}
    ambiguous = TBankInstrumentProvider.from_listings(json.dumps([*rows, ["share", alias]]), 100)
    with pytest.raises(ValueError, match="ambiguous position UID"):
        ambiguous.derivative_underlying_id(contract)

    if family == "option":
        with pytest.raises(ValueError, match="ambiguous position UID"):
            ambiguous.option_chain_trade_sources([contract])

    row["basicAssetPositionUid"] = "different"
    unrelated = TBankInstrumentProvider.from_listings(json.dumps(rows), 100)
    with pytest.raises(ValueError, match="unknown position UID"):
        unrelated.derivative_underlying_id(contract)

    del row["basicAssetPositionUid"]
    missing = TBankInstrumentProvider.from_listings(json.dumps(rows), 100)
    with pytest.raises(ValueError, match="missing verified underlying"):
        missing.derivative_underlying_id(contract)


def test_select_option_chain_preserves_explicit_board_and_expiry_after_restart() -> None:
    """
    Select one board and reject conflicting option links.
    """
    alias = SHARE | {"uid": "other", "classCode": "TQTF"}
    option = _premium_option_listing() | {
        "uid": "put",
        "positionUid": "put-position",
        "basicAssetPositionUid": SHARE["positionUid"],
        "lastTradeDate": "1970-01-01T00:01:00Z",
    }
    later = option | {
        "uid": "later",
        "positionUid": "later-position",
        "ticker": "LATER",
        "expirationDate": "1972-01-01T00:00:00Z",
    }
    rows = [["option", option], ["share", alias], ["option", later], ["share", SHARE]]
    source = TBankInstrumentProvider.from_listings(json.dumps(rows), 100)
    put = source.id_by_uid("put")
    asset = source.id_by_uid("other")
    window = source.derivative_trading_window_ns(put)
    assert window is not None
    with pytest.raises(ValueError, match="ambiguous position UID"):
        source.derivative_underlying_id(put)

    chain = source.select_option_chain(asset, expiration_ns=window[2])
    restored = TBankInstrumentProvider.from_snapshot_json(chain.snapshot_json())
    assert [row[0] for row in restored.mappings] == [asset, put]
    assert restored.option_chain_trade_sources([put]) == {put: (asset, window[1])}
    assert restored.derivative_source(put) == source.derivative_source(put)
    assert [row[0] for row in source.select_option_chain(asset).mappings] == [
        asset,
        put,
        source.id_by_uid("later"),
    ]
    with pytest.raises(ValueError, match="no matching options"):
        source.select_option_chain(asset, expiration_ns=window[2] + 1)

    later["basicAssetPositionUid"] = "unrelated"
    conflict = TBankInstrumentProvider.from_listings(json.dumps(rows), 100)
    with pytest.raises(ValueError, match="inconsistent option underlying"):
        conflict.select_option_chain(asset)


@pytest.mark.asyncio
@pytest.mark.parametrize("conflict", ["position", "alias", "window"])
async def test_refresh_option_chain_rejects_bad_scope_before_io(conflict: str) -> None:
    """
    Validate the full saved chain before requesting active contracts.
    """
    option = _premium_option_listing() | {
        "uid": "put",
        "positionUid": "put-position",
        "basicAssetPositionUid": SHARE["positionUid"],
        "lastTradeDate": "1970-01-01T00:01:00Z",
    }
    rows = [["share", SHARE], ["option", option]]
    reason = "invalid option chain selection"

    if conflict == "position":
        option["basicAssetPositionUid"] = "other"
        reason = "inconsistent option underlying"
    elif conflict == "alias":
        rows.append(["share", SHARE | {"uid": "alias", "classCode": "TQTF"}])
    else:
        del option["lastTradeDate"]
        reason = "missing option trading window"

    source = TBankInstrumentProvider.from_listings(json.dumps(rows), 100)
    history = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match=reason):
        await history.refresh_active_derivatives(source)


def test_option_greeks_strategy_cache() -> None:
    """
    Expose the same exchange observation through the callback and strategy cache.
    """
    listing = _premium_option_listing()
    provider = TBankInstrumentProvider.from_listings(json.dumps([["option", listing]]), 100)
    key = provider.mappings[0][0]
    leg = provider.load_reference(key, json.dumps({"instrument": listing}), 101)
    seen = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_option_greeks(key)

        def on_option_greeks(self, greeks: OptionGreeks) -> None:
            cached = self.cache.option_greeks(key)
            assert cached is not None
            assert cached.ts_event == greeks.ts_event
            assert cached.delta == greeks.delta
            assert self.cache.greeks(key) is None
            seen.append(cached.ts_init)

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=key.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(leg)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data([OptionGreeks(key, -0.5, 0.1, 0.2, -0.3, ts_event=200, ts_init=201)])
        engine.run()
    finally:
        engine.dispose()

    assert seen == [201]


class _OptionTradeReplay(Strategy):
    sources: dict[InstrumentId, tuple[InstrumentId, int]]
    valued: set[InstrumentId]
    calculator: GreeksCalculator
    position_checked: bool = False
    series: OptionSeriesId
    interval: int | None
    seen: list[tuple[int, Decimal, InstrumentId]]

    def on_start(self) -> None:
        self.calculator = GreeksCalculator(
            self.cache,
            self.clock,
            option_chain_trade_sources=self.sources,
        )

        self.subscribe_option_chain(self.series, StrikeRange.atm_relative(0, 0), self.interval)

    def on_option_chain(self, chain: OptionChainSlice) -> None:
        assert chain.series_id == self.series
        assert chain.atm_strike is not None
        leg = chain.get_put(chain.atm_strike)
        assert leg is not None
        assert leg.greeks is None
        assert leg.quote is not None
        self.seen.append((chain.ts_init, chain.atm_strike.as_decimal(), leg.quote.instrument_id))

        option_id = leg.quote.instrument_id
        trade = self.cache.trade(self.sources[option_id][0])
        assert trade is not None

        # A sampled chain can lag a trade. Price only the ATM test premiums.
        if trade.price == chain.atm_strike:
            greeks = self.calculator.instrument_greeks(
                option_id,
                flat_interest_rate=0.0,
                flat_dividend_yield=0.0,
                use_cached_greeks=True,
                cache_greeks=True,
            )
            assert greeks is not None
            assert greeks.underlying_price == float(trade.price.as_decimal())
            assert greeks.delta < 0
            cached = self.cache.greeks(option_id)
            assert cached is not None
            assert cached.delta == greeks.delta
            assert cached.ts_init == greeks.ts_init
            assert self.cache.option_greeks(option_id) is None

            # A cached result cannot make a trade or quote visible before receipt.
            with pytest.raises(ValueError, match="invalid or stale underlying trade"):
                self.calculator.instrument_greeks(
                    option_id,
                    ts_event=trade.ts_init - 1,
                    use_cached_greeks=True,
                )

            if leg.quote.ts_init > trade.ts_init:
                with pytest.raises(ValueError, match="invalid or stale option quote"):
                    self.calculator.instrument_greeks(
                        option_id,
                        ts_event=leg.quote.ts_init - 1,
                        use_cached_greeks=True,
                    )

            if not self.valued:
                self.submit_order(
                    self.order_factory.market(option_id, OrderSide.BUY, Quantity.from_int(1)),
                )
            self.valued.add(option_id)

    def on_position_opened(self, event: PositionOpened) -> None:
        greeks = self.calculator.instrument_greeks(
            event.instrument_id,
            flat_interest_rate=0.0,
            flat_dividend_yield=0.0,
        )
        assert greeks is not None
        assert greeks.delta < 0
        assert greeks.multiplier == 100

        for name in ("SBER", "SBER-TQBR"):
            portfolio = self.calculator.portfolio_greeks(
                underlyings=[name],
                flat_interest_rate=0.0,
                flat_dividend_yield=0.0,
            )
            assert portfolio.delta == 100 * greeks.delta
            assert portfolio.gamma == 100 * greeks.gamma

        assert self.calculator.portfolio_greeks(underlyings=["PUT"]).delta == 0
        self.position_checked = True


@pytest.mark.parametrize("runner", ["engine", "node", "stream"])
@pytest.mark.parametrize(
    ("incomplete", "interval", "sampling"),
    [
        (False, None, None),
        (False, 1000, None),
        (True, None, None),
        (False, None, 15_000),
        (False, 1000, 15_000),
    ],
)
@pytest.mark.parametrize("bad_updates", [False, True])
def test_option_chain_trade_replay(
    tmp_path: Path,
    runner: str,
    bad_updates: bool,
    incomplete: bool,
    interval: int | None,
    sampling: int | None,
) -> None:
    """
    Replay the same strategy with a frozen broker catalog and underlying trades.
    """
    rows = [
        _premium_option_listing()
        | {
            "uid": f"option-{strike}",
            "minPriceIncrement": {"nano": 50_000_000 if bad_updates else 10_000_000},
            "ticker": f"PUT{strike}",
            "positionUid": f"position-{strike}",
            "basicAssetPositionUid": SHARE["positionUid"],
            "strikePrice": {"units": str(strike), "currency": "rub"},
            "lastTradeDate": "1970-01-01T00:01:00Z",
        }
        for strike in (270, 280)
    ]
    snapshot = TBankInstrumentProvider.from_listings(
        json.dumps([["share", SHARE], *[["option", row] for row in rows]]),
        100,
    )
    provider = TBankInstrumentProvider.from_snapshot_json(snapshot.snapshot_json())
    instruments = [
        provider.load_reference(
            provider.id_by_uid(row["uid"]),
            json.dumps({"instrument": row}),
            101,
        )
        for row in [SHARE, *rows]
    ]
    equity, low, high = instruments
    sources = {}

    for leg in (low, high):
        window = provider.derivative_trading_window_ns(leg.id)
        assert window is not None
        sources[leg.id] = (provider.derivative_underlying_id(leg.id), window[1])

    assert provider.option_chain_trade_sources([low.id, high.id]) == sources
    with pytest.raises(ValueError, match="duplicate option"):
        provider.option_chain_trade_sources([low.id, high.id, low.id])
    with pytest.raises(ValueError, match="expected an option"):
        provider.option_chain_trade_sources([low.id, equity.id])

    if incomplete:
        del sources[high.id]

    data_engine = DataEngineConfig(
        option_chain_trade_sources=sources,
        option_chain_trade_interval_ms=sampling,
    )

    assert data_engine.option_chain_trade_interval_ms == sampling
    assert data_engine.option_chain_trade_sources == sources
    config = BacktestEngineConfig(bypass_logging=True, run_analysis=False, data_engine=data_engine)
    strategy = _OptionTradeReplay(StrategyConfig())
    strategy.sources = sources
    strategy.valued = set()
    strategy.series = OptionSeriesId("MOEX", "SBER", "RUB", low.expiration_ns)
    strategy.interval = interval
    strategy.seen = []
    second = 1_000_000_000
    observations = [(2, "270.00"), (9, "280.00"), (50, "270.00")]
    quote_times = (1, 3, 10, 40, 51, 60)

    if sampling is not None:
        # The first trade at 2s starts the timer. Samples fall at 17s, 32s and 47s.
        observations = [(2, "270.00"), (7, "270.00"), (9, "280.00"), (45, "270.00")]
        quote_times = (1, 3, 10, 18, 40, 46, 48, 60)

    trades = [
        TradeTick(
            equity.id,
            Price.from_str(price),
            Quantity.from_int(10),
            AggressorSide.BUY,
            TradeId(str(at)),
            at * second - 1,
            at * second,
        )
        for at, price in observations
    ]
    quotes = _option_replay_quotes(low.id, high.id, quote_times, bad_updates)
    fee = MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0))
    rub = Currency.from_str("RUB")

    if runner == "engine":
        engine = BacktestEngine(config)
        try:
            engine.add_venue(
                venue=equity.id.venue,
                oms_type=OmsType.NETTING,
                account_type=AccountType.MARGIN,
                base_currency=rub,
                starting_balances=[Money.from_str("10000 RUB")],
                fee_model=fee,
            )

            for instrument in instruments:
                engine.add_instrument(instrument)
            engine.add_strategy(strategy)
            engine.add_data(trades)
            engine.add_data(quotes)
            engine.run()
        finally:
            engine.dispose()
    else:
        catalog = ParquetDataCatalog(str(tmp_path))
        catalog.write_instruments(instruments)
        catalog.write_trades(trades)
        for leg in (low, high):
            catalog.write_quotes([q for q in quotes if q.instrument_id == leg.id])

        run = BacktestRunConfig(
            venues=[
                BacktestVenueConfig(
                    name="MOEX",
                    oms_type=OmsType.NETTING,
                    account_type=AccountType.MARGIN,
                    base_currency=rub,
                    starting_balances=["10000 RUB"],
                    fee_model=fee,
                ),
            ],
            data=[
                BacktestDataConfig(
                    data_type=kind,
                    catalog=DataCatalogConfig(path=str(tmp_path)),
                    instrument_id=item.id,
                )
                for item in instruments
                for kind in (
                    NautilusDataType.Instrument,
                    NautilusDataType.TradeTick
                    if item.id == equity.id
                    else NautilusDataType.QuoteTick,
                )
            ],
            engine=config,
            start=150,
            end=61 * second,
            chunk_size=1 if runner == "stream" else None,
            raise_exception=True,
            dispose_on_completion=False,
        )

        node = BacktestNode([run])
        try:
            node.build()
            node.add_strategy(run.id, strategy)
            assert len(node.run()) == 1
        finally:
            node.dispose()

    expected = [
        (3 * second, Decimal(270), low.id),
        (10 * second + 1, Decimal(280), high.id),
        (51 * second, Decimal(270), low.id),
    ]

    if sampling is not None:
        expected = [
            (3 * second, Decimal(270), low.id),
            (10 * second, Decimal(270), low.id),
            (18 * second + 1, Decimal(280), high.id),
            (48 * second, Decimal(270), low.id),
        ]

    assert strategy.position_checked is not incomplete
    assert strategy.valued == (set() if incomplete else {low.id, high.id})
    if interval is None:
        assert strategy.seen == ([] if incomplete else expected)
    else:
        _assert_timed_option_changes(strategy.seen, low.id, high.id, sampling, bad_updates)


def _option_replay_quotes(
    low_id: InstrumentId,
    high_id: InstrumentId,
    quote_times: tuple[int, ...],
    bad_updates: bool,
) -> list[QuoteTick]:
    second = 1_000_000_000
    size = Quantity.from_int(1)
    ask_price = Price.from_str("1.05" if bad_updates else "1.01")
    quotes = [
        QuoteTick(leg, Price.from_str("1.00"), ask_price, size, size, ts, ts)
        for at in quote_times
        for offset, leg in enumerate((low_id, high_id))
        for ts in [at * second + offset]
    ]

    if bad_updates:
        # A bad update invalidates the previously buffered leg even on a timer.
        for at, bid, ask in [(4, "1.03", "1.05"), (5, "1.10", "1.05"), (6, "1.00", "1.07")]:
            ts = at * second
            quotes.append(
                QuoteTick(low_id, Price.from_str(bid), Price.from_str(ask), size, size, ts, ts),
            )
        quotes.sort(key=lambda tick: tick.ts_init)
    return quotes


def _assert_timed_option_changes(
    seen: list[tuple[int, Decimal, InstrumentId]],
    low: InstrumentId,
    high: InstrumentId,
    sampling: int | None,
    bad_updates: bool,
) -> None:
    second = 1_000_000_000
    changes = []

    for at, strike, instrument in seen:
        assert 3 * second <= at < 60 * second
        if bad_updates:
            assert not 5 * second <= at < 10 * second
        assert not 39 * second <= at < (50 if sampling is None else 47) * second

        if sampling is not None and 10 * second <= at < 17 * second:
            assert instrument == low

        if not changes or changes[-1] != (strike, instrument):
            changes.append((strike, instrument))
    assert changes == [(Decimal(270), low), (Decimal(280), high), (Decimal(270), low)]


@pytest.mark.parametrize("interval", [None, 1000])
def test_fixed_option_chain_checks_quote_window_without_spot_trades(interval: int | None) -> None:
    """
    Expire buffered premiums at the trading cutoff even without a new trade.
    """
    option = _premium_option_listing() | {
        "uid": "option",
        "firstTradeDate": "1970-01-01T00:00:02Z",
        "minPriceIncrement": {"nano": 50_000_000},
        "positionUid": "option-position",
        "basicAssetPositionUid": SHARE["positionUid"],
        "lastTradeDate": "1970-01-01T00:00:10Z",
    }
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["share", SHARE], ["option", option]]),
        100,
    )
    spot, leg = (
        provider.load_reference(
            provider.id_by_uid(row["uid"]),
            json.dumps({"instrument": row}),
            101,
        )
        for row in [SHARE, option]
    )
    sources = provider.option_chain_trade_sources([leg.id])

    second = 1_000_000_000

    config = DataEngineConfig(
        option_chain_trade_sources=sources,
        option_chain_max_age_ns=2 * second,
    )

    series = OptionSeriesId("MOEX", "SBER", "RUB", leg.expiration_ns)
    seen: list[tuple[int, int]] = []
    strike = Price.from_str("270")

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_option_chain(series, StrikeRange.fixed([strike]), interval)

        def on_option_chain(self, chain: OptionChainSlice) -> None:
            data = chain.get_put(strike)
            assert data is not None
            assert data.quote is not None
            seen.append((chain.ts_init, data.quote.ts_event))

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, data_engine=config))
    try:
        engine.add_venue(
            venue=spot.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(spot)
        engine.add_instrument(leg)
        engine.add_strategy(Reader(StrategyConfig()))
        size = Quantity.from_int(1)
        engine.add_data(
            [
                QuoteTick(
                    leg.id,
                    Price.from_str("1.03" if event == 7 else "1.00"),
                    Price.from_str("1.05"),
                    size,
                    size,
                    event * second,
                    received * second,
                )
                for event, received in [(1, 1), (2, 2), (3, 6), (7, 7), (8, 8), (9, 10), (12, 12)]
            ],
        )
        engine.run()
    finally:
        engine.dispose()

    assert {event for _, event in seen} == {2 * second, 8 * second}
    assert all(at < 10 * second and at - event <= 2 * second for at, event in seen)


@pytest.mark.parametrize("interval", [None, 1000])
@pytest.mark.parametrize(
    "mode",
    ["match", "outside", "missing_rate", "missing_source", "adjusted", "at_limit", "past_limit"],
)
def test_option_chain_local_delta(mode: str, interval: int | None) -> None:
    """
    Compare per-unit chain sensitivities with the native calculator during replay.
    """
    option = _premium_option_listing() | {
        "uid": "option",
        "positionUid": "option-position",
        "basicAssetPositionUid": SHARE["positionUid"],
        "lastTradeDate": "1970-01-01T00:01:00Z",
    }
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["share", SHARE], ["option", option]]),
        100,
    )
    spot, leg = (
        provider.load_reference(
            provider.id_by_uid(row["uid"]),
            json.dumps({"instrument": row}),
            101,
        )
        for row in [SHARE, option]
    )
    sources = provider.option_chain_trade_sources([leg.id])

    limit = {"at_limit": 4_000_000_000, "past_limit": 3_999_999_999}.get(mode)

    config = DataEngineConfig(
        option_chain_max_age_ns=limit,
        option_chain_trade_sources={} if mode == "missing_source" else sources,
    )

    assert config.option_chain_max_age_ns == limit

    series = OptionSeriesId("MOEX", "SBER", "RUB", leg.expiration_ns)
    seen: list[int] = []

    class Reader(Strategy):
        def on_start(self) -> None:
            params: dict[str, object] = {"moex_interest_rate": 0.01}
            if mode != "missing_rate":
                params["moex_dividend_yield"] = 0.01

            if mode == "adjusted":
                params["greeks_convention"] = "PRICE_ADJUSTED"
            target = 0.1 if mode == "outside" else 0.5
            self.subscribe_option_chain(
                series,
                StrikeRange.delta(target, 0.02),
                interval,
                params=params,
            )

        def on_option_chain(self, chain: OptionChainSlice) -> None:
            strike = chain.atm_strike
            assert strike is not None
            data = chain.get_put(strike)
            assert data is not None
            greeks = data.greeks
            assert greeks is not None
            assert greeks.instrument_id == leg.id
            assert greeks.underlying_price == 270.0
            assert greeks.ts_init == greeks.ts_event == chain.ts_init
            assert greeks.bid_iv is None
            assert greeks.ask_iv is None

            calculator = GreeksCalculator(
                self.cache,
                self.clock,
                option_chain_trade_sources=sources,
                option_chain_max_age_ns=limit,
            )

            expected = calculator.instrument_greeks(
                leg.id,
                flat_interest_rate=0.01,
                flat_dividend_yield=0.01,
            )
            assert expected is not None
            assert greeks.delta == pytest.approx(expected.delta)
            assert greeks.gamma == pytest.approx(expected.gamma)
            assert greeks.mark_iv == pytest.approx(expected.vol)

            if limit is not None:
                age = chain.ts_init - second
                with pytest.raises(ValueError, match="invalid or stale underlying trade"):
                    GreeksCalculator(
                        self.cache,
                        self.clock,
                        option_chain_trade_sources=sources,
                        option_chain_max_age_ns=age - 1,
                    ).instrument_greeks(leg.id, use_cached_greeks=True)
            seen.append(chain.ts_init)

    second = 1_000_000_000
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, data_engine=config))
    try:
        engine.add_venue(
            venue=spot.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(spot)
        engine.add_instrument(leg)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data(
            [
                TradeTick(
                    spot.id,
                    Price.from_str("270.00"),
                    Quantity.from_int(10),
                    AggressorSide.BUY,
                    TradeId("trade"),
                    second,
                    second,
                ),
            ],
        )
        size = Quantity.from_int(1)
        engine.add_data(
            [
                QuoteTick(leg.id, Price.from_str("1.00"), Price.from_str("1.02"), size, size, t, t)
                for t in (2 * second, 5 * second, 40 * second)
            ],
        )
        engine.run()
    finally:
        engine.dispose()

    if limit is not None:
        assert seen
        assert all(t - second <= limit for t in seen)
        assert (5 * second in seen) == (mode == "at_limit")
        return

    assert bool(seen) == (mode == "match")
    assert all(2 * second <= t <= 31 * second for t in seen)


def test_option_chain_replay_rejects_zero_age() -> None:
    """
    Require a positive replay freshness limit.
    """
    with pytest.raises(ValueError, match="option_chain_max_age_ns must be positive"):
        DataEngineConfig(option_chain_max_age_ns=0)


def test_option_chain_trade_replay_rejects_zero_sampling_interval() -> None:
    """
    Reject a zero interval before installing a virtual timer.
    """
    with pytest.raises(ValueError, match="option_chain_trade_interval_ms must be positive"):
        DataEngineConfig(option_chain_trade_interval_ms=0)


def test_derivative_trading_window_keeps_original_contract_after_restart() -> None:
    """
    Reject revised trading cutoffs and underlying identities after restart.
    """
    row = _premium_option_listing() | {
        "lastTradeDate": "1970-01-01T00:00:00.000000900Z",
        "basicAssetPositionUid": "original",
    }

    source = TBankInstrumentProvider.from_listings(json.dumps([["option", row]]), 100)
    instrument = source.mappings[0][0]
    catalog = TBankInstrumentProvider.from_catalogs([(source, [instrument])])
    saved = catalog.snapshot_json()
    restored = TBankInstrumentProvider.from_snapshot_json(saved)
    expected = (1, 900, 31_536_000_000_000_000)
    assert source.derivative_trading_window_ns(instrument) == expected
    assert restored.derivative_trading_window_ns(instrument) == expected
    same = row | {"lastTradeDate": "1970-01-01T03:00:00.000000900+03:00"}
    assert (
        restored.load_reference(instrument, json.dumps({"instrument": same}), 101).id == instrument
    )

    for change in (
        {"lastTradeDate": "1970-01-01T00:00:00.000000901Z"},
        {"basicAssetPositionUid": "other"},
        {"direction": "OPTION_DIRECTION_CALL"},
        {"strikePrice": {"units": "271", "currency": "rub"}},
    ):
        with pytest.raises(ValueError, match="catalog listing"):
            restored.load_reference(instrument, json.dumps({"instrument": row | change}), 101)

    del row["lastTradeDate"]
    with pytest.raises(ValueError, match="catalog listing"):
        restored.load_reference(instrument, json.dumps({"instrument": row}), 101)
    assert restored.snapshot_json() == saved
    partial = TBankInstrumentProvider.from_listings(json.dumps([["option", row]]), 100)
    assert partial.derivative_trading_window_ns(instrument) is None
    with pytest.raises(ValueError, match="unconfigured T-Bank instrument"):
        restored.derivative_trading_window_ns(InstrumentId.from_str("OTHER.MOEX"))

    shares, (share,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    assert shares.derivative_trading_window_ns(share.id) is None


@pytest.mark.parametrize("last", ["1970-01-01T00:00:00.000000001Z", "invalid"])
def test_derivative_trading_window_rejects_invalid_end(last: str) -> None:
    """
    Refuse invalid final trading times even if expiration is known.
    """
    row = _future_listing("TYPE_SECURITY", "SBER") | {"lastTradeDate": last}
    with pytest.raises(ValueError, match=r"invalid derivative trading lifetime|parse|timestamp"):
        TBankInstrumentProvider.from_listings(json.dumps([["future", row]]), 100)


def test_option_last_trade_blocks_late_fill_and_new_order() -> None:
    """
    Preserve series expiry while enforcing the earlier cutoff at receipt.
    """
    row = _premium_option_listing() | {"lastTradeDate": "1970-01-01T00:00:00.000000900Z"}
    provider = TBankInstrumentProvider.from_listings(json.dumps([["option", row]]), 100)
    key = provider.mappings[0][0]
    contract = provider.load_reference(key, json.dumps({"instrument": row}), 100)
    assert contract.expiration_ns > 900
    size = Quantity.from_int(1)
    limit = Price.from_str("1.00")
    above = Price.from_str("2.00")
    checks = []
    accepted = []
    denied = []
    fills = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(key)

        def on_quote(self, quote: QuoteTick) -> None:
            order = self.order_factory.limit(key, OrderSide.BUY, size, limit)
            checks.append(self.cache.can_release_order(order, cutoff_ns=quote.ts_init))
            self.submit_order(order)

        def on_order_accepted(self, event) -> None:
            accepted.append(event.ts_init)

        def on_order_denied(self, event) -> None:
            denied.append(event.ts_init)

        def on_order_filled(self, event) -> None:
            fills.append(event.ts_init)

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=key.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(contract)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data(
            [
                QuoteTick(key, above, above, size, size, 898, 898),
                QuoteTick(key, limit, limit, size, size, 899, 900),
                QuoteTick(key, limit, limit, size, size, 900, 901),
            ],
        )
        engine.run()
    finally:
        engine.dispose()

    assert checks == [True, False]
    assert accepted == [898]
    assert denied == [900]
    assert fills == []


@pytest.mark.parametrize("active", [False, True])
def test_option_description_verifies_board_history_and_broker_clocks(active: bool) -> None:
    """
    Distinguish board coverage from contract expiry and current tradability.
    """
    row = _premium_option_listing() | {
        "firstTradeDate": "2026-01-01T07:00:00Z",
        "lastTradeDate": "2026-12-31T12:00:00Z",
        "expirationDate": "2027-01-01T00:00:00Z",
    }
    at = int(datetime(2026, 1, 6, tzinfo=UTC).timestamp()) * 1_000_000_000
    provider = TBankInstrumentProvider.from_listings(json.dumps([["option", row]]), at)
    first = "2026-01-01"
    last = "2026-01-03"

    fields = {
        "SECID": "OPT",
        "GROUP": "futures_options",
        "TYPE": "option_on_shares",
        "EXECTYPE": "\u0415\u0432\u0440\u043e\u043f\u0435\u0439\u0441\u043a\u0438\u0439",
        "MARGINSTYLE": "\u041f\u0440\u0435\u043c\u0438\u0430\u043b\u044c\u043d\u044b\u0439",
        "SETTLETYPE": "\u0420\u0430\u0441\u0447\u0435\u0442\u043d\u044b\u0439",
        "FACEUNIT": "RUB",
        "UNDERLYINGASSET": "SBER",
        "LOTSIZE": "100",
        "OPTIONTYPE": "P",
        "STRIKE": "270",
        "FRSTTRADE": first,
        "LSTTRADE": "2026-12-31",
        "LSTDELDATE": "2026-12-31",
        "EXPIRATION_TIME": "15:00:00",
    }

    names = "name title value type sort_order is_hidden precision"
    boards = (
        "secid boardid title board_group_id market_id market engine_id engine is_traded "
        "decimals history_from history_till listed_from listed_till is_primary currencyid unit"
    )
    board = ["OPT", "ROPD", None, 35, 24, "options", 4, "futures", int(active), 2]

    def card(**changes: str) -> MoexOptionDescription:
        values = (fields | changes).items()

        page = {
            "description": {
                "columns": names.split(),
                "data": [[k, None, v, None, None, None, None] for k, v in values],
            },
            "boards": {
                "columns": boards.split(),
                "data": [[*board, first, last, first, last, 1, None, "P"]],
            },
        }

        return MoexOptionDescription.from_response(json.dumps(page).encode(), at + 2, "OPT")

    verify = provider.verify_option_description
    observed = card()
    assert verify(observed, at + 2, 2) is active
    with pytest.raises(ValueError, match="unavailable"):
        verify(observed, at + 1, 2)
    with pytest.raises(ValueError, match="stale"):
        verify(observed, at + 3, 2)

    for conflict in ({"STRIKE": "280"}, {"LOTSIZE": "1"}, {"EXPIRATION_TIME": "14:00:00"}):
        with pytest.raises(ValueError, match="conflicts"):
            verify(card(**conflict), at + 2, 2)

    columns = "BOARDID SECID TRADEDATE SETTLEPRICE THEOR_PRICE OPENPOSITION CLOSE VOLUME NUMTRADES"

    for day in (last, "2026-01-04"):
        raw = {
            "history": {
                "columns": columns.split(),
                "data": [["ROPD", "OPT", day, 3, 4, 10, 0, 0, 0]],
            },
            "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 1, 100]]},
        }

        history = MoexOptionHistory.from_response(json.dumps(raw).encode(), at, "OPT", day, day)
        if day == last:
            (result,) = history.observations_for(observed, at + 2)
            assert result.ts_init == result.ts_event == at + 2
        else:
            with pytest.raises(ValueError, match="ROPD history"):
                history.observations_for(observed, at + 2)


def test_confirmed_option_checks_ropd_contract_and_multiplier(tmp_path: Path) -> None:
    """
    Match both reference clocks and the monetary tick before replay.
    """
    listing = _premium_option_listing() | {"lastTradeDate": "1970-12-31T12:00:00Z"}
    provider = TBankInstrumentProvider.from_listings(json.dumps([["option", listing]]), 100)
    provider = TBankInstrumentProvider.from_snapshot_json(provider.snapshot_json())

    def snapshot(**changes: object) -> MoexContractSnapshot:
        fields = {
            "SECID": "OPT",
            "BOARDID": "ROPD",
            "MINSTEP": 0.01,
            "STEPPRICE": 1,
            "LASTTRADEDATE": "1970-12-31",
            "LASTDELDATE": "1971-01-01",
            "IMTIME": None,
            "IMNP": None,
            "IMP": None,
            "IMBUY": None,
            "STRIKE": 270,
            "OPTIONTYPE": "P",
            "UNDERLYINGASSET": "SBER",
        }

        data = [[changes.get(name, fields[name]) for name in fields]]
        body = json.dumps({"securities": {"columns": list(fields), "data": data}})
        return MoexContractSnapshot.from_response(body.encode(), 110, "ROPD", "OPT")

    observed = snapshot()
    load = provider.load_confirmed_option
    contract = load(observed, 120, 20)
    assert contract.ts_init == 120
    assert contract.multiplier.as_decimal() == 100
    assert contract.info["moex_ropd_source_sha256"] == observed.source_sha256
    assert contract.info["moex_ropd_step_price"] == "1"
    window = provider.derivative_trading_window_ns(contract.id)
    assert window is not None
    assert contract.info["moex_last_trade_ns"] == window[1] < window[2]
    assert contract.expiration_ns == window[2]
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([contract])
    (stored,) = catalog.instruments([str(contract.id)])
    assert stored.info == contract.info

    for at in (109, 121):
        with pytest.raises(ValueError, match="stale or invalid ROPD"):
            load(observed, at, 20)

    for change in [
        {"STEPPRICE": 0.01},
        {"MINSTEP": 0.02},
        {"STRIKE": 271},
        {"UNDERLYINGASSET": "SBERP"},
        {"OPTIONTYPE": "C"},
        {"LASTTRADEDATE": "1970-12-30"},
    ]:
        with pytest.raises(ValueError, match="ROPD"):
            load(snapshot(**change), 120, 20)


def test_option_premium_terms_preserve_dates_and_apply_multiplier_once() -> None:
    """
    Keep native option quantities when deriving the monetary tick.
    """
    option = _premium_option_listing()
    provider = TBankInstrumentProvider.from_listings(json.dumps([["option", option]]), 100)
    restored = TBankInstrumentProvider.from_snapshot_json(provider.snapshot_json())
    assert restored.option_premium_terms_json == provider.option_premium_terms_json
    (publication,) = json.loads(provider.option_premium_terms_json)
    assert publication["id"] == option["uid"]
    assert int(publication["available_at"]) == 100
    assert int(publication["effective_from"]) == 100
    money = publication["money"]
    assert Decimal(money["lot_size"]) == 1
    assert Decimal(money["price_increment"]) == Decimal("0.01")
    assert Decimal(money["quotation"]["Points"]["tick_value"]) == 1
    shares = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    assert json.loads(shares.option_premium_terms_json) == []


@pytest.mark.parametrize("multiplier", [1, 10, 100, 10_000])
def test_option_premium_terms_value_open_position_and_close_in_engine_and_node(
    multiplier: int,
) -> None:
    """
    Apply the contract multiplier once and charge each commission once.
    """
    option = _premium_option_listing() | {"basicAssetSize": {"units": str(multiplier)}}
    provider = TBankInstrumentProvider.from_listings(json.dumps([["option", option]]), 100)
    terms = json.loads(provider.option_premium_terms_json)
    instrument_id = str(provider.mappings[0][0])
    scope = {"dataset": "premium", "environment": "backtest", "account": "MOEX-001"}
    actions = []
    samples = []

    for seq, delta, price in [(1, "2", "1"), (2, "-2", "2")]:
        at = 100 + seq * 1_000_000_000

        fill = {
            "position_id": "option-cycle",
            "instrument": instrument_id,
            "terms_id": option["uid"],
            "treatment": "PremiumOption",
            "trade_id": str(seq),
            "delta": delta,
            "price": price,
            "accrued_per_bond": None,
            "commission": {"currency": "RUB", "amount_nanos": 10_000_000},
        }

        event = {
            "scope": scope,
            "event_id": str(seq),
            "source_sha256": "b" * 64,
            "effective_at": at,
            "available_at": at,
            "sequence": seq,
            "expected_revision": seq - 1,
            "action": {"Fill": fill},
        }

        actions.append({"financial": event})

        mark = {
            "instrument": instrument_id,
            "terms_id": option["uid"],
            "source_sha256": "c" * 64,
            "observed_at": at,
            "available_at": at,
            "price": "2",
            "formula": "PriceDifferenceCurrentPointValue",
        }

        samples.append({"at": at, "marks": [{"other": mark}] if seq == 1 else []})

    replay = json.dumps(
        {
            "schema": "nautilus-historical-mixed-replay/v1",
            "venue": "MOEX",
            "dataset": "premium",
            "opening_cash_nanos": "100000000000000",
            "terms": terms,
            "actions": actions,
            "samples": samples,
            "max_mark_age_ns": 0,
        },
    )
    end = 2_000_000_100
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_historical_mixed_replay_json(replay)
        engine.run(start=100, end=end)
        report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
        assert report["complete"]
        assert int(report["samples"][1]["premium_option_value_nanos"]) == multiplier * 4 * 10**9
        assert int(report["performance"]["pnl_nanos"]) == multiplier * 2 * 10**9 - 20_000_000
        pnl = engine.portfolio.statistics().pnls["RUB"]["PnL (total)"]
        assert Decimal(str(pnl)) == multiplier * 2 - Decimal("0.02")
    finally:
        engine.dispose()

    config = BacktestRunConfig(
        venues=[],
        data=[],
        start=100,
        end=end,
        raise_exception=True,
        historical_mixed=replay,
    )

    node = BacktestNode([config])
    try:
        (result,) = node.run()
        assert json.loads(result.summary["mixed_run_reports_json"])["accounts"][0] == report
    finally:
        node.dispose()


@pytest.mark.parametrize(
    ("action", "price", "cash"),
    [("Exercise", "267", 15), ("Lapse", "271", 0)],
)
@pytest.mark.parametrize("mixed", [False, True])
def test_posted_option_cash_uses_provider_terms_once(
    action: str,
    price: str,
    cash: int,
    mixed: bool,
) -> None:
    """
    Distinguish an explicit zero payout from missing settlement evidence.
    """
    option = _premium_option_listing() | {"basicAssetSize": {"units": "5"}}
    provider = TBankInstrumentProvider.from_listings(json.dumps([["option", option]]), 100)
    terms = json.loads(provider.option_premium_terms_json)
    instrument = provider.mappings[0][0]
    expiry = 31_536_000_000_000_000

    identity = {"position_id": "put", "instrument": str(instrument), "terms_id": option["uid"]}

    fill = {
        **identity,
        "id": "open",
        "source_sha256": "b" * 64,
        "at": expiry - 1,
        "cutoff": expiry,
        "treatment": "PremiumOption",
        "delta": "1",
        "price": "1",
        "commission": {"currency": "RUB", "amount_nanos": 1_000_000_000},
    }

    contract = {
        "kind": "Put",
        "style": "European",
        "action": action,
        "decision_at": expiry,
        "cutoff": expiry,
        "strike": option["strikePrice"]["units"],
        "settlement_price": price,
        "units_per_contract": option["basicAssetSize"]["units"],
        "underlying_point_value": "1",
        "exercise_fee_per_contract": "0",
    }

    settlement = {
        "at": expiry,
        "available_at": expiry,
        "source_sha256": terms[0]["source_sha256"],
        "instruction": {
            **identity,
            "authorization_id": "exchange",
            "settlement_at": expiry,
            "mode": "Cash",
            "settlement_fee_per_contract": "2",
            "contract": {"Option": contract},
            "delivery": None,
        },
    }

    replay = {
        "venue": "MOEX",
        "dataset": "put-settlement",
        "opening_cash_nanos": "1000000000000",
        "terms": terms,
    }

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        if mixed:
            trade = {
                **identity,
                "treatment": fill["treatment"],
                "trade_id": fill["id"],
                "delta": fill["delta"],
                "price": fill["price"],
                "commission": fill["commission"],
                "accrued_per_bond": None,
            }

            event = {
                "scope": {
                    "dataset": replay["dataset"],
                    "environment": "backtest",
                    "account": "MOEX-001",
                },
                "event_id": "open",
                "source_sha256": fill["source_sha256"],
                "effective_at": fill["at"],
                "available_at": fill["at"],
                "sequence": 1,
                "expected_revision": 0,
                "action": {"Fill": trade},
            }

            replay.update(
                schema="nautilus-historical-mixed-replay/v1",
                actions=[{"financial": event}, {"settle_derivative": settlement}],
                samples=[{"at": expiry + 1, "marks": []}],
                max_mark_age_ns=0,
            )
            engine.add_historical_mixed_replay_json(json.dumps(replay))
        else:
            replay.update(
                schema="nautilus-historical-futures-replay/v1",
                fills=[],
                sessions=[],
                option_fills=[fill],
                option_settlements=[settlement],
            )
            engine.add_historical_futures_replay_json(json.dumps(replay))

        engine.run(start=expiry - 2, end=expiry + 1)
        account = AccountId("MOEX-001")
        rub = Currency.from_str("RUB")
        assert engine.portfolio.posted_option_cash(account, instrument) == (rub, cash * 10**9)
        assert (
            engine.portfolio.posted_option_cash(account, InstrumentId.from_str("OTHER.MOEX"))
            is None
        )
        assert engine.portfolio.posted_variation_margin(account, instrument) is None
        wallet = engine.portfolio.account(account_id=account).last_event.balances[0]
        assert wallet.total == Money(1_000 - 5 - 1 - 2 + cash, rub)
    finally:
        engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["production", "sandbox"])
async def test_derivative_preview_validates_batch_before_io(environment: str) -> None:
    """
    Reject malformed batch requests before reading the account.
    """
    client = TBankHistoryClient(environment, "test-token")
    option = _premium_option_listing()
    provider = TBankInstrumentProvider.from_listings(json.dumps([["option", option]]), 100)
    instrument_id = provider.mappings[0][0]
    price = Price.from_str("1.00")
    request = (instrument_id, OrderSide.BUY, 1, price)
    preview = client.preview_derivative_orders

    with pytest.raises(RuntimeError, match="empty derivative preview"):
        await preview(provider, "account", [])
    with pytest.raises(RuntimeError, match="duplicate snapshot instrument"):
        await preview(provider, "account", [request, request])
    with pytest.raises(RuntimeError, match="1 to 16"):
        await preview(provider, "account", [request] * 17)
    with pytest.raises(RuntimeError, match="invalid derivative lot count"):
        await preview(provider, "account", [(instrument_id, OrderSide.BUY, 0, price)])
    with pytest.raises(RuntimeError, match="invalid option price"):
        await preview(provider, "account", [(instrument_id, OrderSide.BUY, 1, Price.from_str("0"))])

    for age in (0, 120_000_000_001):
        with pytest.raises(RuntimeError, match="invalid derivative preview age"):
            await preview(provider, "account", [request], max_age_ns=age)
    shares = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    with pytest.raises(RuntimeError, match="expected a future or option"):
        await preview(shares, "account", [(shares.mappings[0][0], OrderSide.BUY, 1, price)])


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["production", "sandbox"])
async def test_native_derivative_preview_checks_identity_before_io(environment: str) -> None:
    """
    Accept independent DAY purchases and reject ambiguous batches before broker reads.
    """
    client = TBankHistoryClient(environment, "test-token")
    future = _future_listing("TYPE_SECURITY", "SBER")
    future.update(uid="future-uid", positionUid="future-position", figi="future-figi")
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["option", _premium_option_listing()], ["future", future]]),
        100,
    )
    instrument = provider.mappings[0][0]
    other = provider.mappings[1][0]

    def limit(
        name: str,
        tif: TimeInForce = TimeInForce.DAY,
        key: InstrumentId = instrument,
    ) -> OrderInitialized:
        return LimitOrder(
            trader_id=TraderId("TESTER-042"),
            strategy_id=StrategyId("TEST-001"),
            instrument_id=key,
            client_order_id=ClientOrderId(name),
            order_side=OrderSide.BUY,
            quantity=Quantity.from_int(1),
            price=Price.from_str("1"),
            time_in_force=tif,
            post_only=False,
            reduce_only=False,
            quote_quantity=False,
            init_id=UUID4(),
            ts_init=1,
        ).init_event

    preview = client.preview_derivative_limits
    first = limit("first")
    second = limit("second")
    ioc = limit("exit", TimeInForce.IOC)
    with pytest.raises(RuntimeError, match="empty native derivative preview"):
        await preview(provider, "account", [])
    with pytest.raises(RuntimeError, match="expected DAY or IOC"):
        await preview(provider, "account", [limit("gtc", TimeInForce.GTC)])
    with pytest.raises(RuntimeError, match="duplicate"):
        await preview(provider, "account", [first, limit("first")])
    with pytest.raises(RuntimeError, match="duplicate"):
        await preview(provider, "account", [ioc, limit("other", TimeInForce.IOC)])
    with pytest.raises(RuntimeError, match="expected independent derivative DAY"):
        await preview(provider, "account", [first, limit("mixed", TimeInForce.IOC, other)])

    for orders in ([first, second], [ioc]):
        with pytest.raises(RuntimeError, match="invalid derivative preview age"):
            await preview(provider, "account", orders, max_age_ns=0)


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["production", "sandbox"])
async def test_active_derivative_order_reports_validate_budget_and_family(environment: str) -> None:
    """
    Reject unrelated listings and invalid observation budgets before broker I/O.
    """
    client = TBankHistoryClient(environment, "test-token")
    shares = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)

    for age in (0, 120_000_000_001):
        with pytest.raises(RuntimeError, match="invalid active order age"):
            await client.active_derivative_order_reports(shares, "account", max_age_ns=age)
        with pytest.raises(RuntimeError, match="invalid active order age"):
            await client.active_derivative_execution_snapshot(shares, "account", max_age_ns=age)
    with pytest.raises(RuntimeError, match="expected derivatives"):
        await client.active_derivative_execution_snapshot(shares, "account")
    with pytest.raises(RuntimeError, match="expected derivatives"):
        await client.active_derivative_order_reports(shares, "account")


@pytest.mark.asyncio
async def test_active_derivative_reports_reject_foreign_journal(tmp_path: Path) -> None:
    """
    Reject mismatched environments and accounts without changing the order journal.
    """
    path = tmp_path / "orders.jsonl"
    TBankSandboxExecutionClientConfig("demo", "test-token", path, [], "[]").create_journal()
    journal = TBankOrderJournal(path, "demo")
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["option", _premium_option_listing()]]),
        100,
    )
    original = path.read_bytes()

    for environment, account in [("sandbox", "other"), ("production", "demo")]:
        client = TBankHistoryClient(environment, "test-token")
        with pytest.raises(RuntimeError, match="journal account or environment mismatch"):
            await client.active_derivative_order_reports(provider, account, journal=journal)
        with pytest.raises(RuntimeError, match="journal account or environment mismatch"):
            await client.active_derivative_execution_snapshot(provider, account, journal=journal)
    assert path.read_bytes() == original


@pytest.mark.asyncio
async def test_cash_order_price_checks_family_lots_and_budget_before_io() -> None:
    """
    Reject unrelated contracts, overflowing quantities and unbounded cash quotes.
    """
    client = TBankHistoryClient("sandbox", "test-token")
    shares = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    request = (shares, "account", shares.mappings[0][0], OrderSide.BUY)
    price = Price.from_str("101.00")

    for lots in (-1, 0, 2**63 - 1):
        with pytest.raises(RuntimeError, match="invalid cash price or lot count"):
            await client.cash_order_price(*request, lots, price)
    with pytest.raises(RuntimeError, match="invalid cash price or lot count"):
        await client.cash_order_price(*request, 1, Price.from_str("0.00"))

    for age in (0, 120_000_000_001):
        with pytest.raises(RuntimeError, match="bounded observation budget"):
            await client.cash_order_price(*request, 1, price, max_age_ns=age)
    option = _premium_option_listing()
    other = TBankInstrumentProvider.from_listings(json.dumps([["option", option]]), 100)
    with pytest.raises(RuntimeError, match="expected a cash security"):
        await client.cash_order_price(
            other,
            "account",
            other.mappings[0][0],
            OrderSide.SELL,
            1,
            price,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["sandbox", "production"])
async def test_preview_cash_order_requires_valid_order_and_full_spot_scope(
    environment: str,
) -> None:
    """
    Reject malformed or ambiguous funded previews before any account request.
    """
    client = TBankHistoryClient(environment, "test-token")
    shares, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    instrument_id = shares.mappings[0][0]
    price = Price.from_str("101.00")
    request = (shares, "account", instrument_id, OrderSide.BUY)

    for lots in (-1, 0, 2**63 - 1):
        with pytest.raises(RuntimeError, match="invalid cash price or lot count"):
            await client.preview_cash_order(*request, lots, price)

    for age in (0, 120_000_000_001):
        with pytest.raises(RuntimeError, match="bounded observation budget"):
            await client.preview_cash_order(*request, 1, price, max_age_ns=age)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.preview_cash_order(shares, "../other", instrument_id, OrderSide.SELL, 1, price)
    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    ambiguous, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE, other]), 100)
    with pytest.raises(RuntimeError, match="ambiguous position UID"):
        await client.preview_cash_order(
            ambiguous,
            "account",
            instrument_id,
            OrderSide.SELL,
            1,
            price,
        )
    mixed = TBankInstrumentProvider.from_listings(
        json.dumps([["share", SHARE], ["currency", currency_listing("cny", 1)]]),
        100,
    )
    with pytest.raises(RuntimeError, match="expected shares, funds or bonds"):
        await client.preview_cash_order(mixed, "account", instrument_id, OrderSide.BUY, 1, price)


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["sandbox", "production"])
async def test_preview_cash_orders_checks_every_leg_before_io(environment: str) -> None:
    """
    Reject duplicate title, invalid later limits and incomplete exposure caps.
    """
    client = TBankHistoryClient(environment, "test-token")
    second = SHARE | {
        "ticker": "GAZP",
        "uid": "second",
        "positionUid": "other-position",
        "isin": "RU0007661625",
    }
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE, second]), 100)
    first, last = (row[0] for row in provider.mappings)
    price = Price.from_str("101.00")
    buy = (first, OrderSide.BUY, 1, price)
    sale = (first, OrderSide.SELL, 1, price)

    for requests in ([], [buy] * 17):
        with pytest.raises(RuntimeError, match="expected 1 to 16 cash limits"):
            await client.preview_cash_orders(provider, "account", requests)

    with pytest.raises(RuntimeError, match="duplicate snapshot"):
        await client.preview_cash_orders(provider, "account", [buy, sale])

    for lots in (-1, 0, 2**63 - 1):
        invalid = (last, OrderSide.SELL, lots, price)
        with pytest.raises(RuntimeError, match="invalid cash price or lot count"):
            await client.preview_cash_orders(provider, "account", [buy, invalid])

    with pytest.raises(ValueError, match="invalid production cash exposure limits"):
        await client.preview_cash_orders(provider, "account", [buy], exposure_limits_json="{}")
    limits = {"max_purchase_rub_nanos": 1, "max_gross_exposure_rub_nanos": 0}
    with pytest.raises(RuntimeError, match="nonpositive production cash exposure"):
        await client.preview_cash_orders(
            provider,
            "account",
            [buy],
            exposure_limits_json=json.dumps(limits),
        )


@pytest.mark.asyncio
async def test_preview_cash_orders_requires_matching_daily_profile_before_io() -> None:
    """
    Reject malformed or misplaced risk limits before contacting the broker.
    """
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    instrument = provider.mappings[0][0]
    requests = [(instrument, OrderSide.BUY, 1, Price.from_str("101.00"))]
    client = TBankHistoryClient("production", "test-token")
    sandbox = TBankHistoryClient("sandbox", "test-token")
    limits = json.dumps({"max_purchase_rub_nanos": 1, "max_gross_exposure_rub_nanos": 2})
    profile = json.dumps(
        {
            "broker_account": "test",
            "strategy_id": "TEST-001",
            "day_start_secs": 75600,
            "opening_equity_rub_nanos": 1000,
            "max_daily_loss_rub_nanos": 100,
            "limits": {str(instrument): {"max_order_units": 10, "max_position_units": 10}},
        },
    )
    with pytest.raises(ValueError, match="invalid production cash profile"):
        await client.preview_cash_orders(provider, "test", requests, risk_profile_json="{}")
    with pytest.raises(ValueError, match="profile preview requires exposure limits"):
        await client.preview_cash_orders(provider, "test", requests, risk_profile_json=profile)
    params = {"risk_profile_json": profile, "exposure_limits_json": limits}
    with pytest.raises(ValueError, match="broker reports require a daily profile"):
        await client.preview_cash_orders(provider, "test", requests, broker_report_tasks=[])
    with pytest.raises(RuntimeError, match="invalid broker report task count"):
        await client.preview_cash_orders(
            provider,
            "test",
            requests,
            broker_report_tasks=[],
            **params,
        )
    with pytest.raises(ValueError, match="invalid broker report task descriptor"):
        await client.preview_cash_orders(
            provider,
            "test",
            requests,
            broker_report_tasks=["{}"],
            **params,
        )
    with pytest.raises(RuntimeError, match="production endpoint required"):
        await sandbox.preview_cash_orders(provider, "test", requests, **params)
    with pytest.raises(RuntimeError, match="invalid production cash risk scope"):
        await client.preview_cash_orders(provider, "other", requests, **params)
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await client.preview_cash_orders(provider, "test", requests, **params)


@pytest.mark.asyncio
async def test_option_premium_checks_family_lots_and_budget_before_io() -> None:
    """
    Reject unrelated contracts and invalid option requests before I/O.
    """
    client = TBankHistoryClient("sandbox", "test-token")
    future = _future_listing("TYPE_SECURITY", "SBER")
    option = _premium_option_listing()
    price = Price.from_str("1.00")
    provider = TBankInstrumentProvider.from_listings(json.dumps([["option", option]]), 100)
    request = (provider, "account", provider.mappings[0][0], OrderSide.BUY)
    with pytest.raises(RuntimeError, match="invalid option lot count"):
        await client.option_order_premium(*request, 0, price)
    with pytest.raises(RuntimeError, match="bounded observation budget"):
        await client.option_order_premium(*request, 1, price, max_age_ns=0)
    other = TBankInstrumentProvider.from_listings(json.dumps([["future", future]]), 100)
    with pytest.raises(RuntimeError, match="expected an option premium"):
        await client.option_order_premium(
            other,
            "account",
            other.mappings[0][0],
            OrderSide.SELL,
            1,
            price,
        )


@pytest.mark.asyncio
async def test_futures_order_margin_validates_contract_and_budget_before_io() -> None:
    """
    Reject invalid futures margin requests before network access.
    """
    client = TBankHistoryClient("sandbox", "test-token")
    future = _future_listing("TYPE_SECURITY", "SBER")
    provider = TBankInstrumentProvider.from_listings(json.dumps([["future", future]]), 100)
    instrument_id = provider.mappings[0][0]
    price = Price.from_str("100.00")
    request = (provider, "account", instrument_id, OrderSide.BUY, 2, price)

    for age in (0, 120_000_000_001):
        with pytest.raises(RuntimeError, match="observation budget"):
            await client.futures_order_margin(*request, max_age_ns=age)
    with pytest.raises(RuntimeError, match="invalid futures lot count"):
        await client.futures_order_margin(
            provider,
            "account",
            instrument_id,
            OrderSide.SELL,
            0,
            price,
        )
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.futures_order_margin(
            provider,
            "../other",
            instrument_id,
            OrderSide.BUY,
            1,
            price,
        )
    shares = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    with pytest.raises(RuntimeError, match="expected a futures margin request"):
        await client.futures_order_margin(
            shares,
            "account",
            shares.mappings[0][0],
            OrderSide.BUY,
            1,
            price,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["production", "sandbox"])
async def test_derivative_fill_reports_require_bounded_history(environment: str) -> None:
    """
    Reject unbounded history and invalid account or instrument scopes before I/O.
    """
    future = _future_listing("TYPE_SECURITY", "SBER")
    provider = TBankInstrumentProvider.from_listings(json.dumps([["future", future]]), 100)
    client = TBankHistoryClient(environment, "test-token")
    instrument = provider.id_by_uid(future["uid"])

    for age, pages in [(0, 1), (120_000_000_001, 1), (1, 0), (1, 101)]:
        with pytest.raises(RuntimeError, match="history budget"):
            await client.derivative_fill_reports(
                "account",
                provider,
                max_age_ns=age,
                max_pages=pages,
            )
        with pytest.raises(RuntimeError, match="history budget"):
            await client.contract_fill_reports(
                "account",
                provider,
                instrument,
                max_age_ns=age,
                max_pages=pages,
            )
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.derivative_fill_reports("../other", provider)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.contract_fill_reports("../other", provider, instrument)
    shares = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    with pytest.raises(RuntimeError, match="expected a future or option"):
        await client.contract_fill_reports("account", shares, shares.id_by_uid(SHARE["uid"]))


@pytest.mark.asyncio
async def test_uid_discovery_validates_complete_selection_before_io() -> None:
    """
    Reject malformed or repeated UIDs and incomplete FX scopes before a broker read.
    """
    client = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match="empty UID selection"):
        await client.moex_instruments_by_uid([])
    with pytest.raises(RuntimeError, match="duplicate instrument UID"):
        await client.moex_instruments_by_uid(["first", "second", "first"])
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.moex_instruments_by_uid(["first", "../invalid"])
    with pytest.raises(ValueError, match="supply broker_fx_account"):
        client.moex_instruments_by_uid(["first"], broker_fx_account="account")
    with pytest.raises(RuntimeError, match="invalid bond FX age budget"):
        await client.moex_instruments_by_uid(
            ["first"],
            broker_fx_account="account",
            max_fx_age_ns=0,
        )


@pytest.mark.asyncio
async def test_account_discovery_checks_bond_fx_and_history_before_io() -> None:
    """
    Reject invalid budgets and conflicting selections before reading account data.
    """
    client = TBankHistoryClient("sandbox", "test-token")
    bond = ("bond", InstrumentId.from_str("TEST-TQCB.MOEX"))

    for pages in (None, 1):
        for age in (0, 120_000_000_001):
            with pytest.raises(RuntimeError, match="invalid bond FX age budget"):
                await client.moex_account_instruments(
                    "account",
                    [bond],
                    max_fx_age_ns=age,
                    history_max_pages=pages,
                )
    with pytest.raises(RuntimeError, match="invalid operation page budget"):
        await client.moex_account_instruments("account", max_fx_age_ns=1, history_max_pages=0)
    with pytest.raises(RuntimeError, match="invalid inventory observation budget"):
        await client.moex_account_instruments("account", max_age_ns=0, max_fx_age_ns=1)
    with pytest.raises(RuntimeError, match="invalid or duplicate MOEX instrument"):
        await client.moex_account_instruments("account", [bond, bond], max_fx_age_ns=1)


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["sandbox", "production"])
async def test_spot_account_state_rejects_invalid_scope_before_io(environment: str) -> None:
    """
    Reject unrelated wallets and ambiguous custody before reading a broker account.
    """
    client = TBankHistoryClient(environment, "test-token")
    shares, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)

    for age in (0, 120_000_000_001):
        with pytest.raises(RuntimeError, match="spot observation budget"):
            await client.spot_account_state("account", shares, max_age_ns=age)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.spot_account_state("../other", shares)

    with pytest.raises(ValueError, match="invalid broker report task descriptor"):
        await client.spot_account_state("account", shares, broker_report_tasks=["{}"])
    reason = "production endpoint required" if environment == "sandbox" else "task count"
    with pytest.raises(RuntimeError, match=reason):
        await client.spot_account_state("account", shares, broker_report_tasks=[])

    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    ambiguous, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE, other]), 100)
    with pytest.raises(RuntimeError, match="ambiguous position UID"):
        await client.spot_account_state("account", ambiguous)

    for listing in [
        ["future", _future_listing("TYPE_SECURITY", "SBER")],
        ["currency", currency_listing("cny", 1)],
    ]:
        mixed = TBankInstrumentProvider.from_listings(json.dumps([listing]), 100)
        with pytest.raises(RuntimeError, match="expected shares, funds or bonds"):
            await client.spot_account_state("account", mixed)


@pytest.mark.asyncio
async def test_derivative_snapshot_rejects_incomplete_scope_before_io() -> None:
    """
    Reject incompatible account inventories before requesting broker data.
    """
    client = TBankHistoryClient("production", "test-token")
    future = _future_listing("TYPE_SECURITY", "SBER")
    provider = TBankInstrumentProvider.from_listings(json.dumps([["future", future]]), 100)

    for age in [0, 120_000_000_001]:
        with pytest.raises(RuntimeError, match="observation budget"):
            await client.derivative_snapshot("account", provider, max_age_ns=age)
        with pytest.raises(RuntimeError, match="observation budget"):
            await client.derivative_account_state("account", provider, max_age_ns=age)
        with pytest.raises(RuntimeError, match="observation budget"):
            await client.moex_account_instruments("account", max_age_ns=age)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.derivative_snapshot("../other", provider)

    for pages in (0, 101):
        with pytest.raises(RuntimeError, match="invalid operation page budget"):
            await client.moex_account_instruments("account", history_max_pages=pages)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.moex_account_instruments("../other")
    with pytest.raises(RuntimeError, match="invalid or duplicate MOEX instrument"):
        await client.moex_account_instruments("account", [("future", provider.mappings[0][0])] * 2)
    with pytest.raises(RuntimeError, match="invalid or duplicate MOEX instrument"):
        await client.moex_account_instruments(
            "account",
            [("share", InstrumentId.from_str("A.XNAS"))],
        )
    with pytest.raises(ValueError, match="unknown variant"):
        client.moex_account_instruments("account", [("unsupported", provider.mappings[0][0])])

    shares, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    with pytest.raises(RuntimeError, match="expected derivatives"):
        await client.derivative_snapshot("account", shares)
    with pytest.raises(RuntimeError, match="expected derivatives"):
        await client.derivative_account_state("account", shares)
    mixed = TBankInstrumentProvider.from_listings(
        json.dumps([["future", future], ["currency", currency_listing("cny", 1)]]),
        100,
    )
    with pytest.raises(RuntimeError, match="single RUB wallet"):
        await client.derivative_snapshot("account", mixed)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("environment", "account"),
    [("production", "demo"), ("sandbox", "foreign")],
)
async def test_spot_recovery_rejects_foreign_journal_before_io(
    tmp_path: Path,
    environment: str,
    account: str,
) -> None:
    """
    Reject a different account or environment without modifying its journal.
    """
    path = tmp_path / "scope.jsonl"
    TBankSandboxExecutionClientConfig("demo", "test-token", path, [], "[]").create_journal()
    before = path.read_bytes()
    client = TBankHistoryClient(environment, "test-token")
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    with pytest.raises(RuntimeError, match="journal account or environment mismatch"):
        await client.spot_recovery_snapshot(
            account,
            provider,
            ClientId("TBANK"),
            TraderId("RECOVERY-001"),
            journal=TBankOrderJournal(path, "demo"),
        )
    assert path.read_bytes() == before


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["production", "sandbox"])
async def test_spot_execution_snapshot_requires_bounded_security_inventory(
    environment: str,
) -> None:
    """
    Reject invalid spot history requests before broker access.
    """
    client = TBankHistoryClient(environment, "test-token")
    trader = TraderId("RECOVERY-001")
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)

    client_id = ClientId("TBANK")
    expected = "production endpoint required" if environment == "sandbox" else "task count"
    with pytest.raises(RuntimeError, match=expected):
        await client.spot_recovery_snapshot(
            "account",
            provider,
            client_id,
            trader,
            broker_report_tasks=[],
        )
    with pytest.raises(RuntimeError, match="history budget"):
        await client.spot_recovery_snapshot("account", provider, client_id, trader, max_pages=0)

    for age, pages in [(0, 1), (120_000_000_001, 1), (1, 0), (1, 101)]:
        with pytest.raises(RuntimeError, match="history budget"):
            await client.spot_execution_snapshot(
                "account",
                provider,
                trader,
                max_age_ns=age,
                max_pages=pages,
            )
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.spot_execution_snapshot("../other", provider, trader)
    with pytest.raises(ValueError, match="invalid broker report task descriptor"):
        await client.spot_execution_snapshot(
            "account",
            provider,
            trader,
            broker_report_tasks=["{}"],
        )
    reason = "production endpoint required" if environment == "sandbox" else "task count"
    with pytest.raises(RuntimeError, match=reason):
        await client.spot_execution_snapshot("account", provider, trader, broker_report_tasks=[])

    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    ambiguous, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE, other]), 100)
    with pytest.raises(RuntimeError, match="ambiguous position UID"):
        await client.spot_execution_snapshot("account", ambiguous, trader)
    currency = TBankInstrumentProvider.from_listings(
        json.dumps([["currency", currency_listing("cny", 1)]]),
        100,
    )
    with pytest.raises(RuntimeError, match="expected shares, funds or bonds"):
        await client.spot_execution_snapshot("account", currency, trader)


@pytest.mark.asyncio
async def test_delivery_fill_reports_require_bounded_complete_scope() -> None:
    """
    Reject malformed history requests before opening any broker connection.
    """
    row = currency_listing("cny", 1)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    client = TBankHistoryClient("sandbox", "test-token")

    for age, pages in [(0, 1), (120_000_000_001, 1), (1, 0), (1, 101)]:
        with pytest.raises(RuntimeError, match="history budget"):
            await client.delivery_fill_reports("account", provider, max_age_ns=age, max_pages=pages)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.delivery_fill_reports("../other", provider)
    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    ambiguous, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE, other]), 100)
    with pytest.raises(RuntimeError, match="ambiguous position UID"):
        await client.delivery_fill_reports("account", ambiguous)


@pytest.mark.asyncio
async def test_delivery_positions_validate_account_scope_and_history_budget() -> None:
    """
    Reject malformed reconstruction requests before opening any broker connection.
    """
    row = currency_listing("cny", 1)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    client = TBankHistoryClient("sandbox", "test-token")
    trader = TraderId("RECOVERY-001")
    with pytest.raises(RuntimeError, match="history budget"):
        await client.delivery_positions("account", provider, trader, max_pages=101)
    with pytest.raises(RuntimeError, match="history budget"):
        await client.delivery_positions("account", provider, trader, max_age_ns=0)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.delivery_positions("../other", provider, trader)
    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    ambiguous, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE, other]), 100)
    with pytest.raises(RuntimeError, match="ambiguous position UID"):
        await client.delivery_positions("account", ambiguous, trader)


@pytest.mark.asyncio
async def test_delivery_snapshot_rejects_unscoped_reads_before_broker_io() -> None:
    """
    Refuse invalid receipt windows and duplicate custody identities.
    """
    row = currency_listing("cny", 1)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    client = TBankHistoryClient("sandbox", "test-token")

    for age in (0, 120_000_000_001):
        with pytest.raises(RuntimeError, match="observation budget"):
            await client.delivery_snapshot("account", provider, max_age_ns=age)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.delivery_snapshot("../other", provider)

    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    ambiguous, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE, other]), 100)
    with pytest.raises(RuntimeError, match="ambiguous position UID"):
        await client.delivery_snapshot("account", ambiguous)


@pytest.mark.asyncio
async def test_delivery_preview_rejects_equity_before_broker_io() -> None:
    """
    Keep equity estimates outside the delivery wallet path.
    """
    provider, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    client = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match="currency or metal"):
        await client.preview_delivery_order(
            provider,
            "account",
            equity.id,
            OrderSide.BUY,
            1,
            Price.from_str("100"),
        )


@pytest.mark.asyncio
async def test_position_reports_require_scope_and_age_before_broker_io() -> None:
    """
    Reject malformed account scope or a zero observation budget before sending requests.
    """
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    client = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match="observation budget"):
        await client.position_status_reports("account", provider, 0)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.position_status_reports("../other", provider, 1_000_000_000)

    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    ambiguous, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE, other]), 100)
    with pytest.raises(RuntimeError, match="ambiguous position UID"):
        await client.position_status_reports("account", ambiguous, 1_000_000_000)


def test_trading_schedule_groups_round_trip_mixed_boards() -> None:
    """
    Retain unresolved schedules without assigning the venue's default calendar.
    """
    other = SHARE | {"uid": "other", "classCode": "TQTF", "exchange": "MoEx"}
    missing = SHARE | {"uid": "missing", "classCode": "TQTD", "exchange": "UNKNOWN"}
    fx = currency_listing("kzt", 100) | {"exchange": "fx"}
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["share", other], ["currency", fx], ["share", missing], ["share", SHARE]]),
        100,
    )
    first, pair, unresolved, last = (row[0] for row in provider.mappings)
    expected = {"MOEX": [first, last], "FX": [pair], None: [unresolved]}
    assert provider.trading_schedule_groups() == expected
    restored = TBankInstrumentProvider.from_snapshot_json(provider.snapshot_json())
    assert restored.trading_schedule_groups() == expected


def test_schedule_archive_verifies_publication_and_request_offline() -> None:
    """
    Replay an independently encoded schedule without credentials.
    """
    start = datetime(2025, 2, 3, 7, tzinfo=UTC)
    end = datetime(2025, 2, 3, 7, 2, tzinfo=UTC)
    received = int(start.timestamp()) * 1_000_000_000 + 123
    raw = (
        b'{"exchanges":[{"exchange":"MOEX","days":[{"date":"2025-02-03T00:00:00Z",'
        b'"isTradingDay":true,"intervals":[{"type":"provider-type","interval":'
        b'{"startTs":"2025-02-03T07:00:00Z","endTs":"2025-02-03T07:02:00Z"}}]}]}]}'
    )
    source_digest = hashlib.sha256(raw).hexdigest()

    publication = {
        "environment": "Sandbox",
        "exchange": "MOEX",
        "from": "2025-02-03T07:00:00Z",
        "to": "2025-02-03T07:02:00Z",
        "received_at": received,
        "sha256": source_digest,
        "bytes": list(raw),
    }

    archive = json.dumps(publication).encode()
    digest = hashlib.sha256(archive).hexdigest()
    request = {"environment": "sandbox", "exchange": "moex", "start": start, "end": end}
    restore = TBankHistoryClient.trading_schedule_from_archive
    window = ("provider-type", "2025-02-03T07:00:00Z", "2025-02-03T07:02:00Z")
    assert restore(archive, digest, **request) == (
        source_digest,
        received,
        [("2025-02-03T00:00:00Z", True, [window])],
    )

    shifted = raw.replace(b"2025-02-03", b"2025-02-04")
    wrong_day = json.dumps(
        publication | {"bytes": list(shifted), "sha256": hashlib.sha256(shifted).hexdigest()},
    ).encode()
    with pytest.raises(ValueError, match="outside requested UTC dates"):
        restore(wrong_day, hashlib.sha256(wrong_day).hexdigest(), **request)

    next_day = end.replace(day=4, hour=0, minute=0)
    extended = json.dumps(
        publication
        | {
            "bytes": list(shifted),
            "sha256": hashlib.sha256(shifted).hexdigest(),
            "to": "2025-02-04T00:00:00Z",
        },
    ).encode()
    result = restore(
        extended,
        hashlib.sha256(extended).hexdigest(),
        **(request | {"end": next_day}),
    )
    assert result[2][0][0] == "2025-02-04T00:00:00Z"

    for change in ({"environment": "production"}, {"exchange": "MOEX_FX"}):
        with pytest.raises(ValueError, match="scope mismatch"):
            restore(archive, digest, **(request | change))

    for boundary in ({"start": end}, {"end": start}):
        with pytest.raises(ValueError, match="window mismatch"):
            restore(archive, digest, **(request | boundary))
    with pytest.raises(ValueError, match="digest mismatch"):
        restore(archive + b" ", digest, **request)
    with pytest.raises(ValueError, match="digest mismatch"):
        restore(archive, source_digest, **request)
    altered = json.dumps(publication | {"bytes": list(raw + b" ")}).encode()
    with pytest.raises(ValueError, match="invalid T-Bank schedule evidence"):
        restore(altered, hashlib.sha256(altered).hexdigest(), **request)


def _candle_archive(
    receipt_offset: int = 123,
    *,
    minute: int = 0,
    lot: str = "10",
    precision: int = 2,
    instrument: str = "SBER-TQBR.MOEX",
    uid: str = "share-uid",
    source: str | None = None,
):
    bar_type = BarType.from_str(f"{instrument}-1-MINUTE-LAST-EXTERNAL")
    start = datetime(2026, 3, 16, 7, minute, tzinfo=UTC)
    end = datetime(2026, 3, 16, 7, minute + 2, tzinfo=UTC)
    received = int(end.timestamp()) * 1_000_000_000 + receipt_offset
    mapping = RussianBarMapping(bar_type, precision, 0, lot)
    metadata = json.dumps(
        [
            "Sandbox",
            uid,
            str(bar_type),
            precision,
            0,
            lot,
            start.strftime("%Y-%m-%dT%H:%M:%SZ"),
            end.strftime("%Y-%m-%dT%H:%M:%SZ"),
        ],
        separators=(",", ":"),
    ).encode()

    row = {
        "time": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "isComplete": True,
        "volume": "3",
        **{field: {"units": "100"} for field in ("open", "high", "low", "close")},
    }

    if source is not None:
        row["candleSource"] = source

    body = json.dumps({"candles": [row]}).encode()
    archive = (
        b"TBHIST01"
        + struct.pack("<I", len(metadata))
        + metadata
        + struct.pack("<IQI", 1, received, len(body))
        + body
    )
    digest = hashlib.sha256(archive).hexdigest()

    request = {
        "environment": "sandbox",
        "instrument_id": uid,
        "mapping": mapping,
        "start": start,
        "end": end,
    }

    return archive, digest, request, body, received


def test_provider_candle_mapping_checks_inventory_and_interval() -> None:
    """
    Resolve only supported external candles from selected listings.
    """
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 20)
    bar_type = BarType.from_str("SBER-TQBR.MOEX-2-HOUR-LAST-EXTERNAL")
    mapping, uid = provider.bar_mapping(bar_type)
    assert uid == SHARE["uid"]
    TBankDataClientConfig([(mapping, uid)], "sandbox", "test-token", provider=provider)

    for invalid, reason in (
        ("SBER-TQTF.MOEX-2-HOUR-LAST-EXTERNAL", "outside provider inventory"),
        ("SBER-TQBR.MOEX-3-HOUR-LAST-EXTERNAL", "unsupported T-Bank interval"),
        ("SBER-TQBR.MOEX-1-MINUTE-BID-EXTERNAL", "only LAST"),
        ("SBER-TQBR.MOEX-1-MINUTE-LAST-INTERNAL", "standard external bar type"),
    ):
        with pytest.raises(ValueError, match=reason):
            provider.bar_mapping(BarType.from_str(invalid))


@pytest.mark.parametrize("period", ["2-MINUTE", "3-MINUTE", "2-HOUR", "4-HOUR"])
def test_candle_intervals_register_with_native_live_node(period: str) -> None:
    """
    Register recoverable intraday mappings without opening a network connection.
    """
    bar_type = BarType.from_str(f"SBER-TQBR.MOEX-{period}-LAST-EXTERNAL")
    mapping = RussianBarMapping(bar_type, 2, 0, "10")
    config = TBankDataClientConfig([(mapping, "share-uid")], "sandbox", "test-token")
    trader = TraderId("BARS-001")
    node = (
        LiveNode.builder("INTRADAY", trader, Environment.SANDBOX)
        .with_reconciliation(False)
        .add_data_client(None, TBankDataClientFactory(), config)
        .build()
    )
    try:
        assert node.trader_id == trader
    finally:
        node.dispose()


@pytest.mark.parametrize(
    "source",
    ["CANDLE_SOURCE_UNSPECIFIED", "CANDLE_SOURCE_DEALER_WEEKEND", "UNKNOWN"],
)
def test_candle_archive_rejects_non_exchange_source(source: str) -> None:
    """
    Reject conflicting source metadata even when the archive digest is valid.
    """
    archive, digest, request, _, _ = _candle_archive(source=source)
    with pytest.raises(ValueError, match="exchange candle source"):
        TBankCandleHistory.from_archive(archive, digest, **request)


@pytest.mark.parametrize("complete", [True, False])
@pytest.mark.parametrize("second", ["07:00:59.999999999", "07:01:00"])
def test_candle_archive_checks_interval_before_filtering(complete: bool, second: str) -> None:
    """
    Reject even a nanosecond of overlap before dropping provisional rows.
    """
    archive, _, request, body, _ = _candle_archive()
    first = json.loads(body)["candles"][0]
    following = first | {"time": f"2026-03-16T{second}Z", "isComplete": complete}
    page = json.dumps({"candles": [first, following]}).encode()
    payload = archive[: -len(body) - 4] + struct.pack("<I", len(page)) + page
    digest = hashlib.sha256(payload).hexdigest()
    if second == "07:01:00":
        history = TBankCandleHistory.from_archive(payload, digest, **request)
        assert len(history.replay()) == 1 + int(complete)
    else:
        with pytest.raises(ValueError, match="overlapping T-Bank candles"):
            TBankCandleHistory.from_archive(payload, digest, **request)


def test_candle_archive_replays_observed_and_simulated_clocks(tmp_path: Path) -> None:
    """
    Decode a portable TBHIST01 record independently of the Rust archive writer.
    """
    archive, digest, request, body, received = _candle_archive()
    start = request["start"]
    end = request["end"]
    bar_type = BarType.from_str("SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL")
    history = TBankCandleHistory.from_archive(archive, digest, **request)
    assert history.receipts == [(received, hashlib.sha256(body).hexdigest())]
    assert history.instrument_id == "share-uid"
    assert history.start == start
    assert history.end == end
    (observed,) = history.replay()
    (simulated,) = history.replay(assumed_delay_ns=1_000_000_000)
    assert observed.ts_init == received
    assert observed.ts_event == simulated.ts_event == received - 60_000_000_123
    assert simulated.ts_init == simulated.ts_event + 1_000_000_000
    assert simulated.volume == observed.volume == Quantity.from_str("30")
    assert simulated.bar_type == bar_type
    assert history.to_archive() == (digest, archive)
    assert history.replay() == [observed]

    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_bars([simulated])
    assert catalog.query_bars([str(bar_type)]) == [simulated]
    with pytest.raises(ValueError, match="clock overflow"):
        history.replay(assumed_delay_ns=2**64 - 1)
    with pytest.raises(ValueError, match="digest mismatch"):
        TBankCandleHistory.from_archive(archive[:-1], digest, **request)

    for change in [
        {"environment": "production"},
        {"instrument_id": "other"},
        {"mapping": RussianBarMapping(bar_type, 2, 0, "1")},
        {"end": start},
    ]:
        with pytest.raises(ValueError, match="request mismatch"):
            TBankCandleHistory.from_archive(archive, digest, **(request | change))


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize(("version", "pages"), [(b"TBHIST01", 2), (b"TBHIST02", 1)])
async def test_tbank_hourly_cache_counts_retained_pages(
    tmp_path: Path,
    version: bytes,
    pages: int,
) -> None:
    """
    Replay the same hourly request from either archive layout without repaging.
    """
    start = datetime(2025, 2, 3, tzinfo=UTC)
    end = start + timedelta(days=1)
    bar_type = BarType.from_str("SBER-TQBR.MOEX-1-HOUR-LAST-EXTERNAL")
    mapping = RussianBarMapping(bar_type, 2, 0, "10")
    metadata = json.dumps(
        [
            "Sandbox",
            "uid",
            str(bar_type),
            2,
            0,
            "10",
            "2025-02-03T00:00:00Z",
            "2025-02-04T00:00:00Z",
        ],
        separators=(",", ":"),
    ).encode()
    archive = version + struct.pack("<I", len(metadata)) + metadata + struct.pack("<I", pages)
    candles = [
        {
            "time": f"2025-02-03T{hour}:00:00Z",
            "isComplete": True,
            "volume": "3",
            **{field: {"units": "100"} for field in ("open", "high", "low", "close")},
        }
        for hour in ("11", "12")
    ]
    received = int(end.timestamp()) * 10**9

    for i in range(pages):
        body = json.dumps({"candles": candles if pages == 1 else [candles[i]]}).encode()
        archive += struct.pack("<QI", received + i, len(body)) + body
    digest = hashlib.sha256(archive).hexdigest()
    history = TBankCandleHistory.from_archive(
        archive,
        digest,
        environment="sandbox",
        instrument_id="uid",
        mapping=mapping,
        start=start,
        end=end,
    )
    assert history.publish_to_cache(tmp_path) == digest
    client = TBankHistoryClient("sandbox", "test-token")
    args = ("uid", mapping, start, end)

    if pages > 1:
        with pytest.raises(RuntimeError, match="budget exhausted"):
            await client.history(*args, max_requests=1, cache_directory=tmp_path, offline=True)
    restored = await client.history(
        *args,
        max_requests=pages,
        cache_directory=tmp_path,
        offline=True,
    )
    assert restored.to_archive() == (digest, archive)
    assert [bar.ts_init for bar in restored.replay()] == [received, received + pages - 1]


def _publish_legacy_provisional_candle(tmp_path: Path) -> TBankCandleHistory:
    archive, digest, request, body, _ = _candle_archive()
    original = TBankCandleHistory.from_archive(archive, digest, **request)
    rows = json.loads(body)
    rows["candles"][0]["isComplete"] = False
    provisional = json.dumps(rows).encode()
    payload = archive[: -len(body) - 4] + struct.pack("<I", len(provisional)) + provisional
    fingerprint = hashlib.sha256(payload).hexdigest()
    history = TBankCandleHistory.from_archive(payload, fingerprint, **request)
    assert history.replay() == []
    assert history.to_archive() == (fingerprint, payload)
    with pytest.raises(ValueError, match="unconfirmed closed T-Bank candle"):
        history.publish_to_cache(tmp_path)
    assert not list(tmp_path.glob("*.history-index"))

    # Reproduce an index published before provisional responses were rejected.
    original.publish_to_cache(tmp_path)
    (index,) = tmp_path.glob("*.history-index")
    (tmp_path / f"{fingerprint}.tbhist").write_bytes(payload)
    index.write_text(fingerprint, encoding="utf-8")
    return original


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
async def test_tbank_cache_rejects_provisional_candle_after_close(tmp_path: Path) -> None:
    """
    Keep a provisional observation replayable but reject it as completed coverage.
    """
    original = _publish_legacy_provisional_candle(tmp_path)
    client = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match="unconfirmed closed T-Bank candle"):
        await client.history(
            original.instrument_id,
            original.mapping,
            original.start,
            original.end,
            max_requests=1,
            cache_directory=tmp_path,
            offline=True,
        )


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
def test_tbank_cache_rejects_conflicts_and_unfinished_pages(tmp_path: Path) -> None:
    """
    Refuse early receipts and conflicting publications for the same interval.
    """
    for offset, reason in [(-1, "completed windows"), (123, None), (124, "conflicting")]:
        archive, digest, request, _, _ = _candle_archive(offset)
        history = TBankCandleHistory.from_archive(archive, digest, **request)
        if reason is None:
            assert history.publish_to_cache(tmp_path) == digest
            assert history.publish_to_cache(tmp_path) == digest
        else:
            with pytest.raises(ValueError, match=reason):
                history.publish_to_cache(tmp_path)


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
def test_tbank_offline_config_rejects_live_provider_and_missing_cache(tmp_path: Path) -> None:
    """
    A live provider would request definitions during connection.
    """
    provider = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    with pytest.raises(ValueError, match="cache directory"):
        TBankDataClientConfig([], "sandbox", "test-token", offline=True)
    with pytest.raises(ValueError, match="live instrument provider"):
        TBankDataClientConfig(
            [],
            "sandbox",
            "test-token",
            provider=provider,
            cache_directory=tmp_path,
            offline=True,
        )


def _dated_share_provider(change: int, tick: str = "0.01") -> TBankInstrumentProvider:
    symbol = "SBER-TQBR.MOEX"

    manifest = {
        "mapping": {
            "instrument": symbol,
            "uid": SHARE["uid"],
            "price_precision": 2,
            "size_precision": 0,
            "lot_size": 10,
        },
        "family": "share",
        "position_uid": SHARE["positionUid"],
        "ticker": SHARE["ticker"],
        "class_code": SHARE["classCode"],
        "exchange": SHARE["exchange"],
        "isin": SHARE["isin"],
    }

    terms = [
        {
            "id": name,
            "instrument": symbol,
            "effective_from": effective,
            "effective_to": expiry,
            "available_at": effective,
            "source_sha256": "a" * 64,
            "money": {
                "currency": "RUB",
                "lot_size": lot,
                "quantity_increment": "1",
                "price_increment": tick if name == "new" else "0.01",
                "quotation": "CurrencyPerUnit",
                "margin": {},
            },
        }
        for name, effective, expiry, lot in [("old", 1, change, "10"), ("new", change, None, "1")]
    ]
    return TBankInstrumentProvider([json.dumps(manifest)], json.dumps(terms))


def _trade_minute(
    directory,
    start,
    rows,
    *,
    received=None,
    instrument="SBER-TQBR.MOEX",
    uid="share-uid",
):
    minute = int(start.timestamp()) // 60
    identity = ["Sandbox", instrument, uid, minute]
    key = hashlib.sha256(
        json.dumps(
            ["russian-history/v1", "tbank-exchange-trades", identity],
            separators=(",", ":"),
        ).encode(),
    ).hexdigest()
    receipt = (minute + 1) * 60 * 10**9 if received is None else received
    data = json.dumps({"key": key, "received": receipt, "trades": rows}).encode()
    digest = hashlib.sha256(data).hexdigest()
    path = directory / f"{digest}.tbhist"
    path.write_bytes(data)
    (directory / f"{key}.history-index").write_text(digest, encoding="utf-8")
    return path


def _trade_row(at: datetime) -> dict:
    return {
        "instrumentUid": "share-uid",
        "price": {"units": "100", "nano": 250_000_000},
        "quantity": "3",
        "time": at.isoformat(),
        "direction": "TRADE_DIRECTION_BUY",
        "tradeSource": "TRADE_SOURCE_EXCHANGE",
    }


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
async def test_trade_history_keeps_original_receipts_and_event_time_limits(tmp_path: Path) -> None:
    """
    Keep receipt order even when earlier minutes were downloaded later.
    """
    start = datetime(2026, 3, 16, 7, tzinfo=UTC)
    end = start + timedelta(minutes=1)
    first_ns = int(start.timestamp()) * 10**9
    end_ns = int(end.timestamp()) * 10**9
    provider = _dated_share_provider(end_ns)
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    _trade_minute(tmp_path, start, [_trade_row(start)], received=end_ns + 121_000_000_000)
    _trade_minute(tmp_path, end, [_trade_row(end), _trade_row(end)])
    client = TBankHistoryClient("sandbox", "test-token")
    options = {"cache_directory": tmp_path, "offline": True}
    history = await client.trade_history(provider, [instrument], start, end, **options)
    assert isinstance(history, TBankTradeHistory)
    observed = history.replay()
    assert [t.ts_init for t in observed] == [
        end_ns + 60_000_000_000,
        end_ns + 60_000_000_000,
        end_ns + 121_000_000_000,
    ]
    assert [t.ts_event for t in observed] == [end_ns, end_ns, first_ns]
    assert [t.size.as_decimal() for t in observed] == [3, 3, 30]
    simulated = history.replay(assumed_delay_ns=0)
    assert [t.ts_init for t in simulated] == [first_ns, end_ns, end_ns]
    assert [t.trade_id for t in simulated] == [observed[i].trade_id for i in (2, 0, 1)]
    limited = await client.trade_history(provider, [instrument], start, end, limit=1, **options)
    assert limited.replay() == [observed[1]]
    with pytest.raises(ValueError, match="clock overflow"):
        history.replay(assumed_delay_ns=2**64 - 1)
    assert history.replay() == observed
    with pytest.raises(RuntimeError, match="duplicate trade mapping"):
        await client.trade_history(provider, [instrument, instrument], start, end, **options)


@pytest.mark.asyncio
async def test_broker_report_tasks_require_valid_production_scope_before_io() -> None:
    """
    Reject invalid report tasks before any broker request.
    """
    provider = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    sandbox = TBankHistoryClient("sandbox", "test-token")
    client = TBankHistoryClient("production", "test-token")
    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = datetime(2026, 1, 2, tzinfo=UTC)

    task = {
        "account": "account",
        "period": {"from": start.isoformat(), "to": end.isoformat()},
        "task_id": "report-1",
    }

    saved = json.dumps(task)
    with pytest.raises(RuntimeError, match="production endpoint required"):
        await sandbox.request_broker_report("account", start, end)

    with pytest.raises(RuntimeError, match="production endpoint required"):
        await sandbox.audit_production_broker_reports(provider, "account", [saved])

    with pytest.raises(RuntimeError, match="invalid T-Bank report period"):
        await client.request_broker_report("account", end, start)

    with pytest.raises(ValueError, match="invalid broker report task descriptor"):
        await client.audit_production_broker_reports(provider, "account", ["{}"])

    for tasks, error in [
        ([], "task count"),
        ([saved] * 25, "task count"),
        ([saved, saved], "task scope"),
        ([saved, json.dumps(dict(task, account="other", task_id="other"))], "task scope"),
        ([json.dumps(dict(task, task_id="../report"))], "invalid instrument or path identifier"),
        (
            [json.dumps(dict(task, period={"from": end.isoformat(), "to": start.isoformat()}))],
            "invalid T-Bank report period",
        ),
    ]:
        with pytest.raises(RuntimeError, match=error):
            await client.audit_production_broker_reports(provider, "account", tasks)

    with pytest.raises(RuntimeError, match="invalid cash audit limits"):
        await client.audit_production_broker_reports(provider, "account", [saved], max_pages=0)


@pytest.mark.asyncio
async def test_cash_day_and_rollover_validate_reports_before_wait_or_io() -> None:
    """
    Reject malformed or unrelated reports before reading the account or waiting.
    """
    provider = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    client = TBankHistoryClient("production", "test-token")
    sandbox = TBankHistoryClient("sandbox", "test-token")
    task = json.dumps(
        {
            "account": "other",
            "period": {"from": "2026-01-01T00:00:00Z", "to": "2026-01-02T00:00:00Z"},
            "task_id": "report-1",
        },
    )

    for tasks, exception, message in [
        (["{}"], ValueError, "invalid broker report task descriptor"),
        ([], RuntimeError, "task count"),
        ([task], RuntimeError, "task scope"),
    ]:
        with pytest.raises(exception, match=message):
            await client.audit_production_cash_day_with_reports(provider, "account", tasks)
        with pytest.raises(exception, match=message):
            await client.audit_production_cash_rollover(
                provider,
                "account",
                0,
                broker_report_tasks=tasks,
            )

    with pytest.raises(RuntimeError, match="production endpoint required"):
        await sandbox.audit_production_cash_day_with_reports(provider, "other", [task])
    with pytest.raises(RuntimeError, match="production endpoint required"):
        await sandbox.audit_production_cash_rollover(
            provider,
            "other",
            0,
            broker_report_tasks=[task],
        )


@pytest.mark.asyncio
async def test_production_cash_rollover_validates_scope_and_deadline_before_waiting() -> None:
    """
    Reject unrelated accounts and dates before waiting or contacting the broker.
    """
    provider = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    sandbox = TBankHistoryClient("sandbox", "test-token")
    client = TBankHistoryClient("production", "test-token")
    midnight = 21 * 3600
    with pytest.raises(RuntimeError, match="production endpoint required"):
        await sandbox.audit_production_cash_rollover(provider, "account", midnight)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.audit_production_cash_rollover(provider, "", midnight)
    with pytest.raises(RuntimeError, match="requires the next Moscow midnight"):
        await client.audit_production_cash_rollover(provider, "account", midnight)
    with pytest.raises(RuntimeError, match="timestamp overflow"):
        await client.audit_production_cash_rollover(provider, "account", 86_400 * 10**9 + midnight)

    for span in (0, 1, 120_000_000_001):
        with pytest.raises(RuntimeError, match="invalid Moscow midnight or cash rollover span"):
            await client.audit_production_cash_rollover(
                provider,
                "account",
                midnight,
                max_span_ns=span,
            )

    for pages in (0, 101):
        with pytest.raises(RuntimeError, match="invalid cash audit limits"):
            await client.audit_production_cash_rollover(
                provider,
                "account",
                midnight,
                max_pages=pages,
            )

    with pytest.raises(RuntimeError, match="invalid Moscow midnight or cash rollover span"):
        await client.audit_production_cash_rollover(provider, "account", midnight + 1)


@pytest.mark.parametrize("environment", ["production", "sandbox"])
def test_cash_preview_value_limit_only_tightens(environment: str) -> None:
    """
    Preserve the account-independent preview cap across immutable client builders.
    """
    client = TBankHistoryClient(environment, "test-token")
    cap = 1_000_000_000_001
    limited = client.with_cash_preview_value_limit(cap).with_direct_lookups()
    tighter = limited.with_cash_preview_value_limit(cap - 1)
    assert limited.with_cash_preview_value_limit(cap)
    assert client.with_cash_preview_value_limit(cap + 1)
    for invalid in (0, -1, cap, cap + 1):
        with pytest.raises(ValueError, match="cash preview value limit"):
            tighter.with_cash_preview_value_limit(invalid)


def test_cash_rollover_plan_checks_lot_capacity_without_waiting() -> None:
    """
    Report whole lots in provider order without changing unit limits.
    """
    second = SHARE | {
        "ticker": "GAZP",
        "uid": "second",
        "positionUid": "other-position",
        "isin": "RU0007661625",
        "lot": 1,
    }
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE, second]), 100)
    client = TBankHistoryClient("production", "test-token")

    day = {
        "broker_account": "account",
        "strategy_id": "CASH-001",
        "max_daily_loss_rub_nanos": 100_000_000_000,
        "limits": {
            "GAZP-TQBR.MOEX": {"max_order_units": 2, "max_position_units": 1},
            "SBER-TQBR.MOEX": {"max_order_units": 9, "max_position_units": 21},
        },
    }

    orders = {
        "max_order_value_rub_nanos": 1_000_000_000_000,
        "max_working_orders": 1,
        "max_working_orders_per_instrument": 1,
        "exposure": {
            "max_purchase_rub_nanos": 1_000_000_000_000,
            "max_gross_exposure_rub_nanos": 3_000_000_000_000,
        },
    }

    preview = client.production_cash_rollover_plan_json
    now = time.time_ns() // 1_000_000_000
    midnight = now - (now + 10_800) % 86_400 + 86_400
    day["day_start_secs"] = midnight
    policy = json.dumps({"day": day, "orders": orders})
    plan = json.loads(preview(provider, policy, max_span_ns=11))
    assert plan == {
        "start_ns": midnight * 1_000_000_000 - 5,
        "midnight_ns": midnight * 1_000_000_000,
        "end_ns": midnight * 1_000_000_000 + 6,
        "instruments": [
            {
                "instrument_id": "SBER-TQBR.MOEX",
                "lot_size": 10,
                "max_order_lots": 0,
                "max_position_lots": 2,
            },
            {
                "instrument_id": "GAZP-TQBR.MOEX",
                "lot_size": 1,
                "max_order_lots": 2,
                "max_position_lots": 1,
            },
        ],
    }
    with pytest.raises(ValueError, match="invalid cash rollover trading scope"):
        preview(provider, policy.replace("GAZP", "OTHER"))
    with pytest.raises(ValueError, match="invalid cash audit limits"):
        preview(provider, policy, max_pages=0)
    with pytest.raises(ValueError, match="task count"):
        preview(provider, policy, broker_report_tasks=[])
    with pytest.raises(ValueError, match="production endpoint required"):
        TBankHistoryClient("sandbox", "test-token").production_cash_rollover_plan_json(
            provider,
            policy,
        )


@pytest.mark.asyncio
async def test_production_cash_rollover_archive_validates_limits_before_waiting(
    tmp_path: Path,
) -> None:
    """
    Reject malformed or incomplete trading policies before a rollover can start.
    """
    provider = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    sandbox = TBankHistoryClient("sandbox", "test-token")
    client = TBankHistoryClient("production", "test-token")

    day = {
        "broker_account": "account",
        "day_start_secs": 21 * 3600,
        "strategy_id": "CASH-001",
        "max_daily_loss_rub_nanos": 100_000_000_000,
        "limits": {"SBER-TQBR.MOEX": {"max_order_units": 10, "max_position_units": 20}},
    }

    orders = {
        "max_order_value_rub_nanos": 1_000_000_000_000,
        "max_working_orders": 2,
        "max_working_orders_per_instrument": 1,
        "exposure": {
            "max_purchase_rub_nanos": 1_000_000_000_000,
            "max_gross_exposure_rub_nanos": 3_000_000_000_000,
        },
    }

    capture = client.archive_production_cash_rollover
    policy = json.dumps({"day": day, "orders": orders})
    with pytest.raises(RuntimeError, match="requires the next Moscow midnight"):
        await capture(provider, policy)
    with pytest.raises(RuntimeError, match="production endpoint required"):
        await sandbox.archive_production_cash_rollover(provider, policy)
    with pytest.raises(ValueError, match="absolute Unix archive directory"):
        await capture(provider, policy, directory=tmp_path / "missing")
    with pytest.raises(RuntimeError, match="task count"):
        await capture(provider, policy, broker_report_tasks=[])
    with pytest.raises(RuntimeError, match="invalid cash order value limit"):
        await capture(
            provider,
            json.dumps({"day": day, "orders": orders | {"max_order_value_rub_nanos": 0}}),
        )
    with pytest.raises(RuntimeError, match="invalid cash rollover trading scope"):
        await capture(provider, policy.replace("SBER-TQBR", "OTHER-TQBR"))

    for invalid in (
        json.dumps(day),
        json.dumps({"day": day | {"opening_equity_rub_nanos": 123}, "orders": orders}),
        policy.replace('"orders":', '"orders": {}, "orders":'),
        policy.replace(
            '"limits": {',
            '"limits": {"SBER-TQBR.MOEX": {"max_order_units": 1, "max_position_units": 1},',
        ),
    ):
        with pytest.raises(ValueError, match="invalid production cash trading limits"):
            await capture(provider, invalid)
    assert not await asyncio.to_thread(lambda: list(tmp_path.iterdir()))


@pytest.mark.asyncio
async def test_production_cash_day_rejects_invalid_scope_before_io() -> None:
    """
    Reject invalid scope before reading broker operations.
    """
    provider = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    sandbox = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match="production endpoint required"):
        await sandbox.audit_production_cash_day(provider, "account")
    client = TBankHistoryClient("production", "test-token")
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.audit_production_cash_day(provider, "")

    for age, pages in [(0, 1), (120_000_000_001, 1), (1, 0), (1, 101)]:
        with pytest.raises(RuntimeError, match="invalid cash audit limits"):
            await client.audit_production_cash_day(
                provider,
                "account",
                max_age_ns=age,
                max_pages=pages,
            )


@pytest.mark.asyncio
async def test_production_cash_history_audit_checks_scope_before_io() -> None:
    """
    Reject invalid scope before contacting the broker.
    """
    provider = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    sandbox = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match="production endpoint required"):
        await sandbox.audit_production_cash_history(provider, "account")
    client = TBankHistoryClient("production", "test-token")
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.audit_production_cash_history(provider, "")

    for age, pages in [(0, 1), (120_000_000_001, 1), (1, 0), (1, 101)]:
        with pytest.raises(RuntimeError, match="invalid cash audit limits"):
            await client.audit_production_cash_history(
                provider,
                "account",
                max_age_ns=age,
                max_pages=pages,
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["sandbox", "production"])
async def test_instrument_capabilities_require_explicit_scope_before_io(environment: str) -> None:
    """
    Reject invalid budgets, accounts and unconfigured instruments before broker access.
    """
    provider = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    instrument_id = provider.mappings[0][0]
    client = TBankHistoryClient(environment, "test-token")

    for budget in (0, 120_000_000_001):
        with pytest.raises(RuntimeError, match="invalid capability age budget"):
            await client.instrument_capabilities(provider, instrument_id, "account", budget)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.instrument_capabilities(provider, instrument_id, "", 10_000_000_000)
    with pytest.raises(RuntimeError, match="unconfigured T-Bank instrument"):
        await client.instrument_capabilities(
            provider,
            InstrumentId.from_str("OTHER.MOEX"),
            "account",
            10_000_000_000,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["sandbox", "production"])
async def test_instrument_capabilities_batch_validates_entire_group_before_io(
    environment: str,
) -> None:
    """
    Reject ambiguous and unconfigured capability groups before reading the account.
    """
    provider = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    instrument_id = provider.mappings[0][0]
    client = TBankHistoryClient(environment, "test-token")
    batch = client.instrument_capabilities_batch

    for selection in ([], [instrument_id] * 17):
        with pytest.raises(RuntimeError, match="expected 1 to 16"):
            await batch(provider, selection, "account", 10_000_000_000)
    with pytest.raises(RuntimeError, match="duplicate snapshot instrument"):
        await batch(provider, [instrument_id, instrument_id], "account", 10_000_000_000)
    with pytest.raises(RuntimeError, match="unconfigured T-Bank instrument"):
        await batch(
            provider,
            [instrument_id, InstrumentId.from_str("OTHER.MOEX")],
            "account",
            10_000_000_000,
        )
    with pytest.raises(RuntimeError, match="invalid capability age budget"):
        await batch(provider, [instrument_id], "account", 0)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await batch(provider, [instrument_id], "", 10_000_000_000)


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["sandbox", "production"])
async def test_batched_instrument_capabilities_validates_before_account_read(
    environment: str,
) -> None:
    """
    Reject late selection errors and invalid deadlines before reading any account.
    """
    rows = [
        SHARE | {"ticker": f"TEST{i}", "uid": f"uid-{i}", "positionUid": f"position-{i}"}
        for i in range(17)
    ]
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["share", row] for row in rows]),
        100,
    )
    ids = [provider.id_by_uid(row["uid"]) for row in rows]
    read = TBankHistoryClient(environment, "test-token").batched_instrument_capabilities

    with pytest.raises(RuntimeError, match="empty snapshot selection"):
        await read(provider, [], "account", 10_000_000_000)
    with pytest.raises(RuntimeError, match="duplicate snapshot instrument"):
        await read(provider, [*ids, ids[0]], "account", 10_000_000_000)
    with pytest.raises(RuntimeError, match="unconfigured T-Bank instrument"):
        await read(provider, [*ids, InstrumentId.from_str("OTHER.MOEX")], "account", 10_000_000_000)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await read(provider, ids, "", 10_000_000_000)

    for budget in (0, 120_000_000_001):
        with pytest.raises(RuntimeError, match="invalid capability age budget"):
            await read(provider, ids, "account", budget)


def test_initial_quotes_config_preserves_provider_and_book_limit(tmp_path: Path) -> None:
    """
    Enable an initial quote explicitly without relaxing the shared book limit.
    """
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)

    base = TBankDataClientConfig(
        [],
        "sandbox",
        "test-token",
        provider=provider,
        max_book_age_ns=100,
    )

    config = base.with_initial_quotes(200)
    assert base.initial_quote_max_age_ns is None
    assert config.initial_quote_max_age_ns == 200
    assert config.max_book_age_ns == 100
    with pytest.raises(ValueError, match="initial quote age must be positive"):
        base.with_initial_quotes(0)

    if sys.platform != "win32":
        offline = TBankDataClientConfig(
            [],
            "sandbox",
            "test-token",
            cache_directory=tmp_path,
            offline=True,
        )

        with pytest.raises(ValueError, match="online data client"):
            offline.with_initial_quotes(200)

    trader = TraderId("INITIAL-001")
    node = (
        LiveNode.builder("INITIAL", trader, Environment.SANDBOX)
        .with_reconciliation(False)
        .add_data_client(None, TBankDataClientFactory(), config)
        .build()
    )
    try:
        assert node.trader_id == trader
    finally:
        node.dispose()


def test_order_book_freshness_policy_through_native_factory(tmp_path: Path) -> None:
    """
    Preserve the age limit through provider and cache configuration.
    """
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    assert TBankDataClientConfig([], "sandbox", "test-token").max_book_age_ns is None
    with pytest.raises(ValueError, match="max_book_age_ns"):
        TBankDataClientConfig([], "sandbox", "test-token", max_book_age_ns=0)
    client = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(ValueError, match="max_book_age_ns"):
        client.order_book_depth(
            provider,
            InstrumentId.from_str("SBER-TQBR.MOEX"),
            max_book_age_ns=0,
        )

    config = TBankDataClientConfig(
        [],
        "sandbox",
        "test-token",
        provider=provider,
        cache_directory=tmp_path if sys.platform != "win32" else None,
        max_book_age_ns=2_000_000_001,
    )

    assert config.max_book_age_ns == 2_000_000_001
    trader = TraderId("BOOK-001")
    node = (
        LiveNode.builder("BOOK-AGE", trader, Environment.SANDBOX)
        .with_reconciliation(False)
        .add_data_client(None, TBankDataClientFactory(), config)
        .build()
    )
    try:
        assert node.trader_id == trader
    finally:
        node.dispose()


def _bond_with_terms() -> tuple[Bond, list[dict]]:
    row = {k: v for k, v in SHARE.items() if k != "shareType"} | {
        "ticker": "SU26238RMFS4",
        "isin": "RU000A1038V6",
        "classCode": "TQOB",
        "bondType": "BOND_TYPE_UNSPECIFIED",
        "nominal": {"currency": "rub", "units": "1000"},
        "placementDate": "1970-01-01T00:00:00.000000001Z",
        "maturityDate": "1971-01-01T00:00:00Z",
        "minPriceIncrement": {"nano": 50_000_000},
    }
    provider = TBankInstrumentProvider.from_listings(json.dumps([["bond", row]]), 100)
    item = provider.load_reference(provider.mappings[0][0], json.dumps({"instrument": row}), 101)
    assert isinstance(item, Bond)
    return item, json.loads(provider.bond_terms_json)


def _bond_stop_strategy(
    bond: Bond,
    client: ClientId,
    strategy_id: StrategyId,
    events: list[tuple[str, int]],
    *,
    touched: bool = False,
    day: bool = False,
) -> Strategy:
    class BondStop(Strategy):
        def on_start(self) -> None:
            supports = self.cache.supports_bond_trigger_tif
            assert supports(bond.id, self.strategy_id, TimeInForce.GTD, client)
            assert not supports(bond.id, self.strategy_id, TimeInForce.GTD)
            assert supports(bond.id, self.strategy_id, TimeInForce.DAY, client) == day
            assert not supports(bond.id, self.strategy_id, TimeInForce.IOC, client)
            assert not supports(bond.id, self.strategy_id, TimeInForce.FOK, client)
            self.subscribe_quotes(bond.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == 102:
                factory = (
                    self.order_factory.limit_if_touched
                    if touched
                    else self.order_factory.stop_limit
                )
                self.submit_order(
                    factory(
                        bond.id,
                        OrderSide.BUY,
                        Quantity.from_int(10),
                        price=Price.from_str("65.05"),
                        trigger_price=Price.from_str("65.00"),
                        trigger_type=TriggerType.BID_ASK,
                        emulation_trigger=TriggerType.BID_ASK,
                        time_in_force=TimeInForce.DAY if day else TimeInForce.GTD,
                        expire_time=None if day else 108,
                    ),
                    client_id=client,
                )

        def on_order_released(self, event) -> None:
            events.append(("released", event.ts_event))

        def on_order_submitted(self, event) -> None:
            events.append(("submitted", event.ts_event))

        def on_order_accepted(self, event) -> None:
            events.append(("accepted", event.ts_event))

        def on_order_expired(self, event) -> None:
            events.append(("expired", event.ts_event))

        def on_order_denied(self, event) -> None:
            events.append(("denied", event.ts_event))

        def on_order_filled(self, event) -> None:
            events.append(("filled", event.ts_event))

    return BondStop(StrategyConfig(strategy_id=strategy_id, order_id_tag="001"))


@pytest.mark.parametrize("runner", ["engine", "node", "stream", "missing_terms", "unfunded"])
@pytest.mark.parametrize("touched", [False, True])
@pytest.mark.parametrize("close", [None, 103, 104, 108, 111])
def test_bond_stop_limit_reserves_at_release_and_fills_on_next_quote(
    runner: str,
    touched: bool,
    close: int | None,
    tmp_path: Path,
) -> None:
    """
    Use the native emulator with dated economics first published on the trigger tick.
    """
    bond, terms = _bond_with_terms()
    client = ClientId("MOEX")
    strategy_id = StrategyId("BONDS-001")

    replay = {
        "schema": "nautilus-bond-strategy-replay/v1",
        "dataset": "stop-bond",
        "strategy_id": str(strategy_id),
        "client_id": str(client),
        "book_type": "L1_MBP",
        "opening": {"currency": "RUB", "amount_nanos": 10_000_000_000_000},
        "terms": terms,
        "order_fee": {"currency": "RUB", "amount_nanos": 300_000_000},
        "fee_available_at": 101,
        "fee_source_sha256": "a" * 64,
        "max_depth_age_ns": 30,
        "settlements": [
            {
                "instrument": str(bond.id),
                "terms_id": terms[0]["id"],
                "trade_at": at,
                "settlement_at": 110,
                "available_at": 103,
                "accrual_source_sha256": "b" * 64,
                "accrued_per_bond": "3",
            }
            for at in (103, 104)
        ],
    }

    if close is not None:
        replay["day_sessions"] = [
            {
                "instrument": str(bond.id),
                "opens_at": 102,
                "closes_at": close,
                "available_at": 101,
                "source_sha256": "c" * 64,
            },
        ]

    if runner == "missing_terms":
        replay["settlements"] = replay["settlements"][1:]
    elif runner == "unfunded":
        replay["opening"]["amount_nanos"] = 1_000_000_000

    quotes = [
        QuoteTick(
            bond.id,
            Price.from_str("64.90"),
            Price.from_str(ask),
            Quantity.from_int(10),
            Quantity.from_int(10),
            at,
            at,
        )
        for at, ask in [(102, "65.05" if touched else "64.95"), (103, "65.00"), (104, "65.00")]
    ]

    events: list[tuple[str, int]] = []
    strategy = _bond_stop_strategy(
        bond,
        client,
        strategy_id,
        events,
        touched=touched,
        day=close is not None,
    )
    wire = json.dumps(replay)
    config = BacktestEngineConfig(bypass_logging=True, run_analysis=False)
    if runner in ("engine", "missing_terms", "unfunded"):
        engine = BacktestEngine(config)
        try:
            engine.add_bond_strategy_replay_json(wire, bond)
            engine.add_strategy(strategy)
            engine.add_data(quotes)
            engine.run(start=101, end=111)
            wallet = strategy.cache.account(AccountId("MOEX-001"))
        finally:
            engine.dispose()
    else:
        catalog = ParquetDataCatalog(str(tmp_path))
        catalog.write_quotes(quotes)

        run = BacktestRunConfig(
            venues=[],
            data=[
                BacktestDataConfig(
                    data_type=NautilusDataType.QuoteTick,
                    catalog=DataCatalogConfig(path=str(tmp_path)),
                    instrument_id=bond.id,
                ),
            ],
            start=101,
            end=111,
            engine=config,
            raise_exception=True,
            dispose_on_completion=False,
            chunk_size=1 if runner == "stream" else None,
            bond_strategy=(wire, bond),
        )

        node = BacktestNode([run])
        try:
            node.build()
            node.add_strategy(run.id, strategy)
            node.run()
            wallet = node.get_engine_cache(run.id).account(AccountId("MOEX-001"))
        finally:
            node.dispose()

    assert wallet is not None
    rub = Currency.from_str("RUB")

    if runner in ("missing_terms", "unfunded") or close in (103, 111):
        assert events == [("released", 103), ("denied", 103)]
        assert wallet.balance_total(rub) == Money.from_str(
            "1 RUB" if runner == "unfunded" else "10000 RUB",
        )
    elif close == 104:
        assert events == [
            ("released", 103),
            ("submitted", 103),
            ("accepted", 103),
            ("expired", 104),
        ]
        assert wallet.balance_total(rub) == Money.from_str("10000 RUB")
        assert wallet.balance_free(rub) == Money.from_str("10000 RUB")
    else:
        assert events == [("released", 103), ("submitted", 103), ("accepted", 103), ("filled", 104)]
        assert wallet.balance_total(rub) == Money.from_str("3469.70 RUB")


def _observation_bond() -> Bond:
    return _bond_with_terms()[0]


def test_reported_bond_replay_checks_each_cached_cycle() -> None:
    """
    Recover bond closes and detect incomplete or conflicting archives.
    """
    bond = _observation_bond()
    cache = Cache()
    position_id = PositionId("P-OFZ")

    def fill(index: int) -> OrderFilled:
        return OrderFilled(
            trader_id=TraderId("TESTER-001"),
            strategy_id=StrategyId("EXTERNAL"),
            instrument_id=bond.id,
            client_order_id=ClientOrderId(f"O-{index}"),
            venue_order_id=VenueOrderId(f"V-{index}"),
            account_id=AccountId("TBANK_SANDBOX-001"),
            trade_id=TradeId(f"T-{index}"),
            order_side=OrderSide.BUY if index % 2 else OrderSide.SELL,
            order_type=OrderType.LIMIT,
            last_qty=Quantity.from_int(10),
            last_px=Price.from_str("65.00"),
            currency=bond.quote_currency,
            liquidity_side=LiquiditySide.TAKER,
            event_id=UUID4(),
            ts_event=101 + index,
            ts_init=101 + index,
            reconciliation=True,
            position_id=position_id,
            commission=Money.from_str("0.25 RUB"),
        )

    with pytest.raises(ValueError, match="must open long"):
        Position.from_reported_bond_fill(bond, fill(2))

    position = Position.from_reported_bond_fill(bond, fill(1))
    for index in range(2, 6):
        position.apply(fill(index))

    first, second = position.replay_closed_cycles()
    assert first.is_closed
    assert second.is_closed
    assert position.is_open
    assert first.realized_pnl is None
    assert second.realized_pnl is None
    assert cache.position_archive_needs_recovery(position)
    cache.snapshot_position(first)
    assert cache.position_archive_needs_recovery(position)
    cache.snapshot_position(second)
    assert not cache.position_archive_needs_recovery(position)
    snapshots = cache.position_trade_snapshots(position_id)
    assert [[event.trade_id for event in cycle.events()] for cycle in snapshots] == [
        [TradeId("T-1"), TradeId("T-2")],
        [TradeId("T-3"), TradeId("T-4")],
    ]
    assert [event.trade_id for event in position.events()] == [TradeId("T-5")]
    cache.snapshot_position(first)

    with pytest.raises(ValueError, match="archive conflicts"):
        cache.position_archive_needs_recovery(position)


def _capture_bond_valuation(
    strategy: Strategy,
    bond: Bond,
    terms: list[dict],
    account: AccountId,
    flat: bool,
    valuations: list,
) -> None:
    now = strategy.clock.timestamp_ns()
    if now == 104:
        strategy.cache.add_instrument_close(
            InstrumentClose(
                bond.id,
                Price.from_str("65.00"),
                InstrumentCloseType.END_OF_SESSION,
                102,
                103,
            ),
        )

    quote = {
        "instrument": str(bond.id),
        "terms_id": terms[0]["id"],
        "trade_at": now,
        "settlement_at": now,
        "available_at": now,
        "accrual_source_sha256": "c" * 64,
        "clean_percent": "65.00",
        "accrued_per_bond": "3",
    }

    def valuation():
        return strategy.portfolio.bond_close_valuation_nanos(
            account,
            json.dumps(terms),
            json.dumps(quote),
            14,
        )

    if flat:
        with pytest.raises(ValueError, match="no net bond position"):
            valuation()
    else:
        valuations.append(valuation())


def _bond_partial_replay(bond: Bond, terms: list[dict]) -> dict:
    key = str(bond.id)

    policy = {
        "instrument": key,
        "at": 101,
        "source_sha256": "b" * 64,
        "fee_per_unit": {"currency": "RUB", "amount_nanos": 100_000_000},
        "max_age_ns": 30,
    }

    actions = [{"enable_auto_match": policy}]

    for at, side, price in [(102, OrderSide.SELL, "65.00"), (109, OrderSide.BUY, "66.00")]:
        evidence = {
            "instrument": key,
            "terms_id": terms[0]["id"],
            "trade_at": at,
            "settlement_at": at + 6,
            "available_at": at,
            "accrual_source_sha256": "c" * 64,
            "accrued_per_bond": "3",
        }

        actions.append(
            {"bond_settlement_window": {"evidence": evidence, "end_exclusive": at + 5}},
        )

        for ts in (at + 2, at + 3):
            order = BookOrder(side, Price.from_str(price), Quantity.from_int(10), ts)
            delta = OrderBookDelta(bond.id, BookAction.ADD, order, 0, ts, ts, ts)
            actions.append({"market_delta": delta.to_dict()})

    return {
        "schema": "nautilus-mixed-strategy-replay/v1",
        "strategy_id": "BONDS-001",
        "instruments": [{"instrument": key, "treatment": "bond"}],
        "historical": {
            "schema": "nautilus-historical-mixed-replay/v1",
            "venue": "MOEX",
            "dataset": "partial-bonds",
            "opening_cash_nanos": "20000000000000",
            "terms": terms,
            "actions": actions,
            "samples": [{"at": at, "marks": []} for at in (101, 120)],
            "max_mark_age_ns": 0,
        },
    }


def _mixed_bond_stop_portfolio(funded: bool):
    bond, terms = _bond_with_terms()
    replay = _bond_partial_replay(bond, terms)
    provider, (equity,) = TBankInstrumentProvider.from_shares(
        json.dumps([SHARE | {"uid": "sber-uid"}]),
        100,
    )
    replay["instruments"].append({"instrument": str(equity.id), "treatment": "stock"})
    history = replay["historical"]
    history["terms"].extend(json.loads(provider.snapshot_json())["selection"]["terms"])
    # The stock reserves RUB 100. The bond needs RUB 13,060 plus RUB 2 in fees.
    history["opening_cash_nanos"] = str(13_162_000_000_000 - (0 if funded else 1))

    policy = {
        "instrument": str(equity.id),
        "at": 101,
        "fee_per_unit": {"currency": "RUB", "amount_nanos": 0},
        "source_sha256": "d" * 64,
        "max_age_ns": 10,
    }

    history["actions"].insert(0, {"enable_auto_match": policy})
    history["actions"].insert(
        2,
        {"market_delta": OrderBookDelta.clear(equity.id, 1, 102, 102).to_dict()},
    )
    return bond, equity, json.dumps(replay)


def _bond_day_sessions(wire: str, bond: Bond, close: int = 106) -> str:
    replay = json.loads(wire)
    actions = replay["historical"]["actions"]

    for start, end in [(102, close), (110, 114)]:
        session = {
            "instrument": str(bond.id),
            "opens_at": start,
            "closes_at": end,
            "available_at": 101,
            "source_sha256": "e" * 64,
        }

        index = next(
            i
            for i, action in enumerate(actions)
            if action.get("market_delta", {}).get("ts_init", 0) > start
        )
        actions.insert(index, {"day_session": session})
    return json.dumps(replay)


@pytest.mark.parametrize("scheduled", [False, True])
@pytest.mark.parametrize("explicit", [False, True])
def test_mixed_bond_trigger_capabilities(scheduled: bool, explicit: bool) -> None:
    """
    Query the exact strategy route at startup before funding or matching.
    """
    bond, equity, wire = _mixed_bond_stop_portfolio(False)
    owner = StrategyId("BONDS-001")
    client = ClientId("MOEX") if explicit else None
    if explicit:
        wire = json.dumps(json.loads(wire) | {"client_id": "MOEX"})

    if scheduled:
        wire = _bond_day_sessions(wire, bond)

    supported = set()

    class Probe(Strategy):
        def on_start(self) -> None:
            check = self.cache.supports_bond_trigger_tif
            other = None if explicit else ClientId("MOEX")

            for tif in (
                TimeInForce.GTD,
                TimeInForce.DAY,
                TimeInForce.IOC,
                TimeInForce.FOK,
                TimeInForce.GTC,
            ):
                assert not check(bond.id, StrategyId("OTHER-001"), tif, client)
                assert not check(equity.id, self.strategy_id, tif, client)
                assert not check(bond.id, self.strategy_id, tif, other)
                if check(bond.id, self.strategy_id, tif, client):
                    supported.add(tif)

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(wire, [bond, equity])
        engine.add_strategy(Probe(StrategyConfig(strategy_id=owner)))
        engine.run(start=100, end=120)
    finally:
        engine.dispose()

    expected = {TimeInForce.GTD, TimeInForce.IOC, TimeInForce.FOK}
    if scheduled:
        expected.add(TimeInForce.DAY)
    assert supported == expected


class _MixedStop(Strategy):
    bond_id: InstrumentId
    equity_id: InstrumentId
    observed: list
    bond_tif = TimeInForce.GTD
    touched = False
    execution_client: ClientId | None = None

    def on_start(self) -> None:
        if self.clock.timestamp_ns() < 102:
            self.clock.set_time_alert_ns("enter", 102)

    def on_time_event(self, event) -> None:
        if event.name not in ("enter", "exit"):
            return

        factory = (
            self.order_factory.limit_if_touched if self.touched else self.order_factory.stop_limit
        )

        if event.name == "exit":
            self.submit_order(
                factory(
                    self.bond_id,
                    OrderSide.SELL,
                    Quantity.from_int(20),
                    price=Price.from_str("64.90"),
                    trigger_price=Price.from_str("65.00" if self.touched else "64.90"),
                    trigger_type=TriggerType.BID_ASK,
                    emulation_trigger=TriggerType.BID_ASK,
                    reduce_only=True,
                    time_in_force=self.bond_tif,
                    expire_time=114 if self.bond_tif == TimeInForce.GTD else None,
                ),
                client_id=self.execution_client,
            )
            return
        self.submit_order(
            self.order_factory.limit(
                self.equity_id,
                OrderSide.BUY,
                Quantity.from_int(10),
                Price.from_str("10.00"),
                time_in_force=TimeInForce.GTD,
                expire_time=107,
            ),
            client_id=self.execution_client,
        )
        self.submit_order(
            factory(
                self.bond_id,
                OrderSide.BUY,
                Quantity.from_int(20),
                price=Price.from_str("65.00"),
                trigger_price=Price.from_str("65.00"),
                trigger_type=TriggerType.BID_ASK,
                emulation_trigger=TriggerType.BID_ASK,
                time_in_force=self.bond_tif,
                expire_time=106 if self.bond_tif == TimeInForce.GTD else None,
            ),
            client_id=self.execution_client,
        )

    def on_order_released(self, event) -> None:
        self.observed.append(("released", event.ts_event))

    def on_order_denied(self, event) -> None:
        self.observed.append(("denied", event.ts_event, event.reason))

    def on_order_accepted(self, event) -> None:
        self.observed.append(("accepted", event.ts_event, event.instrument_id))

    def on_order_expired(self, event) -> None:
        self.observed.append(("expired", event.ts_event, event.instrument_id))

    def on_order_canceled(self, event) -> None:
        order = self.cache.order(event.client_order_id)
        self.observed.append(("canceled", event.ts_event, order.time_in_force, order.leaves_qty))

    def on_order_filled(self, event) -> None:
        self.observed.append(("filled", event.ts_event, event.instrument_id))

        if self.portfolio.net_position(self.bond_id) == 20:
            self.clock.set_time_alert_ns("exit", 110)


@pytest.mark.parametrize("stale", [False, True])
@pytest.mark.parametrize("tif", [TimeInForce.IOC, TimeInForce.FOK])
def test_mixed_bond_buy_requires_executable_depth_at_release(stale: bool, tif: TimeInForce) -> None:
    """
    Cancel an immediate buy before the first ask or after the last ask has gone stale.
    """
    bond, equity, wire = _mixed_bond_stop_portfolio(True)
    replay = json.loads(wire)
    replay["client_id"] = "MOEX"
    at = 103

    if stale:
        at = 106

        for action in replay["historical"]["actions"]:
            policy = action.get("enable_auto_match")
            if policy and policy["instrument"] == str(bond.id):
                policy["max_age_ns"] = 1
            delta = action.get("market_delta")
            if delta and delta["ts_init"] == 105:
                delta["ts_init"] = delta["ts_event"] = 104

    strategy = _MixedStop(StrategyConfig(strategy_id=StrategyId("BONDS-001")))
    strategy.bond_id = bond.id
    strategy.equity_id = equity.id
    strategy.observed = []
    strategy.bond_tif = tif
    strategy.execution_client = ClientId("MOEX")

    quote = QuoteTick(
        bond.id,
        Price.from_str("64.95"),
        Price.from_str("65.00"),
        Quantity.from_int(20),
        Quantity.from_int(20),
        at,
        at,
    )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(json.dumps(replay), [bond, equity])
        engine.add_strategy(strategy)
        engine.add_data([quote])
        engine.run(start=100, end=120)
        report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
    finally:
        engine.dispose()

    assert report["complete"]
    assert int(report["performance"]["pnl_nanos"]) == 0
    assert strategy.observed == [
        ("accepted", 102, equity.id),
        ("released", at),
        ("accepted", at, bond.id),
        ("canceled", at, tif, Quantity.from_int(20)),
        ("expired", 107, equity.id),
    ]


@pytest.mark.parametrize(
    ("best_units", "next_price", "profit"),
    [(5, "65.00", 201), (10, "65.05", 206)],
)
def test_mixed_bond_fok_preserves_depth_and_cash_for_retry(
    best_units: int,
    next_price: str,
    profit: int,
) -> None:
    """
    Reject split lots or out-of-limit depth, then fill using the original best ask.
    """
    bond, equity, wire = _mixed_bond_stop_portfolio(True)
    replay = json.loads(wire)
    actions = replay["historical"]["actions"]

    for action in actions:
        delta = action.get("market_delta")
        if delta and delta["ts_init"] in (104, 105):
            best = delta["ts_init"] == 104
            delta["order"]["price"] = "64.95" if best else next_price
            delta["order"]["size"] = str(best_units if best else 20 - best_units)
            delta["ts_init"] = delta["ts_event"] = 103

    # Only the initial and additional orders together supply a complete level.
    offer = BookOrder(OrderSide.SELL, Price.from_str("64.95"), Quantity.from_int(best_units), 106)
    extra = OrderBookDelta(bond.id, BookAction.ADD, offer, 0, 106, 104, 104)
    index = next(
        i
        for i, action in enumerate(actions)
        if action.get("market_delta", {}).get("sequence") == 105
    )
    actions.insert(index + 1, {"market_delta": extra.to_dict()})

    original = BookOrder(
        OrderSide.SELL,
        Price.from_str(next_price),
        Quantity.from_int(20 - best_units),
        105,
    )

    withdraw = OrderBookDelta(bond.id, BookAction.DELETE, original, 0, 107, 106, 106)
    actions.insert(index + 2, {"market_delta": withdraw.to_dict()})

    class RetryBuy(_MixedStop):
        def on_start(self) -> None:
            super().on_start()
            self.clock.set_time_alert_ns("retry", 105)

        def on_time_event(self, event) -> None:
            if event.name != "retry":
                super().on_time_event(event)
                return
            self.submit_order(
                self.order_factory.limit(
                    bond.id,
                    OrderSide.BUY,
                    Quantity.from_int(20),
                    Price.from_str("65.00"),
                    time_in_force=TimeInForce.FOK,
                ),
            )

    strategy = RetryBuy(StrategyConfig(strategy_id=StrategyId("BONDS-001")))
    strategy.bond_id = bond.id
    strategy.equity_id = equity.id
    strategy.observed = []
    strategy.bond_tif = TimeInForce.FOK
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(json.dumps(replay), [bond, equity])
        engine.add_strategy(strategy)
        engine.add_data(
            [
                QuoteTick(
                    bond.id,
                    Price.from_str(bid),
                    Price.from_str("65.00"),
                    Quantity.from_int(20),
                    Quantity.from_int(20),
                    ts,
                    ts,
                )
                for ts, bid in [(103, "64.95"), (113, "64.90")]
            ],
        )
        engine.run(start=100, end=120)
        report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
    finally:
        engine.dispose()

    assert strategy.observed[1:5] == [
        ("released", 103),
        ("accepted", 103, bond.id),
        ("canceled", 103, TimeInForce.FOK, Quantity.from_int(20)),
        ("accepted", 105, bond.id),
    ]
    assert [row[1] for row in strategy.observed if row[0] == "filled"] == (
        [105, 105, 113] if best_units == 5 else [105, 113]
    )
    assert report["complete"]
    assert int(report["performance"]["pnl_nanos"]) == profit * 1_000_000_000


@pytest.mark.parametrize(
    ("second_price", "second_size", "winner"),
    [("65.00", 20, 0), ("65.05", 20, 1), ("65.05", 40, 0)],
)
def test_mixed_bond_fok_uses_remaining_depth_in_price_time_order(
    second_price: str,
    second_size: int,
    winner: int,
) -> None:
    """
    Two independent FOK limits compete for thirty units in one matching pass.
    """
    bond, equity, wire = _mixed_bond_stop_portfolio(True)
    replay = json.loads(wire)
    replay["historical"]["opening_cash_nanos"] = str(60_000_000_000_000)

    for action in replay["historical"]["actions"]:
        delta = action.get("market_delta")
        if not delta:
            continue

        if delta["ts_init"] in (104, 105):
            delta["order"]["size"] = "20" if delta["ts_init"] == 104 else "10"
            delta["ts_init"] = delta["ts_event"] = 103
        elif delta["ts_init"] in (111, 112):
            delta["order"]["price"] = "64.95"

    owner = StrategyId("BONDS-001")
    observed = []

    class CompetingLimits(Strategy):
        def on_start(self) -> None:
            self.clock.set_time_alert_ns("buy", 103)
            self.clock.set_time_alert_ns("sell", 113)

        def on_time_event(self, event) -> None:
            if event.name == "buy":
                orders = [
                    self.order_factory.limit(
                        bond.id,
                        OrderSide.BUY,
                        Quantity.from_int(size),
                        Price.from_str(price),
                        time_in_force=TimeInForce.FOK,
                    )
                    for price, size in [("65.00", 20), (second_price, second_size)]
                ]
                self.members = [order.client_order_id for order in orders]
                self.submit_order_list(orders)
                return

            observed.extend(self.cache.order(key).status for key in self.members)
            ((position, units),) = self.portfolio.closable_bond_positions(
                bond.id,
                AccountId("MOEX-001"),
                owner,
            )
            assert units == 20
            self.submit_order(
                self.order_factory.limit(
                    bond.id,
                    OrderSide.SELL,
                    Quantity.from_int(20),
                    Price.from_str("64.90"),
                    time_in_force=TimeInForce.FOK,
                    reduce_only=True,
                ),
                position_id=position,
            )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(json.dumps(replay), [bond, equity])
        engine.add_strategy(CompetingLimits(StrategyConfig(strategy_id=owner)))
        engine.run(start=100, end=120)
        report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
    finally:
        engine.dispose()

    assert observed[winner] == OrderStatus.FILLED
    assert observed[1 - winner] == OrderStatus.CANCELED
    assert report["complete"]
    assert int(report["performance"]["pnl_nanos"]) == -14_000_000_000


def _immediate_bond_depth(wire: str, immediate_units: int, split: bool) -> str:
    replay = json.loads(wire)
    for action in replay["historical"]["actions"]:
        delta = action.get("market_delta")
        if delta and delta["ts_init"] in (111, 112):
            original = delta["ts_init"]
            if split and original == 112:
                delta["order"]["price"] = "65.90"
            at = 111 if (original - 110) * 10 <= immediate_units else 112
            delta["ts_event"] = delta["ts_init"] = at
    # A partially sold position can be reserved again after settlement at 115.
    actions = replay["historical"]["actions"]
    publication = next(
        action["bond_settlement_window"]["evidence"]
        for action in actions
        if "bond_settlement_window" in action
    )
    actions.append(
        {
            "bond_settlement_window": {
                "evidence": publication
                | {"trade_at": 116, "available_at": 116, "settlement_at": 119},
                "end_exclusive": 119,
            },
        },
    )
    return json.dumps(replay)


class _MixedImmediateExit(_MixedStop):
    exit_tif: TimeInForce

    def on_start(self) -> None:
        super().on_start()

        # A restart after the final entry fill must restore its pending exit alert.
        if self.clock.timestamp_ns() < 110 and self.portfolio.net_position(self.bond_id) == 20:
            self.clock.set_time_alert_ns("exit", 110)

        if self.clock.timestamp_ns() < 117:
            self.clock.set_time_alert_ns("retry", 117)

    def on_time_event(self, event) -> None:
        if event.name == "exit":
            self.bond_tif = self.exit_tif

        if event.name != "retry":
            super().on_time_event(event)
            return
        remaining = self.portfolio.available_bond_quantity(self.bond_id, AccountId("MOEX-001"))
        self.observed.append(("available", self.clock.timestamp_ns(), remaining))
        if remaining:
            self.submit_order(
                self.order_factory.limit(
                    self.bond_id,
                    OrderSide.SELL,
                    Quantity.from_int(int(remaining)),
                    Price.from_str("64.90"),
                    time_in_force=self.exit_tif,
                    reduce_only=True,
                ),
            )


@pytest.mark.parametrize("checkpoint_at", [104, 105, 107, 110, 111, 117])
@pytest.mark.parametrize(
    ("tif", "immediate_units", "filled", "split"),
    [
        (TimeInForce.IOC, 0, 0, False),
        (TimeInForce.IOC, 10, 10, False),
        (TimeInForce.IOC, 20, 20, False),
        (TimeInForce.FOK, 0, 0, False),
        (TimeInForce.FOK, 10, 0, True),
        (TimeInForce.FOK, 20, 20, True),
        (TimeInForce.FOK, 20, 20, False),
    ],
)
@pytest.mark.parametrize("touched", [False, True])
def test_mixed_bond_immediate_limit_across_restart(
    tif: TimeInForce,
    immediate_units: int,
    filled: int,
    split: bool,
    checkpoint_at: int,
    touched: bool,
) -> None:
    """
    Recover immediate sell stops and retry any unfilled quantity.
    """
    bond, equity, wire = _mixed_bond_stop_portfolio(True)
    wire = _immediate_bond_depth(wire, immediate_units, split)

    def probe() -> _MixedImmediateExit:
        strategy = _MixedImmediateExit(StrategyConfig(strategy_id=StrategyId("BONDS-001")))
        strategy.exit_tif = tif
        strategy.touched = touched
        strategy.bond_id = bond.id
        strategy.equity_id = equity.id
        strategy.observed = []
        return strategy

    first = probe()
    restored = probe()
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(wire, [bond, equity])
        engine.add_strategy(first)
        engine.add_data(
            [
                QuoteTick(
                    bond.id,
                    Price.from_str(bid),
                    Price.from_str("65.00"),
                    Quantity.from_int(20),
                    Quantity.from_int(20),
                    ts,
                    ts,
                )
                for ts, bid in [(103, "64.95"), (111, "65.00" if touched else "64.90")]
            ],
        )
        engine.request_mixed_strategy_checkpoint(checkpoint_at)
        engine.run(start=100, end=120)
        checkpoint, digest = engine.take_mixed_strategy_checkpoint()
        report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
    finally:
        engine.dispose()

    left = 20 - filled
    levels = 2 if split else 1
    expected = [("released", 111), ("accepted", 111, bond.id)]
    if filled:
        expected.extend([("filled", 111, bond.id)] * levels)

    if left:
        expected.append(("canceled", 111, tif, Quantity.from_int(left)))
    retry = [("available", 117, left)]
    if left:
        retry.append(("accepted", 117, bond.id))
        retry.extend([("filled", 117, bond.id)] * levels)
    assert first.observed[6:] == expected + retry
    assert report["complete"]
    assert int(report["performance"]["pnl_nanos"]) == (
        186_000_000_000 if split else 196_000_000_000
    )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_strategy(restored)
        engine.set_trading_state(TradingState.REDUCING)
        engine.run_recovered_mixed_strategy_json(
            wire,
            [bond, equity],
            checkpoint,
            digest,
            json.loads(checkpoint)["revision"],
            checkpoint_at,
            120,
        )
        assert restored.observed == [row for row in first.observed if row[1] > checkpoint_at]
        assert json.loads(engine.mixed_run_reports_json())["accounts"][0] == report
    finally:
        engine.dispose()


def test_mixed_bond_requirements_use_published_windows_and_native_units() -> None:
    """
    Price the same buy and sale submitted through the mixed strategy route.
    """
    bond, equity, wire = _mixed_bond_stop_portfolio(True)
    account = AccountId("MOEX-001")
    owner = StrategyId("BONDS-001")
    previews = {}

    class PreviewStop(_MixedStop):
        def on_start(self) -> None:
            super().on_start()

            for at in (101, 107, 109, 114):
                self.clock.set_time_alert_ns("preview-" + str(at), at)

        def on_time_event(self, event) -> None:
            now = self.clock.timestamp_ns()
            side = OrderSide.SELL if now >= 109 else OrderSide.BUY
            limit = Price.from_str("64.90" if side == OrderSide.SELL else "65.00")

            def preview(units, wallet=account, strategy=owner, price=limit):
                return self.portfolio.bond_order_requirements(
                    bond.id,
                    wallet,
                    strategy,
                    side,
                    Quantity.from_int(units),
                    price,
                )

            previews[now] = (preview(20), preview(10))
            assert preview(1) is None
            assert preview(20, wallet=AccountId("MOEX-002")) is None
            assert preview(20, strategy=StrategyId("OTHER-001")) is None
            assert preview(20, price=Price.from_str("64.91")) is None
            super().on_time_event(event)

    probe = PreviewStop(StrategyConfig(strategy_id=owner))
    probe.bond_id = bond.id
    probe.equity_id = equity.id
    probe.observed = []
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(wire, [bond, equity])
        engine.add_strategy(probe)
        engine.add_data(
            [
                QuoteTick(
                    bond.id,
                    Price.from_str(bid),
                    Price.from_str("65.00"),
                    Quantity.from_int(20),
                    Quantity.from_int(20),
                    ts,
                    ts,
                )
                for ts, bid in [(103, "64.95"), (111, "64.90")]
            ],
        )
        engine.run(start=100, end=120)
        report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
    finally:
        engine.dispose()

    for at in (101, 107, 114):
        assert previews[at] == (None, None)

    for at in (102, 109, 110):
        full, half = previews[at]
        assert full.settlement_ns == (108 if at == 102 else 115)
        assert full.accrued_nanos == 60_000_000_000
        assert full.fee_bound_nanos == 2_000_000_000
        assert half.fee_bound_nanos == 1_000_000_000
        assert full.cash_required_nanos == 2 * half.cash_required_nanos
    buy, sell = previews[102][0], previews[110][0]
    assert buy.cash_required_nanos == 13_062_000_000_000
    assert buy.title_required == 0
    assert sell.cash_required_nanos == 2_000_000_000
    assert sell.title_required == 20
    assert report["complete"]
    assert int(report["performance"]["pnl_nanos"]) == 196_000_000_000


@pytest.mark.parametrize("release", [False, True])
def test_managed_bond_stop_expiry_survives_mixed_restart(release: bool) -> None:
    """
    Cancel a held stop locally or expire the released limit through dated settlement.
    """
    bond, equity, wire = _mixed_bond_stop_portfolio(True)
    replay = json.loads(wire)
    # Remove executable asks while retaining the later bid depth.
    replay["historical"]["actions"] = [
        action
        for action in replay["historical"]["actions"]
        if action.get("market_delta", {}).get("ts_init") not in (104, 105)
    ]
    wire = json.dumps(replay)
    config = StrategyConfig(strategy_id=StrategyId("BONDS-001"), manage_gtd_expiry=True)

    class ManagedStop(_MixedStop):
        def on_order_canceled(self, event) -> None:
            self.observed.append(("canceled", event.ts_event, event.instrument_id))

    def probe() -> ManagedStop:
        strategy = ManagedStop(config)
        strategy.bond_id = bond.id
        strategy.equity_id = equity.id
        strategy.observed = []
        return strategy

    original = probe()
    restored = probe()
    at = 103

    quote = QuoteTick(
        bond.id,
        Price.from_str("64.90"),
        Price.from_str("65.00" if release else "64.95"),
        Quantity.from_int(20),
        Quantity.from_int(20),
        at,
        at,
    )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(wire, [bond, equity])
        engine.add_strategy(original)
        engine.add_data([quote])
        engine.request_mixed_strategy_checkpoint(at)
        engine.run(start=100, end=120)
        checkpoint, digest = engine.take_mixed_strategy_checkpoint()
        expected = json.loads(engine.mixed_run_reports_json())
    finally:
        engine.dispose()

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_strategy(restored)
        engine.run_recovered_mixed_strategy_json(
            wire,
            [bond, equity],
            checkpoint,
            digest,
            json.loads(checkpoint)["revision"],
            at,
            120,
        )
        assert json.loads(engine.mixed_run_reports_json()) == expected
    finally:
        engine.dispose()

    terminal = ("expired" if release else "canceled", 106, bond.id)
    assert original.observed[0] == ("accepted", 102, equity.id)
    assert original.observed[1:-2] == (
        [("released", 103), ("accepted", 103, bond.id)] if release else []
    )
    assert original.observed[-2:] == [terminal, ("expired", 107, equity.id)]
    assert restored.observed == original.observed[-2:]


@pytest.mark.parametrize("close", [103, 104])
def test_mixed_bond_day_stop_cannot_trade_at_session_close(close: int) -> None:
    """
    Reject release at close or expire the accepted limit before a crossing depth update.
    """
    bond, equity, wire = _mixed_bond_stop_portfolio(True)
    strategy = _MixedStop(StrategyConfig(strategy_id=StrategyId("BONDS-001")))
    strategy.bond_id = bond.id
    strategy.equity_id = equity.id
    strategy.bond_tif = TimeInForce.DAY
    strategy.observed = []

    quote = QuoteTick(
        bond.id,
        Price.from_str("64.95"),
        Price.from_str("65.00"),
        Quantity.from_int(20),
        Quantity.from_int(20),
        103,
        103,
    )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_mixed_strategy_replay_json(_bond_day_sessions(wire, bond, close), [bond, equity])
        engine.add_strategy(strategy)
        engine.add_data([quote])
        engine.run(start=100, end=120)
        report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
    finally:
        engine.dispose()

    assert report["complete"]
    assert int(report["performance"]["pnl_nanos"]) == 0
    assert strategy.observed[:2] == [("accepted", 102, equity.id), ("released", 103)]
    assert strategy.observed[-1] == ("expired", 107, equity.id)
    if close == 103:
        assert len(strategy.observed) == 4
        assert strategy.observed[2][:2] == ("denied", 103)
        assert "no published DAY session" in strategy.observed[2][2]
    else:
        assert strategy.observed[2:-1] == [("accepted", 103, bond.id), ("expired", 104, bond.id)]


@pytest.mark.parametrize("bond_tif", [TimeInForce.GTD, TimeInForce.DAY])
@pytest.mark.parametrize(("funded", "at"), [(False, 102), (True, 102), (True, 104), (True, 110)])
def test_mixed_bond_stop_shares_collateral_with_working_stock_order(
    bond_tif: TimeInForce,
    funded: bool,
    at: int,
    tmp_path: Path,
) -> None:
    """
    Recover bond stops sharing cash with a working stock order.
    """
    bond, equity, wire = _mixed_bond_stop_portfolio(funded)
    client = None

    if bond_tif == TimeInForce.DAY:
        client = ClientId("MOEX")
        replay = json.loads(_bond_day_sessions(wire, bond))
        replay["client_id"] = str(client)
        wire = json.dumps(replay)

    def strategy(observed: list) -> _MixedStop:
        probe = _MixedStop(StrategyConfig(strategy_id=StrategyId("BONDS-001")))
        probe.bond_id = bond.id
        probe.equity_id = equity.id
        probe.observed = observed
        probe.bond_tif = bond_tif
        probe.execution_client = client
        return probe

    events = []

    quotes = [
        QuoteTick(
            bond.id,
            Price.from_str(bid),
            Price.from_str("65.00"),
            Quantity.from_int(20),
            Quantity.from_int(20),
            ts,
            ts,
        )
        for ts, bid in [(103, "64.95"), (111, "64.90")]
    ]

    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_quotes(quotes)

    feed = BacktestDataConfig(
        data_type=NautilusDataType.QuoteTick,
        catalog=DataCatalogConfig(path=str(tmp_path)),
        instrument_id=bond.id,
    )

    run = BacktestRunConfig(
        venues=[],
        data=[feed],
        chunk_size=1,
        start=100,
        end=120,
        raise_exception=True,
        dispose_on_completion=False,
        mixed_strategy=(wire, [bond, equity]),
        mixed_checkpoint_at=at,
    )

    node = BacktestNode([run])
    try:
        node.build()
        node.add_strategy(run.id, strategy(events))
        (result,) = node.run()
        checkpoint, digest = node.take_mixed_strategy_checkpoint(run.id)
        report = json.loads(result.summary["mixed_run_reports_json"])["accounts"][0]
    finally:
        node.dispose()

    resumed = []
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_strategy(strategy(resumed))
        state = TradingState.REDUCING if at == 110 else TradingState.ACTIVE
        engine.set_trading_state(state)
        engine.run_recovered_mixed_strategy_json(
            wire,
            [bond, equity],
            checkpoint,
            digest,
            json.loads(checkpoint)["revision"],
            at,
            120,
        )
        assert engine.trading_state == state
        assert json.loads(engine.mixed_run_reports_json())["accounts"][0] == report
    finally:
        engine.dispose()

    assert resumed == [event for event in events if event[1] > at]
    assert events[:2] == [("accepted", 102, equity.id), ("released", 103)]
    assert report["complete"]

    if funded:
        assert events[2:] == [
            ("accepted", 103, bond.id),
            ("filled", 104, bond.id),
            ("filled", 105, bond.id),
            ("expired", 107, equity.id),
            ("released", 111),
            ("accepted", 111, bond.id),
            ("filled", 111, bond.id),
            ("filled", 112, bond.id),
        ]
        assert int(report["performance"]["pnl_nanos"]) == 196_000_000_000
    else:
        assert events[2][:2] == ("denied", 103)
        assert "insufficient shared cash collateral" in events[2][2]
        assert events[3:] == [("expired", 107, equity.id)]
        assert int(report["performance"]["pnl_nanos"]) == 0


@pytest.mark.parametrize("use_node", [False, True])
def test_bond_partial_fills_update_strategy_positions_before_settlement(use_node: bool) -> None:
    """
    Expose each fill immediately and preserve the quantity across both settlements.
    """
    bond, terms = _bond_with_terms()
    replay = _bond_partial_replay(bond, terms)

    observed = []
    valuations = []

    class BondTrader(Strategy):
        def on_start(self) -> None:
            for at in (103, 106, 109, 110, 113, 116):
                self.clock.set_time_alert_ns(str(at), at)

        def capture(self) -> None:
            account = AccountId("MOEX-001")
            other = AccountId("MOEX-002")
            flat = self.portfolio.net_position(bond.id) == 0
            assert self.portfolio.is_completely_net_flat() == flat
            assert self.portfolio.is_completely_net_flat(account_id=account) == flat
            assert self.portfolio.net_position(bond.id, account_id=other) == 0
            assert self.portfolio.is_completely_net_flat(account_id=other)
            _capture_bond_valuation(self, bond, terms, account, flat, valuations)
            observed.append(
                (
                    self.clock.timestamp_ns(),
                    self.portfolio.net_position(bond.id),
                    self.portfolio.net_position(bond.id, account_id=account),
                ),
            )

        def on_time_event(self, _event) -> None:
            now = self.clock.timestamp_ns()
            if now not in (103, 110):
                self.capture()
                return

            self.submit_order(
                self.order_factory.limit(
                    bond.id,
                    OrderSide.BUY if now == 103 else OrderSide.SELL,
                    Quantity.from_int(20),
                    Price.from_str("65.00" if now == 103 else "66.00"),
                    time_in_force=TimeInForce.GTD,
                    expire_time=now + 3,
                ),
            )

        def on_order_filled(self, _event) -> None:
            self.capture()

    strategy = BondTrader(StrategyConfig(strategy_id=StrategyId("BONDS-001")))
    wire = json.dumps(replay)

    if use_node:
        config = BacktestRunConfig(
            venues=[],
            data=[],
            start=100,
            end=120,
            raise_exception=True,
            mixed_strategy=(wire, [bond]),
        )

        node = BacktestNode([config])
        try:
            node.build()
            node.add_strategy(config.id, strategy)
            (result,) = node.run()
            report = json.loads(result.summary["mixed_run_reports_json"])["accounts"][0]
        finally:
            node.dispose()
    else:
        engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
        try:
            engine.add_mixed_strategy_replay_json(wire, [bond])
            engine.add_strategy(strategy)
            engine.run(start=100, end=120)
            report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
        finally:
            engine.dispose()

    assert observed == [
        (104, 10, 10),
        (105, 20, 20),
        (106, 20, 20),
        (109, 20, 20),
        (111, 10, 10),
        (112, 0, 0),
        (113, 0, 0),
        (116, 0, 0),
    ]
    assert valuations == [
        (
            Currency.from_str("RUB"),
            650_000_000_000 * qty,
            3_000_000_000 * qty,
            653_000_000_000 * qty,
        )
        for qty in (10, 20, 20, 20, 10)
    ]
    assert report["complete"]
    # One percentage point on 20 bonds at RUB 1,000 par, less RUB 4 in fees.
    assert int(report["performance"]["pnl_nanos"]) == 196_000_000_000


def _bond_observation_engine(item: Bond) -> BacktestEngine:
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    engine.add_venue(
        venue=item.id.venue,
        oms_type=OmsType.NETTING,
        account_type=AccountType.CASH,
        book_type=BookType.L2_MBP,
        starting_balances=[Money.from_str("20000 RUB")],
        fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
    )
    engine.add_instrument(item)
    return engine


def test_bond_clean_price_tracks_bid_ask_and_last_on_strategy_clock() -> None:
    """
    Expire each source by exchange time while retaining the other source independently.
    """
    item = _observation_bond()
    bid = Price.from_str("99.25")
    ask = Price.from_str("99.35")
    last = Price.from_str("99.30")
    size = Quantity.from_int(20)
    quote = QuoteTick(item.id, bid, ask, size, size, 150, 160)
    trade = TradeTick(item.id, last, size, AggressorSide.BUY, TradeId("OBS"), 160, 170)
    seen = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(item.id)
            self.subscribe_trades(item.id)

        def capture(self) -> None:
            seen.append(
                tuple(
                    self.portfolio.bond_clean_price(item.id, source, 10)
                    for source in (PriceType.BID, PriceType.ASK, PriceType.LAST, PriceType.MID)
                ),
            )

        def on_quote(self, _event: QuoteTick) -> None:
            self.capture()

        def on_trade(self, _event: TradeTick) -> None:
            self.capture()

    engine = _bond_observation_engine(item)
    try:
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data([quote])
        engine.add_data([trade])
        engine.run()
        assert seen == [(bid, ask, None, None), (None, None, last, None)]
    finally:
        engine.dispose()


def test_bond_observation_market_data_reaches_strategy_without_liquidity() -> None:
    """
    Preserve prices and availability while withholding generic bond execution.
    """
    item = _observation_bond()
    bid = Price.from_str("99.25")
    ask = Price.from_str("99.30")
    size = Quantity.from_int(20)
    bar_type = BarType.from_str(f"{item.id}-1-MINUTE-LAST-EXTERNAL")
    quote = QuoteTick(item.id, bid, ask, size, size, 150, 160)
    trade = TradeTick(item.id, ask, size, AggressorSide.BUY, TradeId("OBS"), 160, 170)
    bar = Bar(bar_type, bid, ask, bid, ask, size, 170, 180)

    depth = OrderBookDepth(
        item.id,
        [BookOrder(OrderSide.BUY, bid, size, 0)],
        [BookOrder(OrderSide.SELL, ask, size, 0)],
        [0],
        [0],
        RecordFlag.F_SNAPSHOT.value | RecordFlag.F_LAST.value,
        0,
        180,
        190,
    )

    book = OrderBook(item.id, BookType.L2_MBP)
    book.apply_depth(depth)
    full = book.to_deltas(190, 200)
    empty = OrderBook(item.id, BookType.L2_MBP).to_deltas(200, 210)
    seen = []
    levels = []
    denials = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(item.id)
            self.subscribe_trades(item.id)
            self.subscribe_bars(bar_type)
            self.subscribe_book_depth(item.id, BookType.L2_MBP, depth=10)
            self.subscribe_book_deltas(item.id, BookType.L2_MBP, depth=10, managed=True)

        def on_quote(self, event: QuoteTick) -> None:
            seen.append((event, self.clock.timestamp_ns()))
            self.submit_order(
                self.order_factory.limit(
                    item.id,
                    OrderSide.BUY,
                    size,
                    ask,
                    time_in_force=TimeInForce.DAY,
                ),
            )

        def on_order_denied(self, event) -> None:
            denials.append(event.reason)

        def on_trade(self, event: TradeTick) -> None:
            seen.append((event, self.clock.timestamp_ns()))

        def on_bar(self, event: Bar) -> None:
            seen.append((event, self.clock.timestamp_ns()))

        def on_book_depth(self, event: OrderBookDepth) -> None:
            seen.append((event, self.clock.timestamp_ns()))

        def on_book_deltas(self, event: OrderBookDeltas) -> None:
            assert event.is_snapshot
            assert event.instrument_id == item.id
            current = self.cache.order_book(item.id)
            assert current is not None
            levels.append(
                (current.best_bid_price(), current.best_ask_price(), self.clock.timestamp_ns()),
            )

    engine = _bond_observation_engine(item)
    try:
        engine.add_strategy(Reader(StrategyConfig()))
        for row in [quote, trade, bar, depth, full, empty]:
            engine.add_data([row])
        engine.run()
        assert seen == [(row, row.ts_init) for row in [quote, trade, bar, depth]]
        assert levels == [(bid, ask, 200), (None, None, 210)]
        assert denials == ["Bond order requires explicit dated financial routing"]
    finally:
        engine.dispose()


@pytest.mark.parametrize("use_trade", [False, True])
def test_bond_observation_rejects_ticks_at_maturity(use_trade: bool) -> None:
    """
    Refuse both sources at the exclusive maturity boundary before publishing to cache.
    """
    item = _observation_bond()
    at = item.maturity_at
    assert at is not None
    bid = Price.from_str("99.25")
    ask = Price.from_str("99.30")
    size = Quantity.from_int(20)
    engine = _bond_observation_engine(item)
    try:
        if use_trade:
            engine.add_data(
                [TradeTick(item.id, bid, size, AggressorSide.SELL, TradeId("OBS"), at, at)],
            )
        else:
            engine.add_data([QuoteTick(item.id, bid, ask, size, size, at, at)])
        with pytest.raises(RuntimeError, match="invalid bond observation time"):
            engine.run()
        assert engine.cache.quote(item.id) is None
        assert engine.cache.trade(item.id) is None
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("fault", "reason"),
    [
        ("price", "off tick"),
        ("size", "whole lots"),
        ("future", "observation time"),
        ("cross", "crossed bond quote"),
        ("partial", "initial clear"),
        ("early_last", "inconsistent bond snapshot"),
        ("time", "inconsistent bond snapshot"),
    ],
)
def test_bond_observation_rejects_bad_market_data_before_cache(fault: str, reason: str) -> None:
    """
    Reject invalid bond prices, quantities, clocks and incomplete snapshot batches.
    """
    item = _observation_bond()
    bid = Price.from_str("99.26" if fault == "price" else "99.25")
    ask = bid if fault == "cross" else Price.from_str("99.30")
    size = Quantity.from_int(11 if fault == "size" else 10)
    event = 211 if fault == "future" else 200
    engine = _bond_observation_engine(item)
    try:
        if fault in {"partial", "early_last", "time"}:
            flags = RecordFlag.F_SNAPSHOT.value | RecordFlag.F_LAST.value

            level = OrderBookDelta(
                item.id,
                BookAction.ADD,
                BookOrder(OrderSide.BUY, bid, size, 0),
                flags,
                0,
                event,
                210,
            )

            rows = [level]
            if fault == "time":
                rows.insert(0, OrderBookDelta.clear(item.id, 0, 199, 210))

            if fault == "early_last":
                rows.insert(0, OrderBook(item.id, BookType.L2_MBP).to_deltas(event, 210).deltas[0])
            engine.add_data([OrderBookDeltas(item.id, rows)])
        else:
            engine.add_data([QuoteTick(item.id, bid, ask, size, size, event, 210)])
        with pytest.raises(RuntimeError, match=reason):
            engine.run()
        assert engine.cache.quote(item.id) is None
        assert engine.cache.order_book(item.id) is None
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("kind", "at"),
    [
        (InstrumentCloseType.SETTLEMENT, 200),
        (InstrumentCloseType.CONTRACT_EXPIRED, 200),
        (InstrumentCloseType.END_OF_SESSION, 211),
    ],
)
def test_bond_observation_rejects_non_session_and_future_closes(
    kind: InstrumentCloseType,
    at: int,
) -> None:
    """
    Reject settlement, expiry and future observations before strategy delivery.
    """
    item = _observation_bond()
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=item.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("20000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(item)
        engine.add_data([InstrumentClose(item.id, Price.from_str("99.25"), kind, at, 210)])
        with pytest.raises(RuntimeError, match="bond observations require a dated session close"):
            engine.run()
        assert engine.cache.instrument_close(item.id) is None
    finally:
        engine.dispose()


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("replay_definition", [False, True])
def test_bond_observation_node_keeps_status_close_and_denies_routeless_order(
    tmp_path: Path,
    chunk_size: int | None,
    replay_definition: bool,
) -> None:
    """
    Observe a bond through the native cache without enabling generic execution.
    """
    item = _observation_bond()

    status = InstrumentStatus(
        item.id,
        MarketStatusAction.TRADING,
        150,
        160,
        is_trading=True,
        trading_event=InstrumentStatus.order_entry_event(limit=True, market=False),
    )

    close = InstrumentClose(
        item.id,
        Price.from_str("99.25"),
        InstrumentCloseType.END_OF_SESSION,
        200,
        210,
    )

    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([item])
    catalog.write_instrument_statuses([status])
    catalog.write_instrument_closes([close])
    observed = []
    denials = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_instrument_status(item.id)
            self.subscribe_instrument_close(item.id)

        def on_instrument_status(self, event: InstrumentStatus) -> None:
            assert self.portfolio.bond_session_close(item.id, 100) is None
            observed.append((event, self.clock.timestamp_ns()))
            self.submit_order(
                self.order_factory.limit(
                    item.id,
                    OrderSide.BUY,
                    Quantity.from_int(10),
                    Price.from_str("99.25"),
                    time_in_force=TimeInForce.DAY,
                ),
            )

        def on_order_denied(self, event) -> None:
            denials.append(event.reason)

        def on_instrument_close(self, event: InstrumentClose) -> None:
            assert self.portfolio.bond_session_close(item.id, 10) == event
            assert self.portfolio.bond_session_close(item.id, 9) is None
            observed.append(
                (self.cache.instrument_close(event.instrument_id), self.clock.timestamp_ns()),
            )

    streams = [NautilusDataType.InstrumentStatus, NautilusDataType.InstrumentClose]
    if replay_definition:
        streams.insert(0, NautilusDataType.Instrument)

    config = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                starting_balances=["20000 RUB"],
                fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            ),
        ],
        data=[
            BacktestDataConfig(
                data_type=kind,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=item.id,
            )
            for kind in streams
        ],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    node = BacktestNode([config])
    try:
        node.build()
        node.add_strategy(config.id, Reader(StrategyConfig()))
        assert len(node.run()) == 1
        assert observed == [(status, 160), (close, 210)]
        assert observed[0][0].order_entry_permissions == (True, False)
        assert denials == ["Bond order requires explicit dated financial routing"]
    finally:
        node.dispose()


@pytest.mark.parametrize("chunk_size", [None, 1])
def test_session_close_replay_keeps_price_and_observation_time(
    tmp_path: Path,
    chunk_size: int | None,
) -> None:
    """
    Publish dated session prices to a strategy after updating the native cache.
    """
    row = currency_listing("xau", 1) | {"lot": 1}
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    item = provider.load_reference(provider.mappings[0][0], json.dumps({"instrument": row}), 100)
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([item])
    closes = [
        InstrumentClose(
            item.id,
            Price.from_str(price),
            InstrumentCloseType.END_OF_SESSION,
            ts,
            ts + 10,
        )
        for price, ts in [("9800.0000", 200), ("9828.5000", 400)]
    ]
    catalog.write_instrument_closes(closes)
    observed = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_instrument_close(item.id)

        def on_instrument_close(self, close: InstrumentClose) -> None:
            observed.append(
                (close, self.clock.timestamp_ns(), self.cache.instrument_close(item.id)),
            )

        def on_stop(self) -> None:
            self.unsubscribe_instrument_close(item.id)

    config = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                starting_balances=["20000 RUB"],
                fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            ),
        ],
        data=[
            BacktestDataConfig(
                data_type=NautilusDataType.InstrumentClose,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=item.id,
            ),
        ],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    node = BacktestNode([config])
    try:
        node.build()
        node.add_strategy(config.id, Reader(StrategyConfig()))
        assert len(node.run()) == 1
        assert observed == [(close, close.ts_init, close) for close in closes]
    finally:
        node.dispose()


def test_session_closes_require_distinct_mapped_instruments_before_network_access() -> None:
    """
    Reject ambiguous or unsupported groups before opening a transport.
    """
    provider = _dated_share_provider(1_800_000_000_000_000_000)
    client = TBankHistoryClient("sandbox", "test-token")
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")

    with pytest.raises(ValueError, match="1 to 16"):
        client.session_closes(provider, [])
    with pytest.raises(ValueError, match="duplicate"):
        client.session_closes(provider, [instrument, instrument])
    with pytest.raises(ValueError, match="unmapped"):
        client.session_closes(provider, [instrument, InstrumentId.from_str("OTHER.MOEX")])


@pytest.mark.parametrize(
    "method",
    [
        "batched_last_price_snapshot",
        "batched_session_close_snapshot",
        "batched_trading_statuses",
        "batched_trading_status_snapshot",
    ],
)
def test_batched_snapshots_validate_entire_selection_before_io(method: str) -> None:
    """
    Reject late selection errors before sending the first group of 16.
    """
    shares = [
        SHARE | {"ticker": f"TEST{i}", "uid": f"uid-{i}", "positionUid": f"position-{i}"}
        for i in range(17)
    ]
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["share", row] for row in shares]),
        100,
    )
    ids = [provider.id_by_uid(row["uid"]) for row in shares]
    read = getattr(TBankHistoryClient("sandbox", "test-token"), method)

    with pytest.raises(ValueError, match="empty snapshot selection"):
        read(provider, [])
    with pytest.raises(ValueError, match="duplicate snapshot"):
        read(provider, [*ids, ids[0]])
    with pytest.raises(ValueError, match="unmapped"):
        read(provider, [*ids, InstrumentId.from_str("OTHER.MOEX")])


@pytest.mark.parametrize("environment", ["production", "sandbox"])
def test_trading_status_snapshot_checks_mappings_across_groups_before_io(environment: str) -> None:
    """
    Reject malformed or repeated mappings beyond the first group before any broker read.
    """
    client = TBankHistoryClient(environment, "test-token")
    selection = []

    for index in range(17):
        bars = BarType.from_str(f"TEST{index}-DFA.TBANK_DFA-1-MINUTE-LAST-EXTERNAL")
        selection.append((RussianBarMapping(bars, 2, 0, "1"), f"uid-{index}"))

    with pytest.raises(ValueError, match="empty snapshot selection"):
        client.trading_status_snapshot([])
    with pytest.raises(ValueError, match="duplicate snapshot"):
        client.trading_status_snapshot([*selection, (selection[0][0], "other")])
    with pytest.raises(ValueError, match="duplicate snapshot"):
        client.trading_status_snapshot([*selection[:-1], (selection[-1][0], selection[0][1])])
    with pytest.raises(ValueError, match="invalid instrument"):
        client.trading_status_snapshot([*selection[:-1], (selection[-1][0], "bad/uid")])
    with pytest.raises(ValueError, match="1 to 16"):
        client.trading_statuses(selection)


def test_last_price_snapshot_requires_verified_instruments_before_io() -> None:
    """
    Reject ambiguous exchange price requests before contacting the broker.
    """
    provider = _dated_share_provider(1_800_000_000_000_000_000)
    client = TBankHistoryClient("sandbox", "test-token")
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")

    with pytest.raises(ValueError, match="1 to 16"):
        client.last_price_snapshot(provider, [])
    with pytest.raises(ValueError, match="1 to 16"):
        client.last_price_snapshot(provider, [instrument] * 17)
    with pytest.raises(ValueError, match="duplicate"):
        client.last_price_snapshot(provider, [instrument, instrument])
    with pytest.raises(ValueError, match="unmapped"):
        client.last_price_snapshot(provider, [instrument, InstrumentId.from_str("OTHER.MOEX")])


def test_session_close_snapshot_requires_distinct_verified_ids_before_io() -> None:
    """
    Reject ambiguous selections even when a close can be unavailable.
    """
    provider = _dated_share_provider(1_800_000_000_000_000_000)
    client = TBankHistoryClient("sandbox", "test-token")
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")

    with pytest.raises(ValueError, match="1 to 16"):
        client.session_close_snapshot(provider, [])
    with pytest.raises(ValueError, match="duplicate"):
        client.session_close_snapshot(provider, [instrument, instrument])
    with pytest.raises(ValueError, match="unmapped"):
        client.session_close_snapshot(provider, [instrument, InstrumentId.from_str("OTHER.MOEX")])


def test_session_close_requires_a_mapped_instrument_before_network_access() -> None:
    """
    Reject an unknown close request before opening a transport.
    """
    provider = _dated_share_provider(1_800_000_000_000_000_000)
    client = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(ValueError, match="unmapped"):
        client.session_close(provider, InstrumentId.from_str("OTHER.MOEX"))


def test_order_book_depth_rejects_bad_requests_before_network_access() -> None:
    """
    Reject unsupported depth and missing provider mappings locally.
    """
    provider = _dated_share_provider(1_800_000_000_000_000_000)
    client = TBankHistoryClient("sandbox", "test-token")
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")

    for depth in (0, 51):
        with pytest.raises(ValueError, match="snapshot depth"):
            client.order_book_depth(provider, instrument, depth)
    with pytest.raises(ValueError, match="unmapped"):
        client.order_book_depth(provider, InstrumentId.from_str("OTHER.MOEX"))


def test_current_quotes_validate_the_whole_selection_before_io() -> None:
    """
    Reject malformed selections and invalid freshness bounds before opening a book.
    """
    provider = _dated_share_provider(1_800_000_000_000_000_000)
    client = TBankHistoryClient("sandbox", "test-token")
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    with pytest.raises(ValueError, match="empty snapshot"):
        client.current_quotes(provider, [])
    with pytest.raises(ValueError, match="duplicate snapshot"):
        client.current_quotes(provider, [instrument, instrument])
    with pytest.raises(ValueError, match="unmapped"):
        client.current_quotes(provider, [instrument, InstrumentId.from_str("OTHER.MOEX")])
    with pytest.raises(ValueError, match="max_book_age_ns"):
        client.current_quotes(provider, [instrument], max_book_age_ns=0)


class _BookReplay(Strategy):
    instrument_id: InstrumentId
    seen: list[tuple[int, int, Price | None, Price | None]]

    def on_start(self) -> None:
        self.subscribe_book_deltas(self.instrument_id, BookType.L2_MBP, depth=10, managed=True)

    def on_book_deltas(self, deltas: OrderBookDeltas) -> None:
        book = self.cache.order_book(self.instrument_id)
        assert book is not None
        assert deltas.is_snapshot
        assert deltas.sequence == 0
        self.seen.append(
            (
                deltas.ts_event,
                self.clock.timestamp_ns(),
                book.best_bid_price(),
                book.best_ask_price(),
            ),
        )


@pytest.mark.parametrize("chunk_size", [None, 1])
def test_l2_book_snapshots_replace_stale_levels_in_backtest_node(
    tmp_path: Path,
    chunk_size: int | None,
) -> None:
    """
    Preserve full L2 replacement boundaries across catalog chunks and one-sided books.
    """
    equity = _cash_equity("share")
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([equity])
    book = OrderBook(equity.id, BookType.L2_MBP)
    bid = Price.from_str("99.00")
    ask = Price.from_str("100.00")
    size = Quantity.from_int(20)
    buy = BookOrder(OrderSide.BUY, bid, size, 0)
    sell = BookOrder(OrderSide.SELL, ask, size, 0)
    deltas = []

    for ts, bids, asks in [(200, [buy], [sell]), (300, [], [sell]), (400, [], [])]:
        depth = OrderBookDepth(
            equity.id,
            bids,
            asks,
            [0] * len(bids),
            [0] * len(asks),
            RecordFlag.F_SNAPSHOT.value | RecordFlag.F_LAST.value,
            0,
            ts,
            ts + 10,
        )

        book.apply_depth(depth)
        deltas.extend(book.to_deltas(depth.ts_event, depth.ts_init).deltas)
    catalog.write_order_book_deltas(deltas)
    assert catalog.query_order_book_deltas([str(equity.id)]) == deltas

    config = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                book_type=BookType.L2_MBP,
                base_currency=Currency.from_str("RUB"),
                starting_balances=["2000 RUB"],
                fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            ),
        ],
        data=[
            BacktestDataConfig(
                data_type=NautilusDataType.OrderBookDelta,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=equity.id,
            ),
        ],
        engine=BacktestEngineConfig(
            bypass_logging=True,
            run_analysis=False,
            data_engine=DataEngineConfig(buffer_deltas=True),
        ),
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    node = BacktestNode([config])
    try:
        node.build()
        strategy = _BookReplay(StrategyConfig())
        strategy.instrument_id = equity.id
        strategy.seen = []
        node.add_strategy(config.id, strategy)
        assert len(node.run()) == 1
        assert strategy.seen == [
            (200, 210, bid, ask),
            (300, 310, None, ask),
            (400, 410, None, None),
        ]
    finally:
        node.dispose()


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
async def test_catalog_partitions_span_dated_trade_terms(tmp_path: Path) -> None:
    """
    Preserve dated quantities and receipt times across a price precision change.
    """
    start = datetime(2026, 3, 16, 7, tzinfo=UTC)
    end = start + timedelta(minutes=1)
    change = int(end.timestamp()) * 10**9
    provider = _dated_share_provider(change, tick="0.005")
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    _trade_minute(tmp_path, start, [_trade_row(start)], received=change + 121_000_000_000)
    row = _trade_row(end) | {"price": {"units": "100", "nano": 255_000_000}}
    _trade_minute(tmp_path, end, [row])
    history = await TBankHistoryClient("sandbox", "test-token").trade_history(
        provider,
        [instrument],
        start,
        end,
        cache_directory=tmp_path,
        offline=True,
    )

    (observed,) = history.catalog_partitions()
    assert [str(t.price) for t in observed] == ["100.255", "100.250"]
    assert [t.ts_init - change for t in observed] == [60_000_000_000, 121_000_000_000]
    (simulated,) = history.catalog_partitions(assumed_delay_ns=5)
    assert [str(t.price) for t in simulated] == ["100.250", "100.255"]
    assert [str(t.size) for t in simulated] == ["30", "3"]
    assert [str(t.price) for t in history.replay()] == ["100.255", "100.25"]
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_trades(simulated)
    stored = catalog.query_trades([str(instrument)])
    assert stored == simulated
    assert all(t.ts_init == t.ts_event + 5 for t in stored)
    with pytest.raises(ValueError, match="replay clock overflow"):
        history.catalog_partitions(assumed_delay_ns=2**64 - 1)


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("delay", [None, 5])
async def test_mixed_trade_catalog_matches_native_engine(
    tmp_path: Path,
    chunk_size: int | None,
    delay: int | None,
) -> None:
    """
    Replay simultaneous trades in request order through both native backtest APIs.
    """
    first = SHARE | {"apiTradeAvailableFlag": True}
    second = first | {
        "ticker": "GAZP",
        "uid": "gazp-uid",
        "positionUid": "gazp-pos",
        "isin": "RU0007661625",
    }
    provider, equities = TBankInstrumentProvider.from_shares(json.dumps([first, second]), 100)
    instruments = [equity.id for equity in equities]
    start = datetime(2026, 3, 16, 7, tzinfo=UTC)
    end = start + timedelta(seconds=2)

    for listing in (first, second):
        uid = listing["uid"]
        rows = [_trade_row(at) | {"instrumentUid": uid} for at in (start, end)]
        instrument = f"{listing['ticker']}-TQBR.MOEX"
        _trade_minute(tmp_path, start, rows, instrument=instrument, uid=uid)

    history = await TBankHistoryClient("sandbox", "test-token").trade_history(
        provider,
        instruments,
        start,
        end,
        cache_directory=tmp_path,
        offline=True,
    )
    ticks = history.replay(assumed_delay_ns=delay)
    expected = [(t.instrument_id, t.ts_event, t.ts_init, str(t.trade_id)) for t in ticks]
    assert len(expected) == 4
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments(equities)
    for group in history.catalog_partitions(assumed_delay_ns=delay):
        catalog.write_trades(group)

    class Reader(Strategy):
        def on_start(self):
            self.seen = []
            self.subscribe_trades(instruments)

        def on_trade(self, trade):
            self.seen.append(
                (
                    trade.instrument_id,
                    trade.ts_event,
                    self.clock.timestamp_ns(),
                    str(trade.trade_id),
                ),
            )

    rub = Currency.from_str("RUB")
    engine_config = BacktestEngineConfig(bypass_logging=True, run_analysis=False)
    engine = BacktestEngine(engine_config)
    try:
        engine.add_venue(
            venue=instruments[0].venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5000), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )

        for equity in equities:
            engine.add_instrument(equity)
        engine.add_data(ticks)
        reader = Reader(StrategyConfig())
        engine.add_strategy(reader)
        engine.run()
        assert reader.seen == expected
    finally:
        engine.dispose()

    config = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                base_currency=rub,
                starting_balances=["5000 RUB"],
                fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            ),
        ],
        data=[
            BacktestDataConfig(
                data_type=NautilusDataType.TradeTick,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=item,
            )
            for item in instruments
        ],
        engine=engine_config,
        chunk_size=chunk_size,
        sort_trade_ties_by_event=True,
        raise_exception=True,
        dispose_on_completion=False,
    )

    assert config.sort_trade_ties_by_event
    node = BacktestNode([config])
    try:
        node.build()
        reader = Reader(StrategyConfig())
        node.add_strategy(config.id, reader)
        assert len(node.run()) == 1
        assert reader.seen == expected
    finally:
        node.dispose()


class _TradeReplay(Strategy):
    instrument_id: InstrumentId
    seen: list[tuple[int, int, str]]

    def on_start(self) -> None:
        self.subscribe_trades(self.instrument_id)

    def on_trade(self, trade: TradeTick) -> None:
        self.seen.append((trade.ts_event, self.clock.timestamp_ns(), str(trade.trade_id)))
        if len(self.seen) == 1:
            self.submit_order(
                self.order_factory.limit(
                    self.instrument_id,
                    OrderSide.BUY,
                    Quantity.from_int(10),
                    Price.from_str("100.00"),
                    time_in_force=TimeInForce.DAY,
                ),
            )


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize("chunk_size", [None, 1])
async def test_trade_replay_drives_native_execution_after_assumed_delay(
    tmp_path: Path,
    chunk_size: int | None,
) -> None:
    """
    Preserve simultaneous trades and apply the simulated clock to matching.
    """
    equity = _cash_equity("share")
    start = datetime(2026, 3, 16, 7, tzinfo=UTC)
    end = start + timedelta(seconds=2)
    provider = _dated_share_provider(int((end + timedelta(minutes=1)).timestamp()) * 10**9)
    sell = _trade_row(end) | {
        "direction": "TRADE_DIRECTION_SELL",
        "price": {"units": "99", "nano": 990_000_000},
    }
    _trade_minute(tmp_path, start, [_trade_row(start), sell, sell])
    history = await TBankHistoryClient("sandbox", "test-token").trade_history(
        provider,
        [equity.id],
        start,
        end,
        cache_directory=tmp_path,
        offline=True,
    )
    delay = 250_000_000
    ticks = history.replay(assumed_delay_ns=delay)
    assert len({tick.trade_id for tick in ticks}) == 3
    assert all(tick.ts_init == tick.ts_event + delay for tick in ticks)
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([equity])
    catalog.write_trades(ticks)
    assert catalog.query_trades([str(equity.id)]) == ticks
    rub = Currency.from_str("RUB")

    config = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                book_type=BookType.L1_MBP,
                base_currency=rub,
                starting_balances=["2000 RUB"],
                trade_execution=True,
                fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            ),
        ],
        data=[
            BacktestDataConfig(
                data_type=NautilusDataType.TradeTick,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=equity.id,
            ),
        ],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    node = BacktestNode([config])
    try:
        node.build()
        strategy = _TradeReplay(StrategyConfig())
        strategy.instrument_id = equity.id
        strategy.seen = []
        node.add_strategy(config.id, strategy)
        assert len(node.run()) == 1
        assert strategy.seen == [(t.ts_event, t.ts_init, str(t.trade_id)) for t in ticks]
        (order,) = strategy.cache.orders()
        assert order.status == OrderStatus.FILLED
        assert order.ts_closed == ticks[1].ts_init
        (position,) = strategy.cache.positions_open()
        assert position.quantity.as_decimal() == 10
        account = strategy.cache.account_for_venue(equity.id.venue)
        assert account.balance_total(rub).as_decimal() == Decimal("1000.00")
        assert account.balance_locked(rub).as_decimal() == 0
    finally:
        node.dispose()


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
async def test_cached_trades_preserve_occurrences_and_apply_terms_at_execution(
    tmp_path: Path,
) -> None:
    """
    Replay a lot change within one minute and keep equal observations distinct.
    """
    start = datetime(2026, 3, 16, 7, tzinfo=UTC)
    change = start + timedelta(seconds=30)
    end = start + timedelta(minutes=1)
    provider = _dated_share_provider(int(change.timestamp()) * 10**9)
    instrument_id = InstrumentId.from_str("SBER-TQBR.MOEX")
    row = _trade_row(change)
    _trade_minute(tmp_path, start, [row, _trade_row(start), row])
    client = TBankHistoryClient("sandbox", "test-token")
    options = {"cache_directory": tmp_path, "offline": True}
    with pytest.raises(RuntimeError, match="trade cache miss"):
        await client.trades(provider, instrument_id, start, end, **options)
    empty = _trade_minute(tmp_path, end, [])
    ticks = await client.trades(provider, instrument_id, start, end, **options)
    assert [tick.size.as_decimal() for tick in ticks] == [30, 3, 3]
    assert all(tick.price.as_decimal() == Decimal("100.25") for tick in ticks)
    assert len({tick.trade_id for tick in ticks}) == 3
    assert len({tick.ts_init for tick in ticks}) == 1
    assert ticks[0].ts_event < ticks[1].ts_event == ticks[2].ts_event
    assert all(str(tick.trade_id).startswith("TBH-") for tick in ticks)

    (tail,) = await client.trades(provider, instrument_id, change, change, limit=1, **options)
    assert tail.trade_id == ticks[-1].trade_id
    assert await client.trades(provider, instrument_id, end, end, **options) == []
    empty.write_bytes(empty.read_bytes() + b" ")
    with pytest.raises(RuntimeError, match="digest mismatch"):
        await client.trades(provider, instrument_id, start, end, limit=1, **options)


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("alter", "reason"),
    [
        ({"instrumentUid": "other"}, "UID"),
        ({"tradeSource": "TRADE_SOURCE_DEALER"}, "source"),
        ({"quantity": "0"}, "quantity"),
        ({"time": "2026-03-16T07:01:00Z"}, "outside"),
        ({"price": {"units": "100", "nano": 1}}, "tick grid"),
    ],
)
async def test_cached_trade_rejects_invalid_evidence(
    tmp_path: Path,
    alter: dict,
    reason: str,
) -> None:
    """
    Validate the indexed data even when the file digest matches.
    """
    start = datetime(2026, 3, 16, 7, tzinfo=UTC)
    provider = _dated_share_provider(int(start.timestamp()) * 10**9)
    _trade_minute(tmp_path, start, [_trade_row(start) | alter])
    client = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match=reason):
        await client.trades(
            provider,
            InstrumentId.from_str("SBER-TQBR.MOEX"),
            start,
            start,
            cache_directory=tmp_path,
            offline=True,
        )


def _historical_catalog_source(raw: Path, kind: str, dated: bool):
    history, revised = _dated_candle_archives()
    raw.mkdir()
    history.publish_to_cache(raw)
    first = history.start + timedelta(minutes=1)
    last = history.end
    _trade_minute(raw, first, [_trade_row(first), _trade_row(first)])
    _trade_minute(raw, last, [_trade_row(last)])
    provider = None
    events = [first] if kind == "bars" else [first, first, last]
    if dated:
        provider = _dated_share_provider(int(last.timestamp()) * 10**9, "0.001")

        if kind == "bars":
            revised.publish_to_cache(raw)
            events.append(revised.start + timedelta(minutes=1))
            last = revised.end

    return history, first, last, events, provider


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["bars", "trades"])
@pytest.mark.parametrize("dated", [True, False])
async def test_historical_catalog_round_trip_with_explicit_availability(
    tmp_path: Path,
    kind: str,
    dated: bool,
) -> None:
    """
    Replay the same inclusive window after a restart without access to the source cache.
    """
    raw = tmp_path / "source"
    history, first, last, events, provider = _historical_catalog_source(raw, kind, dated)
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    bars = BarType.from_str(f"{instrument}-1-MINUTE-LAST-EXTERNAL")
    delay = timedelta(seconds=2)
    (tmp_path / "parquet").mkdir()
    catalog_path = str(tmp_path / "parquet")

    async def run(write: bool):
        source = raw if write else tmp_path / "empty"
        source.mkdir(exist_ok=True)

        client = TBankDataClientConfig(
            [(history.mapping, history.instrument_id)],
            "sandbox",
            "test-token",
            provider=provider,
            cache_directory=source,
            offline=True,
        )

        config = LiveNodeConfig(
            environment=Environment.SANDBOX,
            trader_id=TraderId("CACHE-003"),
            catalogs=[DataCatalogConfig(catalog_path, name="moex", read_only=not write)],
        )

        node = (
            LiveNodeBuilder.from_config("TBANK-CATALOG", config)
            .with_reconciliation(False)
            .with_delay_post_stop_secs(0)
            .add_data_client(None, TBankDataClientFactory(), client)
            .build()
        )
        handle = node.handle()
        received = []
        completed = []

        params = {
            "assumed_delay_ns": 2_000_000_000,
            "update_catalog": write,
            "catalog_name": "moex",
        }

        class Reader(Strategy):
            def on_start(self):
                kwargs = {
                    "start": first + delay,
                    "end": last + delay,
                    "client_id": TBANK_CLIENT_ID,
                    "params": params,
                }

                if kind == "bars":
                    self.request_id = self.request_bars(bars, **kwargs)
                else:
                    self.request_id = self.request_trades(instrument, **kwargs)

            def on_data_response(self, response):
                completed.append((response.correlation_id, response.failure_reason))
                if response.completed:
                    handle.stop()

            def on_historical_trades(self, trades):
                received.extend(trades)

            def on_historical_bars(self, bars):
                received.extend(bars)

        reader = Reader(StrategyConfig())
        node.add_strategy(reader)
        timeout = asyncio.get_running_loop().call_later(5, handle.stop)
        try:
            await node.run_async()
            assert completed == [(reader.request_id, None)]
        finally:
            timeout.cancel()
            node.dispose()
            del node

        assert [row.ts_event for row in received] == [int(at.timestamp()) * 10**9 for at in events]
        assert all(row.ts_init == row.ts_event + 2_000_000_000 for row in received)
        if dated:
            prices = [row.open if kind == "bars" else row.price for row in received]
            assert all(price.precision == 3 for price in prices)
            assert all(
                price.as_decimal() == (100 if kind == "bars" else Decimal("100.25"))
                for price in prices
            )
            quantities = [row.volume if kind == "bars" else row.size for row in received]
            assert [q.as_decimal() for q in quantities] == (
                [30, 3] if kind == "bars" else [30, 30, 3]
            )
        return received

    snapshots = [await run(True), await run(False)]
    assert snapshots[0] == snapshots[1]
    catalog = ParquetDataCatalog(catalog_path)
    if kind == "bars":
        assert catalog.query_bars([str(bars)]) == snapshots[0]
    else:
        assert catalog.query_trades([str(instrument)]) == snapshots[0]
        assert len({row.trade_id for row in snapshots[0]}) == 3


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize("complete", [True, False])
async def test_live_node_offline_trade_receipt_and_complete_batch(
    tmp_path: Path,
    complete: bool,
) -> None:
    """
    Never return partial history when a cached minute is incomplete.
    """
    start = datetime(2026, 3, 16, 7, tzinfo=UTC)
    end = start + timedelta(minutes=1)
    provider = _dated_share_provider(int(end.timestamp()) * 10**9)
    _trade_minute(tmp_path, start, [_trade_row(start)])
    receipt = None if complete else int(end.timestamp()) * 10**9
    _trade_minute(tmp_path, end, [_trade_row(end)], received=receipt)
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    bars = BarType.from_str(f"{instrument}-1-MINUTE-LAST-EXTERNAL")

    config = TBankDataClientConfig(
        [(RussianBarMapping(bars, 2, 0, "10"), "share-uid")],
        "sandbox",
        "test-token",
        provider=provider,
        cache_directory=tmp_path,
        offline=True,
    )

    received = []
    completed = []

    class Reader(Strategy):
        def on_start(self):
            self.request_id = self.request_trades(
                instrument,
                start=start,
                end=end,
                client_id=TBANK_CLIENT_ID,
            )

        def on_data_response(self, response):
            completed.append((response.correlation_id, response.completed, response.failure_reason))
            handle.stop()

        def on_historical_trades(self, trades):
            received.extend(trades)

    node = (
        LiveNode.builder("TBANK-TRADES", TraderId("CACHE-002"), Environment.SANDBOX)
        .with_reconciliation(False)
        .with_delay_post_stop_secs(0)
        .add_data_client(None, TBankDataClientFactory(), config)
        .build()
    )
    handle = node.handle()
    reader = Reader(StrategyConfig())
    node.add_strategy(reader)
    timeout = asyncio.get_running_loop().call_later(5, handle.stop)
    try:
        await node.run_async()
        (result,) = completed
        assert result[:2] == (reader.request_id, True)
        if complete:
            assert result[2] is None
            assert [tick.size.as_decimal() for tick in received] == [30, 3]
        else:
            assert "receipt mismatch" in result[2]
            assert received == []
    finally:
        timeout.cancel()
        node.dispose()


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
async def test_live_node_fills_staggered_trade_catalog_gaps(tmp_path: Path) -> None:
    """
    Recover eight distinct missing intervals and replay after losing the broker cache.
    """
    start = datetime(2026, 3, 16, 7, tzinfo=UTC)
    end = start + timedelta(seconds=50)
    raw = tmp_path / "source"
    empty = tmp_path / "empty"
    catalog = tmp_path / "catalog"
    for path in (raw, empty, catalog):
        path.mkdir()

    instruments = []
    bars = []

    for index in range(8):
        item = InstrumentId.from_str(f"TEST{index}-TQBR.MOEX")
        uid = f"share-{index}"
        instruments.append(item)
        bar_type = BarType.from_str(f"{item}-1-MINUTE-LAST-EXTERNAL")
        bars.append((RussianBarMapping(bar_type, 2, 0, "10"), uid))
        rows = [_trade_row(at) | {"instrumentUid": uid} for at in (start, end)]
        _trade_minute(raw, start, rows, instrument=str(item), uid=uid)

    async def run(ids, until, write):
        config = LiveNodeConfig(
            environment=Environment.SANDBOX,
            trader_id=TraderId("CACHE-003"),
            catalogs=[DataCatalogConfig(str(catalog), name="moex", read_only=not write)],
        )

        client = TBankDataClientConfig(
            bars,
            "sandbox",
            "test-token",
            cache_directory=raw if write else empty,
            offline=True,
        )

        node = (
            LiveNodeBuilder.from_config("TBANK-GAPS", config)
            .with_reconciliation(False)
            .with_delay_post_stop_secs(0)
            .add_data_client(None, TBankDataClientFactory(), client)
            .build()
        )
        handle = node.handle()
        received = []
        completed = []

        class Reader(Strategy):
            def on_start(self):
                self.request_id = self.request_trades(
                    ids,
                    start=start,
                    end=until,
                    client_id=TBANK_CLIENT_ID,
                    params={"assumed_delay_ns": 0, "update_catalog": write, "catalog_name": "moex"},
                )

            def on_historical_trades(self, trades):
                received.extend(trades)

            def on_data_response(self, response):
                if response.completed:
                    completed.append((response.correlation_id, response.failure_reason))
                    handle.stop()

        reader = Reader(StrategyConfig())
        node.add_strategy(reader)
        timeout = asyncio.get_running_loop().call_later(5, handle.stop)
        try:
            await node.run_async()
            assert completed == [(reader.request_id, None)]
            assert all(t.ts_event == t.ts_init for t in received)
            return received
        finally:
            timeout.cancel()
            node.dispose()

    for index, item in enumerate(instruments):
        (first,) = await run([item], start + timedelta(seconds=index + 1), True)
        assert first.instrument_id == item

    filled = await run(instruments, end, True)
    assert [t.instrument_id for t in filled] == instruments * 2
    assert len({t.trade_id for t in filled}) == 16
    restored = await run(instruments, end, False)
    assert restored == filled


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize("complete", [True, False])
async def test_large_selection_trade_history_through_live_node(
    tmp_path: Path,
    complete: bool,
) -> None:
    """
    A missing final minute must withhold every earlier instrument from the strategy.
    """
    start = datetime(2026, 3, 16, 7, tzinfo=UTC)
    end = start + timedelta(seconds=30)
    instruments = []
    bars = []
    listings = []

    for index in range(17):
        ticker = f"TEST{index}"
        item = InstrumentId.from_str(f"{ticker}-TQBR.MOEX")
        uid = f"share-{index}"
        instruments.append(item)
        bar_type = BarType.from_str(f"{item}-1-MINUTE-LAST-EXTERNAL")
        bars.append((RussianBarMapping(bar_type, 2, 0, "10"), uid))
        listing = SHARE | {
            "ticker": ticker,
            "uid": uid,
            "positionUid": f"pos-{index}",
            "isin": f"RU{index:010d}",
        }
        listings.append(["share", listing])

        if complete or index < 16:
            row = _trade_row(start) | {"instrumentUid": uid}
            _trade_minute(tmp_path, start, [row], instrument=str(item), uid=uid)

    provider = TBankInstrumentProvider.from_listings(json.dumps(listings), 100)
    history = TBankHistoryClient("sandbox", "test-token")
    options = {"cache_directory": tmp_path, "offline": True}
    with pytest.raises(RuntimeError, match="trade minute budget"):
        await history.trade_history(
            provider,
            instruments,
            start,
            start + timedelta(minutes=84),
            **options,
        )
    with pytest.raises(RuntimeError, match="duplicate trade mapping"):
        await history.trade_history(provider, [*instruments, instruments[0]], start, end, **options)

    if complete:
        replay = await history.trade_history(provider, instruments, start, end, **options)
        assert [tick.instrument_id for tick in replay.replay()] == instruments
        catalog = ParquetDataCatalog(str(tmp_path))
        partitions = replay.catalog_partitions()
        assert [group[0].instrument_id for group in partitions] == instruments
        for group in partitions:
            catalog.write_trades(group)

        for tick in replay.replay():
            assert catalog.query_trades([str(tick.instrument_id)]) == [tick]
    else:
        with pytest.raises(RuntimeError, match="cache miss"):
            await history.trade_history(provider, instruments, start, end, **options)

    config = TBankDataClientConfig(
        bars,
        "sandbox",
        "test-token",
        cache_directory=tmp_path,
        offline=True,
    )

    received = []
    completed = []

    class Reader(Strategy):
        def on_start(self):
            self.request_id = self.request_trades(
                instruments,
                start=start,
                end=end,
                client_id=TBANK_CLIENT_ID,
            )

        def on_historical_trades(self, trades):
            received.extend(trades)

        def on_data_response(self, response):
            completed.append((response.correlation_id, response.completed, response.failure_reason))
            handle.stop()

    node = (
        LiveNode.builder("TBANK-LARGE", TraderId("CACHE-003"), Environment.SANDBOX)
        .with_reconciliation(False)
        .with_delay_post_stop_secs(0)
        .add_data_client(None, TBankDataClientFactory(), config)
        .build()
    )
    handle = node.handle()
    reader = Reader(StrategyConfig())
    node.add_strategy(reader)
    timeout = asyncio.get_running_loop().call_later(5, handle.stop)
    try:
        await node.run_async()
        (result,) = completed
        assert result[:2] == (reader.request_id, True)
        if complete:
            assert result[2] is None
            assert [tick.instrument_id for tick in received] == instruments
            assert len({tick.trade_id for tick in received}) == len(instruments)
            assert all(tick.size.as_decimal() == 30 for tick in received)
            assert len({tick.ts_init for tick in received}) == 1
        else:
            assert "cache miss" in result[2]
            assert received == []
    finally:
        timeout.cancel()
        node.dispose()


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize("uid", ["share-uid", "other-uid"])
async def test_tbank_live_node_reads_only_matching_candle_archive(tmp_path: Path, uid: str) -> None:
    """
    Resolve a fixed mapping through LiveNode with a dummy token and no network fallback.
    """
    archive, digest, request, _, _ = _candle_archive()
    history = TBankCandleHistory.from_archive(archive, digest, **request)
    assert history.publish_to_cache(tmp_path) == digest

    config = TBankDataClientConfig(
        [(history.mapping, uid)],
        "sandbox",
        "test-token",
        cache_directory=tmp_path,
        offline=True,
    )

    assert config.cache_directory == tmp_path
    assert config.offline is True
    received, failure = await _request_cached_bars(config, history.start, history.end, 1)
    matched = uid == history.instrument_id
    error = "historical bar request failed: offline T-Bank historical cache miss"
    assert failure == (None if matched else error)
    assert received == (history.replay() if matched else [])


async def _request_cached_bars(config, start, end, limit, instrument="SBER-TQBR.MOEX"):
    received = []
    completed = []

    class Reader(Strategy):
        def on_start(self):
            self.request_id = self.request_bars(
                BarType.from_str(f"{instrument}-1-MINUTE-LAST-EXTERNAL"),
                start=start,
                end=end,
                limit=limit,
                client_id=TBANK_CLIENT_ID,
            )

        def on_data_response(self, response):
            completed.append((response.correlation_id, response.completed, response.failure_reason))
            handle.stop()

        def on_historical_bars(self, bars):
            received.extend(bars)

    node = (
        LiveNode.builder("TBANK-CACHE", TraderId("CACHE-001"), Environment.SANDBOX)
        .with_reconciliation(False)
        .with_delay_post_stop_secs(0)
        .add_data_client(None, TBankDataClientFactory(), config)
        .build()
    )
    handle = node.handle()
    reader = Reader(StrategyConfig())
    node.add_strategy(reader)
    timeout = asyncio.get_running_loop().call_later(5, handle.stop)
    try:
        await node.run_async()
        (result,) = completed
        assert result[:2] == (reader.request_id, True)
        return received, result[2]
    finally:
        timeout.cancel()
        node.dispose()


def _dated_candle_archives() -> tuple[TBankCandleHistory, TBankCandleHistory]:
    archive, digest, request, _, _ = _candle_archive()
    first = TBankCandleHistory.from_archive(archive, digest, **request)
    archive, digest, request, _, _ = _candle_archive(minute=2, lot="1", precision=3)
    second = TBankCandleHistory.from_archive(archive, digest, **request)
    return first, second


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
async def test_dated_tbank_mapping_without_provider_uses_native_cache(tmp_path: Path) -> None:
    """
    Replay dated candles through the data factory without a definition refresh.
    """
    first, second = _dated_candle_archives()
    for page in (first, second):
        page.publish_to_cache(tmp_path)

    provider = _dated_share_provider(int(first.end.timestamp()) * 10**9, "0.001")
    terms = json.loads(provider.snapshot_json())["selection"]["terms"]
    args = ([(first.mapping, first.instrument_id)], "sandbox", "test-token")

    config = TBankDataClientConfig(
        *args,
        terms_json=json.dumps(terms),
        cache_directory=tmp_path,
        offline=True,
    )

    assert config.provider is None
    assert json.loads(config.terms_json) == terms
    received, failure = await _request_cached_bars(config, first.start, second.end, None)
    assert failure is None
    assert received == first.replay() + second.replay()
    assert [bar.volume.as_decimal() for bar in received] == [30, 3]


def test_dated_tbank_mapping_rejects_missing_or_competing_sources() -> None:
    """
    Require one unambiguous source for all selected symbols.
    """
    first, _ = _dated_candle_archives()
    provider = _dated_share_provider(int(first.end.timestamp()) * 10**9)
    terms = json.loads(provider.snapshot_json())["selection"]["terms"]
    args = ([(first.mapping, first.instrument_id)], "sandbox", "test-token")
    assert TBankDataClientConfig(*args).terms_json is None
    with pytest.raises(ValueError, match="either provider or terms_json"):
        TBankDataClientConfig(*args, provider=provider, terms_json=json.dumps(terms))

    for term in terms:
        term["instrument"] = "GAZP-TQBR.MOEX"
    with pytest.raises(ValueError, match="terms for every instrument"):
        TBankDataClientConfig(*args, terms_json=json.dumps(terms))


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
async def test_dated_tbank_cache_rechecks_price_grid_after_revision(tmp_path: Path) -> None:
    """
    Reject a cached price off the revised tick grid at unchanged precision.
    """
    first, second = _dated_candle_archives()
    first.publish_to_cache(tmp_path)
    second.publish_to_cache(tmp_path)
    change = int(first.end.timestamp()) * 10**9

    config = TBankDataClientConfig(
        [(first.mapping, first.instrument_id)],
        "sandbox",
        "test-token",
        provider=_dated_share_provider(change, "0.003"),
        cache_directory=tmp_path,
        offline=True,
    )

    received, failure = await _request_cached_bars(config, first.start, second.end, None)
    assert received == []
    assert "off published tick grid" in failure


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [None, 1])
async def test_dated_tbank_cache_matches_live_node_across_lot_change(
    tmp_path: Path,
    limit: int | None,
) -> None:
    """
    Verify two archive identities and the full interval before taking a tail.
    """
    bar_type = BarType.from_str("SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL")
    first, second = _dated_candle_archives()
    second.publish_to_cache(tmp_path)
    change = int(first.end.timestamp()) * 10**9
    provider = _dated_share_provider(change, "0.001")
    client = TBankHistoryClient("sandbox", "test-token")
    options = {"cache_directory": tmp_path, "offline": True}

    config = TBankDataClientConfig(
        [(first.mapping, first.instrument_id)],
        "sandbox",
        "test-token",
        provider=provider,
        **options,
    )

    assert config.provider is not None
    with pytest.raises(ValueError, match="bar mapping conflicts"):
        TBankDataClientConfig(
            [(first.mapping, "other-uid")],
            "sandbox",
            "test-token",
            provider=provider,
            **options,
        )

    async def read(budget):
        return await client.dated_history(
            provider,
            bar_type,
            first.start,
            second.end,
            max_requests=budget,
            **options,
        )

    with pytest.raises(RuntimeError, match="offline T-Bank historical cache miss"):
        await read(2)
    received, failure = await _request_cached_bars(config, first.start, second.end, limit)
    assert received == []
    assert failure == "historical bar request failed: offline T-Bank historical cache miss"

    first.publish_to_cache(tmp_path)
    with pytest.raises(RuntimeError, match="budget"):
        await read(1)
    records = await read(2)
    assert [(name, digest) for name, digest, _ in records] == [
        ("old", "a" * 64),
        ("new", "a" * 64),
    ]
    expected = first.replay() + second.replay()
    assert [bar.volume.as_decimal() for bar in expected] == [30, 3]
    assert [bar.open.precision for bar in expected] == [2, 3]
    assert [bar for _, _, history in records for bar in history.replay()] == expected
    received, failure = await _request_cached_bars(config, first.start, second.end, limit)
    assert failure is None
    assert received == (expected if limit is None else expected[-limit:])
    fixed = await client.history(
        first.instrument_id,
        first.mapping,
        first.start,
        first.end,
        max_requests=1,
        **options,
    )
    assert fixed.to_archive() == first.to_archive()


@pytest.mark.asyncio
async def test_history_requires_dated_provider_and_valid_budget() -> None:
    """
    Reject current-only snapshots and out-of-budget history before broker I/O.
    """
    provider, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    client = TBankHistoryClient("sandbox", "test-token")
    bar_type = BarType.from_str(f"{equity.id}-1-HOUR-LAST-EXTERNAL")
    start = datetime(2026, 3, 16, tzinfo=UTC)
    end = datetime(2026, 3, 17, tzinfo=UTC)
    with pytest.raises(ValueError, match="dated instrument definitions required"):
        await client.dated_history(provider, bar_type, start, end, max_requests=2)
    mapping = RussianBarMapping(bar_type, 2, 0, "10")
    with pytest.raises(RuntimeError, match="budget exhausted"):
        await client.history(
            "share-uid",
            mapping,
            start,
            start + timedelta(days=31),
            max_requests=1,
        )


@pytest.mark.asyncio
async def test_history_rejects_lot_change_inside_hour_before_io() -> None:
    """
    Refuse to convert an hourly candle using two lot sizes.
    """
    client = TBankHistoryClient("sandbox", "test-token")
    start = datetime(2026, 3, 16, 7, tzinfo=UTC)
    end = datetime(2026, 3, 16, 8, tzinfo=UTC)
    change = (int(start.timestamp()) + 1800) * 1_000_000_000
    provider = _dated_share_provider(change)
    symbol = "SBER-TQBR.MOEX"
    bar_type = BarType.from_str(f"{symbol}-1-HOUR-LAST-EXTERNAL")
    with pytest.raises(RuntimeError, match="dated terms change inside a candle"):
        await client.dated_history(provider, bar_type, start, end, max_requests=2)
    other = BarType.from_str("OTHER.MOEX-1-HOUR-LAST-EXTERNAL")
    with pytest.raises(ValueError, match="outside provider inventory"):
        await client.dated_history(provider, other, start, end, max_requests=2)


@pytest.mark.asyncio
async def test_history_range_rejects_invalid_windows_before_io() -> None:
    """
    Reject malformed or underfunded ranges before sending the first request.
    """
    client = TBankHistoryClient("sandbox", "test-token")
    bar = BarType.from_str("SBER-TQBR.MOEX-1-HOUR-LAST-EXTERNAL")
    mapping = RussianBarMapping(bar, 2, 0, "10")
    start = datetime(2026, 3, 16, 7, 30, tzinfo=UTC)
    # The first 30-day page cuts back to the hour, leaving a third partial page.
    end = start + timedelta(days=60)
    with pytest.raises(RuntimeError, match="budget exhausted"):
        await client.bars_range("share-uid", mapping, start, end, max_requests=2)

    for budget in (0, 1001):
        with pytest.raises(RuntimeError, match="range or budget"):
            await client.bars_range("share-uid", mapping, start, end, max_requests=budget)
    with pytest.raises(RuntimeError, match="range or budget"):
        await client.bars_range("share-uid", mapping, end, start, max_requests=3)
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.bars_range("../other", mapping, start, end, max_requests=3)


@pytest.mark.asyncio
async def test_option_chain_discovery_checks_underlying_before_io() -> None:
    """
    Reject unrelated families, missing boards and foreign venues before discovery.
    """
    history = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match="unsupported option underlying"):
        await history.moex_option_chain("bond", InstrumentId.from_str("BOND-TQOB.MOEX"))
    with pytest.raises(RuntimeError, match="board-qualified"):
        await history.moex_option_chain("share", InstrumentId.from_str("SBER.MOEX"))
    with pytest.raises(RuntimeError, match="invalid or duplicate MOEX"):
        await history.moex_option_chain("share", InstrumentId.from_str("SBER-TQBR.OTHER"))


@pytest.mark.asyncio
async def test_active_derivatives_rejects_unrelated_catalogs_before_io() -> None:
    """
    Reject unrelated catalogs before fetching derivative terms.
    """
    history = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(ValueError, match="unknown T-Bank catalog method"):
        history.moex_active_derivatives("FutureBy")

    for method in ("Shares", "Bonds", "Indicatives"):
        with pytest.raises(RuntimeError, match="expected Futures or Options"):
            await history.moex_active_derivatives(method)


@pytest.mark.asyncio
async def test_refresh_active_derivatives_checks_catalog_before_io() -> None:
    """
    Require derivatives with known trading windows before fetching either family.
    """
    history = TBankHistoryClient("sandbox", "test-token")
    shares = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    with pytest.raises(RuntimeError, match="expected a derivative catalog"):
        await history.refresh_active_derivatives(shares)

    row = _future_listing("TYPE_SECURITY", "SBER")
    futures = TBankInstrumentProvider.from_listings(json.dumps([["future", row]]), 100)
    with pytest.raises(RuntimeError, match="missing trading window"):
        await history.refresh_active_derivatives(futures)


@pytest.mark.asyncio
async def test_moex_catalog_checks_previous_identities_before_io() -> None:
    """
    Reject malformed or duplicate prior rows before contacting the broker.
    """
    history = TBankHistoryClient("sandbox", "test-token")
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    row = (instrument, "uid", None, "SBER", "TQBR")
    with pytest.raises(RuntimeError, match="duplicate prior MOEX identity"):
        await history.moex_catalog("Shares", previous=[row, row])

    with pytest.raises(RuntimeError, match="inconsistent prior MOEX identity"):
        await history.moex_catalog("Shares", previous=[(instrument, "uid", None, "SBER", "TQTF")])

    index = (None, "index", None, "TRTI", "")
    with pytest.raises(RuntimeError, match="duplicate prior MOEX identity"):
        await history.moex_catalog("Indicatives", previous=[index, index])


def test_catalog_rejects_non_catalog_method_before_io() -> None:
    """
    Limit discovery to the broker catalog endpoints.
    """
    history = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(ValueError, match="unknown T-Bank catalog method"):
        history.moex_catalog("ShareBy")
    with pytest.raises(ValueError, match="unknown T-Bank catalog method"):
        history.instrument_catalog_json("ShareBy")


def test_provider_resolves_selected_broker_identities() -> None:
    """
    Require board disambiguation and retain the original FIGI across replay.
    """
    first = SHARE | {"figi": "BBG004730N88"}
    second = first | {"uid": "other", "classCode": "TQTF"}
    provider, (a, b) = TBankInstrumentProvider.from_shares(json.dumps([first, second]), 100)
    assert provider.id_by_uid("share-uid") == a.id
    assert provider.id_by_ticker("SBER", board="TQTF") == b.id
    assert provider.id_by_figi("BBG004730N88", board="TQBR") == a.id
    assert provider.figi(b.id) == "BBG004730N88"
    with pytest.raises(ValueError, match="ambiguous ticker"):
        provider.id_by_ticker("SBER")
    with pytest.raises(ValueError, match="ambiguous FIGI"):
        provider.id_by_figi("BBG004730N88")
    with pytest.raises(ValueError, match="unknown broker UID"):
        provider.id_by_uid("BBG004730N88")
    with pytest.raises(ValueError, match="unknown FIGI on board"):
        provider.id_by_figi("BBG004730N88", board="TQCB")
    with pytest.raises(ValueError, match="catalog listing"):
        provider.load_reference(a.id, json.dumps({"instrument": SHARE}), 101)

    other, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    assert other.figi(a.id) is None
    assert other.id_by_ticker("SBER") == a.id
    with pytest.raises(ValueError, match="unconfigured"):
        other.figi(b.id)


def test_combined_catalog_keeps_order_board_and_original_publications() -> None:
    """
    Retain the source observations across selection, composition and restart.
    """
    first = SHARE | {"figi": "BBG004730N88"}
    other = first | {"uid": "other", "classCode": "TQTF"}
    old, (a, b) = TBankInstrumentProvider.from_shares(json.dumps([first, other]), 100)
    later, _ = TBankInstrumentProvider.from_shares(json.dumps([other]), 200)
    saved = old.snapshot_json()
    joined = TBankInstrumentProvider.from_catalogs([(later, None), (old, [a.id])])
    restored = TBankInstrumentProvider.from_snapshot_json(joined.snapshot_json())
    assert restored.mappings == [later.mappings[0], old.mappings[0]]
    assert restored.id_by_figi("BBG004730N88", board="TQTF") == b.id
    assert restored.id_by_uid("share-uid") == a.id
    assert restored.load_reference(a.id, json.dumps({"instrument": first}), 100).id == a.id
    assert restored.load_reference(b.id, json.dumps({"instrument": other}), 200).id == b.id
    with pytest.raises(ValueError, match="terms coverage"):
        restored.load_reference(b.id, json.dumps({"instrument": other}), 199)
    with pytest.raises(ValueError, match="catalog listing"):
        restored.load_reference(a.id, json.dumps({"instrument": SHARE}), 201)
    reordered = TBankInstrumentProvider.from_catalogs([(restored, [a.id, b.id])])
    assert reordered.mappings == old.mappings
    assert old.snapshot_json() == saved


def test_combined_catalog_keeps_execution_scope_separate(tmp_path: Path) -> None:
    """
    Two data listings can refer to one position and cannot both enter reconciliation.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    first, (a,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    second, (b,) = TBankInstrumentProvider.from_shares(json.dumps([other]), 200)
    joined = TBankInstrumentProvider.from_catalogs([(first, None), (second, None)])
    assert joined.id_by_uid("other") == b.id
    path = tmp_path / "observer.journal"
    with pytest.raises(ValueError, match="ambiguous position UID"):
        TBankProductionExecutionClientConfig.from_provider(
            "account",
            "test-token",
            path,
            joined,
            [a.id],
            max_age_ns=0,
        )
    assert not path.exists()


def test_combined_catalog_rejects_missing_or_ambiguous_evidence() -> None:
    """
    Reject duplicate identities and implicit changes to listing provenance.
    """
    old, (a,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    later, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 200)
    combine = TBankInstrumentProvider.from_catalogs
    with pytest.raises(ValueError, match="empty"):
        combine([])
    with pytest.raises(ValueError, match="empty catalog selection"):
        combine([(old, None), (later, [])])
    with pytest.raises(ValueError, match="overlapping catalog selections"):
        combine([(old, None), (later, [a.id])])
    with pytest.raises(ValueError, match="unconfigured"):
        combine([(old, [InstrumentId.from_str("OTHER-TQBR.MOEX")])])
    with pytest.raises(ValueError, match="catalog observation required"):
        combine([(_dated_share_provider(200), None)])


def test_provider_snapshot_preserves_catalog_and_rejects_changed_publications() -> None:
    """
    Preserve listing identities and publication times across restarts.
    """
    first = SHARE | {"figi": "BBG004730N88"}
    second = first | {"uid": "other", "classCode": "TQTF"}
    source, (a, b) = TBankInstrumentProvider.from_shares(json.dumps([second, first]), 100)
    saved = source.snapshot_json()
    restored = TBankInstrumentProvider.from_snapshot_json(saved)
    assert restored.snapshot_json() == saved
    assert restored.mappings == source.mappings
    assert restored.id_by_figi("BBG004730N88", board="TQTF") == a.id
    assert restored.id_by_uid("share-uid") == b.id
    with pytest.raises(ValueError, match="ambiguous FIGI"):
        restored.id_by_figi("BBG004730N88")
    with pytest.raises(ValueError, match="catalog listing"):
        restored.load_reference(b.id, json.dumps({"instrument": SHARE}), 101)
    reference = json.dumps({"instrument": first})
    assert restored.load_reference(b.id, reference, 100).id == b.id
    with pytest.raises(ValueError, match="terms coverage"):
        restored.load_reference(b.id, reference, 99)
    damaged = json.loads(saved)
    damaged["selection"]["terms"].pop()
    with pytest.raises(ValueError, match="checksum"):
        TBankInstrumentProvider.from_snapshot_json(json.dumps(damaged))
    damaged["selection"]["version"] = 2
    with pytest.raises(ValueError, match="version"):
        TBankInstrumentProvider.from_snapshot_json(json.dumps(damaged))


def test_security_lookup_keeps_distinct_listings_on_one_board() -> None:
    """
    Reject ambiguous position UIDs and ISINs even after board selection.
    """
    alias = SHARE | {"uid": "former", "ticker": "OLD"}
    other = SHARE | {"uid": "other", "classCode": "TQTF"}
    provider, (a, b, c) = TBankInstrumentProvider.from_shares(
        json.dumps([SHARE, alias, other]),
        100,
    )
    assert provider.id_by_uid("former") == b.id
    assert provider.isin(a.id) == provider.isin(b.id) == "RU0009029540"
    assert provider.position_uid(b.id) == provider.position_uid(c.id) == "position-uid"

    for board in (None, "TQBR"):
        with pytest.raises(ValueError, match="ambiguous ISIN"):
            provider.id_by_isin("RU0009029540", board)
        with pytest.raises(ValueError, match="ambiguous position UID"):
            provider.id_by_position_uid("position-uid", board)
    assert provider.id_by_isin("RU0009029540", board="TQTF") == c.id
    assert provider.id_by_position_uid("position-uid", board="TQTF") == c.id
    with pytest.raises(ValueError, match="unknown position UID"):
        provider.id_by_position_uid("share-uid")
    with pytest.raises(ValueError, match="unknown ISIN"):
        provider.id_by_isin("ru0009029540")

    single, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE | {"isin": ""}]), 100)
    assert single.isin(a.id) is None
    assert single.id_by_position_uid("position-uid") == a.id
    with pytest.raises(ValueError, match="unknown ISIN"):
        single.id_by_isin("")
    with pytest.raises(ValueError, match="unconfigured"):
        single.position_uid(b.id)


def test_provider_round_trip(tmp_path: Path) -> None:
    """
    Compare typed broker, replay and catalog definitions with exact lot and tick sizes.
    """
    provider, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    replayed = provider.load_reference(equity.id, json.dumps({"instrument": SHARE}), 101)
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([equity])
    (stored,) = catalog.instruments([str(equity.id)])

    for item in (equity, replayed, stored):
        assert isinstance(item, Equity)
        assert str(item.id) == "SBER-TQBR.MOEX"
        assert item.isin == "RU0009029540"
        assert item.price_increment.as_decimal() == Decimal("0.01")
        assert item.lot_size is not None
        assert item.lot_size.as_decimal() == 10

    assert replayed.ts_init == 101
    assert stored.ts_init == 100
    with pytest.raises(ValueError, match="lot"):
        provider.load_reference(equity.id, json.dumps({"instrument": SHARE | {"lot": 1}}), 101)


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"uid": "other"}, "duplicate T-Bank instrument identity"),
        ({"classCode": "TQTF"}, "duplicate terms ID"),
        ({"minPriceIncrement": {"nano": 0}}, "invalid share tick"),
        ({"realExchange": "REAL_EXCHANGE_RTS"}, "expected a MOEX share listing"),
    ],
)
def test_provider_rejects_bad_snapshots(change: dict, error: str) -> None:
    """
    Reject duplicate IDs, duplicate broker UIDs and malformed or foreign listings.
    """
    with pytest.raises(ValueError, match=error):
        TBankInstrumentProvider.from_shares(json.dumps([SHARE, SHARE | change]), 100)


@pytest.mark.parametrize("serialize", [False, True])
def test_native_data_provider_factory(serialize: bool) -> None:
    """
    Register a quote-only instrument universe without any broker calls.
    """
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    config = TBankDataClientConfig([], "sandbox", "test-token", provider=provider)
    assert isinstance(config.provider, TBankInstrumentProvider)
    assert TBankDataClientConfig([], "sandbox", "test-token").provider is None
    trader = TraderId.from_str("TESTER-001")
    builder = LiveNode.builder("MOEX-PROVIDER", trader, Environment.SANDBOX)
    if serialize:
        builder = builder.with_emulator_config(
            OrderEmulatorConfig(serialize_oco_releases=True, require_closed_oto_parent=True),
        )
    node = (
        builder.with_reconciliation(False)
        .add_data_client(None, TBankDataClientFactory(), config)
        .build()
    )
    try:
        assert node.trader_id == trader
        assert node.environment == Environment.SANDBOX
    finally:
        node.dispose()


def test_production_derivative_provider_refuses_cash_trading(tmp_path: Path) -> None:
    """
    Reject cash profiles and incomplete derivative inventories before broker I/O.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    row = _future_listing("TYPE_SECURITY", "SBER")
    provider = TBankInstrumentProvider.from_listings(json.dumps([["future", row]]), 100)
    instrument = provider.mappings[0][0]
    configure = TBankProductionExecutionClientConfig.from_provider
    path = tmp_path / "observer.journal"
    args = ("account", "test-token", path)
    profile = json.dumps(
        {
            "broker_account": "account",
            "strategy_id": "TEST-001",
            "day_start_secs": 75600,
            "opening_equity_rub_nanos": 1000,
            "max_daily_loss_rub_nanos": 100,
            "limits": {str(instrument): {"max_order_units": 1, "max_position_units": 1}},
        },
    )
    with pytest.raises(ValueError, match="invalid production reconciliation budget"):
        configure(*args, provider, [instrument], max_age_ns=0)
    with pytest.raises(ValueError, match="invalid production cash inventory"):
        configure(*args, provider, [instrument], profile, max_age_ns=0)
    with pytest.raises(ValueError, match="only currency or metal"):
        configure(
            *args,
            provider,
            [instrument],
            profile,
            allow_delivery_fok=True,
            exposure_limits_json=json.dumps(
                {"max_purchase_rub_nanos": 100, "max_gross_exposure_rub_nanos": 200},
            ),
            max_age_ns=0,
        )
    peer = row | {"uid": "peer", "positionUid": "peer-position", "ticker": "OTHER"}
    contracts = TBankInstrumentProvider.from_listings(
        json.dumps([["future", row], ["future", peer]]),
        100,
    )
    ids = [mapping[0] for mapping in contracts.mappings]
    with pytest.raises(ValueError, match="invalid production reconciliation budget"):
        configure(*args, contracts, ids[::-1], max_age_ns=0)

    for scope in [ids[:1], ids * 2]:
        with pytest.raises(ValueError, match="invalid production cash inventory"):
            configure(*args, contracts, scope, max_age_ns=0)
    with pytest.raises(ValueError, match="invalid production cash inventory"):
        configure(*args, contracts, ids, profile, max_age_ns=0)
    share = SHARE | {"uid": "other", "positionUid": "second"}
    mixed = TBankInstrumentProvider.from_listings(
        json.dumps([["future", row], ["share", share]]),
        100,
    )
    with pytest.raises(ValueError, match="invalid production cash inventory"):
        configure(*args, mixed, [instrument], max_age_ns=0)
    mixed_ids = [mapping[0] for mapping in mixed.mappings]
    with pytest.raises(ValueError, match="invalid production reconciliation budget"):
        configure(*args, mixed, mixed_ids, max_age_ns=0)
    with pytest.raises(ValueError, match="invalid production cash inventory"):
        configure(*args, mixed, mixed_ids[::-1], max_age_ns=0)
    with pytest.raises(ValueError, match="invalid production cash inventory"):
        configure(*args, mixed, mixed_ids, profile, max_age_ns=0)
    assert not path.exists()


def test_production_provider_separates_inventory_and_order_scope(tmp_path: Path) -> None:
    """
    Reject invalid scope and risk limits before production I/O.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    other = SHARE | {"ticker": "OTHER", "uid": "other", "positionUid": "second"}
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE, other]), 100)
    first, second = (row[0] for row in provider.mappings)
    path = tmp_path / "production.journal"
    configure = TBankProductionExecutionClientConfig.from_provider
    args = ("account", "test-token", path, provider)
    with pytest.raises(ValueError, match="empty production order scope"):
        configure(*args, [])

    for scope in [[second, second], [InstrumentId.from_str("UNKNOWN-TQBR.MOEX")]]:
        with pytest.raises(ValueError, match="invalid production cash inventory"):
            configure(*args, scope, max_age_ns=0)

    profile = json.dumps(
        {
            "broker_account": "account",
            "strategy_id": "TEST-001",
            "day_start_secs": 75600,
            "opening_equity_rub_nanos": 1000,
            "max_daily_loss_rub_nanos": 100,
            "limits": {str(first): {"max_order_units": 10, "max_position_units": 20}},
        },
    )
    with pytest.raises(ValueError, match="invalid production cash risk scope"):
        configure(*args, [second], profile, max_age_ns=0)
    with pytest.raises(ValueError, match="invalid production reconciliation budget"):
        configure(*args, [first], profile, max_age_ns=0)

    for fields in [{"strategy_id": "EXTERNAL"}, {"day_start_secs": 0}, {"day_start_secs": 75601}]:
        invalid = json.dumps(json.loads(profile) | fields)
        with pytest.raises(ValueError, match="invalid production cash risk scope"):
            configure(*args, [first], invalid, max_age_ns=0)
    with pytest.raises(ValueError, match="timeout outside"):
        configure(*args, [second], timeout_secs=0)
    with pytest.raises(ValueError, match="invalid API token"):
        configure("account", "", path, provider, [second, first])
    with pytest.raises(ValueError, match="immediate limits require"):
        configure(*args, [first], profile, allow_immediate_limits=True)
    assert not path.exists()


def test_production_provider_requires_all_delivery_wallets(tmp_path: Path) -> None:
    """
    Require every wallet and explicit delivery permissions.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    rows = [["currency", currency_listing(code, 1)] for code in ("cny", "xau")]
    provider = TBankInstrumentProvider.from_listings(json.dumps(rows), 100)
    scope = [row[0] for row in provider.mappings]
    path = tmp_path / "production.journal"
    configure = TBankProductionExecutionClientConfig.from_provider
    args = ("account", "test-token", path, provider)
    with pytest.raises(ValueError, match="invalid production cash inventory"):
        configure(*args, scope[:1], max_age_ns=0)
    with pytest.raises(ValueError, match="invalid production reconciliation budget"):
        configure(*args, scope[::-1], max_age_ns=0)
    with pytest.raises(ValueError, match="missing delivery FOK profile"):
        configure(*args, scope, allow_delivery_fok=True)
    with pytest.raises(ValueError, match="missing delivery IOC profile"):
        configure(*args, scope, allow_delivery_ioc=True)
    with pytest.raises(ValueError, match="exclusive single-order routing"):
        configure(
            *args,
            scope,
            allow_delivery_ioc=True,
            allow_immediate_limits=True,
            exposure_limits_json=json.dumps(
                {"max_purchase_rub_nanos": 100, "max_gross_exposure_rub_nanos": 200},
            ),
            risk_profile_json=json.dumps(
                {
                    "broker_account": "account",
                    "strategy_id": "TEST-001",
                    "day_start_secs": 75600,
                    "opening_equity_rub_nanos": 1000,
                    "max_daily_loss_rub_nanos": 100,
                    "limits": {str(scope[0]): {"max_order_units": 10, "max_position_units": 20}},
                },
            ),
        )
    assert not path.exists()


def test_production_configuration_rejects_duplicate_instrument_limits(tmp_path: Path) -> None:
    """
    Reject ambiguous position caps before inventory verification or journal creation.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    path = tmp_path / "orders.journal"
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    profile = """
    {
        "broker_account": "test", "strategy_id": "TEST-001", "day_start_secs": 75600,
        "opening_equity_rub_nanos": 1000, "max_daily_loss_rub_nanos": 100,
        "limits": {
            "SBER-TQBR.MOEX": {"max_order_units": 10, "max_position_units": 10},
            "SBER-TQBR.MOEX": {"max_order_units": 100, "max_position_units": 100}
        }
    }
    """
    with pytest.raises(ValueError, match="invalid production cash profile"):
        TBankProductionExecutionClientConfig.verify(
            "test",
            "test-token",
            path,
            [],
            "[]",
            [instrument],
            risk_profile_json=profile,
            max_age_ns=0,
        )
    assert not path.exists()


def test_production_configuration_rejects_empty_scope(tmp_path: Path) -> None:
    """
    Fail before network access or journal creation when scope is absent.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientFactory

    path = tmp_path / "orders.journal"
    assert TBankProductionExecutionClientFactory().name() == "TBANK_PRODUCTION_EXECUTION"
    with pytest.raises(ValueError, match="empty production order scope"):
        TBankProductionExecutionClientConfig.verify("test", "test-token", path, [], "[]", [])
    assert not path.exists()


@pytest.mark.parametrize(
    ("limits", "message"),
    [
        ({"max_purchase_rub_nanos": 1}, "invalid production cash exposure limits"),
        (
            {"max_purchase_rub_nanos": 0, "max_gross_exposure_rub_nanos": 1},
            "nonpositive production cash exposure limit",
        ),
        (
            {"max_purchase_rub_nanos": 1, "max_gross_exposure_rub_nanos": 2},
            "exposure limits require a production cash profile",
        ),
    ],
)
def test_production_exposure_requires_valid_limits_and_profile(
    tmp_path: Path,
    limits: dict[str, int],
    message: str,
) -> None:
    """
    Reject invalid exposure settings before creating a journal or contacting the broker.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    path = tmp_path / "orders.journal"
    with pytest.raises(ValueError, match=message):
        TBankProductionExecutionClientConfig.verify(
            "test",
            "test-token",
            path,
            [],
            "[]",
            [InstrumentId.from_str("TEST.MOEX")],
            exposure_limits_json=json.dumps(limits),
        )
    assert not path.exists()


@pytest.mark.parametrize(
    ("capacity", "per_instrument", "message"),
    [
        (0, 1, "invalid production working order limit"),
        (128, 1, "invalid production working order limit"),
        (2, 1, "multiple production orders require exposure limits"),
        (1, 0, "invalid production working order limit per instrument"),
        (1, 2, "invalid production working order limit per instrument"),
    ],
)
def test_production_working_orders_require_bounded_capacity_and_exposure(
    tmp_path: Path,
    capacity: int,
    per_instrument: int,
    message: str,
) -> None:
    """
    Reject unsupported capacity before contacting T-Bank.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    path = tmp_path / "orders.journal"
    with pytest.raises(ValueError, match=message):
        TBankProductionExecutionClientConfig.verify(
            "test",
            "test-token",
            path,
            [],
            "[]",
            [InstrumentId.from_str("TEST.MOEX")],
            max_working_orders=capacity,
            max_working_orders_per_instrument=per_instrument,
        )
    assert not path.exists()


@pytest.mark.parametrize(
    ("age", "message"),
    [
        (0, "positive book age"),
        (11, "positive book age"),
        (10, "production repricing requires exposure limits"),
    ],
)
def test_production_repricing_requires_window_and_exposure(
    tmp_path: Path,
    age: int,
    message: str,
) -> None:
    """
    Reject an invalid book age or missing risk budget before contacting the broker.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    path = tmp_path / "orders.journal"
    with pytest.raises(ValueError, match=message):
        TBankProductionExecutionClientConfig.verify(
            "test",
            "test-token",
            path,
            [],
            "[]",
            [InstrumentId.from_str("TEST.MOEX")],
            max_age_ns=10,
            max_reprice_book_age_ns=age,
        )
    assert not path.exists()


def test_production_delivery_requires_complete_scope_before_broker_io(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Check both wallets before validating the time budget or contacting production.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_reference_cycle.py"))
    manifests = []
    terms = []
    scope = []

    for code, kind in [("cny", "currency"), ("xau", "metal")]:
        row = currency_listing(code, 1)
        if kind == "metal":
            row["lot"] = 1
        manifest, term = cycle["native_metadata"](json.dumps(row).encode(), kind)
        manifests.append(json.dumps(manifest))
        terms.append(term)
        scope.append(InstrumentId.from_str(manifest["mapping"]["instrument"]))

    path = tmp_path / "production.journal"
    args = ("account", "test-token", path, manifests, json.dumps(terms))
    with pytest.raises(ValueError, match="invalid production cash inventory"):
        TBankProductionExecutionClientConfig.verify(*args, scope[:1], max_age_ns=0)
    with pytest.raises(ValueError, match="invalid production reconciliation budget"):
        TBankProductionExecutionClientConfig.verify(*args, scope, max_age_ns=0)
    with pytest.raises(ValueError, match="missing delivery FOK profile"):
        TBankProductionExecutionClientConfig.verify(
            *args,
            scope,
            allow_delivery_fok=True,
            max_age_ns=0,
        )

    profile = json.dumps(
        {
            "broker_account": "account",
            "strategy_id": "TEST-001",
            "day_start_secs": 75600,
            "opening_equity_rub_nanos": 1000,
            "max_daily_loss_rub_nanos": 100,
            "limits": {
                str(symbol): {"max_order_units": 1000, "max_position_units": 1000}
                for symbol in scope
            },
        },
    )
    limits = json.dumps({"max_purchase_rub_nanos": 100, "max_gross_exposure_rub_nanos": 200})
    with pytest.raises(ValueError, match="missing delivery exposure limits"):
        TBankProductionExecutionClientConfig.verify(
            *args,
            scope,
            profile,
            allow_delivery_fok=True,
            max_age_ns=0,
        )
    with pytest.raises(ValueError, match="exclusive single-order routing"):
        TBankProductionExecutionClientConfig.verify(
            *args,
            scope,
            profile,
            allow_delivery_fok=True,
            exposure_limits_json=limits,
            allow_immediate_limits=True,
            max_age_ns=0,
        )
    with pytest.raises(ValueError, match="invalid production reconciliation budget"):
        TBankProductionExecutionClientConfig.verify(
            *args,
            scope,
            profile,
            allow_delivery_fok=True,
            exposure_limits_json=limits,
            max_age_ns=0,
        )
    with pytest.raises(ValueError, match="missing delivery IOC profile"):
        TBankProductionExecutionClientConfig.verify(
            *args,
            scope,
            allow_delivery_ioc=True,
            max_age_ns=0,
        )
    with pytest.raises(ValueError, match="exclusive single-order routing"):
        TBankProductionExecutionClientConfig.verify(
            *args,
            scope,
            profile,
            allow_delivery_ioc=True,
            exposure_limits_json=limits,
            max_working_orders=2,
            max_age_ns=0,
        )

    for enable_fok in (False, True):
        with pytest.raises(ValueError, match="invalid production reconciliation budget"):
            TBankProductionExecutionClientConfig.verify(
                *args,
                scope,
                profile,
                allow_delivery_fok=enable_fok,
                allow_delivery_ioc=True,
                exposure_limits_json=limits,
                max_age_ns=0,
            )
    assert not path.exists()


def test_production_immediate_limits_require_explicit_exposure(tmp_path: Path) -> None:
    """
    Reject IOC/FOK permission without a budget before contacting the broker.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    path = tmp_path / "orders.journal"
    with pytest.raises(ValueError, match="immediate limits require production exposure limits"):
        TBankProductionExecutionClientConfig.verify(
            "test",
            "test-token",
            path,
            [],
            "[]",
            [InstrumentId.from_str("TEST.MOEX")],
            allow_immediate_limits=True,
        )
    assert not path.exists()


def test_production_cash_list_requires_explicit_multi_order_limits(tmp_path: Path) -> None:
    """
    Reject opt-in with a single working order before broker verification.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    path = tmp_path / "orders.journal"

    with pytest.raises(ValueError, match="at least two working orders per instrument"):
        TBankProductionExecutionClientConfig.verify(
            "test",
            "test-token",
            path,
            [],
            "[]",
            [InstrumentId.from_str("TEST.MOEX")],
            allow_order_lists=True,
        )
    assert not path.exists()


class _CashLimits(Strategy):
    equity: Equity
    execution_client: ClientId
    submitted: bool
    amend: bool
    members: list[ClientOrderId]
    balances: dict[int, tuple[Decimal, Decimal]]

    def on_start(self) -> None:
        self.subscribe_quotes(self.equity.id)

    def on_quote(self, quote: QuoteTick) -> None:
        account = self.cache.account_for_venue(self.equity.id.venue)

        self.balances[quote.ts_init] = (
            account.balance_total().as_decimal(),
            account.balance_locked().as_decimal(),
        )

        if self.amend and quote.ts_init == 1500:
            self.modify_orders(
                [
                    (self.members[0], None, Price.from_str("100.00"), None),
                    (self.members[1], None, Price.from_str("99.00"), None),
                ],
            )
            return

        if self.submitted:
            return

        self.submitted = True
        prices = ("98.00", "97.00") if self.amend else ("100.00", "99.00")
        orders = [
            self.order_factory.limit(
                quote.instrument_id,
                OrderSide.BUY,
                Quantity.from_str("20"),
                Price.from_str(price),
                time_in_force=TimeInForce.DAY,
            )
            for price in prices
        ]
        self.members = [order.client_order_id for order in orders]
        self.submit_order_list(orders, client_id=self.execution_client)


def _cash_equity(family: str) -> Equity:
    row = {**SHARE, "apiTradeAvailableFlag": True}
    if family == "fund":
        del row["shareType"]
        row.update(
            ticker="TESTFUND",
            uid="fund-uid",
            positionUid="fund-position",
            focusType="equity",
            lot=1,
        )
        del row["isin"]

    provider = TBankInstrumentProvider.from_listings(json.dumps([[family, row]]), 100)
    equity = provider.load_reference(provider.mappings[0][0], json.dumps({"instrument": row}), 101)
    assert isinstance(equity, Equity)
    return equity


@pytest.mark.parametrize(
    ("action", "trading"),
    [
        (MarketStatusAction.PRE_OPEN, False),
        (MarketStatusAction.CROSS, None),
        (MarketStatusAction.NOT_AVAILABLE_FOR_TRADING, False),
        (MarketStatusAction.TRADING, False),
    ],
)
def test_cash_equity_status_blocks_orders_until_trading(
    action: MarketStatusAction,
    trading: bool | None,
) -> None:
    """
    Reject an executable purchase during a restriction and fill after reopening.
    """
    equity = _cash_equity("share")
    size = Quantity.from_int(10)
    bid = Price.from_str("99.00")
    ask = Price.from_str("100.00")
    rejected = []
    filled = []

    class StatusProbe(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(equity.id)

        def on_quote(self, quote: QuoteTick) -> None:
            self.submit_order(
                self.order_factory.limit(
                    equity.id,
                    OrderSide.BUY,
                    size,
                    quote.ask_price,
                    time_in_force=TimeInForce.IOC,
                    post_only=False,
                ),
            )

        def on_order_rejected(self, event: OrderRejected) -> None:
            rejected.append((event.ts_event, event.reason))

        def on_order_filled(self, event: OrderFilled) -> None:
            filled.append((event.ts_event, event.last_qty, event.last_px))

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("20000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_strategy(StatusProbe(StrategyConfig()))
        engine.add_data(
            [
                InstrumentStatus(equity.id, action, 200, 200, is_trading=trading),
                InstrumentStatus(equity.id, MarketStatusAction.TRADING, 400, 400, is_trading=True),
            ],
        )
        engine.add_data(
            [QuoteTick(equity.id, bid, ask, size, size, ts, ts) for ts in (300, 500)],
        )
        engine.run()
        assert filled == [(500, size, ask)]
        assert len(rejected) == 1
        assert rejected[0][0] == 300
        assert "cannot accept order" in rejected[0][1]
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("action", "trading"),
    [
        (MarketStatusAction.PRE_OPEN, False),
        (MarketStatusAction.CROSS, None),
        (MarketStatusAction.NOT_AVAILABLE_FOR_TRADING, False),
        (MarketStatusAction.TRADING, False),
    ],
)
@pytest.mark.parametrize("resting", [False, True])
@pytest.mark.parametrize("with_late_events", [False, True])
def test_cash_equity_status_requires_fresh_quote_after_reopen(
    with_late_events: bool,
    resting: bool,
    action: MarketStatusAction,
    trading: bool | None,
) -> None:
    """
    Keep resting and newly accepted orders away from stale quotes on reopening.
    """
    equity = _cash_equity("share")
    size = Quantity.from_int(10)
    bid = Price.from_str("99.00")
    ask = Price.from_str("100.00")
    rejected = []
    filled = []

    class StatusProbe(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(equity.id)
            self.subscribe_instrument_status(equity.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if resting and quote.ts_init == 150:
                self.buy()

        def on_instrument_status(self, event: InstrumentStatus) -> None:
            if not resting and event.is_trading:
                self.buy()

        def buy(self) -> None:
            self.submit_order(
                self.order_factory.limit(
                    equity.id,
                    OrderSide.BUY,
                    size,
                    ask,
                    time_in_force=TimeInForce.DAY,
                    post_only=False,
                ),
            )

        def on_order_rejected(self, event: OrderRejected) -> None:
            rejected.append((event.ts_event, event.reason))

        def on_order_filled(self, event: OrderFilled) -> None:
            filled.append((event.ts_event, event.last_qty, event.last_px))

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("20000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_strategy(StatusProbe(StrategyConfig()))
        engine.add_data(
            [
                InstrumentStatus(equity.id, action, 200, 200, is_trading=trading),
                InstrumentStatus(equity.id, MarketStatusAction.TRADING, 400, 400, is_trading=True),
            ],
        )
        engine.add_data(
            [
                QuoteTick(equity.id, bid, Price.from_str("101.00"), size, size, 150, 150),
                QuoteTick(equity.id, bid, ask, size, size, 300, 300),
                QuoteTick(equity.id, bid, ask, size, size, 350, 450),
                QuoteTick(equity.id, bid, ask, size, size, 500, 500),
            ],
        )

        if with_late_events:
            engine.add_data(
                [TradeTick(equity.id, ask, size, AggressorSide.SELL, TradeId("LATE"), 320, 420)],
            )
            bar_type = BarType.from_str(f"{equity.id}-1-MINUTE-LAST-EXTERNAL")
            engine.add_data([Bar(bar_type, ask, ask, ask, ask, size, 330, 430)])

            depth = OrderBookDepth(
                equity.id,
                [BookOrder(OrderSide.BUY, bid, size, 0)],
                [BookOrder(OrderSide.SELL, ask, size, 0)],
                [1],
                [1],
                RecordFlag.F_SNAPSHOT.value | RecordFlag.F_LAST.value,
                1,
                340,
                440,
            )

            engine.add_data([depth])

        engine.run()
        assert filled == [(500, size, ask)]
        assert not rejected
    finally:
        engine.dispose()


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("submit_at", [None, 150, 400])
@pytest.mark.parametrize("status_gap", [False, True])
def test_cash_equity_status_l2_catalog_after_reopen(
    tmp_path: Path,
    chunk_size: int | None,
    submit_at: int | None,
    status_gap: bool,
) -> None:
    """
    Exclude old L2 offers and late replacements when the trading session reopens.
    """
    equity = _cash_equity("share")
    size = Quantity.from_int(10)
    ask = Price.from_str("100.00")
    filled = []
    observations = []

    class StatusBuyer(Strategy):
        def on_start(self) -> None:
            self.subscribe_instrument_status(equity.id)

        def on_instrument_status(self, event: InstrumentStatus) -> None:
            observations.append((event.ts_init, self.cache.has_trading_status_gap(equity.id)))
            if event.ts_init == submit_at:
                self.submit_order(
                    self.order_factory.limit(
                        equity.id,
                        OrderSide.BUY,
                        size,
                        ask,
                        time_in_force=TimeInForce.DAY,
                        post_only=False,
                    ),
                )

        def on_order_filled(self, event: OrderFilled) -> None:
            filled.append((event.ts_event, event.last_qty, event.last_px))

    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([equity])
    catalog.write_instrument_statuses(
        [
            InstrumentStatus(equity.id, MarketStatusAction.TRADING, 150, 150, is_trading=True),
            InstrumentStatus(
                equity.id,
                MarketStatusAction.NONE,
                200,
                200,
                reason="STATUS_UNAVAILABLE",
            )
            if status_gap
            else InstrumentStatus(equity.id, MarketStatusAction.PAUSE, 200, 200, is_trading=False),
            InstrumentStatus(equity.id, MarketStatusAction.TRADING, 400, 400, is_trading=True),
        ],
    )
    book = OrderBook(equity.id, BookType.L2_MBP)
    deltas = []

    for event, received in [(300, 300), (350, 450), (500, 500)]:
        depth = OrderBookDepth(
            equity.id,
            [BookOrder(OrderSide.BUY, Price.from_str("99.00"), size, 0)],
            [BookOrder(OrderSide.SELL, ask, size, 0)],
            [1],
            [1],
            RecordFlag.F_SNAPSHOT.value | RecordFlag.F_LAST.value,
            1,
            event,
            received,
        )

        book.apply_depth(depth)
        deltas.extend(book.to_deltas(event, received).deltas)

    if submit_at is not None:
        catalog.write_order_book_deltas(deltas)

    config = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                book_type=BookType.L2_MBP,
                base_currency=Currency.from_str("RUB"),
                starting_balances=["20000 RUB"],
                fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            ),
        ],
        data=[
            BacktestDataConfig(
                data_type=kind,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=equity.id,
            )
            for kind in (NautilusDataType.InstrumentStatus, NautilusDataType.OrderBookDelta)
        ],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    node = BacktestNode([config])
    try:
        node.build()
        node.add_strategy(config.id, StatusBuyer(StrategyConfig()))

        if submit_at is None:
            with pytest.raises(RuntimeError, match="No order book data found"):
                node.run()
            return

        assert len(node.run()) == 1
        assert filled == [(500, size, ask)]
        assert observations == [(150, False), (200, status_gap), (400, False)]
    finally:
        node.dispose()


class _CashRoundTrip(Strategy):
    instrument_id: InstrumentId

    def on_start(self) -> None:
        self.subscribe_quotes(self.instrument_id)

    def on_quote(self, quote: QuoteTick) -> None:
        if quote.ts_init == 1000:
            side, price, tif = OrderSide.BUY, quote.ask_price, TimeInForce.IOC
        elif quote.ts_init == 2000:
            side, price, tif = OrderSide.SELL, quote.bid_price, TimeInForce.FOK
        else:
            return

        self.submit_order(
            self.order_factory.limit(
                self.instrument_id,
                side,
                Quantity.from_int(1),
                price,
                time_in_force=tif,
            ),
        )


def _cash_event(at: int, amount: int, reason: str) -> dict:
    return {
        "event_id": f"cash-{at}",
        "source_sha256": "c" * 64,
        "effective_at": at,
        "available_at": 1,
        "reason": reason,
        "amount": {"currency": "RUB", "amount_nanos": amount},
    }


def test_cash_schedule_rejects_invalid_scope_and_positive_tax() -> None:
    """
    Reject a different account issuer or a positive tax debit.
    """
    venue = _cash_equity("fund").id.venue
    account = AccountId("MOEX-001")
    transfer = json.dumps([_cash_event(1500, 1, "Transfer")])

    with pytest.raises(ValueError, match="venue mismatch"):
        DatedCashModule(venue, AccountId("OTHER-001"), transfer)

    with pytest.raises(ValueError, match="tax debit"):
        DatedCashModule(venue, account, json.dumps([_cash_event(1500, 1, "Tax")]))


@pytest.mark.parametrize(
    ("second_id", "amount", "error"),
    [
        ("cash-1500", -1, "duplicate scheduled cash event"),
        ("second", -600_000_000_000, "cash adjustment exceeds available funds"),
        ("second", -400_000_000_000, None),
    ],
)
def test_cash_schedule_simultaneous_debits(
    second_id: str,
    amount: int,
    error: str | None,
) -> None:
    """
    Check all simultaneous debits against the same available balance.
    """
    venue = _cash_equity("fund").id.venue
    account = AccountId("MOEX-001")
    first = _cash_event(1500, amount, "Transfer")
    second = {**first, "event_id": second_id}
    modules = [DatedCashModule(venue, account, json.dumps([row])) for row in (first, second)]
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))

    try:
        engine.add_venue(
            venue=venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_str("1000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            modules=modules,
        )

        if error is not None:
            with pytest.raises(RuntimeError, match=error):
                engine.run(start=1000, end=2000)

            if second_id == "second":
                assert engine.cache.account_for_venue(venue).balance_total(rub).as_decimal() == 1000
        else:
            engine.run(start=1000, end=2000)
            assert engine.cache.account_for_venue(venue).balance_total(rub).as_decimal() == 200
    finally:
        engine.dispose()


def _dated_cash_dividend(
    equity: Equity,
    withholding: str | None = None,
    *,
    ex_at: int = 1400,
    settled_at: int = 1300,
) -> DatedDividendModule:
    terms = {
        "id": "fund",
        "instrument": str(equity.id),
        "effective_from": 1,
        "available_at": 1,
        "source_sha256": "a" * 64,
        "money": {
            "currency": "RUB",
            "lot_size": "1",
            "quantity_increment": "1",
            "price_increment": "0.01",
            "quotation": "CurrencyPerUnit",
            "margin": {},
        },
    }

    payment = {
        "claim_id": "distribution",
        "instrument": str(equity.id),
        "terms_id": "fund",
        "source_sha256": "a" * 64,
        "available_at": 1,
        "history_start": 1,
        "ex_at": ex_at,
        "record_at": 1500,
        "payment_at": 2500,
        "amount_per_unit": "1.250000001",
        "calendar_id": "fixture",
        "windows": [{"from": 1, "until": 1200, "settled_at": settled_at}],
    }

    return DatedDividendModule(
        equity.id.venue,
        AccountId("MOEX-001"),
        "cash",
        json.dumps([terms]),
        json.dumps([payment]),
        withholding_json=withholding,
    )


def _cash_withholding(amount: int, available: int = 2500) -> str:
    evidence = {
        "tax": {"currency": "RUB", "amount_nanos": amount},
        "source_sha256": "b" * 64,
        "available_at": available,
    }

    return json.dumps([["distribution", evidence]])


def test_cash_dividend_schedule_rejects_bad_withholding() -> None:
    """
    Reject late, negative, duplicated or unrelated tax evidence.
    """
    fund = _cash_equity("fund")
    valid = _cash_withholding(1)

    for invalid in (
        _cash_withholding(-1),
        _cash_withholding(1, available=2501),
        valid.replace("RUB", "USD"),
        valid.replace("distribution", "other"),
        json.dumps(json.loads(valid) * 2),
    ):
        with pytest.raises(ValueError, match="withholding"):
            _dated_cash_dividend(fund, invalid)


@pytest.mark.parametrize("route", ["engine", "node", "stream"])
@pytest.mark.parametrize(
    ("ex_at", "settled_at", "tax_nanos", "expected_pnl"),
    [
        pytest.param(1400, 1300, 0, "1.210000001", id="gross"),
        pytest.param(1400, 1500, 250_000_000, "0.960000001", id="settled-at-record"),
        pytest.param(1400, 1300, 1_250_000_001, "-0.04", id="fully-withheld"),
        pytest.param(1000, 1300, 0, "-0.04", id="bought-at-ex"),
        pytest.param(1400, 1501, 0, "-0.04", id="settled-after-record"),
    ],
)
def test_cash_dividend_after_sale_reaches_portfolio(
    tmp_path: Path,
    route: str,
    ex_at: int,
    settled_at: int,
    tax_nanos: int,
    expected_pnl: str,
) -> None:
    """
    Pay the retained claim between ticks after the strategy sells.
    """
    fund = _cash_equity("fund")
    rub = Currency.from_str("RUB")
    module = _dated_cash_dividend(
        fund,
        _cash_withholding(tax_nanos) if tax_nanos else None,
        ex_at=ex_at,
        settled_at=settled_at,
    )

    movements = [
        _cash_event(2700, -3_250_000_000, "Tax"),
        _cash_event(1100, 10_250_000_001, "Transfer"),
        _cash_event(1800, -1, "Transfer"),
    ]

    cash = DatedCashModule(fund.id.venue, AccountId("MOEX-001"), json.dumps(movements))
    fee = MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0))
    strategy = _CashRoundTrip(StrategyConfig())
    strategy.instrument_id = fund.id
    size = Quantity.from_int(10)
    quotes = [
        QuoteTick(fund.id, Price.from_str("215.46"), Price.from_str("215.50"), size, size, ts, ts)
        for ts in (1000, 2000, 3000)
    ]
    engine_config = BacktestEngineConfig(bypass_logging=True, run_analysis=False)
    if route == "engine":
        engine = BacktestEngine(engine_config)
        engine.add_venue(
            venue=fund.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_str("1000 RUB")],
            fee_model=fee,
            modules=[module, cash],
        )
        engine.add_instrument(fund)
        engine.add_strategy(strategy)
        engine.add_data(quotes)
    else:
        catalog = ParquetDataCatalog(str(tmp_path))
        catalog.write_instruments([fund])
        catalog.write_quotes(quotes)

        venue = BacktestVenueConfig(
            name="MOEX",
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            book_type=BookType.L1_MBP,
            base_currency=rub,
            starting_balances=["1000 RUB"],
            fee_model=fee,
            modules=[module, cash],
        )

        assert isinstance(venue.modules[0], type(module))
        assert isinstance(venue.modules[1], DatedCashModule)

        config = BacktestRunConfig(
            venues=[venue],
            data=[
                BacktestDataConfig(
                    data_type=NautilusDataType.QuoteTick,
                    catalog=DataCatalogConfig(path=str(tmp_path)),
                    instrument_id=fund.id,
                ),
            ],
            engine=engine_config,
            chunk_size=1 if route == "stream" else None,
            raise_exception=True,
            dispose_on_completion=False,
        )

        engine = BacktestNode([config])
        engine.build()
        engine.add_strategy(config.id, strategy)

    try:
        if isinstance(engine, BacktestEngine):
            engine.run()
            result = engine.get_result()
        else:
            (result,) = engine.run()

        (position,) = strategy.cache.positions_closed()
        assert position.realized_pnl.as_decimal() == Decimal("-0.04")
        account = strategy.cache.account_for_venue(fund.id.venue)
        expected = Decimal(expected_pnl)
        # Transfers and the separate account tax change cash, outside instrument PnL.
        closing_cash = 1000 + 7 + expected
        assert account.balance_total(rub).as_decimal() == closing_cash
        portfolio = strategy.portfolio
        assert portfolio.realized_pnl(fund.id).as_decimal() == expected
        assert portfolio.total_pnl(fund.id).as_decimal() == expected
        assert portfolio.realized_pnls()[rub].as_decimal() == expected
        assert portfolio.total_pnls()[rub].as_decimal() == expected
        snapshot = portfolio.build_snapshot(AccountId("MOEX-001"))
        assert snapshot.realized_pnls[0].as_decimal() == expected
        assert snapshot.total_equity[0].as_decimal() == closing_cash

        # Only external transfers are capital flows. The separate tax remains an expense.
        after_tax = expected - Decimal("3.25")
        statistics = result.stats_pnls["RUB"]
        assert statistics["PnL (total)"] == pytest.approx(float(after_tax), abs=1e-12)
        assert statistics["PnL% (total)"] == pytest.approx(float(after_tax / 10), abs=1e-12)

        if isinstance(engine, BacktestEngine):
            engine.reset()
            assert portfolio.realized_pnls() == {}
            engine.run()
            assert portfolio.realized_pnl(fund.id).as_decimal() == expected
            assert (
                strategy.cache.account_for_venue(fund.id.venue).balance_total(rub).as_decimal()
                == closing_cash
            )
    finally:
        engine.dispose()


@pytest.mark.parametrize("exact", [False, True])
def test_cash_round_trip_commission_reaches_portfolio(exact: bool) -> None:
    """
    Replay the sandbox fund prices with either currency rounding or fractional kopecks.
    """
    fund = _cash_equity("fund")
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))

    try:
        engine.add_venue(
            venue=fund.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal("19998.25148"), rub)],
            fee_model=MakerTakerFeeModel(
                maker_rate=Decimal(0),
                taker_rate=Decimal("0.0005"),
                exact_commission=exact,
            ),
        )
        engine.add_instrument(fund)
        strategy = _CashRoundTrip(StrategyConfig())
        strategy.instrument_id = fund.id
        engine.add_strategy(strategy)
        size = Quantity.from_int(10)
        bid = Price.from_str("215.46")
        ask = Price.from_str("215.50")
        engine.add_data(
            [QuoteTick(fund.id, bid, ask, size, size, ts, ts) for ts in (1000, 2000, 3000)],
        )
        engine.run()
        (position,) = engine.cache.positions_closed()
        entry, exit_fill = position.events()
        assert entry.last_px == ask
        assert exit_fill.last_px == bid
        assert entry.commission.as_decimal() == Decimal("0.10775" if exact else "0.11")
        assert exit_fill.commission.as_decimal() == Decimal("0.10773" if exact else "0.11")
        expected = Decimal("-0.25548" if exact else "-0.26")
        assert position.realized_pnl.as_decimal() == expected
        assert strategy.portfolio.realized_pnl(fund.id).as_decimal() == expected
        analyzer = PortfolioAnalyzer()
        analyzer.add_positions([position])
        (record,) = analyzer.realized_pnls(rub)
        assert record[:2] == (str(position.id), exit_fill.ts_event)
        assert Decimal(str(record[2])) == expected
        account = engine.cache.account_for_venue(fund.id.venue)
        assert account.balance_total(rub).as_decimal() == Decimal("19998.25148") + expected
        assert account.balance_locked(rub).as_decimal() == 0
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("exact", "balance", "accepted"),
    [
        (True, "215.50", False),
        (True, "215.607749999", False),
        (True, "215.60775", True),
        (False, "215.60775", False),
        (False, "215.61", True),
    ],
)
def test_cash_buy_funds_include_commission(
    exact: bool,
    balance: str,
    accepted: bool,
) -> None:
    """
    Reject an underfunded cash buy before the exchange can debit a commission.
    """
    fund = _cash_equity("fund")
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))

    try:
        engine.add_venue(
            venue=fund.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(balance), rub)],
            fee_model=MakerTakerFeeModel(
                maker_rate=Decimal(0),
                taker_rate=Decimal("0.0005"),
                exact_commission=exact,
            ),
        )
        engine.add_instrument(fund)
        strategy = _CashRoundTrip(StrategyConfig())
        strategy.instrument_id = fund.id
        engine.add_strategy(strategy)
        size = Quantity.from_int(10)
        bid = Price.from_str("215.46")
        ask = Price.from_str("215.50")
        engine.add_data(
            [QuoteTick(fund.id, bid, ask, size, size, ts, ts) for ts in (1000, 1500)],
        )
        engine.run()
        (order,) = engine.cache.orders()
        account = engine.cache.account_for_venue(fund.id.venue)
        assert account.balance_locked(rub).as_decimal() == 0

        if accepted:
            assert order.status == OrderStatus.FILLED
            assert account.balance_total(rub).as_decimal() == 0
            assert len(engine.cache.positions_open()) == 1
        else:
            assert order.status == OrderStatus.DENIED
            assert account.balance_total(rub).as_decimal() == Decimal(balance)
            assert not engine.cache.positions_open()
    finally:
        engine.dispose()


@pytest.mark.parametrize("balance", ["199.099499999", "199.0995"])
def test_cash_open_order_commission_is_released_on_cancel(balance: str) -> None:
    """
    Keep a resting order's fee available and release it on cancellation.
    """
    fund = _cash_equity("fund")
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))

    class RestingBuys(Strategy):
        first: ClientOrderId

        def on_start(self) -> None:
            self.subscribe_quotes(fund.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == 3000:
                self.cancel_order(self.first)
                return

            if quote.ts_init not in (1000, 2000, 4000):
                return

            price = "100.00" if quote.ts_init == 1000 else "99.00"
            order = self.order_factory.limit(
                fund.id,
                OrderSide.BUY,
                Quantity.from_int(1),
                Price.from_str(price),
            )

            if quote.ts_init == 1000:
                self.first = order.client_order_id
            self.submit_order(order)

    try:
        engine.add_venue(
            venue=fund.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(balance), rub)],
            fee_model=MakerTakerFeeModel(
                maker_rate=Decimal(0),
                taker_rate=Decimal(0),
                overrides={fund.id: (Decimal("0.0005"), Decimal("0.0001"))},
                exact_commission=True,
            ),
        )
        engine.add_instrument(fund)
        engine.add_strategy(RestingBuys(StrategyConfig()))
        size = Quantity.from_int(10)
        bid = Price.from_str("101.00")
        ask = Price.from_str("101.01")
        engine.add_data(
            [
                QuoteTick(fund.id, bid, ask, size, size, ts, ts)
                for ts in (1000, 2000, 3000, 4000, 5000)
            ],
        )
        engine.run()
        first, second, third = sorted(engine.cache.orders(), key=lambda order: order.ts_init)
        assert first.status == OrderStatus.CANCELED
        enough = balance == "199.0995"
        assert second.status == (OrderStatus.ACCEPTED if enough else OrderStatus.DENIED)
        assert third.status == OrderStatus.ACCEPTED
        account = engine.cache.account_for_venue(fund.id.venue)
        assert account.balance_total(rub).as_decimal() == Decimal(balance)
        assert account.balance_locked(rub).as_decimal() == (198 if enough else 99)
    finally:
        engine.dispose()


@pytest.mark.parametrize("balance", ["3981.98", "3981.99"])
def test_cash_order_list_includes_both_commissions(balance: str) -> None:
    """
    Reject both members when a list exceeds the cash budget only through fees.
    """
    equity = _cash_equity("share")
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(balance), rub)],
            fee_model=MakerTakerFeeModel(
                maker_rate=Decimal(0),
                taker_rate=Decimal("0.0005"),
                exact_commission=True,
            ),
        )
        engine.add_instrument(equity)
        strategy = _CashLimits(StrategyConfig())
        strategy.equity = equity
        strategy.execution_client = ClientId("MOEX")
        strategy.submitted = False
        strategy.amend = False
        strategy.balances = {}
        engine.add_strategy(strategy)
        size = Quantity.from_int(100)
        bid = Price.from_str("100.99")
        ask = Price.from_str("101.00")
        engine.add_data(
            [QuoteTick(equity.id, bid, ask, size, size, ts, ts) for ts in (1000, 1500)],
        )
        engine.run()
        approved = balance == "3981.99"
        expected = OrderStatus.ACCEPTED if approved else OrderStatus.DENIED
        assert [strategy.cache.order(key).status for key in strategy.members] == [expected] * 2
        assert strategy.balances[1500] == (Decimal(balance), Decimal(3980 if approved else 0))
    finally:
        engine.dispose()


@pytest.mark.parametrize("fund_first", [False, True])
@pytest.mark.parametrize("balance", [1808, 1809])
def test_cash_mixed_list_uses_each_fee_schedule(fund_first: bool, balance: int) -> None:
    """
    Buying ten shares and ten fund units requires 1,800 RUB plus 9 RUB for the fund.
    """
    share, fund = _cash_equity("share"), _cash_equity("fund")
    pair = (fund, share) if fund_first else (share, fund)

    class MixedBuys(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(pair[0].id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init != 300:
                return

            list_id = self.order_factory.generate_order_list_id()
            trader = self.trader_id
            assert trader is not None
            self.submit_order_list(
                [
                    LimitOrder(
                        trader_id=trader,
                        strategy_id=self.strategy_id,
                        instrument_id=contract.id,
                        client_order_id=self.order_factory.generate_client_order_id(),
                        order_side=OrderSide.BUY,
                        quantity=Quantity.from_int(10),
                        price=Price.from_str("90.00"),
                        time_in_force=TimeInForce.GTC,
                        post_only=False,
                        reduce_only=False,
                        quote_quantity=False,
                        init_id=UUID4(),
                        ts_init=self.clock.timestamp_ns(),
                        order_list_id=list_id,
                    )
                    for contract in pair
                ],
            )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    rub = Currency.from_str("RUB")
    try:
        engine.add_venue(
            venue=share.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_str(f"{balance} RUB")],
            fee_model=MakerTakerFeeModel(
                maker_rate=Decimal(0),
                taker_rate=Decimal(0),
                overrides={fund.id: (Decimal("0.01"), Decimal(0))},
                exact_commission=True,
            ),
        )

        for item in pair:
            engine.add_instrument(item)
        engine.add_strategy(MixedBuys(StrategyConfig()))
        size = Quantity.from_int(10)
        bid = Price.from_str("100.00")
        ask = Price.from_str("100.01")
        engine.add_data(
            [
                QuoteTick(item.id, bid, ask, size, size, ts, ts)
                for ts in (200, 300, 400)
                for item in pair
            ],
        )
        engine.run()
        approved = balance == 1809
        expected = OrderStatus.ACCEPTED if approved else OrderStatus.DENIED
        assert [order.status for order in engine.cache.orders()] == [expected] * 2
        account = engine.cache.account_for_venue(share.id.venue)
        assert account.balance_locked(rub).as_decimal() == (1800 if approved else 0)
    finally:
        engine.dispose()


@pytest.mark.parametrize("sell_first", [False, True])
@pytest.mark.parametrize(
    ("owns_fund", "balance", "approved"),
    [(False, "2000", False), (True, "1911.09", False), (True, "1911.10", True)],
)
def test_mixed_cash_list_uses_owned_fund_and_free_rubles(
    sell_first: bool,
    owns_fund: bool,
    balance: str,
    approved: bool,
) -> None:
    """
    After a 1,000.10 RUB entry, reserve 900 RUB for shares and 11 RUB for the fund sale.
    """
    share, fund = _cash_equity("share"), _cash_equity("fund")
    pair = (fund, share) if sell_first else (share, fund)

    class Rotation(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(share.id)

        def on_quote(self, quote: QuoteTick) -> None:
            # Once both legs are open, the remaining 11 RUB still cover the sale fee.
            if quote.ts_init == 300 or (quote.ts_init == 600 and approved):
                entry = quote.ts_init == 300
                self.submit_order(
                    self.order_factory.limit(
                        instrument_id=fund.id if entry and owns_fund else share.id,
                        order_side=OrderSide.BUY,
                        quantity=Quantity.from_int(10),
                        price=Price.from_str("100.01" if entry else "1.00"),
                        time_in_force=TimeInForce.DAY,
                    ),
                )
                return

            if quote.ts_init != 500:
                return

            list_id = self.order_factory.generate_order_list_id()
            trader = self.trader_id
            assert trader is not None
            self.submit_order_list(
                [
                    LimitOrder(
                        trader_id=trader,
                        strategy_id=self.strategy_id,
                        instrument_id=contract.id,
                        client_order_id=self.order_factory.generate_client_order_id(),
                        order_side=OrderSide.BUY if contract.id == share.id else OrderSide.SELL,
                        quantity=Quantity.from_int(10),
                        price=Price.from_str("90.00" if contract.id == share.id else "110.00"),
                        time_in_force=TimeInForce.DAY,
                        post_only=False,
                        reduce_only=False,
                        quote_quantity=False,
                        init_id=UUID4(),
                        ts_init=self.clock.timestamp_ns(),
                        order_list_id=list_id,
                    )
                    for contract in pair
                ],
            )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    rub = Currency.from_str("RUB")
    try:
        engine.add_venue(
            venue=share.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_str(f"{balance} RUB")],
            fee_model=MakerTakerFeeModel(
                maker_rate=Decimal(0),
                taker_rate=Decimal(0),
                overrides={fund.id: (Decimal("0.01"), Decimal(0))},
                exact_commission=True,
            ),
        )

        for item in pair:
            engine.add_instrument(item)
        engine.add_strategy(Rotation(StrategyConfig()))
        size = Quantity.from_int(100)
        bid = Price.from_str("100.00")
        ask = Price.from_str("100.01")
        engine.add_data(
            [
                QuoteTick(item.id, bid, ask, size, size, ts, ts)
                for ts in (200, 300, 400, 500, 600)
                for item in pair
            ],
        )
        engine.run()
        expected = OrderStatus.ACCEPTED if approved else OrderStatus.DENIED
        orders = engine.cache.orders()
        singles = {o.ts_init: o.status for o in orders if o.order_list_id is None}
        assert singles[300] == OrderStatus.FILLED
        if approved:
            assert singles[600] == OrderStatus.DENIED
        assert [o.status for o in orders if o.order_list_id is not None] == [expected] * 2
        account = engine.cache.account_for_venue(share.id.venue)
        assert account.balance_locked(rub).as_decimal() == (900 if approved else 0)
    finally:
        engine.dispose()


class _ImmediateCashLimit(Strategy):
    instrument_id: InstrumentId
    tif: TimeInForce
    submitted: bool
    conditional: bool

    def on_start(self) -> None:
        self.submitted = False
        self.subscribe_book_deltas(self.instrument_id, BookType.L2_MBP, depth=10, managed=True)

    def on_book_deltas(self, deltas: OrderBookDeltas) -> None:
        assert deltas.is_snapshot

        if self.submitted:
            return

        self.submitted = True

        if self.conditional:
            self.submit_order(
                self.order_factory.stop_limit(
                    self.instrument_id,
                    OrderSide.BUY,
                    Quantity.from_int(30),
                    price=Price.from_str("100.00"),
                    trigger_price=Price.from_str("99.75"),
                    trigger_type=TriggerType.BID_ASK,
                    emulation_trigger=TriggerType.BID_ASK,
                    time_in_force=self.tif,
                ),
            )
            return

        self.submit_order(
            self.order_factory.limit(
                self.instrument_id,
                OrderSide.BUY,
                Quantity.from_int(30),
                Price.from_str("100.00"),
                time_in_force=self.tif,
            ),
        )


@pytest.mark.parametrize("conditional", [False, True])
@pytest.mark.parametrize("split", [False, True])
@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("family", ["share", "fund"])
@pytest.mark.parametrize("tif", [TimeInForce.IOC, TimeInForce.FOK])
def test_cash_immediate_limit_partial_depth(
    tmp_path: Path,
    chunk_size: int | None,
    family: str,
    tif: TimeInForce,
    split: bool,
    conditional: bool,
) -> None:
    """
    Check IOC and FOK fills across price levels before fresh liquidity arrives.
    """
    equity = _cash_equity(family)
    rub = Currency.from_str("RUB")
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([equity])
    book = OrderBook(equity.id, BookType.L2_MBP)
    deltas = []

    for ts, units in [(200, 20), (300, 30)]:
        asks = [BookOrder(OrderSide.SELL, Price.from_str("100.00"), Quantity.from_int(units), 0)]
        if split and ts == 200:
            asks.insert(
                0,
                BookOrder(OrderSide.SELL, Price.from_str("99.75"), Quantity.from_int(10), 0),
            )

        depth = OrderBookDepth(
            equity.id,
            [BookOrder(OrderSide.BUY, Price.from_str("99.00"), Quantity.from_int(30), 0)],
            asks,
            [0],
            [0] * len(asks),
            RecordFlag.F_SNAPSHOT.value | RecordFlag.F_LAST.value,
            0,
            ts,
            ts + 10,
        )

        book.apply_depth(depth)
        deltas.extend(book.to_deltas(depth.ts_event, depth.ts_init).deltas)
    catalog.write_order_book_deltas(deltas)

    streams = [NautilusDataType.OrderBookDelta]
    if conditional:
        streams.append(NautilusDataType.QuoteTick)
        size = Quantity.from_int(10 if split else 20)
        catalog.write_quotes(
            [
                QuoteTick(
                    equity.id,
                    Price.from_str("99.00"),
                    Price.from_str("99.75" if split and ts == 215 else "100.00"),
                    Quantity.from_int(30),
                    size if ts == 215 else Quantity.from_int(30),
                    ts,
                    ts,
                )
                for ts in (215, 315)
            ],
        )

    config = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                book_type=BookType.L2_MBP,
                base_currency=rub,
                starting_balances=["5000 RUB"],
                fee_model=MakerTakerFeeModel(
                    maker_rate=Decimal(0),
                    taker_rate=Decimal("0.0005"),
                    exact_commission=True,
                ),
            ),
        ],
        data=[
            BacktestDataConfig(
                data_type=stream,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=equity.id,
            )
            for stream in streams
        ],
        engine=BacktestEngineConfig(
            bypass_logging=True,
            run_analysis=False,
            data_engine=DataEngineConfig(buffer_deltas=True),
        ),
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    node = BacktestNode([config])
    try:
        node.build()
        strategy = _ImmediateCashLimit(StrategyConfig())
        strategy.instrument_id = equity.id
        strategy.tif = tif
        strategy.conditional = conditional
        node.add_strategy(config.id, strategy)
        assert len(node.run()) == 1
        (order,) = strategy.cache.orders()
        assert order.status == (OrderStatus.FILLED if split else OrderStatus.CANCELED)
        assert order.time_in_force == tif
        assert order.ts_closed == (215 if conditional else 210)
        if conditional:
            assert [e.ts_event for e in order.events() if isinstance(e, OrderReleased)] == [215]
        account = strategy.cache.account_for_venue(equity.id.venue)
        assert account.balance_locked(rub).as_decimal() == 0
        fills = [event for event in order.events() if isinstance(event, OrderFilled)]
        if split:
            first, second = fills
            assert first.last_px == Price.from_str("99.75")
            assert first.last_qty == Quantity.from_int(10)
            assert second.last_px == Price.from_str("100.00")
            assert second.last_qty == Quantity.from_int(20)
            assert first.commission.as_decimal() == Decimal("0.49875")
            assert second.commission.as_decimal() == Decimal(1)
            assert account.balance_total(rub).as_decimal() == Decimal("2001.00125")
            (position,) = strategy.cache.positions_open()
            assert position.quantity == order.filled_qty == Quantity.from_int(30)
        elif tif == TimeInForce.IOC:
            (fill,) = fills
            assert fill.last_qty == order.filled_qty == Quantity.from_int(20)
            assert fill.commission.as_decimal() == Decimal(1)
            assert account.balance_total(rub).as_decimal() == Decimal(2999)
            (position,) = strategy.cache.positions_open()
            assert position.quantity == order.filled_qty
        else:
            assert not fills
            assert order.filled_qty.as_decimal() == 0
            assert account.balance_total(rub).as_decimal() == Decimal(5000)
            assert not strategy.cache.positions_open()
    finally:
        node.dispose()


@pytest.mark.parametrize("family", ["share", "fund"])
@pytest.mark.parametrize("amend", [False, True])
def test_cash_order_list_preserves_membership_through_independent_fills(
    family: str,
    amend: bool,
) -> None:
    """
    Run one strategy against share and fund definitions with separate execution ticks.
    """
    equity = _cash_equity(family)
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5000), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        strategy = _CashLimits(StrategyConfig())
        strategy.equity = equity
        strategy.execution_client = ClientId("MOEX")
        strategy.submitted = False
        strategy.amend = amend
        strategy.balances = {}
        engine.add_strategy(strategy)
        size = Quantity.from_str("100")
        ticks = []

        for ts, ask in [(1000, "101.00"), (1500, "101.00"), (2000, "99.99"), (3000, "98.99")]:
            bid = Price.from_str(str(Decimal(ask) - Decimal("0.01")))
            ticks.append(QuoteTick(equity.id, bid, Price.from_str(ask), size, size, ts, ts))
        engine.add_data(ticks)
        engine.run()
        first, second = sorted(engine.cache.orders(), key=lambda order: order.ts_closed)
        assert first.order_list_id is not None
        assert first.order_list_id == second.order_list_id
        assert first.client_order_id != second.client_order_id
        assert [first.client_order_id, second.client_order_id] == strategy.members
        assert [first.price, second.price] == [Price.from_str("100.00"), Price.from_str("99.00")]
        for order in (first, second):
            assert sum(isinstance(e, OrderUpdated) for e in order.events()) == int(amend)
        assert first.status == second.status == OrderStatus.FILLED
        assert first.ts_closed == 2000
        assert second.ts_closed == 3000
        (position,) = engine.cache.positions_open()
        assert position.quantity.as_decimal() == 40
        account = engine.cache.account_for_venue(equity.id.venue)
        assert account.balance_total(rub).as_decimal() == Decimal("1020.00")
        assert account.balance_locked(rub).as_decimal() == 0
    finally:
        engine.dispose()


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("family", ["share", "fund"])
@pytest.mark.parametrize(
    ("balance", "rate", "approved"),
    [
        ("3979.99", "0", False),
        ("3980.00", "0", True),
        ("3981.98", "0.0005", False),
        ("3981.99", "0.0005", True),
    ],
)
def test_cash_amendment_reserves_both_price_increases(
    tmp_path: Path,
    chunk_size: int | None,
    family: str,
    balance: str,
    rate: str,
    approved: bool,
) -> None:
    """
    Reject both amendments when available cash is one kopek short of the aggregate.
    """
    equity = _cash_equity(family)
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([equity])
    size = Quantity.from_int(100)
    bid = Price.from_str("100.99")
    ask = Price.from_str("101.00")
    catalog.write_quotes(
        [QuoteTick(equity.id, bid, ask, size, size, ts, ts) for ts in (1000, 1500, 1600)],
    )
    rub = Currency.from_str("RUB")

    config = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                book_type=BookType.L1_MBP,
                base_currency=rub,
                starting_balances=[f"{balance} RUB"],
                fee_model=MakerTakerFeeModel(
                    maker_rate=Decimal(0),
                    taker_rate=Decimal(rate),
                    exact_commission=True,
                ),
            ),
        ],
        data=[
            BacktestDataConfig(
                data_type=NautilusDataType.QuoteTick,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=equity.id,
            ),
        ],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        start=150,
        end=1700,
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    node = BacktestNode([config])
    try:
        node.build()
        strategy = _CashLimits(StrategyConfig())
        strategy.equity = equity
        strategy.execution_client = ClientId("MOEX")
        strategy.submitted = False
        strategy.amend = True
        strategy.balances = {}
        node.add_strategy(config.id, strategy)
        assert len(node.run()) == 1
        assert strategy.balances[1500] == (Decimal(balance), Decimal(3900))
        assert strategy.balances[1600] == (Decimal(balance), Decimal(3980 if approved else 3900))
        orders = [strategy.cache.order(member) for member in strategy.members]
        assert [order.status for order in orders] == [OrderStatus.ACCEPTED] * 2
        expected = ("100.00", "99.00") if approved else ("98.00", "97.00")
        assert [order.price for order in orders] == [Price.from_str(p) for p in expected]
    finally:
        node.dispose()


@pytest.mark.parametrize("family", ["share", "fund"])
@pytest.mark.parametrize("as_list", [False, True])
@pytest.mark.parametrize(
    ("new_price", "reserved", "remaining"),
    [("98.00", 1980, 3020), ("99.50", 1995, 3005)],
)
def test_cash_batch_shrinks_limits_and_releases_reserves(
    family: str,
    as_list: bool,
    new_price: str,
    reserved: int,
    remaining: int,
) -> None:
    """
    Reduce both orders and change the second price.
    """
    equity = _cash_equity(family)
    rub = Currency.from_str("RUB")
    locked = {}

    class Resize(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(equity.id)

        def on_quote(self, quote: QuoteTick) -> None:
            account = self.cache.account_for_venue(equity.id.venue)
            locked[quote.ts_init] = account.balance_locked(rub).as_decimal()

            if quote.ts_init == 1000:
                orders = [
                    self.order_factory.limit(
                        equity.id,
                        OrderSide.BUY,
                        Quantity.from_int(20),
                        Price.from_str(price),
                        time_in_force=TimeInForce.DAY,
                    )
                    for price in ("100.00", "99.00")
                ]

                if as_list:
                    self.submit_order_list(orders)
                else:
                    for order in orders:
                        self.submit_order(order)
            elif quote.ts_init == 1500:
                first, second = sorted(
                    self.cache.orders_open(),
                    key=lambda o: o.price,
                    reverse=True,
                )
                self.modify_orders(
                    [
                        (first.client_order_id, Quantity.from_int(10), None, None),
                        (
                            second.client_order_id,
                            Quantity.from_int(10),
                            Price.from_str(new_price),
                            None,
                        ),
                    ],
                )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5000), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_strategy(Resize(StrategyConfig()))
        size = Quantity.from_int(100)
        ticks = []

        for ts, ask in [
            (1000, "101.00"),
            (1500, "101.00"),
            (1600, "101.00"),
            (2000, "99.99"),
            (3000, "97.99"),
        ]:
            bid = Price.from_str(str(Decimal(ask) - Decimal("0.01")))
            ticks.append(QuoteTick(equity.id, bid, Price.from_str(ask), size, size, ts, ts))
        engine.add_data(ticks)
        engine.run()
        assert locked[1500] == Decimal(3980)
        assert locked[1600] == Decimal(reserved)
        first, second = sorted(engine.cache.orders(), key=lambda order: order.ts_closed)
        assert [first.price, second.price] == [Price.from_str("100.00"), Price.from_str(new_price)]
        assert first.order_list_id == second.order_list_id
        assert (first.order_list_id is not None) == as_list
        for order in (first, second):
            assert order.status == OrderStatus.FILLED
            assert order.filled_qty == Quantity.from_int(10)
            assert sum(isinstance(e, OrderUpdated) for e in order.events()) == 1
        (position,) = engine.cache.positions_open()
        assert position.quantity.as_decimal() == 20
        account = engine.cache.account_for_venue(equity.id.venue)
        assert account.balance_total(rub).as_decimal() == Decimal(remaining)
        assert account.balance_locked(rub).as_decimal() == 0
    finally:
        engine.dispose()


class _WorkingLimit(Strategy):
    instrument_id: InstrumentId
    order_id: ClientOrderId

    def on_start(self) -> None:
        self.subscribe_quotes(self.instrument_id)

    def on_quote(self, quote: QuoteTick) -> None:
        if quote.ts_event != 1000:
            return

        order = self.order_factory.limit(
            instrument_id=self.instrument_id,
            order_side=OrderSide.BUY,
            quantity=Quantity.from_int(20),
            price=Price.from_str("99.00"),
            time_in_force=TimeInForce.DAY,
        )
        self.order_id = order.client_order_id
        self.submit_order(order, client_id=ClientId("MOEX"))


@contextmanager
def _working_limits(
    oms_type: OmsType,
) -> Iterator[tuple[BacktestEngine, _WorkingLimit, _WorkingLimit]]:
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=oms_type,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5000), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        strategies = []

        for tag in ("001", "002"):
            strategy = _WorkingLimit(
                StrategyConfig(strategy_id=StrategyId(f"Limit-{tag}"), order_id_tag=tag),
            )

            strategy.instrument_id = equity.id
            engine.add_strategy(strategy)
            strategies.append(strategy)
        size = Quantity.from_int(100)
        engine.add_data(
            [
                QuoteTick(
                    equity.id,
                    Price.from_str("99.99"),
                    Price.from_str("100.00"),
                    size,
                    size,
                    1000,
                    1000,
                ),
            ],
        )
        engine.run(streaming=True)
        owner, other = strategies
        yield engine, owner, other
    finally:
        engine.dispose()


@pytest.mark.parametrize("oms_type", [OmsType.NETTING, OmsType.HEDGING])
@pytest.mark.parametrize("mode", ["single", "foreign_list", "mixed_list"])
def test_cash_submit_requires_owner(oms_type: OmsType, mode: str) -> None:
    """
    Reject an unsubmitted order from another strategy, even as the last list member.
    """
    with _working_limits(oms_type) as (engine, owner, other):

        def limit(strategy: _WorkingLimit) -> LimitOrder:
            return strategy.order_factory.limit(
                instrument_id=strategy.instrument_id,
                order_side=OrderSide.BUY,
                quantity=Quantity.from_int(10),
                price=Price.from_str("98.00"),
                time_in_force=TimeInForce.DAY,
            )

        foreign = limit(owner)
        client = ClientId("MOEX")
        before = {o.client_order_id: o.events() for o in engine.cache.orders()}
        assert len(before) == 2

        if mode == "single":
            with pytest.raises(RuntimeError, match="does not belong"):
                other.submit_order(foreign, client_id=client)
        else:
            first = limit(other if mode == "mixed_list" else owner)
            with pytest.raises(RuntimeError, match="does not belong"):
                other.submit_order_list([first, foreign], client_id=client)

        assert {o.client_order_id: o.events() for o in engine.cache.orders()} == before
        owner.submit_order(foreign, client_id=client)
        engine.clear_data()
        size = Quantity.from_int(100)
        engine.add_data(
            [
                QuoteTick(
                    owner.instrument_id,
                    Price.from_str("99.99"),
                    Price.from_str("100.00"),
                    size,
                    size,
                    2000,
                    2000,
                ),
            ],
        )
        engine.run(streaming=True)
        accepted = engine.cache.order(foreign.client_order_id)
        assert accepted.strategy_id == foreign.strategy_id
        assert accepted.status == OrderStatus.ACCEPTED


@pytest.mark.parametrize("oms_type", [OmsType.NETTING, OmsType.HEDGING])
@pytest.mark.parametrize("modify", [False, True])
@pytest.mark.parametrize("batch", [False, True])
def test_cash_order_commands_require_owner(oms_type: OmsType, modify: bool, batch: bool) -> None:
    """
    Reject the whole request before any local pending event or broker dispatch.
    """
    with _working_limits(oms_type) as (engine, owner, other):
        before = {o.client_order_id: o.events() for o in engine.cache.orders()}
        assert len(before) == 2
        price = Price.from_str("99.50")
        ids = [other.order_id, owner.order_id]

        def send_command() -> None:
            if modify and batch:
                other.modify_orders([(oid, None, price, None) for oid in ids])
            elif modify:
                other.modify_order(owner.order_id, price=price)
            elif batch:
                other.cancel_orders(ids)
            else:
                other.cancel_order(owner.order_id)

        with pytest.raises(RuntimeError, match="does not belong"):
            send_command()

        for order in engine.cache.orders():
            assert order.status == OrderStatus.ACCEPTED
            assert order.events() == before[order.client_order_id]


@pytest.mark.parametrize("modify", [False, True])
def test_cash_duplicate_batch_target(modify: bool) -> None:
    """
    Refuse a repeated target before marking either command pending.
    """
    with _working_limits(OmsType.NETTING) as (engine, owner, _):
        key = owner.order_id
        before = engine.cache.order(key).events()
        if modify:
            updates = [(key, None, Price.from_str(p), None) for p in ("99.50", "99.60")]
            with pytest.raises(RuntimeError, match="duplicate"):
                owner.modify_orders(updates)
        else:
            with pytest.raises(RuntimeError, match="duplicate"):
                owner.cancel_orders([key, key])
        assert engine.cache.order(key).events() == before


class _ReducingExit(Strategy):
    instrument_id: InstrumentId
    owner: bool
    exit_list: bool

    def on_start(self) -> None:
        self.subscribe_quotes(self.instrument_id)

    def on_quote(self, quote: QuoteTick) -> None:
        opening = quote.ts_event == 1000
        # The second strategy tries to close the first strategy's position before its owner exits.
        if self.owner != (quote.ts_event in (1000, 3000)):
            return

        position_id = None if opening else self.cache.positions_open()[0].id
        if self.exit_list and not opening:
            exits = [
                self.order_factory.market(
                    instrument_id=self.instrument_id,
                    order_side=OrderSide.SELL,
                    quantity=Quantity.from_int(10),
                    reduce_only=True,
                )
                for _ in range(2)
            ]
            self.submit_order_list(exits, position_id=position_id, client_id=ClientId("MOEX"))
            return

        order = self.order_factory.market(
            instrument_id=self.instrument_id,
            order_side=OrderSide.BUY if opening else OrderSide.SELL,
            quantity=Quantity.from_int(20),
            reduce_only=not opening,
        )
        self.submit_order(order, position_id=position_id, client_id=ClientId("MOEX"))


@pytest.mark.parametrize("oms_type", [OmsType.NETTING, OmsType.HEDGING])
@pytest.mark.parametrize(
    ("state", "exit_list"),
    [(TradingState.REDUCING, False), (TradingState.ACTIVE, False), (TradingState.ACTIVE, True)],
)
def test_reducing_exit_requires_position_owner(
    oms_type: OmsType,
    state: TradingState,
    exit_list: bool,
) -> None:
    """
    Reject a foreign exit and let the owner close the same position.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=oms_type,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5000), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)

        for tag in ("001", "002"):
            strategy = _ReducingExit(
                StrategyConfig(strategy_id=StrategyId(f"Exit-{tag}"), order_id_tag=tag),
            )

            strategy.exit_list = exit_list
            strategy.owner = tag == "001"
            strategy.instrument_id = equity.id
            engine.add_strategy(strategy)
        size = Quantity.from_int(100)

        for ts in (1000, 2000, 3000):
            engine.add_data(
                [
                    QuoteTick(
                        equity.id,
                        Price.from_str("99.99"),
                        Price.from_str("100.00"),
                        size,
                        size,
                        ts,
                        ts,
                    ),
                ],
            )
            engine.run(streaming=ts != 3000)
            engine.clear_data()
            if ts == 1000:
                engine.set_trading_state(state)

            if ts == 2000:
                (position,) = engine.cache.positions_open()
                assert position.strategy_id == StrategyId("Exit-001")
                assert engine.cache.strategy_id_for_position(position.id) == position.strategy_id
                assert not engine.cache.positions_open(strategy_id=StrategyId("Exit-002"))
                assert position.quantity == Quantity.from_int(20)
                denied = [o for o in engine.cache.orders() if o.status == OrderStatus.DENIED]
                assert len(denied) == (2 if exit_list else 1)
                assert all(o.strategy_id == StrategyId("Exit-002") for o in denied)
        assert engine.trading_state == state
        assert not engine.cache.positions_open()
        fills = [o for o in engine.cache.orders() if o.status == OrderStatus.FILLED]
        assert len(fills) == (3 if exit_list else 2)
        assert all(o.strategy_id == StrategyId("Exit-001") for o in fills)
    finally:
        engine.dispose()


class _CashBracket(Strategy):
    equity: Equity
    execution_client: ClientId
    submitted: bool
    entry_price: Price | None
    entry_id: ClientOrderId
    amend: bool
    shrink: bool

    def on_start(self) -> None:
        self.subscribe_quotes(self.equity.id)

    def on_quote(self, quote: QuoteTick) -> None:
        if self.submitted:
            return

        self.submitted = True
        orders = self.order_factory.bracket(
            instrument_id=quote.instrument_id,
            order_side=OrderSide.BUY,
            entry_order_type=OrderType.MARKET if self.entry_price is None else OrderType.LIMIT,
            entry_price=self.entry_price,
            emulate_entry=False,
            quantity=Quantity.from_str("20"),
            time_in_force=TimeInForce.DAY,
            contingency_type=ContingencyType.OCO,
            emulation_trigger=TriggerType.BID_ASK,
            tp_order_type=OrderType.MARKET_IF_TOUCHED,
            tp_trigger_price=Price.from_str("102.00"),
            tp_time_in_force=TimeInForce.DAY,
            tp_post_only=False,
            sl_trigger_price=Price.from_str("98.00"),
            sl_time_in_force=TimeInForce.DAY,
        )
        self.entry_id = orders[0].client_order_id
        self.submit_order_list(orders, client_id=self.execution_client)

    def on_order_accepted(self, event: OrderAccepted) -> None:
        if self.amend and event.client_order_id == self.entry_id:
            self.modify_order(self.entry_id, price=Price.from_str("99.90"))

    def on_order_updated(self, event: OrderUpdated) -> None:
        if (
            self.amend
            and event.client_order_id == self.entry_id
            and event.price == Price.from_str("99.90")
        ):
            self.modify_order(
                self.entry_id,
                quantity=Quantity.from_int(10) if self.shrink else None,
                price=Price.from_str("99.85"),
            )


@pytest.mark.parametrize("bid", ["98.00", "102.00"])
@pytest.mark.parametrize("require_closed", [False, True])
@pytest.mark.parametrize(
    ("limit", "amend", "shrink"),
    [(False, False, False), (True, False, False), (True, True, False), (True, True, True)],
)
def test_provider_equity_cash_bracket_closes_only_its_entry(
    bid: str,
    require_closed: bool,
    limit: bool,
    amend: bool,
    shrink: bool,
) -> None:
    """
    Run the native entry and its two protective orders across a full price reversal.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    rub = Currency.from_str("RUB")

    policy = OrderEmulatorConfig(
        serialize_oco_releases=True,
        require_closed_oto_parent=require_closed,
    )

    config = BacktestEngineConfig(bypass_logging=True, emulator=policy)
    live_config = LiveNodeConfig(emulator=policy)
    assert config.emulator is not None
    assert config.emulator.require_closed_oto_parent is require_closed
    assert live_config.emulator is not None
    assert live_config.emulator.require_closed_oto_parent is require_closed
    assert not OrderEmulatorConfig().require_closed_oto_parent
    engine = BacktestEngine(config)

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5000), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        strategy = _CashBracket(StrategyConfig())
        strategy.amend = amend
        strategy.shrink = shrink
        strategy.entry_price = Price.from_str("99.95" if amend else "100.01") if limit else None
        strategy.equity = equity
        strategy.execution_client = ClientId("MOEX")
        strategy.submitted = False
        engine.add_strategy(strategy)
        size = Quantity.from_str("100")
        ticks = []
        reverse = "102.00" if bid == "98.00" else "98.00"
        levels = [(1000, "99.99"), (2000, bid), (3000, reverse)]
        if amend:
            levels[1:1] = [(1250, "99.89"), (1500, "99.84")]

        for ts, level in levels:
            ask = Price.from_str(str(Decimal(level) + Decimal("0.01")))
            ticks.append(QuoteTick(equity.id, Price.from_str(level), ask, size, size, ts, ts))
        engine.add_data(ticks)
        engine.run()
        orders = engine.cache.orders()
        assert len(orders) == 3
        (parent,) = (o for o in orders if o.contingency_type == ContingencyType.OTO)
        exits = [o for o in orders if o.parent_order_id == parent.client_order_id]
        (closed,) = (o for o in exits if o.status == OrderStatus.FILLED)
        (canceled,) = (o for o in exits if o.status == OrderStatus.CANCELED)
        assert parent.order_type == (OrderType.LIMIT if limit else OrderType.MARKET)
        assert not any(isinstance(event, OrderReleased) for event in parent.events())
        if amend:
            assert parent.price == Price.from_str("99.85")
            assert parent.ts_closed == 1500
            assert [
                event.price for event in parent.events() if isinstance(event, OrderUpdated)
            ] == [
                Price.from_str("99.90"),
                Price.from_str("99.85"),
            ]
        elif limit:
            assert parent.price == strategy.entry_price
        assert parent.status == OrderStatus.FILLED
        assert parent.filled_qty.as_decimal() == (10 if shrink else 20)
        assert parent.quantity == parent.filled_qty
        assert closed.filled_qty == parent.filled_qty
        assert closed.is_reduce_only
        assert closed.position_id == parent.position_id
        assert closed.ts_closed == 2000
        assert canceled.ts_closed == 2000
        assert not engine.cache.positions_open()
        assert not any(isinstance(event, OrderReleased) for event in canceled.events())
    finally:
        engine.dispose()


class _PairedEntry(Strategy):
    execution_client: ClientId
    equity: Equity
    submitted: bool

    def on_start(self) -> None:
        self.subscribe_quotes(self.equity.id)

    def on_quote(self, quote: QuoteTick) -> None:
        if self.submitted:
            return

        self.submitted = True
        first = self.order_factory.generate_client_order_id()
        second = self.order_factory.generate_client_order_id()
        pair = self.order_factory.generate_order_list_id()
        trader = self.trader_id
        assert trader is not None

        def leg(key: ClientOrderId, peer: ClientOrderId, trigger: str) -> StopLimitOrder:
            return StopLimitOrder(
                trader_id=trader,
                strategy_id=self.strategy_id,
                instrument_id=quote.instrument_id,
                client_order_id=key,
                order_side=OrderSide.BUY,
                quantity=Quantity.from_str("20"),
                price=Price.from_str("101.25"),
                trigger_price=Price.from_str(trigger),
                trigger_type=TriggerType.BID_ASK,
                time_in_force=TimeInForce.DAY,
                post_only=False,
                reduce_only=False,
                quote_quantity=False,
                init_id=UUID4(),
                ts_init=self.clock.timestamp_ns(),
                emulation_trigger=TriggerType.BID_ASK,
                contingency_type=ContingencyType.OCO,
                order_list_id=pair,
                linked_order_ids=[peer],
            )

        self.submit_order_list(
            [leg(first, second, "100.00"), leg(second, first, "101.00")],
            client_id=self.execution_client,
        )


@pytest.mark.parametrize("first_ask", ["100.00", "101.00"])
@pytest.mark.parametrize("paused", [False, True])
def test_provider_equity_emulated_oco_cancels_other_leg(first_ask: str, paused: bool) -> None:
    """
    Cross the two triggers on successive ticks or in one price gap.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    rub = Currency.from_str("RUB")
    policy = OrderEmulatorConfig(serialize_oco_releases=True)
    config = BacktestEngineConfig(bypass_logging=True, emulator=policy)
    live_config = LiveNodeConfig(emulator=policy)
    assert config.emulator is not None
    assert config.emulator.serialize_oco_releases
    assert live_config.emulator is not None
    assert live_config.emulator.serialize_oco_releases
    assert not OrderEmulatorConfig().serialize_oco_releases
    engine = BacktestEngine(config)
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5000), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        strategy = _PairedEntry(StrategyConfig())
        strategy.execution_client = ClientId("MOEX")
        strategy.equity = equity
        strategy.submitted = False
        engine.add_strategy(strategy)
        size = Quantity.from_str("100")
        ticks = [
            QuoteTick(equity.id, Price.from_str("99.90"), Price.from_str(ask), size, size, ts, ts)
            for ts, ask in [(1000, "99.99"), (2000, first_ask), (3000, "101.00")]
        ]

        if paused:
            engine.add_data(
                [
                    InstrumentStatus(
                        equity.id,
                        MarketStatusAction.PAUSE,
                        1500,
                        1500,
                        is_trading=False,
                    ),
                    InstrumentStatus(
                        equity.id,
                        MarketStatusAction.TRADING,
                        2500,
                        2500,
                        is_trading=True,
                    ),
                ],
            )

        engine.add_data(ticks)
        engine.run()
        orders = engine.cache.orders()
        assert len(orders) == 2
        (filled,) = (order for order in orders if order.status == OrderStatus.FILLED)
        (canceled,) = (order for order in orders if order.status == OrderStatus.CANCELED)
        assert filled.linked_order_ids == [canceled.client_order_id]
        assert canceled.linked_order_ids == [filled.client_order_id]
        assert filled.filled_qty.as_decimal() == 20
        expected = 3000 if paused else 2000
        assert canceled.ts_closed == expected
        assert filled.ts_closed == expected
        assert [e.ts_event for e in filled.events() if isinstance(e, OrderReleased)] == [expected]
        assert not any(isinstance(event, OrderReleased) for event in canceled.events())
    finally:
        engine.dispose()


class _ConditionalEntry(Strategy):
    def configure(self, equity: Equity, at_start: bool, tif: TimeInForce = TimeInForce.DAY) -> None:
        """
        Set the instrument and submission phase before registration.
        """
        self.equity = equity
        self.at_start = at_start
        self.tif = tif
        self.submitted = False
        self.lifecycle: list[tuple[str, int]] = []

    def on_start(self) -> None:
        self.subscribe_quotes(self.equity.id)

        if self.at_start:
            self._enter()

    def on_quote(self, quote: QuoteTick) -> None:
        if quote.instrument_id == self.equity.id and not self.submitted:
            self._enter()

    def _enter(self) -> None:
        self.submitted = True
        order = self.order_factory.stop_limit(
            self.equity.id,
            OrderSide.BUY,
            Quantity.from_str("20"),
            price=Price.from_str("100.25"),
            trigger_price=Price.from_str("100.00"),
            trigger_type=TriggerType.BID_ASK,
            emulation_trigger=TriggerType.BID_ASK,
            time_in_force=self.tif,
        )
        self.submit_order(order)

    def on_order_emulated(self, event: OrderEmulated) -> None:
        self.lifecycle.append(("held", event.ts_event))

    def on_order_released(self, event: OrderReleased) -> None:
        self.lifecycle.append(("released", event.ts_event))

    def on_order_filled(self, event: OrderFilled) -> None:
        self.lifecycle.append(("filled", event.ts_event))
        assert event.last_qty.as_decimal() == 20
        assert event.last_px.as_decimal() <= Decimal("100.25")


@pytest.mark.parametrize(
    ("on_arrival", "latency", "filled_at", "fill_price"),
    [
        (False, 1250, 3000, "100.20"),
        (True, 250, 2250, "100.00"),
        (True, 1000, 3000, "100.20"),
        (True, 1250, 3250, "100.20"),
        (True, 0, 2000, "100.00"),
    ],
)
def test_provider_equity_emulated_stop_arrival(
    on_arrival: bool,
    latency: int,
    filled_at: int,
    fill_price: str,
) -> None:
    """
    Start insert latency at release and use the book available at arrival.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    rub = Currency.from_str("RUB")
    config = BacktestEngineConfig(bypass_logging=True, settle_on_command_arrival=on_arrival)
    assert config.settle_on_command_arrival is on_arrival
    engine = BacktestEngine(config)
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5000), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            latency_model=StaticLatencyModel(insert_latency_nanos=latency),
        )
        engine.add_instrument(equity)
        strategy = _ConditionalEntry(StrategyConfig())
        strategy.configure(equity, False)
        engine.add_strategy(strategy)
        size = Quantity.from_str("100")
        ticks = [
            QuoteTick(equity.id, Price.from_str("99.90"), Price.from_str(ask), size, size, ts, ts)
            for ts, ask in [(1000, "99.99"), (2000, "100.00"), (3000, "100.20")]
        ]
        engine.add_data(ticks)
        engine.run(end=3250)
        assert strategy.lifecycle == [("held", 1000), ("released", 2000), ("filled", filled_at)]
        (order,) = engine.cache.orders()
        (fill,) = (event for event in order.events() if isinstance(event, OrderFilled))
        assert fill.last_px == Price.from_str(fill_price)
    finally:
        engine.dispose()


def test_provider_equity_emulated_stop_cannot_cross_session_in_transit() -> None:
    """
    Reject a delayed release even when the new session already has a fresh quote.
    """
    equity = _cash_equity("share")

    config = BacktestEngineConfig(
        bypass_logging=True,
        settle_on_command_arrival=True,
        cache=CacheConfig(data_capacity=1),
    )

    engine = BacktestEngine(config)
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("5000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            latency_model=StaticLatencyModel(insert_latency_nanos=1000),
        )
        engine.add_instrument(equity)
        strategy = _ConditionalEntry(StrategyConfig())
        strategy.configure(equity, False)
        engine.add_strategy(strategy)
        size = Quantity.from_int(100)
        engine.add_data(
            [
                InstrumentStatus(equity.id, MarketStatusAction.PAUSE, 2100, 2100, is_trading=False),
                InstrumentStatus(
                    equity.id,
                    MarketStatusAction.TRADING,
                    2200,
                    2200,
                    is_trading=True,
                ),
                InstrumentStatus(equity.id, MarketStatusAction.NEW_PRICE_INDICATION, 2300, 2300),
            ],
        )
        engine.add_data(
            [
                QuoteTick(
                    equity.id,
                    Price.from_str("99.90"),
                    Price.from_str(ask),
                    size,
                    size,
                    ts,
                    ts,
                )
                for ts, ask in [(1000, "99.99"), (2000, "100.00"), (2400, "100.10")]
            ],
        )
        engine.run(end=3100)
        assert strategy.lifecycle == [("held", 1000), ("released", 2000)]
        (order,) = engine.cache.orders()
        assert order.status == OrderStatus.REJECTED
        assert order.ts_last == 3000
        assert engine.portfolio.is_completely_net_flat()
    finally:
        engine.dispose()


@pytest.mark.parametrize("change", ["lot", "tick", "unchanged"])
def test_provider_equity_emulated_stop_across_order_grid_change(change: str) -> None:
    """
    Replay a reference update between the stop submission and a delayed quote.
    """
    _, (original,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    row = SHARE.copy()
    if change == "lot":
        row["lot"] = 20
    elif change == "tick":
        row["minPriceIncrement"] = {"nano": 50_000_000}
    _, (revision,) = TBankInstrumentProvider.from_shares(json.dumps([row]), 2000)
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=original.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("5000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(original)
        strategy = _ConditionalEntry(StrategyConfig())
        strategy.configure(original, False)
        engine.add_strategy(strategy)
        size = Quantity.from_int(100)
        engine.add_data([revision])
        engine.add_data(
            [
                QuoteTick(
                    original.id,
                    Price.from_str("99.90"),
                    Price.from_str(ask),
                    size,
                    size,
                    event,
                    received,
                )
                for event, received, ask in [
                    (1000, 1000, "99.95"),
                    (1500, 2500, "100.00"),
                    (3000, 3000, "100.00"),
                ]
            ],
        )
        engine.run()
        boundary = None if change == "unchanged" else (2000, 2000)
        assert engine.cache.order_grid_change(original.id) == boundary
        assert strategy.cache.order_grid_change(original.id) == boundary
        release = 2500 if change == "unchanged" else 3000
        assert strategy.lifecycle == [("held", 1000), ("released", release), ("filled", release)]
    finally:
        engine.dispose()


@pytest.mark.parametrize("at_start", [False, True])
@pytest.mark.parametrize("max_age", [None, 1000])
@pytest.mark.parametrize("evict", [False, True])
def test_provider_equity_emulated_stop_respects_session(
    evict: bool,
    at_start: bool,
    max_age: int | None,
) -> None:
    """
    Keep a stop emulated during the pause and ignore late quotes after reopening.
    """
    equity = _cash_equity("share")
    policy = OrderEmulatorConfig(max_trigger_age_ns=max_age)

    engine = BacktestEngine(
        BacktestEngineConfig(
            bypass_logging=True,
            emulator=policy,
            cache=CacheConfig(data_capacity=1) if evict else None,
        ),
    )

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("5000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        strategy = _ConditionalEntry(StrategyConfig())
        strategy.configure(equity, at_start)
        engine.add_strategy(strategy)
        size = Quantity.from_int(100)
        engine.add_data(
            [
                InstrumentStatus(equity.id, MarketStatusAction.PAUSE, 1500, 1500, is_trading=False),
                InstrumentStatus(
                    equity.id,
                    MarketStatusAction.TRADING,
                    3000,
                    3000,
                    is_trading=True,
                ),
            ],
        )

        if evict:
            engine.add_data(
                [
                    InstrumentStatus(equity.id, MarketStatusAction.NEW_PRICE_INDICATION, ts, ts)
                    for ts in (1600, 3100)
                ],
            )
        engine.add_data(
            [
                QuoteTick(
                    equity.id,
                    Price.from_str("99.90"),
                    Price.from_str(ask),
                    size,
                    size,
                    ts,
                    at,
                )
                for ts, at, ask in [
                    (1000, 1000, "99.99"),
                    (2000, 2000, "100.00"),
                    (2500, 3500, "100.00"),
                    (4000, 4000, "100.00"),
                ]
            ],
        )
        engine.run()
        expected = [] if at_start else [("held", 1000)]
        assert strategy.lifecycle == [*expected, ("released", 4000), ("filled", 4000)]
    finally:
        engine.dispose()


def _order_entry_updates(instrument_id: InstrumentId, evict: bool) -> list[InstrumentStatus]:
    updates = []
    for ts, limit, market in [(500, True, False), (1500, False, True), (2500, True, True)]:
        updates.append(
            InstrumentStatus(
                instrument_id,
                MarketStatusAction.TRADING,
                ts,
                ts,
                is_trading=True,
                trading_event=InstrumentStatus.order_entry_event(limit=limit, market=market),
            ),
        )

        if evict:
            updates.append(
                InstrumentStatus(
                    instrument_id,
                    MarketStatusAction.NEW_PRICE_INDICATION,
                    ts + 100,
                    ts + 100,
                ),
            )
    return updates


@pytest.mark.parametrize(
    ("mode", "expected_fills", "expected_denials"),
    [
        ("market", [2000, 3000], [1000]),
        ("limit", [1000, 3000], [2000]),
        ("emulated", [3000], []),
        ("resting", [2000], []),
        ("stop", [3000], []),
    ],
)
@pytest.mark.parametrize("evict", [False, True])
def test_equity_order_entry_permissions_change_during_trading(
    evict: bool,
    mode: str,
    expected_fills: list[int],
    expected_denials: list[int],
) -> None:
    """
    Preserve limit entry at the closing price and hold a local stop until allowed.
    """
    equity = _cash_equity("share")
    size = Quantity.from_int(10)
    filled = []
    denied = []

    class EntryProbe(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(equity.id)

        def on_quote(self, quote: QuoteTick) -> None:
            assert (
                self.cache.order_entry_permissions(equity.id)
                == {
                    1000: (True, False),
                    2000: (False, True),
                    2400: (True, True),
                    3000: (True, True),
                }[quote.ts_event]
            )

            if mode in ("resting", "stop") and quote.ts_event != 1000:
                return

            if mode == "stop":
                order = self.order_factory.stop_limit(
                    equity.id,
                    OrderSide.BUY,
                    size,
                    price=Price.from_str("100.25"),
                    trigger_price=Price.from_str("100.00"),
                    trigger_type=TriggerType.BID_ASK,
                    time_in_force=TimeInForce.DAY,
                )
            elif mode == "market":
                order = self.order_factory.market(equity.id, OrderSide.BUY, size)
            else:
                order = self.order_factory.limit(
                    equity.id,
                    OrderSide.BUY,
                    size,
                    Price.from_str("100.00") if mode == "resting" else quote.ask_price,
                    time_in_force=TimeInForce.DAY,
                    post_only=False,
                )
            self.submit_order(order)

        def on_order_denied(self, event: OrderDenied) -> None:
            denied.append(event.ts_event)

        def on_order_filled(self, event: OrderFilled) -> None:
            filled.append(event.ts_event)

    engine = BacktestEngine(
        BacktestEngineConfig(
            bypass_logging=True,
            run_analysis=False,
            cache=CacheConfig(data_capacity=1) if evict else None,
        ),
    )

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("20000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)

        if mode == "emulated":
            strategy = _ConditionalEntry(StrategyConfig())
            strategy.configure(equity, False)
            engine.add_strategy(strategy)
        else:
            engine.add_strategy(EntryProbe(StrategyConfig()))
        engine.add_data(_order_entry_updates(equity.id, evict))
        # A price from the restricted interval arrives after entry resumes.
        late = [(2400, 2700)] if mode in ("stop", "emulated") else []
        times = [(1000, 1000), (2000, 2000), *late, (3000, 3000)]
        first_ask = {"resting": "100.01", "stop": "99.99", "emulated": "99.99"}.get(mode, "100.00")
        engine.add_data(
            [
                QuoteTick(
                    equity.id,
                    Price.from_str("99.90"),
                    Price.from_str(first_ask if ts == 1000 else "100.00"),
                    Quantity.from_int(100),
                    Quantity.from_int(100),
                    ts,
                    received,
                )
                for ts, received in times
            ],
        )
        engine.run()

        if mode == "emulated":
            assert strategy.lifecycle == [("held", 1000), ("released", 3000), ("filled", 3000)]
            filled = [ts for event, ts in strategy.lifecycle if event == "filled"]
        assert filled == expected_fills
        assert denied == expected_denials
    finally:
        engine.dispose()


@pytest.mark.parametrize("mode", ["direct", "resting", "emulated", "cancel"])
def test_equity_status_unavailable_until_confirmed_trading(mode: str) -> None:
    """
    Reject new exposure and retain pending orders through a broker status gap.
    """
    equity = _cash_equity("share")
    size = Quantity.from_int(100)
    bid = Price.from_str("99.90")
    ask = Price.from_str("100.00")
    gaps = []
    canceled = []
    denied = []
    filled = []

    class StatusProbe(Strategy):
        first: ClientOrderId

        def on_start(self) -> None:
            self.subscribe_quotes(equity.id)

        def on_quote(self, quote: QuoteTick) -> None:
            gaps.append((quote.ts_init, self.cache.has_trading_status_gap(equity.id)))
            if mode == "cancel" and quote.ts_init == 2000:
                self.cancel_order(self.first)
                return

            if (mode in ("resting", "cancel") and quote.ts_init == 1000) or (
                mode == "direct" and quote.ts_init in (2000, 4000)
            ):
                order = self.order_factory.limit(
                    equity.id,
                    OrderSide.BUY,
                    Quantity.from_int(10),
                    ask,
                    time_in_force=TimeInForce.DAY,
                    post_only=False,
                )
                self.first = order.client_order_id
                self.submit_order(order)

        def on_order_canceled(self, event: OrderCanceled) -> None:
            canceled.append(event.ts_event)

        def on_order_denied(self, event: OrderDenied) -> None:
            denied.append((event.ts_event, event.reason))

        def on_order_filled(self, event: OrderFilled) -> None:
            filled.append(event.ts_event)

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("5000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)

        if mode == "emulated":
            strategy = _ConditionalEntry(StrategyConfig())
            strategy.configure(equity, False)
            engine.add_strategy(strategy)
        else:
            engine.add_strategy(StatusProbe(StrategyConfig()))
        trading = MarketStatusAction.TRADING
        engine.add_data(
            [
                InstrumentStatus(equity.id, trading, 500, 500, is_trading=True),
                InstrumentStatus(
                    equity.id,
                    MarketStatusAction.NONE,
                    1500,
                    1500,
                    reason="STATUS_UNAVAILABLE",
                ),
                InstrumentStatus(equity.id, trading, 1400, 1600, is_trading=True),
                InstrumentStatus(equity.id, trading, 1700, 1700),
                InstrumentStatus(equity.id, trading, 3000, 3000, is_trading=True),
                InstrumentStatus(equity.id, trading, 3200, 3200),
            ],
        )
        initial = Price.from_str("99.99" if mode == "emulated" else "101.00")
        engine.add_data(
            [
                QuoteTick(equity.id, bid, initial, size, size, 1000, 1000),
                QuoteTick(equity.id, bid, ask, size, size, 2000, 2000),
                QuoteTick(equity.id, bid, ask, size, size, 2500, 3500),
                QuoteTick(equity.id, bid, ask, size, size, 4000, 4000),
            ],
        )
        engine.run()

        if mode == "emulated":
            assert strategy.lifecycle == [("held", 1000), ("released", 4000), ("filled", 4000)]
        else:
            expected = (
                [(2000, f"Trading status unavailable for {equity.id}")] if mode == "direct" else []
            )
            assert denied == expected
            assert engine.cache.trading_status_recovery(equity.id) == (3000, 3000)
            assert gaps == [(1000, False), (2000, True), (3500, False), (4000, False)]
            assert canceled == ([2000] if mode == "cancel" else [])
            assert filled == ([] if mode == "cancel" else [4000])
    finally:
        engine.dispose()


@pytest.mark.parametrize("at_start", [False, True])
@pytest.mark.parametrize("tif", [TimeInForce.DAY, TimeInForce.IOC, TimeInForce.FOK])
def test_provider_equity_emulated_stop_limit(at_start: bool, tif: TimeInForce) -> None:
    """
    Run an ordinary MOEX strategy with a held stop and two quotes at the trigger.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5000), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        strategy = _ConditionalEntry(StrategyConfig())
        strategy.configure(equity, at_start, tif)
        engine.add_strategy(strategy)
        size = Quantity.from_str("100")
        ticks = [
            QuoteTick(equity.id, Price.from_str("99.90"), Price.from_str(ask), size, size, ts, ts)
            for ts, ask in [(1000, "99.99"), (2000, "100.00"), (3000, "100.00")]
        ]
        engine.add_data(ticks)
        engine.run()
        # Hooks for events admitted during startup are suppressed across the state transition.
        expected = [] if at_start else [("held", 1000)]
        assert strategy.lifecycle == [*expected, ("released", 2000), ("filled", 2000)]
        (order,) = engine.cache.orders()
        assert order.time_in_force == tif
        history = order.events()
        assert [
            (type(e), e.ts_event)
            for e in history
            if isinstance(e, (OrderEmulated, OrderReleased, OrderFilled))
        ] == [
            (OrderEmulated, 1000),
            (OrderReleased, 2000),
            (OrderFilled, 2000),
        ]
        assert engine.get_result().total_orders == 1
    finally:
        engine.dispose()


@pytest.mark.parametrize("max_age", [None, 2000])
@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("shared", [False, True])
def test_provider_equity_emulated_cross_instrument_reopen(
    max_age: int | None,
    cached: bool,
    shared: bool,
) -> None:
    """
    A price from an open fund must also satisfy the share's reopening boundary.
    """
    equity = _cash_equity("share")
    fund = _cash_equity("fund")
    size = Quantity.from_int(100)
    released = []
    filled = []

    class CrossEntry(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(fund.id)
            self.subscribe_quotes(equity.id)
            self.subscribe_instrument_status(equity.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == (3100 if cached else 1000):
                targets = (equity, fund) if shared else (equity,)
                for target in targets:
                    self.submit_order(
                        self.order_factory.stop_limit(
                            target.id,
                            OrderSide.BUY,
                            Quantity.from_int(20),
                            price=Price.from_str("100.25"),
                            trigger_price=Price.from_str("100.00"),
                            trigger_type=TriggerType.BID_ASK,
                            emulation_trigger=TriggerType.BID_ASK,
                            trigger_instrument_id=fund.id,
                            time_in_force=TimeInForce.DAY,
                        ),
                    )

        def on_order_released(self, event: OrderReleased) -> None:
            released.append(event.ts_event)

        def on_order_filled(self, event: OrderFilled) -> None:
            filled.append((event.instrument_id, event.ts_event, event.last_qty))

    policy = OrderEmulatorConfig(max_trigger_age_ns=max_age)
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, emulator=policy))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("5000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_instrument(fund)
        engine.add_strategy(CrossEntry(StrategyConfig()))
        engine.add_data(
            [
                InstrumentStatus(equity.id, MarketStatusAction.PAUSE, 1500, 1500, is_trading=False),
                InstrumentStatus(
                    equity.id,
                    MarketStatusAction.TRADING,
                    2900,
                    3000,
                    is_trading=True,
                ),
            ],
        )
        engine.add_data(
            [
                QuoteTick(
                    fund.id,
                    Price.from_str("99.90"),
                    Price.from_str(ask),
                    size,
                    size,
                    ts,
                    at,
                )
                for ts, at, ask in [
                    (1000, 1000, "99.99"),
                    (2000, 2000, "100.00"),
                    (2500, 3500, "100.00"),
                    (4000, 4000, "100.00"),
                ]
            ],
        )
        engine.add_data(
            [
                QuoteTick(
                    equity.id,
                    Price.from_str("99.90"),
                    Price.from_str("100.00"),
                    size,
                    size,
                    3100,
                    3100,
                ),
            ],
        )
        engine.run()
        fund_time = 3100 if cached else 2000
        assert released == ([fund_time, 4000] if shared else [4000])
        expected = [(equity.id, 4000, Quantity.from_int(20))]
        if shared:
            expected.insert(0, (fund.id, fund_time, Quantity.from_int(20)))

        assert filled == expected
    finally:
        engine.dispose()


@pytest.mark.parametrize(("max_age", "release"), [(None, 2000), (500, 3000)])
@pytest.mark.parametrize("at_start", [False, True])
def test_provider_stop_limit_uses_exchange_time_at_release(
    max_age: int | None,
    release: int,
    at_start: bool,
) -> None:
    """
    Replay the same trigger with one delayed quote and one at the age boundary.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    rub = Currency.from_str("RUB")
    policy = OrderEmulatorConfig(max_trigger_age_ns=max_age)
    live = LiveNodeConfig(emulator=policy)
    assert live.emulator is not None
    assert live.emulator.max_trigger_age_ns == max_age
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, emulator=policy))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5000), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        strategy = _ConditionalEntry(StrategyConfig())
        strategy.configure(equity, at_start)
        engine.add_strategy(strategy)
        size = Quantity.from_str("100")
        ticks = [
            QuoteTick(
                equity.id,
                Price.from_str("99.90"),
                Price.from_str(ask),
                size,
                size,
                event,
                init,
            )
            for event, init, ask in [
                (1000, 1000, "99.99"),
                (1499, 2000, "100.00"),
                (2500, 3000, "100.00"),
            ]
        ]
        engine.add_data(ticks)
        engine.run()
        (order,) = engine.cache.orders()
        assert order.status == OrderStatus.FILLED
        assert [e.ts_event for e in order.events() if isinstance(e, OrderReleased)] == [release]
        assert [e.ts_event for e in order.events() if isinstance(e, OrderFilled)] == [release]
    finally:
        engine.dispose()


class _BuyBaseUnits(Strategy):
    pair: CurrencyPair
    submitted = False

    def on_start(self) -> None:
        self.subscribe_quotes(self.pair.id)

    def on_quote(self, quote: QuoteTick) -> None:
        if not self.submitted:
            self.submitted = True
            self.submit_order(
                self.order_factory.market(
                    quote.instrument_id,
                    OrderSide.BUY,
                    Quantity.from_int(10_000),
                ),
            )


@pytest.mark.parametrize("limit", [None, 500])
@pytest.mark.parametrize(
    "invalid",
    ["bid", "ask", "crossed", "empty_bid", "empty_ask", "zero_bid", "future"],
)
def test_native_moex_price_grid_currency_risk(limit: int | None, invalid: str) -> None:
    """
    Reject an invalid FX quote for both risk and currency conversion.
    """
    from nautilus_trader.risk import RiskEngineConfig

    row = currency_listing("kzt", 100)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    pair = provider.load_reference(provider.mappings[0][0], json.dumps({"instrument": row}), 100)
    assert isinstance(pair, CurrencyPair)
    rub = Currency.from_str("RUB")
    kzt = Currency.from_str("KZT")
    policy = RiskEngineConfig(max_market_price_age_ns=limit)

    engine = BacktestEngine(
        BacktestEngineConfig(bypass_logging=True, risk_engine=policy, run_analysis=False),
    )

    try:
        engine.add_venue(
            venue=pair.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("2000 RUB"), Money.from_str("0 KZT")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(pair)
        strategy = _BuyBaseUnits(StrategyConfig())
        strategy.pair = pair
        engine.add_strategy(strategy)
        size = Quantity.from_int(10_000)
        bid = Price.from_str("18.4501" if invalid == "bid" else "18.4500")
        ask = Price.from_str("18.4526" if invalid == "ask" else "18.4525")
        if invalid == "crossed":
            bid, ask = ask, bid
        elif invalid == "zero_bid":
            bid = Price.from_str("0.0000")

        bid_size = Quantity.from_int(0) if invalid == "empty_bid" else size
        ask_size = Quantity.from_int(0) if invalid == "empty_ask" else size
        event = 1001 if invalid == "future" else 500
        engine.add_data([QuoteTick(pair.id, bid, ask, bid_size, ask_size, event, 1000)])
        engine.run()
        (order,) = engine.cache.orders()
        assert order.status == OrderStatus.DENIED
        assert engine.cache.get_xrate(pair.id.venue, kzt, rub, PriceType.BID) is None
        assert (
            engine.cache.get_xrate_in_window(pair.id.venue, kzt, rub, PriceType.BID, 500, 1000)
            is None
        )
        account = engine.cache.account_for_venue(pair.id.venue)
        assert account is not None
        assert account.balance_total(kzt).as_decimal() == 0
        assert account.balance_total(rub).as_decimal() == 2000
    finally:
        engine.dispose()


@pytest.mark.parametrize("source", ["quote", "bars", "crossed_bars"])
@pytest.mark.parametrize("definition", [100, 1200])
def test_native_moex_xrate_requires_both_sides_received(source: str, definition: int) -> None:
    """
    Require both sides and the currency definition by the valuation cutoff.
    """
    row = currency_listing("kzt", 100)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    pair = provider.load_reference(
        provider.mappings[0][0],
        json.dumps({"instrument": row}),
        definition,
    )
    assert isinstance(pair, CurrencyPair)
    rub = Currency.from_str("RUB")
    kzt = Currency.from_str("KZT")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))

    try:
        engine.add_venue(
            venue=pair.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("2000 RUB"), Money.from_str("0 KZT")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(pair)
        size = Quantity.from_int(10_000)
        bid = Price.from_str("18.4500")
        ask = Price.from_str("18.4475" if source == "crossed_bars" else "18.4525")
        if source == "quote":
            engine.add_data([QuoteTick(pair.id, bid, ask, size, size, 500, 1000)])
        else:
            for side, price, received in [("BID", bid, 900), ("ASK", ask, 1000)]:
                kind = BarType.from_str(f"{pair.id}-1-MINUTE-{side}-EXTERNAL")
                engine.add_data([Bar(kind, price, price, price, price, size, 500, received)])

        engine.run()
        rate = engine.cache.get_xrate_in_window
        cutoff = max(1000, definition)
        assert rate(pair.id.venue, kzt, rub, PriceType.BID, 500, cutoff - 1) is None
        expected = None if source == "crossed_bars" else Decimal("0.1845")
        assert rate(pair.id.venue, kzt, rub, PriceType.BID, 500, cutoff) == expected
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("limit", "valuation_limit", "expected"),
    [
        (None, None, OrderStatus.FILLED),
        (500, 500, OrderStatus.FILLED),
        (499, None, OrderStatus.DENIED),
        (None, 499, OrderStatus.FILLED),
    ],
)
def test_market_price_age_on_delivered_currency(
    limit: int | None,
    valuation_limit: int | None,
    expected: OrderStatus,
) -> None:
    """
    Run one strategy against a delayed quote and check both cash balances.
    """
    from nautilus_trader.live import LiveRiskEngineConfig
    from nautilus_trader.portfolio import PortfolioConfig
    from nautilus_trader.risk import RiskEngineConfig

    row = currency_listing("kzt", 100)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    pair = provider.load_reference(provider.mappings[0][0], json.dumps({"instrument": row}), 100)
    assert isinstance(pair, CurrencyPair)
    rub = Currency.from_str("RUB")
    kzt = Currency.from_str("KZT")
    portfolio = PortfolioConfig(max_valuation_xrate_age_ns=valuation_limit)

    live = LiveNodeConfig(
        risk_engine=LiveRiskEngineConfig(max_market_price_age_ns=limit),
        portfolio=portfolio,
    )

    assert live.portfolio is not None
    assert live.portfolio.max_valuation_xrate_age_ns == valuation_limit
    assert live.risk_engine.max_market_price_age_ns == limit
    policy = RiskEngineConfig(max_market_price_age_ns=limit)

    engine = BacktestEngine(
        BacktestEngineConfig(bypass_logging=True, risk_engine=policy, portfolio=portfolio),
    )

    try:
        engine.add_venue(
            venue=pair.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[
                Money.from_decimal_exact(Decimal(2000), rub),
                Money.from_decimal_exact(Decimal(0), kzt),
            ],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(pair)
        strategy = _BuyBaseUnits(StrategyConfig())
        strategy.pair = pair
        engine.add_strategy(strategy)
        size = Quantity.from_int(10_000)
        bid = Price.from_str("18.4500")
        ask = Price.from_str("18.4525")
        engine.add_data([QuoteTick(pair.id, bid, ask, size, size, 500, 1000)])
        engine.run()
        (order,) = engine.cache.orders()
        assert order.status == expected
        account = engine.cache.account_for_venue(pair.id.venue)
        assert account is not None
        filled = expected == OrderStatus.FILLED
        assert account.balance_total(kzt).as_decimal() == (
            Decimal(10_000) if filled else Decimal(0)
        )
        assert account.balance_total(rub).as_decimal() == (
            Decimal("154.75") if filled else Decimal(2000)
        )

        if filled:
            exposure = engine.portfolio.net_exposure(pair.id, price=bid, target_currency=kzt)
            if valuation_limit is not None and valuation_limit < 500:
                assert exposure is None
            else:
                assert exposure is not None
                assert exposure.currency == kzt
                assert exposure.as_decimal() == Decimal("9999.32")
    finally:
        engine.dispose()


def test_currency_pair_cash_and_xrate_in_native_backtest() -> None:
    """
    Settle delivered units and RUB through the ordinary strategy and cash account.
    """
    row = currency_listing("kzt", 100)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    pair = provider.load_reference(provider.mappings[0][0], json.dumps({"instrument": row}), 100)
    assert isinstance(pair, CurrencyPair)
    rub = Currency.from_str("RUB")
    kzt = Currency.from_str("KZT")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=pair.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[
                Money.from_decimal_exact(Decimal(2000), rub),
                Money.from_decimal_exact(Decimal(0), kzt),
            ],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(pair)
        strategy = _BuyBaseUnits(StrategyConfig())
        strategy.pair = pair
        engine.add_strategy(strategy)
        size = Quantity.from_int(10_000)
        ticks = [
            QuoteTick(
                pair.id,
                Price.from_str("18.4500"),
                Price.from_str("18.4525"),
                size,
                size,
                ts,
                ts,
            )
            for ts in (1000, 2000)
        ]
        engine.add_data(ticks)
        engine.run()
        account = engine.cache.account_for_venue(pair.id.venue)
        assert account is not None
        assert account.balance_total(kzt).as_decimal() == Decimal(10_000)
        assert account.balance_total(rub).as_decimal() == Decimal("154.75")
        rate = engine.cache.get_xrate(pair.id.venue, kzt, rub, PriceType.ASK)
        assert Decimal(str(rate)) == Decimal("0.184525")
        window = engine.cache.get_xrate_in_window
        assert window(pair.id.venue, kzt, rub, PriceType.ASK, 2000, 2000) == Decimal("0.184525")
        assert window(pair.id.venue, kzt, rub, PriceType.ASK, 2001, 2002) is None
        assert window(pair.id.venue, kzt, rub, PriceType.ASK, 1000, 1999) is None
        with pytest.raises(ValueError, match="inverted exchange rate window"):
            window(pair.id.venue, kzt, rub, PriceType.ASK, 2001, 2000)
    finally:
        engine.dispose()


WEEKLY_EXAMPLES = Path(__file__).resolve().parents[5] / "examples/live/russian"


@pytest.mark.parametrize("offset", [None, 0, 2, 100])
@pytest.mark.parametrize(
    ("units", "budget", "expected"),
    [(None, None, None), (19, None, 10), (35, Decimal(2200), 20)],
)
def test_weekly_strategy_netting_cycle(
    offset: int | None,
    units: int | None,
    budget: Decimal | None,
    expected: int | None,
) -> None:
    """
    Run the shared strategy on native MOEX bars with market or DAY limit execution.
    """
    strategy_module = runpy.run_path(str(WEEKLY_EXAMPLES / "weekly_strategy.py"))
    share = SHARE | {"minPriceIncrement": {"nano": 50_000_000}}
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([share]), 100)
    bar_type = BarType.from_str(f"{equity.id}-1-HOUR-LAST-EXTERNAL")
    first = int(datetime(2026, 3, 16, 7, tzinfo=UTC).timestamp()) * 1_000_000_000
    hour = 3_600_000_000_000
    config = strategy_module["WeeklyCashConfig"](
        instrument_id=equity.id,
        bar_type=bar_type,
        signal="passive",
        fast=1,
        slow=2,
        first_trade=first,
        final_exit=first + 4 * hour,
        limit_offset_ticks=offset,
        max_entry_units=units,
        max_entry_rub=budget,
        strategy_id=StrategyId("WeeklyCash-042"),
    )
    strategy = strategy_module["WeeklyCash"](config)
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5100), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_strategy(strategy)
        price = Price.from_str("100.00")
        size = Quantity.from_str("10000")
        bars = [
            Bar(bar_type, price, price, price, price, size, ts, ts)
            for ts in (first + i * hour for i in range(7))
        ]
        engine.add_data(bars)
        engine.run()
        assert strategy.failure is None
        assert strategy.denied_orders == 0
        buy, sell = sorted(engine.cache.orders(), key=lambda order: order.ts_init)
        assert buy.status == sell.status == OrderStatus.FILLED
        assert buy.side == OrderSide.BUY
        assert sell.side == OrderSide.SELL
        assert buy.time_in_force == sell.time_in_force == TimeInForce.DAY
        target_units = expected if expected is not None else (30 if offset == 100 else 40)
        assert buy.quantity == sell.quantity == Quantity.from_int(target_units)
        assert strategy.strategy_id == StrategyId("WeeklyCash-042")
        target = netting_position_id(equity.id, strategy.strategy_id)
        assert buy.position_id == sell.position_id == target
        assert not engine.cache.positions_open()

        if offset is None:
            assert buy.order_type == sell.order_type == OrderType.MARKET
        else:
            assert buy.order_type == sell.order_type == OrderType.LIMIT
            assert not buy.is_reduce_only
            assert sell.is_reduce_only
            assert buy.price.as_decimal() == Decimal(100) + Decimal("0.05") * offset
            assert sell.price.as_decimal() == Decimal(100) - Decimal("0.05") * offset
    finally:
        engine.dispose()


@pytest.mark.parametrize("offset", [-1, True, 1.5, "1"])
def test_weekly_strategy_requires_whole_nonnegative_ticks(offset: object) -> None:
    """
    Reject malformed execution settings before the strategy is attached.
    """
    module = runpy.run_path(str(WEEKLY_EXAMPLES / "weekly_strategy.py"))
    bar_type = BarType.from_str("SBER.MOEX-1-HOUR-LAST-EXTERNAL")
    with pytest.raises(ValueError, match="limit_offset_ticks"):
        module["WeeklyCashConfig"](
            instrument_id=bar_type.instrument_id,
            bar_type=bar_type,
            signal="passive",
            fast=1,
            slow=2,
            first_trade=0,
            final_exit=1,
            limit_offset_ticks=offset,
        )


def test_weekly_day_cancel_unfilled_entry() -> None:
    """
    Keep a limit below the ask and cancel the single entry at the exit deadline.
    """
    module = runpy.run_path(str(WEEKLY_EXAMPLES / "weekly_strategy.py"))
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    bar_type = BarType.from_str(f"{equity.id}-1-HOUR-LAST-EXTERNAL")
    first = int(datetime(2026, 3, 16, 7, tzinfo=UTC).timestamp()) * 1_000_000_000
    hour = 3_600_000_000_000
    deadline = first + 4 * hour
    config = module["WeeklyCashConfig"](
        instrument_id=equity.id,
        bar_type=bar_type,
        signal="passive",
        fast=1,
        slow=2,
        first_trade=first,
        final_exit=deadline,
        limit_offset_ticks=0,
    )
    strategy = module["WeeklyCash"](config)
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5100), rub)],
            bar_execution=False,
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_strategy(strategy)
        price = Price.from_str("100.00")
        size = Quantity.from_str("10000")
        engine.add_data(
            [
                QuoteTick(
                    equity.id,
                    price,
                    Price.from_str("100.10"),
                    size,
                    size,
                    first - 1,
                    first - 1,
                ),
            ],
        )
        engine.add_data(
            [
                Bar(bar_type, price, price, price, price, size, ts, ts)
                for ts in (first + i * hour for i in range(7))
            ],
        )
        engine.run()
        assert strategy.failure is None
        assert strategy.denied_orders == 0
        (entry,) = engine.cache.orders()
        assert entry.status == OrderStatus.CANCELED
        assert entry.ts_closed == deadline
        assert entry.filled_qty.as_decimal() == 0
        assert not engine.cache.positions_open()
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("entry_status", "units"),
    [
        (OrderStatus.ACCEPTED, 10),
        (OrderStatus.PARTIALLY_FILLED, 20),
        (OrderStatus.FILLED, 10),
    ],
)
@pytest.mark.parametrize("halted", [True, False], ids=["risk-halt", "deadline"])
def test_weekly_resume_during_exit(entry_status: OrderStatus, units: int, halted: bool) -> None:
    """
    Resume native polling mid-hour, cancel residual buys and sell only executed units.
    """
    module = runpy.run_path(str(WEEKLY_EXAMPLES / "weekly_strategy.py"))
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    bar_type = BarType.from_str(f"{equity.id}-1-HOUR-LAST-EXTERNAL")
    second = 1_000_000_000
    first = int(datetime(2026, 3, 16, 7, 15, tzinfo=UTC).timestamp()) * second
    bid = Price.from_str("100.00")
    ask = Price.from_str("100.10")
    size = Quantity.from_str("10")
    warmup = Bar(bar_type, bid, bid, bid, bid, size, first - second, first - second)
    config = module["WeeklyCashConfig"](
        instrument_id=equity.id,
        account_id=AccountId("MOEX-001"),
        live=True,
        bar_type=bar_type,
        signal="passive",
        fast=1,
        slow=2,
        first_trade=first,
        final_exit=first + (3600 if halted else 2) * second,
        limit_offset_ticks=0,
        warmup=[warmup],
    )
    strategy = module["WeeklyCash"](config)
    ready = []
    strategy.on_cash_ready = lambda at, cash: ready.append(cash)
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))

    def advance(offset: int) -> None:
        ts = first + offset * second
        offer = ask if offset <= 1 else Price.from_str("100.20")
        engine.clear_data()
        engine.add_data([QuoteTick(equity.id, bid, offer, size, size, ts, ts)])
        engine.run(streaming=True)

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5100), rub)],
            liquidity_consumption=True,
            bar_execution=False,
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_strategy(strategy)
        advance(0)
        reference = bid if entry_status == OrderStatus.ACCEPTED else ask
        strategy.place(OrderSide.BUY, Decimal(units), reference=reference)
        advance(1)
        (entry,) = engine.cache.orders()
        assert entry.status == entry_status
        assert strategy.quote_fresh()
        strategy.stop()
        assert strategy.clock.timer_count() == 0
        assert not strategy.subscribed
        assert strategy.quote is None
        advance(2)
        volume = Quantity.from_str("10000")
        delayed = [
            Bar(bar_type, bid, bid, bid, bid, volume, ts, ts) for ts in (first, first + second)
        ]
        strategy.on_historical_bars(delayed)
        assert strategy.last_bar == warmup.ts_event
        strategy.risk_halted = halted
        strategy.resume()
        assert strategy.clock.timer_names() == ["market-check"]
        assert ready == [Decimal(5100)]
        assert not strategy.channel.initialized
        advance(3)
        assert strategy.quote_fresh()
        assert not engine.cache.orders_open()
        assert len(engine.cache.orders()) == 1
        advance(30)
        advance(31)
        advance(32)
        advance(33)
        assert not engine.cache.positions_open()

        # The second bar carries a pre-deadline buy signal delivered after liquidation.
        strategy.on_historical_bars(delayed)
        assert strategy.last_bar == first + second
        assert strategy.channel.initialized
        advance(34)
        engine.end()
        assert strategy.failure is None
        assert strategy.denied_orders == 0
        entry, *exits = sorted(engine.cache.orders(), key=lambda order: order.ts_init)
        if entry_status != OrderStatus.FILLED:
            assert entry.status == OrderStatus.CANCELED

        if entry_status == OrderStatus.ACCEPTED:
            assert not exits
        else:
            (sale,) = exits
            assert sale.status == OrderStatus.FILLED
            assert sale.side == OrderSide.SELL
            assert sale.is_reduce_only
            assert sale.quantity == entry.filled_qty == size
            assert sale.position_id == entry.position_id
        assert not engine.cache.positions_open()
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("scenario", "offset"),
    [
        ("ready", None),
        ("ready", 0),
        ("expired", 0),
        ("stopped", 0),
        ("superseded", 0),
        ("reopened", 0),
        ("partial", 0),
        ("late_fill", 0),
    ],
)
def test_weekly_deferred_sale_rechecks_live_position_and_quote(
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
    offset: int | None,
) -> None:
    """
    Retain one live exit while the client is busy, without resending stale decisions.
    """
    module = runpy.run_path(str(WEEKLY_EXAMPLES / "weekly_strategy.py"))
    equity = _cash_equity("share")
    bar_type = BarType.from_str(f"{equity.id}-1-HOUR-LAST-EXTERNAL")
    second = 1_000_000_000
    first = int(datetime(2026, 3, 16, 7, 15, tzinfo=UTC).timestamp()) * second
    size = equity.lot_size
    price = Price.from_str("100.00")
    strategy = module["WeeklyCash"](
        module["WeeklyCashConfig"](
            instrument_id=equity.id,
            account_id=AccountId("MOEX-001"),
            live=True,
            bar_type=bar_type,
            signal="passive",
            fast=1,
            slow=2,
            first_trade=first,
            final_exit=first + 3600 * second,
            limit_offset_ticks=offset,
        ),
    )
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))

    def advance(seconds: int) -> None:
        ts = first + seconds * second
        bid = Price.from_str("101.00") if seconds >= 3 else price
        ask = Price.from_str("101.01") if seconds >= 3 else price
        if scenario == "late_fill" and seconds < 2:
            ask = Price.from_str("100.01")
        engine.clear_data()
        engine.add_data([QuoteTick(equity.id, bid, ask, size, size, ts, ts)])
        engine.run(streaming=True)

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5100), rub)],
            liquidity_consumption=True,
            latency_model=StaticLatencyModel(
                cancel_latency_nanos=2 * second if scenario == "late_fill" else 0,
            ),
            bar_execution=False,
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_strategy(strategy)
        advance(0)
        units = size.as_decimal() * (2 if scenario == "partial" else 1)
        assert strategy.place(OrderSide.BUY, units, reference=price)
        advance(1)
        (entry,) = engine.cache.orders()
        expected = {
            "partial": OrderStatus.PARTIALLY_FILLED,
            "late_fill": OrderStatus.ACCEPTED,
        }.get(scenario, OrderStatus.FILLED)
        assert entry.status == expected
        cache_type = type(strategy.cache)
        original = cache_type.can_release_order
        monkeypatch.setattr(cache_type, "can_release_order", lambda *args, **kwargs: False)
        ts = first + second
        bar = Bar(bar_type, price, price, price, price, size, ts, ts)
        strategy._trade_bar(bar, enter=False, exit_now=True)
        advance(2)
        assert len(engine.cache.orders()) == 1

        if scenario == "stopped":
            strategy.stop()
            strategy.resume()
        elif scenario == "superseded":
            strategy.update_indicators(
                Bar(bar_type, price, price, price, price, size, ts + second, ts + second),
            )
        elif scenario == "reopened":
            for side in (OrderSide.SELL, OrderSide.BUY):
                order = strategy.order_factory.market(equity.id, side, size)
                strategy.submit_order(order)
            advance(3)
            (reopened,) = engine.cache.positions_open()
            assert reopened.id == entry.position_id
            assert reopened.opening_order_id != entry.client_order_id
        monkeypatch.setattr(cache_type, "can_release_order", original)
        release = {"expired": 122, "reopened": 5}.get(scenario, 3)
        advance(release)
        advance(release + 1)
        advance(release + 2)
        engine.end()
        assert strategy.failure is None
        assert strategy.denied_orders == 0

        if scenario in {"ready", "partial", "late_fill"}:
            assert not engine.cache.positions_open()
            entry, sale = sorted(engine.cache.orders(), key=lambda order: order.ts_init)
            assert sale.status == OrderStatus.FILLED
            assert sale.is_reduce_only
            assert sale.position_id == entry.position_id
            assert sale.quantity == entry.filled_qty == size
            if scenario == "partial":
                assert entry.status == OrderStatus.CANCELED
            else:
                assert entry.status == OrderStatus.FILLED

            if offset is not None:
                assert sale.price == Price.from_str("101.00")
        else:
            assert len(engine.cache.orders()) == (3 if scenario == "reopened" else 1)
            assert len(engine.cache.positions_open()) == 1
    finally:
        engine.dispose()


def test_weekly_candidate_cannot_override_routing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject unverified data and separate frozen parameters from account routing.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    from weekly_strategy import WeeklyCashConfig

    path = tmp_path / "orders.jsonl"
    execution = TBankSandboxExecutionClientConfig("demo", "test-token", path, [], "[]")
    bar = BarType.from_str("SBER.MOEX-1-HOUR-LAST-EXTERNAL")
    assert execution.equity_order_scope == []
    with pytest.raises(ValueError, match="inventory"):
        execution.market_data_config([bar])
    assert not path.exists()

    candidate = {
        "instrument": "SBER.MOEX",
        "signal": "trend",
        "fast": 8,
        "slow": 32,
        "limit_offset_ticks": 0,
        "account_id": "unexpected",
        "max_entry_units": 50000,
        "max_entry_rub": 50000,
        "live": True,
    }

    config = WeeklyCashConfig.from_candidate(candidate, bar, first_trade=0, final_exit=1)
    assert config.account_id is None
    assert config.max_entry_units is None
    assert config.max_entry_rub is None
    assert not config.live
    assert config.limit_offset_ticks == 0

    for invalid, message in [
        ({"instrument": "OTHER.MOEX"}, "instrument differ"),
        ({"fast": True}, "signal periods"),
        ({"slow": 8}, "signal periods"),
        ({"signal": "unknown"}, "unknown cash strategy"),
    ]:
        with pytest.raises(ValueError, match=message):
            WeeklyCashConfig.from_candidate(candidate | invalid, bar, first_trade=0, final_exit=1)


@pytest.mark.parametrize("environment", [Environment.SANDBOX, Environment.LIVE])
def test_weekly_broker_strategy_routing(
    environment: Environment,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Check strategy registration and risk checks without opening a broker connection.
    """
    from unittest.mock import Mock

    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    import weekly_tbank as weekly

    production = environment == Environment.LIVE
    strategy_id = StrategyId("WeeklyCash-042")

    execution = Mock(
        spec=weekly.TBankProductionExecutionClientConfig
        if production
        else TBankSandboxExecutionClientConfig,
    )

    execution.account_id = AccountId(
        "TBANK_PRODUCTION-demo" if production else "TBANK_SANDBOX-demo",
    )

    candidate = {"instrument": "SBER.MOEX", "signal": "passive", "fast": 1, "slow": 2}
    marker = tmp_path / "halt.json"
    marker.touch()

    options = {
        "execution": execution,
        "postgres": Mock(spec=weekly.PostgresCacheConfig),
        "trader_id": TraderId("TESTER-042"),
        "strategy_id": strategy_id,
        "first_trade": 0,
        "final_exit": 1,
        "max_notional_rub": Decimal(1000),
        "entry_equity_floor_rub": Decimal(800),
        "halt_marker": marker,
    }

    if production:
        for unauthorized in (None, StrategyId("Other-001")):
            execution.authorized_strategy_id = unauthorized
            with pytest.raises(ValueError, match="authorize"):
                weekly.build_weekly_node(candidate, **options)
        execution.authorized_strategy_id = strategy_id
        with pytest.raises(ValueError, match="DAY"):
            weekly.build_weekly_node(candidate, **options)

    candidate["limit_offset_ticks"] = 2
    execution.equity_order_scope = []
    with pytest.raises(ValueError, match="order scope"):
        weekly.build_weekly_node(candidate, **options)
    execution.equity_order_scope = [InstrumentId.from_str(candidate["instrument"])]
    if production:
        execution.cash_order_limits_json.return_value = None
        with pytest.raises(ValueError, match="risk profile"):
            weekly.build_weekly_node(candidate, **options)

        limits = {
            "max_order_units": 29,
            "max_position_units": 18,
            "lot_size": 10,
            "max_purchase_rub_nanos": 950_000_000_001,
            "max_gross_exposure_rub_nanos": 900_000_000_001,
        }

        execution.cash_order_limits_json.return_value = json.dumps(limits)
        with pytest.raises(ValueError, match="below one production lot"):
            weekly.build_weekly_node(candidate, **options, max_entry_units=9)

    def offline_node(config, factory, trader, database, bar, limit):
        assert config is execution
        assert factory.name() == (
            "TBANK_PRODUCTION_EXECUTION" if production else "TBANK_SANDBOX_EXECUTION"
        )
        assert bar.instrument_id == execution.equity_order_scope[0]
        assert limit == Decimal(1000)
        return LiveNode.builder("MOEX-WEEKLY", trader, environment).build()

    monkeypatch.setattr(weekly, "_cash_node", offline_node)
    node, strategy = weekly.build_weekly_node(candidate, **options)
    try:
        assert type(strategy) is weekly.WeeklyCash
        assert strategy.strategy_id == strategy_id
        assert strategy.account_scope == {"account_id": execution.account_id}
        assert strategy.weekly_config.limit_offset_ticks == 2
        assert strategy.weekly_config.max_entry_units == (18 if production else None)
        assert strategy.weekly_config.max_entry_rub == (
            Decimal("900.000000001") if production else Decimal(1000)
        )
        assert strategy.risk_halted
    finally:
        node.dispose()


@pytest.mark.parametrize("environment", [Environment.SANDBOX, Environment.LIVE])
def test_weekly_day_live_registration(environment: Environment, tmp_path: Path) -> None:
    """
    Register the same strategy identity without connecting or mutating a broker.
    """
    module = runpy.run_path(str(WEEKLY_EXAMPLES / "weekly_strategy.py"))
    strategy_id = StrategyId("WeeklyCash-042")
    path = tmp_path / "cash.jsonl"
    sandbox = TBankSandboxExecutionClientConfig("demo-42", "test-token", path, [], "[]")
    assert sandbox.account_id == AccountId("TBANK_SANDBOX-demo-42")
    assert not path.exists()
    account = (
        sandbox.account_id
        if environment == Environment.SANDBOX
        else AccountId("TBANK_PRODUCTION-demo-42")
    )
    bar_type = BarType.from_str("SBER.MOEX-1-HOUR-LAST-EXTERNAL")
    config = module["WeeklyCashConfig"](
        instrument_id=bar_type.instrument_id,
        bar_type=bar_type,
        signal="passive",
        fast=1,
        slow=2,
        first_trade=0,
        final_exit=1,
        limit_offset_ticks=2,
        strategy_id=strategy_id,
        live=True,
        account_id=account,
    )
    strategy = module["WeeklyCash"](config)
    node = LiveNode.builder("MOEX-WEEKLY", TraderId("TESTER-042"), environment).build()
    try:
        node.add_strategy(strategy)
        assert strategy.strategy_id == strategy_id
        assert strategy.account_scope == {"account_id": account}
        assert node.environment == environment
    finally:
        node.dispose()


def test_weekly_day_backtest_node(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Replay a catalog through the same weekly fold runner used for model selection.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    module = runpy.run_path(str(WEEKLY_EXAMPLES / "weekly_backtest.py"))
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    bar_type = BarType.from_str(f"{equity.id}-1-HOUR-LAST-EXTERNAL")
    price = Price.from_str("100.00")
    size = Quantity.from_str("10000")
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([equity])
    bars = []

    for hour in range(7, 16):
        ts = int(datetime(2026, 3, 16, hour, tzinfo=UTC).timestamp()) * 1_000_000_000
        bars.append(Bar(bar_type, price, price, price, price, size, ts, ts + 1_000_000_000))
    catalog.write_bars(bars)
    result = module["run_fold"](
        tmp_path,
        str(equity.id),
        "passive",
        1,
        2,
        ("2026-03-16", "2026-03-16"),
        Decimal("0.001"),
        limit_offset_ticks=2,
    )
    assert result["limit_offset_ticks"] == 2
    assert result["orders"] == 2
    assert result["closed_positions"] == 1
    assert result["denied_orders"] == 0

    capped = module["run_fold"](
        tmp_path,
        str(equity.id),
        "passive",
        1,
        2,
        ("2026-03-16", "2026-03-16"),
        Decimal("0.001"),
        limit_offset_ticks=2,
        max_entry_units=9,
        max_entry_rub=Decimal(10000),
    )
    assert capped["max_entry_units"] == 9
    assert capped["max_entry_rub"] == "10000"
    assert capped["orders"] == capped["denied_orders"] == 0
    assert capped["closed_positions"] == 0


@pytest.mark.parametrize("family", ["share", "fund"])
@pytest.mark.parametrize("offset", [None, 0, 10])
def test_sandbox_cash_cycle_uses_native_replay_clock_and_position(
    family: str,
    offset: int | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Run the live quote strategy unchanged with a simulated account and clock.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_fund_cycle.py"))
    instrument = _cash_equity(family)
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=instrument.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(20000), rub)],
            fee_model=MakerTakerFeeModel(
                maker_rate=Decimal(0),
                taker_rate=Decimal("0.0005"),
                exact_commission=True,
            ),
        )
        engine.add_instrument(instrument)
        strategy = cycle["FundCycle"]()
        strategy.configure(
            instrument.id,
            instrument.lot_size,
            AccountId("MOEX-001"),
            limit_offset_ticks=offset,
        )
        engine.add_strategy(strategy)
        size = Quantity.from_int(100)
        bid = Price.from_str("270.60")
        ask = Price.from_str("270.61")
        engine.add_data(
            [
                QuoteTick(instrument.id, bid, ask, size, size, ts, ts)
                for ts in range(1000, 9000, 1000)
            ],
        )
        engine.run()
        assert len(engine.cache.orders()) == 2
        buy = engine.cache.order(strategy.buy)
        sell = engine.cache.order(strategy.sell)
        assert buy.status == sell.status == OrderStatus.FILLED
        assert buy.side == OrderSide.BUY
        assert sell.side == OrderSide.SELL
        if offset is None:
            assert buy.order_type == sell.order_type == OrderType.MARKET
        else:
            step = instrument.price_increment.as_decimal()
            assert buy.price.as_decimal() == ask.as_decimal() + step * offset
            assert sell.price.as_decimal() == bid.as_decimal() - step * offset
        assert not buy.is_reduce_only
        assert sell.is_reduce_only
        assert buy.quantity == sell.quantity == instrument.lot_size
        assert (
            buy.position_id
            == sell.position_id
            == netting_position_id(instrument.id, strategy.strategy_id)
        )
        assert not engine.cache.positions_open()
        assert strategy.result["open_positions"] == []
        assert Decimal(strategy.result["cash_locked"]) == 0
        expected = Decimal(20000) - Decimal("0.280605") * instrument.lot_size.as_decimal()
        assert Decimal(strategy.result["cash"]) == expected
    finally:
        engine.dispose()


@pytest.mark.parametrize("chunk_size", [None, 1])
def test_sandbox_cash_cycle_replays_sber_through_node(
    tmp_path: Path,
    chunk_size: int | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Recover the observed one-share SBER cash result, including fractional kopecks.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_fund_cycle.py"))
    _, (share,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE | {"lot": 1}]), 100)
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([share])
    size = Quantity.from_int(100)
    bid = Price.from_str("270.60")
    ask = Price.from_str("270.61")
    catalog.write_quotes(
        [QuoteTick(share.id, bid, ask, size, size, ts, ts) for ts in (1000, 2000, 3000, 4000)],
    )
    rub = Currency.from_str("RUB")

    config = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                book_type=BookType.L1_MBP,
                base_currency=rub,
                starting_balances=["20000 RUB"],
                fee_model=MakerTakerFeeModel(
                    maker_rate=Decimal(0),
                    taker_rate=Decimal("0.0005"),
                    exact_commission=True,
                ),
            ),
        ],
        data=[
            BacktestDataConfig(
                data_type=NautilusDataType.QuoteTick,
                catalog=DataCatalogConfig(path=str(tmp_path), read_only=True),
                instrument_id=share.id,
            ),
        ],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        start=150,
        end=5000,
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    node = BacktestNode([config])
    try:
        node.build()
        strategy = cycle["FundCycle"]()
        strategy.configure(share.id, share.lot_size, AccountId("MOEX-001"), limit_offset_ticks=10)
        node.add_strategy(config.id, strategy)
        assert len(node.run()) == 1
        cache = node.get_engine_cache(config.id)
        assert len(cache.orders()) == 2
        (position,) = cache.positions_closed()
        assert position.realized_pnl.as_decimal() == Decimal("-0.280605")
        account = node.get_engine_portfolio(config.id).account(share.id.venue)
        assert account.balance_total(rub).as_decimal() == Decimal("19999.719395")
        assert Decimal(strategy.result["cash"]) == account.balance_total(rub).as_decimal()
    finally:
        node.dispose()


def test_sandbox_cash_cycle_scopes_execution_updates(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Retain only the configured client's updates for orders belonging to the cycle.
    """
    from unittest.mock import Mock

    from nautilus_trader.common import ExecutionFactBatch
    from nautilus_trader.model import ExecutionFillFact

    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_fund_cycle.py"))
    instrument = _cash_equity("fund")
    strategy = cycle["FundCycle"]()
    strategy.configure(
        instrument.id,
        instrument.lot_size,
        AccountId("MOEX-001"),
        exec_client=cycle["EXEC"],
        opening_order=ClientOrderId("ENTRY"),
    )

    row = {
        "account_id": "MOEX-001",
        "instrument_id": str(instrument.id),
        "venue_order_id": "v-1",
        "trade_id": "t-1",
        "order_side": "BUY",
        "last_qty": "1",
        "last_px": "15.66",
        "commission": {"state": "unknown"},
        "liquidity_side": "NO_LIQUIDITY_SIDE",
        "client_order_id": "ENTRY",
        "venue_position_id": None,
        "ts_event": 90,
        "ts_init": 95,
    }

    initial = ExecutionFillFact.from_dict(row)
    final = ExecutionFillFact.from_dict(
        {**row, "commission": {"state": "final", "amount": "0.01 RUB"}, "ts_init": 96},
    )
    other = [
        ExecutionFillFact.from_dict({**row, **override})
        for override in (
            {"account_id": "MOEX-002"},
            {"instrument_id": "SBER-TQBR.MOEX"},
            {"client_order_id": "FOREIGN"},
            {"client_order_id": None},
        )
    ]
    strategy.on_execution_facts(
        Mock(spec=ExecutionFactBatch, client_id=ClientId("OTHER"), facts=[initial]),
    )
    strategy.on_execution_facts(
        Mock(spec=ExecutionFactBatch, client_id=cycle["EXEC"], facts=[*other, initial]),
    )
    strategy.on_execution_facts(
        Mock(spec=ExecutionFactBatch, client_id=cycle["EXEC"], facts=[final]),
    )
    assert strategy.execution_updates == [initial, final]
    assert strategy.sell is None


def test_sandbox_cash_cycle_waits_for_release_before_selling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Wait through the interval between a fill and the broker cash refresh.
    """
    from functools import partial
    from unittest.mock import Mock

    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_fund_cycle.py"))
    instrument = _cash_equity("share")
    strategy = Mock()
    strategy._submit = partial(cycle["FundCycle"]._submit, strategy)
    cycle["FundCycle"].configure(
        strategy,
        instrument.id,
        instrument.lot_size,
        AccountId("MOEX-001"),
        exec_client=cycle["EXEC"],
        opening_order=ClientOrderId("ENTRY"),
    )

    strategy.positions.return_value = [
        Mock(opening_order_id=strategy.buy, signed_qty=instrument.lot_size.as_decimal()),
    ]

    strategy.clock.timestamp_ns.return_value = 2000
    strategy._limit_price.return_value = None
    strategy.cache.can_release_order.side_effect = [False, True]

    quote = QuoteTick(
        instrument.id,
        Price.from_str("270.60"),
        Price.from_str("270.61"),
        instrument.lot_size,
        instrument.lot_size,
        1000,
        1000,
    )

    on_quote = cycle["FundCycle"].on_quote
    on_quote(strategy, quote)
    assert strategy.sell is None
    strategy.submit_order.assert_not_called()
    on_quote(strategy, quote)
    on_quote(strategy, quote)
    order = strategy.order_factory.market.return_value
    assert strategy.sell == order.client_order_id
    strategy.cache.can_release_order.assert_called_with(order, client_id=cycle["EXEC"])
    strategy.submit_order.assert_called_once_with(order, client_id=cycle["EXEC"])


def test_sandbox_class_replay_checks_all_fills_and_aggregate_debit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Recover a multi-lot cycle and refuse missing trades or an incorrect broker debit.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_class_live.py"))
    (tmp_path / "manifest.json").write_text(
        json.dumps({"mapping": {"lot_size": 10}}),
        encoding="utf-8",
    )
    (tmp_path / "scenario.json").write_text(json.dumps({"lots": 3}), encoding="utf-8")

    fills = [
        {"venue_order": "venue", "trade": "one", "quantity": "10", "price": "10", "fee": "0.01"},
        {"venue_order": "venue", "trade": "two", "quantity": "20", "price": "11", "fee": "0.02"},
    ]

    trades = [
        {"num": "two", "quantity": "20", "price": {"units": "11"}},
        {"num": "one", "quantity": "10", "price": {"units": "10"}},
    ]

    operations = [
        {"id": "venue", "tradesInfo": {"trades": trades}},
        {
            "id": "debit",
            "parentOperationId": "venue",
            "type": "OPERATION_TYPE_BROKER_FEE",
            "payment": {"nano": -30_000_000},
        },
    ]

    assert cycle["_phase_fills"](tmp_path, "option", {"fills": fills}) == fills
    cycle["_audit_fills"](tmp_path, "option", fills, operations)
    with pytest.raises(RuntimeError, match="configured sandbox order"):
        cycle["_phase_fills"](tmp_path, "option", {"fills": fills[:1]})
    with pytest.raises(RuntimeError, match="coverage"):
        cycle["_audit_fills"](tmp_path, "option", fills[:1], operations)
    fills[1]["fee"] = "0.03"
    with pytest.raises(RuntimeError, match="commissions"):
        cycle["_audit_fills"](tmp_path, "option", fills, operations)


@pytest.mark.parametrize(
    ("kind", "board", "ticker", "currency", "nominal"),
    [
        ("bond", "TQOB", "SU26238RMFS4", "rub", "1000"),
        ("currency", "CETS", "CNYRUB_TOM", "cny", "1"),
    ],
)
def test_sandbox_archived_fills_without_credentials(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    board: str,
    ticker: str,
    currency: str,
    nominal: str,
) -> None:
    """
    Check the original publication before opening a read-only journal.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_reference_cycle.py"))

    row = {
        "ticker": ticker,
        "uid": "uid",
        "positionUid": "position",
        "exchange": "MOEX",
        "classCode": board,
        "currency": "rub",
        "lot": 1,
        "minPriceIncrement": {"nano": 10_000_000},
        "nominal": {"units": nominal, "currency": currency},
    }

    source = json.dumps(row).encode()
    manifest, term = cycle["native_metadata"](source, kind)
    path = tmp_path / "orders.journal"

    def replay(raw: bytes, publications: list, operations: str = "[]") -> list:
        return TBankSandboxExecutionClientConfig.replay_archived_fills(
            "demo-42",
            path,
            json.dumps(manifest),
            json.dumps(publications),
            raw,
            operations,
        )

    with pytest.raises(RuntimeError):
        replay(source, [term])
    assert not path.exists()
    TBankSandboxExecutionClientConfig("demo-42", "test-token", path, [], "[]").create_journal()
    original = path.read_bytes()
    assert replay(source, [term]) == []
    with pytest.raises(RuntimeError, match="digest"):
        replay(source + b" ", [term])
    with pytest.raises(RuntimeError, match="one original"):
        replay(source, [term, term])
    with pytest.raises(RuntimeError, match="budget"):
        replay(source, [term], json.dumps([{}] * 10_001))
    manifest["position_uid"] = "foreign"
    with pytest.raises(RuntimeError, match="identity"):
        replay(source, [term])
    assert path.read_bytes() == original


@pytest.mark.asyncio
async def test_sandbox_derivative_recovery_binds_reference_and_requires_original_journal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Prepare a read-only option configuration without looking up a current listing.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_reference_cycle.py"))

    row = {
        "ticker": "SR270CX6",
        "uid": "option-uid",
        "positionUid": "option-position",
        "exchange": "forts_ba_security",
        "classCode": "SPBOPT",
        "currency": "rub",
        "lot": 1,
        "minPriceIncrement": {"nano": 10_000_000},
        "basicAsset": "SBER",
        "basicAssetSize": {"units": "1"},
        "assetType": "TYPE_SECURITY",
        "paymentType": "OPTION_PAYMENT_TYPE_PREMIUM",
        "settlementType": "OPTION_EXECUTION_TYPE_CASH_SETTLEMENT",
        "settlementCurrency": "rub",
        "strikePrice": {"units": "270", "currency": "rub"},
        "direction": "OPTION_DIRECTION_PUT",
        "style": "OPTION_STYLE_EUROPEAN",
        "firstTradeDate": "2026-03-12T07:00:00Z",
        "lastTradeDate": "2026-12-16T16:00:00Z",
        "expirationDate": "2026-12-17T00:00:00Z",
    }

    source = json.dumps(row).encode()
    manifest, terms = cycle["native_metadata"](source, "option")
    terms["available_at"] = terms["effective_from"] = 1_796_988_102_021_232_043
    path = tmp_path / "orders.journal"

    def recover(raw: bytes) -> TBankSandboxExecutionClientConfig:
        return TBankSandboxExecutionClientConfig.for_derivative_recovery(
            "demo-42",
            "test-token",
            path,
            json.dumps(manifest),
            json.dumps([terms]),
            raw,
        )

    sandbox = TBankHistoryClient("sandbox", "test-token")
    production = TBankHistoryClient("production", "test-token")
    provider = TBankInstrumentProvider([json.dumps(manifest)], json.dumps([terms]))
    archive = ("demo-42", provider, source)

    for client in (sandbox, production):
        with pytest.raises(RuntimeError, match="history budget"):
            await client.archived_derivative_fill_reports(*archive, max_pages=0)
        with pytest.raises(RuntimeError, match="digest"):
            await client.archived_derivative_fill_reports(
                "demo-42",
                provider,
                source.replace(b"270", b"275"),
            )
    assert not path.exists()

    config = recover(source)
    assert str(config.instruments[0].instrument_id) == "SR270CX6-SPBOPT.MOEX"
    with pytest.raises(ValueError, match="original journal"):
        config.create_journal()
    assert not path.exists()
    with pytest.raises(ValueError, match="digest"):
        recover(source.replace(b"270", b"275"))

    TBankSandboxExecutionClientConfig("demo-42", "test-token", path, [], "[]").create_journal()
    original = path.read_bytes()
    assert config.replay_settled_fills("[]") == []
    with pytest.raises(ValueError, match="expected a sequence"):
        config.replay_settled_fills("{}")
    with pytest.raises(RuntimeError, match="operation account mismatch"):
        config.replay_settled_fills('[{"id": "one", "brokerAccountId": "foreign"}]')
    assert path.read_bytes() == original

    client_id = ClientId("TBANK_SANDBOX_EXECUTION")
    with pytest.raises(RuntimeError, match="established account"):
        await config.refresh_derivative_state(client_id)
    ordinary = TBankSandboxExecutionClientConfig("demo-42", "test-token", path, [], "[]")
    with pytest.raises(ValueError, match="for_derivative_recovery"):
        await ordinary.refresh_derivative_state(client_id)

    current = TBankSandboxExecutionClientConfig(
        "different-account",
        "test-token",
        path,
        config.instruments,
        config.terms_json,
    )

    with pytest.raises(RuntimeError, match="journal scope/version mismatch"):
        await current.refresh_derivative_state(client_id)
    assert path.read_bytes() == original

    builder = LiveNode.builder("RECOVERY", TraderId("TESTER-042"), Environment.SANDBOX)
    builder = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), config)
    with pytest.raises(RuntimeError, match="established account"):
        builder.build()


def test_derivative_source_restores_mixed_catalog_without_external_files(tmp_path: Path) -> None:
    """
    Recover the original publication after selecting and reordering contract listings.
    """
    future = _future_listing("TYPE_SECURITY", "SBER")
    future.update(uid="future-uid", positionUid="future-position", figi="future-figi")
    option = _premium_option_listing()
    for row in (future, option):
        row["lastTradeDate"] = "1970-12-30T00:00:00Z"
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["future", future], ["option", option]]),
        100,
    )
    ids = [row[0] for row in reversed(provider.mappings)]
    selected = TBankInstrumentProvider.from_catalogs([(provider, ids)])
    saved = selected.snapshot_json()
    restored = TBankInstrumentProvider.from_snapshot_json(saved)
    assert restored.snapshot_json() == saved
    archives = []

    for instrument, original in zip(ids, (option, future), strict=True):
        source = restored.derivative_source(instrument)
        assert source is not None
        assert json.loads(source) == original
        assert source == provider.derivative_source(instrument)
        archives.append((restored, source))

    config = TBankSandboxExecutionClientConfig.from_derivative_archives(
        "demo-42",
        "test-token",
        tmp_path / "recovery.journal",
        archives,
    )
    assert [item.instrument_id for item in config.instruments] == ids
    with pytest.raises(ValueError, match="unconfigured"):
        restored.derivative_source(InstrumentId.from_str("UNKNOWN.MOEX"))
    shares = TBankInstrumentProvider.from_listings(json.dumps([["share", SHARE]]), 100)
    assert shares.derivative_source(shares.mappings[0][0]) is None


@pytest.mark.asyncio
async def test_derivative_archives_preserve_original_scope_and_disable_orders(
    tmp_path: Path,
) -> None:
    """
    Recover two publications without a current listing or any trading capability.
    """
    future = _future_listing("TYPE_SECURITY", "SBER")
    future.update(uid="future-uid", positionUid="future-position", figi="future-figi")
    option = _premium_option_listing()
    for row in (future, option):
        row["lastTradeDate"] = "1970-12-30T00:00:00Z"
    path = tmp_path / "recovery.journal"
    args = ("demo-42", "test-token", path)
    provider = TBankInstrumentProvider.from_listings(
        json.dumps([["future", future], ["option", option]]),
        100,
    )
    restored = TBankInstrumentProvider.from_snapshot_json(provider.snapshot_json())
    archives = [(restored, json.dumps(row).encode()) for row in (option, future)]
    recover = TBankSandboxExecutionClientConfig.from_derivative_archives

    with pytest.raises(ValueError, match="expected original derivative archives"):
        recover(*args, [])
    with pytest.raises(ValueError, match="invalid derivative recovery budget"):
        recover(*args, archives, max_age_ns=0)
    with pytest.raises(ValueError, match="duplicate reconciliation instrument"):
        recover(*args, [*archives, archives[0]])
    with pytest.raises(ValueError, match="digest"):
        recover(*args, [archives[0], (provider, json.dumps(future | {"lot": 2}).encode())])

    config = recover(*args, archives)
    assert [item.instrument_id for item in config.instruments] == [
        provider.mappings[1][0],
        provider.mappings[0][0],
    ]
    assert len(json.loads(config.terms_json)) == 2
    with pytest.raises(ValueError, match="original journal"):
        config.create_journal()
    with pytest.raises(ValueError, match="read-only"):
        config.market_data_config([])
    with pytest.raises(ValueError, match="incompatible sandbox derivative policy"):
        config.with_derivative_risk("{}")
    with pytest.raises(RuntimeError, match="empty sandbox execution selection"):
        await config.with_current_derivatives([])
    assert not path.exists()

    base = TBankSandboxExecutionClientConfig(*args, [], "[]")
    with pytest.raises(ValueError, match="read-only derivative recovery"):
        await base.with_current_derivatives([])
    base.create_journal()
    before = path.read_bytes()
    with pytest.raises(RuntimeError, match="established account"):
        await config.refresh_derivative_state(ClientId("TBANK_SANDBOX_EXECUTION"))
    builder = LiveNode.builder("RECOVERY", TraderId("TESTER-042"), Environment.SANDBOX)
    builder = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), config)
    with pytest.raises(RuntimeError, match="established account"):
        builder.build()
    assert path.read_bytes() == before


def test_order_list_age_does_not_grant_production_permissions(tmp_path: Path) -> None:
    """
    Reject invalid list deadlines and unauthorized profiles before any I/O.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig

    path = tmp_path / "list.journal"
    args = ("demo-42", "test-token", path, [], "[]")
    assert TBankSandboxExecutionClientConfig(*args).max_list_age_ns is None

    configured = TBankSandboxExecutionClientConfig(
        *args,
        max_age_ns=30_000_000_000,
        max_list_age_ns=60_000_000_000,
        require_exchange_session=True,
    )

    assert configured.max_list_age_ns == 60_000_000_000
    assert configured.require_exchange_session

    for invalid in (0, 120_000_000_001):
        with pytest.raises(ValueError, match="list command age"):
            TBankSandboxExecutionClientConfig(*args, max_list_age_ns=invalid)
    with pytest.raises(ValueError, match="production list permission"):
        TBankProductionExecutionClientConfig.verify(
            *args,
            [InstrumentId.from_str("TEST.MOEX")],
            max_list_age_ns=60_000_000_000,
        )
    assert not path.exists()


def test_sandbox_exchange_session_is_opt_in(tmp_path: Path) -> None:
    """
    Preserve ordinary sandbox admission unless the strategy requests session checks.
    """
    args = ("demo-42", "test-token", tmp_path / "session.journal", [], "[]")
    assert not TBankSandboxExecutionClientConfig(*args).require_exchange_session
    assert TBankSandboxExecutionClientConfig(*args).max_reprice_book_age_ns is None
    with pytest.raises(ValueError, match="passive repricing"):
        TBankSandboxExecutionClientConfig(*args, max_reprice_book_age_ns=1)
    assert TBankSandboxExecutionClientConfig(
        *args,
        require_exchange_session=True,
    ).require_exchange_session


def _check_sandbox_derivative_routes(
    config: TBankSandboxExecutionClientConfig,
    limits: dict[str, Any],
    ids: dict[str, str],
    path: Path,
    native_limit: Callable[..., OrderInitialized],
) -> None:
    guarded = config.with_derivative_risk(json.dumps(limits))
    trading = guarded.with_derivative_ioc()
    day = guarded.with_derivative_day()
    combined = guarded.with_derivative_day_and_ioc()
    cancellation = guarded.with_derivative_cancellation()
    strategy = StrategyId("TEST-001")

    for inactive in (config, guarded, cancellation):
        assert json.loads(inactive.derivative_order_routes_json()) == []

    purchases = json.loads(day.derivative_order_routes_json())
    immediate = json.loads(trading.derivative_order_routes_json())
    routes = json.loads(combined.derivative_order_routes_json())
    assert len(purchases) == 6
    assert len(immediate) == 14
    assert len(routes) == 20
    assert all(row in routes for row in purchases + immediate)
    for row in routes:
        assert row["account_id"] == str(combined.account_id)
        assert row["strategy_id"] == "TEST-001"
        assert row["max_short_units"] == int(row["instrument_id"] == ids["future"])
        assert row["day_start_secs"] == 75600
        assert row["max_order_units"] == 1
        assert row["max_position_units"] == 2

    target = netting_position_id(InstrumentId.from_str(ids["future"]), strategy)
    opening = native_limit("future", "short", side=OrderSide.SELL)
    with pytest.raises(ValueError, match="missing sandbox derivative profile"):
        config.check_derivative_order(opening)

    for inactive in (guarded, cancellation, day):
        with pytest.raises(ValueError, match="outside configured sandbox"):
            inactive.check_derivative_order(opening)
    with pytest.raises(ValueError, match="outside configured sandbox"):
        trading.check_derivative_order(native_limit("option", "short", side=OrderSide.SELL))
    with pytest.raises(ValueError, match="outside configured sandbox"):
        trading.check_derivative_order(native_limit("future", "close", reduce_only=True))
    with pytest.raises(ValueError, match="outside authorized Moscow day"):
        trading.check_derivative_order(native_limit("future", "close", reduce_only=True), target)
    with pytest.raises(ValueError, match="outside authorized Moscow day"):
        combined.check_derivative_order(opening, target)
    assert not path.exists()

    now = time.time_ns()
    seconds = now // 1_000_000_000
    current = json.loads(json.dumps(limits))
    current["profile"]["day_start_secs"] = seconds - (seconds + 10_800) % 86_400
    policy = config.with_derivative_risk(json.dumps(current)).with_derivative_day_and_ioc()
    active = json.loads(policy.derivative_order_routes_json())
    short = native_limit("future", "short", side=OrderSide.SELL, ts_init=now)
    cover_order = native_limit("future", "cover", reduce_only=True, ts_init=now)
    for event, position in [(short, None), (short, target), (cover_order, target)]:
        row = json.loads(policy.check_derivative_order(event, position))
        assert row in active
        assert row["reduce_only"] == event.reduce_only
        assert row["position_id"] == (str(position) if position else None)
    with pytest.raises(ValueError, match="exceeds profile"):
        policy.check_derivative_order(
            native_limit("future", "oversize", quantity="2", side=OrderSide.SELL, ts_init=now),
        )
    assert not path.exists()


@pytest.mark.parametrize("first", ["future", "option"])
@pytest.mark.asyncio
async def test_sandbox_derivative_portfolio_preserves_contract_scope(
    first: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Build a mixed observer with distinct identities and one contract-specific short cap.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_reference_cycle.py"))
    path = tmp_path / "observer.journal"
    instruments = []
    terms = []
    ids = {}

    for family in [first, "future" if first == "option" else "option"]:
        row = (
            _future_listing("TYPE_SECURITY", "SBER")
            if family == "future"
            else _premium_option_listing()
        )
        row["uid"] = f"{family}-uid"
        row["positionUid"] = f"{family}-position"
        row["firstTradeDate"] = "1970-01-01T00:00:01Z"
        row["lastTradeDate"] = "1970-12-30T00:00:00Z"
        source = json.dumps(row).encode()
        manifest, dated = cycle["native_metadata"](source, family)
        dated["available_at"] = dated["effective_from"] = 2_000_000_000
        retained = TBankSandboxExecutionClientConfig.for_derivative_recovery(
            "demo-42",
            "test-token",
            path,
            json.dumps(manifest),
            json.dumps([dated]),
            source,
        )
        instruments.extend(retained.instruments)
        terms.append(dated)
        ids[family] = manifest["mapping"]["instrument"]

    config = TBankSandboxExecutionClientConfig(
        "demo-42",
        "test-token",
        path,
        instruments,
        json.dumps(terms),
    )

    limits = {
        "profile": {
            "broker_account": "demo-42",
            "strategy_id": "TEST-001",
            "day_start_secs": 75600,
            "opening_equity_rub_nanos": 1000,
            "max_daily_loss_rub_nanos": 100,
            "limits": {
                key: {"max_order_units": 1, "max_position_units": 2} for key in ids.values()
            },
        },
        "max_short_units": {ids["future"]: 1},
        "max_batch_debit_rub_nanos": 500,
        "min_free_rub_nanos": 0,
    }

    guarded = config.with_derivative_risk(json.dumps(limits))
    with pytest.raises(ValueError, match="derivative profile"):
        config.with_derivative_ioc()
    with pytest.raises(ValueError, match="derivative profile"):
        config.with_derivative_cancellation()
    with pytest.raises(ValueError, match="derivative profile"):
        config.with_derivative_day()
    with pytest.raises(ValueError, match="derivative profile"):
        config.with_derivative_day_and_ioc()
    from contract_window import ContractGroupWindow
    from contract_window import ContractGroupWindowConfig
    from contract_window import DayContract

    combined = guarded.with_derivative_day_and_ioc()

    parameters = {
        "contracts": tuple(
            DayContract(
                InstrumentId.from_str(value),
                1,
                Price.from_str("1.00"),
                Price.from_str("1.01"),
            )
            for value in ids.values()
        ),
        "strategy_id": StrategyId("TEST-001"),
        "oms_type": OmsType.NETTING,
        "first_trade": 75600_000_000_000,
        "exit_from": 75601_000_000_000,
        "max_quote_age_ns": 10,
        "retry_interval_ns": 50,
        "max_exits": 2,
    }

    bound = ContractGroupWindowConfig.for_broker(combined, **parameters)
    assert bound.account_id == combined.account_id
    assert ContractGroupWindow(bound).strategy_id == bound.strategy_id
    with pytest.raises(ValueError, match="grouped DAY entry"):
        ContractGroupWindowConfig.for_broker(guarded, **parameters)
    with pytest.raises(ValueError, match="configured profile"):
        ContractGroupWindowConfig.for_broker(
            combined,
            **(parameters | {"strategy_id": StrategyId("OTHER-001")}),
        )
    assert combined.require_exchange_session
    with pytest.raises(ValueError, match="no other mode"):
        combined.with_derivative_day()
    with pytest.raises(ValueError, match="DAY mode"):
        combined.with_derivative_ioc()
    with pytest.raises(ValueError, match="without IOC"):
        combined.with_derivative_cancellation()
    day = guarded.with_derivative_day()
    assert day.require_exchange_session
    with pytest.raises(ValueError, match="DAY mode"):
        day.with_derivative_ioc()
    with pytest.raises(ValueError, match="DAY mode"):
        day.with_derivative_cancellation()
    cancellation = guarded.with_derivative_cancellation()
    with pytest.raises(ValueError, match="no other mode"):
        cancellation.with_derivative_day()
    with pytest.raises(ValueError, match="cancellation policy"):
        cancellation.with_derivative_ioc()
    trading = guarded.with_derivative_ioc()

    for contract in ids.values():
        key = InstrumentId.from_str(contract)
        assert trading.long_day_limits_json(key) is None
        for inactive in (config, guarded, cancellation, day):
            assert inactive.long_day_limits_json(key) is None
            assert inactive.long_ioc_limits_json(key) is None
        assert json.loads(combined.long_day_limits_json(key)) == json.loads(
            combined.long_ioc_limits_json(key),
        ) | {"anchor": None, "max_entries": None}

        for enabled in (combined, trading):
            assert json.loads(enabled.long_ioc_limits_json(key)) == {
                "strategy_id": "TEST-001",
                "day_start_secs": 75600,
                "lot_size": 1,
                "max_order_units": 1,
                "max_position_units": 2,
            }

    with pytest.raises(ValueError, match="without IOC"):
        trading.with_derivative_cancellation()
    with pytest.raises(ValueError, match="no other mode"):
        trading.with_derivative_day()

    for selected in (day, trading, cancellation):
        with pytest.raises(ValueError, match="no other mode"):
            selected.with_derivative_day_and_ioc()

    assert trading.require_exchange_session
    assert guarded.max_short_lots is None
    with pytest.raises(ValueError, match="position limits"):
        config.with_derivative_risk(json.dumps(limits | {"max_short_units": {ids["option"]: 1}}))

    for key in ids.values():
        with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
            await guarded.preview_derivative_order(
                StrategyId("TEST-001"),
                InstrumentId.from_str(key),
                OrderSide.BUY,
                1,
                Price.from_str("1"),
            )
    requests = [
        (InstrumentId.from_str(key), OrderSide.BUY, 1, Price.from_str("1")) for key in ids.values()
    ]
    strategy = StrategyId("TEST-001")
    with pytest.raises(ValueError, match="missing sandbox derivative profile"):
        await config.preview_derivative_orders(strategy, requests)
    with pytest.raises(ValueError, match="outside derivative inventory"):
        await guarded.preview_derivative_orders(
            strategy,
            [
                *requests,
                (InstrumentId.from_str("OTHER.MOEX"), OrderSide.BUY, 1, Price.from_str("1")),
            ],
        )
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await trading.preview_derivative_orders(strategy, requests)

    def native_limit(
        key: str,
        name: str,
        owner: StrategyId = strategy,
        tif: TimeInForce = TimeInForce.IOC,
        price: str = "1",
        quantity: str = "1",
        side: OrderSide = OrderSide.BUY,
        list_id: OrderListId | None = None,
        reduce_only: bool = False,
        ts_init: int = 1,
    ) -> OrderInitialized:
        return LimitOrder(
            trader_id=TraderId("TESTER-042"),
            strategy_id=owner,
            instrument_id=InstrumentId.from_str(ids[key]),
            client_order_id=ClientOrderId(name),
            order_side=side,
            quantity=Quantity.from_str(quantity),
            price=Price.from_str(price),
            time_in_force=tif,
            post_only=False,
            reduce_only=reduce_only,
            quote_quantity=False,
            order_list_id=list_id,
            init_id=UUID4(),
            ts_init=ts_init,
        ).init_event

    _check_sandbox_derivative_routes(config, limits, ids, path, native_limit)

    keys = [InstrumentId.from_str(ids[family]) for family in ("future", "option")]
    with pytest.raises(ValueError, match="missing sandbox derivative profile"):
        config.derivative_order_capabilities(keys)
    with pytest.raises(RuntimeError, match="expected configured derivative routes"):
        await cancellation.derivative_order_capabilities(keys)
    with pytest.raises(RuntimeError, match="expected configured derivative routes"):
        await combined.derivative_order_capabilities([])
    with pytest.raises(RuntimeError, match="expected configured derivative routes"):
        await combined.derivative_order_capabilities([*keys, InstrumentId.from_str("OTHER.MOEX")])
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await combined.derivative_order_capabilities(keys)
    assert not path.exists()

    future = native_limit("future", "future-buy")
    option = native_limit("option", "option-buy")
    with pytest.raises(ValueError, match="missing sandbox derivative profile"):
        await config.preview_derivative_ioc([future])
    with pytest.raises(RuntimeError, match="empty derivative IOC batch"):
        await trading.preview_derivative_ioc([])
    with pytest.raises(RuntimeError, match="duplicate"):
        await trading.preview_derivative_ioc([future, native_limit("option", "future-buy")])
    with pytest.raises(RuntimeError, match="misrouted"):
        await trading.preview_derivative_ioc(
            [future, native_limit("option", "other", StrategyId("OTHER-001"))],
        )
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await trading.preview_derivative_ioc([option, future])

    cover = native_limit("future", "cover", reduce_only=True)
    exit_option = native_limit("option", "exit-option", side=OrderSide.SELL, reduce_only=True)
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await trading.preview_derivative_ioc([cover, exit_option])
    assert cover.reduce_only
    assert exit_option.reduce_only
    with pytest.raises(RuntimeError, match="reduce-only preview"):
        await trading.preview_derivative_ioc([native_limit("option", "buy", reduce_only=True)])
    with pytest.raises(RuntimeError, match="reduce-only preview"):
        await combined.preview_derivative_day(
            [native_limit("future", "day-cover", tif=TimeInForce.DAY, reduce_only=True)],
        )

    future_day = native_limit("future", "future-day", tif=TimeInForce.DAY)
    option_day = native_limit("option", "option-day", tif=TimeInForce.DAY)
    with pytest.raises(ValueError, match="missing sandbox derivative profile"):
        await config.preview_derivative_day([future_day])
    with pytest.raises(RuntimeError, match="empty derivative DAY batch"):
        await trading.preview_derivative_day([])
    with pytest.raises(RuntimeError, match="expected independent derivative DAY limit"):
        await trading.preview_derivative_day([future_day, option])
    with pytest.raises(RuntimeError, match="expected independent derivative IOC limit"):
        await trading.preview_derivative_ioc([option, future_day])
    with pytest.raises(RuntimeError, match="duplicate"):
        await trading.preview_derivative_day([future_day, future_day])
    sale = native_limit("future", "future-sale", tif=TimeInForce.DAY, side=OrderSide.SELL)
    with pytest.raises(RuntimeError, match="only supports opening purchases"):
        await day.preview_derivative_day([option_day, sale])
    with pytest.raises(RuntimeError, match="only supports opening purchases"):
        await combined.preview_derivative_day([option_day, sale])
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await combined.preview_derivative_ioc([future, option])
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await combined.preview_derivative_day([option_day, future_day])
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await guarded.preview_derivative_day([sale])
    list_id = OrderListId("DAY-LIST")
    members = [
        native_limit("future", name, tif=TimeInForce.DAY, list_id=list_id)
        for name in ("first", "second")
    ]
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await guarded.preview_derivative_day(members)
    assert all(member.order_list_id == list_id for member in members)

    timed = TBankSandboxExecutionClientConfig(
        "demo-42",
        "test-token",
        path,
        instruments,
        json.dumps(terms),
        max_age_ns=30_000_000_000,
        max_list_age_ns=60_000_000_000,
    ).with_derivative_risk(json.dumps(limits))

    for policy in (timed.with_derivative_day(), timed.with_derivative_day_and_ioc()):
        assert policy.max_list_age_ns == 60_000_000_000
        assert policy.require_exchange_session
        with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
            await policy.preview_derivative_day(members)
    with pytest.raises(ValueError, match="list deadline"):
        timed.with_derivative_ioc()
    with pytest.raises(ValueError, match="list deadline"):
        timed.with_derivative_cancellation()

    for invalid in (
        future_day,
        native_limit("option", "option-list", tif=TimeInForce.DAY, list_id=list_id),
        native_limit("future", "other-list", tif=TimeInForce.DAY, list_id=OrderListId("OTHER")),
        native_limit("future", "sell", tif=TimeInForce.DAY, side=OrderSide.SELL, list_id=list_id),
    ):
        with pytest.raises(RuntimeError, match="one derivative DAY purchase list"):
            await guarded.preview_derivative_day([members[0], invalid])
    with pytest.raises(RuntimeError, match="one derivative DAY purchase list"):
        await guarded.preview_derivative_ioc(members)
    second_day = native_limit("future", "future-day-2", tif=TimeInForce.DAY)
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await day.preview_derivative_day([future_day, option_day, second_day])
    with pytest.raises(RuntimeError, match="duplicate"):
        await day.preview_derivative_day([future_day, second_day, future_day])
    with pytest.raises(RuntimeError, match="duplicate"):
        await trading.preview_derivative_ioc([future, native_limit("future", "future-buy-2")])
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await trading.preview_derivative_day([future_day, option_day])
    with pytest.raises(RuntimeError, match="derivative limit precision"):
        await trading.preview_derivative_day(
            [native_limit("future", "precision-day", tif=TimeInForce.DAY, price="1.000000000")],
        )
    with pytest.raises(RuntimeError, match="derivative quantity precision"):
        await trading.preview_derivative_ioc(
            [native_limit("option", "precision-ioc", quantity="1.0")],
        )
    assert not path.exists()
    guarded.create_journal()
    builder = LiveNode.builder("OBSERVE", TraderId("TESTER-042"), Environment.SANDBOX)
    node = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), guarded).build()
    node.dispose()
    del node
    builder = LiveNode.builder("DAY", TraderId("TESTER-042"), Environment.SANDBOX)
    node = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), day).build()
    node.dispose()
    del node
    builder = LiveNode.builder("CANCEL", TraderId("TESTER-042"), Environment.SANDBOX)
    node = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), cancellation).build()
    node.dispose()
    del node
    builder = LiveNode.builder("BOTH", TraderId("TESTER-042"), Environment.SANDBOX)
    node = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), combined).build()
    node.dispose()
    del node
    builder = LiveNode.builder("IOC", TraderId("TESTER-042"), Environment.SANDBOX)
    node = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), trading).build()
    node.dispose()


@pytest.mark.parametrize("family", ["future", "option"])
@pytest.mark.asyncio
async def test_sandbox_derivative_profile_is_bound_to_the_factory(
    family: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Bind an expired profile for recovery without installing it on the original config.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_reference_cycle.py"))
    row = (
        _future_listing("TYPE_SECURITY", "SBER")
        if family == "future"
        else _premium_option_listing()
    )
    row["firstTradeDate"] = "1970-01-01T00:00:01Z"
    row["lastTradeDate"] = "1970-12-30T00:00:00Z"
    source = json.dumps(row).encode()
    manifest, terms = cycle["native_metadata"](source, family)
    terms["available_at"] = terms["effective_from"] = 2_000_000_000
    metadata = json.dumps([terms])
    path = tmp_path / "profile.journal"
    retained = TBankSandboxExecutionClientConfig.for_derivative_recovery(
        "demo-42",
        "test-token",
        path,
        json.dumps(manifest),
        metadata,
        source,
    )
    args = ("demo-42", "test-token", path, retained.instruments, metadata)
    config = TBankSandboxExecutionClientConfig(*args)
    instrument = manifest["mapping"]["instrument"]
    lot = manifest["mapping"]["lot_size"]

    profile = {
        "broker_account": "demo-42",
        "strategy_id": "TEST-001",
        "day_start_secs": 75600,
        "opening_equity_rub_nanos": 1000,
        "max_daily_loss_rub_nanos": 100,
        "limits": {instrument: {"max_order_units": lot, "max_position_units": 3 * lot}},
    }

    limits = {
        "profile": profile,
        "max_short_units": {instrument: 2 * lot} if family == "future" else {},
        "max_batch_debit_rub_nanos": 500,
        "min_free_rub_nanos": 1,
    }

    encoded = json.dumps(limits)
    with pytest.raises(ValueError, match="incompatible sandbox"):
        retained.with_derivative_risk(encoded)
    with pytest.raises(ValueError, match="routing"):
        config.with_derivative_risk(
            json.dumps(limits | {"profile": profile | {"broker_account": "other"}}),
        )

    for fields in [{"strategy_id": "EXTERNAL"}, {"day_start_secs": 0}]:
        with pytest.raises(ValueError, match="routing"):
            config.with_derivative_risk(json.dumps(limits | {"profile": profile | fields}))

    if family == "option":
        with pytest.raises(ValueError, match="position limits"):
            config.with_derivative_risk(json.dumps(limits | {"max_short_units": {instrument: lot}}))
    else:
        with pytest.raises(ValueError, match="incompatible sandbox"):
            TBankSandboxExecutionClientConfig(*args, max_short_lots=1).with_derivative_risk(encoded)

    if family == "future":
        short_limits = json.dumps(limits["max_short_units"])
        duplicate = short_limits[:-1] + f', "{instrument}": {3 * lot}}}'
        with pytest.raises(ValueError, match="duplicate instrument risk limit"):
            config.with_derivative_risk(encoded.replace(short_limits, duplicate))

    bound = config.with_derivative_risk(encoded)
    assert json.loads(retained.derivative_order_routes_json()) == []
    routes = json.loads(bound.derivative_order_routes_json())
    assert len(routes) == (12 if family == "future" else 8)
    assert all(row["instrument_id"] == instrument for row in routes)
    with pytest.raises(ValueError, match="multiple contracts"):
        bound.with_derivative_ioc()
    with pytest.raises(ValueError, match="multiple contracts"):
        bound.with_derivative_cancellation()
    with pytest.raises(ValueError, match="multiple contracts"):
        bound.with_derivative_day()
    assert bound.require_exchange_session
    assert bound.max_short_lots == (2 if family == "future" else None)
    assert config.max_short_lots is None
    assert not config.require_exchange_session
    with pytest.raises(ValueError, match="incompatible sandbox"):
        bound.with_derivative_risk(encoded)

    preview = (
        StrategyId("TEST-001"),
        InstrumentId.from_str(instrument),
        OrderSide.BUY,
        1,
        Price.from_str("1"),
    )

    with pytest.raises(ValueError, match="missing sandbox derivative profile"):
        config.preview_derivative_order(*preview)
    with pytest.raises(ValueError, match="outside derivative inventory"):
        bound.preview_derivative_order(
            preview[0],
            InstrumentId.from_str("OTHER.MOEX"),
            *preview[2:],
        )
    with pytest.raises(RuntimeError, match="outside authorized Moscow day"):
        await bound.preview_derivative_order(*preview)
    assert not path.exists()
    bound.create_journal()
    builder = LiveNode.builder("RISK", TraderId("TESTER-042"), Environment.SANDBOX)
    node = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), bound).build()
    try:
        from contract_window import ContractWindow
        from contract_window import ContractWindowConfig

        params = {
            "instrument_id": InstrumentId.from_str(instrument),
            "strategy_id": StrategyId("TEST-001"),
            "oms_type": OmsType.NETTING,
            "first_trade": 75600 * 10**9,
            "exit_from": 79200 * 10**9,
            "lots": 1,
            "entry_cap": Price.from_str("1.01"),
            "exit_floor": Price.from_str("1.00"),
            "max_quote_age_ns": 10**9,
            "retry_interval_ns": 10**9,
            "max_exits": 2,
        }

        with pytest.raises(ValueError, match="requires direct"):
            ContractWindowConfig.for_broker(config, **params)

        for changed, reason in (
            ({"lots": 2}, "size exceeds"),
            ({"first_trade": 0}, "Moscow day"),
            ({"strategy_id": StrategyId("OTHER-001")}, "strategy outside"),
            ({"oms_type": OmsType.HEDGING}, "NETTING"),
        ):
            with pytest.raises(ValueError, match=reason):
                ContractWindowConfig.for_broker(bound, **(params | changed))
        routed = ContractWindowConfig.for_broker(bound, **params)
        assert routed.account_id == bound.account_id
        assert routed.exec_client == ClientId(TBankSandboxExecutionClientFactory().name())
        strategy = ContractWindow(routed)
        node.add_strategy(strategy)
        assert strategy.strategy_id == params["strategy_id"]
    finally:
        node.dispose()


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
async def test_dated_execution_mapping_replays_cached_futures(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Route an offline strategy request through the verified execution mapping.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_reference_cycle.py"))
    row = _future_listing("TYPE_SECURITY", "SBER")
    row["firstTradeDate"] = "2026-03-01T00:00:00Z"
    row["lastTradeDate"] = "2026-03-30T00:00:00Z"
    row["expirationDate"] = "2026-03-31T00:00:00Z"
    source = json.dumps(row).encode()
    manifest, terms = cycle["native_metadata"](source, "future")
    mapping = manifest["mapping"]
    instrument = mapping["instrument"]
    archive, digest, request, _, _ = _candle_archive(
        instrument=instrument,
        uid=mapping["uid"],
        lot=str(mapping["lot_size"]),
        precision=mapping["price_precision"],
    )
    page = TBankCandleHistory.from_archive(archive, digest, **request)
    page.publish_to_cache(tmp_path)
    terms["available_at"] = terms["effective_from"] = int(page.start.timestamp()) * 10**9
    metadata = json.dumps([terms])
    args = ("demo-42", "test-token", tmp_path / "offline.journal")
    retained = TBankSandboxExecutionClientConfig.for_derivative_recovery(
        *args,
        json.dumps(manifest),
        metadata,
        source,
    )
    bars = [BarType.from_str(f"{instrument}-1-MINUTE-LAST-EXTERNAL")]
    with pytest.raises(ValueError, match="read-only"):
        retained.dated_market_data_config(bars)

    execution = TBankSandboxExecutionClientConfig(*args, retained.instruments, metadata)
    assert execution.market_data_config(bars).terms_json is None
    with pytest.raises(ValueError, match="max_book_age_ns"):
        execution.dated_market_data_config(bars, max_book_age_ns=0)

    config = execution.dated_market_data_config(
        bars,
        cache_directory=tmp_path,
        offline=True,
        max_book_age_ns=5_000_000_000,
    )
    assert config.max_book_age_ns == 5_000_000_000
    assert json.loads(config.terms_json) == json.loads(execution.terms_json)
    received, failure = await _request_cached_bars(config, page.start, page.end, None, instrument)
    assert failure is None
    assert received == page.replay()
    assert not args[2].exists()


@pytest.mark.parametrize("require_exchange_session", [False, True])
def test_sandbox_futures_short_limit_is_explicit_and_scoped(
    require_exchange_session: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Register a capped futures route without using broker credentials.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_reference_cycle.py"))
    row = _future_listing("TYPE_SECURITY", "SBER")
    row["firstTradeDate"] = "1970-01-01T00:00:01Z"
    row["lastTradeDate"] = "1970-12-30T00:00:00Z"
    source = json.dumps(row).encode()
    manifest, terms = cycle["native_metadata"](source, "future")
    terms["available_at"] = terms["effective_from"] = 2_000_000_000
    metadata = json.dumps([terms])
    path = tmp_path / "short.journal"
    retained = TBankSandboxExecutionClientConfig.for_derivative_recovery(
        "demo-42",
        "test-token",
        path,
        json.dumps(manifest),
        metadata,
        source,
    )
    assert retained.max_short_lots is None
    args = ("demo-42", "test-token", path, retained.instruments, metadata)
    assert TBankSandboxExecutionClientConfig(*args).max_short_lots is None
    with pytest.raises(ValueError, match="passive repricing"):
        TBankSandboxExecutionClientConfig(*args, max_reprice_book_age_ns=1)

    for limit in (0, -1):
        with pytest.raises(ValueError, match="max_short_lots"):
            TBankSandboxExecutionClientConfig(*args, max_short_lots=limit)
    with pytest.raises(ValueError, match="max_short_lots"):
        TBankSandboxExecutionClientConfig("demo", "test-token", path, [], "[]", max_short_lots=1)

    config = TBankSandboxExecutionClientConfig(
        *args,
        max_short_lots=2,
        require_exchange_session=require_exchange_session,
    )

    assert config.require_exchange_session == require_exchange_session
    assert config.max_short_lots == 2
    bar = BarType.from_str(f"{manifest['mapping']['instrument']}-1-MINUTE-LAST-EXTERNAL")
    assert config.market_data_config([bar]).max_book_age_ns is None
    data = config.market_data_config([bar], max_book_age_ns=5_000_000_000)
    assert data.max_book_age_ns == 5_000_000_000
    assert data.environment == "sandbox"
    assert data.instruments[0][1] == manifest["mapping"]["uid"]
    with pytest.raises(ValueError, match="max_book_age_ns"):
        config.market_data_config([bar], max_book_age_ns=0)
    config.create_journal()
    builder = LiveNode.builder("SHORT", TraderId("TESTER-042"), Environment.SANDBOX)
    builder = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), config)
    node = builder.build()
    node.dispose()


def test_sandbox_replay_excludes_only_unfilled_cancellations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Exclude proposed payments while preserving actual bond cash and fees.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_class_live.py"))

    canceled = {
        "id": "cancel",
        "type": "OPERATION_TYPE_BUY",
        "state": "OPERATION_STATE_CANCELED",
        "payment": {"units": "-966"},
        "quantity": "2",
        "quantityDone": "0",
        "quantityRest": "2",
        "childOperations": [],
        "commission": {"units": "0", "nano": 0},
        "accruedInt": {"units": "0", "nano": 0},
    }

    debit = {
        "id": "fee",
        "type": "OPERATION_TYPE_BROKER_FEE",
        "state": "OPERATION_STATE_EXECUTED",
        "payment": {"nano": -25_000_000},
    }

    select = cycle["_settled_operations"]
    settled = select([canceled, debit])
    assert settled == [debit]
    assert select([canceled | {"type": "OPERATION_TYPE_SELL"}]) == []
    cycle["_audit_lifecycle"](settled, {"bond_realized_rub": "-0.025", "position": "0"})

    for change in (
        {"state": "OPERATION_STATE_PROGRESS"},
        {"type": "OPERATION_TYPE_BROKER_FEE"},
        {"quantityDone": "1", "quantityRest": "1"},
        {"quantityDone": None},
        {"quantityRest": "0"},
        {"tradesInfo": {"trades": [{"num": "A"}]}},
        {"childOperations": [{"id": "fee"}]},
        {"commission": {"units": "0", "nano": -1}},
        {"commission": {}},
        {"accruedInt": {"units": "0", "nano": 1}},
    ):
        with pytest.raises(RuntimeError, match="unresolved sandbox operation"):
            select([canceled | change])


def test_sandbox_replay_requires_account_margin_without_contract_attribution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject missing account debits and false instrument attribution during replay.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_class_live.py"))

    row = {
        "id": "debit",
        "type": "OPERATION_TYPE_WRITING_OFF_VARMARGIN",
        "state": "OPERATION_STATE_EXECUTED",
        "instrumentUid": "",
        "payment": {"currency": "rub", "units": "-25", "nano": 0},
    }

    debit = {"type": row["type"], "instrument_id": None, "amount_nanos": "-25000000000"}
    native = {"tbank.lifecycle.v1": {"operation:debit": debit}}
    audit = cycle["_audit_lifecycle"]
    audit([row], native)
    with pytest.raises(RuntimeError, match="missing or misattributed"):
        audit([row], {})
    debit["instrument_id"] = "MXZ6-SPBFUT.MOEX"
    with pytest.raises(RuntimeError, match="missing or misattributed"):
        audit([row], native)


def test_sandbox_next_cycle_checks_prior_broker_orders_and_current_lots(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject unsafe attempts to resume a multi-lot cycle.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_class_live.py"))
    journal = tmp_path / "orders.journal"
    retained = cycle["_retained_orders"]
    cycle["save"](tmp_path, "scenario", {"kind": "bond"})
    cycle["save"](tmp_path, "cycle-2-scenario", {"lots": 3})
    assert cycle["_scenario_lots"](tmp_path, "bond", 2) == 3
    with pytest.raises(ValueError, match="invalid cycle"):
        cycle["_checkpoint"](0, "buy")
    records = []

    def filled(side: str, lots: int) -> None:
        key = str(len(records))
        intent = {"request_id": key, "side": side, "lots": lots}

        state = {
            "request_id": key,
            "status": "EXECUTION_REPORT_STATUS_FILL",
            "lots_executed": lots,
            "venue_order_id": key,
        }

        records.extend([{"Submit": intent}, {"Observe": state}])
        journal.write_text("\n".join(map(json.dumps, records)), encoding="utf-8")

    filled("BUY", 1)
    with pytest.raises(RuntimeError, match="has not completed"):
        retained(journal, "buy", False, 3, 2)
    filled("SELL", 1)

    for side, key in (("buy", "0"), ("sell", "2")):
        cycle["save"](tmp_path, f"{side}-native", {"fills": [{"venue_order": key}]})
    assert len(retained(journal, "buy", False, 3, 2)) == 2
    filled("BUY", 3)
    with pytest.raises(RuntimeError, match="existing journal"):
        retained(journal, "buy", False, 3, 2)
    assert len(retained(journal, "buy", True, 3, 2)) == 3
    assert len(retained(journal, "sell", False, 3, 2)) == 3
    with pytest.raises(RuntimeError, match="partial or mismatched"):
        retained(journal, "sell", False, 2, 2)
    filled("SELL", 3)
    assert len(retained(journal, "restart", False, 3, 2)) == 4
    records[-1]["Observe"]["lots_executed"] = 2
    journal.write_text("\n".join(map(json.dumps, records)), encoding="utf-8")
    with pytest.raises(RuntimeError, match="partial or mismatched"):
        retained(journal, "restart", False, 3, 2)
    records[1]["Observe"]["venue_order_id"] = "foreign"
    journal.write_text("\n".join(map(json.dumps, records)), encoding="utf-8")
    with pytest.raises(RuntimeError, match="differs from"):
        retained(journal, "restart", False, 3, 2)


def test_open_bond_checkpoint_replay_ignores_subsequent_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Preserve the original point in time when replaying an open account.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_class_live.py"))
    save = cycle["save"]
    save(tmp_path, "manifest", {"mapping": {"lot_size": 1}})
    save(tmp_path, "scenario", {"lots": 1})
    buy = {"venue_order": "buy", "quantity": "1", "fee": "0.12"}
    sell = {"venue_order": "sell", "quantity": "1", "fee": "0.13"}
    save(tmp_path, "buy-native", {"fills": [buy]})
    save(tmp_path, "sell-native", {"fills": [sell]})
    recover = cycle["_recovered_fills"]
    assert recover(tmp_path, "bond", 1, "reconcile", open_position=True) == [buy]
    assert recover(tmp_path, "bond", 1, "reconcile", open_position=False) == [buy, sell]


def test_sandbox_observe_completes_only_missing_evidence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Complete a timed-out snapshot without overwriting evidence.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_class_live.py"))
    save = cycle["save"]
    save(tmp_path, "account", {"accountId": "demo-42"})
    original = {"position": "3", "fills": [{"trade": "one"}]}
    save(tmp_path, "buy-native", original)
    save(tmp_path, "buy-orders", {"orders": []})
    requests = []

    class Reader:
        def read(self, service: str, method: str, body: dict) -> dict:
            assert service == "SandboxService"
            assert body["accountId"] == "demo-42"
            requests.append(method)
            return {"captured": True}

    capture = cycle["_capture_phase"]
    with pytest.raises(RuntimeError, match="differs"):
        capture(Reader(), tmp_path, "buy", {"position": "0"}, True)
    with pytest.raises(FileExistsError):
        capture(Reader(), tmp_path, "buy", original, False)
    assert not requests
    capture(Reader(), tmp_path, "buy", original, True)
    assert requests == [
        "GetSandboxPositions",
        "GetSandboxPortfolio",
        "GetSandboxWithdrawLimits",
        "GetSandboxOperationsByCursor",
    ]
    assert cycle["load"](tmp_path, "buy-orders") == {"orders": []}
    assert cycle["load"](tmp_path, "buy-native") == original


def test_sandbox_class_restart_observation_preserves_native_checkpoint(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Recover interrupted restart reads without treating a sale as a new fill.
    """
    from unittest.mock import Mock

    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_class_live.py"))
    main = cycle["main"]
    save = cycle["save"]
    save(tmp_path, "account", {"accountId": "demo-42"})
    save(tmp_path, "pg", {})
    token = tmp_path / "sandbox-token"
    token.write_text("test-token", encoding="utf-8")

    args = [
        "sandbox_class_live.py",
        "restart",
        str(tmp_path),
        "--token-file",
        str(token),
        "--postgres",
        str(tmp_path / "pg.json"),
        "--cycle",
        "3",
    ]

    monkeypatch.setattr(sys, "argv", [*args, "--observe"])
    node = Mock(return_value={"position": "1"})
    broker = Mock()
    broker.read.return_value = {"captured": True}
    audit = Mock()
    monkeypatch.setitem(main.__globals__, "run_live", node)
    monkeypatch.setitem(main.__globals__, "Sandbox", Mock(return_value=broker))
    monkeypatch.setitem(main.__globals__, "audit", audit)
    with pytest.raises(FileNotFoundError, match="saved native checkpoint"):
        main()
    node.assert_not_called()
    original = {"position": "0", "fills": []}
    save(tmp_path, "cycle-3-restart-native", original)
    save(tmp_path, "cycle-3-restart-orders", {"orders": []})
    with pytest.raises(RuntimeError, match="differs"):
        main()
    broker.read.assert_not_called()
    audit.assert_not_called()
    node.return_value = original
    main()
    assert node.call_args.args[3:5] == ("restart", False)
    assert node.call_args.kwargs["cycle"] == 3
    assert [call.args[1] for call in broker.read.call_args_list] == [
        "GetSandboxPositions",
        "GetSandboxPortfolio",
        "GetSandboxWithdrawLimits",
        "GetSandboxOperationsByCursor",
    ]
    assert cycle["load"](tmp_path, "cycle-3-restart-native") == original
    assert cycle["load"](tmp_path, "cycle-3-restart-orders") == {"orders": []}
    audit.assert_called_once_with(tmp_path, "restart", original, "cycle-3-restart", cycle=3)
    monkeypatch.setattr(sys, "argv", args)
    with pytest.raises(FileExistsError, match="phase already recorded"):
        main()


@pytest.mark.parametrize("method", ["PostSandboxOrder", "CancelSandboxOrder", "GetSandboxOrders"])
def test_sandbox_timeout_retries_only_observations(
    method: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Never resubmit a mutation after an ambiguous broker timeout.
    """
    module = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_reference_cycle.py"))
    monkeypatch.setattr(module["time"], "sleep", lambda _: None)
    calls = []

    class Transport:
        def call(self, path: str, _body: dict) -> dict:
            calls.append(path)
            if len(calls) == 1:
                raise module["URLError"](TimeoutError())
            return {"orders": []}

    read = module["Sandbox"].read

    if method.startswith("Get"):
        assert read(Transport(), "SandboxService", method, {}) == {"orders": []}
        assert len(calls) == 2
    else:
        with pytest.raises(module["URLError"]):
            read(Transport(), "SandboxService", method, {})
        assert len(calls) == 1


@pytest.mark.parametrize(
    ("issuer", "prefix"),
    [("TBANK_SANDBOX", "operation:"), ("TBANK_PRODUCTION", "")],
)
def test_variation_margin_from_reported_state(issuer: str, prefix: str) -> None:
    """
    Expose signed clearing without assigning account payments to a contract.
    """
    total = Money.from_str("100 RUB")
    wallet = AccountBalance(total, Money.from_str("0 RUB"), total)
    account = AccountId(f"{issuer}-demo")
    instrument = InstrumentId.from_str("SRH7-SPBFUT.MOEX")
    key = "tbank.lifecycle.v1"

    def state(info: dict, *, reported: bool = True) -> AccountState:
        return AccountState(
            account,
            AccountType.MARGIN,
            [wallet],
            [],
            reported,
            UUID4(),
            20,
            21,
            Currency.from_str("RUB"),
            info,
        )

    credit = {
        "amount_nanos": "10000000001",
        "closed_quantity": None,
        "instrument_id": None,
        "ts_event": 12,
        "type": "OPERATION_TYPE_ACCRUING_VARMARGIN",
    }

    debit = {
        **credit,
        "amount_nanos": "-9",
        "instrument_id": str(instrument),
        "ts_event": 13,
        "type": "OPERATION_TYPE_WRITING_OFF_VARMARGIN",
    }

    expiry = {
        **credit,
        "type": "OPERATION_TYPE_OPTION_EXPIRATION",
        "instrument_id": "SR280CM7-SPBOPT.MOEX",
        "closed_quantity": "1",
    }

    rows = {prefix + "z": credit, prefix + "a": debit, prefix + "o": expiry}
    read = TBankVariationMarginPosting.from_account_state
    event = state({key: rows})
    retained = MarginAccount(event, calculate_account_state=False).last_event
    assert retained is not None
    for snapshot in (event, retained, AccountState.from_dict(event.to_dict())):
        (expiration,) = TBankOptionExpirationPosting.from_account_state(snapshot)
        assert expiration.operation_id == "o"
        assert expiration.ts_event == 12
        assert expiration.contracts == 1
        assert expiration.amount_nanos == 10_000_000_001
        assert str(expiration.instrument_id) == expiry["instrument_id"]
        first, second = read(snapshot)
        assert (first.operation_id, first.instrument_id, first.amount_nanos) == (
            "a",
            instrument,
            -9,
        )
        assert (second.operation_id, second.instrument_id, second.amount_nanos) == (
            "z",
            None,
            10_000_000_001,
        )
        assert (first.ts_event, second.ts_event) == (13, 12)
        assert snapshot.balances[0].total == total

    assert read(state({key: {}})) == []
    with pytest.raises(RuntimeError):
        read(state({key: {prefix: credit}}))
    with pytest.raises(RuntimeError):
        read(state({key: {prefix + "o": expiry | {"closed_quantity": "0"}}}))
    with pytest.raises(RuntimeError):
        read(AccountState.from_dict(event.to_dict() | {"account_id": "OTHER-demo"}))
    with pytest.raises(RuntimeError):
        read(state({}))
    with pytest.raises(RuntimeError):
        read(state({key: rows}, reported=False))

    for change in (
        {"amount_nanos": "-1"},
        {"ts_event": 21},
        {"type": "unknown"},
        {"instrument_id": "OTHER.TEST"},
        {"closed_quantity": "1"},
    ):
        with pytest.raises(RuntimeError):
            read(state({key: {**rows, prefix + "z": credit | change}}))


def test_offline_journal_variation_margin_checks_cash_and_identity(tmp_path: Path) -> None:
    """
    Preserve account-wide clearing without assigning it to the contract.
    """
    path = tmp_path / "clearing.jsonl"
    instrument = InstrumentId.from_str("SRH7.MOEX")
    journal = TBankOrderJournal(path, "demo", production_instrument=instrument)
    header = {"version": 2, "environment": f"production:{instrument}", "account": "demo"}

    execution = {
        "operation_id": "buy",
        "instrument_id": str(instrument),
        "side": "BUY",
        "commission_nanos": 0,
        "trades": [{"id": "trade", "at": 4, "units": 1, "price_nanos": 1000000000}],
    }

    order = {"venue_order_id": "buy", "request_id": "req", "order_type": "LIMIT", "placed_at": 3}

    baseline = {
        "account": "demo",
        "opened_at": 1,
        "as_of": 10,
        "cash_nanos": 100,
        "positions": {str(instrument): "1"},
        "executions": [execution],
        "orders": {"buy": order},
        "contract_postings": {},
        "transfers": [{"operation_id": "deposit", "at": 2, "amount_nanos": 100}],
    }

    credit = {
        "amount_nanos": "11",
        "closed_quantity": None,
        "instrument_id": None,
        "ts_event": 12,
        "type": "OPERATION_TYPE_ACCRUING_VARMARGIN",
    }

    debit = {
        **credit,
        "amount_nanos": "-9",
        "instrument_id": str(instrument),
        "ts_event": 13,
        "type": "OPERATION_TYPE_WRITING_OFF_VARMARGIN",
    }

    update = {
        "account": "demo",
        "from": 10,
        "as_of": 20,
        "cash_nanos": 102,
        "postings": {"credit": credit, "debit": debit},
        "transfers": [],
    }

    def write(*changes: object) -> bytes:
        records = [{"Header": header}, {"RestSpotBaseline": baseline}]
        records.extend({"ContractCash": change} for change in changes)
        data = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in records).encode()
        path.write_bytes(data)
        return data

    write()
    assert journal.read_variation_margin() == []
    data = write(update)
    first, second = journal.read_variation_margin()
    assert isinstance(first, TBankVariationMarginPosting)
    assert (first.operation_id, first.instrument_id, first.ts_event, first.amount_nanos) == (
        "credit",
        None,
        12,
        11,
    )
    assert (second.operation_id, second.instrument_id, second.ts_event, second.amount_nanos) == (
        "debit",
        instrument,
        13,
        -9,
    )
    with pytest.raises(AttributeError):
        first.amount_nanos = 0
    assert path.read_bytes() == data
    write(update, update)
    with pytest.raises(RuntimeError, match="invalid contract cash update scope"):
        journal.read_variation_margin()
    write({**update, "cash_nanos": 101})
    with pytest.raises(RuntimeError, match="contract cash does not reconcile"):
        journal.read_variation_margin()
    credit["amount_nanos"] = "-11"
    write({**update, "cash_nanos": 80})
    with pytest.raises(RuntimeError, match="invalid contract clearing posting"):
        journal.read_variation_margin()


@pytest.mark.parametrize(("family", "cash"), [("future", 1_999_999_999), ("option", 999_999_999)])
def test_offline_journal_contract_cash_replay(tmp_path: Path, family: str, cash: int) -> None:
    """
    Charge the fee for both contracts and debit only the option premium.
    """
    path = tmp_path / "contract.jsonl"
    instrument = InstrumentId.from_str("CONTRACT.MOEX")
    journal = TBankOrderJournal(path, "demo", production_instrument=instrument)
    header = {"version": 2, "environment": f"production:{instrument}", "account": "demo"}

    contract = {
        "family": family,
        "uid": "contract",
        "position_uid": "position",
        "terms_id": "terms",
        "lot_size": 1,
        "increment": "1",
        "tick_value": "1",
        "requested_units": 1,
        "payment_nanos": -1_000_000_000,
        "fee_id": "fee",
    }

    execution = {
        "operation_id": "buy",
        "instrument_id": str(instrument),
        "side": "BUY",
        "commission_nanos": 1,
        "trades": [{"id": "trade", "at": 4, "units": 1, "price_nanos": 1_000_000_000}],
        "contract": contract,
    }

    order = {"venue_order_id": "buy", "request_id": "req", "order_type": "LIMIT", "placed_at": 3}

    baseline = {
        "account": "demo",
        "opened_at": 1,
        "as_of": 10,
        "cash_nanos": cash,
        "positions": {str(instrument): "1"},
        "executions": [execution],
        "orders": {"buy": order},
        "contract_postings": {},
        "transfers": [{"operation_id": "deposit", "at": 2, "amount_nanos": 2_000_000_000}],
    }

    def write(**changes: object) -> bytes:
        records = [{"Header": header}, {"RestSpotBaseline": {**baseline, **changes}}]
        data = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in records).encode()
        path.write_bytes(data)
        return data

    write()
    assert journal.read_variation_margin() == []
    data = write(cash_nanos=cash + 1)
    with pytest.raises(RuntimeError, match="contract cash differs"):
        journal.read_cash_transfers()
    assert path.read_bytes() == data
    data = write(positions={})
    with pytest.raises(RuntimeError, match="contract positions differ"):
        journal.read_variation_margin()
    assert path.read_bytes() == data

    # A flat round trip can still conceal a conflicting contract identity.
    sale = {
        **execution,
        "operation_id": "sell",
        "side": "SELL",
        "trades": [
            {"id": "exit", "at": 6, "units": 1, "price_nanos": 1_000_000_000},
        ],
    }

    sale_terms = {**contract, "payment_nanos": 1_000_000_000, "fee_id": "exit-fee"}
    exit_order = {**order, "venue_order_id": "sell", "request_id": "exit", "placed_at": 5}

    def round_trip(**terms: object) -> bytes:
        return write(
            cash_nanos=1_999_999_998,
            positions={},
            executions=[execution, {**sale, "contract": {**sale_terms, **terms}}],
            orders={"buy": order, "sell": exit_order},
        )

    round_trip()
    assert journal.read_variation_margin() == []

    for changes in [
        {"uid": "other"},
        {"position_uid": "other"},
        {"terms_id": "other"},
        {"increment": "0.5", "tick_value": "0.5"},
    ]:
        data = round_trip(**changes)
        with pytest.raises(RuntimeError, match="conflicting contract listing"):
            journal.read_cash_transfers()
        assert path.read_bytes() == data

    # Removing terms from just the sale would otherwise classify it as a
    # security, with a matching credit even for a futures contract.
    data = write(
        cash_nanos=cash + 999_999_999,
        positions={},
        executions=[execution, {key: value for key, value in sale.items() if key != "contract"}],
        orders={"buy": order, "sell": exit_order},
    )
    with pytest.raises(RuntimeError, match="conflicting contract listing"):
        journal.read_cash_transfers()
    assert path.read_bytes() == data


def test_offline_journal_cash_transfers_require_verified_history(tmp_path: Path) -> None:
    """
    Distinguish missing transfer evidence from a confirmed empty history.
    """
    path = tmp_path / "transfers.jsonl"
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    header = {"version": 2, "environment": f"production:{instrument}", "account": "demo"}
    journal = TBankOrderJournal(path, "demo", production_instrument=instrument)

    def write(**extra: object) -> bytes:
        baseline = {
            "account": "demo",
            "opened_at": 1,
            "as_of": 10,
            "cash_nanos": 0,
            "positions": {},
            "executions": [],
            "orders": {},
            **extra,
        }

        records = [{"Header": header}, {"RestSpotBaseline": baseline}]
        data = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in records).encode()
        path.write_bytes(data)
        return data

    legacy = write()
    with pytest.raises(RuntimeError, match="missing verified transfer history"):
        journal.read_cash_transfers()
    assert path.read_bytes() == legacy
    write(transfers=[])
    assert journal.read_cash_transfers() == []
    data = write(
        transfers=[
            {"operation_id": "deposit", "at": 4, "amount_nanos": 10_000_000_001},
            {"operation_id": "withdraw", "at": 9, "amount_nanos": -10_000_000_001},
        ],
    )
    deposit, withdrawal = journal.read_cash_transfers()
    assert isinstance(deposit, TBankCashTransferPosting)
    assert (deposit.operation_id, deposit.ts_event, deposit.amount_nanos) == (
        "deposit",
        4,
        10_000_000_001,
    )
    assert (withdrawal.operation_id, withdrawal.ts_event, withdrawal.amount_nanos) == (
        "withdraw",
        9,
        -10_000_000_001,
    )
    with pytest.raises(RuntimeError, match="journal scope/version mismatch"):
        TBankOrderJournal(path, "other", production_instrument=instrument).read_cash_transfers()
    with pytest.raises(ValueError, match="production journal"):
        TBankOrderJournal(path, "demo").read_cash_transfers()
    assert path.read_bytes() == data


def test_offline_journal_bond_coupons_preserve_issue_and_exact_income(tmp_path: Path) -> None:
    """
    Recover two coupons independently of the journal header instrument.
    """
    path = tmp_path / "coupons.jsonl"
    header_id = InstrumentId.from_str("SBER-TQBR.MOEX")
    header = {"version": 2, "environment": f"production:{header_id}", "account": "demo"}
    journal = TBankOrderJournal(path, "demo", production_instrument=header_id)
    first = InstrumentId.from_str("SU26243RMFS4-TQOB.MOEX")
    second = InstrumentId.from_str("SU29024RMFS5-TQOB.MOEX")

    fixed = {
        "operation_id": "a",
        "instrument_id": str(first),
        "at": 9,
        "amount_nanos": 10_000_000_001,
    }

    floating = {
        "operation_id": "b",
        "instrument_id": str(second),
        "at": 8,
        "amount_nanos": 20_000_000_002,
    }

    def write(rows: list[dict]) -> bytes:
        baseline = {
            "account": "demo",
            "opened_at": 1,
            "as_of": 10,
            "cash_nanos": 30_000_000_003,
            "positions": {},
            "executions": [],
            "orders": {},
            "bond_coupons": rows,
        }

        records = [{"Header": header}, {"RestSpotBaseline": baseline}]
        data = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in records).encode()
        path.write_bytes(data)
        return data

    data = write([fixed, floating])
    a, b = journal.read_bond_coupons()
    assert isinstance(a, TBankBondCouponPosting)
    assert (a.operation_id, a.instrument_id, a.ts_event, a.amount_nanos) == (
        "a",
        first,
        9,
        10_000_000_001,
    )
    assert (b.operation_id, b.instrument_id, b.ts_event, b.amount_nanos) == (
        "b",
        second,
        8,
        20_000_000_002,
    )
    assert journal.read_dividend_postings() == []
    with pytest.raises(RuntimeError, match="journal scope/version mismatch"):
        TBankOrderJournal(path, "demo", production_instrument=first).read_bond_coupons()
    with pytest.raises(ValueError, match="production journal"):
        TBankOrderJournal(path, "demo").read_bond_coupons()
    assert path.read_bytes() == data

    # Reopening after an income-only update must return the latest cut exactly once.
    updated = json.loads(data.splitlines()[1])["RestSpotBaseline"]
    updated["as_of"] = 12
    updated["cash_nanos"] += 1
    updated["bond_coupons"].append(fixed | {"operation_id": "c", "at": 11, "amount_nanos": 1})
    update = json.dumps({"RestSpotCouponCredit": updated}, separators=(",", ":"))
    path.write_bytes(data + update.encode() + b"\n")

    for _ in range(2):
        assert [row.operation_id for row in journal.read_bond_coupons()] == ["a", "b", "c"]

    for rows in [
        [floating, fixed],
        [fixed, fixed],
        [fixed | {"operation_id": " "}],
        [fixed | {"at": 11}],
        [fixed | {"amount_nanos": -1}],
    ]:
        data = write(rows)
        with pytest.raises(RuntimeError):
            journal.read_bond_coupons()
        assert path.read_bytes() == data


def test_offline_journal_dividends_preserve_signed_tax_and_account_scope(tmp_path: Path) -> None:
    """
    Read exact income from a version 2 journal without a token or a connection.
    """
    path = tmp_path / "dividends.jsonl"
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    header = {"version": 2, "environment": f"production:{instrument}", "account": "demo"}

    baseline = {
        "account": "demo",
        "opened_at": 1,
        "as_of": 10,
        "cash_nanos": 9_000_000_001,
        "positions": {},
        "executions": [],
        "orders": {},
        "dividends": [
            {
                "operation_id": "credit",
                "instrument_id": str(instrument),
                "at": 8,
                "amount_nanos": 10_000_000_001,
            },
            {"operation_id": "tax", "instrument_id": None, "at": 9, "amount_nanos": -1_000_000_000},
        ],
    }

    records = [{"Header": header}, {"RestSpotBaseline": baseline}]
    data = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in records).encode()
    path.write_bytes(data)
    journal = TBankOrderJournal(path, "demo", production_instrument=instrument)
    credit, tax = journal.read_dividend_postings()
    assert isinstance(credit, TBankDividendPosting)
    assert (credit.operation_id, credit.instrument_id, credit.ts_event) == ("credit", instrument, 8)
    assert credit.amount_nanos == 10_000_000_001
    assert (tax.operation_id, tax.instrument_id, tax.ts_event) == ("tax", None, 9)
    assert tax.amount_nanos == -1_000_000_000
    with pytest.raises(RuntimeError, match="journal scope/version mismatch"):
        TBankOrderJournal(path, "other", production_instrument=instrument).read_dividend_postings()
    with pytest.raises(ValueError, match="production journal"):
        TBankOrderJournal(path, "demo").read_dividend_postings()
    assert path.read_bytes() == data


@pytest.mark.parametrize(
    ("field", "source"),
    [
        ("direct_submission", "direct"),
        ("release_submission", "order_emulator"),
        (None, "unknown"),
    ],
)
def test_offline_order_submission_source_before_broker_reply(
    tmp_path: Path,
    field: str | None,
    source: str,
) -> None:
    """
    Distinguish an initialization UUID from a release before any broker observation.
    """
    path = tmp_path / "source.jsonl"
    journal = TBankOrderJournal(path, "demo")
    TBankSandboxExecutionClientConfig("demo", "test-token", path, [], "[]").create_journal()
    request = UUID4()
    cause = UUID4()
    event_id = UUID4()

    order = {
        "account": "demo",
        "request_id": str(request),
        "client_order_id": "BUY-1",
        "instrument": "SBER-TQBR.MOEX",
        "uid": "sber",
        "terms_id": "terms",
        "side": "BUY",
        "instruction": "LimitDay",
        "lots": 1,
        "lot_size": 10,
        "price_unit": "Currency",
        "native_price": "100.25",
        "price_precision": 2,
        "size_precision": 0,
        "price_nanos": 100_250_000_000,
        "prepared_at": 1,
    }

    if field is not None:
        order[field] = {
            "type": "OrderSubmitted",
            "trader_id": "TESTER-001",
            "strategy_id": "TEST-001",
            "instrument_id": order["instrument"],
            "client_order_id": order["client_order_id"],
            "account_id": "TBANK_SANDBOX-demo",
            "event_id": str(event_id),
            "ts_event": 2,
            "ts_init": 2,
            "causation_id": str(cause),
        }
    with path.open("ab") as stream:
        stream.write(json.dumps({"Submit": order}, separators=(",", ":")).encode() + b"\n")
    before = path.read_bytes()
    (row,) = journal.read_order_submissions()
    assert isinstance(row, TBankOrderSubmission)
    assert row.source == source
    assert row.initial_request_id == row.request_id == request
    assert row.pending_replacement_id is None
    assert row.order_list_id is None
    assert str(row.instrument_id) == order["instrument"]
    assert str(row.client_order_id) == order["client_order_id"]
    assert row.release_id == (cause if source == "order_emulator" else None)
    if field is None:
        assert row.submitted is None
    else:
        assert row.submitted is not None
        assert row.submitted.event_id == event_id
        assert row.submitted.causation_id == cause
    assert path.read_bytes() == before


def _partial_execution_records(path: Path, market: bool) -> tuple[str, Equity, dict, dict]:
    provider, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    saved = provider.snapshot_json()
    TBankSandboxExecutionClientConfig("demo", "test-token", path, [], "[]").create_journal()
    request = UUID4()

    order = {
        "account": "demo",
        "request_id": str(request),
        "client_order_id": "BUY-1",
        "instrument": "SBER-TQBR.MOEX",
        "uid": SHARE["uid"],
        "terms_id": json.loads(saved)["selection"]["terms"][0]["id"],
        "listing": {"position_uid": SHARE["positionUid"], "increment": "0.01"},
        "side": "BUY",
        "instruction": "LimitDay",
        "lots": 2,
        "lot_size": 10,
        "family": "share",
        "price_unit": "Currency",
        "native_price": "100.25",
        "price_precision": 2,
        "size_precision": 0,
        "price_nanos": 100_250_000_000,
        "prepared_at": 101,
    }

    if market:
        order.update(instruction="Market", native_price=None, price_nanos=None)

    observation = {
        "request_id": str(request),
        "venue_order_id": "venue",
        "status": "EXECUTION_REPORT_STATUS_PARTIALLYFILL",
        "lots_requested": 2,
        "lots_executed": 1,
        "actual_commission": None,
        "stages": [
            {
                "trade_id": "one",
                "lots": 1,
                "price": {"currency": "RUB", "amount_nanos": 100_250_000_000},
                "execution_at": 102,
            },
        ],
        "observed_at": 103,
        "order_date": 101,
    }

    return saved, equity, order, observation


def _private_trade_batch(order: dict, venue: str, trade_id: str) -> dict:
    return {
        "session": str(UUID4()),
        "ordinal": 1,
        "stream_id": "trades",
        "account": "demo",
        "venue_order_id": venue,
        "instrument_uid": order["uid"],
        "side": order["side"],
        "created_at": 103,
        "received_at": 104,
        "trades": [
            {
                "trade_id": trade_id,
                "quantity": 10,
                "quote_nanos": order["price_nanos"],
                "execution_at": 102,
            },
        ],
    }


@pytest.mark.parametrize("private_first", [False, True])
@pytest.mark.parametrize("sparse", [False, True])
def test_offline_journal_distinguishes_partial_trade_ids(
    tmp_path: Path,
    private_first: bool,
    sparse: bool,
) -> None:
    """
    Distinct fills require separate lots even when prices and timestamps agree.
    """
    path = tmp_path / "distinct.jsonl"
    _, _, order, partial = _partial_execution_records(path, market=False)
    order["lots"] = 3
    partial["lots_requested"] = 3
    batch = _private_trade_batch(order, partial["venue_order_id"], "two")
    facts = [{"Observe": partial}, {"PrivateTrades": batch}]
    if private_first:
        facts.reverse()

    if sparse:
        facts.append({"Observe": partial | {"stages": [], "observed_at": 105}})

    with path.open("ab") as stream:
        for record in [{"Submit": order}, *facts]:
            stream.write(json.dumps(record, separators=(",", ":")).encode() + b"\n")

    before = path.read_bytes()
    journal = TBankOrderJournal(path, "demo")
    with pytest.raises(RuntimeError, match="distinct trades exceed observed execution"):
        journal.read_order_status_reports(open_only=True)
    assert path.read_bytes() == before

    second = partial["stages"][0] | {"trade_id": "two"}
    confirmed = partial | {"lots_executed": 2, "stages": [second], "observed_at": 106}
    with path.open("ab") as stream:
        stream.write(json.dumps({"Observe": confirmed}, separators=(",", ":")).encode() + b"\n")

    (report,) = journal.read_order_status_reports(open_only=True)
    assert report.filled_qty == Quantity.from_int(20)


@pytest.mark.parametrize("filled", [False, True])
@pytest.mark.parametrize("same_id", [False, True])
def test_offline_journal_terminal_trade_identity(
    tmp_path: Path,
    filled: bool,
    same_id: bool,
) -> None:
    """
    Reject unrelated private executions even after the order leaves the book.
    """
    path = tmp_path / "terminal.jsonl"
    _, _, order, partial = _partial_execution_records(path, market=False)
    batch = _private_trade_batch(order, partial["venue_order_id"], "one" if same_id else "other")
    terminal = partial | {"status": "EXECUTION_REPORT_STATUS_CANCELLED", "observed_at": 105}
    if filled:
        terminal["status"] = "EXECUTION_REPORT_STATUS_FILL"
        terminal["lots_executed"] = 2
        terminal["stages"] = [partial["stages"][0] | {"trade_id": "two"}]
    else:
        terminal["stages"] = []

    with path.open("ab") as stream:
        for record in [
            {"Submit": order},
            {"Observe": partial},
            {"PrivateTrades": batch},
            {"Observe": terminal},
        ]:
            stream.write(json.dumps(record, separators=(",", ":")).encode() + b"\n")

    journal = TBankOrderJournal(path, "demo")
    if same_id:
        (report,) = journal.read_order_status_reports()
        assert report.filled_qty == Quantity.from_int(20 if filled else 10)
    else:
        with pytest.raises(RuntimeError, match="distinct trades exceed observed execution"):
            journal.read_order_status_reports()


@pytest.mark.parametrize("filled", [False, True])
def test_offline_journal_late_production_trades(tmp_path: Path, filled: bool) -> None:
    """
    Recover both final commissions when the stream started after the first trade.
    """
    path = tmp_path / "settled.jsonl"
    saved, equity, order, partial = _partial_execution_records(path, market=False)
    if not filled:
        order["lots"] = 3
        partial["lots_requested"] = 3

    header = {"version": 2, "environment": f"production:{equity.id}", "account": "demo"}
    deposit = 5_000_000_000_000

    baseline = {
        "account": "demo",
        "opened_at": 1,
        "as_of": 10,
        "cash_nanos": deposit,
        "positions": {},
        "executions": [],
        "orders": {},
        "transfers": [{"operation_id": "deposit", "at": 2, "amount_nanos": deposit}],
    }

    batch = _private_trade_batch(order, "venue", "two")
    first = partial["stages"][0]
    second = first | {"trade_id": "two"}
    terminal = partial | {
        "status": "EXECUTION_REPORT_STATUS_FILL" if filled else "EXECUTION_REPORT_STATUS_CANCELLED",
        "lots_executed": 2,
        "actual_commission": {"currency": "RUB", "amount_nanos": 1_000_000_000},
        "stages": [second],
        "observed_at": 105,
    }

    matched = {
        "operation_id": "venue",
        "costs": [
            {"stage": stage, "commission": {"currency": "RUB", "amount_nanos": 500_000_000}}
            for stage in [first, second]
        ],
    }

    records = [
        {"Header": header},
        {"RestSpotBaseline": baseline},
        {"Submit": order},
        {"Observe": partial},
        {"PrivateTrades": batch},
        {"Observe": terminal},
    ]

    with path.open("wb") as stream:
        for record in records:
            stream.write(json.dumps(record, separators=(",", ":")).encode() + b"\n")

    with pytest.raises(RuntimeError, match="private trades lack matched costs"):
        TBankOrderJournal(path, "demo", production_instrument=equity.id).read_fill_reports()

    costs = {"Costs": {"request_id": order["request_id"], "matched": matched}}
    with path.open("ab") as stream:
        stream.write(json.dumps(costs, separators=(",", ":")).encode() + b"\n")

    before = path.read_bytes()
    provider = TBankInstrumentProvider.from_snapshot_json(saved)

    for _ in range(2):
        journal = TBankOrderJournal(path, "demo", production_instrument=equity.id)
        reports = journal.read_fill_reports()
        facts = journal.read_execution_facts(provider, equity.id)
        for rows in (reports, facts):
            assert sorted((str(row.trade_id), str(row.commission)) for row in rows) == [
                ("one", "0.50 RUB"),
                ("two", "0.50 RUB"),
            ]
        assert path.read_bytes() == before


@pytest.mark.parametrize("private", [False, True])
def test_offline_journal_delivery_nominal(tmp_path: Path, private: bool) -> None:
    """
    Recover both deliveries at the native quote and reject a changed nominal.
    """
    path = tmp_path / "delivery.jsonl"
    row = currency_listing("kzt", 100)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["currency", row]]), 100)
    instrument = provider.mappings[0][0]
    pair = provider.load_reference(instrument, json.dumps({"instrument": row}), 100)
    terms = json.loads(provider.snapshot_json())["selection"]["terms"][0]
    header = {"version": 2, "environment": f"production:{instrument}", "account": "demo"}
    deposit = 5_000_000_000_000

    baseline = {
        "account": "demo",
        "opened_at": 1,
        "as_of": 10,
        "cash_nanos": deposit,
        "positions": {},
        "executions": [],
        "orders": {},
        "transfers": [{"operation_id": "deposit", "at": 2, "amount_nanos": deposit}],
    }

    request = str(UUID4())

    order = {
        "account": "demo",
        "request_id": request,
        "client_order_id": "BUY-1",
        "instrument": str(instrument),
        "uid": row["uid"],
        "terms_id": terms["id"],
        "listing": {"position_uid": row["positionUid"], "increment": "0.0025"},
        "side": "BUY",
        "instruction": "LimitFok",
        "lots": 2,
        "lot_size": row["lot"],
        "family": "currency",
        "price_unit": "Currency",
        "native_price": "100.25",
        "price_precision": pair.price_precision,
        "size_precision": pair.size_precision,
        "price_nanos": 1_002_500_000,
        "prepared_at": 101,
        "production_delivery_nominal": "100",
        "direct_submission": {
            "type": "OrderSubmitted",
            "trader_id": "TESTER-001",
            "strategy_id": "TEST-001",
            "instrument_id": str(instrument),
            "client_order_id": "BUY-1",
            "account_id": "TBANK_PRODUCTION-demo",
            "event_id": str(UUID4()),
            "ts_event": 101,
            "ts_init": 101,
            "causation_id": str(UUID4()),
        },
    }

    stages = [
        {
            "trade_id": trade,
            "lots": 1,
            "price": {"currency": "RUB", "amount_nanos": order["price_nanos"]},
            "execution_at": 102,
        }
        for trade in ("one", "two")
    ]

    terminal = {
        "request_id": request,
        "venue_order_id": "venue",
        "status": "EXECUTION_REPORT_STATUS_FILL",
        "lots_requested": 2,
        "lots_executed": 2,
        "actual_commission": {"currency": "RUB", "amount_nanos": 1_000_000_000},
        "stages": stages,
        "observed_at": 105,
        "order_date": 101,
    }

    matched = {
        "operation_id": "venue",
        "costs": [
            {"stage": stage, "commission": {"currency": "RUB", "amount_nanos": 500_000_000}}
            for stage in stages
        ],
    }

    records = [{"Header": header}, {"RestSpotBaseline": baseline}, {"Submit": order}]
    if private:
        batch = _private_trade_batch(order, "venue", "two")
        batch["trades"][0]["quantity"] = row["lot"]
        records.append({"PrivateTrades": batch})
    records.extend([{"Observe": terminal}, {"Costs": {"request_id": request, "matched": matched}}])
    data = "".join(json.dumps(record, separators=(",", ":")) + "\n" for record in records).encode()
    path.write_bytes(data)
    journal = TBankOrderJournal(path, "demo", production_instrument=instrument)
    for result in (journal.read_execution_facts(provider), journal.read_fill_reports()):
        assert sorted(str(fill.trade_id) for fill in result) == ["one", "two"]
        for fill in result:
            assert fill.last_px == Price.from_str("100.25")
            assert fill.last_qty == Quantity.from_int(row["lot"])
            assert str(fill.commission) == "0.50 RUB"
    changed = currency_listing("kzt", 1)
    other = TBankInstrumentProvider.from_listings(json.dumps([["currency", changed]]), 100)
    with pytest.raises(RuntimeError, match="retained delivery nominal mismatch"):
        journal.read_execution_facts(other)
    assert path.read_bytes() == data


@pytest.mark.parametrize("open_only", [False, True])
def test_offline_journal_waits_for_private_trade_ownership(tmp_path: Path, open_only: bool) -> None:
    """
    Refuse empty inventory until the venue order is linked to a local request.
    """
    path = tmp_path / "unbound.jsonl"
    _, equity, order, partial = _partial_execution_records(path, market=False)
    batch = _private_trade_batch(order, partial["venue_order_id"], "one")
    with path.open("ab") as stream:
        stream.write(json.dumps({"PrivateTrades": batch}, separators=(",", ":")).encode() + b"\n")

    before = path.read_bytes()
    journal = TBankOrderJournal(path, "demo")
    with pytest.raises(RuntimeError, match="unresolved private trade inventory"):
        journal.read_order_status_reports(open_only=open_only)
    assert path.read_bytes() == before

    with path.open("ab") as stream:
        for record in [{"Submit": order}, {"Observe": partial}]:
            stream.write(json.dumps(record, separators=(",", ":")).encode() + b"\n")

    (status,) = journal.read_order_status_reports(instrument_id=equity.id, open_only=open_only)
    assert status.filled_qty == Quantity.from_int(10)


def test_offline_journal_waits_for_status_after_private_trade(tmp_path: Path) -> None:
    """
    Refuse stale open reports until the broker confirms the privately observed fill.
    """
    path = tmp_path / "lagging.jsonl"
    _, equity, order, partial = _partial_execution_records(path, market=False)
    initial = partial | {
        "status": "EXECUTION_REPORT_STATUS_NEW",
        "lots_executed": 0,
        "stages": [],
    }

    batch = _private_trade_batch(order, partial["venue_order_id"], "one")
    with path.open("ab") as stream:
        for record in [{"Submit": order}, {"Observe": initial}, {"PrivateTrades": batch}]:
            stream.write(json.dumps(record, separators=(",", ":")).encode() + b"\n")

    before = path.read_bytes()
    for _ in range(2):
        journal = TBankOrderJournal(path, "demo")
        with pytest.raises(RuntimeError, match="order observation lags private trades"):
            journal.read_order_status_reports(instrument_id=equity.id, open_only=True)
    assert path.read_bytes() == before

    with path.open("ab") as stream:
        record = {"Observe": partial | {"observed_at": 105}}
        stream.write(json.dumps(record, separators=(",", ":")).encode() + b"\n")

    (report,) = journal.read_order_status_reports(open_only=True)
    assert report.filled_qty == Quantity.from_int(10)


@pytest.mark.parametrize("market", [False, True])
def test_offline_journal_partial_execution_from_saved_catalog(tmp_path: Path, market: bool) -> None:
    """
    Recover exact native quantities without inventing a final commission.
    """
    path = tmp_path / "partial.jsonl"
    saved, equity, order, observation = _partial_execution_records(path, market)
    with path.open("ab") as stream:
        for record in [{"Submit": order}, {"Observe": observation}]:
            stream.write(json.dumps(record, separators=(",", ":")).encode() + b"\n")

    before = path.read_bytes()
    journal = TBankOrderJournal(path, "demo")
    restored = TBankInstrumentProvider.from_snapshot_json(saved)
    (fact,) = journal.read_execution_facts(restored, equity.id, start_ns=102, end_ns=102)
    assert str(fact.last_qty) == "10"
    assert str(fact.last_px) == "100.25"
    assert fact.commission is None
    assert (
        journal.read_execution_facts(restored, venue_order_id=fact.venue_order_id, start_ns=103)
        == []
    )
    with pytest.raises(RuntimeError):
        journal.read_fill_reports()
    changed, _ = TBankInstrumentProvider.from_shares(
        json.dumps([{**SHARE, "lot": 1}]),
        100,
    )
    with pytest.raises(RuntimeError, match="retained order does not match provider contract"):
        journal.read_execution_facts(changed, start_ns=103)
    assert path.read_bytes() == before


def test_offline_journal_queries_require_no_credentials(tmp_path: Path) -> None:
    """
    Query a closed journal without a token and reject mismatched or truncated records.
    """
    path = tmp_path / "offline.jsonl"
    journal = TBankOrderJournal(path, "demo-42")
    with pytest.raises(RuntimeError):
        journal.read_order_status_reports()
    assert not path.exists()
    TBankSandboxExecutionClientConfig("demo-42", "test-token", path, [], "[]").create_journal()
    original = path.read_bytes()
    mode = path.stat().st_mode
    path.chmod(0o400)
    try:
        assert journal.read_order_status_reports() == []
        assert journal.read_order_status_reports(open_only=True) == []
        assert journal.read_fill_reports() == []
        assert journal.read_order_submissions() == []
        with pytest.raises(RuntimeError, match="journal scope/version mismatch"):
            TBankOrderJournal(path, "other").read_order_submissions()
        assert json.loads(journal.read_derivative_admissions_json()) == []
        with pytest.raises(RuntimeError, match="journal scope/version mismatch"):
            TBankOrderJournal(path, "other").read_derivative_admissions_json()
        with pytest.raises(RuntimeError, match="invalid retained order query"):
            journal.read_order_status_reports(start_ns=20, end_ns=10)
        with pytest.raises(RuntimeError, match="invalid T-Bank fill query"):
            journal.read_fill_reports(start_ns=20, end_ns=10)
        with pytest.raises(RuntimeError, match="journal scope/version mismatch"):
            TBankOrderJournal(path, "other").read_order_status_reports()
        with pytest.raises(RuntimeError, match="journal scope/version mismatch"):
            TBankOrderJournal(
                path,
                "demo-42",
                production_instrument=InstrumentId.from_str("SBER-TQBR.MOEX"),
            ).read_fill_reports()
        assert path.read_bytes() == original
    finally:
        path.chmod(mode)
    path.write_bytes(original[:-1])
    with pytest.raises(RuntimeError, match="truncated journal tail"):
        journal.read_order_status_reports()
    with pytest.raises(RuntimeError, match="truncated journal tail"):
        journal.read_derivative_admissions_json()
    with pytest.raises(RuntimeError, match="truncated journal tail"):
        journal.read_order_submissions()
    assert path.read_bytes() == original[:-1]


def test_offline_order_reports_require_a_valid_matching_journal(tmp_path: Path) -> None:
    """
    Read a sandbox journal without network access and reject mismatched scopes.
    """
    path = tmp_path / "orders.jsonl"
    config = TBankSandboxExecutionClientConfig("demo-42", "test-token", path, [], "[]")
    with pytest.raises(RuntimeError):
        config.retained_order_status_reports()
    assert not path.exists()
    config.create_journal()
    original = path.read_bytes()
    with pytest.raises(RuntimeError, match="verified opening history missing"):
        config.retained_order_status_reports(include_opening=True)
    with pytest.raises(RuntimeError, match="verified opening history missing"):
        config.retained_opening_order_coverage()
    with pytest.raises(RuntimeError, match="invalid retained order query"):
        config.retained_opening_order_coverage(start_ns=20, end_ns=10)
    assert config.retained_order_status_reports(open_only=True, include_opening=True) == []
    assert config.retained_order_status_reports() == []
    assert config.retained_fill_reports() == []
    with pytest.raises(RuntimeError, match="verified opening history missing"):
        config.retained_fill_reports(include_opening=True)
    with pytest.raises(RuntimeError, match="invalid T-Bank fill query"):
        config.retained_fill_reports(start_ns=20, end_ns=10)
    assert config.retained_order_status_reports(open_only=True) == []
    with pytest.raises(RuntimeError, match="invalid retained order query"):
        config.retained_order_status_reports(start_ns=20, end_ns=10)
    foreign = InstrumentId.from_str("OTHER.MOEX")
    with pytest.raises(RuntimeError, match="outside configured instrument scope"):
        config.retained_order_status_reports(foreign, open_only=True)
    with pytest.raises(RuntimeError, match="outside configured instrument scope"):
        config.retained_fill_reports(foreign)
    other = TBankSandboxExecutionClientConfig("demo-43", "test-token", path, [], "[]")
    with pytest.raises(RuntimeError):
        other.retained_order_status_reports()
    with pytest.raises(RuntimeError):
        other.retained_fill_reports()
    assert path.read_bytes() == original


@pytest.mark.asyncio
async def test_opening_fills_require_verified_instruments_before_io(tmp_path: Path) -> None:
    """
    Reject an empty sandbox inventory before contacting the broker or opening a journal.
    """
    path = tmp_path / "opening.jsonl"
    config = TBankSandboxExecutionClientConfig("demo", "test-token", path, [], "[]")
    with pytest.raises(RuntimeError, match="missing verified sandbox instrument"):
        await config.refresh_delivery_state(ClientId("TBANK_SANDBOX_EXECUTION"))
    with pytest.raises(RuntimeError, match="missing verified sandbox instrument"):
        await config.refresh_settled_fills()
    with pytest.raises(RuntimeError, match="verified sandbox shares or funds"):
        await config.reconcile_opening_fills()
    assert not path.exists()


@pytest.mark.asyncio
async def test_sandbox_commission_audit_requires_retained_order(tmp_path: Path) -> None:
    """
    Reject missing evidence locally and preserve the original journal.
    """
    path = tmp_path / "sandbox.jsonl"
    config = TBankSandboxExecutionClientConfig("demo", "test-token", path, [], "[]")
    config.create_journal()
    original = path.read_bytes()
    client_id = ClientId("TBANK_SANDBOX_EXECUTION")
    assert TBankOrderJournal(path, "demo").read_sandbox_fee_correction(client_id) is None
    with pytest.raises(RuntimeError, match="scope/version mismatch"):
        TBankOrderJournal(path, "other").read_sandbox_fee_correction(client_id)

    production = TBankOrderJournal(
        path,
        "demo",
        production_instrument=InstrumentId.from_str("SBER-TQBR.MOEX"),
    )

    with pytest.raises(ValueError, match="requires a sandbox journal"):
        production.read_sandbox_fee_correction(client_id)
    with pytest.raises(RuntimeError, match="no quarantined execution"):
        await config.audit_order_commission()
    with pytest.raises(RuntimeError, match="no quarantined execution"):
        await config.refresh_fee_correction(client_id)
    with pytest.raises(RuntimeError, match="unknown sandbox client order"):
        await config.audit_order_commission(ClientOrderId("UNKNOWN"))
    with pytest.raises(RuntimeError, match="missing sandbox opening history"):
        await config.audit_cash_balance()
    assert path.read_bytes() == original


@pytest.mark.asyncio
async def test_opening_order_requires_retained_identity_before_io(tmp_path: Path) -> None:
    """
    Reject missing and unknown identities without issuing a broker request.
    """
    path = tmp_path / "opening.jsonl"
    config = TBankSandboxExecutionClientConfig("demo", "test-token", path, [], "[]")
    config.create_journal()
    original = path.read_bytes()
    with pytest.raises(RuntimeError, match="explicit opening order identity"):
        await config.opening_order_status_report()
    with pytest.raises(RuntimeError, match="not in verified opening history"):
        await config.opening_order_status_report(client_order_id=ClientOrderId("unknown"))
    assert path.read_bytes() == original


@pytest.mark.asyncio
async def test_opening_order_batch_requires_valid_bounds_and_baseline(tmp_path: Path) -> None:
    """
    Reject invalid windows and missing opening evidence before broker access.
    """
    path = tmp_path / "opening.jsonl"
    config = TBankSandboxExecutionClientConfig("demo", "test-token", path, [], "[]")
    config.create_journal()
    original = path.read_bytes()
    with pytest.raises(RuntimeError, match="invalid retained order query"):
        await config.opening_order_status_reports(start_ns=20, end_ns=10)
    with pytest.raises(RuntimeError, match="verified opening history missing"):
        await config.opening_order_status_reports()
    assert config.retained_order_status_reports() == []
    assert path.read_bytes() == original


def _structured_note_issue() -> dict:
    return {
        "uid": "note",
        "positionUid": "position",
        "ticker": "TEST",
        "classCode": "OCBR",
        "figi": "reference",
        "isin": "ISIN",
        "name": "Note",
        "realExchange": "REAL_EXCHANGE_OTC",
        "exchange": "MOEX_STCKS",
        "type": "non_deliverable",
        "issueKind": "non_documentary",
        "currency": "rub",
        "nominal": {"currency": "rub", "units": "1000", "nano": 1},
        "lot": 1,
        "placementDate": "2025-01-01T00:00:00Z",
        "initialPriceFixingDate": "2025-01-02T00:00:00Z",
        "maturityDate": "2030-01-01T00:00:00Z",
        "safetyBarrier": {"units": "95"},
        "observationPrinciple": "OBSERVATION_PRINCIPLE_SINGLE_BASIC_ASSET_PERFORMANCE",
        "observationFrequency": "",
        "logicPortfolio": "LOGIC_PORTFOLIO_CORRELATION",
        "couponPeriodBase": "A/365",
        "couponSavingFlag": True,
        "forQualInvestorFlag": True,
        "basicAssets": [{"uid": "asset", "type": "ASSET_TYPE_INDEX", "initialPrice": {"nano": 1}}],
        "yield": [{"type": "YIELD_TYPE_PARTICIPATION", "value": {"units": "20", "nano": 1}}],
        "requiredTests": ["structured_income_bonds"],
        "apiTradeAvailableFlag": False,
        "buyAvailableFlag": False,
        "sellAvailableFlag": False,
        "tradingStatus": "SECURITY_TRADING_STATUS_NOT_AVAILABLE_FOR_TRADING",
    }


def test_structured_note_catalog_keeps_exact_terms_and_venue() -> None:
    """
    Preserve off-exchange listings without inventing a tradable price increment.
    """
    issue = _structured_note_issue()
    (row,) = TBankStructuredNote.from_catalog_json(json.dumps({"instruments": [issue]}))
    assert row.real_exchange == "REAL_EXCHANGE_OTC"
    assert row.exchange == "MOEX_STCKS"
    assert row.currency == "RUB"
    assert row.nominal == "1000.000000001"
    assert row.price_increment is None
    assert row.basic_assets == [("asset", "ASSET_TYPE_INDEX", "0.000000001")]
    assert row.yields == [("YIELD_TYPE_PARTICIPATION", "20.000000001")]
    assert row.placement_ns < row.initial_fixing_ns < row.maturity_ns
    assert Decimal(row.safety_barrier_percent) == 95
    assert row.qualified_only
    assert row.coupon_saving
    assert not row.api_trade_available
    assert row.required_tests == ["structured_income_bonds"]
    with pytest.raises(ValueError, match="duplicate structured note UID"):
        TBankStructuredNote.from_catalog_json(json.dumps({"instruments": [issue, issue]}))


@pytest.mark.asyncio
async def test_structured_note_catalog_rejects_malformed_uid_before_io() -> None:
    """
    Validate the reference identifier before the direct broker lookup.
    """
    history = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(RuntimeError, match="invalid instrument"):
        await history.structured_note_by_uid("../note")


def test_structured_note_prices_require_visible_terms_and_correct_source() -> None:
    """
    Expose native closes and last prices only for the corresponding observations.
    """
    issue = _structured_note_issue()
    issue["minPriceIncrement"] = {"nano": 10_000_000}
    (note,) = TBankStructuredNote.from_catalog_json(json.dumps({"instruments": [issue]}))
    event = note.placement_ns
    assert event is not None

    row = {
        "instrumentUid": "note",
        "classCode": "OCBR",
        "ticker": "TEST",
        "figi": "reference",
        "price": {"units": "95", "nano": 10_000_000},
        "time": issue["placementDate"],
    }

    (close,) = TBankStructuredNotePrice.from_response_json(
        [note],
        "close",
        json.dumps({"closePrices": [row]}),
        event + 2,
    )
    assert close.uid == note.uid
    assert close.instrument_id == note.instrument_id
    assert str(close.instrument_id) == "note.TBANK_NOTE"
    assert close.source == "close"
    assert close.ts_event == event
    assert close.received_at_ns == event + 2
    assert Decimal(close.reported_price) == Decimal("95.01")
    assert close.session_close(event + 3, 3) == InstrumentClose(
        note.instrument_id,
        Price.from_str("95.01"),
        InstrumentCloseType.END_OF_SESSION,
        event,
        event + 2,
    )
    with pytest.raises(ValueError, match="stale or unseen"):
        close.session_close(event + 4, 3)
    with pytest.raises(ValueError, match="expected structured note last price"):
        close.last_price(event + 3, 3)

    row["lastPriceType"] = "LAST_PRICE_EXCHANGE"
    (last,) = TBankStructuredNotePrice.from_response_json(
        [note],
        "last",
        json.dumps({"lastPrices": [row]}),
        event + 2,
    )
    assert last.last_price(event + 3, 3) == (Price.from_str("95.01"), event, event + 2)
    with pytest.raises(ValueError, match="expected structured note close"):
        last.session_close(event + 3, 3)


@pytest.mark.asyncio
async def test_structured_note_prices_reject_bad_selections_before_io() -> None:
    """
    Validate the source and reject repeated listing UIDs before network reads.
    """
    history = TBankHistoryClient("sandbox", "test-token")
    (note,) = TBankStructuredNote.from_catalog_json(
        json.dumps({"instruments": [_structured_note_issue()]}),
    )
    with pytest.raises(ValueError, match="expected last or close"):
        history.structured_note_prices([note], "other")
    with pytest.raises(RuntimeError, match="empty structured note"):
        await history.structured_note_prices([], "close")
    with pytest.raises(RuntimeError, match="duplicate structured note"):
        await history.structured_note_prices([note, note], "last")


def test_structured_note_valuation_reaches_native_bond_and_portfolio() -> None:
    """
    Verify debt terms and accrual before creating a native bond.
    """
    issue = _structured_note_issue() | {
        "isin": "XS1234567890",
        "nominal": {"currency": "rub", "units": "1000"},
        "minPriceIncrement": {"nano": 10_000_000},
    }
    (note,) = TBankStructuredNote.from_catalog_json(json.dumps({"instruments": [issue]}))
    event = note.placement_ns
    assert event is not None
    at = event + 5

    row = {
        "instrumentUid": note.uid,
        "ticker": note.ticker,
        "classCode": note.class_code,
        "figi": note.figi,
        "price": {"units": "95", "nano": 10_000_000},
        "time": issue["placementDate"],
    }

    (snapshot,) = TBankStructuredNotePrice.from_response_json(
        [note],
        "close",
        json.dumps({"closePrices": [row]}),
        at,
    )

    terms = {
        "id": "debt",
        "instrument": str(note.instrument_id),
        "effective_from": event,
        "effective_to": note.maturity_ns,
        "available_at": event,
        "source_sha256": "a" * 64,
        "money": {
            "currency": "RUB",
            "lot_size": "1",
            "quantity_increment": "1",
            "price_increment": "0.01",
            "margin": {},
            "quotation": {"CleanPercent": {"nominal": "1000", "nominal_currency": "RUB"}},
        },
    }

    quote = {
        "instrument": str(note.instrument_id),
        "terms_id": "debt",
        "trade_at": at,
        "settlement_at": at + 1,
        "available_at": at,
        "accrual_source_sha256": "b" * 64,
        "clean_percent": "95.01",
        "accrued_per_bond": "0.25",
    }

    book = json.dumps([terms])
    currency, clean = snapshot.valuation_nanos(book, Decimal(2), at, 5)
    assert str(currency) == "RUB"
    assert clean == 1_900_200_000_000
    item = snapshot.bond_mark(book, json.dumps(quote), at, 5)
    assert item.id == note.instrument_id
    assert item.consideration_nanos(book, json.dumps(quote), Decimal(2)) == (
        clean,
        500_000_000,
        1_900_700_000_000,
    )
    with pytest.raises(ValueError, match="settlement quote mismatch"):
        snapshot.bond_mark(book, json.dumps(quote | {"clean_percent": "98"}), at, 5)
    with pytest.raises(ValueError, match="nominal mismatch"):
        snapshot.valuation_nanos(book.replace('"1000"', '"999"'), Decimal(2), at, 5)
    with pytest.raises(ValueError, match="missing published terms"):
        snapshot.valuation_nanos("[]", Decimal(2), at, 5)

    seen = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(item.id)

        def on_quote(self, _event: QuoteTick) -> None:
            seen.append(self.portfolio.bond_clean_price(item.id, PriceType.BID, 5))

    bid = Price.from_str("95.01")
    size = Quantity.from_int(1)
    tick = QuoteTick(item.id, bid, Price.from_str("95.02"), size, size, at + 1, at + 2)
    engine = _bond_observation_engine(item)
    try:
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data([tick])
        engine.run()
        assert seen == [bid]
    finally:
        engine.dispose()


def test_dfa_catalog_replay_and_data_config() -> None:
    """
    Preserve exact DFA terms and reject missing ticks or mismatched identifiers.
    """
    issue = {
        "ticker": "NDM_TEST-07.28",
        "uid": "issue-1",
        "positionUid": "position-1",
        "name": "Issue",
        "type": "credit_portfolio_dfa",
        "classCode": "DFA",
        "maturityDate": "2028-07-01T00:00:00Z",
        "currency": "RUB",
        "lot": 1,
        "minPriceIncrement": {"units": "0", "nano": 10_000_000},
        "nominal": {"currency": "rub", "units": "1000", "nano": 1},
        "apiTradeAvailableFlag": False,
    }

    (row,) = TBankDfa.from_catalog_json(json.dumps({"instruments": [issue]}))
    assert str(row.instrument_id) == "NDM_TEST-07.28-DFA.TBANK_DFA"
    assert row.name == "Issue"
    assert row.position_uid == "position-1"
    assert row.kind == "credit_portfolio_dfa"
    assert row.maturity_ns == 1_846_022_400_000_000_000
    assert row.nominal_rub == "1000.000000001"
    assert row.price_increment == "0.01"
    assert row.lot_size == 1
    assert not row.api_trade_available
    bars = BarType.from_str(f"{row.instrument_id}-1-MINUTE-LAST-EXTERNAL")
    mapping, uid = row.bar_mapping(bars)
    assert uid == row.uid == "issue-1"
    client = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(ValueError, match="invalid instrument"):
        client.trading_status("invalid/uid", mapping)
    with pytest.raises(ValueError, match="invalid instrument"):
        client.trading_statuses([(mapping, "invalid/uid")])
    with pytest.raises(ValueError, match="duplicate snapshot"):
        client.trading_statuses([(mapping, uid), (mapping, "other-uid")])
    with pytest.raises(ValueError, match="1 to 16"):
        client.trading_statuses([])
    with pytest.raises(ValueError, match="duplicate snapshot"):
        client.last_prices([(mapping, uid), (mapping, uid)])
    with pytest.raises(ValueError, match="1 to 16"):
        client.last_prices([(mapping, uid)] * 17)
    assert TBankDataClientConfig([(mapping, uid)], "sandbox", "test-token")
    with pytest.raises(ValueError, match="instrument mismatch"):
        row.bar_mapping(BarType.from_str("NDM_TEST-07.28-DFA.MOEX-1-MINUTE-LAST-EXTERNAL"))

    issue["nominal"] = {"currency": "", "units": "0", "nano": 0}
    issue["minPriceIncrement"] = {"units": "0", "nano": 0}
    (unknown,) = TBankDfa.from_catalog_json(json.dumps({"instruments": [issue]}))
    assert unknown.nominal_rub is None
    assert unknown.price_increment is None
    with pytest.raises(ValueError, match="unknown DFA price increment"):
        unknown.bar_mapping(bars)


@pytest.mark.skipif(sys.platform == "win32", reason="T-Bank disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize("source", [None, "CANDLE_SOURCE_UNSPECIFIED", "CANDLE_SOURCE_EXCHANGE"])
async def test_dfa_offline_candle_source(tmp_path: Path, source: str | None) -> None:
    """
    Reject unverified DFA observations before publishing to the native history cache.
    """
    instrument = "NDM_TEST-07.28-DFA.TBANK_DFA"
    archive, digest, request, _, _ = _candle_archive(
        instrument=instrument,
        uid="dfa-uid",
        lot="1",
        source=source,
    )

    if source != "CANDLE_SOURCE_EXCHANGE":
        with pytest.raises(ValueError, match="exchange candle source"):
            TBankCandleHistory.from_archive(archive, digest, **request)
        return

    history = TBankCandleHistory.from_archive(archive, digest, **request)
    assert history.publish_to_cache(tmp_path) == digest

    config = TBankDataClientConfig(
        [(history.mapping, history.instrument_id)],
        "sandbox",
        "test-token",
        cache_directory=tmp_path,
        offline=True,
    )

    received, failure = await _request_cached_bars(
        config,
        history.start,
        history.end,
        1,
        instrument,
    )
    assert failure is None
    assert received == history.replay()
    assert len(received) == 1


@pytest.mark.parametrize("kind", ["bond", "currency", "metal", "future", "option"])
def test_sandbox_class_cycle_instructions(
    kind: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Preserve IOC by default and bind the chosen instruction to the recorded cycle.
    """
    from unittest.mock import Mock

    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_class_live.py"))
    assert cycle["_time_in_force"](kind, "IOC") == TimeInForce.IOC
    with pytest.raises(ValueError, match="time in force"):
        cycle["_time_in_force"](kind, "GTC")

    if kind in {"future", "option"}:
        api = Mock()
        with pytest.raises(ValueError, match="time in force"):
            cycle["initialize"](api, tmp_path, kind, None, 1, "FOK")
        api.read.assert_not_called()
        return

    assert cycle["_time_in_force"](kind, "FOK") == TimeInForce.FOK
    begin = cycle["_begin_cycle"]
    monkeypatch.setitem(begin.__globals__, "audit", Mock())
    cycle["save"](tmp_path, "scenario", {"kind": kind})
    cycle["save"](tmp_path, "restart-native", {})
    begin(tmp_path, 2, 1, "FOK")
    assert cycle["load"](tmp_path, "cycle-2-scenario") == {"lots": 1, "tif": "FOK"}
    begin(tmp_path, 2, None)
    with pytest.raises(ValueError, match="cannot change time in force"):
        begin(tmp_path, 2, 1, "IOC")


def test_derivative_admission_recovery_requires_matching_execution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Distinguish an admitted IOC from an independently observed fill.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_class_live.py"))
    retained = cycle["_retained_orders"]
    journal = tmp_path / "orders.journal"
    order = {"request_id": "one", "side": "BUY", "lots": 1, "instruction": "LimitIoc"}
    intent = {"DerivativeSubmit": {"order": order, "admission": {"request": "one"}}}
    journal.write_text(json.dumps(intent), encoding="utf-8")
    with pytest.raises(RuntimeError, match="unresolved"):
        retained(journal, "buy", False, 1)
    assert retained(journal, "buy", True, 1, allow_missing_reply=True) == [order]

    observation = {
        "request_id": "one",
        "lots_executed": 1,
        "status": "EXECUTION_REPORT_STATUS_FILL",
    }

    fill = {"SandboxIocExecution": {"observation": observation}}
    journal.write_text(json.dumps(intent) + "\n" + json.dumps(fill), encoding="utf-8")
    assert retained(journal, "sell", False, 1) == [order]


def test_sandbox_class_observe_missing_immediate_response(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Recover only the last matching immediate order through a read-only phase.
    """
    monkeypatch.syspath_prepend(str(WEEKLY_EXAMPLES))
    cycle = runpy.run_path(str(WEEKLY_EXAMPLES / "sandbox_class_live.py"))
    retained = cycle["_retained_orders"]
    journal = tmp_path / "orders.journal"
    order = {"request_id": "one", "side": "BUY", "lots": 1, "instruction": "LimitFok"}
    journal.write_text(json.dumps({"Submit": order}), encoding="utf-8")
    assert retained(journal, "buy", True, 1, allow_missing_reply=True) == [order]
    with pytest.raises(RuntimeError, match="unresolved"):
        retained(journal, "buy", True, 1)
    with pytest.raises(RuntimeError, match="unresolved"):
        retained(journal, "buy", False, 1, allow_missing_reply=True)
    with pytest.raises(RuntimeError, match="unresolved"):
        retained(journal, "sell", True, 1, allow_missing_reply=True)
    with pytest.raises(RuntimeError, match="unresolved"):
        retained(journal, "buy", True, 2, allow_missing_reply=True)
    with pytest.raises(RuntimeError, match="no native checkpoint"):
        cycle["_capture_phase"](None, tmp_path, "buy", None, False)
    assert not (tmp_path / "buy-native.json").exists()
    order["instruction"] = "LimitDay"
    journal.write_text(json.dumps({"Submit": order}), encoding="utf-8")
    with pytest.raises(RuntimeError, match="unresolved"):
        retained(journal, "buy", True, 1, allow_missing_reply=True)


def _amortizing_board() -> tuple[MoexBondBoard, bytes]:
    code = "RU000A105RF6"
    reference = [code, "TQCB", code, "8", 10, 0.01, "A", 600, "SUR", 0, "1970-01-02", "SUR"]
    raw = json.dumps({"securities": {"columns": BOND_COLUMNS, "data": [reference]}}).encode()
    board = MoexBondBoard.from_response(raw, 80, "TQCB")
    payments = [
        [
            code,
            "example",
            10000,
            day,
            600,
            1000,
            "RUB",
            pct,
            pct * 10,
            pct * 10,
            "amortization",
            code,
            "TQCB",
        ]
        for day, pct in [("1970-01-01", 40), ("1970-01-02", 10), ("1971-01-01", 50)]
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

    data = json.dumps({"amortizations": {"columns": columns, "data": payments}}).encode()
    return board, data


def test_bond_amortization_uses_rubles_and_expires_at_unresolved_installment() -> None:
    """
    Value the exact principal even when ISS rounds the payment percentage.
    """
    board, data = _amortizing_board()
    item = board.listings[0][0]
    response = json.loads(data)
    payments = response["amortizations"]["data"]
    payments[1][7:10] = [0.66, 6.65, 6.65]
    payments[2][7:10] = [59.34, 593.35, 593.35]
    pending = payments[1].copy()
    pending[3] = "1970-01-03"
    pending[7:10] = [0, 0, None]
    payments.insert(2, pending)

    checked = board.with_amortization(item, json.dumps(response).encode(), 90)
    terms = checked.amortization_terms_json(item)
    assert terms is not None
    _, after = json.loads(terms)
    assert after["effective_to"] == 45 * 3_600_000_000_000
    assert Decimal(after["money"]["quotation"]["CleanPercent"]["nominal"]) == Decimal("593.35")

    for column, value in [(7, 0.68), (8, 6.64), (9, 6.64), (9, None)]:
        invalid = json.loads(json.dumps(response))
        invalid["amortizations"]["data"][1][column] = value
        with pytest.raises(ValueError, match=r"inconsistent ISS amortization|missing ISS numeric"):
            board.with_amortization(item, json.dumps(invalid).encode(), 90)


def test_bond_amortization_values_only_the_remaining_principal_at_settlement() -> None:
    """
    Keep trade and settlement principal separate and require broker confirmation.
    """
    code = "RU000A105RF6"
    row = {k: v for k, v in SHARE.items() if k != "shareType"} | {
        "ticker": code,
        "isin": code,
        "classCode": "TQCB",
        "bondType": "BOND_TYPE_UNSPECIFIED",
        "amortizationFlag": True,
        "initialNominal": {"currency": "rub", "units": "1000"},
        "nominal": {"currency": "rub", "units": "500"},
        "placementDate": "1970-01-01T00:00:00.000000001Z",
        "maturityDate": "1971-01-01T00:00:00Z",
    }
    board, data = _amortizing_board()
    item = board.listings[0][0]
    assert board.amortization_terms_json(item) is None
    with pytest.raises(ValueError, match="invalid ISS amortization evidence"):
        board.with_amortization(item, data, 79)
    checked = board.with_amortization(item, data, 90)
    provider = TBankInstrumentProvider.from_listings(json.dumps([["bond", row]]), 100)

    snapshot = {
        "environment": "Sandbox",
        "uid": row["uid"],
        "started_at": 100,
        "reference_at": 101,
        "available_at": 102,
        "reference": {"instrument": row | {"aciValue": {"currency": "rub", "units": "0"}}},
        "calendar": {
            "accruedInterests": [
                {"date": "1970-01-02T00:00:00Z", "nominal": {"units": "500"}, "value": {"nano": 0}},
            ],
        },
    }

    with pytest.raises(ValueError, match="broker terms conflict"):
        provider.bond_mark(item, json.dumps(snapshot), Decimal(99), board=board)
    late = board.with_amortization(item, data, 101)
    with pytest.raises(ValueError, match="unavailable or expired"):
        provider.bond_mark(item, json.dumps(snapshot), Decimal(99), board=late)

    bond, quote = provider.bond_mark(item, json.dumps(snapshot), Decimal(99), board=checked)
    with pytest.raises(ValueError, match="missing live RUB bond publication"):
        provider.published_bond_valuation_nanos(bond, Decimal(99), Decimal(10), 1_000_000_000)

    for opening, error in [
        (-1, "invalid sandbox bond wallet"),
        (10_000_000_000_000, "missing live RUB bond publication"),
    ]:
        with pytest.raises(ValueError, match=error):
            provider.sandbox_bond_routes(
                [item],
                account_id=AccountId("MOEX-001"),
                trader_id=TraderId("TRADER-001"),
                strategy_id=StrategyId("BOND-001"),
                client_id=ClientId("MOEX"),
                dataset="simulation",
                opening_rub_nanos=opening,
                commission_rub_nanos=1,
                max_age_ns=1_000_000_000,
            )

    tick = QuoteTick(
        item,
        Price.from_str("98.00"),
        Price.from_str("99.00"),
        Quantity.from_str("10"),
        Quantity.from_str("10"),
        102,
        102,
    )

    with pytest.raises(ValueError, match="missing live RUB bond publication"):
        provider.preview_bond_limit(
            bond,
            tick,
            OrderSide.BUY,
            Quantity.from_str("10"),
            tick.ask_price,
            fee_bound_rub_nanos=100,
            max_age_ns=1_000_000_000,
        )
    with pytest.raises(ValueError, match="empty bond basket"):
        provider.published_bond_basket_valuation_nanos([], max_age_ns=1_000_000_000)
    with pytest.raises(ValueError, match="missing live RUB bond publication"):
        provider.published_bond_basket_valuation_nanos(
            [(bond, Decimal(99), Decimal(10))],
            max_age_ns=1_000_000_000,
        )
    terms = checked.amortization_terms_json(item)
    assert terms is not None
    before, after = json.loads(terms)
    assert before["money"]["quotation"]["CleanPercent"]["nominal"] == "600"
    assert after["money"]["quotation"]["CleanPercent"]["nominal"] == "500"
    assert before["effective_to"] == after["effective_from"] == json.loads(quote)["settlement_at"]
    assert json.loads(quote)["terms_id"] == after["id"]
    assert bond.consideration_nanos(terms, quote, Decimal(10)) == (
        4_950_000_000_000,
        0,
        4_950_000_000_000,
    )
    with pytest.raises(ValueError, match="bond settlement terms mismatch"):
        bond.consideration_nanos(provider.bond_terms_json, quote, Decimal(10))
    bad = json.dumps(snapshot).replace('"units": "1000"', '"units": "999"')
    other = TBankInstrumentProvider.from_listings(
        json.dumps([["bond", json.loads(bad)["reference"]["instrument"]]]),
        100,
    )
    with pytest.raises(ValueError, match="broker principal schedule identity mismatch"):
        other.bond_mark(item, bad, Decimal(99), board=checked)
    # A payment later than the final ISS date needs separate broker evidence.
    deferred = json.loads(json.dumps(snapshot))
    reference = deferred["reference"]["instrument"]
    reference["maturityDate"] = "1971-01-04T00:00:00Z"
    delayed = TBankInstrumentProvider.from_listings(json.dumps([["bond", reference]]), 100)
    with pytest.raises(ValueError, match="missing redemption evidence"):
        delayed.bond_mark(item, json.dumps(deferred), Decimal(99), board=checked)

    event = {
        "instrumentId": row["uid"],
        "eventType": "EVENT_TYPE_MTY",
        "operationType": "CM",
        "execution": "E",
        "eventDate": row["maturityDate"],
        "payDate": reference["maturityDate"],
        "payOneBond": {"currency": "rub", "units": "500"},
    }

    deferred["redemption"] = {"events": [event]}
    fresh, priced = delayed.bond_mark(item, json.dumps(deferred), Decimal(99), board=checked)
    assert fresh.consideration_nanos(terms, priced, Decimal(10)) == (
        4_950_000_000_000,
        0,
        4_950_000_000_000,
    )
    assert json.loads(priced)["terms_id"] == after["id"]
    event["payDate"] = "1971-01-03T00:00:00Z"
    with pytest.raises(ValueError, match="redemption event conflicts"):
        delayed.bond_mark(item, json.dumps(deferred), Decimal(99), board=checked)

    # On the next board the reduction is already reflected in the face amount.
    # The same provider must not apply it a second time.
    at = after["effective_from"]
    reference = [code, "TQCB", code, "8", 10, 0.01, "A", 500, "SUR", 0, "1970-01-03", "SUR"]
    raw = json.dumps({"securities": {"columns": BOND_COLUMNS, "data": [reference]}}).encode()
    next_board = MoexBondBoard.from_response(raw, at, "TQCB")
    updated = json.loads(data)
    for payment in updated["amortizations"]["data"]:
        payment[4] = 500
    next_board = next_board.with_amortization(item, json.dumps(updated).encode(), at)
    next_terms = next_board.amortization_terms_json(item)
    assert next_terms is not None
    (current,) = json.loads(next_terms)
    assert current["money"] == after["money"]
    assert current["effective_to"] == after["effective_to"]
    later = json.loads(json.dumps(snapshot))
    later.update(started_at=at, reference_at=at + 1, available_at=at + 2)
    later["calendar"]["accruedInterests"][0]["date"] = "1970-01-03T00:00:00Z"
    with pytest.raises(ValueError, match="unavailable or expired"):
        provider.bond_mark(item, json.dumps(later), Decimal(99), board=checked)
    marked, next_quote = provider.bond_mark(item, json.dumps(later), Decimal(99), board=next_board)
    assert json.loads(next_quote)["terms_id"] == current["id"]
    assert marked.consideration_nanos(next_terms, next_quote, Decimal(10)) == (
        4_950_000_000_000,
        0,
        4_950_000_000_000,
    )

    # On Jan 1 an explicit Jan 3 settlement face can already reflect Jan 2.
    early = MoexBondBoard.from_response(raw, 80, "TQCB")
    with pytest.raises(ValueError, match="unverified principal before settlement"):
        early.with_amortization(item, json.dumps(updated).encode(), 90)
    columns = [*BOND_COLUMNS, "FACEVALUEONSETTLEDATE", "FACEVALUE_TYPE"]

    for face in [None, 500.01, 600]:
        row = [*reference, face, ISS_FIXED_NOMINAL]
        raw = json.dumps({"securities": {"columns": columns, "data": [row]}}).encode()
        early = MoexBondBoard.from_response(raw, 80, "TQCB")
        with pytest.raises(ValueError, match="unverified principal before settlement"):
            early.with_amortization(item, json.dumps(updated).encode(), 90)

    row = [*reference, 500, ISS_FIXED_NOMINAL]
    raw = json.dumps({"securities": {"columns": columns, "data": [row]}}).encode()
    early = MoexBondBoard.from_response(raw, 80, "TQCB")
    early = early.with_amortization(item, json.dumps(updated).encode(), 90)
    early_terms = early.amortization_terms_json(item)
    assert early_terms is not None
    (reflected,) = json.loads(early_terms)
    assert reflected["money"] == current["money"]
    assert reflected.get("supersedes") is None
    early_snapshot = {**snapshot, "calendar": later["calendar"]}
    marked, early_quote = provider.bond_mark(
        item,
        json.dumps(early_snapshot),
        Decimal(99),
        board=early,
    )
    assert marked.consideration_nanos(early_terms, early_quote, Decimal(10)) == (
        4_950_000_000_000,
        0,
        4_950_000_000_000,
    )
    # A reduced face with a false amortization flag needs the full event history.
    unflagged = json.loads(json.dumps(early_snapshot))
    source = unflagged["reference"]["instrument"]
    source.update(amortizationFlag=False, indexedNominalFlag=False)
    restored = TBankInstrumentProvider.from_listings(json.dumps([["bond", source]]), 100)
    with pytest.raises(ValueError, match="missing repayment events"):
        restored.bond_mark(item, json.dumps(unflagged), Decimal(99), board=early)
    events = [
        {
            "eventNumber": number,
            "instrumentId": source["uid"],
            "eventType": "EVENT_TYPE_MTY",
            "operationType": operation,
            "execution": "E",
            "eventDate": day + "T00:00:00Z",
            "payDate": day + "T00:00:00Z",
            "payOneBond": {"currency": "rub", "units": amount},
        }
        for number, day, operation, amount in [
            (1, "1970-01-01", "OA", "400"),
            (2, "1970-01-02", "OA", "100"),
            (3, "1971-01-01", "OM", "500"),
        ]
    ]
    unflagged["redemption"] = {"events": events}
    verified, priced = restored.bond_mark(item, json.dumps(unflagged), Decimal(99), board=early)
    assert verified.consideration_nanos(early_terms, priced, Decimal(10)) == (
        4_950_000_000_000,
        0,
        4_950_000_000_000,
    )
    # A contractual end after projected payoff requires the whole schedule even
    # when the broker flags amortization. Revised event numbers need not increase.
    projected = json.loads(json.dumps(updated))
    payments = projected["amortizations"]["data"]
    tail = payments[-1].copy()
    tail[3] = "1972-01-01"
    tail[7:10] = [0, 0, None]
    payments.append(tail)
    extended = MoexBondBoard.from_response(raw, 80, "TQCB").with_amortization(
        item,
        json.dumps(projected).encode(),
        90,
    )
    flagged = json.loads(json.dumps(unflagged))
    instrument = flagged["reference"]["instrument"]
    instrument.update(amortizationFlag=True, maturityDate="1972-01-01T00:00:00Z")
    revised = TBankInstrumentProvider.from_listings(json.dumps([["bond", instrument]]), 100)
    flagged["redemption"]["events"][0]["eventNumber"] = 4
    revised.bond_mark(item, json.dumps(flagged), Decimal(99), board=extended)
    flagged["redemption"]["events"].pop()
    with pytest.raises(ValueError, match="incomplete broker repayment schedule"):
        revised.bond_mark(item, json.dumps(flagged), Decimal(99), board=extended)
    with pytest.raises(ValueError, match="inconsistent broker repayment dates"):
        restored.bond_mark(item, json.dumps(unflagged), Decimal(99), board=extended)
    events.pop(0)
    with pytest.raises(ValueError, match="incomplete broker repayment schedule"):
        restored.bond_mark(item, json.dumps(unflagged), Decimal(99), board=early)

    early_snapshot["calendar"]["accruedInterests"][0]["value"]["nano"] = 1
    with pytest.raises(ValueError, match="calendar and converted bond accrual disagree"):
        provider.bond_mark(item, json.dumps(early_snapshot), Decimal(99), board=early)

    snapshot["calendar"]["accruedInterests"][0]["nominal"]["units"] = "600"
    with pytest.raises(ValueError, match="accrual date or nominal mismatch"):
        provider.bond_mark(item, json.dumps(snapshot), Decimal(99), board=checked)


def test_bond_amortization_in_backtest_engine_node_and_portfolio() -> None:
    """
    Only commissions reduce PnL when trading at par across a principal payment.
    """
    board, data = _amortizing_board()
    item = board.listings[0][0]
    start = 90
    terms_json = board.with_amortization(item, data, start).amortization_terms_json(item)
    assert terms_json is not None
    before, after = json.loads(terms_json)
    boundary = after["effective_from"]
    end = boundary + 2_000_000_000
    scope = {"dataset": "repayment", "environment": "backtest", "account": "MOEX-001"}

    principal = {
        "action_id": "partial",
        "instrument": str(item),
        "previous_terms_id": before["id"],
        "terms_id": after["id"],
        "source_sha256": after["source_sha256"],
        "effective_at": boundary,
        "available_at": start,
        "payments": [["bond", {"currency": "RUB", "amount_nanos": 1_000_000_000_000}]],
    }

    def fill(seq: int, terms_id: str, at: int, delta: str) -> dict:
        quote = {
            "instrument": str(item),
            "terms_id": terms_id,
            "trade_at": at - 1,
            "settlement_at": at,
            "available_at": at - 1,
            "accrual_source_sha256": "e" * 64,
            "clean_percent": "100",
            "accrued_per_bond": "0",
        }

        trade = {
            "position_id": "bond",
            "trade_id": str(seq),
            "quote": quote,
            "delta": delta,
            "commission": {"currency": "RUB", "amount_nanos": 1_000_000_000},
        }

        event = {
            "scope": scope,
            "event_id": str(seq),
            "source_sha256": "e" * 64,
            "effective_at": at,
            "available_at": at,
            "sequence": seq,
            "expected_revision": seq - 1,
            "action": {"SettledBondFill": trade},
        }

        return {"financial": event}

    replay = json.dumps(
        {
            "schema": "nautilus-historical-mixed-replay/v1",
            "venue": "MOEX",
            "dataset": "repayment",
            "opening_cash_nanos": "10000000000000",
            "terms": [before, after],
            "actions": [
                fill(1, before["id"], start + 1_000_000_000, "10"),
                {"bond_principal": principal},
                fill(3, after["id"], boundary + 1_000_000_000, "-10"),
            ],
            "samples": [{"at": start + 1, "marks": []}, {"at": end, "marks": []}],
            "max_mark_age_ns": 0,
        },
    )
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_historical_mixed_replay_json(replay)
        engine.run(start=start, end=end)
        report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
        assert report["complete"]
        assert int(report["performance"]["pnl_nanos"]) == -2_000_000_000
        assert engine.portfolio.statistics().pnls["RUB"]["PnL (total)"] == -2
    finally:
        engine.dispose()

    config = BacktestRunConfig(
        venues=[],
        data=[],
        start=start,
        end=end,
        raise_exception=True,
        historical_mixed=replay,
    )

    node = BacktestNode([config])
    try:
        (result,) = node.run()
        assert json.loads(result.summary["mixed_run_reports_json"])["accounts"][0] == report
    finally:
        node.dispose()


@pytest.mark.parametrize("face", ["999.75", "1000", "1000.25"])
def test_indexed_bond_uses_only_confirmed_settlement_nominal(face: str) -> None:
    """
    Verify both directions of indexation without generating a principal payment.
    """
    item = InstrumentId.from_str("SU52002RMFS1-TQOB.MOEX")
    row = {k: v for k, v in SHARE.items() if k != "shareType"} | {
        "ticker": "SU52002RMFS1",
        "isin": "RU000A0ZYZ26",
        "classCode": "TQOB",
        "bondType": "BOND_TYPE_UNSPECIFIED",
        "indexedNominalFlag": True,
        "nominal": {"currency": "rub", "units": "1000"},
        "placementDate": "1970-01-01T00:00:00.000000001Z",
        "maturityDate": "1971-01-01T00:00:00Z",
        "aciValue": {"currency": "rub", "units": "2"},
    }

    reference = [
        row["ticker"],
        "TQOB",
        row["isin"],
        "3",
        10,
        0.01,
        "A",
        "FACE",
        "SUR",
        2,
        "1970-01-02",
        "SUR",
    ]

    def decode(extra: list, received: int = 80) -> MoexBondBoard:
        columns = BOND_COLUMNS + (["FACEVALUEONSETTLEDATE", "FACEVALUE_TYPE"] if extra else [])
        table = {"columns": columns, "data": [reference + extra]}
        raw = json.dumps({"securities": table}).replace('"FACE"', face)
        return MoexBondBoard.from_response(raw.encode(), received, "TQOB")

    provider = TBankInstrumentProvider.from_listings(json.dumps([["bond", row]]), 100)

    snapshot = {
        "environment": "Sandbox",
        "uid": row["uid"],
        "started_at": 100,
        "reference_at": 101,
        "available_at": 102,
        "reference": {"instrument": row},
        "calendar": {
            "accruedInterests": [
                {
                    "date": "1970-01-02T00:00:00Z",
                    "nominal": {"units": "1000"},
                    "value": {"units": "2"},
                },
            ],
        },
    }

    raw = json.dumps(snapshot)
    board = decode([1000, ISS_INDEXED_NOMINAL])
    assert board.listings[0][6] == (face, "RUB")
    assert board.settlement_nominal(item) == (True, "1000")
    assert decode([]).settlement_nominal(item) == (None, None)
    bond, quote = provider.bond_mark(item, raw, Decimal("99.50"), board=board)
    terms = board.indexed_terms_json(item)
    prior, current = json.loads(terms)
    assert prior["effective_to"] == current["effective_from"] == json.loads(quote)["settlement_at"]
    assert current["id"] == json.loads(quote)["terms_id"]
    assert current.get("supersedes") is None
    assert bond.consideration_nanos(terms, quote, Decimal(10)) == (
        9_950_000_000_000,
        20_000_000_000,
        9_970_000_000_000,
    )
    with pytest.raises(ValueError, match="bond settlement terms mismatch"):
        bond.consideration_nanos(provider.bond_terms_json, quote, Decimal(10))

    for value in (None, 0):
        incomplete = decode([value, ISS_INDEXED_NOMINAL])
        with pytest.raises(ValueError, match="missing indexed settlement principal"):
            provider.bond_mark(item, raw, Decimal(100), board=incomplete)

    for principal in (1001, 999.25):
        with pytest.raises(ValueError, match="broker terms conflict") as conflict:
            provider.bond_mark(
                item,
                raw,
                Decimal(100),
                board=decode([principal, ISS_INDEXED_NOMINAL]),
            )
        assert str(item) in str(conflict.value)
        assert "settlement 1970-01-02" in str(conflict.value)
        assert f"expected nominal {principal} RUB, broker nominal 1000 RUB" in str(conflict.value)
    with pytest.raises(ValueError, match="broker indexed principal mismatch"):
        provider.bond_mark(item, raw, Decimal(100), board=decode([None, ISS_FIXED_NOMINAL]))
    with pytest.raises(ValueError, match="unavailable or expired"):
        provider.bond_mark(item, raw, Decimal(100), board=decode([1000, ISS_INDEXED_NOMINAL], 101))
    snapshot["calendar"]["accruedInterests"][0]["nominal"]["units"] = "999"
    with pytest.raises(ValueError, match="accrual date or nominal mismatch"):
        provider.bond_mark(item, json.dumps(snapshot), Decimal(100), board=board)


def test_indexed_bond_with_future_repayments_requires_verified_schedule() -> None:
    """
    Limit indexation to settlement and never infer a repayment at that date.
    """
    _, data = _amortizing_board()
    schedule = json.loads(data)
    payments = schedule["amortizations"]["data"]
    for payment, day in zip(payments, ["1970-02-01", "1970-03-01", "1971-01-01"], strict=True):
        payment[3] = day
        payment[4] = 1100

    code = "RU000A105RF6"
    columns = [*BOND_COLUMNS, "FACEVALUEONSETTLEDATE", "FACEVALUE_TYPE"]
    reference = [code, "TQCB", code, "8", 10, 0.01, "A", 1100, "SUR", 2, "1970-01-02", "SUR"]
    listing = [*reference, 1101, ISS_INDEXED_NOMINAL]
    source = json.dumps({"securities": {"columns": columns, "data": [listing]}}).encode()
    board = MoexBondBoard.from_response(source, 80, "TQCB")
    item = board.listings[0][0]
    row = {k: v for k, v in SHARE.items() if k != "shareType"} | {
        "ticker": code,
        "isin": code,
        "classCode": "TQCB",
        "bondType": "BOND_TYPE_UNSPECIFIED",
        "indexedNominalFlag": True,
        "amortizationFlag": True,
        "initialNominal": {"currency": "rub", "units": "1000"},
        "nominal": {"currency": "rub", "units": "1101"},
        "placementDate": "1970-01-01T00:00:00.000000001Z",
        "maturityDate": "1971-01-01T00:00:00Z",
        "aciValue": {"currency": "rub", "units": "2"},
    }
    provider = TBankInstrumentProvider.from_listings(json.dumps([["bond", row]]), 100)

    snapshot = {
        "environment": "Sandbox",
        "uid": row["uid"],
        "started_at": 100,
        "reference_at": 101,
        "available_at": 102,
        "reference": {"instrument": row},
        "calendar": {
            "accruedInterests": [
                {
                    "date": "1970-01-02T00:00:00Z",
                    "nominal": {"units": "1101"},
                    "value": {"units": "2"},
                },
            ],
        },
    }

    raw = json.dumps(snapshot)
    with pytest.raises(ValueError, match="missing amortization schedule"):
        provider.bond_mark(item, raw, Decimal(100), board=board)
    checked = board.with_amortization(item, json.dumps(schedule).encode(), 90)
    bond, quote = provider.bond_mark(item, raw, Decimal(100), board=checked)
    terms = checked.indexed_terms_json(item)
    assert checked.amortization_terms_json(item) is None
    assert bond.consideration_nanos(terms, quote, Decimal(10)) == (
        11_010_000_000_000,
        20_000_000_000,
        11_030_000_000_000,
    )
    payments[-1][3] = "1971-01-02"
    wrong = board.with_amortization(item, json.dumps(schedule).encode(), 90)
    with pytest.raises(ValueError, match="indexed payment identity mismatch"):
        provider.bond_mark(item, raw, Decimal(100), board=wrong)
    payments[0][3] = "1970-01-02"
    with pytest.raises(ValueError, match="unverified indexed payment"):
        board.with_amortization(item, json.dumps(schedule).encode(), 90)


def test_indexed_bond_position_reprices_without_principal_income() -> None:
    """
    Realize only the index movement on a commission-free trade at par.
    """
    columns = [*BOND_COLUMNS, "FACEVALUEONSETTLEDATE", "FACEVALUE_TYPE"]

    row = [
        "SU52002RMFS1",
        "TQOB",
        "RU000A0ZYZ26",
        "3",
        1,
        0.001,
        "A",
        1786.33,
        "SUR",
        0,
        "1970-01-02",
        "SUR",
        1786.54,
        ISS_INDEXED_NOMINAL,
    ]

    table = json.dumps({"securities": {"columns": columns, "data": [row]}})
    board = MoexBondBoard.from_response(table.encode(), 100, "TQOB")
    item = board.listings[0][0]
    prior, current = json.loads(board.indexed_terms_json(item))
    boundary = current["effective_from"]
    end = boundary + 2_000_000_000
    actions = []

    for seq, at, terms, quantity in [
        (1, 1_000_000_000, prior, "10"),
        (2, boundary, current, None),
        (3, boundary + 1_000_000_000, current, "-10"),
    ]:
        if quantity is None:
            action = {
                "BondIndexation": {
                    "instrument": str(item),
                    "previous_terms_id": prior["id"],
                    "terms_id": current["id"],
                },
            }
        else:
            action = {
                "SettledBondFill": {
                    "position_id": "indexed",
                    "trade_id": str(seq),
                    "quote": {
                        "instrument": str(item),
                        "terms_id": terms["id"],
                        "trade_at": at - 1,
                        "settlement_at": at,
                        "available_at": at - 1,
                        "accrual_source_sha256": "c" * 64,
                        "clean_percent": "100",
                        "accrued_per_bond": "0",
                    },
                    "delta": quantity,
                    "commission": {"currency": "RUB", "amount_nanos": 0},
                },
            }

        event = {
            "scope": {"dataset": "indexed", "environment": "backtest", "account": "MOEX-001"},
            "event_id": str(seq),
            "source_sha256": terms["source_sha256"],
            "effective_at": at,
            "available_at": at,
            "sequence": seq,
            "expected_revision": seq - 1,
            "action": action,
        }

        actions.append({"financial": event})

    replay = json.dumps(
        {
            "schema": "nautilus-historical-mixed-replay/v1",
            "venue": "MOEX",
            "dataset": "indexed",
            "opening_cash_nanos": "20000000000000",
            "terms": [prior, current],
            "actions": actions,
            "samples": [{"at": 101, "marks": []}, {"at": end, "marks": []}],
            "max_mark_age_ns": 0,
        },
    )
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_historical_mixed_replay_json(replay)
        engine.run(start=100, end=end)
        report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
        assert report["complete"]
        assert int(report["performance"]["pnl_nanos"]) == 2_100_000_000
        pnl = engine.portfolio.statistics().pnls["RUB"]["PnL (total)"]
        assert Decimal(str(pnl)) == Decimal("2.10")
    finally:
        engine.dispose()

    config = BacktestRunConfig(
        venues=[],
        data=[],
        start=100,
        end=end,
        raise_exception=True,
        historical_mixed=replay,
    )

    node = BacktestNode([config])
    try:
        (result,) = node.run()
        assert json.loads(result.summary["mixed_run_reports_json"])["accounts"][0] == report
    finally:
        node.dispose()


@pytest.mark.parametrize("bypass", [False, True])
@pytest.mark.parametrize("total", [10, 20, 30])
def test_native_moex_amend_after_fill(bypass: bool, total: int) -> None:
    """
    Reject a replacement with no tradable remainder without canceling the order.
    """
    from nautilus_trader.risk import RiskEngineConfig

    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    denied = []
    rejected = []

    class Partial(Strategy):
        def on_start(self) -> None:
            self.clock.set_time_alert_ns("buy", 103)
            self.clock.set_time_alert_ns("amend", 105)

        def on_time_event(self, event) -> None:
            if event.name == "buy":
                self.order = self.order_factory.limit(
                    equity.id,
                    OrderSide.BUY,
                    Quantity.from_int(40),
                    Price.from_str("10.00"),
                )
                self.submit_order(self.order)
            else:
                self.modify_order(self.order.client_order_id, quantity=Quantity.from_int(total))

        def on_order_modify_denied(self, event) -> None:
            denied.append(str(event.reason))

        def on_order_modify_rejected(self, event) -> None:
            rejected.append(str(event.reason))

    strategy = Partial(StrategyConfig(strategy_id=StrategyId("LOTS-001")))

    engine = BacktestEngine(
        BacktestEngineConfig(
            bypass_logging=True,
            run_analysis=False,
            risk_engine=RiskEngineConfig(bypass=bypass),
        ),
    )

    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("20000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            liquidity_consumption=True,
        )
        engine.add_instrument(equity)
        engine.add_strategy(strategy)
        size = Quantity.from_int(20)
        engine.add_data(
            [
                QuoteTick(
                    equity.id,
                    Price.from_str("9.95"),
                    Price.from_str(ask),
                    size,
                    size,
                    ts,
                    ts,
                )
                for ts, ask in [(104, "10.00"), (106, "10.05")]
            ],
        )
        engine.run(start=100, end=110)
        order = engine.cache.order(strategy.order.client_order_id)
        assert order.filled_qty == Quantity.from_int(20)
        assert order.is_open
        assert order.quantity == Quantity.from_int(30 if total == 30 else 40)
        assert order.leaves_qty == Quantity.from_int(10 if total == 30 else 20)
        errors = [] if total == 30 else ["QUANTITY_BELOW_MINIMUM: effective=0, min=10"]
        assert denied == ([] if bypass else errors)
        assert rejected == (errors if bypass else [])
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_account_risk_rejects_misrouted_requests_before_io() -> None:
    """
    Reject malformed accounts and sandbox requests for production margin.
    """
    sandbox = TBankHistoryClient("sandbox", "test-token")
    production = TBankHistoryClient("production", "test-token")
    with pytest.raises(RuntimeError, match="production endpoint required"):
        await sandbox.audit_production_margin("account")
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await production.audit_production_margin("")

    for client in (sandbox, production):
        with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
            await client.account_withdrawal("../account")


@pytest.mark.asyncio
async def test_sandbox_admin_rejects_production_before_network() -> None:
    """
    Refuse even a valid named sandbox request on the production endpoint.
    """
    client = TBankHistoryClient("production", "test-token")
    with pytest.raises(RuntimeError, match="sandbox endpoint required"):
        await client.open_sandbox_account("demo")
    with pytest.raises(RuntimeError, match="sandbox endpoint required"):
        await client.sandbox_account_by_name("demo")
    with pytest.raises(RuntimeError, match="sandbox endpoint required"):
        await client.sandbox_pay_in("account", "demo", Money.from_str("10 RUB"))
    with pytest.raises(RuntimeError, match="sandbox endpoint required"):
        await client.close_empty_sandbox_account("account", "demo")
    with pytest.raises(RuntimeError, match="sandbox endpoint required"):
        await client.retire_funded_sandbox_account("account", "demo", 1)


@pytest.mark.asyncio
async def test_sandbox_admin_rejects_invalid_funding_and_identity() -> None:
    """
    Require a valid name, account and positive RUB amount before contacting the sandbox.
    """
    client = TBankHistoryClient("sandbox", "test-token")

    for value in ("0 RUB", "-1 RUB", "1 USD"):
        with pytest.raises(RuntimeError, match="positive RUB funding required"):
            await client.sandbox_pay_in("account", "demo", Money.from_str(value))
    with pytest.raises(RuntimeError, match="invalid sandbox account name"):
        await client.open_sandbox_account(" demo")
    with pytest.raises(RuntimeError, match="invalid instrument or path identifier"):
        await client.close_empty_sandbox_account("../account", "demo")

    for amount in (0, -1):
        with pytest.raises(RuntimeError, match="expected positive simulated RUB balance"):
            await client.retire_funded_sandbox_account("account", "demo", amount)


@pytest.mark.asyncio
async def test_sandbox_date_comparison_requires_stopped_sandbox_scope(tmp_path: Path) -> None:
    """
    Reject other accounts, production and invalid windows without creating a journal.
    """
    path = tmp_path / "orders.journal"
    journal = TBankOrderJournal(path, "account")

    production = TBankOrderJournal(
        path,
        "account",
        production_instrument=InstrumentId.from_str("SBER-TQBR.MOEX"),
    )

    client = TBankHistoryClient("sandbox", "test-token")
    live = TBankHistoryClient("production", "test-token")
    with pytest.raises(ValueError, match="journal account mismatch"):
        await client.compare_sandbox_order_dates("other", journal)
    with pytest.raises(ValueError, match="sandbox journal required"):
        await client.compare_sandbox_order_dates("account", production)
    with pytest.raises(RuntimeError, match="sandbox account"):
        await live.compare_sandbox_order_dates("account", journal)

    for window in (0, 240_000_000_001):
        with pytest.raises(RuntimeError, match="bounded comparison"):
            await client.compare_sandbox_order_dates("account", journal, max_age_ns=window)
    with pytest.raises(RuntimeError):
        await client.compare_sandbox_order_dates("account", journal)
    assert not path.exists()


@pytest.mark.asyncio
async def test_legacy_request_comparison_requires_stopped_production_scope(tmp_path: Path) -> None:
    """
    Reject invalid scope or timeout before network access.
    """
    path = tmp_path / "orders.journal"

    journal = TBankOrderJournal(
        path,
        "account",
        production_instrument=InstrumentId.from_str("SBER-TQBR.MOEX"),
    )

    client = TBankHistoryClient("production", "test-token")
    sandbox = TBankHistoryClient("sandbox", "test-token")
    with pytest.raises(ValueError, match="journal account mismatch"):
        await client.compare_legacy_request_ids("other", journal)
    with pytest.raises(ValueError, match="production journal required"):
        await client.compare_legacy_request_ids("account", TBankOrderJournal(path, "account"))
    with pytest.raises(RuntimeError, match="production account"):
        await sandbox.compare_legacy_request_ids("account", journal)

    for window in (0, 240_000_000_001):
        with pytest.raises(RuntimeError, match="bounded comparison"):
            await client.compare_legacy_request_ids("account", journal, max_age_ns=window)
    with pytest.raises(RuntimeError):
        await client.compare_legacy_request_ids("account", journal)
    assert not path.exists()


def test_moex_full_order_log_retains_exchange_prints_and_historical_moscow_offset() -> None:
    """
    Check paired prints before Moscow switched from UTC+4 to UTC+3.
    """
    data = (
        b"DATE,NO,SECCODE,BUYSELL,TIME,ORDERNO,ACTION,PRICE,VOLUME,TRADENO,TRADEPRICE\r\n"
        b"20140901,5,SBER,B,100000123,1,2,74.18,30,2401966819,74.18\r\n"
        b"20140901,8,SBER,S,100000123,2,2,0,30,2401966819,74.18\r\n"
    )
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    tick = Price.from_str("0.01")

    (trade,) = MoexHistoryClient.full_order_log_trades(
        data,
        instrument,
        "2014-09-01",
        tick,
        assumed_delay_ns=456,
    )

    assert trade.instrument_id == instrument
    assert trade.ts_event == 1_409_551_200_123_000_000
    assert trade.ts_init == trade.ts_event + 456
    assert trade.price == Price.from_str("74.18")
    assert trade.size == Quantity.from_int(30)
    assert trade.aggressor_side == AggressorSide.NO_AGGRESSOR
    assert str(trade.trade_id) == "2401966819"

    with pytest.raises(ValueError, match="wrong trading date"):
        MoexHistoryClient.full_order_log_trades(
            data,
            instrument,
            "2014-09-02",
            tick,
            assumed_delay_ns=0,
        )


def test_moex_full_order_log_replays_native_depth_quotes_and_trades(tmp_path: Path) -> None:
    """
    Round-trip a partial fill across a sampling boundary through native Parquet.
    """
    archive = (
        b"NO,SECCODE,BUYSELL,TIME,ORDERNO,ACTION,PRICE,VOLUME,TRADENO,TRADEPRICE\n"
        b"1,SBER,S,100000000001,10,1,71.25,40,,\n"
        b"2,SBER,S,100000000002,11,1,71.25,30,,\n"
        b"3,SBER,B,100000000003,12,1,71.20,20,,\n"
        b"4,SBER,B,100001000000,13,1,0,10,,\n"
        b"5,SBER,B,100001000000,13,2,0,10,55,71.25\n"
        b"6,SBER,S,100001000000,10,2,71.25,10,55,71.25\n"
        b"7,SBER,B,100002000000,12,0,71.20,20,,\n"
    )
    instrument = InstrumentId.from_str("SBER-TQBR.MOEX")
    tick = Price.from_str("0.01")
    trades, depths, quotes, excess = MoexHistoryClient.full_order_log(
        archive,
        instrument,
        "2026-03-02",
        tick,
        interval_secs=1,
        levels=10,
        assumed_delay_ns=456,
    )
    assert excess == 0
    assert len(trades) == 1
    assert len(depths) == len(quotes) == 2
    assert depths[0].ts_init == trades[0].ts_init
    assert depths[0].ts_event < depths[0].ts_init
    assert depths[1].ts_init - trades[0].ts_init == 1_000_000_000
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_order_book_depths(depths)
    catalog.write_quotes(quotes)
    catalog.write_trades(trades)

    stored = catalog.query_order_book_depths([str(instrument)])
    assert [row.sequence for row in stored] == [3, 6]
    assert [row.ask_counts[0] for row in stored] == [2, 2]
    assert [str(row.asks[0].size) for row in stored] == ["70", "60"]
    assert [row.ask_size for row in catalog.query_quotes([str(instrument)])] == [
        row.asks[0].size for row in stored
    ]
    assert catalog.query_trades([str(instrument)]) == trades
    with pytest.raises(ValueError, match="execution exceeds visible size"):
        MoexHistoryClient.full_order_log(
            archive.replace(b"71.25,40,,", b"71.25,5,,"),
            instrument,
            "2026-03-02",
            tick,
            interval_secs=1,
            levels=10,
            assumed_delay_ns=456,
        )


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("early_trade", [False, True])
def test_moex_full_order_log_reaches_strategy_at_bucket_close(
    tmp_path: Path,
    chunk_size: int | None,
    early_trade: bool,
) -> None:
    """
    Replay sampled L2 data into the managed cache and a standard strategy.
    """
    equity = _cash_equity("share")
    archive = (
        b"NO,SECCODE,BUYSELL,TIME,ORDERNO,ACTION,PRICE,VOLUME,TRADENO,TRADEPRICE\n"
        b"1,SBER,S,100000000001,10,1,71.25,40,,\n"
        b"2,SBER,B,100000000002,11,1,71.20,30,,\n"
        b"3,SBER,B,100001000000,11,0,71.20,30,,\n"
        b"4,SBER,S,100002000000,10,0,71.25,40,,\n"
    )
    _, depths, _, _ = MoexHistoryClient.full_order_log(
        archive,
        equity.id,
        "2026-03-02",
        equity.price_increment,
        interval_secs=1,
        levels=10,
        assumed_delay_ns=456,
    )
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([equity])
    catalog.write_order_book_depths(depths)
    kinds = [NautilusDataType.OrderBookDepth]

    if early_trade:
        first = depths[0].ts_init - 500_000_000

        trade = TradeTick(
            equity.id,
            Price.from_str("71.25"),
            Quantity.from_int(10),
            AggressorSide.NO_AGGRESSOR,
            TradeId("55"),
            first - 456,
            first,
        )

        catalog.write_trades([trade])
        kinds.append(NautilusDataType.TradeTick)
    before_book = []
    seen = []

    class DepthProbe(Strategy):
        def on_start(self) -> None:
            self.subscribe_book_depth(equity.id, BookType.L2_MBP, depth=10, managed=True)
            self.subscribe_trades(equity.id)

        def on_trade(self, event: TradeTick) -> None:
            book = self.cache.order_book(equity.id)
            assert book is None or (book.best_bid_price() is None and book.best_ask_price() is None)
            before_book.append((event.ts_init, self.clock.timestamp_ns()))

        def on_book_depth(self, depth: OrderBookDepth) -> None:
            book = self.cache.order_book(equity.id)
            assert book is not None
            seen.append((depth.sequence, self.clock.timestamp_ns(), book.best_bid_price()))

    config = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                book_type=BookType.L2_MBP,
                base_currency=Currency.from_str("RUB"),
                starting_balances=["2000 RUB"],
                fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            ),
        ],
        data=[
            BacktestDataConfig(
                data_type=kind,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=equity.id,
            )
            for kind in kinds
        ],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    node = BacktestNode([config])
    try:
        node.build()
        node.add_strategy(config.id, DepthProbe(StrategyConfig()))
        assert len(node.run()) == 1
        assert before_book == ([(first, first)] if early_trade else [])
        assert seen == [
            (2, 1_772_434_801_000_000_456, Price.from_str("71.20")),
            (3, 1_772_434_802_000_000_456, None),
        ]
    finally:
        node.dispose()


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("with_depth", [False, True])
def test_cash_equity_shutdown_before_opening_depth(
    tmp_path: Path,
    chunk_size: int | None,
    with_depth: bool,
) -> None:
    """
    Stop on opening status without exposing future liquidity or hiding missing L2.
    """
    equity = _cash_equity("share")
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([equity])
    catalog.write_instrument_statuses(
        [InstrumentStatus(equity.id, MarketStatusAction.TRADING, 150, 150, is_trading=True)],
    )

    if with_depth:
        bid = BookOrder(OrderSide.BUY, Price.from_str("99.00"), Quantity.from_int(10), 0)
        catalog.write_order_book_depths(
            [
                OrderBookDepth(
                    equity.id,
                    [bid],
                    [],
                    [1],
                    [],
                    RecordFlag.F_SNAPSHOT.value | RecordFlag.F_LAST.value,
                    1,
                    200,
                    300,
                ),
            ],
        )

    observed = []

    class OpeningProbe(Strategy):
        def on_start(self) -> None:
            self.subscribe_instrument_status(equity.id)
            self.subscribe_book_depth(equity.id, BookType.L2_MBP, depth=10, managed=True)

        def on_instrument_status(self, event: InstrumentStatus) -> None:
            observed.append(event.ts_init)
            self.shutdown_system("Stop at the opening status")

        def on_book_depth(self, depth: OrderBookDepth) -> None:
            observed.append(depth.ts_init)

    config = BacktestRunConfig(
        venues=[
            BacktestVenueConfig(
                name="MOEX",
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                book_type=BookType.L2_MBP,
                base_currency=Currency.from_str("RUB"),
                starting_balances=["2000 RUB"],
                fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            ),
        ],
        data=[
            BacktestDataConfig(
                data_type=kind,
                catalog=DataCatalogConfig(path=str(tmp_path)),
                instrument_id=equity.id,
            )
            for kind in (NautilusDataType.InstrumentStatus, NautilusDataType.OrderBookDepth)
        ],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        chunk_size=chunk_size,
        raise_exception=True,
        dispose_on_completion=False,
    )

    node = BacktestNode([config])
    try:
        node.build()
        node.add_strategy(config.id, OpeningProbe(StrategyConfig()))
        if with_depth:
            assert len(node.run()) == 1
            assert observed == [150]
        else:
            with pytest.raises(RuntimeError, match="No order book data found"):
                node.run()
    finally:
        node.dispose()


@pytest.mark.parametrize(
    ("expiration", "status"),
    [(2000, OrderStatus.EMULATED), (3000, OrderStatus.REJECTED), (3001, OrderStatus.FILLED)],
)
def test_native_moex_expiry_of_trigger_contract(expiration: int, status: OrderStatus) -> None:
    """
    Check the source at release and again after simulated execution latency.
    """
    equity = _cash_equity("share")

    source = FuturesContract(
        InstrumentId.from_str("SiM8-SPBFUT.MOEX"),
        Symbol("SiM8"),
        AssetClass.FX,
        "USD/RUB",
        1000,
        expiration,
        Currency.from_str("RUB"),
        0,
        Price.from_str("1"),
        Quantity.from_int(1),
        Quantity.from_int(1),
        1000,
        1000,
    )

    releases = []

    class Reader(Strategy):
        def on_start(self):
            self.subscribe_quotes(source.id)
            self.clock.set_time_alert_ns("entry", 2000)

        def on_time_event(self, _event):
            self.submit_order(
                self.order_factory.stop_market(
                    equity.id,
                    OrderSide.BUY,
                    Quantity.from_int(10),
                    trigger_price=Price.from_str("100"),
                    trigger_instrument_id=source.id,
                    trigger_type=TriggerType.BID_ASK,
                    emulation_trigger=TriggerType.BID_ASK,
                ),
            )

        def on_order_released(self, event: OrderReleased):
            releases.append(event.ts_event)

    config = BacktestEngineConfig(
        bypass_logging=True,
        run_analysis=False,
        settle_on_command_arrival=True,
    )

    engine = BacktestEngine(config)
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("5000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            latency_model=StaticLatencyModel(insert_latency_nanos=1000),
        )
        engine.add_instrument(equity)
        engine.add_instrument(source)
        engine.add_strategy(Reader(StrategyConfig()))
        size = Quantity.from_int(100)
        engine.add_data(
            [
                QuoteTick(
                    equity.id,
                    Price.from_str("99.90"),
                    Price.from_str("100.00"),
                    size,
                    size,
                    t,
                    t,
                )
                for t in (1000, 2500)
            ],
        )
        engine.add_data(
            [
                QuoteTick(
                    source.id,
                    Price.from_str("99"),
                    Price.from_str("100"),
                    size,
                    size,
                    1500,
                    1500,
                ),
            ],
        )
        engine.run(end=3000)
        (order,) = engine.cache.orders()
        assert order.status == status
        assert releases == ([] if expiration == 2000 else [2000])
        assert engine.portfolio.is_completely_net_flat() == (status != OrderStatus.FILLED)
    finally:
        engine.dispose()

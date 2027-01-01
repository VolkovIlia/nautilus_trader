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
Check the public conversion of MOEX unit publications to clearing inputs.
"""

import asyncio
import hashlib
import json
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from nautilus_trader.adapters.russian import MOEX_ISS_CLIENT_ID
from nautilus_trader.adapters.russian import MoexContractSnapshot
from nautilus_trader.adapters.russian import MoexDataClientConfig
from nautilus_trader.adapters.russian import MoexFuturesDescription
from nautilus_trader.adapters.russian import MoexFuturesHistory
from nautilus_trader.adapters.russian import MoexFuturesSettlement
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import MoexIndicativeRate
from nautilus_trader.adapters.russian import MoexOptionDescription
from nautilus_trader.adapters.russian import MoexOptionHistory
from nautilus_trader.adapters.russian import MoexOptionSettlement
from nautilus_trader.adapters.russian import MoexSecurity
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.backtest import BacktestDataConfig
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.backtest import BacktestNode
from nautilus_trader.backtest import BacktestRunConfig
from nautilus_trader.backtest import BacktestVenueConfig
from nautilus_trader.common import Cache
from nautilus_trader.common import DataResponse
from nautilus_trader.common import Environment
from nautilus_trader.common import GreeksCalculator
from nautilus_trader.config import DataClientConfig
from nautilus_trader.core import UUID4
from nautilus_trader.execution import DefaultFillModel
from nautilus_trader.execution import FixedFeeModel
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.execution import StaticLatencyModel
from nautilus_trader.live import LiveNode
from nautilus_trader.live.clients import DataClientFactory
from nautilus_trader.live.clients import MarketDataClient
from nautilus_trader.model import AccountType
from nautilus_trader.model import AggressorSide
from nautilus_trader.model import AssetClass
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import BookType
from nautilus_trader.model import Currency
from nautilus_trader.model import CustomData
from nautilus_trader.model import DataType
from nautilus_trader.model import ExerciseStyle
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import InstrumentClose
from nautilus_trader.model import InstrumentCloseType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import MarketStatusAction
from nautilus_trader.model import Money
from nautilus_trader.model import NautilusDataType
from nautilus_trader.model import OmsType
from nautilus_trader.model import OptionContract
from nautilus_trader.model import OptionKind
from nautilus_trader.model import OptionPremiumStyle
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Position
from nautilus_trader.model import Price
from nautilus_trader.model import PriceType
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import SettlementType
from nautilus_trader.model import Symbol
from nautilus_trader.model import TradeId
from nautilus_trader.model import TraderId
from nautilus_trader.model import TradeTick
from nautilus_trader.model import TriggerType
from nautilus_trader.model import custom_data_backend_kind
from nautilus_trader.persistence import DataCatalogConfig
from nautilus_trader.persistence import ParquetDataCatalog
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


SPEC = {
    "secid": "IMOEXF",
    "from": "2025-01-01",
    "till": "2025-01-31",
    "units_per_contract": 10,
    "midpoint": "reject",
    "available_at": "2024-12-01T10:00:00Z",
    "source_sha256": "a" * 64,
}


@pytest.mark.parametrize(
    ("day", "funding", "dividend", "expected"),
    [
        ("2025-01-09", "3.0269", "0", (3027, 0)),
        ("2025-01-10", "3.0048", "7.86", (3005, 7860)),
        ("2025-01-13", "2.962", "0", (2962, 0)),
    ],
)
def test_perpetual_settlement_publication(
    day: str,
    funding: str,
    dividend: str,
    expected: tuple[int, int],
) -> None:
    """
    Map published unit amounts to the IMOEXF example across the Moscow date boundary.
    """
    at = int(datetime.fromisoformat(f"{day}T21:15:00+00:00").timestamp()) * 1_000_000_000

    fixing = {
        "secid": "IMOEXF",
        "trade_date": day,
        "available_at": at - 1,
        "source_sha256": "b" * 64,
        "funding_rub": funding,
        "dividend_rub": dividend,
    }

    convert = MoexFuturesHistory.perpetual_settlement_json
    result = json.loads(convert(json.dumps(SPEC), json.dumps(fixing), at))
    assert result["instrument"] == "IMOEXF-SPBFUT.MOEX"
    assert result["at"] == at
    assert result["available_at"] == at - 1
    assert (result["funding_kopecks"], result["dividend_kopecks"]) == expected

    for override, reason in [
        ({"funding_rub": 1.25}, "expected a string"),
        ({"dividend_rub": None}, "expected a string"),
        ({"available_at": at + 1}, "outside clearing window"),
        ({"funding_rub": "0.0005"}, "ambiguous half-kopeck"),
        ({"trade_date": "2025-01-01"}, "outside clearing window"),
        ({"secid": "USDRUBF"}, "missing dated perpetual"),
    ]:
        with pytest.raises(ValueError, match=reason):
            convert(json.dumps(SPEC), json.dumps(fixing | override), at)


def _history(board: str, received: int) -> MoexFuturesHistory | MoexOptionHistory:
    columns = ["BOARDID", "SECID", "TRADEDATE", "SETTLEPRICE"]
    first = "2026-12-28"
    last = "2026-12-29"

    if board == "RFUD":
        secid = "USDRUBF"
        columns.extend(["SWAPRATE", "SWAPRATE_CURR", "OPENPOSITION"])

        rows = [
            [board, secid, first, 80, "negative_swap", 0, 100],
            [board, secid, last, 81, None, None, None],
        ]

        decoder = MoexFuturesHistory.from_response
    else:
        secid = "SR280CA7"
        columns.extend(["THEOR_PRICE", "OPENPOSITION", "CLOSE", "VOLUME", "NUMTRADES"])

        rows = [
            [board, secid, first, 3, 4, 10, 0, 0, 0],
            [board, secid, last, 3, 5, 15, 2, 10, 1],
        ]

        decoder = MoexOptionHistory.from_response

    body = json.dumps(
        {
            "history": {"columns": columns, "data": rows},
            "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 2, 100]]},
        },
    ).replace('"negative_swap"', "-0.12285")
    return decoder(body.encode(), received, secid, first, last)


EFFECTIVE = (1_798_473_600_000_000_000, 1_798_560_000_000_000_000)


def _variation_terms(identifier: str, available: int) -> str:
    return json.dumps(
        [
            {
                "instrument": identifier,
                "id": str(index),
                "effective_from": EFFECTIVE[index],
                "effective_to": EFFECTIVE[1] if index == 0 else None,
                "available_at": available,
                "source_sha256": "a" * 64,
                "money": {
                    "currency": "RUB",
                    "lot_size": "1",
                    "quantity_increment": "1",
                    "price_increment": step,
                    "quotation": {"Points": {"tick_value": value}},
                    "margin": {},
                },
            }
            for index, (step, value) in enumerate([("0.5", "5"), ("0.25", "3")])
        ],
    )


@pytest.mark.parametrize(
    ("board", "name", "identifier"),
    [
        ("RFUD", "MoexFuturesSettlement", "USDRUBF-SPBFUT.MOEX"),
        ("ROPD", "MoexOptionSettlement", "SR280CA7-SPBOPT.MOEX"),
    ],
)
@pytest.mark.parametrize("runner", ["engine", "node", "chunked"])
def test_daily_settlements_reach_strategy(
    runner: str,
    tmp_path: Path,
    board: str,
    name: str,
    identifier: str,
) -> None:
    """
    Replay the complete daily page only at its recorded receipt.
    """
    received = 1_800_000_000_000_000_001
    history = _history(board, received)
    kind = DataType(name, None, identifier)
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_custom_data([CustomData(kind, obs) for obs in history.observations()])
    lookup = NautilusDataType.Custom(name)
    assert not catalog.query_custom_data(lookup, [identifier], end=received - 1)
    loaded = catalog.query_custom_data(lookup, [identifier], start=received, end=received)
    assert len(loaded) == 2

    terms = {
        **SPEC,
        "secid": "USDRUBF",
        "from": "2026-12-01",
        "till": "2026-12-31",
        "available_at": received,
    }

    specifications = json.dumps([terms])
    funding = []
    observed = []
    variation = []
    indicative = []
    book = _variation_terms(identifier, received)
    treatment = "Futures" if board == "RFUD" else "MarginedOption"
    difference = json.dumps({treatment: "DifferenceOfMonetaryValues"})
    points = json.dumps({treatment: "PriceDifferenceCurrentPointValue"})

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_data(kind)

        def on_data(self, data: CustomData) -> None:
            row = data.data

            if observed:
                indicative.append(
                    row.indicative_position_kopecks(
                        observed[0].data,
                        book,
                        -2,
                        EFFECTIVE,
                        self.clock.timestamp_ns(),
                    ),
                )
                variation.extend(
                    row.variation_margin_nanos(
                        observed[0].data,
                        book,
                        formula,
                        quantity,
                        EFFECTIVE,
                        self.clock.timestamp_ns(),
                    )
                    for formula in (difference, points)
                    for quantity in (2, -2)
                )

            observed.append(data)

            if isinstance(row, MoexFuturesSettlement) and row.swap_rate_rub is not None:
                funding.append(row.funding_kopecks(specifications, self.clock.timestamp_ns()))

    engine_config = BacktestEngineConfig(bypass_logging=True, run_analysis=False)
    strategy = Reader(StrategyConfig())

    if runner == "engine":
        engine = BacktestEngine(engine_config)
        try:
            engine.add_strategy(strategy)
            engine.add_data(loaded)
            engine.run()
            assert engine.get_result().iterations == 2
        finally:
            engine.dispose()
    else:
        venue = BacktestVenueConfig(
            name="MOEX",
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            book_type=BookType.L1_MBP,
            starting_balances=["100000 RUB"],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )

        source = BacktestDataConfig(
            data_type=lookup,
            catalog=DataCatalogConfig(path=str(tmp_path)),
            instrument_id=InstrumentId.from_str(identifier),
        )

        config = BacktestRunConfig(
            venues=[venue],
            data=[source],
            engine=engine_config,
            chunk_size=1 if runner == "chunked" else None,
            raise_exception=True,
        )

        node = BacktestNode([config])
        try:
            node.build()
            node.add_strategy(config.id, strategy)
            (result,) = node.run()
            assert result.iterations == 2
        finally:
            node.dispose()

    assert len(observed) == 2
    assert all(custom_data_backend_kind(item) == "native" for item in observed)
    assert all(item.ts_init == item.ts_event == received for item in observed)
    first, last = (item.data for item in observed)
    assert first.trade_date == "2026-12-28"
    assert last.trade_date == "2026-12-29"
    assert str(first.instrument_id) == identifier
    assert first.source_sha256 == history.source_sha256

    assert indicative == ([-2400] if board == "RFUD" else [0])
    expected = [344, -344, 24, -24] if board == "RFUD" else [12, -12, 0, 0]
    assert [(str(currency), amount) for currency, amount in variation] == [
        ("RUB", value * 1_000_000_000) for value in expected
    ]

    calculate = last.variation_margin_nanos
    with pytest.raises(ValueError, match="incompatible ISS"):
        calculate(first, book, json.dumps("PremiumOption"), 1, EFFECTIVE, received)
    with pytest.raises(ValueError, match="unavailable ISS"):
        calculate(first, book, points, 1, EFFECTIVE, received - 1)
    with pytest.raises(ValueError, match="ordered settlement"):
        calculate(last, book, points, 1, EFFECTIVE, received)
    with pytest.raises(ValueError, match="outside ISS trade date"):
        calculate(first, book, points, 1, (EFFECTIVE[0], received), received)
    with pytest.raises(ValueError, match="coverage"):
        calculate(first, _variation_terms(identifier, received + 1), points, 1, EFFECTIVE, received)

    if board == "RFUD":
        assert funding == [-123]
        with pytest.raises(ValueError, match="unavailable RFUD"):
            first.funding_kopecks(specifications, received - 1)
        with pytest.raises(ValueError, match="missing RFUD funding"):
            last.funding_kopecks(specifications, received)
        with pytest.raises(ValueError, match="missing dated"):
            first.funding_kopecks(json.dumps([{**terms, "available_at": received + 1}]), received)
        assert Decimal(first.swap_rate_rub) == Decimal("-0.12285")
        assert first.swap_rate_curr == "0"
        assert last.swap_rate_rub is None
        assert last.open_position is None
    else:
        assert first.traded_close is None
        assert first.theoretical_price == "4"
        assert last.traded_close == "2"


@pytest.mark.parametrize(
    ("board", "name", "identifier"),
    [
        ("RFUD", "MoexFuturesSettlement", "USDRUBF-SPBFUT.MOEX"),
        ("ROPD", "MoexOptionSettlement", "SR280CA7-SPBOPT.MOEX"),
    ],
)
@pytest.mark.parametrize("available", [False, True])
def test_daily_request_respects_trade_date_and_receipt(
    tmp_path: Path,
    board: str,
    name: str,
    identifier: str,
    available: bool,
) -> None:
    """
    Filter by trade date and expose each row at its exact receipt.
    """
    received = 1_800_000_000_000_000_001
    kind = DataType(name, None, identifier)
    catalog = ParquetDataCatalog(str(tmp_path))
    earlier = CustomData(kind, _history(board, received - 1).observations()[0])
    target = CustomData(kind, _history(board, received).observations()[1])
    catalog.write_custom_data([earlier, target])
    observed = []
    completed = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.request_data(
                kind,
                MOEX_ISS_CLIENT_ID,
                params={"trade_date_from": "2026-12-29", "trade_date_to": "2026-12-29"},
            )

        def on_historical_data(self, data: list[CustomData]) -> None:
            observed.extend((row.data.trade_date, row.ts_init) for row in data)

        def on_data_response(self, response: DataResponse) -> None:
            completed.append((response.completed, response.failure_reason))

    config = BacktestEngineConfig(
        bypass_logging=True,
        run_analysis=False,
        catalogs=[DataCatalogConfig(path=str(tmp_path))],
    )

    engine = BacktestEngine(config)
    try:
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data([target if available else earlier])
        engine.run()
    finally:
        engine.dispose()

    assert completed == [(True, None)]
    assert observed == ([("2026-12-29", received)] if available else [])


@pytest.mark.parametrize("board", ["RFUD", "ROPD"])
def test_contract_snapshot_as_of_strategy_clock(tmp_path: Path, board: str) -> None:
    """
    Replay the latest visible version and preserve each margin field.
    """
    columns = [
        "SECID",
        "BOARDID",
        "MINSTEP",
        "STEPPRICE",
        "LASTTRADEDATE",
        "LASTDELDATE",
        "IMTIME",
    ]

    if board == "RFUD":
        secid, suffix = "USDRUBF", "SPBFUT"
        columns.append("INITIALMARGIN")
    else:
        secid, suffix = "SR280CA7", "SPBOPT"
        columns.extend(["IMNP", "IMP", "IMBUY", "STRIKE", "OPTIONTYPE", "UNDERLYINGASSET"])

    identifier = f"{secid}-{suffix}.MOEX"
    kind = DataType("MoexContractSnapshot", None, identifier)
    catalog = ParquetDataCatalog(str(tmp_path))
    received = 1_800_000_000_000_000_001
    versions = []

    for index in range(3):
        date = "2100-01-01" if board == "RFUD" else "2027-01-20"
        values = [secid, board, 0.01, 10, date, date, "2026-12-30 06:50:03", index]
        if board == "ROPD":
            values.extend([89.19, 3.76, 280, "C", "SBER"])

        body = json.dumps({"securities": {"columns": columns, "data": [values]}}).encode()
        snapshot = MoexContractSnapshot.from_response(body, received + index, board, secid)
        assert snapshot.source_sha256 == hashlib.sha256(body).hexdigest()
        (listing,) = MoexContractSnapshot.from_board_response(body, received + index, board)
        assert listing.source_sha256 == snapshot.source_sha256
        assert listing.instrument_id == snapshot.instrument_id
        versions.append(CustomData(kind, snapshot))

    catalog.write_custom_data(versions)
    observed = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.request_data(kind, MOEX_ISS_CLIENT_ID, params={"current_snapshot": True})

        def on_historical_data(self, data: list[CustomData]) -> None:
            observed.extend(data)

    engine = BacktestEngine(
        BacktestEngineConfig(
            bypass_logging=True,
            run_analysis=False,
            catalogs=[DataCatalogConfig(path=str(tmp_path))],
        ),
    )

    try:
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data([versions[1]])
        engine.run()
    finally:
        engine.dispose()

    (result,) = observed
    assert custom_data_backend_kind(result) == "native"
    assert result.ts_init == result.ts_event == received + 1
    row = result.data
    assert str(row.instrument_id) == identifier
    assert row.im_time == "2026-12-30 06:50:03"
    assert Decimal(row.min_step) == Decimal("0.01")
    assert Decimal(row.step_price) == 10
    assert row.source_sha256 == versions[1].data.source_sha256
    if board == "RFUD":
        assert Decimal(row.initial_margin) == 1
        assert row.imnp is row.imp is row.imbuy is row.strike is None
    else:
        assert row.initial_margin is None
        assert Decimal(row.imnp) == 1
        assert Decimal(row.imp) == Decimal("89.19")
        assert Decimal(row.imbuy) == Decimal("3.76")
        assert Decimal(row.strike) == 280
        assert row.option_type == "C"
        assert row.underlying_asset == "SBER"


@pytest.mark.parametrize("chunk_size", [None, 1, 3])
def test_backtest_node_merges_settlements_and_fixings(
    tmp_path: Path,
    chunk_size: int | None,
) -> None:
    """
    Deliver both rows of each daily page around a separate currency publication.
    """
    at = 1_800_000_000_000_000_001
    catalog = ParquetDataCatalog(str(tmp_path))
    location = DataCatalogConfig(path=str(tmp_path))
    fx = DataType("MoexIndicativeRate", None, "USD")
    rate = MoexIndicativeRate("USD", "2026-12-29", "19:00:00", "mc", "83.0028", "a" * 64, at, at)
    catalog.write_custom_data([CustomData(fx, rate)])

    sources = [
        BacktestDataConfig(
            data_type=NautilusDataType.Custom("MoexIndicativeRate"),
            catalog=location,
            custom_identifiers=["USD"],
        ),
    ]

    subscriptions = [fx]
    future = "USDRUBF-SPBFUT.MOEX"
    option = "SR280CA7-SPBOPT.MOEX"

    for board, name, identifier, receipt in [
        ("ROPD", "MoexOptionSettlement", option, at + 1),
        ("RFUD", "MoexFuturesSettlement", future, at - 1),
    ]:
        kind = DataType(name, None, identifier)
        subscriptions.append(kind)
        rows = _history(board, receipt).observations()
        catalog.write_custom_data([CustomData(kind, row) for row in rows])
        sources.append(
            BacktestDataConfig(
                data_type=NautilusDataType.Custom(name),
                catalog=location,
                instrument_ids=[InstrumentId.from_str(identifier)],
            ),
        )

    observed = []

    class Reader(Strategy):
        def on_start(self) -> None:
            for subscription in subscriptions:
                self.subscribe_data(subscription)

        def on_data(self, data: CustomData) -> None:
            assert self.clock.timestamp_ns() == data.ts_init
            observed.append((data.data_type.identifier, data.data.trade_date, data.ts_init))

    venue = BacktestVenueConfig(
        name="MOEX",
        oms_type=OmsType.NETTING,
        account_type=AccountType.CASH,
        book_type=BookType.L1_MBP,
        starting_balances=["100000 RUB"],
        fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
    )

    config = BacktestRunConfig(
        venues=[venue],
        data=sources,
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        chunk_size=chunk_size,
        raise_exception=True,
    )

    node = BacktestNode([config])
    try:
        node.build()
        node.add_strategy(config.id, Reader(StrategyConfig()))
        (result,) = node.run()
        assert result.iterations == 5
    finally:
        node.dispose()

    assert observed == [
        (future, "2026-12-28", at - 1),
        (future, "2026-12-29", at - 1),
        ("USD", "2026-12-29", at),
        (option, "2026-12-28", at + 1),
        (option, "2026-12-29", at + 1),
    ]


@pytest.mark.parametrize("chunk_size", [None, 1])
def test_backtest_node_routes_fixings_by_currency(tmp_path: Path, chunk_size: int | None) -> None:
    """
    Query only the named currency series without an artificial instrument definition.
    """
    at = 1_800_000_000_000_000_001
    name = "MoexIndicativeRate"
    catalog = ParquetDataCatalog(str(tmp_path))
    assets = ["USD", "EUR", "CNY"]
    for index, base in enumerate(assets):
        kind = DataType(name, None, base)

        row = MoexIndicativeRate(
            base,
            "2026-12-30",
            "19:00:00",
            "mc",
            "83.0028",
            "a" * 64,
            at + index,
            at + index,
        )

        catalog.write_custom_data([CustomData(kind, row)])

    observed = []

    class Reader(Strategy):
        def on_start(self) -> None:
            for base in assets:
                self.subscribe_data(DataType(name, None, base))

        def on_data(self, data: CustomData) -> None:
            observed.append((data.data_type.identifier, data.data.base_currency, data.ts_init))

    source = BacktestDataConfig(
        data_type=NautilusDataType.Custom(name),
        catalog=DataCatalogConfig(path=str(tmp_path)),
        custom_identifiers=["USD", "CNY"],
    )

    assert source.custom_identifiers == ["USD", "CNY"]
    assert source.instrument_id is None
    assert source.instrument_ids is None

    venue = BacktestVenueConfig(
        name="MOEX",
        oms_type=OmsType.NETTING,
        account_type=AccountType.CASH,
        book_type=BookType.L1_MBP,
        starting_balances=["100000 RUB"],
        fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
    )

    config = BacktestRunConfig(
        venues=[venue],
        data=[source],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        chunk_size=chunk_size,
        raise_exception=True,
    )

    node = BacktestNode([config])
    try:
        node.build()
        node.add_strategy(config.id, Reader(StrategyConfig()))
        (result,) = node.run()
        assert result.iterations == 2
        assert observed == [("USD", "USD", at), ("CNY", "CNY", at + 2)]
    finally:
        node.dispose()


@pytest.mark.parametrize("historical", [True, False])
def test_mislabeled_fixing_never_reaches_strategy(tmp_path: Path, historical: bool) -> None:
    """
    Reject a EUR row routed to the USD stream even without any instruments.
    """
    at = 1_800_000_000_000_000_001
    name = "MoexIndicativeRate"
    kind = DataType(name, None, "USD")
    day = "2026-12-30"
    row = MoexIndicativeRate("EUR", day, "19:00:00", "mc", "1.25", "a" * 64, at, at)
    wrong = CustomData(kind, row)
    received = []
    completed = []

    class Reader(Strategy):
        def on_start(self) -> None:
            if historical:
                self.request_data(
                    kind,
                    MOEX_ISS_CLIENT_ID,
                    params={"trade_date_from": day, "trade_date_to": day},
                )
            else:
                self.subscribe_data(kind)

        def on_historical_data(self, data: list[CustomData]) -> None:
            received.extend(data)

        def on_data(self, data: CustomData) -> None:
            received.append(data)

        def on_data_response(self, response: DataResponse) -> None:
            completed.append((response.completed, response.failure_reason))

    config = BacktestEngineConfig(
        bypass_logging=True,
        run_analysis=False,
        catalogs=[DataCatalogConfig(path=str(tmp_path))],
    )

    engine = BacktestEngine(config)
    try:
        engine.add_strategy(Reader(StrategyConfig()))

        if historical:
            ParquetDataCatalog(str(tmp_path)).write_custom_data([wrong])
            engine.add_data([CustomData(DataType(name, None, "EUR"), row)])
            engine.run()
            assert completed == [(True, "Inconsistent MOEX fixing currency")]
        else:
            engine.add_data([wrong])
            with pytest.raises(
                (ValueError, RuntimeError),
                match="Inconsistent MOEX fixing currency",
            ):
                engine.run()
        assert not received
    finally:
        engine.dispose()


def test_fixing_catalog_rejects_misplaced_currency(tmp_path: Path) -> None:
    """
    Reject a valid EUR observation discovered under the USD partition.
    """
    at = 1_800_000_000_000_000_001
    name = "MoexIndicativeRate"
    kind = DataType(name, None, "EUR")
    row = MoexIndicativeRate("EUR", "2026-12-30", "19:00:00", "mc", "1.25", "a" * 64, at, at)
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_custom_data([CustomData(kind, row)])
    (path,) = tmp_path.rglob("*.parquet")
    path.parent.rename(path.parent.with_name("USD"))

    with pytest.raises(OSError, match="does not match catalog directory"):
        catalog.query_custom_data(NautilusDataType.Custom(name), ["USD"])


def test_backtest_node_rejects_ambiguous_currency_selectors(tmp_path: Path) -> None:
    """
    Keep custom stream names distinct from instrument, bar and path selectors.
    """
    catalog = DataCatalogConfig(path=str(tmp_path))
    lookup = NautilusDataType.Custom("MoexIndicativeRate")

    for ids in (
        [],
        [""],
        ["USD", "USD"],
        ["USD/RUB"],
        [".."],
        ["USD.MOEX"],
        ["RUB"],
        ["usd"],
        ["US"],
        ["USD", "EUR1"],
    ):
        with pytest.raises(ValueError, match="custom_identifiers"):
            BacktestDataConfig(lookup, catalog, custom_identifiers=ids)
    with pytest.raises(ValueError, match="custom_identifiers"):
        BacktestDataConfig(
            lookup,
            catalog,
            instrument_id=InstrumentId.from_str("USDRUBF-SPBFUT.MOEX"),
            custom_identifiers=["USD"],
        )

    with pytest.raises(ValueError, match="custom_identifiers"):
        BacktestDataConfig(
            lookup,
            catalog,
            instrument_id=InstrumentId.from_str("USDRUBF-SPBFUT.MOEX"),
        )

    for kind in (NautilusDataType.QuoteTick, NautilusDataType.Custom("MoexFuturesSettlement")):
        with pytest.raises(ValueError, match="custom_identifiers"):
            BacktestDataConfig(kind, catalog, custom_identifiers=["USD"])


@pytest.mark.parametrize("visible", [False, True])
@pytest.mark.parametrize("at", [1_798_646_400_000_000_000, 1_800_000_000_000_000_001])
def test_indicative_rates_replay_on_receipt(tmp_path: Path, visible: bool, at: int) -> None:
    """
    Filter currency fixings by trade date and receipt in a native request.
    """
    day = "2026-12-30"
    body = json.dumps(
        {
            "securities": {
                "columns": ["tradedate", "tradetime", "secid", "rate", "clearing"],
                "data": [
                    ["2026-12-29", "19:00:00", "USD/RUB", 82.081, "mc"],
                    [day, "14:00:00", "USD/RUB", 82.081, "tc"],
                    [day, "19:00:00", "USD/RUB", 83.0028, "mc"],
                ],
            },
            "securities.cursor": {
                "columns": ["INDEX", "TOTAL", "PAGESIZE"],
                "data": [[0, 3, 100]],
            },
        },
    ).encode()
    kind = DataType("MoexIndicativeRate", None, "USD")
    rows = MoexIndicativeRate.from_response(body, at, "USD", "2026-12-29", day)
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_custom_data([CustomData(kind, r) for r in rows])
    observed = []
    completed = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.request_data(
                kind,
                MOEX_ISS_CLIENT_ID,
                params={"trade_date_from": day, "trade_date_to": day},
            )

        def on_historical_data(self, data: list[CustomData]) -> None:
            observed.extend(data)

        def on_data_response(self, response: DataResponse) -> None:
            completed.append((response.completed, response.failure_reason))

    config = BacktestEngineConfig(
        bypass_logging=True,
        run_analysis=False,
        catalogs=[DataCatalogConfig(path=str(tmp_path))],
    )

    anchor = _history("RFUD", at if visible else at - 1).observations()[0]
    engine = BacktestEngine(config)
    try:
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data(
            [
                CustomData(
                    DataType("MoexFuturesSettlement", None, str(anchor.instrument_id)),
                    anchor,
                ),
            ],
        )
        engine.run()
    finally:
        engine.dispose()

    assert completed == [(True, None)]
    assert all(r.ts_init == r.ts_event == at for r in observed)
    assert all(r.data.source_sha256 == hashlib.sha256(body).hexdigest() for r in observed)
    assert [(r.data.clearing, Decimal(r.data.rate)) for r in observed] == (
        [("tc", Decimal("82.081")), ("mc", Decimal("83.0028"))] if visible else []
    )


@pytest.mark.parametrize("board", ["RFUD", "ROPD"])
def test_latest_visible_daily_revision(board: str) -> None:
    """
    Preserve the earlier date when only the last settlement is refreshed.
    """
    at = 1_800_000_000_000_000_001
    first, last = _history(board, at).observations()
    revised = _history(board, at + 1).observations()[1]
    rows = [revised, last, first, last]
    select = (
        MoexFuturesSettlement.latest_visible
        if board == "RFUD"
        else MoexOptionSettlement.latest_visible
    )
    assert select(rows, at - 1) == []
    assert [r.ts_init for r in select(rows, at)] == [at, at]
    visible = select(rows, at + 1)
    assert [r.trade_date for r in visible] == [first.trade_date, last.trade_date]
    assert [r.ts_init for r in visible] == [at, at + 1]


def test_latest_visible_rates_reject_ambiguous_correction() -> None:
    """
    Keep independent clearing times and reject a conflicting latest receipt.
    """
    at = 1_798_646_400_000_000_000

    def fixing(time: str, code: str, rate: str, received: int) -> MoexIndicativeRate:
        return MoexIndicativeRate(
            "USD",
            "2026-12-30",
            time,
            code,
            rate,
            "a" * 64,
            received,
            received,
        )

    first = fixing("14:00:00", "tc", "82.081", at - 1)
    revised = fixing("14:00:00", "tc", "82.082", at)
    close = fixing("19:00:00", "mc", "83.0028", at)
    rows = [close, first, revised, close]
    select = MoexIndicativeRate.latest_visible
    assert [r.rate for r in select(rows, at - 1)] == ["82.081"]
    assert [r.rate for r in select(rows, at)] == ["82.082", "83.0028"]
    with pytest.raises(ValueError, match="ambiguous"):
        select([*rows, fixing("14:00:00", "tc", "82.083", at)], at)
    with pytest.raises(ValueError, match="invalid ISS indicative fixing"):
        select([fixing("19:00:00", "mc", "83.0028", at - 1)], at)


def test_futures_description_preserves_units_at_receipt(tmp_path: Path) -> None:
    """
    Keep the currency of execution distinct from the unit used to quote an index.
    """
    fields = {
        "SECID": "BTF7",
        "GROUP": "futures_forts",
        "TYPE": "futures",
        "ASSETCODE": "BTC",
        "FACEUNIT": "USD",
        "UNIT": "Index level in USD",
        "LOTSIZE": "1",
        "FRSTTRADE": "2026-10-22",
        "LSTTRADE": "2027-01-29",
        "LSTDELDATE": "2027-01-29",
    }

    names = "name title value type sort_order is_hidden precision"
    boards = (
        "secid boardid title board_group_id market_id market engine_id engine is_traded "
        "decimals history_from history_till listed_from listed_till is_primary currencyid unit"
    )
    board = ["BTF7", "RFUD", None, 45, 22, "forts", 4, "futures", 1, 0]

    page = {
        "description": {
            "columns": names.split(),
            "data": [[k, None, v, None, None, None, None] for k, v in fields.items()],
        },
        "boards": {
            "columns": boards.split(),
            "data": [[*board, None, None, "2026-10-21", None, 1, None, "P"]],
        },
    }

    body = json.dumps(page).encode()
    received = 1_798_000_000_000_000_001
    card = MoexFuturesDescription.from_response(body, received, "BTF7")
    kind = DataType("MoexFuturesDescription", None, str(card.instrument_id))
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_custom_data([CustomData(kind, card)])
    (stored,) = catalog.query_custom_data(
        NautilusDataType.Custom(kind.type_name),
        [str(card.instrument_id)],
    )
    assert custom_data_backend_kind(stored) == "native"
    assert stored.data.ts_init == stored.data.ts_event == received
    assert stored.data.source_sha256 == hashlib.sha256(body).hexdigest()
    assert stored.data.listed_from == "2026-10-21"
    assert stored.data.first_trade_date == "2026-10-22"
    assert stored.data.quotation == fields["UNIT"]
    assert stored.data.face_unit == "USD"
    assert stored.data.contract_lot == "1"
    with pytest.raises(ValueError, match="unexpected ISS board identity"):
        MoexFuturesDescription.from_response(body, received, "BTH7")


def _contract_card(first: str, received: int, secid: str = "USDRUBF") -> MoexFuturesDescription:
    return MoexFuturesDescription(
        InstrumentId.from_str(f"{secid}-SPBFUT.MOEX"),
        "USD",
        "RUB",
        "RUB per USD",
        "1000",
        "2022-04-23",
        first,
        "2100-01-01",
        "2100-01-01",
        "a" * 64,
        received,
        received,
    )


def test_issue_bound_history_rejects_mixed_pages_and_future_evidence() -> None:
    """
    Keep a reused symbol from silently importing another issue's settlement.
    """
    at = 1_800_000_000_000_000_001
    history = _history("RFUD", at)
    assert isinstance(history, MoexFuturesHistory)
    card = _contract_card("2026-12-28", at + 1)
    first, last = history.observations_for(card, at + 1)
    assert first.ts_init == first.ts_event == last.ts_init == at + 1
    assert first.source_sha256 == history.source_sha256
    assert history.observations()[0].ts_init == at

    with pytest.raises(ValueError, match="unavailable RFUD"):
        history.observations_for(card, at)
    with pytest.raises(ValueError, match="conflicts with contract"):
        history.observations_for(_contract_card("2026-12-29", at), at)
    with pytest.raises(ValueError, match="conflicts with contract"):
        history.observations_for(_contract_card("2026-12-28", at, "EURRUBF"), at)
    with pytest.raises(ValueError, match="observation clock"):
        history.observations_for(_contract_card("2026-12-28", at - 1), at - 1)

    kind, params = card.settlement_request("2026-12-28", "2026-12-29", at + 1)
    assert kind.identifier == str(card.instrument_id)
    assert kind.type_name == "MoexFuturesSettlement"
    assert params == {"trade_date_from": "2026-12-28", "trade_date_to": "2026-12-29"}

    with pytest.raises(ValueError, match="outside RFUD"):
        card.settlement_request("2026-12-27", "2026-12-29", at + 1)
    with pytest.raises(ValueError, match="outside RFUD"):
        card.check_bar_window(1, 2, at + 1)


def test_contract_config_requires_exact_mapping_coverage() -> None:
    """
    Pin all intervals for each RFUD mapping to one and only one issue.
    """
    card = _contract_card("2026-12-28", 100)
    security = MoexSecurity("futures", "forts", "RFUD", "USDRUBF")
    instruments = []

    for interval in ("1-HOUR", "10-MINUTE"):
        bar = BarType.from_str(f"{card.instrument_id}-{interval}-LAST-EXTERNAL")
        instruments.append((RussianBarMapping(bar, 4, 0, "1"), security))

    config = MoexDataClientConfig(instruments, futures=[card])
    assert config.futures is not None
    assert config.futures[0].instrument_id == card.instrument_id
    assert MoexDataClientConfig(instruments).futures is None
    other = _contract_card("2026-12-28", 100, "EURRUBF")
    for cards in ([], [card, card], [card, other], [other]):
        with pytest.raises(ValueError, match="RFUD"):
            MoexDataClientConfig(instruments, futures=cards)


def _reused_contract(
    identifier: InstrumentId,
    activation: int,
    received: int,
    *,
    definition_receipt: int | None = None,
) -> FuturesContract:
    return FuturesContract(
        identifier,
        Symbol("USDRUBF"),
        AssetClass.FX,
        "USD/RUB",
        activation,
        received + 100,
        Currency.from_str("RUB"),
        0,
        Price.from_str("1"),
        Quantity.from_int(1),
        Quantity.from_int(1),
        activation,
        activation if definition_receipt is None else definition_receipt,
    )


@pytest.mark.parametrize("chunk_size", [None, 1])
@pytest.mark.parametrize("daily", [False, True])
def test_reused_symbol_replay_excludes_prior_issue(
    tmp_path: Path,
    chunk_size: int | None,
    daily: bool,
) -> None:
    """
    Exclude a prior issue even when both observations arrived after activation.
    """
    identifier = InstrumentId.from_str("USDRUBF-SPBFUT.MOEX")
    received = 1_800_000_000_000_000_001
    activation = EFFECTIVE[1]

    contract = _reused_contract(identifier, activation, received)
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([contract])
    bar_type = BarType.from_str(f"{identifier}-1-HOUR-LAST-EXTERNAL")
    kind = DataType("MoexFuturesSettlement", None, str(identifier))
    storage = DataCatalogConfig(path=str(tmp_path))

    if daily:
        history = _history("RFUD", received)
        catalog.write_custom_data([CustomData(kind, row) for row in history.observations()])

        source = BacktestDataConfig(
            data_type=NautilusDataType.Custom(kind.type_name),
            instrument_id=identifier,
            catalog=storage,
        )
    else:
        price = Price.from_str("81")
        volume = Quantity.from_int(1)
        catalog.write_bars(
            [
                Bar(bar_type, price, price, price, price, volume, event, received)
                for event in [EFFECTIVE[0], activation + 3_600_000_000_000]
            ],
        )

        source = BacktestDataConfig(
            data_type=NautilusDataType.Bar,
            bar_types=[str(bar_type)],
            catalog=storage,
        )

    seen = []

    class Reader(Strategy):
        def on_start(self) -> None:
            if daily:
                self.subscribe_data(kind)
            else:
                self.subscribe_bars(bar_type)

        def on_data(self, data: CustomData) -> None:
            seen.append(data.data.trade_date)

        def on_bar(self, bar: Bar) -> None:
            seen.append(bar.ts_event)

    venue = BacktestVenueConfig(
        name="MOEX",
        oms_type=OmsType.NETTING,
        account_type=AccountType.MARGIN,
        book_type=BookType.L1_MBP,
        base_currency=Currency.from_str("RUB"),
        starting_balances=["100000 RUB"],
        fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
    )

    config = BacktestRunConfig(
        venues=[venue],
        data=[source],
        engine=BacktestEngineConfig(bypass_logging=True, run_analysis=False),
        chunk_size=chunk_size,
        raise_exception=True,
    )

    node = BacktestNode([config])
    try:
        node.build()
        node.add_strategy(config.id, Reader(StrategyConfig()))
        (result,) = node.run()
        assert result.iterations == 1
        assert seen == ["2026-12-29" if daily else activation + 3_600_000_000_000]
    finally:
        node.dispose()


@pytest.mark.parametrize("current", [False, True])
def test_reused_symbol_history_filters_before_cache_and_strategy(
    tmp_path: Path,
    current: bool,
) -> None:
    """
    History and cache must agree even if an entire response belongs to a prior issue.
    """
    identifier = InstrumentId.from_str("USDRUBF-SPBFUT.MOEX")
    received = 1_800_000_000_000_000_000
    activation = EFFECTIVE[1]
    contract = _reused_contract(identifier, activation, received)
    bar_type = BarType.from_str(f"{identifier}-1-HOUR-LAST-EXTERNAL")
    price = Price.from_str("81")
    size = Quantity.from_int(1)
    events = [EFFECTIVE[0], activation + 3_600_000_000_000] if current else [EFFECTIVE[0]]
    bars = [Bar(bar_type, price, price, price, price, size, event, received) for event in events]
    quotes = [QuoteTick(identifier, price, price, size, size, event, received) for event in events]
    kind = DataType("MoexFuturesSettlement", None, str(identifier))
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_bars(bars)
    catalog.write_quotes(quotes)
    rows = _history("RFUD", received).observations()
    catalog.write_custom_data([CustomData(kind, row) for row in rows[: len(events)]])
    observed_bars = []
    observed_quotes = []
    days = []
    completed = []

    class Reader(Strategy):
        def on_start(self) -> None:
            start = datetime.fromtimestamp(received // 1_000_000_000, tz=UTC)
            self.request_bars(bar_type, start=start)
            self.request_quotes(identifier, start=start)
            self.request_data(
                kind,
                MOEX_ISS_CLIENT_ID,
                params={"trade_date_from": "2026-12-28", "trade_date_to": "2026-12-29"},
            )

        def on_historical_bars(self, bars: list[Bar]) -> None:
            observed_bars.extend(row.ts_event for row in bars)

        def on_historical_quotes(self, quotes: list[QuoteTick]) -> None:
            observed_quotes.extend(row.ts_event for row in quotes)

        def on_historical_data(self, data: list[CustomData]) -> None:
            days.extend(row.data.trade_date for row in data)

        def on_data_response(self, response: DataResponse) -> None:
            completed.append((response.completed, response.failure_reason))

    config = BacktestEngineConfig(
        bypass_logging=True,
        run_analysis=False,
        catalogs=[DataCatalogConfig(path=str(tmp_path))],
    )

    engine = BacktestEngine(config)
    try:
        engine.add_venue(
            venue=identifier.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            book_type=BookType.L1_MBP,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("100000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(contract)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data([Bar(bar_type, price, price, price, price, size, received, received)])
        engine.run()
        assert completed == [(True, None)] * 3
        assert observed_bars == observed_quotes == events[1:]
        assert days == (["2026-12-29"] if current else [])
        assert all(row.ts_event > activation for row in engine.cache.bars(bar_type) or [])
        assert all(row.ts_event >= activation for row in engine.cache.quotes(identifier) or [])
    finally:
        engine.dispose()


async def _run_feed(factory: type[DataClientFactory], reader: Strategy) -> None:
    node = (
        LiveNode.builder("MOEX", TraderId("MOEX-001"), Environment.SANDBOX)
        .with_reconciliation(False)
        .with_timeout_portfolio_secs(0)
        .with_delay_post_stop_secs(0)
        .with_timeout_disconnection_secs(1)
        .add_data_client("MOEX", factory, DataClientConfig())
        .build()
    )
    node.add_strategy(reader)
    timeout = asyncio.get_running_loop().call_later(5, node.handle().stop)
    try:
        await node.run_async()
    finally:
        timeout.cancel()
        node.dispose()


@pytest.mark.asyncio
async def test_reused_symbol_stream_matches_replay() -> None:
    """
    Run the same subscription against replay and a delayed live data feed.
    """
    identifier = InstrumentId.from_str("USDRUBF-SPBFUT.MOEX")
    received = 1_800_000_000_000_000_000
    activation = EFFECTIVE[1]
    contract = _reused_contract(identifier, activation, received)
    price = Price.from_str("81")
    size = Quantity.from_int(1)
    events = [activation, EFFECTIVE[0], activation + 1]
    quotes = [
        QuoteTick(identifier, price, price, size, size, event, received + i)
        for i, event in enumerate(events)
    ]

    class Feed(MarketDataClient):
        async def _connect(self):
            self._handle_instrument(contract)

        async def _disconnect(self):
            pass

        async def _subscribe_quotes(self, command):
            assert command.instrument_ids == [identifier]

            for quote in quotes:
                self._handle_data(quote)

        async def _unsubscribe_quotes(self, command):
            pass

    class Factory(DataClientFactory):
        @staticmethod
        def create(**kwargs: object) -> object:
            return Feed(**kwargs, venue=identifier.venue)

    class Reader(Strategy):
        def on_start(self):
            self.subscribe_quotes(identifier)

        def on_quote(self, quote):
            observed.append((quote.ts_event, self.cache.quote(identifier).ts_event))

            if quote.ts_event == events[-1]:
                self.shutdown_system("Received the last quote")

    expected = [(activation, activation), (activation + 1, activation + 1)]
    observed = []
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=identifier.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            book_type=BookType.L1_MBP,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("100000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(contract)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data(quotes)
        engine.run()
        assert observed == expected
    finally:
        engine.dispose()

    observed.clear()
    await _run_feed(Factory, Reader(StrategyConfig()))
    assert observed == expected


@pytest.mark.asyncio
async def test_live_cache_price_after_late_definition() -> None:
    """
    Keep the old raw quote while isolating prices, sessions and permissions by issue.
    """
    identifier = InstrumentId.from_str("USDRUBF-SPBFUT.MOEX")
    received = 1_800_000_000_000_000_000
    activation = EFFECTIVE[1]
    contract = _reused_contract(identifier, activation, received)
    old = Price.from_str("81")
    fresh = Price.from_str("82")
    size = Quantity.from_int(1)
    observed = []

    class Feed(MarketDataClient):
        async def _connect(self):
            pass

        async def _disconnect(self):
            pass

        async def _subscribe_trades(self, command):
            assert command.instrument_ids == [identifier]
            self._handle_data(
                InstrumentStatus(
                    identifier,
                    MarketStatusAction.TRADING,
                    EFFECTIVE[0],
                    received,
                    trading_event=InstrumentStatus.order_entry_event(limit=True, market=False),
                    is_trading=True,
                ),
            )
            self._handle_data(
                InstrumentClose(
                    identifier,
                    old,
                    InstrumentCloseType.CONTRACT_EXPIRED,
                    EFFECTIVE[0],
                    received,
                ),
            )
            self._handle_data(QuoteTick(identifier, old, old, size, size, EFFECTIVE[0], received))
            self._handle_instrument(contract)
            self._handle_data(
                TradeTick(
                    identifier,
                    fresh,
                    size,
                    AggressorSide.BUY,
                    TradeId("T-NEW"),
                    activation,
                    received + 1,
                ),
            )

        async def _unsubscribe_trades(self, command):
            pass

    class Factory(DataClientFactory):
        @staticmethod
        def create(**kwargs: object) -> object:
            return Feed(**kwargs, venue=identifier.venue)

    class Reader(Strategy):
        def on_start(self):
            self.subscribe_trades(identifier)

        def on_trade(self, trade):
            lookup = self.cache.price_at_receipt
            assert lookup(identifier, PriceType.LAST, received) is None
            assert lookup(identifier, PriceType.LAST, received + 1) == fresh
            assert lookup(identifier, PriceType.BID, received + 1) is None
            assert lookup(identifier, PriceType.LAST, contract.expiration_ns) is None
            observed.append(
                (
                    self.cache.instrument(trade.instrument_id).activation_ns,
                    self.cache.quote(identifier).bid_price,
                    self.cache.order_entry_permissions(identifier),
                    self.cache.continuous_trading_session(identifier),
                    self.cache.instrument_close(identifier),
                    self.cache.price(identifier, PriceType.BID),
                    self.cache.price(identifier, PriceType.LAST),
                ),
            )
            self.shutdown_system("Observed the new contract")

    await _run_feed(Factory, Reader(StrategyConfig()))
    assert observed == [(activation, old, None, None, None, None, fresh)]


@pytest.mark.parametrize(
    ("board", "identifier", "points"),
    [("RFUD", "USDRUBF-SPBFUT.MOEX", 81), ("ROPD", "SR280CA7-SPBOPT.MOEX", 3)],
)
def test_indicative_price_requires_visible_matching_fixing(
    board: str,
    identifier: str,
    points: int,
) -> None:
    """
    Convert synthetic point terms at the exact clearing instant.
    """
    received = 1_800_000_000_000_000_001
    previous, current = _history(board, received).observations()
    price = current.indicative_price_kopecks
    position = current.indicative_position_kopecks
    terms = _variation_terms(identifier, received)
    foreign = terms.replace('"RUB"', '"USD"')
    day = "2026-12-29"
    body = json.dumps(
        {
            "securities": {
                "columns": ["tradedate", "tradetime", "secid", "rate", "clearing"],
                "data": [
                    [day, "14:00:00", "USD/RUB", 1.5, "tc"],
                    [day, "19:00:00", "USD/RUB", 1.25, "mc"],
                ],
            },
            "securities.cursor": {
                "columns": ["INDEX", "TOTAL", "PAGESIZE"],
                "data": [[0, 2, 100]],
            },
        },
    ).encode()
    earlier, fixing = MoexIndicativeRate.from_response(body, received + 1, "USD", day, day)
    at = EFFECTIVE[1]
    with pytest.raises(ValueError, match="fixing"):
        MoexIndicativeRate.from_response(body, at - 1, "USD", day, day)
    _, intraday = MoexIndicativeRate.from_response(body, at, "USD", day, day)
    assert intraday.ts_init == at
    assert price(foreign, at, received, intraday) == points * 1500
    assert price(terms, at, received) == points * 1200
    assert price(foreign, at, received + 1, fixing) == points * 1500

    expected = 1500 if board == "RFUD" else 0

    for contracts in (0, 5, -5):
        assert position(previous, foreign, contracts, EFFECTIVE, received + 1, fixing) == (
            expected * contracts
        )

    for book, clock, rate in [
        (terms, received + 1, fixing),
        (foreign, received, fixing),
        (foreign, received + 1, earlier),
        (foreign, received + 1, None),
        (foreign.replace('"USD"', '"CNY"'), received + 1, fixing),
    ]:
        with pytest.raises(ValueError, match="fixing"):
            price(book, at, clock, rate)
        with pytest.raises(ValueError, match="fixing"):
            position(previous, book, 2, EFFECTIVE, clock, rate)


def test_indicative_position_rounds_each_price_before_subtraction() -> None:
    """
    At 0.0049 RUB/point, 80 and 81 points round to 39 and 40 kopecks.
    """
    received = 1_800_000_000_000_000_001
    previous, current = _history("RFUD", received).observations()
    position = current.indicative_position_kopecks
    terms = json.loads(_variation_terms(str(current.instrument_id), received))
    tick = terms[1]["money"]["quotation"]["Points"]
    tick["tick_value"] = "0.001225"
    book = json.dumps(terms)
    assert position(previous, book, -5, EFFECTIVE, received) == -5
    with pytest.raises(ValueError, match="ordered settlement"):
        position(current, book, 2, EFFECTIVE, received)
    with pytest.raises(ValueError, match="coverage"):
        position(previous, json.dumps(terms[1:]), 2, EFFECTIVE, received)
    with pytest.raises(ValueError, match="incompatible indicative"):
        position(previous, book.replace('"RUB"', '"USD"', 1), 2, EFFECTIVE, received)
    tick["tick_value"] = "1000000000000000000"
    with pytest.raises(ValueError, match="position overflow"):
        position(previous, json.dumps(terms), 2**63 - 1, EFFECTIVE, received)


def test_moex_spread_expires_with_option_pair() -> None:
    """
    Reject an expired spread even when the reference and target futures still trade.
    """
    rub = Currency.from_str("RUB")
    size = Quantity.from_int(1)
    target = _reused_contract(InstrumentId.from_str("SiH7-SPBFUT.MOEX"), 1, 400)
    reference = _reused_contract(InstrumentId.from_str("SiM7-SPBFUT.MOEX"), 1, 400)

    def option(code: str, kind: OptionKind) -> OptionContract:
        return OptionContract(
            instrument_id=InstrumentId.from_str(f"{code}-SPBOPT.MOEX"),
            raw_symbol=Symbol(code),
            asset_class=AssetClass.FX,
            underlying="SiH7",
            underlying_instrument_id=target.id,
            option_kind=kind,
            strike_price=Price.from_str("100"),
            strike_currency=rub,
            quote_currency=rub,
            settlement_currency=rub,
            activation_ns=1,
            expiration_ns=300,
            price_precision=0,
            price_increment=Price.from_str("1"),
            multiplier=size,
            lot_size=size,
            ts_event=1,
            ts_init=1,
        )

    call = option("SiC", OptionKind.CALL)
    put = option("SiP", OptionKind.PUT)
    seen = []

    class Reader(Strategy):
        calculator: GreeksCalculator

        def on_start(self) -> None:
            self.calculator = GreeksCalculator(self.cache, self.clock)
            self.subscribe_quotes(reference.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == 200:
                self.calculator.cache_futures_spread(call.id, put.id, reference.id)
            seen.append(self.calculator.get_cached_futures_spread_price(target.id))

    def quote(key: InstrumentId, value: str, at: int) -> QuoteTick:
        price = Price.from_str(value)
        return QuoteTick(key, price, price, size, size, at, at)

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=target.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=rub,
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )

        for instrument in (target, reference, call, put):
            engine.add_instrument(instrument)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data([quote(call.id, "5", 110)])
        engine.add_data([quote(put.id, "3", 120)])
        engine.add_data([quote(reference.id, "105", 200), quote(reference.id, "106", 301)])
        engine.run()
    finally:
        engine.dispose()

    assert seen == [Price.from_str("102"), None]


def test_moex_future_greeks_use_strategy_clock_and_quote_receipt() -> None:
    """
    Exclude a delayed quote before delivery and stop valuing at expiry.
    """
    contract = _reused_contract(InstrumentId.from_str("USDRUBF-SPBFUT.MOEX"), 1, 400)
    price = Price.from_str("100")
    size = Quantity.from_int(1)
    seen = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(contract.id)

        def on_quote(self, quote: QuoteTick) -> None:
            lookup = self.cache.price_at_receipt
            assert lookup(contract.id, PriceType.MID, quote.ts_init - 1) is None
            assert lookup(contract.id, PriceType.MID, quote.ts_init) == price
            assert lookup(contract.id, PriceType.MID, contract.expiration_ns) is None
            calculator = GreeksCalculator(self.cache, self.clock)
            for at in (quote.ts_init - 1, 0, quote.ts_init, contract.expiration_ns):
                result = calculator.instrument_greeks(contract.id, ts_event=at)
                seen.append(result.ts_event if result is not None else None)

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=contract.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(contract)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data([QuoteTick(contract.id, price, price, size, size, 100, 200)])
        engine.run()
    finally:
        engine.dispose()

    assert seen == [None, 200, 200, None]


def test_moex_contract_open_position_valuation() -> None:
    """
    Reject a queued order from before activation and value a fresh fill.
    """
    contract = _reused_contract(InstrumentId.from_str("USDRUBF-SPBFUT.MOEX"), 50, 400)
    source = _reused_contract(InstrumentId.from_str("SiM8-SPBFUT.MOEX"), 1, 400)
    size = Quantity.from_int(1)
    seen = []
    denied = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(source.id)
            self.subscribe_quotes(contract.id)

        def on_order_denied(self, event) -> None:
            denied.append(str(event.reason))

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.instrument_id == source.id:
                self.queued = self.order_factory.market(contract.id, OrderSide.BUY, size)
                return

            if quote.ts_init == 100:
                self.submit_order(self.queued)
                return

            if quote.ts_init == 150:
                self.submit_order(self.order_factory.market(contract.id, OrderSide.BUY, size))
                return

            (position,) = self.cache.positions_open(instrument_id=contract.id)
            assert position.history_visible_at(contract, 150)
            assert not position.history_visible_at(contract, 149)
            assert self.cache.has_contract_position_conflict(contract.id, cutoff_ns=149)
            assert not self.cache.has_contract_position_conflict(contract.id, cutoff_ns=150)
            seen.append(
                (
                    position.quantity,
                    self.cache.has_contract_order_conflict(contract.id),
                    self.cache.has_contract_order_conflict(contract.id, position.account_id),
                    self.cache.has_contract_position_conflict(contract.id),
                    self.cache.has_contract_position_conflict(contract.id, position.account_id),
                    self.portfolio.unrealized_pnl(contract.id, quote.bid_price),
                    self.portfolio.net_exposure(contract.id, quote.bid_price),
                ),
            )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=contract.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(source)
        engine.add_instrument(contract)
        engine.add_strategy(Reader(StrategyConfig()))
        price = Price.from_str("100")
        engine.add_data([QuoteTick(source.id, price, price, size, size, 10, 10)])
        ticks = []

        for at, value in [(100, "100"), (150, "100"), (200, "102")]:
            price = Price.from_str(value)
            ticks.append(QuoteTick(contract.id, price, price, size, size, at, at))
        engine.add_data(ticks)
        engine.run()
    finally:
        engine.dispose()

    assert len(denied) == 1
    assert "outside contract lifetime" in denied[0]
    assert seen == [
        (size, False, False, False, False, Money.from_str("2 RUB"), Money.from_str("102 RUB")),
    ]


@pytest.mark.parametrize("receipt", [120, 200])
def test_moex_order_history_uses_acceptance_receipt(receipt: int) -> None:
    """
    Distinguish the original order decision from the delayed acceptance in replay.
    """
    contract = _reused_contract(InstrumentId.from_str("USDRUBF-SPBFUT.MOEX"), 50, 400)
    size = Quantity.from_int(1)
    price = Price.from_str("100")
    seen = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(contract.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == 100:
                self.submit_order(
                    self.order_factory.limit(
                        contract.id,
                        OrderSide.BUY,
                        size,
                        Price.from_str("95"),
                    ),
                )
                return

            if quote.ts_init == receipt:
                return

            (working,) = self.cache.orders_open(instrument_id=contract.id)
            check = self.cache.has_contract_order_conflict
            seen.append(
                (
                    working.ts_init,
                    working.last_event.ts_init,
                    check(contract.id),
                    check(contract.id, working.account_id, cutoff_ns=receipt - 1),
                    check(contract.id, cutoff_ns=receipt),
                ),
            )

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=contract.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
            latency_model=StaticLatencyModel(insert_latency_nanos=20),
        )
        engine.add_instrument(contract)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data(
            [QuoteTick(contract.id, price, price, size, size, t, t) for t in (100, receipt, 300)],
        )
        engine.run()
    finally:
        engine.dispose()

    assert seen == [(100, receipt, False, True, False)]


def test_moex_contract_admission_at_definition_receipt() -> None:
    """
    Reject an early order and admit a new decision exactly at definition receipt.
    """
    contract = _reused_contract(
        InstrumentId.from_str("USDRUBF-SPBFUT.MOEX"),
        50,
        400,
        definition_receipt=101,
    )
    size = Quantity.from_int(1)
    price = Price.from_str("100")
    releases = []
    denied = []
    accepted = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(contract.id)

        def on_quote(self, quote: QuoteTick) -> None:
            order = self.order_factory.limit(contract.id, OrderSide.BUY, size, Price.from_str("95"))
            releases.append(self.cache.can_release_order(order, cutoff_ns=quote.ts_init))
            self.submit_order(order)

        def on_order_denied(self, event) -> None:
            denied.append(event.ts_init)

        def on_order_accepted(self, event) -> None:
            accepted.append(event.ts_init)

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=contract.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(contract)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data(
            [QuoteTick(contract.id, price, price, size, size, t, t) for t in (100, 101)],
        )
        engine.run()
    finally:
        engine.dispose()

    assert releases == [False, True]
    assert denied == [100]
    assert accepted == [101]


@pytest.mark.parametrize("receipt", [499, 500, 501])
def test_moex_resting_order_excludes_late_quote(receipt: int) -> None:
    """
    Distinguish the final executable quote from a late observation of the same price.
    """
    contract = _reused_contract(InstrumentId.from_str("USDRUBF-SPBFUT.MOEX"), 50, 400)
    size = Quantity.from_int(1)
    price = Price.from_str("100")
    limit = Price.from_str("95")
    events = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(contract.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == 100:
                self.submit_order(self.order_factory.limit(contract.id, OrderSide.BUY, size, limit))

        def on_order_accepted(self, event) -> None:
            events.append(("accepted", event.ts_init))

        def on_order_canceled(self, event) -> None:
            events.append(("canceled", event.ts_init))

        def on_order_filled(self, event) -> None:
            events.append(("filled", event.ts_init))

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=contract.id.venue,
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
                QuoteTick(contract.id, price, price, size, size, 100, 100),
                QuoteTick(contract.id, limit, limit, size, size, 499, receipt),
            ],
        )
        engine.run()
    finally:
        engine.dispose()

    expiry = contract.expiration_ns
    terminal = ("filled", receipt) if receipt < expiry else ("canceled", expiry)
    assert events == [("accepted", 100), terminal]


def _assert_snapshot_staging(
    cache: Cache,
    replay: Cache,
    frame: tuple[str, bytes],
    later: tuple[str, bytes],
) -> None:
    for target in (cache, replay):
        with pytest.raises(ValueError, match="different bytes"):
            target.add(frame[0], later[1])
        assert target.get(frame[0]) == frame[1]
    with pytest.raises(ValueError, match="MOEX snapshot index mismatch"):
        Cache().add(frame[0], later[1])
    staged = Cache()
    staged.add(*frame)
    blob = staged.get(frame[0])
    assert blob is not None
    assert staged.position_snapshot_location(frame[0]) is None
    staged.restore_snapshot_blob(frame[0], blob)
    expected = replay.position_snapshot_location(frame[0])
    assert staged.position_snapshot_location(frame[0]) == expected


@pytest.mark.parametrize("settled", [False, True])
def test_moex_future_requires_explicit_expiry_price(settled: bool) -> None:
    """
    Wait for the contract close and keep the exact settlement despite forced slippage.
    """
    contract = _reused_contract(InstrumentId.from_str("USDRUBF-SPBFUT.MOEX"), 50, 400)
    size = Quantity.from_int(1)
    price = Price.from_str("100")
    final_price = Price.from_str("110")
    fee = Money.from_str("1 RUB")
    fills = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(contract.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == 100:
                self.submit_order(self.order_factory.market(contract.id, OrderSide.BUY, size))

        def on_order_filled(self, event) -> None:
            fills.append((event.ts_init, event.last_px, event.commission))

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=contract.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=FixedFeeModel(fee),
            fill_model=DefaultFillModel(prob_slippage=1.0, random_seed=42),
        )
        engine.add_instrument(contract)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data(
            [
                QuoteTick(contract.id, price, price, size, size, 100, 100),
                QuoteTick(contract.id, price, price, size, size, 499, 500),
            ],
        )

        if settled:
            engine.add_data(
                [
                    InstrumentClose(
                        contract.id,
                        final_price,
                        InstrumentCloseType.CONTRACT_EXPIRED,
                        contract.expiration_ns,
                        receipt,
                    )
                    for receipt in (510, 520)
                ],
            )
        engine.run()
        account = engine.cache.account_for_venue(contract.id.venue)
        balance = Money.from_str("10007 RUB" if settled else "9999 RUB")
        pnl = Money.from_str("7 RUB" if settled else "-1 RUB")
        key = f"settlement.unresolved.{contract.id}"
        summary = engine.get_result().summary
        if settled:
            assert key not in summary
            (closed,) = engine.cache.positions_closed(instrument_id=contract.id)
            restored = Position.from_dict(closed.to_dict())
            engine.cache.snapshot_position(closed)
            (snapshot,) = engine.cache.position_snapshots(closed.id)
            assert snapshot.has_snapshot_id_for(closed.id)
            frame = engine.cache.snapshot_position_encoded(closed)
            assert engine.cache.snapshot_position_encoded(closed) == frame
            replay = Cache()
            replay.restore_snapshot_blob(*frame)
            assert replay.position_snapshot_location(frame[0]) == (closed.id, 0)
            (recovered,) = replay.position_snapshots(closed.id)
            assert recovered.id == snapshot.id
            assert recovered.realized_pnl == pnl
            assert not closed.has_snapshot_id_for(closed.id)
            assert not snapshot.has_snapshot_id_for(snapshot.id)
            assert engine.portfolio.realized_pnl(contract.id) == pnl
            for position in (closed, restored, snapshot, recovered):
                assert not position.history_visible_at(contract, 509)
                assert position.history_visible_at(contract, 510)
                info = position.events()[-1].info
                assert info is not None
                close = InstrumentClose.from_dict(json.loads(info["moex_expiration_close"]))
                assert close.ts_event == contract.expiration_ns
                assert close.ts_init == 510
                assert close.close_price == final_price
        else:
            assert summary[key] == "missing-future-close"
        assert account.balance_total() == balance
        assert engine.portfolio.realized_pnl(contract.id) == pnl
        assert engine.portfolio.net_position(contract.id) == (0 if settled else 1)
        assert len(engine.cache.positions_open(instrument_id=contract.id)) == int(not settled)
        if settled:
            # Append a different closed cycle whose last receipt is still pending.
            (original,) = engine.cache.positions_closed(instrument_id=contract.id)
            first, last = original.events()
            foreign = first.to_dict()
            foreign["account_id"] = "MOEX-FOREIGN"
            other = Position(contract, OrderFilled.from_dict(foreign))
            assert other.id == original.id
            foreign_frame = Cache().snapshot_position_encoded(other)
            with pytest.raises(ValueError, match="changes instrument or account"):
                replay.restore_snapshot_blob(*foreign_frame)
            assert replay.position_snapshot_bytes(original.id) == [frame[1]]
            with pytest.raises(ValueError, match="changes instrument or account"):
                engine.cache.snapshot_position(other)
            assert len(engine.cache.position_snapshots(original.id)) == 1
            assert engine.portfolio.realized_pnl(contract.id, account.id) == pnl
            entry = first.to_dict()
            exit_fill = last.to_dict()
            entry["event_id"] = str(UUID4())
            exit_fill["event_id"] = str(UUID4())
            exit_fill["ts_init"] = 600
            delayed = Position(contract, OrderFilled.from_dict(entry))
            delayed.apply(OrderFilled.from_dict(exit_fill))
            assert engine.portfolio.statistics().pnls["RUB"]["PnL (total)"] == 7
            engine.cache.snapshot_position(delayed)
            later = engine.cache.snapshot_position_encoded(delayed)
            _assert_snapshot_staging(engine.cache, replay, frame, later)
            with pytest.raises(ValueError, match="MOEX snapshot index mismatch"):
                Cache().restore_snapshot_blob(frame[0], later[1])
            with pytest.raises(ValueError, match="MOEX snapshot index mismatch"):
                replay.restore_snapshot_blob(later[0], frame[1])
            assert replay.position_snapshot_bytes(original.id) == [frame[1]]
            replay.restore_snapshot_blob(*later)
            assert replay.position_snapshot_location(later[0]) == (original.id, 1)
            with pytest.raises(ValueError, match="unavailable MOEX snapshot history"):
                engine.portfolio.statistics()
            with pytest.raises(RuntimeError, match="unavailable MOEX snapshot history"):
                engine.get_result()
            assert engine.portfolio.realized_pnl(contract.id, account.id) is None
            assert engine.portfolio.build_snapshot(account.id) is None
            with pytest.raises(RuntimeError, match="realized PnLs"):
                engine.portfolio.realized_pnls(contract.id.venue, account.id)
    finally:
        engine.dispose()

    expected = [(100, Price.from_str("101"), fee)]
    if settled:
        expected.append((510, final_price, fee))
    assert fills == expected


def test_si_expiry_reconciles_final_price_and_four_receipts() -> None:
    """
    Reject invalid Si prices before emitting a native close.
    """
    expiry = 1_797_523_200_000_000_000
    day = 86_400_000_000_000
    archived = expiry + day
    identifier = InstrumentId.from_str("SiZ6-SPBFUT.MOEX")

    card = MoexFuturesDescription(
        identifier,
        "Si",
        "RUB",
        "RUB",
        "1000",
        "2026-12-15",
        "2026-12-16",
        "2026-12-17",
        "2026-12-17",
        "a" * 64,
        archived + 2,
        archived + 2,
    )

    def contract(start: int, step: str = "1") -> FuturesContract:
        return FuturesContract(
            identifier,
            Symbol("SiZ6"),
            AssetClass.FX,
            "USD/RUB",
            start,
            expiry,
            Currency.from_str("RUB"),
            0,
            Price.from_str(step),
            Quantity.from_int(1),
            Quantity.from_int(1),
            start,
            archived + 3,
        )

    columns = "BOARDID SECID TRADEDATE SETTLEPRICE SWAPRATE SWAPRATE_CURR OPENPOSITION"
    last = "2026-12-17"

    page = {
        "history": {
            "columns": columns.split(),
            "data": [["RFUD", "SiZ6", last, 83285, 0, None, 0]],
        },
        "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 1, 100]]},
    }

    body = json.dumps(page).encode()
    with pytest.raises(ValueError, match="past Moscow dates"):
        MoexFuturesHistory.from_response(body, expiry, "SiZ6", last, last)
    history = MoexFuturesHistory.from_response(body, archived + 1, "SiZ6", last, last)
    confirm = history.si_expiration_close
    future = contract(expiry - day)
    effective = "2026-12-18"
    rate = "83.2852"
    now = archived + 4
    close = confirm(card, future, rate, effective, expiry, now)
    assert close.instrument_id == identifier
    assert close.close_type == InstrumentCloseType.CONTRACT_EXPIRED
    assert close.close_price == Price.from_str("83285")
    assert close.ts_event == expiry
    assert close.ts_init == archived + 3
    assert confirm(card, future, rate, effective, now, now).ts_init == now

    for instrument, value, date, receipt, cutoff in [
        (future, "83.2855", effective, now, now),
        (future, rate, last, now, now),
        (future, rate, effective, now + 1, now),
        (future, rate, effective, expiry, archived + 2),
        (contract(expiry - 2 * day), rate, effective, now, now),
        (contract(expiry - day, "5"), rate, effective, now, now),
    ]:
        with pytest.raises(ValueError, match="Si"):
            confirm(card, instrument, value, date, receipt, cutoff)


def _equity_expiry(
    kind: OptionKind = OptionKind.CALL,
) -> tuple[OptionContract, MoexOptionDescription, int]:
    rub = Currency.from_str("RUB")
    activation = int(datetime(2026, 12, 8, tzinfo=UTC).timestamp()) * 1_000_000_000
    expiry = int(datetime(2026, 12, 30, 16, tzinfo=UTC).timestamp()) * 1_000_000_000

    contract = OptionContract(
        instrument_id=InstrumentId.from_str("TEST-SPBOPT.MOEX"),
        raw_symbol=Symbol("TEST"),
        asset_class=AssetClass.EQUITY,
        underlying="SVCB",
        option_kind=kind,
        strike_price=Price.from_str("9.50"),
        strike_currency=rub,
        quote_currency=rub,
        settlement_currency=rub,
        activation_ns=activation,
        expiration_ns=expiry + 8 * 3600 * 1_000_000_000,
        price_precision=2,
        price_increment=Price.from_str("0.01"),
        multiplier=Quantity.from_int(100),
        lot_size=Quantity.from_int(1),
        ts_event=activation,
        ts_init=activation,
        premium_style=OptionPremiumStyle.UPFRONT,
        exercise_style=ExerciseStyle.EUROPEAN,
        settlement_type=SettlementType.CASH,
        info={"moex_last_trade_ns": expiry},
    )

    receipt = contract.expiration_ns + 100

    card = MoexOptionDescription(
        contract.id,
        "SVCB",
        "C" if kind == OptionKind.CALL else "P",
        "9.50",
        "100",
        "RUB",
        False,
        "2026-12-08",
        "2026-12-30",
        "2026-12-08",
        "2026-12-30",
        "2026-12-30",
        "19:00:00",
        "a" * 64,
        receipt,
        receipt,
    )

    return contract, card, expiry


def test_option_config_pins_each_interval_alongside_futures() -> None:
    """
    Reject incomplete or conflicting ROPD mappings before creating the client.
    """
    _, card, _ = _equity_expiry()
    future = _contract_card("2026-12-28", 100)
    security = MoexSecurity("futures", "options", "ROPD", "TEST")
    instruments = []

    for interval in ("1-HOUR", "10-MINUTE"):
        bar = BarType.from_str(f"{card.instrument_id}-{interval}-LAST-EXTERNAL")
        instruments.append((RussianBarMapping(bar, 2, 0, "1"), security))

    bar = BarType.from_str(f"{future.instrument_id}-1-HOUR-LAST-EXTERNAL")
    instruments.append(
        (RussianBarMapping(bar, 4, 0, "1"), MoexSecurity("futures", "forts", "RFUD", "USDRUBF")),
    )
    config = MoexDataClientConfig(instruments, options=[card], futures=[future])
    assert config.options is not None
    assert config.options[0].instrument_id == card.instrument_id
    assert config.futures is not None
    assert config.futures[0].instrument_id == future.instrument_id
    assert MoexDataClientConfig(instruments).options is None

    for cards in ([], [card, card]):
        with pytest.raises(ValueError, match="ROPD"):
            MoexDataClientConfig(instruments, options=cards)
    with pytest.raises(ValueError, match="ROPD"):
        MoexDataClientConfig(instruments[-1:], options=[card])
    other = MoexSecurity("futures", "options", "ROPD", "OTHER")
    with pytest.raises(ValueError, match="ROPD"):
        MoexDataClientConfig([instruments[0], (instruments[1][0], other)], options=[card])


def test_option_requests_obey_listing_boundaries_and_receipt() -> None:
    """
    Include the final Moscow date and exclude the following midnight.
    """
    _, card, _ = _equity_expiry()
    start = int(datetime(2026, 12, 7, 21, tzinfo=UTC).timestamp()) * 1_000_000_000
    end = int(datetime(2026, 12, 30, 21, tzinfo=UTC).timestamp()) * 1_000_000_000
    at = card.ts_init
    card.check_bar_window(start, end, at)
    for left, right in ((start - 1, end), (start, end + 1), (start, start)):
        with pytest.raises(ValueError, match="ROPD"):
            card.check_bar_window(left, right, at)
    with pytest.raises(ValueError, match="unavailable ROPD"):
        card.check_bar_window(start, end, at - 1)

    kind, params = card.settlement_request("2026-12-08", "2026-12-30", at)
    assert kind.type_name == "MoexOptionSettlement"
    assert kind.identifier == str(card.instrument_id)
    assert params == {"trade_date_from": "2026-12-08", "trade_date_to": "2026-12-30"}
    with pytest.raises(ValueError, match="outside ROPD"):
        card.settlement_request("2026-12-07", "2026-12-30", at)
    with pytest.raises(ValueError, match="outside ROPD"):
        card.settlement_request("2026-12-30", "2026-12-31", at)


def _official_price(price: str | int | None, security: str = "SVCB", session: int = 3) -> bytes:
    return (
        json.dumps(
            {
                "history": {
                    "columns": [
                        "BOARDID",
                        "SECID",
                        "TRADEDATE",
                        "TRADE_SESSION_DATE",
                        "TRADINGSESSION",
                        "LEGALCLOSEPRICE",
                    ],
                    "data": [["TQBR", security, "2026-12-30", "2026-12-30", session, "PRICE"]],
                },
                "history.cursor": {
                    "columns": ["INDEX", "TOTAL", "PAGESIZE"],
                    "data": [[0, 1, 100]],
                },
            },
        )
        .replace('"PRICE"', str(price) if price is not None else "null")
        .encode()
    )


@pytest.mark.parametrize(
    ("kind", "spot", "expected"),
    [
        (OptionKind.CALL, "10.205", "0.705"),
        (OptionKind.PUT, "8.75", "0.75"),
        (OptionKind.CALL, "9.5", "0"),
        (OptionKind.PUT, "10.205", "0"),
    ],
)
def test_moex_equity_expiry_uses_official_price(kind: OptionKind, spot: str, expected: str) -> None:
    """
    Price calls and puts in underlying units, including worthless contracts.
    """
    contract, card, expiry = _equity_expiry(kind)
    calculate = MoexHistoryClient.equity_expiration_close_from_response
    now = card.ts_init + 1
    close = calculate(card, contract, _official_price(spot), now, now)
    assert close.close_price == Price.from_str(expected)
    assert close.instrument_id == contract.id
    assert close.ts_init == now
    assert close.ts_event == expiry
    assert close.close_type == InstrumentCloseType.CONTRACT_EXPIRED


def test_moex_equity_expiry_rejects_unconfirmed_close() -> None:
    """
    Require a matching issue, official price, session and visible receipts.
    """
    contract, card, _ = _equity_expiry()
    calculate = MoexHistoryClient.equity_expiration_close_from_response
    now = card.ts_init

    for response in (
        _official_price(None),
        _official_price(0),
        _official_price(10, "SBER"),
        _official_price(10, session=1),
        _official_price(10).replace(b"LEGALCLOSEPRICE", b"CLOSE"),
        _official_price(10).replace(b"12-30", b"12-29"),
    ):
        with pytest.raises(ValueError, match=r"ISS|TQBR|official"):
            calculate(card, contract, response, now, now)
    with pytest.raises(ValueError, match="unavailable TQBR"):
        calculate(card, contract, _official_price(10), now + 1, now)
    with pytest.raises(ValueError, match="unavailable ROPD"):
        calculate(card, contract, _official_price(10), now - 1, now - 1)
    put, _, _ = _equity_expiry(OptionKind.PUT)
    with pytest.raises(ValueError, match="conflicts"):
        calculate(card, put, _official_price(10), now, now)


@pytest.mark.parametrize("spot", [None, "10.205", "9.25"])
def test_moex_equity_option_cash_expiry(spot: str | None) -> None:
    """
    Settle once on receipt, ignoring an early close and preserving fractional payouts.
    """
    contract, card, expiry = _equity_expiry()
    size = Quantity.from_int(1)
    price = Price.from_str("0.50")
    fills = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(contract.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if quote.ts_init == expiry - 100:
                self.submit_order(self.order_factory.market(contract.id, OrderSide.BUY, size))

        def on_order_filled(self, event) -> None:
            fills.append((event.ts_init, event.last_px))

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=contract.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=FixedFeeModel(Money.from_str("1 RUB")),
        )
        engine.add_instrument(contract)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data(
            [
                QuoteTick(contract.id, price, price, size, size, min(t, expiry - 1), t)
                for t in (expiry - 100, contract.expiration_ns + 1)
            ],
        )

        closes = [
            InstrumentClose(
                contract.id,
                price,
                InstrumentCloseType.CONTRACT_EXPIRED,
                expiry - 101,
                expiry - 101,
            ),
        ]

        if spot is not None:
            closes.extend(
                MoexHistoryClient.equity_expiration_close_from_response(
                    card,
                    contract,
                    _official_price(spot),
                    t,
                    max(t, card.ts_init),
                )
                for t in (card.ts_init - 1, card.ts_init + 1)
            )
        engine.add_data(closes)
        engine.run()
        key = f"settlement.unresolved.{contract.id}"
        assert fills[0] == (expiry - 100, price)
        account = engine.cache.account_for_venue(contract.id.venue)
        if spot is None:
            assert engine.get_result().summary[key] == "missing-option-close"
            assert account.balance_total() == Money.from_str("9949 RUB")
            assert len(fills) == 1
            assert engine.portfolio.net_position(contract.id) == 1
        else:
            (closed,) = engine.cache.positions_closed(instrument_id=contract.id)
            restored = Position.from_dict(closed.to_dict())
            assert not restored.history_visible_at(contract, card.ts_init - 1)
            assert restored.history_visible_at(contract, card.ts_init)
            info = restored.events()[-1].info
            assert info is not None
            close = InstrumentClose.from_dict(json.loads(info["moex_expiration_close"]))
            assert close.ts_event == expiry
            assert close.ts_init == card.ts_init
            assert close.close_price == fills[-1][1]
            assert key not in engine.get_result().summary
            assert fills[1:] == [
                (card.ts_init, Price.from_str("0.705" if Decimal(spot) > Decimal("9.5") else "0")),
            ]
            assert engine.portfolio.net_position(contract.id) == 0
            assert account.balance_total() == Money.from_str(
                "10019.50 RUB" if Decimal(spot) > Decimal("9.5") else "9949 RUB",
            )
            assert engine.portfolio.realized_pnl(contract.id) == Money.from_str(
                "19.50 RUB" if Decimal(spot) > Decimal("9.5") else "-51 RUB",
            )
    finally:
        engine.dispose()


@pytest.mark.parametrize("open_position", [False, True])
@pytest.mark.parametrize("held", [False, True])
def test_moex_option_expiry_without_market_data(open_position: bool, held: bool) -> None:
    """
    Expire resting orders and flag missing exercise proceeds during a quiet market.
    """
    contract, _, expiry = _equity_expiry()
    size = Quantity.from_int(1)
    price = Price.from_str("0.50")
    events = []

    class Reader(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(contract.id)

        def on_quote(self, quote: QuoteTick) -> None:
            if open_position:
                self.submit_order(
                    self.order_factory.market(quote.instrument_id, OrderSide.BUY, size),
                )

            if held:
                order = self.order_factory.stop_market(
                    contract.id,
                    OrderSide.BUY,
                    size,
                    trigger_price=Price.from_str("0.60"),
                    trigger_type=TriggerType.BID_ASK,
                    emulation_trigger=TriggerType.BID_ASK,
                )
            else:
                order = self.order_factory.limit(
                    quote.instrument_id,
                    OrderSide.BUY,
                    size,
                    Price.from_str("0.40"),
                )

            self.submit_order(order)

        def on_order_canceled(self, event) -> None:
            events.append(event.ts_init)

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=contract.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=Currency.from_str("RUB"),
            starting_balances=[Money.from_str("10000 RUB")],
            fee_model=FixedFeeModel(Money.from_str("1 RUB")),
        )
        engine.add_instrument(contract)
        engine.add_strategy(Reader(StrategyConfig()))
        engine.add_data(
            [QuoteTick(contract.id, price, price, size, size, expiry - 100, expiry - 100)],
        )
        engine.run(end=expiry + 1)
        assert events == [expiry]
        assert not engine.cache.orders_open(instrument_id=contract.id)
        assert engine.portfolio.net_position(contract.id) == int(open_position)
        issue = engine.get_result().summary.get(f"settlement.unresolved.{contract.id}")
        assert issue == ("missing-option-close" if open_position else None)
        assert engine.cache.instrument(contract.id).expiration_ns == contract.expiration_ns
    finally:
        engine.dispose()

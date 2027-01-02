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
Verify native Python projects against an on-disk multi-instrument Parquet catalog.
"""

import json
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path

import pytest
from nautilus_mcp import native_reports
from nautilus_mcp.native_run import RunSettings
from nautilus_mcp.native_run import execute
from nautilus_mcp.paper_session import execute_paper

from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import MarketStatusAction
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import Symbol
from nautilus_trader.persistence import ParquetDataCatalog


PAIR_SOURCE = """
from nautilus_trader.trading import Strategy, StrategyConfig, ExecutionAlgorithm, ExecutionAlgorithmConfig
from nautilus_trader.common import DataActor, DataActorConfig
from nautilus_trader.model import InstrumentId, OrderSide, Price, Quantity

class Observer(DataActor):
    pass

class ObserverConfig(DataActorConfig):
    pass

class Router(ExecutionAlgorithm):
    pass

class RouterConfig(ExecutionAlgorithmConfig):
    pass

class PairConfig(StrategyConfig):
    pass

class Pair(Strategy):
    def on_start(self):
        for symbol in ["SBER", "GAZP"]:
            self.subscribe_quotes(InstrumentId.from_str(symbol + "-TQBR.MOEX"))

    def on_quote(self, tick):
        if self.config.order_id_tag == "998":
            self.shutdown_system("end replay")
            return
        if self.config.order_id_tag == "999":
            raise ValueError("callback failed")
        side = OrderSide.BUY if tick.bid_price == Price.from_str("99.00") else OrderSide.SELL
        self.submit_order(self.order_factory.market(tick.instrument_id, side, Quantity.from_str("1")))

"""


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict:
    """
    Install a project on the temporary worker import path.
    """
    (tmp_path / "pair_native.py").write_text(PAIR_SOURCE)
    monkeypatch.syspath_prepend(str(tmp_path))

    return {
        "strategy_path": "pair_native:Pair",
        "config_path": "pair_native:PairConfig",
        "config": {"order_id_tag": "001"},
    }


@pytest.fixture
def data(tmp_path: Path) -> dict:
    """
    Write synchronized opening and closing quotes.
    """
    catalog = ParquetDataCatalog(str(tmp_path))
    series = []
    ts = 1750000000000000001
    size = Quantity.from_str("100")

    for symbol in ("SBER", "GAZP"):
        instrument = InstrumentId.from_str(f"{symbol}-TQBR.MOEX")
        series.append({"kind": "quotes", "instrument_id": str(instrument), "interval": None})
        catalog.write_instruments(
            [
                Equity(
                    instrument,
                    Symbol(symbol),
                    Currency.from_str("RUB"),
                    2,
                    Price.from_str("0.01"),
                    1,
                    1,
                    lot_size=Quantity.from_str("1"),
                ),
            ],
        )
        catalog.write_quotes(
            [
                QuoteTick(
                    instrument,
                    Price.from_str("99.00"),
                    Price.from_str("100.00"),
                    size,
                    size,
                    ts,
                    ts,
                ),
                QuoteTick(
                    instrument,
                    Price.from_str("105.00"),
                    Price.from_str("106.00"),
                    size,
                    size,
                    ts + 1000,
                    ts + 1000,
                ),
            ],
        )

    return {
        "series": series,
        "start_ns": str(ts),
        "end_ns": str(ts + 1000),
        "warnings": [],
        "sha256": "a" * 64,
    }


@pytest.mark.parametrize(("mode", "chunk"), [("node", None), ("node", 2), ("engine", None)])
def test_start_between_quotes(
    project: dict,
    data: dict,
    tmp_path: Path,
    mode: str,
    chunk: int | None,
) -> None:
    """
    Start the simulation clock at the requested bound and skip the preceding quotes.
    """
    data["start_ns"] = str(int(data["start_ns"]) + 1)
    result = execute([project], tmp_path, data, {"mode": mode, "chunk_size": chunk})

    assert result["metrics"]["iterations"] == 2
    assert result["artifacts"]["equity_curve"][0]["ts_event"] == data["start_ns"]
    assert {row["ts_init"] for row in result["artifacts"]["order_events"]} == {data["end_ns"]}


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_pair_portfolio(project: dict, data: dict, tmp_path: Path, mode: str) -> None:
    """
    Reconcile four fills and native fees on one shared account.
    """
    result = execute(
        [project],
        tmp_path,
        data,
        {"mode": mode, "maker_rate": "0.01", "taker_rate": "0.01"},
    )
    json.dumps(result, allow_nan=False)
    metrics = result["metrics"]
    assert metrics["execution_valid"]
    assert metrics["skipped_precision_mismatch"] == 0
    assert metrics["shutdown_reason"] is None
    assert not metrics["unresolved_settlements"]
    assert metrics["total_orders"] == metrics["total_fills"] == 4
    assert Decimal(metrics["final_balances"]["RUB"]) == Decimal("1000005.90")
    assert Decimal(metrics["commissions"]["RUB"]) == Decimal("4.10")
    assert metrics["closed_positions"] == 2
    artifacts = result["artifacts"]
    assert Decimal(artifacts["equity_curve"][-1]["equity"]) == Decimal("1000005.90")
    assert artifacts["equity_curve"][0]["ts_event"] == data["start_ns"]
    assert artifacts["equity_curve"][-1]["ts_event"] == data["end_ns"]
    assert artifacts["commissions"][0]["commission"] == "1.00 RUB"
    assert artifacts["order_events"][0]["ts_init"] == data["start_ns"]
    fills = artifacts["fills"]
    assert len({fill["account_id"] for fill in fills}) == 1
    assert {fill["instrument_id"] for fill in fills} == {"SBER-TQBR.MOEX", "GAZP-TQBR.MOEX"}


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_precision_mismatch(project: dict, data: dict, tmp_path: Path, mode: str) -> None:
    """
    Reject a clean execution verdict when native matching skipped a quote.
    """
    catalog = ParquetDataCatalog(str(tmp_path))
    key = InstrumentId.from_str("AFLT-TQBR.MOEX")
    catalog.write_instruments(
        [
            Equity(
                key,
                Symbol("AFLT"),
                Currency.from_str("RUB"),
                2,
                Price.from_str("0.01"),
                1,
                1,
                lot_size=Quantity.from_str("1"),
            ),
        ],
    )
    ts = int(data["start_ns"]) + 1
    size = Quantity.from_str("1")
    catalog.write_quotes(
        [
            QuoteTick(key, Price.from_str("99.000"), Price.from_str("100.000"), size, size, ts, ts),
        ],
    )
    data["series"].append({"kind": "quotes", "instrument_id": str(key), "interval": None})
    metrics = execute([project], tmp_path, data, {"mode": mode})["metrics"]
    assert metrics["iterations"] == 5
    assert metrics["total_fills"] == 4
    assert metrics["denied_orders"] == metrics["rejected_orders"] == 0
    assert not metrics["execution_valid"]
    assert metrics["skipped_precision_mismatch"] == 1
    assert any("precision" in warning for warning in metrics["warnings"])


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_shutdown_verdict(project: dict, data: dict, tmp_path: Path, mode: str) -> None:
    """
    Distinguish a strategy-requested stop from a full run with no trades.
    """
    project["config"]["order_id_tag"] = "998"
    metrics = execute([project], tmp_path, data, {"mode": mode})["metrics"]
    assert metrics["iterations"] < 4
    assert metrics["shutdown_reason"] == "end replay"
    assert not metrics["execution_valid"]
    assert metrics["denied_orders"] == metrics["rejected_orders"] == 0


def test_unresolved_settlement_diagnostics() -> None:
    """
    Preserve individual pending and failed instrument settlements.
    """
    warnings = []

    summary = {
        "settlement.unresolved.SRZ6-SPBFUT.MOEX": "pending",
        "settlement.unresolved.SRM6-SPBFUT.MOEX": "failed",
        "shutdown.reason": "x" * 2048,
        "positions.total": "2",
    }

    diagnostics = native_reports._execution_diagnostics(summary, warnings)
    assert diagnostics["unresolved_settlements"] == {
        "SRZ6-SPBFUT.MOEX": "pending",
        "SRM6-SPBFUT.MOEX": "failed",
    }
    assert diagnostics["shutdown_reason"] == "x" * 1024
    assert len(warnings) == 2


def test_callback_error(project: dict, data: dict, tmp_path: Path) -> None:
    """
    Propagate Python callback exceptions even when the dispatcher logs them.
    """
    project["config"]["order_id_tag"] = "999"
    with pytest.raises(ValueError, match="callback failed"):
        execute([project], tmp_path, data, {})


def test_validate(project: dict) -> None:
    """
    Exercise import and construction without starting a backtest.
    """
    assert execute([project], None, None, {}) == {"metrics": {}, "artifacts": {}}


def test_unknown_setting() -> None:
    """
    Reject unknown engine options.
    """
    with pytest.raises(ValueError, match="extra_forbidden"):
        RunSettings.model_validate({"unknown": 1})


def test_native_config_rejects_typo(project: dict) -> None:
    """
    Reject native fields silently accepted by extension subclasses.
    """
    project["config"]["order_tag_unknown"] = "002"
    with pytest.raises(ValueError, match="order_tag_unknown"):
        execute([project], None, None, {})


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_components(project: dict, data: dict, tmp_path: Path, mode: str) -> None:
    """
    Run concurrent strategy instances alongside an actor and an execution algorithm.
    """
    settings = {
        "mode": mode,
        "actors": [
            {"actor_path": "pair_native:Observer", "config_path": "pair_native:ObserverConfig"},
        ],
        "exec_algorithms": [
            {
                "exec_algorithm_path": "pair_native:Router",
                "config_path": "pair_native:RouterConfig",
                "config": {"exec_algorithm_id": "ROUTER"},
            },
        ],
    }

    if mode == "node":
        settings["chunk_size"] = 1
    sibling = {**project, "config": {"order_id_tag": "002"}}
    result = execute([project, sibling], tmp_path, data, settings)
    assert result["metrics"]["total_fills"] == 8
    assert {row["strategy_id"] for row in result["artifacts"]["fills"]} == {"Pair-001", "Pair-002"}
    assert Decimal(result["metrics"]["final_equity"]["RUB"]) == Decimal("1000020.00")


def test_no_implicit_rounding() -> None:
    """
    Reject capital that would be rounded by native Money construction.
    """
    with pytest.raises(ValueError, match="Unrepresentable"):
        RunSettings(starting_balances=["100.001 RUB"])


@pytest.mark.parametrize(
    ("fees", "total"),
    [
        ({"fixed_commission": "1 RUB"}, "4"),
        ({"per_contract_commission": "2 RUB"}, "8"),
        (
            {
                "maker_rate": "0",
                "taker_rate": "0",
                "overrides": {"SBER-TQBR.MOEX": {"maker_rate": "0", "taker_rate": "0.01"}},
            },
            "2.05",
        ),
    ],
)
def test_native_commission_models(
    project: dict,
    data: dict,
    tmp_path: Path,
    fees: dict,
    total: str,
) -> None:
    """
    Verify fees are posted to cash during matching rather than added to reports.
    """
    result = execute([project], tmp_path, data, fees)
    assert Decimal(result["metrics"]["commissions"]["RUB"]) == Decimal(total)
    assert Decimal(result["metrics"]["final_balances"]["RUB"]) == Decimal(1000010) - Decimal(total)


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_bars_only(project: dict, data: dict, tmp_path: Path, mode: str) -> None:
    """
    Run only the bar identifier selected in the data manifest.
    """
    catalog = ParquetDataCatalog(str(tmp_path))
    symbol = "SBER-TQBR.MOEX"
    price = Price.from_str("100.00")
    timestamp = int(data["end_ns"])

    for interval in ("1-MINUTE", "1-HOUR"):
        kind = BarType.from_str(f"{symbol}-{interval}-LAST-EXTERNAL")
        catalog.write_bars(
            [Bar(kind, price, price, price, price, Quantity.from_str("100"), timestamp, timestamp)],
        )
    data["series"] = [{"instrument_id": symbol, "kind": "bars", "interval": "1-HOUR"}]
    result = execute([project], tmp_path, data, {"mode": mode})
    assert result["metrics"]["iterations"] == 1
    assert result["metrics"]["total_fills"] == 0
    assert not result["artifacts"]["fills"]


def test_no_depth_fallback(project: dict, data: dict, tmp_path: Path) -> None:
    """
    Reject L2 execution on quotes alone.
    """
    with pytest.raises(ValueError, match="L2 requires"):
        execute([project], tmp_path, data, {"book_type": "L2_MBP"})


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_opposite_legs(project: dict, data: dict, tmp_path: Path, mode: str) -> None:
    """
    Charge both spreads and all four fees on one margin account.
    """
    source = """
from pair_native import Pair
from nautilus_trader.model import OrderSide, Quantity

class Spread(Pair):
    def on_start(self):
        self.quotes = {}
        self.opened = False
        super().on_start()

    def on_quote(self, tick):
        self.quotes[tick.instrument_id] = tick
        if len(self.quotes) != 2 or any(q.ts_init != tick.ts_init for q in self.quotes.values()):
            return
        left, right = sorted(self.quotes, key=str)
        for leg in [left, right]:
            buy = (leg == left) != self.opened
            side = OrderSide.BUY if buy else OrderSide.SELL
            self.submit_order(self.order_factory.market(leg, side, Quantity.from_str("1")))
        self.opened = True
"""
    (tmp_path / "spread.py").write_text(source)
    project["strategy_path"] = "spread:Spread"
    settings = {"mode": mode, "account_type": "MARGIN", "maker_rate": "0.01", "taker_rate": "0.01"}
    result = execute([project], tmp_path, data, settings)
    metrics = result["metrics"]
    assert metrics["closed_positions"] == 2
    assert metrics["open_positions"] == 0
    assert metrics["total_fills"] == 4
    assert Decimal(metrics["commissions"]["RUB"]) == Decimal("4.10")
    assert Decimal(metrics["final_balances"]["RUB"]) == Decimal("999993.90")
    assert len({row["account_id"] for row in result["artifacts"]["fills"]}) == 1


def test_live_pair(project: dict, tmp_path: Path) -> None:
    """
    Run the same pair strategy against the virtual exchange and skip stale quotes.
    """
    path = tmp_path / "feed"
    keys = [InstrumentId.from_str(f"{s}-TQBR.MOEX") for s in ("SBER", "GAZP")]
    listings = [
        Equity(
            k,
            Symbol(str(k.symbol)),
            Currency.from_str("RUB"),
            2,
            Price.from_str("0.01"),
            1,
            1,
            lot_size=Quantity.from_str("1"),
        ).to_dict()
        for k in keys
    ]
    size = Quantity.from_str("100")
    with path.open("w") as stream, ThreadPoolExecutor(max_workers=1) as pool:

        def emit(frame: dict) -> None:
            stream.write(json.dumps(frame) + "\n")
            stream.flush()

        emit({"listings": listings})

        def send() -> None:
            time.sleep(1)
            for key in keys:
                now = time.time_ns()

                status = InstrumentStatus(
                    key,
                    MarketStatusAction.TRADING,
                    now,
                    now,
                    is_trading=True,
                    trading_event=InstrumentStatus.order_entry_event(limit=True, market=True),
                )

                emit({"status": status.to_dict()})

            for price in (0, 99, 105):
                time.sleep(0.25)
                for key in keys:
                    now = time.time_ns()

                    tick = QuoteTick(
                        key,
                        Price.from_str(f"{price or 1}.00"),
                        Price.from_str(f"{(price or 1) + 1}.00"),
                        size,
                        size,
                        now if price else 1,
                        now,
                    )

                    emit({"quote": tick.to_dict()})

        sender = pool.submit(send)
        result = execute_paper(path, [project], {"cash_rub": "300000", "seconds": 3})
        sender.result()
    assert result["metrics"]["skipped_quotes"] == 2
    assert result["metrics"]["execution_valid"]
    assert result["metrics"]["orders"] == 4
    assert len(result["artifacts"]["fills"]) == 4

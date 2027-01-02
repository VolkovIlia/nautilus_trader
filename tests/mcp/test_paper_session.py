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
Exercise broker collateral through the isolated forward-session protocol.
"""

import gc
import json
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path

import pytest
from nautilus_mcp.paper_limits import MARGIN_KEY
from nautilus_mcp.paper_limits import best_quote
from nautilus_mcp.paper_session import _Coverage
from nautilus_mcp.paper_session import _exchange_quote
from nautilus_mcp.paper_session import _future
from nautilus_mcp.paper_session import _listings
from nautilus_mcp.paper_session import execute_paper

from nautilus_trader.model import AssetClass
from nautilus_trader.model import BookOrder
from nautilus_trader.model import Currency
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import MarketStatusAction
from nautilus_trader.model import OrderBookDepth
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import Symbol


GOLD = InstrumentId.from_str("GLDRUBF-SPBFUT.MOEX")
SHARE = InstrumentId.from_str("SBERF-SPBFUT.MOEX")
SOURCE = """
from nautilus_trader.trading import Strategy, StrategyConfig
from nautilus_trader.model import InstrumentId, OrderSide, Quantity

class SpreadConfig(StrategyConfig):
    pass

class Spread(Strategy):
    def on_start(self):
        for symbol in ("GLDRUBF","SBERF"):
            key = InstrumentId.from_str(symbol + "-SPBFUT.MOEX")
            self.subscribe_quotes(key)
            self.subscribe_instrument(key)

    def on_quote(self, tick):
        gold = str(tick.instrument_id).startswith("GLDRUBF-")
        opening = tick.bid_price.as_decimal() == 99
        side = OrderSide.BUY if opening == gold else OrderSide.SELL
        self.submit_order(self.order_factory.market(tick.instrument_id, side, Quantity.from_int(1)))
"""


def _definition(key: InstrumentId, start: int, received: int, buy: str = "1000.00") -> dict:
    spec = {
        "instrument": str(key),
        "currency": "RUB",
        "lot_size": "1",
        "buy": buy,
        "sell": "2500.00",
    }

    return FuturesContract(
        key,
        Symbol(str(key.symbol)),
        AssetClass.COMMODITY,
        "GLD" if key == GOLD else "SBER",
        start - 600_000_000_000,
        start + 600_000_000_000,
        Currency.from_str("RUB"),
        2,
        Price.from_str("0.01"),
        Quantity.from_int(1 if key == GOLD else 100),
        Quantity.from_int(1),
        received,
        received,
        info={MARGIN_KEY: spec},
    ).to_dict()


def test_futures_panel_validation() -> None:
    """
    Reject invalid panels and retain earlier provider deadlines.
    """
    start = time.time_ns()
    row = _definition(GOLD, start, start)
    key = "nautilus.futures_margin_valid_through_ns.v1"
    assert _future(row).info[key] == start + 120_000_000_000
    row["info"][key] = start + 100
    assert _future(row).info[key] == start + 100
    with pytest.raises(ValueError, match="Duplicate"):
        _listings([row, row])
    with pytest.raises(ValueError, match="either TQBR"):
        _listings([row, {"type": "Equity"}])
    with pytest.raises(ValueError, match="per-lot margin"):
        _future(row | {"info": {}})
    with pytest.raises(ValueError, match="per-lot margin"):
        _future(row | {"expiration_ns": start})


def test_preloaded_funding(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    A fixing buffered before the worker starts must see an active, empty account.
    """
    (tmp_path / "forward_spread.py").write_text(SOURCE)
    monkeypatch.syspath_prepend(str(tmp_path))
    path = tmp_path / "feed"
    start = time.time_ns()
    frames = [{"listings": [_definition(k, start, start) for k in (GOLD, SHARE)]}]
    _emit_fixings("funding", frames.append)
    path.write_text("".join(json.dumps(frame) + "\n" for frame in frames))

    project = {
        "strategy_path": "forward_spread:Spread",
        "config_path": "forward_spread:SpreadConfig",
        "config": {},
    }

    result = execute_paper(path, [project], {"cash_rub": "300000", "seconds": 2})
    assert len(result["artifacts"]["funding"]) == 2
    assert Decimal(result["metrics"]["funding_cash_rub"]) == 0
    assert not result["metrics"]["execution_valid"]


@pytest.mark.parametrize("failure", ["partial", "tick", "conflict", "late_terms"])
def test_invalid_clearing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    """
    Fail the native session instead of silently consuming an invalid clearing.
    """
    (tmp_path / "forward_spread.py").write_text(SOURCE)
    monkeypatch.syspath_prepend(str(tmp_path))
    start = time.time_ns()
    frames = [{"listings": [_definition(k, start, start) for k in (GOLD, SHARE)]}]
    panel = _variation(start)
    if failure == "partial":
        panel["session"]["marks"].pop()
        reason = "Incomplete paper"
    elif failure == "tick":
        panel["terms"][1]["money"]["quotation"]["Points"]["tick_value"] = "0.01"
        reason = "incompatible linear"
    elif failure == "conflict":
        frames.append({"clearing": _variation(start)})
        panel["session"]["marks"][0]["price"] = "103.00"
        reason = "conflicting clearing"
    else:
        panel["terms"][1]["available_at"] = start + 1
        reason = "terms"
    frames.append({"clearing": panel})
    path = tmp_path / "feed"
    path.write_text("".join(json.dumps(frame) + "\n" for frame in frames))

    project = {
        "strategy_path": "forward_spread:Spread",
        "config_path": "forward_spread:SpreadConfig",
        "config": {},
    }

    with pytest.raises(ValueError, match=reason):
        execute_paper(path, [project], {"cash_rub": "300000", "seconds": 2})
    # Release the exception traceback holding the process-wide LiveNode.
    gc.collect()


EXIT_SOURCE = """
from nautilus_trader.trading import Strategy, StrategyConfig
from nautilus_trader.model import InstrumentId, OrderSide, Price, Quantity

class ExitConfig(StrategyConfig):
    pass

class Exit(Strategy):
    def on_start(self):
        self.subscribe_quotes(InstrumentId.from_str("GLDRUBF-SPBFUT.MOEX"))

    def on_quote(self, tick):
        if tick.bid_price.as_decimal() != 99:
            return
        key = tick.instrument_id
        self.submit_order(self.order_factory.market(key, OrderSide.BUY, Quantity.from_int(2)))
        self.submit_order(self.order_factory.limit(
            key, OrderSide.BUY, Quantity.from_int(1), Price.from_str("90.00"),
        ))
"""


def _breach(cause: str, start: int, emit: Callable[[dict], None]) -> None:
    at = time.time_ns()

    if cause == "funding":
        row = {
            "instrument": str(GOLD),
            "source_sha256": "a" * 64,
            "at": at,
            "available_at": at,
            "funding_kopecks": 500000,
            "dividend_kopecks": 0,
        }

        emit({"funding": row, "rfud_sha256": "b" * 64})
        return

    if cause == "market_blocked":
        status = InstrumentStatus(
            GOLD,
            MarketStatusAction.TRADING,
            at,
            at,
            is_trading=True,
            trading_event=InstrumentStatus.order_entry_event(limit=True, market=False),
        )

        emit({"status": status.to_dict()})
    emit({"future": _definition(GOLD, start, time.time_ns(), "160000.00")})


@pytest.mark.parametrize(
    ("cause", "resume"),
    [("collateral", False), ("collateral", True), ("funding", True), ("market_blocked", False)],
)
def test_partial_liquidation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    cause: str,
    *,
    resume: bool,
) -> None:
    """
    Cancel a resting order and never reuse a single displayed bid for two contracts.
    """
    (tmp_path / "forward_exit.py").write_text(EXIT_SOURCE)
    monkeypatch.syspath_prepend(str(tmp_path))
    path = tmp_path / "feed"
    start = time.time_ns()

    project = {
        "strategy_path": "forward_exit:Exit",
        "config_path": "forward_exit:ExitConfig",
        "config": {},
    }

    with path.open("w") as stream, ThreadPoolExecutor(max_workers=1) as pool:

        def emit(frame: dict) -> None:
            stream.write(json.dumps(frame) + "\n")
            stream.flush()

        def quote(bid: str) -> None:
            now = time.time_ns()

            tick = QuoteTick(
                GOLD,
                Price.from_str(bid),
                Price.from_str("100.00"),
                Quantity.from_int(1),
                Quantity.from_int(5),
                now,
                now,
            )

            emit({"quote": tick.to_dict()})

        def send() -> None:
            time.sleep(1)
            now = time.time_ns()

            status = InstrumentStatus(
                GOLD,
                MarketStatusAction.TRADING,
                now,
                now,
                is_trading=True,
                trading_event=InstrumentStatus.order_entry_event(limit=True, market=True),
            )

            emit({"status": status.to_dict()})
            quote("99.00")
            time.sleep(0.35)
            _breach(cause, start, emit)

            if resume:
                time.sleep(0.55)
                quote("98.00")

        emit({"listings": [_definition(GOLD, start, start)]})
        sender = pool.submit(send)
        cash = "12000" if cause == "funding" else "300000"
        result = execute_paper(path, [project], {"cash_rub": cash, "seconds": 4})
        sender.result()

    metrics = result["metrics"]
    if cause == "market_blocked":
        assert metrics["liquidations"] == 0
        assert metrics["collateral_check"]["unpriced"] == [str(GOLD)]
        assert metrics["collateral_check"]["equity_rub"] is None
        assert not metrics["execution_valid"]
        assert metrics["fills"] == 1
        return

    if cause == "funding":
        assert Decimal(metrics["funding_cash_rub"]) == -10000
    assert metrics["liquidations"] == 1, metrics
    assert not metrics["execution_valid"]
    assert metrics["liquidation_pending"] is not resume
    assert metrics["liquidation_fills"] == (2 if resume else 1)
    events = result["artifacts"]["order_events"]
    cancelled = next(e for e in events if e["type"] == "OrderCanceled")
    fills = result["artifacts"]["fills"]
    assert cancelled["ts_init"] <= fills[1]["ts_init"]
    assert [Decimal(row["last_px"]) for row in fills] == ([100, 99, 98] if resume else [100, 99])
    assert [Decimal(row["last_qty"]) for row in fills] == ([2, 1, 1] if resume else [2, 1])
    assert metrics["collateral_check"]["open_positions"] == (0 if resume else 1)


@pytest.mark.parametrize(
    "scenario",
    [
        "refresh",
        "funding",
        "intraday",
        "plaza",
        "plaza_late",
        "liquidation",
        "stale",
        "missing_status",
        "insufficient",
        "silent_leg",
    ],
)
def test_forward_futures_account(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
) -> None:
    """
    Reserve both sides on one native account, revalue a held leg, then release it.
    """
    (tmp_path / "forward_spread.py").write_text(SOURCE)
    monkeypatch.syspath_prepend(str(tmp_path))
    path = tmp_path / "feed"
    keys = [GOLD, SHARE]
    start = time.time_ns()
    received = start - 121_000_000_000 if scenario == "stale" else start
    listings = [_definition(k, start, received) for k in keys]

    project = {
        "strategy_path": "forward_spread:Spread",
        "config_path": "forward_spread:SpreadConfig",
        "config": {},
    }

    session = {"cash_rub": "10500" if scenario == "insufficient" else "300000", "seconds": 4}
    if scenario == "insufficient":
        listings[1]["info"][MARGIN_KEY]["sell"] = "10000.00"
    with path.open("w") as stream, ThreadPoolExecutor(max_workers=1) as pool:

        def emit(frame: dict) -> None:
            stream.write(json.dumps(frame) + "\n")
            stream.flush()

        emit({"listings": listings})

        def send() -> None:
            time.sleep(1)

            if scenario != "missing_status":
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

            for price in (
                [99, 105] if scenario in {"refresh", "funding", "intraday", "plaza"} else [99]
            ):
                for key in keys:
                    if scenario == "silent_leg" and key == SHARE:
                        continue
                    time.sleep(0.2)
                    now = time.time_ns()
                    size = Quantity.from_int(50)

                    tick = QuoteTick(
                        key,
                        Price.from_str(f"{price}.00"),
                        Price.from_str(f"{price + 1}.00"),
                        size,
                        size,
                        now,
                        now,
                    )

                    emit({"quote": tick.to_dict()})

                _after_quotes(scenario, price, start, listings, emit)

        sender = pool.submit(send)

        if scenario == "plaza_late":
            with pytest.raises(ValueError, match="Position changed after clearing cutoff"):
                execute_paper(path, [project], session)
            sender.result()
            gc.collect()
            return
        result = execute_paper(path, [project], session)
        sender.result()

    _check_forward(result, scenario, keys)


def _after_quotes(
    scenario: str,
    price: int,
    start: int,
    listings: list,
    emit: Callable[[dict], None],
) -> None:
    if scenario == "plaza_late":
        time.sleep(0.35)
        panel = _variation(time.time_ns())

        panel["confirmation"] = {
            "cutoff_ns": str(start),
            "server_time_ns": str(start + 1),
            "event_id": "17",
            "archive_sha256": "d" * 64,
            "payments": [],
        }

        emit({"clearing": panel})

    if scenario == "liquidation":
        time.sleep(0.35)
        emit({"future": _definition(GOLD, start, time.time_ns(), "300000.00")})

    if price == 99 and scenario in {"refresh", "funding", "intraday", "plaza"}:
        time.sleep(0.35)
        emit({"future": _definition(GOLD, start, time.time_ns(), "1200.00")})
        emit({"future": listings[0]})
        _emit_fixings(scenario, emit)
        time.sleep(0.35)


def _emit_fixings(scenario: str, emit: Callable[[dict], None]) -> None:
    if scenario in {"funding", "intraday", "plaza"}:
        if scenario == "intraday":
            first = _variation(time.time_ns())
            first["session"]["id"] = "intraday"
            for mark in first["session"]["marks"]:
                mark["price"] = "101.00"
            emit({"clearing": first})
            emit({"clearing": first})
            time.sleep(0.1)
        at = time.time_ns()

        payments = []

        for k, amount, evidence in [(GOLD, 300, "a"), (SHARE, 500, "b")]:
            fixing = {
                "instrument": str(k),
                "source_sha256": evidence * 64,
                "at": at,
                "available_at": at,
                "funding_kopecks": amount,
                "dividend_kopecks": 0,
            }

            payment = {"funding": fixing, "rfud_sha256": "c" * 64}
            if scenario == "plaza":
                payments.append({**payment, "units_per_contract": 1 if k == GOLD else 100})
            else:
                emit(payment)
                emit(payment)

        panel = _variation(at)
        if scenario == "plaza":
            panel["confirmation"] = {
                "cutoff_ns": str(at - 2),
                "server_time_ns": str(at - 1),
                "event_id": "17",
                "archive_sha256": "d" * 64,
                "payments": payments,
            }
        emit({"clearing": panel})
        emit({"clearing": panel})


def _variation(at: int) -> dict:
    marks = []
    terms = []

    for key, tick in [(GOLD, "0.01"), (SHARE, "1")]:
        ref = {"instrument": str(key), "source_sha256": "d" * 64, "available_at": at}
        marks.append(
            {
                **ref,
                "terms_id": str(key),
                "price": "102.00",
                "formula": "PriceDifferenceCurrentPointValue",
            },
        )
        terms.append(
            {
                **ref,
                "id": str(key),
                "effective_from": at,
                "money": {
                    "currency": "RUB",
                    "lot_size": "1",
                    "quantity_increment": "1",
                    "price_increment": "0.01",
                    "quotation": {"Points": {"tick_value": tick}},
                    "margin": {
                        "initial_buy": "1000",
                        "initial_sell": "2500",
                        "maintenance_buy": "1000",
                        "maintenance_sell": "2500",
                    },
                },
            },
        )
    return {"session": {"id": "evening", "at": at, "marks": marks}, "terms": terms}


def _check_forward(result: dict, scenario: str, keys: list[InstrumentId]) -> None:
    metrics = result["metrics"]
    assert metrics["account_type"] == "MARGIN"
    if scenario == "liquidation":
        assert metrics["liquidations"] == 1, metrics["collateral_check"]
        assert not metrics["window_complete"]
        assert not metrics["liquidation_pending"]
        assert metrics["liquidation_fills"] == 2
        assert metrics["fills"] == 4
        assert not metrics["execution_valid"]
        trigger = result["artifacts"]["liquidations"][0]["check"]
        assert Decimal(trigger["held_margin_rub"]) == 302500
        assert Decimal(trigger["equity_rub"]) == 299894
        assert Decimal(metrics["margin"]["initial_rub"]) == 0
        assert Decimal(metrics["margin"]["free_rub"]) == Decimal("299888.95")
        return
    assert metrics["window_complete"]
    assert metrics["requested_seconds"] == 4
    assert metrics["elapsed_ms"] >= 4000
    if scenario == "silent_leg":
        assert metrics["fills"] == 1
        assert metrics["denied_orders"] == metrics["rejected_orders"] == 0
        assert not metrics["execution_valid"]
        assert metrics["missing_quotes"] == [str(SHARE)]
        assert metrics["quote_coverage"][str(SHARE)]["last_event_ns"] is None
        assert metrics["quote_coverage"][str(GOLD)]["first_event_ns"]
        return
    assert metrics["missing_quotes"] == []
    assert metrics["quotes"] == {
        str(k): 2 if scenario in {"refresh", "funding", "intraday", "plaza"} else 1 for k in keys
    }

    assert not metrics["liquidations"]
    if scenario in {"refresh", "funding", "intraday", "plaza"}:
        assert metrics["execution_valid"]
        assert metrics["fills"] == 4

        if scenario in {"funding", "intraday", "plaza"}:
            postings = result["artifacts"]["funding"]
            assert [Decimal(row["cash_change_rub"]) for row in postings] == [-3, 5]
            assert Decimal(metrics["funding_cash_rub"]) == 2
            variations = result["artifacts"]["variation_margin"]
            if scenario == "plaza":
                assert [v["event_id"] for v in variations] == ["17", "17"]
            expected = [1, -200, 1, -100] if scenario == "intraday" else [2, -300]
            assert [Decimal(row["cash_change_rub"]) for row in variations] == expected
            assert Decimal(metrics["variation_cash_rub"]) == -298
            assert any(
                Decimal(row["free_rub"]) == Decimal("295999.00")
                for row in result["artifacts"]["margin"]
            )
            assert Decimal(metrics["margin"]["free_rub"]) == Decimal("299296.65")
        else:
            assert metrics["funding_cash_rub"] is None
        amounts = [row["initial_rub"] for row in result["artifacts"]["margin"]]
        assert "3500.00" in amounts
        assert "3700.00" in amounts
        assert amounts[-1] == "0.00"
        assert metrics["margin"]["contracts"][str(GOLD)]["buy_rub"] == "1200.00"
        assert metrics["margin"]["contracts"][str(SHARE)]["multiplier"] == "100"
    else:
        assert not metrics["execution_valid"]
        assert metrics["fills"] == (1 if scenario == "insufficient" else 0)
        assert metrics["denied_orders"] == (1 if scenario == "insufficient" else 2)
        if scenario == "stale":
            assert all("admission window" in reason for reason in metrics["denial_reasons"])


def test_quote_coverage() -> None:
    """
    Reject late and replayed events while allowing ties in exchange time.
    """
    coverage = _Coverage()
    size = Quantity.from_int(1)
    bid = Price.from_str("99.00")
    ask = Price.from_str("100.00")

    def accept(stamp: int, received: int) -> bool:
        tick = QuoteTick(GOLD, bid, ask, size, size, stamp, received)
        return coverage.accept(tick, 10_000_000_000)

    assert not accept(1, 2)
    assert not accept(1, 9_000_000_000)
    assert accept(6_000_000_000, 6_000_000_001)
    assert accept(6_000_000_000, 6_000_000_002)
    assert not accept(6_000_000_000, 6_000_000_002)
    assert not accept(5_999_999_999, 6_000_000_003)
    assert accept(8_000_000_000, 8_000_000_001)
    assert coverage.report() == {
        "first_event_ns": "6000000000",
        "last_event_ns": "8000000000",
        "max_gap_ns": "2000000000",
        "invalid_or_stale": 2,
        "stale_at_receipt": 1,
        "stale_in_transit": 1,
        "max_delivery_ns": "9999999998",
        "out_of_order": 2,
    }


def test_calendar_roll(tmp_path: Path) -> None:
    """
    Run the same scheduled spread as the dated backtest on the live virtual wallet.
    """
    keys = [
        SHARE,
        InstrumentId.from_str("SRH7-SPBFUT.MOEX"),
        InstrumentId.from_str("SRM7-SPBFUT.MOEX"),
    ]

    start = time.time_ns()
    frames = [{"listings": [_definition(k, start, start) for k in keys]}]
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

        tick = QuoteTick(
            key,
            Price.from_str("99.00"),
            Price.from_str("100.00"),
            Quantity.from_int(20),
            Quantity.from_int(20),
            now,
            now,
        )

        frames.extend([{"status": status.to_dict()}, {"quote": tick.to_dict()}])
    path = tmp_path / "feed"
    path.write_text("".join(json.dumps(frame) + "\n" for frame in frames))

    project = {
        "strategy_path": "examples.live.russian.calendar_spread:CalendarSpread",
        "config_path": "examples.live.russian.calendar_spread:SpreadConfig",
        "config": {
            "order_id_tag": "001",
            "perpetual": str(SHARE),
            "chain": list(map(str, keys[1:])),
            "boundaries": [str(start + n * 100_000_000) for n in (15, 27, 39)],
            "limits": {str(k): ["99.00", "100.00"] for k in keys},
            "ttl_ns": "1000000000",
        },
    }

    result = execute_paper(path, [project], {"cash_rub": "300000", "seconds": 5})
    metrics = result["metrics"]
    assert metrics["execution_valid"], metrics
    assert metrics["fills"] == 6
    fills = result["artifacts"]["fills"]
    assert [row["instrument_id"] for row in fills] == [str(keys[i]) for i in (0, 1, 1, 2, 2, 0)]
    assert metrics["collateral_check"]["open_positions"] == 0
    assert Decimal(metrics["margin"]["initial_rub"]) == 0
    assert Decimal(metrics["margin"]["free_rub"]) == Decimal("299670.15")


DEPTH_SOURCE = """
from nautilus_trader.trading import Strategy, StrategyConfig
from nautilus_trader.model import InstrumentId, OrderSide, BookType, Quantity

class DepthConfig(StrategyConfig):
    def __init__(self, *, depth_only: bool):
        super().__init__()
        self.depth_only = depth_only

class Depth(Strategy):
    def on_start(self):
        key = InstrumentId.from_str("GLDRUBF-SPBFUT.MOEX")
        self.subscribe_book_depth(key, BookType.L2_MBP, depth=10)
        if not self.config.depth_only:
            self.subscribe_quotes(key)
        self.ready = False

    def on_book_depth(self, book):
        self.ready = book.asks[1].size == Quantity.from_int(1)
        if self.config.depth_only:
            self.buy(book.instrument_id)

    def on_quote(self, quote):
        self.buy(quote.instrument_id)

    def buy(self, key):
        if self.ready:
            self.submit_order(self.order_factory.market(key, OrderSide.BUY, Quantity.from_int(3)))
"""


@pytest.mark.parametrize("depth_only", [True, False])
def test_paper_depth_and_collateral_stop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    depth_only: bool,
) -> None:
    """
    Limit a three-contract sweep to two lots, then liquidate at two actual bid levels.
    """
    (tmp_path / "forward_depth.py").write_text(DEPTH_SOURCE)
    monkeypatch.syspath_prepend(str(tmp_path))
    path = tmp_path / "feed"
    start = time.time_ns()

    project = {
        "strategy_path": "forward_depth:Depth",
        "config_path": "forward_depth:DepthConfig",
        "config": {"depth_only": depth_only},
    }

    with path.open("w") as stream, ThreadPoolExecutor(max_workers=1) as pool:

        def emit(frame: dict) -> None:
            stream.write(json.dumps(frame) + "\n")
            stream.flush()

        def send() -> None:
            time.sleep(1)
            now = time.time_ns()

            status = InstrumentStatus(
                GOLD,
                MarketStatusAction.TRADING,
                now,
                now,
                is_trading=True,
                trading_event=InstrumentStatus.order_entry_event(limit=True, market=True),
            )

            emit({"status": status.to_dict()})
            time.sleep(0.1)
            now = time.time_ns()

            def level(side: OrderSide, price: int) -> BookOrder:
                return BookOrder(side, Price.from_str(f"{price}.00"), Quantity.from_int(1), price)

            depth = OrderBookDepth(
                GOLD,
                [level(OrderSide.BUY, 99), level(OrderSide.BUY, 98)],
                [level(OrderSide.SELL, 100), level(OrderSide.SELL, 101)],
                [1, 1],
                [1, 1],
                128,
                1,
                now,
                now,
            )

            quote = best_quote(depth)
            assert quote is not None
            emit({"quote": quote.to_dict(), "depth": depth.to_dict()})
            time.sleep(0.45)
            _breach("collateral", start, emit)

        emit({"listings": [_definition(GOLD, start, start)], "book_type": "L2_MBP"})
        sender = pool.submit(send)
        result = execute_paper(path, [project], {"cash_rub": "300000", "seconds": 4})
        sender.result()

    metrics = result["metrics"]
    assert metrics["book_type"] == "L2_MBP"
    assert metrics["depths"] == metrics["quotes"] == {str(GOLD): 1}
    fills = result["artifacts"]["fills"]
    assert [Decimal(r["last_px"]) for r in fills] == [100, 101, 99, 98]
    assert [Decimal(r["last_qty"]) for r in fills] == [1, 1, 1, 1]
    cancellations = [
        event for event in result["artifacts"]["order_events"] if event["type"] == "OrderCanceled"
    ]
    assert len(cancellations) == 1
    assert cancellations[0]["client_order_id"] == fills[0]["client_order_id"]
    assert fills[1]["ts_init"] <= cancellations[0]["ts_init"] <= fills[2]["ts_init"]
    assert metrics["liquidation_fills"] == 2
    assert metrics["collateral_check"]["open_positions"] == 0
    assert not metrics["execution_valid"]


def test_paper_depth_requires_matching_ordered_levels() -> None:
    """
    Reject malformed or inconsistent frames before publishing any liquidity.
    """
    depth = OrderBookDepth.get_stub()
    quote = best_quote(depth)
    assert quote is not None
    frame = {"quote": quote.to_dict()}
    assert _exchange_quote(depth, frame) == quote
    with pytest.raises(ValueError, match="Quote differs"):
        _exchange_quote(depth, {})
    row = depth.to_dict()
    row["asks"][1]["price"] = row["asks"][0]["price"]
    with pytest.raises(ValueError, match="Invalid paper depth"):
        _exchange_quote(OrderBookDepth.from_dict(row), frame)
    row = depth.to_dict()
    row["asks"][0]["price"] = row["bids"][0]["price"]
    with pytest.raises(ValueError, match="Crossed paper snapshot"):
        _exchange_quote(OrderBookDepth.from_dict(row), {})
    row = depth.to_dict()
    row["asks"] = []
    row["ask_counts"] = []
    assert _exchange_quote(OrderBookDepth.from_dict(row), {}) is None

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
Test backtest engine statistics behavior.
"""

import json
import math
from decimal import Decimal

import pytest

from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.backtest import BacktestNode
from nautilus_trader.backtest import BacktestRunConfig
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.model import AccountId
from nautilus_trader.model import AccountType
from nautilus_trader.model import Currency
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import Venue


def _float_maps_equal(a: dict[str, float], b: dict[str, float]) -> bool:
    """
    Return True if two str->float dicts are equal, treating NaN as equal to NaN.
    """
    if a.keys() != b.keys():
        return False

    for key in a:
        va, vb = a[key], b[key]
        if math.isnan(va) and math.isnan(vb):
            continue

        if va != vb:
            return False
    return True


def _nested_float_maps_equal(
    a: dict[str, dict[str, float]],
    b: dict[str, dict[str, float]],
) -> bool:
    """
    Return True if two str->str->float dicts are equal, treating NaN as equal to NaN.
    """
    if a.keys() != b.keys():
        return False
    return all(_float_maps_equal(a[key], b[key]) for key in a)


def _engine_with_account() -> BacktestEngine:
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    engine.add_venue(
        venue=Venue("SIM"),
        oms_type=OmsType.HEDGING,
        account_type=AccountType.MARGIN,
        base_currency=Currency.from_str("USD"),
        starting_balances=[Money(1_000_000.0, Currency.from_str("USD"))],
        fee_model=MakerTakerFeeModel(
            maker_rate=Decimal(0),
            taker_rate=Decimal(0),
        ),
    )
    return engine


def test_engine_exposes_portfolio_statistics() -> None:
    """
    Test engine exposes portfolio statistics.
    """
    engine = _engine_with_account()
    engine.run()
    stats = engine.portfolio.statistics()
    assert isinstance(stats.pnls, dict)
    assert isinstance(stats.returns, dict)
    assert isinstance(stats.general, dict)
    engine.dispose()


def test_engine_portfolio_statistics_equals_result() -> None:
    """
    Test engine portfolio statistics equals result.
    """
    engine = _engine_with_account()
    engine.run()
    stats = engine.portfolio.statistics()
    result = engine.get_result()
    assert _nested_float_maps_equal(stats.pnls, result.stats_pnls)
    assert _float_maps_equal(stats.returns, result.stats_returns)
    assert _float_maps_equal(stats.general, result.stats_general)
    engine.dispose()


def test_engine_statistics_are_ordered_by_name() -> None:
    """
    Test engine statistics are ordered by name.
    """
    engine = _engine_with_account()
    engine.run()
    stats = engine.portfolio.statistics()
    result = engine.get_result()
    assert list(stats.pnls["USD"]) == sorted(stats.pnls["USD"])
    assert list(stats.returns) == sorted(stats.returns)
    assert list(result.stats_pnls["USD"]) == sorted(result.stats_pnls["USD"])
    assert list(result.stats_returns) == sorted(result.stats_returns)
    engine.dispose()


def test_mixed_cash_flows_change_equity_without_creating_drawdown() -> None:
    """
    Recover capital after a withdrawal without treating the round trip as a loss.
    """
    day = 86_400_000_000_000
    actions = [
        {
            "cash_adjustment": {
                "event_id": name,
                "effective_at": at,
                "available_at": day,
                "source_sha256": "a" * 64,
                "reason": "Transfer",
                "amount": {"currency": "RUB", "amount_nanos": amount},
            },
        }
        for name, at, amount in [
            ("withdraw", day * 2, -500_000_000_001),
            ("deposit", day * 3, 500_000_000_001),
        ]
    ]

    config = {
        "schema": "nautilus-historical-mixed-replay/v1",
        "venue": "MOEX",
        "dataset": "funding-only",
        "opening_cash_nanos": "1000000000000",
        "terms": [],
        "actions": actions,
        "samples": [{"at": day * index, "marks": []} for index in (2, 3)],
        "max_mark_age_ns": 0,
    }

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_historical_mixed_replay_json(json.dumps(config))
        engine.run(start=day, end=3 * day)
        report = json.loads(engine.mixed_run_reports_json())["accounts"][0]
        assert report["complete"]
        assert report["max_committed_collateral_nanos"] == "0"
        assert report["samples"][1]["equity_nanos"] == "499999999999"
        assert report["samples"][1]["net_transfers_nanos"] == "-500000000001"
        assert report["samples"][2]["net_transfers_nanos"] == "0"
        assert report["performance"]["pnl_nanos"] == "0"
        assert report["performance"]["max_drawdown_nanos"] == "0"
        assert report["performance"]["max_drawdown"] == 0.0
        assert report["performance"]["annualized_volatility"] == 0.0
        assert engine.get_result().stats_pnls["RUB"]["PnL (total)"] == 0.0
        account = AccountId("MOEX-001")
        unknown = InstrumentId.from_str("UNKNOWN.MOEX")
        assert engine.portfolio.posted_variation_margin(account) == (Currency.from_str("RUB"), 0)
        assert engine.portfolio.posted_variation_margin(account, unknown) is None
        assert engine.portfolio.statistics().pnls["RUB"]["PnL (total)"] == 0.0
    finally:
        engine.dispose()

    run = BacktestRunConfig(
        venues=[],
        data=[],
        start=day,
        end=3 * day,
        raise_exception=True,
        historical_mixed=json.dumps(config),
    )

    assert run.historical_mixed is not None
    assert json.loads(run.historical_mixed)["dataset"] == config["dataset"]
    node = BacktestNode([run])
    try:
        (result,) = node.run()
        assert json.loads(result.summary["mixed_run_reports_json"])["accounts"][0] == report
        assert result.stats_pnls["RUB"]["PnL (total)"] == 0.0
    finally:
        node.dispose()

    with pytest.raises(ValueError, match="historical replay"):
        BacktestRunConfig(
            venues=[],
            data=[],
            start=day,
            end=3 * day,
            chunk_size=1,
            historical_mixed=json.dumps(config),
        )


def test_futures_cash_adjustments_preserve_margin_wallet_and_adjust_drawdown() -> None:
    """
    Exclude withdrawals from drawdown while retaining tax expenses.
    """
    day = 86_400_000_000_000

    config = {
        "schema": "nautilus-historical-futures-replay/v1",
        "venue": "MOEX",
        "dataset": "funding-only",
        "opening_cash_nanos": "1000000000000",
        "terms": [],
        "fills": [],
        "sessions": [],
        "equity_sampling": {"marks": [], "max_age_ns": 0},
        "cash_adjustments": [
            {
                "event_id": name,
                "effective_at": at,
                "available_at": day,
                "source_sha256": "a" * 64,
                "reason": reason,
                "amount": {"currency": "RUB", "amount_nanos": amount},
            }
            for name, at, amount, reason in [
                ("withdraw", day * 2, -500_000_000_001, "Transfer"),
                ("tax", day * 2 + 1, -3_000_000_000, "Tax"),
                ("deposit", day * 3, 500_000_000_001, "Transfer"),
            ]
        ],
    }

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_historical_futures_replay_json(json.dumps(config))
        engine.run(start=day, end=3 * day)
        report = json.loads(engine.futures_run_reports_json())["accounts"][0]
        assert report["valuation"]["equity_nanos"] == "997000000000"
        assert report["sampled_drawdown"]["max_drawdown_nanos"] == "3000000000"
        assert engine.get_result().stats_pnls["RUB"]["PnL (total)"] == -3.0
        account = AccountId("MOEX-001")
        unknown = InstrumentId.from_str("UNKNOWN.MOEX")
        assert engine.portfolio.posted_variation_margin(account) == (Currency.from_str("RUB"), 0)
        assert engine.portfolio.posted_variation_margin(account, unknown) is None
        assert engine.portfolio.statistics().pnls["RUB"]["PnL (total)"] == -3.0
    finally:
        engine.dispose()

    run = BacktestRunConfig(
        venues=[],
        data=[],
        start=day,
        end=3 * day,
        raise_exception=True,
        historical_futures=json.dumps(config),
    )

    assert run.historical_futures is not None
    assert json.loads(run.historical_futures)["dataset"] == config["dataset"]
    node = BacktestNode([run])
    try:
        (result,) = node.run()
        assert json.loads(result.summary["futures_run_reports_json"])["accounts"][0] == report
        assert result.stats_pnls["RUB"]["PnL (total)"] == -3.0
    finally:
        node.dispose()

    with pytest.raises(ValueError, match="historical replay"):
        BacktestRunConfig(
            venues=[],
            data=[],
            start=day,
            end=3 * day,
            chunk_size=1,
            historical_futures=json.dumps(config),
        )


@pytest.mark.parametrize("direction", [-1, 1])
def test_posted_variation_margin_excludes_closing_fill_and_commissions(direction: int) -> None:
    """
    Report only the clearing payment after the position closes.
    """
    instrument = "FUT.MOEX"

    terms = {
        "id": "future",
        "instrument": instrument,
        "effective_from": 1,
        "available_at": 1,
        "source_sha256": "a" * 64,
        "money": {
            "currency": "RUB",
            "lot_size": "1",
            "quantity_increment": "1",
            "price_increment": "1",
            "quotation": {"Points": {"tick_value": "10"}},
            "margin": {
                "initial_buy": "150",
                "initial_sell": "180",
                "maintenance_buy": "100",
                "maintenance_sell": "120",
            },
        },
    }

    contract = {
        "instrument": instrument,
        "terms_id": "future",
        "source_sha256": "b" * 64,
        "formula": "PriceDifferenceCurrentPointValue",
    }

    fills = [
        {
            **contract,
            "id": name,
            "at": at,
            "available_at": at,
            "position_id": "position",
            "delta": str(delta),
            "price": str(price),
            "commission": {"currency": "RUB", "amount_nanos": 2_000_000_000},
        }
        for name, at, delta, price in [("open", 2, direction, 100), ("close", 5, -direction, 120)]
    ]
    mark = {**contract, "source_sha256": "a" * 64, "available_at": 3, "price": "110"}

    config = {
        "schema": "nautilus-historical-futures-replay/v1",
        "venue": "MOEX",
        "dataset": "clearing",
        "opening_cash_nanos": "1000000000000",
        "terms": [terms],
        "fills": fills,
        "sessions": [{"id": "day", "at": 3, "marks": [mark]}],
    }

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_historical_futures_replay_json(json.dumps(config))
        engine.run(start=1, end=6)
        account = AccountId("MOEX-001")
        contract_id = InstrumentId.from_str(instrument)
        expected = (Currency.from_str("RUB"), direction * 100_000_000_000)

        assert engine.portfolio.posted_variation_margin(account) == expected
        assert engine.portfolio.posted_variation_margin(account, contract_id) == expected
        wallet = engine.portfolio.account(account_id=account).last_event.balances[0]
        assert wallet.total == Money(1_000 + 200 * direction - 4, Currency.from_str("RUB"))
    finally:
        engine.dispose()


@pytest.mark.parametrize("direction", [-1, 1])
def test_perpetual_daily_clearing_reconciles_engine_and_node(direction: int) -> None:
    """
    Replay the MOEX IMOEXF example and its opposite side on a compressed clock.
    """
    instrument = "IMOEXF-SPBFUT.MOEX"

    terms = {
        "id": "index",
        "instrument": instrument,
        "effective_from": 1,
        "available_at": 1,
        "source_sha256": "a" * 64,
        "money": {
            "currency": "RUB",
            "lot_size": "1",
            "quantity_increment": "1",
            "price_increment": "0.5",
            "quotation": {"Points": {"tick_value": "5"}},
            "margin": {
                "initial_buy": "150",
                "initial_sell": "180",
                "maintenance_buy": "100",
                "maintenance_sell": "120",
            },
        },
    }

    contract = {
        "instrument": instrument,
        "terms_id": "index",
        "formula": "PriceDifferenceCurrentPointValue",
    }

    fills = [
        {
            **contract,
            "source_sha256": "b" * 64,
            "id": name,
            "at": at,
            "available_at": at,
            "position_id": "index-cycle",
            "delta": str(direction * delta),
            "price": str(price),
            "commission": {"currency": "RUB", "amount_nanos": 0},
        }
        for name, at, delta, price in [
            ("open", 2, 1, 2802),
            ("add", 4, 1, 2797),
            ("close", 6, -2, 2861),
        ]
    ]
    # MOEX perpetual futures guide, December 2026, pp. 13-14. Final RUB
    # payments per contract after lot conversion and rounding to kopecks.
    sessions = []

    for at, price, funding, dividend in [
        (3, "2773", 3027, 0),
        (5, "2824.5", 3005, 7860),
        (7, "2866", 2962, 0),
    ]:
        mark = {
            **contract,
            "price": price,
            "source_sha256": "a" * 64,
            "available_at": at,
            "perpetual": {
                "instrument": instrument,
                "at": at,
                "available_at": at,
                "source_sha256": "c" * 64,
                "funding_kopecks": funding,
                "dividend_kopecks": dividend,
            },
        }

        sessions.append({"id": str(at), "at": at, "marks": [mark]})
    config = json.dumps(
        {
            "schema": "nautilus-historical-futures-replay/v1",
            "venue": "MOEX",
            "dataset": "index-perpetual",
            "opening_cash_nanos": "10000000000000",
            "terms": [terms],
            "fills": fills,
            "sessions": sessions,
            "equity_sampling": {"marks": [], "max_age_ns": 0},
        },
    )
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_historical_futures_replay_json(config)
        engine.run(start=1, end=8)
        report = json.loads(engine.futures_run_reports_json())["accounts"][0]
        equity = 10_000_000_000_000 + direction * 1_218_230_000_000
        assert report["valuation"]["equity_nanos"] == str(equity)
        account = AccountId("MOEX-001")
        # Closing fills realize the final 730 RUB separately from clearing receipts.
        assert engine.portfolio.posted_variation_margin(
            account,
            InstrumentId.from_str(instrument),
        ) == (
            Currency.from_str("RUB"),
            direction * 488_230_000_000,
        )
        wallet = engine.portfolio.account(account_id=account).last_event.balances[0]
        assert wallet.total == Money.from_str(f"{Decimal(equity).scaleb(-9):.2f} RUB")
    finally:
        engine.dispose()

    run = BacktestRunConfig(
        venues=[],
        data=[],
        start=1,
        end=8,
        raise_exception=True,
        historical_futures=config,
    )

    node = BacktestNode([run])
    try:
        (result,) = node.run()
        assert json.loads(result.summary["futures_run_reports_json"])["accounts"][0] == report
    finally:
        node.dispose()

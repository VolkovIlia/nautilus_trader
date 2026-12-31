# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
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
Screen MOEX signals in BacktestNode and evaluate the frozen winner.
"""

import argparse
import json
from collections.abc import Iterator
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from decimal import localcontext
from pathlib import Path
from statistics import mean
from statistics import median
from typing import Any

from weekly_catalog import bar_type
from weekly_catalog import read_universe
from weekly_strategy import MOSCOW
from weekly_strategy import RUB
from weekly_strategy import WeeklyCash
from weekly_strategy import WeeklyCashConfig

from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.analysis.tearsheet import create_tearsheet
from nautilus_trader.backtest import BacktestNode
from nautilus_trader.common import LogLevel
from nautilus_trader.config import BacktestDataConfig
from nautilus_trader.config import BacktestEngineConfig
from nautilus_trader.config import BacktestRunConfig
from nautilus_trader.config import BacktestVenueConfig
from nautilus_trader.config import DataCatalogConfig
from nautilus_trader.config import LoggerConfig
from nautilus_trader.execution import DefaultFillModel
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.execution import StaticLatencyModel
from nautilus_trader.model import AccountType
from nautilus_trader.model import BookType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import NautilusDataType
from nautilus_trader.model import OmsType
from nautilus_trader.model import Venue
from nautilus_trader.persistence import ParquetDataCatalog


STARTING_CASH = Decimal(300000)

SIGNALS = (
    ("passive", 8, 24),
    ("trend", 8, 32),
    ("trend", 16, 64),
    ("breakout", 8, 24),
    ("breakout", 16, 48),
    ("reversion", 6, 24),
    ("reversion", 12, 48),
)


def instant(day, hour=0) -> datetime:
    """
    Parse the given calendar date and hour in the Moscow time zone.
    """
    return datetime.fromisoformat(day).replace(hour=hour, tzinfo=MOSCOW)


def ns(date) -> int:
    """
    Convert the time to Unix nanoseconds at whole-second precision.
    """
    return int(date.timestamp()) * 1_000_000_000


def weeks(first, count) -> Iterator[tuple[str, str]]:
    """
    Yield the Monday and Friday dates for consecutive research weeks.
    """
    monday = datetime.fromisoformat(first).date()
    for offset in range(count):
        start = monday + timedelta(weeks=offset)
        yield start.isoformat(), (start + timedelta(days=4)).isoformat()


TRAIN = tuple(weeks("2026-08-03", 12))
HOLDOUT = (*weeks("2026-10-26", 6), ("2026-12-07", "2026-12-10"))


def check_reference(
    catalog: Path,
    reference: Path,
    instrument: str,
    windows: tuple[tuple[str, str], ...],
) -> None:
    """
    Require identical hourly inputs including warmup and availability for each fold.
    """
    source = ParquetDataCatalog(str(reference))
    target = ParquetDataCatalog(str(catalog))
    (expected,) = source.instruments([instrument])
    (actual,) = target.instruments([instrument])
    for field in ("id", "lot_size", "price_increment", "size_increment", "quote_currency"):
        if getattr(expected, field) != getattr(actual, field):
            raise ValueError(f"{instrument} reference mismatch in {field}")

    kind = bar_type(actual.id)
    mapping = RussianBarMapping(kind, actual.price_precision, actual.size_precision, "1")

    for start, end in windows:
        first = ns(instant(start) - timedelta(days=14))
        last = ns(instant(end, 19))
        # The catalog and BacktestNode filter by receipt. Include late arrivals
        # whose exchange closes preceded the first selected receipt.
        report = mapping.compare_bars(
            source.query_bars([str(kind)], first, last),
            target.query_bars([str(kind)], first, last),
            start_ns=0,
            end_ns=last,
            as_of_ns=last,
        )

        if not report.same_values or report.receipt_mismatches:
            raise ValueError(
                f"{instrument} {start} reference mismatch "
                f"shared={report.shared} reference_only={len(report.reference_only)} "
                f"candidate_only={len(report.candidate_only)} "
                f"prices={len(report.price_mismatches)} volumes={len(report.volume_mismatches)} "
                f"receipts={len(report.receipt_mismatches)}",
            )


def run_fold(
    catalog,
    instrument,
    signal,
    fast,
    slow,
    window,
    fee,
    path=None,
    *,
    limit_offset_ticks: int | None = None,
    max_entry_units: int | None = None,
    max_entry_rub: Decimal | None = None,
) -> dict[str, Any]:
    """
    Run and report one strategy configuration for a calendar window.
    """
    start, end = window
    symbol = InstrumentId.from_str(instrument)
    instrument_bars = bar_type(symbol)

    venue = BacktestVenueConfig(
        name="MOEX",
        oms_type=OmsType.NETTING,
        account_type=AccountType.CASH,
        base_currency=RUB,
        starting_balances=[f"{STARTING_CASH} RUB"],
        book_type=BookType.L1_MBP,
        bar_execution=True,
        liquidity_consumption=True,
        allow_cash_borrowing=False,
        fee_model=MakerTakerFeeModel(maker_rate=fee, taker_rate=fee),
        fill_model=DefaultFillModel(prob_slippage=1.0, random_seed=42),
        latency_model=StaticLatencyModel(base_latency_nanos=1_000_000_000),
    )

    data = BacktestDataConfig(
        data_type=NautilusDataType.Bar,
        catalog=DataCatalogConfig(path=str(catalog), read_only=True),
        instrument_id=symbol,
        bar_types=[str(instrument_bars)],
        start_time=ns(instant(start) - timedelta(days=14)),
        end_time=ns(instant(end, 19)),
    )

    run = BacktestRunConfig(
        venues=[venue],
        data=[data],
        raise_exception=True,
        dispose_on_completion=False,
        engine=BacktestEngineConfig(logging=LoggerConfig(stdout_level=LogLevel.ERROR)),
    )

    candidate = {"instrument": instrument, "signal": signal, "fast": fast, "slow": slow}
    if limit_offset_ticks is not None:
        candidate["limit_offset_ticks"] = limit_offset_ticks

    strategy = WeeklyCash(
        WeeklyCashConfig.from_candidate(
            candidate,
            instrument_bars,
            max_entry_units=max_entry_units,
            max_entry_rub=max_entry_rub,
            first_trade=ns(instant(start)),
            final_exit=ns(instant(end, 16)),
        ),
    )

    node = BacktestNode(configs=[run])
    try:
        node.build()
        node.add_strategy(run.id, strategy)
        (result,) = node.run()

        if strategy.failure:
            raise RuntimeError(f"{instrument} strategy callback failed") from strategy.failure
        cache = node.get_engine_cache(run.id)
        portfolio = node.get_engine_portfolio(run.id)
        account = portfolio.account(Venue("MOEX"))
        if account is None:
            raise RuntimeError("MOEX cash account is missing from the backtest")
        actual = account.balance_total(RUB).as_decimal()

        if (
            cache.positions_open(instrument_id=symbol)
            or cache.orders_open(instrument_id=symbol)
            or strategy.denied_orders
            or not result.iterations
        ):
            raise RuntimeError(f"{instrument} has an incomplete or rejected cycle on {end}")

        if path is not None:
            node.generate_fills_report(run.id).to_csv(path / f"{start}-fills.csv")
            node.generate_account_report(run.id, Venue("MOEX")).to_csv(
                path / f"{start}-account.csv",
            )
            node.generate_positions_report(run.id).to_csv(path / f"{start}-positions.csv")

            if result.total_positions:
                create_tearsheet(
                    result,
                    output_path=str(path / f"{start}-tearsheet.html"),
                    title=f"{instrument} · {start} through {end} · fee {fee}",
                    currency=RUB,
                    node=node,
                )

        with localcontext(prec=50):
            commission = Decimal(0)

            for order in cache.orders(instrument_id=symbol):
                for currency, amount in order.commissions().items():
                    if currency != RUB:
                        raise RuntimeError("Unexpected commission currency in RUB backtest")
                    commission += amount.as_decimal()
            net = actual - STARTING_CASH

        return {
            **candidate,
            **({"max_entry_units": max_entry_units} if max_entry_units is not None else {}),
            **({"max_entry_rub": str(max_entry_rub)} if max_entry_rub is not None else {}),
            "window": list(window),
            "fee": str(fee),
            "net_pnl_rub": str(net),
            "commission_rub": str(commission),
            "final_cash_rub": str(actual),
            "closed_positions": result.total_positions,
            "orders": result.total_orders,
            "max_drawdown": str(strategy.drawdown),
            "denied_orders": strategy.denied_orders,
            "iterations": result.iterations,
        }
    finally:
        node.dispose()


def write(path, value) -> None:
    """
    Write a formatted JSON research report.
    """
    with path.open("x", encoding="utf-8") as file:
        json.dump(value, file, indent=2)
        file.write("\n")


def research(
    data,
    reports,
    instruments,
    *,
    limit_offset_ticks: int | None = None,
    reference_catalog: Path | None = None,
) -> None:
    """
    Rank candidates on training weeks and evaluate them on held-out data.
    """
    fees = Decimal("0.0010")
    catalog = data / "catalog"

    if reference_catalog is not None:
        for instrument in instruments:
            check_reference(catalog, reference_catalog, instrument, TRAIN)
    reports.mkdir(mode=0o700, exist_ok=True)
    rankings: list[dict[str, Any]] = []

    for instrument in instruments:
        for signal, fast, slow in SIGNALS:
            try:
                folds = [
                    run_fold(
                        catalog,
                        instrument,
                        signal,
                        fast,
                        slow,
                        window,
                        fees,
                        limit_offset_ticks=limit_offset_ticks,
                    )
                    for window in TRAIN
                ]
            except RuntimeError as e:
                print("excluded", instrument, signal, fast, slow, e, flush=True)
                continue
            net = [Decimal(fold["net_pnl_rub"]) for fold in folds]

            row = {
                "instrument": instrument,
                "signal": signal,
                "fast": fast,
                "slow": slow,
                "median_rub": str(median(net)),
                "mean_rub": str(mean(net)),
                "worst_rub": str(min(net)),
                "positive_folds": sum(value > 0 for value in net),
                "folds": folds,
            }

            rankings.append(row)
            print(
                instrument,
                signal,
                fast,
                slow,
                row["mean_rub"],
                row["worst_rub"],
                flush=True,
            )
    rankings.sort(
        key=lambda row: (
            Decimal(row["mean_rub"]),
            Decimal(row["median_rub"]),
            Decimal(row["worst_rub"]),
        ),
        reverse=True,
    )

    if not rankings:
        raise RuntimeError("no strategies ran successfully")
    write(reports / "training.json", rankings)
    candidate = rankings[0]
    frozen = {key: candidate[key] for key in ("instrument", "signal", "fast", "slow")}
    if limit_offset_ticks is not None:
        frozen["limit_offset_ticks"] = limit_offset_ticks
    write(reports / "frozen.json", frozen)

    if reference_catalog is not None:
        check_reference(catalog, reference_catalog, candidate["instrument"], HOLDOUT)

    for name, fee in (("base", Decimal("0.0005")), ("stress", fees)):
        audit = reports / name
        audit.mkdir(mode=0o700)
        winner = [
            run_fold(
                catalog,
                candidate["instrument"],
                candidate["signal"],
                candidate["fast"],
                candidate["slow"],
                window,
                fee,
                audit,
                limit_offset_ticks=limit_offset_ticks,
            )
            for window in HOLDOUT
        ]
        passive = [
            run_fold(
                catalog,
                candidate["instrument"],
                "passive",
                8,
                24,
                window,
                fee,
                limit_offset_ticks=limit_offset_ticks,
            )
            for window in HOLDOUT
        ]
        write(
            reports / f"holdout-{name}.json",
            {"winner": winner, "passive": passive, "cash_rub": "0"},
        )
        print(
            "holdout",
            name,
            [(row["net_pnl_rub"], row["closed_positions"]) for row in winner],
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data", type=Path)
    parser.add_argument("reports", type=Path)
    parser.add_argument("--instrument")
    parser.add_argument(
        "--reference-catalog",
        type=Path,
        help="Require matching hourly candles and receipts in a second Parquet catalog",
    )
    parser.add_argument(
        "--limit-offset-ticks",
        type=int,
        help="Use DAY limits this many ticks through the bar close",
    )
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    metadata = read_universe(args.data)
    universe = [row["instrument_id"] for row in metadata]
    if args.instrument:
        if args.instrument not in universe:
            parser.error("instrument absent from the capture")
        universe = [args.instrument]

    if args.smoke:
        if args.reference_catalog is not None:
            check_reference(args.data / "catalog", args.reference_catalog, universe[0], TRAIN[:1])
        print(
            run_fold(
                args.data / "catalog",
                universe[0],
                "trend",
                8,
                32,
                TRAIN[0],
                Decimal("0.0005"),
                limit_offset_ticks=args.limit_offset_ticks,
            ),
        )
    else:
        research(
            args.data,
            args.reports,
            universe,
            reference_catalog=args.reference_catalog,
            limit_offset_ticks=args.limit_offset_ticks,
        )

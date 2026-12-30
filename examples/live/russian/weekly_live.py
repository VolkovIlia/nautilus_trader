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
Run the frozen MOEX strategy on T-Bank data with Nautilus paper execution.
"""

import argparse
import json
import threading
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from weekly_backtest import STARTING_CASH
from weekly_backtest import instant
from weekly_backtest import ns
from weekly_backtest import write
from weekly_catalog import bar_type
from weekly_strategy import MOSCOW
from weekly_strategy import RUB
from weekly_strategy import WeeklyCash
from weekly_strategy import WeeklyCashConfig

from nautilus_trader.adapters.russian import TBANK_CLIENT_ID
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.adapters.russian import TBankDataClientConfig
from nautilus_trader.adapters.russian import TBankDataClientFactory
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.adapters.sandbox import SandboxExecutionClientConfig
from nautilus_trader.adapters.sandbox import SandboxExecutionClientFactory
from nautilus_trader.analysis.reporter import ReportProvider
from nautilus_trader.common import Environment
from nautilus_trader.execution import DefaultFillModel
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.live import LiveNode
from nautilus_trader.live import LiveRiskEngineConfig
from nautilus_trader.model import AccountType
from nautilus_trader.model import BarType
from nautilus_trader.model import BookType
from nautilus_trader.model import Equity
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderSide
from nautilus_trader.model import TraderId
from nautilus_trader.model import Venue
from nautilus_trader.persistence import ParquetDataCatalog


try:
    from nautilus_mcp import paper
except ModuleNotFoundError as e:
    if e.name != "nautilus_mcp":
        raise
    paper = None


class WeeklyPaper(WeeklyCash):
    """
    Run a weekly strategy with live quotes and simulated execution.
    """

    smoke: bool

    def __init__(self, config: WeeklyCashConfig) -> None:
        """
        Add smoke-cycle state to the ordinary cash strategy.
        """
        super().__init__(config)
        self.smoke_buy = False
        self.smoke_sell = False

    def on_start(self) -> None:
        """
        Poll more frequently during short smoke trials.
        """
        if self.smoke:
            self.poll_interval = timedelta(seconds=5)
        super().on_start()

    def market_check(self) -> None:
        """
        Keep the explicit one-lot smoke cycle separate from signal trading.
        """
        if not self.smoke:
            super().market_check()
            return

        now = self.clock.utc_now().astimezone(MOSCOW)
        symbol = self.weekly_config.instrument_id
        self._refresh_quote()
        instrument = self.cache.instrument(symbol)
        owned = self._owned_units()
        working = any(not order.is_closed for order in self.cache.orders(instrument_id=symbol))
        if self.quote_fresh() and not working:
            if not self.smoke_buy:
                if instrument is None:
                    raise RuntimeError("paper instrument is missing from the native cache")
                self.smoke_buy = self.place(OrderSide.BUY, instrument.lot_size.as_decimal())
            elif owned > 0:
                self.smoke_sell = self.place(OrderSide.SELL, owned)

        if self.smoke_sell and owned == 0 and self.bars and not working:
            self.stop_node()

        self._request_closed_bars(now, warmup_only=True)

    def on_historical_bars(self, bars) -> None:
        """
        Disable signal trading throughout the smoke cycle.
        """
        if not self.smoke:
            super().on_historical_bars(bars)
            return

        for bar in bars:
            if bar.ts_event > self.last_bar:
                self.bars += 1
                self.update_indicators(bar)


def reconcile_cash(orders) -> tuple[Decimal, Decimal]:
    """
    Recompute cash and inventory from the native fills.
    """
    expected_cash = STARTING_CASH
    filled_quantity = Decimal(0)

    for order in orders:
        for event in order.events():
            if not isinstance(event, OrderFilled):
                continue
            units = event.last_qty.as_decimal()
            if event.order_side == OrderSide.SELL:
                units = -units
            filled_quantity += units
            expected_cash -= units * event.last_px.as_decimal()
            if event.commission is not None:
                expected_cash -= event.commission.as_decimal()
    return expected_cash, filled_quantity


def _paper_execution(venue: Venue) -> SandboxExecutionClientConfig:
    fee = Decimal("0.0005") if paper is None else paper.registry.PAPER_FEE

    return SandboxExecutionClientConfig(
        venue=venue,
        starting_balances=[Money.from_str(f"{STARTING_CASH} RUB")],
        base_currency=RUB,
        oms_type=OmsType.NETTING,
        account_type=AccountType.CASH,
        book_type=BookType.L1_MBP,
        fill_model=DefaultFillModel(prob_slippage=1.0, random_seed=42),
        fee_model=MakerTakerFeeModel(maker_rate=fee, taker_rate=fee),
        bar_execution=False,
        liquidity_consumption=True,
    )


def _configure_data(args, selection) -> tuple[Equity, BarType, TBankDataClientConfig]:
    catalog = ParquetDataCatalog(str(args.data / "catalog"))
    (instrument,) = catalog.instruments([selection["instrument"]])
    records = json.loads((args.data / "universe.json").read_bytes())["instruments"]
    (metadata,) = (row for row in records if row["instrument_id"] == str(instrument.id))
    bars = bar_type(instrument.id)

    mapping = RussianBarMapping(
        bars,
        instrument.price_precision,
        instrument.size_precision,
        str(instrument.lot_size),
    )

    provider, (listing,) = TBankInstrumentProvider.from_shares(
        json.dumps([metadata["broker_reference"]]),
        instrument.ts_init,
    )

    if (
        listing.id != instrument.id
        or listing.price_increment != instrument.price_increment
        or listing.lot_size != instrument.lot_size
        or listing.quote_currency != instrument.quote_currency
    ):
        raise ValueError("catalog instrument conflicts with the broker reference")

    data = TBankDataClientConfig(
        [(mapping, metadata["broker_reference"]["uid"])],
        "sandbox",
        args.token_file.read_text(encoding="utf-8").strip(),
        12,
        provider=provider,
    )

    return instrument, bars, data


def _run_node(node: LiveNode, args, strategy: WeeklyCash, start, stop_at) -> bool:
    control = getattr(args, "paper_control", None)
    if control:
        if paper is None:
            raise RuntimeError("Install nautilus-mcp for paper control")

        now = datetime.now(tz=MOSCOW)

        deployment = paper.PaperDeployment(
            control,
            type(strategy).__name__,
            str(strategy.weekly_config.instrument_id),
            ns(now + timedelta(seconds=30)) if args.smoke else ns(start),
            ns(now + timedelta(seconds=150)) if args.smoke else ns(stop_at),
        )

        return paper.run_paper_node(node, deployment, strategy)

    timeout = 150 if args.smoke else (stop_at - datetime.now(tz=MOSCOW)).total_seconds()
    timer = threading.Timer(timeout, node.handle().stop)
    timer.daemon = True
    timer.start()
    try:
        node.run()
        return True
    finally:
        timer.cancel()


def _strategy(node: LiveNode, selection, bars, start, end, *, smoke: bool) -> WeeklyCash:
    config = WeeklyCashConfig.from_candidate(
        selection | {"limit_offset_ticks": None} if smoke else selection,
        bars,
        first_trade=ns(start),
        final_exit=ns(end),
        live=True,
        data_client=TBANK_CLIENT_ID,
    )

    if smoke:
        strategy = WeeklyPaper(config)
        strategy.smoke = True
    else:
        strategy = WeeklyCash(config)
    strategy.stop_node = node.handle().stop
    return strategy


def _run_selected(
    node: LiveNode,
    args,
    bars,
    start,
    end,
    stop_at,
) -> tuple[WeeklyCash | None, dict]:
    if paper is None:
        raise RuntimeError("Install nautilus-mcp for paper control")

    deployment = paper.PaperDeployment(
        args.paper_control,
        "WeeklyCash",
        str(bars.instrument_id),
        ns(start),
        ns(stop_at),
    )

    candidate = {}

    def build(choice) -> WeeklyCash:
        nonlocal candidate
        candidate = choice.candidate()
        strategy = _strategy(node, candidate, bars, start, end, smoke=False)
        write(
            args.output / "selection.json",
            {"candidate": candidate, "configuration": choice.model_dump(mode="json")},
        )
        return strategy

    result = paper.run_configured_paper_node(
        node,
        deployment,
        dataset=args.paper_dataset,
        factory=build,
    )

    if result is not None and not isinstance(result, WeeklyCash):
        raise RuntimeError("Unexpected paper strategy")
    return result, candidate


def _selection(args) -> tuple[dict, str | None]:
    selection = json.loads(args.candidate.read_bytes())
    dataset = getattr(args, "paper_dataset", None)
    if dataset is not None:
        if not dataset.strip() or args.smoke or not args.paper_control or paper is None:
            raise ValueError("Research selection requires a non-smoke MCP paper deployment")

        if set(selection) != {"instrument"}:
            raise ValueError("Supply only the operator-selected instrument for research selection")
    return selection, dataset


def run(args) -> None:
    """
    Run the paper node and verify the resulting execution reports.
    """
    start = instant(args.monday)
    if start.weekday() != 0:
        raise ValueError("a paper run must start on Monday")
    end = start + timedelta(days=4, hours=16)
    stop_at = end + timedelta(hours=2, minutes=10)
    now = datetime.now(tz=MOSCOW)
    if not args.smoke and not now < start:
        raise ValueError("start before the selected week to avoid a partial forward test")
    selection, dataset = _selection(args)
    args.output.mkdir(mode=0o700)
    write(
        args.output / "run.json",
        {
            "candidate": selection,
            "started_at": now.isoformat(),
            "smoke": args.smoke,
            "first_session": (start + timedelta(hours=10)).isoformat(),
            "flatten_from": end.isoformat(),
            "stop_at": stop_at.isoformat(),
            "starting_cash_rub": str(STARTING_CASH),
        },
    )
    instrument, bars, data = _configure_data(args, selection)

    node = (
        LiveNode.builder("MOEX-WEEKLY-PAPER", TraderId("MOEX-WEEKLY-001"), Environment.SANDBOX)
        .with_reconciliation(False)
        .with_delay_post_stop_secs(2)
        .with_risk_engine_config(
            LiveRiskEngineConfig(
                bypass=False,
                max_order_submit_rate="4/00:01:00",
                max_notional_per_order={str(instrument.id): STARTING_CASH},
            ),
        )
        .add_data_client(None, TBankDataClientFactory(), data)
        .add_simulated_exec_client(
            "MOEX",
            SandboxExecutionClientFactory(),
            _paper_execution(instrument.id.venue),
        )
        .build()
    )
    try:
        if dataset is not None:
            strategy, selection = _run_selected(node, args, bars, start, end, stop_at)
            if strategy is None:
                return
        else:
            strategy = _strategy(node, selection, bars, start, end, smoke=args.smoke)
            node.add_strategy(strategy)
            if not _run_node(node, args, strategy, start, stop_at):
                return
        account = node.portfolio.account(instrument.id.venue)
        orders = node.cache.orders(instrument_id=instrument.id)
        positions = node.cache.positions(instrument_id=instrument.id)
        flat = not node.cache.positions_open(instrument_id=instrument.id)
        final_cash = None if account is None else account.balance_total(RUB).as_decimal()
        expected_cash, filled_quantity = reconcile_cash(orders)
        expected_sessions = {(start + timedelta(days=day)).date().isoformat() for day in range(5)}
        completed_week = datetime.now(tz=MOSCOW) >= stop_at and expected_sessions.issubset(
            strategy.observed_sessions,
        )
        ReportProvider.generate_fills_report(orders).to_csv(args.output / "fills.csv")
        ReportProvider.generate_positions_report(positions, node.cache.position_snapshots()).to_csv(
            args.output / "positions.csv",
        )

        if account is not None:
            ReportProvider.generate_account_report(account).to_csv(args.output / "account.csv")
        write(
            args.output / "summary.json",
            {
                "candidate": selection,
                "smoke": args.smoke,
                "quotes": strategy.quotes,
                "bars": strategy.bars,
                "observed_sessions": sorted(strategy.observed_sessions),
                "completed_week": completed_week,
                "orders": len(orders),
                "flat": flat,
                "denied_or_rejected": strategy.denied_orders,
                "has_working_orders": any(not order.is_closed for order in orders),
                "final_cash_rub": None if final_cash is None else str(final_cash),
                "expected_cash_rub": str(expected_cash),
                "signed_filled_quantity": str(filled_quantity),
                "max_drawdown": str(strategy.drawdown),
                "callback_failure": None if not strategy.failure else str(strategy.failure),
            },
        )

        if (
            strategy.failure
            or not strategy.quotes
            or not strategy.bars
            or not flat
            or strategy.denied_orders
            or any(not order.is_closed for order in orders)
            or final_cash != expected_cash
            or filled_quantity
            or (args.smoke and len(orders) != 2)
            or (not args.smoke and not completed_week)
        ):
            raise RuntimeError(f"incomplete paper cycle, see {args.output / 'summary.json'}")
    finally:
        node.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--token-file", required=True, type=Path)
    parser.add_argument("--monday", required=True)
    parser.add_argument("--paper-control", type=Path, help="Wait for MCP paper authorization")
    parser.add_argument(
        "--paper-dataset",
        help="Allow a completed WeeklyCash trial from this dataset revision",
    )
    parser.add_argument("--smoke", action="store_true", help="trade one virtual lot immediately")
    run(parser.parse_args())

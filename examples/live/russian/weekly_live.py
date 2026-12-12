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
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import time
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
from nautilus_trader.adapters.sandbox import SandboxExecutionClientConfig
from nautilus_trader.adapters.sandbox import SandboxExecutionClientFactory
from nautilus_trader.analysis.reporter import ReportProvider
from nautilus_trader.common import Environment
from nautilus_trader.execution import DefaultFillModel
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.live import DataClientConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.live import LiveRiskEngineConfig
from nautilus_trader.live.clients import DataClientFactory
from nautilus_trader.live.clients import MarketDataClient
from nautilus_trader.model import AccountType
from nautilus_trader.model import BookType
from nautilus_trader.model import Equity
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderSide
from nautilus_trader.model import TraderId
from nautilus_trader.model import Venue
from nautilus_trader.persistence import ParquetDataCatalog


class CatalogInstrumentClient(MarketDataClient):
    """
    Publish an instrument definition from the research catalog.
    """

    instrument: Equity

    async def _connect(self) -> None:
        self._handle_instrument(self.instrument)

    async def _disconnect(self) -> None:
        pass


class CatalogInstrumentFactory(DataClientFactory):
    """
    Construct the data client for the selected catalog instrument.
    """

    def __init__(self, instrument: Equity) -> None:
        """
        Retain the definition to publish at node startup.
        """
        self.instrument = instrument

    def create(self, *, name, config, cache, clock) -> CatalogInstrumentClient:
        """
        Create the data client with the owning node context.
        """
        client = CatalogInstrumentClient(name=name, config=config, cache=cache, clock=clock)
        client.instrument = self.instrument
        return client


class WeeklyPaper(WeeklyCash):
    """
    Run a weekly strategy with live quotes and simulated execution.
    """

    smoke: bool
    stop_node: Callable[[], None]

    def __init__(self, config: WeeklyCashConfig) -> None:
        """
        Initialize quote, candle and smoke-cycle state.
        """
        super().__init__(config)
        self.quotes = 0
        self.bars = 0
        self.observed_sessions = set()
        self.requested = False
        self.subscribed = False
        self.quote = None
        self.smoke_buy = False
        self.smoke_sell = False

    def on_start(self) -> None:
        """
        Schedule the recurring market check.
        """
        self.clock.set_timer(
            "market-check",
            timedelta(seconds=5 if self.smoke else 30),
            callback=self.poll,
            fire_immediately=True,
        )

    def on_stop(self) -> None:
        """
        Stop polling and release the quote subscription.
        """
        self.clock.cancel_timer("market-check")

        if self.subscribed:
            self.unsubscribe_quotes(self.weekly_config.instrument_id, client_id=TBANK_CLIENT_ID)

    def on_quote(self, quote) -> None:
        """
        Retain the latest broker quote.
        """
        self.quote = quote
        self.quotes += 1
        if self.quotes == 1:
            print(f"T-Bank quote {quote}", flush=True)

    def quote_fresh(self) -> bool:
        """
        Check that the retained quote is within the allowed age.
        """
        return self.quote is not None and (
            0 <= self.clock.timestamp_ns() - self.quote.ts_event <= 15_000_000_000
        )

    def poll(self, _event) -> None:
        """
        Run the market check and stop the node if it fails.
        """
        try:
            self.market_check()
        except Exception as e:
            self.failure = e
            self.stop_node()
            raise

    def market_check(self) -> None:
        """
        Manage subscriptions, liquidation and hourly candle requests.
        """
        now = self.clock.utc_now().astimezone(MOSCOW)

        if not self.smoke and (
            ns(now) < self.weekly_config.first_trade
            or now.weekday() >= 5
            or not time(9, 55) <= now.time() < time(18, 5)
        ):
            if self.subscribed:
                self.unsubscribe_quotes(self.weekly_config.instrument_id, client_id=TBANK_CLIENT_ID)
                self.subscribed = False
            return
        symbol = self.weekly_config.instrument_id

        if not self.quote_fresh():
            if self.subscribed:
                self.unsubscribe_quotes(symbol, client_id=TBANK_CLIENT_ID)
            self.subscribe_quotes(symbol, client_id=TBANK_CLIENT_ID)
            self.subscribed = True

        instrument = self.cache.instrument(symbol)
        owned = sum(
            (position.signed_qty for position in self.cache.positions_open(instrument_id=symbol)),
            Decimal(0),
        )
        working = any(not order.is_closed for order in self.cache.orders(instrument_id=symbol))
        if self.quote_fresh() and not working:
            if self.smoke and not self.smoke_buy:
                if instrument is None:
                    raise RuntimeError("paper instrument is missing from the native cache")
                self.place(OrderSide.BUY, instrument.lot_size.as_decimal())
                self.smoke_buy = True
            elif owned > 0 and (self.smoke or ns(now) >= self.weekly_config.final_exit):
                self.place(OrderSide.SELL, owned)
                self.smoke_sell = self.smoke

        if self.smoke_sell and owned == 0 and self.bars and not working:
            self.stop_node()

        self._request_closed_bars(now)

    def _request_closed_bars(self, now: datetime) -> None:
        close = now.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
        if self.requested or ns(close) <= self.last_bar or (not self.smoke and now.minute >= 2):
            return

        if self.last_bar:
            start = datetime.fromtimestamp(self.last_bar // 1_000_000_000, tz=UTC)
        else:
            warmup_anchor = (
                close
                if self.smoke
                else datetime.fromtimestamp(self.weekly_config.first_trade // 1_000_000_000, tz=UTC)
            )
            start = warmup_anchor - timedelta(days=14)
        self.requested = True
        self.request_bars(
            self.weekly_config.bar_type,
            start=start,
            end=close,
            client_id=TBANK_CLIENT_ID,
            callback=self.request_complete,
        )

    def request_complete(self, _request_id) -> None:
        """
        Allow the next candle request after the current one completes.
        """
        self.requested = False

    def on_historical_bars(self, bars) -> None:
        """
        Warm up the indicators or process new closed candles.
        """
        try:
            for bar in bars:
                if bar.ts_event <= self.last_bar:
                    continue
                self.bars += 1

                if self.smoke or not self.quote_fresh():
                    self.update_indicators(bar)
                else:
                    if 0 <= self.clock.timestamp_ns() - bar.ts_event <= 120_000_000_000:
                        session = datetime.fromtimestamp(bar.ts_event // 1_000_000_000, tz=MOSCOW)
                        self.observed_sessions.add(session.date().isoformat())
                    super().on_bar(bar)

            if bars:
                print(f"T-Bank candle {bars[-1]}, cumulative {self.bars}", flush=True)
        except Exception as e:
            self.failure = e
            self.stop_node()
            raise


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
    fee = Decimal("0.0005")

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
    args.output.mkdir(mode=0o700)
    selection = json.loads(args.candidate.read_bytes())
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

    data = TBankDataClientConfig(
        [(mapping, metadata["broker_reference"]["uid"])],
        "sandbox",
        args.token_file.read_text().strip(),
        12,
    )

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
        .add_data_client("CATALOG", CatalogInstrumentFactory(instrument), DataClientConfig())
        .add_simulated_exec_client(
            "MOEX",
            SandboxExecutionClientFactory(),
            _paper_execution(instrument.id.venue),
        )
        .build()
    )
    handle = node.handle()

    strategy = WeeklyPaper(
        WeeklyCashConfig(
            instrument_id=instrument.id,
            bar_type=bars,
            first_trade=ns(start),
            final_exit=ns(end),
            signal=selection["signal"],
            fast=selection["fast"],
            slow=selection["slow"],
            live=True,
            data_client=TBANK_CLIENT_ID,
        ),
    )

    strategy.smoke = args.smoke
    strategy.stop_node = handle.stop
    node.add_strategy(strategy)
    timeout = 150 if args.smoke else (stop_at - now).total_seconds()
    timer = threading.Timer(timeout, handle.stop)
    timer.daemon = True
    timer.start()
    try:
        node.run()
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
        timer.cancel()
        node.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--token-file", required=True, type=Path)
    parser.add_argument("--monday", required=True)
    parser.add_argument("--smoke", action="store_true", help="trade one virtual lot immediately")
    run(parser.parse_args())

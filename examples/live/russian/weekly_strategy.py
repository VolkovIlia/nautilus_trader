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
Reusable long-only Nautilus strategy for a weekly MOEX sandbox run.
"""

from datetime import UTC
from datetime import datetime
from datetime import time
from decimal import ROUND_FLOOR
from decimal import Decimal
from zoneinfo import ZoneInfo

from nautilus_trader.config import StrategyConfig
from nautilus_trader.indicators import DonchianChannel
from nautilus_trader.indicators import ExponentialMovingAverage
from nautilus_trader.indicators import RelativeStrengthIndex
from nautilus_trader.model import Bar
from nautilus_trader.model import Currency
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderDenied
from nautilus_trader.model import OrderRejected
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Quantity
from nautilus_trader.model import TimeInForce
from nautilus_trader.trading import Strategy


MOSCOW = ZoneInfo("Europe/Moscow")
RUB = Currency.from_str("RUB")


class WeeklyCashConfig(StrategyConfig):
    """
    Configure signals, execution scope and session boundaries for a cash strategy.
    """

    def __init__(
        self,
        *,
        instrument_id,
        bar_type,
        signal,
        fast,
        slow,
        first_trade,
        final_exit,
        allocation=Decimal("0.80"),
        live=False,
        data_client=None,
        exec_client=None,
        account_id=None,
        warmup=(),
    ) -> None:
        """
        Validate the allocation and indicator periods.
        """
        super().__init__()

        if not 0 < allocation <= Decimal("0.90") or not 1 <= fast < slow:
            raise ValueError("invalid signal periods or cash allocation")
        self.instrument_id = instrument_id
        self.bar_type = bar_type
        self.signal = signal
        self.fast = fast
        self.slow = slow
        self.first_trade = first_trade
        self.final_exit = final_exit
        self.allocation = allocation
        self.live = live
        self.data_client = data_client
        self.exec_client = exec_client
        self.account_id = account_id
        self.warmup = warmup


class WeeklyCash(Strategy):
    """
    Trade one cash instrument within the configured Moscow sessions.
    """

    def __init__(self, config: WeeklyCashConfig) -> None:
        """
        Initialize the native indicators and risk tracking.
        """
        super().__init__(config)
        self.weekly_config = config
        self.fast = ExponentialMovingAverage(config.fast)
        self.slow = ExponentialMovingAverage(config.slow)
        self.channel = DonchianChannel(config.slow)
        self.rsi = RelativeStrengthIndex(config.fast)
        self.account_scope = (
            {"venue": config.instrument_id.venue}
            if config.account_id is None
            else {"account_id": config.account_id}
        )
        self.last_bar = 0
        self.drawdown = Decimal(0)
        self.equity_peak = Decimal(0)
        self.entry_equity_limit = None
        self.risk_halted = False
        self.failure = None
        self.denied_orders = 0

    def on_start(self) -> None:
        """
        Warm up the indicators and subscribe to replay bars where needed.
        """
        for bar in self.weekly_config.warmup:
            self.update_indicators(bar)

        if not self.weekly_config.live:
            self.subscribe_bars(
                self.weekly_config.bar_type,
                client_id=self.weekly_config.data_client,
            )

    def on_stop(self) -> None:
        """
        Release the bar subscription used for replay.
        """
        if not self.weekly_config.live:
            self.unsubscribe_bars(
                self.weekly_config.bar_type,
                client_id=self.weekly_config.data_client,
            )

    def update_indicators(self, bar) -> None:
        """
        Advance the indicators and record the latest bar time.
        """
        self.fast.handle_bar(bar)
        self.slow.handle_bar(bar)
        self.channel.handle_bar(bar)
        self.rsi.handle_bar(bar)
        self.last_bar = bar.ts_event

    def signals(self, bar, prior_upper) -> tuple[bool, bool]:
        """
        Evaluate entry and exit signals for the configured strategy.
        """
        close = float(bar.close.as_decimal())

        match self.weekly_config.signal:
            case "passive":
                return True, False
            case "trend":
                return (
                    self.fast.value > self.slow.value,
                    self.fast.value < self.slow.value,
                )
            case "breakout":
                return close > prior_upper, close < self.fast.value
            case "reversion":
                enter = self.rsi.value < 30.0 and close < self.fast.value
                return enter, self.rsi.value >= 55.0
            case _:
                raise ValueError("unknown cash strategy")

    def measure_equity(self, cash) -> Decimal:
        """
        Mark account equity and update the peak and drawdown.
        """
        equity = self.portfolio.equity(**self.account_scope).get(RUB)
        marked = cash if equity is None else equity.as_decimal()
        self.equity_peak = max(self.equity_peak, marked)
        if self.equity_peak > 0:
            self.drawdown = max(self.drawdown, (self.equity_peak - marked) / self.equity_peak)
        return marked

    def on_bar(self, bar) -> None:
        """
        Process the bar and retain any strategy failure.
        """
        if self.failure is not None:
            return
        try:
            self.process_bar(bar)
        except Exception as e:
            self.failure = e
            raise

    def on_order_denied(self, event: OrderDenied) -> None:
        """
        Count orders denied by the node.
        """
        del event
        self.denied_orders += 1

    def on_order_rejected(self, event: OrderRejected) -> None:
        """
        Count orders rejected by the execution venue.
        """
        del event
        self.denied_orders += 1

    def process_bar(self, bar) -> None:
        """
        Evaluate a completed bar and trade within the cash and session limits.
        """
        if bar.ts_event <= self.last_bar:
            return
        prior_upper = self.channel.upper
        prior_initialized = self.channel.initialized
        self.update_indicators(bar)
        if bar.ts_event < self.weekly_config.first_trade or not prior_initialized:
            return

        if (
            self.weekly_config.live
            and not 0 <= self.clock.timestamp_ns() - bar.ts_event <= 120_000_000_000
        ):
            return
        instrument_id = self.weekly_config.instrument_id
        if self._has_working_orders(instrument_id):
            return
        account = self.portfolio.account(**self.account_scope)
        balance = None if account is None else account.balance_free(RUB)
        if balance is None:
            return
        cash = balance.as_decimal()
        equity = self.measure_equity(cash)

        if self.entry_equity_limit is None:
            initial_cash = account.starting_balances().get(RUB)
            self.entry_equity_limit = (
                equity if initial_cash is None else initial_cash.as_decimal()
            ) * Decimal("0.92")
        positions = self.cache.positions_open(
            instrument_id=instrument_id,
            strategy_id=self.strategy_id,
        )
        owned = sum((position.signed_qty for position in positions), Decimal(0))
        date = datetime.fromtimestamp(bar.ts_event // 1_000_000_000, tz=UTC).astimezone(MOSCOW)
        weekday = date.weekday()
        in_session = weekday < 5 and time(10) <= date.time() <= time(18)
        if not in_session:
            return
        finishing = bar.ts_event >= self.weekly_config.final_exit
        finishing |= weekday == 4 and date.time() >= time(16)
        enter, exit_now = self.signals(bar, prior_upper)
        self.risk_halted |= equity < self.entry_equity_limit
        if owned > 0 and (exit_now or finishing or self.risk_halted):
            self.place(OrderSide.SELL, owned)
        elif owned == 0 and enter and not finishing and not self.risk_halted:
            self._place_entry(bar, cash)

    def _has_working_orders(self, instrument_id: InstrumentId) -> bool:
        open_orders = self.cache.orders_open(instrument_id=instrument_id)
        inflight_orders = self.cache.orders_inflight(instrument_id=instrument_id)

        if self.weekly_config.live and any(
            not order.is_closed
            for order in self.cache.orders(
                instrument_id=instrument_id,
                strategy_id=self.strategy_id,
            )
        ):
            return True
        return bool(open_orders or inflight_orders)

    def _place_entry(self, bar: Bar, cash: Decimal) -> None:
        instrument = self.cache.instrument(self.weekly_config.instrument_id)
        if instrument is None:
            raise RuntimeError("strategy instrument is missing from the native cache")
        lot = instrument.lot_size.as_decimal()
        budget = cash * self.weekly_config.allocation
        quantity = min(
            budget / (bar.close.as_decimal() * Decimal("1.01")),
            bar.volume.as_decimal() * Decimal("0.01"),
        )
        lots = (quantity / lot).to_integral_value(rounding=ROUND_FLOOR)
        if lots > 0:
            self.place(OrderSide.BUY, lot * lots)

    def place(self, side, quantity) -> None:
        """
        Submit a market order for the selected side and quantity.
        """
        order = self.order_factory.market(
            self.weekly_config.instrument_id,
            side,
            Quantity.from_str(format(quantity, "f")),
            time_in_force=TimeInForce.DAY,
        )
        self.submit_order(order, client_id=self.weekly_config.exec_client)

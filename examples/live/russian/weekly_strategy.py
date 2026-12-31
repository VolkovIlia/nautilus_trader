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
Reusable long-only Nautilus strategy for weekly MOEX replay and live execution.
"""

import json
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import time
from datetime import timedelta
from decimal import ROUND_FLOOR
from decimal import Decimal
from typing import Any
from typing import Self
from zoneinfo import ZoneInfo

from nautilus_trader.common import netting_position_id
from nautilus_trader.config import StrategyConfig
from nautilus_trader.indicators import DonchianChannel
from nautilus_trader.indicators import ExponentialMovingAverage
from nautilus_trader.indicators import RelativeStrengthIndex
from nautilus_trader.model import Bar
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import Currency
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderDenied
from nautilus_trader.model import OrderRejected
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Position
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import StrategyId
from nautilus_trader.model import TimeInForce
from nautilus_trader.trading import IndicatorRules
from nautilus_trader.trading import Strategy


MOSCOW = ZoneInfo("Europe/Moscow")
RUB = Currency.from_str("RUB")
SIGNAL_MAX_AGE_NS = 120_000_000_000


def _whole_seconds_ns(value: datetime) -> int:
    return int(value.timestamp()) * 1_000_000_000


def _compile_signal(signal: object) -> IndicatorRules | None:
    if isinstance(signal, dict):
        return IndicatorRules(json.dumps(signal, allow_nan=False))

    if signal not in ("passive", "trend", "breakout", "reversion"):
        raise ValueError("unknown cash strategy")
    return None


class WeeklyCashConfig(StrategyConfig):
    """
    Configure signals, execution scope and session boundaries for a cash strategy.
    """

    @classmethod
    def from_candidate(
        cls,
        candidate,
        bar_type,
        *,
        first_trade,
        final_exit,
        **routing: Any,
    ) -> Self:
        """
        Load only the frozen research parameters, keeping account routing separate.
        """
        if candidate["instrument"] != str(bar_type.instrument_id):
            raise ValueError("candidate and bar instrument differ")
        return cls(
            instrument_id=bar_type.instrument_id,
            bar_type=bar_type,
            signal=candidate["signal"],
            fast=candidate["fast"],
            slow=candidate["slow"],
            limit_offset_ticks=candidate.get("limit_offset_ticks"),
            first_trade=first_trade,
            final_exit=final_exit,
            **routing,
        )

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
        max_entry_units: int | None = None,
        max_entry_rub: Decimal | None = None,
        live=False,
        data_client=None,
        exec_client=None,
        account_id=None,
        warmup=(),
        limit_offset_ticks: int | None = None,
        strategy_id: StrategyId | None = None,
    ) -> None:
        """
        Validate the allocation and indicator periods.
        """
        super().__init__()

        # StrategyConfig.__new__ consumes the native identity before __init__.
        if strategy_id is not None and self.strategy_id != strategy_id:
            raise ValueError("strategy identity mismatch")

        self.rules = _compile_signal(signal)

        if type(fast) is not int or type(slow) is not int or not 1 <= fast < slow:
            raise ValueError("invalid signal periods")

        if not 0 <= first_trade < final_exit:
            raise ValueError("invalid trading window")

        if not 0 < allocation <= Decimal("0.90"):
            raise ValueError("invalid cash allocation")

        if max_entry_units is not None and (
            type(max_entry_units) is not int or max_entry_units < 1
        ):
            raise ValueError("positive whole entry units required")

        if max_entry_rub is not None and (
            not isinstance(max_entry_rub, Decimal)
            or not max_entry_rub.is_finite()
            or max_entry_rub <= 0
        ):
            raise ValueError("positive decimal RUB entry budget required")

        if limit_offset_ticks is not None and (
            type(limit_offset_ticks) is not int or limit_offset_ticks < 0
        ):
            raise ValueError("limit_offset_ticks must be a nonnegative integer")

        if bar_type.instrument_id != instrument_id:
            raise ValueError("bar type must match the strategy instrument")
        self.limit_offset_ticks = limit_offset_ticks
        self.instrument_id = instrument_id
        self.bar_type = bar_type
        self.signal = signal
        self.fast = fast
        self.slow = slow
        self.first_trade = first_trade
        self.final_exit = final_exit
        self.allocation = allocation
        self.max_entry_units = max_entry_units
        self.max_entry_rub = max_entry_rub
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
        self.activated = False
        self.on_cash_ready: Callable[[datetime, Decimal], None] | None = None
        self.on_entry_halt: Callable[[datetime], None] | None = None

        self.quotes = 0
        self.bars = 0
        self.observed_sessions = set()
        self.bar_request_id: str | None = None
        self.requested_close: datetime | None = None
        self.subscribed = False
        self.quote = None
        self._pending_exit: tuple[ClientOrderId, int] | None = None
        self.stop_node: Callable[[], None] = self.stop
        self.poll_interval = timedelta(seconds=30)

    def on_start(self) -> None:
        """
        Use the configured data client for replay or closed live candles.
        """
        for bar in self.weekly_config.warmup:
            self.update_indicators(bar)
        self._activate(initial=True)

    def on_resume(self) -> None:
        """
        Restore subscriptions without repeating warmup or startup notifications.
        """
        self.requested_close = None
        self._activate(initial=False)

    def _must_stop(self) -> bool:
        return self.failure is not None or (
            self.denied_orders > 0 and self.weekly_config.account_id is not None
        )

    def _activate(self, *, initial: bool) -> None:
        if self._must_stop():
            self.stop_node()
            return

        if self.weekly_config.live and self.weekly_config.account_id is not None:
            account = self.portfolio.account(**self.account_scope)
            cash = None if account is None else account.balance_total(RUB)
            if cash is None:
                self.failure = RuntimeError("reconciled strategy cash account is unavailable")
                self.stop_node()
                return

            if initial and self.on_cash_ready is not None:
                self.on_cash_ready(self.clock.utc_now(), cash.as_decimal())

        self.activated = True

        if self.weekly_config.live:
            self.clock.set_timer(
                "market-check",
                self.poll_interval,
                callback=self.poll,
                fire_immediately=True,
            )
        else:
            self.subscribe_bars(
                self.weekly_config.bar_type,
                client_id=self.weekly_config.data_client,
            )

    def on_stop(self) -> None:
        """
        Release the configured market data and timer.
        """
        if not self.activated:
            return

        if self.weekly_config.live:
            if "market-check" in self.clock.timer_names():
                self.clock.cancel_timer("market-check")

            self.quote = None
            self._pending_exit = None

            if self.subscribed:
                self.unsubscribe_quotes(
                    self.weekly_config.instrument_id,
                    client_id=self.weekly_config.data_client,
                )
                self.subscribed = False
        else:
            self.unsubscribe_bars(
                self.weekly_config.bar_type,
                client_id=self.weekly_config.data_client,
            )

    def _owned_positions(self) -> list[Position]:
        return self.cache.positions_open(
            instrument_id=self.weekly_config.instrument_id,
            strategy_id=self.strategy_id,
            account_id=self.weekly_config.account_id,
        )

    def _owned_units(self) -> Decimal:
        return sum((position.signed_qty for position in self._owned_positions()), Decimal(0))

    def on_quote(self, quote) -> None:
        """
        Retain the latest broker quote.
        """
        if not self.is_running() or quote.instrument_id != self.weekly_config.instrument_id:
            return

        if self.quote is not None and quote.ts_event < self.quote.ts_event:
            return
        self.quote = quote
        self.quotes += 1

        if self._pending_exit is not None and not self._must_stop():
            try:
                self._retry_exit()
            except Exception as e:
                self.failure = e
                self.stop_node()
                raise

    def _defer_exit(self, bar: Bar, *, working: bool) -> None:
        if not self.weekly_config.live:
            return

        if working:
            # A buy can still fill while its cancellation is in flight.
            config = self.weekly_config
            entries = [
                order.client_order_id
                for order in self.cache.orders(
                    instrument_id=config.instrument_id,
                    strategy_id=self.strategy_id,
                )
                if order.is_buy
                and not order.is_closed
                and (config.account_id is None or order.account_id in (None, config.account_id))
            ]

            if len(entries) != 1:
                return
            opening_id = entries[0]
        else:
            positions = self._owned_positions()
            if len(positions) != 1 or positions[0].signed_qty <= 0:
                return
            opening_id = positions[0].opening_order_id

        self._pending_exit = (opening_id, bar.ts_event)

    def _retry_exit(self) -> None:
        pending = self._pending_exit
        if pending is None:
            return
        opening_id, signal_ts = pending
        if not 0 <= self.clock.timestamp_ns() - signal_ts <= SIGNAL_MAX_AGE_NS:
            self._pending_exit = None
            return

        if self.quote is None or not self.quote_fresh() or self.quote.ts_event < signal_ts:
            return

        if self._has_working_orders(self.weekly_config.instrument_id):
            return
        positions = self._owned_positions()

        # NETTING reuses the position ID across separate trading cycles.
        if (
            len(positions) != 1
            or positions[0].opening_order_id != opening_id
            or positions[0].signed_qty <= 0
        ):
            self._pending_exit = None
            return
        self.place(OrderSide.SELL, positions[0].signed_qty, reference=self.quote.bid_price)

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
        if self._must_stop():
            self.stop_node()
            return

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

        if (
            _whole_seconds_ns(now) < self.weekly_config.first_trade
            or now.weekday() >= 5
            or not time(9, 55) <= now.time() < time(18, 5)
        ):
            if self.subscribed:
                self.unsubscribe_quotes(
                    self.weekly_config.instrument_id,
                    client_id=self.weekly_config.data_client,
                )
                self.subscribed = False
            return

        exiting = self.risk_halted or self.clock.timestamp_ns() >= self.weekly_config.final_exit
        if exiting:
            self._cancel_resting_entry()
        self._refresh_quote()

        if exiting:
            self._exit_on_quote()

        self._request_closed_bars(now)

    def _exit_on_quote(self) -> None:
        owned = self._owned_units()
        if (
            owned > 0
            and self.quote is not None
            and self.quote_fresh()
            and not self._has_working_orders(self.weekly_config.instrument_id)
        ):
            self.place(OrderSide.SELL, owned, reference=self.quote.bid_price)

    def _refresh_quote(self) -> None:
        symbol = self.weekly_config.instrument_id

        if not self.quote_fresh():
            if self.subscribed:
                self.unsubscribe_quotes(symbol, client_id=self.weekly_config.data_client)
            self.subscribe_quotes(symbol, client_id=self.weekly_config.data_client)
            self.subscribed = True

    def _request_closed_bars(self, now: datetime, *, warmup_only: bool = False) -> None:
        close = now.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
        recent = now - close <= timedelta(minutes=2)

        if (
            (self.bar_request_id is not None and self.is_pending_request(self.bar_request_id))
            or _whole_seconds_ns(close) <= self.last_bar
            or (recent and not warmup_only and not self.quote_fresh())
            or (not recent and self.requested_close == close)
        ):
            return

        if self.last_bar:
            start = datetime.fromtimestamp(self.last_bar // 1_000_000_000, tz=UTC)
        else:
            warmup_anchor = (
                close
                if warmup_only
                else datetime.fromtimestamp(self.weekly_config.first_trade // 1_000_000_000, tz=UTC)
            )
            start = warmup_anchor - timedelta(days=14)
        self.bar_request_id = self.request_bars(
            self.weekly_config.bar_type,
            start=start,
            end=close,
            client_id=self.weekly_config.data_client,
        )

        self.requested_close = close

    def on_historical_bars(self, bars) -> None:
        """
        Warm up the indicators or process new closed candles.
        """
        if not self.is_running() or self._must_stop():
            return

        try:
            for bar in bars:
                if bar.bar_type != self.weekly_config.bar_type or bar.ts_event <= self.last_bar:
                    continue
                self.bars += 1

                if not self.quote_fresh():
                    self.update_indicators(bar)
                else:
                    if 0 <= self.clock.timestamp_ns() - bar.ts_event <= SIGNAL_MAX_AGE_NS:
                        session = datetime.fromtimestamp(bar.ts_event // 1_000_000_000, tz=MOSCOW)
                        self.observed_sessions.add(session.date().isoformat())
                    self.on_bar(bar)

        except Exception as e:
            self.failure = e
            self.stop_node()
            raise

    def update_indicators(self, bar) -> None:
        """
        Advance the indicators and record the latest bar time.
        """
        self.fast.handle_bar(bar)
        self.slow.handle_bar(bar)
        self.channel.handle_bar(bar)
        self.rsi.handle_bar(bar)
        self.last_bar = bar.ts_event
        self._pending_exit = None

    def signals(self, bar, prior_upper, prior_lower) -> tuple[bool, bool]:
        """
        Evaluate entry and exit signals for the configured strategy.
        """
        if self.weekly_config.rules is not None:
            return self.weekly_config.rules.evaluate(
                bar.close,
                self.fast.value,
                self.slow.value,
                self.rsi.value,
                prior_upper,
                prior_lower,
            )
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
        if self._must_stop():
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
        if bar.bar_type != self.weekly_config.bar_type or bar.ts_event <= self.last_bar:
            return
        prior_upper = self.channel.upper
        prior_lower = self.channel.lower
        prior_initialized = self.channel.initialized
        self.update_indicators(bar)
        if bar.ts_event < self.weekly_config.first_trade or not prior_initialized:
            return

        if (
            self.weekly_config.live
            and not 0 <= self.clock.timestamp_ns() - bar.ts_event <= SIGNAL_MAX_AGE_NS
        ):
            return
        date = datetime.fromtimestamp(bar.ts_event // 1_000_000_000, tz=MOSCOW)
        if date.weekday() >= 5 or not time(10) <= date.time() <= time(18):
            return
        decision_time = self.clock.timestamp_ns() if self.weekly_config.live else bar.ts_event
        finishing = decision_time >= self.weekly_config.final_exit
        finishing |= date.weekday() == 4 and date.time() >= time(16)
        enter, exit_now = self.signals(bar, prior_upper, prior_lower)
        self._trade_bar(bar, enter, finishing or exit_now)

    def _trade_bar(self, bar: Bar, enter: bool, exit_now: bool) -> None:
        working = self._has_working_orders(self.weekly_config.instrument_id)
        if working and (exit_now or self.risk_halted):
            self._defer_exit(bar, working=working)
            self._cancel_resting_entry()
            return

        if working and self.weekly_config.limit_offset_ticks is None:
            return
        account = self.portfolio.account(**self.account_scope)
        balance = None if account is None else account.balance_free(RUB)
        if balance is None:
            return
        cash = balance.as_decimal()
        self._check_entry_floor(account, cash)

        if working:
            if self.risk_halted:
                self._defer_exit(bar, working=working)
                self._cancel_resting_entry()
            return
        owned = self._owned_units()
        if exit_now or self.risk_halted:
            if owned > 0 and not self.place(OrderSide.SELL, owned, reference=bar.close):
                self._defer_exit(bar, working=working)
        elif owned == 0 and enter:
            self._place_entry(bar, cash)

    def _check_entry_floor(self, account, cash: Decimal) -> None:
        equity = self.measure_equity(cash)

        if self.entry_equity_limit is None:
            initial_cash = account.starting_balances().get(RUB)
            self.entry_equity_limit = (
                equity if initial_cash is None else initial_cash.as_decimal()
            ) * Decimal("0.92")

        if not self.risk_halted and equity < self.entry_equity_limit:
            self.risk_halted = True

            if self.on_entry_halt is not None:
                self.on_entry_halt(self.clock.utc_now())

    def _cancel_resting_entry(self) -> None:
        config = self.weekly_config
        if config.limit_offset_ticks is None:
            return

        for order in self.cache.orders_open(
            instrument_id=config.instrument_id,
            strategy_id=self.strategy_id,
            account_id=config.account_id,
        ):
            if order.is_buy and not order.is_pending_cancel and not order.is_pending_update:
                self.cancel_order(order.client_order_id, client_id=config.exec_client)

    def _has_working_orders(self, instrument_id: InstrumentId) -> bool:
        account_id = self.weekly_config.account_id

        if self.cache.orders_open(
            instrument_id=instrument_id,
            account_id=account_id,
        ) or self.cache.orders_inflight(
            instrument_id=instrument_id,
            account_id=account_id,
        ):
            return True

        # A local submission may not have received an account ID yet.
        return any(
            not order.is_closed and (account_id is None or order.account_id in (None, account_id))
            for order in self.cache.orders(
                instrument_id=instrument_id,
                strategy_id=self.strategy_id,
            )
        )

    def _limit_price(self, side: OrderSide, reference: Price | None) -> Price | None:
        offset = self.weekly_config.limit_offset_ticks
        if offset is None:
            return None
        instrument = self.cache.instrument(self.weekly_config.instrument_id)
        if instrument is None or reference is None:
            raise RuntimeError("limit order requires an instrument and reference price")
        step = instrument.price_increment.raw
        if step <= 0 or reference.raw <= 0 or reference.raw % step:
            raise ValueError("reference price is outside the instrument tick grid")
        raw = reference.raw + (offset if side == OrderSide.BUY else -offset) * step
        if raw <= 0:
            raise ValueError("limit offset produces a nonpositive price")
        return Price.from_raw(raw, instrument.price_precision)

    def _place_entry(self, bar: Bar, cash: Decimal) -> None:
        instrument = self.cache.instrument(self.weekly_config.instrument_id)
        if instrument is None:
            raise RuntimeError("strategy instrument is missing from the native cache")
        lot = instrument.lot_size.as_decimal()
        budget = cash * self.weekly_config.allocation
        if self.weekly_config.max_entry_rub is not None:
            budget = min(budget, self.weekly_config.max_entry_rub)
        limit = self._limit_price(OrderSide.BUY, bar.close)
        price = bar.close if limit is None else limit
        quantity = min(
            budget / (price.as_decimal() * Decimal("1.01")),
            bar.volume.as_decimal() * Decimal("0.01"),
        )

        if self.weekly_config.max_entry_units is not None:
            quantity = min(quantity, Decimal(self.weekly_config.max_entry_units))
        lots = (quantity / lot).to_integral_value(rounding=ROUND_FLOOR)
        if lots > 0:
            self.place(OrderSide.BUY, lot * lots, reference=bar.close)

    def place(self, side, quantity, *, reference: Price | None = None) -> bool:
        """
        Return false if the routed client is still reconciling its cash or orders.
        """
        symbol = self.weekly_config.instrument_id
        size = Quantity.from_str(format(quantity, "f"))
        price = self._limit_price(side, reference)
        closing = side == OrderSide.SELL

        if price is None:
            order = self.order_factory.market(
                symbol,
                side,
                size,
                time_in_force=TimeInForce.DAY,
                reduce_only=closing,
            )
        else:
            order = self.order_factory.limit(
                symbol,
                side,
                size,
                price,
                time_in_force=TimeInForce.DAY,
                post_only=False,
                reduce_only=closing,
            )
        client = self.weekly_config.exec_client
        if not self.cache.can_release_order(order, client_id=client):
            return False
        target = (
            netting_position_id(symbol, self.strategy_id) if closing or price is not None else None
        )
        self._pending_exit = None
        self.submit_order(order, position_id=target, client_id=client)
        return True

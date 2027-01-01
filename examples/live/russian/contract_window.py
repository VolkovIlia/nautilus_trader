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
Trade long futures and premium options through native quote and order callbacks.
"""

import json
from dataclasses import dataclass
from typing import Any
from typing import Self

from nautilus_trader.adapters.russian import TBANK_CLIENT_ID
from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig
from nautilus_trader.adapters.russian import TBankProductionExecutionClientFactory
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientConfig
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientFactory
from nautilus_trader.common import TimeEvent
from nautilus_trader.common import netting_position_id
from nautilus_trader.config import StrategyConfig
from nautilus_trader.model import AccountId
from nautilus_trader.model import ClientId
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OmsType
from nautilus_trader.model import OptionContract
from nautilus_trader.model import OrderAccepted
from nautilus_trader.model import OrderCancelDenied
from nautilus_trader.model import OrderCancelRejected
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderPendingCancel
from nautilus_trader.model import OrderSide
from nautilus_trader.model import OrderStatus
from nautilus_trader.model import OrderType
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import StrategyId
from nautilus_trader.model import TimeInForce
from nautilus_trader.trading import Strategy


def _matches_entry(
    order: Any,
    instrument: Any,
    lots: int,
    cap: Price,
    tif: TimeInForce,
) -> bool:
    # A partial fill changes the remaining quantity, not the original order size.
    if (
        not isinstance(instrument, (FuturesContract, OptionContract))
        or order.order_type != OrderType.LIMIT
    ):
        return False

    original = order.init_event
    return (
        order.instrument_id == instrument.id
        and order.is_buy
        and not order.is_reduce_only
        and order.time_in_force == tif
        and not order.is_post_only
        and not order.is_quote_quantity
        and original.quantity == order.quantity
        and original.price == order.price
        and original.order_type == OrderType.LIMIT
        and original.emulation_trigger is None
        and not original.reconciliation
        and order.order_list_id is None
        and order.contingency_type is None
        and not order.linked_order_ids
        and order.parent_order_id is None
        and order.exec_algorithm_id is None
        and order.emulation_trigger is None
        and order.quantity.as_decimal() == instrument.lot_size.as_decimal() * lots
        and (order.price == cap if tif == TimeInForce.DAY else order.price.raw <= cap.raw)
    )


class ContractWindowConfig(StrategyConfig):
    """
    Set the trading window in Unix nanoseconds and prices in native quote units.
    """

    @classmethod
    def for_broker(
        cls,
        execution: TBankSandboxExecutionClientConfig | TBankProductionExecutionClientConfig,
        **parameters: Any,
    ) -> Self:
        """
        Bind the same replay parameters to a verified client and account.
        """
        if isinstance(execution, TBankProductionExecutionClientConfig):
            factory = TBankProductionExecutionClientFactory()
        elif isinstance(execution, TBankSandboxExecutionClientConfig):
            factory = TBankSandboxExecutionClientFactory()
        else:
            raise TypeError("expected a T-Bank execution configuration")

        config = cls(
            **parameters,
            data_client=TBANK_CLIENT_ID,
            exec_client=ClientId(factory.name()),
            account_id=execution.account_id,
        )
        limits = execution.long_ioc_limits_json(config.instrument_id)
        if limits is None:
            raise ValueError("strategy requires direct IOC entry and reduction")
        row = json.loads(limits)
        if row["strategy_id"] != str(config.strategy_id):
            raise ValueError("strategy outside the configured profile")

        start = row["day_start_secs"] * 1_000_000_000
        if not start <= config.first_trade < config.exit_from < start + 86_400_000_000_000:
            raise ValueError("window outside authorized Moscow day")
        units = config.lots * row["lot_size"]
        if units > min(row["max_order_units"], row["max_position_units"]):
            raise ValueError("size exceeds configured limits")
        return config

    def __init__(
        self,
        *,
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        oms_type: OmsType,
        first_trade: int,
        exit_from: int,
        lots: int,
        entry_cap: Price,
        exit_floor: Price,
        max_quote_age_ns: int,
        retry_interval_ns: int,
        max_exits: int,
        account_id: AccountId | None = None,
        data_client: ClientId | None = None,
        exec_client: ClientId | None = None,
    ) -> None:
        """
        Require a single strategy identity and explicit bounds on every attempt.
        """
        super().__init__()

        if (
            self.strategy_id != strategy_id
            or self.oms_type != OmsType.NETTING
            or oms_type != self.oms_type
        ):
            raise ValueError("expected a named NETTING strategy")

        if (
            type(first_trade) is not int
            or type(exit_from) is not int
            or not 0 <= first_trade < exit_from
        ):
            raise ValueError("invalid contract window")

        if any(
            type(n) is not int or n <= 0
            for n in (lots, max_quote_age_ns, retry_interval_ns, max_exits)
        ):
            raise ValueError("expected positive integer limits")

        if (account_id is None) != (exec_client is None):
            raise ValueError("configure account and execution client together")

        self.instrument_id = instrument_id
        self.first_trade = first_trade
        self.exit_from = exit_from
        self.lots = lots
        self.entry_cap = entry_cap
        self.exit_floor = exit_floor
        self.max_quote_age_ns = max_quote_age_ns
        self.retry_interval_ns = retry_interval_ns
        self.max_exits = max_exits
        self.account_id = account_id
        self.data_client = data_client
        self.exec_client = exec_client


class ContractWindow(Strategy):
    """
    Buy once below a cap and reduce the settled position at or above a floor.
    """

    def __init__(self, config: ContractWindowConfig) -> None:
        """
        Keep execution routing independent of the entry and exit decisions.
        """
        super().__init__(config)
        self.window = config
        self.last_quote_ns = None
        self._entry: str | None = None
        self._exits: set[str] = set()
        self._last_exit_ns: int | None = None
        self._halted = False

    @property
    def entry_attempted(self) -> bool:
        """
        Return whether this window already consumed its only entry.
        """
        return self._entry is not None

    def _binding(self) -> bytes:
        cfg = self.window
        return json.dumps(
            [
                self.trader_id,
                self.strategy_id,
                cfg.instrument_id,
                cfg.account_id,
                cfg.data_client,
                cfg.exec_client,
                cfg.first_trade,
                cfg.exit_from,
                cfg.lots,
                cfg.entry_cap,
                cfg.exit_floor,
                cfg.max_quote_age_ns,
                cfg.retry_interval_ns,
                cfg.max_exits,
            ],
            default=str,
        ).encode()

    def on_save(self) -> dict[str, bytes]:
        """
        Preserve consumed attempts even when an order has no final response yet.
        """
        return {
            "contract-window-v1": self._binding(),
            "attempts": json.dumps(
                [
                    self.last_quote_ns,
                    self._entry,
                    sorted(self._exits),
                    self._last_exit_ns,
                    self._halted,
                ],
            ).encode(),
        }

    def on_load(self, state: dict[str, bytes]) -> None:
        """
        Restore only into a fresh instance with the same route and limits.
        """
        if self.last_quote_ns is not None or self._halted:
            raise ValueError("cannot overwrite an active contract window")

        if (
            state.keys() != {"contract-window-v1", "attempts"}
            or state["contract-window-v1"] != self._binding()
        ):
            raise ValueError("contract window configuration mismatch")
        try:
            quote, entry, exits, last_exit, halted = json.loads(state["attempts"])
        except (TypeError, ValueError) as e:
            raise ValueError("invalid contract window state") from e

        cfg = self.window

        if (
            type(halted) is not bool
            or (
                quote is not None
                and (type(quote) is not int or not cfg.first_trade <= quote < 2**64)
            )
            or (entry is not None and (quote is None or not isinstance(entry, str) or not entry))
            or not isinstance(exits, list)
            or any(not isinstance(key, str) or not key for key in exits)
            or len(exits) != len(set(exits))
            or len(exits) > cfg.max_exits
            or entry in exits
            or bool(exits) != (last_exit is not None)
            or (
                exits
                and (
                    entry is None
                    or quote < cfg.exit_from
                    or type(last_exit) is not int
                    or not cfg.exit_from <= last_exit < 2**64
                )
            )
        ):
            raise ValueError("invalid contract window state")
        self.last_quote_ns = quote
        self._entry = entry
        self._exits = set(exits)
        self._last_exit_ns = last_exit
        self._halted = halted

    def on_start(self) -> None:
        """
        Subscribe through the configured market data route.
        """
        self.subscribe_quotes(self.window.instrument_id, client_id=self.window.data_client)

    def on_resume(self) -> None:
        """
        Resume without resetting entry history.
        """
        self.on_start()

    def on_stop(self) -> None:
        """
        Release the quote subscription.
        """
        self.unsubscribe_quotes(self.window.instrument_id, client_id=self.window.data_client)

    def on_quote(self, quote: QuoteTick) -> None:
        """
        Use the exchange timestamp and native clock for both replay and live trading.
        """
        cfg = self.window
        key = cfg.instrument_id
        now = self.clock.timestamp_ns()

        if (
            self._halted
            or quote.instrument_id != key
            or quote.ts_event < cfg.first_trade
            or not 0 <= now - quote.ts_event <= cfg.max_quote_age_ns
            or (self.last_quote_ns is not None and quote.ts_event <= self.last_quote_ns)
            or quote.bid_price.raw > quote.ask_price.raw
        ):
            return
        self.last_quote_ns = quote.ts_event
        instrument = self.cache.instrument(key)
        if not isinstance(instrument, (FuturesContract, OptionContract)):
            return

        if cfg.account_id is not None and self.cache.account(cfg.account_id) is None:
            return

        orders = self.cache.orders(instrument_id=key, strategy_id=self.strategy_id)
        if self._reconcile(orders):
            self._trade_quote(quote, now, instrument, orders)

    def _reconcile(self, orders: list[Any]) -> bool:
        cfg = self.window

        if any(
            order.status in (OrderStatus.DENIED, OrderStatus.REJECTED)
            or order.trader_id != self.trader_id
            or order.strategy_id != self.strategy_id
            or order.instrument_id != cfg.instrument_id
            or (
                cfg.exec_client is not None
                and order.is_closed
                and self.cache.client_id(order.client_order_id) != cfg.exec_client
            )
            or (
                cfg.account_id is not None
                and order.account_id != cfg.account_id
                and order.is_closed
            )
            or (order.is_buy and not cfg.first_trade <= order.ts_init < cfg.exit_from)
            or (order.is_sell and order.ts_init < cfg.exit_from)
            or order.time_in_force != TimeInForce.IOC
            or order.is_sell != order.is_reduce_only
            for order in orders
        ):
            self._halted = True
            return False

        entries = [str(o.client_order_id) for o in orders if o.is_buy]
        exits = {str(o.client_order_id): o.ts_last for o in orders if o.is_sell}

        if (
            len(entries) > 1
            or len(self._exits.union(exits)) > cfg.max_exits
            or (entries and self._entry is not None and entries != [self._entry])
            or (exits and self._entry is None and not entries)
            or (exits and (self.last_quote_ns is None or self.last_quote_ns < cfg.exit_from))
        ):
            self._halted = True
            return False

        # The cache can be newer than the last orderly shutdown. Never forget
        # an attempted order while waiting for reconciliation to catch up.
        if self._entry is None and entries:
            self._entry = entries[0]

        if exits:
            self._exits.update(exits)
            self._last_exit_ns = max(self._last_exit_ns or 0, *exits.values())
        return (
            (self._entry is None or entries == [self._entry])
            and self._exits.issubset(exits)
            and all(o.is_closed for o in orders)
        )

    def _trade_quote(
        self,
        quote: QuoteTick,
        now: int,
        instrument: FuturesContract | OptionContract,
        orders: list[Any],
    ) -> None:
        cfg = self.window
        key = cfg.instrument_id
        positions = self.cache.positions_open(instrument_id=key, account_id=cfg.account_id)
        closing = now >= cfg.exit_from
        target = None
        lot = instrument.lot_size.as_decimal()
        units = lot * cfg.lots
        if closing:
            if len(positions) != 1 or quote.ts_event < cfg.exit_from:
                return
            entries = [o for o in orders if o.is_buy]
            if len(entries) != 1 or not _matches_entry(
                entries[0],
                instrument,
                cfg.lots,
                cfg.entry_cap,
                TimeInForce.IOC,
            ):
                return
            position = positions[0]
            target = netting_position_id(key, self.strategy_id)

            remaining = sum(o.filled_qty.as_decimal() * (1 if o.is_buy else -1) for o in orders)

            if (
                position.signed_qty != remaining
                or position.id != target
                or position.strategy_id != self.strategy_id
                or position.signed_qty <= 0
                or position.signed_qty > units
                or position.signed_qty % lot
                or str(position.opening_order_id) != self._entry
                or len(self._exits) >= cfg.max_exits
                or (
                    self._last_exit_ns is not None
                    and now - self._last_exit_ns < cfg.retry_interval_ns
                )
                or quote.bid_price.raw < cfg.exit_floor.raw
            ):
                return
            units = position.signed_qty
            price = quote.bid_price
        else:
            if positions or self.entry_attempted or quote.ask_price.raw > cfg.entry_cap.raw:
                return
            price = quote.ask_price

        if price.raw % instrument.price_increment.raw or (
            isinstance(instrument, OptionContract) and price.raw <= 0
        ):
            return

        order = self.order_factory.limit(
            key,
            OrderSide.SELL if closing else OrderSide.BUY,
            Quantity.from_str(format(units, "f")),
            Price.from_raw(price.raw, instrument.price_precision),
            time_in_force=TimeInForce.IOC,
            post_only=False,
            reduce_only=closing,
        )

        if not self.cache.can_release_order(order, client_id=cfg.exec_client):
            return

        if closing:
            self._exits.add(str(order.client_order_id))
            self._last_exit_ns = now
        else:
            self._entry = str(order.client_order_id)
        self.submit_order(order, position_id=target, client_id=cfg.exec_client)


@dataclass(frozen=True)
class DayContract:
    """
    Specify one resting DAY entry and a minimum price for its IOC exits.
    """

    instrument_id: InstrumentId
    lots: int
    entry_cap: Price
    exit_floor: Price


class ContractGroupWindowConfig(StrategyConfig):
    """
    Configure one entry per contract, in submission order, on a dedicated strategy.
    """

    @classmethod
    def for_broker(
        cls,
        execution: TBankSandboxExecutionClientConfig | TBankProductionExecutionClientConfig,
        **parameters: Any,
    ) -> Self:
        """
        Validate every contract and the group against the native execution profile.
        """
        if isinstance(execution, TBankProductionExecutionClientConfig):
            factory = TBankProductionExecutionClientFactory()
        elif isinstance(execution, TBankSandboxExecutionClientConfig):
            factory = TBankSandboxExecutionClientFactory()
        else:
            raise TypeError("expected a T-Bank execution configuration")

        cfg = cls(
            **parameters,
            data_client=TBANK_CLIENT_ID,
            exec_client=ClientId(factory.name()),
            account_id=execution.account_id,
        )

        for leg in cfg.contracts:
            limits = execution.long_day_limits_json(leg.instrument_id)
            if limits is None:
                raise ValueError("strategy requires grouped DAY entry and IOC reduction")
            row = json.loads(limits)
            start = row["day_start_secs"] * 1_000_000_000
            if row["strategy_id"] != str(cfg.strategy_id):
                raise ValueError("strategy outside the configured profile")

            if not start <= cfg.first_trade < cfg.exit_from < start + 86_400_000_000_000:
                raise ValueError("window outside authorized Moscow day")

            if row["anchor"] is not None and row["anchor"] != str(cfg.contracts[0].instrument_id):
                raise ValueError("first DAY contract must be the configured anchor")

            if row["max_entries"] is not None and len(cfg.contracts) > row["max_entries"]:
                raise ValueError("too many DAY contracts")

            if leg.lots * row["lot_size"] > min(row["max_order_units"], row["max_position_units"]):
                raise ValueError("size exceeds configured limits")
        return cfg

    def __init__(
        self,
        *,
        contracts: tuple[DayContract, ...],
        strategy_id: StrategyId,
        oms_type: OmsType,
        first_trade: int,
        exit_from: int,
        max_quote_age_ns: int,
        retry_interval_ns: int,
        max_exits: int,
        max_cancel_attempts: int = 3,
        account_id: AccountId | None = None,
        data_client: ClientId | None = None,
        exec_client: ClientId | None = None,
    ) -> None:
        """
        Require distinct contracts, one strategy identity and bounded retries.
        """
        super().__init__()

        if (
            self.strategy_id != strategy_id
            or self.oms_type != oms_type
            or oms_type != OmsType.NETTING
        ):
            raise ValueError("expected a named NETTING strategy")

        if (account_id is None) != (exec_client is None):
            raise ValueError("configure account and execution client together")

        if (
            type(first_trade) is not int
            or type(exit_from) is not int
            or not 0 <= first_trade < exit_from < 2**64
            or any(
                type(n) is not int or n <= 0
                for n in (max_quote_age_ns, retry_interval_ns, max_exits, max_cancel_attempts)
            )
        ):
            raise ValueError("invalid DAY group window or retry limits")

        if (
            not 2 <= len(contracts) <= 128
            or len({leg.instrument_id for leg in contracts}) != len(contracts)
            or any(type(leg.lots) is not int or leg.lots <= 0 for leg in contracts)
        ):
            raise ValueError("expected distinct DAY contracts with positive lots")
        self.contracts = tuple(contracts)
        self.first_trade = first_trade
        self.exit_from = exit_from
        self.max_quote_age_ns = max_quote_age_ns
        self.retry_interval_ns = retry_interval_ns
        self.max_exits = max_exits
        self.max_cancel_attempts = max_cancel_attempts
        self.account_id = account_id
        self.data_client = data_client
        self.exec_client = exec_client


class ContractGroupWindow(Strategy):
    """
    Stage resting DAY buys and unwind settled fills using targeted IOC limits.

    The first fill ends entry. A clock alert cancels working buys even if quotes stop.
    Sales require fresh bids and terminal orders. Restore the complete native order
    history together with the strategy checkpoint. For each matching entry, the larger
    cancellation count and later request time take precedence. A cached buy must match
    the configured lot count and price before another contract can be added.

    """

    def __init__(self, config: ContractGroupWindowConfig) -> None:
        """
        Keep a single group of entry and exit attempts across restarts.
        """
        super().__init__(config)
        self.window = config
        self._legs = {leg.instrument_id: leg for leg in config.contracts}
        self._quotes: dict[InstrumentId, int] = {}
        self._attempts: set[str] = set()
        self._cancel_at: dict[str, int] = {}
        self._cancel_counts: dict[str, int] = {}
        self._alert = f"day-cutoff-{config.strategy_id}"

    def on_start(self) -> None:
        """
        Subscribe to all contracts through the configured data client.
        """
        now = self.clock.timestamp_ns()
        if now >= self.window.exit_from:
            for order in self.cache.orders(strategy_id=self.strategy_id):
                if order.is_closed and self._owns_entry(order):
                    self._recover_cancels(order)
            self._cancel_due(now)
        else:
            self._schedule(self.window.exit_from)

        for key in self._legs:
            self.subscribe_quotes(key, client_id=self.window.data_client)

    def on_resume(self) -> None:
        """
        Resume without resetting order history.
        """
        self.on_start()

    def on_stop(self) -> None:
        """
        Release the cutoff alert and quote subscriptions.
        """
        if self._alert in self.clock.timer_names():
            self.clock.cancel_timer(self._alert)

        for key in self._legs:
            self.unsubscribe_quotes(key, client_id=self.window.data_client)

    def _schedule(self, when: int) -> None:
        if when >= 2**64:
            return

        if self._alert in self.clock.timer_names():
            pending = self.clock.next_time_ns(self._alert)
            if pending is not None and pending <= when:
                return
            self.clock.cancel_timer(self._alert)
        self.clock.set_time_alert_ns(self._alert, when, allow_past=True)

    def on_time_event(self, event: TimeEvent) -> None:
        """
        Cancel eligible DAY orders without requiring a quote or opening a new position.
        """
        if event.name == self._alert:
            self._cancel_due(self.clock.timestamp_ns())

    def on_order_accepted(self, event: OrderAccepted) -> None:
        """
        Recheck an acknowledgement that arrived after the cutoff.
        """
        self._check_late_entry(event)

    def on_order_filled(self, event: OrderFilled) -> None:
        """
        Recheck a partial fill that reached the cache after the cutoff.
        """
        self._check_late_entry(event)

    def _check_late_entry(self, event: OrderAccepted | OrderFilled) -> None:
        now = self.clock.timestamp_ns()
        if now >= self.window.exit_from and event.instrument_id in self._legs:
            order = self.cache.order(event.client_order_id)
            if order is not None and not order.is_closed and self._owns_entry(order):
                self._schedule(now + 1)

    def on_order_cancel_rejected(self, event: OrderCancelRejected) -> None:
        """
        Retry only a known request, after the configured delay.
        """
        self._retry_cancel(event)

    def on_order_cancel_denied(self, event: OrderCancelDenied) -> None:
        """
        Retry a request the adapter confirmed was never dispatched.
        """
        self._retry_cancel(event)

    def _retry_cancel(self, event: OrderCancelDenied | OrderCancelRejected) -> None:
        key = str(event.client_order_id)
        if key in self._cancel_at and self._cancel_counts[key] < self.window.max_cancel_attempts:
            self._schedule(
                max(
                    self.clock.timestamp_ns() + 1,
                    self._cancel_at[key] + self.window.retry_interval_ns,
                ),
            )

    def _binding(self) -> bytes:
        cfg = self.window
        return json.dumps(
            [
                self.trader_id,
                self.strategy_id,
                cfg.account_id,
                cfg.data_client,
                cfg.exec_client,
                cfg.first_trade,
                cfg.exit_from,
                cfg.max_quote_age_ns,
                cfg.retry_interval_ns,
                cfg.max_exits,
                [(x.instrument_id, x.lots, x.entry_cap, x.exit_floor) for x in cfg.contracts],
            ],
            default=str,
        ).encode()

    def on_save(self) -> dict[str, bytes]:
        """
        Retain quote watermarks and attempts that may still lack acknowledgments.
        """
        return {
            "day-group-v1": self._binding(),
            "attempts": json.dumps(sorted(self._attempts)).encode(),
            "quotes": json.dumps([self._quotes.get(key) for key in self._legs]).encode(),
            "cancels": json.dumps(self._cancel_at, sort_keys=True).encode(),
            "cancel-limit": str(self.window.max_cancel_attempts).encode(),
            "cancel-counts": json.dumps(self._cancel_counts, sort_keys=True).encode(),
        }

    def on_load(self, state: dict[str, bytes]) -> None:
        """
        Restore only a matching group into a fresh strategy instance.
        """
        if self._quotes or self._attempts or state.get("day-group-v1") != self._binding():
            raise ValueError("DAY group configuration mismatch")

        original = {"day-group-v1", "attempts", "quotes", "cancels"}
        legacy = state.keys() == original
        if not legacy and state.keys() != original | {"cancel-limit", "cancel-counts"}:
            raise ValueError("incomplete DAY group state")

        if not legacy and state["cancel-limit"] != str(self.window.max_cancel_attempts).encode():
            raise ValueError("DAY group cancellation limit mismatch")
        attempts = json.loads(state["attempts"])
        quotes = json.loads(state["quotes"])
        cancels = json.loads(state["cancels"])

        if (
            not isinstance(attempts, list)
            or any(not isinstance(key, str) or not key for key in attempts)
            or len(set(attempts)) != len(attempts)
            or len(attempts) > len(self._legs) * (1 + self.window.max_exits)
            or not isinstance(quotes, list)
            or len(quotes) != len(self._legs)
            or any(
                t is not None and (type(t) is not int or not self.window.first_trade <= t < 2**64)
                for t in quotes
            )
            or not isinstance(cancels, dict)
            or not cancels.keys() <= set(attempts)
            or any(
                type(t) is not int or not self.window.exit_from <= t < 2**64
                for t in cancels.values()
            )
        ):
            raise ValueError("invalid DAY group state")
        # Legacy checkpoints contain only the last request time. Count it
        # as one attempt so a working remainder can still be cancelled.
        counts = dict.fromkeys(cancels, 1) if legacy else json.loads(state["cancel-counts"])

        if (
            not isinstance(counts, dict)
            or counts.keys() != cancels.keys()
            or any(
                type(n) is not int or not 1 <= n <= self.window.max_cancel_attempts
                for n in counts.values()
            )
        ):
            raise ValueError("invalid DAY group cancellation counts")
        self._cancel_counts = counts
        self._attempts = set(attempts)
        self._quotes = {k: t for k, t in zip(self._legs, quotes, strict=True) if t is not None}
        self._cancel_at = cancels

    def on_quote(self, quote: QuoteTick) -> None:
        """
        Use a fresh quote to submit at most one entry or exit.
        """
        cfg = self.window
        key = quote.instrument_id
        now = self.clock.timestamp_ns()

        if (
            key not in self._legs
            or quote.ts_event < cfg.first_trade
            or quote.ts_event <= self._quotes.get(key, -1)
            or not 0 <= now - quote.ts_event <= cfg.max_quote_age_ns
            or quote.bid_price.raw > quote.ask_price.raw
            or (cfg.account_id is not None and self.cache.account(cfg.account_id) is None)
        ):
            return
        self._quotes[key] = quote.ts_event
        orders = self.cache.orders(strategy_id=self.strategy_id)
        if not self._reconcile(orders):
            return
        buys = [o for o in orders if o.is_buy]
        if len({o.instrument_id for o in buys}) != len(buys):
            return

        if now >= cfg.exit_from:
            if quote.ts_event < cfg.exit_from:
                return

            if all(o.is_closed for o in orders):
                self._exit(quote, now, orders)
            elif self._alert not in self.clock.timer_names():
                # Reconciliation may have restored a working order without
                # delivering an acceptance to this strategy.
                self._cancel_due(now)
        elif (
            len(orders) == len(buys) < len(cfg.contracts)
            and cfg.contracts[len(buys)].instrument_id == key
            and {o.instrument_id for o in buys} == set(list(self._legs)[: len(buys)])
            and all(self._can_extend_entry(o) for o in buys)
            and not self.cache.positions_open(account_id=cfg.account_id)
        ):
            self._submit(key, None, self._legs[key].entry_cap)

    def _reconcile(self, orders: list[Any]) -> bool:
        cfg = self.window
        known = {str(o.client_order_id) for o in orders}
        if not self._attempts.issubset(known):
            return False

        if any(
            o.instrument_id not in self._legs
            or o.is_sell != o.is_reduce_only
            or o.time_in_force != (TimeInForce.DAY if o.is_buy else TimeInForce.IOC)
            or (o.is_buy and not cfg.first_trade <= o.ts_init < cfg.exit_from)
            or (o.is_sell and o.ts_init < cfg.exit_from)
            or (cfg.account_id is not None and o.account_id not in (None, cfg.account_id))
            or (
                cfg.exec_client is not None
                and self.cache.client_id(o.client_order_id) != cfg.exec_client
            )
            for o in orders
        ):
            return False
        self._attempts.update(known)
        return True

    def _can_extend_entry(self, order: Any) -> bool:
        return (
            order.status == OrderStatus.ACCEPTED
            and not order.filled_qty.raw
            and self._owns_entry(order)
            and not self.cache.is_order_pending_cancel_local(order.client_order_id)
        )

    def _recover_cancels(self, order: Any) -> None:
        # The native cache can contain commands sent after the last save.
        # Both histories cover the same attempts, so never add their totals.
        requests = [
            event.ts_init
            for event in order.events()
            if isinstance(event, OrderPendingCancel)
            and not event.reconciliation
            and event.ts_init >= self.window.exit_from
        ]

        if not requests:
            return

        key = str(order.client_order_id)
        self._attempts.add(key)
        self._cancel_at[key] = max(self._cancel_at.get(key, 0), *requests)
        self._cancel_counts[key] = max(
            self._cancel_counts.get(key, 0),
            min(len(requests), self.window.max_cancel_attempts),
        )

    def _cancel_due(self, now: int) -> None:
        cfg = self.window
        if now < cfg.exit_from:
            return

        for order in self.cache.orders_open(
            strategy_id=self.strategy_id,
            account_id=cfg.account_id,
        ):
            if not self._owns_entry(order):
                continue
            self._recover_cancels(order)
            if order.status not in (OrderStatus.ACCEPTED, OrderStatus.PARTIALLY_FILLED):
                continue

            if self.cache.is_order_pending_cancel_local(order.client_order_id):
                continue

            key = str(order.client_order_id)
            count = self._cancel_counts.get(key, 0)
            if count >= cfg.max_cancel_attempts:
                continue

            if count and now < self._cancel_at[key] + cfg.retry_interval_ns:
                self._schedule(self._cancel_at[key] + cfg.retry_interval_ns)
                continue
            self._attempts.add(key)
            self._cancel_counts[key] = count + 1
            self._cancel_at[key] = now
            self.cancel_order(order.client_order_id, client_id=cfg.exec_client)

    def _owns_entry(self, order: Any) -> bool:
        cfg = self.window
        leg = self._legs.get(order.instrument_id)
        return (
            leg is not None
            and order.trader_id == self.trader_id
            and order.strategy_id == self.strategy_id
            and (cfg.account_id is None or order.account_id == cfg.account_id)
            and (
                cfg.exec_client is None
                or self.cache.client_id(order.client_order_id) == cfg.exec_client
            )
            and cfg.first_trade <= order.ts_init < cfg.exit_from
            and _matches_entry(
                order,
                self.cache.instrument(order.instrument_id),
                leg.lots,
                leg.entry_cap,
                TimeInForce.DAY,
            )
        )

    def _exit(self, quote: QuoteTick, now: int, orders: list[Any]) -> None:
        key = quote.instrument_id
        if quote.bid_price.raw < self._legs[key].exit_floor.raw:
            return
        local = [o for o in orders if o.instrument_id == key]
        buys = [o for o in local if o.is_buy]
        sales = [o for o in local if o.is_sell]
        if len(buys) != 1 or not self._owns_entry(buys[0]) or len(sales) >= self.window.max_exits:
            return

        if sales and now - max(o.ts_last for o in sales) < self.window.retry_interval_ns:
            return
        positions = self.cache.positions_open(instrument_id=key, account_id=self.window.account_id)
        remaining = buys[0].filled_qty.as_decimal() - sum(o.filled_qty.as_decimal() for o in sales)

        if (
            len(positions) == 1
            and remaining > 0
            and positions[0].signed_qty == remaining
            and positions[0].opening_order_id == buys[0].client_order_id
            and positions[0].id == netting_position_id(key, self.strategy_id)
        ):
            self._submit(key, positions[0], quote.bid_price)

    def _submit(self, key: InstrumentId, position: Any, price: Price) -> None:
        instrument = self.cache.instrument(key)
        if not isinstance(instrument, (FuturesContract, OptionContract)):
            return

        if price.raw % instrument.price_increment.raw or (
            isinstance(instrument, OptionContract) and price.raw <= 0
        ):
            return
        lot = instrument.lot_size.as_decimal()
        cap = lot * self._legs[key].lots
        closing = position is not None
        units = position.signed_qty if closing else cap
        if units > cap or units % lot:
            return
        order = self.order_factory.limit(
            key,
            OrderSide.SELL if closing else OrderSide.BUY,
            Quantity.from_str(format(units, "f")),
            Price.from_raw(price.raw, instrument.price_precision),
            time_in_force=TimeInForce.IOC if closing else TimeInForce.DAY,
            post_only=False,
            reduce_only=closing,
        )

        if self.cache.can_release_order(order, client_id=self.window.exec_client):
            self._attempts.add(str(order.client_order_id))
            self.submit_order(
                order,
                position_id=position.id if closing else None,
                client_id=self.window.exec_client,
            )

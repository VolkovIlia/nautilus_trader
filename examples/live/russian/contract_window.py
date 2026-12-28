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
One long futures or premium option trade through native quote and order callbacks.
"""

import json
from typing import Any
from typing import Self

from nautilus_trader.adapters.russian import TBANK_CLIENT_ID
from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig
from nautilus_trader.adapters.russian import TBankProductionExecutionClientFactory
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientConfig
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientFactory
from nautilus_trader.common import netting_position_id
from nautilus_trader.config import StrategyConfig
from nautilus_trader.model import AccountId
from nautilus_trader.model import ClientId
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OmsType
from nautilus_trader.model import OptionContract
from nautilus_trader.model import OrderSide
from nautilus_trader.model import OrderStatus
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import StrategyId
from nautilus_trader.model import TimeInForce
from nautilus_trader.trading import Strategy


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
        self.entry_attempted = False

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
            quote.instrument_id != key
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

        if any(
            not order.is_closed
            or order.status in (OrderStatus.DENIED, OrderStatus.REJECTED)
            or (cfg.account_id is not None and order.account_id != cfg.account_id)
            for order in orders
        ):
            return
        self._trade_quote(quote, now, instrument, orders)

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
            position = positions[0]
            target = netting_position_id(key, self.strategy_id)
            exits = [order for order in orders if order.is_reduce_only]

            if (
                position.id != target
                or position.strategy_id != self.strategy_id
                or position.signed_qty <= 0
                or position.signed_qty > units
                or position.signed_qty % lot
                or not any(order.client_order_id == position.opening_order_id for order in orders)
                or len(exits) >= cfg.max_exits
                or any(now - order.ts_last < cfg.retry_interval_ns for order in exits)
                or quote.bid_price.raw < cfg.exit_floor.raw
            ):
                return
            units = position.signed_qty
            price = quote.bid_price
        else:
            if (
                positions
                or orders
                or self.entry_attempted
                or quote.ask_price.raw > cfg.entry_cap.raw
            ):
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

        self.entry_attempted = True
        self.submit_order(order, position_id=target, client_id=cfg.exec_client)

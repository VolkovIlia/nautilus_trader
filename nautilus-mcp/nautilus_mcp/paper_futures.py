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
Single-contract virtual futures entries using the native MOEX margin account.
"""

from typing import Literal
from uuid import uuid4

from nautilus_mcp.entries import ACCOUNT
from nautilus_mcp.entries import RUB
from nautilus_mcp.entries import BuyLimit
from nautilus_mcp.entries import DirectedCash
from nautilus_mcp.entries import EntryWindow
from nautilus_mcp.entries import FuturesCollateral
from nautilus_mcp.paper_limits import MARGIN_AGE_NS
from nautilus_mcp.paper_limits import MARGIN_KEY
from nautilus_mcp.paper_limits import MAX_AGE_NS
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import MarketStatusAction
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import TimeInForce


def valid_contract(item: object) -> bool:
    """
    Require a broker-margined unit contract with RUB price and cash units.
    """
    return (
        isinstance(item, FuturesContract)
        and item.currency == RUB
        and item.lot_size.as_decimal() == 1
        and item.multiplier.as_decimal() == 1
        and item.size_increment.as_decimal() == 1
        and item.price_increment.as_decimal() > 0
        and bool((item.info or {}).get(MARGIN_KEY))
    )


class DirectedFuture(DirectedCash):
    """
    Submit fully funded IOC buys using exchange quotes and native collateral.
    """

    def on_start(self) -> None:
        """
        Subscribe to definitions, exchange status and L1.
        """
        self.subscribe_instrument(self.instrument_id, client_id=self.data_client)
        self.subscribe_instrument_status(self.instrument_id, client_id=self.data_client)
        super().on_start()

    def on_stop(self) -> None:
        """
        Release both futures subscriptions in addition to quotes.
        """
        self.unsubscribe_instrument_status(self.instrument_id, client_id=self.data_client)
        self.unsubscribe_instrument(self.instrument_id, client_id=self.data_client)
        super().on_stop()

    def collateral(self) -> FuturesCollateral | None:
        """
        Expose current cash and per-lot requirements from the native account.
        """
        item = self.cache.instrument(self.instrument_id)
        account = self.cache.account_for_venue(self.instrument_id.venue)

        if (
            not valid_contract(item)
            or account is None
            or account.id != ACCOUNT
            or not account.is_margin_account()
        ):
            return None
        free = account.balance_free(RUB)
        if free is None:
            return None
        size = Quantity.from_int(1)
        # Native fixed per-lot collateral is independent of the price argument.

        def required(side: OrderSide) -> str:
            amount = account.calculate_initial_margin(
                item,
                size,
                item.price_increment,
                order_side=side,
            )
            return format(amount.as_decimal(), "f")

        try:
            return FuturesCollateral(
                buy_rub=required(OrderSide.BUY),
                sell_rub=required(OrderSide.SELL),
                received_ns=str(item.ts_init),
                free_rub=format(free.as_decimal(), "f"),
                initial_rub=format(account.total_initial_margin(RUB).as_decimal(), "f"),
                maintenance_rub=format(account.total_maintenance_margin(RUB).as_decimal(), "f"),
            )
        except (ValueError, RuntimeError, ArithmeticError):
            return None

    def _active(self, now: int) -> bool:
        status = self.cache.instrument_status(self.instrument_id)
        permissions = self.cache.order_entry_permissions(self.instrument_id)
        return (
            self.is_running()
            and self.profile.future
            and self.profile.open_ns <= now < self.profile.close_ns
            and self.remaining > 0
            and not self.cache.positions_open_count()
            and self.cache.orders_total_count() == self.cache.orders_closed_count()
            and status is not None
            and status.action == MarketStatusAction.TRADING
            and status.is_trading is True
            and permissions is not None
            and permissions[0]
            and status.ts_event <= status.ts_init <= now
            and not self.cache.has_trading_status_gap(self.instrument_id)
        )

    def _available(self) -> EntryWindow | None:
        now = self.clock.timestamp_ns()
        if not self._active(now):
            return None
        quote = self.cache.quote(self.instrument_id)
        item = self.cache.instrument(self.instrument_id)
        margin = self.collateral()
        session = self.cache.continuous_trading_session(self.instrument_id)

        if (
            margin is None
            or quote is None
            or not isinstance(item, FuturesContract)
            or not item.activation_ns <= now < item.expiration_ns
            or not 0 <= now - item.ts_init <= MARGIN_AGE_NS
            or not 0 <= now - quote.ts_event <= MAX_AGE_NS
            or not quote.ts_event <= quote.ts_init <= now
            or session is None
            or not session[0]
            or quote.ts_event < session[1]
            or quote.ts_init < session[2]
            or not 0 < quote.bid_price.as_decimal() < quote.ask_price.as_decimal()
            or quote.ask_size.as_decimal() < 1
            or quote.bid_size.as_decimal() < 1
            or quote.ask_price.as_decimal() % item.price_increment.as_decimal()
            or quote.bid_price.as_decimal() % item.price_increment.as_decimal()
        ):
            return None

        window = EntryWindow(
            version=self.version,
            remaining_entries=self.remaining,
            max_units=1,
            budget_rub=format(self._budget(), "f"),
            lot="1",
            tick=str(item.price_increment),
            bid=str(quote.bid_price),
            ask=str(quote.ask_price),
            quote_ns=str(quote.ts_event),
            max_order_rub=self.profile.max_order_rub,
            futures=margin,
        )

        try:
            BuyLimit(version=self.version, units=1, limit_price=window.ask).validate_window(window)
        except ValueError:
            return None
        return window

    def enter(self, request: BuyLimit) -> Literal["changed", "restricted", "submit_requested"]:
        """
        Recheck the live quote and current collateral on the node thread.
        """
        try:
            window = self.entry_window()
            if window is None:
                return "changed"
            request.validate_window(window)
        except ValueError:
            return "changed"
        order = self.order_factory.limit(
            self.instrument_id,
            OrderSide.BUY,
            Quantity.from_int(1),
            Price.from_str(window.ask),
            time_in_force=TimeInForce.IOC,
        )

        if not self.cache.can_release_order(order, None):
            return "restricted"
        self.remaining -= 1
        self.version = uuid4().hex
        self.submit_order(order)
        return "submit_requested"

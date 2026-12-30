# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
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
Operator-authorized cash entries for a dedicated paper strategy.
"""

import uuid
from decimal import ROUND_CEILING
from decimal import Decimal
from typing import Annotated
from typing import Literal
from typing import Self

from pydantic import BaseModel
from pydantic import Field
from pydantic import model_validator

from nautilus_mcp.paper_limits import MAX_AGE_NS
from nautilus_mcp.paper_limits import PAPER_FEE
from nautilus_trader.model import AccountId
from nautilus_trader.model import ClientId
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import OrderType
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import TriggerType
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


ACCOUNT = AccountId("MOEX-001")
RUB = Currency.from_str("RUB")
DAY_NS = 86_400_000_000_000
Rub = Annotated[str, Field(pattern=r"^(?:0|[1-9][0-9]{0,10})(?:[.][0-9]{1,2})?$")]
LimitPrice = Annotated[str, Field(pattern=r"^(?:0|[1-9][0-9]{0,8})(?:[.][0-9]{1,9})?$")]


def _exact_price(value: str, instrument: Equity) -> Price:
    amount = Decimal(value)
    price = Price.from_decimal_dp(amount, instrument.price_precision)
    if price.as_decimal() != amount:
        raise ValueError("Inexact order price")
    return price


class EntryProfile(BaseModel, frozen=True, extra="forbid", strict=True):
    """
    Limit one virtual cash deployment to one listing and one bounded window.
    """

    instrument_id: Annotated[str, Field(pattern=r"^[A-Z0-9]{1,16}-TQBR[.]MOEX$")]
    starting_cash_rub: Rub
    max_order_rub: Rub
    max_position_units: Annotated[int, Field(ge=1, le=100_000_000)]
    max_loss_rub: Rub
    max_entries: Annotated[int, Field(ge=1, le=1000)]
    open_ns: Annotated[int, Field(gt=0)]
    close_ns: Annotated[int, Field(gt=0, lt=2**63)]

    @model_validator(mode="after")
    def validate_bounds(self) -> Self:
        """
        Reject inconsistent limits before building the node.
        """
        cash = Decimal(self.starting_cash_rub)

        if (
            not 0 < Decimal(self.max_order_rub) <= cash
            or not 0 < Decimal(self.max_loss_rub) <= cash
        ):
            raise ValueError("Invalid cash limits")

        if not 0 < self.close_ns - self.open_ns <= DAY_NS:
            raise ValueError("Invalid deployment window")
        return self


class EntryWindow(BaseModel, frozen=True):
    """
    Snapshot the budget and listing grid available for one entry.
    """

    version: str
    remaining_entries: int
    max_units: int
    budget_rub: str
    lot: str
    tick: str
    bid: str
    max_order_rub: str
    ask: str
    quote_ns: str


class BuyLimit(BaseModel, frozen=True, extra="forbid", strict=True):
    """
    Use whole shares and exact RUB per share.
    """

    version: Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]
    units: Annotated[int, Field(ge=1, le=100_000_000)]
    limit_price: LimitPrice

    def validate_window(self, window: EntryWindow | None) -> None:
        """
        Bind the request to this opportunity and reserve the modeled entry fee.
        """
        if window is None or self.version != window.version or window.remaining_entries <= 0:
            raise ValueError("Paper entry unavailable or changed")

        if self.units > window.max_units or self.units % Decimal(window.lot):
            raise ValueError("Invalid entry size")
        price = Decimal(self.limit_price)
        if price <= 0 or price % Decimal(window.tick):
            raise ValueError("Invalid entry price")
        gross = self.units * price
        fee = (gross * PAPER_FEE).quantize(Decimal("0.01"), rounding=ROUND_CEILING)
        if gross + fee > Decimal(window.budget_rub):
            raise ValueError("Paper entry exceeds budget")


class BuyBracket(BuyLimit):
    """
    Attach a protective stop and a profit-taking limit to a bounded buy.
    """

    stop_price: LimitPrice
    profit_price: LimitPrice

    def validate_window(self, window: EntryWindow | None) -> None:
        """
        Keep both exits on tick, outside the entry and within the per-order cap.
        """
        super().validate_window(window)
        if window is None:
            raise ValueError("Missing quote")
        stop = Decimal(self.stop_price)
        profit = Decimal(self.profit_price)
        limit = Decimal(self.limit_price)
        tick = Decimal(window.tick)
        if not 0 < stop < min(limit, Decimal(window.bid)) or profit <= limit:
            raise ValueError("Invalid bracket prices")

        if stop % tick or profit % tick or profit * self.units > Decimal(window.max_order_rub):
            raise ValueError("Invalid exit grid or order cap")


class BuyStopLimit(BuyLimit):
    """
    Trigger a bounded buy on an upward crossing of the ask.
    """

    trigger_price: LimitPrice

    def validate_window(self, window: EntryWindow | None) -> None:
        """
        Recheck the trigger against the latest observed ask.
        """
        super().validate_window(window)
        if window is None:
            raise ValueError("Missing quote")
        trigger = Decimal(self.trigger_price)
        if not Decimal(window.ask) < trigger <= Decimal(self.limit_price) or trigger % Decimal(
            window.tick,
        ):
            raise ValueError("Invalid buy stop trigger")


class DirectedConfig(StrategyConfig):
    """
    Bind an operator profile to the native strategy.
    """

    def __init__(self, *, profile: EntryProfile, data_client: ClientId | None = None) -> None:
        """
        Retain immutable limits across pauses.
        """
        super().__init__()
        self.data_client = data_client
        self.profile = profile


class DirectedCash(Strategy):
    """
    Submit only scoped, fully funded DAY buys through the native strategy API.
    """

    def __init__(self, config: DirectedConfig) -> None:
        """
        Create a single-use entry revision for each decision.
        """
        super().__init__(config)
        self.data_client = config.data_client
        self.profile = config.profile
        self.instrument_id = InstrumentId.from_str(self.profile.instrument_id)
        self.remaining = self.profile.max_entries
        self._grid: tuple[str, str] | None = None
        self.version = uuid.uuid4().hex

    def on_start(self) -> None:
        """
        Subscribe to native top-of-book updates.
        """
        self.subscribe_quotes(self.instrument_id, client_id=self.data_client)

    def on_stop(self) -> None:
        """
        Revoke outstanding entry versions and release the subscription.
        """
        self.version = uuid.uuid4().hex
        self.unsubscribe_quotes(self.instrument_id, client_id=self.data_client)

    def on_resume(self) -> None:
        """
        Restore quotes without resetting consumed entries.
        """
        self.subscribe_quotes(self.instrument_id, client_id=self.data_client)

    def _budget(self) -> Decimal:
        account = self.cache.account_for_venue(self.instrument_id.venue)

        if (
            account is None
            or account.id != ACCOUNT
            or not account.is_cash_account()
            or account.base_currency != RUB
        ):
            return Decimal(0)
        free = account.balance_free(RUB)
        total = account.balance_total(RUB)
        initial = account.starting_balances().get(RUB)

        if (
            free is None
            or total is None
            or initial is None
            or initial.as_decimal() != Decimal(self.profile.starting_cash_rub)
        ):
            return Decimal(0)
        floor = initial.as_decimal() - Decimal(self.profile.max_loss_rub)
        return min(
            free.as_decimal(),
            total.as_decimal() - floor,
            Decimal(self.profile.max_order_rub),
        )

    def entry_window(self) -> EntryWindow | None:
        """
        Require a flat, idle account with a fresh, uncrossed quote.
        """
        window = self._available()
        if window is None:
            self._grid = None
            return None
        grid = window.lot, window.tick
        if self._grid != grid:
            self.version = uuid.uuid4().hex
            self._grid = grid
            return window.model_copy(update={"version": self.version})
        return window

    def idle_market(self) -> tuple[Equity, QuoteTick] | None:
        """
        Return a fresh two-sided quote only while the strategy can submit a new order.
        """
        now = self.clock.timestamp_ns()

        if (
            not self.is_running()
            or not self.profile.open_ns <= now < self.profile.close_ns
            or self.cache.orders_total_count() != self.cache.orders_closed_count()
        ):
            return None
        instrument = self.cache.instrument(self.instrument_id)
        quote = self.cache.quote(self.instrument_id)

        if (
            not isinstance(instrument, Equity)
            or instrument.quote_currency != RUB
            or instrument.lot_size is None
            or instrument.lot_size.as_decimal() <= 0
            or instrument.price_increment.as_decimal() <= 0
            or quote is None
            or not 0 <= now - quote.ts_event <= MAX_AGE_NS
            or quote.bid_price.as_decimal() <= 0
            or quote.ask_price.as_decimal() < quote.bid_price.as_decimal()
            or quote.ask_size.as_decimal() <= 0
            or quote.bid_size.as_decimal() <= 0
            or quote.ask_price.as_decimal() % instrument.price_increment.as_decimal()
            or quote.bid_price.as_decimal() % instrument.price_increment.as_decimal()
        ):
            return None
        return instrument, quote

    def _available(self) -> EntryWindow | None:
        if not self.remaining or self.cache.positions_open_count():
            return None
        market = self.idle_market()
        if market is None:
            return None
        instrument, quote = market
        budget = self._budget()
        if budget <= 0:
            return None

        return EntryWindow(
            version=self.version,
            remaining_entries=self.remaining,
            max_units=self.profile.max_position_units,
            budget_rub=format(budget, "f"),
            lot=str(instrument.lot_size),
            tick=str(instrument.price_increment),
            bid=str(quote.bid_price),
            max_order_rub=self.profile.max_order_rub,
            ask=str(quote.ask_price),
            quote_ns=str(quote.ts_event),
        )

    def enter(self, request: BuyLimit) -> Literal["changed", "restricted", "submit_requested"]:
        """
        Revalidate on the node thread immediately before native risk admission.
        """
        try:
            request.validate_window(self.entry_window())
        except ValueError:
            return "changed"
        instrument = self.cache.instrument(self.instrument_id)
        if not isinstance(instrument, Equity):
            return "restricted"
        size = Quantity.from_decimal_dp(Decimal(request.units), instrument.size_precision)
        price = _exact_price(request.limit_price, instrument)
        if size.as_decimal() != request.units:
            return "restricted"

        if isinstance(request, BuyBracket):
            stop = _exact_price(request.stop_price, instrument)
            profit = _exact_price(request.profit_price, instrument)
            orders = self.order_factory.bracket(
                self.instrument_id,
                OrderSide.BUY,
                size,
                entry_order_type=OrderType.LIMIT,
                entry_price=price,
                time_in_force=TimeInForce.DAY,
                sl_trigger_price=stop,
                sl_trigger_type=TriggerType.BID_ASK,
                sl_time_in_force=TimeInForce.DAY,
                tp_price=profit,
                tp_post_only=False,
                tp_time_in_force=TimeInForce.DAY,
            )
        elif isinstance(request, BuyStopLimit):
            trigger = _exact_price(request.trigger_price, instrument)

            orders = [
                self.order_factory.stop_limit(
                    self.instrument_id,
                    OrderSide.BUY,
                    size,
                    price,
                    trigger,
                    trigger_type=TriggerType.BID_ASK,
                    time_in_force=TimeInForce.DAY,
                ),
            ]
        else:
            orders = [
                self.order_factory.limit(
                    self.instrument_id,
                    OrderSide.BUY,
                    size,
                    price,
                    time_in_force=TimeInForce.DAY,
                ),
            ]

        if not all(self.cache.can_release_order(order) for order in orders):
            return "restricted"
        self.remaining -= 1
        self.version = uuid.uuid4().hex

        if isinstance(request, BuyBracket):
            self.submit_order_list(orders)
        else:
            self.submit_order(orders[0])
        return "submit_requested"

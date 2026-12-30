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
Select a native reduce-only exit for a single directed paper position.
"""

from decimal import Decimal
from typing import Annotated
from typing import Literal

from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.entries import ACCOUNT
from nautilus_mcp.entries import DirectedCash
from nautilus_mcp.entries import LimitPrice
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Position
from nautilus_trader.model import Price
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import TrailingOffsetType
from nautilus_trader.model import TriggerType


class ExitTerms(BaseModel, frozen=True):
    """
    Describe the current market and price grid for a long position.
    """

    bid: str
    units: str
    max_order_rub: str
    tick: str
    price_precision: int
    quote_ns: str


def exit_terms(strategy: DirectedCash, position: Position) -> ExitTerms | None:
    """
    Require an owned full-lot position with no other working orders.
    """
    if (
        not position.is_long
        or position.account_id != ACCOUNT
        or position.instrument_id != strategy.instrument_id
        or position.strategy_id != strategy.strategy_id
        or strategy.cache.positions_open_count() != 1
    ):
        return None
    market = strategy.idle_market()
    if market is None:
        return None
    instrument, quote = market
    if instrument.lot_size is None or position.signed_qty % instrument.lot_size.as_decimal():
        return None

    return ExitTerms(
        bid=str(quote.bid_price),
        units=format(position.signed_qty, "f"),
        max_order_rub=strategy.profile.max_order_rub,
        tick=str(instrument.price_increment),
        price_precision=instrument.price_precision,
        quote_ns=str(quote.ts_event),
    )


class Protection(BaseModel, frozen=True, extra="forbid", strict=True):
    """
    Bind a DAY exit to one position revision without accepting a client size or side.
    """

    mode: Literal["stop_loss", "take_profit", "trailing_stop"]
    position_version: Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]
    value: LimitPrice

    def trigger(self, terms: ExitTerms) -> Price:
        """
        Check the sell trigger against the bid without rounding.
        """
        bid = Decimal(terms.bid)
        value = Decimal(self.value)
        price = bid - value if self.mode == "trailing_stop" else value
        if value <= 0 or price <= 0 or price % Decimal(terms.tick):
            raise ValueError("Invalid exit price or offset")

        if self.mode == "take_profit":
            if price <= bid:
                raise ValueError("Expected a take-profit trigger above the bid")
        elif price >= bid:
            raise ValueError("Expected a stop below the bid")

        if price * Decimal(terms.units) > Decimal(terms.max_order_rub):
            raise ValueError("Exit trigger exceeds the configured order cap")
        trigger = Price.from_decimal_dp(price, terms.price_precision)
        if trigger.as_decimal() != price:
            raise ValueError("Inexact exit trigger")
        return trigger

    def submit(
        self,
        strategy: DirectedCash,
        position: Position,
    ) -> Literal["changed", "restricted", "submit_requested"]:
        """
        Recheck the listing and quote on the node thread before submitting the exit.
        """
        terms = exit_terms(strategy, position)
        if terms is None:
            return "restricted"
        try:
            trigger = self.trigger(terms)
        except ValueError:
            return "changed"
        factory = strategy.order_factory
        if self.mode == "trailing_stop":
            order = factory.trailing_stop_market(
                strategy.instrument_id,
                OrderSide.SELL,
                position.quantity,
                Decimal(self.value),
                trailing_offset_type=TrailingOffsetType.PRICE,
                trigger_price=trigger,
                trigger_type=TriggerType.BID_ASK,
                time_in_force=TimeInForce.DAY,
                reduce_only=True,
            )
        else:
            build = factory.stop_market if self.mode == "stop_loss" else factory.market_if_touched
            order = build(
                strategy.instrument_id,
                OrderSide.SELL,
                position.quantity,
                trigger,
                trigger_type=TriggerType.BID_ASK,
                time_in_force=TimeInForce.DAY,
                reduce_only=True,
            )

        if not strategy.cache.can_release_order(order):
            return "restricted"
        strategy.submit_order(order, position_id=position.id)
        return "submit_requested"

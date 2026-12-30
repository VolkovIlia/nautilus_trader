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
Versioned amendments for standalone MOEX equity limit orders in paper trading.
"""

from decimal import Decimal
from typing import Annotated
from typing import Literal

from pydantic import BaseModel
from pydantic import Field

from nautilus_trader.model import Equity
from nautilus_trader.model import LimitOrder
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity


class Terms(BaseModel, frozen=True):
    """
    Expose the listing grid and the existing order's authorization envelope.
    """

    side: Literal["buy", "sell"]
    limit_price: str
    total_units: str
    remaining_units: str
    tick: str
    lot: str
    price_precision: int
    size_precision: int


def terms(instrument: object, order: object) -> Terms | None:
    """
    Leave conditional, algorithmic and protective exits under strategy control.
    """
    if (
        not isinstance(instrument, Equity)
        or str(instrument.id.venue) != "MOEX"
        or str(instrument.quote_currency) != "RUB"
        or instrument.lot_size is None
        or not isinstance(order, LimitOrder)
        or order.is_reduce_only
        or order.is_quote_quantity
    ):
        return None

    return Terms(
        side="buy" if order.is_buy else "sell",
        limit_price=str(order.price),
        total_units=str(order.quantity),
        remaining_units=str(order.leaves_qty),
        tick=str(instrument.price_increment),
        lot=str(instrument.lot_size),
        price_precision=instrument.price_precision,
        size_precision=instrument.size_precision,
    )


class Amendment(BaseModel, extra="forbid", frozen=True, strict=True):
    """
    Specify a new total in base units or a less aggressive price, or both.
    """

    order_version: Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]
    limit_price: (
        Annotated[str, Field(pattern=r"^(?:0|[1-9][0-9]{0,11})(?:[.][0-9]{1,9})?$")] | None
    ) = None
    total_units: Annotated[str, Field(pattern=r"^[1-9][0-9]{0,11}$")] | None = None

    def project(self, current: Terms) -> tuple[Quantity | None, Price | None]:
        """
        Check retained and amended fields without rounding lots or ticks.
        """
        old = Decimal(current.total_units)
        total = Decimal(self.total_units) if self.total_units is not None else old
        leaves = Decimal(current.remaining_units) - (old - total)
        lot = Decimal(current.lot)
        previous = Decimal(current.limit_price)
        price = Decimal(self.limit_price) if self.limit_price is not None else previous
        tick = Decimal(current.tick)

        if lot <= 0 or leaves <= 0 or total > old or total % lot or leaves % lot:
            raise ValueError("Expected a positive whole-lot remainder without increasing size")

        if tick <= 0 or price <= 0 or price % tick:
            raise ValueError("Invalid paper limit price")

        if (current.side == "buy" and price > previous) or (
            current.side == "sell" and price < previous
        ):
            raise ValueError("Cannot make the limit more aggressive")

        if price == previous and total == old:
            raise ValueError("No paper order change")
        size = Quantity.from_decimal_dp(total, current.size_precision) if total != old else None
        limit = Price.from_decimal_dp(price, current.price_precision) if price != previous else None

        if (size is not None and size.as_decimal() != total) or (
            limit is not None and limit.as_decimal() != price
        ):
            raise ValueError("Inexact paper order amendment")
        return size, limit

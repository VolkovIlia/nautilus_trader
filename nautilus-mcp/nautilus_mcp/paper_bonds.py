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
Bind paper GTD exits to one settled native MOEX bond position cycle.
"""

from dataclasses import dataclass
from decimal import Decimal
from typing import Annotated

from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.entries import RUB
from nautilus_mcp.entries import LimitPrice
from nautilus_mcp.paper_limits import MAX_AGE_NS
from nautilus_trader.model import AccountId
from nautilus_trader.model import Bond
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import PositionId
from nautilus_trader.model import PriceType
from nautilus_trader.model import Quantity
from nautilus_trader.trading import Strategy


Expiry = Annotated[str, Field(strict=True, pattern=r"^[1-9][0-9]{0,18}$")]
BondUnits = Annotated[int, Field(strict=True, ge=1, le=100_000_000)]
Dated = tuple[AccountId, InstrumentId, PositionId, Decimal]


class BondExit(BaseModel):
    """
    Expose the price grid and eligible title without native execution identifiers.
    """

    version: str
    units: str
    lot: str | None = None
    clean_percent_tick: str
    latest_expiry_ns: str
    settlement_ns: str
    fee_bound_rub: str
    accrued_rub: str


class BondClose(BaseModel, frozen=True, extra="forbid", strict=True):
    """
    Require a clean percentage and an explicit, absolute GTD expiry.
    """

    position_version: str = Field(pattern=r"^[a-f0-9]{32}$")
    limit_price: LimitPrice
    expire_time_ns: Expiry
    units: BondUnits | None = None

    def matches(self, opportunity: BondExit | None, now: int) -> bool:
        """
        Check the opportunity at admission and again on the node thread.
        """
        amount = Decimal(self.limit_price)
        return (
            opportunity is not None
            and self.position_version == opportunity.version
            and now < int(self.expire_time_ns) <= int(opportunity.latest_expiry_ns)
            and (
                self.units is None
                or (
                    opportunity.lot is not None
                    and Decimal(opportunity.lot) > 0
                    and self.units <= Decimal(opportunity.units)
                    and self.units % Decimal(opportunity.lot) == 0
                )
            )
            and amount > 0
            and amount % Decimal(opportunity.clean_percent_tick) == 0
        )


@dataclass(frozen=True)
class BondCycle:
    """
    Keep ownership and execution history private to the paper actor.
    """

    holding: Dated
    lot: str
    history: frozenset[tuple]
    tick: str
    precision: int
    latest_expiry_ns: int
    settlement_ns: int
    fee_bound_nanos: int
    accrued_nanos: int


def _history(strategy: Strategy, holding: Dated) -> frozenset[tuple] | None:
    account, instrument, position, _ = holding
    cache = strategy.cache
    trader = strategy.trader_id
    if trader is None or cache.position_exists(position):
        return None

    history = set()
    route = None
    opened = False

    for order in cache.orders_for_position(position):
        if not order.is_closed:
            return None

        if not order.filled_qty.as_decimal():
            continue
        client = cache.client_id(order.client_order_id)

        if (
            client is None
            or (route is not None and client != route)
            or order.trader_id != trader
            or order.strategy_id != strategy.strategy_id
            or order.account_id != account
            or order.instrument_id != instrument
        ):
            return None
        route = client
        opened |= order.side == OrderSide.BUY
        history.add((trader, strategy.strategy_id, client, order.client_order_id, order.ts_last))
    return frozenset(history) if opened else None


def bond_cycle(
    strategy: Strategy,
    instrument: InstrumentId,
    holding: Dated,
    stop_at_ns: int,
) -> BondCycle | None:
    """
    Require sole ownership, no competing orders and the full settled quantity.
    """
    account, issue, position, units = holding
    cache = strategy.cache
    portfolio = strategy.portfolio
    bond = cache.instrument(instrument)

    if (
        issue != instrument
        or not isinstance(bond, Bond)
        or bond.id != issue
        or str(issue.venue) != "MOEX"
        or bond.nominal_currency != RUB
        or bond.quote_currency != RUB
        or units <= 0
        or bond.lot_size <= 0
        or units % bond.lot_size
        or bond.price_increment.as_decimal() <= 0
        or cache.account_id(issue.venue) != account
        or cache.positions_open_count()
        or cache.orders_total_count() != cache.orders_closed_count()
        or cache.orders_open_count()
        or cache.orders_inflight_count()
        or cache.orders_emulated_count()
        or portfolio.available_bond_quantity(issue, account) != units
        or portfolio.closable_bond_positions(issue, account, strategy.strategy_id)
        != [(position, units)]
    ):
        return None

    bid = portfolio.bond_clean_price(issue, PriceType.BID, MAX_AGE_NS)
    if bid is None:
        return None

    preview = portfolio.bond_order_requirements(
        issue,
        account,
        strategy.strategy_id,
        OrderSide.SELL,
        Quantity.from_decimal_dp(units, bond.size_precision),
        bid,
    )

    if preview is None or preview.currency != RUB or preview.title_required != units:
        return None

    history = _history(strategy, holding)
    if not history:
        return None

    if bond.maturity_at is not None:
        stop_at_ns = min(stop_at_ns, bond.maturity_at - 1)

    return BondCycle(
        holding=holding,
        lot=str(bond.lot_size),
        history=history,
        tick=str(bond.price_increment),
        precision=bond.price_precision,
        latest_expiry_ns=min(stop_at_ns, preview.settlement_ns),
        settlement_ns=preview.settlement_ns,
        fee_bound_nanos=preview.fee_bound_nanos,
        accrued_nanos=preview.accrued_nanos,
    )

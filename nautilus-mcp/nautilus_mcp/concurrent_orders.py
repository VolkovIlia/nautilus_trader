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
Check concurrent buy reservations and cancellation in one native cash account.
"""

import asyncio
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Literal
from typing import NamedTuple

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.algorithm import MAX_NOTIONAL_RUB
from nautilus_mcp.algorithm import SECOND
from nautilus_mcp.algorithm import Lots
from nautilus_mcp.algorithm import _listing
from nautilus_mcp.algorithm import _simulate
from nautilus_mcp.previews import Limit
from nautilus_mcp.snapshots import READ
from nautilus_mcp.snapshots import Uid
from nautilus_mcp.snapshots import _resolve
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.common import Cache
from nautilus_trader.common import TimeEvent
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.model import AccountType
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import OrderDenied
from nautilus_trader.model import OrderSide
from nautilus_trader.model import OrderStatus
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import Venue
from nautilus_trader.risk import RiskEngineConfig
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


if TYPE_CHECKING:
    from nautilus_mcp.server import Catalog
    from nautilus_mcp.server import Reference


SUBMIT = 1_500_000_000


class Bid(BaseModel, strict=True, extra="forbid"):
    """
    Submit a BUY DAY limit at this synthetic quote's bid.
    """

    uid: Uid
    lots: Lots
    bid: Limit
    ask: Limit


class Outcome(BaseModel):
    """
    Report the native risk decision and final state in submission order.
    """

    order: Bid
    instrument_id: str
    units: int
    notional_rub: str
    status: Literal["ACCEPTED", "DENIED"]
    final_status: Literal["CANCELED", "DENIED"]
    denial_code: str | None


class Balance(BaseModel):
    """
    Report exact cash account balances.
    """

    free_rub: str
    locked_rub: str


class Result(BaseModel):
    """
    Compare native cash reservations before and after cancellation.
    """

    cash_rub: str
    orders: list[Outcome]
    before_cancel: Balance
    after_cancel: Balance
    synthetic_quote: Literal[True] = True
    fee_rub: Literal["0"] = "0"
    broker_submitted: Literal[False] = False


def _balance(cache: Cache, venue: Venue, rub: Currency) -> Balance:
    account = cache.account_for_venue(venue)
    if account is None:
        raise ValueError("Missing cash account")
    free = account.balance_free(rub).as_decimal()
    locked = account.balance_locked(rub).as_decimal()
    if free < 0 or locked < 0 or free + locked != account.balance_total(rub).as_decimal():
        raise ValueError("Invalid cash balance")
    return Balance(free_rub=format(free, "f"), locked_rub=format(locked, "f"))


class _ReplayResult(NamedTuple):
    statuses: dict[str, OrderStatus]
    final: dict[str, OrderStatus]
    denials: dict[str, str]
    before: Balance
    after: Balance


def _replay(
    listings: list[tuple[Equity, int, Price, Price]],
    sizes: list[Quantity],
    cash: Decimal,
) -> _ReplayResult:
    venue = listings[0][0].id.venue
    rub = Currency.from_str("RUB")
    balances: list[Balance] = []
    statuses: dict[str, OrderStatus] = {}
    denials: dict[str, str] = {}

    class Replay(Strategy):
        def on_start(self) -> None:
            self.clock.set_time_alert_ns("submit", SUBMIT)
            self.clock.set_time_alert_ns("cancel", SUBMIT + SECOND)

        def on_order_denied(self, event: OrderDenied) -> None:
            denials[str(event.instrument_id)] = event.reason.partition(":")[0]

        def on_time_event(self, event: TimeEvent) -> None:
            if event.name == "submit":
                for (equity, _, bid, _), size in zip(listings, sizes, strict=True):
                    self.submit_order(
                        self.order_factory.limit(
                            equity.id,
                            OrderSide.BUY,
                            size,
                            bid,
                            time_in_force=TimeInForce.DAY,
                        ),
                    )
            elif event.name == "cancel":
                balances.append(_balance(self.cache, venue, rub))
                statuses.update({str(o.instrument_id): o.status for o in self.cache.orders()})

                for order in self.cache.orders_open():
                    self.cancel_order(order.client_order_id)

    engine = BacktestEngine(
        BacktestEngineConfig(
            bypass_logging=True,
            run_analysis=False,
            risk_engine=RiskEngineConfig(bypass=False),
        ),
    )

    try:
        engine.add_venue(
            venue=venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(cash, rub)],
            fee_model=MakerTakerFeeModel(
                maker_rate=Decimal(0),
                taker_rate=Decimal(0),
                exact_commission=True,
            ),
        )

        for equity, _, _, _ in listings:
            engine.add_instrument(equity)
        engine.add_strategy(Replay(StrategyConfig()))
        engine.add_data(
            [
                QuoteTick(eq.id, bid, ask, size, size, t, t)
                for t in (SECOND, 2 * SECOND, 3 * SECOND)
                for (eq, _, bid, ask), size in zip(listings, sizes, strict=True)
            ],
        )
        engine.run()
        cache = engine.cache

        if (
            cache.orders_open()
            or cache.positions()
            or len(cache.orders()) != len(listings)
            or any(o.ts_init != SUBMIT for o in cache.orders())
            or len(balances) != 1
        ):
            raise ValueError("Incomplete cancellation")
        final = {str(o.instrument_id): o.status for o in cache.orders()}
        return _ReplayResult(statuses, final, denials, balances[0], _balance(cache, venue, rub))
    finally:
        engine.dispose()


def _run(rows: list["Reference"], orders: list[Bid], cash: Decimal) -> Result:
    listings = [
        _listing(row, order.lots, order.bid, order.ask)
        for row, order in zip(rows, orders, strict=True)
    ]

    if listings[0][0].id == listings[1][0].id:
        raise ValueError("Expected distinct instruments")
    sizes = [
        Quantity.from_int(lot * order.lots)
        for (_, lot, _, _), order in zip(listings, orders, strict=True)
    ]
    statuses, final, denials, before, after = _replay(listings, sizes, cash)
    reserved = Decimal(0)
    outcomes = []

    for order, (equity, lot, bid, _) in zip(orders, listings, strict=True):
        key = str(equity.id)
        units = lot * order.lots
        amount = bid.as_decimal() * units
        accepted = statuses[key] == OrderStatus.ACCEPTED
        reason = denials.get(key)
        if accepted:
            if final[key] != OrderStatus.CANCELED or reason:
                raise ValueError("Unexpected cancellation state")
            reserved += amount
        elif (
            statuses[key] != OrderStatus.DENIED
            or final[key] != OrderStatus.DENIED
            or reason != "NOTIONAL_EXCEEDS_FREE_BALANCE"
            or amount <= cash - reserved
        ):
            raise ValueError("Unexpected denial")
        outcomes.append(
            Outcome(
                order=order,
                instrument_id=key,
                units=units,
                notional_rub=format(amount, "f"),
                status="ACCEPTED" if accepted else "DENIED",
                final_status="CANCELED" if accepted else "DENIED",
                denial_code=reason,
            ),
        )

    if (
        Decimal(before.locked_rub) != reserved
        or Decimal(before.free_rub) != cash - reserved
        or Decimal(after.locked_rub) != 0
        or Decimal(after.free_rub) != cash
    ):
        raise ValueError("Cash reservation mismatch")

    return Result(
        cash_rub=format(cash, "f"),
        orders=outcomes,
        before_cancel=before,
        after_cancel=after,
    )


def register_concurrent_orders(server: FastMCP, catalog: "Catalog") -> None:
    """
    Register a read-only backtest of two simultaneous limit orders.
    """
    active = asyncio.Lock()

    @server.tool(name="orders.concurrent", annotations=READ)
    async def simulate(
        cash_rub: Limit,
        orders: Annotated[list[Bid], Field(min_length=2, max_length=2)],
    ) -> Result:
        """
        Submit two BUY DAY limits at bid in input order at one simulated timestamp.

        Use two distinct RUB MOEX shares and fixed synthetic quotes. Check cash locked
        by accepted orders, then cancel them. Zero fees and no broker interaction.

        """
        cash = Decimal(cash_rub)
        if not 0 < cash <= 2 * MAX_NOTIONAL_RUB:
            raise ValueError("Invalid starting cash")
        rows = [_resolve(catalog, order.uid) for order in orders]
        return await _simulate(active, lambda: _run(rows, orders, cash))

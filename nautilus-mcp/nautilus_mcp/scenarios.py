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
Compare funded sandbox baskets without placing orders or reserving funds.
"""

import asyncio
import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from decimal import localcontext
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.derivative_risk import Batch
from nautilus_mcp.derivative_risk import Capacity
from nautilus_mcp.derivative_risk import Inventory
from nautilus_mcp.derivative_risk import Observation
from nautilus_mcp.derivative_risk import Request
from nautilus_mcp.derivative_risk import Rub
from nautilus_mcp.derivative_risk import _limits
from nautilus_mcp.monitoring import Alias
from nautilus_mcp.previews import MAX_AGE_NS
from nautilus_mcp.previews import PRICE_UNITS
from nautilus_mcp.previews import Preview
from nautilus_mcp.previews import _inventory
from nautilus_mcp.previews import _rub
from nautilus_mcp.snapshots import READ
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price


if TYPE_CHECKING:
    from nautilus_mcp.accounts import Source


Route = Literal["securities", "delivery", "derivatives"]


class Scenario(BaseModel, strict=True, extra="forbid"):
    """
    Group distinct configured instruments into one funded alternative.
    """

    name: Alias
    orders: Batch


class Exposure(BaseModel, strict=True, extra="forbid"):
    """
    Apply the same optional cash purchase caps to every alternative.
    """

    max_purchase_rub: Rub
    max_gross_exposure_rub: Rub

    def native_json(self) -> str:
        """
        Encode positive limits as exact RUB nanounits for native risk checks.
        """
        with localcontext() as context:
            context.prec = 28
            purchase = int(Decimal(self.max_purchase_rub).scaleb(9))
            gross = int(Decimal(self.max_gross_exposure_rub).scaleb(9))

        if min(purchase, gross) <= 0:
            raise ValueError("Nonpositive cash exposure cap")

        return json.dumps(
            {"max_purchase_rub_nanos": purchase, "max_gross_exposure_rub_nanos": gross},
        )


class OrderExposure(Exposure):
    """
    Also bound the submitted value of each buy and sale including bond interest.
    """

    max_order_value_rub: Rub

    def order_value_nanos(self) -> int:
        """
        Preserve all nine fractional digits independently of the caller's context.
        """
        with localcontext() as context:
            context.prec = 28
            value = int(Decimal(self.max_order_value_rub).scaleb(9))

        if value <= 0:
            raise ValueError("Nonpositive cash order value cap")
        return value


class Basket(BaseModel):
    """
    Keep native observations and estimated commissions separate by scenario.
    """

    name: Alias
    route: Route
    started_ns: str
    received_ns: str
    commission_rub: str
    cash: list[Preview] | None
    derivatives: list[Capacity] | None
    derivative_observed_ns: str | None


class Comparison(Observation):
    """
    Report independent previews in request order, without pooling their budgets.
    """

    exposure: OrderExposure | Exposure | None
    scenarios: list[Basket]


@dataclass(frozen=True)
class _Plan:
    scenario: Scenario
    route: Route
    requests: list[Request]
    exposure_limits_json: str | None
    order_value_nanos: int | None


def _prepare(
    inventory: Inventory,
    scenario: Scenario,
    caps: str | None,
    order_value: int | None,
) -> _Plan:
    provider, families = inventory
    kinds = {families[order.uid] for order in scenario.orders}
    route: Route

    if kinds <= {"share", "fund", "bond"}:
        route = "securities"
    elif kinds == {"currency"}:
        route = "delivery"
    elif kinds <= {"future", "option"} and caps is None:
        route = "derivatives"
    else:
        raise ValueError("Invalid basket scope")

    requests = []

    for order in scenario.orders:
        price = Price.from_str(order.price)
        if price.as_decimal() != Decimal(order.price) or price.as_decimal() <= 0:
            raise ValueError("Invalid price")
        side = OrderSide.BUY if order.side == "BUY" else OrderSide.SELL
        requests.append((provider.id_by_uid(order.uid), side, order.lots, price))

    if len({request[0] for request in requests}) != len(requests):
        raise ValueError("Duplicate basket instrument")
    return _Plan(scenario, route, requests, caps, order_value)


def _fees(rows: list[Preview] | list[Capacity]) -> str:
    with localcontext() as context:
        context.prec = 40
        fees = [Decimal(row.commission_rub) for row in rows]
        if not fees or min(fees) < 0:
            raise ValueError("Invalid commission")
        return format(sum(fees, Decimal(0)), "f")


async def _basket(
    source: "Source",
    account: str,
    inventory: Inventory,
    plan: _Plan,
) -> Basket:
    scenario, route, requests = plan.scenario, plan.route, plan.requests
    broker = source.account.broker_account.get_secret_value()
    if route == "derivatives":
        limits = await _limits(account, scenario.orders, inventory, broker, source)

        return Basket(
            name=scenario.name,
            route=route,
            started_ns=limits.started_ns,
            received_ns=limits.received_ns,
            commission_rub=_fees(limits.orders),
            cash=None,
            derivatives=limits.orders,
            derivative_observed_ns=limits.observed_at_ns,
        )

    client = TBankHistoryClient("sandbox", source.token.get_secret_value(), 12)
    if plan.order_value_nanos is not None:
        client = client.with_cash_preview_value_limit(plan.order_value_nanos)
    preview = (
        client.preview_cash_orders if route == "securities" else client.preview_delivery_orders
    )
    started = time.time_ns()
    rows = await preview(
        inventory[0],
        broker,
        requests,
        max_age_ns=MAX_AGE_NS,
        exposure_limits_json=plan.exposure_limits_json,
    )
    received = time.time_ns()
    if not 0 <= received - started <= MAX_AGE_NS:
        raise ValueError("Expired basket")

    results = []

    for order, request, row in zip(scenario.orders, requests, rows, strict=True):
        if row.lots != order.lots or row.max_lots < order.lots:
            raise ValueError("Inconsistent basket capacity")

        results.append(
            Preview(
                account=account,
                **order.model_dump(),
                instrument_id=str(request[0]),
                mode="funded",
                coverage_checked=True,
                max_lots=str(row.max_lots),
                price_unit=PRICE_UNITS[inventory[1][order.uid]],
                principal_rub=_rub(row.principal),
                accrued_interest_rub=(
                    _rub(row.accrued_interest) if row.accrued_interest is not None else None
                ),
                commission_rub=_rub(row.commission),
                estimated_cash_movement_rub=_rub(row.estimated_cash_movement),
                cash_direction="debit" if order.side == "BUY" else "credit",
                started_ns=str(started),
                received_ns=str(received),
            ),
        )

    return Basket(
        name=scenario.name,
        route=route,
        started_ns=str(started),
        received_ns=str(received),
        commission_rub=_fees(results),
        cash=results,
        derivatives=None,
        derivative_observed_ns=None,
    )


async def _observe(
    account: str,
    source: "Source",
    scenarios: list[Scenario],
    exposure: OrderExposure | Exposure | None,
) -> Comparison:
    caps = exposure.native_json() if exposure is not None else None
    order_value = exposure.order_value_nanos() if isinstance(exposure, OrderExposure) else None
    inventory = _inventory(source)
    plans = [_prepare(inventory, scenario, caps, order_value) for scenario in scenarios]
    results = []
    started = time.time_ns()
    previous = started

    for plan in plans:
        async with asyncio.timeout(30):
            row = await _basket(source, account, inventory, plan)

        if int(row.started_ns) < previous:
            raise ValueError("Overlapping observations")
        previous = int(row.received_ns)
        results.append(row)

    return Comparison(
        account=account,
        started_ns=str(started),
        received_ns=str(previous),
        exposure=exposure,
        scenarios=results,
    )


def register_scenarios(
    server: FastMCP,
    sources: dict[str, "Source"],
    accounts: Callable[[], list[str]],
) -> None:
    """
    Serialize native scenario reads with other operations on the same alias.
    """

    @server.tool(name="sandbox.scenarios", annotations=READ)
    async def compare(
        account: Alias,
        scenarios: Annotated[list[Scenario], Field(min_length=1, max_length=3)],
        exposure: OrderExposure | Exposure | None = None,
    ) -> Comparison:
        """
        Compare 1-3 independent sandbox baskets with 1-8 distinct UIDs each.

        Use a unique name per basket. Group securities, delivery or derivatives
        separately. Supply whole lots and decimal strings as in orders.preview or
        risk.limits. For cash routes the optional order value cap applies to buys and
        sells, including accrued interest and excluding fees. Purchase and gross
        exposure caps apply to buys. Omit exposure for derivatives. Each basket uses a
        separate observation. Any failure aborts the comparison. No trading permission,
        submission, funds transfer or reservation.

        """
        if account not in accounts() or account not in sources:
            raise ValueError("Unknown sandbox account")
        source = sources[account]
        if source.lock.locked():
            raise ValueError("Account observation in progress")

        if len({scenario.name for scenario in scenarios}) != len(scenarios):
            raise ValueError("Duplicate scenario name")

        async with source.lock:
            try:
                return await _observe(account, source, scenarios, exposure)
            except (KeyError, OSError, TypeError, RuntimeError, ValueError, ArithmeticError):
                raise ValueError("Sandbox scenario unavailable or inconsistent") from None

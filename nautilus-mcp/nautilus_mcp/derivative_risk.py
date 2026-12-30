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
Estimate derivative costs and joint sandbox capacity without trading.
"""

import time
from collections.abc import AsyncGenerator
from collections.abc import Callable
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.monitoring import Alias
from nautilus_mcp.previews import MAX_AGE_NS
from nautilus_mcp.previews import LimitOrder
from nautilus_mcp.previews import _inventory
from nautilus_mcp.previews import _rub
from nautilus_mcp.snapshots import READ
from nautilus_trader.adapters.russian import TBankDerivativeOrderPreview
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price


if TYPE_CHECKING:
    from nautilus_mcp.accounts import Source


type Request = tuple[InstrumentId, OrderSide, int, Price]
type Inventory = tuple[TBankInstrumentProvider, dict[str, str]]
Batch = Annotated[list[LimitOrder], Field(min_length=1, max_length=8)]


class Contract(LimitOrder):
    """
    Identify the server-selected contract and exchange quotation unit.
    """

    instrument_id: str
    price_unit: Literal["exchange_points", "rub"]


class Observation(BaseModel):
    """
    Bound a read-only observation by local UTC nanosecond timestamps.
    """

    account: Alias
    started_ns: str
    received_ns: str
    submitted: Literal[False] = False
    reserved: Literal[False] = False


class FuturesMargin(BaseModel):
    """
    Compare contract values with the broker's opening estimate.
    """

    notional_rub: str
    broker_notional_rub: str
    reference_margin_rub: str
    order_margin_rub: str
    required_cash_rub: str


class OptionPremium(BaseModel):
    """
    Report the signed premium cash flow including commission.
    """

    contract_premium_rub: str
    broker_premium_rub: str
    cash_flow_rub: str


class Estimate(Observation):
    """
    Price one derivative independently of account coverage.
    """

    order: Contract
    coverage_checked: Literal[False] = False
    commission_rub: str
    futures_margin: FuturesMargin | None
    option_premium: OptionPremium | None


class Capacity(Contract):
    """
    Show broker lot capacity and the free RUB balance after this request.
    """

    max_lots: str
    position_units: str
    projected_units: str
    required_cash_rub: str
    remaining_cash_rub: str
    commission_rub: str
    exchange_limit_orders: bool


class Limits(Observation):
    """
    Report one native observation for the entire batch in input order.
    """

    coverage_checked: Literal[True] = True
    observed_at_ns: str
    orders: list[Capacity]


def _prepare(inventory: Inventory, order: LimitOrder) -> tuple[Contract, Request]:
    provider, families = inventory
    family = families[order.uid]
    if family not in {"future", "option"}:
        raise ValueError("Expected derivative")
    key = provider.id_by_uid(order.uid)
    limit = Price.from_str(order.price)
    if limit.as_decimal() != Decimal(order.price) or limit.as_decimal() <= 0:
        raise ValueError("Invalid derivative limit")
    side = OrderSide.BUY if order.side == "BUY" else OrderSide.SELL

    contract = Contract(
        **order.model_dump(),
        instrument_id=str(key),
        price_unit="exchange_points" if family == "future" else "rub",
    )

    return contract, (key, side, order.lots, limit)


def _received(start: int) -> int:
    end = time.time_ns()
    if not 0 <= end - start <= MAX_AGE_NS:
        raise ValueError("Expired observation")
    return end


def _capacity(
    row: TBankDerivativeOrderPreview,
    contract: Contract,
    request: Request,
    broker: str,
    observed: int,
) -> Capacity:
    if (
        str(row.account_id) != f"TBANK_SANDBOX-{broker}"
        or row.observed_at_ns != observed
        or row.instrument_id != request[0]
        or row.side != request[1]
        or row.lots != contract.lots
        or row.max_lots < row.lots
    ):
        raise ValueError("Mismatched derivative observation")

    return Capacity(
        **contract.model_dump(),
        max_lots=str(row.max_lots),
        position_units=str(row.position_units),
        projected_units=str(row.projected_units),
        required_cash_rub=_rub(row.required_cash),
        remaining_cash_rub=_rub(row.remaining_cash),
        commission_rub=_rub(row.commission),
        exchange_limit_orders=row.exchange_limit_orders,
    )


async def _limits(
    account: Alias,
    orders: Batch,
    inventory: Inventory,
    broker: str,
    source: "Source",
) -> Limits:
    prepared = [_prepare(inventory, order) for order in orders]
    requests = [request for _, request in prepared]
    if len({request[0] for request in requests}) != len(orders):
        raise ValueError("Duplicate derivative")
    client = TBankHistoryClient("sandbox", source.token.get_secret_value(), 12)
    started = time.time_ns()
    rows = await client.preview_derivative_orders(
        inventory[0],
        broker,
        requests,
        max_age_ns=MAX_AGE_NS,
    )
    received = _received(started)

    if len(rows) != len(orders) or not rows:
        raise ValueError("Incomplete observation")
    observed = rows[0].observed_at_ns
    if not started <= observed <= received:
        raise ValueError("Invalid observation time")
    results = []
    for (contract, request), row in zip(prepared, rows, strict=True):
        results.append(_capacity(row, contract, request, broker, observed))

    return Limits(
        account=account,
        orders=results,
        observed_at_ns=str(observed),
        started_ns=str(started),
        received_ns=str(received),
    )


def register_derivative_risk(
    server: FastMCP,
    sources: dict[str, "Source"],
    accounts: Callable[[], list[str]],
) -> None:
    """
    Reuse sandbox authorization, locks and the complete server-owned inventory.
    """
    inventories: dict[str, Inventory] = {}

    @asynccontextmanager
    async def session(account: str) -> AsyncGenerator[tuple[Inventory, str, "Source"]]:
        if account not in accounts() or account not in sources:
            raise ValueError("Unknown sandbox account")
        source = sources[account]
        if source.lock.locked():
            raise ValueError("Account observation in progress")
        async with source.lock:
            try:
                if account not in inventories:
                    inventories[account] = _inventory(source)
                yield inventories[account], source.account.broker_account.get_secret_value(), source
            except (KeyError, OSError, TypeError, RuntimeError, ValueError, ArithmeticError):
                raise ValueError("Sandbox derivative preview unavailable or inconsistent") from None

    @server.tool(name="risk.margin", annotations=READ)
    async def margin(account: Alias, order: LimitOrder) -> Estimate:
        """
        Estimate opening futures margin or a premium-style option limit in sandbox.

        Use a configured UID, whole lots and a positive decimal string in exchange
        points for futures or RUB for options. This estimate skips wallet coverage. It
        neither authorizes trading nor reserves or submits an order.

        """
        async with session(account) as (inventory, broker, source):
            contract, request = _prepare(inventory, order)
            client = TBankHistoryClient("sandbox", source.token.get_secret_value(), 12)
            started = time.time_ns()
            future = None
            option = None

            if contract.price_unit == "exchange_points":
                quote = await client.futures_order_margin(
                    inventory[0],
                    broker,
                    *request,
                    max_age_ns=MAX_AGE_NS,
                )

                future = FuturesMargin(
                    notional_rub=_rub(quote.notional),
                    broker_notional_rub=_rub(quote.broker_notional),
                    reference_margin_rub=_rub(quote.reference_margin),
                    order_margin_rub=_rub(quote.order_margin),
                    required_cash_rub=_rub(quote.required_cash),
                )
            else:
                quote = await client.option_order_premium(
                    inventory[0],
                    broker,
                    *request,
                    max_age_ns=MAX_AGE_NS,
                )

                option = OptionPremium(
                    contract_premium_rub=_rub(quote.contract_premium),
                    broker_premium_rub=_rub(quote.broker_premium),
                    cash_flow_rub=_rub(quote.cash_flow),
                )

            return Estimate(
                account=account,
                order=contract,
                commission_rub=_rub(quote.commission),
                futures_margin=future,
                option_premium=option,
                started_ns=str(started),
                received_ns=str(_received(started)),
            )

    @server.tool(name="risk.limits", annotations=READ)
    async def limits(account: Alias, orders: Batch) -> Limits:
        """
        Check 1-8 distinct derivative DAY limits against one quiet sandbox RUB wallet.

        Use configured UIDs, whole lots and decimal strings in exchange points for
        futures or RUB for premium options. Sale proceeds and collateral releases are
        excluded. Inspect exchange_limit_orders separately for each contract. No local
        journal or operator profile check, trading permission, reservation or
        submission.

        """
        async with session(account) as (inventory, broker, source):
            return await _limits(account, orders, inventory, broker, source)

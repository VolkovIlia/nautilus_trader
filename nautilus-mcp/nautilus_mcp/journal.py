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
Read native order and execution reports from operator-selected stopped journals.
"""

import asyncio
import json
from collections.abc import Callable
from decimal import Decimal
from decimal import localcontext
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.history import READ
from nautilus_mcp.monitoring import Alias
from nautilus_trader.adapters.russian import TBankOrderJournal
from nautilus_trader.model import FillReport
from nautilus_trader.model import OrderStatusReport


if TYPE_CHECKING:
    from nautilus_mcp.archives import Source


OrderAlias = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
Limit = Annotated[int, Field(ge=1, le=100, strict=True)]
Offset = Annotated[int, Field(ge=0, le=2**31 - 1, strict=True)]


async def read_journal[T](
    sources: dict[str, "Source"],
    accounts: Callable[[], list[str]],
    account: str,
    query: Callable[[TBankOrderJournal], T],
) -> T:
    """
    Authorize the alias before opening the stopped journal for one native read.
    """
    if account not in accounts() or account not in sources:
        raise ValueError("Unknown journal")
    source = sources[account]
    if source.lock.locked():
        raise ValueError("Journal observation in progress")

    async with source.lock:
        try:
            return await asyncio.to_thread(query, source.open_journal())
        except (OSError, RuntimeError, ValueError, TypeError, ArithmeticError, LookupError):
            raise ValueError("Journal unavailable or inconsistent") from None


class Archive(BaseModel):
    """
    Limit results to the alias and environment of a stopped node's local journal.
    """

    account: Alias
    environment: Literal["sandbox", "production"]
    coverage: Literal["local_orders_without_opening_history"] = (
        "local_orders_without_opening_history"
    )


class Conflict(BaseModel):
    """
    Summarize the retained contradiction without exposing execution identities.
    """

    instrument_id: str
    source: Literal["observation", "costs", "private_trades", "private_state"]
    retained_stages: int
    fee_verified_at_ns: str | None
    fee_changes: int


class ConflictReview(Archive):
    """
    Limit the result to local execution conflicts in this journal.
    """

    conflict: Conflict | None


class Page(Archive):
    """
    Return matched row counts and a continuation offset within this observation.
    """

    matched: int
    offset: int
    next_offset: int | None


class Order(BaseModel):
    """
    Describe the latest retained broker observation of one native order.
    """

    order_alias: OrderAlias
    instrument_id: str
    side: str | None
    order_type: str
    time_in_force: str
    status: str
    quantity_units: str
    filled_units: str
    limit_price_native: str | None
    reduce_only: bool
    ts_accepted_ns: str
    ts_last_ns: str
    ts_init_ns: str


class OrderPage(Page):
    """
    Include the latest status of each selected local order.
    """

    open_only: bool
    orders: list[Order]


class Status(Archive):
    """
    Identify the selected observation without exposing broker or strategy identities.
    """

    order: Order


class Fill(BaseModel):
    """
    Preserve the native price, units and commission currency of a fill.
    """

    order_alias: OrderAlias
    fill_alias: OrderAlias
    instrument_id: str
    side: str
    quantity_units: str
    price_native: str
    commission: str
    currency: str
    ts_event_ns: str
    ts_init_ns: str


class FillPage(Page):
    """
    Report confirmed local fills with final commissions.
    """

    fills: list[Fill]


class Commission(BaseModel):
    """
    Aggregate final commissions for one currency on the selected page of fills.
    """

    currency: str
    amount: str
    fill_count: int


class CommissionPage(Page):
    """
    Report page subtotals without mixing currencies or including pre-journal history.
    """

    page_totals: list[Commission]


def _order_alias(source: "Source", row: OrderStatusReport | FillReport) -> str:
    if row.client_order_id is None:
        return source.order_alias(f"venue:{row.venue_order_id}")
    return source.order_alias(f"client:{row.client_order_id}")


def _order(source: "Source", row: OrderStatusReport) -> Order:
    return Order(
        order_alias=_order_alias(source, row),
        instrument_id=str(row.instrument_id),
        side=row.order_side.name if row.order_side is not None else None,
        order_type=row.order_type.name,
        time_in_force=row.time_in_force.name,
        status=row.order_status.name,
        quantity_units=format(row.quantity.as_decimal(), "f"),
        filled_units=format(row.filled_qty.as_decimal(), "f"),
        limit_price_native=format(row.price.as_decimal(), "f") if row.price is not None else None,
        reduce_only=row.reduce_only,
        ts_accepted_ns=str(row.ts_accepted),
        ts_last_ns=str(row.ts_last),
        ts_init_ns=str(row.ts_init),
    )


def _fill(source: "Source", row: FillReport) -> Fill:
    return Fill(
        fill_alias=source.order_alias(
            json.dumps(["fill", str(row.instrument_id), str(row.trade_id)]),
        ),
        order_alias=_order_alias(source, row),
        instrument_id=str(row.instrument_id),
        side=row.order_side.name,
        quantity_units=format(row.last_qty.as_decimal(), "f"),
        price_native=format(row.last_px.as_decimal(), "f"),
        commission=format(row.commission.as_decimal(), "f"),
        currency=row.commission.currency.code,
        ts_event_ns=str(row.ts_event),
        ts_init_ns=str(row.ts_init),
    )


def _page(account: str, source: "Source", total: int, offset: int, limit: int) -> Page:
    return Page(
        account=account,
        environment=source.environment,
        matched=total,
        offset=offset,
        next_offset=offset + limit if offset + limit < total else None,
    )


def _fees(rows: list[FillReport]) -> list[Commission]:
    totals: dict[str, Decimal] = {}
    counts: dict[str, int] = {}
    # A page has at most 100 signed native Money amounts with up to 128 raw bits.
    with localcontext(prec=50):
        for row in rows:
            currency = row.commission.currency.code
            totals[currency] = totals.get(currency, Decimal(0)) + row.commission.as_decimal()
            counts[currency] = counts.get(currency, 0) + 1
    return [
        Commission(currency=code, amount=format(totals[code], "f"), fill_count=counts[code])
        for code in sorted(totals)
    ]


def _selected(
    reader: TBankOrderJournal,
    source: "Source",
    order_alias: str | None,
) -> list[FillReport]:
    rows = reader.read_fill_reports()
    if order_alias is None:
        return rows
    return [row for row in rows if _order_alias(source, row) == order_alias]


def _conflict(reader: TBankOrderJournal) -> Conflict | None:
    row = reader.read_execution_conflict()
    if row is None:
        return None

    at = row.fee_verified_at_ns
    return Conflict.model_validate(
        {
            "instrument_id": str(row.instrument_id),
            "source": row.source,
            "retained_stages": row.retained_stages,
            "fee_verified_at_ns": None if at is None else str(at),
            "fee_changes": row.fee_changes,
        },
    )


def register_journal(
    server: FastMCP,
    sources: dict[str, "Source"],
    accounts: Callable[[], list[str]],
) -> None:
    """
    Register read-only tools for operator-configured order journals.
    """

    @server.tool(name="reconciliation.conflict", annotations=READ)
    async def conflict(account: Alias) -> ConflictReview:
        """
        Inspect a stopped journal for a retained execution conflict.

        Verified fee changes are proposals only. An empty result cannot establish broker
        agreement or authorize trading.

        """
        evidence = await read_journal(sources, accounts, account, _conflict)

        return ConflictReview(
            account=account,
            environment=sources[account].environment,
            conflict=evidence,
        )

    @server.tool(name="orders.list", annotations=READ)
    async def orders(
        account: Alias,
        *,
        open_only: bool = False,
        offset: Offset = 0,
        limit: Limit = 50,
    ) -> OrderPage:
        """
        List latest local order reports from a stopped journal in native report order.

        Price uses the instrument's native quotation. Timestamps are UTC nanoseconds.
        Open status describes the retained observation only. Use order_alias for
        details.

        """

        def query(reader: TBankOrderJournal) -> OrderPage:
            source = sources[account]
            rows = reader.read_order_status_reports(open_only=open_only)
            page = _page(account, source, len(rows), offset, limit)

            return OrderPage(
                **page.model_dump(),
                open_only=open_only,
                orders=[_order(source, row) for row in rows[offset : offset + limit]],
            )

        return await read_journal(sources, accounts, account, query)

    @server.tool(name="orders.status", annotations=READ)
    async def status(account: Alias, order_alias: OrderAlias) -> Status:
        """
        Retrieve a recorded order status by opaque alias without a broker refresh.
        """

        def query(reader: TBankOrderJournal) -> Status:
            source = sources[account]
            (row,) = (
                report
                for report in reader.read_order_status_reports()
                if _order_alias(source, report) == order_alias
            )

            return Status(
                account=account,
                environment=source.environment,
                order=_order(source, row),
            )

        return await read_journal(sources, accounts, account, query)

    @server.tool(name="orders.fills", annotations=READ)
    async def fills(
        account: Alias,
        order_alias: OrderAlias | None = None,
        offset: Offset = 0,
        limit: Limit = 50,
    ) -> FillPage:
        """
        List final local fills by execution time, optionally for one order alias.

        Prices use native quotations. Quantities use instrument units and timestamps UTC
        nanoseconds. An empty result cannot establish that the order exists.

        """

        def query(reader: TBankOrderJournal) -> FillPage:
            source = sources[account]
            rows = _selected(reader, source, order_alias)
            page = _page(account, source, len(rows), offset, limit)

            return FillPage(
                **page.model_dump(),
                fills=[_fill(source, row) for row in rows[offset : offset + limit]],
            )

        return await read_journal(sources, accounts, account, query)

    @server.tool(name="reports.commissions", annotations=READ)
    async def commissions(
        account: Alias,
        order_alias: OrderAlias | None = None,
        offset: Offset = 0,
        limit: Limit = 50,
    ) -> CommissionPage:
        """
        Sum final local commissions by currency on one page of orders.fills.

        Counts and offsets refer to fills. Follow next_offset for further pages. Missing
        final cost evidence fails the read. An empty page has no totals.

        """

        def query(reader: TBankOrderJournal) -> CommissionPage:
            rows = _selected(reader, sources[account], order_alias)
            page = _page(account, sources[account], len(rows), offset, limit)

            return CommissionPage(
                **page.model_dump(),
                page_totals=_fees(rows[offset : offset + limit]),
            )

        return await read_journal(sources, accounts, account, query)

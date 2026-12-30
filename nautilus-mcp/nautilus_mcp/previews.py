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
Expose read-only sandbox limit previews with server-owned credentials and inventory.
"""

import json
import time
from collections.abc import Callable
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.monitoring import Alias
from nautilus_mcp.snapshots import READ
from nautilus_mcp.snapshots import Uid
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import Money
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price


if TYPE_CHECKING:
    from nautilus_mcp.accounts import Source


Mode = Literal["funded", "estimate"]
Side = Literal["BUY", "SELL"]
PriceUnit = Literal["rub_per_unit", "clean_percent", "rub_per_quote_nominal"]

PRICE_UNITS: dict[str, PriceUnit] = {
    "bond": "clean_percent",
    "currency": "rub_per_quote_nominal",
    "fund": "rub_per_unit",
    "share": "rub_per_unit",
}

Limit = Annotated[str, Field(pattern=r"^(?:0|[1-9][0-9]{0,11})(?:\.[0-9]{1,9})?$")]
Lots = Annotated[int, Field(strict=True, ge=1, le=1_000_000)]
MAX_AGE_NS = 30_000_000_000


class LimitOrder(BaseModel, extra="forbid", strict=True):
    """
    Specify a sandbox DAY limit in whole lots using the configured instrument UID.
    """

    uid: Uid
    side: Side
    lots: Lots
    price: Limit


class Preview(BaseModel):
    """
    Return exact RUB amounts and the local request window without granting permission.
    """

    account: Alias
    uid: str
    instrument_id: str
    mode: Mode
    coverage_checked: bool
    side: Side
    lots: int
    max_lots: str | None
    price: str
    price_unit: PriceUnit
    principal_rub: str
    accrued_interest_rub: str | None
    commission_rub: str
    estimated_cash_movement_rub: str
    cash_direction: Literal["debit", "credit"]
    started_ns: str
    received_ns: str
    submitted: Literal[False] = False
    reserved: Literal[False] = False


def _rub(amount: Money) -> str:
    if amount.currency.code != "RUB":
        raise ValueError("Unexpected preview currency")
    return format(amount.as_decimal(), "f")


def _inventory(source: "Source") -> tuple[TBankInstrumentProvider, dict[str, str]]:
    manifests = []
    families = {}
    books = {}

    for manifest, terms in source.instruments:
        row = json.loads(manifest, parse_float=Decimal)
        families[row["mapping"]["uid"]] = row["family"]
        manifests.append(manifest)
        # Multiple listings can reference the same terms book. Preserve its
        # original JSON numbers through the native decimal parser.
        book = terms.strip()
        if not isinstance(json.loads(book, parse_float=Decimal), list):
            raise TypeError("Expected a terms array")

        if book[1:-1].strip():
            books[book] = book[1:-1]
    return TBankInstrumentProvider(manifests, "[" + ",".join(books.values()) + "]"), families


def _bond_provider(
    configured: TBankInstrumentProvider,
    snapshot: str,
) -> TBankInstrumentProvider:
    # Preserve the schedule digests from ISS discovery. Compare canonical native
    # selections so the snapshot cannot change the operator's scope or terms.
    restored = TBankInstrumentProvider.from_snapshot_json(snapshot)

    def scope(provider: TBankInstrumentProvider) -> tuple[list[dict], list[dict]]:
        selection = json.loads(provider.snapshot_json(), parse_float=Decimal)["selection"]
        return [entry["manifest"] for entry in selection["entries"]], selection["terms"]

    if scope(restored) != scope(configured):
        raise ValueError("Bond estimate snapshot conflicts with account inventory")
    return restored


async def _preview(
    source: "Source",
    inventory: tuple[TBankInstrumentProvider, dict[str, str]],
    account: str,
    order: LimitOrder,
    mode: Mode,
) -> Preview:
    provider, families = inventory
    uid, side, lots, price = order.uid, order.side, order.lots, order.price
    family = families[uid]
    if family not in {"share", "fund", "bond"} and not (family == "currency" and mode == "funded"):
        raise ValueError("Unsupported preview family")

    if family == "bond" and mode == "estimate" and source.bond_estimate_snapshot is not None:
        provider = _bond_provider(provider, source.bond_estimate_snapshot)
    key = provider.id_by_uid(uid)
    limit = Price.from_str(price)
    if limit.as_decimal() != Decimal(price) or limit.as_decimal() <= 0:
        raise ValueError("Invalid limit price")
    client = TBankHistoryClient("sandbox", source.token.get_secret_value(), 12)

    args = (
        provider,
        source.account.broker_account.get_secret_value(),
        key,
        OrderSide.BUY if side == "BUY" else OrderSide.SELL,
        lots,
        limit,
    )

    started = time.time_ns()

    if mode == "estimate":
        quote = await client.cash_order_price(*args, max_age_ns=MAX_AGE_NS)
        max_lots = None
    else:
        funded = (
            client.preview_delivery_order if family == "currency" else client.preview_cash_order
        )
        quote = await funded(*args, max_age_ns=MAX_AGE_NS)
        max_lots = str(quote.max_lots)
    received = time.time_ns()
    if quote.lots != lots or not 0 <= received - started <= MAX_AGE_NS:
        raise ValueError("Inconsistent preview")

    return Preview(
        account=account,
        uid=uid,
        instrument_id=str(key),
        mode=mode,
        coverage_checked=mode == "funded",
        side=side,
        lots=lots,
        max_lots=max_lots,
        price=price,
        price_unit=PRICE_UNITS[family],
        principal_rub=_rub(quote.principal),
        accrued_interest_rub=(
            _rub(quote.accrued_interest) if quote.accrued_interest is not None else None
        ),
        commission_rub=_rub(quote.commission),
        estimated_cash_movement_rub=_rub(quote.estimated_cash_movement),
        cash_direction="debit" if side == "BUY" else "credit",
        started_ns=str(started),
        received_ns=str(received),
    )


def register_previews(
    server: FastMCP,
    sources: dict[str, "Source"],
    accounts: Callable[[], list[str]],
) -> None:
    """
    Share the alias authorization, credentials and lock with sandbox observations.
    """
    inventories: dict[str, tuple[TBankInstrumentProvider, dict[str, str]]] = {}

    @server.tool(name="orders.preview", annotations=READ)
    async def preview(
        account: Alias,
        order: LimitOrder,
        mode: Mode = "funded",
    ) -> Preview:
        """
        Preview a sandbox DAY limit in whole lots. Never reserve or submit.

        Supply a catalog UID configured for the account. Use a decimal string in RUB per
        share or fund unit, clean percent for bonds, or RUB per quoted nominal for
        currencies and metals. Funded mode checks holdings or cash and capacity for
        shares, funds, bonds or deliverable currencies and metals. Estimate mode only
        prices securities and skips coverage and session checks.

        """
        if account not in accounts():
            raise ValueError("Unknown sandbox account")
        source = sources[account]
        if source.lock.locked():
            raise ValueError("Account observation in progress")

        async with source.lock:
            try:
                if account not in inventories:
                    inventories[account] = _inventory(source)
                return await _preview(
                    source,
                    inventories[account],
                    account,
                    order,
                    mode,
                )
            except (KeyError, OSError, TypeError, RuntimeError, ValueError, ArithmeticError):
                raise ValueError("Sandbox order preview unavailable or inconsistent") from None

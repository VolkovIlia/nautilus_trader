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
Serve native sandbox exchange prices and prospective schedules without account access.
"""

import asyncio
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Annotated

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field

from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.model import BarType


if TYPE_CHECKING:
    from nautilus_mcp.server import Catalog
    from nautilus_mcp.server import Reference


READ = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=True)
Uid = Annotated[str, Field(min_length=1, max_length=128)]


class LastPrice(BaseModel):
    """
    Preserve price in published quotation units, including bond percentages.
    """

    instrument_id: str
    uid: str
    price: str
    ts_event: str
    ts_init: str


class Session(BaseModel):
    """
    Retain the provider's interval type and RFC 3339 timestamps.
    """

    kind: str
    start: str
    end: str


class Day(BaseModel):
    """
    Describe one prospective exchange day.
    """

    date: str
    is_trading_day: bool
    intervals: list[Session]


class Schedule(BaseModel):
    """
    Preserve the publication's origin, digest and receipt time.
    """

    exchange: str
    uid: str
    sha256: str
    received_ns: str
    days: list[Day]


def sandbox_data(token_file: Path | None) -> TBankHistoryClient | None:
    """
    Load credentials locally only when broker data is enabled.
    """
    if token_file is None:
        return None
    return TBankHistoryClient("sandbox", token_file.read_text(encoding="utf-8").strip(), 12)


def _resolve(catalog: "Catalog", uid: str) -> "Reference":
    row = catalog.by_uid.get(uid)

    if (
        not row
        or not row.native_id
        or not row.native_id.endswith(".MOEX")
        or catalog.ids[row.native_id] != 1
    ):
        raise ValueError("Expected a unique MOEX listing")
    return row


def register_snapshots(
    server: FastMCP,
    catalog: "Catalog",
    client: TBankHistoryClient,
    lock: asyncio.Lock,
) -> None:
    """
    Resolve broker UIDs exclusively from the operator snapshot.
    """

    @server.tool(name="market.last_price", annotations=READ)
    async def last_price(uid: Uid) -> LastPrice:
        """
        Read a sandbox exchange price, possibly stale, with event and receipt UTC ns.
        """
        row = _resolve(catalog, uid)
        if not row.native_id or (
            not row.is_index and (not row.exact_native_grid or not row.broker_lot)
        ):
            raise ValueError("Invalid native grid")

        if lock.locked():
            raise ValueError("Broker data request in progress")
        async with lock:
            try:
                mapping = RussianBarMapping(
                    BarType.from_str(f"{row.native_id}-1-MINUTE-LAST-EXTERNAL"),
                    9,
                    0,
                    "1" if row.is_index else str(row.broker_lot),
                )

                price, event, received = await client.last_price(uid, mapping)
            except (OSError, ValueError, RuntimeError):
                raise ValueError("Exchange price unavailable") from None

        return LastPrice(
            instrument_id=row.native_id,
            uid=uid,
            price=str(price),
            ts_event=str(event),
            ts_init=str(received),
        )

    @server.tool(name="instruments.schedule", annotations=READ)
    async def schedule(uid: Uid, days: Annotated[int, Field(ge=2, le=7)] = 7) -> Schedule:
        """
        Read prospective sandbox exchange days from UTC today, including both endpoints.
        """
        row = _resolve(catalog, uid)
        if not row.exchange or row.exchange.upper() == "UNKNOWN":
            raise ValueError("Missing broker exchange code")

        if lock.locked():
            raise ValueError("Broker data request in progress")
        start = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
        end = start + timedelta(days=days - 1)
        async with lock:
            try:
                digest, received, records = await client.trading_schedule(row.exchange, start, end)
            except (OSError, ValueError, RuntimeError):
                raise ValueError("Exchange schedule unavailable") from None

        return Schedule(
            exchange=row.exchange.upper(),
            uid=uid,
            sha256=digest,
            received_ns=str(received),
            days=[
                Day(
                    date=date,
                    is_trading_day=trading,
                    intervals=[Session(kind=k, start=a, end=b) for k, a, b in windows],
                )
                for date, trading, windows in records
            ],
        )

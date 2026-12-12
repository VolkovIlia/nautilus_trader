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
Expose bounded, read-only native Parquet bar queries.
"""

import re
from pathlib import Path
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field

from nautilus_trader.model import NautilusDataType
from nautilus_trader.persistence import ParquetDataCatalog


Interval = Literal["1-MINUTE", "1-HOUR"]
Nanos = Annotated[str, Field(pattern=r"^[0-9]{1,19}$")]
READ = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False)
DAY_NS = 86400 * 10**9


class Candle(BaseModel):
    """
    Preserve native precision and both timestamps on JSON transports.
    """

    ts_event: str
    ts_init: str
    open: str
    high: str
    low: str
    close: str
    volume: str


def _series(identifiers: set[str], instrument_id: str, interval: Interval) -> str:
    if instrument_id not in identifiers or not re.fullmatch(r"[a-zA-Z0-9_-]+\.MOEX", instrument_id):
        raise ValueError("Unknown MOEX instrument")
    return f"{instrument_id}-{interval}-LAST-EXTERNAL"


def register_history(server: FastMCP, directory: Path, identifiers: set[str]) -> None:
    """
    Limit requests to known native MOEX IDs and a server-owned catalog.
    """
    if not directory.is_dir():
        raise ValueError("Missing Parquet directory")

    @server.tool(name="catalog.coverage", annotations=READ)
    def coverage(instrument_id: str, interval: Interval) -> list[tuple[str, str]]:
        """
        Return file intervals as UTC nanoseconds.

        Intervals may contain gaps.

        """
        identifier = _series(identifiers, instrument_id, interval)
        try:
            catalog = ParquetDataCatalog(str(directory))
            intervals = catalog.get_intervals(NautilusDataType.Bar, identifier)
        except (OSError, RuntimeError, ValueError):
            raise ValueError("Catalog metadata unavailable") from None
        return [(str(start), str(end)) for start, end in intervals]

    @server.tool(name="market.bars", annotations=READ)
    def bars(
        instrument_id: str,
        interval: Interval,
        start_ns: Nanos,
        end_ns: Nanos,
    ) -> list[Candle]:
        """
        Read one day or less by UTC ts_init in [start,end).

        Return decimal strings.

        """
        identifier = _series(identifiers, instrument_id, interval)
        start, end = int(start_ns), int(end_ns)
        if not 0 < end - start <= DAY_NS or end > 2**63 - 1:
            raise ValueError("Invalid history window")
        try:
            catalog = ParquetDataCatalog(str(directory))
            records = catalog.query_bars([identifier], start, end - 1)
        except (OSError, RuntimeError, ValueError):
            raise ValueError("Catalog query failed") from None

        if any(
            str(row.bar_type) != identifier or not start <= row.ts_init < end for row in records
        ):
            raise ValueError("Unexpected catalog result")

        if len({row.ts_event for row in records}) != len(records):
            raise ValueError("Conflicting or duplicate bar times")
        return [
            Candle(
                ts_event=str(row.ts_event),
                ts_init=str(row.ts_init),
                open=str(row.open),
                high=str(row.high),
                low=str(row.low),
                close=str(row.close),
                volume=str(row.volume),
            )
            for row in records
        ]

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
Read operator-pinned MOEX settlement pages without a broker connection.
"""

from pathlib import Path
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field
from pydantic import TypeAdapter

from nautilus_mcp.history import Nanos
from nautilus_mcp.market import ExchangeDate
from nautilus_mcp.market import OptionSettlement
from nautilus_mcp.market import Settlement
from nautilus_mcp.market import futures_rows
from nautilus_mcp.market import option_rows
from nautilus_mcp.snapshots import READ
from nautilus_trader.adapters.russian import MoexFuturesHistory
from nautilus_trader.adapters.russian import MoexOptionHistory


Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
Board = Literal["RFUD", "ROPD"]
Security = Annotated[str, Field(pattern=r"^[A-Za-z0-9._-]{1,128}$")]
MAX_ARCHIVE = 8 * 1024 * 1024 + 512
MAX_INDEX = 8 * 1024 * 1024


class Page(BaseModel, extra="forbid", frozen=True):
    """
    Pin an inclusive exchange request to a specific observation.
    """

    board: Board
    secid: Security
    start: ExchangeDate
    end: ExchangeDate
    archive_sha256: Digest


class Observation(Page):
    """
    Report the original download time and the digest of the ISS body.
    """

    received_ns: str
    source_sha256: Digest
    rows: list[Settlement] | list[OptionSettlement]


def _read(path: Path, limit: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("Expected a regular file")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)

    if len(data) > limit:
        raise ValueError("Oversized settlement archive")
    return data


def _restore(directory: Path, page: Page) -> Observation:
    data = _read(directory / f"{page.archive_sha256}.issday", MAX_ARCHIVE)
    args = (data, page.archive_sha256, page.secid, page.start, page.end)
    if page.board == "RFUD":
        futures = MoexFuturesHistory.from_archive(*args)

        return Observation(
            **page.model_dump(),
            received_ns=str(futures.received_ns),
            source_sha256=futures.source_sha256,
            rows=futures_rows(futures),
        )
    options = MoexOptionHistory.from_archive(*args)

    return Observation(
        **page.model_dump(),
        received_ns=str(options.received_ns),
        source_sha256=options.source_sha256,
        rows=option_rows(options),
    )


def register_settlements(server: FastMCP, manifest: Path) -> None:
    """
    Freeze the operator index at startup and verify original bytes on every read.
    """
    pages = TypeAdapter(list[Page]).validate_json(_read(manifest, MAX_INDEX))
    index = {page.archive_sha256: page for page in pages}
    if len(index) != len(pages):
        raise ValueError("Duplicate settlement archive")

    @server.tool(name="catalog.settlements", annotations=READ)
    def settlements(
        board: Board | None = None,
        secid: Security | None = None,
        offset: Annotated[int, Field(strict=True, ge=0)] = 0,
    ) -> list[Page]:
        """
        List up to 100 indexed ISS requests in manifest order, including empty windows.

        Dates are inclusive Moscow dates. Verify individual pages with
        derivatives.settlements.

        """
        return [
            page
            for page in pages
            if (board is None or board == page.board) and (secid is None or secid == page.secid)
        ][offset : offset + 100]

    @server.tool(name="derivatives.settlements", annotations=READ)
    def observation(archive_sha256: Digest, as_of_ns: Nanos | None = None) -> Observation:
        """
        Restore an RFUD or ROPD page by digest from catalog.settlements.

        Supply as_of_ns to exclude pages downloaded after a UTC replay cutoff. RFUD swap
        values are signed amounts. Check historical specifications and contract identity
        before replay. The exchange date does not imply publication time.

        """
        try:
            result = _restore(manifest.parent, index[archive_sha256])
        except (KeyError, OSError, ValueError, RuntimeError):
            raise ValueError("Settlement page unavailable or inconsistent") from None

        if as_of_ns is not None and int(result.received_ns) > int(as_of_ns):
            raise ValueError("Settlement page received after replay cutoff")
        return result

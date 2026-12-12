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
Serve an immutable native catalog audit through the MCP Python SDK.
"""

import argparse
import hashlib
import json
import tomllib
from collections import Counter
from pathlib import Path
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.history import register_history
from nautilus_trader import __version__


MATRIX = tomllib.loads(Path(__file__).with_name("acceptance.toml").read_text())
READ = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False)
Identifier = Annotated[str, Field(min_length=1, max_length=256)]
Key = Literal["uid", "figi", "native_id", "ticker"]


class Instrument(BaseModel, frozen=True, strict=True):
    """
    Represent native catalog facts without broker credentials.
    """

    family: str
    uid: Identifier
    figi: str | None
    ticker: str
    board: str
    native_id: str | None
    broker_lot: int | None
    broker_tick: str | None
    api_trade_available: bool | None
    exact_native_grid: bool


class Resolution(BaseModel):
    """
    Explain a unique result or a failed resolution.
    """

    status: Literal["resolved", "unknown", "ambiguous", "invalid_grid"]
    instrument: Instrument | None = None


class Quality(BaseModel):
    """
    Summarize one immutable audit snapshot.
    """

    rows: int
    exact_native_grid: int
    families: dict[str, int]
    sha256: str


class Catalog:
    """
    Load one server-selected catalog generation and reject duplicate UIDs.
    """

    def __init__(self, path: Path) -> None:
        """
        Read a native grid audit.
        """
        data = path.read_bytes()
        rows = [Instrument.model_validate_json(line) for line in data.splitlines()]
        if not rows or len({row.uid for row in rows}) != len(rows):
            raise ValueError("Empty catalog or duplicate UID")
        self.rows = tuple(sorted(rows, key=lambda row: row.uid))
        self.ids = Counter(row.native_id for row in rows)

        self.quality = Quality(
            rows=len(rows),
            exact_native_grid=sum(row.exact_native_grid for row in rows),
            families=dict(Counter(row.family for row in rows)),
            sha256=hashlib.sha256(data).hexdigest(),
        )

    def matches(self, key: Key, value: str, board: str | None) -> list[Instrument]:
        """
        Find exact matches, retaining all boards when no board is supplied.
        """
        return [
            row
            for row in self.rows
            if getattr(row, key) == value and (board is None or row.board == board)
        ]


def register(server: FastMCP, catalog: Catalog, parquet: Path | None = None) -> None:
    """
    Register the read surface shared by both transports.
    """
    available = MATRIX["mcp"]["read"].copy()

    if parquet is not None:
        register_history(
            server,
            parquet,
            {
                r.native_id
                for r in catalog.rows
                if r.native_id and r.exact_native_grid and catalog.ids[r.native_id] == 1
            },
        )
        available.extend(MATRIX["mcp"]["parquet"])
    _register_instruments(server, catalog)

    @server.tool(name="system.version", annotations=READ)
    def version() -> dict[str, str]:
        """
        Return the installed Nautilus version and exact reference snapshot digest.
        """
        return {"nautilus": __version__, "catalog_sha256": catalog.quality.sha256}

    @server.tool(name="system.capabilities", annotations=READ)
    def capabilities() -> dict[str, list[str]]:
        """
        List available operations and uncovered workflow targets.

        No trading is enabled.

        """
        targets = {
            f"{group}.{action}"
            for group, actions in MATRIX["workflow"].items()
            for action in actions
        }
        return {"read": available, "missing": sorted(targets.difference(available))}

    @server.tool(name="catalog.quality", annotations=READ)
    def quality() -> Quality:
        """
        Count rows and exact native price and quantity grids by capture.
        """
        return catalog.quality

    @server.resource("nautilus://acceptance/matrix", mime_type="application/json")
    def matrix() -> str:
        """
        Read baseline implementation evidence and outstanding acceptance targets.
        """
        return json.dumps(MATRIX)

    @server.prompt()
    def review_instrument(uid: str) -> str:
        """
        Prepare a read-only identity review.
        """
        return f"Resolve UID {json.dumps(uid)} and report board, lot, tick and ambiguity."


def _register_instruments(server: FastMCP, catalog: Catalog) -> None:
    @server.tool(name="instruments.search", annotations=READ)
    def search(
        key: Key,
        value: Identifier,
        board: Identifier | None = None,
        offset: Annotated[int, Field(ge=0)] = 0,
        limit: Annotated[int, Field(ge=1, le=100)] = 25,
    ) -> list[Instrument]:
        """
        Find exact matches ordered by UID.

        Lot is in units and tick is a decimal quote string.

        """
        return catalog.matches(key, value, board)[offset : offset + limit]

    @server.tool(name="instruments.resolve", annotations=READ)
    def resolve(key: Key, value: Identifier, board: Identifier | None = None) -> Resolution:
        """
        Resolve only a unique, reversible instrument with an exact native grid.
        """
        matches = catalog.matches(key, value, board)
        if not matches:
            return Resolution(status="unknown")
        row = matches[0]
        if len(matches) != 1 or (row.native_id and catalog.ids[row.native_id] != 1):
            return Resolution(status="ambiguous")

        if not row.native_id or not row.exact_native_grid:
            return Resolution(status="invalid_grid")
        return Resolution(status="resolved", instrument=row)


def main() -> None:
    """
    Start a local read-only server.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("catalog", type=Path)
    parser.add_argument("--parquet", type=Path)
    args = parser.parse_args()
    server = FastMCP("nautilus-mcp")
    register(server, Catalog(args.catalog), args.parquet)
    server.run(transport="stdio")


if __name__ == "__main__":
    main()

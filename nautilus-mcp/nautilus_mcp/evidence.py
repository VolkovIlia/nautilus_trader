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
Produce a scoped workflow report from operator-reviewed acceptance records.
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Literal

from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field

from nautilus_mcp.server import MATRIX
from nautilus_mcp.server import Catalog


FAMILIES = {
    "Shares": {"share"},
    "Etfs": {"fund"},
    "Bonds": {"bond"},
    "Currencies": {"currency", "metal"},
    "Futures": {"future"},
    "Options": {"option"},
    "StructuredNotes": {"structured_note"},
    "Dfas": {"dfa"},
    "Indicatives": {"indicative"},
}


class Evidence(BaseModel):
    """
    Bind one reviewed result to a redacted local artifact.
    """

    model_config = ConfigDict(extra="forbid", strict=True)
    status: str
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class Scope(BaseModel):
    """
    Keep environment, account alias and catalog generation separate.
    """

    model_config = ConfigDict(extra="forbid", strict=True)
    account_alias: str = Field(pattern=r"^[a-zA-Z][a-zA-Z0-9_-]{0,63}$")
    environment: Literal["production", "sandbox"]
    instrument_class: str
    uid: str
    board: str
    native_id: str
    catalog_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    build_sha: str = Field(pattern=r"^[a-f0-9]{40}$")
    results: dict[str, Evidence]

    def report(self, catalog: Catalog, directory: Path) -> dict:
        """
        Check evidence integrity and list every uncovered operation for this scope.
        """
        if catalog.quality.sha256 != self.catalog_sha256:
            raise ValueError("Wrong catalog generation")
        rows = catalog.matches("uid", self.uid, self.board)

        if (
            len(rows) != 1
            or rows[0].native_id != self.native_id
            or catalog.ids[self.native_id] != 1
        ):
            raise ValueError("Missing or ambiguous instrument identity")

        if self.instrument_class not in FAMILIES[rows[0].family]:
            raise ValueError("Instrument class conflicts with catalog family")
        operations = {
            f"{group}.{action}"
            for group, actions in MATRIX["workflow"].items()
            for action in actions
        }

        if self.results.keys() - operations:
            raise ValueError("Unknown workflow operation")

        for operation, evidence in self.results.items():
            status = evidence.status
            if status not in MATRIX["statuses"] or (
                status.endswith("_verified") and status != f"{self.environment}_verified"
            ):
                raise ValueError("Status conflicts with scope")

            if (
                status.endswith("_verified")
                and operation.startswith("orders.")
                and not rows[0].exact_native_grid
            ):
                raise ValueError("Execution evidence requires an exact native grid")
            path = directory / evidence.sha256
            if path.is_symlink() or not path.is_file() or not path.stat().st_size:
                raise ValueError("Missing evidence")
            with path.open("rb") as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != evidence.sha256:
                    raise ValueError("Evidence digest mismatch")

        verified = {
            name
            for name, result in self.results.items()
            if result.status == f"{self.environment}_verified"
        }
        events = set(MATRIX["production_events"].get(self.instrument_class, ()))
        events.difference_update(
            name for name, result in self.results.items() if result.status == "production_verified"
        )

        return {
            **self.model_dump(),
            "unverified": sorted(operations - verified),
            "unconfirmed_production_events": sorted(events),
            "missing": sorted(operations - self.results.keys()),
            "pending": sorted(
                name
                for name, result in self.results.items()
                if result.status == "pending_external_event"
            ),
        }


def main() -> None:
    """
    Verify one scoped manifest against its local evidence archive.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("catalog", type=Path)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("artifacts", type=Path)
    args = parser.parse_args()
    scope = Scope.model_validate_json(args.manifest.read_bytes())
    report = scope.report(Catalog(args.catalog), args.artifacts)
    sys.stdout.write(json.dumps(report, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()

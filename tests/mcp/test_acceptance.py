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
Check public adapter exports and the native operation inventory.
"""

import re
import tomllib
from pathlib import Path

from nautilus_trader.adapters import russian


HERE = Path(__file__).resolve().parents[2]
MATRIX = tomllib.loads(
    (HERE / "nautilus-mcp" / "nautilus_mcp" / "acceptance.toml").read_text(encoding="utf-8"),
)
SOURCE = HERE / "crates" / "adapters" / "russian" / "src"


def test_public_surface() -> None:
    """
    Compare the matrix with installed exports and declared workflow operations.
    """
    assert sorted(MATRIX["python_exports"]) == sorted(russian.__all__)
    for name in russian.__all__:
        assert hasattr(russian, name)
    targets = [
        f"{group}.{action}" for group, actions in MATRIX["workflow"].items() for action in actions
    ]
    assert len(set(targets)) == len(targets)
    assert set(MATRIX["native"]) | set(MATRIX["pending"]) <= set(targets)
    tools = [name for group in MATRIX["mcp"].values() for name in group]
    assert len(set(tools)) == len(tools)
    assert set(tools) == set(targets)
    assert set(MATRIX["simulation"]["tools"]) <= set(MATRIX["mcp"]["read"])
    assert set(MATRIX["production_events"]) <= set(MATRIX["classes"])
    assert set().union(*MATRIX["production_events"].values()) == set(MATRIX["pending"])


def test_native_inventory() -> None:
    """
    Detect unmapped adapter RPCs and stale native symbols.
    """
    sources = "\n".join(
        path.read_text(encoding="utf-8").partition("#[cfg(test)]")[0]
        for path in SOURCE.rglob("*.rs")
    )
    methods = set()

    for entry, *rpcs in MATRIX["native"].values():
        for symbol in entry.split("."):
            assert re.search(rf"\b{symbol}\b", sources), symbol

        for rpc in rpcs:
            assert re.search(rf'["/]{rpc}"', sources), rpc
        methods.update(rpcs)
    policy = sources.split("fn request_policy(", 1)[1].split("\n}", 1)[0]
    reads = set(re.findall(r'"([A-Z]\w+)"', policy))
    assert {name for name in reads if not name.endswith("Service")} <= methods
    assert set(re.findall(r'Service/(\w+)"', sources)) <= methods

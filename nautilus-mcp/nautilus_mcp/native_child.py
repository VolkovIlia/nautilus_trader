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
Private entrypoint for the disposable, networkless container.
"""

import hashlib
import json
import os
import runpy
import sys
import traceback
from importlib.util import find_spec
from pathlib import Path


def _add_project(root: Path, expected: dict[str, str]) -> None:
    project = root / "project"
    modules = list(project.iterdir())
    if {module.name for module in modules} != set(expected):
        raise ValueError("Unexpected strategy module set")

    for module in modules:
        if (
            module.is_symlink()
            or not module.is_file()
            or module.suffix != ".py"
            or hashlib.sha256(module.read_bytes()).hexdigest() != expected[module.name]
        ):
            raise ValueError(f"Strategy module checksum mismatch: {module.name}")

        if find_spec(module.stem) is not None:
            raise ValueError(f"Module conflicts with runtime: {module.name}")
    sys.path.append(str(project))


def main() -> None:
    """
    Reserve stdout for the paper readiness line and one bounded JSON reply.
    """
    output = os.fdopen(os.dup(1), "w", encoding="utf-8")
    os.dup2(2, 1)
    root = Path("/input")
    sys.path.insert(0, str(root))
    try:
        from nautilus_mcp.native_run import execute  # noqa: PLC0415 - Container path only

        params = json.loads((root / "request.json").read_bytes())
        _add_project(root, params.pop("module_hashes"))
        script = root / "analysis.py"
        if script.is_file():
            from nautilus_trader.persistence import ParquetDataCatalog  # noqa: PLC0415 - Container only

            analyze = runpy.run_path(str(script))["analyze"]
            catalog = ParquetDataCatalog(str(root / "catalog"))
            if (root / "feed").is_file():
                from nautilus_mcp.paper_limits import PAPER_READY  # noqa: PLC0415 - Paper only

                def ready() -> None:
                    output.write(PAPER_READY)
                    output.flush()

                result = analyze(catalog, params["data"], ready=ready)
            else:
                result = analyze(catalog, params["data"])
        else:
            result = execute(catalog=root / "catalog" if params["data"] else None, **params)
        reply = json.dumps(result, allow_nan=False)
    except BaseException:  # noqa: BLE001 - Report user code failures including SystemExit
        reply = json.dumps(
            {"metrics": {}, "artifacts": {}, "error": traceback.format_exc(limit=-30)[-16384:]},
        )
    with output:
        output.write(reply)


if __name__ == "__main__":
    main()

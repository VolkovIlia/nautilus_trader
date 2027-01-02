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
Retain point-in-time T-Bank sandbox margin observations in native instrument files.
"""

import hashlib
import json
import shutil
import time
from decimal import Decimal
from pathlib import Path

from nautilus_mcp.paper_limits import MARGIN_AGE_NS
from nautilus_mcp.paper_limits import MARGIN_KEY
from nautilus_mcp.paper_limits import margin_deadline
from nautilus_trader.model import FuturesContract
from nautilus_trader.persistence import ParquetDataCatalog


_RECEIPT = "nautilus.recorded_margin.v1"


def _observation(item: FuturesContract, row: dict, captured: int) -> dict:
    if not 0 < item.ts_event <= item.ts_init <= captured or not (
        item.activation_ns <= item.ts_init < item.expiration_ns
    ):
        raise ValueError("Invalid broker margin clocks")
    spec = (item.info or {}).get(MARGIN_KEY)

    if (
        not isinstance(spec, dict)
        or spec.get("instrument") != str(item.id)
        or spec.get("currency") != "RUB"
        or str(item.currency) != "RUB"
        or spec.get("lot_size") != str(item.lot_size)
        or not str(item.id).endswith("-SPBFUT.MOEX")
    ):
        raise ValueError("Invalid broker margin identity")

    for side in ("buy", "sell"):
        raw = spec.get(side)
        if not isinstance(raw, str) or not Decimal(raw).is_finite() or Decimal(raw) <= 0:
            raise ValueError("Invalid directional margin")

    return {
        "captured_ns": str(captured),
        "received_ns": str(item.ts_init),
        "valid_through_ns": str(margin_deadline(row)),
        "sha256": _digest(row, captured),
        "buy_rub": spec["buy"],
        "sell_rub": spec["sell"],
        "lot_size": spec["lot_size"],
    }


def _digest(row: dict, captured: int) -> str:
    payload = json.dumps([row, captured], sort_keys=True, allow_nan=False).encode()
    return hashlib.sha256(payload).hexdigest()


def record_margin(root: Path, state: dict, item: FuturesContract) -> None:
    """
    Preserve each distinct native refresh separately from replay listings.
    """
    if not (item.info or {}).get(MARGIN_KEY):
        return

    captured = time.time_ns()
    row = item.to_dict()
    if _RECEIPT in row["info"]:
        raise ValueError("Instrument already contains a margin receipt")
    observation = _observation(item, row, captured)
    key = str(item.id)
    observations = state.setdefault("margin_observations", {})
    previous = observations.get(key)
    if previous:
        last = int(previous["received_ns"])
        if item.ts_init == last and previous["sha256"] == _digest(
            row,
            int(previous["captured_ns"]),
        ):
            return

        if item.ts_init <= last or captured < int(previous["captured_ns"]):
            raise ValueError("Conflicting broker margin observations")

    if shutil.disk_usage(root).free < 2 * 1024**3:
        raise RuntimeError("Low disk space")
    row["info"][_RECEIPT] = {k: observation[k] for k in ("captured_ns", "sha256")}
    directory = root / "margin"
    if directory.is_symlink():
        raise ValueError("Invalid margin directory")
    directory.mkdir(mode=0o700, exist_ok=True)
    catalog = ParquetDataCatalog(str(directory))
    catalog.write_instruments([FuturesContract.from_dict(row)])
    observations[key] = {**observation, "count": previous["count"] + 1 if previous else 1}


def margin_at(root: Path, keys: list[str], at: int) -> dict:
    """
    Resolve the last receipt known for each leg without carrying stale rates forward.
    """
    if not 0 < at <= time.time_ns():
        raise ValueError("Expected a past margin observation time")
    requested = [key for key in keys if key.endswith("-SPBFUT.MOEX")]
    directory = root / "margin"
    if directory.is_symlink():
        raise ValueError("Invalid margin directory")
    result = {}

    if requested and directory.is_dir():
        catalog = ParquetDataCatalog(str(directory))
        rows = catalog.instruments(requested, start=max(1, at - MARGIN_AGE_NS), end=at)
        for item in sorted(rows, key=lambda x: x.ts_init):
            key = str(item.id)
            if not isinstance(item, FuturesContract) or key not in requested:
                raise ValueError("Unexpected recorded instrument")
            row = item.to_dict()
            receipt = row["info"].pop(_RECEIPT)
            captured = int(receipt["captured_ns"])
            observation = _observation(item, row, captured)
            if receipt["sha256"] != observation["sha256"]:
                raise ValueError("Invalid broker margin receipt")

            if captured > at:
                continue

            if key in result and int(result[key]["received_ns"]) == item.ts_init:
                raise ValueError("Ambiguous broker margin history")
            result[key] = observation
    available = {key: row for key, row in result.items() if at <= int(row["valid_through_ns"])}

    return {
        "source": "tbank_sandbox_initial_margin_per_lot",
        "as_of_ns": str(at),
        "contracts": available,
        "unavailable": sorted(set(requested) - available.keys()),
    }

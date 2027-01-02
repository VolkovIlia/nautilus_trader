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
from nautilus_mcp.paper_limits import MARGIN_DEADLINE
from nautilus_mcp.paper_limits import MARGIN_KEY
from nautilus_mcp.paper_limits import margin_deadline
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import NautilusInstrumentType
from nautilus_trader.persistence import ParquetDataCatalog


MARGIN_RECEIPT = "nautilus.recorded_margin.v1"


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
    if MARGIN_RECEIPT in row["info"]:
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
    row["info"][MARGIN_RECEIPT] = {k: observation[k] for k in ("captured_ns", "sha256")}
    directory = root / "margin"
    if directory.is_symlink():
        raise ValueError("Invalid margin directory")
    directory.mkdir(mode=0o700, exist_ok=True)
    catalog = ParquetDataCatalog(str(directory))
    catalog.write_instruments([FuturesContract.from_dict(row)])
    chain = previous["history_sha256"] if previous else ""

    observations[key] = {
        **observation,
        "count": previous["count"] + 1 if previous else 1,
        "history_sha256": _extend(chain, observation["sha256"]),
    }


def _extend(chain: str, receipt: str) -> str:
    return hashlib.sha256((chain + receipt).encode()).hexdigest()


def _verified(item: FuturesContract) -> tuple[dict, dict]:
    row = item.to_dict()
    receipt = row["info"].pop(MARGIN_RECEIPT)
    observation = _observation(item, row, int(receipt["captured_ns"]))
    if receipt["sha256"] != observation["sha256"]:
        raise ValueError("Invalid broker margin receipt")
    return row, observation


def _versions(directory: Path, key: str, last: dict) -> list[FuturesContract]:
    catalog = ParquetDataCatalog(str(directory))
    rows = catalog.instruments([key], end=int(last["received_ns"]))
    chain = ""
    versions: list[FuturesContract] = []

    for item in sorted(rows, key=lambda x: x.ts_init):
        if not isinstance(item, FuturesContract) or str(item.id) != key:
            raise ValueError("Unexpected recorded instrument")
        row, observation = _verified(item)
        captured = int(observation["captured_ns"])
        if versions and captured <= versions[-1].ts_init:
            raise ValueError("Ambiguous margin publication time")
        chain = _extend(chain, observation["sha256"])
        row["ts_init"] = captured
        deadline = int(observation["valid_through_ns"])
        provider = row["info"].get(MARGIN_DEADLINE)
        if provider is not None and provider != deadline:
            observation["provider_deadline_ns"] = str(provider)
        row["info"][MARGIN_DEADLINE] = deadline
        row["info"][MARGIN_RECEIPT] = observation
        versions.append(FuturesContract.from_dict(row))

    if not versions or len(versions) != last["count"] or chain != last["history_sha256"]:
        raise ValueError("Margin history differs from checkpoint")
    return versions


def publish_margins(root: Path, output: Path, observations: dict) -> list[tuple[Path, Path]]:
    """
    Replace the temporary snapshot seed with verified native versions at receipt time.
    """
    directory = root / "margin"
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("Missing margin history")
    result = []
    catalog = ParquetDataCatalog(str(output))

    for key, last in observations.items():
        versions = _versions(directory, key, last)
        kind = getattr(NautilusInstrumentType, type(versions[0]).__name__)
        (old,) = catalog.query_files(kind, [key])
        (seed,) = catalog.instruments([key])
        receipt = versions[0].info[MARGIN_RECEIPT]
        if _digest(seed.to_dict(), versions[0].ts_init) != receipt["sha256"]:
            raise ValueError("Margin seed differs from recorded contract")
        (output / old).unlink()
        (new,) = catalog.write_instruments(versions)
        result.append((Path(old), Path(new)))
    return result


def _check_published_receipt(item: FuturesContract) -> None:
    # Undo the two publication edits before verifying the original observation.
    row = item.to_dict()
    info = row["info"]
    receipt = info.pop(MARGIN_RECEIPT)

    row["ts_init"] = int(receipt["received_ns"])
    deadline = info[MARGIN_DEADLINE]
    if type(deadline) is not int or deadline != int(receipt["valid_through_ns"]):
        raise ValueError("Invalid published deadline")

    provider = None

    if "provider_deadline_ns" in receipt:
        provider = int(receipt["provider_deadline_ns"])
        if provider <= deadline:
            raise ValueError("Invalid provider deadline")
        info[MARGIN_DEADLINE] = provider
    elif _digest(row, item.ts_init) != receipt["sha256"]:
        # The recorder also adds a deadline to contracts published without one.
        del info[MARGIN_DEADLINE]
    original = FuturesContract.from_dict(row)
    expected = _observation(original, row, item.ts_init)
    if provider is not None:
        expected["provider_deadline_ns"] = str(provider)

    if receipt != expected:
        raise ValueError("Mismatched observation")


def check_versions(definitions: list, start: int, end: int, warnings: list[str]) -> None:
    """
    Reject unrelated versions and report intervals without admission evidence.
    """
    seed = definitions[0]
    through = start - 1
    gap = False
    previous = 0
    previous_receipt = 0

    for item in definitions:
        if not isinstance(item, FuturesContract) or not (item.info or {}).get(MARGIN_RECEIPT):
            raise ValueError(f"Expected one instrument definition for {seed.id}")
        try:
            _check_published_receipt(item)
        except (KeyError, TypeError, ValueError, OverflowError) as e:
            raise ValueError("Invalid published margin receipt") from e

        received = int(item.info[MARGIN_RECEIPT]["received_ns"])
        if received <= previous_receipt:
            raise ValueError("Nonmonotonic broker margin receipts")
        previous_receipt = received

        if item.ts_init <= previous or any(
            getattr(item, field) != getattr(seed, field)
            for field in (
                "id",
                "currency",
                "multiplier",
                "price_increment",
                "lot_size",
                "activation_ns",
                "expiration_ns",
                "size_precision",
                "price_precision",
            )
        ):
            raise ValueError("Inconsistent recorded margin versions")
        previous = item.ts_init
        if item.ts_init <= end:
            gap |= item.ts_init > start and item.ts_init > through + 1
            through = item.info[MARGIN_DEADLINE]

    warnings.append(f"{seed.id}: T-Bank sandbox per-lot margin at recording receipt times.")
    if gap or through < end:
        warnings.append(f"{seed.id}: margin coverage gap. New exposure may be denied.")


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
            _, observation = _verified(item)
            captured = int(observation["captured_ns"])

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

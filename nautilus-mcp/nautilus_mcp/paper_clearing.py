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
Bind authenticated Plaza II clearing exports to the existing paper wallet.
"""

import json
import re
import time
from decimal import Decimal
from pathlib import Path

from nautilus_mcp.moex_archive import read_archive
from nautilus_trader.adapters.russian import MoexHistoryClient


def _archive(directory: Path, digest: str, suffix: str) -> bytes:
    if not isinstance(digest, str) or not re.fullmatch("[a-f0-9]{64}", digest):
        raise ValueError("Invalid clearing digest")
    return read_archive(directory / f"{digest}.{suffix}", 64 * 1024)


def _payment(
    directory: Path,
    proof: dict,
    binding: dict,
    row: dict,
    received: int,
) -> dict:
    key = binding["secid"]
    if (directory / f"{key}.json").exists():
        raise ValueError("Competing paper fixing sources")
    digest = proof["rfud"][key]
    day = proof["bindings"]["trade_date"]
    raw = _archive(directory, digest, "issobs")
    at, price, swap = MoexHistoryClient.read_futures_observation(raw, digest, key, day)

    if (
        at > received
        or price is None
        or swap is None
        or Decimal(price) != Decimal(row["settl_price"])
        or Decimal(swap) != Decimal(row["swap_rate"])
    ):
        raise ValueError("Unconfirmed RFUD clearing values")

    return {
        "rfud_sha256": digest,
        "rfud_received_ns": str(at),
        "units_per_contract": binding["contract"]["perpetual"]["units_per_contract"],
    }


def confirmed_panel(directory: Path, panel: dict) -> dict:
    """
    Decode one trusted projection.

    Preserve the economic cutoff and the later receipt.

    """
    if set(panel) != {"forts_clr_repl", "terms"} or not isinstance(panel["terms"], list):
        raise ValueError("Invalid clearing envelope")
    proof = panel["forts_clr_repl"]
    if set(proof) != {"archive_sha256", "bindings", "cutoff_ns", "rfud"}:
        raise ValueError("Invalid clearing publication")
    digest = proof["archive_sha256"]
    raw = _archive(directory, digest, "clr")
    bindings = proof["bindings"]
    session = json.loads(
        MoexHistoryClient.read_futures_clearing(
            raw,
            digest,
            json.dumps(bindings, allow_nan=False),
            time.time_ns(),
        ),
    )
    source = json.loads(raw)
    event = source["sys_events"]
    cutoff = proof["cutoff_ns"]
    if type(cutoff) is not int or not 0 < cutoff <= event["server_time_ns"] <= session["at"]:
        raise ValueError("Invalid position cutoff")
    rates = {row["isin_id"]: row for row in source["fut_sess_settl"]}
    payments = {}

    for mark, contract in zip(session["marks"], bindings["instruments"], strict=True):
        fixing = mark.pop("perpetual", None)
        if fixing is None:
            continue

        if fixing["dividend_kopecks"]:
            raise ValueError("Dividend adjustment requires daily carry")
        key = contract["secid"]
        payments[key] = _payment(
            directory,
            proof,
            contract,
            rates[contract["isin_id"]],
            session["at"],
        )
        payments[key]["funding"] = fixing

    if set(payments) != set(proof["rfud"]):
        raise ValueError("Mismatched perpetual coverage")

    return {
        "session": session,
        "terms": panel["terms"],
        "confirmation": {
            "cutoff_ns": str(cutoff),
            "event_id": str(event["event_id"]),
            "server_time_ns": str(event["server_time_ns"]),
            "archive_sha256": digest,
            "payments": list(payments.values()),
        },
    }

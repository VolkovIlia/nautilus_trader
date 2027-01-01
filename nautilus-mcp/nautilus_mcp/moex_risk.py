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
Read dated NCC derivatives risk tiers from MOEX ISS.
"""

import hashlib
import json
from collections.abc import Iterator
from datetime import date
from datetime import datetime
from decimal import ROUND_CEILING
from decimal import Decimal
from http import HTTPStatus
from http.client import HTTPSConnection
from typing import Literal
from zoneinfo import ZoneInfo


_LIMIT = 4 * 1024**2
RiskCategory = Literal["L", "M", "H", "E"]


def _page(raw: bytes, endpoint: str, offset: int) -> tuple[dict, int]:
    data = json.loads(raw, parse_float=Decimal)
    block = data[endpoint]
    if len(set(block["columns"])) != len(block["columns"]):
        raise ValueError("Duplicate NCC columns")
    cursor = data.get(f"{endpoint}.cursor")
    count = len(block["data"])
    if cursor is None and not offset:
        return block, count

    if not cursor or len(cursor["data"]) != 1:
        raise ValueError("Missing NCC cursor")
    meta = dict(zip(cursor["columns"], cursor["data"][0], strict=True))
    total = meta["TOTAL"]
    if meta["INDEX"] != offset or not offset + count <= total or (not count and total):
        raise ValueError("Invalid NCC page range")
    return block, total


def _rows(pages: bytes | list[bytes], endpoint: str) -> Iterator[tuple[dict, bytes]]:
    offset = 0
    expected = None

    for raw in [pages] if isinstance(pages, bytes) else pages:
        block, total = _page(raw, endpoint, offset)
        if expected is not None and (total != expected or offset == expected):
            raise ValueError("Inconsistent NCC cursor")
        expected = total

        for values in block["data"]:
            yield dict(zip(block["columns"], values, strict=True)), raw
        offset += len(block["data"])

    if offset != expected:
        raise ValueError("Incomplete NCC history")


def risk_tiers(
    raw: bytes | list[bytes],
    day: str,
    assets: set[str],
    *,
    as_of_ns: int | None = None,
    category: RiskCategory | None = None,
) -> dict[str, dict]:
    """
    Return exact rates for explicitly mapped assets, without inferring broker margin.
    """
    results: dict[str, dict] = {}
    seen: set[tuple[str, int]] = set()

    for row, page in _rows(raw, "rclimits" if category else "limits"):
        asset = row["assetcode"]
        if asset not in assets or row.get("level") != category:
            continue

        if row["tradedate"] != day:
            raise ValueError("Ambiguous NCC asset or trade date")
        stamp = datetime.strptime(row["updatetime"], "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=ZoneInfo("Europe/Moscow"),
        )

        published = int(stamp.timestamp()) * 10**9
        if as_of_ns is not None and published > as_of_ns:
            continue

        if (asset, published) in seen or (as_of_ns is None and asset in results):
            raise ValueError("Ambiguous NCC asset or trade date")
        seen.add((asset, published))
        if asset in results and results[asset]["updated_at"] > stamp.isoformat():
            continue
        results[asset] = _tier(row, stamp, page)
    return results


def _tier(row: dict, stamp: datetime, raw: bytes) -> dict:
    rates = [Decimal(str(row[f"mr{i}"])) for i in (1, 2, 3)]
    limits = [Decimal(str(row[f"lk{i}"])) for i in (1, 2)]

    if not (
        all(x.is_finite() for x in rates + limits)
        and 0 < rates[0] <= rates[1] <= rates[2]
        and 0 < limits[0] <= limits[1]
    ):
        raise ValueError("Invalid NCC tiers")

    return {
        "asset_code": row["assetcode"],
        "category": row.get("level"),
        "trade_date": row["tradedate"],
        "updated_at": stamp.isoformat(),
        "rates": list(map(str, rates)),
        "limits": list(map(str, limits)),
        "source_sha256": hashlib.sha256(raw).hexdigest(),
    }


def standalone_margin(tier: dict, reference_rub: Decimal, effective_ns: int) -> str:
    """
    Model one standalone lot below LK1 using a known RUB notional and MR1.

    The caller supplies point-in-time notional. This scenario omits broker add-ons,
    concentration, directional adjustments and portfolio offsets.

    """
    updated = datetime.fromisoformat(tier["updated_at"])
    if updated.tzinfo is None or int(updated.timestamp()) * 10**9 > effective_ns:
        raise ValueError("Risk rate unavailable at the requested time")

    if not 0 < reference_rub <= Decimal(tier["limits"][0]):
        raise ValueError("Expected first-tier positive notional")
    amount = reference_rub * Decimal(tier["rates"][0])
    return str(amount.quantize(Decimal("0.01"), rounding=ROUND_CEILING))


def fetch_risk_tiers(
    day: str,
    assets: set[str],
    *,
    category: RiskCategory | None = None,
) -> dict[str, dict]:
    """
    Read one completed trading date from the ISS risk service.
    """
    day = date.fromisoformat(day).isoformat()
    cutoff = datetime.fromisoformat(day + "T08:45:00").replace(tzinfo=ZoneInfo("Europe/Moscow"))
    endpoint = "rclimits" if category else "limits"
    pages = []
    offset = 0

    for _ in range(8):
        connection = HTTPSConnection("iss.moex.com", timeout=12)
        try:
            url = f"/iss/rms/engines/futures/objects/{endpoint}.json?date={day}&iss.meta=off"
            connection.request("GET", url + (f"&start={offset}" if offset else ""))
            response = connection.getresponse()
            raw = response.read(_LIMIT + 1)
            if response.status != HTTPStatus.OK or len(raw) > _LIMIT:
                raise ValueError("Invalid NCC risk response")
        finally:
            connection.close()
        block, total = _page(raw, endpoint, offset)
        pages.append(raw)
        offset += len(block["data"])
        if offset == total:
            return risk_tiers(
                pages,
                day,
                assets,
                as_of_ns=int(cutoff.timestamp()) * 10**9,
                category=category,
            )
    raise ValueError("NCC history exceeds the page limit")

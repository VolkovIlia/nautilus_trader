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
from datetime import date
from datetime import datetime
from decimal import ROUND_CEILING
from decimal import Decimal
from http import HTTPStatus
from http.client import HTTPSConnection
from zoneinfo import ZoneInfo


_LIMIT = 4 * 1024**2


def risk_tiers(raw: bytes, day: str, assets: set[str]) -> dict[str, dict]:
    """
    Return exact rates for explicitly mapped assets, without inferring broker margin.
    """
    block = json.loads(raw, parse_float=Decimal)["limits"]
    if len(set(block["columns"])) != len(block["columns"]):
        raise ValueError("Duplicate NCC columns")
    results = {}

    for values in block["data"]:
        row = dict(zip(block["columns"], values, strict=True))
        asset = row["assetcode"]
        if asset not in assets:
            continue

        if asset in results or row["tradedate"] != day:
            raise ValueError("Ambiguous NCC asset or trade date")
        rates = [Decimal(str(row[f"mr{i}"])) for i in (1, 2, 3)]
        limits = [Decimal(str(row[f"lk{i}"])) for i in (1, 2)]

        if not (
            all(x.is_finite() for x in rates + limits)
            and 0 < rates[0] <= rates[1] <= rates[2]
            and 0 < limits[0] <= limits[1]
        ):
            raise ValueError("Invalid NCC tiers")
        stamp = datetime.strptime(row["updatetime"], "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=ZoneInfo("Europe/Moscow"),
        )

        results[asset] = {
            "asset_code": asset,
            "trade_date": day,
            "updated_at": stamp.isoformat(),
            "rates": list(map(str, rates)),
            "limits": list(map(str, limits)),
            "source_sha256": hashlib.sha256(raw).hexdigest(),
        }
    return results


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


def fetch_risk_tiers(day: str, assets: set[str]) -> dict[str, dict]:
    """
    Read one completed trading date from the ISS risk service.
    """
    day = date.fromisoformat(day).isoformat()
    connection = HTTPSConnection("iss.moex.com", timeout=12)
    try:
        connection.request(
            "GET",
            f"/iss/rms/engines/futures/objects/limits.json?date={day}&iss.meta=off",
        )
        response = connection.getresponse()
        raw = response.read(_LIMIT + 1)
        if response.status != HTTPStatus.OK or len(raw) > _LIMIT:
            raise ValueError("Invalid NCC risk response")
        return risk_tiers(raw, day, assets)
    finally:
        connection.close()

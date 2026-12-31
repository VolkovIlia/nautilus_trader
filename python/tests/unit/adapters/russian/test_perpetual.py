# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Check the public conversion of MOEX unit publications to clearing inputs.
"""

import json
from datetime import datetime

import pytest

from nautilus_trader.adapters.russian import MoexFuturesHistory


SPEC = {
    "secid": "IMOEXF",
    "from": "2025-01-01",
    "till": "2025-01-31",
    "units_per_contract": 10,
    "midpoint": "reject",
    "available_at": "2024-12-01T10:00:00Z",
    "source_sha256": "a" * 64,
}


@pytest.mark.parametrize(
    ("day", "funding", "dividend", "expected"),
    [
        ("2025-01-09", "3.0269", "0", (3027, 0)),
        ("2025-01-10", "3.0048", "7.86", (3005, 7860)),
        ("2025-01-13", "2.962", "0", (2962, 0)),
    ],
)
def test_perpetual_settlement_publication(
    day: str,
    funding: str,
    dividend: str,
    expected: tuple[int, int],
) -> None:
    """
    Map published unit amounts to the IMOEXF example across the Moscow date boundary.
    """
    at = int(datetime.fromisoformat(f"{day}T21:15:00+00:00").timestamp()) * 1_000_000_000

    fixing = {
        "secid": "IMOEXF",
        "trade_date": day,
        "available_at": at - 1,
        "source_sha256": "b" * 64,
        "funding_rub": funding,
        "dividend_rub": dividend,
    }

    convert = MoexFuturesHistory.perpetual_settlement_json
    result = json.loads(convert(json.dumps(SPEC), json.dumps(fixing), at))
    assert result["instrument"] == "IMOEXF-SPBFUT.MOEX"
    assert result["at"] == at
    assert result["available_at"] == at - 1
    assert (result["funding_kopecks"], result["dividend_kopecks"]) == expected

    for override, reason in [
        ({"funding_rub": 1.25}, "expected a string"),
        ({"dividend_rub": None}, "expected a string"),
        ({"available_at": at + 1}, "outside clearing window"),
        ({"funding_rub": "0.0005"}, "ambiguous half-kopeck"),
        ({"trade_date": "2025-01-01"}, "outside clearing window"),
        ({"secid": "USDRUBF"}, "missing dated perpetual"),
    ]:
        with pytest.raises(ValueError, match=reason):
            convert(json.dumps(SPEC), json.dumps(fixing | override), at)

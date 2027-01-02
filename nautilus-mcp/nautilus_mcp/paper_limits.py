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
Shared fee and freshness constraints for virtual execution.
"""

from decimal import Decimal
from typing import Annotated

from pydantic import Field

from nautilus_trader.model import OrderBookDepth
from nautilus_trader.model import QuoteTick


# A single fixed line on the existing bounded response pipe. No path or command
# is taken from the child. The worker owns both endpoints of the input link.
PAPER_READY = "NAUTILUS-PAPER-READY-1\n"
MARGIN_AGE_NS = 120_000_000_000
MARGIN_DEADLINE = "nautilus.futures_margin_valid_through_ns.v1"
MARGIN_KEY = "nautilus.futures_margin_per_lot.v1"
PAPER_FEE = Decimal("0.0005")
MAX_AGE_NS = 5_000_000_000


# A recording can last a day. Reserve the existing ten-second startup buffer.
PaperSeconds = Annotated[int, Field(strict=True, ge=10, le=86_390)]
ExitUnits = Annotated[int, Field(strict=True, ge=1, le=100_000_000)]


def margin_deadline(row: dict) -> int:
    """
    Limit per-lot observations by receipt age, expiry and any stricter provider bound.
    """
    info = row.get("info") or {}
    deadline = min(row["ts_init"] + MARGIN_AGE_NS, row["expiration_ns"] - 1)

    if MARGIN_DEADLINE in info:
        bound = info[MARGIN_DEADLINE]
        if type(bound) is not int or bound < 0:
            raise ValueError("Invalid collateral deadline")
        deadline = min(deadline, bound)
    return deadline


def matches_exit_lot(units: int | None, lot: str | None, available: Decimal) -> bool:
    """
    Require a known lot for an explicit reduction and never round the request.
    """
    if units is None:
        return True

    if lot is None:
        return False

    step = Decimal(lot)
    return 0 < units <= available and step > 0 and units % step == 0


def best_quote(row: OrderBookDepth) -> QuoteTick | None:
    """
    Return a two-sided, uncrossed quote at the exact snapshot timestamps.
    """
    bids, asks = row.bids, row.asks
    if not bids or not asks or bids[0].side is None or asks[0].side is None:
        return None
    bid, ask = bids[0], asks[0]

    if (
        bid.price.as_decimal() < ask.price.as_decimal()
        and bid.size.as_decimal() > 0
        and ask.size.as_decimal() > 0
    ):
        return QuoteTick(
            row.instrument_id,
            bid.price,
            ask.price,
            bid.size,
            ask.size,
            row.ts_event,
            row.ts_init,
        )
    return None

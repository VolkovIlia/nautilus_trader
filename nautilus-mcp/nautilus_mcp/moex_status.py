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
Bind observed or explicitly reconstructed MOEX status events to a bar revision.
"""

from datetime import datetime
from datetime import time
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.history import Nanos
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import MarketStatusAction
from nautilus_trader.persistence import ParquetDataCatalog


_MOSCOW = ZoneInfo("Europe/Moscow")
_SECOND = 10**9
_WEEKDAYS = 5
SCHEDULE = "Modeled MOEX main session https://www.moex.com/n95317?nt=107"


class StatusEvent(BaseModel, extra="forbid"):
    """
    Supply an archived exchange event and its receipt timestamp.
    """

    instrument_id: str = Field(max_length=128)
    action: Literal["TRADING", "HALT", "PAUSE", "SUSPEND", "CLOSE"]
    ts_event: Nanos
    ts_init: Nanos
    source_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class StatusPanel(BaseModel, extra="forbid"):
    """
    Choose archived transitions or a reconstruction for one main session.
    """

    model: Literal["archive", "moex_main_20260323"]
    events: list[StatusEvent] = Field(default_factory=list, max_length=5000)


def _opening(start: int, end: int) -> int:
    # The published schedule changed on 23 March. Do not extrapolate across
    # overnight boundaries, weekends or additional trading sessions.
    first = datetime.fromtimestamp(start // _SECOND, _MOSCOW)
    last = datetime.fromtimestamp(end // _SECOND, _MOSCOW)

    if (
        first.date().isoformat() < "2026-03-23"
        or first.date() != last.date()
        or first.weekday() >= _WEEKDAYS
        or first.time() < time(10)
        or last.time() >= time(19)
    ):
        raise ValueError("Expected one weekday MOEX main session from 2026-03-23, 10:00-19:00 MSK")
    return int(first.replace(hour=10, minute=0, second=0).timestamp()) * _SECOND


def write_statuses(root: Path, panel: StatusPanel, ids: set[str], start: int, end: int) -> None:
    """
    Require a known initial state and ordered receipts for every selected leg.
    """
    if not all(key.endswith("-SPBFUT.MOEX") for key in ids):
        raise ValueError("Expected MOEX futures for the status panel")
    source = ParquetDataCatalog(str(root))
    events: dict[str, list[InstrumentStatus]] = {key: [] for key in ids}

    if panel.model == "moex_main_20260323":
        if panel.events:
            raise ValueError("Cannot combine archived and modeled statuses")
        opened = _opening(start, end)

        for key in ids:
            events[key].append(
                InstrumentStatus(
                    InstrumentId.from_str(key),
                    MarketStatusAction.TRADING,
                    opened,
                    start,
                    reason=SCHEDULE,
                    is_trading=True,
                ),
            )
    else:
        for item in panel.events:
            key = item.instrument_id
            at = int(item.ts_init)
            published = int(item.ts_event)

            if (
                key not in ids
                or not start <= at <= end
                or published > at
                or (
                    events[key]
                    and (events[key][-1].ts_init >= at or events[key][-1].ts_event > published)
                )
            ):
                raise ValueError("Unexpected or out-of-order archived status")
            events[key].append(
                InstrumentStatus(
                    InstrumentId.from_str(key),
                    getattr(MarketStatusAction, item.action),
                    published,
                    at,
                    reason="Archive " + item.source_sha256,
                    is_trading=item.action == "TRADING",
                ),
            )

    for key, rows in events.items():
        if not rows or rows[0].ts_init != start:
            raise ValueError(f"{key}: supply initial status at the first selected receipt")
        source.write_instrument_statuses(rows)

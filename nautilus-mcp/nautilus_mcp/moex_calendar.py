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
Bind an operator's dated MOEX publications to the native mixed strategy route.
"""

import hashlib
import json
import re
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel
from pydantic import Field

from nautilus_trader.adapters.russian import MoexFuturesHistory
from nautilus_trader.model import FuturesContract
from nautilus_trader.persistence import ParquetDataCatalog


_MAX_BYTES = 16 * 1024**2
_NANOS = Decimal(10**9)


class Calendar(BaseModel, extra="forbid", strict=True):
    """
    Describe sourced terms and clearing events, without orders or positions.
    """

    schema_version: Literal["moex-futures/v1"]
    open_ns: int = Field(gt=0)
    market_end_ns: int | None = Field(default=None, gt=0)
    source_revision: str | None = Field(default=None, pattern="^[a-f0-9]{64}$")
    bar_interval: Literal["1-MINUTE", "1-HOUR"] = "1-MINUTE"
    modeled_book: Literal["bar_envelope"] | None = None
    quote_interval_secs: int | None = Field(default=None, ge=1, le=3600)
    observed_l3_end_ns: int | None = Field(default=None, gt=0)
    assumptions: str | None = Field(default=None, min_length=1, max_length=1024)
    instruments: list[dict] = Field(min_length=1, max_length=128)
    terms: list[dict] = Field(min_length=1)
    fees: list[dict] = Field(min_length=1)
    day_sessions: list[dict] = Field(default_factory=list)
    rfud_timing: Literal["point_in_time", "retrospective"] = "point_in_time"
    rfud: list[dict] = Field(default_factory=list, max_length=512)
    cash_expiries: list[dict] = Field(default_factory=list)
    perpetuals: list[str] = Field(default_factory=list)
    clearing: list[dict] = Field(min_length=1)
    samples: list[dict] = Field(min_length=1)
    max_mark_age_ns: int = Field(ge=0)


def load_calendar(root: Path, digest: str) -> Calendar:
    """
    Read only a content-addressed regular file inside the selected catalog.
    """
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("Invalid calendar digest")
    path = root.resolve() / "moex" / f"{digest}.json"
    if path.resolve() != path or not path.is_file() or path.stat().st_size > _MAX_BYTES:
        raise ValueError("Missing or invalid MOEX calendar")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("MOEX calendar checksum mismatch")
    calendar = Calendar.model_validate_json(raw)
    if calendar.rfud_timing == "retrospective" and not calendar.rfud:
        raise ValueError("Retrospective RFUD verification requires archived pages")

    if calendar.observed_l3_end_ns is not None and (
        not calendar.assumptions
        or not calendar.open_ns
        < calendar.observed_l3_end_ns
        < (calendar.market_end_ns or calendar.samples[-1]["at"])
    ):
        raise ValueError("Expected a disclosed modeled tail after observed L3")
    return calendar


def _payment(raw: dict, at: int, instrument: str) -> dict:
    if set(raw) != {"specification", "fixing"}:
        raise ValueError("Expected dated specification and final perpetual fixing")
    settlement = json.loads(
        MoexFuturesHistory.perpetual_settlement_json(
            json.dumps(raw["specification"]),
            json.dumps(raw["fixing"]),
            at,
        ),
    )

    if settlement["instrument"] != instrument:
        raise ValueError("Perpetual fixing belongs to another instrument")
    return settlement


def _inventory(calendar: Calendar, ids: set[str]) -> set[str]:
    perpetuals = set(calendar.perpetuals)
    if not perpetuals <= ids or len(perpetuals) != len(calendar.perpetuals):
        raise ValueError("Invalid perpetual inventory")
    return perpetuals


def _intraday_dates(calendar: Calendar) -> dict[int, str]:
    dates = {}
    final = None

    for session in reversed(calendar.clearing):
        at = session["at"]
        day = datetime.fromtimestamp(at // 10**9, ZoneInfo("Europe/Moscow")).date().isoformat()
        if "variation_only_for" not in session:
            final = day
            continue

        if session["variation_only_for"] != day or final != day:
            raise ValueError("Intraday variation requires a later final clearing that Moscow day")
        dates[at] = day
    return dates


def _variation_only(mark: dict, at: int) -> dict:
    # Native schedules require evidence for every perpetual mark, even without cash carry.
    if "perpetual" in mark:
        raise ValueError("Intraday variation cannot also settle funding or dividends")

    return {
        "instrument": mark["instrument"],
        "at": at,
        "available_at": mark["available_at"],
        "source_sha256": mark["source_sha256"],
        "variation_only": True,
        "funding_kopecks": 0,
        "dividend_kopecks": 0,
    }


def _final_payment(mark: dict, at: int, pending: str | None, seen: set) -> None:
    instrument = mark["instrument"]
    if not mark.get("perpetual"):
        raise ValueError("Missing final perpetual payment")
    raw = mark["perpetual"]
    identity = (instrument, raw["fixing"]["trade_date"])
    if pending and identity[1] != pending:
        raise ValueError("Intraday and final fixing dates differ")

    if identity in seen:
        raise ValueError("Duplicate daily perpetual payment")
    seen.add(identity)
    mark["perpetual"] = _payment(raw, at, instrument)


def _clearing(calendar: Calendar, ids: set[str], end: int) -> list[dict]:
    perpetuals = _inventory(calendar, ids)
    intraday = _intraday_dates(calendar)
    pending = None
    previous = calendar.open_ns
    seen = set()

    for session in calendar.clearing:
        at = session["at"]
        if not previous < at <= end:
            raise ValueError("Expected increasing in-range clearing times")
        previous = at
        instruments = set()
        pending = intraday.get(at, pending)

        for mark in session["marks"]:
            instrument = mark["instrument"]
            if instrument not in ids or instrument in instruments or mark["available_at"] > at:
                raise ValueError("Invalid or late clearing mark")
            instruments.add(instrument)
            if instrument in perpetuals:
                if at in intraday:
                    mark["perpetual"] = _variation_only(mark, at)
                    continue
                _final_payment(mark, at, pending, seen)
            elif "perpetual" in mark:
                raise ValueError("Unexpected perpetual payment")

        if not perpetuals <= instruments:
            raise ValueError("Incomplete perpetual clearing coverage")

        if at not in intraday:
            pending = None
    return calendar.clearing


def _validate_market_inputs(calendar: Calendar, data: dict, ids: set[str]) -> None:
    kinds = {"deltas"}

    if calendar.quote_interval_secs is not None:
        if calendar.modeled_book or calendar.observed_l3_end_ns:
            raise ValueError("Sampled L3 quotes require an observed order log throughout replay")
        kinds.add("quotes")

    if calendar.modeled_book:
        if not calendar.assumptions or calendar.observed_l3_end_ns or not calendar.source_revision:
            raise ValueError("Disclose the fully modeled order book")

        if any(
            row["kind"] == "bars" and row.get("interval") != calendar.bar_interval
            for row in data["series"]
        ):
            raise ValueError("Unexpected interval for bar envelope")
        kinds.update({"bars", "status"})

    if any(
        {row["kind"] for row in data["series"] if row["instrument_id"] == key} != kinds
        for key in ids
    ):
        raise ValueError("MOEX clearing requires catalog L3 deltas and matching calendar inputs")


def prepare_calendar(
    path: Path,
    data: dict,
    *,
    balance: str,
    liquidate: bool,
) -> tuple[dict, list[FuturesContract], int]:
    """
    Resolve final payments using native RFUD conversion before engine admission.
    """
    digest = data["moex_calendar"]
    calendar = load_calendar(path, digest)
    ids = {row["instrument_id"] for row in data["series"]}
    start, end = int(data["start_ns"]), int(data["end_ns"])

    if calendar.market_end_ns is not None:
        final = calendar.samples[-1]["at"]
        first = min((row["at"] for row in calendar.clearing if row["at"] > end), default=end)

        if (
            calendar.market_end_ns != end
            or not end < final == calendar.clearing[-1]["at"]
            or any(fee["max_age_ns"] >= first - end for fee in calendar.fees)
        ):
            raise ValueError("Invalid post-market clearing boundary or stale book limit")
        end = final
    source = ParquetDataCatalog(str(path))
    definitions = source.instruments(sorted(ids))
    contracts = [c for c in definitions if isinstance(c, FuturesContract)]

    if (
        len(contracts) != len(ids)
        or {str(c.id) for c in contracts} != ids
        or any(
            c.ts_init > calendar.open_ns or c.activation_ns > calendar.open_ns for c in contracts
        )
    ):
        raise ValueError("Expected futures contracts known at the opening boundary")

    _validate_market_inputs(calendar, data, ids)

    if (
        not calendar.open_ns < start
        or calendar.samples[-1]["at"] != end
        or {row["instrument"] for row in calendar.instruments} != ids
        or any(set(row["treatment"]) != {"futures"} for row in calendar.instruments)
        or {row["instrument"] for row in calendar.fees} != ids
        or {row["instrument"] for row in calendar.terms} != ids
    ):
        raise ValueError("Calendar does not match the requested futures window")

    if {str(c.id): c.expiration_ns for c in contracts if c.expiration_ns <= end} != {
        row["instrument"]: row["at"] for row in calendar.cash_expiries
    }:
        raise ValueError("Cash expiry coverage differs from native expiration")

    if not {session["at"] for session in calendar.clearing} <= {
        sample["at"] for sample in calendar.samples
    }:
        raise ValueError("Expected financial samples at each clearing")
    actions = [{"enable_margin_control": {"at": calendar.open_ns + 1, "liquidate": liquidate}}]
    actions.extend({"enable_catalog_match": fee} for fee in calendar.fees)
    actions.extend({"day_session": session} for session in calendar.day_sessions)
    actions.extend({"cash_expiry": expiry} for expiry in calendar.cash_expiries)

    historical = {
        "schema": "nautilus-historical-mixed-replay/v1",
        "venue": "MOEX",
        "dataset": digest,
        "opening_cash_nanos": str(int(Decimal(balance.split(maxsplit=1)[0]) * _NANOS)),
        "terms": calendar.terms,
        "actions": actions,
        "samples": calendar.samples,
        "max_mark_age_ns": calendar.max_mark_age_ns,
        "clearing": _clearing(calendar, ids, end),
    }

    replay = {
        "schema": "nautilus-mixed-strategy-replay/v1",
        "instruments": calendar.instruments,
        "historical": historical,
    }

    return replay, contracts, calendar.open_ns

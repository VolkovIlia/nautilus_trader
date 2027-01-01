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
Expose reconciled bond interest and principal schedules.
"""

import asyncio
import json
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import date
from datetime import timedelta
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel

from nautilus_mcp.market import _instrument_ids
from nautilus_mcp.snapshots import READ
from nautilus_mcp.snapshots import Uid
from nautilus_mcp.snapshots import _resolve
from nautilus_trader.adapters.russian import MoexBondBoard
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import InstrumentId


if TYPE_CHECKING:
    from nautilus_mcp.server import Catalog
    from nautilus_mcp.server import Reference


TIMEOUT_SECONDS = 30
MAX_AGE_NS = TIMEOUT_SECONDS * 1_000_000_000
Basis = Literal["moscow_day", "settlement"]


class AccrualSources(BaseModel):
    """
    Distinguish the undated broker reference from settlement observations.
    """

    uid: str
    instrument_id: str
    settlement: str
    reference_rub: str
    calendar_rub: str
    iss_rub: str
    sources_agree: bool
    next_day: str | None = None
    next_day_rub: str | None = None
    reference_matches_next_day: bool | None = None
    available_at_ns: str
    authorizes_trading: Literal[False] = False


class Accrual(BaseModel):
    """
    Return exact RUB nanounits per bond and UTC observation timestamps in nanoseconds.
    """

    uid: str
    instrument_id: str
    basis: Basis
    accrual_date: str
    nominal_per_bond_nanos: str
    accrued_per_bond_nanos: str
    currency: Literal["RUB"]
    lot_size: int
    reference_at_ns: str
    available_at_ns: str
    effective_at_ns: str
    source_sha256: str


class PrincipalInterval(BaseModel):
    """
    Preserve the verified face amount in RUB per bond over a half-open interval.
    """

    effective_from_ns: str
    effective_to_ns: str
    nominal_per_bond_rub: str
    source_sha256: str


class Amortization(Accrual):
    """
    Show principal through settlement without assuming a cash entitlement.
    """

    intervals: list[PrincipalInterval]


class Redemption(BaseModel):
    """
    Distinguish the final scheduled repayment from face value at settlement.
    """

    settlement: Accrual
    event_date: str
    scheduled_payment_date: str
    reference_maturity_date: str
    scheduled_per_bond_nanos: str
    currency: Literal["RUB"]
    cash_receipt_verified: Literal[False] = False


def _reconcile(
    row: "Reference",
    provider: TBankInstrumentProvider,
    key: InstrumentId,
    snapshot: str,
    board: MoexBondBoard | None,
) -> tuple[Accrual, list[PrincipalInterval], Redemption | None]:
    evidence = json.loads(snapshot)
    if evidence["environment"] != "Sandbox":
        raise ValueError("Unexpected environment")

    # Native consideration at par for one unit gives the dated principal and
    # accrued interest separately. No market price is inferred or returned.
    bond, quote = provider.bond_mark(key, snapshot, Decimal(100), board=board)
    mark = json.loads(quote)
    now = time.time_ns()
    spec = row.specification

    if (
        bond.id != key
        or (row.figi is not None and provider.figi(key) != row.figi)
        or (spec is not None and spec.isin is not None and bond.isin != spec.isin)
        or (
            spec is not None
            and spec.position_uid is not None
            and provider.position_uid(key) != spec.position_uid
        )
        or not row.broker_lot
        or bond.lot_size != row.broker_lot
        or not row.broker_tick
        or bond.price_increment.as_decimal() != Decimal(row.broker_tick)
        or str(bond.nominal_currency) != "RUB"
        or str(bond.quote_currency) != "RUB"
        or not 0 <= now - evidence["started_at"] <= MAX_AGE_NS
        or mark["available_at"] > now
        or (board is not None and not 0 <= now - board.received_ns <= MAX_AGE_NS)
    ):
        raise ValueError("Inconsistent bond observation")

    terms = provider.bond_terms_json
    intervals = []

    if board is not None:
        if board.settlement_nominal(key)[0]:
            terms = board.indexed_terms_json(key)
        elif schedule := board.amortization_terms_json(key):
            terms = schedule
            intervals = [
                PrincipalInterval(
                    effective_from_ns=str(term["effective_from"]),
                    effective_to_ns=str(term["effective_to"]),
                    nominal_per_bond_rub=term["money"]["quotation"]["CleanPercent"]["nominal"],
                    source_sha256=term["source_sha256"],
                )
                for term in json.loads(schedule)
            ]

    nominal, accrued, _ = bond.consideration_nanos(terms, quote, Decimal(1))

    observation = Accrual(
        uid=row.uid,
        instrument_id=str(key),
        basis="settlement" if board is not None else "moscow_day",
        accrual_date=evidence["calendar"]["accruedInterests"][0]["date"][:10],
        nominal_per_bond_nanos=str(nominal),
        accrued_per_bond_nanos=str(accrued),
        currency="RUB",
        lot_size=row.broker_lot,
        reference_at_ns=str(bond.ts_init),
        available_at_ns=str(mark["available_at"]),
        effective_at_ns=str(mark["settlement_at"]),
        source_sha256=mark["accrual_source_sha256"],
    )

    # Only settlement bond_mark with an ISS amortization schedule verifies
    # GetBondEvents against principal. It checks either one delayed redemption
    # or the entire ordered schedule, with the final repayment always last.
    redemption = None

    if intervals and evidence.get("redemption"):
        event = evidence["redemption"]["events"][-1]
        money = event["payOneBond"]
        amount = int(money.get("units") or 0) * 1_000_000_000 + int(money.get("nano", 0))

        redemption = Redemption(
            settlement=observation,
            event_date=event["eventDate"][:10],
            scheduled_payment_date=event["payDate"][:10],
            reference_maturity_date=evidence["reference"]["instrument"]["maturityDate"][:10],
            scheduled_per_bond_nanos=str(amount),
            currency="RUB",
        )

    return observation, intervals, redemption


def _resolve_bond(catalog: "Catalog", uid: str) -> tuple["Reference", str]:
    row = _resolve(catalog, uid)

    if (
        row.family != "Bonds"
        or not row.exact_native_grid
        or row.broker_lot is None
        or row.broker_lot <= 0
        or not row.broker_tick
        or row.native_id != f"{row.ticker}-{row.board}.MOEX"
    ):
        raise ValueError("Expected a unique bond with a native grid")

    return row, row.native_id


async def _read_sources(
    client: TBankHistoryClient,
    row: "Reference",
    native_id: str,
    *,
    include_next_day: bool,
) -> AccrualSources:
    key = InstrumentId.from_str(native_id)
    board = await MoexHistoryClient(12).bond_board(row.board, instrument_ids=[key])
    broker = client.with_direct_lookups()
    next_day = None
    next_day_rub = None
    matches_next_day = None

    if include_next_day:
        result = await broker.compare_bond_accrual(board, key, include_next_day=True)
        next_day = result["next_day"]
        next_day_rub = result["next_day_rub"]
        expected = date.fromisoformat(result["settlement"]) + timedelta(days=1)
        if next_day != expected.isoformat() or not 0 <= Decimal(next_day_rub) < Decimal("Infinity"):
            raise ValueError("Invalid next calendar observation")
        matches_next_day = Decimal(next_day_rub) == Decimal(result["reference_rub"])
    else:
        result = await broker.compare_bond_accrual(board, key)

    if (
        result["uid"] != row.uid
        or result["instrument_id"] != native_id
        or int(result["lot"]) != row.broker_lot
        or not row.broker_tick
        or Decimal(result["tick"]) != Decimal(row.broker_tick)
        or not 0 <= time.time_ns() - int(result["available_at_ns"]) <= MAX_AGE_NS
    ):
        raise ValueError("Bond reference changed")

    return AccrualSources(
        uid=row.uid,
        instrument_id=native_id,
        settlement=result["settlement"],
        reference_rub=result["reference_rub"],
        calendar_rub=result["calendar_rub"],
        iss_rub=result["iss_rub"],
        next_day=next_day,
        next_day_rub=next_day_rub,
        reference_matches_next_day=matches_next_day,
        sources_agree=(
            Decimal(result["reference_rub"])
            == Decimal(result["calendar_rub"])
            == Decimal(result["iss_rub"])
        ),
        available_at_ns=result["available_at_ns"],
    )


def register_accrual(
    server: FastMCP,
    catalog: "Catalog",
    client: TBankHistoryClient,
    lock: asyncio.Lock,
) -> None:
    """
    Enable bounded sandbox reads for single operator-selected RUB bonds.
    """

    @server.tool(name="corporate_actions.redemption", annotations=READ)
    async def redemption(uid: Uid) -> Redemption:
        """
        Read a sandbox RUB bond's final repayment schedule verified against ISS.

        The amount is in nanorubles per bond. The event, scheduled payment and reference
        maturity may differ. No account receipt or entitlement is verified.

        """
        _, _, confirmed = await observe(uid, "settlement")
        if confirmed is None:
            raise ValueError("No verified final repayment event for this bond")
        return confirmed

    @server.tool(name="corporate_actions.amortization", annotations=READ)
    async def amortization(uid: Uid) -> Amortization:
        """
        Read RUB principal intervals through ISS settlement for one sandbox bond.

        End timestamps are exclusive. Cash receipts require separate evidence.

        """
        observation, intervals, _ = await observe(uid, "settlement")

        if not intervals:
            raise ValueError("No verified amortization intervals for this bond")
        return Amortization(**observation.model_dump(), intervals=intervals)

    @server.tool(name="instruments.accrual_sources", annotations=READ)
    async def accrual_sources(uid: Uid, *, include_next_day: bool = False) -> AccrualSources:
        """
        Compare RUB interest per bond from T-Bank and ISS, including conflicts.

        The broker reference is undated. Set include_next_day to also compare the
        calendar day after ISS settlement. A match cannot date the reference or
        authorize trading. Only settlement amounts enter sources_agree.

        """
        row, native_id = _resolve_bond(catalog, uid)

        async with _observation_window(lock):
            return await _read_sources(client, row, native_id, include_next_day=include_next_day)

    @server.tool(name="instruments.accrual", annotations=READ)
    async def accrual(uid: Uid, basis: Basis = "moscow_day") -> Accrual:
        """
        Reconcile one sandbox bond's accrued interest in RUB nanounits per security.

        Moscow day is indicative. Settlement additionally requires matching ISS data.
        Neither observation proves a coupon credit.

        """
        observation, _, _ = await observe(uid, basis)
        return observation

    async def observe(
        uid: str,
        basis: Basis,
    ) -> tuple[Accrual, list[PrincipalInterval], Redemption | None]:
        row, native_id = _resolve_bond(catalog, uid)

        async with _observation_window(lock):
            lookup = client.with_direct_lookups()
            board = None

            if basis == "settlement":
                key = InstrumentId.from_str(native_id)
                board = await MoexHistoryClient(12).bond_board(
                    row.board,
                    instrument_ids=[key],
                )
                provider, board = await lookup.discover_bond_board(board, [key])
            else:
                provider = await lookup.moex_instruments_by_uid([uid])
            (key,) = _instrument_ids(provider, [row])
            snapshot = await client.bond_accrual_snapshot(provider, key, board=board)
            return _reconcile(row, provider, key, snapshot, board)


@asynccontextmanager
async def _observation_window(lock: asyncio.Lock) -> AsyncIterator[None]:
    if lock.locked():
        raise ValueError("Bond observation in progress")

    async with lock:
        try:
            async with asyncio.timeout(TIMEOUT_SECONDS):
                yield
        except (OSError, ValueError, RuntimeError, ArithmeticError, LookupError, TypeError) as e:
            raise _observation_error(e) from None


def _observation_error(exc: Exception) -> ValueError:
    # Native conflicts are textual. Keep every failure closed and never pass through
    # provider diagnostics, even for known conflicts.
    message = "Bond observation unavailable or inconsistent"
    detail = str(exc)
    if detail == "calendar and converted bond accrual disagree" or detail.startswith(
        "broker accrual conflicts with ISS bond ",
    ):
        message += ". Accrual sources disagree"
    return ValueError(message)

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
Read operator-pinned MOEX settlement pages without a broker connection.
"""

import datetime as dt
import json
from decimal import Decimal
from itertools import pairwise
from pathlib import Path
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field
from pydantic import TypeAdapter

from nautilus_mcp.history import Nanos
from nautilus_mcp.market import ExchangeDate
from nautilus_mcp.market import OptionSettlement
from nautilus_mcp.market import Settlement
from nautilus_mcp.market import futures_rows
from nautilus_mcp.market import option_rows
from nautilus_mcp.snapshots import READ
from nautilus_trader.adapters.russian import MoexFuturesHistory
from nautilus_trader.adapters.russian import MoexFuturesSettlement
from nautilus_trader.adapters.russian import MoexIndicativeHistory
from nautilus_trader.adapters.russian import MoexIndicativeRate
from nautilus_trader.adapters.russian import MoexOptionHistory
from nautilus_trader.adapters.russian import MoexOptionSettlement


Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
Board = Literal["RFUD", "ROPD"]
Security = Annotated[str, Field(pattern=r"^[A-Za-z0-9._-]{1,128}$")]
MAX_ARCHIVE = 8 * 1024 * 1024 + 512
MAX_INDEX = 8 * 1024 * 1024
MAX_SERIES_DAYS = 366
MAX_SERIES_PAGES = 64
MAX_SERIES_BYTES = 32 * 1024 * 1024


class Page(BaseModel, extra="forbid", frozen=True):
    """
    Pin an inclusive exchange request to a specific observation.
    """

    board: Board
    secid: Security
    start: ExchangeDate
    end: ExchangeDate
    archive_sha256: Digest


class Observation(Page):
    """
    Report the original download time and the digest of the ISS body.
    """

    received_ns: str
    source_sha256: Digest
    rows: list[Settlement] | list[OptionSettlement]


class SeriesMark(BaseModel):
    """
    Trace a selected mark to its verified archive and receipt.
    """

    archive_sha256: Digest
    source_sha256: Digest
    received_ns: str
    mark: Settlement | OptionSettlement


class SettlementSeries(BaseModel):
    """
    Report the visible marks of one exchange series.
    """

    board: Board
    secid: Security
    start: ExchangeDate
    end: ExchangeDate
    as_of_ns: Nanos
    broker_verified: Literal[False] = False
    rows: list[SeriesMark]


class Specification(BaseModel, extra="forbid"):
    """
    Supply an independently verified lot and tie rule for inclusive Moscow trade dates.
    """

    secid: Security
    start: ExchangeDate
    end: ExchangeDate
    units_per_contract: Annotated[int, Field(strict=True, ge=1, le=4_294_967_295)]
    midpoint: Literal["reject", "away_from_zero", "nearest_even"] = "reject"
    available_at: Nanos
    source_sha256: Digest


Specifications = Annotated[list[Specification], Field(min_length=1, max_length=31)]


class ContractFunding(BaseModel):
    """
    Keep a signed RUB amount tied to both historical inputs.
    """

    trade_date: str
    swap_rate_rub: str
    funding_kopecks: str
    specification_sha256: Digest


class FundingHistory(Page):
    """
    Separate retrospective per-contract amounts from fractional rate updates.
    """

    retrospective: Literal[True] = True
    received_ns: str
    available_ns: str
    source_sha256: Digest
    specifications: Specifications
    rows: list[ContractFunding]


PointAmount = Annotated[str, Field(pattern=r"^[0-9]{1,29}(\.[0-9]{1,28})?$", max_length=30)]
CurrencyCode = Annotated[str, Field(pattern=r"^[A-Z]{3}$")]


class MarkTerms(BaseModel, extra="forbid", frozen=True):
    """
    Caller-supplied point terms effective at one Moscow valuation instant.
    """

    archive_sha256: Digest
    trade_date: ExchangeDate
    effective_ns: Nanos
    price_increment: PointAmount
    tick_value: PointAmount
    available_at: Nanos
    source_sha256: Digest


class PositionFixing(BaseModel, extra="forbid", frozen=True):
    """
    Bind an indicative_rates row to its original base currency.
    """

    base: CurrencyCode
    trade_date: ExchangeDate
    trade_time: Annotated[str, Field(pattern=r"^[0-9]{2}:[0-9]{2}:[0-9]{2}$")]
    clearing: Literal["mc", "tc"]
    rate: PointAmount
    received_ns: Nanos
    source_sha256: Digest


class FixingPage(BaseModel, extra="forbid", frozen=True):
    """
    Pin an indicative currency request against RUB in the settlement manifest.
    """

    base: CurrencyCode
    start: ExchangeDate
    end: ExchangeDate
    archive_sha256: Digest


class FixingReceipt(FixingPage):
    """
    Trace a visible archive even when the exchange returned zero fixings.
    """

    received_ns: Nanos
    source_sha256: Digest
    page_rows: int


class ArchivedFixing(PositionFixing):
    """
    Identify the original archive as well as the raw ISS response.
    """

    archive_sha256: Digest


class IndicativeSeries(BaseModel):
    """
    Report published rates visible at a replay cutoff.
    """

    base: CurrencyCode
    quote: Literal["RUB"] = "RUB"
    start: ExchangeDate
    end: ExchangeDate
    as_of_ns: Nanos
    broker_verified: Literal[False] = False
    pages: list[FixingReceipt]
    rows: list[ArchivedFixing]


class OpeningPosition(BaseModel, extra="forbid", frozen=True):
    """
    Identify consecutive settlements of one issue in its original quotation currency.
    """

    instrument_id: Annotated[str, Field(min_length=1, max_length=150)]
    treatment: Literal["future", "margined_option"]
    currency: CurrencyCode
    contracts: Annotated[int, Field(strict=True, ge=-2_147_483_648, le=2_147_483_647)]
    previous: MarkTerms
    current: MarkTerms
    as_of_ns: Nanos
    fixing: ArchivedFixing | PositionFixing | None = None


class PositionEstimate(BaseModel):
    """
    Retain the supplied assumptions and the verified inputs separately from postings.
    """

    retrospective: Literal[True] = True
    broker_verified: Literal[False] = False
    fixing_archive_verified: bool
    assumptions: OpeningPosition
    previous_price: str
    current_price: str
    available_ns: str
    indicative_position_kopecks: str


def _point_terms(query: OpeningPosition, mark: MarkTerms) -> dict[str, object]:
    for value in (mark.price_increment, mark.tick_value):
        _check_decimal(value)

    return {
        "instrument": query.instrument_id,
        "id": mark.trade_date,
        "effective_from": int(mark.effective_ns),
        "available_at": int(mark.available_at),
        "source_sha256": mark.source_sha256,
        "money": {
            "currency": query.currency,
            "lot_size": "1",
            "quantity_increment": "1",
            "price_increment": mark.price_increment,
            "quotation": {"Points": {"tick_value": mark.tick_value}},
            "margin": {},
        },
    }


def _check_decimal(value: str) -> None:
    if not 0 < int(value.replace(".", "")) < 2**96:
        raise ValueError("Invalid point amount")


def _position(
    directory: Path,
    left: Page,
    right: Page,
    query: OpeningPosition,
    fixings: list[FixingPage],
) -> PositionEstimate:
    if left.board != right.board or left.secid != right.secid:
        raise ValueError("Changed instrument")

    if (left.board == "RFUD") != (query.treatment == "future"):
        raise ValueError("Wrong contract type")
    decoder = MoexFuturesHistory if left.board == "RFUD" else MoexOptionHistory
    rows = list(decoder.from_archive(*_archive_args(directory, left)).observations())
    if left != right:
        if (dt.date.fromisoformat(right.start) - dt.date.fromisoformat(left.end)).days != 1:
            raise ValueError("Noncontiguous archive windows")
        rows.extend(decoder.from_archive(*_archive_args(directory, right)).observations())

    previous, current = query.previous, query.current
    matches = [
        (a, b)
        for a, b in pairwise(rows)
        if a.trade_date == previous.trade_date and b.trade_date == current.trade_date
    ]
    ((first, last),) = matches
    if str(first.instrument_id) != query.instrument_id or not (
        left.start <= first.trade_date <= left.end and right.start <= last.trade_date <= right.end
    ):
        raise ValueError("Wrong settlement identity")

    terms = [_point_terms(query, previous), _point_terms(query, current)]
    terms[0]["effective_to"] = int(current.effective_ns)
    available = max(
        first.ts_init,
        last.ts_init,
        int(previous.available_at),
        int(current.available_at),
    )
    fixing = None

    if row := query.fixing:
        if isinstance(row, ArchivedFixing):
            _, visible = _fixing_rows(
                directory,
                fixings,
                row.base,
                (row.trade_date, row.trade_date),
                int(query.as_of_ns),
            )

            if row not in visible:
                raise ValueError("Fixing differs from the visible archive")

        _check_decimal(row.rate)
        received = int(row.received_ns)
        available = max(available, received)

        fixing = MoexIndicativeRate(
            row.base,
            row.trade_date,
            row.trade_time,
            row.clearing,
            row.rate,
            row.source_sha256,
            received,
            received,
        )
    amount = last.indicative_position_kopecks(
        first,
        json.dumps(terms),
        query.contracts,
        (int(previous.effective_ns), int(current.effective_ns)),
        int(query.as_of_ns),
        fixing,
    )

    return PositionEstimate(
        fixing_archive_verified=isinstance(query.fixing, ArchivedFixing),
        assumptions=query,
        previous_price=str(first.settle_price),
        current_price=str(last.settle_price),
        available_ns=str(available),
        indicative_position_kopecks=str(amount),
    )


def _read(path: Path, limit: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("Expected a regular file")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)

    if len(data) > limit:
        raise ValueError("Oversized settlement archive")
    return data


def _archive_args(directory: Path, page: Page) -> tuple[bytes, str, str, str, str]:
    data = _read(directory / f"{page.archive_sha256}.issday", MAX_ARCHIVE)
    return data, page.archive_sha256, page.secid, page.start, page.end


def _rfud_observations(directory: Path, archives: list[dict]) -> dict:
    observations = {}

    for entry in archives:
        page = Page.model_validate(entry)
        if page.board != "RFUD":
            raise ValueError("Expected RFUD settlement archive")
        history = MoexFuturesHistory.from_archive(*_archive_args(directory, page))
        for day, price, swap, _, _ in history.rows:
            key = (page.secid, day)
            if key in observations:
                raise ValueError("Ambiguous RFUD revisions in calendar")
            observations[key] = (history.received_ns, price, swap)
    return observations


def verify_perpetual_archive(directory: Path, archives: list[dict], clearing: list[dict]) -> None:
    """
    Compare final fixings against the selected RFUD pages at their receipt times.
    """
    observations = _rfud_observations(directory, archives)

    for session in clearing:
        for mark in session["marks"]:
            if "perpetual" not in mark:
                continue
            fixing = mark["perpetual"]["fixing"]
            key = (fixing["secid"], fixing["trade_date"])
            if key not in observations:
                raise ValueError("Missing daily RFUD evidence")
            received, price, swap = observations[key]
            if received > min(session["at"], mark["available_at"], fixing["available_at"]):
                raise ValueError("Retrospective RFUD observation")

            if (
                price is None
                or swap is None
                or Decimal(price) != Decimal(mark["price"])
                or Decimal(swap) != Decimal(fixing["funding_rub"])
            ):
                raise ValueError("RFUD settlement or funding disagreement")


def _restore(directory: Path, page: Page) -> Observation:
    args = _archive_args(directory, page)
    if page.board == "RFUD":
        futures = MoexFuturesHistory.from_archive(*args)

        return Observation(
            **page.model_dump(),
            received_ns=str(futures.received_ns),
            source_sha256=futures.source_sha256,
            rows=futures_rows(futures),
        )
    options = MoexOptionHistory.from_archive(*args)

    return Observation(
        **page.model_dump(),
        received_ns=str(options.received_ns),
        source_sha256=options.source_sha256,
        rows=option_rows(options),
    )


def _check_window(start: str, end: str, count: int) -> None:
    if not 0 <= (dt.date.fromisoformat(end) - dt.date.fromisoformat(start)).days < MAX_SERIES_DAYS:
        raise ValueError("Invalid series date range")

    if count > MAX_SERIES_PAGES:
        raise ValueError("Too many overlapping archives")


def _fixing_rows(
    directory: Path,
    pages: list[FixingPage],
    base: str,
    window: tuple[str, str],
    cutoff: int,
) -> tuple[list[FixingReceipt], list[ArchivedFixing]]:
    start, end = window

    if base == "RUB":
        raise ValueError("Expected foreign currency")
    matching = [p for p in pages if p.base == base and p.start <= end and p.end >= start]
    _check_window(start, end, len(matching))
    remaining = MAX_SERIES_BYTES
    receipts = []
    rows = []
    sources = {}

    for page in sorted(matching, key=lambda p: p.archive_sha256):
        data = _read(directory / f"{page.archive_sha256}.issday", MAX_ARCHIVE)
        remaining -= len(data)
        if remaining < 0:
            raise ValueError("Fixing request too large")
        history = MoexIndicativeHistory.from_archive(
            data,
            page.archive_sha256,
            base,
            page.start,
            page.end,
        )

        if history.received_ns > cutoff:
            continue
        decoded = history.rows
        receipts.append(
            FixingReceipt(
                **page.model_dump(),
                received_ns=str(history.received_ns),
                source_sha256=history.source_sha256,
                page_rows=len(decoded),
            ),
        )

        for row in decoded:
            if start <= row.trade_date <= end:
                rows.append(row)
                sources.setdefault((row.ts_init, row.source_sha256), page.archive_sha256)

    return receipts, [
        ArchivedFixing(
            archive_sha256=sources[row.ts_init, row.source_sha256],
            base=row.base_currency,
            trade_date=row.trade_date,
            trade_time=row.trade_time,
            clearing=row.clearing,
            rate=row.rate,
            received_ns=str(row.ts_init),
            source_sha256=row.source_sha256,
        )
        for row in MoexIndicativeRate.latest_visible(rows, cutoff)
    ]


def _series_marks(
    directory: Path,
    pages: list[Page],
    board: Board,
    window: tuple[str, str],
    cutoff: int,
) -> list[SeriesMark]:
    start, end = window
    _check_window(start, end, len(pages))
    remaining = MAX_SERIES_BYTES
    futures = []
    options = []
    sources = {}

    for page in sorted(pages, key=lambda p: p.archive_sha256):
        args = _archive_args(directory, page)
        remaining -= len(args[0])
        if remaining < 0:
            raise ValueError("Settlement request too large")

        if board == "RFUD":
            history = MoexFuturesHistory.from_archive(*args)
            futures.extend(r for r in history.observations() if start <= r.trade_date <= end)
            marks = futures_rows(history)
        else:
            history = MoexOptionHistory.from_archive(*args)
            options.extend(r for r in history.observations() if start <= r.trade_date <= end)
            marks = option_rows(history)

        for mark in marks:
            key = (mark.trade_date, history.received_ns, history.source_sha256)
            sources.setdefault(
                key,
                SeriesMark(
                    archive_sha256=page.archive_sha256,
                    source_sha256=history.source_sha256,
                    received_ns=str(history.received_ns),
                    mark=mark,
                ),
            )

    selected = (
        MoexFuturesSettlement.latest_visible(futures, cutoff)
        if board == "RFUD"
        else MoexOptionSettlement.latest_visible(options, cutoff)
    )
    return [sources[r.trade_date, r.ts_init, r.source_sha256] for r in selected]


def _funding(directory: Path, page: Page, specifications: Specifications) -> FundingHistory:
    if page.board != "RFUD":
        raise ValueError("Expected RFUD")
    history = MoexFuturesHistory.from_archive(*_archive_args(directory, page))
    inputs = [
        {"from": spec.start, "till": spec.end, **spec.model_dump(exclude={"start", "end"})}
        for spec in specifications
    ]
    amounts = history.funding_kopecks(json.dumps(inputs))
    rows = []

    for (date, amount), (day, _, rub, _, _) in zip(amounts, history.rows, strict=True):
        if date != day or rub is None:
            raise ValueError("Missing daily funding")
        (spec,) = (item for item in specifications if item.start <= day <= item.end)
        rows.append(
            ContractFunding(
                trade_date=day,
                swap_rate_rub=rub,
                funding_kopecks=str(amount),
                specification_sha256=spec.source_sha256,
            ),
        )

    return FundingHistory(
        **page.model_dump(),
        received_ns=str(history.received_ns),
        available_ns=str(
            max(history.received_ns, *(int(item.available_at) for item in specifications)),
        ),
        source_sha256=history.source_sha256,
        specifications=specifications,
        rows=rows,
    )


def register_settlements(server: FastMCP, manifest: Path) -> None:
    """
    Freeze the operator index at startup and verify original bytes on every read.
    """
    entries = TypeAdapter(list[Page | FixingPage]).validate_json(_read(manifest, MAX_INDEX))
    pages = [entry for entry in entries if isinstance(entry, Page)]
    fixings = [entry for entry in entries if isinstance(entry, FixingPage)]
    index = {page.archive_sha256: page for page in pages}

    if len({entry.archive_sha256 for entry in entries}) != len(entries):
        raise ValueError("Duplicate settlement archive")

    @server.tool(name="catalog.settlements", annotations=READ)
    def settlements(
        board: Board | None = None,
        secid: Security | None = None,
        offset: Annotated[int, Field(strict=True, ge=0)] = 0,
    ) -> list[Page]:
        """
        List up to 100 indexed ISS requests in manifest order, including empty windows.

        Dates are inclusive Moscow dates. Verify individual pages with
        derivatives.settlements.

        """
        return [
            page
            for page in pages
            if (board is None or board == page.board) and (secid is None or secid == page.secid)
        ][offset : offset + 100]

    @server.tool(name="derivatives.settlements", annotations=READ)
    def observation(archive_sha256: Digest, as_of_ns: Nanos | None = None) -> Observation:
        """
        Restore an RFUD or ROPD page by digest from catalog.settlements.

        Supply as_of_ns to exclude pages downloaded after a UTC replay cutoff. RFUD swap
        values are signed amounts. Check historical specifications and contract identity
        before replay. The exchange date does not imply publication time.

        """
        try:
            result = _restore(manifest.parent, index[archive_sha256])
        except (KeyError, OSError, ValueError, RuntimeError):
            raise ValueError("Settlement page unavailable or inconsistent") from None

        if as_of_ns is not None and int(result.received_ns) > int(as_of_ns):
            raise ValueError("Settlement page received after replay cutoff")
        return result

    @server.tool(name="derivatives.contract_funding", annotations=READ)
    def contract_funding(
        archive_sha256: Digest,
        specifications: Specifications,
        as_of_ns: Nanos | None = None,
    ) -> FundingHistory:
        """
        Compute signed funding in kopecks per perpetual contract from an RFUD archive.

        Supply verified dated lots and source digests. Positive amounts debit a long.
        This retrospective calculation excludes dividends. A cutoff applies to both the
        archive receipt and all supplied specifications.

        """
        try:
            result = _funding(manifest.parent, index[archive_sha256], specifications)
        except (KeyError, OSError, ValueError, RuntimeError, OverflowError):
            raise ValueError(
                "Expected a verified RFUD archive and unambiguous perpetual terms",
            ) from None

        if as_of_ns is not None and int(result.available_ns) > int(as_of_ns):
            raise ValueError("Funding inputs received after replay cutoff")
        return result

    _register_position(server, manifest, index, fixings)
    _register_fixings(server, manifest, fixings)
    _register_series(server, manifest, pages)


def _register_series(server: FastMCP, manifest: Path, pages: list[Page]) -> None:
    @server.tool(name="derivatives.settlement_series", annotations=READ)
    def settlement_series(
        board: Board,
        secid: Security,
        start: ExchangeDate,
        end: ExchangeDate,
        as_of_ns: Nanos,
    ) -> SettlementSeries:
        """
        Select the latest visible mark per date for one RFUD or ROPD series.

        Supply up to 366 inclusive Moscow dates and a UTC receipt cutoff. Missing dates
        are omitted. Verify contract identity before replay.

        """
        matching = [
            p
            for p in pages
            if p.board == board and p.secid == secid and p.start <= end and p.end >= start
        ]
        try:
            rows = _series_marks(manifest.parent, matching, board, (start, end), int(as_of_ns))
        except (KeyError, OSError, ValueError, RuntimeError, OverflowError):
            raise ValueError("Settlement series unavailable or inconsistent") from None

        return SettlementSeries(
            board=board,
            secid=secid,
            start=start,
            end=end,
            as_of_ns=as_of_ns,
            rows=rows,
        )


def _register_fixings(server: FastMCP, manifest: Path, pages: list[FixingPage]) -> None:
    @server.tool(name="catalog.fixings", annotations=READ)
    def fixings(
        base: CurrencyCode | None = None,
        offset: Annotated[int, Field(strict=True, ge=0)] = 0,
    ) -> list[FixingPage]:
        """
        List up to 100 indexed currency requests against RUB in manifest order.

        Filter by base currency before pagination. Use derivatives.indicative_series to
        verify which pages and rates were visible at a given receipt cutoff.

        """
        return [page for page in pages if base is None or page.base == base][offset : offset + 100]

    @server.tool(name="derivatives.indicative_series", annotations=READ)
    def indicative_series(
        base: CurrencyCode,
        start: ExchangeDate,
        end: ExchangeDate,
        as_of_ns: Nanos,
    ) -> IndicativeSeries:
        """
        Read archived currency fixings against RUB at a UTC receipt cutoff.

        Supply up to 366 inclusive Moscow dates. Missing fixings are omitted. Pass one
        complete row as fixing to derivatives.indicative_position.

        """
        try:
            receipts, rows = _fixing_rows(manifest.parent, pages, base, (start, end), int(as_of_ns))
        except (KeyError, OSError, ValueError, RuntimeError, OverflowError):
            raise ValueError("Indicative series unavailable or inconsistent") from None

        return IndicativeSeries(
            base=base,
            start=start,
            end=end,
            as_of_ns=as_of_ns,
            pages=receipts,
            rows=rows,
        )


def _register_position(
    server: FastMCP,
    manifest: Path,
    index: dict[str, Page],
    fixings: list[FixingPage],
) -> None:
    @server.tool(name="derivatives.indicative_position", annotations=READ)
    def indicative_position(position: OpeningPosition) -> PositionEstimate:
        """
        Estimate opening position VM from two marks in RUB kopecks.

        Use catalog.settlements digests and independently verified terms for one issue.
        For foreign ticks pass a derivatives.indicative_series row to verify the fixing.
        A derivatives.indicative_rates row with base is a caller assumption. The cutoff
        applies to all observations. Excludes funding, fees and intraday trades. This
        estimate never changes the ledger or verifies broker terms.

        """
        try:
            return _position(
                manifest.parent,
                index[position.previous.archive_sha256],
                index[position.current.archive_sha256],
                position,
                fixings,
            )
        except (KeyError, OSError, ValueError, RuntimeError, OverflowError, TypeError):
            raise ValueError("Invalid or unavailable indicative position inputs") from None

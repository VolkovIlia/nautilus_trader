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
Publish validated bar batches through a native catalog with one atomic file change.
"""

import asyncio
import hashlib
import json
import os
import re
import sqlite3
import time
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from itertools import pairwise
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Literal

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from mcp.types import CallToolResult
from mcp.types import TextContent
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.catalog_definitions import derivative_definition
from nautilus_mcp.history import DAY_NS
from nautilus_mcp.history import ISS_INTERVALS
from nautilus_mcp.history import PERIOD_NS
from nautilus_mcp.history import Candle
from nautilus_mcp.history import Interval
from nautilus_mcp.history import Nanos
from nautilus_mcp.history import _series
from nautilus_mcp.jobs import WRITE
from nautilus_mcp.jobs import Key
from nautilus_mcp.moex_status import StatusPanel
from nautilus_mcp.research_data import DataSelection
from nautilus_mcp.research_data import publish_selection
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import MoexSecurity
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import Equity
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import NautilusDataType
from nautilus_trader.model import OptionContract
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.persistence import ParquetDataCatalog


if TYPE_CHECKING:
    from nautilus_mcp.server import Catalog
    from nautilus_mcp.server import Reference


HistorySource = Literal["tbank_sandbox", "moex_iss"]
MAX_ROWS = 250_000
MINUTE = 60_000_000_000
Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]


class Artifact(BaseModel, strict=True, extra="forbid"):
    """
    Accept one bounded catalog.export response without paths or credentials.
    """

    jsonl: Annotated[str, Field(max_length=524288)]
    sha256: Digest
    count: Annotated[int, Field(ge=1, le=1440)]


class HistoryWindow(BaseModel, strict=True, extra="forbid"):
    """
    Request candle history by inclusive UTC candle close times in nanoseconds.
    """

    first_close_ns: Nanos
    last_close_ns: Nanos
    source: HistorySource = "tbank_sandbox"


class Header(BaseModel, strict=True, extra="forbid"):
    """
    Bind the export to the requested native series and observation range.
    """

    version: Literal["nautilus-moex-bars/v1"] = Field(alias="schema")
    series: str
    start_ns: Nanos
    end_ns: Nanos


class Publication(BaseModel):
    """
    Record exact provenance and the affected observation range.
    """

    series: str
    source: Literal["catalog.export", "tbank_sandbox", "moex_iss"]
    sha256: Digest
    inserted: int
    first_init_ns: str
    last_init_ns: str
    assumed_delay_ns: str | None


def _canonical(row: BaseModel) -> str:
    return json.dumps(row.model_dump(by_alias=True), sort_keys=True, separators=(",", ":"))


def _decode(line: str, kind: BarType) -> Bar:
    row = Candle.model_validate_json(line, strict=True)
    values = (row.open, row.high, row.low, row.close, row.volume)
    if line != _canonical(row) or any(
        not re.fullmatch(r"-?(?:0|[1-9][0-9]{0,11})(?:[.][0-9]{1,16})?", value) for value in values
    ):
        raise ValueError("Invalid canonical bar")

    if not all(re.fullmatch(r"[1-9][0-9]{0,18}", t) for t in (row.ts_event, row.ts_init)):
        raise ValueError("Invalid timestamp")

    if Decimal(row.volume) < 0:
        raise ValueError("Negative volume")
    prices = [Price.from_str(v) for v in values[:4]]
    quantity = Quantity.from_str(row.volume)
    if (*map(str, prices), str(quantity)) != values:
        raise ValueError("Inexact bar")

    return Bar(
        kind,
        prices[0],
        prices[1],
        prices[2],
        prices[3],
        quantity,
        int(row.ts_event),
        int(row.ts_init),
    )


def _parse(artifact: Artifact, series: str) -> list[Bar]:
    if hashlib.sha256(artifact.jsonl.encode()).hexdigest() != artifact.sha256:
        raise ValueError("Digest mismatch")
    first, *lines = artifact.jsonl.split("\n")
    header = Header.model_validate_json(first)
    start, end = int(header.start_ns), int(header.end_ns)

    if (
        first != _canonical(header)
        or header.series != series
        or not 0 < end - start <= DAY_NS
        or end >= 2**63
        or len(lines) != artifact.count + 1
        or lines[-1]
    ):
        raise ValueError("Invalid export bounds")
    kind = BarType.from_str(series)
    bars = [_decode(line, kind) for line in lines[:-1]]
    if any(not start <= b.ts_init < end for b in bars):
        raise ValueError("Bar outside export")
    return bars


def _validate(bars: list[Bar], reference: "Reference", period: int) -> None:
    tick = Decimal(reference.broker_tick or "0")
    if not bars or tick <= 0:
        raise ValueError("Missing tick or bars")

    for bar in bars:
        if not 0 < bar.ts_event <= bar.ts_init <= time.time_ns():
            raise ValueError("Invalid availability")

        if reference.family == "Shares" and bar.low.as_decimal() <= 0:
            raise ValueError("Nonpositive share price")

        if any(price.as_decimal() % tick for price in (bar.open, bar.high, bar.low, bar.close)):
            raise ValueError("Off-grid price")

    for a, b in pairwise(bars):
        if b.ts_event - a.ts_event < period or b.ts_init < a.ts_init:
            raise ValueError("Overlapping or unordered bars")


def _same(a: Bar, b: Bar) -> bool:
    return a.ts_init == b.ts_init and str(a) == str(b)


def _check_anchors(incoming: list[Bar], index: dict[int, Bar]) -> None:
    left, right = incoming[0].ts_event, incoming[-1].ts_event
    if left not in index or right not in index:
        raise ValueError("Missing gap anchors")
    supplied = {bar.ts_event for bar in incoming}
    if any(left <= event <= right and event not in supplied for event in index):
        raise ValueError("Missing source observation")


def _prepare(db: sqlite3.Connection, root: Path, existing: list[Bar], batch: "Batch") -> int:
    incoming = batch.bars
    series = str(incoming[0].bar_type)
    repair = batch.repair
    index = {bar.ts_event: bar for bar in existing}
    if len(index) != len(existing):
        raise ValueError("Duplicate stored bar")

    if repair:
        _check_anchors(incoming, index)
    additions = []

    for bar in incoming:
        prior = index.get(bar.ts_event)
        if prior is None:
            additions.append(bar)
        elif not _same(prior, bar):
            raise ValueError("Existing candle differs")

    if not additions:
        return 0
    start, end = additions[0].ts_init, additions[-1].ts_init
    catalog = ParquetDataCatalog(str(root))
    spans = [
        (a, b)
        for a, b in catalog.get_intervals(NautilusDataType.Bar, series)
        if a <= end and b >= start
    ]

    if spans and (not repair or len(spans) != 1 or spans[0][0] > start or spans[0][1] < end):
        raise ValueError("Expected one gap or a disjoint import")

    if spans:
        start, end = spans[0]
    rows = sorted(
        [b for b in existing if start <= b.ts_init <= end] + additions,
        key=lambda b: b.ts_event,
    )
    _stage(db, root, rows, (start, end), replace=bool(spans))
    return len(additions)


def _stage(
    db: sqlite3.Connection,
    root: Path,
    rows: list[Bar],
    bounds: tuple[int, int],
    *,
    replace: bool,
) -> None:
    start, end = bounds
    series = str(rows[0].bar_type)
    with TemporaryDirectory(dir=root, prefix=".publish-") as directory:
        staged = ParquetDataCatalog(directory)
        relative = staged.write_bars(rows, start, end)
        saved = staged.query_bars([series])
        if len(saved) != len(rows) or not all(
            _same(a, b) for a, b in zip(saved, rows, strict=True)
        ):
            raise ValueError("Parquet verification failed")
        target = _destination(root, relative)
        if target.exists() != replace:
            raise ValueError("Unexpected catalog layout")
        content = (Path(directory) / relative).read_bytes()
        db.execute(
            "INSERT INTO pending VALUES (1,?,?,?,?)",
            (relative, _digest(target), hashlib.sha256(content).hexdigest(), content),
        )


def _digest(path: Path) -> str | None:
    if not path.exists():
        return None
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _destination(root: Path, relative: str) -> Path:
    target = root / relative

    if (
        target.suffix != ".parquet"
        or not target.resolve().is_relative_to(root / "data" / "bars")
        or target.resolve() != target
    ):
        raise ValueError("Unsafe catalog destination")
    return target


def _install(target: Path, content: bytes, *, replace: bool) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target.parent, prefix=".publish-") as directory:
        source = Path(directory) / "verified"
        with source.open("xb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())

        if replace:
            source.replace(target)
        else:
            os.link(source, target)

        if os.name == "posix":
            fd = os.open(target.parent, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)


def principal(*, remote: bool) -> str | None:
    """
    Limit writes to an explicitly enabled local service or authorized HTTP client.
    """
    if not remote:
        return "stdio"
    token = get_access_token()

    if (
        not token
        or not token.subject
        or not token.client_id
        or not {"read", "catalog_write"} <= set(token.scopes)
    ):
        return None
    issuer = (token.claims or {}).get("iss")
    if not issuer:
        return None
    return json.dumps([issuer, token.subject, token.client_id])


@dataclass(frozen=True)
class Batch:
    """
    Bind validated rows to their exact source and replay policy.
    """

    reference: "Reference"
    period: int
    bars: list[Bar]
    evidence: bytes
    delay: int | None
    source: HistorySource | None = None
    repair: bool = False


class Journal:
    """
    Reserve command keys and serialize writes across processes.
    """

    def __init__(self, directory: Path) -> None:
        """
        Keep coordination private to this catalog.
        """
        self.root = directory.resolve(strict=True)
        self.path = self.root / ".bar-publications.sqlite"
        if self.path.is_symlink():
            raise ValueError("Invalid catalog journal")
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS publications (
                    owner TEXT NOT NULL, key TEXT NOT NULL, request TEXT NOT NULL,
                    receipt TEXT, evidence BLOB, PRIMARY KEY(owner,key)
                );
                CREATE TABLE IF NOT EXISTS pending (
                    id INTEGER PRIMARY KEY CHECK(id=1), destination TEXT NOT NULL,
                    original TEXT, digest TEXT NOT NULL, content BLOB NOT NULL
                );
            """)
            self._begin(db)

    def _begin(self, db: sqlite3.Connection) -> None:
        # A committed receipt may precede the atomic file rename. Complete that publication
        # under the same writer lock before exposing the receipt or building another batch.
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT destination,original,digest,content FROM pending").fetchone()
        if row is None:
            return
        relative, original, digest, content = row
        target = _destination(self.root, relative)
        current = _digest(target)
        if current != digest:
            if current != original or hashlib.sha256(content).hexdigest() != digest:
                raise ValueError("Catalog changed during recovery")
            _install(target, content, replace=original is not None)
        db.execute("DELETE FROM pending")

    def install_definition(self, instrument: Equity | FuturesContract | OptionContract) -> None:
        """
        Serialize the final existence check with all staging writers.
        """
        with closing(sqlite3.connect(self.path)) as db, db:
            self._begin(db)

            if not ParquetDataCatalog(str(self.root)).instruments([str(instrument.id)]):
                _install_definition(self.root, instrument)

    def reserve(self, owner: str, key: str, request: str) -> Publication | None:
        """
        Reject reuse for different inputs, including after interrupted writes.
        """
        with closing(sqlite3.connect(self.path)) as db, db:
            self._begin(db)
            db.execute(
                "INSERT OR IGNORE INTO publications(owner,key,request) VALUES(?,?,?)",
                (owner, key, request),
            )
            stored, result = db.execute(
                "SELECT request,receipt FROM publications WHERE owner=? AND key=?",
                (owner, key),
            ).fetchone()

            if stored != request:
                raise ValueError("Catalog key conflict")
            return Publication.model_validate_json(result) if result else None

    def commit(
        self,
        owner: str,
        key: str,
        batch: Batch,
    ) -> Publication:
        """
        Verify the union, preserve existing observations and record the native source.
        """
        reference, period, bars = batch.reference, batch.period, batch.bars
        evidence, delay = batch.evidence, batch.delay
        _validate(bars, reference, period)
        series = str(bars[0].bar_type)
        with closing(sqlite3.connect(self.path)) as db, db:
            self._begin(db)
            (prior,) = db.execute(
                "SELECT receipt FROM publications WHERE owner=? AND key=?",
                (owner, key),
            ).fetchone()

            if prior:
                return Publication.model_validate_json(prior)
            catalog = ParquetDataCatalog(str(self.root))
            existing = catalog.query_bars([series])
            union = {b.ts_event: b for b in existing}
            union.update((b.ts_event, b) for b in bars)
            if len(union) > MAX_ROWS:
                raise ValueError("Staging series too large")
            _validate(sorted(union.values(), key=lambda b: b.ts_event), reference, period)
            inserted = _prepare(db, self.root, existing, batch)

            receipt = Publication(
                series=series,
                source=batch.source or "catalog.export",
                sha256=hashlib.sha256(evidence).hexdigest(),
                inserted=inserted,
                first_init_ns=str(bars[0].ts_init),
                last_init_ns=str(bars[-1].ts_init),
                assumed_delay_ns=str(delay) if delay is not None else None,
            )

            db.execute(
                "UPDATE publications SET receipt=?, evidence=? WHERE owner=? AND key=?",
                (receipt.model_dump_json(), evidence, owner, key),
            )
            db.commit()
            self._begin(db)
            return receipt


async def _share_mapping(
    client: TBankHistoryClient,
    reference: "Reference",
    series: str,
    *,
    iss: bool,
) -> RussianBarMapping:
    if not reference.native_id:
        raise ValueError("Missing native listing")

    if reference.family != "Shares" or (
        iss
        and (reference.board != "TQBR" or reference.native_id != f"{reference.ticker}-TQBR.MOEX")
    ):
        raise ValueError("Expected a supported share listing")
    symbol = InstrumentId.from_str(reference.native_id)
    provider, (instrument,) = await client.moex_shares([symbol])

    if (
        instrument.id != symbol
        or provider.mappings[0][1] != reference.uid
        or instrument.lot_size is None
        or instrument.lot_size.as_decimal() != reference.broker_lot
        or instrument.price_increment.as_decimal() != Decimal(reference.broker_tick or "0")
    ):
        raise ValueError("Share listing changed")

    return RussianBarMapping(
        BarType.from_str(series),
        instrument.price_precision,
        instrument.size_precision,
        "1" if iss else str(instrument.lot_size),
    )


def _history_bounds(bars: list[Bar], left: int, right: int) -> None:
    if not bars:
        raise EmptyHistoryError("No bars in source response")

    if bars[0].ts_event < left or bars[-1].ts_event > right:
        raise ValueError("Unexpected history coverage")


async def _history(  # noqa: PLR0913 - Preserve the optional dated contract.
    client: TBankHistoryClient,
    reference: "Reference",
    interval: Interval,
    window: HistoryWindow,
    delay: int,
    *,
    archived: FuturesContract | None = None,
) -> tuple[list[Bar], bytes]:
    left, right = int(window.first_close_ns), int(window.last_close_ns)
    period = PERIOD_NS[interval]

    if (
        not reference.native_id
        or left <= period
        or left % MINUTE
        or right % MINUTE
        or not 0 <= right - left <= DAY_NS - period
        or (right - left) % period
        or right + delay > time.time_ns()
    ):
        raise ValueError("Invalid history range")
    iss = window.source == "moex_iss"
    if iss and interval not in ISS_INTERVALS:
        raise ValueError("Unsupported ISS interval")

    series = _series({reference.native_id}, reference.native_id, interval)
    start = datetime.fromtimestamp((left - period) // 10**9, UTC)
    end = datetime.fromtimestamp(right // 10**9, UTC)

    if iss and reference.family in {"Futures", "Options"}:
        from nautilus_mcp.market import ISS_CANDLE_ROUTES  # noqa: PLC0415
        from nautilus_mcp.market import _describe  # noqa: PLC0415

        route = ISS_CANDLE_ROUTES.get((reference.family, reference.board))
        if not route or reference.native_id != f"{reference.ticker}-{reference.board}.MOEX":
            raise ValueError("Unsupported ISS derivative")
        exchange = MoexHistoryClient(timeout_secs=12)
        if archived is None:
            card, _ = await _describe(exchange, route[2], reference.ticker)
            card.check_bar_window(left - period, right, time.time_ns())
        elif not archived.activation_ns <= left - period < right <= archived.expiration_ns:
            raise ValueError("Outside archived futures lifetime")
        tick = Decimal(reference.broker_tick or "0")
        precision = max(0, -int(tick.normalize().as_tuple().exponent))
        mapping = RussianBarMapping(BarType.from_str(series), precision, 0, "1")
        history = await exchange.history(
            MoexSecurity(*route, reference.ticker),
            mapping,
            start,
            end,
            max_pages=8,
        )
    else:
        mapping = await _share_mapping(client, reference, series, iss=iss)
        if iss:
            history = await MoexHistoryClient(timeout_secs=12).history(
                MoexSecurity("stock", "shares", "TQBR", reference.ticker),
                mapping,
                start,
                end,
                max_pages=8,
            )
        else:
            history = await client.history(reference.uid, mapping, start, end, max_requests=3)
    bars = history.replay(assumed_delay_ns=delay)
    _history_bounds(bars, left, right)
    digest, archive = history.to_archive()
    if hashlib.sha256(archive).hexdigest() != digest:
        raise ValueError("Archive mismatch")
    return bars, archive


def _install_definition(root: Path, instrument: Equity | FuturesContract | OptionContract) -> None:
    with TemporaryDirectory(dir=root, prefix=".definition-") as directory:
        staged = ParquetDataCatalog(directory)
        (relative,) = staged.write_instruments([instrument])
        (saved,) = staged.instruments([str(instrument.id)])
        target = root / relative

        if (
            saved.to_dict() != instrument.to_dict()
            or target.suffix != ".parquet"
            or not target.resolve().is_relative_to(root / "data")
            or target.resolve() != target
        ):
            raise ValueError(f"{instrument.id}: instrument round trip failed")
        _install(target, (Path(directory) / relative).read_bytes(), replace=False)


class Publisher:
    """
    Bind the staging journal to the operator's catalog and history settings.
    """

    def __init__(
        self,
        directory: Path,
        catalog: "Catalog",
        client: TBankHistoryClient | None,
        delay_ns: int | None,
        *,
        remote: bool,
    ) -> None:
        """
        Initialize a single writer for this server.
        """
        self.catalog = catalog
        self.client = client
        self.delay_ns = delay_ns
        self.remote = remote
        self.journal = Journal(directory)
        self.lock = asyncio.Lock()
        self.references = {
            r.native_id: r
            for r in catalog.rows
            if r.native_id and r.exact_native_grid and catalog.ids[r.native_id] == 1
        }

        # Expired futures often have no current broker grid. Only use a unique
        # operator-provided contract definition, never infer a tick from candles.
        missing = {
            r.native_id: r
            for r in catalog.rows
            if r.family == "Futures"
            and r.board == "SPBFUT"
            and r.native_id
            and not r.broker_tick
            and catalog.ids[r.native_id] == 1
        }
        self.archived: dict[str, FuturesContract] = {}

        if missing:
            for contract in ParquetDataCatalog(str(directory)).instruments(list(missing)):
                key = str(contract.id)
                if isinstance(contract, FuturesContract) and key in missing:
                    if key in self.references:
                        raise ValueError("Ambiguous historical futures grid")
                    self.archived[key] = contract
                    self.references[key] = missing[key].model_copy(
                        update={"broker_tick": str(contract.price_increment)},
                    )

    async def _resolve_definition(
        self,
        row: "Reference",
    ) -> Equity | FuturesContract | OptionContract:
        if self.client is None or self.delay_ns is None or not row.native_id:
            raise ValueError("Automatic reference lookup is disabled")

        if row.family == "Shares":
            key = InstrumentId.from_str(row.native_id)
            provider, (instrument,) = await self.client.moex_shares([key])

            if (
                instrument.id != key
                or provider.id_by_uid(row.uid) != key
                or not instrument.lot_size
                or instrument.lot_size.as_decimal() != row.broker_lot
                or instrument.price_increment.as_decimal() != Decimal(row.broker_tick or "0")
            ):
                raise ValueError("Share listing differs from the native reference")
            return instrument

        client = MoexHistoryClient(timeout_secs=12)
        if row.family == "Futures" and row.board == "SPBFUT":
            card = await client.futures_description(row.ticker)
        elif row.family == "Options" and row.board == "SPBOPT":
            card = await client.option_description(row.ticker)
        else:
            raise ValueError("Unsupported native instrument family or board")
        return derivative_definition(self.catalog, row, card)

    async def ensure_definitions(self, data: DataSelection) -> None:
        """
        Resolve only missing definitions after checking every requested series.
        """
        if (
            data.catalog_revision
            or data.moex_calendar
            or any(item.kind != "bars" for item in data.series)
        ):
            raise ValueError("Expected staged bars without a calendar or revision")
        source = ParquetDataCatalog(str(self.journal.root))
        ids = set()

        for item in data.series:
            key = item.instrument_id
            if key not in self.references:
                raise ValueError(f"{key}: unknown, ambiguous or missing a verified price grid")

            if not source.get_intervals(NautilusDataType.Bar, item.identifier):
                raise ValueError(f"{item.identifier}: no staged bars, call catalog.import first")
            ids.add(key)

        for key in sorted(ids):
            definitions = source.instruments([key])
            if definitions:
                continue
            try:
                definition = await self._resolve_definition(self.references[key])
            except (RuntimeError, OSError, KeyError, TypeError) as e:
                raise ValueError(
                    f"{key}: native reference unavailable, check listing and expiry",
                ) from e
            except ValueError as e:
                raise ValueError(f"{key}: {e}") from e
            await asyncio.to_thread(self.journal.install_definition, definition)

    def _authorize(self, instrument_id: str, interval: Interval) -> tuple[str, str, int]:
        owner = principal(remote=self.remote)
        if not owner:
            raise ValueError("Catalog write access required")
        series = _series(set(self.references), instrument_id, interval)
        return owner, series, PERIOD_NS[interval]

    async def _download(
        self,
        reference: "Reference",
        interval: Interval,
        window: HistoryWindow,
        period: int,
        *,
        repair: bool,
    ) -> Batch:
        if self.client is None or self.delay_ns is None:
            raise ValueError("Online import disabled")
        left, right = int(window.first_close_ns), int(window.last_close_ns)
        if repair and right - left < 2 * period:
            raise ValueError("Gap needs two boundary candles")
        bars, archive = await _history(
            self.client,
            reference,
            interval,
            window,
            self.delay_ns,
            archived=self.archived.get(reference.native_id or ""),
        )

        if repair and (bars[0].ts_event != left or bars[-1].ts_event != right):
            raise ValueError("Missing source boundary bars")

        return Batch(
            reference,
            period,
            bars,
            archive,
            self.delay_ns,
            source=window.source,
            repair=repair,
        )

    async def publish(
        self,
        instrument_id: str,
        interval: Interval,
        artifact: Artifact | HistoryWindow,
        key: Key,
        *,
        repair: bool = False,
    ) -> Publication:
        """
        Serialize requests and preserve a receipt across client retries.
        """
        owner, series, period = self._authorize(instrument_id, interval)
        reference = self.references[instrument_id]
        if instrument_id in self.archived and isinstance(artifact, Artifact):
            raise ValueError("Archived grids require ISS")
        try:
            if isinstance(artifact, Artifact):
                batch = Batch(
                    reference,
                    period,
                    _parse(artifact, series),
                    artifact.jsonl.encode(),
                    None,
                )

                params = ["import", series, artifact.sha256]
            else:
                params = [
                    "repair" if repair else "history",
                    series,
                    # Keep existing T-Bank request identities stable across upgrades.
                    artifact.model_dump(exclude_defaults=True),
                    self.delay_ns,
                ]
            request = json.dumps([*params, self.catalog.quality.sha256])
            async with self.lock:
                cached = await asyncio.to_thread(self.journal.reserve, owner, key, request)
                if cached:
                    return cached

                if isinstance(artifact, HistoryWindow):
                    batch = await self._download(
                        reference,
                        interval,
                        artifact,
                        period,
                        repair=repair,
                    )
                return await asyncio.to_thread(self.journal.commit, owner, key, batch)
        except EmptyHistoryError:
            raise
        except (
            OSError,
            sqlite3.Error,
            ValueError,
            RuntimeError,
            TypeError,
            ArithmeticError,
            RecursionError,
            IndexError,
        ) as e:
            message = (
                "Cannot verify or publish gap repair"
                if repair
                else "Invalid or conflicting catalog import"
            )
            raise ValueError(message) from e


class EmptyHistoryError(ValueError):
    """
    Distinguish a successful empty response from an unavailable provider.
    """


class RangeResult(BaseModel):
    """
    Summarize durable daily receipts and the first unresolved window.
    """

    series: str
    complete: bool
    pages: list[dict]
    inserted: int
    failed_close_ns: str | None


async def _range_page(
    publisher: Publisher,
    key: str,
    interval: Interval,
    window: HistoryWindow,
    token: str,
) -> dict:
    for delay in (0, 0.25, 1):
        if delay:
            await asyncio.sleep(delay)
        try:
            receipt = await publisher.publish(key, interval, window, token)
        except EmptyHistoryError:
            return {"status": "empty"}
        except ValueError as e:
            if not isinstance(e.__cause__, (OSError, RuntimeError)):
                return {
                    "status": "failed",
                    "reason": "Invalid request, history or catalog conflict",
                }
        else:
            return {"status": "published", "receipt": receipt.model_dump()}
    return {"status": "failed", "reason": "History unavailable after three attempts"}


async def _import_range(
    publisher: Publisher,
    instrument_id: str,
    interval: Interval,
    window: HistoryWindow,
    key: str,
) -> dict:
    owner, series, period = publisher._authorize(instrument_id, interval)  # noqa: SLF001
    left, right = int(window.first_close_ns), int(window.last_close_ns)

    if (
        left <= period
        or left % MINUTE
        or (right - left) % period
        or not 0 <= right - left < 366 * DAY_NS
        or right + (publisher.delay_ns or 0) > time.time_ns()
        or (window.source == "moex_iss" and interval not in ISS_INTERVALS)
    ):
        raise ValueError("Expected up to 366 completed days aligned to the requested interval")
    request = json.dumps(
        [
            "range",
            series,
            window.model_dump(),
            publisher.delay_ns,
            publisher.catalog.quality.sha256,
        ],
    )
    await asyncio.to_thread(publisher.journal.reserve, owner, key, request)
    pages = []
    cursor = left
    while cursor <= right:
        stop = min(cursor + DAY_NS - period, right)

        part = HistoryWindow(
            first_close_ns=str(cursor),
            last_close_ns=str(stop),
            source=window.source,
        )

        token = hashlib.sha256(json.dumps([key, request, cursor]).encode()).hexdigest()
        result = await _range_page(publisher, instrument_id, interval, part, token)
        pages.append({**part.model_dump(), **result})
        if result["status"] == "failed":
            break
        cursor = stop + period

    return {
        "series": series,
        "complete": cursor > right,
        "pages": pages,
        "inserted": sum(page.get("receipt", {}).get("inserted", 0) for page in pages),
        "failed_close_ns": str(cursor) if cursor <= right else None,
    }


def register_publications(  # noqa: PLR0913 - Optional native queue path.
    server: FastMCP,
    directory: Path,
    catalog: "Catalog",
    client: TBankHistoryClient | None,
    delay_ns: int | None,
    *,
    jobs: Path | None = None,
) -> None:
    """
    Register explicit catalog write grants for both transports.
    """
    publisher = Publisher(
        directory,
        catalog,
        client,
        delay_ns,
        remote=server.settings.auth is not None,
    )

    online = ToolAnnotations(
        readOnlyHint=False,
        destructiveHint=False,
        idempotentHint=True,
        openWorldHint=True,
    )

    @server.tool(name="catalog.import", annotations=online if delay_ns is not None else WRITE)
    async def import_bars(
        instrument_id: str,
        interval: Interval,
        artifact: Artifact | HistoryWindow,
        idempotency_key: Key,
    ) -> Publication:
        """
        Import exports, T-Bank shares or ISS share and derivative candles.
        """
        return await publisher.publish(instrument_id, interval, artifact, idempotency_key)

    if jobs is not None:

        @server.tool(name="catalog.publish", annotations=online if delay_ns is not None else WRITE)
        async def publish(
            data: DataSelection,
            status_panel: StatusPanel | None = None,
            contract_model: Literal["observed", "static_at_start"] = "observed",
        ) -> CallToolResult:
            """
            Freeze staged bars with instrument definitions.

            Pass catalog_revision to preflight_v2. Observed definitions cannot trade
            before receipt. Use static_at_start only to simulate constant terms
            retrospectively, without historical margin or cash clearing. Optional
            status_panel accepts archive events or moex_main_20260323 for one weekday
            main session. Use the complete returned series in the job.

            """
            if not principal(remote=publisher.remote):
                raise ValueError("Catalog write access required")
            try:
                async with publisher.lock:
                    await publisher.ensure_definitions(data)
                    result = await asyncio.to_thread(
                        publish_selection,
                        directory,
                        jobs,
                        data,
                        set(publisher.references),
                        model_static=contract_model == "static_at_start",
                        status_panel=status_panel,
                    )
            except ValueError as e:
                details = {"code": "INVALID_ARGUMENT", "reason": str(e)}

                return CallToolResult(
                    isError=True,
                    content=[TextContent(type="text", text=json.dumps(details))],
                    structuredContent=details,
                )

            return CallToolResult(
                content=[TextContent(type="text", text=result.model_dump_json())],
                structuredContent=result.model_dump(mode="json"),
            )

    if client is None or delay_ns is None:
        return

    @server.tool(name="catalog.import_range", annotations=online)
    async def import_range(
        instrument_id: str,
        interval: Interval,
        window: HistoryWindow,
        idempotency_key: Key,
    ) -> RangeResult:
        """
        Import up to 366 days by inclusive UTC close times in daily windows.

        Retry the identical request and key to resume. Empty responses do not prove
        holidays. Complete means every request succeeded, not gap-free coverage.

        """
        return RangeResult.model_validate(
            await _import_range(publisher, instrument_id, interval, window, idempotency_key),
        )

    @server.tool(name="market.gap_repair", annotations=online)
    async def gap_repair(  # noqa: PLR0913 - Preserve the flat MCP tool schema.
        instrument_id: str,
        interval: Interval,
        left_ns: Nanos,
        right_ns: Nanos,
        idempotency_key: Key,
        *,
        source: HistorySource = "tbank_sandbox",
    ) -> Publication:
        """
        Recover matching candles between stored UTC closes, including ISS derivatives.
        """
        window = HistoryWindow(first_close_ns=left_ns, last_close_ns=right_ns, source=source)
        return await publisher.publish(
            instrument_id,
            interval,
            window,
            idempotency_key,
            repair=True,
        )

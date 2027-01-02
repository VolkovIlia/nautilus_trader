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
Resolve and pin native research inputs by content before handing them to a worker.
"""

import hashlib
import json
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal
from typing import Self

from pydantic import BaseModel
from pydantic import Field
from pydantic import model_validator

from nautilus_mcp.history import DATA_TYPES
from nautilus_mcp.history import Interval
from nautilus_mcp.history import IssueWindow
from nautilus_mcp.history import Kind
from nautilus_mcp.history import Nanos
from nautilus_mcp.history import Revision
from nautilus_mcp.history import _check_instrument
from nautilus_mcp.moex_archive import Page
from nautilus_mcp.moex_archive import read_archive
from nautilus_mcp.moex_archive import verify_perpetual_archive
from nautilus_mcp.moex_calendar import load_calendar
from nautilus_mcp.moex_status import SCHEDULE
from nautilus_mcp.moex_status import StatusPanel
from nautilus_mcp.moex_status import write_statuses
from nautilus_mcp.recorded_margin import MARGIN_RECEIPT
from nautilus_mcp.recorded_margin import check_versions
from nautilus_trader.model import Equity
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import NautilusDataType
from nautilus_trader.model import NautilusInstrumentType
from nautilus_trader.model import OptionContract
from nautilus_trader.persistence import ParquetDataCatalog


_MAX_SNAPSHOT_BYTES = 2 * 1024**3
LEGACY_WINDOW_WARNING = (
    "The engine filters ts_init. Strategy code can read whole overlapping files."
)
WINDOW_WARNING = (
    "Market rows are bounded by ts_init. Direct catalog reads can see the full selected "
    "period before engine replay. Calendar files and static terms may include later information."
)

_TYPES = {**DATA_TYPES, "deltas": NautilusDataType.OrderBookDelta}


class SeriesSpec(BaseModel, extra="forbid", frozen=True):
    """
    Select one series in the authorized MOEX catalog.
    """

    kind: Kind | Literal["deltas"]
    instrument_id: str = Field(max_length=128)
    interval: Interval | None = None

    @model_validator(mode="after")
    def _validate_series(self) -> Self:
        _check_instrument({self.instrument_id}, self.instrument_id)

        if (self.kind == "bars") != (self.interval is not None):
            raise ValueError("An interval is required exclusively for bars")
        return self

    @property
    def identifier(self) -> str:
        """
        Return the native catalog identifier.
        """
        if self.interval is None:
            return self.instrument_id
        return f"{self.instrument_id}-{self.interval}-LAST-EXTERNAL"


class DataSelection(BaseModel, extra="forbid", frozen=True):
    """
    Request inclusive bounds in receipt time across a panel of series.
    """

    catalog_revision: str | None = Field(default=None, pattern="^[a-f0-9]{64}$")
    moex_calendar: str | None = Field(default=None, pattern="^[a-f0-9]{64}$")
    series: list[SeriesSpec] = Field(min_length=1, max_length=128)
    start_ns: Nanos | Literal["earliest"] = "earliest"
    end_ns: Nanos | Literal["latest"] = "latest"

    @model_validator(mode="after")
    def _validate_selection(self) -> Self:
        if len(set(self.series)) != len(self.series):
            raise ValueError("Duplicate research series")

        if (
            self.start_ns != "earliest"
            and self.end_ns != "latest"
            and int(self.start_ns) > int(self.end_ns)
        ):
            raise ValueError("Reversed research interval")
        return self


class HourlyArchive(IssueWindow):
    """
    Pin an original RFUD candle archive for analysis without instrument modeling.
    """

    archive_sha256: Revision
    bars: int = Field(ge=1, le=366 * 24)


class ResolvedData(DataSelection):
    """
    Bind an explicit time range and ordered series to the exact selected files.
    """

    start_ns: Nanos = Field(...)
    end_ns: Nanos = Field(...)
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    warnings: list[str]

    iss_hourly: list[HourlyArchive] | None = Field(
        default=None,
        min_length=1,
        max_length=6,
        exclude_if=lambda value: value is None,
    )


def _definition(
    source: ParquetDataCatalog,
    identifier: str,
    start: int,
    end: int,
    warnings: list[str],
) -> tuple[Path, tuple[str, str]]:
    definitions = sorted(source.instruments([identifier]), key=lambda item: item.ts_init)
    if not definitions or str(definitions[0].id) != identifier:
        raise ValueError(f"Expected one instrument definition for {identifier}")
    definition = definitions[0]
    if len(definitions) > 1 or (
        isinstance(definition, FuturesContract) and (definition.info or {}).get(MARGIN_RECEIPT)
    ):
        check_versions(definitions, start, end, warnings)

    if isinstance(definition, (FuturesContract, OptionContract)) and (definition.info or {}).get(
        "moex_static_card",
    ):
        if not definition.activation_ns <= start <= end < definition.expiration_ns:
            raise ValueError(
                f"{identifier}: outside verified contract window or on futures expiry day",
            )

        if definition.info.get("contract_model") == "static_at_start":
            received = definition.info["card_received_ns"]
            warnings.append(
                f"{identifier} static_at_start assumes terms observed at {received} were "
                "constant. This scenario uses hindsight and cannot establish historical returns.",
            )
        else:
            if definition.ts_init > start:
                warnings.append(
                    f"{identifier}: orders before {definition.ts_init} will be denied. "
                    "Republish with contract_model=static_at_start for a retrospective scenario.",
                )
            warnings.append(
                f"{identifier} uses retrospective static terms observed at {definition.ts_init}. "
                "No historical margin, expiry processing or point-in-time specification.",
            )
    elif definition.ts_init > start:
        if not isinstance(definition, Equity):
            raise ValueError(f"No historical definition for {identifier}")
        warnings.append(f"{identifier} uses retrospective static equity specifications")

    instrument_type = getattr(NautilusInstrumentType, type(definition).__name__)
    paths = source.query_files(instrument_type, [identifier])
    if len(paths) != 1:
        raise ValueError(f"Ambiguous instrument files for {identifier}")
    return Path(paths[0]), (str(definition.price_precision), str(definition.size_precision))


def _replay_bounds(
    root: Path,
    selection: DataSelection,
    coverage: list[list[tuple[int, int]]],
) -> tuple[int, int] | None:
    # The first status for each leg stays in effect until changed.
    kinds = {row.kind for row in selection.series}
    if kinds not in ({"status", "depth"}, {"status", "depth", "quotes"}):
        return None

    spans = dict(zip(selection.series, coverage, strict=True))
    initial = {
        row.instrument_id: min(lo for lo, _ in intervals)
        for row, intervals in spans.items()
        if row.kind == "status"
    }
    books = {row: intervals for row, intervals in spans.items() if row.kind != "status"}
    first = min(initial.values())

    if (
        set(initial) != {row.instrument_id for row in books}
        or int(selection.start_ns) != first
        or any(
            initial[row.instrument_id] >= min(lo for lo, _ in intervals)
            for row, intervals in books.items()
        )
    ):
        return None

    # Only a pinned recording derives quotes from these same books. Other
    # catalogs may contain independent quote feeds with shorter coverage.
    depth = {row: intervals for row, intervals in books.items() if row.kind == "depth"}
    if (
        selection.catalog_revision
        and (root / "recording.json").is_file()
        and {row.instrument_id for row in depth} == set(initial)
    ):
        books = depth
    return first, min(max(hi for _, hi in intervals) for intervals in books.values())


def _bounds(
    root: Path,
    source: ParquetDataCatalog,
    selection: DataSelection,
) -> tuple[int, int, list[str]]:
    has_bars = any(row.kind == "bars" for row in selection.series)
    coverage = [
        source.get_intervals(_TYPES[item.kind], item.identifier)
        for item in selection.series
        if item.kind != "status" or not has_bars
    ]

    if not all(coverage):
        raise ValueError("Missing research series")

    first = max(min(lo for lo, _ in spans) for spans in coverage)
    last = min(max(hi for _, hi in spans) for spans in coverage)
    if not selection.moex_calendar and selection.start_ns != "earliest":
        bounds = _replay_bounds(root, selection, coverage)
        if bounds:
            first, last = bounds

    if selection.moex_calendar:
        first = min(lo for spans in coverage for lo, _ in spans)
        last = max(hi for spans in coverage for _, hi in spans)
    start = first if selection.start_ns == "earliest" else int(selection.start_ns)
    end = last if selection.end_ns == "latest" else int(selection.end_ns)
    if not first <= start <= end <= last:
        raise ValueError("No common coverage for the requested interval")

    warnings = [
        "Generic venue only. No dated MOEX clearing, cash funding or corporate actions.",
        "File coverage does not guarantee complete or duplicate-free events.",
        WINDOW_WARNING,
    ]

    if selection.moex_calendar:
        if start != first:
            raise ValueError("MOEX L3 replay must start from the first catalog receipt")
        warnings[0] = "Native MOEX clearing uses operator-supplied terms and daily fixings."
        warnings.extend(_calendar_warnings(root, selection.moex_calendar, end, last))
    return start, end, warnings


def _calendar_warnings(root: Path, digest: str, end: int, last: int) -> list[str]:
    warnings = []
    calendar = load_calendar(root, digest)
    if calendar.assumptions:
        warnings.append(f"Operator assumptions: {calendar.assumptions}")

    if calendar.observed_l3_end_ns is not None:
        warnings.append(f"Modeled execution after {calendar.observed_l3_end_ns} ns.")

    if calendar.market_end_ns is not None:
        if end != last or end != calendar.market_end_ns:
            raise ValueError("Expected the final L3 receipt before post-market clearing")
        warnings.append(
            f"L3 ends at {end} ns. Settlement only through {calendar.samples[-1]['at']} ns.",
        )

    if calendar.rfud:
        retrospective = calendar.rfud_timing == "retrospective"
        verify_perpetual_archive(
            root / "moex",
            calendar.rfud,
            calendar.clearing,
            retrospective=retrospective,
        )

        if retrospective:
            warnings.append("RFUD matched retrospectively. Historical availability is unverified.")
    elif calendar.perpetuals:
        warnings.append("Perpetual fixings were not cross-checked against RFUD archives.")
    return warnings


def _files(
    root: Path,
    source: ParquetDataCatalog,
    selection: DataSelection,
) -> tuple[int, int, list[str], set[Path]]:
    start, end, warnings = _bounds(root, source, selection)
    files: set[Path] = set()

    for item in selection.series:
        kind = _TYPES[item.kind]
        paths = source.query_files(kind, [item.identifier], start, end)
        if not paths:
            raise ValueError(f"No overlapping files for {item.kind} {item.identifier}")

        if len(paths) > 1:
            warnings.append(f"Check gaps between files for {item.kind} {item.identifier}")
        files.update(Path(name) for name in paths)

    precisions = {}
    for identifier in sorted({item.instrument_id for item in selection.series}):
        path, precisions[identifier] = _definition(source, identifier, start, end, warnings)
        files.add(path)

    _validate_files(root, files)
    _check_statuses(source, selection, start, end, warnings)
    for item in selection.series:
        metadata = source.query_metadata(_TYPES[item.kind], [item.identifier], start, end)
        if not metadata:
            raise ValueError(
                f"No receipts for {item.kind} {item.identifier} in the requested interval",
            )

        if any(
            row.get("instrument_id") != item.instrument_id
            or (item.kind == "bars" and row.get("bar_type") != item.identifier)
            for row in metadata.values()
        ):
            raise ValueError(f"Inconsistent catalog metadata for {item.identifier}")

        if item.kind == "bars" and any(
            (row.get("price_precision"), row.get("size_precision"))
            != precisions[item.instrument_id]
            for row in metadata.values()
        ):
            raise ValueError(f"Bar precision differs from native instrument for {item.identifier}")
    return start, end, warnings, files


def _check_statuses(
    source: ParquetDataCatalog,
    selection: DataSelection,
    start: int,
    end: int,
    warnings: list[str],
) -> None:
    bars = {
        row.instrument_id
        for row in selection.series
        if row.kind == "bars" and row.instrument_id.endswith("-SPBFUT.MOEX")
    }
    statuses = {row.instrument_id for row in selection.series if row.kind == "status"}
    for key in sorted(bars):
        if key not in statuses:
            warnings.append(f"{key}: no InstrumentStatus selected. Halts are not modeled.")
            continue
        rows = source.query_instrument_statuses([key], start, end)
        if not rows or rows[0].ts_init != start:
            raise ValueError(f"{key}: missing initial trading status")

        if rows[0].reason == SCHEDULE:
            warnings.append(f"{key}: {SCHEDULE}. Assumes no unscheduled halts or holidays.")
        else:
            warnings.append(f"{key}: caller-supplied statuses. Archive completeness unverified.")


def _validate_files(root: Path, files: set[Path]) -> None:
    for path in files:
        if (
            path.parent.parent.parent != Path("data")
            or path.suffix != ".parquet"
            or (root / path).resolve(strict=True) != root / path
        ):
            raise ValueError("Invalid research catalog path")

    if sum((root / path).stat().st_size for path in files) > _MAX_SNAPSHOT_BYTES:
        raise ValueError("Research snapshot exceeds 2 GiB")


def _digest(
    root: Path,
    selection: DataSelection,
    files: set[Path],
    recording: dict[str, str] | None = None,
) -> str:
    hashes = {}

    for path in files:
        with (root / path).open("rb") as stream:
            hashes[path.as_posix()] = hashlib.file_digest(stream, "sha256").hexdigest()

    if recording is not None and any(
        recording.get(path) != digest for path, digest in hashes.items()
    ):
        raise ValueError("Recording files differ from pinned manifest")
    # Preserve pre-calendar snapshot identities for ordinary research jobs.
    selected = selection.model_dump()
    del selected["catalog_revision"]
    if selection.moex_calendar is None:
        del selected["moex_calendar"]
    manifest = {"selection": selected, "files": hashes}
    return hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()


def resolve_data(catalog: Path, selection: DataSelection, instruments: set[str]) -> ResolvedData:
    """
    Resolve authorized series to their common receipt-time range and content digest.
    """
    for item in selection.series:
        _check_instrument(instruments, item.instrument_id)
    root = catalog.resolve(strict=True)
    source = ParquetDataCatalog(str(root))
    start, end, warnings, files = _files(root, source, selection)

    resolved = DataSelection(
        series=selection.series,
        start_ns=str(start),
        end_ns=str(end),
        moex_calendar=selection.moex_calendar,
        catalog_revision=selection.catalog_revision,
    )

    # Recordings allow independent series selections within a content-addressed
    # manifest. Calendar and scheduled-status publications pin a single selection.
    recording = None

    if selection.catalog_revision and (root / "recording.json").exists():
        raw = read_archive(root / "recording.json", 32 * 1024**2)
        if hashlib.sha256(raw).hexdigest() != selection.catalog_revision:
            raise ValueError("Recording manifest differs from pinned revision")
        recording = json.loads(raw)
        if not isinstance(recording, dict) or set(recording) != {
            path.relative_to(root).as_posix() for path in root.rglob("*.parquet")
        }:
            raise ValueError("Invalid recording manifest")

    digest = _digest(root, resolved, files, recording)

    if (
        selection.catalog_revision
        and digest != selection.catalog_revision
        and (
            selection.moex_calendar
            or (root / "moex").exists()
            or (recording is None and source.list_instruments(NautilusDataType.InstrumentStatus))
        )
    ):
        raise ValueError("MOEX revision differs from pinned selection")

    return ResolvedData(
        **resolved.model_dump(),
        warnings=warnings,
        sha256=digest,
    )


def snapshot_data(catalog: Path, data: ResolvedData, destination: Path) -> None:
    """
    Copy only pinned inputs to an empty worker directory and verify both copies.
    """
    if destination.is_symlink() or any(destination.iterdir()):
        raise ValueError("Expected an empty research snapshot directory")

    root = catalog.resolve(strict=True)

    selection = DataSelection(
        series=data.series,
        start_ns=data.start_ns,
        end_ns=data.end_ns,
        moex_calendar=data.moex_calendar,
        catalog_revision=data.catalog_revision,
    )

    _, _, _, files = _files(root, ParquetDataCatalog(str(root)), selection)
    if _digest(root, selection, files) != data.sha256:
        raise ValueError("Research inputs changed before snapshot")

    if data.moex_calendar:
        relative = Path("moex") / f"{data.moex_calendar}.json"
        (destination / "moex").mkdir()
        shutil.copyfile(root / relative, destination / relative)
        calendar = load_calendar(destination, data.moex_calendar)
        if calendar.rfud:
            for entry in calendar.rfud:
                name = Page.model_validate(entry).archive_sha256 + ".issday"
                shutil.copyfile(
                    root / "moex" / name,
                    destination / "moex" / name,
                    follow_symlinks=False,
                )
            verify_perpetual_archive(
                destination / "moex",
                calendar.rfud,
                calendar.clearing,
                retrospective=calendar.rfud_timing == "retrospective",
            )

    for path in files:
        target = destination / path
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / path, target)

    instruments = {item.instrument_id for item in data.series}

    if (
        _digest(destination, selection, files) != data.sha256
        or resolve_data(root, selection, instruments) != data
    ):
        raise ValueError("Research inputs changed during snapshot")


def revision_root(default: Path, jobs: Path, selection: DataSelection) -> Path:
    """
    Locate an immutable publication in the API and worker's shared job directory.
    """
    if not selection.catalog_revision:
        return default
    root = jobs.parent / "catalog-revisions" / selection.catalog_revision
    if root.is_symlink() or not root.is_dir():
        raise ValueError("Unknown catalog revision")
    return root


def _model_contracts(root: Path, data: ResolvedData) -> None:
    # Operate only on a private verified snapshot. The receipt of the actual
    # exchange card stays in the source catalog and in the scenario metadata.
    source = ParquetDataCatalog(str(root))
    start = int(data.start_ns)
    modeled = []

    for item in source.instruments():
        if not isinstance(item, (FuturesContract, OptionContract)):
            continue

        if not (item.info or {}).get("moex_static_card") or item.ts_init <= start:
            continue
        fields = item.to_dict()

        fields["info"] = {
            **item.info,
            "contract_model": "static_at_start",
            "card_received_ns": str(item.ts_init),
        }

        fields["ts_init"] = fields["ts_event"] = start
        contract = type(item).from_dict(fields)
        kind = getattr(NautilusInstrumentType, type(item).__name__)
        (name,) = source.query_files(kind, [str(item.id)])
        path = root / name
        if path.resolve(strict=True) != path or not path.is_relative_to(root / "data"):
            raise ValueError("Invalid snapshot definition path")
        path.unlink()
        modeled.append(contract)

    if not modeled:
        raise ValueError("No auto-resolved retrospective contracts in selection")
    source.write_instruments(modeled)


def publish_selection(  # noqa: PLR0913 - Explicit independent modeling choices.
    staging: Path,
    jobs: Path,
    selection: DataSelection,
    instruments: set[str],
    *,
    model_static: bool = False,
    status_panel: StatusPanel | None = None,
) -> ResolvedData:
    """
    Publish an exact panel of staged bars and verified definitions by content digest.
    """
    if (
        selection.catalog_revision
        or selection.moex_calendar
        or any(item.kind != "bars" for item in selection.series)
    ):
        raise ValueError("Expected staged bars without a calendar or revision")
    return _publish_snapshot(
        staging,
        jobs,
        selection,
        instruments,
        model_static=model_static,
        status_panel=status_panel,
    )


def publish_calendar(
    staging: Path,
    jobs: Path,
    selection: DataSelection,
    instruments: set[str],
) -> ResolvedData:
    """
    Pin an operator-provided L3 calendar separately from imported market bars.
    """
    if (
        selection.catalog_revision
        or not selection.moex_calendar
        or not any(item.kind == "deltas" for item in selection.series)
        or any(item.kind not in {"deltas", "status", "bars", "quotes"} for item in selection.series)
    ):
        raise ValueError("Expected unpinned L3 series and calendar")
    return _publish_snapshot(staging, jobs, selection, instruments, model_static=False)


def _publish_snapshot(  # noqa: PLR0913 - Shared immutable publication path.
    staging: Path,
    jobs: Path,
    selection: DataSelection,
    instruments: set[str],
    *,
    model_static: bool,
    status_panel: StatusPanel | None = None,
) -> ResolvedData:
    data = resolve_data(staging, selection, instruments)
    revisions = jobs.parent / "catalog-revisions"
    revisions.mkdir(mode=0o700, exist_ok=True)
    target = revisions / data.sha256
    if model_static or status_panel or not target.exists():
        with TemporaryDirectory(dir=revisions) as directory:
            output = Path(directory) / "snapshot"
            output.mkdir()
            snapshot_data(staging, data, output)
            if model_static:
                _model_contracts(output, data)

            if status_panel:
                ids = sorted({item.instrument_id for item in selection.series})
                write_statuses(output, status_panel, set(ids), int(data.start_ns), int(data.end_ns))

                selection = DataSelection(
                    start_ns=data.start_ns,
                    end_ns=data.end_ns,
                    series=[SeriesSpec(kind="status", instrument_id=key) for key in ids]
                    + data.series,
                )

            if model_static or status_panel:
                data = resolve_data(output, selection, instruments)
                target = revisions / data.sha256
            try:
                output.rename(target)
            except OSError:
                if not target.is_dir():
                    raise
    pinned = data.model_copy(update={"catalog_revision": data.sha256})
    request = DataSelection.model_validate(pinned.model_dump(exclude={"warnings", "sha256"}))
    if resolve_data(revision_root(staging, jobs, request), request, instruments) != pinned:
        raise ValueError("Published snapshot verification failed")
    return pinned


def verify_published_bars(root: Path, data: ResolvedData, iterations: object) -> None:
    """
    Count selected bars and status receipts independently of native execution.
    """
    source = ParquetDataCatalog(str(root))
    expected = sum(
        len(
            source.query(
                _TYPES[item.kind],
                [item.identifier],
                int(data.start_ns),
                int(data.end_ns),
            ),
        )
        for item in data.series
    )

    if iterations != expected:
        raise RuntimeError(
            f"Incomplete published replay, expected {expected} bars and status events",
        )

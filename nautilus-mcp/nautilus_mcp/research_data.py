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
from typing import Literal
from typing import Self

from pydantic import BaseModel
from pydantic import Field
from pydantic import model_validator

from nautilus_mcp.history import DATA_TYPES
from nautilus_mcp.history import Interval
from nautilus_mcp.history import Kind
from nautilus_mcp.history import Nanos
from nautilus_mcp.history import _check_instrument
from nautilus_mcp.moex_calendar import load_calendar
from nautilus_trader.model import Equity
from nautilus_trader.model import NautilusDataType
from nautilus_trader.model import NautilusInstrumentType
from nautilus_trader.persistence import ParquetDataCatalog


_MAX_SNAPSHOT_BYTES = 2 * 1024**3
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


class ResolvedData(DataSelection):
    """
    Bind an explicit time range and ordered series to the exact selected files.
    """

    start_ns: Nanos = Field(...)
    end_ns: Nanos = Field(...)
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    warnings: list[str]


def _definition(
    source: ParquetDataCatalog,
    identifier: str,
    start: int,
    warnings: list[str],
) -> Path:
    definitions = source.instruments([identifier])
    if len(definitions) != 1 or str(definitions[0].id) != identifier:
        raise ValueError(f"Expected one instrument definition for {identifier}")
    definition = definitions[0]
    if definition.ts_init > start:
        if not isinstance(definition, Equity):
            raise ValueError(f"No historical definition for {identifier}")
        warnings.append(f"{identifier} uses retrospective static equity specifications")

    instrument_type = getattr(NautilusInstrumentType, type(definition).__name__)
    paths = source.query_files(instrument_type, [identifier])
    if len(paths) != 1:
        raise ValueError(f"Ambiguous instrument files for {identifier}")
    return Path(paths[0])


def _bounds(
    root: Path,
    source: ParquetDataCatalog,
    selection: DataSelection,
) -> tuple[int, int, list[str]]:
    coverage = [
        source.get_intervals(_TYPES[item.kind], item.identifier) for item in selection.series
    ]

    if not all(coverage):
        raise ValueError("Missing research series")

    first = max(min(lo for lo, _ in spans) for spans in coverage)
    last = min(max(hi for _, hi in spans) for spans in coverage)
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
        "The engine filters ts_init. Strategy code can read whole overlapping files.",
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

    if calendar.market_end_ns is not None:
        if end != last or end != calendar.market_end_ns:
            raise ValueError("Expected the final L3 receipt before post-market clearing")
        warnings.append(
            f"L3 ends at {end} ns. Settlement only through {calendar.samples[-1]['at']} ns.",
        )

    if calendar.rfud:
        from nautilus_mcp.settlements import verify_perpetual_archive  # noqa: PLC0415

        verify_perpetual_archive(root / "moex", calendar.rfud, calendar.clearing)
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

    for identifier in sorted({item.instrument_id for item in selection.series}):
        files.add(_definition(source, identifier, start, warnings))

    _validate_files(root, files)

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
    return start, end, warnings, files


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


def _digest(root: Path, selection: DataSelection, files: set[Path]) -> str:
    hashes = {}

    for path in files:
        with (root / path).open("rb") as stream:
            hashes[path.as_posix()] = hashlib.file_digest(stream, "sha256").hexdigest()
    # Preserve pre-calendar snapshot identities for ordinary research jobs.
    selected = selection.model_dump()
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
    )

    return ResolvedData(
        **resolved.model_dump(),
        warnings=warnings,
        sha256=_digest(root, resolved, files),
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
    )

    _, _, _, files = _files(root, ParquetDataCatalog(str(root)), selection)
    if _digest(root, selection, files) != data.sha256:
        raise ValueError("Research inputs changed before snapshot")

    if data.moex_calendar:
        relative = Path("moex") / f"{data.moex_calendar}.json"
        (destination / "moex").mkdir()
        shutil.copyfile(root / relative, destination / relative)
        load_calendar(destination, data.moex_calendar)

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

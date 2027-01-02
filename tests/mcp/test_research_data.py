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
Exercise content-pinned research snapshots against the native catalog.
"""

import hashlib
import json
import shutil
from pathlib import Path

import pytest
from nautilus_mcp.research_data import DataSelection
from nautilus_mcp.research_data import ResolvedData
from nautilus_mcp.research_data import SeriesSpec
from nautilus_mcp.research_data import publish_selection
from nautilus_mcp.research_data import resolve_data
from nautilus_mcp.research_data import revision_root
from nautilus_mcp.research_data import snapshot_data
from nautilus_mcp.research_data import verify_published_bars
from nautilus_mcp.research_window import snapshot_window

from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.persistence import ParquetDataCatalog


KEY = "SBER-TQBR.MOEX"
HOUR = SeriesSpec(kind="bars", instrument_id=KEY, interval="1-HOUR")
MINUTE = SeriesSpec(kind="bars", instrument_id=KEY, interval="1-MINUTE")
PANEL = DataSelection(series=[HOUR, MINUTE])


def _write(source: ParquetDataCatalog, item: SeriesSpec, *times: int) -> None:
    price = Price.from_str("10.00")
    size = Quantity.from_int(10)
    kind = BarType.from_str(item.identifier)
    source.write_bars([Bar(kind, price, price, price, price, size, t - 1, t) for t in times])


@pytest.fixture
def catalog(tmp_path: Path, share_definition: dict) -> Path:
    """
    Prepare two overlapping series and unrelated data.
    """
    root = tmp_path / "source"
    root.mkdir()
    source = ParquetDataCatalog(str(root))
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1)
    source.write_instruments(shares)
    _write(source, HOUR, 10, 11)
    _write(source, HOUR, 20, 25, 30)
    _write(source, MINUTE, 25, 30, 35)
    _write(source, SeriesSpec(kind="bars", instrument_id=KEY, interval="2-HOUR"), 10, 40)
    return root


def test_snapshot_intersection(catalog: Path, tmp_path: Path) -> None:
    """
    Preserve inclusive receipt-time endpoints and exclude files outside the selection.
    """
    data = resolve_data(catalog, PANEL, {KEY})
    assert (data.start_ns, data.end_ns) == ("25", "30")
    assert ResolvedData.model_validate_json(data.model_dump_json()) == data

    output = tmp_path / "worker"
    output.mkdir()
    snapshot_data(catalog, data, output)
    assert len(list(output.rglob("*.parquet"))) == 3
    assert resolve_data(output, PANEL, {KEY}) == data

    # An existing ordinary snapshot must retain its pre-calendar digest.
    manifest = {
        "selection": {
            "series": [item.model_dump() for item in PANEL.series],
            "start_ns": "25",
            "end_ns": "30",
        },
        "files": {
            path.relative_to(output).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in output.rglob("*.parquet")
        },
    }

    assert hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest() == data.sha256

    _write(ParquetDataCatalog(str(catalog)), HOUR, 45, 50)
    assert resolve_data(catalog, DataSelection(series=PANEL.series, end_ns="30"), {KEY}) == data


def test_invalid_selections(catalog: Path) -> None:
    """
    Fail closed on unauthorized, ambiguous and unsupported requests.
    """
    with pytest.raises(ValueError, match="Unknown MOEX"):
        resolve_data(catalog, PANEL, set())
    with pytest.raises(ValueError, match="common coverage"):
        resolve_data(catalog, DataSelection(series=PANEL.series, start_ns="22"), {KEY})
    with pytest.raises(ValueError, match="Duplicate"):
        DataSelection(series=[HOUR, HOUR])
    with pytest.raises(ValueError, match="interval"):
        SeriesSpec(kind="quotes", instrument_id=KEY, interval="1-HOUR")
    with pytest.raises(ValueError, match="interval"):
        SeriesSpec(kind="bars", instrument_id=KEY)
    with pytest.raises(ValueError, match="Extra inputs"):
        DataSelection.model_validate({"series": [MINUTE], "file": "arbitrary.parquet"})

    shutil.rmtree(catalog / "data" / "equity")
    with pytest.raises(ValueError, match="instrument definition"):
        resolve_data(catalog, PANEL, {KEY})


def test_snapshot_detects_changes(
    catalog: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject input replacement both before and during snapshot creation.
    """
    data = resolve_data(catalog, PANEL, {KEY})
    destination = tmp_path / "worker"
    destination.mkdir()
    copy = shutil.copyfile

    def change_file(source: Path, target: Path) -> None:
        copy(source, target)
        if source.parent.name == MINUTE.identifier:
            source.unlink()
            _write(ParquetDataCatalog(str(catalog)), MINUTE, 25, 26, 30, 35)

    monkeypatch.setattr(shutil, "copyfile", change_file)
    with pytest.raises(ValueError, match="changed during"):
        snapshot_data(catalog, data, destination)
    retry = tmp_path / "retry"
    retry.mkdir()
    with pytest.raises(ValueError, match="changed before"):
        snapshot_data(catalog, data, retry)
    assert not list(retry.iterdir())


def test_snapshot_size(catalog: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Fail before hashing or copying oversize selections.
    """
    monkeypatch.setattr("nautilus_mcp.research_data._MAX_SNAPSHOT_BYTES", 1)
    with pytest.raises(ValueError, match="2 GiB"):
        resolve_data(catalog, PANEL, {KEY})


def test_retrospective_equity(catalog: Path, share_definition: dict) -> None:
    """
    Flag a static listing captured after the start of the backtest.
    """
    shutil.rmtree(catalog / "data" / "equity")
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 100)
    ParquetDataCatalog(str(catalog)).write_instruments(shares)
    data = resolve_data(catalog, PANEL, {KEY})
    assert any("retrospective" in warning for warning in data.warnings)


def test_snapshot_empty_window(catalog: Path) -> None:
    """
    Reject an interval with no receipts even when a file spans the whole window.
    """
    gap = DataSelection(series=[HOUR], start_ns="21", end_ns="24")
    with pytest.raises(ValueError, match="No receipts"):
        resolve_data(catalog, gap, {KEY})


def test_snapshot_rejects_linked_inputs(catalog: Path, tmp_path: Path) -> None:
    """
    Prevent an external file from appearing in a snapshot through a symbolic link.
    """
    file = next((catalog / "data" / "bars" / MINUTE.identifier).glob("*.parquet"))
    outside = file.rename(tmp_path / file.name)
    file.symlink_to(outside)
    with pytest.raises(ValueError, match=r"catalog path|Missing research series"):
        resolve_data(catalog, PANEL, {KEY})


def test_publish_revision(catalog: Path, tmp_path: Path) -> None:
    """
    Preserve selected inputs across further staging changes, retries and worker copies.
    """
    jobs = tmp_path / "jobs.sqlite"
    data = publish_selection(catalog, jobs, PANEL, {KEY})
    assert data.catalog_revision == data.sha256
    assert publish_selection(catalog, jobs, PANEL, {KEY}) == data
    root = revision_root(catalog, jobs, data)
    assert root != catalog
    verify_published_bars(root, data, 4)
    with pytest.raises(RuntimeError, match="expected 4 bars"):
        verify_published_bars(root, data, 3)
    shutil.rmtree(catalog)
    output = tmp_path / "worker"
    output.mkdir()
    snapshot_data(root, data, output)
    assert len(list(output.rglob("*.parquet"))) == 3
    with pytest.raises(ValueError, match="Unknown catalog"):
        revision_root(catalog, jobs, DataSelection(series=[HOUR], catalog_revision="0" * 64))
    with pytest.raises(ValueError, match="staged bars"):
        publish_selection(catalog, jobs, data, {KEY})
    with pytest.raises(ValueError, match="catalog_revision"):
        DataSelection(series=[HOUR], catalog_revision="../source")


def test_reject_inconsistent_bar_precision(catalog: Path) -> None:
    """
    Reject otherwise exact prices whose precision shuts down native matching.
    """
    price = Price.from_str("10.000000000")
    series = SeriesSpec(kind="bars", instrument_id=KEY, interval="10-MINUTE")
    kind = BarType.from_str(series.identifier)
    bar = Bar(kind, price, price, price, price, Quantity.from_int(1), 49, 50)
    ParquetDataCatalog(str(catalog)).write_bars([bar])
    with pytest.raises(ValueError, match="Bar precision"):
        resolve_data(catalog, DataSelection(series=[series]), {KEY})


def test_worker_window(catalog: Path, tmp_path: Path) -> None:
    """
    Hide receipts on both sides of the common window without modifying pinned files.
    """
    data = resolve_data(catalog, PANEL, {KEY})
    output = tmp_path / "bounded"
    output.mkdir()
    snapshot_window(catalog, data, output)
    rows = ParquetDataCatalog(str(output)).query_bars()

    for spec in PANEL.series:
        assert sorted(
            (b.ts_event, b.ts_init) for b in rows if str(b.bar_type) == spec.identifier
        ) == [(24, 25), (29, 30)]
    assert resolve_data(catalog, PANEL, {KEY}) == data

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
Limit the verified worker copy before exposing it to user code.
"""

from pathlib import Path

from nautilus_mcp.research_data import _TYPES
from nautilus_mcp.research_data import ResolvedData
from nautilus_mcp.research_data import snapshot_data
from nautilus_trader.model import NautilusInstrumentType
from nautilus_trader.persistence import ParquetDataCatalog


def snapshot_window(root: Path, data: ResolvedData, destination: Path) -> None:
    """
    Preserve input hashes and clip only the private, verified Parquet files.
    """
    snapshot_data(root, data, destination)
    source = ParquetDataCatalog(str(destination))
    start, end = int(data.start_ns), int(data.end_ns)

    for item in data.series:
        kind = _TYPES[item.kind]
        key = item.identifier
        spans = source.get_intervals(kind, key)
        if any(lo < start for lo, _ in spans):
            source.delete_data_range(kind, key, end=start - 1)

        if any(hi > end for _, hi in spans):
            source.delete_data_range(kind, key, start=end + 1)

        retained = source.get_intervals(kind, key)
        if not retained or any(lo < start or hi > end for lo, hi in retained):
            raise ValueError(f"No valid bounded snapshot for {item.kind} {key}")

    for identifier in sorted({item.instrument_id for item in data.series}):
        definitions = sorted(source.instruments([identifier]), key=lambda item: item.ts_init)
        if len(definitions) <= 1:
            continue

        # Only recorded futures margin histories pass multi-version pin validation.
        seed = max(i for i, row in enumerate(definitions) if row.ts_init <= start)
        visible = [row for row in definitions[seed:] if row.ts_init <= end]
        if len(visible) == len(definitions):
            continue
        kind_id = getattr(NautilusInstrumentType, type(visible[0]).__name__)
        (path,) = source.query_files(kind_id, [identifier])
        (destination / path).unlink()
        source.write_instruments(visible)
        retained_versions = sorted(source.instruments([identifier]), key=lambda item: item.ts_init)
        if [item.to_dict() for item in retained_versions] != [item.to_dict() for item in visible]:
            raise ValueError(f"Margin history changed while clipping {identifier}")

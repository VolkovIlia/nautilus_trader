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
Test Tardis CSV conversion behavior.
"""

from pathlib import Path

import pytest

from nautilus_trader.adapters.tardis import convert_tardis_options_chain_csv
from nautilus_trader.adapters.tardis import load_tardis_deltas
from nautilus_trader.adapters.tardis import load_tardis_depth_from_snapshot5
from nautilus_trader.adapters.tardis import load_tardis_depth_from_snapshot25
from nautilus_trader.adapters.tardis import load_tardis_options_chain
from nautilus_trader.adapters.tardis import load_tardis_quotes
from nautilus_trader.adapters.tardis import load_tardis_trades
from nautilus_trader.adapters.tardis import stream_tardis_batched_deltas
from nautilus_trader.adapters.tardis import stream_tardis_deltas
from nautilus_trader.adapters.tardis import stream_tardis_depth_from_snapshot5
from nautilus_trader.adapters.tardis import stream_tardis_depth_from_snapshot25
from nautilus_trader.adapters.tardis import stream_tardis_options_chain
from nautilus_trader.adapters.tardis import stream_tardis_quotes
from nautilus_trader.adapters.tardis import stream_tardis_trades


def test_convert_options_chain_csv_raises_for_missing_catalog_directory(tmp_path: Path) -> None:
    """
    Raise a Python error instead of panicking when the catalog directory is missing.
    """
    catalog_path = tmp_path / "missing"

    with pytest.raises(ValueError, match="failed to open local storage directory") as exc_info:
        convert_tardis_options_chain_csv([], catalog_path)

    assert str(exc_info.value) == (
        f"failed to open local storage directory '{catalog_path}'; "
        "create it if it does not exist and check access permissions"
    )
    assert not catalog_path.exists()


@pytest.mark.parametrize(
    "loader",
    [
        load_tardis_deltas,
        load_tardis_depth_from_snapshot5,
        load_tardis_depth_from_snapshot25,
        load_tardis_quotes,
        load_tardis_trades,
        load_tardis_options_chain,
        stream_tardis_deltas,
        stream_tardis_batched_deltas,
        stream_tardis_depth_from_snapshot5,
        stream_tardis_depth_from_snapshot25,
        stream_tardis_quotes,
        stream_tardis_trades,
        stream_tardis_options_chain,
    ],
)
@pytest.mark.parametrize("precision_kwarg", ["price_precision", "size_precision"])
@pytest.mark.parametrize("precision", [17, 18, 20])
def test_tardis_csv_loaders_and_streamers_reject_out_of_range_precision(
    tmp_path: Path,
    loader: object,
    precision_kwarg: str,
    precision: int,
) -> None:
    """
    Test Tardis CSV loaders and streamers reject precisions above FIXED_PRECISION.
    """
    dummy_csv = tmp_path / "dummy.csv"
    with pytest.raises(ValueError, match="precision"):
        loader(dummy_csv, **{precision_kwarg: precision})


@pytest.mark.parametrize("precision_kwarg", ["price_precision", "size_precision"])
@pytest.mark.parametrize("precision", [17, 18, 20])
def test_convert_options_chain_csv_rejects_out_of_range_precision(
    tmp_path: Path,
    precision_kwarg: str,
    precision: int,
) -> None:
    """
    Test convert_tardis_options_chain_csv rejects precisions above FIXED_PRECISION.
    """
    with pytest.raises(ValueError, match="precision"):
        convert_tardis_options_chain_csv([], tmp_path, **{precision_kwarg: precision})

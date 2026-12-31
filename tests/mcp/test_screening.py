# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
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
Check time-bounded market screening against native weekly worker inputs.
"""

import json
from datetime import date
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.jobs import Trial
from nautilus_mcp.screening import register_screening
from nautilus_mcp.screening import weekly_coverage

from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.persistence import ParquetDataCatalog


KEY = "SBER-TQBR.MOEX"
OTHER = "MISSING-TQBR.MOEX"

TRIAL = Trial(
    instrument_id=KEY,
    signal="trend",
    monday=date(2026, 11, 23),
    fast=2,
    slow=3,
    fee="0.001",
)


def _at(day: int, hour: int) -> int:
    return int(datetime(2026, 11, day, hour, tzinfo=ZoneInfo("Europe/Moscow")).timestamp()) * 10**9


def _bar(day: int, hour: int, close: str = "100.00", volume: int = 10, *, offset: int = 0) -> Bar:
    event = _at(day, hour) + offset
    price = Price.from_str(close)

    return Bar(
        BarType.from_str(f"{KEY}-1-HOUR-LAST-EXTERNAL"),
        price,
        price,
        price,
        price,
        Quantity.from_int(volume),
        event,
        event + 1,
    )


@pytest.fixture
def data(tmp_path: Path, share_definition: dict) -> ParquetDataCatalog:
    """
    Prepare one registered native equity.
    """
    _, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), _at(19, 12))
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments(shares)
    return catalog


@pytest.mark.asyncio
async def test_scan_strict_cutoff_and_volume_baseline(
    data: ParquetDataCatalog,
    tmp_path: Path,
) -> None:
    """
    Exclude a later reversal, the cutoff observation and the current volume.
    """
    data.write_bars(
        [_bar(23, 10), _bar(23, 11), _bar(23, 12, "102.00", 20), _bar(23, 13, "90.00", 30)],
    )
    server = FastMCP("screen")
    register_screening(server, tmp_path, {KEY, OTHER})
    async with create_connected_server_and_client_session(server) as client:

        async def scan(at: int) -> dict:
            response = await client.call_tool(
                "research.scan",
                {"instrument_ids": [KEY, OTHER], "as_of_ns": str(at), "lookback": 2},
            )
            assert not response.isError, response.content
            assert response.structuredContent is not None
            first, second = response.structuredContent["result"]
            assert second["instrument_id"] == OTHER
            assert second["status"] == "invalid"
            return first

        assert (await scan(_at(23, 12) + 1))["status"] == "insufficient"
        signal = await scan(_at(23, 12) + 2)
        assert signal["status"] == "ok"
        assert signal["change_bps"] == "200.00000000"
        assert signal["volume_multiple"] == "2.00000000"
        assert signal["flags"] == ["double_volume", "above_range"]
        assert (await scan(_at(23, 13) + 2))["flags"] == ["double_volume", "below_range"]
        stale = await scan(_at(23, 14) + 2)
        assert stale["status"] == "stale"
        assert not stale["flags"]

        for keys in [[KEY, KEY], [], ["../bad"], [KEY] * 33]:
            assert (
                await client.call_tool(
                    "research.scan",
                    {"instrument_ids": keys, "as_of_ns": str(_at(23, 14))},
                )
            ).isError


@pytest.mark.asyncio
@pytest.mark.parametrize(("exit_hour", "issues"), [(15, ["exit"]), (16, []), (18, [])])
async def test_preflight_matches_worker(
    data: ParquetDataCatalog,
    tmp_path: Path,
    exit_hour: int,
    issues: list[str],
) -> None:
    """
    A mark after the entry window must also be eligible for a Friday exit.
    """
    data.write_bars([_bar(20, 10), _bar(20, 11), _bar(20, 12), _bar(23, 10), _bar(27, exit_hour)])
    report = weekly_coverage(data, TRIAL)
    assert report.issues == issues
    assert report.warmup == 3
    server = FastMCP("screen")
    register_screening(server, tmp_path, {KEY, OTHER})
    async with create_connected_server_and_client_session(server) as client:
        trial = TRIAL.model_dump(mode="json")
        response = await client.call_tool(
            "research.preflight",
            {"trials": [trial, trial | {"slow": 4}, trial | {"instrument_id": OTHER}]},
        )
        assert response.structuredContent is not None
        first, second, third = response.structuredContent["result"]
        assert first == report.model_dump()
        assert second["issues"] == ["warmup", *issues]
        assert third["issues"] == ["invalid_data"]
        assert (
            await client.call_tool(
                "research.preflight",
                {"trials": [trial | {"monday": "2026-11-24"}]},
            )
        ).isError


def test_preflight_rejects_late_exit_and_early_entry(data: ParquetDataCatalog) -> None:
    """
    Exclude bars outside the actual strategy trading hours.
    """
    data.write_bars(
        [_bar(20, 10), _bar(20, 11), _bar(20, 12), _bar(23, 9), _bar(27, 18, offset=10**9)],
    )
    assert weekly_coverage(data, TRIAL).issues == ["entry", "exit"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("data")
async def test_screening_requires_research_scope(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject all screening reads when a researcher loses access.
    """
    from mcp.server.auth.provider import AccessToken
    from nautilus_mcp import jobs

    server = FastMCP("screen")
    monkeypatch.setattr(server.settings, "auth", object())
    register_screening(server, tmp_path, {KEY})

    token = AccessToken(
        token="unused",
        subject="analyst",
        client_id="tool",
        scopes=["read", "research"],
        claims={"iss": "https://issuer.example"},
    )

    monkeypatch.setattr(jobs, "get_access_token", lambda: token)

    requests = [
        ("research.scan", {"instrument_ids": [KEY], "as_of_ns": str(_at(23, 11))}),
        ("research.preflight", {"trials": [TRIAL.model_dump(mode="json")]}),
        (
            "research.features",
            {"trial": TRIAL.model_dump(mode="json"), "as_of_ns": str(_at(23, 11))},
        ),
    ]

    async with create_connected_server_and_client_session(server) as client:
        for tool, params in requests:
            assert not (await client.call_tool(tool, params)).isError
        token.scopes = ["read"]

        for tool, params in requests:
            assert (await client.call_tool(tool, params)).isError


@pytest.mark.asyncio
async def test_preflight_rejects_overlapping_hourly_candles(
    data: ParquetDataCatalog,
    tmp_path: Path,
) -> None:
    """
    Reject an old ISS series containing a premature hourly close.
    """
    from nautilus_mcp.history import register_history

    data.write_bars(
        [_bar(20, 10), _bar(20, 11), _bar(20, 12, offset=-(10**9)), _bar(23, 10), _bar(27, 16)],
    )
    with pytest.raises(ValueError, match="Invalid bar chronology"):
        weekly_coverage(data, TRIAL)

    server = FastMCP("screen")
    register_history(server, tmp_path, {KEY})
    register_screening(server, tmp_path, {KEY})
    cutoff = str(_at(20, 13))

    query = {
        "instrument_id": KEY,
        "interval": "1-HOUR",
        "start_ns": str(_at(20, 9)),
        "end_ns": cutoff,
    }

    async with create_connected_server_and_client_session(server) as client:
        raw = await client.call_tool("market.bars", query)
        assert raw.structuredContent is not None
        assert len(raw.structuredContent["result"]) == 3
        assert (await client.call_tool("research.data", query | {"as_of_ns": cutoff})).isError
        scan = await client.call_tool(
            "research.scan",
            {"instrument_ids": [KEY], "as_of_ns": cutoff, "lookback": 2},
        )
        assert scan.structuredContent is not None
        assert scan.structuredContent["result"][0]["status"] == "invalid"


@pytest.mark.asyncio
async def test_reference_checks_warmup_and_native_values(
    data: ParquetDataCatalog,
    tmp_path: Path,
) -> None:
    """
    Reject disagreements even when both sources cover entry and exit.
    """
    path = tmp_path / "source"
    path.mkdir()
    source = ParquetDataCatalog(str(path))
    source.write_instruments(data.instruments([KEY]))
    common = [_bar(20, 10), _bar(20, 11), _bar(20, 12)]
    data.write_bars([*common, _bar(23, 10), _bar(27, 16)])
    source.write_bars([_bar(19, 10), *common, _bar(23, 10, "101.00"), _bar(27, 16, volume=20)])
    assert not weekly_coverage(data, TRIAL).issues
    assert not weekly_coverage(source, TRIAL).issues
    server = FastMCP("screen")
    register_screening(server, tmp_path, {KEY}, reference_catalog=path)
    async with create_connected_server_and_client_session(server) as client:
        response = await client.call_tool(
            "research.preflight",
            {"trials": [TRIAL.model_dump(mode="json")]},
        )
        assert response.structuredContent
        (result,) = response.structuredContent["result"]
        assert result["issues"] == ["reference_only", "price_mismatch", "volume_mismatch"]
        assert result["warmup"] == 3


@pytest.mark.asyncio
async def test_visible_weekly_features(data: ParquetDataCatalog, tmp_path: Path) -> None:
    """
    Exclude unseen receipts and keep the current high outside prior bounds.
    """
    data.write_bars(
        [
            _bar(20, 10),
            _bar(20, 11),
            _bar(23, 10),
            _bar(23, 11, "103.00"),
            _bar(23, 12, "91.00"),
        ],
    )
    server = FastMCP("features")
    register_screening(server, tmp_path, {KEY})
    async with create_connected_server_and_client_session(server) as client:

        async def replay(at: int) -> dict:
            response = await client.call_tool(
                "research.features",
                {"trial": TRIAL.model_dump(mode="json"), "as_of_ns": str(at)},
            )
            assert response.structuredContent is not None, response.content
            return response.structuredContent

        before = await replay(_at(23, 11) + 1)
        assert before["bars"] == 3
        assert before["rows"] == []
        observed = await replay(_at(23, 11) + 2)
        assert observed["bars"] == 4
        assert observed["gaps"] == 1
        (row,) = observed["rows"]
        assert row["close"] == "103.00"
        assert row["ema_fast"] == pytest.approx(102)
        assert row["ema_slow"] == pytest.approx(101.5)
        assert row["prior_upper"] == row["prior_lower"] == 100
        assert row["rsi"] == pytest.approx(100)
        following = await replay(_at(23, 12) + 2)
        assert following["rows"][0] == row
        assert following["rows"][1]["prior_upper"] == 103
        assert following["rows"][1]["prior_lower"] == 100

        for at in [_at(22, 23), _at(27, 20)]:
            response = await client.call_tool(
                "research.features",
                {"trial": TRIAL.model_dump(mode="json"), "as_of_ns": str(at)},
            )
            assert response.isError

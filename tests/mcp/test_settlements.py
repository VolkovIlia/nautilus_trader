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
Exercise pinned daily observations without credentials or network access.
"""

import hashlib
import json
from pathlib import Path

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.settlements import register_settlements

from nautilus_trader.adapters.russian import MoexIndicativeRate


def _archive(
    tmp_path: Path,
    board: str,
    *,
    split: str | None = None,
    received: int = 1_800_000_000_000_000_001,
    revision: int | None = None,
) -> dict[str, str]:
    identity = ["BOARDID", "SECID", "TRADEDATE", "SETTLEPRICE"]
    if board == "RFUD":
        columns = [*identity, "SWAPRATE", "SWAPRATE_CURR", "OPENPOSITION"]
        row = [board, "USDRUBF", "2026-12-29", 81, -1, 0, None]
    else:
        columns = [*identity, "THEOR_PRICE", "OPENPOSITION", "CLOSE", "VOLUME", "NUMTRADES"]
        row = [board, "SR280CA7", "2026-12-29", 3, 4, 10, 0, 0, 0]
    secid = str(row[1])
    start, end = "2026-12-28", "2026-12-29"
    if split == "previous":
        end = start
        row[2] = start
        row[3] = 80 if board == "RFUD" else 2
    elif split == "current":
        start = end

    if revision is not None:
        row[3] = revision
    metadata = json.dumps([board, secid, start, end], separators=(",", ":")).encode()
    body = json.dumps(
        {
            "history": {"columns": columns, "data": [row]},
            "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 1, 100]]},
        },
    ).encode()
    data = b"ISSDAY01" + len(metadata).to_bytes(4, "little") + metadata
    data += received.to_bytes(8, "little") + len(body).to_bytes(4, "little") + body
    digest = hashlib.sha256(data).hexdigest()
    (tmp_path / f"{digest}.issday").write_bytes(data)
    return {"board": board, "secid": secid, "start": start, "end": end, "archive_sha256": digest}


def _fixings(tmp_path: Path, received: int, rate: float) -> dict[str, str]:
    day = "2026-12-29"
    metadata = json.dumps(["indicativerates-RUB", "USD", day, day], separators=(",", ":")).encode()
    body = json.dumps(
        {
            "securities": {
                "columns": ["tradedate", "tradetime", "secid", "rate", "clearing"],
                "data": [
                    [day, "14:00:00", "USD/RUB", 1.125, "tc"],
                    [day, "19:00:00", "USD/RUB", rate, "mc"],
                ],
            },
            "securities.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 2, 100]]},
        },
    ).encode()
    data = b"ISSDAY01" + len(metadata).to_bytes(4, "little") + metadata
    data += received.to_bytes(8, "little") + len(body).to_bytes(4, "little") + body
    digest = hashlib.sha256(data).hexdigest()
    (tmp_path / f"{digest}.issday").write_bytes(data)
    return {"base": "USD", "start": day, "end": day, "archive_sha256": digest}


@pytest.mark.asyncio
async def test_indicative_series_distinguishes_empty_page_from_missing(tmp_path: Path) -> None:
    """
    Expose the receipt only after an empty response was available.
    """
    day = "2026-12-29"
    at = 1_800_000_000_000_000_001
    body = json.dumps(
        {
            "securities": {
                "columns": ["tradedate", "tradetime", "secid", "rate", "clearing"],
                "data": [],
            },
            "securities.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 0, 100]]},
        },
    ).encode()
    digest, data = MoexIndicativeRate.archive_response(body, at, "USD", day, day)
    (tmp_path / f"{digest}.issday").write_bytes(data)
    query = {"base": "USD", "start": day, "end": day}
    page = query | {"archive_sha256": digest}
    manifest = tmp_path / "index.json"
    manifest.write_text(json.dumps([page]), encoding="utf-8")
    server = FastMCP("offline")
    register_settlements(server, manifest)
    receipt = page | {
        "page_rows": 0,
        "received_ns": str(at),
        "source_sha256": hashlib.sha256(body).hexdigest(),
    }

    async with create_connected_server_and_client_session(server) as client:
        for params, expected in [
            ({}, [page]),
            ({"base": "USD"}, [page]),
            ({"base": "EUR"}, []),
            ({"offset": 1}, []),
        ]:
            listing = await client.call_tool("catalog.fixings", params)
            assert listing.structuredContent == {"result": expected}

        for clock, pages in [(at - 1, []), (at, [receipt])]:
            result = await client.call_tool(
                "derivatives.indicative_series",
                query | {"as_of_ns": str(clock)},
            )
            assert result.structuredContent is not None
            assert result.structuredContent["pages"] == pages
            assert result.structuredContent["rows"] == []


@pytest.mark.asyncio
async def test_indicative_series_selects_visible_revision_and_rechecks_bytes(
    tmp_path: Path,
) -> None:
    """
    Exclude late receipts, conflicting latest pages and corrupt archives.
    """
    at = 1_800_000_000_000_000_001
    original = _fixings(tmp_path, at, 1.25)
    revised = _fixings(tmp_path, at + 1, 1.5)
    conflict = _fixings(tmp_path, at + 2, 1.75)
    other = _fixings(tmp_path, at + 2, 1.875)
    manifest = tmp_path / "index.json"
    manifest.write_text(json.dumps([other, revised, original, conflict]), encoding="utf-8")
    server = FastMCP("offline")
    register_settlements(server, manifest)
    tool = "derivatives.indicative_series"
    query = {"base": "USD", "start": original["start"], "end": original["end"], "as_of_ns": str(at)}

    async with create_connected_server_and_client_session(server) as client:
        for clock, page, rate in [(at, original, "1.25"), (at + 1, revised, "1.5")]:
            result = await client.call_tool(tool, query | {"as_of_ns": str(clock)})
            assert result.structuredContent is not None
            pages = result.structuredContent["pages"]
            assert len(pages) == clock - at + 1
            assert all(p["page_rows"] == 2 for p in pages)
            rows = result.structuredContent["rows"]
            assert [row["rate"] for row in rows] == ["1.125", rate]
            assert [row["clearing"] for row in rows] == ["tc", "mc"]
            assert all(row["archive_sha256"] == page["archive_sha256"] for row in rows)
            assert all(row["received_ns"] == str(clock) for row in rows)

        for change in [{"base": "EUR"}, {"as_of_ns": str(at - 1)}]:
            result = await client.call_tool(tool, query | change)
            assert result.structuredContent is not None
            assert result.structuredContent["rows"] == []

        for change in [{"base": "RUB"}, {"as_of_ns": str(at + 2)}, {"start": "2024-01-01"}]:
            assert (await client.call_tool(tool, query | change)).isError
        (tmp_path / (original["archive_sha256"] + ".issday")).write_bytes(b"bad")
        assert (await client.call_tool(tool, query)).isError


@pytest.mark.asyncio
@pytest.mark.parametrize("board", ["RFUD", "ROPD"])
async def test_settlement_series_as_of(tmp_path: Path, board: str) -> None:
    """
    Select visible versions across overlapping pages and reject ambiguous receipts.
    """
    at = 1_800_000_000_000_000_001
    previous = _archive(tmp_path, board, split="previous")
    original = _archive(tmp_path, board, split="current")
    updated = _archive(tmp_path, board, received=at + 1, revision=12)
    conflict = _archive(tmp_path, board, received=at + 2, revision=13)
    other = _archive(tmp_path, board, received=at + 2, revision=14)
    manifest = tmp_path / "index.json"
    manifest.write_text(
        json.dumps([other, updated, original, conflict, previous]),
        encoding="utf-8",
    )
    server = FastMCP("offline")
    register_settlements(server, manifest)
    tool = "derivatives.settlement_series"

    query = {
        "board": board,
        "secid": previous["secid"],
        "start": previous["start"],
        "end": original["end"],
        "as_of_ns": str(at),
    }

    async with create_connected_server_and_client_session(server) as client:
        for clock, pages in [
            (at - 1, []),
            (at, [previous, original]),
            (at + 1, [previous, updated]),
        ]:
            response = await client.call_tool(tool, query | {"as_of_ns": str(clock)})
            result = response.structuredContent
            assert result is not None, response
            assert result["broker_verified"] is False
            assert [r["archive_sha256"] for r in result["rows"]] == [
                p["archive_sha256"] for p in pages
            ]
        single = query | {"start": original["start"], "as_of_ns": str(at + 1)}
        result = (await client.call_tool(tool, single)).structuredContent
        assert result is not None
        (mark,) = result["rows"]
        assert mark["mark"]["settle_price"] == "12"
        assert mark["received_ns"] == str(at + 1)
        assert ("swap_rate_rub" in mark["mark"]) == (board == "RFUD")

        for change in [
            {"as_of_ns": str(at + 2)},
            {"end": "2026-02-31"},
            {"end": "2026-12-27"},
            {"end": "2028-01-01"},
        ]:
            assert (await client.call_tool(tool, query | change)).isError
        (tmp_path / (original["archive_sha256"] + ".issday")).write_bytes(b"bad")
        failure = await client.call_tool(tool, query)
        assert failure.isError
        assert str(tmp_path) not in str(failure.content)


@pytest.mark.asyncio
async def test_offline_settlements(tmp_path: Path) -> None:
    """
    Distinguish currencies, missing interest and untraded options across MCP.
    """
    first = _archive(tmp_path, "RFUD")
    second = _archive(tmp_path, "ROPD")
    manifest = tmp_path / "index.json"
    manifest.write_text(json.dumps([first, second]), encoding="utf-8")
    server = FastMCP("offline")
    register_settlements(server, manifest)
    manifest.write_text("[]", encoding="utf-8")
    tool = "derivatives.settlements"
    async with create_connected_server_and_client_session(server) as client:
        for query, expected in [
            ({}, [first, second]),
            ({"board": "RFUD"}, [first]),
            ({"offset": 1}, [second]),
            ({"secid": "OTHER"}, []),
        ]:
            listing = await client.call_tool("catalog.settlements", query)
            assert listing.structuredContent == {"result": expected}
        args = {"archive_sha256": first["archive_sha256"]}
        result = (await client.call_tool(tool, args)).structuredContent
        assert result is not None
        assert result["received_ns"] == "1800000000000000001"
        assert (await client.call_tool(tool, args | {"as_of_ns": "1800000000000000000"})).isError
        exact = await client.call_tool(tool, args | {"as_of_ns": result["received_ns"]})
        assert exact.structuredContent == result
        assert result["rows"] == [
            {
                "trade_date": "2026-12-29",
                "settle_price": "81",
                "swap_rate_rub": "-1",
                "swap_rate_curr": "0",
                "open_position": None,
            },
        ]
        option = (
            await client.call_tool(tool, {"archive_sha256": second["archive_sha256"]})
        ).structuredContent
        assert option is not None
        assert option["rows"][0]["traded_close"] is None
        assert option["rows"][0]["theoretical_price"] == "4"

        for invalid in ["a" * 64, "../index.json"]:
            assert (await client.call_tool(tool, {"archive_sha256": invalid})).isError
        path = tmp_path / (first["archive_sha256"] + ".issday")
        path.write_bytes(path.read_bytes() + b"x")
        error = await client.call_tool(tool, args)
        assert error.isError
        assert str(tmp_path) not in str(error)
        path.unlink()
        assert (await client.call_tool(tool, args)).isError


def test_duplicate_digest(tmp_path: Path) -> None:
    """
    Reject ambiguous index entries at startup.
    """
    item = _archive(tmp_path, "RFUD")
    manifest = tmp_path / "index.json"
    manifest.write_text(json.dumps([item, item]), encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate settlement archive"):
        register_settlements(FastMCP("duplicate"), manifest)


@pytest.mark.asyncio
async def test_contract_funding(tmp_path: Path) -> None:
    """
    Reject late terms, gaps and ambiguous historical lots before returning funding.
    """
    rfud = _archive(tmp_path, "RFUD")
    ropd = _archive(tmp_path, "ROPD")
    manifest = tmp_path / "index.json"
    manifest.write_text(json.dumps([rfud, ropd]), encoding="utf-8")
    server = FastMCP("offline")
    register_settlements(server, manifest)
    tool = "derivatives.contract_funding"

    spec = {
        "secid": "USDRUBF",
        "start": "2026-12-29",
        "end": "2026-12-29",
        "units_per_contract": 1000,
        "available_at": "1800000000000000002",
        "source_sha256": "a" * 64,
    }

    query = {
        "archive_sha256": rfud["archive_sha256"],
        "specifications": [spec],
        "as_of_ns": spec["available_at"],
    }

    async with create_connected_server_and_client_session(server) as client:
        result = (await client.call_tool(tool, query)).structuredContent
        assert result is not None
        assert result["available_ns"] == spec["available_at"]
        assert result["received_ns"] == "1800000000000000001"
        assert result["retrospective"] is True
        assert result["rows"] == [
            {
                "trade_date": "2026-12-29",
                "swap_rate_rub": "-1",
                "funding_kopecks": "-100000",
                "specification_sha256": "a" * 64,
            },
        ]

        for change in [
            {"archive_sha256": ropd["archive_sha256"]},
            {"as_of_ns": "1800000000000000001"},
            {"specifications": [spec, spec]},
            {"specifications": []},
            {"specifications": [spec | {"secid": "OTHER"}]},
            {"specifications": [spec | {"start": "2026-12-30"}]},
            {"specifications": [spec | {"units_per_contract": True}]},
            {"specifications": [spec | {"units_per_contract": 0}]},
        ]:
            assert (await client.call_tool(tool, query | change)).isError


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("board", "identifier", "treatment"),
    [
        ("RFUD", "USDRUBF-SPBFUT.MOEX", "future"),
        ("ROPD", "SR280CA7-SPBOPT.MOEX", "margined_option"),
    ],
)
async def test_indicative_position_across_pages(
    tmp_path: Path,
    board: str,
    identifier: str,
    treatment: str,
) -> None:
    """
    Verify both receipts and apply only the current fixing to both archived prices.
    """
    previous = _archive(tmp_path, board, split="previous")
    current = _archive(tmp_path, board, split="current")
    original = _fixings(tmp_path, 1_800_000_000_000_000_001, 1.125)
    revised = _fixings(tmp_path, 1_800_000_000_000_000_002, 1.25)
    manifest = tmp_path / "index.json"
    manifest.write_text(json.dumps([previous, current, original, revised]), encoding="utf-8")
    server = FastMCP("offline")
    register_settlements(server, manifest)
    tool = "derivatives.indicative_position"
    source = "a" * 64
    cutoff = "1800000000000000002"

    first = {
        "trade_date": previous["start"],
        "effective_ns": "1798473600000000000",
        "archive_sha256": previous["archive_sha256"],
        "price_increment": "0.5",
        "tick_value": "7",
        "source_sha256": source,
        "available_at": "1800000000000000001",
    }

    last = first | {
        "trade_date": current["end"],
        "effective_ns": "1798560000000000000",
        "archive_sha256": current["archive_sha256"],
        "tick_value": "2",
    }

    fixing = {
        "base": "USD",
        "trade_date": current["end"],
        "trade_time": "19:00:00",
        "rate": "1.25",
        "clearing": "mc",
        "received_ns": cutoff,
        "source_sha256": source,
    }

    position = {
        "instrument_id": identifier,
        "contracts": -3,
        "treatment": treatment,
        "as_of_ns": cutoff,
        "previous": first,
        "current": last,
        "currency": "USD",
        "fixing": fixing,
    }

    async with create_connected_server_and_client_session(server) as client:
        response = await client.call_tool(tool, {"position": position})
        result = response.structuredContent
        assert result is not None, response
        assert result["assumptions"] == position
        assert result["broker_verified"] is False
        assert result["indicative_position_kopecks"] == "-1500"
        assert result["available_ns"] == cutoff
        assert result["fixing_archive_verified"] is False
        rates = await client.call_tool(
            "derivatives.indicative_series",
            {"base": "USD", "start": current["end"], "end": current["end"], "as_of_ns": cutoff},
        )
        assert rates.structuredContent is not None
        row = rates.structuredContent["rows"][-1]
        assert row["archive_sha256"] == revised["archive_sha256"]
        result = await client.call_tool(tool, {"position": position | {"fixing": row}})
        assert result.structuredContent is not None
        assert result.structuredContent["fixing_archive_verified"] is True
        assert result.structuredContent["indicative_position_kopecks"] == "-1500"

        for change in [
            {"rate": "1.5"},
            {"archive_sha256": original["archive_sha256"]},
            {"source_sha256": source},
            {"received_ns": first["available_at"]},
            {"clearing": "tc"},
        ]:
            invalid = position | {"fixing": row | change}
            assert (await client.call_tool(tool, {"position": invalid})).isError
        intraday = fixing | {"received_ns": last["effective_ns"]}
        same_day = position | {"fixing": intraday}
        response = await client.call_tool(tool, {"position": same_day})
        assert response.structuredContent is not None
        assert response.structuredContent["indicative_position_kopecks"] == "-1500"
        rub = position | {"currency": "RUB", "fixing": None, "contracts": 2}
        result = (await client.call_tool(tool, {"position": rub})).structuredContent
        assert result is not None
        assert result["indicative_position_kopecks"] == "800"

        for change in [
            {"currency": "RUB"},
            {"fixing": None},
            {"fixing": fixing | {"base": "CNY"}},
            {"fixing": fixing | {"trade_time": "14:00:00"}},
            {"fixing": fixing | {"rate": "0"}},
            {"fixing": fixing | {"received_ns": str(int(last["effective_ns"]) - 1)}},
            {"as_of_ns": first["available_at"]},
            {"previous": first | {"available_at": "1800000000000000003"}},
            {"current": last | {"tick_value": "79228162514264337593543950336"}},
            {"previous": last},
            {"contracts": True},
            {"instrument_id": "OTHER-SPBFUT.MOEX"},
            {"treatment": "future" if board == "ROPD" else "margined_option"},
        ]:
            assert (await client.call_tool(tool, {"position": position | change})).isError, change
        (tmp_path / (previous["archive_sha256"] + ".issday")).write_bytes(b"bad")
        error = await client.call_tool(tool, {"position": position})
        assert error.isError
        assert str(tmp_path) not in str(error)

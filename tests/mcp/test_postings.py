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
Read synthetic stopped journals through the ordinary native archive and MCP paths.
"""

import json
from pathlib import Path
from typing import Any

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.archives import register_archives


BOND = "SU26243RMFS4-TQOB.MOEX"
SHARE = "SBER-TQBR.MOEX"
FUTURE = "SRH7.MOEX"
PRIVATE = "private-account"
NOW = 1_800_000_000_000_000_001
REQUEST = {"account": "history"}


def _journal(path: Path, instrument: str, **fields: Any) -> bytes:
    header = {"version": 2, "environment": f"production:{instrument}", "account": PRIVATE}

    baseline = {
        "account": PRIVATE,
        "opened_at": 1,
        "as_of": NOW,
        "cash_nanos": 0,
        "positions": {},
        "executions": [],
        "orders": {},
        **fields,
    }

    records = [{"Header": header}, {"RestSpotBaseline": baseline}]
    data = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in records).encode()
    path.write_bytes(data)
    return data


@pytest.fixture
def archive(tmp_path: Path) -> tuple[FastMCP, Path]:
    """
    Register synthetic production and sandbox aliases with distinct access rules.
    """
    spot = tmp_path / "private-journal.jsonl"
    contract = tmp_path / "private-futures.jsonl"
    settings = tmp_path / "archives.toml"
    key = bytes(range(32)).hex()
    settings.write_text(
        f"""
alias_key = "{key}"

[archives.history]
environment = "production"
path = {json.dumps(str(spot))}
production_instrument = "{SHARE}"
broker_account = "{PRIVATE}"
local = true

[archives.clearing]
environment = "production"
path = {json.dumps(str(contract))}
production_instrument = "{FUTURE}"
broker_account = "{PRIVATE}"
local = true

[archives.paper]
environment = "sandbox"
path = {json.dumps(str(spot))}
broker_account = "{PRIVATE}"
local = true

[archives.restricted]
environment = "production"
path = {json.dumps(str(spot))}
production_instrument = "{SHARE}"
broker_account = "{PRIVATE}"
readers = ["analyst"]
""",
        encoding="utf-8",
    )
    server = FastMCP("archives")
    register_archives(server, settings)
    return server, spot


@pytest.mark.asyncio
async def test_coupon_pages(archive: tuple[FastMCP, Path]) -> None:
    """
    Retain simultaneous credits, the actual instrument and exact whole-window totals.
    """
    server, path = archive
    amount = 2**53 + 1
    data = _journal(
        path,
        SHARE,
        cash_nanos=3 * amount,
        bond_coupons=[
            {
                "operation_id": f"private-operation-{index}",
                "instrument_id": BOND,
                "at": at,
                "amount_nanos": amount,
            }
            for index, at in enumerate([NOW, NOW - 1, NOW - 1])
        ],
    )
    params = REQUEST | {"start_ns": str(NOW - 1), "end_ns": str(NOW), "limit": 1}
    name = "corporate_actions.coupon"
    async with create_connected_server_and_client_session(server) as client:
        first = await client.call_tool(name, params)
        second = await client.call_tool(name, params | {"offset": 1})
        full = await client.call_tool(name, REQUEST)
    assert first.structuredContent is not None
    assert second.structuredContent is not None
    assert full.structuredContent is not None
    assert first.structuredContent["total_count"] == 2
    assert first.structuredContent["coverage"] == "retained_postings_only"
    assert first.structuredContent["environment"] == "production"
    assert first.structuredContent["total_rub_nanos"] == str(amount * 2)
    assert first.structuredContent["next_offset"] == 1
    assert second.structuredContent["next_offset"] is None
    rows = full.structuredContent["postings"]
    assert rows[:2] == first.structuredContent["postings"] + second.structuredContent["postings"]
    assert [row["ts_event"] for row in rows] == [str(NOW - 1), str(NOW - 1), str(NOW)]
    assert {row["instrument_id"] for row in rows} == {BOND}
    assert {row["amount_rub_nanos"] for row in rows} == {str(amount)}
    assert len({row["posting_ref"] for row in rows}) == 3
    assert PRIVATE not in str(full)
    assert "private-operation" not in str(full)
    assert str(path) not in str(full)
    assert path.read_bytes() == data


@pytest.mark.asyncio
async def test_dividends_and_tax(archive: tuple[FastMCP, Path]) -> None:
    """
    Do not attribute an account-wide tax debit to the credited share.
    """
    server, path = archive
    _journal(
        path,
        SHARE,
        cash_nanos=9_000_000_001,
        dividends=[
            {
                "operation_id": "credit",
                "instrument_id": SHARE,
                "at": 8,
                "amount_nanos": 10_000_000_001,
            },
            {"operation_id": "tax", "instrument_id": None, "at": 9, "amount_nanos": -1_000_000_000},
        ],
    )
    async with create_connected_server_and_client_session(server) as client:
        income = await client.call_tool("corporate_actions.dividend", REQUEST)
        taxes = await client.call_tool("corporate_actions.tax", REQUEST)
    assert income.structuredContent is not None
    assert taxes.structuredContent is not None
    assert income.structuredContent["total_rub_nanos"] == "10000000001"
    assert taxes.structuredContent["total_rub_nanos"] == "-1000000000"
    assert [row["instrument_id"] for row in income.structuredContent["postings"]] == [SHARE]
    assert [row["instrument_id"] for row in taxes.structuredContent["postings"]] == [None]


@pytest.mark.asyncio
async def test_transfer_coverage(archive: tuple[FastMCP, Path]) -> None:
    """
    Keep a missing transfer ledger distinct from a confirmed empty ledger.
    """
    server, path = archive
    name = "accounts.transfers"
    async with create_connected_server_and_client_session(server) as client:
        _journal(path, SHARE)
        missing = await client.call_tool(name, REQUEST)
        _journal(path, SHARE, transfers=[])
        empty = await client.call_tool(name, REQUEST)
        _journal(
            path,
            SHARE,
            transfers=[
                {"operation_id": "deposit", "at": 4, "amount_nanos": 10_000_000_001},
                {"operation_id": "withdraw", "at": 9, "amount_nanos": -10_000_000_001},
            ],
        )
        balanced = await client.call_tool(name, REQUEST)
    assert missing.isError
    assert empty.structuredContent is not None
    assert balanced.structuredContent is not None
    assert empty.structuredContent["total_count"] == 0
    assert balanced.structuredContent["total_rub_nanos"] == "0"
    assert [row["amount_rub_nanos"] for row in balanced.structuredContent["postings"]] == [
        "10000000001",
        "-10000000001",
    ]


@pytest.mark.asyncio
async def test_variation_margin(archive: tuple[FastMCP, Path]) -> None:
    """
    Preserve the account-wide credit and the individual contract debit.
    """
    server, spot = archive
    path = spot.with_name("private-futures.jsonl")

    execution = {
        "operation_id": "buy",
        "instrument_id": FUTURE,
        "side": "BUY",
        "commission_nanos": 0,
        "trades": [{"id": "trade", "at": 4, "units": 1, "price_nanos": 1000000000}],
    }

    order = {"venue_order_id": "buy", "request_id": "req", "order_type": "LIMIT", "placed_at": 3}

    credit = {
        "amount_nanos": "11",
        "closed_quantity": None,
        "instrument_id": None,
        "ts_event": 12,
        "type": "OPERATION_TYPE_ACCRUING_VARMARGIN",
    }

    debit = {
        **credit,
        "amount_nanos": "-9",
        "instrument_id": FUTURE,
        "ts_event": 13,
        "type": "OPERATION_TYPE_WRITING_OFF_VARMARGIN",
    }

    _journal(
        path,
        FUTURE,
        cash_nanos=102,
        positions={FUTURE: "1"},
        executions=[execution],
        orders={"buy": order},
        contract_postings={"credit": credit, "debit": debit},
        transfers=[{"operation_id": "deposit", "at": 2, "amount_nanos": 100}],
    )
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("derivatives.variation_margin", {"account": "clearing"})
    assert result.structuredContent is not None
    assert result.structuredContent["total_rub_nanos"] == "2"
    assert [row["instrument_id"] for row in result.structuredContent["postings"]] == [None, FUTURE]


@pytest.mark.asyncio
async def test_posting_scope(archive: tuple[FastMCP, Path]) -> None:
    """
    Refuse foreign, sandbox and malformed inputs and redact native failures.
    """
    server, path = archive
    _journal(path, SHARE)
    async with create_connected_server_and_client_session(server) as client:
        name = "corporate_actions.coupon"
        for override in [
            {"account": "paper"},
            {"account": "restricted"},
            {"account": "unknown"},
            {"offset": -1},
            {"limit": 101},
            {"limit": 0},
            {"start_ns": "10", "end_ns": "10"},
            {"end_ns": str(2**64 + 1)},
        ]:
            assert (await client.call_tool(name, REQUEST | override)).isError
        _journal(path, BOND)
        wrong = await client.call_tool(name, REQUEST)
        path.write_bytes(b"private account detail\n")
        broken = await client.call_tool(name, REQUEST)

    for failure in (wrong, broken):
        assert failure.isError
        assert PRIVATE not in str(failure)
        assert "private account detail" not in str(failure)
        assert str(path) not in str(failure)

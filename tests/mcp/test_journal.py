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
Check privacy, pagination and native replay of synthetic stopped T-Bank journals.
"""

import json
from decimal import Decimal
from pathlib import Path
from typing import Literal

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.archives import Archive
from nautilus_mcp.archives import Source
from nautilus_mcp.journal import register_journal
from pydantic import SecretStr


ACCOUNT = "private-account"
REQUEST = "88061074-4699-469f-8022-d38790e67429"
INSTRUMENT = "SBER-TQBR.MOEX"
AT = 1_700_000_000_000_000_001
KEY = bytes(range(32))
PRIVATE = [ACCOUNT, REQUEST, "private-client", "private-venue", "private-trade", KEY.hex()]

TOOLS = {
    "reconciliation.conflict",
    "orders.list",
    "orders.status",
    "orders.fills",
    "reports.commissions",
}


def _source(
    path: Path,
    environment: Literal["production", "sandbox"] = "sandbox",
    alias: str = "saved",
) -> Source:
    return Source(
        alias,
        Archive(
            environment=environment,
            path=path,
            broker_account=SecretStr(ACCOUNT),
            production_instrument=INSTRUMENT if environment == "production" else None,
            local=True,
        ),
        KEY,
    )


def _records(*, production: bool) -> bytes:
    scope = f"production:{INSTRUMENT}" if production else "sandbox"
    header = {"version": 2, "environment": scope, "account": ACCOUNT}
    records: list[dict] = [{"Header": header}]

    if production:
        deposit = 5_000_000_000_000

        baseline = {
            "account": ACCOUNT,
            "opened_at": 1,
            "as_of": 10,
            "cash_nanos": deposit,
            "positions": {},
            "executions": [],
            "orders": {},
            "transfers": [{"operation_id": "deposit", "at": 2, "amount_nanos": deposit}],
        }

        records.append({"RestSpotBaseline": baseline})

    order = {
        "account": ACCOUNT,
        "request_id": REQUEST,
        "client_order_id": "private-client",
        "instrument": INSTRUMENT,
        "uid": "share-uid",
        "terms_id": "share-terms",
        "listing": {"position_uid": "share-position", "increment": "0.01"},
        "side": "BUY",
        "instruction": "LimitDay",
        "lots": 2,
        "lot_size": 10,
        "family": "share",
        "price_unit": "Currency",
        "native_price": "100.25",
        "price_precision": 2,
        "size_precision": 0,
        "price_nanos": 100_250_000_000,
        "prepared_at": AT,
    }

    stages = [
        {
            "trade_id": f"private-trade-{i}",
            "lots": 1,
            "price": {"currency": "RUB", "amount_nanos": 100_250_000_000},
            "execution_at": AT + i,
        }
        for i in (1, 2)
    ]

    observation = {
        "request_id": REQUEST,
        "venue_order_id": "private-venue",
        "status": "EXECUTION_REPORT_STATUS_FILL",
        "lots_requested": 2,
        "lots_executed": 2,
        "actual_commission": {"currency": "RUB", "amount_nanos": 1_000_000_000},
        "stages": stages,
        "observed_at": AT + 3,
        "order_date": AT,
    }

    matched = {
        "operation_id": "private-venue",
        "costs": [
            {"stage": stage, "commission": {"currency": "RUB", "amount_nanos": fee}}
            for stage, fee in zip(stages, (330_000_000, 670_000_000), strict=True)
        ],
    }

    records.extend(
        [
            {"Submit": order},
            {"Observe": observation},
            {"Costs": {"request_id": REQUEST, "matched": matched}},
        ],
    )
    return b"".join(json.dumps(row, separators=(",", ":")).encode() + b"\n" for row in records)


@pytest.mark.asyncio
async def test_quarantined_execution_conflict(tmp_path: Path) -> None:
    """
    Read a contradictory fee allocation without disclosing identities or clearing it.
    """
    path = tmp_path / "secret.jsonl"
    original = _records(production=False)
    costs = json.loads(original.splitlines()[-1])
    costs["Costs"]["matched"]["costs"][0]["commission"]["amount_nanos"] += 500
    conflict = json.dumps({"ExecutionConflict": costs}, separators=(",", ":"))
    original += conflict.encode() + b"\n"
    path.write_bytes(original)
    server = FastMCP("reports")
    register_journal(server, {"saved": _source(path)}, lambda: ["saved"])
    async with create_connected_server_and_client_session(server) as client:
        for _ in range(2):
            result = await client.call_tool("reconciliation.conflict", {"account": "saved"})
            assert not result.isError, result.content
            assert result.structuredContent is not None
            assert result.structuredContent["conflict"] == {
                "instrument_id": INSTRUMENT,
                "source": "costs",
                "retained_stages": 2,
                "fee_verified_at_ns": None,
                "fee_changes": 0,
            }
            assert all(value not in result.model_dump_json() for value in [*PRIVATE, str(path)])
            assert path.read_bytes() == original


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["sandbox", "production"])
async def test_archive_replay(
    tmp_path: Path,
    environment: Literal["sandbox", "production"],
) -> None:
    """
    Verify stable aliases and page fees against both native journal types.
    """
    path = tmp_path / "secret.jsonl"
    original = _records(production=environment == "production")
    path.write_bytes(original)
    source = _source(path, environment)
    alias = source.order_alias("client:private-client")
    assert alias == _source(path, environment).order_alias("client:private-client")
    assert alias != _source(path, environment, "other").order_alias("client:private-client")
    server = FastMCP("reports")
    register_journal(server, {"saved": source}, lambda: ["saved"])
    query = {"account": "saved"}
    selected = query | {"order_alias": alias}
    async with create_connected_server_and_client_session(server) as client:
        tools = (await client.list_tools()).tools
        assert {tool.name for tool in tools} == TOOLS
        for tool in tools:
            assert tool.annotations is not None
            assert tool.annotations.readOnlyHint
            assert not tool.annotations.openWorldHint
            assert set(tool.inputSchema["properties"]) <= {
                "account",
                "order_alias",
                "limit",
                "offset",
                "open_only",
            }
        review = await client.call_tool("reconciliation.conflict", query)
        assert not review.isError, review.content
        assert review.structuredContent is not None
        assert review.structuredContent["conflict"] is None
        result = await client.call_tool("orders.list", query)
        assert not result.isError, result.content
        page = result.structuredContent
        assert page is not None
        assert page["matched"] == 1
        assert page["next_offset"] is None
        (order,) = page["orders"]
        assert order["order_alias"] == alias
        assert order["status"] == "FILLED"
        assert order["side"] == "BUY"
        assert order["instrument_id"] == INSTRUMENT
        assert order["limit_price_native"] == "100.25"
        assert order["quantity_units"] == order["filled_units"] == "20"
        assert order["ts_accepted_ns"] == str(AT)
        assert order["ts_last_ns"] == str(AT + 3)
        status = await client.call_tool("orders.status", selected)
        assert status.structuredContent is not None
        assert status.structuredContent["order"] == order
        working = await client.call_tool("orders.list", query | {"open_only": True})
        assert working.structuredContent is not None
        assert working.structuredContent["matched"] == 0
        fills = await client.call_tool("orders.fills", selected | {"limit": 1})
        assert fills.structuredContent is not None
        assert fills.structuredContent["matched"] == 2
        assert fills.structuredContent["next_offset"] == 1
        (first,) = fills.structuredContent["fills"]
        assert first["order_alias"] == alias
        assert first["price_native"] == "100.25"
        assert first["quantity_units"] == "10"
        assert first["ts_event_ns"] == str(AT + 1)
        assert Decimal(first["commission"]) == Decimal("0.33")
        following = await client.call_tool("orders.fills", query | {"offset": 1})
        assert following.structuredContent is not None
        (second,) = following.structuredContent["fills"]
        assert second["fill_alias"] != first["fill_alias"]
        assert following.structuredContent["next_offset"] is None
        fees = await client.call_tool("reports.commissions", selected | {"offset": 1})
        assert fees.structuredContent is not None
        (fee,) = fees.structuredContent["page_totals"]
        assert fee["currency"] == "RUB"
        assert fee["fill_count"] == 1
        assert Decimal(fee["amount"]) == Decimal(second["commission"]) == Decimal("0.67")

        total = await client.call_tool("reports.commissions", query)
        assert total.structuredContent is not None
        (combined,) = total.structuredContent["page_totals"]
        assert combined["fill_count"] == 2
        assert Decimal(combined["amount"]) == Decimal(1)

        for reply in (result, status, working, fills, following, fees, total):
            content = reply.structuredContent
            assert content is not None
            assert content["account"] == "saved"
            assert content["environment"] == environment
            assert content["coverage"] == "local_orders_without_opening_history"
            assert all(value not in reply.model_dump_json() for value in [*PRIVATE, str(path)])
    assert path.read_bytes() == original


@pytest.mark.asyncio
async def test_archive_permissions_and_errors(tmp_path: Path) -> None:
    """
    Reject inaccessible or invalid journals without disclosing details.
    """
    path = tmp_path / "secret.jsonl"
    source = _source(path)
    visible: list[str] = []
    server = FastMCP("reports")
    register_journal(server, {"saved": source}, visible.copy)
    queries = {name: {"account": "saved"} for name in sorted(TOOLS)}
    queries["orders.status"]["order_alias"] = source.order_alias("client:private-client")
    async with create_connected_server_and_client_session(server) as client:
        for name, query in queries.items():
            response = await client.call_tool(name, query)
            assert response.isError
            assert "Unknown journal" in str(response.content)
        visible.append("saved")

        for name, query in queries.items():
            async with source.lock:
                response = await client.call_tool(name, query)
                assert response.isError
                assert "in progress" in str(response.content)
            response = await client.call_tool(name, query)
            assert response.isError
            assert all(value not in response.model_dump_json() for value in [*PRIVATE, str(path)])
        assert not path.exists()
        original = _records(production=False)

        for contents in (
            original[:-1],
            original.replace(ACCOUNT.encode(), b"private-foreign"),
            _records(production=True),
        ):
            path.write_bytes(contents)

            for name, query in queries.items():
                response = await client.call_tool(name, query)
                assert response.isError
                assert "Journal unavailable or inconsistent" in str(response.content)
                assert all(
                    value not in response.model_dump_json() for value in [*PRIVATE, str(path)]
                )
            assert path.read_bytes() == contents


@pytest.mark.asyncio
async def test_archive_incomplete_commissions_and_bounds(tmp_path: Path) -> None:
    """
    Never turn missing cost proof into zero or let a client request an unbounded page.
    """
    path = tmp_path / "incomplete.jsonl"
    partial = _records(production=False).rsplit(b"\n", 2)[0] + b"\n"
    path.write_bytes(partial)
    source = _source(path)
    server = FastMCP("reports")
    register_journal(server, {"saved": source}, lambda: ["saved"])
    query = {"account": "saved"}
    async with create_connected_server_and_client_session(server) as client:
        reports = await client.call_tool("orders.list", query)
        assert not reports.isError

        for name in ("orders.fills", "reports.commissions"):
            response = await client.call_tool(name, query)
            assert response.isError
            assert "Journal unavailable or inconsistent" in str(response.content)

        for alias in ("1" * 64, "private-client"):
            rejected = await client.call_tool("orders.status", query | {"order_alias": alias})
            assert rejected.isError

        for invalid in [
            {"limit": 101},
            {"limit": 0},
            {"offset": -1},
            {"offset": 2**31},
        ]:
            assert (await client.call_tool("orders.list", query | invalid)).isError
    assert path.read_bytes() == partial


@pytest.mark.asyncio
async def test_locked_archive_is_not_read(tmp_path: Path) -> None:
    """
    Verify a separate file lock is respected and the next read works after its release.
    """
    fcntl = pytest.importorskip("fcntl")
    path = tmp_path / "locked.jsonl"
    original = _records(production=False)
    path.write_bytes(original)
    server = FastMCP("reports")
    register_journal(server, {"saved": _source(path)}, lambda: ["saved"])
    async with create_connected_server_and_client_session(server) as client:
        with path.open("rb") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            response = await client.call_tool("orders.list", {"account": "saved"})
            assert response.isError
            assert "Journal unavailable or inconsistent" in str(response.content)
        assert not (await client.call_tool("orders.list", {"account": "saved"})).isError
    assert path.read_bytes() == original

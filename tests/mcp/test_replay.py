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
Check local reconciliation on synthetic stopped native journals.
"""

import json
from pathlib import Path
from typing import Literal

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp.archives import Source
from nautilus_mcp.replay import _quantities
from nautilus_mcp.replay import _Snapshot
from nautilus_mcp.replay import _verify_reports
from nautilus_mcp.replay import register_replay
from test_journal import AT
from test_journal import KEY
from test_journal import PRIVATE
from test_journal import _records
from test_journal import _source

from nautilus_trader.adapters.russian import TBankInstrumentProvider


def _archive(tmp_path: Path, environment: Literal["sandbox", "production"] = "sandbox") -> Source:
    row = {
        "ticker": "SBER",
        "uid": "share-uid",
        "positionUid": "share-position",
        "shareType": "SHARE_TYPE_COMMON",
        "classCode": "TQBR",
        "realExchange": "REAL_EXCHANGE_MOEX",
        "exchange": "moex",
        "isin": "RU0009029540",
        "currency": "rub",
        "lot": 10,
        "minPriceIncrement": {"nano": 10_000_000},
    }

    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([row]), AT - 1)
    snapshot = tmp_path / "provider.json"
    snapshot.write_text(provider.snapshot_json(), encoding="utf-8")
    path = tmp_path / "private.jsonl"
    content = _records(production=environment == "production")
    path.write_bytes(content.replace(b"share-terms", b"share-uid"))
    config = _source(path, environment).config
    config.provider_snapshot = snapshot
    return Source("saved", config, KEY)


@pytest.mark.asyncio
@pytest.mark.parametrize("environment", ["sandbox", "production"])
async def test_local_reconciliation(
    tmp_path: Path,
    environment: Literal["production", "sandbox"],
) -> None:
    """
    Verify independent native reads and deterministic projections in both scopes.
    """
    source = _archive(tmp_path, environment)
    original = source.config.path.read_bytes()
    server = FastMCP("replay")
    register_replay(server, {"saved": source}, lambda: ["saved"])
    async with create_connected_server_and_client_session(server) as client:
        tools = (await client.list_tools()).tools
        assert {tool.name for tool in tools} == {
            "reconciliation.orders",
            "reconciliation.fills",
            "reconciliation.replay",
        }

        for tool in tools:
            assert tool.annotations is not None
            assert tool.annotations.readOnlyHint
            assert not tool.annotations.openWorldHint
            assert set(tool.inputSchema["properties"]) == {"account"}
            result = await client.call_tool(tool.name, {"account": "saved"})
            assert not result.isError, result.content
            private = [*PRIVATE, str(tmp_path), "share-uid"]
            assert not any(secret in str(result) for secret in private)
            data = result.structuredContent
            assert data is not None
            assert data["environment"] == environment
            assert data["broker_checked"] is False
            assert data["coverage"] == "local_orders_without_opening_history"
            assert data["statuses"] == data["submissions"] == data["orders_with_fills"] == 1
            assert data["missing_submission_events"] == 1
            assert data["open_orders"] == data["replaced_orders"] == 0
            if tool.name != "reconciliation.orders":
                assert data["comparison"] == "matched"
                assert data["execution_facts"] == data["final_reports_compared"] == 2

            if tool.name == "reconciliation.replay":
                assert data["identical_passes"] == 2
                assert data["state_restored"] is False

    assert source.config.path.read_bytes() == original


@pytest.mark.asyncio
async def test_incomplete_costs_and_missing_executions(tmp_path: Path) -> None:
    """
    Distinguish pending fees from empty history and reject invalid provider terms.
    """
    source = _archive(tmp_path)
    server = FastMCP("replay")
    register_replay(server, {"saved": source}, lambda: ["saved"])
    path = source.config.path
    lines = path.read_bytes().splitlines(keepends=True)
    async with create_connected_server_and_client_session(server) as client:
        path.write_bytes(b"".join(lines[:-1]))
        result = await client.call_tool("reconciliation.replay", {"account": "saved"})
        data = result.structuredContent
        assert data is not None, result.content
        assert data["comparison"] == "pending_commissions"
        assert data["unknown_commissions"] == data["execution_facts"] == 2
        assert data["provisional_commissions"] == 0
        assert data["final_reports_compared"] is None
        partial = json.loads(lines[2])
        observation = partial["Observe"]
        observation["status"] = "EXECUTION_REPORT_STATUS_PARTIALLYFILL"
        observation["lots_executed"] = 1
        observation["actual_commission"] = None
        observation["stages"].pop()
        path.write_bytes(
            b"".join(lines[:2]) + json.dumps(partial, separators=(",", ":")).encode() + b"\n",
        )
        result = await client.call_tool("reconciliation.fills", {"account": "saved"})
        data = result.structuredContent
        assert data is not None, result.content
        assert data["open_orders"] == data["execution_facts"] == 1
        assert data["comparison"] == "pending_commissions"
        path.write_bytes(lines[0])
        result = await client.call_tool("reconciliation.fills", {"account": "saved"})
        data = result.structuredContent
        assert data is not None, result.content
        assert data["comparison"] == "no_executions"
        assert data["execution_facts"] == data["final_reports_compared"] == 0
        path.write_bytes(_records(production=False))
        result = await client.call_tool("reconciliation.fills", {"account": "saved"})
        assert result.isError
        assert not any(secret in str(result) for secret in [*PRIVATE, str(path), "share-terms"])


@pytest.mark.asyncio
async def test_per_alias_authorization_and_provider_requirement(tmp_path: Path) -> None:
    """
    Exclude unconfigured providers and recheck reader rights on every call.
    """
    saved = _archive(tmp_path)
    limited = _source(saved.config.path, alias="limited")
    server = FastMCP("limited")
    register_replay(server, {"limited": limited}, lambda: ["limited"])
    assert [tool.name for tool in await server.list_tools()] == ["reconciliation.orders"]
    allowed = ["limited"]
    server = FastMCP("mixed")
    register_replay(server, {"limited": limited, "saved": saved}, lambda: allowed)
    async with create_connected_server_and_client_session(server) as client:
        for tool in ("reconciliation.fills", "reconciliation.replay"):
            for alias in ("limited", "saved"):
                assert (await client.call_tool(tool, {"account": alias})).isError

        allowed.append("saved")
        assert not (await client.call_tool("reconciliation.fills", {"account": "saved"})).isError


def test_reject_incomplete_or_duplicate_native_projections(tmp_path: Path) -> None:
    """
    Reject quantity mismatches, duplicate executions and inconsistent report order.
    """
    source = _archive(tmp_path)
    assert source.provider is not None
    journal = source.open_journal()
    statuses = journal.read_order_status_reports()
    facts = journal.read_execution_facts(source.provider)
    reports = journal.read_fill_reports()
    with pytest.raises(ValueError, match="quantity mismatch"):
        _quantities(statuses, facts[:-1])
    with pytest.raises(ValueError, match="Duplicate"):
        _quantities(statuses, [facts[0], facts[0]])
    with pytest.raises(ValueError, match="report mismatch"):
        _verify_reports(facts, reports[::-1])


def test_reject_changed_file_inside_and_between_reads(tmp_path: Path) -> None:
    """
    Reject same-size atomic replacement between projections and changes within a read.
    """
    source = _archive(tmp_path)
    path = source.config.path
    reader = source.open_journal()
    snapshot = _Snapshot(path)
    snapshot.read(reader.read_order_submissions)
    replacement = tmp_path / "other.jsonl"
    replacement.write_bytes(path.read_bytes())
    replacement.replace(path)
    with pytest.raises(ValueError, match="Journal changed"):
        snapshot.read(reader.read_order_status_reports)
    snapshot = _Snapshot(path)
    with pytest.raises(ValueError, match="Journal changed"):
        snapshot.read(lambda: path.write_bytes(b""))

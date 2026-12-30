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
Check the administration ledger and native sandbox boundary.
"""

import asyncio
import json
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import sandbox_admin

from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.model import Money


@pytest.fixture
def provider(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """
    Supply named sandbox account responses without a network token.
    """
    client = Mock(spec=TBankHistoryClient)
    client.open_sandbox_account = AsyncMock(return_value="private-account")
    client.sandbox_pay_in = AsyncMock(return_value=12340000001)
    client.close_empty_sandbox_account = AsyncMock(return_value=None)

    def create(environment: str, token: str, timeout: int) -> Mock:
        assert environment == "sandbox"
        assert token == "private-token"
        assert timeout > 0
        return client

    monkeypatch.setattr(sandbox_admin, "TBankHistoryClient", create)
    return client


@pytest.fixture
def config(tmp_path: Path) -> Path:
    """
    Bind the sandbox plan to a private per-test ledger.
    """
    path = tmp_path / "admin.toml"
    token = tmp_path / "token"
    token.write_text("private-token", encoding="utf-8")
    path.write_text(
        f"journal={json.dumps(str(tmp_path / 'admin.db'))}\ntoken_file={json.dumps(str(token))}\n"
        '[slots.demo]\nname="private-name"\nlocal=true\nfunding_kopecks=1234\n'
        '[slots.other]\nname="private-other"\noperators=["reader"]\nfunding_kopecks=100\n',
        encoding="utf-8",
    )
    return path


def _server(config: Path) -> FastMCP:
    server = FastMCP("sandbox")
    assert sandbox_admin.register_admin(server, config)() == ["demo"]
    return server


@pytest.mark.asyncio
async def test_sandbox_admin_retry_and_restart(config: Path, provider: Mock) -> None:
    """
    Preserve exact money, ownership and receipts across server restarts.
    """
    args = {"alias": "demo", "idempotency_key": "first"}
    fund = args | {"idempotency_key": "second", "expected_kopecks": "1234"}

    for _ in range(2):
        async with create_connected_server_and_client_session(_server(config)) as client:
            for unauthorized in (
                args | {"alias": "other"},
                args | {"alias": "missing"},
                args | {"name": "injected"},
            ):
                result = await client.call_tool("sandbox.create", {"request": unauthorized})
                assert result.isError
            created = await client.call_tool("sandbox.create", {"request": args})
            assert not created.isError
            assert "private" not in str(created)
            assert created.structuredContent is not None
            assert created.structuredContent["planned_kopecks"] == "1234"
            assert (
                await client.call_tool(
                    "sandbox.fund",
                    {"request": fund | {"expected_kopecks": "1235"}},
                )
            ).isError
            assert (
                await client.call_tool(
                    "sandbox.fund",
                    {"request": args | {"expected_kopecks": "1234"}},
                )
            ).isError
            result = await client.call_tool("sandbox.fund", {"request": fund})
            assert result.structuredContent == {
                "action": "fund",
                "alias": "demo",
                "planned_kopecks": None,
                "funded_kopecks": "1234",
                "balance_rub_nanos": "12340000001",
            }
            assert (
                await client.call_tool(
                    "sandbox.fund",
                    {"request": fund | {"idempotency_key": "again"}},
                )
            ).isError
    provider.open_sandbox_account.assert_awaited_once_with("private-name")
    provider.sandbox_pay_in.assert_awaited_once_with(
        "private-account",
        "private-name",
        Money.from_str("12.34 RUB"),
    )


@pytest.mark.asyncio
async def test_sandbox_admin_close(config: Path, provider: Mock) -> None:
    """
    Close only the verified managed account and refuse subsequent deposits.
    """
    args = {"alias": "demo", "idempotency_key": "close"}
    async with create_connected_server_and_client_session(_server(config)) as client:
        assert (await client.call_tool("sandbox.close", {"request": args})).isError
        assert not (
            await client.call_tool(
                "sandbox.create",
                {"request": {"alias": "demo", "idempotency_key": "open"}},
            )
        ).isError

        for _ in range(2):
            assert not (await client.call_tool("sandbox.close", {"request": args})).isError
        assert (
            await client.call_tool(
                "sandbox.fund",
                {"request": args | {"idempotency_key": "fund", "expected_kopecks": "1234"}},
            )
        ).isError
        assert (
            await client.call_tool("sandbox.create", {"request": args | {"idempotency_key": "new"}})
        ).isError
    provider.close_empty_sandbox_account.assert_awaited_once_with("private-account", "private-name")
    provider.sandbox_pay_in.assert_not_awaited()


@pytest.mark.asyncio
async def test_sandbox_admin_uncertain_funding(config: Path, provider: Mock) -> None:
    """
    A lost deposit response must block concurrent commands and survive restart.
    """
    args = {"alias": "demo", "idempotency_key": "fund", "expected_kopecks": "1234"}
    provider.sandbox_pay_in.side_effect = RuntimeError("private-account")
    async with create_connected_server_and_client_session(_server(config)) as client:
        assert not (
            await client.call_tool(
                "sandbox.create",
                {"request": {"alias": "demo", "idempotency_key": "open"}},
            )
        ).isError

    async def request(key: str) -> None:
        async with create_connected_server_and_client_session(_server(config)) as client:
            result = await client.call_tool(
                "sandbox.fund",
                {"request": args | {"idempotency_key": key}},
            )
            assert result.isError
            assert "private" not in str(result.content)

    await asyncio.gather(request("fund"), request("concurrent"))
    await request("fund")
    provider.sandbox_pay_in.assert_awaited_once()


@pytest.mark.asyncio
async def test_sandbox_admin_plan_change(config: Path, provider: Mock) -> None:
    """
    Refuse to fund a slot if an operator has changed its amount after creation.
    """
    args = {"request": {"alias": "demo", "idempotency_key": "open"}}
    async with create_connected_server_and_client_session(_server(config)) as client:
        assert not (await client.call_tool("sandbox.create", args)).isError

    original = await asyncio.to_thread(config.read_text, encoding="utf-8")
    await asyncio.to_thread(
        config.write_text,
        original.replace("kopecks=1234", "kopecks=1250"),
        encoding="utf-8",
    )
    args["request"]["expected_kopecks"] = "1250"
    args["request"]["idempotency_key"] = "fund"
    async with create_connected_server_and_client_session(_server(config)) as client:
        assert (await client.call_tool("sandbox.fund", args)).isError
    provider.sandbox_pay_in.assert_not_awaited()


def test_sandbox_admin_duplicate_names(config: Path) -> None:
    """
    Do not share a sandbox identity between two aliases.
    """
    original = config.read_text(encoding="utf-8")
    config.write_text(original.replace("private-other", "private-name"), encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate sandbox name"):
        _server(config)

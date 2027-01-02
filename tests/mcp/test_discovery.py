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
Check request-scoped guidance through a real MCP client.
"""

import json
import sys
import time
from datetime import timedelta
from pathlib import Path

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from mcp import ClientSession
from mcp import StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from mcp.types import TextContent
from mcp.types import TextResourceContents
from nautilus_mcp.discovery import INSTRUCTIONS
from nautilus_mcp.discovery import Guide
from nautilus_mcp.discovery import register_discovery
from nautilus_mcp.jobs import Queue
from nautilus_mcp.remote import Settings
from nautilus_mcp.remote import build_server
from nautilus_mcp.server import MATRIX
from nautilus_mcp.server import Catalog
from nautilus_mcp.server import ServerSources
from nautilus_mcp.server import register
from pydantic import AnyUrl

from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider


@pytest.mark.asyncio
async def test_workflow_guides_cover_enabled_tools_and_match_prompts() -> None:
    """
    Expose the same operations across tools-only, resource and prompt clients.
    """
    server = FastMCP("guides")
    available = {name for tools in MATRIX["mcp"].values() for name in tools}
    register_discovery(server, lambda: {"read": sorted(available)})

    async with create_connected_server_and_client_session(server) as client:
        (tool,) = (await client.list_tools()).tools
        assert tool.name == "system.guide"
        assert tool.annotations is not None
        assert tool.annotations.readOnlyHint
        assert not tool.annotations.destructiveHint
        assert not tool.annotations.openWorldHint
        assert tool.outputSchema

        start = await client.call_tool(tool.name, {})
        overview = Guide.model_validate(start.structuredContent)
        assert overview.topic == "start"
        assert "iss_hourly" in overview.steps["research.run_python"]
        assert "windows=" in overview.steps["derivatives.iss_summary"]
        assert "report the mismatch once" in overview.markdown()
        assert set(overview.topics) == {"start", "market", "research", "accounts", "execution"}
        assert {p.name for p in (await client.list_prompts()).prompts} == {
            f"plan_{topic}" for topic in overview.topics
        }
        assert {str(r.uri) for r in (await client.list_resources()).resources} == {
            f"nautilus://guide/{topic}" for topic in overview.topics
        }

        covered = set()

        for topic in overview.topics:
            result = await client.call_tool(tool.name, {"topic": topic})
            guide = Guide.model_validate(result.structuredContent)
            resource = await client.read_resource(AnyUrl(f"nautilus://guide/{topic}"))
            prompt = await client.get_prompt(f"plan_{topic}")
            assert guide.topic == topic
            if topic in {"research", "market"}:
                archived = set(MATRIX["mcp"]["parquet"]) - {"catalog.export", "research.data"}
                assert archived <= set(guide.steps)
                assert "archives.list" not in guide.steps
            assert isinstance(resource.contents[0], TextResourceContents)
            assert isinstance(prompt.messages[0].content, TextContent)
            assert resource.contents[0].mimeType == "text/markdown"
            assert resource.contents[0].text == guide.markdown()
            assert prompt.messages[0].content.text.endswith(guide.markdown())
            assert "Do not change state" in prompt.messages[0].content.text
            covered.update(guide.steps)

        assert covered == available
        invalid = await client.call_tool(tool.name, {"topic": "../secrets"})
        assert invalid.isError


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("topic", "group", "action"),
    [
        ("start", "research", "research.run_python"),
        ("start", "read", "derivatives.iss_summary"),
        ("execution", "paper", "strategy.start"),
        ("research", "research", "backtest.run"),
        ("research", "read", "catalog.coverage"),
        ("research", "read", "market.trades"),
        ("accounts", "read", "accounts.balance"),
    ],
)
async def test_guides_refresh_permissions_on_each_request(
    topic: str,
    group: str,
    action: str,
) -> None:
    """
    Refresh grants on each request and exclude missing targets.
    """
    server = FastMCP("guides")
    capabilities = {group: [action]}
    register_discovery(server, lambda: capabilities)
    async with create_connected_server_and_client_session(server) as client:
        approved = await client.call_tool("system.guide", {"topic": topic})
        assert list(Guide.model_validate(approved.structuredContent).steps) == [action]

        capabilities.clear()
        capabilities.update({"missing": [action], "future": [action]})
        limited = await client.call_tool("system.guide", {"topic": topic})
        resource = await client.read_resource(AnyUrl(f"nautilus://guide/{topic}"))
        prompt = await client.get_prompt(f"plan_{topic}")

        assert Guide.model_validate(limited.structuredContent).steps == {}
        assert isinstance(resource.contents[0], TextResourceContents)
        assert isinstance(prompt.messages[0].content, TextContent)
        assert action not in resource.contents[0].text
        assert action not in prompt.messages[0].content.text
        assert "No tools" in prompt.messages[0].content.text


@pytest.fixture
def discovery_settings(tmp_path: Path) -> tuple[Settings, rsa.RSAPrivateKey]:
    """
    Prepare a local issuer key and paper deployment path without a running node.
    """
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public = tmp_path / "issuer.pem"
    public.write_bytes(
        key.public_key().public_bytes(
            serialization.Encoding.PEM,
            serialization.PublicFormat.SubjectPublicKeyInfo,
        ),
    )
    catalog = tmp_path / "catalog.jsonl"
    catalog.write_text(
        json.dumps(
            {
                "family": "Shares",
                "uid": "test",
                "ticker": "ABC",
                "board": "TQBR",
                "figi": None,
                "native_id": "ABC-TQBR.MOEX",
                "broker_lot": 10,
                "broker_tick": "0.01",
                "api_trade_available": True,
                "exact_native_grid": True,
            },
        ),
        encoding="utf-8",
    )

    settings = Settings(
        issuer="https://issuer.example",
        resource="https://api.example/mcp",
        public_key=public,
        certificate=public,
        private_key=public,
        catalog=catalog,
        readers={"operator", "reader"},
        researchers={"operator"},
        paper_operators={"operator"},
        paper_control=tmp_path / "paper.db",
        jobs=tmp_path / "jobs.db",
        dataset="weekly",
    )

    return settings, key


@pytest.mark.asyncio
async def test_stdio_onboarding_for_text_only_clients(
    discovery_settings: tuple[Settings, rsa.RSAPrivateKey],
) -> None:
    """
    Start the standalone server and compare the plain text payload to its typed result.
    """
    settings, _ = discovery_settings

    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "nautilus_mcp.server", str(settings.catalog)],
    )

    async with (
        stdio_client(params) as streams,
        ClientSession(*streams, read_timeout_seconds=timedelta(seconds=15)) as client,
    ):
        handshake = await client.initialize()
        result = await client.call_tool("system.guide", {"topic": "market"})
        guide = Guide.model_validate(result.structuredContent)
        assert handshake.instructions == INSTRUCTIONS
        assert isinstance(result.content[0], TextContent)
        assert json.loads(result.content[0].text) == result.structuredContent
        assert "instruments.resolve" in guide.steps
        assert "market.current_quotes" not in guide.steps
        assert "market.bars" not in guide.steps


@pytest.mark.asyncio
async def test_http_guidance_uses_current_oauth_grants(
    discovery_settings: tuple[Settings, rsa.RSAPrivateKey],
) -> None:
    """
    Alternate signed requests on one stateless endpoint without an MCP client SDK.
    """
    settings, key = discovery_settings
    app = build_server(settings).streamable_http_app()
    now = int(time.time())

    claims = {
        "iss": settings.issuer,
        "aud": settings.resource,
        "exp": now + 120,
        "iat": now,
        "client_id": "test",
    }

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            headers={"Accept": "application/json, text/event-stream"},
        ) as client,
    ):
        for subject, scope, paper, research in [
            ("operator", "read strategy paper research", True, True),
            ("operator", "read", False, False),
            ("operator", "read strategy research", False, True),
            ("operator", "read paper", False, False),
            ("operator", "read strategy paper", True, False),
            ("reader", "read strategy paper research", False, False),
        ]:
            token = jwt.encode(
                claims | {"sub": subject, "scope": scope},
                key,
                algorithm="RS256",
                headers={"typ": "at+jwt"},
            )

            for tool, extra in [
                ("strategy.start", {}),
                ("strategy.pause", {"paused": True}),
                ("positions.close", {"position_version": "1" * 32}),
            ]:
                request = {
                    "name": tool,
                    "arguments": {"deployment_id": "0" * 32, "idempotency_key": "probe", **extra},
                }

                denied = await client.post(
                    settings.resource,
                    json={"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": request},
                    headers={"Authorization": f"Bearer {token}"},
                )
                error = denied.json()["result"]
                assert error["isError"]
                expected = "Paper control unavailable" if paper else "Paper access required"
                assert expected in error["content"][0]["text"]

            for method, params, action, granted in [
                (
                    "tools/call",
                    {"name": "system.guide", "arguments": {"topic": "execution"}},
                    "strategy.start",
                    paper,
                ),
                (
                    "tools/call",
                    {"name": "system.guide", "arguments": {"topic": "execution"}},
                    "strategy.configure",
                    paper and research,
                ),
                ("resources/read", {"uri": "nautilus://guide/research"}, "backtest.run", research),
                ("prompts/get", {"name": "plan_execution"}, "risk.halt", paper),
            ]:
                response = await client.post(
                    settings.resource,
                    json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                    headers={"Authorization": f"Bearer {token}"},
                )
                assert response.status_code == 200
                result = response.json()["result"]
                assert not result.get("isError")
                assert (action in json.dumps(result)) is granted

    assert settings.paper_control is not None
    assert not settings.paper_control.exists()


@pytest.fixture
def provider_snapshot(tmp_path: Path, share_definition: dict) -> Path:
    """
    Save a native snapshot for this test's private archive.
    """
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 100)
    snapshot = tmp_path / "provider.json"
    snapshot.write_text(provider.snapshot_json(), encoding="utf-8")
    return snapshot


@pytest.mark.asyncio
async def test_http_archives_require_scope_and_per_alias_access(
    provider_snapshot: Path,
    discovery_settings: tuple[Settings, rsa.RSAPrivateKey],
    tmp_path: Path,
) -> None:
    """
    Distinguish archive scope from broker access and filter each alias per request.
    """
    settings, key = discovery_settings
    path = tmp_path / "offline.jsonl"
    header = {"version": 2, "environment": "sandbox", "account": "private-account"}
    path.write_text(json.dumps({"Header": header}, separators=(",", ":")) + "\n", encoding="utf-8")
    initial = path.read_bytes()
    config = tmp_path / "archives.toml"
    config.write_text(
        f'alias_key = "{bytes(range(32)).hex()}"\n'
        "[archives.offline]\n"
        f"path = {json.dumps(str(path))}\n"
        f"provider_snapshot = {json.dumps(str(provider_snapshot))}\n"
        'broker_account = "private-account"\n'
        'environment = "sandbox"\n'
        'readers = ["operator"]\n'
        "[archives.settled]\n"
        f"path = {json.dumps(str(tmp_path / 'missing.jsonl'))}\n"
        'broker_account = "other-account"\n'
        'environment = "production"\n'
        'production_instrument = "SBER-TQBR.MOEX"\n'
        'readers = ["reader"]\n',
        encoding="utf-8",
    )
    settings.archives = config
    app = build_server(settings).streamable_http_app()
    now = int(time.time())

    claims = {
        "iss": settings.issuer,
        "aud": settings.resource,
        "exp": now + 120,
        "iat": now,
        "client_id": "test",
    }

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            headers={"Accept": "application/json, text/event-stream"},
        ) as client,
    ):
        for subject, scope, visible in [
            ("operator", "read archive", "offline"),
            ("operator", "read strategy paper accounts", None),
            ("reader", "read archive", "settled"),
        ]:
            token = jwt.encode(
                claims | {"sub": subject, "scope": scope},
                key,
                algorithm="RS256",
                headers={"typ": "at+jwt"},
            )

            for name, args in [
                ("archives.list", {}),
                ("system.capabilities", {}),
                ("orders.list", {"account": "offline"}),
                ("reconciliation.replay", {"account": "offline"}),
                ("corporate_actions.coupon", {"account": "settled"}),
            ]:
                payload = {"name": name, "arguments": args}
                response = await client.post(
                    settings.resource,
                    json={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": payload},
                    headers={"Authorization": f"Bearer {token}"},
                )
                assert response.status_code == 200
                assert "private-account" not in response.text
                assert "offline.jsonl" not in response.text
                assert "provider.json" not in response.text
                assert "missing.jsonl" not in response.text
                result = response.json()["result"]
                if name == "archives.list":
                    aliases = result["structuredContent"]["result"]
                    assert [row["alias"] for row in aliases] == ([visible] if visible else [])
                elif name == "system.capabilities":
                    granted = result["structuredContent"]["read"]
                    assert ("orders.list" in granted) is bool(visible)
                    assert ("reconciliation.orders" in granted) is bool(visible)
                    assert ("reconciliation.replay" in granted) is (visible == "offline")
                    assert ("corporate_actions.coupon" in granted) is (visible == "settled")
                elif name in {"orders.list", "reconciliation.replay"}:
                    assert result["isError"] is (visible != "offline")
                else:
                    assert result["isError"]
    assert initial == path.read_bytes()
    assert not (tmp_path / "missing.jsonl").exists()


@pytest.mark.asyncio
async def test_all_configured_tools_match_workflow(
    provider_snapshot: Path,
    discovery_settings: tuple[Settings, rsa.RSAPrivateKey],
    tmp_path: Path,
) -> None:
    """
    Check every registered tool against the workflow in one server.
    """
    settings, _ = discovery_settings
    account_config = tmp_path / "accounts.toml"
    (tmp_path / "secret").write_text("test-only", encoding="utf-8")
    data = tmp_path / "parquet"
    data.mkdir()
    with account_config.open("a", encoding="utf-8") as stream:
        stream.write("\n[accounts.monitor]\nlocal=true\n")
        stream.write('broker_account="test"\nreaders=[]\ninstruments=[]\n')
        stream.write(f"token_file={json.dumps(str(tmp_path / 'secret'))}\n")
        stream.write(f"soak_log={json.dumps(str(tmp_path / 'node.log'))}\n")

    archive = tmp_path / "archives.toml"
    archive.write_text(
        f'alias_key="{bytes(range(32)).hex()}"\n'
        '[archives.history]\nenvironment="production"\nlocal=true\n'
        'broker_account="test"\nproduction_instrument="ABC-A.MOEX"\n'
        f"provider_snapshot={json.dumps(str(provider_snapshot))}\n"
        f"path={json.dumps(str(tmp_path / 'closed.jsonl'))}\n",
        encoding="utf-8",
    )
    manifest = tmp_path / "settlements.json"
    manifest.write_text("[]", encoding="utf-8")
    server = FastMCP("configured")
    register(
        server,
        Catalog(settings.catalog),
        data,
        queue=Queue(tmp_path / "local.db", "weekly", native_image="sha256:" + "1" * 64),
        sandbox=ServerSources(
            market=TBankHistoryClient("sandbox", "test-only", 12),
            accounts=account_config,
            archives=archive,
            settlements=manifest,
            order_logs=manifest,
            recovery=_recovery_config(tmp_path),
            broker_reports=_report_config(tmp_path, provider_snapshot),
            production_accounts=_spot_config(tmp_path, provider_snapshot),
            sandbox_admin=_admin_config(tmp_path),
            catalog_write=True,
            repair_delay_ns=1_000_000_000,
            stream_token_file=tmp_path / "secret",
            paper_control=tmp_path / "paper.db",
        ),
    )
    async with create_connected_server_and_client_session(server) as client:
        tools = (await client.list_tools()).tools
        expected = [name for group in MATRIX["mcp"].values() for name in group]
        assert sorted(tool.name for tool in tools) == sorted(expected)
        assert len(set(expected)) == len(expected)

        for tool in tools:
            assert tool.inputSchema, tool.name
            assert tool.outputSchema, tool.name
            assert tool.annotations is not None, tool.name
        capabilities = await client.call_tool("system.capabilities", {})
        result = capabilities.structuredContent
        assert result is not None
        enabled = set(
            result["read"]
            + result["research"]
            + result["paper"]
            + result["catalog_write"]
            + result["sandbox_admin"],
        )
        assert enabled == set(expected)
        assert set(result["synthetic_only"]) == {
            "derivatives.exercise",
            "derivatives.delivery",
            "orders.algorithm",
            "orders.concurrent",
            "orders.market",
            "positions.long",
            "positions.short",
        }
        assert set(result["synthetic_only"]) <= set(result["read"])
        targets = {
            f"{group}.{action}"
            for group, actions in MATRIX["workflow"].items()
            for action in actions
        }
        assert set(result["missing"]) == targets - enabled
        assert not (tmp_path / "paper.db").exists()
        assert not (tmp_path / "closed.jsonl").exists()


def _recovery_config(root: Path) -> Path:
    config = root / "recovery.toml"
    config.write_text(
        "[runs.demo]\n"
        f"base_dir={json.dumps(str(root / 'private-snapshot'))}\n"
        'instance_id="11111111-2222-4333-8444-555555555555"\n'
        'trader_id="RECOVERY-001"\n'
        'run_id="1798590000000000000-1a2b3c4d"\n'
        'instruments=["SBER-TQBR.MOEX"]\n'
        'accounts=["TBANK_SANDBOX-test"]\nexpiry=true\n'
        'local=true\nreaders=["operator"]\n',
        encoding="utf-8",
    )
    return config


@pytest.mark.asyncio
async def test_http_recovery_and_scenario_grants(
    discovery_settings: tuple[Settings, rsa.RSAPrivateKey],
    tmp_path: Path,
) -> None:
    """
    Keep sandbox previews and offline recovery separate across signed requests.
    """
    settings, key = discovery_settings
    settings.recovery = _recovery_config(tmp_path)
    secret = tmp_path / "secret"
    secret.write_text("test-only", encoding="utf-8")
    settings.sandbox_accounts = tmp_path / "sandbox.toml"
    settings.sandbox_accounts.write_text(
        '[accounts.demo]\nreaders=["operator"]\nbroker_account="private-account"\n'
        f"token_file={json.dumps(str(secret))}\ninstruments=[]\n",
        encoding="utf-8",
    )
    app = build_server(settings).streamable_http_app()
    now = int(time.time())

    claims = {
        "iss": settings.issuer,
        "aud": settings.resource,
        "exp": now + 120,
        "iat": now,
        "client_id": "test",
    }

    tools = {"node.recovery", "reconciliation.restart", "derivatives.expiry"}
    order = {"uid": "unknown", "side": "BUY", "lots": 1, "price": "250.00"}
    preview = {"account": "demo", "scenarios": [{"name": "one", "orders": [order]}]}

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            headers={"Accept": "application/json, text/event-stream"},
        ) as client,
    ):
        for subject, scope, allowed, scenarios in [
            ("operator", "read archive accounts strategy paper", False, True),
            ("operator", "read recovery", True, False),
            ("reader", "read recovery accounts", False, False),
        ]:
            token = jwt.encode(
                claims | {"sub": subject, "scope": scope},
                key,
                algorithm="RS256",
                headers={"typ": "at+jwt"},
            )

            for name, args in [
                ("system.configuration", {}),
                ("system.capabilities", {}),
                ("system.guide", {"topic": "accounts"}),
                ("sandbox.scenarios", preview),
                ("derivatives.expiry", {"alias": "demo", "instrument_id": "SBER-TQBR.MOEX"}),
                ("node.recovery", {"alias": "demo"}),
                ("reconciliation.restart", {"alias": "demo"}),
            ]:
                payload = {"name": name, "arguments": args}
                response = await client.post(
                    settings.resource,
                    json={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": payload},
                    headers={"Authorization": f"Bearer {token}"},
                )
                assert response.status_code == 200
                assert "private-snapshot" not in response.text
                assert "RECOVERY-001" not in response.text
                assert "private-account" not in response.text
                result = response.json()["result"]
                if name == "sandbox.scenarios":
                    assert result["isError"]
                    reason = (
                        "Sandbox scenario unavailable" if scenarios else "Unknown sandbox account"
                    )
                    assert reason in result["content"][0]["text"]
                elif name in tools:
                    assert result["isError"]
                    reason = (
                        "Recovery snapshot unavailable" if allowed else "Recovery access required"
                    )

                    if name == "derivatives.expiry" and not allowed:
                        reason = "Expiry access required"
                    assert reason in result["content"][0]["text"]
                elif name == "system.configuration":
                    assert result["structuredContent"]["expiry_aliases"] == (
                        "demo" if allowed else ""
                    )
                    assert result["structuredContent"]["recovery_aliases"] == (
                        "demo" if allowed else ""
                    )
                else:
                    field = "steps" if name == "system.guide" else "read"
                    visible = set(result["structuredContent"][field])
                    assert visible & tools == (tools if allowed else set())
                    assert ("sandbox.scenarios" in visible) is scenarios

    assert not (tmp_path / "private-snapshot").exists()


def _report_config(root: Path, snapshot: Path) -> Path:
    config = root / "reports.toml"
    token = root / "read.token"
    token.write_text("test-only", encoding="utf-8")
    task = root / "descriptor.json"
    task.write_text("private-task", encoding="utf-8")
    config.write_text(
        '[reports.verified]\nlocal=true\nreaders=["operator"]\n'
        'broker_account="private-account"\n'
        f"token_file={json.dumps(str(token))}\n"
        f"provider_snapshot={json.dumps(str(snapshot))}\n"
        f"tasks=[{json.dumps(str(task))}]\n",
        encoding="utf-8",
    )
    return config


@pytest.mark.asyncio
async def test_reports_require_explicit_permission(
    provider_snapshot: Path,
    discovery_settings: tuple[Settings, rsa.RSAPrivateKey],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Check production report permissions and protect private identifiers.
    """
    from types import SimpleNamespace

    from nautilus_mcp import broker_reports

    settings, key = discovery_settings
    settings.broker_reports = _report_config(tmp_path, provider_snapshot)
    attempts = []

    class History:
        def __init__(self, environment: str, token: str, timeout: int) -> None:
            assert (environment, token, timeout) == ("production", "test-only", 12)

        async def audit_production_broker_reports(self, provider, account, tasks):
            assert isinstance(provider, TBankInstrumentProvider)
            assert account == "private-account"
            assert tasks == ["private-task"]
            attempts.append(True)
            if len(attempts) == 3:
                raise RuntimeError("private-account private-task test-only")

            pending = len(attempts) == 1

            return SimpleNamespace(window_ns=(100, 200)), SimpleNamespace(
                is_complete=not pending,
                ready_reports=0 if pending else 1,
                pending_reports=int(pending),
                matched_orders=0 if pending else 1,
                matched_trades=0 if pending else 2,
                missing_trades=2 if pending else 0,
                trade_commissions_rub_nanos={}
                if pending
                else {"private-trade": 123456789, "other": 1},
                matched_evidence_sha256="" if pending else "a" * 64,
            )

    monkeypatch.setattr(broker_reports, "TBankHistoryClient", History)
    app = build_server(settings).streamable_http_app()
    now = int(time.time())

    claims = {
        "iss": settings.issuer,
        "aud": settings.resource,
        "exp": now + 120,
        "iat": now,
        "client_id": "test",
    }

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            headers={"Accept": "application/json, text/event-stream"},
        ) as client,
    ):
        for subject, scope, alias, expected in [
            ("operator", "read archive accounts strategy paper", "verified", "denied"),
            ("reader", "read reports", "verified", "denied"),
            ("operator", "read reports", "another", "denied"),
            ("operator", "read reports", "verified", "pending"),
            ("operator", "read reports", "verified", "complete"),
            ("operator", "read reports", "verified", "failed"),
        ]:
            token = jwt.encode(
                claims | {"sub": subject, "scope": scope},
                key,
                algorithm="RS256",
                headers={"typ": "at+jwt"},
            )
            info = await client.post(
                settings.resource,
                json={
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "system.configuration", "arguments": {}},
                },
                headers={"Authorization": f"Bearer {token}"},
            )
            config = info.json()["result"]["structuredContent"]
            granted = subject == "operator" and scope == "read reports"
            assert config["broker_report_aliases"] == ("verified" if granted else "")
            assert config["broker_reports"] == ("production" if granted else "disabled")
            payload = {"name": "reports.broker", "arguments": {"alias": alias}}
            response = await client.post(
                settings.resource,
                json={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": payload},
                headers={"Authorization": f"Bearer {token}"},
            )
            assert response.status_code == 200
            assert "private-" not in response.text
            assert "test-only" not in response.text
            result = response.json()["result"]
            if expected in {"denied", "failed"}:
                assert result["isError"]
                assert (
                    "access required" if expected == "denied" else "audit unavailable"
                ) in response.text
                continue
            assert not result["isError"]
            row = result["structuredContent"]
            assert row["complete"] is (expected == "complete")
            assert row["pending_reports"] == int(expected == "pending")
            assert row["missing_trades"] == (2 if expected == "pending" else 0)
            assert row["matched_commissions_rub_nanos"] == (
                "123456790" if expected == "complete" else None
            )

    assert len(attempts) == 3


@pytest.mark.asyncio
async def test_reports_reject_invalid_native_task(
    provider_snapshot: Path,
    tmp_path: Path,
) -> None:
    """
    Reject malformed descriptors in the native binding before any network request.
    """
    from nautilus_mcp.broker_reports import register_reports

    server = FastMCP("reports")
    config = _report_config(tmp_path, provider_snapshot)
    register_reports(server, config)
    async with create_connected_server_and_client_session(server) as client:
        for arguments in [
            {"alias": "verified", "token_file": "unexpected"},
            {"alias": "unknown"},
            {"alias": "verified"},
        ]:
            result = await client.call_tool("reports.broker", arguments)
            assert result.isError
            assert "private-task" not in str(result.content)
            assert "private-account" not in str(result.content)
            assert "test-only" not in str(result.content)
        assert "audit unavailable" in str(result.content)


def _production_config(root: Path) -> Path:
    config = root / "production.toml"
    token = root / "direct.token"
    token.write_text("test-only", encoding="utf-8")
    config.write_text(
        '[accounts.verified]\ncash_day=true\nlocal=true\nreaders=["operator"]\n'
        'broker_account="private-account"\n'
        f"token_file={json.dumps(str(token))}\n"
        '[accounts.basic]\nlocal=true\nreaders=["operator"]\n'
        'broker_account="private-account-other"\n'
        f"token_file={json.dumps(str(token))}\n",
        encoding="utf-8",
    )
    return config


def _spot_config(root: Path, provider: Path) -> Path:
    config = _production_config(root)
    with config.open("a", encoding="utf-8") as stream:
        stream.write(
            f"[accounts.verified.spot_review]\njournal={json.dumps(str(root / 'orders.journal'))}\n"
            f"provider_snapshot={json.dumps(str(provider))}\n"
            'production_instrument="SBER-TQBR.MOEX"\n',
        )

    config.write_text(
        config.read_text(encoding="utf-8").replace(
            "cash_day=true",
            f"cash_day=true\ncash_day_reports=[{json.dumps(str(root / 'report.json'))}]",
        ),
        encoding="utf-8",
    )
    return config


def test_spot_comparison_requires_reports(tmp_path: Path) -> None:
    """
    Reject configuration without operator-provided broker reports.
    """
    from nautilus_mcp import account_risk

    config = _spot_config(tmp_path, tmp_path / "provider.json")
    config.write_text(
        config.read_text(encoding="utf-8").replace("cash_day_reports=", "# cash_day_reports="),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Invalid production account settings"):
        account_risk.ProductionReads(config, remote=False)


def test_cash_day_principal_requires_report_descriptors(tmp_path: Path) -> None:
    """
    Reject repayment disclosure without the report evidence required to verify it.
    """
    from nautilus_mcp import account_risk

    config = _production_config(tmp_path)
    config.write_text(
        config.read_text(encoding="utf-8").replace(
            "cash_day=true",
            "cash_day=true\ncash_day_principal=true",
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Invalid production account settings"):
        account_risk.ProductionReads(config, remote=False)


@pytest.mark.asyncio
async def test_cash_archive_requires_independent_evidence_on_both_reads(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject a failed archive check without disclosing the operator policy.
    """
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from unittest.mock import Mock

    from nautilus_mcp import account_risk

    config = _production_config(tmp_path)
    archive = tmp_path / "history.tbhist"
    limits = tmp_path / "limits.json"
    task = tmp_path / "report.json"
    digest = "a" * 64
    with config.open("a", encoding="utf-8") as stream:
        stream.write(
            f"[accounts.verified.cash_archive]\narchive={json.dumps(str(archive))}\n"
            f"limits={json.dumps(str(limits))}\ndigest={json.dumps(digest)}\n",
        )
    with pytest.raises(ValueError, match="Invalid production account settings"):
        account_risk.ProductionReads(config, remote=False)
    source = config.read_text(encoding="utf-8").replace(
        "cash_day=true",
        f"cash_day=true\ncash_day_reports=[{json.dumps(str(task))}]",
    )

    for invalid in (
        source.replace(str(limits), str(archive)),
        source.replace(str(archive), "relative"),
        source.replace(digest, "invalid"),
    ):
        config.write_text(invalid, encoding="utf-8")
        with pytest.raises(ValueError, match="Invalid production account settings"):
            account_risk.ProductionReads(config, remote=False)
    config.write_text(source, encoding="utf-8")
    task.write_text("private-task", encoding="utf-8")
    archive.write_bytes(b"private-archive")
    limits.write_text("private-policy", encoding="utf-8")
    factory = Mock(spec=TBankHistoryClient)
    history = factory.return_value
    history.moex_account_instruments = AsyncMock(return_value=object())

    equity = SimpleNamespace(
        floor_rub_nanos=2**65,
        adjusted_rub_nanos=2**65,
        net_transfers_rub_nanos=-1,
        above_floor=False,
    )

    error = ValueError("private-policy")
    check = Mock(side_effect=[equity, equity, equity, error, error])

    audit = SimpleNamespace(
        window_ns=(2_000_000_000, 3_000_000_000),
        portfolio_value_rub_nanos=2**65 - 1,
        reported_cash_exposure_rub_nanos=0,
        reported_daily_yield_rub_nanos=0,
        daily_reference_rub_nanos=Mock(return_value=2**65 - 1),
        archived_cash_equity=check,
    )

    opening = SimpleNamespace(day_start_secs=1)

    history.audit_production_cash_day_with_reports = AsyncMock(
        return_value=(audit, opening, SimpleNamespace(is_complete=True)),
    )

    monkeypatch.setattr(account_risk, "TBankHistoryClient", factory)
    server = FastMCP("cash")
    account_risk.register_margin(server, account_risk.ProductionReads(config, remote=False))
    async with create_connected_server_and_client_session(server) as client:
        for expected_error in (False, True, True):
            result = await client.call_tool("accounts.cash_day", {"account": "verified"})
            assert result.isError is expected_error
            assert "private-" not in str(result)
            assert digest not in str(result)
            if not expected_error:
                assert result.structuredContent["authorizes_trading"] is False
                assert result.structuredContent["audited_equity"] == {
                    "adjusted_rub_nanos": str(2**65),
                    "net_transfers_rub_nanos": "-1",
                    "floor_rub_nanos": str(2**65),
                    "above_floor": False,
                }
        archive.write_bytes(b"x" * (1024 * 1024 + 1))
        assert (await client.call_tool("accounts.cash_day", {"account": "verified"})).isError
    assert check.call_count == 5
    for call in check.call_args_list:
        assert call.args == (opening, "private-policy", b"private-archive", digest, 0)


@pytest.mark.asyncio
async def test_production_cash_day_requires_both_report_checks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Reject incomplete coverage without a fallback or disclosure of task data.
    """
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from unittest.mock import Mock

    from nautilus_mcp import account_risk

    config = _production_config(tmp_path)
    task = tmp_path / "report.json"
    task.write_text("private-task", encoding="utf-8")
    config.write_text(
        config.read_text(encoding="utf-8").replace(
            "cash_day=true",
            f"cash_day=true\ncash_day_principal=true\ncash_day_reports=[{json.dumps(str(task))}]",
        ),
        encoding="utf-8",
    )
    factory = Mock(spec=TBankHistoryClient)
    history = factory.return_value
    history.moex_account_instruments = AsyncMock(return_value=object())
    history.audit_production_cash_day = AsyncMock()

    audit = SimpleNamespace(
        window_ns=(2_000_000_000, 3_000_000_000),
        bond_principal=[
            SimpleNamespace(ts_event=999_999_999, amount_nanos=10),
            SimpleNamespace(ts_event=1_000_000_000, amount_nanos=2**65),
            SimpleNamespace(ts_event=1_000_000_001, amount_nanos=1),
        ],
        portfolio_value_rub_nanos=100,
        reported_cash_exposure_rub_nanos=0,
        reported_daily_yield_rub_nanos=1,
        daily_reference_rub_nanos=Mock(return_value=99),
    )

    complete = (audit, SimpleNamespace(day_start_secs=1), SimpleNamespace(is_complete=True))
    incomplete = (*complete[:2], SimpleNamespace(is_complete=False))

    history.audit_production_cash_day_with_reports = AsyncMock(
        side_effect=[complete, complete, complete, incomplete, incomplete],
    )

    monkeypatch.setattr(account_risk, "TBankHistoryClient", factory)
    server = FastMCP("cash")
    account_risk.register_margin(server, account_risk.ProductionReads(config, remote=False))
    async with create_connected_server_and_client_session(server) as client:
        for expected_error in (False, True, True):
            result = await client.call_tool("accounts.cash_day", {"account": "verified"})
            assert result.isError is expected_error
            assert "private-task" not in str(result)
            assert "private-account" not in str(result)
            if not expected_error:
                assert result.structuredContent["authorizes_trading"] is False
                assert result.structuredContent["bond_principal_rub_nanos"] == str(2**65 + 1)
        task.unlink()
        assert (await client.call_tool("accounts.cash_day", {"account": "verified"})).isError

    history.audit_production_cash_day.assert_not_awaited()
    calls = history.audit_production_cash_day_with_reports.await_args_list
    assert len(calls) == 5
    assert all(call.args[2] == ["private-task"] for call in calls)


@pytest.mark.asyncio
async def test_production_risk_scopes(
    discovery_settings: tuple[Settings, rsa.RSAPrivateKey],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Require separate read permission and distinguish disabled margin from faults.
    """
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from unittest.mock import Mock

    from nautilus_mcp import account_risk

    from nautilus_trader.model import MarginBalance
    from nautilus_trader.model import Money

    settings, key = discovery_settings
    settings.production_accounts = _production_config(tmp_path)
    factory = Mock(spec=TBankHistoryClient)

    factory.return_value.account_withdrawal = AsyncMock(
        return_value=SimpleNamespace(
            window_ns=(10, 20),
            money_nanos=[("RUB", 2**65 + 1)],
            blocked_nanos=[("RUB", 1)],
            guarantee_nanos=[("CNY", 3_000_000_007)],
        ),
    )

    factory.return_value.audit_production_margin = AsyncMock(
        side_effect=[
            SimpleNamespace(
                liquid_portfolio=Money.from_str("-10.01 RUB"),
                margin=MarginBalance(Money.from_str("45.00 RUB"), Money.from_str("30.00 RUB")),
                margin_with_orders=Money.from_str("52.02 RUB"),
                funds_shortfall=Money.from_str("55.01 RUB"),
            ),
            None,
            RuntimeError("private-account test-only"),
        ],
    )

    initial = SimpleNamespace(window_ns=(10, 15))
    checked = Mock(side_effect=[2**65 + 1, RuntimeError("private-account test-only")])

    final = SimpleNamespace(
        window_ns=(17, 20),
        portfolio_value_rub_nanos=2**65,
        reported_cash_exposure_rub_nanos=0,
        reported_daily_yield_rub_nanos=-1,
        daily_reference_rub_nanos=checked,
    )

    opening = SimpleNamespace(day_start_secs=75600)
    provider = object()
    factory.return_value.moex_account_instruments = AsyncMock(return_value=provider)

    factory.return_value.audit_production_cash_day = AsyncMock(
        side_effect=[(initial, opening), (final, opening)] * 2,
    )

    monkeypatch.setattr(account_risk, "TBankHistoryClient", factory)
    app = build_server(settings).streamable_http_app()
    now = int(time.time())

    claims = {
        "iss": settings.issuer,
        "aud": settings.resource,
        "exp": now + 120,
        "iat": now,
        "client_id": "test",
    }

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            headers={"Accept": "application/json, text/event-stream"},
        ) as client,
    ):

        async def call(name, args, subject="operator", scope="read production_accounts"):
            token = jwt.encode(
                claims | {"sub": subject, "scope": scope},
                key,
                algorithm="RS256",
                headers={"typ": "at+jwt"},
            )
            payload = {"name": name, "arguments": args}
            response = await client.post(
                settings.resource,
                json={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": payload},
                headers={"Authorization": f"Bearer {token}"},
            )
            assert response.status_code == 200
            assert "private-account" not in response.text
            assert "test-only" not in response.text
            return response.json()["result"]

        query = {"account": "verified"}
        limits = query | {"environment": "production"}

        for subject, scope in [
            ("reader", "read production_accounts"),
            ("operator", "read accounts reports archive paper"),
        ]:
            for tool, args in [
                ("accounts.margin", query),
                ("accounts.limits", limits),
                ("accounts.cash_day", query),
            ]:
                assert (await call(tool, args, subject, scope))["isError"]
            info = await call("system.configuration", {}, subject, scope)
            assert not info["structuredContent"]["production_account_aliases"]
            assert not info["structuredContent"]["cash_day_aliases"]
            visible = await call("system.capabilities", {}, subject, scope)
            assert "accounts.cash_day" not in visible["structuredContent"]["read"]
        assert (await call("accounts.limits", query | {"environment": "sandbox"}))["isError"]
        assert (await call("accounts.limits", query))["isError"]
        assert (await call("accounts.margin", {"account": "unknown"}))["isError"]
        assert (await call("accounts.cash_day", {"account": "basic"}))["isError"]
        assert (await call("accounts.cash_day", {"account": "unknown"}))["isError"]
        factory.assert_not_called()
        enabled = (await call("system.capabilities", {}))["structuredContent"]["read"]
        assert "accounts.margin" in enabled
        assert "accounts.cash_day" in enabled
        info = await call("system.configuration", {})
        assert info["structuredContent"]["cash_day_aliases"] == "verified"
        assert "accounts.limits" in enabled
        assert "accounts.balance" not in enabled
        result = (await call("accounts.limits", limits))["structuredContent"]
        assert result["money"] == [{"currency": "RUB", "nanos": str(2**65 + 1)}]
        assert result["blocked"][0]["nanos"] == "1"
        assert result["blocked_guarantee"] == [{"currency": "CNY", "nanos": "3000000007"}]
        factory.assert_called_once_with("production", "test-only", 12)
        factory.return_value.account_withdrawal.assert_awaited_once_with("private-account")
        margin = (await call("accounts.margin", query))["structuredContent"]
        assert margin["enabled"]
        assert margin["components"] == {
            "liquid_portfolio_rub": "-10.01",
            "initial_rub": "45.00",
            "maintenance_rub": "30.00",
            "with_orders_rub": "52.02",
            "shortfall_rub": "55.01",
        }
        disabled = (await call("accounts.margin", query))["structuredContent"]
        assert not disabled["enabled"]
        assert disabled["components"] is None
        assert (await call("accounts.margin", query))["isError"]
        day = (await call("accounts.cash_day", query))["structuredContent"]
        assert day == {
            "account": "verified",
            "environment": "production",
            "start_ns": "10",
            "end_ns": "20",
            "moscow_day_start_secs": "75600",
            "portfolio_value_rub_nanos": str(2**65),
            "reported_exposure_rub_nanos": "0",
            "reported_daily_yield_rub_nanos": "-1",
            "diagnostic_reference_rub_nanos": str(2**65 + 1),
            "bond_principal_rub_nanos": None,
            "authorizes_trading": False,
        }
        checked.assert_called_once_with(initial, max_span_ns=120_000_000_000)
        assert factory.return_value.audit_production_cash_day.await_count == 2
        failed = await call("accounts.cash_day", query)
        assert failed["isError"]
        assert "Cash day audit unavailable" in str(failed)


@pytest.mark.asyncio
async def test_catalog_grants(
    discovery_settings: tuple[Settings, rsa.RSAPrivateKey],
    tmp_path: Path,
) -> None:
    """
    Require both catalog writer membership and the separate write scope.
    """
    settings, key = discovery_settings
    settings.parquet = tmp_path
    settings.catalog_writers = {"operator"}
    app = build_server(settings).streamable_http_app()
    now = int(time.time())

    claims = {
        "iss": settings.issuer,
        "aud": settings.resource,
        "exp": now + 120,
        "iat": now,
        "client_id": "test",
    }

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            headers={"Accept": "application/json, text/event-stream"},
        ) as client,
    ):
        for subject, scope, allowed in [
            ("operator", "read accounts paper strategy research", False),
            ("reader", "read catalog_write", False),
            ("operator", "read catalog_write", True),
        ]:
            token = jwt.encode(
                claims | {"sub": subject, "scope": scope},
                key,
                algorithm="RS256",
                headers={"typ": "at+jwt"},
            )

            args = {
                "instrument_id": "ABC-TQBR.MOEX",
                "interval": "1-MINUTE",
                "idempotency_key": "example",
                "artifact": {"jsonl": "invalid", "count": 1, "sha256": "0" * 64},
            }

            for name, params in [("system.capabilities", {}), ("catalog.import", args)]:
                response = await client.post(
                    settings.resource,
                    json={
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "tools/call",
                        "params": {"name": name, "arguments": params},
                    },
                    headers={"Authorization": f"Bearer {token}"},
                )
                assert response.status_code == 200
                result = response.json()["result"]
                if name == "system.capabilities":
                    assert result["structuredContent"]["catalog_write"] == (
                        ["catalog.import"] if allowed else []
                    )
                else:
                    assert result["isError"]
                    assert (
                        "conflicting catalog import" if allowed else "Catalog write access required"
                    ) in response.text


def _admin_config(root: Path) -> Path:
    config = root / "admin.toml"
    token = root / "admin.token"
    token.write_text("test-only", encoding="utf-8")
    config.write_text(
        f"token_file={json.dumps(str(token))}\n"
        f"journal={json.dumps(str(root / 'ledger.db'))}\n"
        '[slots.demo]\noperators=["operator"]\nlocal=true\n'
        'name="private-name"\nfunding_kopecks=1207\n',
        encoding="utf-8",
    )
    return config


@pytest.mark.asyncio
async def test_admin_grants(
    discovery_settings: tuple[Settings, rsa.RSAPrivateKey],
    tmp_path: Path,
) -> None:
    """
    Require a sandbox administrator grant in addition to the OAuth scope.
    """
    settings, key = discovery_settings
    settings.sandbox_admin = _admin_config(tmp_path)
    app = build_server(settings).streamable_http_app()
    now = int(time.time())

    claims = {
        "iss": settings.issuer,
        "aud": settings.resource,
        "exp": now + 120,
        "iat": now,
        "client_id": "test",
    }

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            headers={"Accept": "application/json, text/event-stream"},
        ) as client,
    ):
        for subject, scope, allowed in [
            ("operator", "read accounts paper strategy research", False),
            ("reader", "read sandbox_admin", False),
            ("operator", "read sandbox_admin", True),
        ]:
            token = jwt.encode(
                claims | {"sub": subject, "scope": scope},
                key,
                algorithm="RS256",
                headers={"typ": "at+jwt"},
            )

            args = {
                "request": {"alias": "demo", "idempotency_key": "one", "expected_kopecks": "1207"},
            }

            for name, params in [("system.capabilities", {}), ("sandbox.fund", args)]:
                response = await client.post(
                    settings.resource,
                    json={
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "tools/call",
                        "params": {"name": name, "arguments": params},
                    },
                    headers={"Authorization": f"Bearer {token}"},
                )
                assert response.status_code == 200
                result = response.json()["result"]
                if name == "system.capabilities":
                    assert bool(result["structuredContent"]["sandbox_admin"]) == allowed
                else:
                    assert result["isError"]
                    assert (
                        "Unconfirmed sandbox change"
                        if allowed
                        else "Sandbox administration access required"
                    ) in response.text
                    assert "private-name" not in response.text


@pytest.mark.asyncio
async def test_production_spot_comparison_is_scoped_and_redacted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Distinguish incomplete terms and request conflicts from unavailable broker evidence.
    """
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from unittest.mock import Mock

    from nautilus_mcp import account_risk

    config = _spot_config(tmp_path, tmp_path / "provider.json")
    journal = tmp_path / "orders.journal"
    (tmp_path / "provider.json").write_text("snapshot", encoding="utf-8")
    (tmp_path / "report.json").write_text("private-task", encoding="utf-8")
    factory = Mock(spec=TBankHistoryClient)

    class RequestConflictError(RuntimeError):
        conflicting_venue_order_ids = ("private-id",)
        orders_checked = 3

    snapshot = AsyncMock(
        side_effect=[
            RequestConflictError("private-account"),
            (None, SimpleNamespace(reports_complete=True), [], SimpleNamespace(is_complete=False)),
            (None, SimpleNamespace(reports_complete=False), [], SimpleNamespace(is_complete=True)),
            (None, SimpleNamespace(reports_complete=True), [], SimpleNamespace(is_complete=True)),
            RuntimeError("private-account"),
        ],
    )

    factory.return_value.spot_recovery_snapshot = snapshot
    monkeypatch.setattr(account_risk, "TBankHistoryClient", factory)
    monkeypatch.setattr(account_risk, "TBankInstrumentProvider", Mock())
    production = account_risk.ProductionReads(config, remote=False)
    assert production.spot_review_aliases() == ["verified"]
    server = FastMCP("comparison")
    account_risk.register_margin(server, production)
    async with create_connected_server_and_client_session(server) as client:
        for alias in ("basic", "missing"):
            assert (await client.call_tool("reconciliation.spot", {"account": alias})).isError
        factory.assert_not_called()

        for outcome in ("request_conflict", "incomplete", "incomplete", "matched", None):
            result = await client.call_tool("reconciliation.spot", {"account": "verified"})
            for value in (
                "private-account",
                "private-id",
                "private-task",
                "test-only",
                str(journal),
            ):
                assert value not in result.model_dump_json()
            assert result.isError is (outcome is None)
            if outcome:
                row = result.structuredContent
                assert row is not None
                assert row["authorizes_trading"] is False
                assert row["outcome"] == outcome
                if outcome == "request_conflict":
                    assert row["legacy_orders_checked"] == 3
                    assert row["request_conflicts"] == 1
    assert snapshot.await_count == 5
    assert all(
        call.kwargs["broker_report_tasks"] == ["private-task"] for call in snapshot.await_args_list
    )
    assert not journal.exists()


@pytest.mark.asyncio
async def test_request_comparison_without_current_listing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Expose counts only, even when the current instrument snapshot is unavailable.
    """
    from unittest.mock import AsyncMock
    from unittest.mock import Mock

    from nautilus_mcp import account_risk

    config = _spot_config(tmp_path, tmp_path / "missing.json")
    factory = Mock(spec=TBankHistoryClient)
    compare = AsyncMock(side_effect=[(13, 4), (13, 0), (0, 0), (1, 2), RuntimeError("private-id")])
    factory.return_value.compare_legacy_request_ids = compare
    monkeypatch.setattr(account_risk, "TBankHistoryClient", factory)
    production = account_risk.ProductionReads(config, remote=False)
    server = FastMCP("comparison")
    account_risk.register_margin(server, production)
    async with create_connected_server_and_client_session(server) as client:
        name = "reconciliation.request_ids"
        for alias in ("basic", "missing"):
            assert (await client.call_tool(name, {"account": alias})).isError
        factory.assert_not_called()

        for expected in [4, 0, None, None, None]:
            result = await client.call_tool(name, {"account": "verified"})
            for value in ("private-account", "private-id", "test-only", str(tmp_path)):
                assert value not in result.model_dump_json()
            assert result.isError is (expected is None)
            if expected is not None:
                assert result.structuredContent == {
                    "account": "verified",
                    "environment": "production",
                    "legacy_orders_checked": 13,
                    "request_conflicts": expected,
                    "authorizes_trading": False,
                }
    assert compare.await_count == 5
    assert not (tmp_path / "orders.journal").exists()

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
Audit saved production report tasks using the native read-only history client.
"""

import asyncio
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import Self

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field
from pydantic import SecretStr
from pydantic import model_validator

from nautilus_mcp.monitoring import Alias
from nautilus_mcp.snapshots import READ
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider


class ReportFiles(BaseModel):
    """
    Limit an audit to one operator-selected account, inventory and task set.
    """

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    broker_account: SecretStr
    token_file: Path
    provider_snapshot: Path
    tasks: list[Path] = Field(min_length=1, max_length=24)
    readers: set[str] = Field(default_factory=set)
    local: bool = False

    @model_validator(mode="after")
    def check_scope(self) -> Self:
        """
        Reject ambiguous paths, duplicate tasks and missing permissions.
        """
        if not self.broker_account.get_secret_value().strip() or not (self.local or self.readers):
            raise ValueError("Missing account or permission")
        paths = [self.token_file, self.provider_snapshot, *self.tasks]
        if len(set(paths)) != len(paths) or not all(path.is_absolute() for path in paths):
            raise ValueError("Expected distinct absolute paths")
        return self


class ReportSettings(BaseModel, extra="forbid"):
    """
    Bind private report inputs to public aliases.
    """

    reports: dict[Alias, ReportFiles] = Field(min_length=1, max_length=128)


class ReportAudit(BaseModel):
    """
    Expose aggregate evidence and exact RUB fees only for matched trades.
    """

    alias: Alias
    start_ns: str
    end_ns: str
    complete: bool
    ready_reports: int
    pending_reports: int
    matched_orders: int
    matched_trades: int
    missing_trades: int
    matched_commissions_rub_nanos: str | None
    matched_evidence_sha256: str


async def _audit(alias: str, files: ReportFiles) -> ReportAudit:
    provider = TBankInstrumentProvider.from_snapshot_json(
        files.provider_snapshot.read_text(encoding="utf-8"),
    )
    tasks = [path.read_text(encoding="utf-8") for path in files.tasks]
    token = files.token_file.read_text(encoding="utf-8").strip()
    if not token:
        raise ValueError("Missing read token")
    client = TBankHistoryClient("production", token, 12)
    audit, result = await client.audit_production_broker_reports(
        provider,
        files.broker_account.get_secret_value(),
        tasks,
    )
    start, end = audit.window_ns
    fees = result.trade_commissions_rub_nanos
    if len(fees) != result.matched_trades:
        raise ValueError("Incomplete commission evidence")

    return ReportAudit(
        alias=alias,
        start_ns=str(start),
        end_ns=str(end),
        complete=result.is_complete,
        ready_reports=result.ready_reports,
        pending_reports=result.pending_reports,
        matched_orders=result.matched_orders,
        matched_trades=result.matched_trades,
        missing_trades=result.missing_trades,
        matched_commissions_rub_nanos=str(sum(fees.values())) if fees else None,
        matched_evidence_sha256=result.matched_evidence_sha256,
    )


def register_reports(server: FastMCP, path: Path) -> Callable[[], list[str]]:
    """
    Authorize each read separately from sandbox, trading and offline archives.
    """
    try:
        sources = ReportSettings.model_validate(
            tomllib.loads(path.read_text(encoding="utf-8")),
        ).reports
    except (OSError, ValueError):
        raise ValueError("Invalid private broker report settings") from None
    remote = server.settings.auth is not None
    lock = asyncio.Lock()

    def allowed() -> list[str]:
        if not remote:
            return sorted(k for k, v in sources.items() if v.local)
        token = get_access_token()
        if not token or not token.subject or not {"read", "reports"} <= set(token.scopes):
            return []
        return sorted(k for k, v in sources.items() if token.subject in v.readers)

    @server.tool(name="reports.broker", annotations=READ)
    async def broker(alias: Alias) -> ReportAudit:
        """
        Check saved production reports against current holdings and cash operations.

        Pending reports or missing trades leave coverage incomplete. Fees cover matches
        only.

        """
        if alias not in allowed():
            raise ValueError("Broker report access required")
        try:
            async with lock:
                return await _audit(alias, sources[alias])
        except (OSError, ValueError, RuntimeError, TypeError, ArithmeticError):
            raise ValueError("Broker report audit unavailable") from None

    return allowed

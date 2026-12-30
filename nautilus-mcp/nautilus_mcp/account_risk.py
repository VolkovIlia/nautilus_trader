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
Expose independent broker observations of withdrawal limits and account margin.
"""

import asyncio
import time
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Literal
from typing import Self

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field
from pydantic import SecretStr
from pydantic import model_validator

from nautilus_mcp.monitoring import Alias
from nautilus_mcp.previews import _rub
from nautilus_mcp.snapshots import READ
from nautilus_trader.adapters.russian import TBankHistoryClient


if TYPE_CHECKING:
    from nautilus_mcp.accounts import Source


class ProductionAccount(BaseModel):
    """
    Bind an operator-managed production read token to one account.
    """

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True, strict=True)
    broker_account: SecretStr
    token_file: Path = Field(strict=False)
    readers: set[str] = Field(default_factory=set, strict=False)
    local: bool = False

    @model_validator(mode="after")
    def check_scope(self) -> Self:
        """
        Reject missing credentials and ambiguous permissions.
        """
        if not self.token_file.is_absolute() or not self.broker_account.get_secret_value().strip():
            raise ValueError("Invalid production account")

        if not self.local and not self.readers:
            raise ValueError("Missing permission")
        return self


class ProductionAccounts(BaseModel, extra="forbid"):
    """
    Store production risk observations separately from sandbox sources.
    """

    accounts: dict[Alias, ProductionAccount] = Field(min_length=1, max_length=128)


class Amount(BaseModel):
    """
    Report a broker monetary amount in exact currency nanounits.
    """

    currency: str
    nanos: str


class Withdrawal(BaseModel):
    """
    Preserve all three independent broker rows by currency.
    """

    account: Alias
    environment: Literal["production", "sandbox"]
    start_ns: str
    end_ns: str
    money: list[Amount]
    blocked: list[Amount]
    blocked_guarantee: list[Amount]


class Components(BaseModel):
    """
    Report exact broker margin components in RUB.
    """

    liquid_portfolio_rub: str
    initial_rub: str
    maintenance_rub: str
    with_orders_rub: str
    shortfall_rub: str


class Margin(BaseModel):
    """
    Distinguish an explicit disabled response from an unavailable observation.
    """

    account: Alias
    environment: Literal["production"] = "production"
    start_ns: str
    end_ns: str
    enabled: bool
    components: Components | None


class ProductionReads:
    """
    Resolve a permitted account for each caller without accepting a token from MCP.
    """

    def __init__(self, path: Path, *, remote: bool) -> None:
        """
        Load the private allowlist once.
        """
        try:
            self.sources = ProductionAccounts.model_validate(
                tomllib.loads(path.read_text(encoding="utf-8")),
            ).accounts
        except (OSError, ValueError):
            raise ValueError("Invalid production account settings") from None
        self.remote = remote
        self.lock = asyncio.Lock()

    def allowed(self) -> list[str]:
        """
        Check the token scope and the account-specific grant.
        """
        if not self.remote:
            return sorted(k for k, v in self.sources.items() if v.local)
        token = get_access_token()

        if (
            not token
            or not token.subject
            or not {"read", "production_accounts"} <= set(token.scopes)
        ):
            return []
        return sorted(k for k, v in self.sources.items() if token.subject in v.readers)

    def resolve(self, alias: str) -> tuple[TBankHistoryClient, str]:
        """
        Read the token only after authorization.
        """
        if alias not in self.allowed():
            raise ValueError("Production account access required")
        source = self.sources[alias]
        token = source.token_file.read_text(encoding="utf-8").strip()
        if not token:
            raise ValueError("Missing read token")
        return TBankHistoryClient("production", token, 12), source.broker_account.get_secret_value()


def register_margin(server: FastMCP, production: ProductionReads) -> None:
    """
    Expose the broker's account-wide margin observation.
    """

    @server.tool(name="accounts.margin", annotations=READ)
    async def margin(account: Alias) -> Margin:
        """
        Read production margin in RUB.

        Only an explicit broker response disables margin.

        """
        if account not in production.allowed():
            raise ValueError("Production account access required")
        try:
            async with production.lock:
                client, broker = production.resolve(account)
                start = time.time_ns()
                audit = await client.audit_production_margin(broker)
                end = time.time_ns()

            values = None

            if audit is not None:
                values = Components(
                    liquid_portfolio_rub=_rub(audit.liquid_portfolio),
                    initial_rub=_rub(audit.margin.initial),
                    maintenance_rub=_rub(audit.margin.maintenance),
                    with_orders_rub=_rub(audit.margin_with_orders),
                    shortfall_rub=_rub(audit.funds_shortfall),
                )

            return Margin(
                account=account,
                start_ns=str(start),
                end_ns=str(end),
                enabled=audit is not None,
                components=values,
            )
        except (OSError, ValueError, RuntimeError, TypeError, ArithmeticError):
            raise ValueError("Account margin unavailable") from None


def register_limits(
    server: FastMCP,
    production: ProductionReads | None,
    sources: dict[str, "Source"],
    accounts: Callable[[], list[str]],
) -> None:
    """
    Require an explicit environment even when the aliases are unique.
    """

    @server.tool(name="accounts.limits", annotations=READ)
    async def limits(account: Alias, environment: Literal["production", "sandbox"]) -> Withdrawal:
        """
        Read withdrawal limits and blocked guarantees in currency nanounits.

        Do not use these amounts as buying power.

        """
        if environment == "production":
            if production is None or account not in production.allowed():
                raise ValueError("Production account access required")
            lock = production.lock
        else:
            if account not in accounts():
                raise ValueError("Unknown sandbox account")
            lock = sources[account].lock
        try:
            async with lock:
                if environment == "production" and production is not None:
                    client, broker = production.resolve(account)
                else:
                    source = sources[account]
                    client = TBankHistoryClient("sandbox", source.token.get_secret_value(), 12)
                    broker = source.account.broker_account.get_secret_value()
                audit = await client.account_withdrawal(broker)
            start, end = audit.window_ns

            return Withdrawal(
                account=account,
                environment=environment,
                start_ns=str(start),
                end_ns=str(end),
                money=[Amount(currency=c, nanos=str(n)) for c, n in audit.money_nanos],
                blocked=[Amount(currency=c, nanos=str(n)) for c, n in audit.blocked_nanos],
                blocked_guarantee=[
                    Amount(currency=c, nanos=str(n)) for c, n in audit.guarantee_nanos
                ],
            )
        except (OSError, ValueError, RuntimeError, TypeError, ArithmeticError):
            raise ValueError("Withdrawal limits unavailable") from None

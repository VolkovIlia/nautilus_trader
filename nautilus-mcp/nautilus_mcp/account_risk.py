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
Expose broker observations of withdrawals, cash exposure and account margin.
"""

import asyncio
import time
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Annotated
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
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.adapters.russian import TBankOrderJournal
from nautilus_trader.model import ClientId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import TraderId


if TYPE_CHECKING:
    from nautilus_mcp.accounts import Source
    from nautilus_trader.adapters.russian import TBankCashHistoryAudit


class SpotReview(BaseModel):
    """
    Explicitly enable broker comparison against a stopped production journal.
    """

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    journal: Path
    production_instrument: str
    provider_snapshot: Path


class CashArchive(BaseModel):
    """
    Pin the archive to independent limits and a trusted digest.
    """

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    archive: Path
    limits: Path
    digest: str = Field(pattern=r"^[a-f0-9]{64}$", repr=False)

    def load(self) -> tuple[str, bytes, str]:
        """
        Read bounded private inputs once for both observations.
        """
        with self.archive.open("rb") as stream:
            archive = stream.read(1024 * 1024 + 1)
        with self.limits.open("rb") as stream:
            limits = stream.read(1024 * 1024 + 1)

        if max(len(archive), len(limits)) > 1024 * 1024:
            raise ValueError("Cash archive or limits too large")
        return limits.decode("utf-8"), archive, self.digest


class ProductionAccount(BaseModel):
    """
    Bind an operator-managed production read token to one account.
    """

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True, strict=True)
    broker_account: SecretStr
    token_file: Path = Field(strict=False)
    readers: set[str] = Field(default_factory=set, strict=False)
    local: bool = False
    spot_review: SpotReview | None = None
    cash_archive: CashArchive | None = None
    cash_day: bool = False
    cash_day_principal: bool = False

    cash_day_reports: list[Annotated[Path, Field(strict=False)]] | None = Field(
        default=None,
        min_length=1,
        max_length=24,
    )

    @model_validator(mode="after")
    def check_scope(self) -> Self:
        """
        Reject missing credentials and ambiguous permissions.
        """
        if not self.token_file.is_absolute() or not self.broker_account.get_secret_value().strip():
            raise ValueError("Invalid production account")

        if not self.local and not self.readers:
            raise ValueError("Missing permission")

        if self.cash_day_principal and self.cash_day_reports is None:
            raise ValueError("Principal observations require broker reports")

        if self.spot_review is not None and not self.cash_day_reports:
            raise ValueError("Spot comparison requires broker reports")

        if self.cash_archive is not None and not self.cash_day_reports:
            raise ValueError("Archived equity requires broker reports")

        if self.cash_day_reports is not None:
            paths = [self.token_file, *self.cash_day_reports]
            if self.cash_archive is not None:
                paths.extend([self.cash_archive.archive, self.cash_archive.limits])

            if self.spot_review is not None:
                paths.extend([self.spot_review.provider_snapshot, self.spot_review.journal])

            if (
                not self.cash_day
                or len(set(paths)) != len(paths)
                or not all(path.is_absolute() for path in paths)
            ):
                raise ValueError("Expected distinct absolute paths for cash day reconciliation")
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


class AuditedEquity(BaseModel):
    """
    Apply the archived floor to a quiet account with no proposed fees.
    """

    adjusted_rub_nanos: str
    net_transfers_rub_nanos: str
    floor_rub_nanos: str
    above_floor: bool


class CashDay(BaseModel):
    """
    Summarize two reconciled production cash audits without disclosing inventory.
    """

    account: Alias
    environment: Literal["production"] = "production"
    start_ns: str
    end_ns: str
    moscow_day_start_secs: str
    portfolio_value_rub_nanos: str
    reported_exposure_rub_nanos: str
    reported_daily_yield_rub_nanos: str
    diagnostic_reference_rub_nanos: str
    bond_principal_rub_nanos: str | None = None

    audited_equity: AuditedEquity | None = Field(
        default=None,
        exclude_if=lambda value: value is None,
    )

    authorizes_trading: Literal[False] = False


class RequestComparison(BaseModel):
    """
    Return counts for the stopped opening without publishing broker identifiers.
    """

    account: Alias
    environment: Literal["production"] = "production"
    legacy_orders_checked: int
    request_conflicts: int
    authorizes_trading: Literal[False] = False


class SpotComparison(BaseModel):
    """
    Report only the outcome of an independent broker comparison.
    """

    account: Alias
    environment: Literal["production"] = "production"
    outcome: Literal["request_conflict", "incomplete", "matched"]
    legacy_orders_checked: int | None = None
    request_conflicts: int | None = None
    authorizes_trading: Literal[False] = False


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

    def cash_day_aliases(self) -> list[str]:
        """
        Require explicit permission to reconcile the account history.
        """
        return [alias for alias in self.allowed() if self.sources[alias].cash_day]

    def spot_review_aliases(self) -> list[str]:
        """
        Return only aliases explicitly configured for remote history comparison.
        """
        return [alias for alias in self.allowed() if self.sources[alias].spot_review is not None]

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


def _cash_day(
    account: Alias,
    previous: "TBankCashHistoryAudit",
    current: "TBankCashHistoryAudit",
    day_start_secs: int,
    *,
    include_principal: bool,
) -> CashDay:
    reference = current.daily_reference_rub_nanos(
        previous,
        max_span_ns=120_000_000_000,
    )
    value = current.portfolio_value_rub_nanos
    exposure = current.reported_cash_exposure_rub_nanos
    change = current.reported_daily_yield_rub_nanos
    if value is None or exposure is None or change is None:
        raise ValueError("Incomplete cash observation")

    principal = None

    if include_principal:
        midnight = day_start_secs * 1_000_000_000
        principal = sum(
            credit.amount_nanos for credit in current.bond_principal if credit.ts_event >= midnight
        )

    return CashDay(
        account=account,
        start_ns=str(previous.window_ns[0]),
        end_ns=str(current.window_ns[1]),
        moscow_day_start_secs=str(day_start_secs),
        portfolio_value_rub_nanos=str(value),
        reported_exposure_rub_nanos=str(exposure),
        reported_daily_yield_rub_nanos=str(change),
        diagnostic_reference_rub_nanos=str(reference),
        bond_principal_rub_nanos=str(principal) if principal is not None else None,
    )


async def _observe_cash_day(production: ProductionReads, account: Alias) -> CashDay:
    client, broker = production.resolve(account)
    provider = await client.moex_account_instruments(
        broker,
        max_age_ns=60_000_000_000,
        history_max_pages=40,
    )
    files = production.sources[account].cash_day_reports
    tasks = [path.read_text(encoding="utf-8") for path in files] if files else None
    policy = production.sources[account].cash_archive
    evidence = policy.load() if policy is not None else None
    observations = []
    equity = None

    for _ in range(2):
        if tasks is None:
            audit, opening = await client.audit_production_cash_day(
                provider,
                broker,
                max_age_ns=60_000_000_000,
                max_pages=40,
            )
        else:
            (
                audit,
                opening,
                coverage,
            ) = await client.audit_production_cash_day_with_reports(
                provider,
                broker,
                tasks,
                max_age_ns=60_000_000_000,
                max_pages=40,
            )

            if not coverage.is_complete:
                raise ValueError("Incomplete report coverage")

        if evidence is not None:
            checked = audit.archived_cash_equity(opening, *evidence, 0)

            if equity is not None and equity.floor_rub_nanos != str(checked.floor_rub_nanos):
                raise ValueError("Archived floor changed")

            equity = AuditedEquity(
                adjusted_rub_nanos=str(checked.adjusted_rub_nanos),
                net_transfers_rub_nanos=str(checked.net_transfers_rub_nanos),
                floor_rub_nanos=str(checked.floor_rub_nanos),
                above_floor=checked.above_floor,
            )
        observations.append((audit, opening.day_start_secs))
    (previous, start), (current, end) = observations
    if start != end:
        raise ValueError("Cash observations cross Moscow midnight")
    result = _cash_day(
        account,
        previous,
        current,
        end,
        include_principal=production.sources[account].cash_day_principal,
    )
    result.audited_equity = equity
    return result


async def _compare_spot(production: ProductionReads, account: Alias) -> SpotComparison:
    client, broker = production.resolve(account)
    source = production.sources[account]
    config = source.spot_review
    if config is None or not source.cash_day_reports:
        raise ValueError("Missing spot comparison configuration")

    provider = TBankInstrumentProvider.from_snapshot_json(
        config.provider_snapshot.read_text(encoding="utf-8"),
    )

    journal = TBankOrderJournal(
        config.journal,
        broker,
        production_instrument=InstrumentId.from_str(config.production_instrument),
    )

    tasks = [path.read_text(encoding="utf-8") for path in source.cash_day_reports]
    try:
        _, status, _, coverage = await client.spot_recovery_snapshot(
            broker,
            provider,
            ClientId("TBANK"),
            TraderId("AUDIT-001"),
            journal=journal,
            broker_report_tasks=tasks,
            max_age_ns=60_000_000_000,
            max_pages=40,
        )
    except RuntimeError as e:
        conflicts = getattr(e, "conflicting_venue_order_ids", None)
        checked = getattr(e, "orders_checked", None)
        if not conflicts or not isinstance(checked, int) or checked < len(conflicts):
            raise

        return SpotComparison(
            account=account,
            outcome="request_conflict",
            legacy_orders_checked=checked,
            request_conflicts=len(conflicts),
        )

    return SpotComparison(
        account=account,
        outcome="matched" if status.reports_complete and coverage.is_complete else "incomplete",
    )


async def _compare_requests(production: ProductionReads, account: Alias) -> RequestComparison:
    client, broker = production.resolve(account)
    config = production.sources[account].spot_review
    if config is None:
        raise ValueError("Missing spot comparison configuration")

    journal = TBankOrderJournal(
        config.journal,
        broker,
        production_instrument=InstrumentId.from_str(config.production_instrument),
    )

    checked, changed = await client.compare_legacy_request_ids(broker, journal)
    if checked <= 0 or not 0 <= changed <= checked:
        raise ValueError("Invalid comparison counts")

    return RequestComparison(
        account=account,
        legacy_orders_checked=checked,
        request_conflicts=changed,
    )


def _register_spot_review(server: FastMCP, production: ProductionReads) -> None:
    @server.tool(name="reconciliation.request_ids", annotations=READ)
    async def compare_requests(account: Alias) -> RequestComparison:
        """
        Compare legacy request keys against two broker reads per exchange order.

        Only the stopped journal and historical order states are checked. Zero changes
        cannot certify current cash, instrument terms, inventory or permission to trade.

        """
        if account not in production.spot_review_aliases():
            raise ValueError("Spot comparison access required")
        try:
            async with asyncio.timeout(240), production.lock:
                return await _compare_requests(production, account)
        except (OSError, ValueError, RuntimeError, TypeError, ArithmeticError):
            raise ValueError("Request comparison unavailable") from None

    @server.tool(name="reconciliation.spot", annotations=READ)
    async def compare(account: Alias) -> SpotComparison:
        """
        Compare stopped production RUB spot history with the broker and reports.

        Keep trading stopped on conflict, incomplete coverage or error. This observation
        neither clears a journal conflict nor authorizes orders.

        """
        if account not in production.spot_review_aliases():
            raise ValueError("Spot comparison access required")
        try:
            async with asyncio.timeout(240), production.lock:
                return await _compare_spot(production, account)
        except (OSError, ValueError, RuntimeError, TypeError, ArithmeticError):
            raise ValueError("Spot comparison unavailable") from None


def register_margin(server: FastMCP, production: ProductionReads) -> None:
    """
    Expose production margin and optional cash history observations.
    """
    if any(source.spot_review for source in production.sources.values()):
        _register_spot_review(server, production)

    @server.tool(name="accounts.cash_day", annotations=READ)
    async def cash_day(account: Alias) -> CashDay:
        """
        Reconcile two quiet production cash observations within one Moscow day.

        Values are integer RUB nanounit strings. The diagnostic reference subtracts
        reported daily yield from equity. Never use it as an audited midnight opening,
        buying power or permission to submit orders. Optional bond principal is already
        included in cash and covers credits since Moscow midnight. Optional audited
        equity uses the pinned trading archive with zero proposed fees.

        """
        if account not in production.cash_day_aliases():
            raise ValueError("Cash day access required")
        try:
            async with asyncio.timeout(180), production.lock:
                return await _observe_cash_day(production, account)
        except (OSError, ValueError, RuntimeError, TypeError, ArithmeticError):
            raise ValueError("Cash day audit unavailable") from None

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

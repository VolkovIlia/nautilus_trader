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
Read only operator-configured sandbox accounts with caller-specific aliases.
"""

import asyncio
import re
import time
import tomllib
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Literal

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field
from pydantic import SecretStr

from nautilus_mcp.account_risk import Amount
from nautilus_mcp.account_risk import ProductionReads
from nautilus_mcp.account_risk import register_limits
from nautilus_mcp.derivative_risk import register_derivative_risk
from nautilus_mcp.monitoring import Alias
from nautilus_mcp.monitoring import register_monitoring
from nautilus_mcp.portfolio import CurrencyRow
from nautilus_mcp.portfolio import Observation
from nautilus_mcp.portfolio import register_portfolio
from nautilus_mcp.previews import _inventory as preview_inventory
from nautilus_mcp.previews import register_previews
from nautilus_mcp.scenarios import register_scenarios
from nautilus_mcp.snapshots import READ
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankOrderJournal
from nautilus_trader.adapters.russian import TBankSandboxAccount
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientConfig
from nautilus_trader.adapters.russian import verify_tbank_sandbox_instrument


class InstrumentFiles(BaseModel, extra="forbid"):
    """
    Read the same manifest and terms used for native sandbox execution.
    """

    manifest: Path
    terms: Path


class AccountFiles(BaseModel, extra="forbid"):
    """
    Keep operator inputs entirely outside the MCP schema.
    """

    broker_account: SecretStr
    token_file: Path
    instruments: list[InstrumentFiles] = Field(max_length=32)
    readers: set[str]
    local: bool = False
    soak_log: Path | None = None
    cash_journal: Path | None = None
    order_date_journal: Path | None = None
    bond_estimate_snapshot: Path | None = None


class Accounts(BaseModel, extra="forbid"):
    """
    Configure private sandbox account aliases and access lists.
    """

    accounts: dict[Alias, AccountFiles]


class Wallet(Observation):
    """
    Keep reported money separate from the broker's blocked amounts.
    """

    money: list[Amount]
    blocked: list[Amount]


class Holding(BaseModel):
    """
    Report signed security units and blocked units separately from lots.
    """

    instrument_id: str
    uid: str
    quantity: str
    blocked: str


class Inventory(Observation):
    """
    Expose native holdings checked against the broker's portfolio.
    """

    holdings: list[Holding]
    currencies: list[CurrencyRow]


type ComparisonField = Literal[
    "money_nanos",
    "blocked_nanos",
    "units",
    "blocked_units",
    "currency_units",
]


class Difference(BaseModel):
    """
    Distinguish an absent row from a reported zero.
    """

    field: ComparisonField
    key: str
    instrument_id: str | None
    expected: str | None
    observed: str | None


class Comparison(Observation):
    """
    Compare a caller-supplied baseline with a new non-atomic broker read.
    """

    baseline: Literal["caller_supplied"] = "caller_supplied"
    matched: bool
    differences: list[Difference]


class JournalCash(BaseModel):
    """
    Expose exact aggregate amounts and count every disputed fee independently.
    """

    started_ns: str
    finished_ns: str
    wallet_rub_nanos: str
    operations_rub_nanos: str
    orders_rub_nanos: str
    amounts_match: bool
    journal_has_conflict: bool
    wallet_matches_snapshot: bool
    commissions_checked: int
    disputed_by_instrument: dict[str, int]
    posted_fee_excess_rub_nanos: dict[str, str]
    posted_fee_shortfall_rub_nanos: dict[str, str]


class OrderDateComparison(BaseModel):
    """
    Summarize terminal sandbox requests without disclosing broker identifiers.
    """

    account: Alias
    checked: int
    changed: int
    changed_within_cancel_window: int
    changed_matching_cancelled_operation: int
    authorizes_trading: Literal[False] = False


class CashComparison(Comparison):
    """
    Include the separate native audit only when configured by the operator.
    """

    journal: JournalCash | None = None


type Rows = dict[tuple[str, str | None], Decimal]
MAX_ROWS = 256
MAX_KEY_LENGTH = 128


def _rows(items: list[tuple[str, str | None, str]], *, fractional: bool = False) -> Rows:
    pattern = r"-?[0-9]{1,39}(?:[.][0-9]{1,28})?" if fractional else r"-?[0-9]{1,39}"

    if len(items) > MAX_ROWS:
        raise ValueError("Too many reconciliation rows")
    rows: Rows = {}

    for key, instrument, value in items:
        identity = key, instrument

        if (
            not 1 <= len(key) <= MAX_KEY_LENGTH
            or (instrument is not None and not 1 <= len(instrument) <= MAX_KEY_LENGTH)
            or identity in rows
            or not re.fullmatch(pattern, value)
        ):
            raise ValueError("Invalid or duplicate reconciliation row")
        rows[identity] = Decimal(value)
    return rows


def _wallet(data: Wallet) -> dict[ComparisonField, Rows]:
    return {
        "money_nanos": _rows([(row.currency, None, row.nanos) for row in data.money]),
        "blocked_nanos": _rows([(row.currency, None, row.nanos) for row in data.blocked]),
    }


def _inventory(data: Inventory) -> dict[ComparisonField, Rows]:
    if len({row.uid for row in data.holdings}) != len(data.holdings):
        raise ValueError("Duplicate security UID")

    return {
        "units": _rows([(row.uid, row.instrument_id, row.quantity) for row in data.holdings]),
        "blocked_units": _rows(
            [(row.uid, row.instrument_id, row.blocked) for row in data.holdings],
        ),
        "currency_units": _rows(
            [(row.uid, None, row.quantity) for row in data.currencies],
            fractional=True,
        ),
    }


def _compare(
    expected: dict[ComparisonField, Rows],
    observed: dict[ComparisonField, Rows],
    sample: Observation,
) -> Comparison:
    changes = []

    for field, before in expected.items():
        after = observed[field]
        changes.extend(
            Difference(
                field=field,
                key=identity[0],
                instrument_id=identity[1],
                expected=format(before[identity], "f") if identity in before else None,
                observed=format(after[identity], "f") if identity in after else None,
            )
            for identity in sorted(before.keys() | after.keys())
            if before.get(identity) != after.get(identity)
        )

    return Comparison(
        **sample.model_dump(include=set(Observation.model_fields)),
        matched=not changes,
        differences=changes,
    )


class Valuation(Observation):
    """
    Return a broker portfolio value when supplied.
    """

    value: Amount | None


class Source:
    """
    Hold an immutable account configuration and serialize its requests.
    """

    def __init__(self, account: AccountFiles) -> None:
        """
        Read secrets once, without including them in configuration errors.
        """
        self.account = account
        self.token = SecretStr(account.token_file.read_text(encoding="utf-8").strip())
        self.instruments = [
            (f.manifest.read_text(encoding="utf-8"), f.terms.read_text(encoding="utf-8"))
            for f in account.instruments
        ]
        self.bond_estimate_snapshot = (
            account.bond_estimate_snapshot.read_text(encoding="utf-8")
            if account.bond_estimate_snapshot is not None
            else None
        )
        self.lock = asyncio.Lock()

    async def read(self) -> TBankSandboxAccount:
        """
        Reverify instruments before collecting two independent broker observations.
        """
        if self.lock.locked():
            raise ValueError("Account observation in progress")
        async with self.lock:
            token = self.token.get_secret_value()
            try:
                instruments = [
                    await verify_tbank_sandbox_instrument(token, manifest, terms, 12)
                    for manifest, terms in self.instruments
                ]
                return await TBankSandboxAccount.read(
                    self.account.broker_account.get_secret_value(),
                    token,
                    instruments,
                    12,
                )
            except (OSError, ValueError, RuntimeError, OverflowError, TypeError):
                raise ValueError("Sandbox inventory unavailable or inconsistent") from None


async def _journal_cash(source: Source, path: Path, snapshot: Wallet) -> JournalCash:
    started = time.time_ns()
    provider, families = preview_inventory(source)
    if not families or set(families.values()) - {"share", "fund"}:
        raise ValueError("Unsupported journal inventory")
    config = await TBankSandboxExecutionClientConfig.from_provider(
        source.account.broker_account.get_secret_value(),
        source.token.get_secret_value(),
        path,
        provider,
        timeout_secs=12,
        max_age_ns=45_000_000_000,
    )
    audit = await config.audit_cash_balance()
    finished = time.time_ns()
    if finished < started:
        raise ValueError("Invalid audit window")
    disputed: dict[str, int] = {}
    excess: dict[str, int] = {}
    shortfall: dict[str, int] = {}
    commissions = audit.commissions
    for row in commissions:
        delta = row.posted_fee_rub_nanos - row.order_fee_rub_nanos
        if delta:
            instrument = str(row.instrument_id)
            disputed[instrument] = disputed.get(instrument, 0) + 1
            amounts = excess if delta > 0 else shortfall
            amounts[instrument] = amounts.get(instrument, 0) + abs(delta)
    wallet = _wallet(snapshot)["money_nanos"].get(("RUB", None))

    return JournalCash(
        started_ns=str(started),
        finished_ns=str(finished),
        wallet_rub_nanos=str(audit.wallet_rub_nanos),
        operations_rub_nanos=str(audit.operations_rub_nanos),
        orders_rub_nanos=str(audit.orders_rub_nanos),
        amounts_match=audit.amounts_match,
        journal_has_conflict=audit.journal_has_conflict,
        wallet_matches_snapshot=wallet == audit.wallet_rub_nanos,
        commissions_checked=len(commissions),
        disputed_by_instrument=disputed,
        posted_fee_excess_rub_nanos={key: str(value) for key, value in excess.items()},
        posted_fee_shortfall_rub_nanos={key: str(value) for key, value in shortfall.items()},
    )


def _register_order_dates(
    server: FastMCP,
    sources: dict[str, Source],
    accounts: Callable[[], list[str]],
) -> None:
    @server.tool(name="reconciliation.order_dates", annotations=READ)
    async def order_dates(account: Alias) -> OrderDateComparison:
        """
        Compare terminal sandbox order dates by request and exchange ID.

        A date inside a cancellation window still counts as a conflict. This cannot
        authorize trading, rewrite history or reconcile the account.

        """
        if account not in accounts():
            raise ValueError("Unknown sandbox account")
        return await _compare_order_dates(sources[account], account)


async def _compare_order_dates(source: Source, account: Alias) -> OrderDateComparison:
    path = source.account.order_date_journal
    if path is None or source.lock.locked():
        raise ValueError("Sandbox order date comparison unavailable")
    broker = source.account.broker_account.get_secret_value()
    try:
        async with source.lock, asyncio.timeout(190):
            client = TBankHistoryClient("sandbox", source.token.get_secret_value(), 40)
            checked, changed, within, matched = await client.compare_sandbox_order_dates(
                broker,
                TBankOrderJournal(path, broker),
                max_age_ns=180_000_000_000,
            )
    except (OSError, RuntimeError, ValueError, TypeError, OverflowError):
        raise ValueError("Sandbox order date comparison unavailable") from None

    if checked <= 0 or not 0 <= within <= changed <= checked or not 0 <= matched <= changed:
        raise ValueError("Invalid comparison counts")

    return OrderDateComparison(
        account=account,
        checked=checked,
        changed=changed,
        changed_within_cancel_window=within,
        changed_matching_cancelled_operation=matched,
    )


async def _cash_comparison(
    source: Source,
    result: Comparison,
    current: Wallet,
) -> CashComparison:
    comparison = CashComparison(**result.model_dump())
    if (path := source.account.cash_journal) is None:
        return comparison

    if source.lock.locked():
        raise ValueError("Account observation in progress")
    async with source.lock:
        try:
            async with asyncio.timeout(60):
                audit = await _journal_cash(source, path, current)
        except (OSError, ValueError, RuntimeError, OverflowError, TypeError, KeyError):
            raise ValueError("Sandbox journal audit unavailable") from None
    comparison.journal = audit
    comparison.matched = (
        result.matched
        and audit.wallet_matches_snapshot
        and audit.amounts_match
        and not audit.journal_has_conflict
        and not audit.disputed_by_instrument
    )
    return comparison


def _authorized(source: Source, *, remote: bool) -> bool:
    if not remote:
        return source.account.local
    token = get_access_token()
    return bool(token and "accounts" in token.scopes and token.subject in source.account.readers)


def _amount(row: tuple[str, int]) -> Amount:
    return Amount(currency=row[0], nanos=str(row[1]))


def register_accounts(
    server: FastMCP,
    path: Path,
    production: ProductionReads | None = None,
) -> Callable[[], tuple[bool, bool]]:
    """
    Register sandbox tools only for explicitly configured account sources.
    """
    remote = server.settings.auth is not None
    settings = Accounts.model_validate(tomllib.loads(path.read_text(encoding="utf-8")))
    sources = {name: Source(account) for name, account in settings.accounts.items()}

    @server.tool(name="accounts.list", annotations=READ)
    def accounts() -> list[str]:
        """
        List sandbox account aliases permitted for this caller.
        """
        return sorted(
            name for name, source in sources.items() if _authorized(source, remote=remote)
        )

    async def observe(account: str) -> tuple[TBankSandboxAccount, dict[str, str]]:
        if account not in accounts():
            raise ValueError("Unknown sandbox account")
        data = await sources[account].read()
        (a, b), (c, d) = data.windows_ns

        windows = {
            "account": account,
            "positions_start_ns": str(a),
            "positions_end_ns": str(b),
            "portfolio_start_ns": str(c),
            "portfolio_end_ns": str(d),
        }

        return data, windows

    @server.tool(name="accounts.balance", annotations=READ)
    async def balance(account: Alias) -> Wallet:
        """
        Read sandbox money and blocked amounts in currency nanounits.
        """
        data, windows = await observe(account)

        return Wallet(
            **windows,
            money=[_amount(row) for row in data.money_nanos],
            blocked=[_amount(row) for row in data.blocked_nanos],
        )

    @server.tool(name="positions.list", annotations=READ)
    async def positions(account: Alias) -> Inventory:
        """
        Read sandbox security and currency units from reconciled broker sources.
        """
        data, windows = await observe(account)

        return Inventory(
            **windows,
            holdings=[
                Holding(
                    instrument_id=str(instrument),
                    uid=uid,
                    quantity=str(quantity),
                    blocked=str(blocked),
                )
                for instrument, uid, quantity, blocked in data.holdings
            ],
            currencies=[
                CurrencyRow(uid=uid, quantity=quantity) for uid, quantity in data.currency_rows
            ],
        )

    _register_order_dates(server, sources, accounts)

    @server.tool(name="reconciliation.cash", annotations=READ)
    async def cash(expected: Wallet) -> CashComparison:
        """
        Compare a previous accounts.balance response to fresh sandbox money and blocks.

        With a configured cash journal, also require a stopped sandbox node and matching
        wallet, operations, order fees and conflict-free journal. A match does not
        authorize trading.

        """
        baseline = _wallet(expected)
        current = await balance(expected.account)
        result = _compare(baseline, _wallet(current), current)
        return await _cash_comparison(sources[expected.account], result, current)

    @server.tool(name="reconciliation.positions", annotations=READ)
    async def reconcile_positions(expected: Inventory) -> Comparison:
        """
        Compare positions.list to fresh sandbox holdings by UID and instrument.

        Include currency rows and blocked units. This does not install state or
        authorize orders.

        """
        baseline = _inventory(expected)
        current = await positions(expected.account)
        return _compare(baseline, _inventory(current), current)

    @server.tool(name="portfolio.value", annotations=READ)
    async def value(account: Alias) -> Valuation:
        """
        Read the sandbox broker's portfolio value in currency nanounits.
        """
        data, windows = await observe(account)
        raw = data.portfolio_value_nanos
        return Valuation(**windows, value=_amount(raw) if raw is not None else None)

    register_limits(server, production, sources, accounts)
    register_portfolio(server, observe)
    register_previews(server, sources, accounts)
    register_scenarios(server, sources, accounts)
    register_derivative_risk(server, sources, accounts)

    _register_monitors(server, sources, accounts)

    def visible() -> tuple[bool, bool]:
        aliases = accounts()
        return bool(aliases), any(sources[name].account.soak_log is not None for name in aliases)

    return visible


def _register_monitors(
    server: FastMCP,
    sources: dict[str, Source],
    accounts: Callable[[], list[str]],
) -> None:
    def resolve(account: str) -> Path:
        if account in accounts() and (log := sources[account].account.soak_log) is not None:
            return log
        raise ValueError("Unknown sandbox monitor")

    if any(s.account.soak_log for s in sources.values()):
        register_monitoring(server, resolve)

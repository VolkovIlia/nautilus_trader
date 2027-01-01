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
Restrict sandbox administration to preapproved single-use accounts.
"""

import asyncio
import json
import sqlite3
import tomllib
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import Literal
from typing import Self

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field
from pydantic import model_validator

from nautilus_mcp.jobs import Key
from nautilus_mcp.monitoring import Alias
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.model import Money


Action = Literal["create", "fund", "close"]


class Slot(BaseModel, extra="forbid"):
    """
    Reserve one sandbox account and one fixed funding instruction.
    """

    name: Alias
    local: bool = False
    operators: set[str] = Field(default_factory=set)
    funding_kopecks: int = Field(strict=True, gt=0, le=99999999999999)


class Settings(BaseModel, extra="forbid"):
    """
    Keep broker credentials and administration grants separate from data access.
    """

    token_file: Path
    journal: Path
    slots: dict[Alias, Slot] = Field(min_length=1, max_length=128)

    @model_validator(mode="after")
    def validate_slots(self) -> Self:
        """
        Prevent aliasing the same broker name or overwriting credentials.
        """
        if (
            not self.token_file.is_absolute()
            or not self.journal.is_absolute()
            or self.journal.resolve() == self.token_file.resolve()
            or self.journal.is_symlink()
        ):
            raise ValueError("Invalid sandbox administration paths")

        if len({s.name for s in self.slots.values()}) != len(self.slots):
            raise ValueError("Duplicate sandbox name")

        if any(not (s.local or s.operators) for s in self.slots.values()):
            raise ValueError("Missing sandbox administrator")
        return self


class Command(BaseModel, strict=True, extra="forbid"):
    """
    Target an approved alias without supplying a name, account ID or amount.
    """

    alias: Alias
    idempotency_key: Key


class Funding(Command):
    """
    Confirm the exact fixed amount shown on the creation receipt.
    """

    expected_kopecks: str = Field(pattern=r"^[1-9][0-9]{0,13}$")


class Receipt(BaseModel):
    """
    Report only confirmed sandbox changes without exposing broker identifiers.
    """

    alias: Alias
    action: Action
    planned_kopecks: str | None = None
    funded_kopecks: str | None = None
    balance_rub_nanos: str | None = None


def _owner(slot: Slot, *, remote: bool) -> str | None:
    if not remote:
        return "stdio" if slot.local else None
    token = get_access_token()

    if (
        not token
        or not token.subject
        or token.subject not in slot.operators
        or not {"read", "sandbox_admin"} <= set(token.scopes)
    ):
        return None
    issuer = (token.claims or {}).get("iss")
    if not issuer or not token.client_id:
        return None
    return json.dumps([issuer, token.subject, token.client_id])


class Administration:
    """
    Reserve each account transition durably before calling a non-retryable RPC.
    """

    def __init__(self, settings: Settings, *, remote: bool) -> None:
        """
        Create a permanent ledger shared by all transports and processes.
        """
        self.settings = settings
        self.remote = remote
        with closing(sqlite3.connect(settings.journal)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS changes (
                alias TEXT NOT NULL, action TEXT NOT NULL, owner TEXT NOT NULL, key TEXT NOT NULL,
                name TEXT NOT NULL, funding INTEGER NOT NULL, account TEXT, receipt TEXT,
                PRIMARY KEY(alias, action), UNIQUE(owner,key), UNIQUE(name,action))""")

    def allowed(self) -> list[str]:
        """
        Resolve the current caller's configured aliases.
        """
        return sorted(
            alias for alias, slot in self.settings.slots.items() if _owner(slot, remote=self.remote)
        )

    def _reserve(self, alias: str, action: Action, owner: str, key: str) -> Receipt | str | None:
        slot = self.settings.slots[alias]
        with closing(sqlite3.connect(self.settings.journal)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute(
                "SELECT action,owner,key,name,funding,account,receipt FROM changes WHERE alias=?",
                (alias,),
            ).fetchall()
            account = None

            for prior, actor, prior_key, name, funding, broker, receipt in rows:
                if (name, funding) != (slot.name, slot.funding_kopecks):
                    raise ValueError("Changed sandbox plan")

                if prior == action and (actor, prior_key) == (owner, key) and receipt:
                    return Receipt.model_validate_json(receipt)

                if prior == "create":
                    account = broker

            if any(not r[-1] or r[0] == "close" for r in rows) or (
                action != "create" and not account
            ):
                raise ValueError("Unconfirmed or closed sandbox account")
            db.execute(
                "INSERT INTO changes(alias,action,owner,key,name,funding) VALUES(?,?,?,?,?,?)",
                (alias, action, owner, key, slot.name, slot.funding_kopecks),
            )
            return account

    def _confirm(self, owner: str, key: str, account: str, result: Receipt) -> None:
        with closing(sqlite3.connect(self.settings.journal)) as db, db:
            changed = db.execute(
                "UPDATE changes SET account=?, receipt=? WHERE alias=? "
                "AND action=? AND owner=? AND key=? AND receipt IS NULL",
                (account, result.model_dump_json(), result.alias, result.action, owner, key),
            )

            if changed.rowcount != 1:
                raise ValueError("Missing administration reservation")

    async def execute(self, request: Command, action: Action) -> Receipt:
        """
        Dispatch a single approved transition or return its stored receipt.
        """
        alias, key = request.alias, request.idempotency_key
        slot = self.settings.slots.get(alias)
        owner = _owner(slot, remote=self.remote) if slot else None
        if not owner or not slot:
            raise ValueError("Sandbox administration access required")

        if action == "fund" and (
            not isinstance(request, Funding)
            or request.expected_kopecks != str(slot.funding_kopecks)
        ):
            raise ValueError("Confirm the planned funding in kopecks")
        try:
            token = (
                await asyncio.to_thread(self.settings.token_file.read_text, encoding="utf-8")
            ).strip()
            client = TBankHistoryClient("sandbox", token, 12)
            prior = await asyncio.to_thread(self._reserve, alias, action, owner, key)
            if isinstance(prior, Receipt):
                return prior
            account, result = await _dispatch(client, alias, slot, action, prior)
            await asyncio.to_thread(self._confirm, owner, key, account, result)
        except (ValueError, TypeError, RuntimeError, ArithmeticError, OSError, sqlite3.Error):
            raise ValueError(
                "Unconfirmed sandbox change or conflicting request. Reconcile before continuing.",
            ) from None
        return result


async def _dispatch(
    client: TBankHistoryClient,
    alias: str,
    slot: Slot,
    action: Action,
    account: str | None,
) -> tuple[str, Receipt]:
    if action == "create":
        created = await client.open_sandbox_account(slot.name)

        return created, Receipt(
            alias=alias,
            action=action,
            planned_kopecks=str(slot.funding_kopecks),
        )

    if not account:
        raise ValueError("Missing sandbox identity")

    if action == "close":
        await client.close_empty_sandbox_account(account, slot.name)
        return account, Receipt(alias=alias, action=action)
    units, cents = divmod(slot.funding_kopecks, 100)
    amount = Money.from_str(f"{units}.{cents:02d} RUB")
    balance = await client.sandbox_pay_in(account, slot.name, amount)

    return account, Receipt(
        alias=alias,
        action=action,
        funded_kopecks=str(slot.funding_kopecks),
        balance_rub_nanos=str(balance),
    )


def register_admin(server: FastMCP, config: Path) -> Callable[[], list[str]]:
    """
    Register operator-approved sandbox account administration.
    """
    settings = Settings.model_validate(tomllib.loads(config.read_text(encoding="utf-8")))
    admin = Administration(settings, remote=server.settings.auth is not None)

    change = ToolAnnotations(
        readOnlyHint=False,
        destructiveHint=False,
        idempotentHint=True,
        openWorldHint=True,
    )

    @server.tool(name="sandbox.create", annotations=change)
    async def create(request: Command) -> Receipt:
        """
        Open one preconfigured demo account and retain its ID privately.
        """
        return await admin.execute(request, "create")

    @server.tool(name="sandbox.fund", annotations=change)
    async def fund(request: Funding) -> Receipt:
        """
        Deposit the configured kopecks once.

        Report RUB balance in nanounits.

        """
        return await admin.execute(request, "fund")

    @server.tool(
        name="sandbox.close",
        annotations=change.model_copy(update={"destructiveHint": True}),
    )
    async def close(request: Command) -> Receipt:
        """
        Close a managed empty demo account only after stopping all writers.
        """
        return await admin.execute(request, "close")

    return admin.allowed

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
Read stopped journals with operator-selected identity and per-alias access.
"""

import asyncio
import hmac
import json
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import Literal
from typing import Self

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field
from pydantic import SecretStr
from pydantic import model_validator

from nautilus_mcp.journal import register_journal
from nautilus_mcp.monitoring import Alias
from nautilus_mcp.postings import register_postings
from nautilus_mcp.replay import register_replay
from nautilus_mcp.snapshots import READ
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.adapters.russian import TBankOrderJournal
from nautilus_trader.model import InstrumentId


KEY_BYTES = 32


class ArchiveInfo(BaseModel):
    """
    Expose the journal alias and environment without broker identifiers.
    """

    alias: str
    environment: Literal["sandbox", "production"]


class Archive(BaseModel):
    """
    Bind an operator-owned file to one account and environment.
    """

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    environment: Literal["sandbox", "production"]
    path: Path
    provider_snapshot: Path | None = None
    broker_account: SecretStr
    production_instrument: str | None = None
    local: bool = False
    readers: set[str] = Field(default_factory=set)

    @model_validator(mode="after")
    def check_scope(self) -> Self:
        """
        Require a nonempty account and the exact production header scope.
        """
        if not self.path.is_absolute() or not self.broker_account.get_secret_value().strip():
            raise ValueError("Expected absolute journal path and account")

        if self.provider_snapshot is not None and not self.provider_snapshot.is_absolute():
            raise ValueError("Expected absolute provider snapshot path")

        if (self.environment == "production") != (self.production_instrument is not None):
            raise ValueError("Only production archives require a header instrument")

        if not self.local and not self.readers:
            raise ValueError("No authorized journal reader")
        return self


class ArchiveSettings(BaseModel):
    """
    Store one pseudonym key and named journal scopes outside the MCP schema.
    """

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    alias_key: SecretStr
    archives: dict[Alias, Archive] = Field(min_length=1, max_length=128)


class Source:
    """
    Construct scoped readers without broker credentials or live execution clients.
    """

    def __init__(self, alias: str, config: Archive, key: bytes) -> None:
        """
        Derive a stable per-account key for local order references.
        """
        self.lock = asyncio.Lock()
        self.environment = config.environment
        self.config = config
        self.provider: TBankInstrumentProvider | None = None

        if config.provider_snapshot is not None:
            self.provider = TBankInstrumentProvider.from_snapshot_json(
                config.provider_snapshot.read_text(encoding="utf-8"),
            )
        self.instrument = None

        if config.production_instrument is not None:
            self.instrument = InstrumentId.from_str(config.production_instrument)
            if str(self.instrument.venue) != "MOEX":
                raise ValueError("Expected a MOEX production header")
        context = json.dumps(
            [
                "nautilus-mcp-v1",
                alias,
                config.environment,
                config.broker_account.get_secret_value(),
                config.production_instrument,
            ],
        )
        self._key = hmac.digest(key, context.encode(), "sha256")

    def order_alias(self, client_order_id: str) -> str:
        """
        Map a namespaced native identifier to an opaque local reference.
        """
        return hmac.digest(self._key, client_order_id.encode(), "sha256").hex()

    def open_journal(self) -> TBankOrderJournal:
        """
        Let the native reader acquire its normal exclusive lock for each operation.
        """
        return TBankOrderJournal(
            self.config.path,
            self.config.broker_account.get_secret_value(),
            production_instrument=self.instrument,
        )


def _alias_key(secret: SecretStr) -> bytes:
    key = bytes.fromhex(secret.get_secret_value())
    if len(key) != KEY_BYTES:
        raise ValueError("Invalid archive key")
    return key


def _sources(path: Path) -> dict[str, Source]:
    try:
        settings = ArchiveSettings.model_validate(tomllib.loads(path.read_text(encoding="utf-8")))
        key = _alias_key(settings.alias_key)
        return {alias: Source(alias, config, key) for alias, config in settings.archives.items()}
    except (OSError, ValueError, RuntimeError, TypeError):
        raise ValueError("Invalid private archive settings") from None


def register_archives(server: FastMCP, path: Path) -> Callable[[], tuple[bool, bool, bool]]:
    """
    Recheck read permissions for each request and separate production postings.
    """
    sources = _sources(path)
    remote = server.settings.auth is not None
    production = {k: v for k, v in sources.items() if v.environment == "production"}

    def accounts() -> list[str]:
        if not remote:
            return sorted(k for k, v in sources.items() if v.config.local)
        token = get_access_token()
        if not token or not token.subject or not {"read", "archive"} <= set(token.scopes):
            return []
        return sorted(k for k, v in sources.items() if token.subject in v.config.readers)

    def posting_accounts() -> list[str]:
        return [k for k in accounts() if k in production]

    @server.tool(name="archives.list", annotations=READ)
    def list_archives() -> list[ArchiveInfo]:
        """
        List authorized offline journals.

        An archive cannot establish current inventory.

        """
        return [ArchiveInfo(alias=k, environment=sources[k].environment) for k in accounts()]

    register_journal(server, sources, accounts)
    register_replay(server, sources, accounts)
    if production:
        register_postings(server, production, posting_accounts)

    def visible() -> tuple[bool, bool, bool]:
        allowed = accounts()

        return (
            bool(allowed),
            any(k in production for k in allowed),
            any(sources[k].provider is not None for k in allowed),
        )

    return visible

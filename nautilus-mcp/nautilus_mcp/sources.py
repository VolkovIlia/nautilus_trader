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
Store immutable Python research projects without loading user code.
"""

import hashlib
import json
import keyword
import re
import sqlite3
import sys
import uuid
from contextlib import closing
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.history import READ
from nautilus_mcp.jobs import WRITE
from nautilus_mcp.jobs import JobId
from nautilus_mcp.jobs import Key
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import StrategyRef
from nautilus_mcp.jobs import research_principal


Version = Annotated[int, Field(ge=1, le=2**63 - 1, strict=True)]
Files = Annotated[dict[str, str], Field(min_length=1, max_length=32)]
Description = Annotated[str, Field(max_length=1024)]
_RESERVED = sys.stdlib_module_names | {
    "__init__",
    "__main__",
    "sitecustomize",
    "usercustomize",
    "nautilus_trader",
    "nautilus_mcp",
}


class SourceSummary(BaseModel, extra="forbid", frozen=True):
    """
    Identify a revision independently of subsequent worker validation jobs.
    """

    strategy_id: JobId
    version: Version
    name: Key
    strategy_path: str
    config_path: str
    description: Description
    source_sha256: str
    validation_status: Literal["unvalidated"] = "unvalidated"


class Source(SourceSummary):
    """
    Include the exact file contents of a registered revision.
    """

    files: Files


def _digest(files: Files, strategy_path: str, config_path: str) -> str:
    modules = set()
    size = 0

    for filename, code in files.items():
        module = filename.removesuffix(".py")

        if (
            not re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]{0,63}\.py", filename)
            or keyword.iskeyword(module)
            or module.lower() in modules
            or module.lower() in _RESERVED
            or re.fullmatch(r"con|prn|aux|nul|com[1-9]|lpt[1-9]", module.lower())
        ):
            raise ValueError("Expected distinct, non-reserved Python module filenames")
        modules.add(module.lower())
        size += len(code.encode())
        if size > 512 * 1024 or "\x00" in code:
            raise ValueError("Expected at most 512 KiB of UTF-8 Python source without NUL")

    for path in (strategy_path, config_path):
        module, _, symbol = path.partition(":")
        if f"{module}.py" not in files or not symbol.isidentifier() or keyword.iskeyword(symbol):
            raise ValueError("Expected module:Class entrypoint in uploaded files")
    payload = json.dumps(
        [files, strategy_path, config_path],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode()).hexdigest()


def pin_strategy(queue: Queue, principal: str, ref: StrategyRef) -> StrategyRef:
    """
    Pin the verified files and entrypoints after checking any caller digest.
    """
    source = load_source(queue, principal, ref.strategy_id, ref.version)
    if ref.source_sha256 is not None and ref.source_sha256 != source.source_sha256:
        raise ValueError("Strategy source differs from requested checksum")
    return ref.model_copy(update={"source_sha256": source.source_sha256})


def load_source(queue: Queue, principal: str, strategy_id: JobId, version: Version) -> Source:
    """
    Verify and return a pinned source revision for the worker or its owner.
    """
    with closing(sqlite3.connect(queue.path)) as db:
        db.row_factory = sqlite3.Row
        row = db.execute(
            """SELECT strategy_id,version,name,strategy_path,config_path,description,
                source_sha256,files
            FROM research_sources WHERE principal=? AND dataset=?
            AND strategy_id=? AND version=?""",
            (principal, queue.dataset, strategy_id, version),
        ).fetchone()

    if row is None:
        raise ValueError("Unknown strategy version")
    fields = dict(row)
    files = json.loads(fields.pop("files"))
    source = Source(**fields, files=files)
    if _digest(source.files, source.strategy_path, source.config_path) != source.source_sha256:
        raise ValueError("Source checksum mismatch")
    return source


def register_sources(server: FastMCP, queue: Queue, *, remote: bool) -> None:
    """
    Register research-only source storage scoped to each queue principal.
    """
    with closing(sqlite3.connect(queue.path)) as db, db:
        db.execute(
            """CREATE TABLE IF NOT EXISTS research_sources(
            principal TEXT NOT NULL, dataset TEXT NOT NULL, idempotency_key TEXT NOT NULL,
            name TEXT NOT NULL, version INTEGER NOT NULL, strategy_id TEXT NOT NULL,
            strategy_path TEXT NOT NULL, config_path TEXT NOT NULL, description TEXT NOT NULL,
            source_sha256 TEXT NOT NULL, files TEXT NOT NULL,
            PRIMARY KEY(strategy_id,version),
            UNIQUE(principal,dataset,name,version),
            UNIQUE(principal,dataset,idempotency_key))""",
        )

    @server.tool(name="research.strategy_register", annotations=WRITE)
    def strategy_register(  # noqa: PLR0913 - Preserve the flat MCP tool schema.
        *,
        name: Key,
        files: Files,
        strategy_path: str,
        config_path: str,
        idempotency_key: Key,
        description: Description = "",
    ) -> SourceSummary:
        """
        Store up to 32 flat .py modules (512 KiB total) with module:Class entrypoints.

        A new key appends a version under the same name. No code runs here.

        """
        scope = (research_principal(remote=remote), queue.dataset)
        digest = _digest(files, strategy_path, config_path)
        with closing(sqlite3.connect(queue.path)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute(
                """SELECT strategy_id,version,name,strategy_path,config_path,description,
                source_sha256
                FROM research_sources WHERE principal=? AND dataset=? AND idempotency_key=?""",
                (*scope, idempotency_key),
            ).fetchone()

            if existing:
                summary = SourceSummary(**dict(existing))
                if (summary.name, summary.description, summary.source_sha256) != (
                    name,
                    description,
                    digest,
                ):
                    raise ValueError("Conflicting strategy idempotency key")
                return summary
            previous = db.execute(
                """SELECT strategy_id,version FROM research_sources
                WHERE principal=? AND dataset=? AND name=? ORDER BY version DESC LIMIT 1""",
                (*scope, name),
            ).fetchone()

            summary = SourceSummary(
                strategy_id=previous["strategy_id"] if previous else uuid.uuid4().hex,
                version=previous["version"] + 1 if previous else 1,
                name=name,
                strategy_path=strategy_path,
                config_path=config_path,
                description=description,
                source_sha256=digest,
            )

            db.execute(
                """INSERT INTO research_sources
                (principal,dataset,idempotency_key,name,version,strategy_id,strategy_path,
                config_path,description,
                source_sha256,files) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    *scope,
                    idempotency_key,
                    name,
                    summary.version,
                    summary.strategy_id,
                    strategy_path,
                    config_path,
                    description,
                    digest,
                    json.dumps(files, ensure_ascii=False),
                ),
            )
            return summary

    @server.tool(name="research.strategy_list", annotations=READ)
    def strategy_list(
        name: Key | None = None,
        offset: Annotated[int, Field(ge=0, le=2**63 - 1, strict=True)] = 0,
        limit: Annotated[int, Field(ge=1, le=64, strict=True)] = 20,
    ) -> list[SourceSummary]:
        """
        List registered versions newest first, optionally filtering by exact name.
        """
        principal = research_principal(remote=remote)
        with closing(sqlite3.connect(queue.path)) as db:
            db.row_factory = sqlite3.Row
            rows = db.execute(
                """SELECT strategy_id,version,name,strategy_path,config_path,description,
                source_sha256
                FROM research_sources WHERE principal=? AND dataset=? AND (? IS NULL OR name=?)
                ORDER BY rowid DESC LIMIT ? OFFSET ?""",
                (principal, queue.dataset, name, name, limit, offset),
            )
            return [SourceSummary(**dict(row)) for row in rows]

    @server.tool(name="research.strategy_get", annotations=READ)
    def strategy_get(strategy_id: JobId, version: Version) -> Source:
        """
        Retrieve an exact revision, including source files.
        """
        return load_source(queue, research_principal(remote=remote), strategy_id, version)

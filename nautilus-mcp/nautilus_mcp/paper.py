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
Control an operator-prepared native paper deployment through a private local database.
"""

import json
import sqlite3
import time
import uuid
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from threading import Thread
from typing import Annotated
from typing import Literal

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field

from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import TradingState


MAX_AGE_NS = 5_000_000_000
Command = Literal["start", "halt", "stop"]
Key = Annotated[str, Field(strict=True, pattern=r"^[a-zA-Z0-9._:-]{1,96}$")]
Deployment = Annotated[str, Field(strict=True, pattern=r"^[a-f0-9]{32}$")]

WRITE = ToolAnnotations(
    readOnlyHint=False,
    destructiveHint=True,
    idempotentHint=True,
    openWorldHint=False,
)

READ = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False)


class Status(BaseModel):
    """
    Distinguish the requested action from the last native state observed by the worker.
    """

    deployment_id: str
    strategy: str
    instrument: str
    mode: Literal["paper"] = "paper"
    phase: Literal["ready", "starting", "running", "stopping", "stopped", "failed"]
    requested: Literal["wait", "start", "halt", "stop"]
    trading_state: str
    observed_ns: str
    stale: bool


class Receipt(BaseModel):
    """
    A durable request receipt, independent of subsequent execution.
    """

    deployment_id: str
    action: Command
    accepted_ns: str


def _connect(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(path.resolve().as_uri() + "?mode=rw", uri=True, timeout=1)


def _status(db: sqlite3.Connection) -> Status:
    row = db.execute(
        "SELECT id,strategy,instrument,phase,requested,risk,observed FROM deployment",
    ).fetchone()

    if not row:
        raise ValueError("No paper deployment")

    return Status(
        deployment_id=row[0],
        strategy=row[1],
        instrument=row[2],
        phase=row[3],
        requested=row[4],
        trading_state=row[5],
        observed_ns=str(row[6]),
        stale=not 0 <= time.time_ns() - row[6] <= MAX_AGE_NS,
    )


def _request(path: Path, principal: str, deployment: str, key: str, action: Command) -> Receipt:
    with closing(_connect(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        status = _status(db)
        if deployment != status.deployment_id:
            raise ValueError("Wrong deployment")
        existing = db.execute(
            "SELECT action,accepted FROM requests WHERE principal=? AND key=?",
            (principal, key),
        ).fetchone()

        if existing:
            if existing[0] != action:
                raise ValueError("Idempotency key already used")
            return Receipt(deployment_id=deployment, action=action, accepted_ns=str(existing[1]))

        if status.phase in {"failed", "stopping", "stopped"} or status.requested == "stop":
            raise ValueError("Deployment is terminal or stopping")

        if action == "start" and (
            status.stale or status.phase != "ready" or status.requested != "wait"
        ):
            raise ValueError("Deployment is not ready")

        if action == "halt" and status.requested == "halt":
            raise ValueError("Halt already requested")
        now = time.time_ns()
        db.execute("INSERT INTO requests VALUES(?,?,?,?)", (principal, key, action, now))
        db.execute("UPDATE deployment SET requested=?", (action,))
        return Receipt(deployment_id=deployment, action=action, accepted_ns=str(now))


@dataclass(frozen=True)
class PaperDeployment:
    """
    Bind an operator-selected node to one control file and execution window.
    """

    path: Path
    strategy: str
    instrument: str
    start_before_ns: int
    stop_at_ns: int


def _observe(path: Path, deployment: str, phase: str, risk: str) -> str:
    try:
        with closing(_connect(path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            status = _status(db)
            if status.deployment_id != deployment:
                raise RuntimeError("Paper deployment replaced")

            if phase in {"ready", "starting"} and status.requested == "start" and status.stale:
                raise RuntimeError("Expired paper start")

            if phase == "running" and status.requested == "wait":
                raise RuntimeError("Missing paper authorization")
            db.execute(
                "UPDATE deployment SET phase=?,risk=?,observed=? WHERE id=?",
                (phase, risk, time.time_ns(), deployment),
            )
            return status.requested
    except (sqlite3.Error, OSError, ValueError):
        raise RuntimeError("Paper control lost") from None


def run_paper_node(node: LiveNode, config: PaperDeployment) -> bool:
    """
    Start the operator-prepared paper node at most once.

    The caller owns construction and disposal. Each run needs a fresh private file. Loss
    of the control store stops the node. Never restart a crashed deployment.

    """
    path = config.path
    if config.start_before_ns > config.stop_at_ns:
        raise ValueError("Invalid paper deployment window")

    if node.environment != Environment.SANDBOX or node.is_running:
        raise ValueError("Expected an idle sandbox node")
    handle = node.handle()
    deployment = uuid.uuid4().hex
    path.touch(mode=0o600, exist_ok=False)
    with closing(_connect(path)) as db, db:
        db.execute(
            "CREATE TABLE deployment(id TEXT PRIMARY KEY, strategy TEXT, instrument TEXT, "
            "phase TEXT, requested TEXT, risk TEXT, observed INTEGER)",
        )
        db.execute(
            "CREATE TABLE requests(principal TEXT,key TEXT,action TEXT,accepted INTEGER,"
            "PRIMARY KEY(principal,key))",
        )
        db.execute(
            "INSERT INTO deployment VALUES(?,?,?,'ready','wait',?,?)",
            (
                deployment,
                config.strategy,
                config.instrument,
                str(handle.trading_state),
                time.time_ns(),
            ),
        )

    def observe(phase: str) -> str:
        return _observe(path, deployment, phase, str(handle.trading_state))

    final = "failed"
    try:
        while True:
            action = observe("ready")
            if action in {"stop", "halt"} or time.time_ns() >= config.start_before_ns:
                final = "stopped"
                return False

            if action == "start":
                break
            time.sleep(0.25)

        if observe("starting") != "start" or time.time_ns() >= config.start_before_ns:
            final = "stopped"
            return False
        _run_supervised(node, config.stop_at_ns, observe)
        final = "stopped"
        return True
    finally:
        observe(final)


def _run_supervised(node: LiveNode, stop_at_ns: int, observe: Callable[[str], str]) -> None:
    handle = node.handle()
    done = Event()
    failed = Event()

    def supervise() -> None:
        try:
            while not done.wait(0.25):
                phase = "running" if handle.is_running else "starting"
                if handle.is_stopping:
                    phase = "stopping"
                action = observe(phase)
                if action == "stop" or time.time_ns() >= stop_at_ns:
                    handle.stop()
                    return

                if action == "halt" and handle.trading_state != TradingState.HALTED:
                    handle.set_trading_state(TradingState.HALTED)
        except (sqlite3.Error, OSError, RuntimeError, ValueError):
            failed.set()
            handle.stop()

    worker = Thread(target=supervise, daemon=True)
    worker.start()
    try:
        node.run()
    finally:
        done.set()
        worker.join()

    if failed.is_set():
        raise RuntimeError("Paper control lost")


def paper_principal(*, remote: bool) -> str | None:
    """
    Resolve the operator granted both strategy and paper execution access.
    """
    if not remote:
        return "local"
    token = get_access_token()
    if (
        token
        and {"read", "strategy", "paper"} <= set(token.scopes)
        and token.subject
        and token.client_id
    ):
        issuer = (token.claims or {}).get("iss")
        if isinstance(issuer, str) and issuer:
            return json.dumps([issuer, token.subject, token.client_id])
    return None


def register_paper(server: FastMCP, path: Path) -> None:
    """
    Expose one preconfigured paper deployment.

    No client-supplied code, paths or limits.

    """
    remote = server.settings.auth is not None

    def principal() -> str:
        owner = paper_principal(remote=remote)
        if not owner:
            raise ValueError("Paper access required")
        return owner

    def command(deployment: str, key: str, action: Command) -> Receipt:
        try:
            return _request(path, principal(), deployment, key, action)
        except (sqlite3.Error, OSError):
            raise ValueError("Paper control unavailable") from None

    @server.tool(name="node.status", annotations=READ)
    def status() -> Status:
        """
        Read the paper deployment, last applied risk state and UTC nanosecond heartbeat.
        """
        principal()
        try:
            with closing(_connect(path)) as db:
                return _status(db)
        except (sqlite3.Error, OSError):
            raise ValueError("Paper control unavailable") from None

    @server.tool(name="strategy.start", annotations=WRITE)
    def start(deployment_id: Deployment, idempotency_key: Key) -> Receipt:
        """
        Request one prepared paper strategy start.

        Check node.status for actual startup.

        """
        return command(deployment_id, idempotency_key, "start")

    @server.tool(name="risk.halt", annotations=WRITE)
    def halt(deployment_id: Deployment, idempotency_key: Key) -> Receipt:
        """
        Request HALTED at native risk admission.

        Existing orders and positions remain.

        """
        return command(deployment_id, idempotency_key, "halt")

    @server.tool(name="node.stop", annotations=WRITE)
    def stop(deployment_id: Deployment, idempotency_key: Key) -> Receipt:
        """
        Request shutdown without claiming that positions are flat.
        """
        return command(deployment_id, idempotency_key, "stop")

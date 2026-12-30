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

from nautilus_mcp.paper_actor import MAX_AGE_NS
from nautilus_mcp.paper_actor import Mailbox
from nautilus_mcp.paper_actor import Observation
from nautilus_mcp.paper_actor import PaperActor
from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import TradingState
from nautilus_trader.trading import Strategy


Command = Literal["start", "halt", "stop", "stop_strategy", "cancel_owned"]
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


class Report(BaseModel):
    """
    Return the last cache observation alongside the control worker heartbeat.
    """

    node: Status
    sample: Observation
    stale: bool
    pending_ns: str | None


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


def _report(db: sqlite3.Connection) -> Report:
    status = _status(db)
    raw, pending = db.execute("SELECT sample,accepted FROM control").fetchone()
    if not raw:
        raise ValueError("No paper strategy observation")
    sample = Observation.model_validate_json(raw)

    return Report(
        node=status,
        sample=sample,
        stale=status.stale
        or status.phase != "running"
        or not 0 <= time.time_ns() - int(sample.observed_ns) <= MAX_AGE_NS,
        pending_ns=None if pending is None else str(pending),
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
        if action in {"cancel_owned", "stop_strategy"}:
            report = _report(db)
            if report.stale or report.pending_ns or report.sample.state != "RUNNING":
                raise ValueError("Paper strategy unavailable or busy")

            if report.sample.processed_ns is not None and now <= int(report.sample.processed_ns):
                raise ValueError("Non-monotonic action timestamp")
            db.execute("UPDATE control SET action=?,accepted=?,sent=0", (action, now))
        else:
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


def _exchange(db: sqlite3.Connection, mailbox: Mailbox) -> None:
    sample = mailbox.latest()
    if sample is not None:
        db.execute("UPDATE control SET sample=?", (sample.model_dump_json(),))
        db.execute(
            "UPDATE control SET action=NULL,accepted=NULL WHERE accepted=? AND sent=1",
            (sample.processed_ns,),
        )
    row = db.execute(
        "SELECT action,accepted FROM control WHERE accepted IS NOT NULL AND sent=0",
    ).fetchone()

    if row:
        db.execute("UPDATE control SET sent=1")
        mailbox.commands.put((row[0], row[1]))


def _observe(path: Path, deployment: str, phase: str, risk: str, mailbox: Mailbox) -> str:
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

            if phase == "running" and status.requested != "stop":
                _exchange(db, mailbox)
            return status.requested
    except (sqlite3.Error, OSError, ValueError):
        raise RuntimeError("Paper control lost") from None


def run_paper_node(node: LiveNode, config: PaperDeployment, strategy: Strategy) -> bool:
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

    if type(strategy).__name__ != config.strategy:
        raise ValueError("Unexpected paper strategy")
    actor = PaperActor()
    actor.target = strategy
    actor.instrument = InstrumentId.from_str(config.instrument)
    mailbox = actor.mailbox
    node.add_actor(actor)
    handle = node.handle()
    deployment = uuid.uuid4().hex
    path.touch(mode=0o600, exist_ok=False)
    with closing(_connect(path)) as db, db:
        db.execute("CREATE TABLE control(sample TEXT,action TEXT,accepted INTEGER,sent INTEGER)")
        db.execute("INSERT INTO control DEFAULT VALUES")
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
        return _observe(path, deployment, phase, str(handle.trading_state), mailbox)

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

    _register_observations(server, path, principal)
    _register_commands(server, command)


def _register_observations(server: FastMCP, path: Path, principal: Callable[[], str]) -> None:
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

    @server.tool(name="reports.strategy", annotations=READ)
    def report() -> Report:
        """
        Read strategy-scoped native cache counts and the last processed paper action.
        """
        principal()
        try:
            with closing(_connect(path)) as db:
                db.execute("BEGIN")
                return _report(db)
        except (sqlite3.Error, OSError):
            raise ValueError("Paper control unavailable") from None


def _register_commands(server: FastMCP, command: Callable[[str, str, Command], Receipt]) -> None:
    @server.tool(name="strategy.start", annotations=WRITE)
    def start(deployment_id: Deployment, idempotency_key: Key) -> Receipt:
        """
        Request one prepared paper strategy start.

        Check node.status for actual startup.

        """
        return command(deployment_id, idempotency_key, "start")

    @server.tool(name="strategy.stop", annotations=WRITE)
    def stop_strategy(deployment_id: Deployment, idempotency_key: Key) -> Receipt:
        """
        Request a terminal paper strategy stop only when flat with no working orders.
        """
        return command(deployment_id, idempotency_key, "stop_strategy")

    @server.tool(name="risk.cancel_owned", annotations=WRITE)
    def cancel_owned(deployment_id: Deployment, idempotency_key: Key) -> Receipt:
        """
        Request cancellation for the paper strategy and configured instrument only.
        """
        return command(deployment_id, idempotency_key, "cancel_owned")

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

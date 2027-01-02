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
Control an operator-prepared native paper deployment through a private local database.
"""

import json
import re
import sqlite3
import time
import uuid
from collections.abc import Callable
from collections.abc import Generator
from contextlib import closing
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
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
from pydantic import StrictBool

from nautilus_mcp import registry
from nautilus_mcp.amendments import Amendment
from nautilus_mcp.catalog_write import principal as catalog_principal
from nautilus_mcp.entries import BuyBracket
from nautilus_mcp.entries import BuyLimit
from nautilus_mcp.entries import BuyStopLimit
from nautilus_mcp.entries import LimitPrice
from nautilus_mcp.exits import Protection
from nautilus_mcp.jobs import Experiment
from nautilus_mcp.jobs import Job
from nautilus_mcp.jobs import JobId
from nautilus_mcp.jobs import PaperSession
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import Signal
from nautilus_mcp.jobs import StrategyRef
from nautilus_mcp.jobs import research_principal
from nautilus_mcp.native_run import RunSettings
from nautilus_mcp.paper_actor import MAX_CANCEL
from nautilus_mcp.paper_actor import CancelOrders
from nautilus_mcp.paper_actor import ClosePosition
from nautilus_mcp.paper_actor import Mailbox
from nautilus_mcp.paper_actor import Observation
from nautilus_mcp.paper_actor import PaperActor
from nautilus_mcp.paper_actor import amendment_terms
from nautilus_mcp.paper_bonds import BondClose
from nautilus_mcp.paper_bonds import Expiry
from nautilus_mcp.paper_limits import MAX_AGE_NS
from nautilus_mcp.paper_limits import ExitUnits
from nautilus_mcp.paper_limits import PaperSeconds
from nautilus_mcp.sources import pin_strategy
from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import TradingState
from nautilus_trader.trading import Strategy


Command = Literal[
    "start",
    "halt",
    "stop",
    "stop_strategy",
    "cancel_owned",
    "modify",
    "limit",
    "stop_limit",
    "linked",
    "stop_loss",
    "take_profit",
    "trailing_stop",
    "cancel",
    "batch_cancel",
    "cancel_all",
    "pause",
    "resume",
    "close",
    "close_limit",
    "close_bond_gtd",
]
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
    dataset: str | None = None
    configuration_id: str | None = None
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


class LimitClose(BaseModel, frozen=True, extra="forbid", strict=True):
    """
    Bind an explicit DAY limit to a single native paper position revision.
    """

    position_version: Deployment
    limit_price: LimitPrice
    units: ExitUnits | None = None

    def check_position(self, sample: Observation) -> None:
        """
        Validate the version, price tick and lot against the current observation.
        """
        position = sample.position
        if position is None or position.version != self.position_version or not position.tick:
            raise ValueError("Paper position changed or missing tick")

        if not position.allows_exit(self.units):
            raise ValueError("Invalid close quantity for the current position and lot")
        value = Decimal(self.limit_price)
        if value <= 0 or value % Decimal(position.tick):
            raise ValueError("Invalid close limit price")


class Receipt(BaseModel):
    """
    A durable request receipt, independent of subsequent execution.
    """

    deployment_id: str
    action: Command
    accepted_ns: str


def _control_file(path: Path, deployment: str | None) -> Path:
    if not path.is_dir():
        return path

    if not deployment or not re.fullmatch(r"[a-f0-9]{32}", deployment):
        raise ValueError("Select an explicit deployment from node.list")
    target = path / f"paper-{deployment}.sqlite"
    if target.is_symlink():
        raise ValueError("Invalid paper control file")
    return target


def _connect(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(path.resolve().as_uri() + "?mode=rw", uri=True, timeout=1)


def _status(db: sqlite3.Connection) -> Status:
    cursor = db.cursor()
    cursor.row_factory = sqlite3.Row
    row = cursor.execute("SELECT * FROM deployment").fetchone()

    if not row:
        raise ValueError("No paper deployment")

    fields = dict(row)

    return Status(
        dataset=fields.get("dataset"),
        configuration_id=fields.get("configuration"),
        deployment_id=row["id"],
        strategy=row["strategy"],
        instrument=row["instrument"],
        phase=row["phase"],
        requested=row["requested"],
        trading_state=row["risk"],
        observed_ns=str(row["observed"]),
        stale=not 0 <= time.time_ns() - row["observed"] <= MAX_AGE_NS,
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


@dataclass(frozen=True)
class Intent:
    """
    Distinguish retries from commands targeting a different position or pause.
    """

    action: Command
    version: str | None
    dataset: str | None = None
    fixed_node: tuple[str, str] | None = None

    def payload(self) -> str:
        """
        Bind the idempotency key to the requested worker and command parameters.
        """
        if self.fixed_node is not None:
            return json.dumps(["node.start", *self.fixed_node])
        return f"{self.action}:{self.version}" if self.version else self.action


def _admit(report: Report, action: Command, version: str | None) -> None:
    sample = report.sample
    if report.stale or report.pending_ns:
        raise ValueError("Paper strategy unavailable or busy")

    if action == "resume" and sample.pause_id != version:
        raise ValueError("Paper pause changed")

    if sample.pause_id:
        if sample.state != "STOPPED" or action not in {"resume", "stop_strategy"}:
            raise ValueError("Paper strategy paused")
    elif sample.state != "RUNNING" or action == "resume":
        raise ValueError("Invalid paper strategy state")

    if action in {
        "close",
        "close_limit",
        "close_bond_gtd",
        "resume",
        "modify",
        "limit",
        "stop_limit",
        "linked",
        "stop_loss",
        "take_profit",
        "trailing_stop",
    } and (report.node.requested != "start" or report.node.trading_state != "ACTIVE"):
        raise ValueError("Paper trading restricted")

    if action == "close_bond_gtd":
        request = BondClose.model_validate_json(version or "")
        if not request.matches(sample.bond_exit, time.time_ns()):
            raise ValueError("Invalid or changed paper bond exit")
    else:
        _check_target(sample, action, version)


def _check_target(sample: Observation, action: Command, version: str | None) -> None:
    if action in {"cancel", "batch_cancel", "cancel_all"} and (
        not version or not CancelOrders(action, tuple(version.split(","))).matches(sample)
    ):
        raise ValueError("Paper orders changed or unavailable")

    if action in {"stop_loss", "take_profit", "trailing_stop"}:
        _check_protection(sample, _protection(action, version or ""))

    if action in {"limit", "stop_limit", "linked"}:
        _entry_request(action, version or "").validate_window(sample.entry)

    if action == "modify":
        amendment = Amendment.model_validate_json(version or "")
        current = amendment_terms(sample, amendment)
        if current is None:
            raise ValueError("Paper order changed or unavailable")
        amendment.project(current)

    if action == "close_limit":
        request = LimitClose.model_validate_json(version or "")
        request.check_position(sample)

    if action == "close" and (
        sample.position is None
        or sample.position.version != version
        or not sample.position.allows_exit(None, market=True)
    ):
        raise ValueError("Paper position changed")


def _protection(action: str, payload: str) -> Protection:
    request = Protection.model_validate_json(payload)
    if request.mode != action:
        raise ValueError("Unexpected paper exit")
    return request


def _check_protection(sample: Observation, request: Protection) -> None:
    position = sample.position

    if (
        position is None
        or position.version != request.position_version
        or position.protection is None
    ):
        raise ValueError("Paper position changed or unavailable")
    request.trigger(position.protection)


def _select_start(db: sqlite3.Connection, owner: str, status: Status, intent: Intent) -> None:
    if intent.fixed_node is not None and (
        status.dataset is not None or intent.fixed_node != (status.strategy, status.instrument)
    ):
        raise ValueError("Prepared node does not match the fixed deployment")

    if status.dataset is None:
        if intent.version is not None:
            raise ValueError("This worker uses a fixed strategy")
        return

    if not intent.version or intent.dataset != status.dataset:
        raise ValueError("Expected an authorized strategy configuration")
    registry.select(db, owner, intent.version, status.dataset)
    db.execute(
        "UPDATE deployment SET configuration=?,owner=?",
        (intent.version, owner),
    )


def _request(
    path: Path,
    principal: str,
    deployment: str,
    key: str,
    intent: Intent,
) -> Receipt:
    action = intent.action
    payload = intent.payload()
    with closing(_connect(_control_file(path, deployment))) as db, db:
        db.execute("BEGIN IMMEDIATE")
        status = _status(db)
        if deployment != status.deployment_id:
            raise ValueError("Wrong deployment")
        existing = db.execute(
            "SELECT action,accepted FROM requests WHERE principal=? AND key=?",
            (principal, key),
        ).fetchone()

        if existing:
            if existing[0] != payload:
                raise ValueError("Idempotency key already used")
            return Receipt(deployment_id=deployment, action=action, accepted_ns=str(existing[1]))

        if status.phase in {"failed", "stopping", "stopped"} or status.requested == "stop":
            raise ValueError("Deployment is terminal or stopping")

        if action == "start" and (
            status.stale or status.phase != "ready" or status.requested != "wait"
        ):
            raise ValueError("Deployment is not ready")

        if action == "start":
            _select_start(db, principal, status, intent)

        if action == "halt" and status.requested == "halt":
            raise ValueError("Halt already requested")
        now = time.time_ns()
        db.execute("INSERT INTO requests VALUES(?,?,?,?)", (principal, key, payload, now))
        if action not in {"start", "halt", "stop"}:
            report = _report(db)
            _admit(report, action, intent.version)

            if report.sample.processed_ns is not None and now <= int(report.sample.processed_ns):
                raise ValueError("Non-monotonic action timestamp")
            db.execute("UPDATE control SET action=?,accepted=?,sent=0", (payload, now))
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


def _exchange(db: sqlite3.Connection, mailbox: Mailbox) -> tuple[str, int] | None:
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
    return row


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

            if status.requested in {"halt", "stop"} or risk != "ACTIVE":
                mailbox.restricted.set()

            row = None

            if phase == "running" and status.requested != "stop":
                row = _exchange(db, mailbox)
    except (sqlite3.Error, OSError, ValueError):
        mailbox.restricted.set()
        raise RuntimeError("Paper control lost") from None
    else:
        # Dispatch only after the control store has committed the claim.
        if row:
            _dispatch(mailbox, row)
        return status.requested


def _entry_request(name: str, payload: str) -> BuyLimit:
    if name == "linked":
        return BuyBracket.model_validate_json(payload)
    model = BuyStopLimit if name == "stop_limit" else BuyLimit
    return model.model_validate_json(payload)


def _dispatch(mailbox: Mailbox, row: tuple[str, int]) -> None:
    payload, accepted = row
    name, _, version = payload.partition(":")
    if name == "close":
        mailbox.commands.put((ClosePosition(version), accepted))
    elif name == "close_bond_gtd":
        mailbox.commands.put((BondClose.model_validate_json(version), accepted))
    elif name == "close_limit":
        request = LimitClose.model_validate_json(version)
        mailbox.commands.put(
            (ClosePosition(request.position_version, request.limit_price, request.units), accepted),
        )
    elif name in {"stop_loss", "take_profit", "trailing_stop"}:
        mailbox.commands.put((_protection(name, version), accepted))
    elif name in {"limit", "stop_limit", "linked"}:
        mailbox.commands.put((_entry_request(name, version), accepted))
    elif name == "modify":
        mailbox.commands.put((Amendment.model_validate_json(version), accepted))
    elif name in {"cancel", "batch_cancel", "cancel_all"}:
        mailbox.commands.put((CancelOrders(name, tuple(version.split(","))), accepted))
    elif name in {"cancel_owned", "stop_strategy", "pause", "resume"}:
        mailbox.commands.put((name, accepted))
    else:
        raise RuntimeError("Unexpected paper command")


def _validate_node(node: LiveNode, config: PaperDeployment) -> None:
    if config.start_before_ns > config.stop_at_ns:
        raise ValueError("Invalid paper deployment window")

    if node.environment != Environment.SANDBOX or node.is_running:
        raise ValueError("Expected an idle sandbox node")


def _attach(node: LiveNode, config: PaperDeployment, strategy: Strategy, mailbox: Mailbox) -> None:
    if type(strategy).__name__ != config.strategy:
        raise ValueError("Unexpected paper strategy")

    if getattr(strategy.config, "manage_stop", False):
        raise ValueError("Paper controls require explicit exit handling")
    actor = PaperActor()
    actor.target = strategy
    actor.instrument = InstrumentId.from_str(config.instrument)
    actor.mailbox = mailbox
    actor.handle = node.handle()
    actor.stop_at_ns = config.stop_at_ns
    node.add_actor(actor)


def run_paper_node(node: LiveNode, config: PaperDeployment, strategy: Strategy) -> bool:
    """
    Start the operator-prepared paper node at most once.

    The caller owns construction and disposal. Each run needs a fresh private file. Loss
    of the control store stops the node. Never restart a crashed deployment.

    """
    _validate_node(node, config)
    mailbox = Mailbox()
    _attach(node, config, strategy, mailbox)
    return _run(node, config, mailbox, None, None)


def run_configured_paper_node(
    node: LiveNode,
    config: PaperDeployment,
    *,
    dataset: str,
    factory: Callable[[registry.Configuration], Strategy],
) -> Strategy | None:
    """
    Build one registered WeeklyCash instance on the node thread after authorization.
    """
    _validate_node(node, config)
    if not dataset.strip() or config.strategy != "WeeklyCash":
        raise ValueError("Expected the operator's WeeklyCash dataset")
    mailbox = Mailbox()
    strategy = None

    def prepare(deployment: str) -> None:
        nonlocal strategy
        with closing(_connect(config.path)) as db:
            db.execute("BEGIN")
            row = db.execute(
                "SELECT owner,configuration FROM deployment WHERE id=? AND requested='start'",
                (deployment,),
            ).fetchone()

            if row is None:
                raise RuntimeError("Paper selection withdrawn")
            choice = registry.select(db, row[0], row[1], dataset)
        strategy = factory(choice)
        _attach(node, config, strategy, mailbox)
        node.add_strategy(strategy)

    if _run(node, config, mailbox, dataset, prepare):
        return strategy
    return None


def _run(
    node: LiveNode,
    config: PaperDeployment,
    mailbox: Mailbox,
    dataset: str | None,
    prepare: Callable[[str], None] | None,
) -> bool:
    handle = node.handle()
    deployment = uuid.uuid4().hex
    path = _control_file(config.path, deployment)
    path.touch(mode=0o600, exist_ok=False)
    with closing(_connect(path)) as db, db:
        registry.initialize(db)
        db.execute("CREATE TABLE control(sample TEXT,action TEXT,accepted INTEGER,sent INTEGER)")
        db.execute("INSERT INTO control DEFAULT VALUES")
        db.execute(
            "CREATE TABLE deployment(id TEXT PRIMARY KEY, strategy TEXT, instrument TEXT, "
            "phase TEXT, requested TEXT, risk TEXT, observed INTEGER, "
            "dataset TEXT, configuration TEXT, owner TEXT)",
        )
        db.execute(
            "CREATE TABLE requests(principal TEXT,key TEXT,action TEXT,accepted INTEGER,"
            "PRIMARY KEY(principal,key))",
        )
        db.execute(
            "INSERT INTO deployment VALUES(?,?,?,'ready','wait',?,?,?,NULL,NULL)",
            (
                deployment,
                config.strategy,
                config.instrument,
                str(handle.trading_state),
                time.time_ns(),
                dataset,
            ),
        )

    def observe(phase: str) -> str:
        if handle.is_stopping or time.time_ns() >= config.stop_at_ns:
            mailbox.restricted.set()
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

        if prepare is not None:
            prepare(deployment)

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


def register_paper(
    server: FastMCP,
    path: Path,
    *,
    queue: Queue | None = None,
    instruments: set[str] | None = None,
) -> None:
    """
    Expose a preconfigured paper control file or an operator-owned directory.

    No client-supplied code, paths or limits.

    """
    remote = server.settings.auth is not None

    def principal() -> str:
        owner = paper_principal(remote=remote)
        if not owner:
            raise ValueError("Paper access required")
        return owner

    def command(deployment: str, key: str, action: Command, version: str | None = None) -> Receipt:
        try:
            return _request(path, principal(), deployment, key, Intent(action, version))
        except (sqlite3.Error, OSError):
            raise ValueError("Paper control unavailable") from None

    @server.tool(name="strategy.pause", annotations=WRITE)
    def pause(
        deployment_id: Deployment,
        idempotency_key: Key,
        paused: StrictBool,
        pause_id: Deployment | None = None,
    ) -> Receipt:
        """
        Pause a flat strategy.

        Resume with paused=false and the observed pause_id.

        """
        if paused == (pause_id is not None):
            raise ValueError("Only a resume requires the current pause ID")
        return command(deployment_id, idempotency_key, "pause" if paused else "resume", pause_id)

    _register_close(server, command)
    if queue is not None and instruments is not None:
        _register_choices(server, path, principal, queue, instruments)

    if queue and queue.native_image and queue.paper_sha256:
        _register_python(server, queue, principal)
    _register_start(server, path, principal, queue)
    _register_observations(server, path, principal)
    _register_commands(server, command)
    _register_order_commands(server, command)
    _register_protection(server, command)


def _register_python(server: FastMCP, queue: Queue, principal: Callable[[], str]) -> None:
    remote = server.settings.auth is not None

    image, runner = queue.native_image, queue.paper_sha256
    if not image or not runner:
        raise ValueError("Missing paper worker image")

    @server.tool(name="paper.run_python", annotations=WRITE)
    def forward(
        strategy: StrategyRef,
        record_id: JobId,
        idempotency_key: Key,
        seconds: PaperSeconds = 60,
        cash_rub: str = "300000",
    ) -> Job:
        """
        Queue an isolated LiveNode on your TQBR or SPBFUT recording.

        Allow for startup plus ten extra seconds after the worker is ready. Recording
        limits and operator timeouts apply. Use backtest.stop to cancel. Register with
        research.strategy_register. Use quotes or L2 depth 10 in on_start. Exchange
        snapshots, simulated RUB cash or futures margin, 0.05% per fill. Futures require
        broker per-lot collateral. Daily funding and linear variation require separate
        verified evidence. Equity below held initial collateral triggers simulated
        liquidation. Inspect collateral_check and liquidation_pending. No broker orders.
        Inspect quote_coverage and missing_quotes in backtest.result. Each requested
        symbol needs fresh quotes. Results are untrusted. A live session cannot be
        replayed via backtest.repeat.

        """
        principal()
        owner = research_principal(remote=remote)
        if catalog_principal(remote=remote) != owner:
            raise ValueError("Recording access required")
        strategy = pin_strategy(queue, owner, strategy)
        session = PaperSession(record_id=record_id, seconds=seconds, cash_rub=cash_rub)

        trial = Experiment(
            strategies=[strategy],
            paper=session,
            data=None,
            settings=RunSettings(),
            image=image,
            runner_sha256=runner,
        )

        max_bytes = 65536
        if len(trial.model_dump_json().encode()) > max_bytes:
            raise ValueError("Configuration exceeds 64 KiB")
        return queue.command(owner, idempotency_key, "create", trial)


def _register_close(
    server: FastMCP,
    command: Callable[[str, str, Command, str], Receipt],
) -> None:
    @server.tool(name="positions.close", annotations=WRITE)
    def close(  # noqa: PLR0913 - Preserve the flat MCP tool schema.
        deployment_id: Deployment,
        idempotency_key: Key,
        position_version: Deployment,
        limit_price: LimitPrice | None = None,
        expire_time_ns: Expiry | None = None,
        *,
        units: ExitUnits | None = None,
    ) -> Receipt:
        """
        Request a reduce-only paper exit for the version in reports.strategy.

        For position.version, use an optional DAY limit or omit it for market. For
        bond_exit.version, supply both a clean percentage limit and a future GTD expiry
        as decimal Unix nanoseconds. For limit orders, optional units must form whole
        lots. Omit units for a full exit. Check subsequent execution reports.

        """
        if expire_time_ns is not None:
            if limit_price is None:
                raise ValueError("A bond exit requires an explicit clean limit price")

            bond = BondClose(
                position_version=position_version,
                limit_price=limit_price,
                expire_time_ns=expire_time_ns,
                units=units,
            )

            return command(
                deployment_id,
                idempotency_key,
                "close_bond_gtd",
                bond.model_dump_json(exclude_none=True),
            )

        if limit_price is not None:
            request = LimitClose(
                position_version=position_version,
                limit_price=limit_price,
                units=units,
            )

            return command(
                deployment_id,
                idempotency_key,
                "close_limit",
                request.model_dump_json(exclude_none=True),
            )

        if units is not None:
            raise ValueError("Explicit units require a limit price")
        return command(deployment_id, idempotency_key, "close", position_version)


def _register_protection(
    server: FastMCP,
    command: Callable[[str, str, Command, str], Receipt],
) -> None:
    def send(deployment: str, key: str, request: Protection) -> Receipt:
        return command(deployment, key, request.mode, request.model_dump_json())

    @server.tool(name="orders.stop_loss", annotations=WRITE)
    def stop_loss(
        deployment_id: Deployment,
        idempotency_key: Key,
        position_version: Deployment,
        trigger_price: LimitPrice,
    ) -> Receipt:
        """
        Request a reduce-only paper DAY sell stop below the bid in RUB per share.
        """
        return send(
            deployment_id,
            idempotency_key,
            Protection(mode="stop_loss", position_version=position_version, value=trigger_price),
        )

    @server.tool(name="orders.take_profit", annotations=WRITE)
    def take_profit(
        deployment_id: Deployment,
        idempotency_key: Key,
        position_version: Deployment,
        trigger_price: LimitPrice,
    ) -> Receipt:
        """
        Request a reduce-only DAY market-if-touched sell above the paper bid.
        """
        return send(
            deployment_id,
            idempotency_key,
            Protection(mode="take_profit", position_version=position_version, value=trigger_price),
        )

    @server.tool(name="orders.trailing_stop", annotations=WRITE)
    def trailing_stop(
        deployment_id: Deployment,
        idempotency_key: Key,
        position_version: Deployment,
        trailing_offset: LimitPrice,
    ) -> Receipt:
        """
        Request a reduce-only DAY sell stop trailing the bid by a RUB amount.
        """
        return send(
            deployment_id,
            idempotency_key,
            Protection(
                mode="trailing_stop",
                position_version=position_version,
                value=trailing_offset,
            ),
        )


def _register_order_commands(
    server: FastMCP,
    command: Callable[[str, str, Command, str], Receipt],
) -> None:
    @server.tool(name="orders.limit", annotations=WRITE)
    def limit(deployment_id: Deployment, idempotency_key: Key, order: BuyLimit) -> Receipt:
        """
        Request a paper buy using the entry version from reports.strategy.

        For entry.bond use exactly max_units and ask in clean percent for GTD. For
        entry.futures use one contract at the exact ask for IOC. Otherwise use whole
        shares and exact RUB per share for DAY. Check the subsequent order and position.

        """
        return command(deployment_id, idempotency_key, "limit", order.model_dump_json())

    @server.tool(name="orders.linked", annotations=WRITE)
    def linked(deployment_id: Deployment, idempotency_key: Key, order: BuyBracket) -> Receipt:
        """
        Submit a DAY paper buy with linked stop and profit exits in RUB per share.
        """
        return command(deployment_id, idempotency_key, "linked", order.model_dump_json())

    @server.tool(name="orders.stop_limit", annotations=WRITE)
    def stop_limit(deployment_id: Deployment, idempotency_key: Key, order: BuyStopLimit) -> Receipt:
        """
        Request a paper DAY stop-limit buy with an ask trigger above the current ask.
        """
        return command(deployment_id, idempotency_key, "stop_limit", order.model_dump_json())

    @server.tool(name="orders.modify", annotations=WRITE)
    def modify(deployment_id: Deployment, idempotency_key: Key, amendment: Amendment) -> Receipt:
        """
        Reduce size or make a paper limit less aggressive using reports.strategy.

        Use decimal strings. The total includes prior fills. Verify the resulting order
        separately.

        """
        return command(deployment_id, idempotency_key, "modify", amendment.model_dump_json())

    @server.tool(name="orders.cancel", annotations=WRITE)
    def cancel(
        deployment_id: Deployment,
        idempotency_key: Key,
        order_version: Deployment,
    ) -> Receipt:
        """
        Request cancellation of one version from reports.strategy sample.cancelable.
        """
        return command(deployment_id, idempotency_key, "cancel", order_version)

    @server.tool(name="orders.batch_cancel", annotations=WRITE)
    def batch_cancel(
        deployment_id: Deployment,
        idempotency_key: Key,
        order_versions: Annotated[list[Deployment], Field(min_length=2, max_length=MAX_CANCEL)],
    ) -> Receipt:
        """
        Request native batch cancellation of distinct standalone paper orders.

        Check each result separately. Execution is not atomic.

        """
        return command(
            deployment_id,
            idempotency_key,
            "batch_cancel",
            ",".join(sorted(order_versions)),
        )

    @server.tool(name="orders.cancel_all", annotations=WRITE)
    def cancel_all(
        deployment_id: Deployment,
        idempotency_key: Key,
        order_versions: Annotated[list[Deployment], Field(min_length=1, max_length=MAX_CANCEL)],
    ) -> Receipt:
        """
        Cancel all paper orders only if the full working set still matches at dispatch.
        """
        return command(
            deployment_id,
            idempotency_key,
            "cancel_all",
            ",".join(sorted(order_versions)),
        )


def _register_start(
    server: FastMCP,
    path: Path,
    principal: Callable[[], str],
    queue: Queue | None,
) -> None:
    remote = server.settings.auth is not None

    @server.tool(name="node.start", annotations=WRITE)
    def start_node(
        deployment_id: Deployment,
        idempotency_key: Key,
        strategy: Annotated[str, Field(strict=True, min_length=1, max_length=128)],
        instrument: Annotated[str, Field(strict=True, min_length=1, max_length=128)],
    ) -> Receipt:
        """
        Start a prepared paper LiveNode together with its fixed strategy.

        Verify the strategy and instrument from node.status before requesting startup.
        Dataset workers require strategy.start with an owned configuration.

        """
        owner = principal()
        intent = Intent("start", None, fixed_node=(strategy, instrument))
        try:
            return _request(path, owner, deployment_id, idempotency_key, intent)
        except (sqlite3.Error, OSError):
            raise ValueError("Paper control unavailable") from None

    @server.tool(name="strategy.start", annotations=WRITE)
    def start(
        deployment_id: Deployment,
        idempotency_key: Key,
        configuration_id: Deployment | None = None,
    ) -> Receipt:
        """
        Start the prepared strategy or one owned configuration on a research worker.
        """
        owner = principal()
        dataset = None

        if configuration_id is not None:
            research_principal(remote=remote)

            if queue is None:
                raise ValueError("No research dataset")
            dataset = queue.dataset
        try:
            intent = Intent("start", configuration_id, dataset)
            return _request(path, owner, deployment_id, idempotency_key, intent)
        except (sqlite3.Error, OSError):
            raise ValueError("Paper control unavailable") from None


def _list_nodes(path: Path, offset: int) -> list[Status]:
    try:
        paths = sorted(path.glob("paper-*.sqlite")) if path.is_dir() else [path]
        statuses = []

        for item in paths[offset : offset + 32]:
            if item.is_symlink() or not item.is_file():
                raise ValueError("Invalid paper control file")
            with closing(_connect(item)) as db:
                status = _status(db)

            if _control_file(path, status.deployment_id) != item:
                raise ValueError("Wrong deployment")
            statuses.append(status)
    except (sqlite3.Error, OSError):
        raise ValueError("Paper control unavailable") from None
    return statuses


def _register_observations(server: FastMCP, path: Path, principal: Callable[[], str]) -> None:
    def scoped(status: Status) -> Status:
        token = get_access_token()
        if server.settings.auth is not None and (not token or "research" not in token.scopes):
            status.dataset = None
            status.configuration_id = None
        return status

    @server.tool(name="node.list", annotations=READ)
    def list_nodes(offset: Annotated[int, Field(ge=0, strict=True)] = 0) -> list[Status]:
        """
        List up to 32 prepared virtual accounts, including stale and stopped nodes.

        Each ID has an independent balance and command history. Never sum them as a
        shared account. Use the ID for node.status and reports.strategy.

        """
        principal()
        return [scoped(row) for row in _list_nodes(path, offset)]

    @server.tool(name="node.status", annotations=READ)
    def status(deployment_id: Deployment | None = None) -> Status:
        """
        Read the paper deployment, last applied risk state and UTC nanosecond heartbeat.
        """
        principal()
        try:
            with closing(_connect(_control_file(path, deployment_id))) as db:
                current = _status(db)
                if deployment_id is not None and current.deployment_id != deployment_id:
                    raise ValueError("Wrong deployment")
                return scoped(current)
        except (sqlite3.Error, OSError):
            raise ValueError("Paper control unavailable") from None

    @server.tool(name="reports.strategy", annotations=READ)
    def report(deployment_id: Deployment | None = None) -> Report:
        """
        Read strategy-scoped native cache counts and the last processed paper action.
        """
        principal()
        try:
            with closing(_connect(_control_file(path, deployment_id))) as db:
                db.execute("BEGIN")
                result = _report(db)
                if deployment_id is not None and result.node.deployment_id != deployment_id:
                    raise ValueError("Wrong deployment")
                result.node = scoped(result.node)
                return result
        except (sqlite3.Error, OSError):
            raise ValueError("Paper control unavailable") from None


def _register_commands(server: FastMCP, command: Callable[[str, str, Command], Receipt]) -> None:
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


def _register_choices(
    server: FastMCP,
    path: Path,
    principal: Callable[[], str],
    queue: Queue,
    instruments: set[str],
) -> None:
    remote = server.settings.auth is not None

    @contextmanager
    def transaction(deployment: str) -> Generator[tuple[sqlite3.Connection, Status]]:
        try:
            with closing(_connect(_control_file(path, deployment))) as db, db:
                db.execute("BEGIN IMMEDIATE")
                status = _status(db)

                if (
                    status.deployment_id != deployment
                    or status.strategy != "WeeklyCash"
                    or status.dataset != queue.dataset
                    or status.instrument not in instruments
                ):
                    raise ValueError("No matching research-enabled deployment")
                yield db, status
        except (sqlite3.Error, OSError):
            raise ValueError("Paper control unavailable") from None

    @server.tool(name="strategy.register", annotations=WRITE)
    def register(
        deployment_id: Deployment,
        signal: Signal,
        idempotency_key: Key,
    ) -> registry.Registration:
        """
        Register a WeeklyCash signal on the prepared paper instrument.
        """
        owner = principal()
        research_principal(remote=remote)
        with transaction(deployment_id) as (db, status):
            entry = registry.Registration(
                deployment_id=deployment_id,
                registration_id=uuid.uuid4().hex,
                dataset=queue.dataset,
                instrument_id=status.instrument,
                signal=signal,
            )

            return registry.register(db, owner, idempotency_key, entry)

    @server.tool(name="strategy.configure", annotations=WRITE)
    def configure(
        deployment_id: Deployment,
        registration_id: Deployment,
        job_id: Deployment,
        idempotency_key: Key,
    ) -> registry.Configuration:
        """
        Freeze a completed historical trial with matching signal, fee and instrument.
        """
        owner = principal()
        job = queue.get(research_principal(remote=remote), job_id)
        with transaction(deployment_id) as (db, _):
            return registry.configure(db, owner, idempotency_key, registration_id, job)

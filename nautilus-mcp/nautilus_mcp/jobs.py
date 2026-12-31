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
Persist principal-scoped research commands and fence late worker results.
"""

import hashlib
import json
import re
import sqlite3
import time
import uuid
from contextlib import closing
from datetime import date
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated
from typing import Literal
from typing import Self

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field
from pydantic import model_validator

from nautilus_mcp.history import READ
from nautilus_trader.trading import IndicatorRules


Threshold = Annotated[int, Field(ge=0, le=100, strict=True)]


class RsiAbove(BaseModel, extra="forbid", frozen=True):
    """
    Require RSI strictly above a threshold.
    """

    rsi_above: Threshold


class RsiBelow(BaseModel, extra="forbid", frozen=True):
    """
    Require RSI strictly below a threshold.
    """

    rsi_below: Threshold


Condition = (
    Literal[
        "fast_above_slow",
        "fast_below_slow",
        "close_above_fast",
        "close_below_fast",
        "close_above_slow",
        "close_below_slow",
        "close_above_channel",
        "close_below_channel",
    ]
    | RsiAbove
    | RsiBelow
)


class RuleGroup(BaseModel, extra="forbid", frozen=True):
    """
    Combine strict comparisons using the previous bar's channel boundaries.
    """

    mode: Literal["all", "any"]
    conditions: Annotated[tuple[Condition, ...], Field(min_length=1, max_length=8)]


class Rules(BaseModel, extra="forbid", frozen=True):
    """
    Describe WeeklyCash signals with exit taking precedence over entry.
    """

    entry: RuleGroup
    exit: RuleGroup

    @model_validator(mode="after")
    def validate_rules(self) -> Self:
        """
        Reject invalid combinations before scheduling a worker.
        """
        IndicatorRules(self.model_dump_json())
        return self


MAX_TRIALS = 64
MAX_HYPOTHESES = 16
Signal = Literal["passive", "trend", "reversion", "breakout"] | Rules
Key = Annotated[str, Field(pattern=r"^[a-zA-Z0-9._-]{1,128}$")]
JobId = Annotated[str, Field(pattern=r"^[0-9a-f]{32}$")]

WRITE = ToolAnnotations(
    readOnlyHint=False,
    destructiveHint=False,
    idempotentHint=True,
    openWorldHint=False,
)


class Trial(BaseModel, extra="forbid"):
    """
    Request a registered MOEX cash signal for one Moscow trading week.
    """

    instrument_id: Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]+\.MOEX$")]
    signal: Signal
    fast: Annotated[int, Field(ge=2, le=32, strict=True)]
    slow: Annotated[int, Field(ge=3, le=64, strict=True)]
    monday: date
    fee: Annotated[str, Field(pattern=r"^0\.[0-9]{1,9}$")]

    def window(self) -> tuple[str, str]:
        """
        Validate the bounded strategy inputs before any native work.
        """
        if (
            self.fast >= self.slow
            or self.monday.weekday()
            or self.monday.year not in range(2000, 2201)
        ):
            raise ValueError("Expected fast < slow and a Monday in 2000-2200")

        if Decimal(self.fee) > Decimal("0.05"):
            raise ValueError("Fee rate exceeds 5%")
        return self.monday.isoformat(), (self.monday + timedelta(days=4)).isoformat()


class Outcome(BaseModel):
    """
    Report exact RUB values and native order counts.
    """

    net_pnl_rub: str
    final_cash_rub: str
    max_drawdown: str
    iterations: int
    closed_positions: int
    orders: int
    denied_orders: int
    commission_rub: str | None = None


JobStatus = Literal["created", "queued", "running", "cancelled", "completed", "failed"]


class Job(BaseModel):
    """
    Describe the stored trial, current status and any completed result.
    """

    job_id: JobId
    dataset: str
    trial: Trial
    created_ns: str
    status: JobStatus
    result: Outcome | None
    input_sha256: str | None = None


class Comparison(BaseModel):
    """
    Compare completed returns on the same instrument and week.
    """

    pnl_difference_rub: str
    left: Job
    right: Job


class Tickets(BaseModel):
    """
    Keep ordered job IDs for an atomic parameter grid.
    """

    job_ids: list[JobId]


class JobHistory:
    """
    Read one immutable offline SQLite snapshot scoped to a dataset and principal.
    """

    def __init__(self, path: Path, dataset: str) -> None:
        """
        Bind reads to the given revision without opening or creating a file.
        """
        self.path = path
        self.dataset = dataset

    def _connect(self) -> sqlite3.Connection:
        if (
            self.path.is_symlink()
            or not self.path.is_file()
            or any(Path(f"{self.path}-{suffix}").exists() for suffix in ("wal", "shm", "journal"))
        ):
            raise ValueError("Expected a frozen research snapshot")
        return sqlite3.connect(f"{self.path.resolve().as_uri()}?mode=ro&immutable=1", uri=True)

    def validate_snapshot(self) -> None:
        """
        Require a populated revision before exposing the archive.
        """
        with closing(self._connect()) as db:
            if not db.execute(
                "SELECT 1 FROM jobs WHERE dataset=? LIMIT 1",
                (self.dataset,),
            ).fetchone():
                raise ValueError("Missing archived revision")

    def get(self, principal: str, job_id: str) -> Job:
        """
        Look up a job within the caller's dataset and identity.
        """
        with closing(self._connect()) as db:
            return self._get(db, principal, job_id)

    def history(
        self,
        principal: str,
        before: str | None,
        status: JobStatus | None,
        limit: int,
    ) -> list[Job]:
        """
        Page backward within one owner's revision using a stable time and ID cursor.
        """
        if not 1 <= limit <= MAX_TRIALS:
            raise ValueError("Expected 1 to 64 jobs")
        with closing(self._connect()) as db, db:
            db.execute("BEGIN")
            anchor = self._get(db, principal, before) if before is not None else None
            rows = db.execute(
                """SELECT id FROM jobs
                   WHERE principal=? AND dataset=? AND (? IS NULL OR status=?)
                   AND (created,id) < (?,?)
                   ORDER BY created DESC,id DESC LIMIT ?""",
                (
                    principal,
                    self.dataset,
                    status,
                    status,
                    int(anchor.created_ns) if anchor else 2**63 - 1,
                    anchor.job_id if anchor else "",
                    limit,
                ),
            ).fetchall()
            return [self._get(db, principal, row[0]) for row in rows]

    def batch(self, principal: str, job_ids: list[str]) -> list[Job]:
        """
        Read one ordered snapshot and reject the batch if any job is missing.
        """
        if not 1 <= len(job_ids) <= MAX_TRIALS or len(set(job_ids)) != len(job_ids):
            raise ValueError("Expected 1 to 64 distinct job IDs")

        with closing(self._connect()) as db, db:
            db.execute("BEGIN")
            return [self._get(db, principal, job_id) for job_id in job_ids]

    def hypothesis(self, principal: str, key: str) -> tuple[str, list[Job]]:
        """
        Read this principal's original threshold and paired trials.
        """
        with closing(self._connect()) as db, db:
            db.execute("BEGIN")
            row = db.execute(
                "SELECT payload,response FROM commands WHERE principal=? AND key=?",
                (principal, key),
            ).fetchone()

            if row is None:
                raise ValueError("Unknown hypothesis")
            return self._paired_jobs(db, principal, row[0], row[1])

    def _paired_jobs(
        self,
        db: sqlite3.Connection,
        principal: str,
        raw: str,
        response: str,
    ) -> tuple[str, list[Job]]:
        payload = json.loads(raw)
        if payload[:2] != [self.dataset, "hypothesis"]:
            raise ValueError("Unknown hypothesis")
        ids = Tickets.model_validate_json(response).job_ids
        if not ids or len(ids) % 2 or len(ids) > MAX_TRIALS or len(set(ids)) != len(ids):
            raise ValueError("Invalid hypothesis tickets")
        jobs = [self._get(db, principal, job_id) for job_id in ids]
        if [job.trial.model_dump_json() for job in jobs] != payload[2]:
            raise ValueError("Stored trials do not match the hypothesis")
        return payload[3], jobs

    def hypotheses(
        self,
        principal: str,
        after: str | None,
        limit: int,
    ) -> list[tuple[str, str, list[Job]]]:
        """
        Page immutable hypothesis keys and associated jobs from one SQLite snapshot.
        """
        if not 1 <= limit <= MAX_HYPOTHESES:
            raise ValueError("Expected 1 to 16 hypotheses")
        with closing(self._connect()) as db, db:
            db.execute("BEGIN")
            rows = db.execute(
                """SELECT key,payload,response FROM commands
                   WHERE principal=? AND key>?
                   AND json_extract(payload,'$[0]')=?
                   AND json_extract(payload,'$[1]')='hypothesis'
                   ORDER BY key LIMIT ?""",
                (principal, after or "", self.dataset, limit),
            ).fetchall()
            return [
                (key, *self._paired_jobs(db, principal, raw, response))
                for key, raw, response in rows
            ]

    def _get(self, db: sqlite3.Connection, principal: str, job_id: str) -> Job:
        row = db.execute(
            "SELECT trial, created, status, result, digest FROM jobs "
            "LEFT JOIN job_inputs ON job_inputs.job_id=jobs.id AND job_inputs.dataset=jobs.dataset "
            "WHERE id=? AND principal=? AND jobs.dataset=?",
            (job_id, principal, self.dataset),
        ).fetchone()

        if row is None:
            raise ValueError("Unknown job")

        return Job(
            job_id=job_id,
            dataset=self.dataset,
            trial=Trial.model_validate_json(row[0]),
            created_ns=str(row[1]),
            status=row[2],
            result=Outcome.model_validate_json(row[3]) if row[3] else None,
            input_sha256=row[4],
        )


class Queue(JobHistory):
    """
    Coordinate independent servers and worker processes via a private SQLite file.
    """

    def __init__(
        self,
        path: Path,
        dataset: str,
        *,
        reference_catalog: Path | None = None,
        job_archives: dict[str, Path] | None = None,
    ) -> None:
        """
        Bind this queue to an operator-defined immutable dataset revision.
        """
        if not dataset.strip():
            raise ValueError("Missing dataset revision")
        super().__init__(path, dataset)
        self.archives: dict[str, JobHistory] = {}

        for revision, snapshot in (job_archives or {}).items():
            if (
                not revision.strip()
                or revision == dataset
                or (path.exists() and snapshot.exists() and path.samefile(snapshot))
            ):
                raise ValueError("Expected distinct archived revisions and files")
            history = JobHistory(snapshot, revision)
            history.validate_snapshot()
            self.archives[revision] = history
        self.reference_catalog = (
            reference_catalog.resolve() if reference_catalog is not None else None
        )

        if self.reference_catalog is not None and not self.reference_catalog.is_dir():
            raise ValueError("Expected a reference catalog directory")
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
            CREATE TABLE IF NOT EXISTS weekly_references (
                dataset TEXT PRIMARY KEY, location TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS worker_polls (
                dataset TEXT PRIMARY KEY, polled_ns INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY, principal TEXT NOT NULL, dataset TEXT NOT NULL,
                trial TEXT NOT NULL, created INTEGER NOT NULL, status TEXT NOT NULL,
                lease TEXT, expires INTEGER, result TEXT
            );
            CREATE INDEX IF NOT EXISTS jobs_by_owner
                ON jobs(principal, dataset, created DESC, id DESC);
            CREATE TABLE IF NOT EXISTS job_inputs (
                job_id TEXT PRIMARY KEY, dataset TEXT NOT NULL, instrument_id TEXT NOT NULL,
                digest TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS inputs_by_revision
                ON job_inputs(dataset, instrument_id);
            CREATE TABLE IF NOT EXISTS commands (
                principal TEXT NOT NULL, key TEXT NOT NULL, payload TEXT NOT NULL,
                response TEXT NOT NULL, PRIMARY KEY(principal, key)
            );
            """)

            self._bind_reference(db)

    def _bind_reference(self, db: sqlite3.Connection) -> None:
        location = ""

        if self.reference_catalog is not None:
            location = hashlib.sha256(self.reference_catalog.as_uri().encode()).hexdigest()
        with db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT location FROM weekly_references WHERE dataset=?",
                (self.dataset,),
            ).fetchone()

            if row is None:
                if (
                    location
                    and db.execute(
                        "SELECT 1 FROM jobs WHERE dataset=? LIMIT 1",
                        (self.dataset,),
                    ).fetchone()
                ):
                    raise ValueError("Use a fresh revision for a reference catalog")
                db.execute(
                    "INSERT INTO weekly_references VALUES(?,?)",
                    (self.dataset, location),
                )
            elif row[0] != location:
                raise ValueError("Reference catalog policy differs for this dataset")

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path)

    def revision(self, dataset: str | None) -> JobHistory:
        """
        Default to live jobs and resolve archived labels only from operator settings.
        """
        if dataset is None or dataset == self.dataset:
            return self

        if dataset not in self.archives:
            raise ValueError("Unknown research revision")
        return self.archives[dataset]

    def command(self, principal: str, key: str, action: str, value: str | Trial) -> Job:
        """
        Commit a transition and the original idempotent reply atomically.
        """
        argument = value.model_dump_json() if isinstance(value, Trial) else value
        payload = json.dumps([self.dataset, action, argument])
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            prior = db.execute(
                "SELECT payload,response FROM commands WHERE principal=? AND key=?",
                (principal, key),
            ).fetchone()

            if prior:
                if prior[0] != payload:
                    raise ValueError("Idempotency key conflict")
                return Job.model_validate_json(prior[1])

            if isinstance(value, Trial) and action == "create":
                value.window()
                job_id = uuid.uuid4().hex
                db.execute(
                    "INSERT INTO jobs(id,principal,dataset,trial,created,status) "
                    "VALUES(?,?,?,?,?,'created')",
                    (job_id, principal, self.dataset, argument, time.time_ns()),
                )
            elif isinstance(value, str) and action == "repeat":
                source = self._get(db, principal, value)
                if source.status != "completed" or source.result is None:
                    raise ValueError("Expected a completed source job")
                source.trial.window()
                job_id = uuid.uuid4().hex
                db.execute(
                    "INSERT INTO jobs(id,principal,dataset,trial,created,status) "
                    "VALUES(?,?,?,?,?,'queued')",
                    (
                        job_id,
                        principal,
                        self.dataset,
                        source.trial.model_dump_json(),
                        time.time_ns(),
                    ),
                )
            elif isinstance(value, str) and action in {"run", "stop"}:
                job_id = value
                job = self._get(db, principal, job_id)
                allowed = {"created"} if action == "run" else {"created", "queued", "running"}
                if job.status not in allowed:
                    raise ValueError("Invalid job transition")
                db.execute(
                    "UPDATE jobs SET status=?,lease=NULL,expires=NULL WHERE id=?",
                    ("queued" if action == "run" else "cancelled", job_id),
                )
            else:
                raise ValueError("Unknown command")
            response = self._get(db, principal, job_id)
            db.execute(
                "INSERT INTO commands VALUES(?,?,?,?)",
                (principal, key, payload, response.model_dump_json()),
            )
            return response

    def enqueue(
        self,
        owner: str,
        key: str,
        trials: list[Trial],
        *,
        minimum_excess_rub: str | None = None,
    ) -> Tickets:
        """
        Atomically queue an entire validated parameter grid and store its ticket list.
        """
        if not 1 <= len(trials) <= MAX_TRIALS:
            raise ValueError("Expected 1 to 64 trials")

        serialized = [trial.model_dump_json() for trial in trials]
        if minimum_excess_rub is None:
            payload = json.dumps([self.dataset, "grid", serialized])
        else:
            payload = json.dumps([self.dataset, "hypothesis", serialized, minimum_excess_rub])
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT payload,response FROM commands WHERE principal=? AND key=?",
                (owner, key),
            ).fetchone()

            if row:
                if row[0] != payload:
                    raise ValueError("Idempotency key conflict")
                return Tickets.model_validate_json(row[1])
            tickets = Tickets(job_ids=[uuid.uuid4().hex for _ in trials])
            db.executemany(
                """INSERT INTO jobs(id,principal,dataset,trial,created,status)
                VALUES(?,?,?,?,?,'queued')""",
                [
                    (job_id, owner, self.dataset, trial, time.time_ns())
                    for job_id, trial in zip(tickets.job_ids, serialized, strict=True)
                ],
            )
            db.execute(
                "INSERT INTO commands VALUES(?,?,?,?)",
                (owner, key, payload, tickets.model_dump_json()),
            )
            return tickets

    def last_poll_ns(self) -> str:
        """
        Return the last worker poll for this revision, or an empty string if unseen.
        """
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute(
                "SELECT polled_ns FROM worker_polls WHERE dataset=?",
                (self.dataset,),
            ).fetchone()
        return str(row[0]) if row else ""

    def claim(self) -> tuple[Job, str] | None:
        """
        Reclaim abandoned work after a five minute lease.
        """
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            now = int(time.time())
            db.execute(
                """INSERT INTO worker_polls VALUES(?,?)
                ON CONFLICT(dataset) DO UPDATE SET polled_ns=excluded.polled_ns
                WHERE excluded.polled_ns - worker_polls.polled_ns >= 10000000000
                   OR excluded.polled_ns < worker_polls.polled_ns""",
                (self.dataset, time.time_ns()),
            )
            row = db.execute(
                """SELECT principal,id FROM jobs WHERE dataset=? AND
                (status='queued' OR (status='running' AND expires<=?)) ORDER BY created LIMIT 1""",
                (self.dataset, now),
            ).fetchone()

            if not row:
                return None
            lease = uuid.uuid4().hex
            db.execute(
                "UPDATE jobs SET status='running',lease=?,expires=? WHERE id=?",
                (lease, now + 300, row[1]),
            )
            return self._get(db, *row), lease

    def active(self, job_id: str, lease: str) -> bool:
        """
        Check cancellation from the worker between polls.
        """
        with closing(sqlite3.connect(self.path)) as db:
            return bool(
                db.execute(
                    "SELECT 1 FROM jobs WHERE id=? AND lease=? AND dataset=? AND expires>?",
                    (job_id, lease, self.dataset, int(time.time())),
                ).fetchone(),
            )

    def finish(
        self,
        job_id: str,
        lease: str,
        result: Outcome | None,
        *,
        input_sha256: str | None = None,
    ) -> bool:
        """
        Publish only current results with matching per-instrument inputs.
        """
        if self.reference_catalog is not None and result is not None and input_sha256 is None:
            raise ValueError("Missing combined input digest")

        if input_sha256 is not None and not re.fullmatch(r"[a-f0-9]{64}", input_sha256):
            raise ValueError("Invalid input digest")

        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT trial FROM jobs WHERE id=? AND lease=? AND dataset=? AND expires>?",
                (job_id, lease, self.dataset, int(time.time())),
            ).fetchone()

            if row is None:
                return False

            instrument = Trial.model_validate_json(row[0]).instrument_id

            if result is not None:
                prior = db.execute(
                    "SELECT digest FROM job_inputs WHERE dataset=? AND instrument_id=? LIMIT 1",
                    (self.dataset, instrument),
                ).fetchone()

                if prior and prior[0] != input_sha256:
                    result = None

            changed = db.execute(
                """UPDATE jobs SET status=?,result=?,lease=NULL,expires=NULL
                WHERE id=? AND lease=? AND dataset=? AND expires>?""",
                (
                    "completed" if result else "failed",
                    result.model_dump_json() if result else None,
                    job_id,
                    lease,
                    self.dataset,
                    int(time.time()),
                ),
            ).rowcount

            if changed and result is not None and input_sha256 is not None:
                db.execute(
                    "INSERT INTO job_inputs VALUES(?,?,?,?)",
                    (job_id, self.dataset, instrument, input_sha256),
                )
            return changed == 1


def research_principal(*, remote: bool) -> str:
    """
    Identify a permitted local or authenticated research client.
    """
    if not remote:
        return "stdio"
    token = get_access_token()

    if (
        not token
        or not {"read", "research"} <= set(token.scopes)
        or not token.subject
        or not token.client_id
    ):
        raise ValueError("Research permission required")
    issuer = (token.claims or {}).get("iss")
    if not isinstance(issuer, str) or not issuer:
        raise ValueError("Research permission required")
    return json.dumps([issuer, token.subject, token.client_id])


def _register_history(
    server: FastMCP,
    queue: Queue,
    instruments: set[str],
    *,
    remote: bool,
) -> None:
    @server.tool(name="backtest.list", annotations=READ)
    def list_jobs(
        before: JobId | None = None,
        status: JobStatus | None = None,
        limit: Annotated[int, Field(ge=1, le=MAX_TRIALS, strict=True)] = 20,
        dataset: str | None = None,
    ) -> list[Job]:
        """
        List owned jobs, newest first. Omit dataset for the current revision.

        Use the last returned job ID as the exclusive cursor for the next page.

        """
        owner = research_principal(remote=remote)
        return queue.revision(dataset).history(owner, before, status, limit)

    @server.tool(name="backtest.repeat", annotations=WRITE)
    def repeat(job_id: JobId, idempotency_key: Key) -> Job:
        """
        Queue an independent rerun of an owned completed trial in this revision.

        Retain both IDs for backtest.compare. The original result is unchanged.

        """
        owner = research_principal(remote=remote)
        if queue.get(owner, job_id).trial.instrument_id not in instruments:
            raise ValueError("Unsupported cash instrument")
        return queue.command(owner, idempotency_key, "repeat", job_id)


def register_jobs(server: FastMCP, queue: Queue, instruments: set[str], *, remote: bool) -> None:
    """
    Expose only the installed weekly cash strategy and operator-owned dataset.
    """
    _register_history(server, queue, instruments, remote=remote)

    @server.tool(name="backtest.create", annotations=WRITE)
    def create(trial: Trial, idempotency_key: Key) -> Job:
        """
        Create one WeeklyCash trial with a decimal fee fraction and Moscow start date.
        """
        owner = research_principal(remote=remote)

        if trial.instrument_id not in instruments:
            raise ValueError("Unsupported cash instrument")
        return queue.command(owner, idempotency_key, "create", trial)

    @server.tool(name="backtest.run", annotations=WRITE)
    def run(job_id: JobId, idempotency_key: Key) -> Job:
        """
        Queue the owner's created trial for a registered worker.
        """
        return queue.command(research_principal(remote=remote), idempotency_key, "run", job_id)

    @server.tool(name="backtest.stop", annotations=WRITE)
    def stop(job_id: JobId, idempotency_key: Key) -> Job:
        """
        Cancel an unfinished trial and immediately fence any late result.
        """
        return queue.command(research_principal(remote=remote), idempotency_key, "stop", job_id)

    @server.tool(name="backtest.result", annotations=READ)
    def result(job_id: JobId, dataset: str | None = None) -> Job:
        """
        Read current status and exact cash results for an owned trial.
        """
        owner = research_principal(remote=remote)
        return queue.revision(dataset).get(owner, job_id)

    @server.tool(name="backtest.batch_result", annotations=READ)
    def batch_result(
        job_ids: Annotated[list[JobId], Field(min_length=1, max_length=MAX_TRIALS)],
        dataset: str | None = None,
    ) -> list[Job]:
        """
        Return one status snapshot for up to 64 distinct owned jobs in request order.
        """
        owner = research_principal(remote=remote)
        return queue.revision(dataset).batch(owner, job_ids)

    @server.tool(name="backtest.compare", annotations=READ)
    def compare(left: JobId, right: JobId, dataset: str | None = None) -> Comparison:
        """
        Subtract right net PnL from left net PnL for two comparable cash trials.
        """
        owner = research_principal(remote=remote)
        history = queue.revision(dataset)
        a, b = history.get(owner, left), history.get(owner, right)

        if (
            a.result is None
            or b.result is None
            or a.trial.instrument_id != b.trial.instrument_id
            or a.trial.monday != b.trial.monday
        ):
            raise ValueError("Expected completed trials for one instrument and week")
        difference = Decimal(a.result.net_pnl_rub) - Decimal(b.result.net_pnl_rub)
        return Comparison(pnl_difference_rub=format(difference, "f"), left=a, right=b)

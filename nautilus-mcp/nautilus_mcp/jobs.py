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
Persist principal-scoped research commands and fence late worker results.
"""

import asyncio
import hashlib
import json
import os
import re
import sqlite3
import time
import uuid
from contextlib import closing
from datetime import date
from datetime import timedelta
from decimal import Decimal
from decimal import localcontext
from pathlib import Path
from typing import Annotated
from typing import Literal
from typing import Self

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field
from pydantic import JsonValue
from pydantic import model_validator

from nautilus_mcp.history import READ
from nautilus_mcp.native_run import RunSettings
from nautilus_mcp.paper_limits import MAX_AGE_NS
from nautilus_mcp.paper_limits import PaperSeconds
from nautilus_mcp.research_data import ResolvedData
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


class StrategyRef(BaseModel, extra="forbid"):
    """
    Identify an immutable Python strategy and its constructor parameters.
    """

    strategy_id: JobId
    version: int = Field(strict=True, ge=1)
    config: dict[str, JsonValue] = Field(default_factory=dict)

    source_sha256: str | None = Field(
        default=None,
        pattern=r"^[a-f0-9]{64}$",
        exclude_if=lambda value: value is None,
    )


_COMMON_RUNNER_FILES = (
    "moex_archive.py",
    "moex_calendar.py",
    "native_child.py",
    "native_run.py",
    "native_reports.py",
)

RUNNER_FILES = (*_COMMON_RUNNER_FILES, "research_window.py")
PAPER_RUNNER_FILES = (*_COMMON_RUNNER_FILES, "paper_session.py", "paper_limits.py")


def runner_digest(directory: Path, files: tuple[str, ...] = RUNNER_FILES) -> str:
    """
    Identify the trusted Python files mounted alongside the image.
    """
    digest = hashlib.sha256()
    for name in files:
        digest.update(hashlib.sha256((directory / name).read_bytes()).digest())
    return digest.hexdigest()


class PaperSession(BaseModel, extra="forbid", frozen=True):
    """
    Forward-test an owned strategy on a live recording with virtual RUB.
    """

    record_id: JobId
    seconds: PaperSeconds
    cash_rub: str = Field(pattern=r"^[1-9][0-9]{0,8}$")

    def directory(self, jobs: Path, owner: str) -> Path:
        """
        Derive the recorder directory from the authenticated queue owner.
        """
        root = (
            jobs.parent / "recordings" / hashlib.sha256(owner.encode()).hexdigest() / self.record_id
        )
        try:
            path = root / "status.json"
            if any(folder.is_symlink() for folder in (path, root, root.parent, root.parent.parent)):
                raise ValueError("Invalid recording directory")
            with path.open("rb") as stream:
                state = json.load(stream)
                updated_ns = os.fstat(stream.fileno()).st_mtime_ns
        except OSError:
            raise ValueError("Unknown recording") from None

        if state["status"] != "running" or state["source"] != "tbank_exchange_stream":
            raise ValueError("Expected an active exchange recording")

        # A dead recorder can leave its last atomic snapshot marked running.
        # Check the same file descriptor at enqueue, claim and feed attachment.
        if not 0 <= time.time_ns() - updated_ns <= MAX_AGE_NS:
            raise ValueError("Stale recording heartbeat")

        if not state["series"] or not any(
            all(k.endswith(suffix) for k in state["series"])
            for suffix in ("-TQBR.MOEX", "-SPBFUT.MOEX")
        ):
            raise ValueError("Expected either TQBR shares or SPBFUT futures on one account")
        end = int(state["started_ns"]) + state["duration_seconds"] * 10**9
        if time.time_ns() + (self.seconds + 10) * 10**9 > end:
            raise ValueError("Insufficient recording time remaining")
        return root


class Experiment(BaseModel, extra="forbid"):
    """
    Pin inputs for a native run or an isolated constructor check.
    """

    kind: Literal["python"] = "python"
    strategies: list[StrategyRef] = Field(max_length=8)

    paper: PaperSession | None = Field(default=None, exclude_if=lambda v: v is None)

    script: str | None = Field(
        default=None,
        min_length=1,
        max_length=49152,
        exclude_if=lambda v: v is None,
    )

    data: ResolvedData | None
    settings: RunSettings
    image: str
    runner_sha256: str

    @property
    def strategy_sources(self) -> list[str] | None:
        """
        Return ordered checksums only when every strategy has a pinned source.
        """
        digests = []

        for ref in self.strategies:
            if ref.source_sha256 is None:
                return None
            digests.append(ref.source_sha256)
        return digests or None

    @model_validator(mode="after")
    def check_mode(self) -> Self:
        """
        Keep data analysis separate from constructor checks and trade simulation.
        """
        if self.paper is not None and (self.data is not None or self.script is not None):
            raise ValueError("Paper sessions require live data only")

        if self.script is None:
            if self.data and self.data.iss_hourly:
                raise ValueError("ISS analysis archives require an analysis script")

            if not self.strategies:
                raise ValueError("Missing strategies")
        elif self.strategies or self.data is None or not self.script.strip():
            raise ValueError("Analysis needs a script and a dataset without strategies")
        return self


class NativeResult(BaseModel, extra="forbid", allow_inf_nan=False):
    """
    Treat all uploaded code output as untrusted research data.
    """

    metrics: dict[str, JsonValue]
    error: str | None = None
    artifact_names: list[str] = Field(default_factory=list)
    untrusted: Literal[True] = True


class _Record[Spec, Result](BaseModel):
    """
    Describe the stored trial, current status and any completed result.
    """

    job_id: JobId
    dataset: str
    trial: Spec
    created_ns: str
    status: JobStatus
    result: Result | None
    input_sha256: str | None = None


Job = _Record[Trial | Experiment, Outcome | NativeResult]
WeeklyJob = _Record[Trial, Outcome]


class AnalysisDigest(BaseModel, extra="forbid"):
    """
    Identify the pinned analysis inputs without returning the program.
    """

    data_sha256: str


AnalysisReply = _Record[Experiment | AnalysisDigest, NativeResult]


class Comparison(BaseModel):
    """
    Compare cash returns or native runs with ordered strategy identities.
    """

    pnl_difference_rub: str | None
    left: Job
    right: Job
    same_strategy_sources: bool | None = None
    same_strategy_configs: bool | None = None


class Tickets(BaseModel):
    """
    Keep ordered job IDs for an atomic parameter grid.
    """

    job_ids: list[JobId]


class JobProgress(BaseModel, extra="forbid"):
    """
    Return only owner-scoped identifiers and states without trial code or results.
    """

    job_id: JobId
    status: JobStatus


class JobMetrics(JobProgress):
    """
    Report outcomes and input identity without echoing scripts or strategy parameters.
    """

    data_sha256: str | None
    strategy_sources: list[str] | None = Field(default=None, exclude_if=lambda v: v is None)
    result: Outcome | NativeResult | None


WaitSeconds = Annotated[int, Field(ge=0, le=20, strict=True)]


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
                   WHERE principal=? AND dataset=? AND (? IS NULL OR status IN (?, 'native_' || ?))
                   AND (created,id) < (?,?)
                   ORDER BY created DESC,id DESC LIMIT ?""",
                (
                    principal,
                    self.dataset,
                    status,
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
        self._check_ids(job_ids)
        with closing(self._connect()) as db, db:
            db.execute("BEGIN")
            return [self._get(db, principal, job_id) for job_id in job_ids]

    @staticmethod
    def _check_ids(job_ids: list[str]) -> None:
        if not 1 <= len(job_ids) <= MAX_TRIALS or len(set(job_ids)) != len(job_ids):
            raise ValueError("Expected 1 to 64 distinct job IDs")

    def _progress(self, principal: str, job_ids: list[str]) -> list[JobProgress]:
        self._check_ids(job_ids)
        with closing(self._connect()) as db:
            rows = dict(
                db.execute(
                    "SELECT id,status FROM jobs WHERE principal=? AND dataset=? "
                    "AND id IN (SELECT value FROM json_each(?))",
                    (principal, self.dataset, json.dumps(job_ids)),
                ),
            )

        if len(rows) != len(job_ids):
            raise ValueError("Unknown job")
        return [
            JobProgress(job_id=key, status=rows[key].removeprefix("native_")) for key in job_ids
        ]

    async def progress(
        self,
        principal: str,
        job_ids: list[str],
        wait_seconds: float,
    ) -> list[JobProgress]:
        """
        Wait for active jobs without keeping a transaction open between snapshots.
        """
        deadline = time.monotonic() + wait_seconds

        while True:
            rows = await asyncio.to_thread(self._progress, principal, job_ids)
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not any(row.status in {"running", "queued"} for row in rows):
                return rows
            await asyncio.sleep(min(0.5, remaining))

    def weekly_batch(self, principal: str, job_ids: list[str]) -> list[WeeklyJob]:
        """
        Restrict weekly analytics to cash trials.
        """
        jobs = self.batch(principal, job_ids)
        if any(isinstance(job.trial, Experiment) for job in jobs):
            raise ValueError("Expected weekly cash trials")
        return [WeeklyJob.model_validate(job, from_attributes=True) for job in jobs]

    def hypothesis(self, principal: str, key: str) -> tuple[str, list[WeeklyJob]]:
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
    ) -> tuple[str, list[WeeklyJob]]:
        payload = json.loads(raw)
        if payload[:2] != [self.dataset, "hypothesis"]:
            raise ValueError("Unknown hypothesis")
        ids = Tickets.model_validate_json(response).job_ids
        if not ids or len(ids) % 2 or len(ids) > MAX_TRIALS or len(set(ids)) != len(ids):
            raise ValueError("Invalid hypothesis tickets")
        jobs = [self._get(db, principal, job_id) for job_id in ids]
        if [job.trial.model_dump_json() for job in jobs] != payload[2]:
            raise ValueError("Stored trials do not match the hypothesis")
        return payload[3], [WeeklyJob.model_validate(job, from_attributes=True) for job in jobs]

    def hypotheses(
        self,
        principal: str,
        after: str | None,
        limit: int,
    ) -> list[tuple[str, str, list[WeeklyJob]]]:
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

        native = json.loads(row[0]).get("kind") == "python"

        return Job(
            job_id=job_id,
            dataset=self.dataset,
            trial=(Experiment if native else Trial).model_validate_json(row[0]),
            created_ns=str(row[1]),
            status=row[2].removeprefix("native_"),
            result=(NativeResult if native else Outcome).model_validate_json(row[3])
            if row[3]
            else None,
            input_sha256=row[4],
        )


class Queue(JobHistory):
    """
    Coordinate independent servers and worker processes via a private SQLite file.
    """

    def __init__(  # noqa: PLR0913 - Operator image pins and catalog bindings.
        self,
        path: Path,
        dataset: str,
        *,
        native_image: str | None = None,
        replay_images: frozenset[str] = frozenset(),
        reference_catalog: Path | None = None,
        job_archives: dict[str, Path] | None = None,
    ) -> None:
        """
        Bind this queue to an operator-defined immutable dataset revision.
        """
        if not dataset.strip():
            raise ValueError("Missing dataset revision")

        if native_image is not None and not re.fullmatch("sha256:[a-f0-9]{64}", native_image):
            raise ValueError("Expected immutable worker image ID")

        if replay_images and (
            not native_image
            or any(
                not re.fullmatch("sha256:[a-f0-9]{64}(?:@[a-f0-9]{64})?", image)
                for image in replay_images
            )
        ):
            raise ValueError("Replays require a primary image and immutable worker image IDs")
        self.replay_images = replay_images
        self.native_image = native_image
        self.runner_sha256 = runner_digest(Path(__file__).parent) if native_image else None
        self.paper_sha256 = (
            runner_digest(Path(__file__).parent, PAPER_RUNNER_FILES) if native_image else None
        )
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
            CREATE TABLE IF NOT EXISTS job_artifacts (
                job_id TEXT NOT NULL, name TEXT NOT NULL, payload TEXT NOT NULL,
                PRIMARY KEY(job_id,name)
            );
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

    def _queued(self, job: Job) -> str:
        if isinstance(job.trial, Trial):
            return "queued"

        # Only stored jobs may target an older explicitly retained image.
        # New submissions and worker claims still require exact primary image matches.
        image = job.trial.image
        runner = job.trial.runner_sha256
        if f"{image}@{runner}" in self.replay_images:
            return "native_queued"

        if runner != self.runner_sha256 or (
            image != self.native_image and image not in self.replay_images
        ):
            raise ValueError("Unavailable worker image")
        return "native_queued"

    def _initial_status(self, value: Trial | Experiment, principal: str) -> str:
        if isinstance(value, Trial):
            value.window()
        elif value.image != self.native_image or value.runner_sha256 != (
            self.paper_sha256 if value.paper else self.runner_sha256
        ):
            raise ValueError("Unavailable worker image")
        elif value.paper:
            value.paper.directory(self.path, principal)
            return "native_queued"
        elif value.data is None or value.script is not None:
            return "native_queued"
        return "created"

    def prior_analysis(self, principal: str, key: str) -> Job | None:
        """
        Read the original create response before fetching a new timestamped archive.
        """
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT payload,response FROM commands WHERE principal=? AND key=?",
                (principal, key),
            ).fetchone()

        if row is None:
            return None

        if json.loads(row[0])[:2] != [self.dataset, "create"]:
            raise ValueError("Idempotency key conflict")
        return Job.model_validate_json(row[1])

    def command(
        self,
        principal: str,
        key: str,
        action: str,
        value: str | Trial | Experiment,
    ) -> Job:
        """
        Commit a transition and the original idempotent reply atomically.
        """
        argument = value.model_dump_json() if isinstance(value, (Trial, Experiment)) else value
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

            if isinstance(value, (Trial, Experiment)) and action == "create":
                status = self._initial_status(value, principal)
                job_id = uuid.uuid4().hex
                db.execute(
                    "INSERT INTO jobs(id,principal,dataset,trial,created,status) "
                    "VALUES(?,?,?,?,?,?)",
                    (job_id, principal, self.dataset, argument, time.time_ns(), status),
                )
            elif isinstance(value, str) and action == "repeat":
                source = self._get(db, principal, value)
                if source.status != "completed" or source.result is None:
                    raise ValueError("Expected a completed source job")

                if isinstance(source.trial, Experiment) and source.trial.paper:
                    raise ValueError("A live paper session cannot be repeated")
                status = self._queued(source)
                if isinstance(source.trial, Trial):
                    source.trial.window()
                job_id = uuid.uuid4().hex
                # Preserve the original wire format. Serializing the current model
                # can inject defaults unknown to the pinned research worker.
                db.execute(
                    """INSERT INTO jobs(id,principal,dataset,trial,created,status)
                    SELECT ?,principal,dataset,trial,?,? FROM jobs
                    WHERE id=? AND principal=? AND dataset=?""",
                    (job_id, time.time_ns(), status, value, principal, self.dataset),
                )
            elif isinstance(value, str) and action in {"run", "stop"}:
                job_id = value
                job = self._get(db, principal, job_id)
                allowed = {"created"} if action == "run" else {"created", "queued", "running"}
                if job.status not in allowed:
                    raise ValueError("Invalid job transition")
                db.execute(
                    "UPDATE jobs SET status=?,lease=NULL,expires=NULL WHERE id=?",
                    (self._queued(job) if action == "run" else "cancelled", job_id),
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

    def claim(self, *, native: bool = False) -> tuple[Job, str] | None:
        """
        Poll once, deferring a busy queue to the next worker poll.
        """
        try:
            return self._claim(native=native)
        except sqlite3.OperationalError as e:
            # The transaction context has already rolled back, including a
            # failed COMMIT when a concurrent reader still holds a shared lock.
            if getattr(e, "sqlite_errorcode", None) != sqlite3.SQLITE_BUSY:
                raise
            return None

    def _claim(self, *, native: bool) -> tuple[Job, str] | None:
        """
        Reclaim abandoned work after a five minute lease.
        """
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            now = int(time.time())
            prefix = "native_" if native else ""
            if native and not self.native_image:
                raise ValueError("Missing worker image")

            if native:
                # A new lease cannot reproduce a lost live observation window.
                db.execute(
                    """UPDATE jobs SET status='failed',lease=NULL,expires=NULL,result=?
                    WHERE dataset=? AND status='native_running' AND expires<=?
                    AND json_type(trial,'$.paper')='object'""",
                    (
                        NativeResult(
                            metrics={},
                            error="Paper session lease expired",
                        ).model_dump_json(),
                        self.dataset,
                        now,
                    ),
                )

            if not native:
                db.execute(
                    """INSERT INTO worker_polls VALUES(?,?)
                    ON CONFLICT(dataset) DO UPDATE SET polled_ns=excluded.polled_ns
                    WHERE excluded.polled_ns - worker_polls.polled_ns >= 10000000000
                       OR excluded.polled_ns < worker_polls.polled_ns""",
                    (self.dataset, time.time_ns()),
                )
            row = db.execute(
                """SELECT principal,id FROM jobs WHERE dataset=? AND
                (status=? OR (status=? AND expires<=?))
                AND (?=0 OR (json_extract(trial,'$.image')=?
                AND json_extract(trial,'$.runner_sha256')=CASE
                    WHEN json_type(trial,'$.paper')='object' THEN ? ELSE ? END))
                ORDER BY created LIMIT 1""",
                (
                    self.dataset,
                    prefix + "queued",
                    prefix + "running",
                    now,
                    native,
                    self.native_image,
                    self.paper_sha256,
                    self.runner_sha256,
                ),
            ).fetchone()

            if not row:
                return None
            lease = uuid.uuid4().hex
            db.execute(
                "UPDATE jobs SET status=?,lease=?,expires=? WHERE id=?",
                (prefix + "running", lease, now + 300, row[1]),
            )
            return self._get(db, *row), lease

    def artifact(self, owner: str, job_id: str, artifact: str) -> str:
        """
        Read a report for one principal in this dataset.
        """
        with closing(self._connect()) as db:
            row = db.execute(
                """SELECT payload FROM job_artifacts JOIN jobs ON jobs.id=job_id
                WHERE job_id=? AND name=? AND principal=? AND dataset=?""",
                (job_id, artifact, owner, self.dataset),
            ).fetchone()

        if not row:
            raise ValueError("Unknown job artifact")
        return row[0]

    def heartbeat(self, job_id: str, lease: str) -> str | None:
        """
        Extend only a live Python lease and return its owner.
        """
        with closing(sqlite3.connect(self.path)) as db, db:
            row = db.execute(
                """UPDATE jobs SET expires=unixepoch()+300 WHERE id=? AND dataset=?
                AND status='native_running'
                AND lease=? AND expires>unixepoch()
                RETURNING principal""",
                (job_id, self.dataset, lease),
            ).fetchone()
            return row[0] if row else None

    def interrupt_native(self, job_id: str, lease: str) -> bool:
        """
        Return interrupted offline work or fail a non-repeatable observation window.
        """
        failure = NativeResult(metrics={}, error="Paper session interrupted by worker shutdown")
        with closing(sqlite3.connect(self.path)) as db, db:
            changed = db.execute(
                """UPDATE jobs SET lease=NULL,expires=NULL,
                status=CASE WHEN json_type(trial,'$.paper')='object'
                    THEN 'failed' ELSE 'native_queued' END,
                result=CASE WHEN json_type(trial,'$.paper')='object' THEN ? ELSE NULL END
                WHERE id=? AND dataset=? AND status='native_running'
                AND lease=? AND expires>unixepoch()""",
                (failure.model_dump_json(), job_id, self.dataset, lease),
            ).rowcount
            return changed == 1

    def finish_native(self, job_id: str, lease: str, result: NativeResult, artifacts: dict) -> bool:
        """
        Publish the summary and artifacts atomically under a live lease.
        """
        rows = [
            (job_id, name, json.dumps(values, allow_nan=False, separators=(",", ":")))
            for name, values in artifacts.items()
        ]
        result = result.model_copy(update={"artifact_names": sorted(artifacts)})
        with closing(sqlite3.connect(self.path)) as db, db:
            changed = db.execute(
                """UPDATE jobs SET status=?,result=?,lease=NULL,expires=NULL
                WHERE id=? AND dataset=? AND status='native_running'
                AND lease=? AND expires>unixepoch()""",
                (
                    "failed" if result.error is not None else "completed",
                    result.model_dump_json(),
                    job_id,
                    self.dataset,
                    lease,
                ),
            ).rowcount

            if changed:
                db.executemany("INSERT INTO job_artifacts VALUES(?,?,?)", rows)
            return changed == 1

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
        trial = queue.get(owner, job_id).trial
        if isinstance(trial, Trial) and trial.instrument_id not in instruments:
            raise ValueError("Unsupported cash instrument")
        return queue.command(owner, idempotency_key, "repeat", job_id)


def _rub_equity(result: Outcome | NativeResult | None) -> Decimal | None:
    if not isinstance(result, NativeResult) or result.metrics.get("execution_valid") is not True:
        return None
    metrics = result.metrics
    if "closing_equity_nanos" in metrics:
        raw = metrics["closing_equity_nanos"]
        if isinstance(raw, str) and re.fullmatch(r"-?[0-9]{1,39}", raw):
            return Decimal(raw).scaleb(-9)
        return None
    equity = metrics.get("final_equity")
    if isinstance(equity, dict) and set(equity) == {"RUB"}:
        amount = equity["RUB"]
        if isinstance(amount, str) and re.fullmatch(r"-?[0-9]{1,39}(?:\.[0-9]{1,16})?", amount):
            return Decimal(amount)
    return None


def _compare_native(a: Job, b: Job) -> Comparison:
    if (
        not isinstance(a.trial, Experiment)
        or not isinstance(b.trial, Experiment)
        or a.status != "completed"
        or b.status != "completed"
        or a.trial.script is not None
        or a.trial.data is None
        or a.trial.model_dump(exclude={"strategies"}) != b.trial.model_dump(exclude={"strategies"})
    ):
        raise ValueError("Expected completed native runs with identical inputs and settings")
    difference = None
    balances = a.trial.settings.starting_balances
    if len(balances) == 1 and balances[0].endswith(" RUB"):
        with localcontext() as context:
            context.prec = 60
            left, right = _rub_equity(a.result), _rub_equity(b.result)
            if left is not None and right is not None:
                difference = format((left - right).normalize(), "f") if left != right else "0"
    left_refs, right_refs = a.trial.strategies, b.trial.strategies
    sources_a, sources_b = a.trial.strategy_sources, b.trial.strategy_sources
    configs_a = [ref.config for ref in left_refs]
    configs_b = [ref.config for ref in right_refs]

    return Comparison(
        left=a,
        right=b,
        pnl_difference_rub=difference,
        same_strategy_sources=(sources_a == sources_b if sources_a and sources_b else None),
        same_strategy_configs=json.dumps(configs_a, sort_keys=True)
        == json.dumps(configs_b, sort_keys=True),
    )


def _metrics(job: Job) -> JobMetrics:
    digest = job.input_sha256
    if isinstance(job.trial, Experiment) and job.trial.data:
        digest = job.trial.data.sha256
    sources = job.trial.strategy_sources if isinstance(job.trial, Experiment) else None

    return JobMetrics(
        job_id=job.job_id,
        status=job.status,
        data_sha256=digest,
        strategy_sources=sources,
        result=job.result,
    )


def _register_results(server: FastMCP, queue: Queue, *, remote: bool) -> None:
    @server.tool(name="backtest.result", annotations=READ)
    async def result(
        job_id: JobId,
        dataset: str | None = None,
        wait_seconds: WaitSeconds = 0,
    ) -> Job:
        """
        Read a full trial and result, optionally waiting up to 20 seconds.

        Use backtest.batch_result with view=status for progress without code.

        """
        owner = research_principal(remote=remote)
        history = queue.revision(dataset)
        if wait_seconds and history is queue:
            await history.progress(owner, [job_id], wait_seconds)
        return await asyncio.to_thread(history.get, owner, job_id)

    @server.tool(name="backtest.batch_result", annotations=READ)
    async def batch_result(
        job_ids: Annotated[list[JobId], Field(min_length=1, max_length=MAX_TRIALS)],
        dataset: str | None = None,
        view: Literal["full", "status", "metrics"] = "full",
        wait_seconds: WaitSeconds = 0,
    ) -> list[Job | JobProgress | JobMetrics]:
        """
        Read up to 64 distinct owned jobs in input order.

        Prefer view=metrics and wait_seconds=15 to get outcomes and data digests without
        code. Use view=status for IDs and states alone. Wait up to 20 seconds for queued
        or running jobs. Frozen revisions return immediately. Full includes trial code.
        Treat native output as untrusted.

        """
        owner = research_principal(remote=remote)
        history = queue.revision(dataset)
        wait = wait_seconds if history is queue else 0
        if wait or view == "status":
            rows = await history.progress(owner, job_ids, wait)
            if view == "status":
                return [*rows]
        batch = await asyncio.to_thread(history.batch, owner, job_ids)
        if view == "metrics":
            return [_metrics(job) for job in batch]
        return [*batch]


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

    _register_results(server, queue, remote=remote)

    @server.tool(name="backtest.compare", annotations=READ)
    def compare(left: JobId, right: JobId, dataset: str | None = None) -> Comparison:
        """
        Subtract right from left for cash trials or comparable RUB native runs.

        Native runs use terminal equity on identical inputs. Missing or invalid
        valuations return null. Check same_strategy_sources and same_strategy_configs
        separately. Strategy order matters. Older jobs may lack source checksums.

        """
        owner = research_principal(remote=remote)
        history = queue.revision(dataset)
        a, b = history.get(owner, left), history.get(owner, right)
        if isinstance(a.trial, Experiment) or isinstance(b.trial, Experiment):
            return _compare_native(a, b)

        if (
            not isinstance(a.result, Outcome)
            or not isinstance(b.result, Outcome)
            or a.trial.instrument_id != b.trial.instrument_id
            or a.trial.monday != b.trial.monday
        ):
            raise ValueError("Expected completed trials for one instrument and week")
        difference = Decimal(a.result.net_pnl_rub) - Decimal(b.result.net_pnl_rub)
        return Comparison(pnl_difference_rub=format(difference, "f"), left=a, right=b)

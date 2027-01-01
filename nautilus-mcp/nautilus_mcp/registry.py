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
Freeze completed WeeklyCash trials inside an operator-provisioned paper deployment.
"""

import json
import sqlite3
import time
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel

from nautilus_mcp.jobs import Job
from nautilus_mcp.jobs import JobId
from nautilus_mcp.jobs import Outcome
from nautilus_mcp.jobs import Signal
from nautilus_mcp.jobs import Trial
from nautilus_mcp.paper_limits import MAX_AGE_NS
from nautilus_mcp.paper_limits import PAPER_FEE


class Registration(BaseModel, frozen=True, extra="forbid"):
    """
    Limit a registered strategy to one signal on the prepared paper instrument.
    """

    deployment_id: JobId
    registration_id: JobId
    dataset: str
    instrument_id: str
    strategy: Literal["WeeklyCash"] = "WeeklyCash"
    signal: Signal


class Configuration(Registration):
    """
    Keep the tested parameters and job provenance together for the worker.
    """

    configuration_id: JobId
    job_id: JobId
    trial: Trial

    def candidate(self) -> dict[str, str | int | dict[str, object]]:
        """
        Forward only the parameters consumed by WeeklyCashConfig.from_candidate.
        """
        self.trial.window()

        if (
            self.trial.instrument_id != self.instrument_id
            or self.trial.signal != self.signal
            or Decimal(self.trial.fee) != PAPER_FEE
        ):
            raise ValueError("Incompatible WeeklyCash trial")

        return {
            "instrument": self.instrument_id,
            "signal": self.trial.model_dump(mode="json")["signal"],
            "fast": self.trial.fast,
            "slow": self.trial.slow,
        }


def initialize(db: sqlite3.Connection) -> None:
    """
    Store only immutable selections scoped to this one-shot control file.
    """
    db.execute(
        "CREATE TABLE registry(id TEXT PRIMARY KEY, principal TEXT NOT NULL,"
        "key TEXT NOT NULL, kind TEXT NOT NULL, response TEXT NOT NULL,"
        "UNIQUE(principal,key))",
    )


def _read(
    db: sqlite3.Connection,
    owner: str,
    identity: str,
    kind: str,
) -> str:
    row = db.execute(
        "SELECT response FROM registry WHERE id=? AND principal=? AND kind=?",
        (identity, owner, kind),
    ).fetchone()

    if not row:
        raise ValueError("Unknown strategy selection")
    return row[0]


def _save[T: Registration](
    db: sqlite3.Connection,
    owner: str,
    key: str,
    payload: str,
    value: T,
) -> T:
    prior = db.execute(
        "SELECT action FROM requests WHERE principal=? AND key=?",
        (owner, key),
    ).fetchone()

    if prior:
        if prior[0] != payload:
            raise ValueError("Idempotency key already used")
        row = db.execute(
            "SELECT response FROM registry WHERE principal=? AND key=?",
            (owner, key),
        ).fetchone()

        if row is None:
            raise ValueError("Incomplete registry command")
        return type(value).model_validate_json(row[0])

    phase, requested, observed = db.execute(
        "SELECT phase,requested,observed FROM deployment",
    ).fetchone()
    now = time.time_ns()
    if phase != "ready" or requested != "wait" or not 0 <= now - observed <= MAX_AGE_NS:
        raise ValueError("Deployment is not ready")

    if isinstance(value, Configuration):
        kind, identity = "configuration", value.configuration_id
    else:
        kind, identity = "registration", value.registration_id
    db.execute("INSERT INTO requests VALUES(?,?,?,?)", (owner, key, payload, now))
    db.execute(
        "INSERT INTO registry VALUES(?,?,?,?,?)",
        (identity, owner, key, kind, value.model_dump_json()),
    )
    return value


def register(
    db: sqlite3.Connection,
    owner: str,
    key: str,
    entry: Registration,
) -> Registration:
    """
    Persist a signal without granting permission to start the deployment.
    """
    return _save(
        db,
        owner,
        key,
        json.dumps(["register", entry.model_dump(mode="json")["signal"]]),
        entry,
    )


def configure(
    db: sqlite3.Connection,
    owner: str,
    key: str,
    registration: str,
    job: Job,
) -> Configuration:
    """
    Accept one finished historical trial for the registered signal.
    """
    entry = Registration.model_validate_json(_read(db, owner, registration, "registration"))

    if not isinstance(job.trial, Trial):
        raise TypeError("Expected weekly cash trial")
    _, end = job.trial.window()

    if (
        job.dataset != entry.dataset
        or job.status != "completed"
        or not isinstance(job.result, Outcome)
        or job.result.denied_orders
        or job.result.iterations <= 0
        or end >= datetime.now(ZoneInfo("Europe/Moscow")).date().isoformat()
    ):
        raise ValueError("Expected a completed historical backtest")

    value = Configuration(
        **entry.model_dump(),
        trial=job.trial,
        job_id=job.job_id,
        configuration_id=uuid.uuid4().hex,
    )

    value.candidate()
    payload = json.dumps(["configure", registration, job.job_id])
    return _save(db, owner, key, payload, value)


def select(
    db: sqlite3.Connection,
    owner: str,
    identity: str,
    dataset: str,
) -> Configuration:
    """
    Validate the deployment and the original registration again before use.
    """
    value = Configuration.model_validate_json(_read(db, owner, identity, "configuration"))
    entry = Registration.model_validate_json(
        _read(db, owner, value.registration_id, "registration"),
    )
    row = db.execute("SELECT id,strategy,instrument,dataset FROM deployment").fetchone()

    if (
        value.configuration_id != identity
        or value.dataset != dataset
        or value.model_dump(include=set(Registration.model_fields)) != entry.model_dump()
        or tuple(row) != (value.deployment_id, value.strategy, value.instrument_id, dataset)
    ):
        raise ValueError("Strategy selection changed")
    value.candidate()
    return value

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
Check read-only wakeups of retained native controllers.
"""

import json
import sqlite3
import subprocess
import time
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock

import pytest
from nautilus_mcp import replay_worker
from nautilus_mcp.jobs import Queue
from nautilus_mcp.replay_worker import ReplayControllers


IMAGE = "sha256:" + "1" * 64
RUNNER = "2" * 64
KEY = IMAGE + "@" + RUNNER
IDENTIFIER = "3" * 64


def _state(path: Path, status: str, container: str = IDENTIFIER) -> str:
    args = [
        "-IB",
        "-m",
        "nautilus_mcp.research_worker",
        "--jobs",
        str(path),
        "--dataset",
        "test",
        "--parquet",
        "/market",
        "--native-image",
        IMAGE,
        "--once",
    ]

    return f"{container} {status} no {json.dumps(args)}"


def _enqueue(
    jobs: Path,
    name: str,
    status: str = "native_queued",
    dataset: str = "test",
    expires: int | None = None,
    **fields: object,
) -> None:
    trial = json.dumps({"image": IMAGE, "runner_sha256": RUNNER, **fields})
    with closing(sqlite3.connect(jobs)) as db, db:
        db.execute(
            """INSERT INTO jobs(id,principal,dataset,trial,created,status,expires)
               VALUES(?,?,?,?,?,?,?)""",
            (name, "owner", dataset, trial, 1, status, expires),
        )


def test_replay_wakeup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Leave unrelated work untouched and launch only an operator-designated controller.
    """
    jobs = tmp_path / "jobs #1.sqlite"
    Queue(jobs, "test")
    worker = ReplayControllers(jobs, "test", {KEY: IDENTIFIER})
    docker = Mock()
    monkeypatch.setattr(replay_worker, "_docker", docker)
    _enqueue(jobs, "foreign", dataset="another")
    _enqueue(jobs, "paper", paper={})
    _enqueue(jobs, "cash", status="queued")
    _enqueue(jobs, "done", status="completed")
    _enqueue(jobs, "other", runner_sha256="4" * 64)
    _enqueue(jobs, "unknown", image="sha256:" + "5" * 64)
    _enqueue(jobs, "live", status="native_running", expires=int(time.time()) + 600)
    worker.poll()
    docker.assert_not_called()
    _enqueue(jobs, "queued", controller="from-database")
    docker.return_value = _state(jobs, "running")
    worker.poll()
    assert docker.call_count == 1
    assert docker.call_args.args[0] == "inspect"
    docker.return_value = _state(jobs, "created")
    worker.poll()
    docker.assert_called_with("start", IDENTIFIER)
    worker.poll()
    assert docker.call_count == 3
    with closing(sqlite3.connect(jobs)) as db:
        assert db.execute("SELECT status,lease FROM jobs WHERE id='queued'").fetchone() == (
            "native_queued",
            None,
        )


def test_replay_expiry_and_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Recover expired leases and allow the next version after a failed start.
    """
    jobs = tmp_path / "jobs.db"
    Queue(jobs, "test")
    another = "a" * 64
    other = "b" * 64
    worker = ReplayControllers(jobs, "test", {KEY: IDENTIFIER, IMAGE + "@" + another: other})
    _enqueue(jobs, "a", status="native_running", expires=0)
    _enqueue(jobs, "b", runner_sha256=another)
    states = _state(jobs, "exited") + "\n" + _state(jobs, "created", other)
    docker = Mock(side_effect=[states, subprocess.TimeoutExpired("docker", 15), states, other])
    monkeypatch.setattr(replay_worker, "_docker", docker)
    with pytest.raises(subprocess.TimeoutExpired):
        worker.poll()
    docker.assert_called_with("start", IDENTIFIER)
    worker.poll()
    docker.assert_called_with("start", other)


@pytest.mark.parametrize(
    ("old", "new"),
    [(" no ", " always "), ("--once", "--other"), (IMAGE, "bad"), ("test", "other")],
)
def test_mismatched_controller(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    old: str,
    new: str,
) -> None:
    """
    Refuse to start a controller configured for another queue or restart policy.
    """
    jobs = tmp_path / "jobs.db"
    Queue(jobs, "test")
    _enqueue(jobs, "a")
    worker = ReplayControllers(jobs, "test", {KEY: IDENTIFIER})
    docker = Mock(return_value=_state(jobs, "created").replace(old, new))
    monkeypatch.setattr(replay_worker, "_docker", docker)
    with pytest.raises(ValueError, match="one-shot"):
        worker.poll()
    assert docker.call_count == 1


def test_replay_controller_ids(tmp_path: Path) -> None:
    """
    Require complete immutable identifiers from operator configuration.
    """
    for mapping in (
        {KEY: "worker"},
        {IMAGE: IDENTIFIER},
        {KEY: IDENTIFIER, IMAGE + "@" + "6" * 64: IDENTIFIER},
    ):
        with pytest.raises(ValueError, match=r"immutable|Duplicate"):
            ReplayControllers(tmp_path / "jobs.db", "test", mapping)

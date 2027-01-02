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
Start retained one-shot research controllers only when their queue has work.
"""

import argparse
import json
import logging
import re
import shutil
import signal
import sqlite3
import subprocess
import time
from contextlib import closing
from pathlib import Path
from threading import Event
from types import FrameType


def _pending(jobs: Path, dataset: str, now: int) -> list[str]:
    # This read is advisory. Only the original Queue.claim acquires the lease.
    with closing(sqlite3.connect(jobs.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
        rows = db.execute(
            """SELECT json_extract(trial,'$.image') || '@' || json_extract(trial,'$.runner_sha256')
            FROM jobs WHERE dataset=? AND
            (status='native_queued' OR (status='native_running' AND expires<=?))
            AND json_type(trial,'$.paper') IS NULL ORDER BY created,id""",
            (dataset, now),
        )
        return list(dict.fromkeys(row[0] for row in rows if row[0]))


def _docker(*args: str) -> str:
    docker = shutil.which("docker")
    if not docker:
        raise RuntimeError("Docker is required")
    return subprocess.run(  # noqa: S603 - Only fixed commands and operator-pinned IDs
        [docker, *args],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
        timeout=15,
    ).stdout


class ReplayControllers:
    """
    Wake one archived controller at a time without reserving or editing any job.
    """

    def __init__(self, jobs: Path, dataset: str, controllers: dict[str, str]) -> None:
        """
        Bind one queue to an operator-maintained set of immutable container IDs.
        """
        if not jobs.is_absolute() or not dataset.strip() or not controllers:
            raise ValueError("Missing replay configuration")

        if len(set(controllers.values())) != len(controllers):
            raise ValueError("Duplicate replay controller")

        for key, container in controllers.items():
            if not re.fullmatch(r"sha256:[a-f0-9]{64}@[a-f0-9]{64}", key) or not re.fullmatch(
                r"[a-f0-9]{64}",
                container,
            ):
                raise ValueError("Expected immutable replay identifiers")

        self.jobs = jobs
        self.dataset = dataset
        self.controllers = dict(controllers)
        self.retry_after: dict[str, float] = {}

    def _busy(self) -> bool:
        # A previous dispatcher may have stopped while a child held a lease.
        state = _docker(
            "inspect",
            "--type=container",
            "--format",
            "{{.Id}} {{.State.Status}} {{.HostConfig.RestartPolicy.Name}} {{json .Args}}",
            *self.controllers.values(),
        )
        inspected = {}

        for line in state.splitlines():
            identifier, status, restart, argv = line.split(" ", 3)
            inspected[identifier] = (status, restart, json.loads(argv))

        busy = False

        for key, identifier in self.controllers.items():
            status, restart, args = inspected[identifier]
            image = key.partition("@")[0]

            expected = [
                "-IB",
                "-m",
                "nautilus_mcp.research_worker",
                "--jobs",
                str(self.jobs),
                "--dataset",
                self.dataset,
                "--parquet",
            ]

            if (
                restart != "no"
                or args[: len(expected)] != expected
                or args[len(expected) + 1 :] != ["--native-image", image, "--once"]
            ):
                raise ValueError("Expected a pinned one-shot research controller")
            busy |= status not in {"created", "exited"}
        return busy

    def poll(self) -> None:
        """
        Use trusted container IDs only.

        Back off failed starts without blocking other versions.

        """
        now = time.monotonic()
        for key in _pending(self.jobs, self.dataset, int(time.time())):
            if key not in self.controllers or now < self.retry_after.get(key, 0):
                continue

            if self._busy():
                return
            self.retry_after[key] = now + 30
            _docker("start", self.controllers[key])
            self.retry_after[key] = now + 5
            return


def main() -> None:
    """
    Observe the read-only queue on the dedicated research Docker host.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    config = json.loads(parser.parse_args().config.read_bytes())
    worker = ReplayControllers(Path(config["jobs"]), config["dataset"], config["controllers"])
    stopping = Event()

    def stop(_signum: int, _frame: FrameType | None) -> None:
        stopping.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    while not stopping.is_set():
        try:
            worker.poll()
        except (sqlite3.Error, subprocess.SubprocessError, OSError):
            logging.getLogger(__name__).exception("Cannot wake archived research controller")
            stopping.wait(10)
        else:
            stopping.wait(2)


if __name__ == "__main__":
    main()

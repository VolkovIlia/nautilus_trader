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
Lease Python experiments and supervise one disposable container per job.
"""

import argparse
import hashlib
import json
import os
import shutil
import signal
import subprocess
import tempfile
import time
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from types import FrameType
from typing import IO

from pydantic import BaseModel
from pydantic import Field
from pydantic import JsonValue

from nautilus_mcp.iss_analysis import snapshot_hourly
from nautilus_mcp.jobs import PAPER_RUNNER_FILES
from nautilus_mcp.jobs import RUNNER_FILES
from nautilus_mcp.jobs import Experiment
from nautilus_mcp.jobs import NativeResult
from nautilus_mcp.jobs import PaperSession
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import runner_digest
from nautilus_mcp.paper_limits import PAPER_READY
from nautilus_mcp.research_data import revision_root
from nautilus_mcp.research_data import verify_published_bars
from nautilus_mcp.research_window import snapshot_window
from nautilus_mcp.sources import load_source


_MAX_REPLY = 16 * 1024**2


class _Reply(BaseModel, extra="forbid", allow_inf_nan=False):
    metrics: dict[str, JsonValue]
    artifacts: dict[str, list[dict[str, JsonValue]]]
    error: str | None = Field(default=None, max_length=16384)


def _snapshot_inputs(destination: Path, queue: Queue, trial: Experiment, parquet: Path) -> None:
    data = trial.data
    if data is None:
        return
    destination.mkdir()
    if data.iss_hourly:
        snapshot_hourly(queue.path, data, destination)
    else:
        snapshot_window(revision_root(parquet, queue.path, data), data, destination)


def _prepare(root: Path, queue: Queue, owner: str, trial: Experiment, parquet: Path) -> None:
    project = root / "project"
    project.mkdir(parents=True)
    package = root / "nautilus_mcp"
    package.mkdir()
    (package / "__init__.py").touch()
    files = PAPER_RUNNER_FILES if trial.paper else RUNNER_FILES
    for name in files:
        shutil.copyfile(Path(__file__).with_name(name), package / name)

    if runner_digest(package, files) != trial.runner_sha256:
        raise ValueError("Worker source changed after submission")
    projects = []
    module_hashes = {}

    for ref in trial.strategies:
        source = load_source(queue, owner, ref.strategy_id, ref.version)
        if source.source_sha256 != ref.source_sha256:
            raise ValueError("Strategy source changed after submission")

        for name, code in source.files.items():
            path = project / name
            if path.exists() and path.read_bytes() != code.encode():
                raise ValueError("Conflicting module names across strategies")
            content = code.encode()
            path.write_bytes(content)
            module_hashes[name] = hashlib.sha256(content).hexdigest()
        projects.append(
            {
                "strategy_path": source.strategy_path,
                "config_path": source.config_path,
                "config": ref.config,
            },
        )

    if trial.script is not None:
        (root / "analysis.py").write_bytes(trial.script.encode())

    _snapshot_inputs(root / "catalog", queue, trial, parquet)

    params: dict[str, object] = {
        "projects": projects,
        "data": trial.data.model_dump() if trial.data else None,
        "settings": trial.settings.model_dump(),
    }

    if trial.paper:
        # Reuse the networkless child analysis entrypoint. Supply a trusted
        # analysis module and an empty catalog, never a broker credential.
        (root / "catalog").mkdir()
        (package / "paper_session.py").rename(root / "analysis.py")
        params = {"data": {"projects": projects, "paper": trial.paper.model_dump()}}
    params["module_hashes"] = module_hashes
    (root / "request.json").write_bytes(json.dumps(params, allow_nan=False).encode())
    for entry in root.rglob("*"):
        entry.chmod(0o755 if entry.is_dir() else 0o444)
    root.chmod(0o755)


_SUMMARY_BYTES = 131072
_MAX_ARTIFACTS = 64
_MAX_NAME = 64


def _decode(payload: bytes) -> _Reply:
    if len(payload) > _MAX_REPLY:
        raise ValueError("Report exceeds 16 MiB")
    reply = _Reply.model_validate_json(payload)

    if (
        len(json.dumps(reply.metrics, allow_nan=False)) > _SUMMARY_BYTES
        or len(reply.artifacts) > _MAX_ARTIFACTS
        or any(len(key) > _MAX_NAME for key in reply.artifacts)
    ):
        raise ValueError("Oversized report summary")
    return reply


def _docker() -> str:
    docker = shutil.which("docker")
    if not docker:
        raise RuntimeError("Docker is required")
    return docker


def _read_reply(stream: IO[bytes], attach: Callable[[], None] | None) -> bytes:
    if attach is not None:
        marker = PAPER_READY.encode("ascii")
        prefix = stream.read(len(marker))
        if prefix != marker:
            # A failed import can return an ordinary error before readiness.
            payload = prefix + stream.read(_MAX_REPLY + 1 - len(prefix))
            if not _decode(payload).error:
                raise ValueError("Missing paper readiness signal")
            return payload
        attach()
    return stream.read(_MAX_REPLY + 1)


def _run(
    root: Path,
    queue: Queue,
    heartbeat: Callable[[], str | None],
    timeout: int,
    *,
    attach: Callable[[], None] | None = None,
) -> _Reply:
    name = "nautilus-" + uuid.uuid4().hex

    if not queue.native_image or "," in str(root):
        raise ValueError("Invalid worker configuration")
    docker = _docker()

    command = [
        docker,
        "run",
        "--rm",
        "--pull=never",
        "--name",
        name,
        "--network=none",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,noexec,nosuid,nodev,size=128m",  # noqa: S108 - Container tmpfs
        "--memory=2g",
        "--memory-swap=2g",
        "--cpus=2",
        "--pids-limit=96",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--user=65534:65534",
        "--log-driver=none",
        "--env=OPENBLAS_NUM_THREADS=1",
        "--env=RAYON_NUM_THREADS=2",
        "--mount",
        f"type=bind,source={root},target=/input,readonly",
        "--entrypoint=/usr/bin/timeout",
        queue.native_image,
        "-k",
        "5",
        str(timeout),
        "python",
        "-IB",
        "/input/nautilus_mcp/native_child.py",
    ]

    deadline = time.monotonic() + timeout
    with (
        subprocess.Popen(  # noqa: S603 - Fixed command and pinned image
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        ) as process,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        try:
            if process.stdout is None:
                raise RuntimeError("Missing container output")
            output = pool.submit(_read_reply, process.stdout, attach)

            while True:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Research time limit exceeded")

                if not heartbeat():
                    raise RuntimeError("Lease lost")

                if output.done() and len(output.result()) > _MAX_REPLY:
                    raise ValueError("Report exceeds 16 MiB")
                try:
                    code = process.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    continue

                if code:
                    raise RuntimeError(f"Research container exited with status {code}")
                payload = output.result(timeout=5)
                return _decode(payload)
        finally:
            if process.poll() is None:
                process.kill()
                # Do not release an interrupted lease for immediate retry if
                # Docker could not confirm removal of the previous child.
                subprocess.run(  # noqa: S603 - Remove only our generated name
                    [docker, "rm", "-f", name],
                    timeout=15,
                    check=True,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )


def _job_timeout(trial: Experiment, limit: int | None) -> int:
    session = trial.paper
    if limit is not None:
        if session and limit <= session.seconds:
            raise ValueError("Paper window exceeds worker time budget")
        return limit

    # Only a validated observation window can extend the default batch budget.
    return max(900, session.seconds + 120) if session else 900


def _run_paper(
    root: Path,
    queue: Queue,
    heartbeat: Callable[[], str | None],
    timeout: int,
    session: PaperSession,
) -> _Reply:
    feed = root / "feed"
    feed.touch(exist_ok=False)
    feed.chmod(0o644)
    started = time.monotonic_ns()
    attached = None

    with ExitStack() as cleanup:

        def attach() -> None:
            nonlocal attached
            owner = heartbeat()
            if owner is None:
                raise RuntimeError("Lease lost")
            directory = session.directory(queue.path, owner)
            link = directory / f"paper-{uuid.uuid4().hex}.ndjson"
            os.link(feed, link)
            cleanup.callback(link.unlink, missing_ok=True)
            attached = time.monotonic_ns()

        reply = _run(root, queue, heartbeat, timeout, attach=attach)

    if not reply.error:
        if attached is None:
            raise RuntimeError("Paper session did not attach")
        reply.metrics["worker_startup_ms"] = (attached - started) // 1_000_000
        reply.metrics["mode"] = "paper"
        reply.metrics["record_id"] = session.record_id
    return reply


class _WorkerShutdownError(Exception):
    """
    Unwind the child process and feed before releasing a job.
    """


def _execute(
    queue: Queue,
    trial: Experiment,
    parquet: Path,
    timeout: int | None,
    heartbeat: Callable[[], str | None],
) -> _Reply | None:
    owner = heartbeat()
    if owner is None:
        return None

    timeout = _job_timeout(trial, timeout)
    with tempfile.TemporaryDirectory(dir=queue.path.parent) as temp:
        root = Path(temp).resolve() / "input"
        _prepare(root, queue, owner, trial, parquet)

        if not heartbeat():
            return None

        if session := trial.paper:
            session.directory(queue.path, owner)
            reply = _run_paper(root, queue, heartbeat, timeout, session)
        else:
            reply = _run(root, queue, heartbeat, timeout)
        data = trial.data
        if trial.paper is None and trial.script is not None and not reply.error:
            reply.metrics["mode"] = "analysis"
            reply.metrics["execution_valid"] = None
        elif data and data.catalog_revision and not data.moex_calendar and not reply.error:
            verify_published_bars(root / "catalog", data, reply.metrics.get("iterations"))
    return reply


def work_once(
    queue: Queue,
    parquet: Path,
    timeout: int | None = None,
    *,
    stopping: Callable[[], bool] | None = None,
) -> bool:
    """
    Process at most one Python job, discarding output after loss of ownership.
    """
    if stopping and stopping():
        return False
    claimed = queue.claim(native=True)
    if not claimed:
        return False
    job, lease = claimed

    def heartbeat() -> str | None:
        if stopping and stopping():
            raise _WorkerShutdownError
        return queue.heartbeat(job.job_id, lease)

    if not isinstance(job.trial, Experiment) or job.trial.image != queue.native_image:
        raise ValueError("Invalid experiment image")
    try:
        reply = _execute(queue, job.trial, parquet, timeout, heartbeat)
        if reply is None:
            return True
        result = NativeResult(metrics=reply.metrics, error=reply.error)
        queue.finish_native(job.job_id, lease, result, reply.artifacts)
    except _WorkerShutdownError:
        queue.interrupt_native(job.job_id, lease)
    except Exception as e:  # noqa: BLE001 - Fence individual job failures
        error = str(e) if type(e) in (ValueError, RuntimeError, TimeoutError) else type(e).__name__
        queue.finish_native(job.job_id, lease, NativeResult(metrics={}, error=error[:4096]), {})
    return True


def main() -> None:
    """
    Run on a dedicated Docker host with a private immutable local image.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=Path, required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--parquet", type=Path, required=True)
    parser.add_argument("--reference-catalog", type=Path)
    parser.add_argument("--native-image", required=True)
    parser.add_argument("--timeout", type=int, help="Override the job time limit in seconds")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if args.timeout is not None and args.timeout < 1:
        parser.error("Expected positive timeout")

    # PID 1 in the controller must handle Docker's stop signal explicitly.
    # Do not perform I/O or interrupt a database transaction from the handler.
    stopping = False

    def stop(_signum: int, _frame: FrameType | None) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    queue = Queue(
        args.jobs,
        args.dataset,
        native_image=args.native_image,
        reference_catalog=args.reference_catalog,
    )

    while not stopping:
        worked = work_once(queue, args.parquet, args.timeout, stopping=lambda: stopping)
        if args.once or stopping:
            return

        if not worked:
            time.sleep(2)


if __name__ == "__main__":
    main()

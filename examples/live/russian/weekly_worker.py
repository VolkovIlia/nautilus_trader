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
Run approved WeeklyCash jobs against an operator-selected read-only dataset.
"""

import argparse
import hashlib
import json
import multiprocessing
import os
import shutil
import time
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from threading import Thread

from weekly_backtest import run_fold
from weekly_catalog import bar_type

from nautilus_trader.persistence import ParquetDataCatalog


try:
    from nautilus_mcp.jobs import Outcome
    from nautilus_mcp.jobs import Queue
    from nautilus_mcp.jobs import Trial
    from nautilus_mcp.screening import weekly_coverage
except ModuleNotFoundError as e:
    raise SystemExit("Install the optional nautilus-mcp package in python/.venv") from e


def check_data(catalog: Path, trial: Trial, reference: Path | None = None) -> None:
    """
    Reject missing warmup, ambiguous prices and windows without an exit mark.
    """
    data = ParquetDataCatalog(str(catalog))
    other = ParquetDataCatalog(str(reference)) if reference else None
    coverage = weekly_coverage(data, trial, other)
    if coverage.issues:
        raise ValueError(f"Insufficient weekly coverage: {', '.join(coverage.issues)}")


def _inputs(root: Path, instrument: str) -> dict[str, str]:
    files = {}

    for kind, key in [("equity", instrument), ("bars", str(bar_type(instrument)))]:
        directory = root / "data" / kind / key
        if directory.resolve(strict=True) != root.resolve(strict=True) / "data" / kind / key:
            raise ValueError("Unexpected catalog link")

        for path in directory.iterdir():
            if path.is_symlink() or not path.is_file() or path.suffix != ".parquet":
                raise ValueError("Unexpected weekly input")
            with path.open("rb") as stream:
                files[path.relative_to(root).as_posix()] = hashlib.file_digest(
                    stream,
                    "sha256",
                ).hexdigest()
    return files


def _snapshot(source: Path, target: Path, trial: Trial) -> str:
    inputs = _inputs(source, trial.instrument_id)
    for name in inputs:
        path = target / name
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source / name, path)

    if inputs != _inputs(target, trial.instrument_id) or inputs != _inputs(
        source,
        trial.instrument_id,
    ):
        raise ValueError("Weekly inputs changed while copying")
    manifest = json.dumps(inputs, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(manifest.encode()).hexdigest()


def evaluate(
    source: Path,
    directory: Path,
    trial: Trial,
    sender,
    reference: Path | None,
) -> None:
    """
    Run one native fold in a fresh process without accepting code or paths in the trial.
    """
    with sender:
        catalog = directory / "primary"
        digest = _snapshot(source, catalog, trial)
        other = None

        if reference is not None:
            if source.samefile(reference):
                raise ValueError("Expected distinct primary and reference catalogs")
            other = directory / "reference"
            reference_digest = _snapshot(reference, other, trial)
            pair = f"weekly-reference-v1:{digest}:{reference_digest}"
            digest = hashlib.sha256(pair.encode()).hexdigest()
        check_data(catalog, trial, other)
        result = run_fold(
            catalog,
            trial.instrument_id,
            trial.model_dump(mode="json")["signal"],
            trial.fast,
            trial.slow,
            trial.window(),
            Decimal(trial.fee),
        )
        outcome = Outcome.model_validate(result)
        sender.send_bytes(json.dumps([digest, outcome.model_dump()]).encode())


def run_one(queue: Queue, catalog: Path) -> bool:
    """
    Stop a cancelled or timed out child and publish only a current lease's result.
    """
    claimed = queue.claim()
    if not claimed:
        return False
    job, lease = claimed
    context = multiprocessing.get_context("spawn")
    reader, writer = context.Pipe(duplex=False)
    result = None
    digest = None
    with reader, writer, TemporaryDirectory(dir=queue.path.parent) as temp:
        child = context.Process(
            target=evaluate,
            args=(catalog, Path(temp), job.trial, writer, queue.reference_catalog),
        )

        child.start()
        writer.close()
        deadline = time.monotonic() + 180
        try:
            while (
                child.is_alive() and time.monotonic() < deadline and queue.active(job.job_id, lease)
            ):
                child.join(0.25)

            if child.exitcode == 0 and reader.poll():
                digest, payload = json.loads(reader.recv_bytes())
                result = Outcome.model_validate(payload)
        finally:
            if child.is_alive():
                child.terminate()
                child.join(5)
                if child.is_alive():
                    child.kill()
            child.join()
            child.close()
    queue.finish(job.job_id, lease, result, input_sha256=digest)
    return True


def _watch_parent(stop: Event) -> None:
    try:
        os.read(0, 1)
    finally:
        stop.set()


def main() -> None:
    """
    Consume only trials for the configured revision.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jobs", type=Path)
    parser.add_argument("dataset")
    parser.add_argument("catalog", type=Path)
    parser.add_argument("--reference-catalog", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true")
    mode.add_argument("--until-stdin-closes", action="store_true")
    args = parser.parse_args()
    if not args.catalog.is_dir():
        parser.error("Expected a native catalog directory")

    if args.reference_catalog and args.catalog.resolve() == args.reference_catalog.resolve():
        parser.error("Expected distinct primary and reference catalogs")
    queue = Queue(args.jobs, args.dataset, reference_catalog=args.reference_catalog)
    stop = Event()
    if args.until_stdin_closes:
        Thread(target=_watch_parent, args=(stop,), daemon=True).start()

    while not stop.is_set():
        ran = run_one(queue, args.catalog)
        if args.once:
            return

        if not ran:
            stop.wait(1)


if __name__ == "__main__":
    main()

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
import multiprocessing
import time
from decimal import Decimal
from pathlib import Path

from weekly_backtest import run_fold

from nautilus_trader.persistence import ParquetDataCatalog


try:
    from nautilus_mcp.jobs import Outcome
    from nautilus_mcp.jobs import Queue
    from nautilus_mcp.jobs import Trial
    from nautilus_mcp.screening import weekly_coverage
except ModuleNotFoundError as e:
    raise SystemExit("Install the optional nautilus-mcp package in python/.venv") from e


def check_data(catalog: Path, trial: Trial) -> None:
    """
    Reject missing warmup, ambiguous prices and windows without an exit mark.
    """
    data = ParquetDataCatalog(str(catalog))
    coverage = weekly_coverage(data, trial)
    if coverage.issues:
        raise ValueError(f"Insufficient weekly coverage: {', '.join(coverage.issues)}")


def evaluate(catalog: Path, trial: Trial, sender) -> None:
    """
    Run one native fold in a fresh process without accepting code or paths in the trial.
    """
    with sender:
        check_data(catalog, trial)
        result = run_fold(
            catalog,
            trial.instrument_id,
            trial.model_dump(mode="json")["signal"],
            trial.fast,
            trial.slow,
            trial.window(),
            Decimal(trial.fee),
        )
        sender.send_bytes(Outcome.model_validate(result).model_dump_json().encode())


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
    child = context.Process(target=evaluate, args=(catalog, job.trial, writer))
    result = None
    with reader, writer:
        child.start()
        writer.close()
        deadline = time.monotonic() + 180
        try:
            while (
                child.is_alive() and time.monotonic() < deadline and queue.active(job.job_id, lease)
            ):
                child.join(0.25)

            if child.exitcode == 0 and reader.poll():
                result = Outcome.model_validate_json(reader.recv_bytes())
        finally:
            if child.is_alive():
                child.terminate()
                child.join(5)
                if child.is_alive():
                    child.kill()
            child.join()
            child.close()
    queue.finish(job.job_id, lease, result)
    return True


def main() -> None:
    """
    Consume only trials for the configured revision.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jobs", type=Path)
    parser.add_argument("dataset")
    parser.add_argument("catalog", type=Path)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if not args.catalog.is_dir():
        parser.error("Expected a native catalog directory")
    queue = Queue(args.jobs, args.dataset)
    while True:
        ran = run_one(queue, args.catalog)
        if args.once:
            return

        if not ran:
            time.sleep(1)


if __name__ == "__main__":
    main()

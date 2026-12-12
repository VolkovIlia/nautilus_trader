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
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from weekly_backtest import instant
from weekly_backtest import ns
from weekly_backtest import run_fold

from nautilus_trader.model import Equity
from nautilus_trader.persistence import ParquetDataCatalog


try:
    from nautilus_mcp.jobs import Outcome
    from nautilus_mcp.jobs import Queue
    from nautilus_mcp.jobs import Trial
except ModuleNotFoundError as exc:
    raise SystemExit("Install the optional nautilus-mcp package in python/.venv") from exc


def check_data(catalog: Path, trial: Trial) -> None:
    """
    Reject missing warmup, ambiguous prices and windows without an exit mark.
    """
    data = ParquetDataCatalog(str(catalog))
    (instrument,) = data.instruments([trial.instrument_id])

    if (
        not isinstance(instrument, Equity)
        or str(instrument.id) != trial.instrument_id
        or instrument.quote_currency.code != "RUB"
    ):
        raise ValueError("Expected one RUB equity")
    start, end = trial.window()
    first = ns(instant(start))
    exit_time = ns(instant(end, 16))
    series = f"{trial.instrument_id}-1-HOUR-LAST-EXTERNAL"
    bars = data.query_bars([series], ns(instant(start) - timedelta(days=14)), ns(instant(end, 19)))
    previous = 0
    warmup = 0
    active = False

    for bar in bars:
        if str(bar.bar_type) != series or not previous < bar.ts_event <= bar.ts_init:
            raise ValueError("Invalid bar chronology")
        previous = bar.ts_event
        warmup += int(bar.ts_init < first)
        active |= first <= bar.ts_event < exit_time

    if warmup < trial.slow or not active or previous < exit_time:
        raise ValueError("Insufficient warmup or weekly coverage")


def evaluate(catalog: Path, trial: Trial, sender) -> None:
    """
    Run one native fold in a fresh process without accepting code or paths in the trial.
    """
    with sender:
        check_data(catalog, trial)
        result = run_fold(
            catalog,
            trial.instrument_id,
            trial.signal,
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

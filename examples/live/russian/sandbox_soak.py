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
Monitor an isolated flat sandbox account and replay its retained fills.
"""

import argparse
import json
import time
from concurrent.futures import Future
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import psutil
from sandbox_class_live import DATA
from sandbox_class_live import ClassCycle
from sandbox_class_live import audit
from sandbox_class_live import run_live
from sandbox_fund_cycle import journal_cash
from sandbox_fund_cycle import verify_checkpoint
from sandbox_reference_cycle import Sandbox
from sandbox_reference_cycle import load
from sandbox_reference_cycle import save
from sandbox_reference_cycle import snapshot

from nautilus_trader.model import InstrumentStatus


class Observer(ClassCycle):
    """
    Observe quote latency and inspect cash without issuing any orders.
    """

    def bind(self, directory: Path, api: Sandbox, pool: ThreadPoolExecutor) -> None:
        """
        Attach the private evidence directory and a single snapshot worker.
        """
        self.directory = directory
        self.api = api
        self.pool = pool
        self.pending: Future | None = None
        self.quotes = 0
        self.max_delay_ns: int | None = None
        self.next_check = 0.0
        self.started = time.monotonic()
        self.last_activity = self.started
        self.trading_status: str | None = None
        self.is_trading: bool | None = None
        self.process = psutil.Process()

    def on_start(self) -> None:
        """
        Start periodic account checks only after reconciliation.
        """
        if self.phase != "reconcile" or not self.wait_secs or self.quantity():
            self.handle.stop()
            return
        super().on_start()
        self.last_activity = time.monotonic()
        self.subscribe_instrument_status(self.instrument, client_id=DATA)
        self.subscribe_quotes(self.instrument, client_id=DATA)
        self.clock.set_timer("sample-health", timedelta(seconds=30), callback=self.sample)
        self.sample(None)

    def on_stop(self) -> None:
        """
        Detach the price stream.
        """
        self.unsubscribe_quotes(self.instrument, client_id=DATA)
        self.unsubscribe_instrument_status(self.instrument, client_id=DATA)

    def on_instrument_status(self, status: InstrumentStatus) -> None:
        """
        Record the source state while leaving reconnection to the data client.
        """
        if status.instrument_id == self.instrument:
            self.trading_status = status.reason
            self.is_trading = status.is_trading

    def on_quote(self, quote) -> None:
        """
        Measure local receipt delay including clock skew.
        """
        delay = time.time_ns() - quote.ts_event
        self.max_delay_ns = delay if self.max_delay_ns is None else max(self.max_delay_ns, delay)
        self.quotes += 1
        self.last_activity = time.monotonic()

    def sample(self, _) -> None:
        """
        Record process health and offload at most one broker check.
        """
        now = time.monotonic()
        print(
            json.dumps(
                {
                    "sample_ns": time.time_ns(),
                    "uptime_secs": int(now - self.started),
                    "rss_bytes": self.process.memory_info().rss,
                    "quotes": self.quotes,
                    "quote_silence_secs": int(now - self.last_activity),
                    "trading_status": self.trading_status,
                    "is_trading": self.is_trading,
                    "max_delay_ns": self.max_delay_ns,
                },
            ),
            flush=True,
        )
        self.quotes = 0
        self.max_delay_ns = None

        if self.pending is not None:
            if not self.pending.done():
                return

            if self.pending.exception() is not None:
                self.handle.stop()
                return
            self.pending = None

        if now >= self.next_check:
            self.pending = self.pool.submit(self.check, self.capture_state())
            self.next_check = now + 900

    def check(self, native) -> None:
        """
        Verify the broker checkpoint and retain replayable evidence.
        """
        label = f"reconcile-soak-{time.time_ns()}"

        if native is None or Decimal(native["position"]) or native["blocked"]:
            raise RuntimeError("Expected flat native inventory with no blocked funds")
        save(self.directory, f"{label}-native", native)
        start = time.monotonic_ns()
        account = load(self.directory, "account")["accountId"]
        snapshot(self.api, self.directory, account, label)
        audit(self.directory, "reconcile", native, label)
        print(
            json.dumps({"checkpoint": label, "audit_ns": time.monotonic_ns() - start}),
            flush=True,
        )


def main() -> None:
    """
    Observe an existing completed class cycle for seven days by default.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument("--postgres", type=Path, required=True)
    parser.add_argument("--seconds", type=int, default=7 * 86400)
    args = parser.parse_args()
    if args.seconds <= 0:
        parser.error("Expected positive observation time")
    restart = load(args.directory, "restart-native")
    if load(args.directory, "manifest")["family"] == "fund":
        verify_checkpoint(args.directory, "restart", restart)
        if journal_cash(args.directory) != Decimal(restart["cash"]):
            raise RuntimeError("restart cash differs from journaled fund executions")
    else:
        audit(args.directory, "restart", restart)
    with ThreadPoolExecutor(max_workers=1) as pool:
        observer = Observer()
        observer.bind(args.directory, Sandbox(args.token_file), pool)
        final = run_live(
            args.directory,
            args.token_file.read_text(encoding="utf-8").strip(),
            json.loads(args.postgres.read_bytes()),
            "reconcile",
            False,
            args.seconds,
            strategy=observer,
        )

        if observer.pending is not None:
            observer.pending.result()

        if final is None:
            raise RuntimeError("Observation stopped before the final checkpoint")
        observer.check(final)


if __name__ == "__main__":
    main()

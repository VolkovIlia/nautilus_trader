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
Observe and control one paper strategy exclusively on its native node thread.
"""

import time
from datetime import timedelta
from queue import Empty
from queue import SimpleQueue
from typing import TYPE_CHECKING
from typing import Literal

from pydantic import BaseModel

from nautilus_trader.common import DataActor


if TYPE_CHECKING:
    from nautilus_trader.model import InstrumentId
    from nautilus_trader.trading import Strategy


MAX_AGE_NS = 5_000_000_000
Action = Literal["cancel_owned", "stop_strategy"]


Outcome = Literal["stopped", "busy", "inactive", "expired", "cancel_requested", "no_orders"]


class Observation(BaseModel):
    """
    Summarize native cache state and the last action processed on the node thread.
    """

    strategy_id: str
    state: str
    observed_ns: str
    orders_total: int
    orders_open: int
    orders_emulated: int
    orders_inflight: int
    orders_closed: int
    positions_open: int
    positions_closed: int
    processed_ns: str | None
    outcome: Outcome | None


class Mailbox:
    """
    Exchange plain values between the SQLite supervisor and the node thread.
    """

    def __init__(self) -> None:
        """
        Allocate private command and sample queues for this deployment.
        """
        self.commands: SimpleQueue[tuple[Action, int]] = SimpleQueue()
        self.samples: SimpleQueue[Observation] = SimpleQueue()

    def latest(self) -> Observation | None:
        """
        Keep only the most recent observation from this polling interval.
        """
        last = None

        while True:
            try:
                last = self.samples.get_nowait()
            except Empty:
                return last


class PaperActor(DataActor):
    """
    Run bounded cache queries and strategy commands in the native event loop.
    """

    def __init__(self) -> None:
        """
        Bind control state to the lifetime of the actor.
        """
        super().__init__()
        self.mailbox = Mailbox()
        self.target: Strategy
        self.instrument: InstrumentId
        self.processed: str | None = None
        self.outcome: Outcome | None = None

    def on_start(self) -> None:
        """
        Observe even when the strategy itself has stopped.
        """
        self.clock.set_timer("paper-control", timedelta(milliseconds=250), callback=self.poll)

    def on_stop(self) -> None:
        """
        Release the control timer.
        """
        if "paper-control" in self.clock.timer_names():
            self.clock.cancel_timer("paper-control")

    def _sample(self) -> Observation:
        sid = self.target.strategy_id

        return Observation(
            strategy_id=str(sid),
            state=str(self.target.state()).removeprefix("ComponentState."),
            observed_ns=str(time.time_ns()),
            orders_total=self.cache.orders_total_count(strategy_id=sid),
            orders_open=self.cache.orders_open_count(strategy_id=sid),
            orders_emulated=self.cache.orders_emulated_count(strategy_id=sid),
            orders_inflight=self.cache.orders_inflight_count(strategy_id=sid),
            orders_closed=self.cache.orders_closed_count(strategy_id=sid),
            positions_open=self.cache.positions_open_count(strategy_id=sid),
            positions_closed=self.cache.positions_closed_count(strategy_id=sid),
            processed_ns=self.processed,
            outcome=self.outcome,
        )

    def poll(self, _event: object) -> None:
        """
        Recheck native state at dispatch.

        Never infer cancellation from admission.

        """
        sample = self._sample()
        try:
            action, accepted = self.mailbox.commands.get_nowait()
        except Empty:
            self.mailbox.samples.put(sample)
            return
        self.processed = str(accepted)
        # Initialized local orders may not yet be open, in flight or emulated.
        working = sample.orders_total != sample.orders_closed or bool(
            sample.orders_open or sample.orders_emulated or sample.orders_inflight,
        )

        if not 0 <= time.time_ns() - accepted <= MAX_AGE_NS:
            self.outcome = "expired"
        elif not self.target.is_running():
            self.outcome = "inactive"
        elif action == "cancel_owned":
            if working:
                self.target.cancel_all_orders(self.instrument, strategy_only=True)
                self.outcome = "cancel_requested"
            else:
                self.outcome = "no_orders"
        elif (
            action != "stop_strategy"
            or working
            or sample.positions_open
            or self.target.is_exiting()
        ):
            self.outcome = "busy"
        else:
            self.target.stop()
            self.outcome = "stopped" if self.target.is_stopped() else "busy"
        self.mailbox.samples.put(self._sample())

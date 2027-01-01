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
Observe and control one paper strategy exclusively on its native node thread.
"""

import time
import uuid
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from queue import Empty
from queue import SimpleQueue
from threading import Event
from typing import TYPE_CHECKING
from typing import Literal

from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.amendments import Amendment
from nautilus_mcp.amendments import Terms
from nautilus_mcp.amendments import terms
from nautilus_mcp.entries import BuyLimit
from nautilus_mcp.entries import DirectedCash
from nautilus_mcp.entries import EntryWindow
from nautilus_mcp.entries import FuturesCollateral
from nautilus_mcp.exits import ExitTerms
from nautilus_mcp.exits import Protection
from nautilus_mcp.exits import exit_terms
from nautilus_mcp.paper_bonds import BondClose
from nautilus_mcp.paper_bonds import BondCycle
from nautilus_mcp.paper_bonds import BondExit
from nautilus_mcp.paper_bonds import Dated
from nautilus_mcp.paper_bonds import bond_cycle
from nautilus_mcp.paper_futures import DirectedFuture
from nautilus_mcp.paper_limits import MAX_AGE_NS
from nautilus_mcp.paper_limits import matches_exit_lot
from nautilus_trader.common import DataActor
from nautilus_trader.model import Equity
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import TradingState


if TYPE_CHECKING:
    from nautilus_trader.live import LiveNodeHandle
    from nautilus_trader.model import ClientOrderId
    from nautilus_trader.model import InstrumentId
    from nautilus_trader.model import Position
    from nautilus_trader.trading import Strategy


@dataclass(frozen=True)
class ClosePosition:
    """
    Bind an exit to one previously observed incarnation of a paper position.
    """

    version: str
    limit_price: str | None = None
    units: int | None = None


MAX_CANCEL = 32


@dataclass(frozen=True)
class CancelOrders:
    """
    Bind a cancellation to a set of order revisions observed on this node.
    """

    mode: Literal["cancel", "batch_cancel", "cancel_all"]
    versions: tuple[str, ...]

    def matches(self, sample: "Observation") -> bool:
        """
        Reject missing, repeated and changed orders before sending any command.
        """
        selected = set(self.versions)
        if not selected or len(selected) != len(self.versions) or len(selected) > MAX_CANCEL:
            return False
        available = {order.version for order in sample.cancelable}
        if not selected <= available:
            return False

        if self.mode == "cancel_all":
            return (
                len(selected) == sample.orders_open == sample.orders_total - sample.orders_closed
                and not sample.orders_inflight
                and not sample.orders_emulated
            )
        return len(selected) == 1 if self.mode == "cancel" else len(selected) > 1


Action = (
    Literal["cancel_owned", "stop_strategy", "pause", "resume"]
    | BondClose
    | ClosePosition
    | CancelOrders
    | Amendment
    | BuyLimit
    | Protection
)


Outcome = Literal[
    "stopped",
    "busy",
    "inactive",
    "expired",
    "cancel_requested",
    "no_orders",
    "paused",
    "resumed",
    "failed",
    "restricted",
    "changed",
    "no_quote",
    "close_requested",
    "modify_requested",
    "submit_requested",
]


class Exposure(BaseModel):
    """
    Identify a single open paper position without exposing native account IDs.
    """

    version: str
    protection: ExitTerms | None = None
    tick: str | None = None
    lot: str | None = None
    signed_units: str
    updated_ns: str

    def allows_exit(self, units: int | None, *, market: bool = False) -> bool:
        """
        Validate a reduction against the observed absolute position.
        """
        available = Decimal(self.signed_units).copy_abs()
        if market:
            return units is None and (self.lot is None or 0 < Decimal(self.lot) <= available)

        if units is None and self.lot is not None:
            step = Decimal(self.lot)
            return available > 0 and step > 0 and available % step == 0
        return matches_exit_lot(units, self.lot, available)


class RestingOrder(BaseModel):
    """
    Identify a standalone paper order without exposing execution identifiers.
    """

    version: str
    side: str
    order_type: str
    reduce_only: bool | None = None
    price: str | None
    trigger_price: str | None
    remaining_units: str
    updated_ns: str
    amendment: Terms | None = None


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
    entry: EntryWindow | None = None
    futures: FuturesCollateral | None = None
    cancelable: list[RestingOrder] = Field(default_factory=list)
    pause_id: str | None
    bond_exit: BondExit | None = None
    position: Exposure | None
    positions_open: int
    positions_closed: int
    processed_ns: str | None
    outcome: Outcome | None


def amendment_terms(sample: Observation, action: Amendment) -> Terms | None:
    """
    Resolve only standalone orders included in the observed strategy sample.
    """
    return next(
        (row.amendment for row in sample.cancelable if row.version == action.order_version),
        None,
    )


class Mailbox:
    """
    Exchange plain values between the SQLite supervisor and the node thread.
    """

    def __init__(self) -> None:
        """
        Allocate private command and sample queues for this deployment.
        """
        self.restricted = Event()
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
        self.handle: LiveNodeHandle | None = None
        self.stop_at_ns: int | None = None
        self.target: Strategy
        self.instrument: InstrumentId
        self.pause_id: str | None = None
        self._cycle: BondCycle | None = None
        self._bond_version = ""
        self._identity: tuple | None = None
        self._version = ""
        self._orders: dict[tuple, str] = {}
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

    def _position(self) -> "Position | None":
        sid = self.target.strategy_id
        if self.cache.positions_open_count(strategy_id=sid) != 1:
            return None
        positions = self.cache.positions_open(strategy_id=sid, instrument_id=self.instrument)
        if len(positions) != 1:
            return None
        return positions[0]

    def _exposure(self) -> Exposure | None:
        position = self._position()
        if position is None:
            self._identity = None
            return None

        instrument = self.cache.instrument(self.instrument)
        tick = str(instrument.price_increment) if instrument is not None else None
        lot = None

        if (
            isinstance(instrument, (Equity, FuturesContract))
            and str(instrument.id.venue) == "MOEX"
            and instrument.lot_size is not None
        ):
            lot = str(instrument.lot_size)

        identity = (
            tick,
            lot,
            position.id,
            position.account_id,
            position.opening_order_id,
            position.ts_opened,
            position.ts_last,
            position.signed_qty,
        )

        if identity != self._identity:
            self._identity = identity
            self._version = uuid.uuid4().hex

        protection = None

        if isinstance(self.target, DirectedCash) and not self._restricted():
            protection = exit_terms(self.target, position)

        return Exposure(
            protection=protection,
            tick=tick,
            lot=lot,
            version=self._version,
            signed_units=format(position.signed_qty, "f"),
            updated_ns=str(position.ts_last),
        )

    def _resting(self, count: int) -> list[RestingOrder]:
        current = {}
        rows = []
        sid = self.target.strategy_id

        if 0 < count <= MAX_CANCEL:
            instrument = self.cache.instrument(self.instrument)
            for order in self.cache.orders_open(strategy_id=sid, instrument_id=self.instrument):
                if (
                    order.strategy_id != sid
                    or order.instrument_id != self.instrument
                    or not order.is_open
                    or order.is_inflight
                    or order.is_pending_cancel
                    or order.is_pending_update
                    or order.is_emulated
                    or order.order_list_id is not None
                    or order.linked_order_ids
                    or order.parent_order_id is not None
                    or order.exec_algorithm_id is not None
                    or order.exec_spawn_id is not None
                ):
                    continue

                limits = terms(instrument, order)

                identity = (
                    order.client_order_id,
                    limits,
                    order.init_id,
                    order.venue_order_id,
                    order.event_count,
                    order.ts_last,
                    order.status,
                    order.leaves_qty,
                )

                version = self._orders.get(identity) or uuid.uuid4().hex
                current[identity] = version
                price = getattr(order, "price", None)
                trigger = getattr(order, "trigger_price", None)
                rows.append(
                    RestingOrder(
                        amendment=limits,
                        version=version,
                        side=str(order.side),
                        order_type=str(order.order_type),
                        reduce_only=order.is_reduce_only,
                        price=str(price) if price is not None else None,
                        trigger_price=str(trigger) if trigger is not None else None,
                        remaining_units=str(order.leaves_qty),
                        updated_ns=str(order.ts_last),
                    ),
                )
        self._orders = current
        return rows

    def _cancel(self, action: CancelOrders, sample: Observation) -> Outcome:
        if not action.matches(sample):
            return "changed"
        by_version: dict[str, ClientOrderId] = {v: k[0] for k, v in self._orders.items()}
        ids = [by_version[v] for v in action.versions]
        self._orders = {k: v for k, v in self._orders.items() if v not in action.versions}
        if action.mode == "cancel":
            self.target.cancel_order(ids[0])
        elif action.mode == "batch_cancel":
            self.target.cancel_orders(ids)
        else:
            self.target.cancel_all_orders(self.instrument, strategy_only=True)
        return "cancel_requested"

    def _entry(self) -> EntryWindow | None:
        if (
            isinstance(self.target, DirectedCash)
            and self.target.instrument_id == self.instrument
            and not self._restricted()
        ):
            return self.target.entry_window()
        return None

    def _bond_exit(self, dated: list[Dated]) -> BondExit | None:
        cycle = None

        if (
            len(dated) == 1
            and self.stop_at_ns is not None
            and self.handle is not None
            and not self._restricted()
            and self.pause_id is None
            and self.target.is_running()
            and not self.target.is_exiting()
        ):
            cycle = bond_cycle(self.target, self.instrument, dated[0], self.stop_at_ns)
            if cycle and self.clock.timestamp_ns() >= cycle.latest_expiry_ns:
                cycle = None

        if self._cycle != cycle:
            self._cycle = cycle
            self._bond_version = uuid.uuid4().hex if cycle else ""

        if cycle is None:
            return None

        return BondExit(
            version=self._bond_version,
            units=format(cycle.holding[3], "f"),
            lot=cycle.lot,
            clean_percent_tick=cycle.tick,
            latest_expiry_ns=str(cycle.latest_expiry_ns),
            settlement_ns=str(cycle.settlement_ns),
            fee_bound_rub=format(Decimal(cycle.fee_bound_nanos).scaleb(-9), "f"),
            accrued_rub=format(Decimal(cycle.accrued_nanos).scaleb(-9), "f"),
        )

    def _sample(self) -> Observation:
        sid = self.target.strategy_id

        count = self.cache.orders_open_count(strategy_id=sid)
        dated = self.target.portfolio.dated_positions(sid)
        if dated:
            # Market exits cannot cover a dated ledger. Invalidate the previous
            # position handle even if a generic cache position is unchanged.
            self._identity = None

        return Observation(
            strategy_id=str(sid),
            state=str(self.target.state()).removeprefix("ComponentState."),
            observed_ns=str(time.time_ns()),
            orders_total=self.cache.orders_total_count(strategy_id=sid),
            orders_open=count,
            cancelable=self._resting(count),
            bond_exit=self._bond_exit(dated),
            entry=None if dated else self._entry(),
            futures=self.target.collateral() if isinstance(self.target, DirectedFuture) else None,
            orders_emulated=self.cache.orders_emulated_count(strategy_id=sid),
            orders_inflight=self.cache.orders_inflight_count(strategy_id=sid),
            orders_closed=self.cache.orders_closed_count(strategy_id=sid),
            pause_id=self.pause_id,
            position=None if dated else self._exposure(),
            positions_open=self.cache.positions_open_count(strategy_id=sid) + len(dated),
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
        try:
            self.outcome = self._dispatch(action, accepted, sample)
        except (RuntimeError, ValueError, ArithmeticError):
            self.mailbox.restricted.set()
            self.outcome = "failed"
        self.mailbox.samples.put(self._sample())

    def _dispatch(self, action: Action, accepted: int, sample: Observation) -> Outcome:
        if not 0 <= time.time_ns() - accepted <= MAX_AGE_NS:
            return "expired"
        # Initialized local orders may not yet be open, in flight or emulated.
        working = sample.orders_total != sample.orders_closed or bool(
            sample.orders_open or sample.orders_emulated or sample.orders_inflight,
        )

        if self._restricted() and (
            action == "resume"
            or isinstance(action, (BondClose, ClosePosition, Amendment, BuyLimit, Protection))
        ):
            return "restricted"

        if self.target.is_exiting():
            return "busy"

        if self.pause_id:
            return self._while_paused(action, busy=working or bool(sample.positions_open))

        if not self.target.is_running():
            return "inactive"
        return self._running(action, sample, working=working)

    def _restricted(self) -> bool:
        return (
            self.mailbox.restricted.is_set()
            or (self.stop_at_ns is not None and time.time_ns() >= self.stop_at_ns)
            or (
                self.handle is not None
                and (
                    self.handle.is_stopping
                    or not self.handle.is_running
                    or self.handle.trading_state != TradingState.ACTIVE
                )
            )
        )

    def _cancel_owned(self, *, working: bool) -> Outcome:
        if not working:
            return "no_orders"
        self._orders.clear()
        self.target.cancel_all_orders(self.instrument, strategy_only=True)
        return "cancel_requested"

    def _modify(self, action: Amendment, sample: Observation) -> Outcome:
        current = amendment_terms(sample, action)
        if current is None:
            return "changed"
        quantity, price = action.project(current)
        identity = next(
            key for key, version in self._orders.items() if version == action.order_version
        )
        del self._orders[identity]
        self.target.modify_order(identity[0], quantity=quantity, price=price)
        return "modify_requested"

    def _running(self, action: Action, sample: Observation, *, working: bool) -> Outcome:
        if isinstance(action, Amendment):
            return self._modify(action, sample)

        if isinstance(action, CancelOrders):
            return self._cancel(action, sample)

        if action == "cancel_owned":
            return self._cancel_owned(working=working)

        if working:
            return "busy"

        if isinstance(action, BondClose):
            return self._close_bond(action)
        return self._idle(action, sample)

    def _idle(self, action: Action, sample: Observation) -> Outcome:
        if isinstance(action, BuyLimit):
            if (
                not isinstance(self.target, DirectedCash)
                or self.target.instrument_id != self.instrument
            ):
                return "restricted"

            return self.target.enter(action) if sample.entry is not None else "changed"

        if isinstance(action, Protection):
            return self._protect(action) if sample.position is not None else "changed"

        if isinstance(action, ClosePosition):
            if sample.position is None or not sample.position.allows_exit(
                action.units,
                market=action.limit_price is None,
            ):
                return "changed"
            return self._close(action)

        can_stop = action in {"pause", "stop_strategy"} and not sample.positions_open
        return self._stop(action) if can_stop else "busy"

    def _stop(self, action: Action) -> Outcome:
        self.target.stop()
        if not self.target.is_stopped():
            return "busy"
        self.pause_id = uuid.uuid4().hex if action == "pause" else None
        return "paused" if self.pause_id else "stopped"

    def _while_paused(self, action: Action, *, busy: bool) -> Outcome:
        if busy or not self.target.is_stopped():
            return "busy"

        if action == "stop_strategy":
            self.pause_id = None
            return "stopped"

        if action != "resume":
            return "restricted"
        self.pause_id = None
        self.target.resume()
        return "resumed" if self.target.is_running() else "inactive"

    def _protect(self, action: Protection) -> Outcome:
        position = self._position()
        if position is None or self._version != action.position_version:
            return "changed"

        if not isinstance(self.target, DirectedCash):
            return "restricted"
        self._identity = None
        return action.submit(self.target, position)

    def _close_bond(self, action: BondClose) -> Outcome:
        dated = self.target.portfolio.dated_positions(self.target.strategy_id)
        opportunity = self._bond_exit(dated)
        cycle = self._cycle
        if cycle is None or not action.matches(opportunity, self.clock.timestamp_ns()):
            return "changed"
        account, _, position, _ = cycle.holding
        value = Decimal(action.limit_price)
        price = Price.from_decimal_dp(value, cycle.precision)
        if price.as_decimal() != value:
            return "changed"
        self._cycle = None
        self._bond_version = ""
        expiry = int(action.expire_time_ns)
        if action.units is None:
            self.target.close_position_limit(
                account,
                position,
                price,
                TimeInForce.GTD,
                expire_time=expiry,
            )
        else:
            self.target.reduce_position_limit(
                account,
                position,
                Quantity.from_str(str(action.units)),
                price,
                TimeInForce.GTD,
                expire_time=expiry,
            )
        return "close_requested"

    def _close(self, action: ClosePosition) -> Outcome:
        position = self._position()
        if position is None or self._version != action.version:
            return "changed"
        quote = self.cache.quote(self.instrument)

        if (
            quote is None
            or not 0 <= self.clock.timestamp_ns() - quote.ts_event <= MAX_AGE_NS
            or quote.bid_price.as_decimal() <= 0
            or quote.ask_price.as_decimal() < quote.bid_price.as_decimal()
        ):
            return "no_quote"
        # Invalidate the version even if native admission later rejects the order.
        self._identity = None

        if action.limit_price is None:
            self.target.close_position(position, time_in_force=TimeInForce.DAY, reduce_only=True)
        else:
            instrument = self.cache.instrument(self.instrument)
            if instrument is None:
                return "changed"
            value = Decimal(action.limit_price)
            price = Price.from_decimal_dp(value, instrument.price_precision)

            if (
                value <= 0
                or price.as_decimal() != value
                or value % instrument.price_increment.as_decimal()
            ):
                return "changed"

            if action.units is None:
                self.target.close_position_limit(
                    position.account_id,
                    position.id,
                    price,
                    TimeInForce.DAY,
                )
            else:
                self.target.reduce_position_limit(
                    position.account_id,
                    position.id,
                    Quantity.from_str(str(action.units)),
                    price,
                    TimeInForce.DAY,
                )
        return "close_requested"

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
Research example for a long perpetual and a rolling short futures hedge.
"""

from nautilus_trader.common import TimeEvent
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderSide
from nautilus_trader.model import PositionId
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import TimeInForce
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


class SpreadConfig(StrategyConfig):
    """
    Provide known roll boundaries and price limits in native contract units.
    """

    def __init__(
        self,
        *,
        order_id_tag: str,
        perpetual: str,
        chain: list[str],
        boundaries: list[str],
        limits: dict[str, list[str]],
        ttl_ns: str,
        roll_before_days: int | None = None,
        carry_to_end: bool = False,
    ) -> None:
        """
        Check roll ordering and limit coverage.
        """
        super().__init__()
        self.perpetual = InstrumentId.from_str(perpetual)
        self.chain = [InstrumentId.from_str(key) for key in chain]
        self.times = list(map(int, boundaries))
        self.ttl = int(ttl_ns)

        if type(carry_to_end) is not bool:
            raise ValueError("Expected boolean carry_to_end")
        self.carry_to_end = carry_to_end
        self.roll_before_days = roll_before_days
        if roll_before_days is not None and (
            type(roll_before_days) is not int or roll_before_days <= 0
        ):
            raise ValueError("Expected positive calendar days before expiry")

        if (
            self.order_id_tag != order_id_tag
            or not chain
            or len({perpetual, *chain}) != 1 + len(chain)
            or len(self.times) != (len(chain) + 1 if roll_before_days is None else 2)
            or self.ttl <= 0
            or any(t + self.ttl >= u for t, u in zip(self.times, self.times[1:], strict=False))
            or set(limits) != {perpetual, *chain}
        ):
            raise ValueError("Invalid spread schedule")
        self.limits = {
            InstrumentId.from_str(key): (Price.from_str(bid), Price.from_str(ask))
            for key, (bid, ask) in limits.items()
        }


class CalendarSpread(Strategy):
    """
    Roll one contract at a time after the preceding leg actually fills.
    """

    def __init__(self, config: SpreadConfig) -> None:
        """
        Start with no pending leg.
        """
        super().__init__(config)
        self.plan = config
        self.pending = None
        self.next_leg = None

    def on_start(self) -> None:
        """
        Schedule entry, rolls and exit from the supplied ex-ante calendar.
        """
        cfg = self.plan
        self.times = cfg.times.copy()
        if cfg.roll_before_days is not None:
            contracts = [self.cache.instrument(key) for key in cfg.chain]
            expiries = [
                contract.expiration_ns
                for contract in contracts
                if isinstance(contract, FuturesContract)
            ]

            if len(expiries) != len(contracts) or sorted(set(expiries)) != expiries:
                raise ValueError("Expected an increasing chain of listed futures")
            offset = cfg.roll_before_days * 86400 * 10**9
            self.times[1:1] = [at - offset for at in expiries[:-1]]
            if self.times[-1] + cfg.ttl >= expiries[-1] or any(
                t + cfg.ttl >= u for t, u in zip(self.times, self.times[1:], strict=False)
            ):
                raise ValueError("Roll outside strategy window")

        alerts = self.times[:-1] if cfg.carry_to_end else self.times
        for index, at in enumerate(alerts):
            self.clock.set_time_alert_ns(str(index), at)

    def on_time_event(self, event: TimeEvent) -> None:
        """
        Submit a close first at each roll and check both exposures.
        """
        index = int(event.name)
        cfg = self.plan

        if self.pending is not None:
            raise RuntimeError("Prior spread leg did not fill")
        previous = cfg.chain[index - 1] if index else None
        for instrument in [cfg.perpetual, *cfg.chain]:
            expected = (
                1 if index and instrument == cfg.perpetual else -1 if instrument == previous else 0
            )

            if self.portfolio.net_position(instrument) != expected:
                raise RuntimeError("Unexpected spread exposure")
        self.next_leg = cfg.chain[index] if index < len(cfg.chain) else cfg.perpetual
        self._place(previous or cfg.perpetual, OrderSide.BUY, self.times[index] + cfg.ttl)

    def _place(self, instrument: InstrumentId, side: OrderSide, expires: int) -> None:
        bid, ask = self.plan.limits[instrument]
        order = self.order_factory.limit(
            instrument,
            side,
            Quantity.from_int(1),
            ask if side == OrderSide.BUY else bid,
            time_in_force=TimeInForce.GTD,
            expire_time=expires,
        )
        self.pending = (order.client_order_id, expires)
        self.submit_order(order, position_id=PositionId(f"LEG-{instrument.symbol}"))

    def on_order_filled(self, event: OrderFilled) -> None:
        """
        Submit the second leg only after the first contract has filled.
        """
        if self.pending is None or self.pending[0] != event.client_order_id:
            return
        _, expires = self.pending
        self.pending = None

        if self.next_leg is not None:
            following = self.next_leg
            self.next_leg = None
            self._place(following, OrderSide.SELL, expires)

    def on_stop(self) -> None:
        """
        Reject an incomplete example run rather than assume missing fills.
        """
        if self.pending is not None:
            raise RuntimeError("Unfilled spread leg at shutdown")
        cfg = self.plan
        if cfg.carry_to_end:
            for instrument in [cfg.perpetual, *cfg.chain]:
                expected = (
                    1 if instrument == cfg.perpetual else -1 if instrument == cfg.chain[-1] else 0
                )

                if self.portfolio.net_position(instrument) != expected:
                    raise RuntimeError("Unexpected final spread exposure")
        elif not self.portfolio.is_completely_net_flat():
            raise RuntimeError("Spread did not close")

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
Exercise native market order slicing with a fixed synthetic MOEX quote.
"""

import asyncio
import traceback
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Literal
from typing import Self

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field
from pydantic import model_validator

from nautilus_mcp.previews import Limit
from nautilus_mcp.previews import Side
from nautilus_mcp.snapshots import READ
from nautilus_mcp.snapshots import Uid
from nautilus_mcp.snapshots import _resolve
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.common import TimeEvent
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.model import AccountType
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import ExecAlgorithmId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderSide
from nautilus_trader.model import OrderStatus
from nautilus_trader.model import PositionSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import Symbol
from nautilus_trader.trading import ExecutionAlgorithmConfig
from nautilus_trader.trading import SplitAlgorithm
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig
from nautilus_trader.trading import TwapAlgorithm


if TYPE_CHECKING:
    from nautilus_mcp.server import Catalog
    from nautilus_mcp.server import Reference


MAX_LOT_SIZE = 100_000
MAX_NOTIONAL_RUB = 100_000_000
SECOND = 1_000_000_000
START = 2_500_000_000
Lots = Annotated[int, Field(strict=True, ge=1, le=64)]


class Simulation(BaseModel, strict=True, extra="forbid"):
    """
    Choose one native execution algorithm and a fixed synthetic RUB quote.
    """

    uid: Uid
    algorithm: Literal["SPLIT", "TWAP"]
    side: Side
    lots: Lots
    bid: Limit
    ask: Limit
    interval_seconds: int = Field(ge=1, le=60)
    max_child_lots: Lots | None = None
    horizon_seconds: int | None = Field(default=None, ge=1, le=3600)

    @model_validator(mode="after")
    def check_request(self) -> Self:
        """
        Require exactly the parameters understood by the chosen algorithm.
        """
        if not 0 < Decimal(self.bid) < Decimal(self.ask):
            raise ValueError("Expected a positive, uncrossed quote")

        if self.algorithm == "SPLIT":
            if self.max_child_lots is None or self.horizon_seconds is not None:
                raise ValueError("SPLIT requires max_child_lots and no horizon_seconds")
        elif (
            self.max_child_lots is not None
            or self.horizon_seconds is None
            or self.horizon_seconds < self.interval_seconds
        ):
            raise ValueError("TWAP requires a horizon of at least one interval and no child cap")
        return self


class Slice(BaseModel):
    """
    Report the actual simulated fill time relative to the parent submission.
    """

    elapsed_ns: str
    lots: int
    units: int
    price_rub: str


class Result(BaseModel):
    """
    Keep synthetic fills separate from any broker or paper account.
    """

    order: Simulation
    instrument_id: str
    lot_size: int
    tick_rub: str
    starting_units: int
    ending_units: int
    fills: list[Slice]
    synthetic_quote: Literal[True] = True
    fee_rub: Literal["0"] = "0"
    broker_submitted: Literal[False] = False


def _listing(
    row: "Reference",
    lots: int,
    bid: str,
    ask: str,
    *,
    allow_fund: bool = False,
) -> tuple[Equity, int, Price, Price]:
    if (
        (row.family != "Shares" and not (allow_fund and row.family == "Etfs"))
        or not row.specification
        or (row.specification.currency or "").upper() != "RUB"
        or not row.exact_native_grid
        or not row.ticker
        or not row.board
        or row.native_id != f"{row.ticker}-{row.board}.MOEX"
        or not row.broker_tick
        or not row.broker_lot
        or not 1 <= row.broker_lot <= MAX_LOT_SIZE
    ):
        raise ValueError("Expected a supported RUB instrument with an exact MOEX grid")

    tick = Price.from_str(row.broker_tick)
    increment = tick.as_decimal()
    if increment <= 0 or increment != Decimal(row.broker_tick):
        raise ValueError("Invalid tick")
    best_bid, best_ask = Decimal(bid), Decimal(ask)
    units = row.broker_lot * lots

    if (
        not 0 < best_bid < best_ask
        or best_bid % increment
        or best_ask % increment
        or units <= 0
        or best_ask * units > MAX_NOTIONAL_RUB
    ):
        raise ValueError("Invalid grid or oversized simulation")

    listing = Equity(
        instrument_id=InstrumentId.from_str(row.native_id),
        raw_symbol=Symbol(row.ticker),
        currency=Currency.from_str("RUB"),
        price_precision=tick.precision,
        price_increment=tick,
        lot_size=Quantity.from_int(row.broker_lot),
        ts_event=0,
        ts_init=0,
    )

    return (
        listing,
        row.broker_lot,
        Price.from_str(f"{best_bid:.{tick.precision}f}"),
        Price.from_str(f"{best_ask:.{tick.precision}f}"),
    )


def _run(row: "Reference", order: Simulation) -> Result:
    equity, lot, bid, ask = _listing(row, order.lots, order.bid, order.ask)
    algorithm_id = ExecAlgorithmId(order.algorithm)
    side = OrderSide.BUY if order.side == "BUY" else OrderSide.SELL
    size = Quantity.from_int(lot * order.lots)
    interval = order.interval_seconds
    if order.max_child_lots is not None:
        algorithm = SplitAlgorithm

        params = {
            "max_child_qty": str(order.max_child_lots * lot),
            "min_interval_secs": str(interval),
        }
    else:
        algorithm = TwapAlgorithm
        params = {"horizon_secs": str(order.horizon_seconds), "interval_secs": str(interval)}

    class Replay(Strategy):
        def on_start(self) -> None:
            if side == OrderSide.SELL:
                self.clock.set_time_alert_ns("inventory", START - SECOND)
            self.clock.set_time_alert_ns("parent", START)

        def on_time_event(self, event: TimeEvent) -> None:
            if event.name == "inventory":
                self.submit_order(self.order_factory.market(equity.id, OrderSide.BUY, size))
            elif event.name == "parent":
                parent = self.order_factory.market(
                    equity.id,
                    side,
                    size,
                    exec_algorithm_id=algorithm_id,
                    exec_algorithm_params=params,
                )
                self.submit_order(parent)

    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money.from_str("200000000 RUB")],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        engine.add_exec_algorithm(
            algorithm(ExecutionAlgorithmConfig(exec_algorithm_id=algorithm_id)),
        )
        engine.add_strategy(Replay(StrategyConfig()))
        # Neither algorithm can emit more fills than there are whole lots.
        times = [SECOND, 2 * SECOND]
        times.extend((3 + step * interval) * SECOND for step in range(order.lots + 1))
        engine.add_data([QuoteTick(equity.id, bid, ask, size, size, t, t) for t in times])
        engine.run()
        return _result(engine, order, equity, lot, ask if side == OrderSide.BUY else bid)
    finally:
        engine.dispose()


def _result(
    engine: BacktestEngine,
    order: Simulation,
    equity: Equity,
    lot: int,
    expected: Price,
) -> Result:
    orders = engine.cache.orders()
    if any(o.status != OrderStatus.FILLED or o.instrument_id != equity.id for o in orders):
        raise ValueError("Incomplete simulation")

    sliced = [o for o in orders if o.exec_spawn_id is not None]
    initial = [o for o in orders if o.exec_spawn_id is None]
    if order.side == "SELL":
        (seed,) = initial
        if seed.side != OrderSide.BUY or seed.filled_qty.as_decimal() != order.lots * lot:
            raise ValueError("Incomplete simulated inventory")
    elif initial:
        raise ValueError("Unexpected simulated inventory")

    (parent,) = {o.exec_spawn_id for o in sliced}
    if not any(o.client_order_id == parent for o in sliced):
        raise ValueError("Missing simulated parent")

    fills = []

    for child in sorted(sliced, key=lambda o: o.ts_last):
        (event,) = (e for e in child.events() if isinstance(e, OrderFilled))
        units = int(event.last_qty.as_decimal())

        if (
            units <= 0
            or event.last_qty.as_decimal() != units
            or units % lot
            or event.order_side.name != order.side
            or event.last_px != expected
            or event.ts_event < START
            or (order.max_child_lots is not None and units > order.max_child_lots * lot)
        ):
            raise ValueError("Unexpected algorithm fill")

        fills.append(
            Slice(
                elapsed_ns=str(event.ts_event - START),
                lots=units // lot,
                units=units,
                price_rub=str(event.last_px),
            ),
        )

    positions = engine.cache.positions_open()
    total = lot * order.lots
    ending = total if order.side == "BUY" else 0
    if sum(f.units for f in fills) != total or len(positions) != int(ending > 0):
        raise ValueError("Simulated quantity mismatch")

    if positions and (
        positions[0].side != PositionSide.LONG or positions[0].quantity.as_decimal() != ending
    ):
        raise ValueError("Simulated position mismatch")

    return Result(
        order=order,
        instrument_id=str(equity.id),
        lot_size=lot,
        tick_rub=str(equity.price_increment),
        starting_units=total - ending,
        ending_units=ending,
        fills=fills,
    )


def _guarded[T](run: Callable[[], T]) -> T | None:
    try:
        return run()
    except (ArithmeticError, KeyError, OSError, TypeError, RuntimeError, ValueError) as e:
        # A traceback can keep the thread-affine engine alive past dispose().
        if e.__traceback__ is not None:
            traceback.clear_frames(e.__traceback__)
            e.__traceback__ = None
        return None


async def _simulate[T](active: asyncio.Lock, run: Callable[[], T]) -> T:
    if active.locked():
        raise ValueError("Simulation in progress")

    async with active:
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = await asyncio.get_running_loop().run_in_executor(pool, _guarded, run)

    if result is None:
        raise ValueError("Invalid or incomplete simulation")
    return result


def register_algorithm(server: FastMCP, catalog: "Catalog") -> None:
    """
    Register a read-only simulation isolated from broker and strategy credentials.
    """
    active = asyncio.Lock()

    @server.tool(name="orders.algorithm", annotations=READ)
    async def simulate(order: Simulation) -> Result:
        """
        Simulate native SPLIT or TWAP market orders on a synthetic fixed quote.

        Use a unique RUB MOEX share UID and 1-64 lots. SPLIT requires max_child_lots,
        TWAP requires horizon_seconds. Both take interval_seconds, bid and ask. SELL
        starts with a simulated purchase of the same size, excluded from fills. This
        zero-fee backtest does not check broker availability or submit orders.

        """
        row = _resolve(catalog, order.uid)
        return await _simulate(active, lambda: _run(row, order))

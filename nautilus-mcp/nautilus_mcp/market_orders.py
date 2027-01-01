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
Rehearse fully simulated MOEX share market orders and round trips.
"""

import asyncio
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.algorithm import MAX_NOTIONAL_RUB
from nautilus_mcp.algorithm import Lots
from nautilus_mcp.algorithm import _listing
from nautilus_mcp.algorithm import _simulate
from nautilus_mcp.history import READ
from nautilus_mcp.previews import Limit
from nautilus_mcp.previews import Side
from nautilus_mcp.snapshots import Uid
from nautilus_mcp.snapshots import _resolve
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.execution import FixedFeeModel
from nautilus_trader.model import AccountType
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderSide
from nautilus_trader.model import OrderStatus
from nautilus_trader.model import OrderType
from nautilus_trader.model import PositionSide
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TradingState
from nautilus_trader.risk import RiskEngineConfig
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


if TYPE_CHECKING:
    from nautilus_mcp.server import Catalog
    from nautilus_mcp.server import Reference


class _Quote(BaseModel, strict=True, extra="forbid"):
    uid: Uid
    lots: Lots
    bid: Limit
    ask: Limit
    commission_rub: str = Field(default="0", pattern=r"^(?:0|[1-9][0-9]{0,3})(?:\.[0-9]{1,2})?$")


class MarketOrder(_Quote):
    """
    Choose the direction of a single market order against a synthetic quote.
    """

    side: Side


class RoundTrip(_Quote):
    """
    Supply both sides of the simulated book at entry and exit.
    """

    exit_bid: Limit
    exit_ask: Limit


class Fill(BaseModel):
    """
    Report each native fill and its effect on the simulated portfolio.
    """

    role: Literal["seed", "entry", "exit"]
    side: Side
    units: int
    price_rub: str
    commission_rub: str
    reduce_only: bool
    net_units: int
    realized_pnl_rub: str


class Simulation(BaseModel):
    """
    Keep synthetic fills separate from broker evidence.
    """

    environment: Literal["backtest"] = "backtest"
    synthetic_quotes: Literal[True] = True
    broker_submitted: Literal[False] = False
    account_type: Literal["CASH", "MARGIN"]
    uid: str
    instrument_id: str
    lot_size: int
    lots: int
    fills: list[Fill]
    final_net_units: int
    realized_pnl_rub: str


def _fill(
    engine: BacktestEngine,
    quote: QuoteTick,
    side: OrderSide,
    role: Literal["seed", "entry", "exit"],
    fee: Money,
) -> Fill:
    key = quote.instrument_id
    closing = role == "exit"
    units = int(quote.ask_size.as_decimal())
    expected_net = 0 if closing else units if side == OrderSide.BUY else -units
    orders = sorted(engine.cache.orders(), key=lambda o: o.ts_last)
    if len(orders) != (2 if closing else 1):
        raise ValueError("Unexpected order count")
    order = orders[-1]
    (event,) = (e for e in order.events() if isinstance(e, OrderFilled))
    expected_price = quote.ask_price if side == OrderSide.BUY else quote.bid_price

    if (
        order.status != OrderStatus.FILLED
        or order.order_type != OrderType.MARKET
        or order.is_reduce_only != closing
        or event.instrument_id != key
        or event.ts_event != quote.ts_event
        or event.order_side != side
        or event.last_px != expected_price
        or event.last_qty != quote.ask_size
        or event.commission != fee
    ):
        raise ValueError("Unexpected simulated fill")

    (position,) = engine.cache.positions()
    pnl = engine.portfolio.realized_pnl(key)
    net = engine.portfolio.net_position(key)

    if (
        pnl is None
        or pnl.currency != Currency.from_str("RUB")
        or position.realized_pnl != pnl
        or net != expected_net
        or position.instrument_id != key
        or position.quantity.as_decimal() != abs(net)
        or (position.side == PositionSide.FLAT) != closing
        or (position.side == PositionSide.LONG) != (net > 0)
    ):
        raise ValueError("Inconsistent simulated position")

    return Fill(
        role=role,
        side="BUY" if side == OrderSide.BUY else "SELL",
        units=units,
        price_rub=str(event.last_px),
        commission_rub=str(fee.as_decimal()),
        reduce_only=closing,
        net_units=int(net),
        realized_pnl_rub=str(pnl.as_decimal()),
    )


def _execute(
    equity: Equity,
    quotes: list[QuoteTick],
    order: MarketOrder | RoundTrip,
    *,
    short: bool,
) -> list[Fill]:
    entry = OrderSide.SELL if short else OrderSide.BUY
    exit_side = OrderSide.BUY if short else OrderSide.SELL
    seed = isinstance(order, MarketOrder) and order.side == "SELL"
    fee = Money.from_str(f"{order.commission_rub} RUB")
    rub = Currency.from_str("RUB")
    starting = Money.from_str("200000000 RUB")

    class Trade(Strategy):
        def on_start(self) -> None:
            self.subscribe_quotes(equity.id)

        def on_quote(self, quote: QuoteTick) -> None:
            opening = quote.ts_event == quotes[0].ts_event
            target = None

            if not opening:
                (position,) = self.cache.positions_open(instrument_id=equity.id)
                target = position.id
            market = self.order_factory.market(
                equity.id,
                entry if opening else exit_side,
                quote.ask_size,
                reduce_only=not opening,
            )
            self.submit_order(market, position_id=target)

    risk = RiskEngineConfig(
        bypass=False,
        max_order_submit_rate="2/00:01:00",
        max_notional_per_order={str(equity.id): Decimal(MAX_NOTIONAL_RUB)},
    )

    config = BacktestEngineConfig(bypass_logging=True, run_analysis=False, risk_engine=risk)
    engine = BacktestEngine(config)
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN if short else AccountType.CASH,
            default_leverage=Decimal(1),
            base_currency=rub,
            starting_balances=[starting],
            fee_model=FixedFeeModel(fee),
        )
        engine.add_instrument(equity)
        engine.add_strategy(Trade(StrategyConfig()))
        fills = []

        for step, quote in enumerate(quotes):
            if step:
                engine.set_trading_state(TradingState.REDUCING)
            engine.add_data([quote])
            engine.run(streaming=step + 1 < len(quotes))
            engine.clear_data()
            fills.append(
                _fill(
                    engine,
                    quote,
                    exit_side if step else entry,
                    "exit" if step else "seed" if seed else "entry",
                    fee,
                ),
            )

        if fills[-1].reduce_only:
            account = engine.portfolio.account(equity.id.venue)
            balance = account.balance_total(rub) if account else None

            if (
                balance is None
                or balance.as_decimal() - starting.as_decimal()
                != Decimal(fills[-1].realized_pnl_rub)
                or not engine.portfolio.is_completely_net_flat()
            ):
                raise ValueError("Inconsistent closing balance")
        return fills
    finally:
        engine.dispose()


def _run(row: "Reference", order: MarketOrder | RoundTrip, *, short: bool) -> Simulation:
    equity, lot, bid, ask = _listing(row, order.lots, order.bid, order.ask, allow_fund=not short)
    size = Quantity.from_int(lot * order.lots)
    quotes = [QuoteTick(equity.id, bid, ask, size, size, 1000, 1000)]

    if isinstance(order, RoundTrip):
        _, _, bid, ask = _listing(
            row,
            order.lots,
            order.exit_bid,
            order.exit_ask,
            allow_fund=not short,
        )

    if isinstance(order, RoundTrip) or order.side == "SELL":
        quotes.append(QuoteTick(equity.id, bid, ask, size, size, 2000, 2000))

    fills = _execute(equity, quotes, order, short=short)

    return Simulation(
        uid=order.uid,
        instrument_id=str(equity.id),
        lot_size=lot,
        lots=order.lots,
        account_type="MARGIN" if short else "CASH",
        fills=fills,
        final_net_units=fills[-1].net_units,
        realized_pnl_rub=fills[-1].realized_pnl_rub,
    )


def register_market_orders(server: FastMCP, catalog: "Catalog") -> None:
    """
    Register synthetic market fills and round trips without broker or paper access.
    """
    active = asyncio.Lock()

    async def simulate(order: MarketOrder | RoundTrip, *, short: bool = False) -> Simulation:
        row = _resolve(catalog, order.uid)

        return await _simulate(active, lambda: _run(row, order, short=short))

    @server.tool(name="orders.market", annotations=READ)
    async def market(order: MarketOrder) -> Simulation:
        """
        Backtest one synthetic market BUY or covered SELL on a RUB MOEX share or fund.

        Supply 1-64 lots, bid, ask and optional fixed RUB commission per fill. SELL
        first buys matching synthetic inventory. No broker receives an order.

        """
        return await simulate(order)

    @server.tool(name="positions.long", annotations=READ)
    async def long(order: RoundTrip) -> Simulation:
        """
        Backtest a market buy and reduce-only sale of a RUB MOEX share or fund.

        Supply 1-64 lots and synthetic entry and exit quotes. Optional commission_rub
        applies per fill. No broker receives an order.

        """
        return await simulate(order)

    @server.tool(name="positions.short", annotations=READ)
    async def short(order: RoundTrip) -> Simulation:
        """
        Backtest a synthetic short and reduce-only cover with simulated 1x margin.

        Supply a RUB MOEX share UID, 1-64 lots and two synthetic quotes. Optional
        commission_rub applies per fill. This never borrows or sells at a broker.

        """
        return await simulate(order, short=True)

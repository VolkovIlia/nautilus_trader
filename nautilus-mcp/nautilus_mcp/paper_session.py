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
Run an isolated Python strategy on live exchange quotes with simulated orders.
"""

from __future__ import annotations

import asyncio
import json
import time
from contextlib import ExitStack
from pathlib import Path
from typing import TYPE_CHECKING
from typing import BinaryIO

from nautilus_mcp.native_run import RunSettings
from nautilus_mcp.native_run import _prepare
from nautilus_mcp.paper_limits import MAX_AGE_NS
from nautilus_mcp.paper_limits import PAPER_FEE
from nautilus_trader.adapters.sandbox import SandboxExecutionClientConfig
from nautilus_trader.adapters.sandbox import SandboxExecutionClientFactory
from nautilus_trader.common import Environment
from nautilus_trader.config import DataClientConfig
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.live import LiveNode
from nautilus_trader.live import LiveRiskEngineConfig
from nautilus_trader.live.clients import DataClientFactory
from nautilus_trader.live.clients import MarketDataClient
from nautilus_trader.model import AccountId
from nautilus_trader.model import AccountType
from nautilus_trader.model import BookType
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TraderId
from nautilus_trader.model import Venue


if TYPE_CHECKING:
    from nautilus_trader.common import Clock
    from nautilus_trader.live import ClientCache
    from nautilus_trader.live import SubscribeInstrumentStatus
    from nautilus_trader.live import SubscribeQuotes
    from nautilus_trader.live import UnsubscribeInstrumentStatus
    from nautilus_trader.live import UnsubscribeQuotes

_HEARTBEAT_TIMEOUT = 5
_FRAME_LIMIT = 1048576


class _Config(DataClientConfig):
    def __init__(self, *, listings: list, **_kwargs: object) -> None:
        self.listings = listings


class _Client(MarketDataClient):
    def consume(self, feed: BinaryIO, last: float) -> float:
        """
        Forward statuses and fresh subscribed L1 events in recording order.
        """
        for _ in range(256):
            frame = _read(feed)
            if frame is None:
                break

            if "beat" in frame:
                if 0 <= time.time_ns() - frame["beat"] <= MAX_AGE_NS:
                    last = time.monotonic()
            elif "status" in frame:
                self._handle_data(InstrumentStatus.from_dict(frame["status"]))
            elif "quote" in frame:
                quote = QuoteTick.from_dict(frame["quote"])
                key = quote.instrument_id
                if key not in self.keys or not 0 <= time.time_ns() - quote.ts_event <= MAX_AGE_NS:
                    self.skipped += 1
                    continue
                self._handle_data(quote)
                self.counts[str(key)] = self.counts.get(str(key), 0) + 1
            else:
                raise ValueError("Recording ended before the paper session")
        return last

    async def _connect(self) -> None:
        for listing in self.config.listings:
            self._handle_instrument(listing)

    async def _disconnect(self) -> None:
        pass

    async def _subscribe_quotes(self, command: SubscribeQuotes) -> None:
        self.keys.update(command.instrument_ids)

    async def _unsubscribe_quotes(self, command: UnsubscribeQuotes) -> None:
        self.keys.difference_update(command.instrument_ids)

    async def _subscribe_instrument_status(self, command: SubscribeInstrumentStatus) -> None:
        # The risk engine always receives every status for this panel.
        pass

    async def _unsubscribe_instrument_status(self, command: UnsubscribeInstrumentStatus) -> None:
        pass


class _Factory(DataClientFactory):
    client = None

    @staticmethod
    def create(*, name: str, config: _Config, cache: ClientCache, clock: Clock) -> _Client:
        """
        Bind the feed to the running node's data engine.
        """
        client = _Client(name=name, config=config, cache=cache, clock=clock, venue=Venue("MOEX"))
        client.keys = set()
        client.counts = {}
        client.skipped = 0
        _Factory.client = client
        return client


def _node(listings: list, cash: str) -> LiveNode:
    execution = SandboxExecutionClientConfig(
        venue=Venue("MOEX"),
        account_id=AccountId("MOEX-001"),
        starting_balances=[Money.from_str(f"{cash} RUB")],
        base_currency=Currency.from_str("RUB"),
        oms_type=OmsType.NETTING,
        account_type=AccountType.CASH,
        book_type=BookType.L1_MBP,
        fee_model=MakerTakerFeeModel(maker_rate=PAPER_FEE, taker_rate=PAPER_FEE),
        support_gtd_orders=True,
        bar_execution=False,
        trade_execution=False,
        liquidity_consumption=True,
    )

    risk = LiveRiskEngineConfig(
        bypass=False,
        max_market_price_age_ns=MAX_AGE_NS,
        max_order_submit_rate="6/00:01:00",
        max_order_modify_rate="6/00:01:00",
        max_notional_per_order={str(item.id): cash for item in listings},
    )

    return (
        LiveNode.builder("MOEX-PAPER", TraderId("PAPER-001"), Environment.SANDBOX)
        .with_reconciliation(reconciliation=False)
        .with_delay_post_stop_secs(1)
        .with_risk_engine_config(risk)
        .add_data_client("MOEX", _Factory, _Config(listings=listings))
        .add_simulated_exec_client("MOEX", SandboxExecutionClientFactory(), execution)
        .build()
    )


def _read(feed: BinaryIO) -> dict | None:
    pos = feed.tell()
    line = feed.readline(_FRAME_LIMIT)
    if not line.endswith(b"\n"):
        if len(line) >= _FRAME_LIMIT:
            raise ValueError("Oversized paper frame")
        feed.seek(pos)
        return None
    return json.loads(line)


async def _pump(node: LiveNode, feed: BinaryIO, seconds: int, errors: list) -> dict:
    handle = node.handle()
    task = asyncio.create_task(node.run_async())
    began = time.monotonic()
    deadline = began + seconds
    last = began
    client = None
    try:
        while not task.done() and time.monotonic() < deadline:
            if errors:
                raise errors[0]

            if time.monotonic() - last > _HEARTBEAT_TIMEOUT:
                raise ValueError("Exchange recorder heartbeat lost")
            client = _Factory.client
            if client and client.is_connected:
                last = client.consume(feed, last)
            await asyncio.wait([task], timeout=0.01)
    finally:
        handle.stop()
        await task

    if errors:
        raise errors[0]

    if client is None:
        raise ValueError("No paper feed")
    counts = client.counts
    skipped = client.skipped
    events = [event.to_dict() for order in node.cache.orders() for event in order.events()]
    events.sort(key=lambda e: e["ts_init"])
    fills = [e for e in events if e["type"] == "OrderFilled"]
    denied = [e for e in events if e["type"] == "OrderDenied"]
    rejected = [e for e in events if e["type"] == "OrderRejected"]

    return {
        "metrics": {
            "mode": "paper",
            "source": "tbank_exchange_stream",
            "quotes": counts,
            "skipped_quotes": skipped,
            "orders": len(node.cache.orders()),
            "fills": len(fills),
            "denied_orders": len(denied),
            "rejected_orders": len(rejected),
            "denial_reasons": [e["reason"] for e in denied],
            "execution_valid": bool(counts) and not denied and not rejected,
        },
        "artifacts": {"order_events": events, "fills": fills},
    }


def execute_paper(path: Path, projects: list[dict], session: dict) -> dict:
    """
    Consume a bounded one-way feed inside the networkless research container.
    """
    with path.open("rb") as feed, ExitStack() as stack:
        deadline = time.monotonic() + 8
        while (header := _read(feed)) is None:
            if time.monotonic() > deadline:
                raise ValueError("Recording unavailable")
            time.sleep(0.05)
        listings = [Equity.from_dict(item) for item in header["listings"]]
        errors = []
        strategies = _prepare(projects, RunSettings(), stack, errors)
        _Factory.client = None
        node = _node(listings, session["cash_rub"])
        try:
            for strategy in strategies:
                node.add_strategy_from_config(strategy)
            return asyncio.run(_pump(node, feed, session["seconds"], errors))
        finally:
            node.dispose()
            _Factory.client = None


def analyze(_catalog: object, data: dict) -> dict:
    """
    Run the pinned forward session through the native child's analysis protocol.
    """
    return execute_paper(Path(__file__).with_name("feed"), data["projects"], data["paper"])

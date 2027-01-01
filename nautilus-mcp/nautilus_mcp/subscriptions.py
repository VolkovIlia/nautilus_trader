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
Collect a bounded sample through a data-only sandbox LiveNode.
"""

import asyncio
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field
from pydantic import SecretStr

from nautilus_mcp.history import Candle
from nautilus_mcp.history import Quote
from nautilus_mcp.history import Trade
from nautilus_mcp.market import SECOND
from nautilus_mcp.market import _MarketReader
from nautilus_mcp.recording import register_recording
from nautilus_mcp.snapshots import READ
from nautilus_mcp.snapshots import Uid
from nautilus_trader.adapters.russian import TBANK_CLIENT_ID
from nautilus_trader.adapters.russian import TBankDataClientConfig
from nautilus_trader.adapters.russian import TBankDataClientFactory
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.common import DataActor
from nautilus_trader.common import Environment
from nautilus_trader.common import LoggerConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TraderId
from nautilus_trader.model import TradeTick


if TYPE_CHECKING:
    from nautilus_mcp.server import Catalog

Channel = Literal["bars", "quotes", "trades"]
Duration = Annotated[int, Field(strict=True, ge=1, le=60)]
Limit = Annotated[int, Field(strict=True, ge=1, le=100)]


class Sample(BaseModel):
    """
    Return exact observations in arrival order, without asserting stream health.
    """

    uid: str
    instrument_id: str
    channel: Channel
    bar_type: str | None
    started_ns: str
    ended_ns: str
    stop_reason: Literal["limit", "timeout"]
    observations: list[Candle | Quote | Trade]


@dataclass(frozen=True)
class _Request:
    uid: str
    channel: Channel
    duration_seconds: int
    limit: int
    snapshot: str
    token: SecretStr


class _Collector(DataActor):
    def __init__(self, request: _Request) -> None:
        super().__init__()
        self.request = request
        self.provider = TBankInstrumentProvider.from_snapshot_json(request.snapshot)
        self.instrument = self.provider.id_by_uid(request.uid)
        self.bar_type = (
            BarType.from_str(f"{self.instrument}-1-MINUTE-LAST-EXTERNAL")
            if request.channel == "bars"
            else None
        )
        self.started_ns = 0
        self.deadline = 0.0
        self.failed = False
        self.rows: list[Candle | Quote | Trade] = []

    def on_start(self) -> None:
        self.failed = True

        if self.bar_type is not None:
            self.subscribe_bars(self.bar_type, client_id=TBANK_CLIENT_ID)
        elif self.request.channel == "quotes":
            self.subscribe_quotes(self.instrument, client_id=TBANK_CLIENT_ID)
        else:
            self.subscribe_trades(self.instrument, client_id=TBANK_CLIENT_ID)
        self.started_ns = time.time_ns()
        self.deadline = time.monotonic() + self.request.duration_seconds
        self.failed = False

    def on_stop(self) -> None:
        if self.bar_type is not None:
            self.unsubscribe_bars(self.bar_type, client_id=TBANK_CLIENT_ID)
        elif self.request.channel == "quotes":
            self.unsubscribe_quotes(self.instrument, client_id=TBANK_CLIENT_ID)
        else:
            self.unsubscribe_trades(self.instrument, client_id=TBANK_CLIENT_ID)

    def _accept(self, channel: Channel, key: InstrumentId, event: int, received: int) -> bool:
        if self.failed or len(self.rows) >= self.request.limit or time.monotonic() >= self.deadline:
            return False
        now = time.time_ns()
        self.failed = (
            channel != self.request.channel
            or key != self.instrument
            or not 0 < event <= received <= now
            or received < self.started_ns
            or now - event > 60 * SECOND
        )
        return not self.failed

    def on_bar(self, bar: Bar) -> None:
        if bar.bar_type != self.bar_type:
            self.failed = True
            return

        if self._accept("bars", bar.bar_type.instrument_id, bar.ts_event, bar.ts_init):
            self.rows.append(
                Candle(
                    open=str(bar.open),
                    high=str(bar.high),
                    low=str(bar.low),
                    close=str(bar.close),
                    volume=str(bar.volume),
                    ts_event=str(bar.ts_event),
                    ts_init=str(bar.ts_init),
                ),
            )

    def on_quote(self, quote: QuoteTick) -> None:
        if self._accept("quotes", quote.instrument_id, quote.ts_event, quote.ts_init):
            self.rows.append(
                Quote(
                    bid_price=str(quote.bid_price),
                    ask_price=str(quote.ask_price),
                    bid_size=str(quote.bid_size),
                    ask_size=str(quote.ask_size),
                    ts_event=str(quote.ts_event),
                    ts_init=str(quote.ts_init),
                ),
            )

    def on_trade(self, trade: TradeTick) -> None:
        if self._accept("trades", trade.instrument_id, trade.ts_event, trade.ts_init):
            self.rows.append(
                Trade(
                    trade_id=str(trade.trade_id),
                    price=str(trade.price),
                    size=str(trade.size),
                    aggressor_side=trade.aggressor_side.name,
                    ts_event=str(trade.ts_event),
                    ts_init=str(trade.ts_init),
                ),
            )


def _node(actor: _Collector) -> LiveNode:
    mappings = []
    if actor.bar_type is not None:
        mappings.append(actor.provider.bar_mapping(actor.bar_type))

    return _data_node(actor.provider, actor.request.token, mappings)[0]


def _data_node(
    provider: TBankInstrumentProvider,
    token: SecretStr,
    mappings: list,
) -> tuple[LiveNode, TBankDataClientConfig]:
    config = TBankDataClientConfig(
        mappings,
        "sandbox",
        token.get_secret_value(),
        10,
        provider=provider,
        max_book_age_ns=60 * SECOND,
    )

    return (
        LiveNode.builder("MCP-MARKET", TraderId("MCP-001"), Environment.SANDBOX)
        .with_logging(LoggerConfig(bypass_logging=True))
        .with_reconciliation(reconciliation=False)
        .with_timeout_connection_secs(10)
        .with_timeout_disconnection_secs(5)
        .with_timeout_portfolio_secs(5)
        .with_delay_post_stop_secs(0)
        .add_data_client(None, TBankDataClientFactory(), config)
        .build(),
        config,
    )


async def _observe(node: LiveNode, actor: _Collector, cancel: threading.Event) -> Sample | None:
    node.add_actor(actor)
    handle = node.handle()
    task = asyncio.create_task(node.run_async())
    startup = time.monotonic() + 15
    try:
        while not task.done() and not actor.failed and not cancel.is_set():
            if len(actor.rows) >= actor.request.limit or time.monotonic() >= (
                actor.deadline or startup
            ):
                break
            await asyncio.wait([task], timeout=0.05)
    finally:
        handle.stop()
        await task
    ended = time.time_ns()
    full = len(actor.rows) == actor.request.limit

    if (
        cancel.is_set()
        or actor.failed
        or not 0 < actor.started_ns <= ended
        or (not full and time.monotonic() < actor.deadline)
    ):
        return None

    return Sample(
        uid=actor.request.uid,
        instrument_id=str(actor.instrument),
        channel=actor.request.channel,
        bar_type=str(actor.bar_type) if actor.bar_type is not None else None,
        started_ns=str(actor.started_ns),
        ended_ns=str(ended),
        stop_reason="limit" if full else "timeout",
        observations=actor.rows,
    )


def _run(request: _Request, cancel: threading.Event) -> Sample | None:
    # LiveNode and its thread-local bus must be built, run and released on the same thread.
    try:
        actor = _Collector(request)
        node = _node(actor)
        try:
            return asyncio.run(_observe(node, actor, cancel))
        finally:
            node.dispose()
    except (ValueError, RuntimeError, TypeError, OSError, ArithmeticError, KeyError) as e:
        # A failed asyncio task can retain the thread-affine node through its traceback.
        if e.__traceback__ is not None:
            traceback.clear_frames(e.__traceback__)
            e.__traceback__ = None
        return None


async def _stream(request: _Request) -> Sample:
    cancel = threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = asyncio.get_running_loop().run_in_executor(pool, _run, request, cancel)
        try:
            result = await asyncio.shield(future)
        except asyncio.CancelledError:
            cancel.set()
            await asyncio.shield(future)
            raise

    if result is None:
        raise ValueError("Sandbox subscription unavailable or inconsistent")
    return result


class _Subscriptions(_MarketReader):
    async def selection(self, uids: list[str]) -> tuple[str, list[InstrumentId]]:
        async with self._selection(uids) as (provider, keys):
            return provider.snapshot_json(), keys

    async def snapshot(self, uid: str) -> str:
        async with self._selection([uid]) as (provider, _):
            if len(provider.mappings) != 1:
                raise ValueError("Unexpected subscription inventory")
            return provider.snapshot_json()


def register_subscriptions(  # noqa: PLR0913 - Optional recording store.
    server: FastMCP,
    catalog: "Catalog",
    client: TBankHistoryClient,
    lock: asyncio.Lock,
    token_file: Path,
    *,
    jobs: Path | None = None,
) -> None:
    """
    Scope streaming to the same operator catalog and credentials as sandbox snapshots.
    """
    try:
        token = SecretStr(token_file.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        raise ValueError("Sandbox subscription credentials unavailable") from None

    if not token.get_secret_value():
        raise ValueError("Empty sandbox subscription credentials")
    reader = _Subscriptions(catalog, client, lock)
    active = asyncio.Lock()

    if jobs is not None:
        register_recording(server, jobs, reader.selection, token, _data_node)

    @server.tool(name="market.subscriptions", annotations=READ)
    async def subscriptions(
        uid: Uid,
        channel: Channel = "bars",
        duration_seconds: Duration = 10,
        limit: Limit = 10,
    ) -> Sample:
        """
        Sample sandbox one-minute closed bars, quotes or trades for one catalog UID.

        Returns up to 100 observations in arrival order over at most 60 seconds after
        subscription. Only one stream can run at a time. An empty timeout gives no
        assurance of market inactivity or stream connectivity.

        """
        if active.locked():
            raise ValueError("Market subscription in progress")
        async with active:
            snapshot = await reader.snapshot(uid)
            return await _stream(_Request(uid, channel, duration_seconds, limit, snapshot, token))

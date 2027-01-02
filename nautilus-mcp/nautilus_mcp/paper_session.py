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
from dataclasses import dataclass
from decimal import Decimal
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING
from typing import BinaryIO

from nautilus_mcp.native_run import RunSettings
from nautilus_mcp.native_run import _prepare
from nautilus_mcp.paper_limits import MARGIN_AGE_NS
from nautilus_mcp.paper_limits import MARGIN_KEY
from nautilus_mcp.paper_limits import MAX_AGE_NS
from nautilus_mcp.paper_limits import PAPER_FEE
from nautilus_mcp.paper_limits import best_quote
from nautilus_trader.adapters.sandbox import ConfiguredSandboxExecutionClientFactory
from nautilus_trader.adapters.sandbox import SandboxExecutionClientConfig
from nautilus_trader.adapters.sandbox import SandboxExecutionClientFactory
from nautilus_trader.common import Environment
from nautilus_trader.config import DataClientConfig
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.live import LiveDataEngineConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.live import LiveRiskEngineConfig
from nautilus_trader.live.clients import DataClientFactory
from nautilus_trader.live.clients import MarketDataClient
from nautilus_trader.model import AccountId
from nautilus_trader.model import AccountType
from nautilus_trader.model import BookType
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import MarginAccount
from nautilus_trader.model import MarketStatusAction
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import OrderBookDepth
from nautilus_trader.model import OrderSide
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TraderId
from nautilus_trader.model import Venue


if TYPE_CHECKING:
    from collections.abc import Callable

    from nautilus_trader.common import Cache
    from nautilus_trader.common import Clock
    from nautilus_trader.live import ClientCache
    from nautilus_trader.live import SubscribeBookDepth
    from nautilus_trader.live import SubscribeInstrument
    from nautilus_trader.live import SubscribeInstrumentStatus
    from nautilus_trader.live import SubscribeQuotes
    from nautilus_trader.live import UnsubscribeBookDepth
    from nautilus_trader.live import UnsubscribeInstrument
    from nautilus_trader.live import UnsubscribeInstrumentStatus
    from nautilus_trader.live import UnsubscribeQuotes

_HEARTBEAT_TIMEOUT = 5
_BOOK_DEPTH = 10
_FRAME_LIMIT = 1048576


_RUB = Currency.from_str("RUB")
_VENUE = Venue("MOEX")
_MARGIN_DEADLINE = "nautilus.futures_margin_valid_through_ns.v1"


def _future(row: dict) -> FuturesContract:
    # Preserve stricter broker deadlines. The native RiskEngine rejects new
    # exposure after this instant without blocking position reductions.
    info = dict(row.get("info") or {})
    deadline = min(row["ts_init"] + MARGIN_AGE_NS, row["expiration_ns"] - 1)

    if _MARGIN_DEADLINE in info:
        bound = info[_MARGIN_DEADLINE]
        if type(bound) is not int or bound < 0:
            raise ValueError("Invalid collateral deadline")
        deadline = min(deadline, bound)
    info[_MARGIN_DEADLINE] = deadline
    item = FuturesContract.from_dict(row | {"info": info})
    now = time.time_ns()

    if (
        item.currency != _RUB
        or not str(item.id).endswith("-SPBFUT.MOEX")
        or not item.activation_ns <= now < item.expiration_ns
        or not 0 < item.ts_event <= item.ts_init <= now
        or not info.get(MARGIN_KEY)
    ):
        raise ValueError("Expected active RUB SPBFUT futures with per-lot margin")
    return item


def _listings(rows: list[dict]) -> list:
    kinds = {row["type"] for row in rows}
    if kinds == {"FuturesContract"}:
        items = [_future(row) for row in rows]
    elif kinds == {"Equity"}:
        items = [Equity.from_dict(row) for row in rows]

        if any(
            not str(item.id).endswith("-TQBR.MOEX") or item.quote_currency != _RUB for item in items
        ):
            raise ValueError("Expected RUB shares on TQBR")
    else:
        raise ValueError("Expected either TQBR shares or SPBFUT futures on one account")

    if len({item.id for item in items}) != len(items):
        raise ValueError("Duplicate paper instrument")
    return items


class _Config(DataClientConfig):
    def __init__(
        self,
        *,
        listings: list,
        funding: object,
        book_type: BookType,
        **_kwargs: object,
    ) -> None:
        self.listings = listings
        self.funding = funding
        self.book_type = book_type


@dataclass
class _Coverage:
    first: int = 0
    last: int = 0
    receipt: int = 0
    source_stale: int = 0
    queue_stale: int = 0
    max_delivery: int | None = None
    gap: int = 0
    stale: int = 0
    reordered: int = 0

    def accept(self, quote: QuoteTick | OrderBookDepth, now: int) -> bool:
        """
        Keep exchange time monotone while allowing successive equal-time updates.
        """
        stamp = quote.ts_event
        if not 0 < stamp <= quote.ts_init <= now:
            self.stale += 1
            return False
        self.max_delivery = max(self.max_delivery or 0, now - quote.ts_init)
        if now - stamp > MAX_AGE_NS:
            self.stale += 1

            if quote.ts_init - stamp > MAX_AGE_NS:
                self.source_stale += 1
            else:
                self.queue_stale += 1
            return False

        if stamp < self.last or quote.ts_init <= self.receipt:
            self.reordered += 1
            return False

        if self.last:
            self.gap = max(self.gap, stamp - self.last)
        else:
            self.first = stamp
        self.last = stamp
        self.receipt = quote.ts_init
        return True

    def report(self) -> dict:
        """
        Preserve nanosecond precision for JSON consumers.
        """
        return {
            "first_event_ns": str(self.first) if self.first else None,
            "last_event_ns": str(self.last) if self.last else None,
            "max_gap_ns": str(self.gap) if self.first else None,
            "invalid_or_stale": self.stale,
            "stale_at_receipt": self.source_stale,
            "stale_in_transit": self.queue_stale,
            "max_delivery_ns": str(self.max_delivery) if self.max_delivery is not None else None,
            "out_of_order": self.reordered,
        }


def _exchange_quote(depth: OrderBookDepth, frame: dict) -> QuoteTick | None:
    # Depth construction enforces side and size but does not sort or reject repeated prices.
    bids, asks = depth.bids, depth.asks

    if (
        max(len(bids), len(asks)) > _BOOK_DEPTH
        or any(level.price.raw <= 0 for level in (*bids, *asks))
        or any(a.price.raw <= b.price.raw for a, b in pairwise(bids))
        or any(a.price.raw >= b.price.raw for a, b in pairwise(asks))
    ):
        raise ValueError("Invalid paper depth levels")
    quote = best_quote(depth)
    if bids and asks and quote is None:
        raise ValueError("Crossed paper snapshot")

    if frame.get("quote") != (quote.to_dict() if quote else None):
        raise ValueError("Quote differs from the exchange snapshot")
    return quote


class _Client(MarketDataClient):
    futures: dict[InstrumentId, FuturesContract]
    keys: set[InstrumentId]
    book_type: BookType
    depth_keys: set[InstrumentId]
    depths: dict[str, int]
    counts: dict[str, int]
    postings: list[dict]
    variations: list[dict]
    liquidations: list[dict]
    margin_check: dict | None
    coverage: dict[InstrumentId, _Coverage]
    skipped: int

    def _wallet(self) -> ConfiguredSandboxExecutionClientFactory:
        if not isinstance(self.config, _Config) or not isinstance(
            self.config.funding,
            ConfiguredSandboxExecutionClientFactory,
        ):
            raise TypeError("Missing futures settlement wallet")
        return self.config.funding

    def consume(self, feed: BinaryIO, last: float) -> float:
        """
        Forward statuses and fresh subscribed market events in recording order.
        """
        # Let the virtual wallet process every futures update before evaluating the next.
        for _ in range(1 if self.futures else 256):
            frame = _read(feed)
            if frame is None:
                break

            if "beat" in frame:
                if 0 <= time.time_ns() - frame["beat"] <= MAX_AGE_NS:
                    last = time.monotonic()
            elif self._settlement(frame):
                break
            elif "future" in frame:
                self.refresh(_future(frame["future"]))
            elif "status" in frame:
                self._handle_data(InstrumentStatus.from_dict(frame["status"]))
            elif "depth" in frame or "quote" in frame:
                self._accept_market(frame)
            else:
                raise ValueError("Recording ended before the paper session")
        return last

    def check_margin(self) -> bool:
        """
        Advance the native collateral stop until resting orders and positions are gone.
        """
        check = json.loads(self._wallet().process_futures_liquidations_json(MAX_AGE_NS))
        self.margin_check = check
        if check["trigger_ns"] is None:
            return False
        check["trigger_ns"] = str(check["trigger_ns"])
        if not self.liquidations or self.liquidations[-1]["check"] != check:
            self.liquidations.append({"ts_init": str(time.time_ns()), "check": check})
        return not check["pending_orders"] and not check["open_positions"]

    def _settlement(self, frame: dict) -> bool:
        if "clearing_error" in frame:
            raise ValueError("Invalid paper clearing evidence")

        if "funding_error" in frame:
            raise ValueError("Invalid paper funding evidence")

        if "clearing" in frame:
            self.clear(frame["clearing"])
        elif "funding" in frame:
            self.settle(frame)
        else:
            return False
        return True

    def _accept_market(self, frame: dict) -> None:
        depth = OrderBookDepth.from_dict(frame["depth"]) if "depth" in frame else None
        if (depth is not None) != (self.book_type == BookType.L2_MBP):
            raise ValueError("Paper market data does not match the execution book")

        if depth is None:
            quote = QuoteTick.from_dict(frame["quote"])
            observation = quote
        else:
            quote = _exchange_quote(depth, frame)
            observation = depth

        key = observation.instrument_id
        if (key not in self.keys and key not in self.depth_keys) or not self.coverage[key].accept(
            observation,
            time.time_ns(),
        ):
            self.skipped += 1
            return

        if depth is not None:
            self._handle_data(depth)
            self.depths[str(key)] = self.depths.get(str(key), 0) + 1

        if quote is not None:
            if depth is None:
                self._handle_data(quote)
            self.counts[str(key)] = self.counts.get(str(key), 0) + 1

    def _confirmed_payments(self, proof: dict, received: int) -> dict:
        cutoff = int(proof["cutoff_ns"])
        if not 0 < cutoff <= int(proof["server_time_ns"]) <= received <= time.time_ns():
            raise ValueError("Invalid clearing receipt")

        for order in self.cache.orders():
            for event in order.events():
                row = event.to_dict()
                if row["type"] == "OrderFilled" and max(row["ts_event"], row["ts_init"]) > cutoff:
                    raise ValueError("Position changed after clearing cutoff")

        for payment in proof["payments"]:
            row = payment["funding"]
            key = InstrumentId.from_str(row["instrument"])
            contract = self.futures[key]

            if (
                row["at"] != received
                or contract.multiplier.as_decimal() != payment["units_per_contract"]
            ):
                raise ValueError("Incompatible clearing payment")
            self.settle(payment)
        return {key: value for key, value in proof.items() if key != "payments"}

    def clear(self, panel: dict) -> None:
        """
        Settle one verified variation panel before reading the next quote.
        """
        session = panel["session"]
        keys = {str(key) for key in self.futures}
        if not keys or keys != {mark["instrument"] for mark in session["marks"]}:
            raise ValueError("Incomplete paper clearing panel")
        evidence = {}

        if "confirmation" in panel:
            evidence = self._confirmed_payments(panel["confirmation"], session["at"])
        changes = self._wallet().apply_futures_clearing_json(
            json.dumps(session),
            json.dumps(panel["terms"]),
        )

        if changes is not None:
            for mark in session["marks"]:
                key = mark["instrument"]
                self.variations.append(
                    {
                        "instrument_id": key,
                        **evidence,
                        "session_id": session["id"],
                        "at_ns": str(session["at"]),
                        "terms_id": mark["terms_id"],
                        "price": mark["price"],
                        "source_sha256": mark["source_sha256"],
                        "cash_change_rub": format(changes[key].as_decimal(), "f"),
                    },
                )

    def settle(self, frame: dict) -> None:
        """
        Apply an operator-verified per-contract fixing once to the virtual wallet.
        """
        row = frame["funding"]
        archive = frame["rfud_sha256"]

        if not any(str(k) == row["instrument"] for k in self.futures):
            raise ValueError("Funding outside the paper panel")
        change = self._wallet().apply_perpetual_funding_json(json.dumps(row))
        if change is not None:
            self.postings.append(
                {
                    "instrument_id": row["instrument"],
                    "at_ns": str(row["at"]),
                    "source_sha256": row["source_sha256"],
                    "rfud_sha256": archive,
                    "rfud_received_ns": frame.get("rfud_received_ns"),
                    "cash_change_rub": format(change.as_decimal(), "f"),
                },
            )

    def refresh(self, item: FuturesContract) -> None:
        """
        Publish only newer definitions for the subscribed contract.
        """
        old = self.futures.get(item.id)
        if old is None:
            raise ValueError("Unexpected futures update")

        if item.ts_init <= old.ts_init:
            return

        if (item.multiplier, item.price_increment, item.lot_size, item.expiration_ns) != (
            old.multiplier,
            old.price_increment,
            old.lot_size,
            old.expiration_ns,
        ):
            raise ValueError("Contract terms changed during paper session")
        self._handle_instrument(item)
        self.futures[item.id] = item

    async def _subscribe_instrument(self, command: SubscribeInstrument) -> None:
        # Definitions are already subscribed on behalf of the entire account.
        pass

    async def _unsubscribe_instrument(self, command: UnsubscribeInstrument) -> None:
        pass

    async def _connect(self) -> None:
        if not isinstance(self.config, _Config):
            raise TypeError("Missing paper configuration")

        for listing in self.config.listings:
            self._handle_instrument(listing)
            # Mark the initial gap at the earliest valid lifecycle instant.
            # This also permits recovery from the recorder's cached exchange status.
            start = listing.activation_ns if isinstance(listing, FuturesContract) else 0
            self._handle_data(
                InstrumentStatus(
                    listing.id,
                    MarketStatusAction.NONE,
                    start,
                    start,
                    reason="STATUS_UNAVAILABLE",
                ),
            )

    async def _disconnect(self) -> None:
        pass

    async def _subscribe_book_depth(self, command: SubscribeBookDepth) -> None:
        if (
            self.book_type != BookType.L2_MBP
            or command.book_type != BookType.L2_MBP
            or command.depth not in (None, _BOOK_DEPTH)
        ):
            raise ValueError("Paper requires recorded L2 depth 10")

        for key in command.instrument_ids:
            self.depth_keys.add(key)
            self.coverage.setdefault(key, _Coverage())

    async def _unsubscribe_book_depth(self, command: UnsubscribeBookDepth) -> None:
        self.depth_keys.difference_update(command.instrument_ids)

    async def _subscribe_quotes(self, command: SubscribeQuotes) -> None:
        for key in command.instrument_ids:
            self.keys.add(key)
            self.coverage.setdefault(key, _Coverage())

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
    def create(*, name: str, config: DataClientConfig, cache: ClientCache, clock: Clock) -> _Client:
        """
        Bind the feed to the running node's data engine.
        """
        if not isinstance(config, _Config):
            raise TypeError("Missing paper configuration")
        client = _Client(name=name, config=config, cache=cache, clock=clock, venue=Venue("MOEX"))
        client.futures = {x.id: x for x in config.listings if isinstance(x, FuturesContract)}
        client.keys = set()
        client.book_type = config.book_type
        client.depth_keys = set()
        client.depths = {}
        client.counts = {}
        client.postings = []
        client.variations = []
        client.margin_check = None
        client.liquidations = []
        client.coverage = {}
        client.skipped = 0
        _Factory.client = client
        return client


def _node(listings: list, cash: str, book_type: BookType) -> LiveNode:
    execution = SandboxExecutionClientConfig(
        venue=Venue("MOEX"),
        account_id=AccountId("MOEX-001"),
        starting_balances=[Money.from_str(f"{cash} RUB")],
        base_currency=Currency.from_str("RUB"),
        oms_type=OmsType.NETTING,
        account_type=AccountType.MARGIN
        if isinstance(listings[0], FuturesContract)
        else AccountType.CASH,
        book_type=book_type,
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

    factory = SandboxExecutionClientFactory()
    if isinstance(listings[0], FuturesContract):
        factory = factory.with_perpetual_funding()

    return (
        LiveNode.builder("MOEX-PAPER", TraderId("PAPER-001"), Environment.SANDBOX)
        .with_reconciliation(reconciliation=False)
        .with_delay_post_stop_secs(1)
        .with_risk_engine_config(risk)
        .with_data_engine_config(
            LiveDataEngineConfig(emit_quotes_from_book_depths=book_type == BookType.L2_MBP),
        )
        .add_data_client(
            "MOEX",
            _Factory,
            _Config(listings=listings, funding=factory, book_type=book_type),
        )
        .add_simulated_exec_client("MOEX", factory, execution)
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


def _margin(cache: Cache, client: _Client) -> dict:
    account = cache.account_for_venue(_VENUE)
    if not isinstance(account, MarginAccount):
        raise TypeError("Missing virtual futures account")
    contracts = {}

    for key in client.futures:
        item = cache.instrument(key)
        if not isinstance(item, FuturesContract):
            raise TypeError("Missing futures contract")
        required = {}

        for side in (OrderSide.BUY, OrderSide.SELL):
            amount = account.calculate_initial_margin(
                item,
                item.lot_size,
                item.price_increment,
                order_side=side,
            )
            required[side.name.lower() + "_rub"] = format(amount.as_decimal(), "f")

        contracts[str(key)] = {
            **required,
            "multiplier": str(item.multiplier),
            "received_ns": str(item.ts_init),
            "valid_through_ns": str(item.info[_MARGIN_DEADLINE]),
        }

    return {
        "free_rub": format(account.balance_free(_RUB).as_decimal(), "f"),
        "initial_rub": format(account.total_initial_margin(_RUB).as_decimal(), "f"),
        "maintenance_rub": format(account.total_maintenance_margin(_RUB).as_decimal(), "f"),
        "contracts": contracts,
    }


def _capture_margin(
    cache: Cache,
    client: _Client,
    margins: list[dict],
    previous: dict | None,
) -> dict:
    current = _margin(cache, client)
    if current != previous:
        margins.append({"ts_init": str(time.time_ns()), **current})
    return current


async def _pump(node: LiveNode, feed: BinaryIO, seconds: int, errors: list) -> dict:
    handle = node.handle()
    cache = node.cache
    task = asyncio.create_task(node.run_async())
    began = time.monotonic()
    deadline = began + seconds
    last = began
    client = None
    margins = []
    previous = None
    try:
        while not task.done() and time.monotonic() < deadline:
            delay = 0.01

            if errors:
                raise errors[0]

            if time.monotonic() - last > _HEARTBEAT_TIMEOUT:
                raise ValueError("Exchange recorder heartbeat lost")
            client = _Factory.client

            # The data client can connect before the virtual execution client.
            # Leave queued frames untouched until both the wallet and node are ready.
            if (
                client
                and client.is_connected
                and handle.is_running
                and cache.account_for_venue(_VENUE) is not None
            ):
                if client.futures:
                    previous = _capture_margin(cache, client, margins, previous)
                    if client.check_margin():
                        break
                before = feed.tell()
                last = client.consume(feed, last)
                if client.futures and feed.tell() != before:
                    delay = 0
            await asyncio.wait([task], timeout=delay)
    finally:
        finished = time.monotonic()
        handle.stop()
        await task

    if errors:
        raise errors[0]

    if client is None:
        raise ValueError("No paper feed")
    result = _report(cache, client, margins, previous)
    result["metrics"]["requested_seconds"] = seconds
    result["metrics"]["window_complete"] = finished >= deadline
    result["metrics"]["elapsed_ms"] = int((finished - began) * 1000)
    return result


def _report(cache: Cache, client: _Client, margins: list[dict], previous: dict | None) -> dict:
    counts = client.counts
    coverage = {str(k): row.report() for k, row in client.coverage.items()}
    missing = sorted(coverage.keys() - counts.keys())
    events = [event.to_dict() for order in cache.orders() for event in order.events()]
    events.sort(key=lambda e: e["ts_init"])
    fills = [e for e in events if e["type"] == "OrderFilled"]
    denied = [e for e in events if e["type"] == "OrderDenied"]
    rejected = [e for e in events if e["type"] == "OrderRejected"]

    exit_orders = {key for row in client.liquidations for key in row["check"]["exit_orders"]}
    valued = not client.futures or (
        client.margin_check is not None
        and client.margin_check["equity_rub"] is not None
        and client.margin_check["held_margin_rub"] is not None
    )
    artifacts = {"order_events": events, "fills": fills}

    if client.futures:
        _capture_margin(cache, client, margins, previous)
        artifacts["margin"] = margins
        artifacts["funding"] = client.postings
        artifacts["variation_margin"] = client.variations
        artifacts["liquidations"] = client.liquidations
    variation = sum((Decimal(row["cash_change_rub"]) for row in client.variations), Decimal(0))
    funding = sum((Decimal(row["cash_change_rub"]) for row in client.postings), Decimal(0))

    return {
        "metrics": {
            "account_type": "MARGIN" if client.futures else "CASH",
            "margin": margins[-1] if margins else None,
            "collateral_check": client.margin_check,
            "liquidations": int(bool(client.liquidations)),
            "liquidation_fills": sum(fill["client_order_id"] in exit_orders for fill in fills),
            "liquidation_pending": bool(client.liquidations)
            and client.margin_check is not None
            and bool(
                client.margin_check["pending_orders"] or client.margin_check["open_positions"],
            ),
            "variation_cash_rub": format(variation, "f") if client.variations else None,
            "funding_cash_rub": format(funding, "f") if client.postings else None,
            "mode": "paper",
            "source": "tbank_exchange_stream",
            "quotes": counts,
            "depths": client.depths,
            "book_type": client.book_type.name,
            "skipped_quotes": client.skipped,
            "quote_coverage": coverage,
            "missing_quotes": missing,
            "orders": len(cache.orders()),
            "fills": len(fills),
            "denied_orders": len(denied),
            "rejected_orders": len(rejected),
            "denial_reasons": [e["reason"] for e in denied],
            "execution_valid": bool(counts)
            and not missing
            and not denied
            and not rejected
            and valued
            and not client.liquidations,
        },
        "artifacts": artifacts,
    }


def execute_paper(
    path: Path,
    projects: list[dict],
    session: dict,
    *,
    ready: Callable[[], None] | None = None,
) -> dict:
    """
    Consume a bounded one-way feed inside the networkless research container.
    """
    with path.open("rb") as feed, ExitStack() as stack:
        errors = []
        strategies = _prepare(projects, RunSettings(), stack, errors)

        if ready is not None:
            ready()
        deadline = time.monotonic() + 8
        while (header := _read(feed)) is None:
            if time.monotonic() > deadline:
                raise ValueError("Recording unavailable")
            time.sleep(0.05)
        listings = _listings(header["listings"])
        _Factory.client = None
        book = header.get("book_type", "L1_MBP")
        if book not in {"L1_MBP", "L2_MBP"}:
            raise ValueError("Unknown paper book type")
        node = _node(listings, session["cash_rub"], BookType.from_str(book))
        try:
            for strategy in strategies:
                node.add_strategy_from_config(strategy)
            return asyncio.run(_pump(node, feed, session["seconds"], errors))
        finally:
            node.dispose()
            _Factory.client = None


def analyze(_catalog: object, data: dict, *, ready: Callable[[], None]) -> dict:
    """
    Run the pinned forward session through the native child's analysis protocol.
    """
    return execute_paper(
        Path(__file__).with_name("feed"),
        data["projects"],
        data["paper"],
        ready=ready,
    )

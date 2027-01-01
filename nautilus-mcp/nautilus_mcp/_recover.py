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
Inspect a private copy of a native LiveNode run in an isolated process.
"""

import asyncio
import hashlib
import json
import os
import re
import shutil
import stat
from contextlib import ExitStack
from pathlib import Path

from nautilus_trader.adapters.russian import TBankOptionExpirationPosting
from nautilus_trader.common import Cache
from nautilus_trader.common import Environment
from nautilus_trader.core import UUID4
from nautilus_trader.live import EventStoreConfig
from nautilus_trader.live import LiveExecutionEngineConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.live import LiveNodeConfig
from nautilus_trader.live import LiveRiskEngineConfig
from nautilus_trader.model import AccountId
from nautilus_trader.model import AccountState
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import TraderId
from nautilus_trader.model import TradingState


_MAX_FILES = 4096
_MAX_BYTES = 512 * 1024 * 1024


def _identity(info: os.stat_result) -> tuple[int, ...]:
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _inventory(source: Path) -> dict[str, tuple[int, ...]]:
    result = {}
    total = 0

    for path in source.iterdir():
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("Invalid snapshot entry")

        if path.name == "trading.lock":
            continue

        if not re.fullmatch(r"[0-9]{1,20}-[a-f0-9]{8}(?:\.markers)?\.redb", path.name):
            raise ValueError("Unexpected snapshot entry")
        total += info.st_size
        if not info.st_size or total > _MAX_BYTES or len(result) >= _MAX_FILES:
            raise ValueError("Invalid snapshot size")
        result[path.name] = _identity(info)

    return result


def _snapshot(request: dict) -> None:
    source = Path(request["base_dir"]) / request["instance_id"]
    if source.resolve(strict=True) != source or Path.cwd().is_relative_to(source):
        raise ValueError("Invalid snapshot path")
    files = _inventory(source)
    if request["run_id"] + ".redb" not in files:
        raise ValueError("Missing selected run")
    copies = ["replay", "restart"] if request["compare"] else ["replay"]
    if shutil.disk_usage(".").free < len(copies) * _MAX_BYTES + 1024**3:
        raise ValueError("Insufficient temporary storage")
    targets = [Path(name) / request["instance_id"] for name in copies]

    for target in targets:
        target.mkdir(parents=True)

    _copy_files(source, targets, files)

    if files != _inventory(source):
        raise ValueError("Snapshot changed")


def _copy_files(source: Path, targets: list[Path], files: dict[str, tuple[int, ...]]) -> None:
    for name, identity in files.items():
        with ExitStack() as stack:
            original = stack.enter_context((source / name).open("rb"))
            if _identity(os.fstat(original.fileno())) != identity:
                raise ValueError("Snapshot changed")
            outputs = [stack.enter_context((folder / name).open("xb")) for folder in targets]
            remaining = identity[2]
            while remaining:
                chunk = original.read(min(remaining, 1024**2))
                if not chunk:
                    raise ValueError("Truncated snapshot")

                for output in outputs:
                    output.write(chunk)
                remaining -= len(chunk)


def _digest(rows: object) -> str:
    raw = json.dumps(rows, sort_keys=True, allow_nan=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def _fill_key(fill: OrderFilled) -> tuple:
    return (
        fill.trader_id,
        fill.strategy_id,
        fill.account_id,
        fill.instrument_id,
        fill.client_order_id,
        fill.venue_order_id,
        fill.trade_id,
        fill.order_side,
        fill.currency,
        fill.last_px,
    )


def _verify_fills(orders: list, positions: list) -> None:
    # The native journal can retain an order while skipping its position projection
    # A netting flip can split a single fill across the closed and open cycles.
    covered: dict[tuple, int] = {}

    for position in positions:
        for fill in position.events():
            key = _fill_key(fill)
            covered[key] = covered.get(key, 0) + fill.last_qty.raw

    for order in orders:
        if order.filled_qty.as_decimal() > 0:
            fills = {_fill_key(e) for e in order.events() if isinstance(e, OrderFilled)}

            if (
                not fills
                or not fills <= covered.keys()
                or sum(covered[key] for key in fills) != order.filled_qty.raw
            ):
                raise ValueError("Incomplete position projection")


def _expiries(events: list[AccountState], instruments: list[str]) -> dict[str, dict]:
    # Account snapshots can repeat the entire ledger. Each long contract can
    # settle once. Do not combine duplicate or conflicting settlement reports.
    reported = {}
    seen = {}

    for event in events:
        if "tbank.lifecycle.v1" not in (event.info or {}):
            continue

        for posting in TBankOptionExpirationPosting.from_account_state(event):
            instrument = str(posting.instrument_id)
            key = posting.operation_id
            value = (key, posting.ts_event, posting.contracts, posting.amount_nanos)
            if instrument not in instruments or seen.setdefault(key, instrument) != instrument:
                raise ValueError("Invalid expiration scope")

            if reported.setdefault(instrument, value) != value:
                raise ValueError("Conflicting expiration postings")

    return {
        instrument: {
            "ts_event_ns": str(ts),
            "contracts": str(contracts),
            "amount_rub_nanos": str(amount),
        }
        for instrument, (_, ts, contracts, amount) in reported.items()
    }


def _project(cache: Cache, request: dict) -> dict:
    statuses = {}
    gaps = []

    for value in request["instruments"]:
        key = InstrumentId.from_str(value)
        status = cache.instrument_status(key)
        gap = cache.has_trading_status_gap(key)
        instrument = cache.instrument(key)
        if status is None and not gap and instrument is None:
            raise ValueError("Missing recovery instrument")

        if gap:
            gaps.append(value)

        statuses[value] = (
            instrument.to_dict() if instrument is not None else None,
            status.to_dict() if status is not None else None,
            gap,
            cache.order_entry_permissions(key),
            cache.continuous_trading_session(key),
            cache.trading_status_recovery(key),
        )
    accounts = {}
    expiries = {}

    for value in request["accounts"]:
        account = cache.account(AccountId(value))
        if account is None or not account.events:
            raise ValueError("Missing recovery account")

        if request.get("expiry"):
            expiries = _expiries(account.events, request["instruments"])

        accounts[value] = (
            [e.to_dict() for e in account.events],
            sorted(
                (str(k), str(v.total), str(v.free), str(v.locked))
                for k, v in account.balances().items()
            ),
        )
    orders = cache.orders()
    positions = cache.positions()

    cycles = [*positions, *cache.position_snapshots()]
    _verify_fills(orders, cycles)

    for row in [*orders, *cycles]:
        if (
            str(row.trader_id) != request["trader_id"]
            or str(row.instrument_id) not in statuses
            or (row.account_id is not None and str(row.account_id) not in accounts)
        ):
            raise ValueError("Unscoped trading record")

    return {
        "expiries": expiries,
        "instruments": len(statuses),
        "status_gaps": sorted(gaps),
        "accounts": len(accounts),
        "orders": len(orders),
        "open_orders": len(cache.orders_open()),
        "positions": len(positions),
        "open_positions": len(cache.positions_open()),
        "checks": {
            "statuses": _digest(statuses),
            "accounts": _digest(accounts),
            "orders": _digest(
                sorted(
                    (
                        str(o.client_order_id),
                        _digest((o.to_dict(), [e.to_dict() for e in o.events()])),
                    )
                    for o in orders
                ),
            ),
            "positions": _digest(
                sorted(
                    (
                        str(p.id),
                        _digest(
                            (
                                p.to_dict(),
                                [e.to_dict() for e in p.events()],
                                [a.to_dict() for a in p.adjustments()],
                            ),
                        ),
                    )
                    for p in cycles
                ),
            ),
        },
    }


async def _restart(node: LiveNode, request: dict) -> dict:
    handle = node.handle()
    cache = node.cache
    task = asyncio.create_task(node.run_async())
    try:
        async with asyncio.timeout(15):
            while not handle.is_running and not task.done():
                await asyncio.wait([task], timeout=0.01)

        if task.done() or handle.trading_state != TradingState.HALTED:
            raise RuntimeError("Unexpected restart state")
        return _project(cache, request)
    finally:
        handle.stop()
        async with asyncio.timeout(10):
            await task


async def _inspect(request: dict) -> dict:
    replay = request["replay"]
    if replay:
        _snapshot(request)
    root = Path.cwd() / ("replay" if replay else "restart")

    config = LiveNodeConfig(
        environment=Environment.SANDBOX,
        trader_id=TraderId(request["trader_id"]),
        instance_id=UUID4.from_str(request["instance_id"]),
        event_store=EventStoreConfig(
            str(root),
            replay_from_run_id=request["run_id"] if replay else None,
        ),
        exec_engine=LiveExecutionEngineConfig(reconciliation=False),
        risk_engine=LiveRiskEngineConfig(initial_trading_state=TradingState.HALTED),
        delay_post_stop_secs=0,
    )

    node = LiveNode.build("RECOVERY", config)
    try:
        if node.event_store_parent_run_id != request["run_id"]:
            raise RuntimeError("Unexpected parent")

        if not replay:
            projection = await _restart(node, request)
            if node.is_event_store_replay:
                raise RuntimeError("Unexpected replay mode")
            return projection
        await node.run_async()
        if not node.is_event_store_replay or node.event_store_run_id in (None, request["run_id"]):
            raise RuntimeError("Incomplete native replay")
        return _project(node.cache, request)
    finally:
        node.dispose()


if __name__ == "__main__":
    result = asyncio.run(_inspect(json.loads(Path("request.json").read_text(encoding="utf-8"))))
    Path("result.json").write_text(json.dumps(result), encoding="utf-8")

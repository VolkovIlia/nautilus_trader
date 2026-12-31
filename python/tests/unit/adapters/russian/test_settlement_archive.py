# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Verify offline delivery of archived ISS daily derivatives through LiveNode.
"""

import asyncio
import hashlib
import json
import struct
import sys
from pathlib import Path

import pytest

from nautilus_trader.adapters.russian import MOEX_ISS_CLIENT_ID
from nautilus_trader.adapters.russian import MoexDataClientConfig
from nautilus_trader.adapters.russian import MoexDataClientFactory
from nautilus_trader.adapters.russian import MoexFuturesDescription
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import MoexSecurity
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import BarType
from nautilus_trader.model import DataType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import TraderId
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


def _daily_archive(board: str, secid: str, received: int) -> tuple[bytes, str]:
    day = "2024-12-10"
    columns = ["BOARDID", "SECID", "TRADEDATE", "SETTLEPRICE"]
    row = [board, secid, day, 98]

    if board == "RFUD":
        columns.extend(["SWAPRATE", "SWAPRATE_CURR", "OPENPOSITION"])
        row.extend([-1, 0, 100])
    else:
        columns.extend(["THEOR_PRICE", "OPENPOSITION", "CLOSE", "VOLUME", "NUMTRADES"])
        row.extend([4, 10, 0, 0, 0])

    metadata = json.dumps([board, secid, day, day], separators=(",", ":")).encode()
    body = json.dumps(
        {
            "history": {"columns": columns, "data": [row]},
            "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 1, 100]]},
        },
    ).encode()

    data = b"ISSDAY01" + struct.pack("<I", len(metadata)) + metadata
    data += struct.pack("<QI", received, len(body)) + body
    return data, hashlib.sha256(data).hexdigest()


def _publish_daily_page(
    tmp_path: Path,
    board: str,
    market: str,
    secid: str,
    security: MoexSecurity,
    day: str,
    receipt: int,
) -> None:
    archive, digest = _daily_archive(board, secid, receipt)
    publish = MoexHistoryClient.publish_derivative_archive
    with pytest.raises(ValueError, match="digest"):
        publish(archive, "f" * 64, security, day, day, tmp_path)
    with pytest.raises(ValueError, match="request mismatch"):
        publish(archive, digest, security, day, "2024-12-11", tmp_path)
    with pytest.raises(ValueError, match="market"):
        publish(archive, digest, MoexSecurity("stock", market, board, secid), day, day, tmp_path)
    with pytest.raises(ValueError, match="future"):
        publish(
            *_daily_archive(board, secid, 9_000_000_000_000_000_000),
            security,
            day,
            day,
            tmp_path,
        )
    assert not list(tmp_path.iterdir())
    for _ in range(2):
        assert publish(archive, digest, security, day, day, tmp_path) == digest
    with pytest.raises(ValueError, match="conflicting"):
        publish(*_daily_archive(board, secid, receipt + 1), security, day, day, tmp_path)
    assert list(tmp_path.glob("*.issday")) == [tmp_path / f"{digest}.issday"]


@pytest.mark.skipif(sys.platform == "win32", reason="ISS disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("board", "market", "secid", "suffix", "name", "first"),
    [
        ("RFUD", "forts", "USDRUBF", "SPBFUT", "MoexFuturesSettlement", None),
        ("RFUD", "forts", "USDRUBF", "SPBFUT", "MoexFuturesSettlement", "2024-12-10"),
        ("RFUD", "forts", "USDRUBF", "SPBFUT", "MoexFuturesSettlement", "2024-12-11"),
        ("ROPD", "options", "SR280CA7", "SPBOPT", "MoexOptionSettlement", None),
    ],
)
async def test_import_daily_archive_for_offline_live_node(
    tmp_path: Path,
    board: str,
    market: str,
    secid: str,
    suffix: str,
    name: str,
    first: str | None,
) -> None:
    """
    Replay the pinned observation after a conflicting import.
    """
    day = "2024-12-10"
    receipt = 1_740_000_000_000_000_001
    security = MoexSecurity("futures", market, board, secid)
    await asyncio.to_thread(
        _publish_daily_page,
        tmp_path,
        board,
        market,
        secid,
        security,
        day,
        receipt,
    )
    identifier = f"{secid}-{suffix}.MOEX"
    bar_type = BarType.from_str(f"{identifier}-1-HOUR-LAST-EXTERNAL")
    received = []
    completed = []

    class Reader(Strategy):
        def on_start(self):
            self.request_data(
                DataType(name, None, identifier),
                MOEX_ISS_CLIENT_ID,
                params={"trade_date_from": day, "trade_date_to": day},
            )

        def on_historical_data(self, data):
            received.extend((str(r.data.instrument_id), r.data.trade_date, r.ts_init) for r in data)

        def on_data_response(self, response):
            completed.append((response.completed, response.failure_reason))
            handle.stop()

    cards = None

    if first is not None:
        card = MoexFuturesDescription(
            InstrumentId.from_str(identifier),
            "USD",
            "RUB",
            "RUB per USD",
            "1000",
            "2022-04-23",
            first,
            "2100-01-01",
            "2100-01-01",
            "a" * 64,
            receipt,
            receipt,
        )

        cards = [card]

    config = MoexDataClientConfig(
        [(RussianBarMapping(bar_type, 6, 0, "1"), security)],
        cache_directory=tmp_path,
        offline=True,
        futures=cards,
    )

    node = (
        LiveNode.builder("MOEX-DAILY", TraderId("ISS-044"), Environment.SANDBOX)
        .with_reconciliation(False)
        .with_delay_post_stop_secs(0)
        .add_data_client(None, MoexDataClientFactory(), config)
        .build()
    )
    handle = node.handle()
    node.add_strategy(Reader(StrategyConfig()))
    timeout = asyncio.get_running_loop().call_later(5, handle.stop)
    try:
        await node.run_async()

        if first and first > day:
            assert completed == [(True, "Data client MOEX_ISS request failed")]
            assert not received
        else:
            assert completed == [(True, None)]
            assert received == [(identifier, day, receipt)]
    finally:
        timeout.cancel()
        node.dispose()

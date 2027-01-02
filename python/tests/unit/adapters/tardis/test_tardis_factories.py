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
Test tardis factories behavior.
"""

import asyncio
import json
import threading
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer

import pytest
from unit.adapters.example_modules import capture_data_tester_main
from unit.adapters.example_modules import load_example_module

from nautilus_trader.adapters.tardis import ReplayNormalizedRequestOptions
from nautilus_trader.adapters.tardis import StreamNormalizedRequestOptions
from nautilus_trader.adapters.tardis import TardisDataClientConfig
from nautilus_trader.adapters.tardis import TardisDataClientFactory
from nautilus_trader.adapters.tardis import TardisHttpClient
from nautilus_trader.adapters.tardis import TardisInstrumentMiniInfo
from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import TraderId


TARDIS = "TARDIS"
tardis_data_tester = load_example_module("tardis", "data_tester")


def test_tardis_data_factory_exposes_python_name() -> None:
    """
    Test tardis data factory exposes python name.
    """
    assert TardisDataClientFactory().name() == TARDIS


def test_live_node_builder_accepts_tardis_data_factory() -> None:
    """
    Test live node builder accepts tardis data factory.
    """
    trader_id = TraderId.from_str("TESTER-001")

    node = (
        LiveNode.builder("TARDIS-DATA-PYTEST-001", trader_id, Environment.SANDBOX)
        .add_data_client(
            None,
            TardisDataClientFactory(),
            TardisDataClientConfig(),
        )
        .build()
    )

    assert node.trader_id == trader_id
    assert node.environment == Environment.SANDBOX


def test_tardis_data_tester_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Test tardis data tester runs.
    """
    captured = capture_data_tester_main(monkeypatch, tardis_data_tester)
    kwargs = captured["data_tester_kwargs"]
    _, _, config = captured["data_client_args"]

    assert isinstance(kwargs, dict)
    assert isinstance(config, TardisDataClientConfig)
    assert config.options == []
    assert len(config.stream_options) == 1
    assert kwargs["subscribe_funding_rates"] is True
    assert "exec_client_args" not in captured
    assert captured["run_called"] is True


def test_tardis_instrument_mini_info_rejects_invalid_exchange() -> None:
    """
    Test tardis instrument mini info rejects invalid exchange.
    """
    with pytest.raises(ValueError, match="Matching variant not found"):
        TardisInstrumentMiniInfo(
            InstrumentId.from_str("BTC-USDT.BINANCE"),
            "BTC-USDT",
            "not-an-exchange",
            2,
            6,
        )


@pytest.mark.parametrize(
    "options_type",
    [
        ReplayNormalizedRequestOptions,
        StreamNormalizedRequestOptions,
    ],
)
def test_tardis_request_options_reject_invalid_json(options_type: type) -> None:
    """
    Test tardis request options reject invalid json.
    """
    with pytest.raises(ValueError, match="EOF while parsing"):
        options_type.from_json(b"{")

    with pytest.raises(ValueError, match="EOF while parsing"):
        options_type.from_json_array(b"[")


@pytest.mark.parametrize(
    ("price_precision", "size_precision"),
    [
        (20, 6),
        (2, 20),
    ],
)
def test_tardis_instrument_mini_info_rejects_out_of_range_precision(
    price_precision: int,
    size_precision: int,
) -> None:
    """
    Test TardisInstrumentMiniInfo rejects unsupported price and size precisions.
    """
    with pytest.raises(ValueError, match="precision"):
        TardisInstrumentMiniInfo(
            InstrumentId.from_str("BTC-USDT.BINANCE"),
            "BTC-USDT",
            "binance",
            price_precision,
            size_precision,
        )


def test_tardis_instrument_mini_info_accepts_defi_precisions() -> None:
    """
    Test TardisInstrumentMiniInfo accepts precision 18 for prices and sizes under defi.
    """
    info = TardisInstrumentMiniInfo(
        InstrumentId.from_str("BTC-USDT.BINANCE"),
        "BTC-USDT",
        "binance",
        18,
        18,
    )

    assert info.price_precision == 18
    assert info.size_precision == 18


def test_tardis_http_client_instruments_overflow_offset_raises_value_error() -> None:
    """
    Test TardisHttpClient.instruments raises ValueError when available_offset overflows.
    """
    payload = json.dumps(
        [
            {
                "id": "XBTUSD",
                "exchange": "bitmex",
                "baseCurrency": "XBT",
                "quoteCurrency": "USD",
                "type": "perpetual",
                "active": True,
                "availableSince": "2019-03-30T00:00:00.000Z",
                "priceIncrement": 0.5,
                "amountIncrement": 1.0,
                "minTradeAmount": 1.0,
                "makerFee": -0.00025,
                "takerFee": 0.00075,
                "inverse": True,
                "contractMultiplier": 1.0,
            },
        ],
    ).encode()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        client = TardisHttpClient(
            api_key="test-key",
            base_url=f"http://127.0.0.1:{port}",
            timeout_secs=5,
        )

        async def fetch() -> object:
            return await client.instruments("bitmex", available_offset=2**64 - 1)

        with pytest.raises(ValueError, match="available_offset"):
            asyncio.run(fetch())
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)

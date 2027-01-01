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
Exercise catalog publication, source reconciliation and restart recovery.
"""

import asyncio
import hashlib
import json
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import catalog_write
from nautilus_mcp.server import Catalog
from nautilus_mcp.server import ServerSources
from nautilus_mcp.server import register

from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.persistence import ParquetDataCatalog


SERIES = "SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL"
START = 1_700_000_040_000_000_000
STEP = 60_000_000_000
DELAY = 1_000_000_000
QUERY = {"instrument_id": "SBER-TQBR.MOEX", "interval": "1-MINUTE"}


def _bar(index: int, value: str = "201.30") -> Bar:
    price = Price.from_str(value)
    event = START + index * STEP

    return Bar(
        BarType.from_str(SERIES),
        price,
        price,
        price,
        price,
        Quantity.from_int(20),
        event,
        event + DELAY,
    )


@pytest.fixture
def reference(tmp_path: Path) -> Catalog:
    """
    Prepare a uniquely mapped cash listing.
    """
    path = tmp_path / "catalog.jsonl"
    path.write_text(
        json.dumps(
            {
                "family": "Shares",
                "uid": "share-uid",
                "ticker": "SBER",
                "board": "TQBR",
                "figi": None,
                "native_id": QUERY["instrument_id"],
                "broker_lot": 10,
                "broker_tick": "0.01",
                "api_trade_available": True,
                "exact_native_grid": True,
            },
        ),
        encoding="utf-8",
    )
    return Catalog(path)


def _server(path: Path, reference: Catalog, market: TBankHistoryClient | None = None) -> FastMCP:
    path.mkdir(exist_ok=True)
    server = FastMCP("staging")
    register(
        server,
        reference,
        path,
        sandbox=ServerSources(
            catalog_write=True,
            market=market,
            repair_delay_ns=DELAY if market else None,
        ),
    )
    return server


async def _export(path: Path, reference: Catalog) -> dict:
    await asyncio.to_thread(path.mkdir)
    ParquetDataCatalog(str(path)).write_bars([_bar(0), _bar(2)])
    server = FastMCP("source")
    register(server, reference, path)
    async with create_connected_server_and_client_session(server) as client:
        request = QUERY | {"start_ns": str(START), "end_ns": str(START + STEP * 3)}
        response = await client.call_tool("catalog.export", request)
        assert response.structuredContent is not None
        return response.structuredContent


@pytest.mark.asyncio
async def test_two_writers_and_retry(tmp_path: Path, reference: Catalog) -> None:
    """
    Race independent servers against the same directory and verify both receipts.
    """
    target = tmp_path / "stage"
    artifact = await _export(tmp_path / "source", reference)
    args = QUERY | {"artifact": artifact, "idempotency_key": "one"}
    async with (
        create_connected_server_and_client_session(_server(target, reference)) as first,
        create_connected_server_and_client_session(_server(target, reference)) as second,
    ):
        a, b = await asyncio.gather(
            first.call_tool("catalog.import", args),
            second.call_tool("catalog.import", args),
        )
        assert not a.isError
        assert a.structuredContent == b.structuredContent
        assert a.structuredContent is not None
        assert a.structuredContent["inserted"] == 2
        repeat = await first.call_tool("catalog.import", args | {"idempotency_key": "two"})
        assert repeat.structuredContent is not None
        assert repeat.structuredContent["inserted"] == 0
        changed = artifact["jsonl"].replace("201.30", "201.31")
        altered = artifact | {
            "jsonl": changed,
            "sha256": hashlib.sha256(changed.encode()).hexdigest(),
        }

        for key in ["one", "three"]:
            assert (
                await second.call_tool(
                    "catalog.import",
                    args | {"idempotency_key": key, "artifact": altered},
                )
            ).isError
    assert ParquetDataCatalog(str(target)).query_bars([SERIES]) == [_bar(0), _bar(2)]


@pytest.mark.asyncio
@pytest.mark.parametrize("after", [False, True])
async def test_interrupted_publication(
    tmp_path: Path,
    reference: Catalog,
    monkeypatch: pytest.MonkeyPatch,
    *,
    after: bool,
) -> None:
    """
    Restore pending bytes or recognize an already installed file after a crash.
    """
    target = tmp_path / "stage"
    args = QUERY | {
        "artifact": await _export(tmp_path / "source", reference),
        "idempotency_key": "retry",
    }
    install = catalog_write._install

    def interrupt(target: Path, content: bytes, *, replace: bool) -> None:
        if after:
            install(target, content, replace=replace)
        raise OSError("private publication failure")

    with monkeypatch.context() as patch:
        patch.setattr(catalog_write, "_install", interrupt)
        async with create_connected_server_and_client_session(_server(target, reference)) as client:
            response = await client.call_tool("catalog.import", args)
            assert response.isError
            assert "private publication" not in str(response.content)
    async with create_connected_server_and_client_session(_server(target, reference)) as client:
        result = await client.call_tool("catalog.import", args)
        assert result.structuredContent is not None
        assert result.structuredContent["inserted"] == 2
    assert ParquetDataCatalog(str(target)).query_bars([SERIES]) == [_bar(0), _bar(2)]


@pytest.mark.asyncio
async def test_malformed_bar_import(tmp_path: Path, reference: Catalog) -> None:
    """
    Reject tampering, malformed clocks and prices without touching market data.
    """
    target = tmp_path / "stage"
    artifact = await _export(tmp_path / "source", reference)
    original = artifact["jsonl"]
    async with create_connected_server_and_client_session(_server(target, reference)) as client:
        for text in [
            original.replace("201.30", "201.301"),
            original.replace(str(START + DELAY), str(START - 1)),
            original.replace(str(START + STEP * 2), str(START)),
            original.replace("SBER", "OTHER"),
            original.replace('"high":"201.30"', '"high":"201.20"'),
            original.replace("201.30", "0.00"),
            original.rstrip(),
        ]:
            assert text != original
            item = artifact | {"jsonl": text, "sha256": hashlib.sha256(text.encode()).hexdigest()}
            result = await client.call_tool(
                "catalog.import",
                QUERY | {"artifact": item, "idempotency_key": "bad"},
            )
            assert result.isError
        wrong = artifact | {"sha256": "0" * 64}
        assert (
            await client.call_tool(
                "catalog.import",
                QUERY | {"artifact": wrong, "idempotency_key": "bad"},
            )
        ).isError
    assert not list(target.rglob("*.parquet"))


def _history_request(tool: str, origin: str | None) -> dict:
    selection = {} if origin is None else {"source": origin}

    if tool == "catalog.import":
        return QUERY | {
            "artifact": {
                "first_close_ns": str(START),
                "last_close_ns": str(START + 2 * STEP),
                **selection,
            },
            "idempotency_key": "import",
        }
    return QUERY | {
        "left_ns": str(START),
        "right_ns": str(START + 2 * STEP),
        "idempotency_key": "repair",
        **selection,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode",
    ["download", "omission", "inside", "between", "conflict", "changed_lot", "missing"],
)
@pytest.mark.parametrize("origin", ["tbank_sandbox", "moex_iss"])
async def test_gap_repair(
    tmp_path: Path,
    reference: Catalog,
    share_definition: dict,
    mode: str,
    origin: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Fill only missing bars with price, lot and receipt evidence from the source.
    """
    if mode == "changed_lot":
        share_definition = share_definition | {"lot": 100}
    provider, shares = TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 100)
    market = Mock(spec=TBankHistoryClient)
    market.moex_shares = AsyncMock(return_value=(provider, shares))
    snapshot = Mock()
    source = [_bar(0), _bar(1), _bar(2)]
    if mode == "conflict":
        source[0] = _bar(0, "201.31")

    if mode == "omission":
        source.pop(1)
    snapshot.replay.return_value = source
    snapshot.to_archive.return_value = (hashlib.sha256(b"native").hexdigest(), b"native")
    market.history = AsyncMock(return_value=snapshot)
    iss = Mock()
    iss.history = AsyncMock(return_value=snapshot)
    monkeypatch.setattr(catalog_write, "MoexHistoryClient", Mock(return_value=iss))
    target = tmp_path / "stage"
    server = _server(target, reference, market)
    catalog = ParquetDataCatalog(str(target))
    if mode == "between":
        catalog.write_bars([_bar(0)])
        catalog.write_bars([_bar(2)])
    elif mode == "omission":
        catalog.write_bars([_bar(0), _bar(1), _bar(2)])
    elif mode != "download":
        catalog.write_bars([_bar(0), _bar(2)] if mode != "missing" else [_bar(0)])
    before = catalog.query_bars([SERIES])
    tool = "catalog.import" if mode == "download" else "market.gap_repair"
    args = _history_request(tool, None if origin == "tbank_sandbox" else origin)

    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool(tool, args)
        if mode in {"conflict", "changed_lot", "missing", "omission"}:
            assert result.isError
            assert catalog.query_bars([SERIES]) == before
            return
        assert result.structuredContent is not None
        assert result.structuredContent["inserted"] == (3 if mode == "download" else 1)
        assert result.structuredContent["source"] == origin
        assert (
            await client.call_tool(tool, _history_request(tool, origin))
        ).structuredContent == result.structuredContent
        other = "moex_iss" if origin == "tbank_sandbox" else "tbank_sandbox"
        assert (await client.call_tool(tool, _history_request(tool, other))).isError
        assert market.history.await_count == int(origin == "tbank_sandbox")
        assert iss.history.await_count == int(origin == "moex_iss")
        snapshot.replay.assert_called_once_with(assumed_delay_ns=DELAY)
    assert catalog.query_bars([SERIES]) == source


@pytest.mark.asyncio
async def test_intraday_intervals_round_trip(tmp_path: Path, reference: Catalog) -> None:
    """
    Keep independent native periods in discovery, gap checks and catalog writes.
    """
    source = tmp_path / "source"
    target = tmp_path / "staging"
    await asyncio.to_thread(source.mkdir)
    catalog = ParquetDataCatalog(str(source))

    intervals = {
        "1-MINUTE": 1,
        "2-MINUTE": 2,
        "3-MINUTE": 3,
        "5-MINUTE": 5,
        "10-MINUTE": 10,
        "15-MINUTE": 15,
        "30-MINUTE": 30,
        "1-HOUR": 60,
        "2-HOUR": 120,
        "4-HOUR": 240,
    }

    price = Price.from_str("201.30")

    for interval, minutes in intervals.items():
        kind = BarType.from_str(f"{QUERY['instrument_id']}-{interval}-LAST-EXTERNAL")
        events = [START + i * STEP * minutes for i in [0, 1, 3]]
        catalog.write_bars(
            [
                Bar(kind, price, price, price, price, Quantity.from_int(20), ts, ts + DELAY)
                for ts in events
            ],
        )

    reader = FastMCP("reader")
    register(reader, reference, source)
    async with (
        create_connected_server_and_client_session(reader) as first,
        create_connected_server_and_client_session(_server(target, reference)) as second,
    ):
        for interval, minutes in intervals.items():
            query = QUERY | {
                "interval": interval,
                "start_ns": str(START),
                "end_ns": str(START + 4 * STEP * minutes),
            }
            result = await first.call_tool("catalog.export", query)
            assert result.structuredContent is not None
            args = QUERY | {
                "interval": interval,
                "artifact": result.structuredContent,
                "idempotency_key": f"stage-{minutes}",
            }
            receipt = await second.call_tool("catalog.import", args)
            assert not receipt.isError, receipt.content
            dataset = await second.call_tool("research.data", query | {"as_of_ns": query["end_ns"]})
            assert dataset.structuredContent is not None
            assert dataset.structuredContent["gaps"] == 1
            assert dataset.structuredContent["max_step_ns"] == str(2 * STEP * minutes)
        listed = await second.call_tool("catalog.series", {})
        assert listed.structuredContent is not None
        assert {item["interval"] for item in listed.structuredContent["result"]} == set(intervals)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("family", "board", "exchange_board"),
    [("Futures", "SPBFUT", "RFUD"), ("Options", "SPBOPT", "ROPD")],
)
async def test_derivative_import(
    tmp_path: Path,
    reference: Catalog,
    monkeypatch: pytest.MonkeyPatch,
    family: str,
    board: str,
    exchange_board: str,
) -> None:
    """
    Require an exchange card and contract window, with no broker history fallback.
    """
    from nautilus_mcp import market

    key = f"TEST-{board}.MOEX"
    row = reference.rows[0].model_copy(
        update={
            "native_id": key,
            "family": family,
            "board": board,
            "ticker": "TEST",
            "broker_lot": 1,
        },
    )
    source = tmp_path / "listing"
    source.write_text(row.model_dump_json(), encoding="utf-8")
    broker = Mock(spec=TBankHistoryClient)
    exchange = Mock()
    card = Mock()
    describe = AsyncMock(return_value=(card, None))
    monkeypatch.setattr(market, "_describe", describe)
    monkeypatch.setattr(catalog_write, "MoexHistoryClient", Mock(return_value=exchange))
    snapshot = Mock()
    kind = BarType.from_str(f"{key}-1-MINUTE-LAST-EXTERNAL")
    bar = _bar(0)

    snapshot.replay.return_value = [
        Bar(kind, bar.open, bar.high, bar.low, bar.close, bar.volume, START, START + DELAY),
    ]

    snapshot.to_archive.return_value = (hashlib.sha256(b"native").hexdigest(), b"native")
    exchange.history = AsyncMock(return_value=snapshot)
    server = _server(tmp_path / "stage", Catalog(source), broker)
    args = _history_request("catalog.import", "moex_iss") | {"instrument_id": key}
    async with create_connected_server_and_client_session(server) as client:
        result = await client.call_tool("catalog.import", args)
        assert result.structuredContent
        assert result.structuredContent["inserted"] == 1
        describe.assert_awaited_once_with(exchange, exchange_board, "TEST")
        assert card.check_bar_window.call_args.args[:2] == (START - STEP, START + 2 * STEP)
        card.check_bar_window.side_effect = ValueError("expired")
        assert (await client.call_tool("catalog.import", args | {"idempotency_key": "bad"})).isError
        assert exchange.history.await_count == 1
        assert not broker.mock_calls


@pytest.mark.asyncio
async def test_publish_resolves_missing_equity(
    tmp_path: Path,
    reference: Catalog,
    share_definition: dict,
) -> None:
    """
    Build one verified instrument on demand and keep the original receipt on retry.
    """
    staging = tmp_path / "stage"
    staging.mkdir()
    broker = Mock(spec=TBankHistoryClient)

    broker.moex_shares = AsyncMock(
        return_value=TBankInstrumentProvider.from_shares(json.dumps([share_definition]), 1),
    )

    server = FastMCP()
    catalog_write.register_publications(
        server,
        staging,
        reference,
        broker,
        DELAY,
        jobs=tmp_path / "jobs.db",
    )
    query = {"data": {"series": [QUERY | {"kind": "bars"}]}}
    async with create_connected_server_and_client_session(server) as client:
        bad = await client.call_tool("catalog.publish", query)
        assert bad.isError
        assert bad.structuredContent
        assert bad.structuredContent["code"] == "INVALID_ARGUMENT"
        assert SERIES in bad.structuredContent["reason"]
        broker.moex_shares.assert_not_called()
        ParquetDataCatalog(str(staging)).write_bars([_bar(0), _bar(1)])
        result = await client.call_tool("catalog.publish", query)
        assert not result.isError, result.content
        assert result.structuredContent
        assert result.structuredContent["catalog_revision"] == result.structuredContent["sha256"]
        retry = await client.call_tool("catalog.publish", query)
        assert retry.structuredContent == result.structuredContent
        broker.moex_shares.assert_awaited_once()


@pytest.mark.asyncio
async def test_import_range(
    tmp_path: Path,
    reference: Catalog,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Retry transient failure and resume a split import using durable window receipts.
    """
    market = Mock(spec=TBankHistoryClient)
    server = _server(tmp_path / "range", reference, market)
    first, second = [_bar(0)], [_bar(1440)]
    history = AsyncMock(side_effect=[OSError("timeout"), (first, b"first"), (second, b"second")])
    monkeypatch.setattr(catalog_write, "_history", history)
    args = QUERY | {
        "idempotency_key": "bulk",
        "window": {"first_close_ns": str(START), "last_close_ns": str(START + 1440 * STEP)},
    }
    async with create_connected_server_and_client_session(server) as client:
        for _ in range(2):
            reply = await client.call_tool("catalog.import_range", args)
            assert not reply.isError
            result = reply.structuredContent
            assert result["complete"]
            assert result["inserted"] == 2
            assert len(result["pages"]) == 2
            assert int(result["pages"][0]["last_close_ns"]) + STEP == int(
                result["pages"][1]["first_close_ns"],
            )
    assert history.await_count == 3

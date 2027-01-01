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
Check on-demand MOEX data without broker or network credentials.
"""

import hashlib
import io
import json
from pathlib import Path
from unittest.mock import Mock
from zipfile import ZipFile

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from nautilus_mcp import order_logs
from nautilus_mcp.history import register_history
from nautilus_mcp.order_logs import register_order_logs

from nautilus_trader.persistence import ParquetDataCatalog


def _zip(member: str = "OrderLog20241001.txt") -> bytes:
    lines = [
        "NO,SECCODE,BUYSELL,TIME,ORDERNO,ACTION,PRICE,VOLUME,TRADENO,TRADEPRICE",
        "1,SBER,S,100000000001,10,1,71.25,200,,",
        "2,SBER,B,100000000002,11,1,71.20,30,,",
        "3,SBERP,S,100000000003,10,1,51.25,200,,",
    ]

    for n in range(101):
        lines.extend(
            [
                f"{4 + n * 3},SBER,B,100001000000,{20 + n},1,0,1,,",
                f"{5 + n * 3},SBER,B,100001000000,{20 + n},2,0,1,{1000 + n},71.25",
                f"{6 + n * 3},SBER,S,100001000000,10,2,71.25,1,{1000 + n},71.25",
            ],
        )
    lines.append("401,SBER,B,100002000000,11,0,71.20,30,,")
    stream = io.BytesIO()
    with ZipFile(stream, "w") as archive:
        archive.writestr(member, b"\xff\xfe" + "\r\n".join(lines).encode("utf-16-le"))
    return stream.getvalue()


def _source(data: bytes) -> dict[str, object]:
    return {
        "instrument_id": "SBER-TQBR.MOEX",
        "trading_date": "2024-10-01",
        "archive_sha256": hashlib.sha256(data).hexdigest(),
        "price_increment": "0.01",
        "interval_secs": 1,
        "levels": 10,
        "assumed_delay_ns": "10",
    }


def _server(path: Path, sources: list[dict[str, object]]) -> FastMCP:
    index = path / "index.json"
    index.write_text(json.dumps(sources), encoding="utf-8")
    server = FastMCP("order-logs")
    register_order_logs(server, index)
    return server


@pytest.mark.asyncio
async def test_market_order_log_lazy_download_and_exact_concurrent_prints(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Check the host, cutoffs and pagination of equal-time prints.
    """
    data = _zip()
    connect = Mock()
    response = connect.return_value.getresponse.return_value
    response.status = 200
    response.length = len(data)
    response.read1.side_effect = [data, b""]
    monkeypatch.setattr(order_logs, "HTTPSConnection", connect)
    source = _source(data) | {"moex_file_id": 21686, "sample": True}
    other = source | {"instrument_id": "SBERP-TQBR.MOEX"}
    server = _server(tmp_path, [source, other])

    async with create_connected_server_and_client_session(server) as client:
        listing = await client.call_tool("catalog.order_logs", {})
        assert listing.structuredContent
        first, second = listing.structuredContent["result"]
        args = {"log_id": first["log_id"], "kind": "depth"}
        invalid = await client.call_tool("market.order_log", args | {"log_id": "0" * 64})
        assert invalid.isError
        connect.assert_not_called()
        result = await client.call_tool("market.order_log", args)
        page = result.structuredContent
        assert page
        assert page["count"] == 2
        assert page["excess_executions"] == 0
        assert not page["completeness_verified"]
        assert page["source"]["sample"]
        assert [row["asks"][0]["size"] for row in page["rows"]] == ["200", "99"]
        assert [row["sequence"] for row in page["rows"]] == ["2", "306"]
        cut = page["last_init_ns"]
        quotes = await client.call_tool(
            "market.order_log",
            args | {"kind": "quotes", "end_ns": cut},
        )
        assert quotes.structuredContent
        assert quotes.structuredContent["count"] == 1
        assert quotes.structuredContent["rows"][0]["ask_size"] == "200"
        trades = args | {"kind": "trades", "start_ns": page["first_init_ns"]}
        events = await client.call_tool("market.order_log", trades)
        batch = events.structuredContent
        assert batch
        assert batch["count"] == 101
        assert batch["next_offset"] == 100
        assert batch["excess_executions"] is None
        assert len(batch["rows"]) == 100
        tail = await client.call_tool("market.order_log", trades | {"offset": 100})
        assert tail.structuredContent
        assert tail.structuredContent["next_offset"] is None
        assert tail.structuredContent["rows"][0]["trade_id"] == "1100"
        empty = await client.call_tool("market.order_log", args | {"log_id": second["log_id"]})
        assert empty.structuredContent
        assert empty.structuredContent["count"] == 0
        connect.assert_called_once_with("fs.moex.com", timeout=12)
        assert connect.return_value.request.call_args.args == (
            "GET",
            "/f/21686/orderlog20241001.zip",
        )
        connect.return_value.close.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["digest", "date", "missing", "limit", None])
async def test_local_order_log_rejects_unverified_content(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str | None,
) -> None:
    """
    Reject tampering, missing files, date mismatches and oversized uncompressed members.
    """
    data = _zip("OrderLog20241002.txt") if failure == "date" else _zip()
    source = _source(data)

    if failure == "limit":
        monkeypatch.setattr(order_logs, "MAX_CSV", 8)

    if failure != "missing":
        path = tmp_path / f"{source['archive_sha256']}.zip"
        path.write_bytes(data + b"x" if failure == "digest" else data)
    server = _server(tmp_path, [source])

    async with create_connected_server_and_client_session(server) as client:
        listing = await client.call_tool("catalog.order_logs", {})
        assert listing.structuredContent
        key = listing.structuredContent["result"][0]["log_id"]
        result = await client.call_tool("market.order_log", {"log_id": key, "kind": "depth"})
        assert result.isError == (failure is not None)
        assert str(tmp_path) not in str(result.content)


def test_order_log_index_pins_replay_and_refuses_urls(tmp_path: Path) -> None:
    """
    Fail startup for duplicate policies, arbitrary network sources or invalid grids.
    """
    source = _source(_zip())
    with pytest.raises(ValueError, match="Duplicate"):
        _server(tmp_path, [source, source])
    with pytest.raises(ValueError, match="price increment"):
        _server(tmp_path, [source | {"price_increment": "0"}])
    with pytest.raises(ValueError, match="Extra inputs"):
        _server(tmp_path, [source | {"url": "https://example.com"}])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("board", "member", "system"),
    [
        ("TQOB", "OrderLog_20241001_OFZ.txt", ""),
        ("TQCB", "OrderLog_20241001_EuroBonds.txt", ""),
        ("CETS", "OrderLog20241001.txt", ""),
        ("SPBFUT", "OrderLog20241001_A/20241001_fut_ord.csv", "F"),
        ("SPBOPT", "OrderLog20241001_A/20241001_opt_ord.csv", "C"),
    ],
)
async def test_order_log_selects_board_member(
    tmp_path: Path,
    board: str,
    member: str,
    system: str,
) -> None:
    """
    Read only the pinned market and retain event dates and exchange sequence semantics.
    """
    if system:
        lines = [
            "#SYMBOL,SYSTEM,TYPE,MOMENT,ID,ACTION,PRICE,VOLUME,ID_DEAL,PRICE_DEAL",
            f"TEST,{system},S,20240930190500001,10,1,71.25,200,,",
            f"TEST,{system},B,20240930190500002,11,1,71.20,30,,",
            f"TEST,{system},B,20241001100000000,11,0,71.20,30,,",
        ]
    else:
        lines = [
            "NO,SECCODE,BUYSELL,TIME,ORDERNO,ACTION,PRICE,VOLUME,TRADENO,TRADEPRICE",
            "1,TEST,S,100000000001,10,1,71.25,200,,",
            "2,TEST,B,100000000002,11,1,71.20,30,,",
            "3,TEST,B,100001000000,11,0,71.20,30,,",
        ]
    stream = io.BytesIO()
    with ZipFile(stream, "w") as archive:
        archive.writestr(member, "\n".join(lines))
        if system:
            archive.writestr(member.replace("_ord", "_deal"), "unused")
        elif board != "CETS":
            archive.writestr("OrderLog_20241001_Bonds.txt", "unused")
    data = stream.getvalue()
    source = _source(data) | {"instrument_id": f"TEST-{board}.MOEX"}
    if board == "TQCB":
        with pytest.raises(ValueError, match="corporate_member"):
            _server(tmp_path, [source])
        source["corporate_member"] = "EuroBonds"
    (tmp_path / f"{source['archive_sha256']}.zip").write_bytes(data)
    server = _server(tmp_path, [source])
    async with create_connected_server_and_client_session(server) as client:
        listing = await client.call_tool("catalog.order_logs", {})
        assert listing.structuredContent
        key = listing.structuredContent["result"][0]["log_id"]
        result = await client.call_tool("market.order_log", {"log_id": key, "kind": "depth"})
        assert result.structuredContent
        (snapshot,) = result.structuredContent["rows"]
        assert snapshot["sequence"] == ("0" if system else "2")
        assert snapshot["asks"][0]["size"] == "200"


@pytest.mark.asyncio
async def test_l3_snapshot_preserves_orders_across_pages(tmp_path: Path) -> None:
    """
    Preserve order identity and remaining volume across a split execution batch.
    """
    raw = _zip()
    source = _source(raw)
    (tmp_path / f"{source['archive_sha256']}.zip").write_bytes(raw)
    server = _server(tmp_path, [source])
    async with create_connected_server_and_client_session(server) as client:
        listing = await client.call_tool("catalog.order_logs", {})
        assert listing.structuredContent
        key = listing.structuredContent["result"][0]["log_id"]
        pages = []

        for offset in (0, 100):
            result = await client.call_tool(
                "market.order_log",
                {"log_id": key, "kind": "deltas", "offset": offset},
            )
            assert result.structuredContent
            pages.append(result.structuredContent)
    assert pages[0]["next_offset"] == 100
    assert pages[0]["rows"][-1]["flags"] == 0
    assert pages[1]["rows"][-2]["flags"] == 128
    rows = pages[0]["rows"] + pages[1]["rows"]
    assert len(rows) == 104
    assert rows[-2]["order_id"] == "10"
    assert rows[-2]["size"] == "99"
    assert rows[-1]["action"] == "DELETE"
    assert rows[-1]["size"] == "0"
    snapshot = order_logs.build_order_log_catalog(
        tmp_path / "index.json",
        tmp_path,
        include_l3=True,
    )
    record = json.loads((snapshot / "order_logs.jsonl").read_bytes())
    assert record["deltas"] == len(rows)
    catalog = ParquetDataCatalog(str(snapshot))
    changes = catalog.query_order_book_deltas(["SBER-TQBR.MOEX"])
    assert [str(delta.sequence) for delta in changes] == [row["sequence"] for row in rows]
    assert all(delta.ts_init == delta.ts_event + 10 for delta in changes)


@pytest.mark.asyncio
async def test_order_log_snapshot_serves_typed_rows_after_source_removal(tmp_path: Path) -> None:
    """
    Query equal-time executions and depth from an independent native snapshot.
    """
    data = _zip()
    source = _source(data) | {"sample": True}
    index = tmp_path / "index.json"
    index.write_text(json.dumps([source]), encoding="utf-8")
    archive = tmp_path / f"{source['archive_sha256']}.zip"
    archive.write_bytes(data)
    snapshot = order_logs.build_order_log_catalog(index, tmp_path)
    archive.unlink()
    record = json.loads((snapshot / "order_logs.jsonl").read_text(encoding="utf-8"))
    assert record["source"]["sample"]
    assert record["source"]["archive_sha256"] == source["archive_sha256"]
    assert not record["completeness_verified"]
    assert record["excess_executions"] == 0
    assert (record["trades"], record["quotes"], record["depth"]) == (101, 2, 2)
    server = FastMCP("snapshot")
    instrument = "SBER-TQBR.MOEX"
    register_history(server, snapshot, {instrument})
    async with create_connected_server_and_client_session(server) as client:
        for kind in ("trades", "quotes", "depth"):
            coverage = await client.call_tool(
                "catalog.coverage",
                {"instrument_id": instrument, "kind": kind},
            )
            assert coverage.structuredContent
            ((start, end),) = coverage.structuredContent["result"]
            args = {"instrument_id": instrument, "start_ns": start, "end_ns": str(int(end) + 1)}
            result = await client.call_tool(f"market.{kind}", args)
            assert result.structuredContent
            rows = result.structuredContent["result"]
            assert len(rows) == min(record[kind], 100)
            if kind == "trades":
                tail = await client.call_tool("market.trades", args | {"offset": 100})
                assert tail.structuredContent
                assert tail.structuredContent["result"][0]["trade_id"] == "1100"
            elif kind == "depth":
                assert [row["sequence"] for row in rows] == ["2", "306"]
            else:
                assert [row["ask_size"] for row in rows] == ["200", "99"]


def test_order_log_snapshot_failure_preserves_previous_generation(tmp_path: Path) -> None:
    """
    Reject duplicate policies and remove partial output after a later archive fails.
    """
    data = _zip()
    source = _source(data)
    index = tmp_path / "index.json"
    index.write_text(json.dumps([source]), encoding="utf-8")
    (tmp_path / f"{source['archive_sha256']}.zip").write_bytes(data)
    first = order_logs.build_order_log_catalog(index, tmp_path)
    manifest = (first / "order_logs.jsonl").read_bytes()

    for other in ({"levels": 2}, {"trading_date": "2024-10-02"}):
        index.write_text(json.dumps([source, source | other]), encoding="utf-8")
        with pytest.raises(ValueError, match=r"one replay policy|Unexpected order log member"):
            order_logs.build_order_log_catalog(index, tmp_path)
        assert list(tmp_path.glob("moex-*")) == [first]
        assert (first / "order_logs.jsonl").read_bytes() == manifest


def test_snapshot_downloads_shared_bond_archive_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Verify both selected members independently within one pinned download.
    """
    stream = io.BytesIO()
    with ZipFile(stream, "w") as archive:
        for member, ticker in (("OFZ", "GOV"), ("EuroBonds", "CORP")):
            archive.writestr(
                f"OrderLog_20241001_{member}.txt",
                "NO,SECCODE,BUYSELL,TIME,ORDERNO,ACTION,PRICE,VOLUME,TRADENO,TRADEPRICE\n"
                f"1,{ticker},B,100000000000,1,1,90,1,,\n"
                f"2,{ticker},B,100001000000,1,0,90,1,,\n",
            )
    download = Mock(return_value=stream.getvalue())
    monkeypatch.setattr(order_logs, "_download", download)
    source = _source(stream.getvalue()) | {"moex_file_id": 21684}
    index = tmp_path / "index.json"
    index.write_text(
        json.dumps(
            [
                source | {"instrument_id": "GOV-TQOB.MOEX"},
                source | {"instrument_id": "CORP-TQCB.MOEX", "corporate_member": "EuroBonds"},
            ],
        ),
        encoding="utf-8",
    )
    snapshot = order_logs.build_order_log_catalog(index, tmp_path)
    download.assert_called_once()
    records = (snapshot / "order_logs.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(row)["depth"] for row in records] == [1, 1]


@pytest.mark.asyncio
async def test_fractional_contracts_keep_archive_identity_and_storage_precision(
    tmp_path: Path,
) -> None:
    """
    Replay calls and puts from a shared file without changing exchange codes.
    """
    lines = [
        "#SYMBOL,SYSTEM,TYPE,MOMENT,ID,ACTION,PRICE,VOLUME,ID_DEAL,PRICE_DEAL",
        "NG2.8BV4,P,B,20240930190500000,1,1,0.10100,1,,",
        "NG2.8BJ4,C,B,20240930190500001,2,1,0.20200,2,,",
        "NG2.8BV4,P,B,20240930190501000,1,0,0.10100,1,,",
        "NG2.8BJ4,C,B,20240930190501000,2,0,0.20200,2,,",
    ]

    stream = io.BytesIO()
    with ZipFile(stream, "w") as archive:
        archive.writestr("OrderLog20241001_A/20241001_opt_ord.csv", "\n".join(lines))
    data = stream.getvalue()
    source = _source(data) | {
        "price_increment": "0.00001",
        "price_increment_basis": "storage_precision",
    }
    sources = [source | {"instrument_id": f"NG2.8{code}4-SPBOPT.MOEX"} for code in ("BJ", "BV")]
    (tmp_path / f"{source['archive_sha256']}.zip").write_bytes(data)
    server = _server(tmp_path, sources)
    snapshot = order_logs.build_order_log_catalog(tmp_path / "index.json", tmp_path)
    catalog = ParquetDataCatalog(str(snapshot))

    async with create_connected_server_and_client_session(server) as client:
        for record, price in zip(sources, ("0.20200", "0.10100"), strict=True):
            name = str(record["instrument_id"])
            (stored,) = catalog.query_order_book_depths([name])
            assert str(stored.bids[0].price) == price
            listing = await client.call_tool("catalog.order_logs", {"instrument_id": name})
            assert listing.structuredContent
            (entry,) = listing.structuredContent["result"]
            assert entry["price_increment_basis"] == "storage_precision"
            response = await client.call_tool(
                "market.order_log",
                {"log_id": entry["log_id"], "kind": "depth"},
            )
            assert response.structuredContent
            assert response.structuredContent["rows"][0]["bids"][0]["price"] == price

    for invalid in ("NG2..8BV4-SPBOPT", "NG2.8BV4-SPBFUT", "../NG2.8BV4-SPBOPT", "ABC.X-SPBOPT"):
        with pytest.raises(ValueError, match="instrument_id"):
            _server(tmp_path, [source | {"instrument_id": f"{invalid}.MOEX"}])


@pytest.mark.asyncio
async def test_scan_shares_verified_partition_and_respects_receipt_boundaries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Preserve simultaneous prints and isolate replay policies within one member.
    """
    data = _zip()
    source = _source(data) | {"sample": True}
    (tmp_path / f"{source['archive_sha256']}.zip").write_bytes(data)
    other = source | {"instrument_id": "SBERP-TQBR.MOEX"}
    native = Mock(wraps=order_logs.MoexHistoryClient)
    monkeypatch.setattr(order_logs, "MoexHistoryClient", native)
    server = _server(tmp_path, [source, other, source | {"assumed_delay_ns": "20"}])

    async with create_connected_server_and_client_session(server) as client:
        filters = {
            "board": "TQBR",
            "trading_date": "2024-10-01",
            "archive_sha256": source["archive_sha256"],
        }

        listing = await client.call_tool("catalog.order_logs", filters)
        assert listing.structuredContent
        a, b, delayed = (row["log_id"] for row in listing.structuredContent["result"])

        for field, value in (
            ("board", "CETS"),
            ("trading_date", "2024-10-02"),
            ("archive_sha256", "0" * 64),
        ):
            missing = await client.call_tool("catalog.order_logs", filters | {field: value})
            assert missing.structuredContent
            assert not missing.structuredContent["result"]

        for invalid in ([], [a, a], [a, delayed], [a, "0" * 64], [a] * 101):
            result = await client.call_tool("market.order_log_scan", {"log_ids": invalid})
            assert result.isError
        native.select_full_order_logs.assert_not_called()
        result = await client.call_tool("market.order_log_scan", {"log_ids": [b, a]})
        assert result.structuredContent
        empty, full = result.structuredContent["result"]
        assert empty["log_id"] == b
        assert empty["first_init_ns"] is None
        assert empty["max_spread"] is None
        assert empty["volume"] == "0"
        assert full["log_id"] == a
        assert full["sample"]
        assert not full["completeness_verified"]
        assert full["trades"] == 101
        assert full["volume"] == "101"
        assert full["last_price"] == "71.25"
        assert full["max_spread"] == "0.05"
        assert (full["depth"], full["quotes"], full["one_sided"]) == (2, 2, 0)
        assert full["max_depth_gap_ns"] == "1000000000"
        assert full["excess_executions"] == 0
        args = {"log_ids": [a], "end_ns": full["first_init_ns"]}
        before = await client.call_tool("market.order_log_scan", args)
        assert before.structuredContent
        (row,) = before.structuredContent["result"]
        assert row["trades"] == row["depth"] == 0
        assert row["last_price"] is None
        assert row["excess_executions"] is None
        args.update(start_ns=full["first_init_ns"], end_ns=full["last_init_ns"])
        bounded = await client.call_tool("market.order_log_scan", args)
        assert bounded.structuredContent
        (row,) = bounded.structuredContent["result"]
        assert row["trades"] == 101
        assert row["depth"] == 1
        assert row["max_depth_gap_ns"] is None
        assert row["excess_executions"] is None
        later = await client.call_tool("market.order_log", {"log_id": delayed, "kind": "depth"})
        assert later.structuredContent
        assert int(later.structuredContent["first_init_ns"]) == int(full["first_init_ns"]) + 10
        native.select_full_order_logs.assert_called_once()


@pytest.mark.asyncio
async def test_scan_rejects_mixed_members_and_isolates_missing_symbol(tmp_path: Path) -> None:
    """
    Reject an invalid batch while keeping valid sibling records available.
    """
    data = _zip()
    source = _source(data)
    (tmp_path / f"{source['archive_sha256']}.zip").write_bytes(data)
    missing = source | {"instrument_id": "MISSING-TQBR.MOEX"}
    other = source | {"instrument_id": "OTHER-CETS.MOEX"}
    server = _server(tmp_path, [source, missing, other])
    async with create_connected_server_and_client_session(server) as client:
        listing = await client.call_tool("catalog.order_logs", {})
        assert listing.structuredContent
        a, b, c = (row["log_id"] for row in listing.structuredContent["result"])
        for ids in ([a, b], [a, c], [b]):
            result = await client.call_tool("market.order_log_scan", {"log_ids": ids})
            assert result.isError
            assert str(tmp_path) not in str(result.content)
        valid = await client.call_tool("market.order_log_scan", {"log_ids": [a]})
        assert valid.structuredContent
        assert valid.structuredContent["result"][0]["trades"] == 101
        page = await client.call_tool("market.order_log", {"log_id": a, "kind": "trades"})
        assert page.structuredContent
        assert page.structuredContent["count"] == 101
        assert (await client.call_tool("market.order_log", {"log_id": b, "kind": "trades"})).isError

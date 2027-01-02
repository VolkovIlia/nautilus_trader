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
Exercise native clearing on a deterministic three-contract L3 book.
"""

import gc
import hashlib
import json
from copy import deepcopy
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
from nautilus_mcp.moex_risk import risk_tiers
from nautilus_mcp.moex_risk import standalone_margin
from nautilus_mcp.native_run import RunSettings
from nautilus_mcp.native_run import execute
from nautilus_mcp.native_run import moex_inputs
from nautilus_mcp.research_data import DataSelection
from nautilus_mcp.research_data import publish_calendar
from nautilus_mcp.research_data import resolve_data
from nautilus_mcp.research_data import revision_root
from nautilus_mcp.research_data import snapshot_data

from examples.live.russian.calendar_spread import CalendarSpread
from nautilus_trader.model import AssetClass
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import BookAction
from nautilus_trader.model import BookOrder
from nautilus_trader.model import Currency
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import InstrumentStatus
from nautilus_trader.model import MarketStatusAction
from nautilus_trader.model import OrderBookDelta
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import RecordFlag
from nautilus_trader.model import Symbol
from nautilus_trader.persistence import ParquetDataCatalog


T = 1750000000000000000
D = 3000000000000
symbols = ["SBERF", "SRM5", "SRU5"]
ids = [InstrumentId.from_str(s + "-SPBFUT.MOEX") for s in symbols]
formula = "PriceDifferenceCurrentPointValue"


def _calendar(path: Path, *, expires: bool = False) -> dict:
    expiry = T + 30 * D + (1 if expires else 2) * 86400 * 10**9
    cat = ParquetDataCatalog(str(path))
    terms = []
    fees = []

    for sym, i in zip(symbols, ids, strict=True):
        f = FuturesContract(
            i,
            Symbol(sym),
            AssetClass.INDEX,
            "SBER",
            T - 100,
            expiry if i == ids[1] else T + 1000 * D,
            Currency.from_str("RUB"),
            0,
            Price.from_str("1"),
            Quantity.from_int(1),
            Quantity.from_int(1),
            T - 100,
            T - 100,
        )

        cat.write_instruments([f])
        terms.append(
            {
                "id": sym,
                "instrument": str(i),
                "effective_from": T - 100,
                "available_at": T - 100,
                "source_sha256": "a" * 64,
                "money": {
                    "currency": "RUB",
                    "lot_size": "1",
                    "quantity_increment": "1",
                    "price_increment": "1",
                    "quotation": {"Points": {"tick_value": "10"}},
                    "margin": {
                        "initial_buy": "150",
                        "initial_sell": "180",
                        "maintenance_buy": "100",
                        "maintenance_sell": "120",
                    },
                },
            },
        )
        fees.append(
            {
                "instrument": str(i),
                "at": T + D,
                "fee_per_unit": {"currency": "RUB", "amount_nanos": 1000000000},
                "source_sha256": "b" * 64,
                "max_age_ns": 100 * D,
            },
        )
        deltas = []

        for seq, (at, side) in enumerate(
            [(2, OrderSide.BUY), (3, OrderSide.SELL), (70, OrderSide.SELL)],
            1,
        ):
            if T + at * D >= f.expiration_ns:
                continue

            order = BookOrder(
                side,
                Price.from_str("100" if side == OrderSide.BUY else "101"),
                Quantity.from_int(10),
                seq,
            )

            deltas.append(
                OrderBookDelta(
                    i,
                    BookAction.ADD,
                    order,
                    RecordFlag.F_LAST.value,
                    seq,
                    T + at * D,
                    T + at * D,
                ),
            )
        cat.write_order_book_deltas(deltas)
    samples = []
    clearing: list[dict] = []

    for n in [20, 40, 70]:
        marks = []

        for sym, i in zip(symbols, ids, strict=True):
            if i == ids[1] and T + n * D >= expiry:
                continue

            m = {
                "instrument": str(i),
                "terms_id": sym,
                "source_sha256": "a" * 64,
                "available_at": T + n * D,
                "price": "102",
                "formula": formula,
            }

            marks.append(m)
        samples.append(
            {"at": T + n * D, "marks": [{"other": dict(m, observed_at=T + n * D)} for m in marks]},
        )

        if n != 70:
            clearing.append({"id": str(n), "at": T + n * D, "marks": marks})

    cal: dict = {
        "schema_version": "moex-futures/v1",
        "open_ns": T,
        "instruments": [{"instrument": str(i), "treatment": {"futures": formula}} for i in ids],
        "terms": terms,
        "fees": fees,
        "perpetuals": [str(ids[0])],
        "clearing": clearing,
        "samples": samples,
        "max_mark_age_ns": 0,
    }

    if expires:
        cal["cash_expiries"] = [
            {
                "instrument": str(ids[1]),
                "terms_id": symbols[1],
                "authorization_id": "expiry",
                "at": expiry,
                "available_at": expiry,
                "source_sha256": "a" * 64,
                "settlement_fee_per_contract": "2",
                "contract": {"future": {"formula": formula, "settlement_price": "104"}},
            },
        ]

    for n, session in enumerate(clearing):
        session["marks"][0]["perpetual"] = {
            "specification": {
                "secid": "SBERF",
                "from": "2025-01-01",
                "till": "2025-12-31",
                "units_per_contract": 1,
                "midpoint": "reject",
                "available_at": T - 1,
                "source_sha256": "c" * 64,
            },
            "fixing": {
                "secid": "SBERF",
                "trade_date": ["2025-06-15", "2025-06-16"][n],
                "funding_rub": "3",
                "dividend_rub": "0",
                "available_at": session["at"],
                "source_sha256": "e" * 64,
            },
        }
    return cal


def _selection(folder: Path, cal: dict) -> DataSelection:
    raw = json.dumps(cal).encode()
    key = hashlib.sha256(raw).hexdigest()
    (folder / "moex").mkdir()
    (folder / "moex" / f"{key}.json").write_bytes(raw)
    series = [{"kind": "deltas", "instrument_id": str(i)} for i in ids]
    if cal.get("quote_interval_secs"):
        series.extend({"kind": "quotes", "instrument_id": str(i)} for i in ids)

    if cal.get("modeled_book"):
        series.extend({"kind": "status", "instrument_id": str(i)} for i in ids)
        series.extend(
            {"kind": "bars", "instrument_id": str(i), "interval": cal["bar_interval"]} for i in ids
        )
    return DataSelection.model_validate({"series": series, "moex_calendar": key})


def _config() -> dict:
    return {
        "order_id_tag": "001",
        "perpetual": str(ids[0]),
        "chain": list(map(str, ids[1:])),
        "boundaries": [str(T + n * D) for n in (10, 50)],
        "roll_before_days": 2,
        "limits": {str(i): ["100", "101"] for i in ids},
        "ttl_ns": str(5 * D),
    }


def _run(
    folder: Path,
    cal: dict,
    mode: str,
    *,
    stress: bool = False,
    carry: bool = False,
    roll_min_volume: int | None = None,
) -> dict:
    selection = _selection(folder, cal)
    data = resolve_data(folder, selection, set(map(str, ids)))
    snap = folder / "snapshot"
    snap.mkdir()
    snapshot_data(folder, data, snap)

    settings = {
        "mode": mode,
        "account_type": "MARGIN",
        "book_type": "L3_MBO",
        "starting_balances": ["1000 RUB"],
        "liquidation_enabled": True,
    }

    if mode == "node":
        settings["chunk_size"] = 1

    project = {
        "strategy_path": "examples.live.russian.calendar_spread:CalendarSpread",
        "config_path": "examples.live.russian.calendar_spread:SpreadConfig",
        "config": _config(),
    }

    if cal.get("cash_expiries"):
        project["config"]["roll_before_days"] = 1

    if roll_min_volume is not None:
        project["config"]["roll_min_volume"] = roll_min_volume

    if carry:
        project["config"]["carry_to_end"] = True

    if stress:
        project["strategy_path"] = f"{__name__}:Hold"
    return execute([project], snap, data.model_dump(), settings)


class Hold(CalendarSpread):
    """
    Hold the opening pair through a margin breach.
    """

    def on_start(self) -> None:
        """
        Enter once before the adverse fixing.
        """
        self.times = self.plan.times
        self.clock.set_time_alert_ns("0", self.plan.times[0])

    def on_stop(self) -> None:
        """
        Keep the surviving inventory for reconciliation.
        """


@pytest.mark.parametrize("mode", ["node", "engine"])
@pytest.mark.parametrize(("payment", "cash"), [("3", "958000000000"), ("-3", "970000000000")])
def test_roll(tmp_path: Path, mode: str, payment: str, cash: str) -> None:
    """
    Settle two days of signed funding and roll the short once.
    """
    calendar = _calendar(tmp_path)
    for row in calendar["clearing"]:
        row["marks"][0]["perpetual"]["fixing"]["funding_rub"] = payment
    report = _run(tmp_path, calendar, mode)
    metrics = report["metrics"]
    assert metrics["closing_cash_nanos"] == cash
    assert metrics["moex_performance"]["closing_equity_nanos"] == cash
    assert metrics["commissions"] == {"RUB": "6.00"}
    assert metrics["open_positions"] == 0
    assert metrics["pending_perpetual_carry"] is True
    assert metrics["margin_calls"] == 0
    artifacts = report["artifacts"]
    assert len(artifacts["perpetual_fixings"]) == 2
    postings = artifacts["clearing_postings"]
    assert len(postings) == 4
    assert metrics["funding_debit_nanos"] == ("6000000000" if payment == "3" else "-6000000000")
    assert [row["quantity"] for row in postings if row["instrument_id"] == str(ids[0])] == [
        "1",
        "1",
    ]

    for row in postings:
        assert int(row["net_nanos"]) == int(row["variation_nanos"]) - int(
            row["funding_debit_nanos"],
        ) + int(row["dividend_credit_nanos"])
    assert [row["instrument_id"] for row in artifacts["fills"]] == [
        str(ids[n]) for n in [0, 1, 1, 2, 2, 0]
    ]
    assert len({row["account_id"] for row in artifacts["fills"]}) == 1
    samples = artifacts["moex_samples"]
    assert [row["required_collateral_nanos"] for row in samples] == [
        "0",
        "330000000000",
        "330000000000",
        "0",
    ]

    if payment == "3":
        assert samples[1]["cash_nanos"] == "985000000000"
        assert samples[2]["cash_nanos"] == "970000000000"


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_funding_triggers_liquidation(tmp_path: Path, mode: str) -> None:
    """
    Use the debited wallet at clearing for the maintenance check.
    """
    cal = _calendar(tmp_path)
    cal["clearing"][0]["marks"][0]["perpetual"]["fixing"]["funding_rub"] = "790"
    result = _run(tmp_path, cal, mode, stress=True)
    call = result["artifacts"]["margin_calls"][0]
    assert call["before_cash_nanos"] == "198000000000"
    assert call["before_maintenance_nanos"] == "220000000000"
    assert call["liquidation_fills"] == 1
    assert result["metrics"]["open_positions"] == 1


@pytest.mark.parametrize("case", ["duplicate", "missing", "late", "digest", "commission"])
def test_reject_incomplete_calendar(tmp_path: Path, case: str) -> None:
    """
    Do not infer missing funding or silently substitute generic venue settings.
    """
    cal = _calendar(tmp_path)
    mark = cal["clearing"][1]["marks"][0]
    if case == "duplicate":
        mark["perpetual"]["fixing"]["trade_date"] = "2025-06-15"

    if case == "late":
        mark["available_at"] += 1

    if case == "missing":
        del mark["perpetual"]
    sel = _selection(tmp_path, cal)
    data = resolve_data(tmp_path, sel, set(map(str, ids)))
    if case == "digest":
        (tmp_path / "moex" / f"{sel.moex_calendar}.json").write_bytes(b"{}")

    cfg = RunSettings(
        account_type="MARGIN",
        book_type="L3_MBO",
        fixed_commission="2 RUB" if case == "commission" else None,
    )

    with pytest.raises(ValueError, match=r"Duplicate|Missing|late|checksum|fee policies"):
        moex_inputs(tmp_path, data.model_dump(), cfg)


def test_dividend_is_carried_once(tmp_path: Path) -> None:
    """
    Credit only the contract held across the preceding clearing.
    """
    cal = _calendar(tmp_path)
    for row in cal["clearing"]:
        row["marks"][0]["perpetual"]["fixing"]["dividend_rub"] = "7.86"
    result = _run(tmp_path, cal, "node")
    assert result["metrics"]["dividend_credit_nanos"] == "7860000000"
    assert result["metrics"]["closing_cash_nanos"] == "965860000000"
    assert result["artifacts"]["moex_samples"][1]["cash_nanos"] == "985000000000"


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_quote_attribution_preserves_l3_fills(tmp_path: Path, mode: str) -> None:
    """
    Exclude a late quote and ignore stale samples without changing execution.
    """
    cal = _calendar(tmp_path)
    cal["quote_interval_secs"] = 1
    source = ParquetDataCatalog(str(tmp_path))
    at = T + 10 * D
    for instrument in ids:
        receipt = at + int(instrument == ids[1])
        source.write_quotes(
            [
                QuoteTick(
                    instrument,
                    Price.from_str("99"),
                    Price.from_str("103"),
                    Quantity.from_int(20),
                    Quantity.from_int(12),
                    at - 5,
                    receipt,
                ),
            ],
        )
    report = _run(tmp_path, cal, mode)
    assert report["metrics"]["closing_cash_nanos"] == "958000000000"
    assert report["metrics"]["fills_with_quotes"] == 1
    rows = report["artifacts"]["execution_quotes"]
    assert len(rows) == 6
    row = next(item for item in rows if item["quote"])
    assert row["instrument_id"] == str(ids[0])
    assert row["quote"]["ask_size"] == "12"
    assert row["quote"]["spread"] == "4"
    assert row["quote"]["cost_vs_mid"] == "0"
    assert row["quote"]["cost_vs_touch"] == "-2"


@pytest.mark.parametrize("mode", ["node", "engine"])
@pytest.mark.parametrize("case", ["cross", "tie", "thin", "different_hour", "stale"])
def test_hourly_volume_roll(tmp_path: Path, mode: str, case: str) -> None:
    """
    Only matched fresh volume can advance a roll before its deadline.
    """
    cal = _calendar(tmp_path)
    cal.update(
        modeled_book="bar_envelope",
        bar_interval="1-HOUR",
        assumptions="Synthetic one-hour volumes with resting test orders",
        source_revision="a" * 64,
    )
    catalog = ParquetDataCatalog(str(tmp_path))
    close = T + 22 * D
    volumes = [1, 9 if case == "thin" else 10, 10 if case == "tie" else 11]
    for instrument, volume in zip(ids, volumes, strict=True):
        at = close
        if instrument == ids[2] and case == "different_hour":
            at += 3600 * 10**9
        received = at + (6 * D if case == "stale" else 0)
        price = Price.from_str("100")
        catalog.write_bars(
            [
                Bar(
                    BarType.from_str(f"{instrument}-1-HOUR-LAST-EXTERNAL"),
                    price,
                    price,
                    price,
                    price,
                    Quantity.from_int(volume),
                    at,
                    received,
                ),
            ],
        )
        catalog.write_instrument_statuses(
            [
                InstrumentStatus(
                    instrument,
                    MarketStatusAction.TRADING,
                    T + D,
                    T + 2 * D,
                    is_trading=True,
                ),
            ],
        )
    report = _run(tmp_path, cal, mode, roll_min_volume=10)
    fills = report["artifacts"]["fills"]
    assert report["metrics"]["execution_valid"]
    assert report["metrics"]["open_positions"] == 0
    assert [row["instrument_id"] for row in fills] == [str(ids[n]) for n in [0, 1, 1, 2, 2, 0]]
    expected = close if case == "cross" else T + 30 * D
    assert datetime.fromisoformat(fills[2]["ts_event"]).timestamp() == expected // 10**9
    assert fills[2]["ts_event"] == fills[3]["ts_event"]


def test_roll_requires_confirmed_close(tmp_path: Path) -> None:
    """
    Do not open a replacement when the old hedge cannot be covered.
    """
    cal = _calendar(tmp_path)
    sel = _selection(tmp_path, cal)
    data = resolve_data(tmp_path, sel, set(map(str, ids)))
    config = _config()
    config["limits"][str(ids[1])][1] = "99"

    project = {
        "strategy_path": "examples.live.russian.calendar_spread:CalendarSpread",
        "config_path": "examples.live.russian.calendar_spread:SpreadConfig",
        "config": config,
    }

    with pytest.raises(RuntimeError, match="Prior spread leg did not fill"):
        execute(
            [project],
            tmp_path,
            data.model_dump(),
            {"account_type": "MARGIN", "book_type": "L3_MBO"},
        )

    # The failed callback retains a traceback through the strategy. Release its
    # thread-bound node here before the RFUD tests start executor threads.
    gc.collect()


def _rfud_fixture(tmp_path: Path, case: str) -> dict:
    cal = _calendar(tmp_path)
    cal["rfud"] = []
    if case in {"retrospective", "revised"}:
        cal["rfud_timing"] = "retrospective"

    for session in cal["clearing"]:
        at = session["at"]
        fixing = session["marks"][0]["perpetual"]["fixing"]
        day = fixing["trade_date"]
        metadata = json.dumps(["RFUD", "SBERF", day, day], separators=(",", ":")).encode()
        response = json.dumps(
            {
                "history": {
                    "columns": [
                        "BOARDID",
                        "SECID",
                        "TRADEDATE",
                        "SETTLEPRICE",
                        "SWAPRATE",
                        "SWAPRATE_CURR",
                        "OPENPOSITION",
                    ],
                    "data": [["RFUD", "SBERF", day, 102, 3, 0, None]],
                },
                "history.cursor": {
                    "columns": ["INDEX", "TOTAL", "PAGESIZE"],
                    "data": [[0, 1, 100]],
                },
            },
        ).encode()
        raw = b"ISSDAY01" + len(metadata).to_bytes(4, "little") + metadata
        raw += (
            (at + int(case in {"late", "retrospective", "revised"})).to_bytes(8, "little")
            + len(response).to_bytes(4, "little")
            + response
        )
        digest = hashlib.sha256(raw).hexdigest()
        cal["rfud"].append(
            {"board": "RFUD", "secid": "SBERF", "start": day, "end": day, "archive_sha256": digest},
        )
        (tmp_path / f"{digest}.issday").write_bytes(raw if case != "corrupt" else b"bad")
        if case in {"different", "revised"}:
            fixing["funding_rub"] = "0"
    return cal


def _observation_bytes(tmp_path: Path, page: dict, received: int, case: str) -> tuple[str, bytes]:
    history = (tmp_path / (page["archive_sha256"] + ".issday")).read_bytes()
    end = 12 + int.from_bytes(history[8:12], "little")
    scope = json.loads(history[12:end])
    scope[0] = "RFUD-OBSERVATION"
    metadata = json.dumps(scope, separators=(",", ":")).encode()
    response = json.loads(history[end + 12 :])
    if case == "missing":
        response["history"]["data"][0][4] = None

    if case == "different":
        response["history"]["data"][0][3] = 101
    body = json.dumps(response).encode()
    raw = b"ISSDAY01" + len(metadata).to_bytes(4, "little") + metadata
    raw += received.to_bytes(8, "little") + len(body).to_bytes(4, "little") + body
    return hashlib.sha256(raw).hexdigest(), raw


@pytest.mark.asyncio
async def test_provisional_rfud_capture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Archive an incomplete page without inventing a swap or losing it on retry.
    """
    from unittest.mock import AsyncMock
    from unittest.mock import Mock

    from nautilus_mcp import recording

    cal = _rfud_fixture(tmp_path, "match")
    page = cal["rfud"][0]
    received = cal["clearing"][0]["at"] - 12 * 3600 * 10**9
    digest, raw = _observation_bytes(tmp_path, page, received, "missing")
    fetch = AsyncMock(side_effect=[(digest, raw), RuntimeError("offline")])
    client = Mock(return_value=Mock(futures_observation_archive=fetch))
    client.read_futures_observation = recording.MoexHistoryClient.read_futures_observation
    monkeypatch.setattr(recording, "MoexHistoryClient", client)
    clock = Mock()
    clock.now.return_value = datetime.fromisoformat(page["start"] + "T12:00:00+03:00")
    monkeypatch.setattr(recording, "datetime", clock)
    progress = {}
    directory = tmp_path / "rfud"
    await recording._sample_rfud(directory, ids[0], progress)
    row = progress[str(ids[0])]
    assert row["latest"] == {
        "trade_date": page["start"],
        "received_ns": str(received),
        "archive_sha256": digest,
        "settle_price": "102",
        "swap_rate_rub": None,
        "provisional": True,
    }
    assert (directory / (digest + ".issobs")).read_bytes() == raw
    await recording._sample_rfud(directory, ids[0], progress)
    assert row["observations"] == 1
    assert row["attempts"] == 2
    assert row["latest"]["archive_sha256"] == digest
    assert row["last_error"] == "rfud_unavailable"


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["match", "corrupt", "different", "missing", "late", "removed"])
async def test_observe_paper_fixing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    """
    Verify the original same-day receipt again at the actual posting boundary.
    """
    from unittest.mock import AsyncMock
    from unittest.mock import Mock

    from nautilus_mcp import recording

    cal = _rfud_fixture(tmp_path, "match")
    session = cal["clearing"][0]
    at = session["at"] - 12 * 3600 * 10**9  # Same Moscow day as the RFUD observation.
    mark = session["marks"][0]
    mark["available_at"] = at - 5
    mark["perpetual"]["fixing"]["available_at"] = at - 5
    (tmp_path / "SBERF.json").write_text(json.dumps({"at": at, "mark": mark}))
    key = ids[0]
    feeds = recording._PaperFeeds(tmp_path)
    feeds.futures = [key]
    feeds.directory = tmp_path
    feed = tmp_path / "feed"
    feed.touch()
    (tmp_path / "reader").hardlink_to(feed)
    feeds.active[feed] = at - 10
    page = cal["rfud"][0]
    digest, raw = _observation_bytes(tmp_path, page, at + 1 if case == "late" else at - 2, case)
    fetch = AsyncMock(return_value=(digest, raw))
    client = Mock(return_value=Mock(futures_observation_archive=fetch))
    client.read_futures_observation = recording.MoexHistoryClient.read_futures_observation
    monkeypatch.setattr(recording, "MoexHistoryClient", client)
    clock = Mock()
    clock.monotonic.return_value = 100
    clock.time_ns.return_value = at - 1
    monkeypatch.setattr(recording, "time", clock)
    state = {}
    await feeds.funding(state)
    await feeds.funding(state)
    fetch.assert_awaited_once_with("SBERF", page["start"])
    assert not feed.read_bytes()
    progress = state["paper_funding"][str(key)]
    if case == "missing":
        assert progress["status"] == "missing_price_or_swap"

    if case == "corrupt":
        (tmp_path / (digest + ".issobs")).write_bytes(b"bad")

    if case == "removed":
        (tmp_path / "SBERF.json").unlink()
    clock.time_ns.return_value = at
    await feeds.funding(state)

    if case != "match":
        assert json.loads(feed.read_bytes()) == {"funding_error": str(key)}
        assert state["last_error"] == "invalid_paper_funding"
        return
    await feeds.funding(state)
    frame = json.loads(feed.read_bytes())
    assert frame["funding"]["available_at"] == at - 2
    assert frame["funding"]["funding_kopecks"] == 300
    assert frame["rfud_received_ns"] == str(at - 2)
    assert frame["rfud_sha256"] == digest
    assert progress["status"] == "forwarded"


@pytest.mark.parametrize("case", ["match", "late", "corrupt", "different"])
def test_paper_fixing(tmp_path: Path, case: str) -> None:
    """
    Reject late or invalid RFUD evidence and post only to eligible readers.
    """
    from nautilus_mcp.recording import _live_fixing
    from nautilus_mcp.recording import _PaperFeeds

    cal = _rfud_fixture(tmp_path, case)
    session = cal["clearing"][0]
    at = session["at"]
    data = {"mark": session["marks"][0], "at": at, "archive": cal["rfud"][0]}
    (tmp_path / "SBERF.json").write_text(json.dumps(data))
    key = ids[0]
    assert _live_fixing(tmp_path, key, at + 1, at + 2) is None
    assert _live_fixing(tmp_path, key, at - 2, at - 1) is None

    if case != "match":
        with pytest.raises(ValueError, match=r"RFUD|archive|checksum|digest"):
            _live_fixing(tmp_path, key, at - 1, at)
        return
    result = _live_fixing(tmp_path, key, at - 1, at)
    assert result
    day, frame = result
    assert day == data["archive"]["start"]
    assert frame["funding"]["funding_kopecks"] == 300
    assert frame["rfud_sha256"] == data["archive"]["archive_sha256"]
    feeds = _PaperFeeds(tmp_path)
    for name, since in (("open", at - 1), ("late", at + 1)):
        path = tmp_path / name
        path.touch()
        (tmp_path / (name + ".reader")).hardlink_to(path)
        feeds.active[path] = since
    feeds._post(key, day, frame)
    feeds._post(key, day, frame)
    with pytest.raises(ValueError, match="Conflicting"):
        feeds._post(key, day, {**frame, "rfud_sha256": "0" * 64})
    assert json.loads((tmp_path / "open").read_bytes()) == frame
    assert not (tmp_path / "late").read_bytes()


@pytest.mark.parametrize(
    "case",
    ["match", "corrupt", "late", "different", "retrospective", "revised"],
)
def test_archive_cross_check(tmp_path: Path, case: str) -> None:
    """
    Compare both funding and price before using a day in a backtest.
    """
    cal = _rfud_fixture(tmp_path, case)
    selection = _selection(tmp_path, cal)
    for archive in tmp_path.glob("*.issday"):
        archive.rename(tmp_path / "moex" / archive.name)

    if case in {"match", "retrospective"}:
        data = resolve_data(tmp_path, selection, set(map(str, ids)))
        assert not any("not cross-checked" in text for text in data.warnings)
        assert any("retrospectively" in text for text in data.warnings) == (case == "retrospective")
        jobs = tmp_path / "jobs.sqlite"
        published = publish_calendar(tmp_path, jobs, selection, set(map(str, ids)))
        root = revision_root(tmp_path, jobs, published)
        snap = tmp_path / "isolated"
        snap.mkdir()
        snapshot_data(root, published, snap)

        project = {
            "strategy_path": "examples.live.russian.calendar_spread:CalendarSpread",
            "config_path": "examples.live.russian.calendar_spread:SpreadConfig",
            "config": _config(),
        }

        cfg = {"account_type": "MARGIN", "book_type": "L3_MBO", "starting_balances": ["1000 RUB"]}
        result = execute([project], snap, published.model_dump(), cfg)
        assert result["metrics"]["rfud_verified_fixings"] == 2
        assert result["metrics"]["rfud_verification"] == cal.get("rfud_timing", "point_in_time")
        rows = result["artifacts"]["rfud_evidence"]
        assert [row["received_by_cutoff"] for row in rows] == [case == "match"] * 2
        next((snap / "moex").glob("*.issday")).write_bytes(b"tampered")
        with pytest.raises(ValueError, match=r"archive|digest"):
            execute([project], snap, published.model_dump(), cfg)
    else:
        with pytest.raises(ValueError, match=r"RFUD|archive|digest"):
            resolve_data(tmp_path, selection, set(map(str, ids)))


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_expiry_after_roll(tmp_path: Path, mode: str) -> None:
    """
    A closed front contract must not incur another settlement at expiry.
    """
    result = _run(tmp_path, _calendar(tmp_path, expires=True), mode)
    assert result["metrics"]["closing_cash_nanos"] == "958000000000"
    assert result["metrics"]["total_fills"] == 6


def test_cash_expiry_without_roll(tmp_path: Path) -> None:
    """
    Settle an outstanding short and retain only the perpetual leg.
    """
    result = _run(tmp_path, _calendar(tmp_path, expires=True), "node", stress=True)
    # First clearing 985 RUB, second funding debit 3, expiry loss 20 and expiry fee 2.
    assert result["artifacts"]["moex_samples"][2]["cash_nanos"] == "982000000000"
    assert result["metrics"]["closing_cash_nanos"] == "960000000000"
    assert result["metrics"]["open_positions"] == 1
    assert result["artifacts"]["positions"][0]["instrument_id"] == str(ids[0])


def test_dividend_after_roll_and_exit(tmp_path: Path) -> None:
    """
    Pay the retained dividend once without funding the closed position.
    """
    cal = _calendar(tmp_path)
    at = T + 70 * D
    mark = cal["clearing"][-1]["marks"][0]
    prior = mark["perpetual"]

    payment = {
        "specification": prior["specification"],
        "fixing": {
            **prior["fixing"],
            "trade_date": "2025-06-17",
            "funding_rub": "999",
            "dividend_rub": "7.86",
            "available_at": at,
        },
    }

    cal["clearing"].append(
        {"id": "exit", "at": at, "marks": [{**mark, "available_at": at, "perpetual": payment}]},
    )
    report = _run(tmp_path, cal, "node")
    final = report["artifacts"]["clearing_postings"][-1]
    assert final["quantity"] == "0"
    assert final["funding_debit_nanos"] == "0"
    assert final["dividend_credit_nanos"] == "7860000000"
    assert report["metrics"]["closing_cash_nanos"] == "965860000000"
    assert report["metrics"]["pending_perpetual_carry"] is False


@pytest.mark.parametrize("mode", ["node", "engine"])
@pytest.mark.parametrize("interim", [False, True])
def test_settle_after_last_receipt(tmp_path: Path, mode: str, *, interim: bool) -> None:
    """
    Run the final clearing timer without inventing another market event.
    """
    cal = _calendar(tmp_path)
    cal["market_end_ns"] = T + 70 * D
    cal["assumptions"] = "Scenario fees"
    at = T + 81 * D

    for fee in cal["fees"]:
        fee["max_age_ns"] = 10 * D

    marks = [{**m, "available_at": at} for m in cal["clearing"][-1]["marks"]]
    payment = marks[0]["perpetual"]
    fixing = {**payment["fixing"], "trade_date": "2025-06-17", "available_at": at}
    marks[0]["perpetual"] = {**payment, "fixing": fixing}
    cal["clearing"].append({"id": "final", "at": at, "marks": marks})
    sample = [
        {"other": {**m["other"], "available_at": at, "observed_at": at}}
        for m in cal["samples"][-1]["marks"]
    ]

    cal["samples"].append({"at": at, "marks": sample})
    if interim:
        mid = deepcopy(cal["clearing"][-1])
        mid.update(id="interim", at=at - D // 2, variation_only_for="2025-06-18")
        del mid["marks"][0]["perpetual"]
        for row in mid["marks"]:
            row["available_at"] = mid["at"]
        cal["clearing"].insert(-1, mid)
        fixing["trade_date"] = mid["variation_only_for"]
        cal["samples"].insert(
            -1,
            {
                "at": mid["at"],
                "marks": [{"other": dict(row, observed_at=mid["at"])} for row in mid["marks"]],
            },
        )
    report = _run(tmp_path, cal, mode, stress=True)
    metrics = report["metrics"]
    assert metrics["market_end_ns"] == str(T + 70 * D)
    assert metrics["settlement_end_ns"] == str(at)
    assert metrics["funding_debit_nanos"] == "9000000000"
    assert "Operator assumptions: Scenario fees" in metrics["warnings"]


def test_carry_rolled_pair(tmp_path: Path) -> None:
    """
    Retain only the perpetual and the replacement short at the end.
    """
    report = _run(tmp_path, _calendar(tmp_path), "engine", carry=True)
    assert len(report["artifacts"]["fills"]) == 4
    assert {
        row["instrument_id"]: row["signed_quantity"] for row in report["artifacts"]["positions"]
    } == {str(ids[0]): "1", str(ids[2]): "-1"}


def test_reject_stale_market_boundary(tmp_path: Path) -> None:
    """
    Reject a calendar that truncates the selected panel before its final receipt.
    """
    cal = _calendar(tmp_path)
    cal["market_end_ns"] = T + 69 * D
    sel = _selection(tmp_path, cal)
    with pytest.raises(ValueError, match="final L3 receipt"):
        resolve_data(tmp_path, sel, set(map(str, ids)))


def _intraday(path: Path) -> dict:
    cal = _calendar(path)
    first, second = cal["clearing"]
    first["marks"][0]["perpetual"]["fixing"]["trade_date"] = "2025-06-16"
    second["marks"][0]["perpetual"]["fixing"]["trade_date"] = "2025-06-17"
    mid = deepcopy(first)
    del mid["marks"][0]["perpetual"]
    mid.update(id="mid", variation_only_for="2025-06-16", at=T + 15 * D)
    for mark in mid["marks"]:
        mark.update(available_at=mid["at"], price="101")
    cal["clearing"].insert(0, mid)
    cal["samples"].insert(
        0,
        {
            "at": mid["at"],
            "marks": [{"other": dict(m, observed_at=mid["at"])} for m in mid["marks"]],
        },
    )
    return cal


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_intraday_variation(tmp_path: Path, mode: str) -> None:
    """
    Settle interim variation without duplicating daily cash carry.
    """
    cal = _intraday(tmp_path)
    cal.update(observed_l3_end_ns=T + 45 * D, assumptions="Modeled exit")
    report = _run(tmp_path, cal, mode)
    assert report["metrics"]["modeled_fills"] == 2
    assert report["metrics"]["funding_debit_nanos"] == "6000000000"
    assert len(report["artifacts"]["perpetual_fixings"]) == 2
    postings = report["artifacts"]["clearing_postings"]
    assert len(postings) == 6
    assert all(int(row["funding_debit_nanos"]) == 0 for row in postings[:2])
    assert any(int(row["variation_nanos"]) for row in postings[:2])


@pytest.mark.parametrize("mode", ["node", "engine"])
def test_intraday_dividend(tmp_path: Path, mode: str) -> None:
    """
    Pay the carried lot only once, regardless of earlier intraday variation.
    """
    cal = _intraday(tmp_path)
    for row in cal["clearing"][1:]:
        row["marks"][0]["perpetual"]["fixing"]["dividend_rub"] = "7.86"
    report = _run(tmp_path, cal, mode)
    assert report["metrics"]["dividend_credit_nanos"] == "7860000000"
    assert report["metrics"]["funding_debit_nanos"] == "6000000000"


@pytest.mark.parametrize("case", ["payment", "date", "orphan"])
def test_wrong_intraday(tmp_path: Path, case: str) -> None:
    """
    Reject orphan intraday marks and inconsistent payments.
    """
    cal = _intraday(tmp_path)
    mid, first, final = cal["clearing"]
    if case == "payment":
        mid["marks"][0]["perpetual"] = first["marks"][0]["perpetual"]
    elif case == "date":
        first["marks"][0]["perpetual"]["fixing"]["trade_date"] = "2025-06-15"
    else:
        final["variation_only_for"] = "2025-06-17"
    with pytest.raises(ValueError, match="Intraday"):
        _run(tmp_path, cal, "engine")


def test_l3_revision(tmp_path: Path) -> None:
    """
    Bind the operator calendar to the exact L3 selection.
    """
    selection = _selection(tmp_path, _intraday(tmp_path))
    instruments = set(map(str, ids))
    jobs = tmp_path / "jobs.sqlite"
    pinned = publish_calendar(tmp_path, jobs, selection, instruments)
    assert pinned.catalog_revision == pinned.sha256
    root = revision_root(tmp_path, jobs, pinned)
    selection = selection.model_copy(update={"catalog_revision": pinned.sha256})
    assert resolve_data(root, selection, instruments) == pinned
    selection = selection.model_copy(update={"catalog_revision": "0" * 64})
    with pytest.raises(ValueError, match="pinned selection"):
        resolve_data(root, selection, instruments)


def test_historical_margin() -> None:
    """
    Check tier availability and exact upward rounding.
    """
    row = ["2024-10-01", "CNY", 0.08, 0.10, 0.12, 1500000000, 7500000000, "2024-09-30 05:55:43"]

    block = {
        "columns": ["tradedate", "assetcode", "mr1", "mr2", "mr3", "lk1", "lk2", "updatetime"],
        "data": [row],
    }

    tier = risk_tiers(json.dumps({"limits": block}).encode(), row[0], {"CNY"})["CNY"]
    assert standalone_margin(tier, Decimal("13220.01"), T) == "1057.61"
    with pytest.raises(ValueError, match="unavailable"):
        standalone_margin(tier, Decimal(13220), 1)
    block["data"].append(row)
    with pytest.raises(ValueError, match="Ambiguous"):
        risk_tiers(json.dumps({"limits": block}).encode(), row[0], {"CNY"})


def test_point_in_time_ncc_categories() -> None:
    """
    Exclude post-close revisions and unrelated risk categories regardless of row order.
    """
    day = "2026-06-03"
    base = [day, "SBERF", "L", "0.406503", "0.46", "0.53", 1000000, 2000000]

    rows = [
        [*base, "2026-06-03 23:50:31"],
        [day, "SBERF", "H", "0.17", *base[4:], "2026-06-01 05:56:04"],
        [*base, "2026-06-01 05:56:04"],
        [day, "SBERF", "L", "0.38", *base[4:], "2026-05-21 05:56:04"],
    ]

    columns = ["tradedate", "assetcode", "level", "mr1", "mr2", "mr3", "lk1", "lk2", "updatetime"]
    raw = json.dumps({"rclimits": {"columns": columns, "data": rows}}).encode()
    cutoff = 1_780_500_000_000_000_000
    low = risk_tiers(raw, day, {"SBERF"}, category="L", as_of_ns=cutoff)["SBERF"]
    assert low["updated_at"] == "2026-06-01T05:56:04+03:00"
    assert low["rates"][0] == "0.406503"
    high = risk_tiers(raw, day, {"SBERF"}, category="H", as_of_ns=cutoff)["SBERF"]
    assert high["rates"][0] == "0.17"
    assert not risk_tiers(raw, day, {"SBERF"}, category="M", as_of_ns=cutoff)
    assert not risk_tiers(raw, day, {"SBERF"}, category="H", as_of_ns=1)


def test_paginated_risk() -> None:
    """
    Refuse missing pages even if the first page contains the requested asset.
    """
    day = "2026-12-01"
    pages = []

    for offset, asset in enumerate(["CNY", "SBERF"]):
        block = {
            "columns": [
                "tradedate",
                "assetcode",
                "level",
                "mr1",
                "mr2",
                "mr3",
                "lk1",
                "lk2",
                "updatetime",
            ],
            "data": [[day, asset, "H", "0.17", "0.23", "0.30", 10, 50, "2026-11-30 06:00:00"]],
        }

        cursor = {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[offset, 2, 1]]}
        pages.append(json.dumps({"rclimits": block, "rclimits.cursor": cursor}).encode())
    with pytest.raises(ValueError, match="Incomplete NCC"):
        risk_tiers(pages[0], day, {"CNY"}, category="H")
    with pytest.raises(ValueError, match="Invalid NCC page"):
        risk_tiers(pages[::-1], day, {"CNY"}, category="H")
    actual = risk_tiers(pages, day, {"SBERF"}, category="H")
    assert actual["SBERF"]["source_sha256"] == hashlib.sha256(pages[1]).hexdigest()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "match",
        "revised",
        "missing",
        "different",
        "corrupt",
        "early",
        "late",
        "unconfirmed",
        "changed",
    ],
)
async def test_recorded_rfud_at_cutoff(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    """
    Reconcile the most recent eligible recorder receipt against independent final terms.
    """
    from unittest.mock import Mock

    from nautilus_mcp import recording

    cal = _rfud_fixture(tmp_path, "match")
    session = cal["clearing"][0]
    at = session["at"] - 12 * 3600 * 10**9
    mark = session["marks"][0]
    mark["available_at"] = at - 5
    mark["perpetual"]["fixing"]["available_at"] = at - 5
    source = tmp_path / "SBERF.json"
    if case != "unconfirmed":
        source.write_text(json.dumps({"at": at, "mark": mark}))

    key = ids[0]
    feeds = recording._PaperFeeds(tmp_path)
    feeds.futures = [key]
    feeds.directory = tmp_path
    feed = tmp_path / "feed"
    feed.touch()
    (tmp_path / "reader").hardlink_to(feed)
    feeds.active[feed] = at - 10
    page = cal["rfud"][0]
    clock = Mock()
    clock.time_ns.return_value = at
    monkeypatch.setattr(recording, "time", clock)
    client = Mock(side_effect=AssertionError("Unexpected network request"))
    client.read_futures_observation = recording.MoexHistoryClient.read_futures_observation
    monkeypatch.setattr(recording, "MoexHistoryClient", client)
    observations = {}
    state = {"rfud_observations": {str(key): observations}}

    def record(received: int, mode: str) -> str:
        digest, raw = _observation_bytes(tmp_path, page, received, mode)
        recording._save_observation(tmp_path / "rfud", digest, b"bad" if mode == "corrupt" else raw)

        observations["latest"] = {
            "received_ns": str(received),
            "trade_date": page["start"],
            "archive_sha256": digest,
        }

        return digest

    if case in {"revised", "missing", "different", "corrupt"}:
        clock.time_ns.return_value = at - 2
        record(at - 3, "match")
        await feeds.funding(state)
        assert not feed.read_bytes()
        assert state["paper_funding"][str(key)]["status"] == "verified"

    received = {"early": at - 6, "late": at + 1}.get(case, at - 1)
    digest = record(received, case)
    clock.time_ns.return_value = at + 1
    await feeds.funding(state)

    if case == "unconfirmed":
        assert not feed.read_bytes()
        return

    if case not in {"match", "revised", "changed"}:
        assert json.loads(feed.read_bytes()) == {"funding_error": str(key)}
        assert state["paper_funding"][str(key)]["status"] == "missing_at_cutoff"
        return

    await feeds.funding(state)
    frame = json.loads(feed.read_bytes())
    assert frame["rfud_sha256"] == digest
    assert frame["rfud_received_ns"] == str(received)
    assert frame["funding"]["funding_kopecks"] == 300
    assert state["paper_funding"][str(key)]["source"] == "recorder"

    if case == "changed":
        mark["price"] = "103"
        source.write_text(json.dumps({"at": at, "mark": mark}))
        await feeds.funding(state)
        assert json.loads(feed.read_text().splitlines()[-1]) == {"funding_error": str(key)}


@pytest.mark.parametrize("case", ["match", "changed", "late", "overlap", "incomplete", "corrupt"])
def test_plaza_paper_panel(tmp_path: Path, case: str) -> None:
    """
    Bind an independently recorded observation to a complete exchange clearing event.
    """
    from nautilus_mcp.recording import _PaperFeeds
    from nautilus_mcp.recording import _variation_panels

    cal = _rfud_fixture(tmp_path, "match")
    mark = cal["clearing"][0]["marks"][0]
    day = cal["rfud"][0]["start"]
    at = cal["clearing"][0]["at"] - 12 * 3600 * 10**9
    spec = mark["perpetual"]["specification"]
    spec["available_at"] = at - 50
    rate = "4" if case == "changed" else "3"

    row = {
        "sess_id": 121,
        "isin_id": 1,
        "isin": "SBERF",
        "date_clr": day,
        "settl_price": "102.00",
        "swap_rate": rate,
        "index_div": "0",
    }

    event = {
        "sess_id": 121,
        "event_id": 17,
        "event_type": 3,
        "message": "clearing_data_ready",
        "server_time_ns": at - 1,
    }

    archive = json.dumps(
        {
            "stream": "FORTS_CLR_REPL",
            "received_ns": at,
            "sys_events": event,
            "fut_sess_settl": [row] if case != "incomplete" else [],
        },
    ).encode()
    digest = hashlib.sha256(archive).hexdigest()
    (tmp_path / f"{digest}.clr").write_bytes(b"bad" if case == "corrupt" else archive)
    received = at + 1 if case == "late" else at - 2
    rfud, raw = _observation_bytes(tmp_path, cal["rfud"][0], received, "match")
    (tmp_path / f"{rfud}.issobs").write_bytes(raw)
    if case == "overlap":
        (tmp_path / "SBERF.json").write_text("{}")

    bindings = {
        "sess_id": 121,
        "trade_date": day,
        "date_clr": day,
        "instruments": [
            {
                "isin_id": 1,
                "isin": "SBERF",
                "secid": "SBERF",
                "contract": {"perpetual": spec},
                "formula": mark["formula"],
                "terms_id": "perp",
            },
        ],
    }

    panel = {
        "terms": [],
        "forts_clr_repl": {
            "cutoff_ns": at - 10,
            "archive_sha256": digest,
            "bindings": bindings,
            "rfud": {"SBERF": rfud},
        },
    }

    (tmp_path / "clearing.json").write_text(json.dumps(panel))

    if case != "match":
        with pytest.raises(ValueError, match=r"RFUD|Competing|inventory|checksum"):
            _variation_panels(tmp_path)
        return
    (result,) = _variation_panels(tmp_path)
    assert result["session"]["at"] == at
    assert "perpetual" not in result["session"]["marks"][0]
    assert result["confirmation"]["event_id"] == "17"
    (payment,) = result["confirmation"]["payments"]
    assert payment["funding"]["funding_kopecks"] == 300
    assert payment["rfud_sha256"] == rfud
    feeds = _PaperFeeds(tmp_path)
    feeds.futures = [ids[0]]
    eligible, late = tmp_path / "eligible", tmp_path / "late"
    for path in (eligible, late):
        path.touch()
        path.with_suffix(".reader").hardlink_to(path)
    feeds.active = {eligible: at - 10, late: at - 9}
    progress = {}
    feeds._clear([result], progress)
    assert progress["paper_clearing"]["last_cutoff_ns"] == str(at - 10)
    assert progress["paper_clearing"]["last_posting_ns"] == str(at)
    assert json.loads(eligible.read_bytes())["clearing"] == result
    assert not late.read_bytes()


@pytest.mark.parametrize("mode", ["node", "engine"])
@pytest.mark.parametrize("interim", [True, False])
def test_exit_before_daily_fixing(
    tmp_path: Path,
    mode: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    interim: bool,
) -> None:
    """
    Intraday variation alone creates no dividend entitlement.
    """
    cal = _intraday(tmp_path) if interim else _calendar(tmp_path)
    config = _config()
    config["boundaries"] = [str(T + n * D) for n in (10, 18)]
    config["chain"] = [str(ids[1])]
    del config["limits"][str(ids[2])]
    monkeypatch.setattr(f"{__name__}._config", lambda: config)
    report = _run(tmp_path, cal, mode)
    metrics = report["metrics"]
    assert metrics["total_fills"] == 4
    assert metrics["open_positions"] == 0
    assert metrics["funding_debit_nanos"] == "0"
    assert metrics["dividend_credit_nanos"] == "0"
    variation = any(int(row["variation_nanos"]) for row in report["artifacts"]["clearing_postings"])
    assert variation is interim
    assert metrics["max_sampled_collateral_nanos"] == ("330000000000" if interim else "0")
    # Both legs (150 + 180 RUB), the closing buy reserve (150) and its fee (1).
    assert metrics["max_committed_collateral_nanos"] == "481000000000"
    assert metrics["pending_perpetual_carry"] is False

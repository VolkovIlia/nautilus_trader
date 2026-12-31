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
Verify native ISS replay and delivery to a strategy via LiveNode.
"""

import asyncio
import hashlib
import json
import struct
import sys
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path

import pytest

from nautilus_trader.adapters.russian import MOEX_ISS_CLIENT_ID
from nautilus_trader.adapters.russian import MoexCandleHistory
from nautilus_trader.adapters.russian import MoexDataClientConfig
from nautilus_trader.adapters.russian import MoexDataClientFactory
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import MoexSecurity
from nautilus_trader.adapters.russian import MoexShareBoard
from nautilus_trader.adapters.russian import MoexShareHistory
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.adapters.russian import RussianTradingCalendar
from nautilus_trader.adapters.russian import TBankDataClientConfig
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Quantity
from nautilus_trader.model import TraderId
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


START = datetime(2026, 3, 16, 7, tzinfo=UTC)
HOUR = timedelta(hours=1)
BAR_TYPE = BarType.from_str("SBER-TQBR.MOEX-1-HOUR-LAST-EXTERNAL")
SECURITY = MoexSecurity("stock", "shares", "TQBR", "SBER")
MAPPING = RussianBarMapping(BAR_TYPE, 2, 0, "1")


def _archive(
    start=START,
    precision=2,
    multiplier="1",
    volume=30,
    *,
    last_second=3599,
    second_start=None,
):
    end = start + (HOUR if second_start is None else 3 * HOUR)
    metadata = json.dumps(
        [
            "stock",
            "shares",
            "TQBR",
            "SBER",
            str(BAR_TYPE),
            precision,
            0,
            multiplier,
            start.strftime("%Y-%m-%dT%H:%M:%SZ"),
            end.strftime("%Y-%m-%dT%H:%M:%SZ"),
        ],
        separators=(",", ":"),
    ).encode()
    local_start = start + timedelta(hours=3)

    row = [
        100,
        101,
        99,
        100,
        volume,
        local_start.strftime("%Y-%m-%d %H:00:00"),
        (local_start + timedelta(seconds=last_second)).strftime("%Y-%m-%d %H:%M:%S"),
    ]

    received = int(end.timestamp()) * 10**9 + 1000

    pages = [[row]]

    if second_start is not None:
        second = local_start + timedelta(seconds=second_start)
        pages.append(
            [
                [
                    *row[:5],
                    second.strftime("%Y-%m-%d %H:%M:%S"),
                    (second + HOUR - timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S"),
                ],
            ],
        )
    pages.append([])
    archive = (
        b"ISSHIST1" + struct.pack("<I", len(metadata)) + metadata + struct.pack("<I", len(pages))
    )

    for offset, rows in enumerate(pages):
        page = json.dumps(
            {
                "candles": {
                    "columns": ["open", "high", "low", "close", "volume", "begin", "end"],
                    "data": rows,
                },
            },
        ).encode()
        archive += struct.pack("<QI", received + offset, len(page)) + page
    return archive, hashlib.sha256(archive).hexdigest()


def _load(start=START, precision=2, multiplier="1", volume=30):
    return MoexCandleHistory.from_archive(
        *_archive(start, precision, multiplier, volume),
        security=SECURITY,
        mapping=RussianBarMapping(BAR_TYPE, precision, 0, multiplier),
        start=start,
        end=start + HOUR,
    )


def test_confirm_sparse_minutes_requires_exact_independent_evidence() -> None:
    """
    Retain the latest receipt and reject partial, stale or misaligned evidence.
    """
    (hour,) = _load().replay()
    kind = BarType.from_str("SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL")
    cutoff = hour.ts_init + 100
    step = 60 * 10**9

    first = Bar(
        kind,
        hour.open,
        hour.high,
        hour.open,
        hour.high,
        Quantity.from_int(10),
        hour.ts_event - 59 * step,
        cutoff,
    )

    last = Bar(
        kind,
        hour.high,
        hour.high,
        hour.low,
        hour.close,
        Quantity.from_int(20),
        hour.ts_event,
        hour.ts_event,
    )

    confirmed = MAPPING.confirm_from_minutes(hour, [first, last], as_of_ns=cutoff)
    assert confirmed.ts_init == cutoff
    assert confirmed.ts_event == hour.ts_event
    assert confirmed.volume == hour.volume
    assert hour.ts_init < cutoff
    with pytest.raises(ValueError, match="cutoff"):
        MAPPING.confirm_from_minutes(hour, [first, last], as_of_ns=cutoff - 1)

    for invalid, reason in [
        ([], "minute evidence"),
        ([first], "OHLCV"),
        ([last, first], "minute order"),
        ([first, first, last], "minute order"),
        ([hour], "interval"),
    ]:
        with pytest.raises(ValueError, match=reason):
            MAPPING.confirm_from_minutes(hour, invalid, as_of_ns=cutoff)


def test_tqbr_daily_confirmation_keeps_session_dates_and_receipts() -> None:
    """
    Include weekend bars only when supplied in the selected session window.
    """
    day = "2026-03-16"
    first = "2026-03-15"
    received = int((START + timedelta(days=1)).timestamp()) * 10**9
    response = json.dumps(
        {
            "history": {
                "columns": [
                    "BOARDID",
                    "SECID",
                    "TRADEDATE",
                    "TRADE_SESSION_DATE",
                    "TRADINGSESSION",
                    "OPEN",
                    "HIGH",
                    "LOW",
                    "CLOSE",
                    "VOLUME",
                    "NUMTRADES",
                    "VALUE",
                ],
                "data": [["TQBR", "SBER", day, day, 3, 100, 101, 99, 100, 60, 2, 6000]],
            },
            "history.cursor": {"columns": ["INDEX", "TOTAL", "PAGESIZE"], "data": [[0, 1, 100]]},
        },
    ).encode()
    totals = MoexShareHistory.from_response(response, received, "SBER", day, day)
    monday = _load().replay()
    sunday = _load(START - timedelta(days=1)).replay()
    bars = sunday + monday
    assert totals.matches_bars(day, first, bars, as_of_ns=received)
    assert not totals.matches_bars(day, day, monday, as_of_ns=received)
    assert not totals.matches_bars(day, first, [], as_of_ns=received)
    with pytest.raises(ValueError, match="cutoff"):
        totals.matches_bars(day, first, bars, as_of_ns=received - 1)
    with pytest.raises(ValueError, match="session bar"):
        totals.matches_bars(day, day, bars, as_of_ns=received)
    with pytest.raises(ValueError, match="duplicate"):
        totals.matches_bars(day, first, sunday + sunday, as_of_ns=received)
    with pytest.raises(ValueError, match="missing TQBR"):
        totals.matches_bars(first, first, sunday, as_of_ns=received)


def test_compare_native_iss_candles_by_exchange_close() -> None:
    """
    Distinguish source values, delayed receipt and missing observations.
    """
    first = _load()
    observed = first.replay()
    simulated = first.replay(assumed_delay_ns=1)
    second = _load(START + HOUR).replay()
    start = int(START.timestamp()) * 10**9
    end = second[0].ts_event
    cutoff = second[0].ts_init
    bounds = {"start_ns": start, "end_ns": end, "as_of_ns": cutoff}
    report = MAPPING.compare_bars(observed, simulated, **bounds)
    assert report.shared == 1
    assert report.same_values
    assert report.receipt_mismatches == [observed[0].ts_event]
    revised = _load(volume=40).replay()
    report = MAPPING.compare_bars(observed, revised + second, **bounds)
    assert not report.same_values
    assert report.volume_mismatches == [observed[0].ts_event]
    assert report.candidate_only == [end]
    assert report.reference_only == report.price_mismatches == []
    with pytest.raises(ValueError, match="cutoff"):
        MAPPING.compare_bars(observed, second, **(bounds | {"as_of_ns": cutoff - 1}))
    other = BarType.from_str("OTHER-TQBR.MOEX-1-HOUR-LAST-EXTERNAL")
    with pytest.raises(ValueError, match="scope"):
        RussianBarMapping(other, 2, 0, "1").compare_bars(observed, observed, **bounds)


@pytest.mark.parametrize("last_second", [3599, 1282, 0])
def test_iss_receipt_and_exclusive_close_are_distinct(last_second: int) -> None:
    """
    Preserve the exchange close when modeling a different receipt time.
    """
    archive, digest = _archive(last_second=last_second)
    history = MoexCandleHistory.from_archive(
        archive,
        digest,
        security=SECURITY,
        mapping=MAPPING,
        start=START,
        end=START + HOUR,
    )
    assert history.to_archive() == (digest, archive)
    assert len(history.receipts) == 2
    close = int((START + HOUR).timestamp()) * 10**9
    (observed,) = history.replay()
    (modeled,) = history.replay(assumed_delay_ns=10**9)
    assert observed.ts_event == modeled.ts_event == close
    assert observed.ts_init == history.receipts[0][0] == close + 1000
    assert modeled.ts_init == close + 10**9
    assert history.replay() == [observed]


@pytest.mark.parametrize("second_start", [3599, 3600, 7200])
def test_iss_hourly_page_boundaries(second_start: int) -> None:
    """
    Reject overlapping hourly pages while allowing adjacent or missing hours.
    """
    archive, digest = _archive(second_start=second_start)

    def decode() -> MoexCandleHistory:
        return MoexCandleHistory.from_archive(
            archive,
            digest,
            security=SECURITY,
            mapping=MAPPING,
            start=START,
            end=START + 3 * HOUR,
        )

    if second_start < 3600:
        with pytest.raises(ValueError, match="overlapping ISS candles"):
            decode()
        return

    history = decode()
    assert history.to_archive() == (digest, archive)
    first, second = history.replay()
    assert second.ts_event - first.ts_event == second_start * 10**9


def test_iss_rejects_tampering_and_wrong_board() -> None:
    """
    Bind replay to the archived bytes and board.
    """
    archive, digest = _archive()
    request = {"mapping": MAPPING, "start": START, "end": START + HOUR}
    with pytest.raises(ValueError, match="digest mismatch"):
        MoexCandleHistory.from_archive(archive[:-1], digest, security=SECURITY, **request)
    with pytest.raises(ValueError, match="request mismatch"):
        MoexCandleHistory.from_archive(
            archive,
            digest,
            security=MoexSecurity("stock", "shares", "TQTF", "SBER"),
            **request,
        )


def test_iss_config_requires_explicit_cache_and_volume_convention() -> None:
    """
    Require explicit data provenance before starting the node.
    """
    with pytest.raises(ValueError, match="cache directory"):
        MoexDataClientConfig([(MAPPING, SECURITY)], offline=True)
    with pytest.raises(ValueError, match="one volume unit"):
        MoexDataClientConfig([(MAPPING, SECURITY)], terms_json="[]")


def _terms(start, lot, tick):
    timestamp = int(start.timestamp()) * 10**9

    return {
        "id": f"terms-{lot}",
        "instrument": str(BAR_TYPE.instrument_id),
        "effective_from": timestamp,
        "available_at": timestamp,
        "source_sha256": "a" * 64,
        "money": {
            "currency": "RUB",
            "lot_size": lot,
            "quantity_increment": "1",
            "price_increment": tick,
            "quotation": "CurrencyPerUnit",
            "margin": {},
        },
    }


def _dated_terms():
    return json.dumps(
        [
            _terms(START, "1", "0.01") | {"effective_to": int((START + HOUR).timestamp()) * 10**9},
            _terms(START + HOUR, "10", "0.001"),
        ],
    )


@pytest.mark.skipif(sys.platform == "win32", reason="ISS disk cache requires Unix")
@pytest.mark.asyncio
async def test_direct_iss_history_and_bars_share_verified_cache(tmp_path: Path) -> None:
    """
    Preserve original receipts and enforce request identity before replay.
    """
    client = MoexHistoryClient()
    end = START + HOUR
    original = _load()
    original.publish_to_cache(tmp_path)

    for fetch in (client.history, client.bars):
        with pytest.raises(ValueError, match="requires a cache directory"):
            await fetch(SECURITY, MAPPING, START, end, 2, offline=True)
        with pytest.raises(RuntimeError, match="page budget"):
            await fetch(SECURITY, MAPPING, START, end, 1, cache_directory=tmp_path, offline=True)

        for mapping, stop in (
            (MAPPING, end + HOUR),
            (RussianBarMapping(BAR_TYPE, 2, 0, "10"), end),
        ):
            with pytest.raises(RuntimeError, match="offline ISS historical cache miss"):
                await fetch(
                    SECURITY,
                    mapping,
                    START,
                    stop,
                    2,
                    cache_directory=tmp_path,
                    offline=True,
                )

    restored = await client.history(
        SECURITY,
        MAPPING,
        START,
        end,
        2,
        cache_directory=tmp_path,
        offline=True,
    )
    assert restored.to_archive() == original.to_archive()
    assert restored.receipts == original.receipts
    bars = await client.bars(
        SECURITY,
        MAPPING,
        START,
        end,
        max_pages=2,
        cache_directory=tmp_path,
        offline=True,
    )
    assert bars == original.replay()
    assert bars[0].ts_init == original.replay()[0].ts_init


@pytest.mark.skipif(sys.platform == "win32", reason="ISS disk cache requires Unix")
@pytest.mark.asyncio
async def test_dated_iss_history_keeps_segment_identity_and_page_budget(tmp_path: Path) -> None:
    """
    Fail closed on cache misses and apply a single page budget across terms.
    """
    first = _load()
    first.publish_to_cache(tmp_path)
    client = MoexHistoryClient()

    async def read(pages):
        return await client.dated_history(
            SECURITY,
            MAPPING,
            START,
            START + 2 * HOUR,
            terms_json=_dated_terms(),
            volume_unit="lots",
            max_pages=pages,
            cache_directory=tmp_path,
            offline=True,
        )

    with pytest.raises(RuntimeError, match="offline ISS historical cache miss"):
        await read(4)
    second = _load(START + HOUR, 3, "10")
    second.publish_to_cache(tmp_path)
    with pytest.raises(RuntimeError, match="page budget"):
        await read(3)
    records = await read(4)
    assert [(name, digest) for name, digest, _ in records] == [
        ("terms-1", "a" * 64),
        ("terms-10", "a" * 64),
    ]
    assert [history.to_archive() for _, _, history in records] == [
        first.to_archive(),
        second.to_archive(),
    ]


@pytest.mark.skipif(sys.platform == "win32", reason="ISS disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize(("dated", "limit"), [(False, None), (True, None), (True, 1), (False, 3)])
async def test_live_node_delivers_iss_history_after_request_end(
    tmp_path: Path,
    dated: bool,
    limit: int | None,
) -> None:
    """
    Deliver late receipts through the native data client across a lot change.
    """
    history = _load()
    assert history.publish_to_cache(tmp_path) == history.to_archive()[0]
    with pytest.raises(ValueError, match="conflicting"):
        _load(volume=40).publish_to_cache(tmp_path)
    expected = history.replay()
    end = START + HOUR
    terms_json = None
    volume_units = None

    if dated:
        second = _load(end, 3, "10")
        second.publish_to_cache(tmp_path)
        expected.extend(second.replay())
        terms_json = _dated_terms()
        volume_units = ["lots"]
        end += HOUR

    received = []

    class Reader(Strategy):
        def on_start(self):
            self.request_bars(
                BAR_TYPE,
                start=START,
                end=end,
                limit=limit,
                client_id=MOEX_ISS_CLIENT_ID,
            )

        def on_historical_bars(self, bars):
            received.extend(bars)
            handle.stop()

    config = MoexDataClientConfig(
        [(MAPPING, SECURITY)],
        cache_directory=tmp_path,
        offline=True,
        terms_json=terms_json,
        volume_units=volume_units,
    )

    assert config.cache_directory == tmp_path
    assert config.offline is True
    node = (
        LiveNode.builder("MOEX-ISS", TraderId("ISS-042"), Environment.SANDBOX)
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
        volumes = [30, 300] if dated else [30]

        if limit is not None:
            expected = expected[-limit:]
            volumes = volumes[-limit:]
        assert received == expected
        assert [bar.volume.as_decimal() for bar in received] == volumes
        assert received[-1].ts_init > int(end.timestamp()) * 10**9
    finally:
        timeout.cancel()
        node.dispose()


def _ns(hours):
    return int((START + hours * HOUR).timestamp()) * 10**9


def _schedule(sessions, *, reject_outside_session=False):
    return RussianTradingCalendar(
        MAPPING,
        "TQBR",
        _ns(0),
        _ns(5),
        [(opening, close, _ns(0), "b" * 64) for opening, close in sessions],
        reject_outside_session=reject_outside_session,
    )


def test_data_config_readback_preserves_calendar_policy() -> None:
    """
    Recover the configured sessions from both native data client configurations.
    """
    calendar = _schedule([(_ns(0), _ns(2))])
    instruments = [(MAPPING, SECURITY)]
    plain = MoexDataClientConfig(instruments)
    assert plain.calendars is None
    assert plain.cache_directory is None
    assert plain.terms_json is None
    assert plain.volume_units is None
    assert plain.offline is False

    moex = MoexDataClientConfig(
        instruments,
        timeout_secs=12,
        max_pages=7,
        terms_json=_dated_terms(),
        volume_units=["lots"],
        calendars=[calendar],
    )

    assert moex.timeout_secs == 12
    assert moex.max_pages == 7
    assert moex.terms_json == _dated_terms()
    assert moex.volume_units == ["lots"]
    assert isinstance(moex.instruments[0][0], RussianBarMapping)
    assert isinstance(moex.instruments[0][1], MoexSecurity)
    with pytest.raises(ValueError, match="duplicate ISS volume mapping"):
        MoexDataClientConfig(
            instruments * 2,
            terms_json=_dated_terms(),
            volume_units=["lots", "native"],
        )

    tbank = TBankDataClientConfig(
        [(MAPPING, "share-uid")],
        "sandbox",
        "test-token",
        calendars=moex.calendars,
    )

    for source in (moex, tbank):
        calendars = source.calendars
        assert calendars is not None
        restored = calendars.pop()
        fresh = source.calendars
        assert fresh is not None
        assert len(fresh) == 1
        report = restored.assess(
            [],
            board="TQBR",
            start_ns=_ns(0),
            end_ns=_ns(5),
            as_of_ns=_ns(5) + 1000,
        )
        assert report.missing_full_slots == [_ns(1), _ns(2)]


@pytest.mark.asyncio
async def test_share_board_requires_explicit_status_and_rejects_future_evidence() -> None:
    """
    Preserve board-qualified symbols, decimal grids and selection order.
    """
    table = {
        "columns": ["SECID", "BOARDID", "ISIN", "SECTYPE", "LOTSIZE", "MINSTEP", "STATUS"],
        "data": [
            ["TEST-RX", "TQBR", "RU0000000001", "1", 10, 0.01, "A"],
            ["PAUSED", "TQBR", "RU0000000002", "1", 1, 1, "N"],
            ["FUND", "TQBR", "RU0000000003", "J", 1, 1, "A"],
            ["PREF", "TQBR", "RU0000000004", "2", 100, 0.00005, "A"],
        ],
    }

    raw = json.dumps({"securities": table}).encode()
    board = MoexShareBoard.from_response(raw, 123, "TQBR", ["2", "1"], ["A"])
    assert board.received_ns == 123
    assert board.source_sha256 == hashlib.sha256(raw).hexdigest()
    assert board.listings == [
        (InstrumentId.from_str("TEST-RX-TQBR.MOEX"), "RU0000000001", "1", "A", 10, "0.01"),
        (InstrumentId.from_str("PREF-TQBR.MOEX"), "RU0000000004", "2", "A", 100, "0.00005"),
    ]

    for types, statuses, reason in [
        ([], ["A"], "empty ISS selection filter"),
        (["1"], [], "empty ISS selection filter"),
        (["1", "1"], ["A"], "duplicate ISS selection code"),
        (["2"], ["N"], "empty ISS board selection"),
    ]:
        with pytest.raises(ValueError, match=reason):
            MoexShareBoard.from_response(raw, 123, "TQBR", types, statuses)
    future = MoexShareBoard.from_response(raw, 2**64 - 1, "TQBR", ["1"], ["A"])
    with pytest.raises(RuntimeError, match="future ISS board publication"):
        await TBankHistoryClient("sandbox", "test-token").moex_board_shares(future)


def test_tbank_minute_calendar_keeps_only_the_final_auction_minute() -> None:
    """
    Recover the closing minute and the auction print without filling the break.
    """
    minute = 60_000_000_000

    mapping = RussianBarMapping(
        BarType.from_str("SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL"),
        2,
        0,
        "1",
    )

    source = (_ns(0), "a" * 64)

    phases = [
        (
            "regular_trading_session_evening",
            "2026-03-16T07:00:01Z",
            "2026-03-16T07:01:59Z",
            *source,
        ),
        ("opening_auction_morning", "2026-03-16T07:50:00Z", "2026-03-16T07:59:59Z", *source),
        (
            "regular_trading_session_morning",
            "2026-03-16T08:00:00Z",
            "2026-03-16T08:01:59Z",
            *source,
        ),
    ]

    calendar = RussianTradingCalendar.from_tbank_minutes(
        mapping,
        "TQBR",
        _ns(0),
        _ns(2),
        phases,
        reject_missing_slots=True,
    )

    config = TBankDataClientConfig(
        [(mapping, "uid")],
        "sandbox",
        "test-token",
        calendars=[calendar],
    )

    calendars = config.calendars
    assert calendars is not None
    restored = calendars[0]
    report = restored.assess([], board="TQBR", start_ns=_ns(0), end_ns=_ns(2), as_of_ns=_ns(2))
    assert report.missing_full_slots == [_ns(0) + minute * i for i in [1, 2, 60, 61, 62]]

    for invalid, reason in (
        ([], "expected TQBR minute"),
        ([(phases[0][0], "2026-03-16T07:00:02Z", *phases[0][2:])], "opening offset"),
        (phases[::-1], "ordered phases"),
        ([*phases, phases[-1]], "ordered phases"),
        ([("opening_auction", *phases[1][1:])], "unsupported T-Bank minute phase"),
        (
            [(phases[1][0], phases[1][1], "2026-03-16T08:00:00Z", *source)],
            "inclusive final seconds",
        ),
        (
            [(phases[1][0], "2026-03-16T07:59:01Z", phases[1][2], *source)],
            "opening offset",
        ),
        ([(*phases[1][:-1], "bad")], "invalid or overlapping historical session"),
    ):
        with pytest.raises(ValueError, match=reason):
            RussianTradingCalendar.from_tbank_minutes(mapping, "TQBR", _ns(0), _ns(2), invalid)
    with pytest.raises(ValueError, match="expected TQBR minute"):
        RussianTradingCalendar.from_tbank_minutes(MAPPING, "TQBR", _ns(0), _ns(2), phases)
    with pytest.raises(ValueError, match="expected TQBR minute"):
        RussianTradingCalendar.from_tbank_minutes(mapping, "TQTF", _ns(0), _ns(2), phases)

    for key in ["SBER-TQBR.OTHER", "SBER-TQTF.MOEX"]:
        foreign = RussianBarMapping(BarType.from_str(f"{key}-1-MINUTE-LAST-EXTERNAL"), 2, 0, "1")
        with pytest.raises(ValueError, match="expected TQBR minute"):
            RussianTradingCalendar.from_tbank_minutes(foreign, "TQBR", _ns(0), _ns(2), phases)


def test_calendar_breaks_partial_sessions_and_cutoff() -> None:
    """
    Distinguish an untraded slot from a break and a short opening period.
    """
    calendar = _schedule([(_ns(0), _ns(2)), (_ns(3) + 1, _ns(5))])
    bars = [_load(START + i * HOUR).replay()[0] for i in [0, 2, 3, 4]]
    request = {"board": "TQBR", "start_ns": _ns(0), "end_ns": _ns(5), "as_of_ns": _ns(5) + 1000}
    report = calendar.assess(bars, **request)
    assert report.expected_full_slots == 3
    assert report.observed_full_slots == 2
    assert report.missing_full_slots == [_ns(2)]
    assert report.outside_session == [_ns(3)]
    assert report.partial_or_unaligned == [_ns(4)]
    with pytest.raises(ValueError, match="information cutoff"):
        calendar.assess(bars, **(request | {"as_of_ns": _ns(5)}))
    with pytest.raises(ValueError, match="does not cover"):
        calendar.assess(bars, **(request | {"board": "TQTF"}))
    with pytest.raises(ValueError, match="does not cover"):
        calendar.assess([], **(request | {"as_of_ns": _ns(4)}))


def test_calendar_requires_source_and_unambiguous_sessions() -> None:
    """
    Reject malformed or overlapping evidence and duplicate policies for both factories.
    """
    with pytest.raises(ValueError, match="overlapping"):
        _schedule([(_ns(0), _ns(2)), (_ns(1), _ns(4))])
    with pytest.raises(ValueError, match="invalid"):
        RussianTradingCalendar(
            MAPPING,
            "TQBR",
            _ns(0),
            _ns(5),
            [(_ns(0), _ns(1), _ns(0), "invalid")],
        )
    calendar = _schedule([])
    with pytest.raises(ValueError, match="duplicate calendar"):
        MoexDataClientConfig([(MAPPING, SECURITY)], calendars=[calendar, calendar])
    with pytest.raises(ValueError, match="duplicate calendar"):
        TBankDataClientConfig(
            [(MAPPING, "share-uid")],
            "sandbox",
            "test-token",
            calendars=[calendar, calendar],
        )


@pytest.mark.skipif(sys.platform == "win32", reason="ISS disk cache requires Unix")
@pytest.mark.asyncio
@pytest.mark.parametrize("strict", [True, False])
@pytest.mark.parametrize("limit", [None, 1])
async def test_live_node_calendar_policy_controls_outside_session_delivery(
    tmp_path: Path,
    strict: bool,
    limit: int | None,
) -> None:
    """
    Deliver out-of-session data only in audit mode.
    """
    history = _load()
    history.publish_to_cache(tmp_path)
    terms_json = None
    volume_units = None
    end = START + HOUR
    expected = history.replay()

    if limit is not None:
        # The first bar is outside the session, even though only the second is requested.
        second = _load(end, 3, "10")
        second.publish_to_cache(tmp_path)
        terms_json = _dated_terms()
        volume_units = ["lots"]
        expected = second.replay()
        end += HOUR

    calendar = _schedule([(_ns(1), _ns(2))], reject_outside_session=strict)
    received = []
    completed = []

    class Reader(Strategy):
        def on_start(self):
            self.request_id = self.request_bars(
                BAR_TYPE,
                start=START,
                end=end,
                limit=limit,
                client_id=MOEX_ISS_CLIENT_ID,
            )

        def on_data_response(self, response):
            completed.append((response.correlation_id, response.completed, response.failure_reason))
            handle.stop()

        def on_historical_bars(self, bars):
            received.extend(bars)

    config = MoexDataClientConfig(
        [(MAPPING, SECURITY)],
        cache_directory=tmp_path,
        offline=True,
        calendars=[calendar],
        terms_json=terms_json,
        volume_units=volume_units,
    )

    node = (
        LiveNode.builder("MOEX-CALENDAR", TraderId("ISS-043"), Environment.SANDBOX)
        .with_reconciliation(False)
        .with_delay_post_stop_secs(0)
        .add_data_client(None, MoexDataClientFactory(), config)
        .build()
    )
    handle = node.handle()
    reader = Reader(StrategyConfig())
    node.add_strategy(reader)
    timeout = asyncio.get_running_loop().call_later(5, handle.stop)
    try:
        await node.run_async()
        reason = (
            "historical bar request failed: historical calendar detected 1 outside-session bars"
        )
        assert completed == [(reader.request_id, True, reason if strict else None)]
        assert received == ([] if strict else expected)
    finally:
        timeout.cancel()
        node.dispose()

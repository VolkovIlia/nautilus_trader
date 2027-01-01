# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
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
Build a native Nautilus catalog for a MOEX cash-equity research universe.
"""

import argparse
import asyncio
import json
import time
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from nautilus_trader.adapters.russian import MoexCandleHistory
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import MoexSecurity
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.adapters.russian import TBankCandleHistory
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import Equity
from nautilus_trader.persistence import ParquetDataCatalog


REPLAY_DELAY_NS = 1_000_000_000

UNIVERSE = (
    "SBER",
    "SBERP",
    "GAZP",
    "LKOH",
    "ROSN",
    "NVTK",
    "YDEX",
    "T",
    "VTBR",
    "PLZL",
    "GMKN",
    "CHMF",
    "OZON",
)


def bar_type(instrument_id) -> BarType:
    """
    Return the hourly trade bar type for the instrument.
    """
    return BarType.from_str(f"{instrument_id}-1-HOUR-LAST-EXTERNAL")


def listing(ticker, rows) -> tuple[Equity, dict[str, Any]]:
    """
    Resolve the broker listing and build its native equity definition.
    """
    (row,) = (
        row
        for row in rows
        if row["ticker"] == ticker
        and row["classCode"] == "TQBR"
        and row["currency"].lower() == "rub"
    )
    _, (instrument,) = TBankInstrumentProvider.from_shares(json.dumps([row]), time.time_ns())
    return instrument, row


async def _iss_history(ticker, instrument, start, end, cache=None) -> MoexCandleHistory:
    return await MoexHistoryClient(timeout_secs=20).history(
        MoexSecurity("stock", "shares", "TQBR", ticker),
        RussianBarMapping(bar_type(instrument.id), instrument.price_precision, 0, "1"),
        start,
        end,
        max_pages=40,
        cache_directory=cache,
    )


async def _tbank_source(token_file, tickers, rows) -> tuple[TBankHistoryClient, dict[str, Equity]]:
    client = TBankHistoryClient("sandbox", token_file.read_text(encoding="utf-8").strip(), 20)
    ids = [listing(ticker, rows)[0].id for ticker in tickers]
    provider, current = await client.moex_shares(ids)
    by_id = {instrument.id: instrument for instrument in current}
    return client, {uid: by_id[symbol] for symbol, uid, *_ in provider.mappings}


async def _tbank_history(source, instrument, uid, start, end, cache=None) -> TBankCandleHistory:
    client, listings = source
    current = listings.get(uid)

    if (
        current is None
        or current.id != instrument.id
        or current.lot_size != instrument.lot_size
        or current.price_increment != instrument.price_increment
        or current.quote_currency != instrument.quote_currency
    ):
        raise ValueError("broker listing differs from the capture reference")

    mapping = RussianBarMapping(
        bar_type(instrument.id),
        instrument.price_precision,
        instrument.size_precision,
        str(instrument.lot_size),
    )

    return await client.history(uid, mapping, start, end, max_requests=1000, cache_directory=cache)


def _retain(out: Path, history: MoexCandleHistory | TBankCandleHistory) -> str:
    suffix = "isshist" if isinstance(history, MoexCandleHistory) else "tbhist"
    digest, archive = history.to_archive()
    with (out / f"{digest}.{suffix}").open("xb") as file:
        file.write(archive)
    return digest


async def _confirm_hours(
    client: TBankHistoryClient,
    instrument: Equity,
    history: TBankCandleHistory,
    reference: MoexCandleHistory,
    bars: list[Bar],
    out: Path,
    cache: Path | None,
) -> tuple[list[Bar], dict[str, Any]]:
    evidence = reference.replay(assumed_delay_ns=REPLAY_DELAY_NS)
    if not evidence:
        raise ValueError("Empty ISS reference")
    by_close = {bar.ts_event: bar for bar in evidence}
    end_ns = int(history.end.timestamp()) * 10**9
    report = history.mapping.compare_bars(
        evidence,
        bars,
        start_ns=int(history.start.timestamp()) * 10**9,
        end_ns=end_ns,
        as_of_ns=end_ns + REPLAY_DELAY_NS,
    )

    if not report.shared or len(report.reference_only) > 1000:
        raise ValueError("No shared hours or excessive minute requests")

    mapping = RussianBarMapping(
        BarType.from_str(f"{instrument.id}-1-MINUTE-LAST-EXTERNAL"),
        instrument.price_precision,
        instrument.size_precision,
        str(instrument.lot_size),
    )

    confirmed = []
    archives = {}

    for close in report.reference_only:
        end = datetime.fromtimestamp(close // 10**9, UTC)
        minutes = await client.history(
            history.instrument_id,
            mapping,
            end - timedelta(hours=1),
            end,
            max_requests=1,
            cache_directory=cache,
        )
        confirmed.append(
            history.mapping.confirm_from_minutes(
                by_close[close],
                minutes.replay(assumed_delay_ns=REPLAY_DELAY_NS),
                as_of_ns=close + REPLAY_DELAY_NS,
            ),
        )
        archives[str(close)] = _retain(out, minutes)

    return sorted(bars + confirmed, key=lambda bar: bar.ts_event), {
        "iss_sha256": _retain(out, reference),
        "minute_sha256_by_close_ns": archives,
        "broker_only": report.candidate_only,
        "price_mismatches": report.price_mismatches,
        "volume_mismatches": report.volume_mismatches,
    }


async def capture(
    ticker,
    rows,
    out,
    start,
    end,
    semaphore,
    tbank=None,
    confirm_missing=False,
    cache=None,
) -> dict[str, Any]:
    """
    Capture one listing's hourly history and save it to the catalog.
    """
    instrument, row = listing(ticker, rows)
    confirmation = None
    async with semaphore:
        if tbank is None:
            history = await _iss_history(ticker, instrument, start, end, cache)
            source = "moex_iss"
        else:
            history = await _tbank_history(tbank, instrument, row["uid"], start, end, cache)
            source = "tbank_sandbox"
        bars = history.replay(assumed_delay_ns=REPLAY_DELAY_NS)
        if confirm_missing:
            if tbank is None or not isinstance(history, TBankCandleHistory):
                raise ValueError("Expected broker history for minute confirmation")
            reference = await _iss_history(ticker, instrument, start, end, cache)
            bars, confirmation = await _confirm_hours(
                tbank[0],
                instrument,
                history,
                reference,
                bars,
                out,
                cache,
            )

    if not bars:
        raise ValueError(f"{ticker} returned no historical bars")
    increment = instrument.price_increment.as_decimal()

    for bar in bars:
        if any(
            price.as_decimal() % increment for price in (bar.open, bar.high, bar.low, bar.close)
        ):
            raise ValueError(f"{ticker} uses a different tick in the requested history")
    digest = _retain(out, history)
    data = ParquetDataCatalog(str(out / "catalog"))
    data.write_instruments([instrument])
    data.write_bars(bars)

    return {
        "source": source,
        "archive_sha256": digest,
        **({"confirmation": confirmation} if confirmation is not None else {}),
        "assumed_delay_ns": REPLAY_DELAY_NS,
        "ticker": ticker,
        "instrument_id": str(instrument.id),
        "broker_reference": row,
        "count": len(bars),
        "first": bars[0].ts_init,
        "last": bars[-1].ts_init,
        "turnover_proxy_rub": str(
            sum(
                (bar.close.as_decimal() * bar.volume.as_decimal() for bar in bars),
                Decimal(0),
            ),
        ),
    }


def _utc(value: str) -> datetime:
    timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is None:
        return timestamp.replace(tzinfo=UTC)
    return timestamp.astimezone(UTC)


def read_universe(directory: Path) -> list[dict[str, Any]]:
    """
    Reject incomplete captures before ranking or starting a forward run.
    """
    manifest = json.loads((directory / "universe.json").read_bytes())
    records = manifest["instruments"]
    if manifest["failures"] or not records:
        raise ValueError("Incomplete weekly capture")
    tickers = [row["ticker"] for row in records]
    ids = {row["instrument_id"] for row in records}

    if (
        len(set(tickers)) != len(records)
        or len(ids) != len(records)
        or manifest.get("requested_tickers", tickers) != tickers
    ):
        raise ValueError("Weekly capture does not match the requested universe")
    return records


async def build(args) -> None:
    """
    Build the local catalog and record the MOEX universe metadata.
    """
    start = _utc(args.start)
    end = _utc(args.end)
    if start >= end or not args.tickers or len(set(args.tickers)) != len(args.tickers):
        raise ValueError("expected an increasing time window and distinct tickers")
    confirm_missing = args.confirm_missing_hours
    cache = args.history_cache
    if confirm_missing and args.sandbox_token_file is None:
        raise ValueError("Missing sandbox token file for minute confirmation")
    rows = json.loads(args.reference.read_bytes())
    args.output.mkdir(mode=0o700, exist_ok=True)
    if (args.output / "catalog").exists():
        raise RuntimeError("select a new output directory for this capture")
    tbank = None

    if args.sandbox_token_file is not None:
        tbank = await _tbank_source(args.sandbox_token_file, args.tickers, rows)
    (args.output / "catalog").mkdir()
    semaphore = asyncio.Semaphore(3)
    result = await asyncio.gather(
        *(
            capture(ticker, rows, args.output, start, end, semaphore, tbank, confirm_missing, cache)
            for ticker in args.tickers
        ),
        return_exceptions=True,
    )
    instruments = []
    failures = {}

    for ticker, outcome in zip(args.tickers, result, strict=True):
        if isinstance(outcome, BaseException):
            failures[ticker] = str(outcome)
            print(ticker, failures[ticker], flush=True)
        else:
            instruments.append(outcome)
            print(ticker, outcome["count"], flush=True)
    with (args.output / "universe.json").open("x", encoding="utf-8") as file:
        json.dump(
            {
                "start": start.isoformat(),
                "end": end.isoformat(),
                "requested_tickers": list(args.tickers),
                "instruments": instruments,
                "failures": failures,
            },
            file,
            indent=2,
        )

    if not instruments:
        raise RuntimeError("all native historical captures failed")

    if failures:
        raise RuntimeError(f"Incomplete weekly capture for {', '.join(failures)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", type=Path, help="retained T-Bank share reference JSON")
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--sandbox-token-file",
        type=Path,
        help="capture T-Bank sandbox candles instead of MOEX ISS",
    )
    parser.add_argument(
        "--confirm-missing-hours",
        action="store_true",
        help="confirm missing T-Bank hours against ISS using T-Bank minute candles",
    )
    parser.add_argument("--history-cache", type=Path, help="native candle archive cache")
    parser.add_argument("--start", default="2026-07-06")
    parser.add_argument("--end", default="2026-12-11")
    parser.add_argument("--tickers", nargs="+", default=UNIVERSE)
    asyncio.run(build(parser.parse_args()))

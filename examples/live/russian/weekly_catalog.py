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
Build a native Nautilus catalog for a MOEX cash-equity research universe.
"""

import argparse
import asyncio
import json
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from sandbox_reference_cycle import exact

from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import MoexSecurity
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import Symbol
from nautilus_trader.persistence import ParquetDataCatalog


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
    tick = exact(row["minPriceIncrement"]).normalize()
    exponent = tick.as_tuple().exponent
    if not isinstance(exponent, int) or tick <= 0 or int(row["lot"]) < 1:
        raise ValueError(f"{ticker} has an invalid reference tick or lot")

    instrument = Equity(
        InstrumentId.from_str(f"{ticker}-TQBR.MOEX"),
        Symbol(ticker),
        Currency.from_str("RUB"),
        max(0, -exponent),
        Price.from_str(format(tick, "f")),
        0,
        0,
        isin=row.get("isin"),
        lot_size=Quantity.from_str(str(row["lot"])),
    )

    return instrument, row


async def capture(ticker, rows, out, start, end, semaphore) -> dict[str, Any]:
    """
    Capture one listing's hourly history and save it to the catalog.
    """
    instrument, row = listing(ticker, rows)
    async with semaphore:
        history = await MoexHistoryClient(timeout_secs=20).bars(
            MoexSecurity("stock", "shares", "TQBR", ticker),
            RussianBarMapping(bar_type(instrument.id), instrument.price_precision, 0, "1"),
            start,
            end,
            max_pages=40,
        )

    if not history:
        raise ValueError(f"{ticker} returned no historical bars")
    increment = instrument.price_increment.as_decimal()

    for bar in history:
        if any(
            price.as_decimal() % increment for price in (bar.open, bar.high, bar.low, bar.close)
        ):
            raise ValueError(f"{ticker} uses a different tick in the requested history")
    # ISS reports the inclusive final second. Use the same exclusive close as
    # the T-Bank adapter and replay the completed bar one second after close.
    bars = [
        Bar(
            bar.bar_type,
            bar.open,
            bar.high,
            bar.low,
            bar.close,
            bar.volume,
            bar.ts_event + 1_000_000_000,
            bar.ts_event + 2_000_000_000,
        )
        for bar in history
    ]
    data = ParquetDataCatalog(str(out / "catalog"))
    data.write_instruments([instrument])
    data.write_bars(bars)

    return {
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


async def build(args) -> None:
    """
    Build the local catalog and record the MOEX universe metadata.
    """
    rows = json.loads(args.reference.read_bytes())
    args.output.mkdir(mode=0o700, exist_ok=True)
    if (args.output / "catalog").exists():
        raise RuntimeError("select a new output directory for this capture")
    (args.output / "catalog").mkdir()
    start = datetime.fromisoformat(args.start).replace(tzinfo=UTC)
    end = datetime.fromisoformat(args.end).replace(tzinfo=UTC)
    semaphore = asyncio.Semaphore(3)
    result = await asyncio.gather(
        *(capture(ticker, rows, args.output, start, end, semaphore) for ticker in args.tickers),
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
                "instruments": instruments,
                "failures": failures,
            },
            file,
            indent=2,
        )

    if not instruments:
        raise RuntimeError("all native historical captures failed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", type=Path, help="retained T-Bank share reference JSON")
    parser.add_argument("output", type=Path)
    parser.add_argument("--start", default="2026-07-06")
    parser.add_argument("--end", default="2026-12-11")
    parser.add_argument("--tickers", nargs="+", default=UNIVERSE)
    asyncio.run(build(parser.parse_args()))

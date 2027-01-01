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
Check WeeklyCash input coverage and screen only observable hourly bars.
"""

from calendar import FRIDAY
from datetime import datetime
from datetime import time
from datetime import timedelta
from decimal import Decimal
from decimal import localcontext
from itertools import pairwise
from pathlib import Path
from typing import Annotated
from typing import Literal
from zoneinfo import ZoneInfo

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field
from pydantic import FiniteFloat

from nautilus_mcp.history import DAY_NS
from nautilus_mcp.history import READ
from nautilus_mcp.history import Nanos
from nautilus_mcp.history import _series
from nautilus_mcp.jobs import Trial
from nautilus_mcp.jobs import research_principal
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.indicators import DonchianChannel
from nautilus_trader.indicators import ExponentialMovingAverage
from nautilus_trader.indicators import RelativeStrengthIndex
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import Equity
from nautilus_trader.persistence import ParquetDataCatalog


MOSCOW = ZoneInfo("Europe/Moscow")
SECOND = 10**9
HOUR = 3600 * SECOND
MAX_INSTRUMENTS = 32
Selection = Annotated[list[str], Field(min_length=1, max_length=MAX_INSTRUMENTS)]


class Coverage(BaseModel):
    """
    Summarize the data visible to a WeeklyCash fold.
    """

    instrument_id: str
    warmup: int
    entry_bars: int
    exit_bars: int
    issues: list[str]


class Signal(BaseModel):
    """
    Describe the latest observation relative to earlier closes and volumes.
    """

    instrument_id: str
    status: Literal["ok", "insufficient", "stale", "invalid"]
    bars: int = 0
    event_ns: str | None = None
    observed_ns: str | None = None
    change_bps: str | None = None
    volume_multiple: str | None = None
    gaps: int | None = None
    flags: list[str] = Field(default_factory=list)


class FeatureRow(BaseModel):
    """
    Expose the native indicator inputs to a weekly rule after warmup.
    """

    event_ns: str
    observed_ns: str
    close: str
    ema_fast: FiniteFloat
    ema_slow: FiniteFloat
    rsi: FiniteFloat
    prior_upper: FiniteFloat
    prior_lower: FiniteFloat


class FeatureWindow(BaseModel):
    """
    Identify the replay start and any gaps between received hourly bars.
    """

    instrument_id: str
    fast: int
    slow: int
    start_ns: str
    as_of_ns: str
    bars: int
    gaps: int
    rows: list[FeatureRow]


def _features(data: ParquetDataCatalog, trial: Trial, cutoff: int) -> FeatureWindow:
    start, end = trial.window()
    first = datetime.fromisoformat(start).replace(tzinfo=MOSCOW)
    last = datetime.fromisoformat(end).replace(tzinfo=MOSCOW, hour=19)
    lower = int((first - timedelta(days=14)).timestamp()) * SECOND
    first_ns = int(first.timestamp()) * SECOND
    if not first_ns < cutoff <= int(last.timestamp()) * SECOND + 1:
        raise ValueError("Expected a cutoff within the weekly replay window")
    bars = _load(data, trial.instrument_id, lower, cutoff - 1)
    fast = ExponentialMovingAverage(trial.fast)
    slow = ExponentialMovingAverage(trial.slow)
    channel = DonchianChannel(trial.slow)
    rsi = RelativeStrengthIndex(trial.fast)
    rows = []

    for bar in bars:
        prior = (channel.upper, channel.lower) if channel.initialized else None
        fast.handle_bar(bar)
        slow.handle_bar(bar)
        rsi.handle_bar(bar)
        channel.handle_bar(bar)
        if bar.ts_event < first_ns or prior is None:
            continue
        rows.append(
            FeatureRow(
                event_ns=str(bar.ts_event),
                observed_ns=str(bar.ts_init),
                close=str(bar.close),
                ema_fast=fast.value,
                ema_slow=slow.value,
                rsi=rsi.value,
                prior_upper=prior[0],
                prior_lower=prior[1],
            ),
        )

    return FeatureWindow(
        instrument_id=trial.instrument_id,
        fast=trial.fast,
        slow=trial.slow,
        start_ns=str(lower),
        as_of_ns=str(cutoff),
        bars=len(bars),
        gaps=sum(b.ts_event - a.ts_event > HOUR for a, b in pairwise(bars)),
        rows=rows,
    )


def _load(
    data: ParquetDataCatalog,
    instrument_id: str,
    start: int,
    end: int,
) -> list[Bar]:
    series = _series({instrument_id}, instrument_id, "1-HOUR")
    definitions = data.instruments([instrument_id])
    if len(definitions) != 1:
        raise ValueError("Missing or ambiguous equity")
    instrument = definitions[0]

    if (
        not isinstance(instrument, Equity)
        or str(instrument.id) != instrument_id
        or instrument.quote_currency.code != "RUB"
    ):
        raise ValueError("Expected one RUB equity")
    tick = instrument.price_increment.as_decimal()
    bars = data.query_bars([series], start, end)
    previous = 0

    for bar in bars:
        if (
            str(bar.bar_type) != series
            or not 0 < bar.ts_event <= bar.ts_init
            or (previous and bar.ts_event - previous < HOUR)
            or not start <= bar.ts_init <= end
        ):
            raise ValueError("Invalid bar chronology")

        if bar.low.as_decimal() <= 0 or any(
            px.as_decimal() % tick for px in (bar.open, bar.high, bar.low, bar.close)
        ):
            raise ValueError("Invalid equity price")
        previous = bar.ts_event
    return bars


def _reference_issues(
    data: ParquetDataCatalog,
    reference: ParquetDataCatalog,
    instrument_id: str,
    bars: list[Bar],
    bounds: tuple[int, int],
) -> list[str]:
    start, end = bounds
    other = _load(reference, instrument_id, start, end)
    (actual,) = data.instruments([instrument_id])
    (expected,) = reference.instruments([instrument_id])
    fields = ("lot_size", "price_increment", "size_increment", "quote_currency")
    if any(getattr(actual, key) != getattr(expected, key) for key in fields):
        return ["reference_terms"]
    kind = BarType.from_str(_series({instrument_id}, instrument_id, "1-HOUR"))
    mapping = RussianBarMapping(kind, actual.price_precision, actual.size_precision, "1")
    report = mapping.compare_bars(other, bars, start_ns=0, end_ns=end, as_of_ns=end)

    differences = {
        "no_shared_bars": not report.shared,
        "reference_only": bool(report.reference_only),
        "candidate_only": bool(report.candidate_only),
        "price_mismatch": bool(report.price_mismatches),
        "volume_mismatch": bool(report.volume_mismatches),
        "receipt_mismatch": bool(report.receipt_mismatches),
    }

    return [issue for issue, found in differences.items() if found]


def weekly_coverage(
    data: ParquetDataCatalog,
    trial: Trial,
    reference: ParquetDataCatalog | None = None,
) -> Coverage:
    """
    Check the same Moscow trading window and indicator history as WeeklyCash.
    """
    start, end = trial.window()
    first = datetime.fromisoformat(start).replace(tzinfo=MOSCOW)
    last = datetime.fromisoformat(end).replace(tzinfo=MOSCOW, hour=19)
    lower = int((first - timedelta(days=14)).timestamp()) * SECOND
    upper = int(last.timestamp()) * SECOND
    bars = _load(data, trial.instrument_id, lower, upper)
    warmup = entry = exit_bars = 0
    first_ns = int(first.timestamp()) * SECOND
    for bar in bars:
        if bar.ts_init < first_ns:
            warmup += 1

        if bar.ts_event < first_ns:
            continue
        local = datetime.fromtimestamp(bar.ts_event // SECOND, MOSCOW)
        if local.weekday() > FRIDAY or not time(10) <= local.time() <= time(18):
            continue

        if local.weekday() == FRIDAY and local.time() >= time(16):
            exit_bars += 1
        else:
            entry += 1

    issues = []
    if warmup < trial.slow:
        issues.append("warmup")

    if not entry:
        issues.append("entry")

    if not exit_bars:
        issues.append("exit")

    if reference is not None:
        issues.extend(_reference_issues(data, reference, trial.instrument_id, bars, (lower, upper)))

    return Coverage(
        instrument_id=trial.instrument_id,
        warmup=warmup,
        entry_bars=entry,
        exit_bars=exit_bars,
        issues=issues,
    )


def _signal(instrument_id: str, bars: list[Bar], cutoff: int, lookback: int) -> Signal:
    if len(bars) <= lookback:
        return Signal(instrument_id=instrument_id, status="insufficient", bars=len(bars))
    window = bars[-lookback - 1 :]
    last = window[-1]

    result = Signal(
        instrument_id=instrument_id,
        status="ok",
        bars=len(window),
        event_ns=str(last.ts_event),
        observed_ns=str(last.ts_init),
        gaps=sum(b.ts_event - a.ts_event > HOUR for a, b in pairwise(window)),
    )

    if cutoff - last.ts_event > HOUR:
        result.status = "stale"
        return result

    with localcontext(prec=50):
        previous = window[-2].close.as_decimal()
        move = (last.close.as_decimal() - previous) * 10000
        result.change_bps = format(move / previous, ".8f")
        volume = sum((bar.volume.as_decimal() for bar in window[:-1]), Decimal(0))
        scaled = last.volume.as_decimal() * lookback
        if volume:
            result.volume_multiple = format(scaled / volume, ".8f")
            if scaled >= 2 * volume:
                result.flags.append("double_volume")

        if last.close.as_decimal() > max(bar.high.as_decimal() for bar in window[:-1]):
            result.flags.append("above_range")

        if last.close.as_decimal() < min(bar.low.as_decimal() for bar in window[:-1]):
            result.flags.append("below_range")
    return result


def _scan(
    data: ParquetDataCatalog,
    instrument_ids: list[str],
    cutoff: int,
    lookback: int,
) -> list[Signal]:
    if not 0 < cutoff < 2**63:
        raise ValueError("Invalid scan cutoff")
    result = []

    for key in instrument_ids:
        try:
            rows = _load(data, key, max(0, cutoff - 14 * DAY_NS), cutoff - 1)
            result.append(_signal(key, rows, cutoff, lookback))
        except (OSError, ValueError, RuntimeError, ArithmeticError):
            result.append(Signal(instrument_id=key, status="invalid"))
    return result


def register_screening(
    server: FastMCP,
    directory: Path,
    instruments: set[str],
    *,
    reference_catalog: Path | None = None,
) -> None:
    """
    Bind read-only checks to this server's Parquet catalog.
    """
    remote = server.settings.auth is not None

    def select(ids: list[str]) -> ParquetDataCatalog:
        research_principal(remote=remote)

        if len(set(ids)) != len(ids) or not set(ids) <= instruments:
            raise ValueError("Expected distinct supported shares")
        return ParquetDataCatalog(str(directory))

    @server.tool(name="research.preflight", annotations=READ)
    def preflight(
        trials: Annotated[list[Trial], Field(min_length=1, max_length=32)],
    ) -> list[Coverage]:
        """
        Check 1 to 32 share trials for warmup, entry and Friday exit coverage.

        This inspects the full week. Never use it to generate historical signals. An
        optional reference checks terms, closes, OHLCV and receipt clocks. Workers
        repeat these checks on private copies before running a fold.

        """
        data = select(list(dict.fromkeys(t.instrument_id for t in trials)))
        result = []

        for trial in trials:
            trial.window()
            try:
                reference = (
                    ParquetDataCatalog(str(reference_catalog)) if reference_catalog else None
                )
                result.append(weekly_coverage(data, trial, reference))
            except (OSError, ValueError, RuntimeError, ArithmeticError):
                result.append(
                    Coverage(
                        instrument_id=trial.instrument_id,
                        warmup=0,
                        entry_bars=0,
                        exit_bars=0,
                        issues=["invalid_data"],
                    ),
                )
        return result

    @server.tool(name="research.features", annotations=READ)
    def features(trial: Trial, as_of_ns: Nanos) -> FeatureWindow:
        """
        Replay native weekly indicators using bars received strictly before as_of_ns.

        The prior Donchian bounds exclude the current bar. EMA and RSI include it. Rows
        can span session gaps. They describe features without testing whether an order
        could execute.

        """
        return _features(select([trial.instrument_id]), trial, int(as_of_ns))

    @server.tool(name="research.scan", annotations=READ)
    def scan(
        instrument_ids: Selection,
        as_of_ns: Nanos,
        lookback: Annotated[int, Field(ge=2, le=64, strict=True)] = 20,
    ) -> list[Signal]:
        """
        Screen 1 to 32 shares on hourly bars received strictly before as_of_ns.

        Compare the latest close to the prior range and volume to twice the preceding
        average. Stale or incomplete windows produce no flags.

        """
        data = select(instrument_ids)
        return _scan(data, instrument_ids, int(as_of_ns), lookback)

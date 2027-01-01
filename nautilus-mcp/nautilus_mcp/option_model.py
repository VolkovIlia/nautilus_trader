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
Compute retrospective European option sensitivities from explicit scenarios.
"""

import hashlib
from datetime import datetime
from decimal import Decimal
from typing import Annotated
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.history import Nanos
from nautilus_trader.adapters.russian import MoexOptionHistory
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import InstrumentId


Rate = Annotated[str, Field(pattern=r"^-?[0-9]{1,2}(\.[0-9]{1,12})?$")]
Mark = Literal["settle_price", "theoretical_price", "traded_close"]


class Assumptions(BaseModel, extra="forbid", frozen=True):
    """
    Supply the valuation clock, RUB share price and annual continuous rates.
    """

    valuation_ns: Nanos
    spot_rub: Annotated[str, Field(pattern=r"^[0-9]{1,12}(\.[0-9]{1,9})?$")]
    rate: Rate
    dividend_yield: Rate

    def trade_date(self) -> str:
        """
        Select the Moscow trade date represented by the assumed clock.
        """
        return (
            datetime.fromtimestamp(
                int(self.valuation_ns) // 1_000_000_000,
                ZoneInfo("Europe/Moscow"),
            )
            .date()
            .isoformat()
        )


Scenarios = Annotated[list[Assumptions], Field(min_length=1, max_length=31)]


class Estimate(BaseModel):
    """
    Keep inputs and per-share model results together.
    """

    trade_date: str
    assumptions: Assumptions
    premium_rub: str
    model_price_rub: float
    implied_volatility: float
    delta: float
    gamma: float
    vega_per_point: float
    theta_per_day: float
    rho_per_point: float


class OptionModel(BaseModel):
    """
    Report retrospective estimates with both reference and mark provenance.
    """

    model: Literal["black_scholes_merton"] = "black_scholes_merton"
    retrospective: Literal[True] = True
    unit: Literal["per_underlying_share"] = "per_underlying_share"
    instrument_id: str
    underlying_id: str
    direction: str
    strike_rub: str
    multiplier: str
    expiration_ns: str
    premium_source: Mark
    listing_sha256: str
    history_sha256: str
    received_ns: str
    rows: list[Estimate]


def estimate(
    provider: TBankInstrumentProvider,
    instrument_id: InstrumentId,
    history: MoexOptionHistory,
    scenarios: Scenarios,
    premium_source: Mark,
) -> OptionModel:
    """
    Require a validated price and a finite solution for every requested date.
    """
    marks = {
        day: {"settle_price": settle, "theoretical_price": theoretical, "traded_close": close}
        for day, settle, theoretical, _, close, _, _ in history.rows
    }
    source = provider.derivative_source(instrument_id)
    if not source or not scenarios:
        raise ValueError("Missing scenario or option publication")
    rows = []
    contract = None

    for scenario in scenarios:
        day = scenario.trade_date()
        premium = marks.get(day, {}).get(premium_source)
        if premium is None:
            raise ValueError("Unavailable option mark")
        contract, result = provider.equity_option_mark_greeks(
            instrument_id,
            int(scenario.valuation_ns),
            Decimal(scenario.spot_rub),
            Decimal(premium),
            float(scenario.rate),
            float(scenario.dividend_yield),
        )
        rows.append(
            Estimate(
                trade_date=day,
                assumptions=scenario,
                premium_rub=premium,
                model_price_rub=result.price,
                implied_volatility=result.vol,
                delta=result.delta,
                gamma=result.gamma,
                vega_per_point=result.vega,
                theta_per_day=result.theta,
                rho_per_point=result.rho,
            ),
        )

    if contract is None or contract.underlying_instrument_id is None:
        raise ValueError("Missing underlying")

    return OptionModel(
        instrument_id=str(instrument_id),
        underlying_id=str(contract.underlying_instrument_id),
        direction=contract.option_kind.name,
        strike_rub=str(contract.strike_price),
        multiplier=str(contract.multiplier),
        expiration_ns=str(contract.expiration_ns),
        premium_source=premium_source,
        listing_sha256=hashlib.sha256(source).hexdigest(),
        history_sha256=history.source_sha256,
        received_ns=str(history.received_ns),
        rows=rows,
    )

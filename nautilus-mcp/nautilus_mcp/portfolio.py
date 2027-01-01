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
Describe sandbox holdings without inferring prices, exchange rates or available funds.
"""

from collections.abc import Awaitable
from collections.abc import Callable
from fractions import Fraction
from typing import Literal

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel

from nautilus_mcp.monitoring import Alias
from nautilus_mcp.snapshots import READ
from nautilus_trader.adapters.russian import TBankSandboxAccount


type Observe = Callable[[str], Awaitable[tuple[TBankSandboxAccount, dict[str, str]]]]


class Observation(BaseModel):
    """
    Preserve both non-atomic broker read windows in UTC nanoseconds.
    """

    account: Alias
    positions_start_ns: str
    positions_end_ns: str
    portfolio_start_ns: str
    portfolio_end_ns: str


class CurrencyRow(BaseModel):
    """
    Retain the reported portfolio currency instrument and quantity.
    """

    uid: str
    quantity: str


class Ratio(BaseModel):
    """
    Preserve the exact numerator and denominator.
    """

    numerator: str
    denominator: str


class Allocation(Observation):
    """
    Count securities by side and compare money with portfolio value.
    """

    long_securities: int
    short_securities: int
    flat_securities: int
    blocked_securities: int
    valuation_currency: str | None
    portfolio_value_nanos: str | None
    reported_money_nanos: str | None
    reported_money_to_value: Ratio | None
    ratio_status: Literal[
        "available",
        "missing_valuation",
        "nonpositive_valuation",
        "missing_matching_wallet",
        "blocked_matching_currency",
    ]


class SecurityExposure(BaseModel):
    """
    Keep native units for each instrument.
    """

    instrument_id: str
    uid: str
    side: Literal["long", "short", "flat"]
    signed_units: str
    absolute_units: str
    blocked_units: str
    unblocked_units: str


class Exposure(Observation):
    """
    Separate signed security units from currency holdings.
    """

    securities: list[SecurityExposure]
    currencies: list[CurrencyRow]


def _allocation(data: TBankSandboxAccount, windows: dict[str, str]) -> Allocation:
    holdings = data.holdings
    value = data.portfolio_value_nanos
    currency, total = value if value is not None else (None, None)
    money = dict(data.money_nanos).get(currency) if currency is not None else None
    ratio = None

    if total is None:
        status = "missing_valuation"
    elif total <= 0:
        status = "nonpositive_valuation"
    elif money is None:
        status = "missing_matching_wallet"
    elif any(code == currency and blocked for code, blocked in data.blocked_nanos):
        # A futures guarantee can already be included in the reported money.
        status = "blocked_matching_currency"
    else:
        status = "available"
        fraction = Fraction(money, total)
        ratio = Ratio(numerator=str(fraction.numerator), denominator=str(fraction.denominator))

    return Allocation(
        **windows,
        long_securities=sum(quantity > 0 for _, _, quantity, _ in holdings),
        short_securities=sum(quantity < 0 for _, _, quantity, _ in holdings),
        flat_securities=sum(quantity == 0 for _, _, quantity, _ in holdings),
        blocked_securities=sum(blocked > 0 for _, _, _, blocked in holdings),
        valuation_currency=currency,
        portfolio_value_nanos=str(total) if total is not None else None,
        reported_money_nanos=str(money) if money is not None else None,
        reported_money_to_value=ratio,
        ratio_status=status,
    )


def register_portfolio(server: FastMCP, observe: Observe) -> None:
    """
    Use the same account authorization and reconciled observations as positions.list.
    """

    @server.tool(name="portfolio.allocation", annotations=READ)
    async def allocation(account: Alias) -> Allocation:
        """
        Count sandbox holdings by side and show the reported money to value ratio.

        Only the valuation currency is included. Blocked money in that currency
        suppresses the ratio. Observations are non-atomic and provide neither individual
        market weights nor buying power.

        """
        data, windows = await observe(account)
        return _allocation(data, windows)

    @server.tool(name="portfolio.exposure", annotations=READ)
    async def exposure(account: Alias) -> Exposure:
        """
        Read sandbox exposure in signed native units per security and currency UID.

        Do not sum unlike units or infer leverage, market value or tradable size.
        Currency rows may represent the same money as accounts.balance.

        """
        data, windows = await observe(account)

        return Exposure(
            **windows,
            securities=[
                SecurityExposure(
                    instrument_id=str(instrument),
                    uid=uid,
                    side="long" if units > 0 else "short" if units < 0 else "flat",
                    signed_units=str(units),
                    absolute_units=str(abs(units)),
                    blocked_units=str(blocked),
                    unblocked_units=str(units - blocked),
                )
                for instrument, uid, units, blocked in data.holdings
            ],
            currencies=[
                CurrencyRow(uid=uid, quantity=quantity) for uid, quantity in data.currency_rows
            ],
        )

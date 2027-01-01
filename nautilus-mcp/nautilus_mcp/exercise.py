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
Model explicit European option instructions with native historical clearing.
"""

import asyncio
import hashlib
import json
from decimal import Decimal
from typing import Annotated
from typing import Literal
from typing import Self

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field
from pydantic import model_validator

from nautilus_mcp.algorithm import _simulate
from nautilus_mcp.history import READ
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.model import AccountId
from nautilus_trader.model import Currency
from nautilus_trader.model import InstrumentId


Roubles = Annotated[str, Field(pattern=r"^(?:0|[1-9][0-9]{0,4})(?:\.[0-9]{1,2})?$")]
OPTION = "SIMOPT.MOEX"
SHARE = "SIMSHARE.MOEX"
OPENING = 1_000_000_000
NANOS = 1_000_000_000
CUTOFF = 5


class Scenario(BaseModel, strict=True, extra="forbid"):
    """
    Model one long exercise, long lapse or short assignment at expiry.
    """

    kind: Literal["Call", "Put"]
    action: Literal["Exercise", "Assignment", "Lapse"]
    contracts: int = Field(ge=1, le=64)
    units_per_contract: int = Field(ge=1, le=100)
    strike_rub: Roubles
    settlement_price_rub: Roubles
    premium_per_contract_rub: Roubles
    settlement_fee_per_contract_rub: Roubles = "0"
    exercise_fee_per_contract_rub: Roubles = "0"

    @model_validator(mode="after")
    def check_instruction(self) -> Self:
        """
        Reject missing prices or an exercise charge on lapse.
        """
        if not all(map(Decimal, (self.strike_rub, self.premium_per_contract_rub))):
            raise ValueError("Require positive strike and premium")

        if self.action == "Lapse" and Decimal(self.exercise_fee_per_contract_rub):
            raise ValueError("Unexpected exercise fee on lapse")
        return self

    @property
    def quantity(self) -> int:
        """
        Return the signed number of opening contracts.
        """
        return -self.contracts if self.action == "Assignment" else self.contracts


class Result(BaseModel):
    """
    Keep synthetic settlement separate from broker evidence.
    """

    scenario: Scenario
    settlement: Literal["Cash", "Security"]
    signed_contracts: int
    posted_option_cash_rub: str | None
    delivered_units: int
    delivery_basis_rub: str
    opening_cash_rub: str
    ending_cash_rub: str
    ending_equity_rub: str
    synthetic: Literal[True] = True
    broker_submitted: Literal[False] = False
    broker_confirmed: Literal[False] = False


def _digest(row: dict) -> str:
    return hashlib.sha256(json.dumps(row, sort_keys=True).encode()).hexdigest()


def _terms(instrument: str) -> dict:
    terms = {
        "id": instrument,
        "instrument": instrument,
        "effective_from": 1,
        "effective_to": None,
        "available_at": 1,
        "supersedes": None,
        "money": {
            "currency": "RUB",
            "lot_size": "1",
            "quantity_increment": "1",
            "price_increment": "0.01",
            "quotation": "CurrencyPerUnit",
            "margin": {
                "initial_buy": "100",
                "initial_sell": "200",
                "maintenance_buy": "80",
                "maintenance_sell": "150",
            },
        },
    }

    return terms | {"source_sha256": _digest(terms)}


def _replay(scenario: Scenario, *, physical: bool) -> str:
    terms = [_terms(OPTION)]
    identity = {"position_id": "option", "instrument": OPTION, "terms_id": OPTION}

    fill = {
        **identity,
        "id": "open",
        "at": 2,
        "cutoff": CUTOFF,
        "treatment": "PremiumOption",
        "delta": str(scenario.quantity),
        "price": scenario.premium_per_contract_rub,
        "commission": {"currency": "RUB", "amount_nanos": 0},
    }

    units = {
        "units_per_contract": str(scenario.units_per_contract),
        "underlying_point_value": "1",
    }

    contract = {
        **units,
        "kind": scenario.kind,
        "style": "European",
        "action": scenario.action,
        "decision_at": CUTOFF,
        "cutoff": CUTOFF,
        "strike": scenario.strike_rub,
        "settlement_price": scenario.settlement_price_rub,
        "exercise_fee_per_contract": scenario.exercise_fee_per_contract_rub,
    }

    delivery = None
    sampling = None

    if physical:
        terms.append(_terms(SHARE))

        mark = {
            "instrument": SHARE,
            "terms_id": SHARE,
            "observed_at": 9,
            "available_at": 9,
            "price": scenario.settlement_price_rub,
            "formula": "PriceDifferenceCurrentPointValue",
        }

        sampling = {
            "marks": [mark | {"source_sha256": _digest(mark)}],
            "fx_marks": [],
            "max_age_ns": 0,
        }

        delivery = {
            **units,
            "target": {
                "Position": {
                    "position_id": "delivery",
                    "instrument": SHARE,
                    "terms_id": SHARE,
                    "treatment": "Spot",
                    "expiry": None,
                },
            },
            "convention": "StrikeBasis",
            "basis_price": scenario.strike_rub,
        }

    settlement = {
        "at": CUTOFF,
        "available_at": CUTOFF,
        "source_sha256": terms[0]["source_sha256"],
        "instruction": {
            **identity,
            "authorization_id": "simulation",
            "settlement_at": CUTOFF,
            "mode": {"Security": SHARE} if physical else "Cash",
            "settlement_fee_per_contract": scenario.settlement_fee_per_contract_rub,
            "contract": {"Option": contract},
            "delivery": delivery,
        },
    }

    return json.dumps(
        {
            "schema": "nautilus-historical-futures-replay/v1",
            "venue": "MOEX",
            "dataset": "synthetic-option",
            "opening_cash_nanos": str(OPENING * NANOS),
            "terms": terms,
            "fills": [],
            "sessions": [],
            "option_fills": [fill | {"source_sha256": _digest(fill)}],
            "option_settlements": [settlement],
            "equity_sampling": sampling,
        },
    )


def _result(engine: BacktestEngine, scenario: Scenario, *, physical: bool) -> Result:
    (report,) = json.loads(engine.futures_run_reports_json())["accounts"]
    account = AccountId("MOEX-001")
    currency = Currency.from_str("RUB")
    wallet = engine.portfolio.account(account_id=account)

    if (
        wallet is None
        or report["account"] != str(account)
        or report["revision"] != report["acknowledged_revision"]
        or report["failed"]
        or report["cash_default"]
        or report["pending_premiums"]
        or report["residual"]
        or report["open_options"]
        or report["valuation_error"]
    ):
        raise ValueError("Incomplete option settlement")

    posted = engine.portfolio.posted_option_cash(account, InstrumentId.from_str(OPTION))
    positions = report["delivered_positions"]
    units = 0
    basis = Decimal(0)
    payoff = Decimal(0)

    if physical:
        (position,) = positions
        units = scenario.contracts * scenario.units_per_contract
        basis = Decimal(scenario.strike_rub) * units

        if (
            posted is not None
            or position["position_id"] != "delivery"
            or position["instrument"] != SHARE
            or Decimal(position["quantity"]) != units
            or int(position["basis_nanos"]) != basis * NANOS
            or not position["financial_origin"].startswith("option-terminal:")
        ):
            raise ValueError("Incorrect physical delivery")
    else:
        if positions or posted is None or posted[0] != currency:
            raise ValueError("Missing or inconsistent cash posting")
        payoff = Decimal(posted[1]) / NANOS
        spread = Decimal(scenario.settlement_price_rub) - Decimal(scenario.strike_rub)
        intrinsic = max(Decimal(0), spread if scenario.kind == "Call" else -spread)
        expected = intrinsic * scenario.units_per_contract * scenario.quantity
        if payoff != (0 if scenario.action == "Lapse" else expected):
            raise ValueError("Inconsistent payoff")

    (balance,) = wallet.last_event.balances
    cash = balance.total.as_decimal()
    valuation = report["valuation"]
    equity = Decimal(valuation["equity_nanos"]) / NANOS
    premium = scenario.quantity * Decimal(scenario.premium_per_contract_rub)
    fees = scenario.contracts * (
        Decimal(scenario.settlement_fee_per_contract_rub)
        + Decimal(scenario.exercise_fee_per_contract_rub)
    )

    if (
        balance.total.currency != currency
        or report["collateral"]["currency"] != "RUB"
        or int(report["collateral"]["cash_nanos"]) != cash * NANOS
        or cash != OPENING - premium - fees + payoff - basis
        or equity != cash + units * Decimal(scenario.settlement_price_rub)
    ):
        raise ValueError("Settlement balance mismatch")

    return Result(
        scenario=scenario,
        settlement="Security" if physical else "Cash",
        signed_contracts=scenario.quantity,
        posted_option_cash_rub=None if physical else f"{payoff:.2f}",
        delivered_units=units,
        delivery_basis_rub=f"{basis:.2f}",
        opening_cash_rub=f"{OPENING:.2f}",
        ending_cash_rub=f"{cash:.2f}",
        ending_equity_rub=f"{equity:.2f}",
    )


def _run(scenario: Scenario, *, physical: bool) -> Result:
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True, run_analysis=False))
    try:
        engine.add_historical_futures_replay_json(_replay(scenario, physical=physical))
        engine.run(start=1, end=9)
        return _result(engine, scenario, physical=physical)
    finally:
        engine.dispose()


def register_exercise(server: FastMCP) -> None:
    """
    Register synthetic settlement tools without a broker connection.
    """
    active = asyncio.Lock()

    @server.tool(name="derivatives.exercise", annotations=READ)
    async def exercise(scenario: Scenario) -> Result:
        """
        Simulate cash settlement of a synthetic European premium option at expiry.

        Supply Call or Put and explicit long Exercise, short Assignment or long Lapse.
        Use RUB strings with up to two decimals. Premium and fees are per contract. No
        opening commission, automatic exercise, broker submission or confirmation.

        """
        return await _simulate(active, lambda: _run(scenario, physical=False))

    @server.tool(name="derivatives.delivery", annotations=READ)
    async def delivery(scenario: Scenario) -> Result:
        """
        Simulate incoming shares at strike for a synthetic European premium option.

        Use Call Exercise or Put Assignment. Mark the delivered shares at settlement
        price. Use RUB strings with up to two decimals and per-contract premium and
        fees. No opening commission, broker submission or confirmation.

        """
        if (scenario.kind, scenario.action) not in {
            ("Call", "Exercise"),
            ("Put", "Assignment"),
        }:
            raise ValueError("Expected incoming shares from a long call or short put")
        return await _simulate(active, lambda: _run(scenario, physical=True))

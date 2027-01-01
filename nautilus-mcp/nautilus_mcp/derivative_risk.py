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
Estimate derivative costs and joint sandbox capacity without trading.
"""

import time
from collections.abc import AsyncGenerator
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from contextlib import asynccontextmanager
from decimal import Decimal
from decimal import localcontext
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Literal
from typing import Self

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel
from pydantic import Field
from pydantic import model_validator

from nautilus_mcp.monitoring import Alias
from nautilus_mcp.previews import MAX_AGE_NS
from nautilus_mcp.previews import Limit
from nautilus_mcp.previews import LimitOrder
from nautilus_mcp.previews import Lots
from nautilus_mcp.previews import Side
from nautilus_mcp.previews import _inventory
from nautilus_mcp.previews import _rub
from nautilus_mcp.snapshots import READ
from nautilus_mcp.snapshots import Uid
from nautilus_trader.adapters.russian import TBankDerivativeOrderPreview
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.model import AccountState
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import PositionStatusReport
from nautilus_trader.model import Price


if TYPE_CHECKING:
    from nautilus_mcp.accounts import Source


type Request = tuple[InstrumentId, OrderSide, int, Price]
type Inventory = tuple[TBankInstrumentProvider, dict[str, str]]
Batch = Annotated[list[LimitOrder], Field(min_length=1, max_length=8)]


class Contract(LimitOrder):
    """
    Identify the server-selected contract and exchange quotation unit.
    """

    instrument_id: str
    price_unit: Literal["exchange_points", "rub"]


class Observation(BaseModel):
    """
    Bound a read-only observation by local UTC nanosecond timestamps.
    """

    account: Alias
    started_ns: str
    received_ns: str
    submitted: Literal[False] = False
    reserved: Literal[False] = False


Rub = Annotated[str, Field(pattern=r"^(0|[1-9][0-9]{0,17})([.][0-9]{1,9})?$")]


class Settlement(BaseModel, strict=True, extra="forbid"):
    """
    Match the account and compare the RUB wallet and futures guarantee.
    """

    account: Alias
    total_rub: Rub
    locked_rub: Rub
    free_rub: Rub

    @model_validator(mode="after")
    def verify_total(self) -> Self:
        """
        Check exact RUB conservation independently of the caller's decimal precision.
        """
        with localcontext() as context:
            context.prec = 28

            if Decimal(self.total_rub) != Decimal(self.locked_rub) + Decimal(self.free_rub):
                raise ValueError("Invalid collateral wallet")
        return self


class Collateral(Observation):
    """
    Report the reconciled native wallet and optional baseline differences.
    """

    portfolio_received_ns: str
    reconciled_ns: str
    wallet: Settlement
    signed_units: dict[str, str]
    differences: list[Literal["total_rub", "locked_rub", "free_rub"]] | None


def _positions(
    inventory: Inventory,
    state: AccountState,
    reports: list[PositionStatusReport],
) -> dict[str, str]:
    provider, families = inventory
    expected = {provider.id_by_uid(uid): family for uid, family in families.items()}
    units = {}
    held = False

    for report in reports:
        if (
            report.account_id != state.account_id
            or report.ts_last != state.ts_event
            or report.ts_init != state.ts_event
        ):
            raise ValueError("Position report does not match the portfolio")
        family = expected.pop(report.instrument_id)
        quantity = report.signed_decimal_qty
        units[str(report.instrument_id)] = format(quantity, "f")
        if family == "future" and quantity:
            held = True

    if expected or not units or held != (state.balances[0].locked.as_decimal() > 0):
        raise ValueError("Unverified futures guarantee")
    return units


def _settlement(account: str, state: AccountState) -> Settlement:
    (balance,) = state.balances

    return Settlement(
        account=account,
        total_rub=_rub(balance.total),
        locked_rub=_rub(balance.locked),
        free_rub=_rub(balance.free),
    )


async def _collateral(
    account: str,
    expected: Settlement | None,
    inventory: Inventory,
    broker: str,
    source: "Source",
) -> Collateral:
    if expected and expected.account != account:
        raise ValueError("Invalid expected collateral")
    client = TBankHistoryClient("sandbox", source.token.get_secret_value(), 12)
    started = time.time_ns()
    state, reports = await client.derivative_account_state(
        broker,
        inventory[0],
        max_age_ns=MAX_AGE_NS,
    )
    received = _received(started)

    if (
        str(state.account_id) != f"TBANK_SANDBOX-{broker}"
        or not state.is_reported
        or str(state.base_currency) != "RUB"
        or not started <= state.ts_event <= state.ts_init <= received
    ):
        raise ValueError("Invalid derivative account state")
    wallet = _settlement(account, state)

    return Collateral(
        account=account,
        started_ns=str(started),
        received_ns=str(received),
        portfolio_received_ns=str(state.ts_event),
        reconciled_ns=str(state.ts_init),
        wallet=wallet,
        signed_units=_positions(inventory, state, reports),
        differences=None
        if expected is None
        else [
            key
            for key in ("total_rub", "locked_rub", "free_rub")
            if Decimal(getattr(expected, key)) != Decimal(getattr(wallet, key))
        ],
    )


LotCount = Annotated[int, Field(ge=0, le=2**63 - 1)]


class _Lots(BaseModel, strict=True):
    buy: LotCount | None
    market_buy: LotCount | None
    sell: LotCount | None


class _Capabilities(BaseModel, strict=True):
    account_id: str
    environment: Literal["Sandbox"]
    instrument_id: str
    instrument_class: str
    uid: str
    lot_size: int = Field(gt=0)
    started_at: int
    reference_at: int
    limits_at: int
    received_at: int
    own_funds: _Lots
    margin: _Lots
    short_enabled: bool | None
    exchange_limit_orders: bool
    exchange_market_orders: bool
    buy_available: bool
    sell_available: bool
    api_trade_available: bool
    full_access: bool
    within_derivative_lifetime: bool | None = None


class Opening(BaseModel, strict=True, extra="forbid"):
    """
    Request an unreserved opening futures estimate in exchange points.
    """

    side: Side
    lots: Lots
    price: Limit


class OpeningLeverage(BaseModel):
    """
    Divide the absolute notional by collateral to get the exact opening multiple.
    """

    order: Opening
    notional_rub_nanos: str
    collateral_rub_nanos: str
    commission_rub: str
    required_cash_rub: str


class CapacityLots(BaseModel):
    """
    Preserve missing broker limits separately from zero lots.
    """

    buy: str | None
    market_buy: str | None
    sell: str | None


class Leverage(Observation):
    """
    Report unpriced lot limits and a separate optional opening estimate.
    """

    uid: str
    instrument_id: str
    instrument_class: str
    lot_size: int
    limits_ns: str
    own_funds: CapacityLots
    margin: CapacityLots
    short_enabled: bool | None
    buy_available: bool
    sell_available: bool
    api_trade_available: bool
    full_access: bool
    within_derivative_lifetime: bool | None
    exchange_limit_orders: bool
    exchange_market_orders: bool
    opening: OpeningLeverage | None


def _lot_counts(row: _Lots) -> CapacityLots:
    return CapacityLots(**{k: None if v is None else str(v) for k, v in row.model_dump().items()})


async def _opening(
    client: TBankHistoryClient,
    inventory: Inventory,
    broker: str,
    uid: str,
    order: Opening,
) -> OpeningLeverage:
    if inventory[1][uid] != "future":
        raise ValueError("Expected a futures listing")
    _, request = _prepare(inventory, LimitOrder(uid=uid, **order.model_dump()))
    quote = await client.futures_order_margin(inventory[0], broker, *request, max_age_ns=MAX_AGE_NS)
    notional, collateral = quote.opening_leverage_ratio
    if notional < 0 or collateral <= 0:
        raise ValueError("Invalid leverage components")

    return OpeningLeverage(
        order=order,
        notional_rub_nanos=str(notional),
        collateral_rub_nanos=str(collateral),
        commission_rub=_rub(quote.commission),
        required_cash_rub=_rub(quote.required_cash),
    )


async def _leverage(
    account: str,
    uid: str,
    opening: Opening | None,
    inventory: Inventory,
    source: "Source",
) -> Leverage:
    broker = source.account.broker_account.get_secret_value()
    provider, families = inventory
    family = families[uid]
    instrument = provider.id_by_uid(uid)
    client = TBankHistoryClient("sandbox", source.token.get_secret_value(), 12)
    started = time.time_ns()
    raw = await client.instrument_capabilities(provider, instrument, broker, MAX_AGE_NS)
    caps = _Capabilities.model_validate_json(raw)

    if (
        caps.account_id != f"TBANK_SANDBOX-{broker}"
        or caps.uid != uid
        or caps.instrument_id != str(instrument)
        or (
            caps.instrument_class != family
            and not (family == "currency" and caps.instrument_class == "metal")
        )
        or not started
        <= caps.started_at
        <= caps.reference_at
        <= caps.limits_at
        <= caps.received_at
        <= _received(started)
    ):
        raise ValueError("Invalid broker capability observation")
    estimate = await _opening(client, inventory, broker, uid, opening) if opening else None

    return Leverage(
        account=account,
        uid=uid,
        instrument_id=str(instrument),
        instrument_class=caps.instrument_class,
        lot_size=caps.lot_size,
        started_ns=str(started),
        received_ns=str(_received(started)),
        limits_ns=str(caps.limits_at),
        own_funds=_lot_counts(caps.own_funds),
        margin=_lot_counts(caps.margin),
        short_enabled=caps.short_enabled,
        buy_available=caps.buy_available,
        sell_available=caps.sell_available,
        api_trade_available=caps.api_trade_available,
        full_access=caps.full_access,
        within_derivative_lifetime=caps.within_derivative_lifetime,
        exchange_limit_orders=caps.exchange_limit_orders,
        exchange_market_orders=caps.exchange_market_orders,
        opening=estimate,
    )


class FuturesMargin(BaseModel):
    """
    Compare contract values with the broker's opening estimate.
    """

    notional_rub: str
    broker_notional_rub: str
    reference_margin_rub: str
    order_margin_rub: str
    required_cash_rub: str


class OptionPremium(BaseModel):
    """
    Report the signed premium cash flow including commission.
    """

    contract_premium_rub: str
    broker_premium_rub: str
    cash_flow_rub: str


class Estimate(Observation):
    """
    Price one derivative independently of account coverage.
    """

    order: Contract
    coverage_checked: Literal[False] = False
    commission_rub: str
    futures_margin: FuturesMargin | None
    option_premium: OptionPremium | None


class Capacity(Contract):
    """
    Show broker lot capacity and the free RUB balance after this request.
    """

    max_lots: str
    position_units: str
    projected_units: str
    required_cash_rub: str
    remaining_cash_rub: str
    commission_rub: str
    exchange_limit_orders: bool


class Limits(Observation):
    """
    Report one native observation for the entire batch in input order.
    """

    coverage_checked: Literal[True] = True
    observed_at_ns: str
    orders: list[Capacity]


def _prepare(inventory: Inventory, order: LimitOrder) -> tuple[Contract, Request]:
    provider, families = inventory
    family = families[order.uid]
    if family not in {"future", "option"}:
        raise ValueError("Expected derivative")
    key = provider.id_by_uid(order.uid)
    limit = Price.from_str(order.price)
    if limit.as_decimal() != Decimal(order.price) or limit.as_decimal() <= 0:
        raise ValueError("Invalid derivative limit")
    side = OrderSide.BUY if order.side == "BUY" else OrderSide.SELL

    contract = Contract(
        **order.model_dump(),
        instrument_id=str(key),
        price_unit="exchange_points" if family == "future" else "rub",
    )

    return contract, (key, side, order.lots, limit)


def _received(start: int) -> int:
    end = time.time_ns()
    if not 0 <= end - start <= MAX_AGE_NS:
        raise ValueError("Expired observation")
    return end


def _capacity(
    row: TBankDerivativeOrderPreview,
    contract: Contract,
    request: Request,
    broker: str,
    observed: int,
) -> Capacity:
    if (
        str(row.account_id) != f"TBANK_SANDBOX-{broker}"
        or row.observed_at_ns != observed
        or row.instrument_id != request[0]
        or row.side != request[1]
        or row.lots != contract.lots
        or row.max_lots < row.lots
    ):
        raise ValueError("Mismatched derivative observation")

    return Capacity(
        **contract.model_dump(),
        max_lots=str(row.max_lots),
        position_units=str(row.position_units),
        projected_units=str(row.projected_units),
        required_cash_rub=_rub(row.required_cash),
        remaining_cash_rub=_rub(row.remaining_cash),
        commission_rub=_rub(row.commission),
        exchange_limit_orders=row.exchange_limit_orders,
    )


async def _limits(
    account: Alias,
    orders: Batch,
    inventory: Inventory,
    broker: str,
    source: "Source",
) -> Limits:
    prepared = [_prepare(inventory, order) for order in orders]
    requests = [request for _, request in prepared]
    if len({request[0] for request in requests}) != len(orders):
        raise ValueError("Duplicate derivative")
    client = TBankHistoryClient("sandbox", source.token.get_secret_value(), 12)
    started = time.time_ns()
    rows = await client.preview_derivative_orders(
        inventory[0],
        broker,
        requests,
        max_age_ns=MAX_AGE_NS,
    )
    received = _received(started)

    if len(rows) != len(orders) or not rows:
        raise ValueError("Incomplete observation")
    observed = rows[0].observed_at_ns
    if not started <= observed <= received:
        raise ValueError("Invalid observation time")
    results = []
    for (contract, request), row in zip(prepared, rows, strict=True):
        results.append(_capacity(row, contract, request, broker, observed))

    return Limits(
        account=account,
        orders=results,
        observed_at_ns=str(observed),
        started_ns=str(started),
        received_ns=str(received),
    )


def _sessions(
    sources: dict[str, "Source"],
    accounts: Callable[[], list[str]],
) -> Callable[[str], AbstractAsyncContextManager[tuple[Inventory, str, "Source"]]]:
    inventories: dict[str, Inventory] = {}

    @asynccontextmanager
    async def session(account: str) -> AsyncGenerator[tuple[Inventory, str, "Source"]]:
        if account not in accounts() or account not in sources:
            raise ValueError("Unknown sandbox account")
        source = sources[account]
        if source.lock.locked():
            raise ValueError("Account observation in progress")
        async with source.lock:
            try:
                if account not in inventories:
                    inventories[account] = _inventory(source)
                yield inventories[account], source.account.broker_account.get_secret_value(), source
            except (KeyError, OSError, TypeError, RuntimeError, ValueError, ArithmeticError):
                raise ValueError(
                    "Sandbox derivative observation unavailable or inconsistent",
                ) from None

    return session


def register_derivative_risk(
    server: FastMCP,
    sources: dict[str, "Source"],
    accounts: Callable[[], list[str]],
) -> None:
    """
    Reuse sandbox authorization, locks and the complete server-owned inventory.
    """
    session = _sessions(sources, accounts)

    @server.tool(name="risk.leverage", annotations=READ)
    async def leverage(account: Alias, uid: Uid, opening: Opening | None = None) -> Leverage:
        """
        Read sandbox own-funds and margin limits in lots. Missing limits remain null.

        Optionally estimate gross opening leverage for a futures limit in points. Divide
        notional_rub_nanos by collateral_rub_nanos. The lot limits are unpriced and
        independent of the estimate. No wallet coverage or order admission is implied.

        """
        async with session(account) as (inventory, _, source):
            return await _leverage(account, uid, opening, inventory, source)

    @server.tool(name="reconciliation.collateral", annotations=READ)
    async def collateral(account: Alias, expected: Settlement | None = None) -> Collateral:
        """
        Reconcile a quiet sandbox RUB wallet, futures guarantee and signed native units.

        Pass a prior wallet as expected to identify changed fields. A null differences
        result means no baseline was supplied. Variation margin is not added to cash.

        """
        async with session(account) as (inventory, broker, source):
            return await _collateral(account, expected, inventory, broker, source)

    @server.tool(name="risk.margin", annotations=READ)
    async def margin(account: Alias, order: LimitOrder) -> Estimate:
        """
        Estimate opening futures margin or a premium-style option limit in sandbox.

        Use a configured UID, whole lots and a positive decimal string in exchange
        points for futures or RUB for options. This estimate skips wallet coverage. It
        neither authorizes trading nor reserves or submits an order.

        """
        async with session(account) as (inventory, broker, source):
            contract, request = _prepare(inventory, order)
            client = TBankHistoryClient("sandbox", source.token.get_secret_value(), 12)
            started = time.time_ns()
            future = None
            option = None

            if contract.price_unit == "exchange_points":
                quote = await client.futures_order_margin(
                    inventory[0],
                    broker,
                    *request,
                    max_age_ns=MAX_AGE_NS,
                )

                future = FuturesMargin(
                    notional_rub=_rub(quote.notional),
                    broker_notional_rub=_rub(quote.broker_notional),
                    reference_margin_rub=_rub(quote.reference_margin),
                    order_margin_rub=_rub(quote.order_margin),
                    required_cash_rub=_rub(quote.required_cash),
                )
            else:
                quote = await client.option_order_premium(
                    inventory[0],
                    broker,
                    *request,
                    max_age_ns=MAX_AGE_NS,
                )

                option = OptionPremium(
                    contract_premium_rub=_rub(quote.contract_premium),
                    broker_premium_rub=_rub(quote.broker_premium),
                    cash_flow_rub=_rub(quote.cash_flow),
                )

            return Estimate(
                account=account,
                order=contract,
                commission_rub=_rub(quote.commission),
                futures_margin=future,
                option_premium=option,
                started_ns=str(started),
                received_ns=str(_received(started)),
            )

    @server.tool(name="risk.limits", annotations=READ)
    async def limits(account: Alias, orders: Batch) -> Limits:
        """
        Check 1-8 distinct derivative DAY limits against one quiet sandbox RUB wallet.

        Use configured UIDs, whole lots and decimal strings in exchange points for
        futures or RUB for premium options. Sale proceeds and collateral releases are
        excluded. Inspect exchange_limit_orders separately for each contract. No local
        journal or operator profile check, trading permission, reservation or
        submission.

        """
        async with session(account) as (inventory, broker, source):
            return await _limits(account, orders, inventory, broker, source)

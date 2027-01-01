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
Whole-lot LiveNode sandbox verification with a restart between buy and sell.

If a snapshot stops after the native checkpoint is saved, repeat the same buy, sell or
restart phase with --observe. The recovered native result must match before missing
broker observations can be saved.

"""

import argparse
import asyncio
import json
import re
import threading
import time
import uuid
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import ROUND_CEILING
from decimal import ROUND_FLOOR
from decimal import Decimal
from pathlib import Path
from typing import Any

from sandbox_fund_cycle import journal_cash
from sandbox_reference_cycle import SAMPLES
from sandbox_reference_cycle import Sandbox
from sandbox_reference_cycle import exact
from sandbox_reference_cycle import load
from sandbox_reference_cycle import native_metadata
from sandbox_reference_cycle import save
from sandbox_reference_cycle import snapshot

from nautilus_trader.adapters.russian import TBankDataClientConfig
from nautilus_trader.adapters.russian import TBankDataClientFactory
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientConfig
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientFactory
from nautilus_trader.adapters.russian import TBankVerifiedInstrument
from nautilus_trader.adapters.russian import verify_tbank_sandbox_instrument
from nautilus_trader.common import Environment
from nautilus_trader.common import netting_position_id
from nautilus_trader.infrastructure import PostgresCacheConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.model import AccountId
from nautilus_trader.model import ClientId
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Money
from nautilus_trader.model import OrderDenied
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderRejected
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import TraderId
from nautilus_trader.trading import Strategy


DATA = ClientId("TBANK")
EXEC = ClientId("TBANK_SANDBOX_EXECUTION")


def _time_in_force(kind: str, instruction: str) -> TimeInForce:
    if instruction == "IOC":
        return TimeInForce.IOC

    if instruction == "FOK" and kind in {"bond", "currency", "metal"}:
        return TimeInForce.FOK
    raise ValueError("unsupported sandbox class time in force")


def initialize(api, out, kind, ticker, lots: int = 1, instruction: str = "IOC") -> None:
    """
    Create the scoped sandbox account and persist its instrument reference data.
    """
    if lots <= 0:
        raise ValueError("expected a positive lot count")
    _time_in_force(kind, instruction)
    method, board, default, _ = SAMPLES[kind]
    ticker = ticker or default
    instrument = api.read(
        "InstrumentsService",
        method,
        {
            "idType": "INSTRUMENT_ID_TYPE_TICKER",
            "id": ticker,
            "classCode": board,
        },
    )["instrument"]

    if instrument["ticker"] != ticker:
        raise RuntimeError("broker reference ticker differs")
    source = json.dumps(instrument, ensure_ascii=False).encode()
    manifest, terms = native_metadata(source, kind)
    status = api.read("MarketDataService", "GetTradingStatus", {"instrumentId": instrument["uid"]})
    if not (status.get("limitOrderAvailableFlag") and status.get("apiTradeAvailableFlag")):
        raise RuntimeError("broker does not admit limit orders at this time")
    out.mkdir(mode=0o700)
    save(out, "manifest", manifest)
    save(out, "terms", [terms])
    save(out, "scenario", {"kind": kind, "ticker": ticker, "lots": lots, "tif": instruction})
    (out / "instrument.json").write_bytes(source)
    name = f"nautilus-live-{kind}-{uuid.uuid4().hex[:8]}"
    save(out, "account-intent", {"name": name})
    account = api.read("SandboxService", "OpenSandboxAccount", {"name": name})["accountId"]
    save(out, "account", {"accountId": account, "name": name})
    api.read(
        "SandboxService",
        "SandboxPayIn",
        {
            "accountId": account,
            "amount": {"currency": "rub", "units": "300000", "nano": 0},
        },
    )
    snapshot(api, out, account, "opening")


def bond_reference(api, out, label) -> None:
    """
    Capture the broker coupon schedule and accrued interest.
    """
    instrument = load(out, "instrument")["uid"]
    now = datetime.now(UTC)

    for method, name, past_days, future_days in (
        ("GetAccruedInterests", "accrued-interest", 7, 3),
        ("GetBondCoupons", "coupon-calendar", 30, 180),
    ):
        response = api.read(
            "InstrumentsService",
            method,
            {
                "instrumentId": instrument,
                "from": (now - timedelta(days=past_days)).isoformat(),
                "to": (now + timedelta(days=future_days)).isoformat(),
            },
        )
        save(out, f"{label}-{name}", response)


class ClassCycle(Strategy):
    """
    Run one native sandbox phase for an instrument class.
    """

    def configure(
        self,
        account,
        instrument,
        lot,
        phase,
        handle,
        observed_order,
        wait_secs,
        time_in_force: TimeInForce = TimeInForce.IOC,
    ) -> None:
        """
        Set the scoped account, order size and requested execution phase.
        """
        self.account = account
        self.instrument = instrument
        self.lot = lot
        self.time_in_force = time_in_force
        self.phase = phase
        self.handle = handle
        self.observed_order = observed_order
        self.wait_secs = wait_secs
        self.intent = None
        self.fills: list[OrderFilled] = []
        self.result = None

    def on_start(self) -> None:
        """
        Start observing recovered state or subscribe for a fresh order.
        """
        if self.phase in {"restart", "reconcile"} or self.observed_order is not None:
            if self.observed_order is not None:
                order = self.cache.order(self.observed_order)
                if order is None:
                    raise RuntimeError("retained order is unavailable after reconciliation")
                events = order.events() if callable(order.events) else order.events
                self.fills = [event for event in events if isinstance(event, OrderFilled)]

            if self.wait_secs:
                self.clock.set_timer(
                    "collect-lifecycle",
                    timedelta(seconds=self.wait_secs),
                    callback=self.on_lifecycle_timer,
                )
            else:
                self.finish()
        else:
            account = self.cache.account(self.account)
            if account is None:
                raise RuntimeError("scoped account is unavailable after reconciliation")
            self.opening_event = account.last_event.event_id
            self.subscribe_quotes(self.instrument, client_id=DATA)
            self.request_book_snapshot(self.instrument, depth=10, client_id=DATA)
            self.next_book_request = time.monotonic() + 8
            self.clock.set_timer("check-class-fill", timedelta(seconds=1), callback=self.on_timer)

    def on_stop(self) -> None:
        """
        Unsubscribe from prices after an execution phase.
        """
        if self.phase not in {"restart", "reconcile"} and self.observed_order is None:
            self.unsubscribe_quotes(self.instrument, client_id=DATA)

    def on_lifecycle_timer(self, _) -> None:
        """
        Capture account state after the lifecycle observation window.
        """
        self.finish()

    def quantity(self) -> Decimal:
        """
        Return the signed position for the scoped account and instrument.
        """
        return sum(
            (
                position.signed_qty
                for position in self.cache.positions_open(
                    instrument_id=self.instrument,
                    account_id=self.account,
                )
            ),
            Decimal(0),
        )

    def on_quote(self, quote) -> None:
        """
        Evaluate the best bid and ask from a quote.
        """
        self.on_prices(quote.bid_price, quote.ask_price, quote.ts_event)

    def on_book(self, book) -> None:
        """
        Evaluate the best bid and ask from a book snapshot.
        """
        self.on_prices(book.best_bid_price(), book.best_ask_price(), book.ts_last)

    def on_prices(self, bid, ask, ts_event) -> None:
        """
        Submit the phase order when a fresh price and expected position are available.
        """
        if (
            self.phase not in {"buy", "sell"}
            or self.observed_order is not None
            or self.intent is not None
            or bid is None
            or ask is None
            or not 0 <= time.time_ns() - ts_event <= 60_000_000_000
        ):
            return
        buy = self.phase == "buy"
        if self.quantity() != (Decimal(0) if buy else self.lot.as_decimal()):
            return
        top = ask if buy else bid
        instrument = self.cache.instrument(self.instrument)
        if instrument is None:
            raise RuntimeError("scoped instrument is missing from the native cache")
        tick = instrument.price_increment.as_decimal()
        limit = top.as_decimal() * (Decimal("1.001") if buy else Decimal("0.999"))
        raw_ticks = (limit / tick).to_integral_value(rounding=ROUND_CEILING if buy else ROUND_FLOOR)
        price = Price.from_str(format(raw_ticks * tick, "f"))
        order = self.order_factory.limit(
            self.instrument,
            OrderSide.BUY if buy else OrderSide.SELL,
            self.lot,
            price,
            time_in_force=self.time_in_force,
            reduce_only=not buy,
        )
        self.intent = order.client_order_id
        print("NATIVE_SUBMIT", self.phase, self.intent, price, flush=True)
        target = netting_position_id(self.instrument, self.strategy_id)
        self.submit_order(order, position_id=target, client_id=EXEC)

    def on_order_filled(self, event) -> None:
        """
        Retain the fill belonging to this phase.
        """
        if event.client_order_id == self.intent:
            print("NATIVE_FILL", event, flush=True)
            self.fills.append(event)

    def on_order_denied(self, event: OrderDenied | OrderRejected) -> None:
        """
        Stop if the phase order is denied or rejected.
        """
        if event.client_order_id == self.intent:
            print("NATIVE_DENIED", event, flush=True)
            self.handle.stop()

    def on_order_rejected(self, event) -> None:
        """
        Stop if the broker rejects the phase order.
        """
        self.on_order_denied(event)

    def on_order_canceled(self, event) -> None:
        """
        Stop when the phase order cancels without a fill.
        """
        if event.client_order_id == self.intent and not self.fills:
            print("NATIVE_CANCELLED", event, flush=True)
            self.handle.stop()

    def on_timer(self, _) -> None:
        """
        Refresh missing prices and wait for the account update after a fill.
        """
        if self.intent is None and time.monotonic() >= self.next_book_request:
            self.request_book_snapshot(self.instrument, depth=10, client_id=DATA)
            self.next_book_request = time.monotonic() + 8

        if (
            self.fills
            and sum(event.last_qty.as_decimal() for event in self.fills) == self.lot.as_decimal()
        ):
            account = self.cache.account(self.account)
            if account is not None and account.last_event.event_id != self.opening_event:
                self.finish()

    def finish(self) -> None:
        """
        Record the native position, money and lifecycle evidence before stopping.
        """
        if self.result is not None:
            return
        self.result = self.capture_state()
        if self.result is not None:
            self.handle.stop()

    def _check_bond_equity(self, wallet: Money, exposure: Money) -> None:
        components = self.portfolio.bond_mark_values(self.account)
        if components is None:
            raise RuntimeError("missing clean and accrued bond values")
        clean, accrued = components
        if clean.as_decimal() + accrued.as_decimal() != exposure.as_decimal():
            raise RuntimeError("inconsistent dirty bond value")
        snapshot = self.portfolio.build_snapshot(self.account)
        equity = self.portfolio.equity(self.instrument.venue, account_id=self.account)
        expected = wallet.as_decimal() + exposure.as_decimal()

        if (
            snapshot is None
            or snapshot.is_stale
            or snapshot.total_equity != [equity[exposure.currency]]
            or equity[exposure.currency].as_decimal() != expected
        ):
            raise RuntimeError("bond equity differs from wallet plus dirty exposure")

    def capture_state(self) -> dict[str, Any] | None:
        """
        Capture a detached checkpoint on the node thread.
        """
        account = self.cache.account(self.account)
        if account is None:
            return None

        fills = []

        for event in self.fills:
            if event.commission is None:
                raise RuntimeError("native trade commission unresolved")
            fills.append(
                {
                    "trade": str(event.trade_id),
                    "venue_order": str(event.venue_order_id),
                    "price": str(event.last_px),
                    "quantity": str(event.last_qty),
                    "fee": str(event.commission.as_decimal()),
                },
            )

        result = {
            "position": str(self.quantity()),
            "money": {
                currency.code: str(balance.total.as_decimal())
                for currency, balance in account.balances().items()
            },
            "blocked": {
                currency.code: str(balance.locked.as_decimal())
                for currency, balance in account.balances().items()
                if balance.locked.as_decimal()
            },
            "fills": fills,
            "fill": fills[0] if len(fills) == 1 else None,
        }

        info = account.last_event.info or {}
        if "nautilus.reported_bond.v1" in info:
            realized = self.portfolio.realized_pnl(self.instrument, account_id=self.account)
            if realized is None:
                raise RuntimeError("bond position differs from reconciled account")
            # Only settled values belong in the immutable restart checkpoint.
            result["bond_realized_rub"] = str(realized.as_decimal())
            exposure = self.portfolio.net_exposure(self.instrument, account_id=self.account)
            unrealized = self.portfolio.unrealized_pnl(self.instrument, account_id=self.account)
            total = self.portfolio.total_pnl(self.instrument, account_id=self.account)
            if exposure is not None and unrealized is not None and total is not None:
                if total.as_decimal() != realized.as_decimal() + unrealized.as_decimal():
                    raise RuntimeError("inconsistent bond portfolio totals")
                self._check_bond_equity(account.balances()[exposure.currency].total, exposure)
                print(
                    "BOND_PORTFOLIO_RUB",
                    realized.as_decimal(),
                    unrealized.as_decimal(),
                    total.as_decimal(),
                    exposure.as_decimal(),
                    flush=True,
                )
            elif not self.quantity():
                raise RuntimeError("missing flat bond portfolio totals")

        result.update(
            (key, info[key])
            for key in ("tbank.lifecycle.v1", "tbank.futures_margin.v1")
            if key in info
        )
        return result


def _cycle_kind(out: Path, manifest: dict[str, Any], phase: str, observe: bool) -> str:
    if manifest["family"] == "fund":
        if phase != "reconcile" or observe:
            raise RuntimeError("retained fund cycles support read-only reconciliation")
        return "fund"
    return load(out, "scenario")["kind"]


def _checkpoint(cycle: int, name: str) -> str:
    if cycle < 1:
        raise ValueError("invalid cycle number")
    return name if cycle == 1 else f"cycle-{cycle}-{name}"


def _scenario_lots(out: Path, kind: str, cycle: int = 1) -> int:
    if kind == "fund":
        if cycle != 1:
            raise ValueError("fund reconciliation requires the original cycle")
        return 1
    return _recorded_lots(out, cycle)


def _recorded_lots(out: Path, cycle: int) -> int:
    scenario = load(out, _checkpoint(cycle, "scenario"))
    lots = scenario.get("lots", 1 if cycle == 1 else None)
    if type(lots) is not int or lots <= 0:
        raise ValueError("invalid scenario lot count")
    return lots


def _order_records(journal: Path) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    records = [json.loads(row) for row in journal.read_text(encoding="utf-8").splitlines()]
    states = {}
    intents = []

    for row in records:
        if "Submit" in row:
            intents.append(row["Submit"])
        elif "DerivativeSubmit" in row:
            intents.append(row["DerivativeSubmit"]["order"])
        elif "Observe" in row or "SandboxIocExecution" in row:
            state = (
                row["Observe"] if "Observe" in row else row["SandboxIocExecution"]["observation"]
            )
            states[state["request_id"]] = state
    return intents, states


def _retained_orders(
    journal: Path,
    phase: str,
    observe: bool,
    lots: int,
    cycle: int = 1,
    *,
    allow_missing_reply: bool = False,
) -> list[dict[str, Any]]:
    intents, states = _order_records(journal)
    unresolved = [
        order
        for order in intents
        if states.get(order["request_id"], {}).get("status")
        not in {
            "EXECUTION_REPORT_STATUS_FILL",
            "EXECUTION_REPORT_STATUS_CANCELLED",
            "EXECUTION_REPORT_STATUS_REJECTED",
        }
    ]

    # Only a read-only observation may start with a missing broker reply.
    # The node must reconcile the original request before we capture a fill.
    if unresolved and not (
        allow_missing_reply
        and observe
        and phase in {"buy", "sell"}
        and len(unresolved) == 1
        and unresolved[0] is intents[-1]
        and intents[-1]["request_id"] not in states
        and intents[-1]["instruction"] in {"LimitIoc", "LimitFok"}
        and intents[-1]["lots"] == lots
        and intents[-1]["side"] == phase.upper()
    ):
        raise RuntimeError("an unresolved submission requires recovery before this phase")
    retained = [
        order
        for order in intents
        if states.get(order["request_id"], {}).get("lots_executed", 0) > 0
    ]

    prior = 2 * (cycle - 1)
    if prior < 0 or len(retained) < prior:
        raise RuntimeError("previous cycle has not completed")

    for index, order in enumerate(retained):
        number = index // 2 + 1
        expected_lots = lots if index >= prior else _recorded_lots(journal.parent, number)
        state = states[order["request_id"]]
        if order["lots"] != expected_lots or state["lots_executed"] != expected_lots:
            raise RuntimeError(
                "partial or mismatched order requires reconciliation before this phase",
            )

        if index < prior:
            side = "buy" if index % 2 == 0 else "sell"
            snapshot = load(journal.parent, _checkpoint(number, f"{side}-native"))
            venues = {fill["venue_order"] for fill in _native_fills(snapshot)}
            if order["side"] != side.upper() or venues != {state["venue_order_id"]}:
                raise RuntimeError("previous cycle differs from the execution journal")

    retained.extend(unresolved)
    actual = [order["side"] for order in retained[prior:]]

    if phase == "reconcile":
        permitted = (["BUY"], ["BUY", "SELL"])
    else:
        expected = {"buy": [], "sell": ["BUY"], "restart": ["BUY", "SELL"]}[phase]
        if observe:
            expected.append(phase.upper())
        permitted = (expected,)

    if actual not in permitted:
        raise RuntimeError("existing journal requires investigation before this phase")

    return retained


def run_live(
    out,
    token,
    postgres,
    phase,
    observe,
    wait_secs=0,
    *,
    strategy: ClassCycle | None = None,
    retained_derivative: bool = False,
    cycle: int = 1,
) -> dict[str, Any] | None:
    """
    Run the sandbox node for one execution or reconciliation phase.
    """
    manifest = load(out, "manifest")
    mapping = manifest["mapping"]
    terms = json.dumps(load(out, "terms"))
    account = load(out, "account")["accountId"]
    kind = _cycle_kind(out, manifest, phase, observe)
    lots = _scenario_lots(out, kind, cycle)
    scenario = {} if kind == "fund" else load(out, _checkpoint(cycle, "scenario"))
    time_in_force = _time_in_force(kind, scenario.get("tif", "IOC"))

    async def verify() -> TBankVerifiedInstrument:
        """
        Verify the instrument against the sandbox before starting the node.
        """
        return await verify_tbank_sandbox_instrument(token, json.dumps(manifest), terms, 12)

    journal = out / "orders.journal"

    if retained_derivative:
        if kind not in {"option", "future"} or phase != "reconcile" or observe:
            raise ValueError("retained derivative requires read-only derivative reconciliation")
        execution = TBankSandboxExecutionClientConfig.for_derivative_recovery(
            account,
            token,
            journal,
            json.dumps(manifest),
            terms,
            (out / "instrument.json").read_bytes(),
            timeout_secs=12,
        )
    else:
        verified = asyncio.run(verify())

        execution = TBankSandboxExecutionClientConfig(
            account,
            token,
            journal,
            [verified],
            terms,
            timeout_secs=12,
        )

    if not journal.exists():
        if phase != "buy":
            raise RuntimeError("cannot recover a missing execution journal")
        execution.create_journal()
    retained = _retained_orders(
        journal,
        phase,
        observe,
        lots,
        cycle,
        allow_missing_reply=observe,
    )

    builder = (
        LiveNode.builder(
            "TBANK-CLASS",
            TraderId(f"TBANK-{kind.upper()}-001"),
            Environment.SANDBOX,
        )
        .with_cache_database_factory(PostgresCacheConfig(**postgres))
        .with_timeout_connection_secs(60)
        .with_timeout_reconciliation_secs(60)
    )

    if not retained_derivative:
        provider = TBankInstrumentProvider([json.dumps(manifest)], terms)
        data = TBankDataClientConfig([], "sandbox", token, 12, provider=provider)
        builder = builder.add_data_client(None, TBankDataClientFactory(), data)

    node = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), execution).build()

    if strategy is None:
        strategy = ClassCycle()
    strategy.configure(
        AccountId(f"TBANK_SANDBOX-{account}"),
        InstrumentId.from_str(mapping["instrument"]),
        Quantity.from_str(str(mapping["lot_size"] * lots)),
        phase,
        node.handle(),
        ClientOrderId(retained[-1]["client_order_id"]) if observe else None,
        wait_secs,
        time_in_force,
    )
    node.add_strategy(strategy)
    timer = threading.Timer(wait_secs + 150, node.handle().stop)
    timer.daemon = True
    timer.start()
    try:
        node.run()
    finally:
        timer.cancel()
        node.dispose()

    if observe:
        confirmed = _retained_orders(journal, phase, True, lots, cycle)
        if confirmed[-1]["request_id"] != retained[-1]["request_id"]:
            raise RuntimeError("recovered a different class submission")
    return strategy.result


def _audit_account(
    out: Path,
    phase: str,
    label: str,
    kind: str,
    native: dict[str, Any],
    cycle: int = 1,
) -> None:
    mapping = load(out, "manifest")["mapping"]
    positions = load(out, f"{label}-positions")
    broker_money = {
        item["currency"].upper(): exact(item) for item in positions["money"] if exact(item)
    }
    native_money = {
        currency: Decimal(amount) for currency, amount in native["money"].items() if Decimal(amount)
    }

    if phase in {"sell", "restart"} and any(exact(item) for item in positions.get("blocked", [])):
        raise RuntimeError("closing snapshot retains broker cash encumbrance")

    if "blocked" in native:
        broker_blocked = {
            item["currency"].upper(): exact(item)
            for item in positions.get("blocked", [])
            if exact(item)
        }

        if broker_blocked != {
            currency: Decimal(amount) for currency, amount in native["blocked"].items()
        }:
            raise RuntimeError("broker and native cash blocks differ")
    broker_rows = (
        positions.get("securities", [])
        + positions.get("futures", [])
        + positions.get("options", [])
    )
    holdings = [row for row in broker_rows if row["instrumentUid"] == mapping["uid"]]
    broker_units = sum((Decimal(row["balance"]) for row in holdings), Decimal(0))

    if kind in {"currency", "metal"}:
        asset = load(out, "instrument")["nominal"]["currency"].upper()
        broker_units = broker_money.get(asset, Decimal(0))

    order_units = Decimal(mapping["lot_size"]) * _scenario_lots(out, kind, cycle)
    if phase == "reconcile":
        permitted_units = {Decimal(0), order_units}
    else:
        permitted_units = {order_units if phase == "buy" else Decimal(0)}

    if (
        broker_money != native_money
        or broker_units != Decimal(native["position"])
        or broker_units not in permitted_units
    ):
        raise RuntimeError(f"broker and native cash or positions differ at {phase}")

    if "tbank.futures_margin.v1" in native and not broker_units:
        # A flat scoped account has no changing mark on an open contract.
        portfolio = load(out, f"{label}-portfolio")
        for broker_field, native_field in (
            ("totalVarMargin", "account_indicative_nanos"),
            ("totalVarMarginSettled", "account_scheduled_nanos"),
        ):
            quotation = portfolio.get(broker_field)
            margin = native["tbank.futures_margin.v1"][native_field]

            if (None if quotation is None else exact(quotation).scaleb(9)) != (
                None if margin is None else Decimal(margin)
            ):
                raise RuntimeError("native variation margin differs from broker")


def _settled_operations(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    # Sandbox history can include the full proposed payment on canceled orders.
    # Only skip a cancellation with explicit evidence of zero execution.
    settled = []

    for row in rows:
        if row.get("state") == "OPERATION_STATE_EXECUTED":
            settled.append(row)
            continue

        if (
            row.get("state") != "OPERATION_STATE_CANCELED"
            or row.get("type") not in {"OPERATION_TYPE_BUY", "OPERATION_TYPE_SELL"}
            or not re.fullmatch(r"[1-9][0-9]*", str(row.get("quantity")))
            or row.get("quantityDone") != "0"
            or row.get("quantityRest") != row["quantity"]
            or row.get("childOperations") != []
            or row.get("tradesInfo") is not None
            or any(
                not isinstance(row.get(field), dict)
                or row[field].get("units") != "0"
                or row[field].get("nano") != 0
                for field in ("commission", "accruedInt")
            )
        ):
            raise RuntimeError("unresolved sandbox operation")
    return settled


def _audit_lifecycle(operations: list[dict[str, Any]], native: dict[str, Any]) -> None:
    if "bond_realized_rub" in native and not Decimal(native["position"]):
        net = sum(
            exact(row["payment"]) for row in operations if row["type"] != "OPERATION_TYPE_INPUT"
        )

        if net != Decimal(native["bond_realized_rub"]):
            raise RuntimeError("native realized bond PnL differs from settled operations")

    by_id = {op["id"]: op for op in operations}
    by_trade = {
        trade["num"]: row
        for row in operations
        for trade in row.get("tradesInfo", {}).get("trades", [])
    }

    postings = native.get("tbank.lifecycle.v1", {})

    for row in operations:
        if (
            row.get("type")
            in {
                "OPERATION_TYPE_ACCRUING_VARMARGIN",
                "OPERATION_TYPE_WRITING_OFF_VARMARGIN",
            }
            and row.get("state") == "OPERATION_STATE_EXECUTED"
        ):
            posting = postings.get(f"operation:{row['id']}")
            if posting is None or bool(row["instrumentUid"]) != bool(posting["instrument_id"]):
                raise RuntimeError("missing or misattributed variation margin")

    for key, evidence in postings.items():
        source, identity = key.split(":", 1)
        if source in {"trade", "bond_order"}:
            row = by_trade[identity] if source == "trade" else by_id[identity]
            if exact(row["accruedInt"]).scaleb(9) != Decimal(
                evidence["accrued_interest_nanos"],
            ) or exact(row["payment"]).scaleb(9) != Decimal(evidence["dirty_payment_nanos"]):
                raise RuntimeError("recorded bond acquisition or sale differs from broker")
        else:
            row = by_id[identity]
            if row["type"] != evidence["type"] or exact(row["payment"]).scaleb(9) != Decimal(
                evidence["amount_nanos"],
            ):
                raise RuntimeError("recorded lifecycle posting differs from broker")


def _audit_fills(
    out: Path,
    kind: str,
    fills: list[dict[str, Any]],
    operations: list[dict[str, Any]],
) -> None:
    for venue in {fill["venue_order"] for fill in fills}:
        (trade,) = (op for op in operations if op["id"] == venue)
        executions = trade["tradesInfo"]["trades"]
        reported = {row["num"]: row for row in executions}
        group = [fill for fill in fills if fill["venue_order"] == venue]

        if (
            len(reported) != len(executions)
            or len(group) != len(executions)
            or set(reported) != {fill["trade"] for fill in group}
        ):
            raise RuntimeError("sandbox operation trade coverage differs from native fills")

        for fill in group:
            execution = reported[fill["trade"]]
            wire = exact(execution["price"])
            if kind == "bond":
                wire = wire * 100 / exact(load(out, "instrument")["nominal"])
            elif kind in {"metal", "currency"}:
                wire *= exact(load(out, "instrument")["nominal"])

            if (Decimal(execution["quantity"]), wire) != (
                Decimal(fill["quantity"]),
                Decimal(fill["price"]),
            ):
                raise RuntimeError("native trade economics differ from executed operation")
        (fee,) = (
            op
            for op in operations
            if op.get("parentOperationId") == venue and op["type"] == "OPERATION_TYPE_BROKER_FEE"
        )

        if -exact(fee["payment"]) != sum(Decimal(fill["fee"]) for fill in group):
            raise RuntimeError("native fill commissions differ from broker debit")


def _native_fills(native: dict[str, Any]) -> list[dict[str, Any]]:
    if "fills" in native:
        return native["fills"]
    return [] if native["fill"] is None else [native["fill"]]


def _phase_fills(
    out: Path,
    kind: str,
    native: dict[str, Any],
    cycle: int = 1,
) -> list[dict[str, Any]]:
    fills = _native_fills(native)
    units = Decimal(load(out, "manifest")["mapping"]["lot_size"]) * _scenario_lots(out, kind, cycle)

    if (
        len({fill["venue_order"] for fill in fills}) != 1
        or any(Decimal(fill["quantity"]) <= 0 or Decimal(fill["fee"]) < 0 for fill in fills)
        or sum(Decimal(fill["quantity"]) for fill in fills) != units
    ):
        raise RuntimeError("native fills do not cover the configured sandbox order")
    return fills


def _fund_fills(out: Path) -> list[dict[str, Any]]:
    if journal_cash(out) is None:
        raise RuntimeError("incomplete fund journal")
    records = [
        json.loads(row) for row in (out / "orders.journal").read_text(encoding="utf-8").splitlines()
    ]
    orders = {row["Submit"]["request_id"]: row["Submit"] for row in records if "Submit" in row}
    matched = {
        row["Costs"]["request_id"]: row["Costs"]["matched"] for row in records if "Costs" in row
    }
    fills = []

    for request, order in orders.items():
        (cost,) = matched[request]["costs"]
        stage = cost["stage"]
        fills.append(
            {
                "trade": stage["trade_id"],
                "venue_order": matched[request]["operation_id"],
                "price": Decimal(stage["price"]["amount_nanos"]).scaleb(-9),
                "quantity": stage["lots"] * order["lot_size"],
                "fee": Decimal(cost["commission"]["amount_nanos"]).scaleb(-9),
            },
        )
    return fills


def _recovered_fills(
    out: Path,
    kind: str,
    cycle: int,
    phase: str,
    *,
    open_position: bool,
) -> list[dict[str, Any]]:
    fills = []

    for number in range(1, cycle + 1):
        for side in ("buy", "sell"):
            key = _checkpoint(number, f"{side}-native")

            if (
                number == cycle
                and side == "sell"
                and phase == "reconcile"
                # A sale recorded later does not belong to an earlier open checkpoint.
                and (open_position or not (out / f"{key}.json").exists())
            ):
                continue
            fills.extend(_phase_fills(out, kind, load(out, key), number))
    return fills


def audit(out, phase, native, label=None, *, cycle=1) -> None:
    """
    Compare the native account, fills and lifecycle evidence to the broker.
    """
    label = label or _checkpoint(cycle, phase)
    fund = load(out, "manifest")["family"] == "fund"
    kind = "fund" if fund else load(out, "scenario")["kind"]
    if native is None or load(out, f"{label}-orders").get("orders"):
        raise RuntimeError("missing terminal native state or active broker orders")
    _audit_account(out, phase, label, kind, native, cycle)

    if fund:
        if (
            phase != "reconcile"
            or _native_fills(native)
            or Decimal(native["position"])
            or native["blocked"]
        ):
            raise RuntimeError("fund observation requires flat reconciliation")
        fills = _fund_fills(out)
    elif phase in {"restart", "reconcile"}:
        if _native_fills(native):
            raise RuntimeError("unexpected new fill during restart")
        fills = _recovered_fills(
            out,
            kind,
            cycle,
            phase,
            open_position=bool(Decimal(native["position"])),
        )
    else:
        fills = _phase_fills(out, kind, native, cycle)

    if not fills or any(fill is None for fill in fills):
        raise RuntimeError("missing native fill event")

    if len({fill["trade"] for fill in fills}) != len(fills):
        raise RuntimeError("duplicate trade across native orders")
    operations = load(out, f"{label}-operations")
    if operations.get("hasNext"):
        raise RuntimeError("recorded operations are incomplete")
    settled = _settled_operations(operations["items"])
    _audit_lifecycle(settled, native)
    _audit_fills(out, kind, fills, settled)
    print(json.dumps({"phase": phase, **native}), flush=True)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("init", "buy", "sell", "restart", "reconcile", "replay"))
    parser.add_argument("output", type=Path)
    parser.add_argument("--kind", choices=("bond", "currency", "metal", "future", "option"))
    parser.add_argument("--ticker")
    parser.add_argument("--lots", type=int)
    parser.add_argument("--time-in-force", choices=("IOC", "FOK"))
    parser.add_argument("--cycle", type=int, default=1)
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--postgres", type=Path)
    parser.add_argument("--observe", action="store_true")
    parser.add_argument("--label")
    parser.add_argument("--retained-derivative", action="store_true")
    parser.add_argument("--wait-secs", type=int, default=0)
    args = parser.parse_args()
    if args.cycle < 1 or (args.phase == "init" and args.cycle != 1):
        parser.error("cycle numbering starts at 1 and init creates only the first cycle")
    new_buy = args.cycle > 1 and args.phase == "buy" and not args.observe
    if args.lots is not None and (args.lots <= 0 or not (args.phase == "init" or new_buy)):
        parser.error("--lots requires init or a subsequent cycle buy and a positive lot count")

    if args.time_in_force and not (args.phase == "init" or new_buy):
        parser.error("--time-in-force requires init or a subsequent cycle buy")

    if args.label is not None and (
        args.phase not in {"reconcile", "replay"}
        or not re.fullmatch(r"reconcile-[a-zA-Z0-9-]+", args.label)
    ):
        parser.error("--label requires reconcile or replay and a name such as reconcile-followup")

    if args.retained_derivative and args.phase != "reconcile":
        parser.error("--retained-derivative requires reconcile")

    if args.observe and args.phase not in {"buy", "sell", "restart"}:
        parser.error("--observe requires buy, sell or restart")

    if args.wait_secs < 0 or (args.wait_secs and args.phase != "reconcile"):
        parser.error("--wait-secs requires reconcile and a nonnegative duration")

    return args


def _begin_cycle(
    out: Path,
    cycle: int,
    lots: int | None,
    instruction: str | None = None,
) -> None:
    previous = cycle - 1
    label = _checkpoint(previous, "restart")
    audit(out, "restart", load(out, f"{label}-native"), label, cycle=previous)
    scenario = _checkpoint(cycle, "scenario")
    if (out / f"{scenario}.json").exists():
        if lots is not None and lots != _recorded_lots(out, cycle):
            raise ValueError("cannot resize a recorded cycle")

        if instruction is not None and instruction != load(out, scenario).get("tif", "IOC"):
            raise ValueError("cannot change time in force for a recorded cycle")
        return

    if lots is None or lots <= 0:
        raise ValueError("a new cycle requires an explicit positive --lots")
    _time_in_force(load(out, "scenario")["kind"], instruction or "IOC")
    save(out, scenario, {"lots": lots, "tif": instruction or "IOC"})


def _replay(args: argparse.Namespace) -> None:
    phases = ("reconcile",) if args.label else ("buy", "sell", "restart")
    for phase in phases:
        label = _checkpoint(args.cycle, args.label or phase)
        audit(args.output, phase, load(args.output, f"{label}-native"), label, cycle=args.cycle)


def _capture_phase(api, out, label, observed, observe: bool) -> None:
    if observed is None:
        raise RuntimeError("no native checkpoint available for this phase")
    account = load(out, "account")["accountId"]
    resume = observe and (out / f"{label}-native.json").exists()
    if resume:
        if load(out, f"{label}-native") != observed:
            raise RuntimeError("recovered execution differs from the original native checkpoint")
    else:
        save(out, f"{label}-native", observed)
    snapshot(api, out, account, label, resume=resume)


def main() -> None:
    """
    Parse and dispatch instrument class verification commands.
    """
    args = _parse_args()
    if args.phase == "replay":
        _replay(args)
        return

    if args.cycle > 1 and args.phase == "buy" and not args.observe:
        _begin_cycle(args.output, args.cycle, args.lots, args.time_in_force)
    api = Sandbox(args.token_file)
    if args.phase == "init":
        initialize(
            api,
            args.output,
            args.kind,
            args.ticker,
            args.lots or 1,
            args.time_in_force or "IOC",
        )
        return
    label = _checkpoint(args.cycle, args.label or args.phase)
    recorded = (args.output / f"{label}-native.json").exists()
    if args.observe and args.phase == "restart" and not recorded:
        raise FileNotFoundError("restart observation requires a saved native checkpoint")

    if not args.observe and recorded:
        raise FileExistsError("phase already recorded, use replay or a fresh reconciliation label")
    observed = run_live(
        args.output,
        args.token_file.read_text(encoding="utf-8").strip(),
        json.loads(args.postgres.read_bytes()),
        args.phase,
        args.observe and args.phase in {"buy", "sell"},
        args.wait_secs,
        retained_derivative=args.retained_derivative,
        cycle=args.cycle,
    )
    _capture_phase(api, args.output, label, observed, args.observe)
    audit(args.output, args.phase, observed, label, cycle=args.cycle)
    if args.phase == "reconcile" and load(args.output, "scenario")["kind"] == "bond":
        bond_reference(api, args.output, label)


if __name__ == "__main__":
    main()

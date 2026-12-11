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


"""One-lot LiveNode sandbox verification with a restart between buy and sell."""

import argparse
import asyncio
import json
import threading
import time
import uuid
from datetime import timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from pathlib import Path

from nautilus_trader.adapters.russian import (
    RussianBarMapping,
    TBankDataClientConfig,
    TBankDataClientFactory,
    TBankSandboxExecutionClientConfig,
    TBankSandboxExecutionClientFactory,
    verify_tbank_sandbox_instrument,
)
from nautilus_trader.common import Environment
from nautilus_trader.infrastructure import PostgresCacheConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.model import (
    AccountId,
    BarType,
    ClientId,
    ClientOrderId,
    InstrumentId,
    OrderFilled,
    OrderSide,
    Price,
    Quantity,
    TimeInForce,
    TraderId,
)
from nautilus_trader.trading import Strategy
from sandbox_reference_cycle import (
    SAMPLES,
    Sandbox,
    exact,
    load,
    native_metadata,
    save,
    snapshot,
)

DATA = ClientId("TBANK")
EXEC = ClientId("TBANK_SANDBOX_EXECUTION")


def initialize(api, out, kind, ticker):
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
    status = api.read(
        "MarketDataService", "GetTradingStatus", {"instrumentId": instrument["uid"]}
    )
    if not (
        status.get("limitOrderAvailableFlag") and status.get("apiTradeAvailableFlag")
    ):
        raise RuntimeError("broker does not admit limit orders at this time")
    out.mkdir(mode=0o700)
    save(out, "manifest", manifest)
    save(out, "terms", [terms])
    save(out, "scenario", {"kind": kind, "ticker": ticker})
    (out / "instrument.json").write_bytes(source)
    name = f"nautilus-live-{kind}-{uuid.uuid4().hex[:8]}"
    save(out, "account-intent", {"name": name})
    account = api.read("SandboxService", "OpenSandboxAccount", {"name": name})[
        "accountId"
    ]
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


class ClassCycle(Strategy):
    def configure(self, account, instrument, lot, phase, handle, observed_order):
        self.account = account
        self.instrument = instrument
        self.lot = lot
        self.phase = phase
        self.handle = handle
        self.observed_order = observed_order
        self.intent = None
        self.fill = None
        self.result = None

    def on_start(self):
        if self.phase == "restart" or self.observed_order is not None:
            if self.observed_order is not None:
                order = self.cache.order(self.observed_order)
                events = order.events() if callable(order.events) else order.events
                (self.fill,) = [
                    event for event in events if isinstance(event, OrderFilled)
                ]
            self.finish()
        else:
            self.opening_event = self.cache.account(self.account).last_event.event_id
            self.subscribe_quotes(self.instrument, client_id=DATA)
            self.request_book_snapshot(self.instrument, depth=10, client_id=DATA)
            self.next_book_request = time.monotonic() + 8
            self.clock.set_timer(
                "check-class-fill", timedelta(seconds=1), callback=self.on_timer
            )

    def on_stop(self):
        if self.phase != "restart" and self.observed_order is None:
            self.unsubscribe_quotes(self.instrument, client_id=DATA)

    def quantity(self):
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

    def on_quote(self, quote):
        self.on_prices(quote.bid_price, quote.ask_price, quote.ts_event)

    def on_book(self, book):
        self.on_prices(book.best_bid_price(), book.best_ask_price(), book.ts_last)

    def on_prices(self, bid, ask, ts_event):
        if (
            self.intent is not None
            or bid is None
            or ask is None
            or not 0 <= time.time_ns() - ts_event <= 60_000_000_000
        ):
            return
        buy = self.phase == "buy"
        if self.quantity() != (Decimal(0) if buy else self.lot.as_decimal()):
            return
        top = ask if buy else bid
        tick = self.cache.instrument(self.instrument).price_increment.as_decimal()
        limit = top.as_decimal() * (Decimal("1.001") if buy else Decimal("0.999"))
        raw_ticks = (limit / tick).to_integral_value(
            rounding=ROUND_CEILING if buy else ROUND_FLOOR
        )
        price = Price.from_str(format(raw_ticks * tick, "f"))
        order = self.order_factory.limit(
            self.instrument,
            OrderSide.BUY if buy else OrderSide.SELL,
            self.lot,
            price,
            time_in_force=TimeInForce.IOC,
        )
        self.intent = order.client_order_id
        print("NATIVE_SUBMIT", self.phase, self.intent, price, flush=True)
        self.submit_order(order, client_id=EXEC)

    def on_order_filled(self, event):
        if event.client_order_id == self.intent:
            print("NATIVE_FILL", event, flush=True)
            self.fill = event

    def on_order_denied(self, event):
        if event.client_order_id == self.intent:
            print("NATIVE_DENIED", event, flush=True)
            self.handle.stop()

    def on_order_rejected(self, event):
        self.on_order_denied(event)

    def on_order_canceled(self, event):
        if event.client_order_id == self.intent and self.fill is None:
            print("NATIVE_CANCELLED", event, flush=True)
            self.handle.stop()

    def on_timer(self, _):
        if self.intent is None and time.monotonic() >= self.next_book_request:
            self.request_book_snapshot(self.instrument, depth=10, client_id=DATA)
            self.next_book_request = time.monotonic() + 8
        if self.fill is not None:
            account = self.cache.account(self.account)
            if (
                account is not None
                and account.last_event.event_id != self.opening_event
            ):
                self.finish()

    def finish(self):
        account = self.cache.account(self.account)
        if account is None:
            return
        self.result = {
            "position": str(self.quantity()),
            "money": {
                currency.code: str(balance.total.as_decimal())
                for currency, balance in account.balances().items()
            },
            "fill": None
            if self.fill is None
            else {
                "trade": str(self.fill.trade_id),
                "venue_order": str(self.fill.venue_order_id),
                "price": str(self.fill.last_px),
                "quantity": str(self.fill.last_qty),
                "fee": str(self.fill.commission.as_decimal()),
            },
        }
        self.handle.stop()


def run_live(out, token, postgres, phase, observe):
    manifest = load(out, "manifest")
    mapping = manifest["mapping"]
    terms = json.dumps(load(out, "terms"))
    account = load(out, "account")["accountId"]
    scenario = load(out, "scenario")

    async def verify():
        return await verify_tbank_sandbox_instrument(
            token, json.dumps(manifest), terms, 12
        )

    verified = asyncio.run(verify())
    journal = out / "orders.journal"
    execution = TBankSandboxExecutionClientConfig(
        account, token, journal, [verified], terms, timeout_secs=12
    )
    if not journal.exists():
        if phase != "buy":
            raise RuntimeError("cannot recover a missing execution journal")
        execution.create_journal()
    records = [json.loads(row) for row in journal.read_text().splitlines()]
    states = {
        row["Observe"]["request_id"]: row["Observe"]
        for row in records
        if "Observe" in row
    }
    intents = [row["Submit"] for row in records if "Submit" in row]
    if any(
        states.get(order["request_id"], {}).get("status")
        not in {
            "EXECUTION_REPORT_STATUS_FILL",
            "EXECUTION_REPORT_STATUS_CANCELLED",
            "EXECUTION_REPORT_STATUS_REJECTED",
        }
        for order in intents
    ):
        raise RuntimeError(
            "an unresolved submission requires recovery before this phase"
        )
    retained = [
        order for order in intents if states[order["request_id"]]["lots_executed"] == 1
    ]
    expected = {"buy": [], "sell": ["BUY"], "restart": ["BUY", "SELL"]}[phase]
    if observe and phase != "restart":
        expected.append(phase.upper())
    if [order["side"] for order in retained] != expected:
        raise RuntimeError("existing journal requires investigation before this phase")
    bars = RussianBarMapping(
        BarType.from_str(f"{mapping['instrument']}-1-MINUTE-LAST-EXTERNAL"),
        mapping["price_precision"],
        mapping["size_precision"],
        str(mapping["lot_size"]),
    )
    data = TBankDataClientConfig([(bars, mapping["uid"])], "sandbox", token, 12)
    node = (
        LiveNode.builder(
            "TBANK-CLASS",
            TraderId(f"TBANK-{scenario['kind'].upper()}-001"),
            Environment.SANDBOX,
        )
        .with_cache_database_factory(PostgresCacheConfig(**postgres))
        .with_timeout_connection_secs(60)
        .with_timeout_reconciliation_secs(60)
        .add_data_client(None, TBankDataClientFactory(), data)
        .add_exec_client(None, TBankSandboxExecutionClientFactory(), execution)
        .build()
    )
    strategy = ClassCycle()
    strategy.configure(
        AccountId(f"TBANK_SANDBOX-{account}"),
        InstrumentId.from_str(mapping["instrument"]),
        Quantity.from_str(str(mapping["lot_size"])),
        phase,
        node.handle(),
        ClientOrderId(retained[-1]["client_order_id"]) if observe else None,
    )
    node.add_strategy(strategy)
    timer = threading.Timer(150, node.handle().stop)
    timer.daemon = True
    timer.start()
    try:
        node.run()
    finally:
        timer.cancel()
        node.dispose()
    return strategy.result


def audit(out, phase, native):
    manifest = load(out, "manifest")
    kind = load(out, "scenario")["kind"]
    mapping = manifest["mapping"]
    positions = load(out, f"{phase}-positions")
    if native is None or load(out, f"{phase}-orders").get("orders"):
        raise RuntimeError("missing terminal native state or active broker orders")
    broker_money = {
        item["currency"].upper(): exact(item)
        for item in positions["money"]
        if exact(item)
    }
    native_money = {
        currency: Decimal(amount)
        for currency, amount in native["money"].items()
        if Decimal(amount)
    }
    if phase != "buy" and any(exact(item) for item in positions.get("blocked", [])):
        raise RuntimeError("closing snapshot retains broker cash encumbrance")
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
    expected_units = Decimal(mapping["lot_size"]) if phase == "buy" else Decimal(0)
    if (
        broker_money != native_money
        or broker_units != Decimal(native["position"])
        or broker_units != expected_units
    ):
        raise RuntimeError(f"broker and native cash or positions differ at {phase}")
    if phase == "restart":
        if native["fill"] is not None:
            raise RuntimeError("unexpected new fill during restart")
        fills = [load(out, f"{leg}-native")["fill"] for leg in ("buy", "sell")]
    else:
        fills = [native["fill"]]
    if any(fill is None for fill in fills):
        raise RuntimeError("missing native fill event")
    if len({fill["trade"] for fill in fills}) != len(fills):
        raise RuntimeError("duplicate trade across native orders")
    operations = load(out, f"{phase}-operations")
    for fill in fills:
        (trade,) = [op for op in operations["items"] if op["id"] == fill["venue_order"]]
        (execution,) = trade["tradesInfo"]["trades"]
        wire = exact(execution["price"])
        if kind == "bond":
            wire = wire * 100 / exact(load(out, "instrument")["nominal"])
        if execution["num"] != fill["trade"] or (
            Decimal(execution["quantity"]),
            wire,
        ) != (Decimal(fill["quantity"]), Decimal(fill["price"])):
            raise RuntimeError(
                "native trade identity or economics differ from executed operation"
            )
        (fee,) = [
            op
            for op in operations["items"]
            if op.get("parentOperationId") == trade["id"]
            and op["type"] == "OPERATION_TYPE_BROKER_FEE"
        ]
        if -exact(fee["payment"]) != Decimal(fill["fee"]):
            raise RuntimeError("native fill commission differs from broker debit")
    print(json.dumps({"phase": phase, **native}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("init", "buy", "sell", "restart", "replay"))
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--kind", choices=("bond", "currency", "metal", "future", "option")
    )
    parser.add_argument("--ticker")
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--postgres", type=Path)
    parser.add_argument("--observe", action="store_true")
    args = parser.parse_args()
    if args.phase == "replay":
        for phase in ("buy", "sell", "restart"):
            audit(args.output, phase, load(args.output, f"{phase}-native"))
        return
    api = Sandbox(args.token_file)
    if args.phase == "init":
        initialize(api, args.output, args.kind, args.ticker)
        return
    observed = run_live(
        args.output,
        args.token_file.read_text().strip(),
        json.loads(args.postgres.read_bytes()),
        args.phase,
        args.observe,
    )
    account = load(args.output, "account")["accountId"]
    save(args.output, f"{args.phase}-native", observed)
    snapshot(api, args.output, account, args.phase)
    audit(args.output, args.phase, observed)


if __name__ == "__main__":
    main()

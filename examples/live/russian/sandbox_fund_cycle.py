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
Run and reconcile a native LiveNode round trip for one RUB fund in the T-Bank sandbox.
"""

import argparse
import asyncio
import hashlib
import json
import threading
import time
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.request import ProxyHandler
from urllib.request import build_opener

from sandbox_reference_cycle import NoRedirect
from sandbox_reference_cycle import Sandbox
from sandbox_reference_cycle import exact
from sandbox_reference_cycle import load
from sandbox_reference_cycle import save
from sandbox_reference_cycle import snapshot

from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.adapters.russian import TBankDataClientConfig
from nautilus_trader.adapters.russian import TBankDataClientFactory
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientConfig
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientFactory
from nautilus_trader.adapters.russian import TBankVerifiedInstrument
from nautilus_trader.adapters.russian import verify_tbank_sandbox_instrument
from nautilus_trader.common import Environment
from nautilus_trader.infrastructure import PostgresCacheConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.model import AccountId
from nautilus_trader.model import BarType
from nautilus_trader.model import ClientId
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import Currency
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Position
from nautilus_trader.model import Quantity
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import TraderId
from nautilus_trader.trading import Strategy


DATA = ClientId("TBANK")
EXEC = ClientId("TBANK_SANDBOX_EXECUTION")
RUB = Currency.from_str("RUB")


def journal_cash(out: Path) -> Decimal | None:
    """
    Reconcile the closing cash when both journaled orders have recorded costs.
    """
    source = load(out, "opening-positions")
    (cash,) = (exact(item) for item in source["money"] if item["currency"].lower() == "rub")
    records = [json.loads(row) for row in (out / "orders.journal").read_text().splitlines()]
    orders = {
        record["Submit"]["request_id"]: record["Submit"] for record in records if "Submit" in record
    }
    costs = {
        record["Costs"]["request_id"]: record["Costs"]["matched"]["costs"]
        for record in records
        if "Costs" in record
    }

    if len(orders) != 2 or orders.keys() != costs.keys():
        return None

    if {order["side"] for order in orders.values()} != {"BUY", "SELL"}:
        raise RuntimeError("retained fund orders do not form one round trip")

    for request, order in orders.items():
        (cost,) = costs[request]
        gross = Decimal(cost["stage"]["price"]["amount_nanos"]).scaleb(-9) * order["lot_size"]
        fee = Decimal(cost["commission"]["amount_nanos"]).scaleb(-9)
        cash += (gross if order["side"] == "SELL" else -gross) - fee
    return cash


def create_input(client, out, ticker) -> None:
    """
    Create a sandbox account and capture the broker fund reference data.
    """
    instrument_id = f"{ticker}-TQBR.MOEX"
    issuer = build_opener(ProxyHandler({}), NoRedirect())
    url = (
        f"https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/securities/{ticker}.json"
        "?iss.only=securities&iss.meta=off&securities.columns=SECID,BOARDID,LOTSIZE,MINSTEP,DECIMALS,ISIN,CURRENCYID"
    )
    with issuer.open(url, timeout=12) as result:
        source = result.read()
    table = json.loads(source, parse_float=Decimal)["securities"]
    (listing,) = (dict(zip(table["columns"], row, strict=True)) for row in table["data"])

    if (
        listing["SECID"] != ticker
        or listing["BOARDID"] != "TQBR"
        or listing["CURRENCYID"] not in {"RUB", "SUR"}
    ):
        raise ValueError("unexpected MOEX reference terms")
    instrument = client.read(
        "InstrumentsService",
        "EtfBy",
        {
            "idType": "INSTRUMENT_ID_TYPE_TICKER",
            "id": ticker,
            "classCode": "TQBR",
        },
    )["instrument"]
    status = client.read(
        "MarketDataService",
        "GetTradingStatus",
        {"instrumentId": instrument["uid"]},
    )

    if not (status.get("marketOrderAvailableFlag") and status.get("apiTradeAvailableFlag")):
        raise RuntimeError("broker reference session does not allow market orders")
    out.mkdir(mode=0o700)
    (out / "iss-reference.json").write_bytes(source)
    save(out, "instrument", instrument)
    save(out, "trading-status", status)
    at = time.time_ns()

    terms = {
        "id": f"TQBR-{ticker}-current",
        "instrument": instrument_id,
        "effective_from": at,
        "available_at": at,
        "source_sha256": hashlib.sha256(source).hexdigest(),
        "money": {
            "currency": "RUB",
            "lot_size": str(listing["LOTSIZE"]),
            "quantity_increment": "1",
            "price_increment": str(listing["MINSTEP"]),
            "quotation": "CurrencyPerUnit",
            "margin": {},
        },
    }

    manifest = {
        "mapping": {
            "instrument": instrument_id,
            "uid": instrument["uid"],
            "lot_size": listing["LOTSIZE"],
            "price_precision": listing["DECIMALS"],
            "size_precision": 0,
        },
        "family": "fund",
        "ticker": ticker,
        "class_code": "TQBR",
        "isin": listing["ISIN"],
        "position_uid": instrument["positionUid"],
        "exchange": instrument["exchange"],
    }

    save(out, "terms", [terms])
    save(out, "manifest", manifest)
    name = f"nautilus-native-fund-{uuid.uuid4().hex[:8]}"
    save(out, "account-intent", {"name": name})
    account = client.read("SandboxService", "OpenSandboxAccount", {"name": name})["accountId"]
    save(out, "account", {"accountId": account, "name": name})
    client.read(
        "SandboxService",
        "SandboxPayIn",
        {
            "accountId": account,
            "amount": {"currency": "rub", "units": "20000", "nano": 0},
        },
    )
    snapshot(client, out, account, "opening")


class FundCycle(Strategy):
    """
    Exercise the native sandbox buy and sell cycle for a fund.
    """

    def configure(self, out, handle, account, mapping, phase) -> None:
        """
        Initialize a new phase or recover a retained buy from the journal.
        """
        self.out = out
        self.handle = handle
        self.account = AccountId(f"TBANK_SANDBOX-{account}")
        self.instrument = InstrumentId.from_str(mapping["instrument"])
        self.quantity = Quantity.from_str(str(mapping["lot_size"]))
        self.observe_only = phase == "restart"
        self.buy = None
        self.sell = None
        self.result = None

        if phase == "resume":
            orders = [record["Submit"] for record in self.records() if "Submit" in record]
            if len(orders) != 1 or orders[0]["side"] != "BUY":
                raise RuntimeError("expected one retained buy and no retained sell")
            self.buy = ClientOrderId(orders[0]["client_order_id"])
            if not self.costs(self.buy):
                raise RuntimeError("retained buy costs must be reconciled before resuming")

    def on_start(self) -> None:
        """
        Capture recovered state or subscribe for tradable quotes.
        """
        if self.observe_only:
            self.finish()
        else:
            self.ready_at = time.monotonic() + 8
            self.subscribe_quotes(self.instrument, client_id=DATA)

    def on_stop(self) -> None:
        """
        Unsubscribe from quotes after execution.
        """
        if not self.observe_only:
            self.unsubscribe_quotes(self.instrument, client_id=DATA)

    def positions(self) -> list[Position]:
        """
        Return the scoped fund positions still open in the native cache.
        """
        return self.cache.positions_open(instrument_id=self.instrument, account_id=self.account)

    def records(self) -> list[dict[str, Any]]:
        """
        Read the durable execution journal records.
        """
        return [json.loads(row) for row in (self.out / "orders.journal").read_text().splitlines()]

    def costs(self, order_id) -> list[dict[str, Any]]:
        """
        Find the recorded costs for the given client order.
        """
        records = self.records()
        request_ids = {
            row["Submit"]["request_id"]
            for row in records
            if "Submit" in row and row["Submit"]["client_order_id"] == str(order_id)
        }
        return [
            row["Costs"]
            for row in records
            if "Costs" in row and row["Costs"]["request_id"] in request_ids
        ]

    def on_order_filled(self, event) -> None:
        """
        Log fills belonging to this fund cycle.
        """
        if event.client_order_id in (self.buy, self.sell):
            print(
                "NATIVE_FILL",
                event.client_order_id,
                event.last_qty,
                event.last_px,
                event.commission,
                flush=True,
            )

    def on_order_denied(self, event) -> None:
        """
        Stop when a fund-cycle order is denied.
        """
        if event.client_order_id in (self.buy, self.sell):
            print("NATIVE_DENIED", event, flush=True)
            self.handle.stop()

    def on_order_rejected(self, event) -> None:
        """
        Stop when the broker rejects a fund-cycle order.
        """
        if event.client_order_id in (self.buy, self.sell):
            print("NATIVE_REJECTED", event, flush=True)
            self.handle.stop()

    def on_quote(self, quote) -> None:
        """
        Advance the fund cycle when a fresh quote and journal evidence are available.
        """
        if (
            time.monotonic() < self.ready_at
            or not 0 <= time.time_ns() - quote.ts_event < 10_000_000_000
        ):
            return
        bid, ask = quote.bid_price.as_decimal(), quote.ask_price.as_decimal()
        if not 0 < bid <= ask or (ask - bid) * 100 > ask:
            return
        positions = self.positions()
        if self.buy is None and not positions:
            account = self.cache.account(self.account)
            if account is None:
                raise RuntimeError("sandbox fund account is missing from the native cache")
            balance = account.balance(RUB)
            if ask * self.quantity.as_decimal() * Decimal("1.01") > balance.free.as_decimal():
                return
            order = self.order_factory.market(
                self.instrument,
                OrderSide.BUY,
                self.quantity,
                time_in_force=TimeInForce.DAY,
            )
            self.buy = order.client_order_id
            print("NATIVE_BUY", self.buy, flush=True)
            self.submit_order(order, client_id=EXEC)
        elif self.sell is None and len(positions) == 1 and self.costs(self.buy):
            position = positions[0]

            if (
                position.opening_order_id != self.buy
                or position.signed_qty != self.quantity.as_decimal()
            ):
                return
            order = self.order_factory.market(
                self.instrument,
                OrderSide.SELL,
                self.quantity,
                time_in_force=TimeInForce.DAY,
            )
            self.sell = order.client_order_id
            print("NATIVE_SELL", self.sell, flush=True)
            self.submit_order(order, position_id=position.id, client_id=EXEC)
        elif self.sell is not None and not positions and self.costs(self.sell):
            self.finish()

    def finish(self) -> None:
        """
        Capture the native position and cached cash balance.
        """
        account = self.cache.account(self.account)
        if account is None:
            raise RuntimeError("sandbox fund account is missing from the native cache")
        balance = account.balance(RUB)
        if balance is None or balance.total.as_decimal() != journal_cash(self.out):
            return

        self.result = {
            "open_positions": [str(position.signed_qty) for position in self.positions()],
            "cash": str(balance.total.as_decimal()),
            "cash_locked": str(balance.locked.as_decimal()),
        }

        self.handle.stop()


def run_node(out, token, postgres, phase) -> dict[str, Any] | None:
    """
    Run one fund phase using the native sandbox node.
    """
    account = load(out, "account")["accountId"]
    manifest = load(out, "manifest")
    terms = json.dumps(load(out, "terms"))
    mapping = manifest["mapping"]

    async def verify() -> TBankVerifiedInstrument:
        """
        Verify the fund against the sandbox instrument catalog.
        """
        return await verify_tbank_sandbox_instrument(token, json.dumps(manifest), terms, 12)

    verified = asyncio.run(verify())

    execution = TBankSandboxExecutionClientConfig(
        account,
        token,
        out / "orders.journal",
        [verified],
        terms,
        timeout_secs=12,
    )

    if phase == "trade":
        journal = out / "orders.journal"
        if not journal.exists():
            execution.create_journal()
        elif any("Submit" in json.loads(row) for row in journal.read_text().splitlines()):
            raise RuntimeError("an existing intent requires recovery before any new trade")

    bars = RussianBarMapping(
        BarType.from_str(f"{mapping['instrument']}-1-MINUTE-LAST-EXTERNAL"),
        mapping["price_precision"],
        mapping["size_precision"],
        str(mapping["lot_size"]),
    )

    data = TBankDataClientConfig([(bars, mapping["uid"])], "sandbox", token, 12)
    node = (
        LiveNode.builder("TBANK-NATIVE-FUND", TraderId("TBANK-FUND-001"), Environment.SANDBOX)
        .with_cache_database_factory(PostgresCacheConfig(**postgres))
        .with_timeout_connection_secs(55)
        .with_timeout_reconciliation_secs(60)
        .add_data_client(None, TBankDataClientFactory(), data)
        .add_exec_client(None, TBankSandboxExecutionClientFactory(), execution)
        .build()
    )
    strategy = FundCycle()
    strategy.configure(out, node.handle(), account, mapping, phase)
    node.add_strategy(strategy)
    timer = threading.Timer(240, node.handle().stop)
    timer.daemon = True
    timer.start()
    try:
        node.run()
    finally:
        timer.cancel()
        node.dispose()
    return strategy.result


def verify_checkpoint(out, label, native) -> None:
    """
    Compare the native fund checkpoint with the broker account and journal.
    """
    positions = load(out, f"{label}-positions")
    funds = [exact(item) for item in positions["money"] if item["currency"].lower() == "rub"]
    if native is None or funds != [Decimal(native["cash"])] or Decimal(native["cash_locked"]) != 0:
        raise RuntimeError(f"broker and native cash differ at {label}")

    if (
        native["open_positions"]
        or load(out, f"{label}-orders").get("orders")
        or positions["securities"]
    ):
        raise RuntimeError(f"round trip is not flat at {label}")


def main() -> None:
    """
    Parse and dispatch fund cycle and recovery commands.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("trade", "resume", "restart", "replay"))
    parser.add_argument("output", type=Path)
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--postgres", type=Path)
    parser.add_argument("--ticker", default="OBLG")
    args = parser.parse_args()
    if args.phase == "replay":
        closing_label = "resume" if (args.output / "resume-native.json").exists() else "trade"
        restored = load(args.output, "restart-native")
        verify_checkpoint(args.output, closing_label, restored)
        verify_checkpoint(args.output, "restart", restored)
        if Decimal(restored["cash"]) != journal_cash(args.output):
            raise RuntimeError("retained fund fills and costs disagree with restored cash")
        print(json.dumps(restored))
        return

    if args.token_file is None or args.postgres is None:
        parser.error("trade and restart require --token-file and --postgres")
    client = Sandbox(args.token_file)
    if args.phase == "trade" and not args.output.exists():
        create_input(client, args.output, args.ticker)
    native = run_node(
        args.output,
        args.token_file.read_text().strip(),
        json.loads(args.postgres.read_bytes()),
        args.phase,
    )
    account = load(args.output, "account")["accountId"]
    snapshot(client, args.output, account, args.phase)
    save(args.output, f"{args.phase}-native", native)
    verify_checkpoint(args.output, args.phase, native)


if __name__ == "__main__":
    main()

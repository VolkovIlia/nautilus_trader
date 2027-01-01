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
Run a RUB share or fund round trip in the T-Bank sandbox with LiveNode.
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
from typing import TypedDict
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
from nautilus_trader.common import ExecutionFactBatch
from nautilus_trader.infrastructure import PostgresCacheConfig
from nautilus_trader.live import LiveNode
from nautilus_trader.model import AccountId
from nautilus_trader.model import BarType
from nautilus_trader.model import ClientId
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import Currency
from nautilus_trader.model import ExecutionFillFact
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Position
from nautilus_trader.model import Price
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
    records = [
        json.loads(row) for row in (out / "orders.journal").read_text(encoding="utf-8").splitlines()
    ]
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


def _validate_offset(offset: int | None) -> None:
    if offset is not None and (type(offset) is not int or offset < 0):
        raise ValueError("limit_offset_ticks must be a nonnegative integer")


def create_input(client, out, ticker, family="fund", limit_offset_ticks=None) -> None:
    """
    Create a sandbox account and capture the broker reference data.
    """
    _validate_offset(limit_offset_ticks)

    if family not in {"fund", "share"}:
        raise ValueError("expected a fund or share")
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
        "EtfBy" if family == "fund" else "ShareBy",
        {
            "idType": "INSTRUMENT_ID_TYPE_TICKER",
            "id": ticker,
            "classCode": "TQBR",
        },
    )["instrument"]

    if (
        instrument["ticker"] != ticker
        or instrument["classCode"] != "TQBR"
        or instrument["isin"] != listing["ISIN"]
        or instrument["lot"] != listing["LOTSIZE"]
        or exact(instrument["minPriceIncrement"]) != listing["MINSTEP"]
    ):
        raise ValueError("broker and MOEX listing terms disagree")
    status = client.read(
        "MarketDataService",
        "GetTradingStatus",
        {"instrumentId": instrument["uid"]},
    )

    flag = "marketOrderAvailableFlag" if limit_offset_ticks is None else "limitOrderAvailableFlag"
    if not (status.get(flag) and status.get("apiTradeAvailableFlag")):
        raise RuntimeError("broker reference session does not allow the configured orders")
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
        "family": family,
        "ticker": ticker,
        "class_code": "TQBR",
        "isin": listing["ISIN"],
        "position_uid": instrument["positionUid"],
        "exchange": instrument["exchange"],
    }

    save(out, "terms", [terms])
    save(out, "manifest", manifest)
    name = f"nautilus-native-{family}-{uuid.uuid4().hex[:8]}"
    save(out, "account-intent", {"name": name})
    account = client.read("SandboxService", "OpenSandboxAccount", {"name": name})["accountId"]
    save(
        out,
        "account",
        {"accountId": account, "name": name, "limit_offset_ticks": limit_offset_ticks},
    )
    client.read(
        "SandboxService",
        "SandboxPayIn",
        {
            "accountId": account,
            "amount": {"currency": "rub", "units": "20000", "nano": 0},
        },
    )
    snapshot(client, out, account, "opening")


class CycleResult(TypedDict):
    """
    Preserve exact quantities and monetary values in the saved checkpoint.
    """

    open_positions: list[str]
    cash: str
    cash_locked: str


class FundCycle(Strategy):
    """
    Exercise the native sandbox buy and sell cycle for a fund or share.
    """

    def configure(
        self,
        instrument: InstrumentId,
        quantity: Quantity,
        account: AccountId,
        *,
        data_client: ClientId | None = None,
        exec_client: ClientId | None = None,
        opening_order: ClientOrderId | None = None,
        observe_only: bool = False,
        limit_offset_ticks: int | None = None,
        handle=None,
    ) -> None:
        """
        Use the same strategy for replay, a new cycle or a recovered entry.
        """
        _validate_offset(limit_offset_ticks)
        self.limit_offset_ticks = limit_offset_ticks
        self.instrument = instrument
        self.quantity = quantity
        self.account = account
        self.data_client = data_client
        self.exec_client = exec_client
        self.handle = handle
        self.observe_only = observe_only
        self.buy = opening_order
        self.sell = None
        self.execution_updates: list[ExecutionFillFact] = []
        self.result: CycleResult | None = None

    def on_start(self) -> None:
        """
        Capture recovered state or subscribe for tradable quotes.
        """
        if self.observe_only:
            self.finish()
        else:
            self.subscribe_topic(ExecutionFactBatch.topic(), self.on_execution_facts)
            self.subscribe_quotes(self.instrument, client_id=self.data_client)

    def on_stop(self) -> None:
        """
        Release quote and execution subscriptions after the cycle.
        """
        if not self.observe_only:
            self.unsubscribe_topic(ExecutionFactBatch.topic(), self.on_execution_facts)
            self.unsubscribe_quotes(self.instrument, client_id=self.data_client)

    def on_execution_facts(self, batch: object) -> None:
        """
        Track broker commission updates for this cycle without driving order submission.
        """
        if not isinstance(batch, ExecutionFactBatch):
            return

        if self.exec_client is not None and batch.client_id != self.exec_client:
            return

        for fact in batch.facts:
            if (
                fact.account_id == self.account
                and fact.instrument_id == self.instrument
                and fact.client_order_id is not None
                and fact.client_order_id in (self.buy, self.sell)
            ):
                self.execution_updates.append(fact)
                print(
                    "NATIVE_COMMISSION",
                    fact.trade_id,
                    fact.commission_state,
                    fact.commission,
                    flush=True,
                )

    def positions(self) -> list[Position]:
        """
        Return the scoped fund positions still open in the native cache.
        """
        return self.cache.positions_open(instrument_id=self.instrument, account_id=self.account)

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

            if self.handle is not None:
                self.handle.stop()

    def on_order_rejected(self, event) -> None:
        """
        Stop when the broker rejects a fund-cycle order.
        """
        if event.client_order_id in (self.buy, self.sell):
            print("NATIVE_REJECTED", event, flush=True)

            if self.handle is not None:
                self.handle.stop()

    def on_quote(self, quote) -> None:
        """
        Advance one cycle on fresh quotes when the execution client is ready.
        """
        if (
            self.observe_only
            or self.result is not None
            or quote.instrument_id != self.instrument
            or not 0 <= self.clock.timestamp_ns() - quote.ts_event < 10_000_000_000
        ):
            return
        bid, ask = quote.bid_price.as_decimal(), quote.ask_price.as_decimal()
        if not 0 < bid <= ask or (ask - bid) * 100 > ask:
            return
        positions = self.positions()
        if self.sell is not None:
            if not positions:
                exit_order = self.cache.order(self.sell)

                if (
                    exit_order is not None
                    and exit_order.is_closed
                    and self.cache.can_release_order(exit_order, client_id=self.exec_client)
                ):
                    self.finish()
            return

        if self.buy is None:
            if positions:
                return
            side = OrderSide.BUY
            reference = quote.ask_price
        else:
            if (
                len(positions) != 1
                or positions[0].opening_order_id != self.buy
                or positions[0].signed_qty != self.quantity.as_decimal()
            ):
                return
            side = OrderSide.SELL
            reference = quote.bid_price

        self._submit(side, reference)

    def _submit(self, side: OrderSide, reference: Price) -> None:
        price = self._limit_price(side, reference)
        if side == OrderSide.BUY:
            account = self.cache.account(self.account)
            if account is None:
                raise RuntimeError("cash account is missing from the native cache")
            balance = account.balance(RUB)
            cost = (reference if price is None else price).as_decimal() * self.quantity.as_decimal()
            if balance is None or cost * Decimal("1.01") > balance.free.as_decimal():
                return

        if price is None:
            order = self.order_factory.market(
                self.instrument,
                side,
                self.quantity,
                reduce_only=side == OrderSide.SELL,
                time_in_force=TimeInForce.DAY,
            )
        else:
            order = self.order_factory.limit(
                self.instrument,
                side,
                self.quantity,
                price,
                post_only=False,
                reduce_only=side == OrderSide.SELL,
                time_in_force=TimeInForce.DAY,
            )

        # A fill can precede the broker cash refresh for the opening order.
        if not self.cache.can_release_order(order, client_id=self.exec_client):
            return

        if side == OrderSide.BUY:
            self.buy = order.client_order_id
            print("NATIVE_BUY", self.buy, flush=True)
        else:
            self.sell = order.client_order_id
            print("NATIVE_SELL", self.sell, flush=True)
        self.submit_order(order, client_id=self.exec_client)

    def _limit_price(self, side: OrderSide, reference: Price) -> Price | None:
        if self.limit_offset_ticks is None:
            return None
        instrument = self.cache.instrument(self.instrument)
        if instrument is None:
            raise RuntimeError("missing instrument for limit order")
        step = instrument.price_increment.raw
        if step <= 0 or reference.raw % step:
            raise ValueError("quote is outside the instrument tick grid")
        offset = step * self.limit_offset_ticks
        raw = reference.raw + offset if side == OrderSide.BUY else reference.raw - offset
        if raw <= 0:
            raise ValueError("limit price must be positive")
        return Price.from_raw(raw, instrument.price_precision)

    def finish(self) -> None:
        """
        Capture the native position and cached cash balance.
        """
        account = self.cache.account(self.account)
        if account is None:
            raise RuntimeError("cash account is missing from the native cache")
        balance = account.balance(RUB)
        if balance is None or balance.locked.as_decimal() != 0:
            return

        self.result = {
            "open_positions": [str(position.signed_qty) for position in self.positions()],
            "cash": str(balance.total.as_decimal()),
            "cash_locked": str(balance.locked.as_decimal()),
        }

        if self.handle is not None:
            self.handle.stop()


def run_node(out, token, postgres, phase) -> CycleResult | None:
    """
    Run one cash cycle phase using the native sandbox node.
    """
    checkpoint = load(out, "account")
    account = checkpoint["accountId"]
    manifest = load(out, "manifest")
    terms = json.dumps(load(out, "terms"))
    mapping = manifest["mapping"]
    # Existing fund checkpoints predate the optional limit policy.
    offset = checkpoint.get("limit_offset_ticks")
    _validate_offset(offset)

    async def verify() -> TBankVerifiedInstrument:
        """
        Verify the instrument against the sandbox instrument catalog.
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
        require_exchange_session=True,
    )

    opening_order = None
    journal = out / "orders.journal"
    if phase == "resume":
        records = [json.loads(row) for row in journal.read_text(encoding="utf-8").splitlines()]
        orders = [row["Submit"] for row in records if "Submit" in row]
        if len(orders) != 1 or orders[0]["side"] != "BUY":
            raise RuntimeError("expected one retained buy and no retained sell")

        if not any(
            "Costs" in row and row["Costs"]["request_id"] == orders[0]["request_id"]
            for row in records
        ):
            raise RuntimeError("retained buy costs must be reconciled before resuming")
        opening_order = ClientOrderId(orders[0]["client_order_id"])
    elif phase == "trade":
        if not journal.exists():
            execution.create_journal()
        elif any(
            "Submit" in json.loads(row) for row in journal.read_text(encoding="utf-8").splitlines()
        ):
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
    strategy.configure(
        InstrumentId.from_str(mapping["instrument"]),
        Quantity.from_str(str(mapping["lot_size"])),
        AccountId(f"TBANK_SANDBOX-{account}"),
        data_client=DATA,
        exec_client=EXEC,
        opening_order=opening_order,
        observe_only=phase == "restart",
        limit_offset_ticks=offset,
        handle=node.handle(),
    )
    node.add_strategy(strategy)
    timer = threading.Timer(240, node.handle().stop)
    timer.daemon = True
    timer.start()
    try:
        node.run()
    finally:
        timer.cancel()
        node.dispose()

    if strategy.result is not None and Decimal(strategy.result["cash"]) != journal_cash(out):
        raise RuntimeError("retained fills and costs disagree with native cash")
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
    Parse and dispatch cash cycle and recovery commands.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("trade", "resume", "restart", "replay"))
    parser.add_argument("output", type=Path)
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--postgres", type=Path)
    parser.add_argument("--ticker")
    parser.add_argument("--family", choices=("fund", "share"))
    parser.add_argument("--limit-offset-ticks", type=int)
    args = parser.parse_args()
    creating = args.phase == "trade" and not args.output.exists()
    if not creating and any(
        item is not None for item in (args.limit_offset_ticks, args.family, args.ticker)
    ):
        parser.error("existing cycles use the original instrument and order policy")

    if args.family == "share" and not args.ticker:
        parser.error("select the share with --ticker")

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

    if creating:
        create_input(
            client,
            args.output,
            args.ticker or "OBLG",
            args.family or "fund",
            args.limit_offset_ticks,
        )
    native = run_node(
        args.output,
        args.token_file.read_text(encoding="utf-8").strip(),
        json.loads(args.postgres.read_bytes()),
        args.phase,
    )
    account = load(args.output, "account")["accountId"]
    snapshot(client, args.output, account, args.phase)
    save(args.output, f"{args.phase}-native", native)
    verify_checkpoint(args.output, args.phase, native)


if __name__ == "__main__":
    main()

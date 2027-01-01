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
Capture a one-lot T-Bank sandbox reference cycle for execution reconciliation.
"""

import argparse
import calendar
import hashlib
import json
import os
import time
import uuid
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.error import URLError
from urllib.request import HTTPRedirectHandler
from urllib.request import ProxyHandler
from urllib.request import Request
from urllib.request import build_opener


BASE = "https://sandbox-invest-public-api.tbank.ru/rest/tinkoff.public.invest.api.contract.v1."

SAMPLES = {
    "fund": ("EtfBy", "TQBR", "OBLG", "CURRENCY"),
    "bond": ("BondBy", "TQOB", "SU26238RMFS4", "POINT"),
    "currency": ("CurrencyBy", "CETS", "CNYRUB_TOM", "CURRENCY"),
    "metal": ("CurrencyBy", "CETS", "GLDRUB_TOM", "CURRENCY"),
    "future": ("FutureBy", "SPBFUT", "MXZ6", "POINT"),
    "option": ("OptionBy", "SPBOPT", "SR270CX6", "CURRENCY"),
}

TERMINAL = {
    "EXECUTION_REPORT_STATUS_FILL",
    "EXECUTION_REPORT_STATUS_CANCELLED",
    "EXECUTION_REPORT_STATUS_REJECTED",
}


class NoRedirect(HTTPRedirectHandler):
    """
    Reject redirects from the broker sandbox endpoint.
    """

    def redirect_request(self, *_args: object, **_kwargs: object) -> None:
        """
        Prevent forwarding the sandbox token to a redirected endpoint.
        """
        return


class BrokerError(RuntimeError):
    """
    Represent an HTTP error returned by the sandbox API.
    """

    def __init__(self, path, status, response) -> None:
        """
        Read credentials and create a direct sandbox transport.
        """
        self.status = status
        super().__init__(f"{path} HTTP {status} broker code {response.get('code')}")


class Sandbox:
    """
    Call the sandbox REST API and pace requests to the broker.
    """

    def __init__(self, token_file) -> None:
        """
        Read credentials and create a direct sandbox transport.
        """
        token = token_file.read_text(encoding="utf-8").strip()
        if not token:
            raise ValueError("empty sandbox token file")
        self.opener = build_opener(ProxyHandler({}), NoRedirect())

        self.headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }

        self.next_request = time.monotonic()

    def read(self, service, method, body) -> dict[str, Any]:
        """
        Retry transient failures for read-only broker calls.
        """
        path = f"{service}/{method}"

        for attempt in range(3):
            try:
                return self.call(path, body)
            except BrokerError as e:
                if not method.startswith("Get") or e.status not in {429, 503}:
                    raise
            except (TimeoutError, URLError) as e:
                reason = e.reason if isinstance(e, URLError) else e
                if not method.startswith("Get") or not isinstance(reason, TimeoutError):
                    raise
            time.sleep(2**attempt)
        return self.call(path, body)

    def call(self, path, body) -> dict[str, Any]:
        """
        Send a sandbox request and decode its JSON response.
        """
        time.sleep(max(0, self.next_request - time.monotonic()))
        self.next_request = time.monotonic() + 0.4
        # The URL uses a fixed HTTPS origin. Only the REST path is supplied by the caller.
        request = Request(BASE + path, json.dumps(body).encode(), self.headers)  # noqa: S310
        try:
            with self.opener.open(request, timeout=12) as result:
                return json.load(result)
        except HTTPError as e:
            try:
                detail = json.load(e)
            except (ValueError, OSError):
                detail = {}
            raise BrokerError(path, e.code, detail) from None


def save(directory, label, value) -> None:
    """
    Write an immutable evidence checkpoint to disk.
    """
    with (directory / f"{label}.json").open("x", encoding="utf-8") as file:
        json.dump(value, file, ensure_ascii=False, indent=2)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())


def load(directory, label) -> Any:
    """
    Read a saved JSON evidence checkpoint.
    """
    return json.loads((directory / f"{label}.json").read_text(encoding="utf-8"))


def exact(quotation) -> Decimal:
    """
    Convert broker units and nanos into an exact decimal.
    """
    return Decimal(quotation.get("units", "0")) + Decimal(quotation.get("nano", 0)).scaleb(-9)


def snapshot(client, out, account, label, *, resume: bool = False) -> None:
    """
    Record the broker orders, positions, portfolio, cash and operations.
    """
    for key, method in (
        ("orders", "GetSandboxOrders"),
        ("positions", "GetSandboxPositions"),
        ("portfolio", "GetSandboxPortfolio"),
        ("withdraw", "GetSandboxWithdrawLimits"),
        ("operations", "GetSandboxOperationsByCursor"),
    ):
        if resume and (out / f"{label}-{key}.json").exists():
            continue
        request = {"accountId": account}
        if key == "operations":
            request["limit"] = 100
        save(out, f"{label}-{key}", client.read("SandboxService", method, request))


def submit(client, out, account, uid, side, price_type) -> bool:
    """
    Submit one broker reference order and report whether it filled.
    """
    book = client.read("MarketDataService", "GetOrderBook", {"instrumentId": uid, "depth": 1})
    save(out, f"{side}-book", book)
    levels = book.get("asks" if side == "buy" else "bids", [])
    if len(levels) != 1 or book.get("instrumentUid") != uid or int(levels[0]["quantity"]) < 1:
        raise RuntimeError(f"usable {side} book is unavailable")
    clock = datetime.fromisoformat(book["orderbookTs"])
    if not 0 <= (datetime.now(UTC) - clock).total_seconds() <= 60:
        raise RuntimeError(f"stale reference book for {side}")
    price = levels[0]["price"]

    request = {
        "accountId": account,
        "instrumentId": uid,
        "orderId": str(uuid.uuid4()),
        "orderType": "ORDER_TYPE_LIMIT",
        "direction": f"ORDER_DIRECTION_{side.upper()}",
        "timeInForce": "TIME_IN_FORCE_DAY",
        "quantity": "1",
        "price": price,
        "priceType": f"PRICE_TYPE_{price_type}",
        "confirmMarginTrade": False,
    }

    save(out, f"{side}-intent", request)

    query = {
        "accountId": account,
        "orderId": request["orderId"],
        "orderIdType": "ORDER_ID_TYPE_REQUEST",
        "priceType": request["priceType"],
    }

    try:
        ack = client.read("SandboxService", "PostSandboxOrder", request)
    except (BrokerError, OSError) as e:
        save(out, f"{side}-post-error", {"error": str(e)})
    else:
        save(out, f"{side}-ack", ack)
    return settle(client, out, side, query)


def settle(client, out, side, query) -> bool:
    """
    Wait for a broker reference order to reach a terminal state.
    """
    for _ in range(12):
        try:
            state = client.read("SandboxService", "GetSandboxOrderState", query)
        except BrokerError:
            time.sleep(0.5)
            continue

        if state.get("executionReportStatus") in TERMINAL:
            save(out, f"{side}-state", state)
            return int(state.get("lotsExecuted", "0")) == 1
        time.sleep(0.5)
    active = client.read("SandboxService", "GetSandboxOrders", {"accountId": query["accountId"]})
    save(out, f"{side}-nonterminal", active)
    target = [
        order
        for order in active.get("orders", [])
        if order.get("orderRequestId") == query["orderId"]
    ]

    if len(target) == 1:
        cancel = {
            "accountId": query["accountId"],
            "orderId": target[0]["orderId"],
            "orderIdType": "ORDER_ID_TYPE_EXCHANGE",
        }

        save(
            out,
            f"{side}-cancel",
            client.read("SandboxService", "CancelSandboxOrder", cancel),
        )
        state = client.read("SandboxService", "GetSandboxOrderState", query)
        save(out, f"{side}-state", state)
        return int(state.get("lotsExecuted", "0")) == 1
    raise RuntimeError(f"could not prove terminal state of {side} reference order")


def capture(client, directory, kind, ticker_override) -> None:
    """
    Capture a complete sandbox broker reference cycle.
    """
    method, board, ticker, price_type = SAMPLES[kind]
    ticker = ticker_override or ticker
    directory.mkdir(mode=0o700)
    lookup = {"idType": "INSTRUMENT_ID_TYPE_TICKER", "id": ticker, "classCode": board}
    instrument = client.read("InstrumentsService", method, lookup)["instrument"]
    if (instrument["ticker"], instrument["classCode"]) != (ticker, board):
        raise RuntimeError("reference lookup returned a different instrument")
    uid = instrument["uid"]
    save(directory, "instrument", instrument)
    status = client.read("MarketDataService", "GetTradingStatus", {"instrumentId": uid})
    save(directory, "trading-status", status)
    if not (status.get("limitOrderAvailableFlag") and status.get("apiTradeAvailableFlag")):
        raise RuntimeError("broker reference session does not allow limit orders")
    name = f"nautilus-{kind}-{uuid.uuid4().hex[:8]}"
    save(directory, "account-intent", {"name": name})
    account = client.read("SandboxService", "OpenSandboxAccount", {"name": name})["accountId"]
    save(directory, "account", {"accountId": account, "name": name})
    client.read(
        "SandboxService",
        "SandboxPayIn",
        {
            "accountId": account,
            "amount": {"currency": "rub", "units": "200000", "nano": 0},
        },
    )
    snapshot(client, directory, account, "opening")
    if load(directory, "opening-orders").get("orders"):
        raise RuntimeError("reference account already has an active order")
    limits = client.read(
        "SandboxService",
        "GetSandboxMaxLots",
        {"accountId": account, "instrumentId": uid},
    )
    save(directory, "opening-limits", limits)
    try:
        if submit(client, directory, account, uid, "buy", price_type):
            snapshot(client, directory, account, "intermediate")
            if not submit(client, directory, account, uid, "sell", price_type):
                raise RuntimeError("reference sale did not fill")
    finally:
        snapshot(client, directory, account, "closing")


def replay(directory) -> None:
    """
    Verify a recorded broker cycle without opening new orders.
    """
    buy = load(directory, "buy-state")
    sell = load(directory, "sell-state")
    after = load(directory, "closing-orders")
    if after.get("orders") or any(
        state["executionReportStatus"] != "EXECUTION_REPORT_STATUS_FILL"
        or int(state["lotsExecuted"]) != 1
        for state in (buy, sell)
    ):
        raise RuntimeError("reference round trip is incomplete")

    if buy["instrumentUid"] != sell["instrumentUid"] or buy["direction"] == sell["direction"]:
        raise RuntimeError("reference states do not form one round trip")
    positions = load(directory, "closing-positions")
    instrument = load(directory, "instrument")
    uid = instrument["uid"]
    for entry in (
        positions.get("securities", [])
        + positions.get("futures", [])
        + positions.get("options", [])
    ):
        if entry["instrumentUid"] == uid and (
            int(entry.get("balance", "0")) or int(entry.get("blocked", "0"))
        ):
            raise RuntimeError("reference round trip left a nonzero holding")
    print(
        json.dumps(
            {
                "ticker": instrument["ticker"],
                "buy_fee": str(exact(buy["executedCommission"])),
                "sell_fee": str(exact(sell["executedCommission"])),
                "closing_money": positions.get("money", []),
            },
            ensure_ascii=False,
        ),
    )


def flat(directory, label) -> Decimal:
    """
    Verify the account is flat and return its cash balance.
    """
    positions = load(directory, f"{label}-positions")
    if load(directory, f"{label}-orders").get("orders"):
        raise RuntimeError(f"active orders at {label}")

    if any(positions.get(key) for key in ("securities", "futures", "options")):
        raise RuntimeError(f"open positions at {label}")

    if any(exact(row) for row in positions.get("blocked", [])):
        raise RuntimeError(f"blocked cash at {label}")
    (wallet,) = (row for row in positions["money"] if exact(row) != 0)
    if wallet["currency"].lower() != "rub":
        raise RuntimeError(f"unexpected wallet at {label}")
    return exact(wallet)


def timestamp_ns(value) -> int:
    """
    Convert a broker timestamp to Unix nanoseconds.
    """
    when = datetime.fromisoformat(value)
    return calendar.timegm(when.utctimetuple()) * 1_000_000_000 + when.microsecond * 1_000


def native_input(client, reference, output, kind, ticker) -> None:
    """
    Record sandbox reference data and terms for a native run.
    """
    account = load(reference, "account")
    accounts = client.read(
        "SandboxService",
        "GetSandboxAccounts",
        {"status": "ACCOUNT_STATUS_OPEN"},
    )

    if not any(
        row["id"] == account["accountId"] and row["name"] == account["name"]
        for row in accounts["accounts"]
    ):
        raise RuntimeError("reference account identity unavailable")

    if not account["name"].startswith(f"nautilus-{kind}-"):
        raise RuntimeError("reference account does not belong to this scenario")
    source = (reference / "instrument.json").read_bytes()
    instrument = json.loads(source)
    method, board, _, _ = SAMPLES[kind]

    if ticker is not None:
        instrument = client.read(
            "InstrumentsService",
            method,
            {
                "idType": "INSTRUMENT_ID_TYPE_TICKER",
                "id": ticker,
                "classCode": board,
            },
        )["instrument"]

        if instrument["ticker"] != ticker:
            raise RuntimeError("replacement reference identity differs")
        source = json.dumps(instrument, ensure_ascii=False).encode()
    manifest, terms = native_metadata(source, kind)
    output.mkdir(mode=0o700)
    save(output, "account", account)
    (output / "instrument.json").write_bytes(source)
    save(output, "manifest", manifest)
    save(output, "terms", [terms])
    snapshot(client, output, account["accountId"], "opening")
    flat(output, "opening")


def native_metadata(source, kind) -> tuple[dict[str, Any], dict[str, Any]]:
    """
    Build the native manifest and instrument terms from broker evidence.
    """
    instrument = json.loads(source)
    _, board, _, _ = SAMPLES[kind]
    if instrument["classCode"] != board or instrument["currency"].lower() != "rub":
        raise RuntimeError("unexpected reference board or settlement currency")
    tick = exact(instrument["minPriceIncrement"]).normalize()
    exponent = tick.as_tuple().exponent
    if not isinstance(exponent, int) or tick <= 0 or instrument["lot"] < 1:
        raise RuntimeError("invalid native price grid")
    instrument_id = f"{instrument['ticker']}-{board}.MOEX"
    family = "currency" if kind == "metal" else kind
    convention = "CurrencyPerUnit"

    if family == "currency":
        convention = {
            "CurrencyPerQuoteNominal": {"quote_nominal": str(exact(instrument["nominal"]))},
        }

    if family == "bond":
        nominal = instrument["nominal"]

        convention = {
            "CleanPercent": {
                "nominal": str(exact(nominal)),
                "nominal_currency": nominal["currency"].upper(),
                "nominal_fx": None,
            },
        }

    if family == "future":
        convention = {"Points": {"tick_value": str(exact(instrument["minPriceIncrementAmount"]))}}

    manifest = {
        "mapping": {
            "instrument": instrument_id,
            "uid": instrument["uid"],
            "lot_size": instrument["lot"],
            "price_precision": max(0, -exponent),
            "size_precision": 0,
        },
        "family": family,
        "ticker": instrument["ticker"],
        "class_code": board,
        "position_uid": instrument["positionUid"],
        "exchange": instrument["exchange"],
    }

    if family in {"future", "option"}:
        manifest.update(
            expected_expiry=timestamp_ns(instrument["expirationDate"]),
            expected_activation=timestamp_ns(instrument["firstTradeDate"]),
            expected_underlying_units=str(exact(instrument["basicAssetSize"])),
        )
    at = time.time_ns()

    terms = {
        "id": f"reference-{instrument_id}",
        "instrument": instrument_id,
        "effective_from": at,
        "available_at": at,
        "source_sha256": hashlib.sha256(source).hexdigest(),
        "money": {
            "currency": "RUB",
            "lot_size": str(instrument["lot"]),
            "quantity_increment": "1",
            "price_increment": format(tick, "f"),
            "quotation": convention,
            "margin": {},
        },
    }

    return manifest, terms


def native_checkpoint(client, inputs, output) -> None:
    """
    Capture closing broker evidence and verify it against the native run.
    """
    snapshot(client, output, load(inputs, "account")["accountId"], "closing")
    replay_native(inputs, output)


def _reconcile_native_fee(
    operations: dict[str, dict[str, Any]],
    settlement: dict[str, Any],
    commission: Decimal,
) -> Decimal:
    fee_targets = [
        row for row in operations.values() if row.get("parentOperationId") == settlement["id"]
    ]

    if fee_targets:
        (debit,) = fee_targets
        if debit["type"] != "OPERATION_TYPE_BROKER_FEE":
            raise RuntimeError("unexpected fee operation type")
        operations.pop(debit["id"])
        if -exact(debit["payment"]) != commission:
            raise RuntimeError("native fee differs from actual broker debit")
        return exact(debit["payment"])

    if commission != 0:
        raise RuntimeError("actual broker fee debit is absent")

    return Decimal(0)


def _reconcile_native_principal(
    principal: dict[str, Any] | None,
    settlement: dict[str, Any],
    family: str,
) -> Decimal:
    if principal is not None:
        amount = Decimal(principal["amount_nanos"]).scaleb(-9)
        if amount != exact(settlement["payment"]):
            raise RuntimeError("native principal differs from broker operation")
        return amount

    if family != "future":
        raise RuntimeError("cash instrument principal missing")
    return Decimal(0)


def replay_native(inputs, output) -> None:
    """
    Reconcile recorded native fills and cash against broker operations.
    """
    manifest = load(inputs, "manifest")
    expected_cash = flat(inputs, "opening")
    closing_cash = flat(output, "closing")
    opening_ops = load(inputs, "opening-operations")
    closing_ops = load(output, "closing-operations")
    if opening_ops["hasNext"] or closing_ops["hasNext"]:
        raise RuntimeError("operation capture is incomplete")
    earlier = {row["id"] for row in opening_ops["items"]}
    new = {row["id"]: row for row in closing_ops["items"] if row["id"] not in earlier}

    for side in ("buy", "sell"):
        execution = load(output, side)
        fill = execution["fill"]

        if (
            fill["instrument_id"] != manifest["mapping"]["instrument"]
            or fill["order_side"] != side.upper()
        ):
            raise RuntimeError("native fill identity differs")

        if Decimal(fill["last_qty"]) != Decimal(manifest["mapping"]["lot_size"]):
            raise RuntimeError("native quantity differs from one lot")
        settlement = new.pop(fill["venue_order_id"])
        if settlement["type"] != f"OPERATION_TYPE_{side.upper()}":
            raise RuntimeError("native fill side differs from operation")
        (trade,) = settlement["tradesInfo"]["trades"]
        if trade["num"] != fill["trade_id"]:
            raise RuntimeError("native trade identity differs")
        expected_cash += _reconcile_native_fee(
            new,
            settlement,
            Decimal(fill["commission"].split()[0]),
        )

        expected_cash += _reconcile_native_principal(
            execution["cash_principal"],
            settlement,
            manifest["family"],
        )

    if new or expected_cash != closing_cash:
        raise RuntimeError(
            f"cash reconciliation failed: expected {expected_cash}, observed {closing_cash}",
        )
    print(
        json.dumps(
            {
                "instrument": manifest["mapping"]["instrument"],
                "cash": str(closing_cash),
                "active_orders": 0,
            },
        ),
    )


def main() -> None:
    """
    Parse and dispatch reference capture and replay commands.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    create = sub.add_parser("capture")
    create.add_argument("kind", choices=SAMPLES)
    create.add_argument("output", type=Path)
    create.add_argument("token_file", type=Path)
    create.add_argument("--ticker")
    verify = sub.add_parser("replay")
    verify.add_argument("output", type=Path)
    prepare = sub.add_parser("native-input")
    prepare.add_argument("kind", choices=SAMPLES)
    prepare.add_argument("reference", type=Path)
    prepare.add_argument("output", type=Path)
    prepare.add_argument("token_file", type=Path)
    prepare.add_argument("--ticker")
    checkpoint = sub.add_parser("native-checkpoint")
    checkpoint.add_argument("input", type=Path)
    checkpoint.add_argument("output", type=Path)
    checkpoint.add_argument("token_file", type=Path)
    native_replay = sub.add_parser("native-replay")
    native_replay.add_argument("input", type=Path)
    native_replay.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.mode == "native-input":
        native_input(
            Sandbox(args.token_file),
            args.reference,
            args.output,
            args.kind,
            args.ticker,
        )
        return

    if args.mode == "native-checkpoint":
        native_checkpoint(Sandbox(args.token_file), args.input, args.output)
        return

    if args.mode == "native-replay":
        replay_native(args.input, args.output)
        return

    if args.mode == "capture":
        capture(Sandbox(args.token_file), args.output, args.kind, args.ticker)
    replay(args.output)


if __name__ == "__main__":
    main()

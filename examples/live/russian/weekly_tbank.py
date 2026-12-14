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
Run the frozen MOEX strategy with journal-backed T-Bank sandbox execution.
"""

import argparse
import asyncio
import json
import subprocess
import sys
import threading
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from sandbox_reference_cycle import Sandbox
from sandbox_reference_cycle import exact
from sandbox_reference_cycle import load
from sandbox_reference_cycle import save
from sandbox_reference_cycle import snapshot
from weekly_backtest import STARTING_CASH
from weekly_backtest import instant
from weekly_backtest import ns
from weekly_backtest import write
from weekly_catalog import bar_type
from weekly_live import WeeklyPaper
from weekly_strategy import MOSCOW
from weekly_strategy import RUB
from weekly_strategy import WeeklyCashConfig

from nautilus_trader.adapters.russian import TBANK_CLIENT_ID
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
from nautilus_trader.live import LiveRiskEngineConfig
from nautilus_trader.model import AccountId
from nautilus_trader.model import BarType
from nautilus_trader.model import ClientId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderSide
from nautilus_trader.model import TraderId


EXEC = ClientId("TBANK_SANDBOX_EXECUTION")


class WeeklyTBank(WeeklyPaper):
    """
    Run the weekly strategy against the native T-Bank sandbox execution client.
    """

    phase: str
    ready: Path
    test_lots: int
    halt_marker: Path

    def on_start(self) -> None:
        """
        Verify native account recovery before trading or reporting readiness.
        """
        self.activated = True

        if self.phase == "audit":
            self.stop_node()
            return
        account = self.portfolio.account(**self.account_scope)
        cash = None if account is None else account.balance_total(RUB)
        if cash is None:
            self.failure = RuntimeError("reconciled strategy cash account is unavailable")
            self.stop_node()
            return
        write(
            self.ready,
            {
                "at": self.clock.utc_now().isoformat(),
                "cash_rub": str(cash.as_decimal()),
            },
        )
        super().on_start()

    def on_stop(self) -> None:
        """
        Release the market subscriptions used for trading.
        """
        if self.phase != "audit":
            super().on_stop()

    def market_check(self) -> None:
        """
        Enforce sandbox trial sizing and persist any entry halt.
        """
        if self.phase == "trade":
            if self.denied_orders:
                self.stop_node()
            else:
                super().market_check()
            return
        symbol = self.weekly_config.instrument_id

        if not self.quote_fresh():
            if self.subscribed:
                self.unsubscribe_quotes(symbol, client_id=TBANK_CLIENT_ID)
            self.subscribe_quotes(symbol, client_id=TBANK_CLIENT_ID)
            self.subscribed = True
            return
        orders = self.cache.orders(instrument_id=symbol)
        positions = self.cache.positions_open(instrument_id=symbol)
        owned = sum((p.signed_qty for p in positions), Decimal(0))
        instrument = self.cache.instrument(symbol)
        if instrument is None:
            raise RuntimeError("sandbox instrument is missing from the native cache")
        quantity = instrument.lot_size.as_decimal() * self.test_lots
        expected = 0 if self.phase == "buy" else quantity
        target = quantity if self.phase == "buy" else 0

        if self.denied_orders:
            self.stop_node()
        elif self.smoke_buy:
            if owned == target and all(order.is_closed for order in orders):
                self.stop_if_cash_settled(orders)
        elif owned == expected and all(order.is_closed for order in orders):
            self.cash_before_leg = (
                self.portfolio.account(**self.account_scope).balance_total(RUB).as_decimal()
            )
            self.orders_before_leg = {order.client_order_id for order in orders}
            self.place(OrderSide.BUY if self.phase == "buy" else OrderSide.SELL, quantity)
            self.smoke_buy = True
        else:
            raise RuntimeError(f"unexpected position or orders before {self.phase} smoke leg")

    def stop_if_cash_settled(self, orders) -> None:
        """
        Stop the trial once the broker cash snapshot includes the fill.
        """
        delta = Decimal(0)

        for order in orders:
            if order.client_order_id in self.orders_before_leg:
                continue

            for event in order.events():
                if isinstance(event, OrderFilled) and event.commission is not None:
                    principal = event.last_px.as_decimal() * event.last_qty.as_decimal()
                    delta += principal if event.order_side == OrderSide.SELL else -principal
                    delta -= event.commission.as_decimal()
        live_cash = self.portfolio.account(**self.account_scope).balance_total(RUB)
        if delta and live_cash.as_decimal() == self.cash_before_leg + delta:
            self.smoke_cash_settled = True
            self.stop_node()

    def on_historical_bars(self, bars) -> None:
        """
        Process completed candles during the weekly trading phase.
        """
        super().on_historical_bars(bars)

        if self.risk_halted and not self.halt_marker.exists():
            write(self.halt_marker, {"at": self.clock.utc_now().isoformat()})


def native_cut(node, strategy, account_id, symbol) -> dict[str, Any]:
    """
    Capture native orders, fills, position and cash for restart reconciliation.
    """
    account = node.cache.account(account_id)
    if account is None:
        raise RuntimeError("reconciled T-Bank account is unavailable")
    balance = account.balance_total(RUB)
    if balance is None:
        raise RuntimeError("reconciled RUB cash is unavailable")
    orders = node.cache.orders(instrument_id=symbol, account_id=account_id)
    positions = node.cache.positions_open(instrument_id=symbol, account_id=account_id)

    return {
        "instrument": str(symbol),
        "cash_rub": str(balance.as_decimal()),
        "locked_rub": str(account.balance_locked(RUB).as_decimal()),
        "position_units": str(sum((p.signed_qty for p in positions), Decimal(0))),
        "orders": sorted(
            [
                {
                    "client_order_id": str(order.client_order_id),
                    "venue_order_id": None
                    if order.venue_order_id is None
                    else str(order.venue_order_id),
                    "status": str(order.status),
                    "closed": order.is_closed,
                    "filled": str(order.filled_qty.as_decimal()),
                    "fills": [
                        {
                            "trade_id": str(event.trade_id),
                            "side": str(event.order_side),
                            "qty": str(event.last_qty.as_decimal()),
                            "price": str(event.last_px.as_decimal()),
                            "commission_rub": None
                            if event.commission is None
                            else str(event.commission.as_decimal()),
                        }
                        for event in order.events()
                        if isinstance(event, OrderFilled)
                    ],
                }
                for order in orders
            ],
            key=lambda row: str(row["client_order_id"]),
        ),
        "denied_or_rejected": strategy.denied_orders,
    }


async def verified_instruments(token, manifests, terms) -> list[TBankVerifiedInstrument]:
    """
    Verify each instrument manifest against the sandbox.
    """
    return [
        await verify_tbank_sandbox_instrument(token, json.dumps(row), terms, 12)
        for row in manifests
    ]


def compare_broker(state, token_file, label, native) -> None:
    """
    Compare native evidence with the sandbox orders, trades and balances.
    """
    client = Sandbox(token_file)
    account = load(state, "account")["accountId"]
    (manifest,) = (
        row["mapping"]
        for row in load(state, "manifests")
        if row["mapping"]["instrument"] == native["instrument"]
    )
    snapshot(client, state, account, label)
    positions = load(state, f"{label}-positions")
    (cash,) = (exact(q) for q in positions["money"] if q["currency"].lower() == "rub")
    locked = sum(
        (exact(q) for q in positions["blocked"] if q["currency"].lower() == "rub"),
        Decimal(0),
    )
    units = sum(
        Decimal(q["balance"])
        for q in positions["securities"]
        if q["instrumentUid"] == manifest["uid"]
    )
    orders = native["orders"]
    working = {q["orderId"] for q in load(state, f"{label}-orders")["orders"]}
    if (
        cash != Decimal(native["cash_rub"])
        or locked != Decimal(native["locked_rub"])
        or units != Decimal(native["position_units"])
        or working != {q["venue_order_id"] for q in orders if not q["closed"]}
    ):
        raise RuntimeError(f"broker inventory differs from the native cut for {label}")
    page = load(state, f"{label}-operations")
    operations = list(page["items"])
    for index in range(1, 21):
        if not page["hasNext"]:
            break
        page = client.read(
            "SandboxService",
            "GetSandboxOperationsByCursor",
            {
                "accountId": account,
                "limit": 100,
                "cursor": page["nextCursor"],
            },
        )
        save(state, f"{label}-operations-{index}", page)
        operations.extend(page["items"])

    if page["hasNext"]:
        raise RuntimeError("broker operation history exceeds the audit page budget")
    executed = {
        row["id"]: row
        for row in operations
        if row["state"] == "OPERATION_STATE_EXECUTED"
        and row.get("instrumentUid") == manifest["uid"]
        and row["type"] in {"OPERATION_TYPE_BUY", "OPERATION_TYPE_SELL"}
    }

    if set(executed) != {q["venue_order_id"] for q in orders if q["fills"]}:
        raise RuntimeError(f"broker and native executed order IDs differ for {label}")

    for index, order in enumerate(orders):
        venue_order = order["venue_order_id"]
        result = client.read(
            "SandboxService",
            "GetSandboxOrderState",
            {
                "accountId": account,
                "orderId": venue_order,
                "orderIdType": "ORDER_ID_TYPE_EXCHANGE",
                "priceType": "PRICE_TYPE_CURRENCY",
            },
        )
        save(state, f"{label}-order-{index}", result)

        status = {
            "FILL": "FILLED",
            "CANCELLED": "CANCELED",
            "NEW": "ACCEPTED",
            "PARTIALLYFILL": "PARTIALLY_FILLED",
            "REJECTED": "REJECTED",
        }

        if (
            result["orderId"] != venue_order
            or result["instrumentUid"] != manifest["uid"]
            or status[result["executionReportStatus"].removeprefix("EXECUTION_REPORT_STATUS_")]
            != order["status"]
            or Decimal(result["lotsExecuted"]) * manifest["lot_size"] != Decimal(order["filled"])
        ):
            raise RuntimeError(f"broker order status or quantity differs for {label}")

        if not order["fills"]:
            continue
        operation = executed[venue_order]
        broker_trades = sorted(
            (t["num"], Decimal(t["quantity"]), exact(t["price"]))
            for t in operation["tradesInfo"]["trades"]
        )
        native_trades = sorted(
            (t["trade_id"], Decimal(t["qty"]), Decimal(t["price"])) for t in order["fills"]
        )
        broker_fee = -sum(
            (
                exact(q["payment"])
                for q in operations
                if q.get("parentOperationId") == venue_order
                and q["type"] == "OPERATION_TYPE_BROKER_FEE"
                and q["state"] == "OPERATION_STATE_EXECUTED"
            ),
            Decimal(0),
        )
        native_fee = sum((Decimal(t["commission_rub"]) for t in order["fills"]), Decimal(0))
        side = operation["type"].removeprefix("OPERATION_TYPE_")

        if (
            broker_trades != native_trades
            or broker_fee != native_fee
            or any(t["side"] != side for t in order["fills"])
        ):
            raise RuntimeError(f"broker executions or fees differ for {label}")
    write(
        state / f"{label}-verified.json",
        {
            "cash_rub": str(cash),
            "locked_rub": str(locked),
            "units": str(units),
            "orders": len(orders),
            "active_orders": len(working),
            "fills": sum(len(q["fills"]) for q in orders),
        },
    )


def run_week(args) -> None:
    """
    Run and reconcile both halves of a supervised trading week.
    """
    start = instant(args.monday)
    end = start + timedelta(days=4, hours=18, minutes=10)
    restart = start + timedelta(days=2, hours=18, minutes=15)
    if start.weekday() != 0 or datetime.now(MOSCOW) >= start:
        raise RuntimeError("start the supervised run before the selected Monday")
    write(
        args.state / "schedule.json",
        {
            "first_session": (start + timedelta(hours=10)).isoformat(),
            "restart": restart.isoformat(),
            "finish": end.isoformat(),
        },
    )

    def phase(mode, label, until=None) -> dict[str, Any]:
        """
        Run one isolated node process and load its recorded evidence.
        """
        call = [
            sys.executable,
            str(Path(__file__).resolve()),
            mode,
            str(args.state),
            str(args.candidate),
            "--monday",
            args.monday,
            "--label",
            label,
            "--token-file",
            str(args.token_file),
        ]

        if until:
            call += ["--stop-at", until.replace(tzinfo=None).isoformat()]
        with (args.state / f"{label}.log").open("xb") as log:
            # Use this script and the current interpreter, with no shell.
            subprocess.run(call, check=True, stdout=log, stderr=subprocess.STDOUT)  # noqa: S603
        return load(args.state, label)

    observed = set()

    for label, stop in (("first-half", restart), ("second-half", end)):
        prior = phase("trade", label, stop)
        observed.update(prior.pop("observed_sessions"))
        after = phase("audit", f"{label}-restart")
        after.pop("observed_sessions")
        if prior != after:
            raise RuntimeError(f"native data changed after the {label} restart")
        compare_broker(args.state, args.token_file, f"{label}-broker", after)
    flat = Decimal(after["position_units"]) == 0 and all(q["closed"] for q in after["orders"])
    sessions = {(start + timedelta(days=i)).date().isoformat() for i in range(5)}
    cash = Decimal(after["cash_rub"])
    write(
        args.state / "week-result.json",
        {
            "cash_rub": str(cash),
            "net_pnl_rub": str(cash - STARTING_CASH),
            "sessions": sorted(observed),
            "full_week": sessions.issubset(observed),
            "flat": flat,
        },
    )

    if not flat or not sessions.issubset(observed):
        raise RuntimeError("the week ended with an incomplete market-data or inventory check")


def _build_node(
    root: Path,
    phase: str,
    account: str,
    token: str,
    validated: list[TBankVerifiedInstrument],
    terms: str,
    postgres: dict[str, Any],
    manifest: dict[str, Any],
    bar: BarType,
) -> tuple[LiveNode, AccountId]:
    journal = root / "orders.journal"

    execution = TBankSandboxExecutionClientConfig(
        account,
        token,
        journal,
        validated,
        terms,
        timeout_secs=12,
        max_age_ns=60_000_000_000,
    )

    if not journal.exists():
        if phase != "audit":
            raise RuntimeError("initialize the durable journal with an audit phase")
        execution.create_journal()

    data = TBankDataClientConfig(
        [
            (
                RussianBarMapping(
                    bar,
                    manifest["price_precision"],
                    manifest["size_precision"],
                    str(manifest["lot_size"]),
                ),
                manifest["uid"],
            ),
        ],
        "sandbox",
        token,
        12,
    )

    node = (
        LiveNode.builder("OZON-TBANK-WEEKLY", TraderId("MOEX-OZON-001"), Environment.SANDBOX)
        .with_cache_database_factory(PostgresCacheConfig(**postgres))
        .with_delay_post_stop_secs(5)
        .with_timeout_connection_secs(90)
        .with_timeout_reconciliation_secs(90)
        .with_risk_engine_config(
            LiveRiskEngineConfig(
                bypass=False,
                max_order_submit_rate="2/00:01:00",
                max_notional_per_order={manifest["instrument"]: STARTING_CASH},
            ),
        )
        .add_data_client(None, TBankDataClientFactory(), data)
        .add_exec_client(None, TBankSandboxExecutionClientFactory(), execution)
        .build()
    )
    return node, execution.account_id


def _verify_phase(
    node: LiveNode,
    strategy: WeeklyTBank,
    account_id: AccountId,
    symbol: InstrumentId,
    output: Path,
    lot_size: int,
) -> None:
    phase = strategy.phase
    test_lots = strategy.test_lots
    if not strategy.activated:
        raise RuntimeError("LiveNode did not finish startup reconciliation")
    cut = native_cut(node, strategy, account_id, symbol)
    cut["observed_sessions"] = sorted(strategy.observed_sessions)
    write(output, cut)
    expected = {
        "buy": Decimal(lot_size * test_lots),
        "sell": Decimal(0),
    }.get(phase)
    if (
        strategy.failure
        or strategy.denied_orders
        or (
            expected is not None
            and (not strategy.smoke_cash_settled or Decimal(cut["position_units"]) != expected)
        )
    ):
        raise RuntimeError(f"incomplete {phase} phase")


def run(args) -> None:
    """
    Build, run and reconcile a native sandbox node for one phase.
    """
    root = args.state
    output = root / f"{args.label}.json"
    ready = root / f"{args.label}-ready.json"
    if output.exists() or ready.exists():
        raise ValueError("choose an unused run label")
    selection = json.loads(args.candidate.read_bytes())
    symbol = InstrumentId.from_str(selection["instrument"])
    account = json.loads((root / "account.json").read_bytes())["accountId"]
    manifests = json.loads((root / "manifests.json").read_bytes())
    terms = (root / "terms.json").read_text()
    postgres = json.loads((root / "postgres.json").read_bytes())
    token = args.token_file.read_text().strip()
    (manifest,) = (
        row["mapping"] for row in manifests if row["mapping"]["instrument"] == str(symbol)
    )
    start = instant(args.monday)
    end = start + timedelta(days=4, hours=16)
    stop_at = (
        datetime.fromisoformat(args.stop_at).replace(tzinfo=MOSCOW)
        if args.stop_at
        else end + timedelta(hours=2, minutes=10)
    )
    now = datetime.now(tz=MOSCOW)
    if start.weekday() != 0 or (args.phase == "trade" and now >= stop_at):
        raise ValueError("invalid trading week or stop time")
    validated = asyncio.run(verified_instruments(token, manifests, terms))
    bar = bar_type(symbol)
    node, account_id = _build_node(
        root,
        args.phase,
        account,
        token,
        validated,
        terms,
        postgres,
        manifest,
        bar,
    )

    strategy = WeeklyTBank(
        WeeklyCashConfig(
            instrument_id=symbol,
            bar_type=bar,
            first_trade=ns(start),
            final_exit=ns(end),
            signal=selection["signal"],
            fast=selection["fast"],
            limit_offset_ticks=selection.get("limit_offset_ticks")
            if args.phase == "trade"
            else None,
            slow=selection["slow"],
            live=True,
            data_client=TBANK_CLIENT_ID,
            exec_client=EXEC,
            account_id=account_id,
        ),
    )

    strategy.phase = args.phase
    strategy.ready = ready
    strategy.activated = False
    strategy.test_lots = args.test_lots
    strategy.smoke_cash_settled = False
    strategy.smoke = args.phase in {"buy", "sell"}
    strategy.stop_node = node.handle().stop
    strategy.halt_marker = root / "entry-halted.json"
    strategy.risk_halted = strategy.halt_marker.exists()
    strategy.entry_equity_limit = STARTING_CASH * Decimal("0.92")
    node.add_strategy(strategy)
    duration = max(1, (stop_at - now).total_seconds()) if args.phase == "trade" else args.seconds
    timer = threading.Timer(duration, strategy.stop_node)
    timer.daemon = True
    timer.start()
    try:
        node.run()

        _verify_phase(node, strategy, account_id, symbol, output, manifest["lot_size"])
    finally:
        timer.cancel()
        node.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["audit", "buy", "sell", "trade", "week"])
    parser.add_argument("state", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--token-file", required=True, type=Path)
    parser.add_argument("--monday", required=True)
    parser.add_argument("--label")
    parser.add_argument("--seconds", type=int, default=65)
    parser.add_argument("--test-lots", type=int, choices=[1, 2], default=1)
    parser.add_argument("--stop-at")
    args = parser.parse_args()
    if args.phase == "week":
        run_week(args)
    elif args.label:
        run(args)
    else:
        parser.error("--label is required for individual phases")

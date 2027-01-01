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
from weekly_strategy import WeeklyCash
from weekly_strategy import WeeklyCashConfig

from nautilus_trader.adapters.russian import TBANK_CLIENT_ID
from nautilus_trader.adapters.russian import TBankDataClientFactory
from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig
from nautilus_trader.adapters.russian import TBankProductionExecutionClientFactory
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
from nautilus_trader.model import StrategyId
from nautilus_trader.model import TraderId


# Keep ownership of orders and NETTING positions from earlier supervised runs.
SANDBOX_STRATEGY = StrategyId("WeeklyTBank-000")
SANDBOX_TRADER = TraderId("MOEX-OZON-001")


class WeeklyTBank(WeeklyPaper):
    """
    Run only the sandbox audit and explicit one-leg execution probes.
    """

    phase: str
    test_lots: int

    def on_start(self) -> None:
        """
        Verify native account recovery before trading or reporting readiness.
        """
        if self.phase == "audit":
            self.activated = True
            self.stop_node()
            return

        if self.phase not in {"buy", "sell"}:
            raise ValueError("invalid sandbox probe phase")
        super().on_start()

    def on_stop(self) -> None:
        """
        Release the market subscriptions used for trading.
        """
        if self.phase != "audit":
            super().on_stop()

    def market_check(self) -> None:
        """
        Enforce sandbox trial sizing and wait for broker settlement.
        """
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
            side = OrderSide.BUY if self.phase == "buy" else OrderSide.SELL
            self.smoke_buy = self.place(side, quantity)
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


def _cash_node(
    execution: TBankSandboxExecutionClientConfig | TBankProductionExecutionClientConfig,
    factory: TBankSandboxExecutionClientFactory | TBankProductionExecutionClientFactory,
    trader_id: TraderId,
    postgres: PostgresCacheConfig,
    bar: BarType,
    max_notional_rub: Decimal,
) -> LiveNode:
    if not max_notional_rub.is_finite() or max_notional_rub <= 0:
        raise ValueError("positive RUB order limit required")
    data = execution.market_data_config([bar])
    environment = (
        Environment.LIVE
        if isinstance(execution, TBankProductionExecutionClientConfig)
        else Environment.SANDBOX
    )
    return (
        LiveNode.builder("MOEX-TBANK-WEEKLY", trader_id, environment)
        .with_cache_database_factory(postgres)
        .with_reconciliation(True)
        .with_delay_post_stop_secs(5)
        .with_timeout_connection_secs(90)
        .with_timeout_reconciliation_secs(90)
        .with_risk_engine_config(
            LiveRiskEngineConfig(
                bypass=False,
                max_order_submit_rate="2/00:01:00",
                max_notional_per_order={str(bar.instrument_id): max_notional_rub},
            ),
        )
        .add_data_client(None, TBankDataClientFactory(), data)
        .add_exec_client(None, factory, execution)
        .build()
    )


def _entry_limits(
    execution: TBankSandboxExecutionClientConfig | TBankProductionExecutionClientConfig,
    symbol: InstrumentId,
    max_entry_units: int | None,
    max_notional_rub: Decimal,
) -> tuple[int | None, Decimal]:
    if not max_notional_rub.is_finite() or max_notional_rub <= 0:
        raise ValueError("positive RUB order limit required")

    if max_entry_units is not None and (type(max_entry_units) is not int or max_entry_units < 1):
        raise ValueError("positive whole entry units required")

    max_entry_rub = max_notional_rub

    if isinstance(execution, TBankProductionExecutionClientConfig):
        encoded = execution.cash_order_limits_json(symbol)
        if encoded is None:
            raise ValueError("candidate outside production risk profile")
        limits = json.loads(encoded)
        cap = min(limits["max_order_units"], limits["max_position_units"])
        max_entry_units = cap if max_entry_units is None else min(cap, max_entry_units)
        if max_entry_units < limits["lot_size"]:
            raise ValueError("entry limit below one production lot")

        for field in ("max_purchase_rub_nanos", "max_gross_exposure_rub_nanos"):
            if limits[field] is not None:
                max_entry_rub = min(max_entry_rub, Decimal(f"{limits[field]}e-9"))

    return max_entry_units, max_entry_rub


def build_weekly_node(
    candidate: dict[str, Any],
    *,
    execution: TBankSandboxExecutionClientConfig | TBankProductionExecutionClientConfig,
    postgres: PostgresCacheConfig,
    trader_id: TraderId,
    strategy_id: StrategyId,
    first_trade: int,
    final_exit: int,
    max_notional_rub: Decimal,
    entry_equity_floor_rub: Decimal,
    halt_marker: Path,
    max_entry_units: int | None = None,
) -> tuple[LiveNode, WeeklyCash]:
    """
    Register the frozen strategy on a reconciled broker node without starting it.
    """
    symbol = InstrumentId.from_str(candidate["instrument"])

    if isinstance(execution, TBankProductionExecutionClientConfig):
        if (
            execution.authorized_strategy_id is None
            or execution.authorized_strategy_id != strategy_id
        ):
            raise ValueError("production risk profile must authorize the strategy")

        if candidate.get("limit_offset_ticks") is None:
            raise ValueError("production requires DAY limit orders")
        factory = TBankProductionExecutionClientFactory()
    elif isinstance(execution, TBankSandboxExecutionClientConfig):
        factory = TBankSandboxExecutionClientFactory()
    else:
        raise TypeError("expected a T-Bank execution configuration")

    if symbol not in execution.equity_order_scope:
        raise ValueError("candidate outside verified share and fund order scope")

    if not entry_equity_floor_rub.is_finite() or entry_equity_floor_rub <= 0:
        raise ValueError("positive RUB entry equity floor required")

    max_entry_units, max_entry_rub = _entry_limits(
        execution,
        symbol,
        max_entry_units,
        max_notional_rub,
    )
    bar = bar_type(symbol)
    config = WeeklyCashConfig.from_candidate(
        candidate,
        bar,
        first_trade=first_trade,
        final_exit=final_exit,
        live=True,
        max_entry_units=max_entry_units,
        max_entry_rub=max_entry_rub,
        strategy_id=strategy_id,
        data_client=TBANK_CLIENT_ID,
        exec_client=ClientId(factory.name()),
        account_id=execution.account_id,
    )
    strategy = WeeklyCash(config)
    strategy.risk_halted = halt_marker.exists()
    strategy.entry_equity_limit = entry_equity_floor_rub
    strategy.on_entry_halt = lambda at: write(halt_marker, {"at": at.isoformat()})
    node = _cash_node(execution, factory, trader_id, postgres, bar, max_notional_rub)
    try:
        strategy.stop_node = node.handle().stop
        node.add_strategy(strategy)
    except Exception:
        node.dispose()
        raise
    return node, strategy


def _verify_phase(
    node: LiveNode,
    strategy: WeeklyCash,
    phase: str,
    test_lots: int,
    account_id: AccountId,
    symbol: InstrumentId,
    output: Path,
    lot_size: int,
) -> None:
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
            and (
                not isinstance(strategy, WeeklyTBank)
                or not strategy.smoke_cash_settled
                or Decimal(cut["position_units"]) != expected
            )
        )
    ):
        raise RuntimeError(f"incomplete {phase} phase")


def _sandbox_probe(
    selection: dict[str, Any],
    execution: TBankSandboxExecutionClientConfig,
    database: PostgresCacheConfig,
    start: datetime,
    end: datetime,
    phase: str,
    test_lots: int,
) -> tuple[LiveNode, WeeklyTBank]:
    symbol = InstrumentId.from_str(selection["instrument"])
    factory = TBankSandboxExecutionClientFactory()
    bar = bar_type(symbol)

    probe = WeeklyTBank(
        WeeklyCashConfig.from_candidate(
            selection | {"limit_offset_ticks": None},
            bar,
            first_trade=ns(start),
            final_exit=ns(end),
            strategy_id=SANDBOX_STRATEGY,
            live=True,
            data_client=TBANK_CLIENT_ID,
            exec_client=ClientId(factory.name()),
            account_id=execution.account_id,
        ),
    )

    probe.phase = phase
    probe.test_lots = test_lots
    probe.smoke_cash_settled = False
    probe.smoke = phase in {"buy", "sell"}
    node = _cash_node(execution, factory, SANDBOX_TRADER, database, bar, STARTING_CASH)
    probe.stop_node = node.handle().stop
    try:
        node.add_strategy(probe)
    except Exception:
        node.dispose()
        raise
    return node, probe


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
    terms = (root / "terms.json").read_text(encoding="utf-8")
    postgres = json.loads((root / "postgres.json").read_bytes())
    token = args.token_file.read_text(encoding="utf-8").strip()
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
        if args.phase != "audit":
            raise RuntimeError("initialize the durable journal with an audit phase")
        execution.create_journal()
    database = PostgresCacheConfig(**postgres)

    if args.phase == "trade":
        node, strategy = build_weekly_node(
            selection,
            execution=execution,
            postgres=database,
            trader_id=SANDBOX_TRADER,
            strategy_id=SANDBOX_STRATEGY,
            first_trade=ns(start),
            final_exit=ns(end),
            max_notional_rub=STARTING_CASH,
            entry_equity_floor_rub=STARTING_CASH * Decimal("0.92"),
            halt_marker=root / "entry-halted.json",
        )
    else:
        node, strategy = _sandbox_probe(
            selection,
            execution,
            database,
            start,
            end,
            args.phase,
            args.test_lots,
        )
    strategy.on_cash_ready = lambda at, cash: write(
        ready,
        {"at": at.isoformat(), "cash_rub": str(cash)},
    )
    duration = max(1, (stop_at - now).total_seconds()) if args.phase == "trade" else args.seconds
    timer = threading.Timer(duration, strategy.stop_node)
    timer.daemon = True
    timer.start()
    try:
        node.run()

        _verify_phase(
            node,
            strategy,
            args.phase,
            args.test_lots,
            execution.account_id,
            symbol,
            output,
            manifest["lot_size"],
        )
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

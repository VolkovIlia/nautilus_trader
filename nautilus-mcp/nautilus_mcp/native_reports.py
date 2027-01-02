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
Collect native reports before their engine is disposed.
"""

import json
import math
from bisect import bisect_right
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING

from nautilus_trader.analysis import CAGR
from nautilus_trader.analysis import CalmarRatio
from nautilus_trader.analysis import MaxDrawdown
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestNode
from nautilus_trader.backtest import BacktestResult
from nautilus_trader.common import Cache
from nautilus_trader.model import PortfolioSnapshot
from nautilus_trader.model import StrategyId
from nautilus_trader.model import Venue
from nautilus_trader.persistence import ParquetDataCatalog
from nautilus_trader.portfolio import Portfolio


if TYPE_CHECKING:
    import pandas as pd


def _json(value: object) -> object:
    if isinstance(value, dict):
        return {str(k): _json(v) for k, v in value.items()}

    if isinstance(value, (tuple, list)):
        return [_json(item) for item in value]

    if isinstance(value, float):
        return value if math.isfinite(value) else None

    if isinstance(value, int) and abs(value) >= 2**53:
        return str(value)

    if value is None or isinstance(value, (str, int)):
        return value
    return value.isoformat() if isinstance(value, datetime) else str(value)


def _records(report: "pd.DataFrame") -> list[dict]:
    if report.empty:
        return []
    frame = report.reset_index()
    return frame.astype(object).where(frame.notna(), None).to_dict(orient="records")


def _amounts(values: dict) -> dict[str, str]:
    return {str(currency): str(amount.as_decimal()) for currency, amount in values.items()}


def _max_locked_balances(rows: list[dict]) -> dict[str, str]:
    # Account reports include intraperiod locks absent from periodic snapshots.
    peaks: dict[str, Decimal] = {}

    for row in rows:
        code = row["currency"]
        locked = Decimal(row["locked"])
        peaks[code] = max(peaks.get(code, locked), locked)
    return {code: str(amount) for code, amount in peaks.items()}


def _curves(snapshots: list[PortfolioSnapshot], warnings: list[str]) -> dict[str, list[dict]]:
    equity = []
    drawdowns = []
    margins = []
    peaks: dict[str, Decimal] = {}

    if not snapshots or not snapshots[0].is_registration:
        warnings.append("Incomplete native snapshot history. Full-period drawdown unavailable.")

    for snapshot in snapshots:
        stamp = {"ts_event": str(snapshot.ts_event), "account_id": str(snapshot.account_id)}
        margins.extend({**stamp, **margin.to_dict()} for margin in snapshot.margins)
        stale = snapshot.is_stale or bool(snapshot.unpriced_instruments)
        for money in snapshot.total_equity:
            currency = str(money.currency)
            value = money.as_decimal()
            row = {**stamp, "currency": currency}
            equity.append({**row, "equity": None if stale else str(value), "is_stale": stale})
            if stale:
                continue
            peak = peaks[currency] = max(peaks.get(currency, value), value)
            drawdowns.append(
                {
                    **row,
                    "drawdown": str(peak - value),
                    "drawdown_pct": str((peak - value) * 100 / peak) if peak > 0 else None,
                },
            )

    if any(row["is_stale"] for row in equity):
        warnings.append("Drawdown excludes stale or unpriced equity snapshots.")
    return {"equity_curve": equity, "drawdown_curve": drawdowns, "margin": margins}


def _reports(
    runner: BacktestEngine | BacktestNode,
    run_id: str | None,
    venue: Venue,
) -> tuple[Portfolio, Cache, dict[str, list[dict]]]:
    if isinstance(runner, BacktestNode):
        if run_id is None:
            raise ValueError("BacktestNode reports require a run ID")
        portfolio = runner.get_engine_portfolio(run_id)
        cache = runner.get_engine_cache(run_id)

        reports = {
            "orders": runner.generate_orders_report(run_id),
            "order_fills": runner.generate_order_fills_report(run_id),
            "fills": runner.generate_fills_report(run_id),
            "positions": runner.generate_positions_report(run_id),
            "account": runner.generate_account_report(run_id, venue=venue),
        }
    else:
        portfolio = runner.portfolio
        cache = runner.cache

        reports = {
            "orders": runner.generate_orders_report(),
            "order_fills": runner.generate_order_fills_report(),
            "fills": runner.generate_fills_report(),
            "positions": runner.generate_positions_report(),
            "account": runner.generate_account_report(venue=venue),
        }
    return portfolio, cache, {name: _records(frame) for name, frame in reports.items()}


def _warnings(data: dict, context: dict) -> list[str]:
    settings = context["settings"]
    warnings = list(data["warnings"])
    if "calendar" not in context and not any(
        settings[k] for k in ("maker_rate", "fixed_commission", "per_contract_commission")
    ):
        warnings.append("Default zero-fee model. Set maker_rate and taker_rate for commissions.")

    if any(item["kind"] == "funding" for item in data["series"]):
        warnings.append("Funding updates are informational. No MOEX settlement module configured.")
    return warnings


def attach_execution_quotes(report: dict, source: ParquetDataCatalog | None) -> dict:
    """
    Attach sampled price comparisons without changing the engine ledger.
    """
    if source is not None:
        artifacts = report["artifacts"]
        samples = _execution_quotes(
            source,
            artifacts["order_events"],
            artifacts["run_config"][0]["quote_interval_secs"],
        )
        artifacts["execution_quotes"] = samples
        report["metrics"]["fills_with_quotes"] = sum(row["quote"] is not None for row in samples)
    return report


def _execution_quotes(
    source: ParquetDataCatalog,
    events: list[dict],
    interval_secs: int,
) -> list[dict]:
    # Read only occupied hours, including one preceding quote interval.
    period = interval_secs * 10**9
    hour = 3600 * 10**9
    groups: dict[tuple[str, int], list[dict]] = {}

    for event in events:
        if event["type"] == "OrderFilled":
            key = event["instrument_id"], int(event["ts_event"]) // hour
            groups.setdefault(key, []).append(event)

    rows = []

    for (instrument, bucket), fills in groups.items():
        end = max(int(fill["ts_event"]) for fill in fills)
        quotes = source.query_quotes([instrument], max(0, bucket * hour - period), end)

        for fill in fills:
            at = int(fill["ts_event"])

            row = {
                "instrument_id": instrument,
                "trade_id": fill["trade_id"],
                "ts_event": str(at),
                "side": fill["order_side"],
                "fill_price": fill["last_px"],
                "quantity": fill["last_qty"],
                "quote": None,
            }

            rows.append(row)
            i = bisect_right(quotes, at, key=lambda q: q.ts_init)
            if not i or at - quotes[i - 1].ts_init >= period:
                continue
            q = quotes[i - 1]
            if q.ts_event > q.ts_init or (i > 1 and quotes[i - 2].ts_init == q.ts_init):
                raise ValueError("Invalid or ambiguous L3 quote receipt")
            bid = q.bid_price.as_decimal()
            ask = q.ask_price.as_decimal()
            if ask <= bid:
                raise ValueError("Crossed or locked L3 quote")
            px = Decimal(str(fill["last_px"]))
            buy = fill["order_side"] == "BUY"
            midpoint = (bid + ask) / 2

            row["quote"] = {
                "ts_event": str(q.ts_event),
                "ts_init": str(q.ts_init),
                "bid": str(bid),
                "ask": str(ask),
                "bid_size": str(q.bid_size),
                "ask_size": str(q.ask_size),
                "spread": str(ask - bid),
                "cost_vs_mid": str(px - midpoint if buy else midpoint - px),
                "cost_vs_touch": str(px - ask if buy else bid - px),
            }
    return sorted(rows, key=lambda row: int(row["ts_event"]))


def _execution_diagnostics(summary: dict[str, str], warnings: list[str]) -> dict:
    skipped = int(summary.get("execution.skipped_precision_mismatch", "0"))
    shutdown = summary.get("shutdown.reason")
    unresolved = {
        key.removeprefix("settlement.unresolved."): reason
        for key, reason in summary.items()
        if key.startswith("settlement.unresolved.")
    }

    if skipped:
        warnings.append(f"Matching skipped {skipped} market events due to precision mismatches.")

    if shutdown is not None:
        warnings.append("Native shutdown requested. Check the replay horizon before using results.")

    if unresolved:
        warnings.append("Unresolved settlement. Inspect unresolved_settlements before valuation.")

    return {
        "skipped_precision_mismatch": skipped,
        "shutdown_reason": shutdown[:1024] if shutdown is not None else None,
        "unresolved_settlements": unresolved,
    }


def collect(
    runner: BacktestEngine | BacktestNode,
    result: BacktestResult,
    context: dict,
    data: dict,
    run_id: str | None = None,
) -> dict:
    """
    Return per-currency account values and individual execution events.
    """
    settings = context["settings"]
    venue = Venue(settings["venue"])
    warnings = _warnings(data, context)
    portfolio, cache, reports = _reports(runner, run_id, venue)
    account = portfolio.account(venue)
    if account is None or result.iterations == 0:
        raise RuntimeError("Backtest produced no account or no events")

    artifacts = {
        **reports,
        "run_config": [context],
        "data_manifest": [data],
        "order_events": [],
        **_curves(portfolio.snapshots(account.id), warnings),
    }

    for row in artifacts["account"]:
        if "index" in row:
            row["ts_event"] = row.pop("index")
    artifacts["commissions"] = [
        {
            key: fill.get(key)
            for key in (
                "client_order_id",
                "instrument_id",
                "strategy_id",
                "trade_id",
                "ts_event",
                "commission",
            )
        }
        for fill in artifacts["fills"]
    ]
    commissions: dict[str, Decimal] = {}

    for order in cache.orders():
        artifacts["order_events"].extend(event.to_dict() for event in order.events())
        for currency, amount in order.commissions().items():
            code = str(currency)
            commissions[code] = commissions.get(code, Decimal(0)) + amount.as_decimal()
    artifacts["order_events"].sort(key=lambda event: event["ts_init"])
    missing_prices = [str(x) for x in portfolio.missing_price_instruments(venue)]

    returns = result.returns_series
    stats: dict[str, float | None] = dict(result.stats_returns)
    for statistic in (CAGR(), CalmarRatio(), MaxDrawdown()):
        stats[statistic.name] = statistic.calculate_from_returns(returns) if returns else None
    artifacts["returns"] = [
        {"ts_event": str(timestamp), "return": value}
        for timestamp, value in sorted(returns.items())
    ]

    denials = [row for row in artifacts["order_events"] if row["type"] == "OrderDenied"]
    rejected = sum(row["type"] == "OrderRejected" for row in artifacts["order_events"])
    if denials or rejected:
        warnings.append(
            "Execution invalid. Inspect denied and rejected orders before using results.",
        )

    diagnostics = _execution_diagnostics(result.summary, warnings)

    metrics = {
        **diagnostics,
        "mode": settings["mode"],
        "iterations": result.iterations,
        "total_orders": result.total_orders,
        "total_positions": result.total_positions,
        "open_positions": len(cache.positions_open()),
        "closed_positions": sum(row["ts_closed"] is not None for row in artifacts["positions"]),
        "total_fills": len(artifacts["fills"]),
        "rejected_orders": rejected,
        "denied_orders": len(denials),
        "denial_reasons": [row.get("reason") for row in denials],
        "execution_valid": not (
            denials
            or rejected
            or diagnostics["skipped_precision_mismatch"]
            or diagnostics["shutdown_reason"] is not None
            or diagnostics["unresolved_settlements"]
        ),
        "starting_balances": settings["starting_balances"],
        "final_balances": _amounts(account.balances_total()),
        "max_locked_balances": _max_locked_balances(artifacts["account"]),
        "final_equity": None if missing_prices else _amounts(portfolio.equity(venue)),
        "missing_price_instruments": missing_prices,
        "realized_pnl": _amounts(portfolio.realized_pnls(venue)),
        "unrealized_pnl": None if missing_prices else _amounts(portfolio.unrealized_pnls(venue)),
        "commissions": commissions,
        "stats_returns": stats,
        "stats_pnls": result.stats_pnls,
        "stats_general": result.stats_general,
        "warnings": warnings,
    }

    if any(value is None or not math.isfinite(value) for value in stats.values()):
        warnings.append("Undefined native return statistics are null for the observed sample.")

    if "calendar" in context:
        _scheduled(runner, result, metrics, artifacts, portfolio)
    return {"metrics": _json(metrics), "artifacts": _json(artifacts)}


def _check_market_end(report: dict, artifacts: dict, metrics: dict) -> None:
    market_end = int(artifacts["data_manifest"][0]["end_ns"])
    final = int(report["samples"][-1]["at_ns"])
    metrics.update(market_end_ns=str(market_end), settlement_end_ns=str(final))
    if final <= market_end:
        return

    if any(
        event["type"] == "OrderFilled" and int(event["ts_event"]) > market_end
        for event in artifacts["order_events"]
    ) or any(
        call["liquidation_fills"] and int(call["at_ns"]) > market_end
        for call in report["margin_calls"]
    ):
        raise RuntimeError("Execution after the final L3 receipt")


def _scheduled(
    runner: BacktestEngine | BacktestNode,
    result: BacktestResult,
    metrics: dict,
    artifacts: dict,
    portfolio: Portfolio,
) -> None:
    context = artifacts["run_config"][0]
    raw = (
        runner.mixed_run_reports_json()
        if isinstance(runner, BacktestEngine)
        else result.summary["mixed_run_reports_json"]
    )
    (report,) = json.loads(raw)["accounts"]
    if report["failed"] or not report["complete"]:
        raise RuntimeError("Incomplete MOEX financial ledger")
    _check_market_end(report, artifacts, metrics)
    evidence = context.pop("rfud_evidence", [])
    metrics["rfud_verification"] = context.get("rfud_timing", "unverified")
    metrics["rfud_verified_fixings"] = len(evidence)
    artifacts["rfud_evidence"] = evidence

    if "modeled_book" in context:
        metrics["modeled_book"] = context["modeled_book"]
        metrics["modeled_fills"] = len(artifacts["fills"])

    if "observed_l3_end_ns" in context:
        cutoff = context["observed_l3_end_ns"]
        metrics["observed_l3_end_ns"] = cutoff
        metrics["modeled_fills"] = sum(
            event["type"] == "OrderFilled" and int(event["ts_event"]) > int(cutoff)
            for event in artifacts["order_events"]
        )
    samples = report["samples"]
    final = samples[-1]
    metrics.update(
        moex_performance=report["performance"],
        cash_default_nanos=report["cash_default_nanos"],
        margin_calls=len(report["margin_calls"]),
        closing_cash_nanos=final["cash_nanos"],
        closing_equity_nanos=final["equity_nanos"],
        max_sampled_collateral_nanos=str(max(int(s["required_collateral_nanos"]) for s in samples)),
        max_committed_collateral_nanos=report.get("max_committed_collateral_nanos"),
    )
    positions = portfolio.dated_positions(StrategyId(context["calendar"]["strategy_id"]))
    artifacts["positions"] = [
        {
            "account_id": str(a),
            "instrument_id": str(i),
            "position_id": str(p),
            "signed_quantity": str(q),
        }
        for a, i, p, q in positions
        if q
    ]
    metrics.update(
        open_positions=len(artifacts["positions"]),
        total_positions=None,
        closed_positions=None,
        liquidation_fills=sum(call["liquidation_fills"] for call in report["margin_calls"]),
    )
    metrics["warnings"].append(
        "Open inventory only. Liquidations are separate from strategy fills.",
    )
    postings = report.get("clearing_postings")
    if postings is None:
        raise RuntimeError("Update the worker image for native clearing attribution")
    artifacts["clearing_postings"] = postings
    for field in ("variation_nanos", "funding_debit_nanos", "dividend_credit_nanos"):
        metrics[field] = str(sum(int(posting[field]) for posting in postings))
    artifacts["moex_samples"] = samples
    artifacts["margin_calls"] = report["margin_calls"]
    artifacts["clearing"] = context["calendar"]["historical"]["clearing"]
    interim = {int(at) for at in context.get("variation_only_ns", [])}
    artifacts["perpetual_fixings"] = [
        m["perpetual"]
        for session in artifacts["clearing"]
        if int(session["at"]) not in interim
        for m in session["marks"]
        if "perpetual" in m
    ]
    perpetuals = {row["instrument"] for row in artifacts["perpetual_fixings"]}
    # Only daily fixings update the native dividend snapshot. A position
    # closed after intraday variation may have no further clearing posting.
    carry = {
        (row["instrument_id"], row["position_id"]): row["quantity"]
        for row in postings
        if row["instrument_id"] in perpetuals and int(row["at_ns"]) not in interim
    }
    metrics["pending_perpetual_carry"] = any(Decimal(qty) for qty in carry.values())
    if metrics["pending_perpetual_carry"]:
        metrics["warnings"].append(
            "Include the next daily fixing for dividend entitlements after the last clearing.",
        )

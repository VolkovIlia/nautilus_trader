# nautilus-sandbox

[![build](https://github.com/nautechsystems/nautilus_trader/actions/workflows/build.yml/badge.svg?branch=master)](https://github.com/nautechsystems/nautilus_trader/actions/workflows/build.yml)
[![Documentation](https://img.shields.io/docsrs/nautilus-sandbox)](https://docs.rs/nautilus-sandbox/latest/nautilus_sandbox/)
[![crates.io version](https://img.shields.io/crates/v/nautilus-sandbox.svg)](https://crates.io/crates/nautilus-sandbox)
![license](https://img.shields.io/github/license/nautechsystems/nautilus_trader?color=blue)
[![Discord](https://img.shields.io/badge/Discord-%235865F2.svg?logo=discord&logoColor=white)](https://discord.gg/NautilusTrader)

[NautilusTrader](https://nautilustrader.io) sandbox execution adapter for paper trading.

The `nautilus-sandbox` crate provides a simulated execution client that uses the
`OrderMatchingEngine` to simulate order execution against live market data. This enables
paper trading and strategy testing in real-time without actual order execution on exchanges.

## NautilusTrader

[NautilusTrader](https://nautilustrader.io) is an open-source, production-grade, Rust-native trading engine
with a deterministic, event-driven architecture for multi-asset, multi-venue systems.

The system spans research, simulation, and live execution, providing research-to-live semantic parity.

## Features

- Paper trading against live market data from any data source.
- Matching against `OrderBookDepth` snapshots using the configured `book_type`.
- Full order matching simulation using the production-grade `OrderMatchingEngine`.
- Support for all order types (market, limit, stop, etc.).
- Configurable fill models, fee models, queue-position tracking, and liquidity consumption.
- Account balance and position tracking.
- Support for both cash and margin account types.

For L1 books with `bar_execution=true`, only externally aggregated time bars drive matching.
The sandbox logs a warning and skips external non-time bars for execution; subscribers still receive them.

For `L2_MBP` and `L3_MBO`, feed each instrument with deltas or depth snapshots, not both.
Each depth snapshot replaces the book, so mixing the streams can drop current levels or restore stale liquidity.

## Configuration

See [sandbox configuration](../../../docs/concepts/backtesting/trade-execution.md#sandbox-configuration)
for matching-engine settings and the [Python example](../../../examples/live/sandbox/exec_tester.py)
for node setup.

### Dated RUB bonds in Rust

For simulated trading with clean percentage quotes, pass
`SandboxExecutionClientFactory.with_bond_routes(routes)` to
`LiveNodeBuilder::add_simulated_exec_client`. Register each native bond
definition and its terms in the cache before startup. Use a separate RUB
cash account with L1 quotes, GTD enabled, no borrowing and no latency model.

Each `SandboxBondRoute` binds one instrument and strategy to a client.
Share the same `Rc` handles for the calculated `FinancialProjection` and
`TermsBook` across that wallet. Set the financial scope environment to
`sandbox` and match its account and starting cash to the client.
The node binds the wallet after reconciliation and installs submission
and cancellation routes before strategies start.

A NETTING strategy can omit the position ID on a single GTD limit order.
It can also omit the client ID when the venue resolves to the owning client.
Admission requires the same `BondStrategyEvidence` interface used in
backtests. Supply the dated quote, fee ceiling and retained source digests.
For automatic fills, enable `automatic_execution_enabled` and implement
`execution`. Matching uses subsequent executable L1 quotes, price-time
priority and the remaining displayed size. Missing execution evidence
leaves the order resting. Providers that implement `partial_execution_enabled`
and return true must supply a unique trade ID and commission for each
whole-lot fill. Other providers require enough volume for the entire order.
A same-price update only makes volume above the consumed size available.
For independent GTD limits on the same bond, call
`strategy.submit_order_list([first, second])`. Omit the position ID to
open a separate cycle per order on the NETTING account. Each member
gets the position ID `P-<client_order_id>`. All reservations and order
links are visible before the first acceptance callback. If one member
fails admission, the entire group is denied. After admission the orders
can fill, change, expire or be canceled independently. This route
excludes contingent, emulated, reduce-only and algorithmic lists.

Use `strategy.modify_order(client_order_id, quantity=quantity, price=price)`
to change the total quantity or clean limit. The quantity includes fills.
Use `strategy.modify_orders(updates)` for atomic changes on the same issue.
Each update is a tuple of client order ID, total quantity, clean limit and
`None` for the trigger price. Pass `None` for an unchanged field.
The provider verifies the new limit against current settlement evidence.
A replacement loses time priority and keeps its original expiry.
Only the unfilled quantity and remaining fee are reserved. A rejected
batch leaves every reservation unchanged.

Use `strategy.cancel_orders(client_order_ids)` to cancel selected orders
on the same issue. The financial owner validates the full batch before
releasing any reserve, then processes each cancellation separately.
Use `strategy.cancel_all_orders(instrument_id, order_side, strategy_only=False)`
to select the registered wallet's open orders by side. Omit the side to
select both sides. A partial fill remains due for settlement in either case.

The client clock processes expiry and settlement even between quotes.
Read reserves, pending settlement and settled title through
`Portfolio::bond_account_snapshot`. The wallet is exclusive to dated
orders.

In Python, call `TBankInstrumentProvider.load` for the ISS-backed RUB bonds,
then pass `provider.sandbox_bond_routes(...)` to
`SandboxExecutionClientFactory().with_bond_routes(routes)`. Supply the
result to `LiveNode.builder(...).add_simulated_exec_client`. Use the same
provider for market data. For long-running strategies, subscribe to
definitions with `self.subscribe_instrument(instrument_id, TBANK_CLIENT_ID)`
alongside quotes. The T-Bank client refreshes selected definitions on
subscription and waits 60 seconds between refreshes. A shorter freshness
limit can leave gaps even with a healthy quote stream. Wait for fresh
definitions before retrying a stale preview. A change to the route's
pinned terms requires a new route.

On a registered T-Bank simulated bond route or a dedicated
`BondStrategyReplayConfig` replay, call the same read-only portfolio method
from a strategy before sending an order.

```python
requirements = self.portfolio.bond_order_requirements(
    instrument_id, account_id, self.strategy_id, OrderSide.BUY, units, clean_limit
)
if requirements is not None:
    self.log.info(f"Cash required in nanounits: {requirements.cash_required_nanos}")
```

Pass a native `Quantity` in individual securities and a `Price` in clean
percent. A Rust strategy reads the same requirements through its
`PortfolioApi`. Use the registered strategy ID for the route.

```rust
let requirements = self.strategy_id().and_then(|strategy_id| {
    self.portfolio().bond_order_requirements(
        instrument_id,
        account_id,
        strategy_id,
        OrderSide::Buy,
        units,
        clean_limit,
    )
});
```

The result includes the settlement timestamp in nanoseconds, clean amount,
accrued interest, dirty amount, fee bound, required cash and required title.
Amounts use the returned currency. A sale requires title and cash for fees.
Missing, stale or mismatched evidence returns `None`. Historical evidence
must match the portfolio clock exactly. The query checks neither available
depth nor wallet capacity and leaves reservations unchanged.

Match the strategy, trader, execution client,
account and opening RUB cash to the node configuration. The route handle's
`cash_rub_nanos()` returns settled cash, order reserves and pending settlement
reserves. The configured route commits the ledger and cached order before
calling the strategy's acceptance, update, fill, cancellation and expiration handlers.
Those handlers can read the committed wallet. LiveNode also updates
`strategy.portfolio.net_position(instrument_id, account_id)` before each
callback. Fills change exposure immediately. Settlement transfers title
without counting the fill twice. Use the wallet snapshot to check settled
title and available cash before selling or spending proceeds.
To submit a covered sale after settlement, select a position that belongs
to the strategy. The same portfolio query works in a dedicated bond backtest.
It returns `None` before the account publishes its first quantity snapshot.
An empty list means no native cycle is eligible. Current settlement terms
and all risk checks still apply at submission.

```python
cycles = self.portfolio.closable_bond_positions(instrument_id, account_id, self.strategy_id)
if cycles:
    position_id, units = cycles[0]
    client_order_id = self.close_position_limit(
        account_id,
        position_id,
        clean_limit,
        time_in_force=TimeInForce.GTD,
        expire_time=expiry_ns,
    )
```

Rust strategies use `self.portfolio().closable_bond_positions(&instrument_id,
&account_id, &strategy_id)`. Both APIs return position IDs in deterministic
order. For a full close use
`self.close_position_limit(account_id, position_id, clean_limit, TimeInForce::Gtd, Some(expiry))?`
in Rust, with a `UnixNanos` deadline. The helper requires the entire position to be
available, including any title withheld for issuer offers. For a smaller sale,
use a reduce-only limit with `submit_order` and the selected ID. A returned
client order ID identifies the submission. Check order events for execution.

A working order or pending settlement occupies its cycle, even if
some units remain free. The dated ledger owns GTD expiry for individual
bond orders and list members, including after strategy restart.

Each exposure's `available_quantity` excludes title committed to issuer
offers, resting sales and unsettled deliveries. A pending purchase adds
to the net position immediately and to available units at settlement.
Read the same quantity without price marks using
`strategy.portfolio.available_bond_quantity(instrument_id, account_id)`.
It returns `None` for an account without a synchronized dated ledger.
Order admission still checks the position ID, dates and terms. Rust callers
assembling the components manually must register the snapshot account and
call `Portfolio::bind_sandbox_bond_positions` after binding the wallet.

Use `strategy.portfolio.bond_account_snapshot(routes, marks, max_age_ns)`
to reconcile the wallet with the native account. Supply an empty list for
cash and open orders. For settled or unsettled holdings, supply one
authenticated `(Bond, quote_json)` pair per issue from
`provider.bond_mark(instrument_id, snapshot_json, clean_percent)`.
Obtain the current accrual snapshot without a settlement board and use a
fresh clean price. The caller must authenticate the inputs. A mark for a
pending trade must be observed at or after execution. Portfolio rejects
future settlement valuations and missing, stale or unused marks.

The returned snapshot separates settled quantity, unsettled delta, clean
value, accrued interest and signed settlement obligations. Monetary fields
use integer nanounits. Open orders reserve cash without reducing equity.
The node registers the wallet before account events start. It records
the opening valuation for a new ledger before starting strategies.
The call above is read-only by default. Pass `record=True` to append
a checked native `PortfolioSnapshot` to `portfolio.snapshots(account_id)`.
Samples require increasing timestamps, an opening observation and exact
conversion to native money. Without a sample at the current clock,
generic equity and snapshot queries cannot substitute a cash-only value.
Use the returned valuation for the current observation and the snapshot
history for previously recorded timestamps.

For example, given a loaded provider, a strategy and a sandbox client
configuration with a 2,000 RUB starting balance, use the same fee as
`FixedFeeModel(Money.from_str("0.30 RUB"))` in that configuration.
The T-Bank simulated route supports partial fills. The first fill charges
the fixed commission once. Cancellation or expiry releases the remaining
order reserve and preserves pending deliveries. The generic fee model is
required by the client and does not add a second charge.

```python
routes = provider.sandbox_bond_routes(
    [instrument_id],
    account_id=config.account_id,
    trader_id=trader_id,
    strategy_id=strategy.strategy_id,
    client_id=ClientId("MOEX"),
    dataset="paper",
    opening_rub_nanos=2_000_000_000_000,
    commission_rub_nanos=300_000_000,
    max_age_ns=120_000_000_000,
)
factory = SandboxExecutionClientFactory().with_bond_routes(routes)
builder = builder.add_simulated_exec_client("MOEX", factory, config)
```

## Feature flags

Feature flags control code inclusion for Rust builds and Python bindings:

- `example-databento`: Enables the Databento example binary.
- `extension-module`: Builds as a Python extension module.
- `high-precision` (default): Enables
  [high-precision mode](https://nautilustrader.io/docs/nightly/getting_started/installation/#precision-mode)
  to use 128-bit value types.
- `python`: Enables Python bindings from [PyO3](https://pyo3.rs).

## Documentation

- [Rust API reference](https://docs.rs/nautilus-sandbox)
- [Sandbox configuration](../../../docs/concepts/backtesting/trade-execution.md#sandbox-configuration)
- [Rust examples](examples/)
- [Python examples](../../../examples/live/sandbox/)

## License

The source code for NautilusTrader is available on GitHub under the [GNU Lesser General Public License v3.0](https://www.gnu.org/licenses/lgpl-3.0.en.html).

---

NautilusTrader™ is developed and maintained by Nautech Systems, a technology
company specializing in the development of high-performance trading systems.
For more information, visit <https://nautilustrader.io>.

Use of this software is subject to the [Disclaimer](https://nautilustrader.io/legal/disclaimer/).

<img src="https://github.com/nautechsystems/nautilus_trader/raw/develop/assets/nautilus-logo-white.png" alt="logo" width="300" height="auto"/>

© 2015-2026 Nautech Systems Pty Ltd. All rights reserved.

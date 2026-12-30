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
`execution` for the whole remaining quantity. Matching uses subsequent
executable L1 quotes, price-time priority and the remaining displayed size.
Missing execution evidence leaves the order resting. Partial fills and
order lists are unsupported on this route.

The client clock processes expiry and settlement even between quotes.
Read reserves, pending settlement and settled title through
`Portfolio::bond_account_snapshot`. The wallet is exclusive to dated
orders.

In Python, call `TBankInstrumentProvider.load` for the ISS-backed RUB bonds,
then pass `provider.sandbox_bond_routes(...)` to
`SandboxExecutionClientFactory().with_bond_routes(routes)`. Supply the
result to `LiveNode.builder(...).add_simulated_exec_client`. Use the same
provider for market data. Match the strategy, trader, execution client,
account and opening RUB cash to the node configuration. The route handle's
`cash_rub_nanos()` returns settled cash, order reserves and pending settlement
reserves. Read it outside synchronous order callbacks.

For example, given a loaded provider, a strategy and a sandbox client
configuration with a 2,000 RUB starting balance, use the same fee as
`FixedFeeModel(Money.from_str("0.30 RUB"))` in that configuration.
The dated route charges its own explicit commission once. The generic
fee model is required by the client and does not add a second charge.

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

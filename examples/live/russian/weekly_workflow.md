# Weekly MOEX strategy research and paper execution

This example uses Nautilus `ParquetDataCatalog`, `BacktestNode`, indicators,
order factory, fill and fee models, reports, and `LiveNode`. It shares the
signal and cash sizing in `WeeklyCash` between historical and forward runs.
See the [official backtest example](https://nautilustrader.io/docs/latest/getting_started/backtest_high_level/)
and the [LiveNode documentation](https://nautilustrader.io/docs/latest/concepts/live/).

## Historical research

Run the commands from the repository root in the installed Python project
environment. Save the `instruments` array from the T-Bank `Shares` response as
`Shares.json`. The capture reads the instrument UIDs, lot sizes, and minimum
price increments from this file. The native MOEX client
reads one-hour ISS candles for 13 TQBR stocks. The catalog records each completed
bar at the exclusive close and plays it back one second later. The reference
universe is fixed using the available snapshot, which introduces selection bias.

```bash
python/.venv/bin/python examples/live/russian/weekly_catalog.py \
  /path/to/Shares.json /path/to/capture
python/.venv/bin/python examples/live/russian/weekly_backtest.py \
  /path/to/capture /path/to/research
```

To compare two historical feeds, pass `--reference-catalog /path/to/other/catalog`
to `weekly_backtest.py`. Use the same modeled delay and units in both catalogs.
The optional check compares the instrument terms and hourly data for every
training fold including the preceding 14 days. Empty, missing or different
candles and different receipts stop the run before ranking. Holdout checks
apply only to the frozen winner. Smoke mode checks its single fold.
Identical inputs can still share missing sessions.

To use T-Bank sandbox history, supply a token file. This short example
captures three listings for a single research window. For the full set of
training and holdout weeks, omit the date and ticker overrides.

```bash
python/.venv/bin/python examples/live/russian/weekly_catalog.py \
  /path/to/Shares.json /path/to/tbank-capture \
  --sandbox-token-file /path/to/sandbox-token --tickers SBER GAZP LKOH \
  --start 2026-12-03T00:00:00+03:00 --end 2026-12-12T00:00:00+03:00
```

Add `--confirm-missing-hours` to a sandbox capture to check gaps against
hourly ISS candles. The client requests exchange minutes from T-Bank for
each missing hour, with a limit of 1,000 gaps per listing. At least one
hour must be shared. Sparse minutes can confirm an auction print. Each
added bar must match the independent hour exactly in open, high, low,
close and total quantity. Unconfirmed gaps fail the capture. Existing
broker bars remain unchanged. Review the price and volume differences
and broker-only timestamps in `confirmation` before using the data.
Keep the ISS and per-close minute archives listed there alongside the
original broker archive. Use `--history-cache /path/to/cache` to reuse
verified native responses on subsequent captures into fresh directories.
The weekly example models one second of delay for both feeds. For actual
receipt clocks, call `RussianBarMapping.confirm_from_minutes` on unmodified
replay data and supply the information cutoff in `as_of_ns`.

The example checks the current UID, lot, tick and currency against the
retained reference. It assumes these terms held over the requested period.
Use [dated history](../../../crates/adapters/russian/PARITY.md#historical-candles-and-receipt-times)
for changes in lot or price increments. Both sources retain each instrument's
original responses in `.isshist` (ISS) or `.tbhist` (T-Bank) files. The
archive SHA-256 and modeled delay are recorded in `universe.json`. Preserve a trusted copy of this metadata separately.
A failed listing leaves diagnostics in the manifest and causes a nonzero exit.
Both launchers reject partial captures. To change the universe, explicitly
select the tickers and dates in a fresh directory before ranking candidates.
Times with offsets are converted to UTC. Dates without offsets use UTC.

The comparison covers two EMA trend settings, two Donchian breakout settings,
two RSI mean reversion settings, and buy-and-hold over the same trading window.
Twelve independent training weeks start with 300,000 virtual RUB apiece. The
ranking uses mean net weekly RUB PnL at a stressed 0.10% fee per side, followed
by median and worst net PnL. The most highly ranked instrument and parameters
are written to `frozen.json` before the seven out-of-sample comparisons. The
last comparison ends on 10 December, one session short of a full week.

Each replay models one adverse tick, one second of simulated order latency, and
0.05% base or 0.10% stressed fees per fill. OHLC simulation does not reconstruct
historical bid and ask queues. Holdout results include the same-instrument
buy-and-hold and a flat cash benchmark, with native fills, positions, account
history, and HTML tearsheets for active runs. The HTML reports require the
optional Plotly dependency. Weekly totals are independent observations from
equal starting balances.

## Use one strategy with DAY limits

Pass `--limit-offset-ticks 2` to `weekly_backtest.py` to price entries two
ticks above the completed bar close and exits two ticks below it. Zero uses
the close itself. The strategy sizes whole lots against the buy limit.
The frozen candidate carries this setting into paper execution and the
T-Bank sandbox trade phase. Omitting it keeps the original market orders.
The separate smoke probes still use market orders.

Historical replay, paper trading and the broker trade phase all use
`WeeklyCashConfig.from_candidate` and the same `WeeklyCash` class. The
candidate supplies the instrument, signal, periods and optional tick offset.
The caller supplies the trading window and account routing.

Use `max_entry_units` and `max_entry_rub` on `WeeklyCashConfig` or
`weekly_backtest.run_fold` to replay the same entry caps. The account
configuration owns these values. The frozen research candidate cannot
override them. Sizing retains the allocation, volume and price checks,
applies both caps and rounds down to whole lots. A cap below one lot
leaves the strategy flat. Exits still use the owned position.

`build_weekly_node` uses `max_notional_rub` as an entry budget in both
broker environments and accepts an optional `max_entry_units`. For
production it also takes the smallest configured per-order and position
unit cap, and bounds the budget by the purchase and gross exposure caps.
Registration fails if the strategy lacks a profile for this instrument
or the unit cap cannot accommodate a lot. This sizing step does not
reserve funds. Broker fees, other positions and pending orders can
further restrict the amount at dispatch.

For a T-Bank node, supply a verified sandbox or production execution
configuration and a PostgreSQL cache. The builder selects the corresponding
environment and factories. It enables startup reconciliation and the risk
engine. It registers the strategy without starting the node.

```python
from weekly_tbank import build_weekly_node

node, strategy = build_weekly_node(
    candidate,
    execution=execution_config,
    postgres=postgres_config,
    trader_id=trader_id,
    strategy_id=strategy_id,
    first_trade=start_ns,
    final_exit=exit_ns,
    max_notional_rub=order_limit,
    entry_equity_floor_rub=equity_floor,
    halt_marker=state_dir / "entry-halted.json",
)
```

Pass both RUB amounts as positive `Decimal` values. Keep the halt marker
with the account state across restarts. An existing marker blocks entries.
The supervised sandbox uses the original `WeeklyTBank-000` strategy ID to
retain ownership of positions. Only explicit sandbox probes use a subclass.

Both Rust and Python execution configurations expose
`market_data_config` for external bars. It derives UID, precision, lot
multiplier, credentials, timeout and environment from the verified inventory.
Use this fixed grid only while instrument terms remain unchanged. Historical
replay across a change in terms requires dated instrument definitions.
The broker builder checks `equity_order_scope` separately because the
reconciliation inventory can include other instruments.

Use a NETTING cash venue in all modes. Keep the strategy ID stable across
restarts. The strategy targets its own NETTING position and marks both market
and limit sales reduce-only. At the exit deadline it cancels any outstanding entry
before attempting to sell. The live deadline timer uses a fresh bid for
the exit reference. A DAY limit can remain unfilled. Check the actual
orders and positions before treating the run as flat.

Before submitting, the strategy checks `cache.can_release_order`. When the
client is busy, the strategy skips a new entry. A live bar exit can wait
for the cash refresh or cancellation of the remaining buy. On the next
fresh quote the strategy checks the opening order ID and remaining units,
then recalculates the limit from the bid. A later NETTING position can
have the same position ID but a different opening order.

The deferred signal expires two minutes after the bar timestamp. A newer
bar or stopping the strategy also clears it. No deferred signal is written
to the journal or sent again after submission. The entry halt and final
exit deadline continue to apply independently on each live poll.

Production requires the production execution factory, an explicit order
scope, an operator risk profile for the Moscow trading day and a configured
limit offset. The weekly launchers never switch to a real account.

## Stopping and resuming a strategy

Within a running node, `strategy.stop()` releases market subscriptions and
discards the last quote. Existing orders can still fill while the strategy
is stopped. Use `strategy.resume()` to restore polling and subscriptions.
The strategy keeps its indicators, checks the broker cash account again
and requests missing hourly bars. Historical bars older than two minutes
only update indicators. A delayed signal cannot open a new position once
the live exit deadline has passed.

During the trading window, an entry halt or the exit deadline triggers
cancellation of the strategy's outstanding limit buy on the next poll.
The strategy waits for outstanding orders to clear and a fresh quote before
selling the remaining position. This also covers a partial buy fill. A
process restart additionally requires the original durable cache, journal
and startup reconciliation.

## Forward paper run

`weekly_live.py` uses the T-Bank Rust data client for bid/ask quotes and requests
completed hourly candles through Nautilus `request_bars`. Native simulation
matches orders against quoted liquidity inside the local Nautilus
`SandboxExecutionClient`. It holds 300,000 virtual RUB, limits buys to 80% of
free cash with a buffer and a volume cap, and pauses entries when marked equity
drops below 92% of initial cash. Orders use integral lots. It starts to exit at
16:00 Moscow time on Friday. The risk engine stays enabled.

```bash
python/.venv/bin/python examples/live/russian/weekly_live.py \
  /path/to/capture /path/to/research/frozen.json /path/to/one-lot-check \
  --token-file /path/to/sandbox-token --monday 2026-12-14 --smoke
python/.venv/bin/python examples/live/russian/weekly_live.py \
  /path/to/capture /path/to/research/frozen.json /path/to/paper-week \
  --token-file /path/to/sandbox-token --monday 2026-12-14
```

Start the weekly process before the selected Monday and keep it running through
Friday. This mode keeps the simulated account in memory. A process restart
requires a fresh run directory and starting balance. Quotes and history require
market data access with the token. All executions belong to the local virtual
account. `--smoke` tests a single virtual lot during trading hours. The weekly
report requires fresh observations on all five days and verifies that the final
cash matches the signed fill cash flows and commissions, with a flat position
and no working orders. The T-Bank sandbox execution and restart procedures are
documented in the [adapter guide](../../../crates/adapters/russian/README.md).

For agent-controlled selection, pass `--paper-control /private/run.sqlite`
and `--paper-dataset "$REVISION"` to the weekly process. Replace the
frozen candidate file with a JSON object containing only `instrument`.
The [MCP selection workflow](../../../nautilus-mcp/README.md#select-a-tested-strategy-through-mcp)
binds the tested signal and indicator periods to this deployment. The
normal weekly checks and simulated account remain in effect.

## T-Bank sandbox execution and restart checks

`weekly_tbank.py` runs the same frozen strategy against the T-Bank sandbox using
its native Rust execution client. Prepare the following files in a private
state directory.

- `account.json` contains the sandbox `accountId` from `OpenSandboxAccount`.
  Fund the account with 300,000 virtual RUB through `SandboxPayIn` before the
  opening audit.
- `manifests.json` is an array of instrument manifests. For OZON, use the
  T-Bank `ShareBy` response for ticker `OZON` on `TQBR` to obtain the instrument
  UID, position UID, exchange, and ISIN. Use `OZON-TQBR.MOEX` as the native
  instrument ID and `share` as the family. Include instruments from an existing
  account's trade history when reusing that account.
- `terms.json` is an array of dated terms. Source the lot size, price precision,
  minimum price increment, and currency from the MOEX `TQBR` listing. Use
  `CurrencyPerUnit` quotation for the share. The [fund example](sandbox_fund_cycle.py)
  shows how to assemble the manifest and dated terms from the broker and listing.
- `postgres.json` contains the connection settings for a dedicated PostgreSQL
  cache initialized with [`nautilus database init`](../../../docs/developer_guide/environment_setup.md#database-commands).

Supply the sandbox token in a separate file. The adapter verifies the manifest
against the broker before building the node. To repeat the forward run with the
selected parameters without running the historical search again, use this
`frozen.json`.

```json
{"instrument":"OZON-TQBR.MOEX","signal":"trend","fast":8,"slow":32}
```

```bash
python/.venv/bin/python examples/live/russian/weekly_tbank.py \
  audit /path/to/state /path/to/research/frozen.json \
  --token-file /path/to/sandbox-token --monday 2026-12-14 --label opening
python/.venv/bin/python examples/live/russian/weekly_tbank.py \
  week /path/to/state /path/to/research/frozen.json \
  --token-file /path/to/sandbox-token --monday 2026-12-14
```

The audit phase creates the journal and waits for native startup
reconciliation. It does not submit orders. A control cycle takes `buy`,
`audit`, `sell`, and `audit` in separate processes on a verification account.
Choose a different `--label` per process. Each trade phase waits for the
native position, terminal order and reported cash to settle. The cash is
checked against the fill price and actual fee.

The weekly supervisor restarts the node on Wednesday at 18:15 Moscow time and
again after Friday's close. It keeps the original PostgreSQL cache, journal,
frozen candidate and trader ID. Both trading processes warm up from the same
historical start time. The audit compares the cash, position, order
identity, executions and fees before and after each restart. It also compares
the restored state with the broker's independent account, order and operation
responses. The final result is `week-result.json` and requires no position or
working orders and market observations on all five days.

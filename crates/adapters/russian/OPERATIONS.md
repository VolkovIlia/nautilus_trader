# Operating the Russian market integration

Use the [integration audit](PARITY.md) to check the exact instrument, board, account
and execution mode covered by a release. A catalog entry or a successful sandbox
run alone cannot establish production eligibility.

## Build and verify a candidate

In a separate checkout of the intended release, follow the repository
[environment setup](../../../CONTRIBUTING.md#set-up-your-environment).
Record the Git commit, toolchain, lockfiles, enabled features and deployment
configuration with secrets removed. From the repository root run

```sh
make sync
make build
uv run --project python --no-sync python -c "from nautilus_trader.adapters.russian import TBankDataClientFactory, TBankSandboxExecutionClientFactory, TBankProductionExecutionClientFactory"
```

This installs the Python extension in `python/.venv` and checks its imports
without connecting to a broker. For Rust applications build the application
against the same workspace revision and verify the selected adapter features.
Run `make pre-flight` on the release candidate with isolated test databases.
Retain the previous build and its configuration for rollback.

## Prepare the deployment

- Give each environment and account its own storage and credentials. Keep a
  stable instance ID and event store directory across restarts. Use unique
  trader ID tags for nodes sharing an account. A journal lock only coordinates
  processes using the same directory and instance ID.
- Keep the kernel event store and the T-Bank execution journal together in the
  backup inventory. The first records kernel events. The second tracks broker
  requests, identities and outcomes. Preserve any configured cache database,
  strategy state and dated instrument terms as well.
- Use persistent storage supporting exclusive file locks. Restrict access to
  the service identity and protect backups as account data. Check free space,
  clock offset and connectivity before startup.
- Exercise the same strategy revision in backtest and sandbox. Check the
  configured routing, lot and tick sizes, fees, balances and restart behavior.
  Verify any outstanding order through reconciliation before enabling submissions.

## Start with submissions halted

Set the initial risk state on the node before starting the strategy. For
example, pass this configuration to the Python live node builder with
`with_risk_engine_config`.

```python
from nautilus_trader.live import LiveRiskEngineConfig
from nautilus_trader.model import TradingState

risk = LiveRiskEngineConfig(bypass=False, initial_trading_state=TradingState.HALTED)
```

In Rust set `LiveRiskEngineConfig.initial_trading_state` to `TradingState::Halted`.
Confirm the applied state on the node handle. A runtime request can be pending,
and a later request can supersede it. A halt still allows queries and cancels.
Previously routed orders can fill. Check existing broker protection before
halting because the risk engine also denies newly released emulated stops.
See [trading state](../../../docs/concepts/execution/index.md#trading-state).

Before allowing new orders, check the exact board, current API availability,
own-funds lot limit and broker quote for the target account. For RUB shares
and funds the client accepts either the exact principal or the full order
principal rounded to kopecks, with half a kopeck rounded up. It verifies
the broker's total against the reported principal and commission.

For example, one SBMX unit at 15.994 RUB with a 0.05 RUB commission can
produce a broker estimate of 16.04 RUB. The purchase budget reserves
16.044 RUB. It uses the higher of the exact and quoted costs, including
commission, for each purchase. The limit price stays unchanged. Settlement
and reconciliation still require independent execution evidence.

## Upgrade

1. Disable new submissions and automatic supervisor restarts. Record broker
   orders, executions, balances and positions with their observation times.
   Follow the account's approved policy for working orders. They may fill
   during maintenance.
2. Stop the node gracefully. Wait for the owning `run` call or the manual
   `stop` call to return successfully. A stop request or a `Stopped` state
   alone can precede the final callbacks and cache writes. Confirm the writer
   exited. Take a consistent backup of all state and record the last run ID.
   Keep the backup immutable.
3. Test the candidate against a disposable copy with broker access disabled.
   Follow [offline replay](../../../docs/how_to/configure_live_trading.md#record-and-recover-a-python-live-node).
   Replay writes a child journal. Confirm the replay flag and compare the
   restored state with the expected state at the recorded cutoff.
4. Switch the deployment to the candidate with the original storage paths.
   Keep submissions disabled. Reconcile again against current broker reports,
   including fills, commissions and settlement movements since the cutoff.
   Resolve discrepancies before enabling the strategy and its supervisor.

## Diagnose and recover

PostgreSQL and Redis acknowledge queued cache writes after the final live
callbacks. The five-second wait is independent of client disconnection. A timeout,
writer failure or lost acknowledgement makes shutdown fail. Keep automatic
restarts disabled and reconcile with the broker before resuming. Never use
`flush_db` to wait for writes. It deletes stored data. A successful response
from Redis still depends on the server's persistence settings for crash
recovery.

| Symptom                                        | Action                                                                                                                                                   |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Journal lock unavailable                       | Identify the owner and check the supervisor. Leave `trading.lock` in place. The OS releases ownership on process exit.                                   |
| Unreadable, misplaced or quarantined run       | Preserve the complete directory and logs. Check permissions, storage health and the instance ID. Keep trading stopped until the history can be verified. |
| Recovery parent changed                        | Ensure a single writer, reconstruct the node from the same directory with state loading enabled and verify the selected parent.                          |
| Journal writer halted or broker call timed out | Treat the broker outcome as unknown. Query orders and fills by retained identifiers before deciding whether any further action is needed.                |
| Failed to restore open order reservations      | Check the instrument and account for each open order. Restore missing records and verify locked and free balances before enabling submissions.           |
| Cash, position or commission mismatch          | Compare dated terms, broker reports and journal events at the same cutoff. Retain the discrepancy for investigation and keep submissions disabled.       |

## Roll back

Stop the candidate and preserve its state and logs. Verify on a fresh copy that
the previous build can read the **current** journal and database formats. If it
can, restore the previous executable and compatible configuration, then repeat
the reconciliation and startup checks above. If it cannot, keep trading stopped
until a compatible migration or forward fix is verified.

Restoring a pre-upgrade snapshot can lose order identities and executions that
the broker has already accepted. Never roll back broker history by replacing
current state with a stale backup or creating a fresh execution journal.

## Broker estimate checks on 2026-12-29

The Python 2.0.0 debug build for CPython 3.14 used the Rust adapter source
tree `2d62ad9fca86b770e9014e1d73caa7d97163a833` under
`crates/adapters/russian/src`. The inputs below identify read-only checks
on TQBR. All prices and amounts are in RUB.

| Environment | Symbol | Limit  | Lots tested on each side | One-lot principal | One-lot commission |
| ----------- | ------ | ------ | ------------------------ | ----------------- | ------------------ |
| Production  | SBMX   | 15.994 | 1, 2, 3, 7               | 15.99             | 0.05               |
| Production  | VTBR   | 52.735 | 1, 2, 3, 7               | 52.74             | 0.16               |
| Sandbox     | SBMX   | 15.994 | 1, 3                     | 15.994            | 0.007997           |
| Sandbox     | VTBR   | 52.735 | 1, 3                     | 52.735            | 0.0263675          |

All 16 production estimates matched separate
[GetOrderPrice](https://developer.tbank.ru/invest/services/orders/methods)
responses for lot count, principal, commission and net amount.
The one-lot production buys used `preview_cash_order` with the account
inventory and funding checks. The remaining production checks and all eight
sandbox checks used `cash_order_price`. Fees depend on the account and
environment. The checks did not submit orders or establish fill, settlement
or restart behavior.

## Check futures opening leverage

For one `futures_order_margin` quote, use `FuturesOrderMargin::opening_leverage_ratio()`
in Rust or the `TBankFuturesOrderMargin.opening_leverage_ratio` property in Python.
The pair contains absolute contract notional and the larger of reference and
broker collateral in RUB nanounits for the full quantity. Retain the fraction
when comparing ratios. The numerator uses the contract calculation before
broker rounding. Commission is included in required cash separately.
Order admission still checks the account, position, debit and free cash limits.
An order estimate alone cannot establish the leverage of a whole portfolio.

## Administer named sandbox accounts

Use one administrator per sandbox token. The Rust `TBankClient` and Python
`TBankHistoryClient` expose the same asynchronous methods. All four require
the sandbox environment. Keep the chosen name unique and save it before
opening the account. Store broker IDs privately.

- `open_sandbox_account(name)` returns the new broker ID after checking its
  name and full access. Use `sandbox_account_by_name(name)` to resolve an
  open account after a lost response. Duplicate open names cause an error.
- `sandbox_pay_in(account, name, amount)` accepts positive RUB `Money`.
  It returns the reported balance as `ExactMoney` in Rust and an integer
  number of RUB nanounits in Python. Record the initial balance and intent
  before dispatch. Reconcile any uncertain result against broker evidence
  before another deposit.
- `close_empty_sandbox_account(account, name)` requires exclusive access.
  Stop all writers first. It checks active orders, stops, positions, cash
  and blocked balances, then confirms disappearance from open accounts.
  The broker can change state between the checks and closure.
- `retire_funded_sandbox_account(account, name, expected_rub_nanos)` closes
  an unused sandbox and discards its simulated RUB. Archive the journal and
  broker evidence and stop all writers first. The same checks apply except
  that the free RUB balance must match the specified positive amount exactly
  in nanounits. Any other nonzero currency blocks retirement. Recheck account
  status after an ambiguous response before considering a retry.

These commands do not automatically retry mutations. A timeout, cancellation
or failed verification can occur after the broker has applied a change.
Trading permissions and risk profiles remain separate.

## Reconcile a quiet RUB spot account

Use `TBankClient::spot_execution_snapshot` in Rust or the asynchronous
`TBankHistoryClient` method in Python. With an authenticated history client
and an account in the same environment, run the following in an async function.

```python
from nautilus_trader.model import TraderId

provider = await client.moex_account_instruments(
    account,
    history_max_pages=25,
    max_age_ns=119_000_000_000,
)
fills, cycles = await client.spot_execution_snapshot(
    account,
    provider,
    TraderId("AUDIT-001"),
    max_pages=25,
    max_age_ns=119_000_000_000,
)
```

Pause submissions and ensure there are no working orders or stops. Include
listings for closed positions. Each call checks two reads of operations since
account opening, individual order reports, custody and available cash. A timeout,
incomplete history or balance mismatch invalidates the snapshot. Investigate
any discrepancy before resuming trading.

The returned fill reports and netting position cycles share the same executions.
Filter by `position.is_open` for current inventory. For supported RUB bonds,
the fill price is a clean percentage of nominal and cash settlement includes
accrued interest. The call neither submits orders nor restores strategy ownership.

If the board and broker disagree on the nominal, check the settlement date
and both amounts in the error. Refresh the ISS board, broker catalog and
accrual calendar together before retrying. Keep the affected instrument
out of trading until all sources agree, including after a date change.

For a RUB-denominated bond settling in RUB, compare the three sources
with Rust `TBankClient::compare_bond_accrual` or Python
`await client.compare_bond_accrual(board, instrument_id)` on
`TBankHistoryClient`. Supply a fresh ISS board. Python returns the UID,
native ID, lot, tick, settlement date, observation time in nanoseconds
and exact decimal strings `reference_rub`, `calendar_rub` and `iss_rub`.
The broker reference has no settlement date. To investigate a possible
date shift, use Rust `compare_bond_accrual_with_next_day` or pass
`include_next_day=True` in Python. This also reads the calendar day
after ISS settlement and requires the same principal on both days.
Python adds `next_day` and `next_day_rub`. A match cannot establish
the reference date, publish a mark or replace strict discovery.

For production accounts with indexed bond fills or unequal commissions
within an order, pass the saved, account-bound broker report descriptors.
Use the same provider and tasks as for `spot_account_state`. Rust exposes
this mode through `TBankClient::spot_execution_snapshot_with_reports`.

```python
fills, cycles = await client.spot_execution_snapshot(
    account,
    provider,
    TraderId("AUDIT-001"),
    max_pages=25,
    max_age_ns=119_000_000_000,
    broker_report_tasks=saved_tasks,
)
```

This mode requires complete coverage of every trade, including closed
positions. It verifies both reads of operations against the same report
pages and checks each order with the broker. For indexed bonds, the report
supplies the percentage quote. RUB execution prices and RUB limit bounds
are checked against each fill's clean amount. The current nominal never
enters that conversion. A missing fee, mismatched order, or opposite sides
on the same listing at an indistinguishable timestamp invalidates the
snapshot. Each native fill and position uses the exact trade commission,
including an explicitly reported zero.

### Preview a bond limit from a live strategy

Use the ISS-backed provider supplied to the data client. In a quote callback,
pass the cached bond, a two-sided tick, the side, quantity in securities,
clean percentage limit and an explicit upper bound on the fee.

```python
preview = provider.preview_bond_limit(
    bond,
    tick,
    OrderSide.BUY,
    quantity,
    tick.ask_price,
    fee_bound_rub_nanos=fee_bound,
    max_age_ns=30_000_000_000,
)
if preview is not None:
    price, settlement_ns, clean, accrued, dirty, cash_required, title_required = preview
```

The displayed price determines clean and dirty consideration. The submitted
limit determines required cash and settled title. Monetary amounts use RUB
nanounits. A buy requires dirty consideration at the limit plus the fee bound.
A sell requires the fee bound and the full quantity in settled securities.
A nonmarketable limit or insufficient displayed quantity returns `None`.
Invalid terms, foreign principal, stale observations or a missing publication
raise an error. The preview does not reserve funds, consume liquidity or send
orders. Generic sandbox matching cannot restore open bonds without the original
dated settlement route.

### Select a local bond trigger in a strategy

After the route is registered, check the intended time in force with
`self.cache.supports_bond_trigger_tif(bond.id, self.strategy_id, tif, client_id)`
in Python or `cache.supports_bond_trigger_tif(instrument, strategy, client, tif)`
in Rust. Pass the same client as in the submission. In a simulation that
registers the strategy without a client, use `None`. A broker route requires
an explicit client, the original account and a release guard.

The same check applies to stop-limit and limit-if-touched orders. Select
the desired instruction in the strategy configuration. If it is unavailable,
skip the order or report a configuration error. A supported instruction
does not guarantee a current session, funds, settlement terms or admission
at the trigger.

### Replay a local bond trigger with calculated settlement

For a standalone bond strategy in BacktestEngine, BacktestNode or the
local SandboxExecutionClient, use the strategy and execution client
registered on the bond route. Submit a stop-limit or limit-if-touched
order with local bid/ask emulation on the same listing. Use whole lots and
clean percentage prices on the bond grid. GTD needs a future explicit expiry.

For DAY, omit the expiry and supply the listing's validity windows. A
dedicated replay accepts a `day_sessions` array in its JSON configuration.
In Rust, set `BondStrategyReplayConfig.day_sessions` to a vector of
`BondDaySession` values. Use an empty vector for GTD-only replay. For a
local simulated wallet pass the array encoded as JSON to the provider's
`sandbox_bond_routes(..., day_sessions_json=...)` in Python or call
`sandbox_bond_routes_with_sessions` in Rust.

Each row requires `instrument`, `opens_at`, `closes_at`, `available_at`
and `source_sha256`. Use UTC nanoseconds and the lowercase SHA-256 digest
of the source. Supply the actual DAY order validity windows for the issue
in chronological order. Each must be published by its opening and must
not overlap another window. An issue without windows retains GTD only.

The active window is selected at admission of a direct limit or at
release of a local trigger. The close must fall no later than settlement.
A trigger held in the emulator has no DAY reservation until it releases.
The ledger expires any remainder at the exclusive close before fills at
that time. The native order retains DAY without an explicit GTD timestamp.

Before accepting a reservation, list or batch update, the risk engine
rechecks the earliest expiry or settlement in the simulated wallet.
If a deadline has arrived during validation, the operation fails before
consuming rate capacity or updating the cache. Matching also checks the
wallet before applying a fill, even if a different order is due first.

The emulator holds the stop without reserving cash. Enable
`StrategyConfig(manage_gtd_expiry=True)` in Python or set
`manage_gtd_expiry` to `true` in Rust to cancel an untriggered stop at
its deadline even during a quote gap. A restored held stop reactivates
its timer. Once released, the dated ledger expires any unfilled limit.
With managed expiry disabled, the emulator checks for an elapsed deadline
when attempting release.

At release, the risk engine uses the latest available settlement evidence,
including accrued interest and the fee bound. Missing evidence or
insufficient funds results in a denial without a submission. Successful
admission publishes Submitted and Accepted together. With L1 replay,
only a subsequent quote can fill the limit.

Mixed strategy replay accepts both GTD triggers on a registered
bond alongside equities. Provide bid/ask quotes for the trigger, L3
deltas for execution and a settlement window covering release and fills.
Working stock orders reduce the cash available to the bond at release.
A mixed checkpoint retains a held trigger or a partially filled limit
and its outstanding reservation. Restore the same strategy and avoid
resubmitting orders already present at the checkpoint.

In a mixed or standalone replay, call
`portfolio.bond_order_requirements(instrument_id, account_id, strategy_id, side, quantity, limit)`
from a strategy to preview the clean price, accrued interest, fee ceiling,
cash and securities required at the current simulation time. Use native
units and a clean percentage limit. Mixed replay multiplies the published
per-unit fee by the order quantity. The result is absent outside the
published settlement window or for a different account or strategy.
Reading the preview reserves nothing. Admission checks the terms again
when the order reaches the risk engine.

To use DAY for the released limit in mixed replay, supply a
`day_session` for the bond in `historical.actions` and omit the explicit
expiry. Use the same strategy and client ID as the mixed route. The
session applies when the trigger releases. A release outside a published
session is denied. Any unfilled quantity expires at the exclusive session
close before matching depth at that timestamp.

For an immediate bond limit in mixed replay, select IOC or FOK without
an expiry. A direct limit or a released stop gets one matching pass
against the eligible L3 depth at that timestamp. IOC fills available
whole lots and cancels any remainder. FOK requires the full quantity
at the limit or better when the order reaches the front of the queue.
Multiple price levels may contribute whole lots. A failed FOK leaves
the depth unchanged and incurs no commission.

Empty or stale books cause immediate cancellation. Later updates cannot
fill a canceled order. After a partial sale, wait for settlement before
reserving the same position again. Check
`portfolio.closable_bond_positions` for the strategy's eligible cycles.
Standalone calculated routes do not provide IOC or FOK matching.

For broker orders, use the guarded route below.

### Hold a local trigger on a reported bond

In a Rust or Python strategy, check
`cache.has_guarded_bond_route(client_id, instrument_id)` after startup.
This requires a registered pricing route for this listing, the bound broker
account and a client release check. It does not confirm stream health,
available title or cash. Supply that explicit client to `submit_order`.

Configure the venue route for the emulator's quote subscriptions. For example,
when T-Bank supplies all MOEX data for a Python node, pass
`routing=RoutingConfig(venues=["MOEX"])` to `LiveNodeBuilder.add_data_client`.
The explicit execution client does not select a market data source.

Use a standalone stop-limit or limit-if-touched order with local bid/ask
emulation on the same instrument, whole lots in native units and clean
percentage prices on the bond grid. A limit-if-touched buy triggers when
the ask falls to or below the trigger. A sale triggers when the bid rises
to or above it. The released order still has to meet its limit price.
Check `cache.supports_guarded_bond_tif(client_id, instrument_id, tif)`
before submitting. The T-Bank sandbox bond client accepts DAY, IOC and FOK
for the released limit. Production bond admission currently permits DAY only.
Immediate permissions for shares or currencies do not extend to bonds.
A reducing sale must identify its owned NETTING position. Omit
display quantity, post-only, quote quantity, order lists, execution
algorithms and extra parameters. Calculated settlement routes have separate
admission rules and cannot use this broker route.

The trigger lives in the node. It offers no broker protection during downtime.
A missing release guard, changed account or withdrawn instruction holds the
stop locally. During a Moscow weekend the sandbox guard also holds a FOK
trigger. This guard uses the node clock, and the adapter checks the broker
request time independently. At release, risk checks the transformed limit
with current bond economics.
Trading restrictions, unavailable title or insufficient cash can still
deny it. Inspect the terminal event before considering another order.

### Reconcile cash and executions together

Use `TBankClient::spot_recovery_snapshot` when cash, executions and external
positions must agree within one observation window. Provide one venue and
include every traded listing. The same Python call accepts a sandbox or
production history client. Omit `broker_report_tasks` in the sandbox.
In production, pass saved tasks for exact per-trade fees and indexed bonds.

```python
from nautilus_trader.model import ClientId
from nautilus_trader.model import TraderId

state, status, positions, orders = await client.spot_recovery_snapshot(
    account,
    provider,
    ClientId("TBANK"),
    TraderId("AUDIT-001"),
    max_age_ns=119_000_000_000,
    max_pages=25,
    broker_report_tasks=saved_tasks,
)
if not status.reports_complete:
    missing = set(orders.missing_limit_price).union(orders.missing_time_in_force)
    raise RuntimeError(f"Original order terms unavailable for {len(missing)} orders")
```

The account state includes confirmed cash postings and bond valuations.
The mass status covers executed orders since account opening. Its fill
reports and execution facts represent the same trades. Count each trade
once. If a terminal order lacks its time in force or percentage limit,
the snapshot keeps the executions, omits the incomplete order report
and sets `reports_complete` to false. A discrepancy in confirmed quantities,
payments, commissions or custody fails the entire request.

A stopped node's journal may contain the missing duration or limit.
Pass `journal=journal` in Python with a scoped `TBankOrderJournal`. Rust
callers can pass the path and original production header instrument to
`spot_recovery_snapshot_with_journal`. Use `None` for the sandbox header.
The client locks the journal and checks environment, account and listing,
then compares the original request, venue order, quantity and individual
trades. It also checks previously confirmed opening orders against the
current history. When you supply both a journal and broker reports, each
retained final commission must match the reported RUB amount for that
instrument and trade ID. A different split across fills prevents recovery
even if the total commission on the order agrees. Preserve both records
for investigation. Conflicting terms or unconfirmed submissions also
prevent recovery. Terms missing from both sources remain incomplete.

For a quarantined sandbox execution with a fee discrepancy only, stop
the node and preserve the original journal and final execution fact.
Use `TBankSandboxExecutionConfig::refresh_fee_correction` in Rust or
`await config.refresh_fee_correction(client_id)` on a Python
`TBankSandboxExecutionClientConfig`. Supply the registered execution
client ID. The method checks the terminal order and posted costs twice.
It appends the first verified proof to the journal. Repeating the call
checks fresh evidence against the same proof and preserves its identity.
After a timeout, inspect the journal before retrying. Use
`OrderJournal::read_sandbox_fee_correction` in Rust or
`journal.read_sandbox_fee_correction(client_id)` on a Python
`TBankOrderJournal`. This offline read returns the retained draft or
`None` if no proof was recorded. The caller supplies the local client ID.
The draft does not confirm current broker state.

Python returns a `TBankSandboxFeeCorrection`. Its `changes` entries
contain the trade ID, original commission and proposed commission as
native values. A private stream contradiction or missing final allocation
requires separate reconciliation. Keep the node stopped.

PostgreSQL staging requires a closed order and
the complete position history for that execution. A reconciliation fill
can carry the source report ID. For a position reversal, the opening
fragment must reference the closing event, and both allocations must
reproduce the original quantity and fee.

`DatabaseQueries::stage_execution_fee_correction` stores a proposed
replacement and its predecessors. A repeated request can return a
historical receipt. Use `revalidate_staged_fee_correction` to check it
against current storage. Staging leaves broker balances, live orders
and positions unchanged. Keep trading stopped while reconciliation
remains unresolved.

Early production journals can contain a reconciled opening balance and trades
without the original dividend, tax or transfer IDs. For these journals, pass
both `journal` and `broker_report_tasks`. The client replays operations through
the original observation time on both broker reads. Each replay must reproduce
the account opening date, RUB balance, holdings and individual executions.
When operations truncate timestamps to milliseconds, the order stages
must still confirm the original finer timestamps. The snapshot keeps the
operation timestamps. An operation spanning the cutoff or a previously
unrecorded opening coupon blocks recovery. Previously confirmed income remains
subject to the normal identity checks. If the broker returns different
request IDs for older orders, the snapshot fails with a count of the
conflicts. Matching venue IDs and cash amounts cannot establish that the
client request identities are interchangeable.

During live reconciliation, an unexplained order date change on the same request
and exchange order stops startup with `broker order date changed`. A conflicting
order in a retained opening can produce `baseline broker order identities
changed`. Both diagnostics omit broker IDs and response text. Preserve the
journal and compare the original placement timestamp, exchange order ID and
request ID against broker evidence before retrying. A later response without
a placement timestamp does not clear a previously confirmed date.

For a stopped sandbox journal with terminal orders, use
`TBankClient::compare_sandbox_order_dates` in Rust or await
`TBankHistoryClient.compare_sandbox_order_dates(account, journal)` in Python.
Each retained terminal observation, including a superseded request, is checked
by request ID and exchange ID. Both reads must agree on the decoded observation.
Missing dates or other changes such as fees or fills fail the comparison.
The first two counts are observations checked and dates changed. The third
counts changes within the interval from local cancellation intent through the
first terminal report. The fourth counts changed dates that match the timestamp
of a cancelled operation with the same account, venue ID, instrument UID, side
and quantities. Both subsets can overlap. Cancelled operations never enter
the executed cash ledger. The method leaves the journal unchanged and does
not clear a startup conflict.

### Sandbox bond cancellations

During sandbox class recovery a cancelled DAY bond limit can return the
cancellation posting time in place of its original placement time. Recovery
requires a dated working observation, a local cancellation intent and a
previously confirmed cancellation without fills or fees. The new timestamp
must follow the intent, be within the broker clock bound of the first terminal
receipt and be covered by an earlier terminal read. The request and exchange
lookups must agree. A unique cancelled operation must confirm the new time,
account, order, issue, side and native quantities without trades or commissions.

The journal appends a `SandboxBondCancellation` record with the separate
posting evidence. Reports retain the original placement date. Later recovery
rechecks the posting without appending duplicate evidence. A different posting,
a missing operation or changed execution evidence stops recovery. This handling
does not apply to production, filled orders or superseded replacement requests.
Keep the journal with the updated reader when rolling back a deployment.

Allow for both order lookups and paginated cancellation history when setting
`LiveNode` reconciliation timeouts. Account and execution checks can each
require a full broker read. Measure startup with a representative journal and
leave room for transport latency. The configured freshness bound still applies
to each account observation.

### Compare legacy production requests

When a legacy request ID differs, the reported spot snapshot reads the
exchange order again using the original placement timestamp. Both responses
must agree in full before the snapshot reports a persistent request conflict.
A failed lookup or any change between reads stops recovery, including a return
to the original request ID. Preserve both the journal and the broker reports.

When current listing evidence is unavailable, compare historical keys separately.
Rust provides `TBankClient::compare_legacy_request_ids` with the account, stopped
journal path, original production instrument and timeout in nanoseconds.
Python provides `await client.compare_legacy_request_ids(account, journal)` on
`TBankHistoryClient`. Both return the numbers of legacy orders checked and
changed. The read holds the journal lock and compares broker responses using
execution and placement timestamps. Before counting a changed request, the
client checks supplied tickers and boards, trade IDs, execution times, prices,
commissions and order totals against the journal. Stage lots must add up and
represent the same number of units per lot within each order. RUB bond stages
are checked against aggregate clean cash, while point quotes are checked per
trade. Any discrepancy fails the comparison. These checks cannot authenticate
the current listing, lot size, account cash or positions. Run full recovery
before trading.

For private investigation, downcast the Rust error to
`history_recovery::LegacyRequestConflict` and inspect `venue_order_ids()` and
`orders_checked()`. In Python, the corresponding `RuntimeError` exposes
`conflicting_venue_order_ids` and `orders_checked`. These fields are present
only for the legacy request conflict. The message includes counts only.
Keep exchange IDs private when comparing the affected orders with broker
records. Full recovery and the separate request comparison reject a key
assigned to another historical exchange order. They also reject external
requests that claim a local client order ID, submitted command, cancellation
or queued list command, even when order terms are incomplete.

Collision checks compare RFC variant UUIDs by value, including broker UUIDs
of versions 5 and 7. Other identifiers remain case sensitive. The journal
preserves the original request strings. Even a formatting change on the same
exchange order still appears in the strict request comparison.

This comparison establishes consistency with the old balance. The journal
cannot independently confirm the identities of postings it never recorded.
The read leaves the journal unchanged and does not change live startup checks.

The positions retain closed cycles for `position.replay_closed_cycles()`.
This read does not install state into a running node, change strategy
ownership or permit trading. Keep the node's journal and normal startup
reconciliation for live recovery.

### Prepare a multi-instrument cash rollover

Use `TBankInstrumentUniverse::production_cash_rollover_plan` or
`TBankHistoryClient.production_cash_rollover_plan_json(provider, limits_json)`
before scheduling `archive_production_cash_rollover`. Pass the same page and
time bounds and optional broker report descriptors to both calls. The plan
reads no broker data, waits for no timer and creates no trading policy.
It checks visible terms for the remaining window across the entire provider
inventory. Refresh the provider and repeat the plan if terms expire or
published lot sizes change. Broker reports still require live verification.

The two UTC nanosecond windows are `[start_ns, midnight_ns)` and
`[midnight_ns, end_ns)`. Only explicitly selected instruments appear in
`instruments`. Divide each unit cap by its lot size, rounding down, to obtain
the reported static ceilings. A zero `max_order_lots` means no whole lot fits.
A zero `max_position_lots` may still allow a covered sale. The ceilings omit
cash, price, commissions, reservations and current holdings. Never use them
as order approval. Keep the original unit limits for capture and restoration.

### Check the daily cash floor before starting a node

For a complete version 2 trading archive, call
`ProductionCashHistoryAudit::archived_cash_equity` in Rust or
`audit.archived_cash_equity(opening, limits_json, archive, digest, fees_rub_nanos)`
in Python. Supply a fresh same-day audit, its reconstructed opening, the
original trading limits, the archive bytes and the separately trusted digest.
Include outstanding and proposed fees. The result uses the same floor as
`with_restored_cash_risk` and creates no journal or execution client.
A value at the floor returns `above_floor = false`. An account valuation
does not extend the retained order scope or clear reconciliation errors.

### Inspect archived closes after recovery

Use a position obtained from the running node's cache with retained replay
events. The separate cycles returned by `spot_execution_snapshot` are already
split for inspection and do not contain the parent position's replay log.

```python
position = cache.position(position_id)
if position is None:
    raise RuntimeError("Missing recovered position")

prior = position.replay_closed_cycles()
if cache.position_archive_needs_recovery(position):
    raise RuntimeError("Incomplete position archive")

archived = cache.position_trade_snapshots(position_id)
```

These methods are also available on Rust `Position` and `Cache`. Replay
excludes the current cycle even when it is closed. An empty replay history
cannot verify earlier snapshots. Compare broker executions separately.
Conflicting snapshots raise an error. Preserve the journal and snapshot
blobs for investigation. Never fill gaps by appending copies out of order.

For reported bonds, `Position.from_reported_bond_fill(bond, fill)` starts
a quantity and fee record from a confirmed purchase. Apply subsequent fills
in execution order. Use the dated cash ledger for interest and settlement.
The engine can reconstruct missing unanchored closes from retained fills.
It refuses to replace an incomplete archive protected by journal anchors.
A corrected in-memory archive leaves historical snapshot blobs unchanged.

### Account history checks on 2026-12-29

The CPython 3.14 debug build of Python 2.0.0 used these Git source trees.

| Source path                   | Git tree                                   |
| ----------------------------- | ------------------------------------------ |
| `crates/adapters/russian/src` | `32f96e2ff69456ee9c185f4c489d2638898e9d54` |
| `crates/model/src`            | `4ae27e9b255f89548fd29f157e0f399dcde50cc6` |

| Environment | Executed orders | Fills | Closed cycles | Open cycles |
| ----------- | --------------- | ----- | ------------- | ----------- |
| Production  | 19              | 20    | 4             | 7           |
| Sandbox     | 8               | 8     | 4             | 0           |

Two reads per account matched by instrument, order, trade, side, quantity,
price, commission and time. Every fill appeared in exactly one cycle.
The production cash audit covered 41 operations. The sandbox bond history
included repeated buys and sells with accrued interest.

A separate sandbox account failed reconciliation. Its operation total
differed from available cash by 0.000001 RUB. Keep this discrepancy open.
These checks read existing activity. New submissions, restart with live
orders and coupon receipt require separate evidence.

### Native archive replay checks on 2026-12-29

The follow-up Python debug build used the same adapter sources with
`crates/model/src` at `605b363dc6a52eeaadc644409208f8061505c1d9`,
`crates/common/src` at `5dbafd5c11c901f14ee722d5e0ac869cd2d1256d`
and `crates/execution/src` at `fdb5833b6e23838b80469d2c706b3c044e915bc0`.
A later documentation change in the Python cache binding affected no logic.

Two reads of the sandbox bond account reconstructed eight fills. The cache
held three prior closes and the position held the final closed cycle. All
four commissions by cycle matched across reads. Two production reads
reconstructed 20 fills on 11 distinct instruments, with one cycle each.
Only sandbox supplied evidence of repeated closes on the same listing.
Both checks used in-memory caches and existing broker activity. Neither
exercised a production process restart.

### Production opening inventory on 2026-12-29

Two calls to `TBankHistoryClient.audit_production_cash_day` agreed on opening
RUB cash and seven positions at Moscow midnight. The same 20 fills, two
dividend credits and two tax debits appeared in both reads. Each income and
tax posting matched by operation ID, instrument, time and signed amount.
There were no bond coupon postings. The opening inventory did not establish
a midnight portfolio valuation for the daily loss limit.

### LiveNode shutdown and PostgreSQL restart on 2026-12-29

The 13 derivative restart cases used the `production-node` feature, a fresh
PostgreSQL database per case and simulated broker responses. Three failed
before the shutdown change. Adding an 80 ms delay after each account event
insert reproduced stale balances in eight cases. With the writer
acknowledgement, all 13 passed in each configuration. These checks cover
graceful shutdown. A process kill and a live broker reconnect with working
orders still require separate evidence.

### Live market data on 2026-12-29

Two production data runs used a Python strategy on LiveNode with trading
halted and no execution client. The strategy subscribed to status, depth,
quotes and trades for SBER, SBMX, OFZ 26238, SRH7, CNYRUB_TOM, GLDRUB_TOM
and SR280CM7. Each run received status, depth and quotes for all seven.
Neither run observed a trade on the option.

| Stop timer | Depth callbacks | Quotes | Trades | Book time regressions detected upstream |
| ---------- | --------------- | ------ | ------ | --------------------------------------- |
| 48 seconds | 828             | 834    | 379    | 2                                       |
| 90 seconds | 1,541           | 1,521  | 470    | 6                                       |

The affected depth or quote streams advanced again after all eight
regressions. The second run checked nondecreasing event times per instrument
and stream at the strategy and found 470 distinct instrument and trade ID
pairs. These observations cannot establish that every exchange event arrived.

### Restoring local reservations on 2026-12-29

A Python strategy used T-Bank sandbox quotes and the native local sandbox
execution client. Each run placed a limit buy for 10 SBER shares below the
bid. The process was killed after the database recorded a checkpoint with
the accepted order and its nonzero RUB reservation. The database stayed up.

| Cache      | Startup reconciliation | Locked after restart | Locked after cancel and restart |
| ---------- | ---------------------- | -------------------: | ------------------------------: |
| Redis      | Off                    |         2,654.50 RUB |                        0.00 RUB |
| PostgreSQL | Off                    |         2,654.50 RUB |                        0.00 RUB |
| Redis      | On                     |         2,654.60 RUB |                        0.00 RUB |
| PostgreSQL | On                     |         2,654.70 RUB |                        0.00 RUB |

Each first restart matched the original order identifiers, event IDs, price,
quantity and total, free and locked balances. After cancellation the next
process found one canceled order with five distinct events and the entire
100,000 RUB available. Broker-side order recovery remains unverified.

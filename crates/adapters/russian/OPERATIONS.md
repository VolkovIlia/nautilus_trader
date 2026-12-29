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
own-funds lot limit and broker quote for the target account. For example, a
one-lot SBMX limit of 15.991 RUB can return a principal of 15.99 RUB from
`GetOrderPrice`. An exact principal mismatch blocks the preview. Keep the
strategy's limit intact and investigate the estimate before retrying.

## Upgrade

1. Disable new submissions and automatic supervisor restarts. Record broker
   orders, executions, balances and positions with their observation times.
   Follow the account's approved policy for working orders. They may fill
   during maintenance.
2. Stop the node gracefully. Confirm the writer exited. Take a consistent
   backup of all state and record the last run ID. Keep the backup immutable.
3. Test the candidate against a disposable copy with broker access disabled.
   Follow [offline replay](../../../docs/how_to/configure_live_trading.md#record-and-recover-a-python-live-node).
   Replay writes a child journal. Confirm the replay flag and compare the
   restored state with the expected state at the recorded cutoff.
4. Switch the deployment to the candidate with the original storage paths.
   Keep submissions disabled. Reconcile again against current broker reports,
   including fills, commissions and settlement movements since the cutoff.
   Resolve discrepancies before enabling the strategy and its supervisor.

## Diagnose and recover

| Symptom                                        | Action                                                                                                                                                   |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Journal lock unavailable                       | Identify the owner and check the supervisor. Leave `trading.lock` in place. The OS releases ownership on process exit.                                   |
| Unreadable, misplaced or quarantined run       | Preserve the complete directory and logs. Check permissions, storage health and the instance ID. Keep trading stopped until the history can be verified. |
| Recovery parent changed                        | Ensure a single writer, reconstruct the node from the same directory with state loading enabled and verify the selected parent.                          |
| Journal writer halted or broker call timed out | Treat the broker outcome as unknown. Query orders and fills by retained identifiers before deciding whether any further action is needed.                |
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

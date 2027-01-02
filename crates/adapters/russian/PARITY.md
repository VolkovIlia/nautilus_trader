# MOEX and T-Bank native integration audit

The acceptance unit is one user strategy running through the platform with
different data and execution configurations. A successful broker RPC, a native
type, or a passing replay in isolation establishes only part of that workflow.

The comparisons use the [shared instrument provider](../../common/src/providers.rs),
[Derive provider](../derive/src/providers.rs), [Bybit data](../bybit/src/data.rs),
[Bybit execution](../bybit/src/execution.rs), and the native sandbox matching
client. The target is the lifecycle and behavior of Nautilus components.
Venue-specific products and order semantics require their own broker evidence.

| Component          | Current native path                                                                                                                                                                       | Remaining acceptance work                                                                                                                                                                                |
| ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| InstrumentProvider | [TBankInstrumentProvider](src/provider.rs) implements ordered load, load by ID and full configured refresh using InstrumentStore. Mixed selections cover six MOEX families.               | Detect corporate-action revisions, source dated nominal FX for cross-currency bonds and test refresh across listing changes.                                                                             |
| DataClient         | [TBankDataClientFactory](src/data.rs) publishes and refreshes verified definitions. Bars, L2 snapshots, trades, indices, status and quotes use the native data channel.                   | Extend candle recovery beyond bounded windows and verify additional indices. Extend trade history beyond the recent exchange window. The public trade feed lacks stable venue trade IDs.                 |
| ExecutionClient    | [Cash](src/execution_client.rs) and [class sandbox](src/class_execution.rs) clients support native order, fill and position queries and scoped cancellation. Cash replacement is limited. | Exercise partial fills and command timeouts with multiple open instruments. Complete standard lists, amendments and independent historical reports. Prove simultaneous account recovery across families. |
| BacktestEngine     | [Engine](../../backtest/src/engine/mod.rs) hosts settlement, clearing and mixed strategy routes. Equity replay uses the ordinary simulated exchange.                                      | Make dated instruments selectable through the normal venue setup. Verify partials, matching, clearing, expiry and corrections without caller-managed cash writers.                                       |
| BacktestNode       | [Weekly research](../../../examples/live/russian/weekly_backtest.py), portfolios and L3 futures use native runs. Parquet sessions merge FX fixings with RFUD and ROPD settlements.        | Validate scheduled strategies across research folds and verify settlement revisions against broker postings.                                                                                             |
| RiskEngine         | [Risk engine](../../risk/src/engine/mod.rs) admits native orders. Production cash additionally checks account, strategy, day, size and broker equity.                                     | Unify pre-trade exposure, fees, open-order reserves, margin and portfolio limits. Prove denial after stale terms, disconnect and restart.                                                                |
| Portfolio          | [Portfolio](../../portfolio/src/portfolio.rs) reports equity, PnL and clean and accrued bond values for scheduled and broker accounts.                                                    | Confirm multi-issue broker valuations and coupon attribution. Reconcile cross-currency balances, tax, corporate actions, variation margin and options in one portfolio.                                  |
| Strategy           | [WeeklyCash](../../../examples/live/russian/weekly_strategy.py) uses the same class and frozen signal settings for replay, paper and broker nodes.                                        | Verify broker execution with open orders and positions across restart in each environment.                                                                                                               |
| OrderEmulator      | [Native release checks](src/orders.rs) cover local OCO pairs, [cash brackets](src/bracket.rs), partial OTO recovery, stops and risk denial.                                               | Verify amended bracket exits and broker partial fills for OCO.                      Production contingent orders, OUO and broker-side lists remain unsupported.                                          |
| LiveNode           | Native data and execution factories are registered for Rust and Python. Production requires live mode, risk checks and startup reconciliation.                                            | Verify long-running operation on the candidate build, resubscription, shared persistent state and account recovery under real failure conditions.                                                        |

## Native data configuration

Use the installed Python package in the project environment. In an async
application, resolve the selected listings using a market-data token.

```python
from nautilus_trader.adapters.russian import TBankDataClientConfig
from nautilus_trader.adapters.russian import TBankDataClientFactory
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.live import RoutingConfig
from nautilus_trader.model import InstrumentId

client = TBankHistoryClient("sandbox", token)
provider = await client.moex_instruments(
    [
        ("share", InstrumentId.from_str("SBER-TQBR.MOEX")),
        ("currency", InstrumentId.from_str("KZTRUB_TOM-CETS.MOEX")),
    ],
)
instruments = await provider.load("sandbox", token)
data = TBankDataClientConfig([], "sandbox", token, provider=provider)
builder = builder.add_data_client(
    None,
    TBankDataClientFactory(),
    data,
    routing=RoutingConfig(venues=["MOEX"]),
)
```

Use the same provider to configure an execution client for a sandbox account
whose complete trading inventory is the selected share.

```python
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientConfig

execution = await TBankSandboxExecutionClientConfig.from_provider(
    broker_account,
    token,
    journal_path,
    provider,
    instrument_ids=[InstrumentId.from_str("SBER-TQBR.MOEX")],
    require_exchange_session=True,
)
```

Rust callers use `TBankSandboxExecutionConfig::from_provider` with the same
`TBankInstrumentUniverse`. Omitting IDs selects the entire catalog. Select
shares and funds together, distinct currency or metal wallets together, or a
single bond, or futures and options together. The constructor verifies broker identities in
selection order and retains the selected dated terms. Journal creation and
account reconciliation remain separate. For a restart with local orders,
supply a provider with the original dated publications covering those orders.

For a journal spanning separate provider snapshots, use
`TBankSandboxExecutionConfig::from_providers` in Rust or the Python equivalent.
Each pair selects IDs in caller order. Pass `None` for the whole provider.

```python
execution = await TBankSandboxExecutionClientConfig.from_providers(
    account_id, token, journal_path, [(previous, None), (options, [option_id])]
)
```

Include the original journal instruments even when opening orders only on
the new contracts. The factory checks the combined inventory for duplicate
IDs, broker UIDs and ambiguous position UIDs before broker requests. It
rechecks each listing against its own provider and resolves all terms at a
common time after verification. Configure risk limits on the combined scope.

A new catalog snapshot establishes terms only from its observation time.

To share one inventory between data and execution clients, combine catalog
observations with `TBankInstrumentUniverse::from_catalogs` in Rust or the
following Python factory. Each pair selects instrument IDs in order, with
`None` selecting the entire catalog.

```python
provider = TBankInstrumentProvider.from_catalogs(
    [(retained_catalog, None), (new_listings, [option_id])]
)
```

This offline operation preserves original listing times, FIGIs and all dated
revisions for each selected instrument. It rejects overlapping instruments
and explicit manifests without catalog observations. The combined provider
inherits any broker FX environment restriction from its sources. Sandbox and
production FX observations cannot be combined. Keep the complete inventory
needed for reconciliation and configure order permissions separately.

Save the provider before the first order. Keep the original snapshot with
the journal and native cache. Use a new path for each independent selection.

```python
from pathlib import Path

from nautilus_trader.adapters.russian import TBankInstrumentProvider

path = Path("moex-provider.json")
with path.open("x", encoding="utf-8") as file:
    file.write(provider.snapshot_json())

# In the next process, use the restored provider with the same from_provider call.
provider = TBankInstrumentProvider.from_snapshot_json(path.read_text(encoding="utf-8"))
```

Rust exposes `TBankInstrumentUniverse::snapshot_json` and
`TBankInstrumentUniverse::from_snapshot_json`. The selection retains listing
order, identity checks, dated terms and any broker FX environment restriction.
Restore reads no broker data. The execution factory still verifies current
definitions. A snapshot preserves publication times and expiration dates.
It cannot extend expired FX terms or establish coverage before the first
publication. Use a trusted archive. Its checksum detects accidental changes.
Store credentials separately.

A version 4 snapshot retains the original serialized instrument object for
each newly discovered future or option. Supply only public instrument fields
when building a catalog from your own JSON. The snapshot includes all fields
of each retained object. Selecting instruments with `from_catalogs` preserves
those objects. Live refreshes leave the original publication unchanged.

After an active derivative refresh retires a contract, version 5 snapshots
also retain its board-qualified ID and UID. A later refresh or catalog
combination rejects reuse of either identity, even after an intervening
catalog and a restart. Retired entries are excluded from active mappings.
Keep older snapshots separately for historical replay. Versions 1 through
4 remain readable and contain no record of earlier retirements. Starting
from a new broker catalog also starts a new identity history.

Rust `TBankInstrumentUniverse::derivative_source(id)` and Python
`provider.derivative_source(instrument_id)` return the bytes covered by the
original terms digest. Use them with `from_derivative_archives` in Python
or `TBankSandboxDerivativeRecoveryConfig::from_archives` in Rust. Explicit
manifests, earlier snapshots and non-derivatives return `None`. Keep separate
original sources for those older contracts. Unknown IDs raise an error.

Rust `TBankInstrumentUniverse::derivative_trading_window(id)` and Python
`provider.derivative_trading_window_ns(instrument_id)` expose the first trade,
last trade and expiry captured for a future or option. Python returns a tuple
of Unix nanoseconds. The first boundary is inclusive. Trading ends at the
earlier of the two remaining boundaries. Session status and broker permissions
are separate checks. Non-derivatives and snapshots lacking the last trade
time return `None`. Unknown instrument IDs raise an error.

The provider sets native `FuturesContract.expiration_ns` to the earlier of
the last trading time and broker expiry. When the listing omits the last
trading time, the native contract retains the broker expiry. Confirmed RFUD
loads require both timestamps. The provider keeps the original pair for
reconciliation. Regenerate older catalog definitions from their original
listings before replaying expiration sessions.

For SPBOPT options the series identifier uses the original expiry. The
provider stores the exclusive trading cutoff in `info["moex_last_trade_ns"]`
when present. Rust `InstrumentAny::moex_trading_window` limits entry, matching
and market observations to the earlier boundary. End-stamped bars may close
at that boundary. Status and settlement messages retain the full contract
lifetime. Rebuild historical option definitions that lack the cutoff from
the original broker snapshots.

The native matching timer uses the validated exercise time of a European
RUB premium equity option. In a backtest, open orders are canceled at this
time even without another quote. A position remains pending until the
explicit payoff arrives. The sandbox checks expired MOEX derivatives on
its periodic sweep and retains the engine while cancellation or settlement
is pending. The sweep can lag the trading cutoff by one interval.

The order emulator cancels held orders at the trading cutoff of the
MOEX derivative being traded. Multiple orders can share that timer.
On restart, a held order past this cutoff is canceled before checking
cached trigger prices. If only a separate trigger instrument expires,
release is blocked and the order remains available for cancellation.

At settlement receipt, Portfolio keeps collateral for the open position
until the fill. A post-cutoff acceptance for a reduce-only market order
must close the exact linked position on the same account and issue. Its
initialization and acceptance must both be visible at the settlement
timestamp. An expiration tag or order identifier alone is insufficient.

Stopping the native emulator suspends market triggers and trailing updates.
Starting it again rebuilds held stops and their timers from the cache.
A cancellation received through the order event bus removes the stop
from its trigger instrument and releases its timer when no other order
shares that deadline.

During sandbox restart, all working orders on the account are checked
before the first order enters a matching engine. For MOEX derivatives,
the original order timestamp must belong to both the target and any
derivative trigger issue. A missing definition, a future receipt or a
different issue aborts recovery with the cached orders intact. A held
local stop from an earlier target issue is canceled on reactivation.

Sandbox last-price checkpoints for reusable MOEX derivatives are scoped
to the account, symbol and trading window. Legacy symbol-only checkpoints
are ignored. After the cache retires an expired contract, its sandbox
book can be removed without purging the next issue. A trading halt for
the next issue applies even before its first quote. Open orders, fills
awaiting application and open positions still require resolution first.

Rust `TBankInstrumentUniverse::derivative_underlying_id(id)` and Python
`provider.derivative_underlying_id(id)` resolve the broker's
`basicAssetPositionUid` to a unique selected listing. Missing position
links, self-references and ambiguous boards fail even if a ticker matches.

Use `TBankClient::moex_option_chain` in Rust or the history client in Python
to discover active contracts on one board-qualified listing. The provider
contains the underlying followed by its options in broker order. Supply
`expiration_ns` to restrict the result to one exact UTC expiry.

```python
asset = InstrumentId.from_str("SBER-TQBR.MOEX")
chain = await client.moex_option_chain("share", asset)
legs = [row[0] for row in chain.mappings[1:]]
statuses = await client.batched_trading_status_snapshot(chain, legs)
```

The Python status snapshot uses the same ordered batches as Rust
`TBankClient::trading_status_snapshot`. A missing row yields `None` and grants
no permission. Use `batched_trading_statuses` to require every row.
Receipt times can differ between groups. Check the age of each status
before use. Account permissions and limits require separate checks.

When a catalog contains several boards for one underlying, select an
explicit listing before configuring the data client or replay. Rust
`TBankInstrumentUniverse::select_option_chain` accepts a native ID and
an optional expiry in `UnixNanos`. Python uses the corresponding provider
method. For example, with a combined share and option catalog:

```python
asset = provider.id_by_ticker("SBER", "TQBR")
chain = provider.select_option_chain(asset, expiration_ns=expiry_ns)
legs = [row[0] for row in chain.mappings[1:]]
sources = chain.option_chain_trade_sources(legs)
```

The returned provider contains the specified listing first, followed by
matching options in catalog order. Omit the expiry for all maturities.
Within the requested maturities, ticker and broker position UID must agree
and match the underlying class. A conflicting link or missing trading
window fails the selection. Unrelated symbols with unrelated position UIDs
are excluded. The selection preserves the original observations and dated
terms. It does not check current trading permissions or session status.

Use `await client.refresh_active_derivatives(chain)` to update a saved
chain. The Rust method accepts the same selection by reference. The first
listing must be the underlying and all other entries must be matching
options. The client verifies the underlying again by UID and checks the
active option catalog for every expiry represented in the snapshot.
New strikes follow surviving legs. The original board and dated terms
remain fixed. New expiries require a fresh selection. An empty chain,
a missing active leg or a conflicting identity fails the entire refresh.
Keep the prior provider for journal recovery.

For a dynamic option chain select the underlying equity, currency pair or
deliverable metal alongside the options. Use the ordinary Strategy subscription with a derived series
ID, for example `OptionSeriesId("MOEX", "SBER", "RUB", expiry_ns)` and
`StrikeRange.atm_relative(1, 1)`. The online T-Bank client bootstraps the
initial strike selection with an exchange last price for the verified
underlying. The ticker, strike currency and series must match. Prices must
be positive, on the underlying grid, within the trading window of every selected leg and
at most 30 seconds old. A smaller configured book age limit also applies.
For an active dynamic chain the engine requests another exchange last price
every 15 seconds, including when option quotes are quiet. It pauses slice
publication while awaiting a refresh and resumes after a valid response.
A failed refresh retains the subscriptions and retries on a later timer tick.
Only one reference request per owner and series can be outstanding.
The adapter computes the reference deadline from the exchange event time
and the earliest trading cutoff across all selected legs. The engine
checks it on receipt and before publishing each raw or timed slice.
The age limit is inclusive and the trading cutoff is exclusive. A fresh
option quote cannot extend an expired underlying reference. A missing,
expired or future-dated refresh keeps publication paused until a valid
response arrives. The polling interval does not change either age limit.
Fixed strikes require no underlying trades or reference polling.
Live T-Bank subscriptions require a verified trading window for each
requested leg. For fixed strikes in replay, supply the provider's
`option_chain_trade_sources` entries for every requested leg. If any
selected leg is mapped, a partial mapping rejects the subscription.
The engine checks each premium against its price grid, positive sizes,
clock order and age at receipt and publication. A quote must originate
at or after activation. It leaves the slice at the earlier of the last
trading time and expiry, including during a quiet market. Resubscribe
after refreshing a windowed catalog to include new listings.

The adapter does not publish Greeks.
The manager subscribes to quotes and trading status for selected strikes.
For the optional local delta model see below. When the initial T-Bank
request times out or returns no usable price, the owner keeps polling
without subscribing to strikes. The first valid price activates the chain.
Unsubscribing cancels polling even before that first price. If the first
reference read encounters a full market snapshot queue, the same owner
retries on the regular polling timer. Other synchronous rejections still
require correcting the cause and resubscribing. Select one listing per
underlying position,
for example SBER on TQBR or CNYRUB_TOM on CETS. A slice requires a
two-sided quote from the feed. Currency and metal references require a
price per single deliverable unit. The option contract size and spot lot
do not scale that price. A multi-unit nominal requires separate evidence
of the strike convention and is rejected.

For European upfront-premium options with matching strike, premium and
settlement currencies, both live and replay chains support an explicit
local Black-Scholes delta filter. Pass both annual rates as fractions
in the ordinary subscription parameters. In Rust, use the same keys in
`Params` with `StrikeRange::delta`. The rates below are example inputs.

```python
self.subscribe_option_chain(
    series,
    StrikeRange.delta(0.5, 0.05),
    snapshot_interval_ms=1_000,
    params={"moex_interest_rate": 0.01, "moex_dividend_yield": 0.01},
)
```

Replay requires the provider's underlying trade mappings. Live subscriptions
use the T-Bank reference refresh. Both use a fixed verified catalog and
the standard bounded delta discovery window of ten strikes per side.
The manager reprices fresh two-sided premiums at their midpoint using
the selected underlying reference and the remaining time at publication.
Local per-unit sensitivities and implied volatility appear in the slice
only. Bid and ask implied volatility remain absent. The calculation time
is the local Greeks event time. The quote retains its market timestamp.
These calculations use flat inputs even when the cache contains yield curves.

At least one valid leg at a strike must match the absolute delta band.
The slice may include its priced counterpart. Missing or invalid implied
volatility excludes the affected leg. No matching strikes means no slice.
The adapter supplies no Greeks feed when the model parameters are absent.
The model does not support price-adjusted Greeks, American exercise or
futures-style premiums.

To replay the same ATM subscription in BacktestEngine or BacktestNode,
load the option definitions, their quotes and the underlying TradeTicks.
In Rust and Python, set `DataEngineConfig.option_chain_trade_sources`
from the archived provider for the run. Each entry maps one option ID to
its underlying ID and exclusive last trading time in UNIX nanoseconds.

```python
sources = provider.option_chain_trade_sources(option_ids)
max_age_ns = 8_000_000_000

engine_config = BacktestEngineConfig(
    data_engine=DataEngineConfig(
        option_chain_trade_sources=sources,
        option_chain_trade_interval_ms=15_000,
        option_chain_max_age_ns=max_age_ns,
    ),
)
```

Include every leg in the series and use one verified underlying listing.
The replay catalog is fixed at subscription. A partial mapping or conflicting
underlying prevents activation. The first eligible trade after subscription
sets the initial strike. By default every eligible trade updates the reference.
Set `option_chain_trade_interval_ms` to a positive interval to sample the latest
received trade on the virtual clock, starting one interval after the first trade.
The example uses the online client's 15-second cadence. In Rust the optional
interval takes a `NonZeroU32`. The snapshot interval remains independent.

To reproduce a stricter live age limit, pass the same positive nanosecond
value to `TBankDataClientConfig.max_book_age_ns` in live mode and
`DataEngineConfig.option_chain_max_age_ns` for mapped replay. Both apply
the smaller of the configured age and 30 seconds to the trade and each
option quote. Age starts at exchange event time. The limit is inclusive.
A sampling interval longer than the limit can leave gaps between samples.
Rust uses `NonZeroU64` for the optional limit.

The selected reference must satisfy the exchange tick grid, the intersection
of contract windows and a 30-second age limit. A pending observation cannot
extend the lifetime of the selected reference. Slices pause if it expires.
T-Bank checks the age of each buffered option quote at publication, including
timer snapshots and updates triggered by a different leg. The limit is 30
seconds or a shorter configured `max_book_age_ns`. A fresh reference price
does not extend the lifetime of an option quote. Other data clients retain
their existing behavior unless they opt into a limit.

For mapped series each option quote must also be no more than 30 seconds
old at publication. Both sides need positive size and positive prices on
the contract's tick grid, with the ask at or above the bid. An invalid update
removes that leg from the buffer until a valid quote arrives. Other eligible
legs remain visible. A new underlying trade cannot refresh an old premium.
For windowed and trade-referenced chains, each leg tracks the latest
exchange and receipt times separately. An update that moves either time
backward is ignored, even after an invalid price cleared the leg. A price
correction with the same exchange time and a later receipt remains eligible.
An impossible clock order or a future receipt cannot expire a subscription.
A sampled underlying trade must have been received by the valuation time.
Sampling reproduces the cadence, with differences possible due to network
latency, missing trades and the time of the initial observation. These settings
do not alter archived contracts or enable live polling.

Pass the same provider mapping to the strategy's native calculator. Subscribe
to underlying trades as well as option quotes in live mode. A reference poll
for selecting strikes does not populate the trade cache.

```python
calculator = GreeksCalculator(
    self.cache,
    self.clock,
    option_chain_trade_sources=sources,
    option_chain_max_age_ns=max_age_ns,
)
greeks = calculator.instrument_greeks(
    option_id,
    flat_interest_rate=interest_rate,
    flat_dividend_yield=dividend_yield,
)
```

Rust callers use `GreeksCalculator::from_actor(self).with_option_chain_trade_sources(sources)`.
Apply the same limit with `.with_option_chain_max_age_ns(limit)`.
For mapped contracts the calculator uses the latest underlying trade and the
option midpoint. Both events must be within 30 seconds of valuation, received
by that time and inside the joint trading window. Prices must respect both
tick grids. Missing or invalid observations raise an error even when cached
greeks exist. A previously captured book may still select strikes while being
too old for valuation. Portfolio filters match the exact raw underlying or
the listing symbol including its board. Portfolio greeks include the signed
position quantity and contract multiplier. For example, a single long contract
with a multiplier of 100 contributes 100 times the instrument delta.
This uses the platform's European pricing model and caller-supplied rates.

Pass `cache_greeks=True` to store the calculated sensitivities. In both
Python strategies and Rust actors, read the calculated result with
`self.cache.greeks(option_id)` (Rust takes a reference to the ID).
Use `self.cache.option_greeks(option_id)` for the separate exchange feed.
Either lookup can return `None`. A local calculation leaves the exchange
feed unchanged. For registered MOEX derivatives both lookups check the
event against the active issue and reject events later than receipt.
When valuing a MOEX option at an explicit time, the calculator excludes
later cached greeks and later direct premium and underlying observations.
A previously stored result alone does not establish freshness.

Use `self.cache.price_at_receipt(instrument_id, PriceType.MID, cutoff_ns)`
in a Python strategy or `Cache::price_at_receipt` in Rust to check the latest
insertion against an inclusive receipt cutoff. Both the market event and
its receipt must be visible in order. A registered MOEX derivative also
requires a visible definition and an active contract at the cutoff.
If the latest insertion arrived later, the lookup returns `None`. Replay
the history up to the cutoff to reconstruct an earlier cache state.
Raw quote and trade histories remain available for inspection.

When an option fee model requests the underlying price, the matching engine
checks the MOEX option, its underlying definition and the latest trade, mark
or midpoint against the engine clock. A fallback from exchange greeks must
also be visible and belong to both contracts. At expiry the engine accepts
a delayed underlying observation only after receipt and only if its event
falls between activation and the earlier of the option close and expiration.
It waits for a valid observation if the latest one is outside this window.
An opening from an earlier issue blocks settlement. Physical delivery also
checks existing positions in the underlying on the receiving account.

Use `position.history_visible_at(instrument, cutoff_ns)` in Python or
`Position::history_visible_at` in Rust to check the retained events before
using a position. The cutoff includes receipts at that instant. An earlier
fill, adjustment or void received later invalidates the check even when
the latest fill was already visible. MOEX derivative greeks, option expiry
and physical delivery into an existing MOEX futures position apply this
check. Purged history cannot be reconstructed by this method.

For a MOEX future or a premium equity option settled from a contract close,
the final fill retains the original event in `info["moex_expiration_close"]`.
In Python, read it with `InstrumentClose.from_dict(json.loads(value))`.
Its exchange time and receipt can precede the simulated fill. The position
history check requires a closed position, the matching terminal fill,
the same issue and price, and visibility of both the close and the fill.
A late ordinary fill or a legacy expiration ID alone is insufficient.
The cache assigns each snapshot a distinct ID while the closing fill
retains its original position ID. Rust and Python expose
`snapshot.has_snapshot_id_for(parent_id)` to check that relationship.
It checks the identifier format only. Use `history_visible_at` on the
snapshot itself to check the retained events.

Realized PnL for MOEX futures and options includes completed trading
cycles after a listing is retired. Instrument, account and venue totals
remain unavailable until all contributing position events and retained
snapshot frames have been received. An event dated after its receipt
invalidates that history. Rewinding the simulation clock rechecks the
receipt boundary even when the cached PnL amount has not changed.
The recorded trade series omits unavailable closes until their receipt.
Rust `Portfolio::try_analyzer` and Python `portfolio.statistics()` reject
partial analysis when a contributing MOEX derivative history is unavailable.
Rust `Portfolio::analyzer` logs the error and returns an empty analyzer
with the registered statistics.

The cache binds archived MOEX derivative cycles to their account and
instrument before appending or restoring a frame. Full reload, cache load
and position-only recovery reject unreadable frames, noncanonical frame
indices and gaps in a retained archive before replacing the live maps.
Each new MOEX derivative frame carries its own archive index. The cache
checks the index against the reference before restoring financial data
or trading permissions. A separate per-position checkpoint records the
last index and snapshot ID. Recovery from the backing requires this
checkpoint if any indexed frame survives. A checkpoint without its final
frame also stops recovery. Purging the position from memory retains the
account and instrument binding of its durable archive. Replay must match
the original bytes of each retained frame after a purge. Staging a frame
through `Cache.add` checks its identity and preserves existing bytes,
including frames awaiting their first encoding. Staging does not advance
the checkpoint or publish a position. EventStore still verifies the
anchor hash before restoring the frame.

These writes use the cache's existing best-effort persistence. The checkpoint
is not a durability guarantee or a content hash. Legacy archives without
a checkpoint remain readable. Loss of both a checkpoint and the final
frames requires independent evidence, such as a retained EventStore
anchor or reconciled broker history.

Rust `Cache::snapshot_position_encoded` returns a `CacheSnapshotRef`.
Python `cache.snapshot_position_encoded(position)` returns the corresponding
`(blob_ref, blob)` pair. Keep the opaque reference and original bytes together.
Only pass trusted, independently verified frames to
`cache.restore_snapshot_blob(blob_ref, blob)` in archive order. They can
carry trading permissions and session state. The cache checks identity and
ordering. `cache.position_snapshot_location(blob_ref)` resolves the current
parent and offset. Replaying a retained frame does not append another copy.

For reusable MOEX derivatives, risk and execution check the decision time
against the contract lifetime. At dispatch and simulated venue admission,
the contract must remain active and its definition must already have arrived.
An event time after the definition receipt is invalid. The same receipt
boundary applies to amendments and to the destination and trigger checked
by `cache.can_release_order(order, cutoff_ns=now)`. Cancels remain available.

For resting orders on those contracts, both the observation receipt and the
simulated fill clock must precede expiration. A crossing quote stamped before
expiration but received at expiration cannot fill a limit order or trigger
a stop. Order cancellation and settlement still run. A final observation
may contribute to settlement under the separate expiry price rules.

For an open SPBFUT position in simulation, supply a native Rust or Python
`InstrumentClose` with `ContractExpired` and the confirmed final price.
Stamp the exchange close with `ts_event` and its actual receipt with
`ts_init`. Without it the expired market stays closed with the position
pending. A session close or a remaining book quote cannot settle it.
The matching engine checks the price grid and retained position history
before registering settlement orders. The configured fee model applies
to the exact close price without simulated slippage. Delivery of the same
close again produces no additional fill. This models a price settlement.
Physical delivery and broker cash adjustments require independent evidence.

For quarterly Si contracts following the
[SiZ6 specification](https://www.moex.com/ru/derivatives/futures-on-currency/siz6),
use `IssFuturesHistory::si_expiration_close` or its Python equivalent below.
Check the specification for the particular issuance before selecting this rule.
Obtain the official RUB per USD rate from the
[Bank of Russia](https://www.cbr.ru/currency_base/daily/) and retain its
effective date and actual receipt time. The caller supplies this evidence.
The method checks the rate against the final RFUD publication and requires a
1,000 USD lot, a one RUB quotation step and a unit native multiplier. It
rejects an inconsistent trading window or a different contract issue.
The rate times 1,000 rounds to the nearest integer with halves rounded up.

```python
close = history.si_expiration_close(
    card,
    future,
    usd_rub="83.2852",
    effective="2026-12-18",
    rate_received_ns=rate_received_ns,
    as_of_ns=as_of_ns,
)
engine.add_data([close])
```

The example requires the SiZ6 security card and its December 17 history.
The native contract supplies the precise expiration time. The close is
available only after the history, contract, card and rate have all arrived.
Keep their original receipt times for point-in-time research. An archive
downloaded after expiration cannot establish earlier availability.

Check `BacktestResult.summary` in Rust or Python before comparing runs.
For each MOEX derivative awaiting expiry settlement, the key
`settlement.unresolved.<instrument_id>` identifies the missing input, for
example `missing-future-close` or `missing-underlying-price`. A terminal
settlement error has the value `failed`. These entries survive disposal of
the node's engines. Successful settlement clears the entry. A normal run
ending with pending settlement has canonical outcome `incomplete`. A terminal
settlement error produces `failed`. An active contract with an open position
does not by itself indicate an unresolved expiration.

For MOEX currency conversion, each leg of a windowed rate requires a
currency definition and both prices by the cutoff. Risk checks, collateral,
fees and portfolio valuations enforce the receipt cutoff even without an
age limit. Undated mark rates cannot establish visibility. A recorded close
uses the position's last event time as its cutoff. If the latest quotes
are newer, the cache cannot reconstruct an earlier rate. The unbounded
`get_xrate` lookup retains its existing behavior.

The matching engine checks each simulated MOEX spread leg before
allocating fill prices. Both the instrument and its quote must be visible.
The quote must satisfy the price and size rules. For reusable contract
symbols the quote and execution must fall within the same issue. Cash
and fee conversions use the matching engine clock. These checks cover
simulated spreads and do not establish broker support for routing them.

Risk admission, dispatch and emulated release check the routed account's
MOEX derivative positions at their own clocks. If a position event is
unavailable, the emulator holds the order for another trigger. Risk and
execution deny entry or amendment. Cancellation remains available. Pass
`cutoff_ns` to Python `cache.has_contract_position_conflict` or
`cache.can_release_order` for the same check. In Rust, pass `Some(cutoff)`
to `Cache::has_contract_position_conflict_at` or `Cache::can_release_order_at`.
Omitting the cutoff preserves the original issue check.

For MOEX derivatives, the account manager checks position history before
netting exposures and checks open order events before recalculating initial
margin. It uses the manager clock so a delayed fill can be processed after
receipt even when its exchange timestamp is earlier. An unavailable offset
cannot release held collateral. An open order with an unreceived update
also blocks admission, dispatch and emulated release on its route.
Use `cache.has_contract_order_conflict(instrument_id, cutoff_ns=...)` in
Python or `Cache::has_contract_order_conflict_at` in Rust. This checks
the current outstanding orders against a cutoff. It does not reconstruct
which orders were open at a historical instant.

For open MOEX derivatives, portfolio net exposure and unrealized PnL require
the position history to be visible at the portfolio clock. An explicit
price supplied for a scenario can replace a missing market observation
only when that check passes. The standard market price lookup applies
the receipt cutoff to marks, quotes, trades, bar closes and retained
fallbacks. A visible earlier price may still be stale.

For registered MOEX futures, `instrument_greeks` uses the strategy clock
when you omit `ts_event`. A quote received after the valuation time or
a contract outside its active lifetime cannot supply a price. The same
receipt cutoff applies to requested beta and volatility index prices for
MOEX derivatives. The calculator rejects a position from a different
issue or one containing fills, adjustments or voids unavailable at that
time. Replay the position history up to the valuation time to obtain
the corresponding position.

Before reusing a MOEX derivative symbol, check
`self.cache.has_contract_position_conflict(instrument_id, account_id)`.
Omitting the account checks all accounts. An open position with an opening
fill outside the registered issue or received before its event prevents
native valuation and margin netting for that account. Risk and execution
reject submissions and amendments on the affected route. An unresolved
route checks all accounts. Cancellations remain available. Reconcile
the open position with the broker before resuming. A missing definition
cannot identify a conflict, so a false result alone does not establish
readiness.

Use `self.cache.has_contract_order_conflict(instrument_id, account_id)`
to check working and in-flight orders on a registered derivative. This covers
the interval between dispatch and the first status update. The cache keeps
the account identified at dispatch even when the route changes. An unknown
account blocks every account for the affected issue. Omit the account
to check all accounts. An outstanding order from a previous
issue blocks new submissions and amendments on its route. Cancel and
reconcile it before continuing. A new command timestamp cannot make an
old order eligible. The emulator checks both the traded contract and
the trigger contract before transforming a held stop. Initial margin
cannot be recalculated from orders opened under a previous issue.

For a futures spread derived from put-call parity, register both options,
the reference future and the target future before calling
`calculator.cache_futures_spread(call_id, put_id, reference_id)`.
All four MOEX contracts must be active. A directly quoted target price
is optional. The calculator checks the receipt times of both premiums,
the reference price and any applicable yield curve. Read the implied
price with `calculator.get_cached_futures_spread_price(target_id)`.
A valuation before capture, an expired leg, a missing MOEX definition
or a changed contract lifetime makes the stored spread unavailable.
Recompute the spread with the appropriate contracts after a roll.

A change to the captured final trading time, futures delivery type or underlying
position UID requires a reviewed reference. Existing snapshots without these
fields retain their original publication times. A legacy explicit live pin can
reject a richer new definition. Keep the original snapshot for recovery and
verify the new selection independently before use. The single-contract sandbox
emulator holds a local trigger if its verified contract window is missing or
closed. The submission path rechecks the broker reference.

The venue route lets strategies request MOEX data without naming the client.
When multiple feeds serve MOEX, omit this route on secondary feeds and pass
an explicit `client_id` to select one. The adapter does not claim an implicit
default route.

### Selecting configured listings

`TBankInstrumentUniverse::matching_ids` in Rust and
`TBankInstrumentProvider.matching_ids` in Python search the configured
listings locally. Combine exact, case-sensitive values for `family`,
`class_code`, `ticker`, `exchange`, `uid`, `position_uid`, `isin` and `figi`.
Use `uid` for one listing. A position UID or ISIN can select several boards.
A missing FIGI or ISIN never matches a supplied identifier. The family names are `share`, `fund`,
`currency`, `bond`, `future` and `option`. A ticker may match multiple boards.

```python
filters = {"family": "share", "class_code": "TQBR"}
ids = provider.matching_ids(filters)
shares = await provider.load("sandbox", token, filters=filters)
```

With no explicit IDs, results follow the configured listing order. Rust
`InstrumentProvider::load_all` replaces its store with the verified
selection, including an empty selection. Explicit IDs retain request order.
If any ID is unknown, duplicated or excluded, the entire request fails
before contacting the broker. Rust `load_ids` and `load` update just those
definitions on success.

For current definitions from the connected data client, pass the same
fields in the `params` of `request_instruments` or `request_instrument`.
With a catalog registered, set `force_instrument_update=True` in `params`
to route the request to the client. By default the client returns its
current verified definitions. To fetch new broker references in the same
request, add `"refresh_instruments": True`. This also works with Rust
`RequestInstrument` and `RequestInstruments` parameters.

Pass a list of IDs to `request_instrument` to receive one ordered response.
Every member must belong to the configured selection and match the filters.
For example, to refresh two configured bonds from a strategy, use

```python
self.request_instrument(
    [fixed_bond_id, floating_bond_id],
    params={"force_instrument_update": True, "refresh_instruments": True},
)
```

The client stages the selected definitions, checks them against the live
store and queues the response with the original correlation ID. A failed
verification leaves the previous definitions in place and reports failure.
A venue filter with no matches returns an empty collection without broker
requests. These filters do not apply to historical catalog records.

For example, a strategy using the venue route above can request only currency
pairs in `on_start`. Each matching definition arrives in `on_instrument`.

```python
from nautilus_trader.model import Venue

self.request_instruments(
    venue=Venue("MOEX"),
    params={"family": "currency", "force_instrument_update": True},
)
```

To persist selected definitions, register a writable catalog on the node
and include `"update_catalog": True` in the request parameters. Set
`"catalog_name": "moex"` to target the catalog registered as `moex`.
The standard DataEngine writes the returned definitions. By default it
skips existing instrument IDs. Use `force_instrument_update` to request
a write even when a definition is present.

### Handling request capacity in a strategy

Before dispatch, a full local queue returns a typed `RequestCapacityError`.
The native data engine includes one of three fixed reasons in the terminal
response. Rust strategies can read `failure_reason()` and Python strategies
can read `response.failure_reason` in `on_data_response`.

| Request                                  | Reason after the client failure prefix   |
| ---------------------------------------- | ---------------------------------------- |
| Bars or trades                           | `historical request admission exhausted` |
| Quotes, books or option reference prices | `market request admission exhausted`     |
| Instrument refresh                       | `instrument request admission exhausted` |

For example, the full message for T-Bank bars is
`Data client TBANK request failed: historical request admission exhausted`.
Wait for outstanding requests to complete and use fresh IDs for bounded
retries of rejected reads. For a request split across a catalog and a
client, the response may already include valid catalog rows. Retry only
missing ranges to avoid double counting. A cached instrument definition
remains readable while all broker slots are occupied. A generic failure
does not establish that the request was rejected before dispatch.

### Disconnecting with pending data requests

An accepted asynchronous request keeps its original correlation ID while
waiting for a request slot and during the read. On disconnect or forced
stop, a dropped request emits one `DataRequestFailed` while the data
channel remains open. This applies to bars, trades, current quotes, books,
instrument refresh and option chain reference prices. The data engine can
release the request without recording a completed catalog interval.

An admission error returns synchronously. An already published response
remains final. Reconnecting starts a fresh generation after the previous
tasks drain. Applications can request missing ranges again using fresh
request IDs.

### MOEX ISS history in LiveNode

Use the native ISS data factory for bounded 1, 10 or 60 minute requests.
For example, given an existing node builder, timezone-aware bounds and a
private cache directory, capture an observation and use it offline on Unix.

```python
from nautilus_trader.adapters.russian import MOEX_ISS_CLIENT_ID
from nautilus_trader.adapters.russian import MoexDataClientConfig
from nautilus_trader.adapters.russian import MoexDataClientFactory
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import MoexSecurity
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.model import BarType

security = MoexSecurity("stock", "shares", "TQBR", "SBER")
bars = BarType.from_str("SBER-TQBR.MOEX-1-HOUR-LAST-EXTERNAL")
mapping = RussianBarMapping(bars, 2, 0, "1")
history = await MoexHistoryClient().history(security, mapping, start, end, max_pages=40)
digest = history.publish_to_cache(directory)
config = MoexDataClientConfig([(mapping, security)], cache_directory=directory, offline=True)
builder = builder.add_data_client(None, MoexDataClientFactory(), config)
```

On Unix, the Python `MoexHistoryClient.history` and `bars` methods accept
the same optional `cache_directory` and `offline` keywords as the data client.
Use the exact security, mapping and bounds from the original capture. The
page budget includes the terminal empty page. A cache miss with `offline=True`
fails before any HTTP request. With a cache directory and `offline=False`,
a miss fetches and stores an elapsed range. Rust callers can use
`MoexIssClient::cached_history` and its returned `bars` field.

```python
client = MoexHistoryClient()
cached = await client.history(
    security, mapping, start, end, max_pages=40, cache_directory=directory, offline=True
)
assert cached.to_archive()[0] == digest
```

In a strategy call `self.request_bars(bars, start=start, end=end, client_id=MOEX_ISS_CLIENT_ID)`.
For both ISS and T-Bank, pass `limit=N` to receive up to the latest N closed bars
in chronological order in `on_historical_bars`. The client still needs explicit
bounds and applies the page budget and calendar checks to the full window,
including any segments before a change in lot size. Omit the cache
and offline arguments for direct ISS requests. ISS supplies historical
candles only. Configure instrument definitions and streaming data separately.

For T-Bank, bind the broker UID to the same mapping used by the archive.
On Unix, an online request publishes the full verified interval to the configured
directory even when a strategy requests only the latest bars. Reuse the same
environment, UID, mapping, start and end for offline replay. To seed the cache
from an independently verified archive, use the public history object.

```python
from nautilus_trader.adapters.russian import TBankDataClientConfig
from nautilus_trader.adapters.russian import TBankDataClientFactory

digest = tbank_history.publish_to_cache(directory)
config = TBankDataClientConfig(
    [(tbank_history.mapping, tbank_history.instrument_id)],
    tbank_environment,
    "offline-unused",
    cache_directory=directory,
    offline=True,
)
builder = builder.add_data_client(None, TBankDataClientFactory(), config)
```

For a window with lot or tick changes, pass the same
`TBankInstrumentProvider(manifests, terms_json)` as `provider` in the online
and offline configurations. The client checks the UID, precision, lot and
calendar board against the manifest. Each interval uses the terms visible at
the candle start. An offline node uses the manifest for validation only and
does not refresh or publish current instrument definitions.

`TBankHistoryClient.history` and `dated_history` accept the same
`cache_directory` and `offline` keywords. Use `dated_history` with that
provider to retrieve each segment's terms ID, source digest and candle archive.
The request budget covers all segments. Missing segments, off-grid prices and
terms changes within a candle fail the entire request, including limited reads.

Offline replay also supports fixed mappings without a provider. It rejects
current-only providers, live subscriptions and missing observations.
Archive publication rejects conflicting
observations and pages received before the requested interval closed.
Keep the original digest separately for verification. A cache hit replays a
particular observation and may omit later revisions.

The frozen ISS configuration exposes `instruments`, `timeout_secs`,
`max_pages`, `terms_json`, `volume_units`, `cache_directory`, `offline` and
`calendars`. To reuse the session policies for the same bar types, pass
`calendars=config.calendars` to `TBankDataClientConfig`. Reading either
calendar list returns a copy in configuration order.

For changes in terms, pass `terms_json` and one entry in `volume_units` per
mapping, in order. Use `"native"` for instrument quantities or `"lots"` for
volumes requiring the applicable lot multiplier. Offline mode requires
each dated subrange with its exact mapping to be cached in advance.
Use `await MoexHistoryClient().dated_history(security, mapping, start, end, terms_json=terms_json, volume_unit="lots", max_pages=40, cache_directory=directory)`
to populate the same cache and inspect each segment's terms ID, source
SHA-256 and retained observation. The page budget covers all segments.

`IssHistory` in Rust and `MoexCandleHistory` in Python support `to_archive`
and `from_archive` with a separately trusted digest, security, mapping and
bounds. A conflicting observation cannot replace the original cache entry.
ISS reports the inclusive last second. The decoder converts it once to the
exclusive close in `ts_event`. Observed replay preserves the page receipt
in `ts_init`, even when downloaded after the request interval. Only explicit
`replay(assumed_delay_ns=...)` models availability relative to the close.

### Selecting session closes from a catalog

A bar closing at midnight may arrive after midnight. To study closes in
`(start_ns, end_ns]` that were available at a decision, use the native
Parquet catalog with three independent inclusive bounds in UTC nanoseconds.
The first two select exchange events. The third limits the receipt time.

```python
bars = catalog.query_bars_by_event(
    bar_type,
    start_ns + 1,
    end_ns,
    received_through=decision_ns,
)
```

The Rust equivalent takes `BarType` and three `UnixNanos` values.

```rust
let bars = catalog.query_bars_by_event(bar_type, first_close, last_close, decision)?;
```

Both preserve receipt order, including late arrivals. For a strict cutoff
before a decision use the preceding nanosecond. The query leaves source
timestamps unchanged. Use the actual exchange calendar when a trading
session spans more than one civil day.

### Historical bars and trades in Parquet

Register a writable `DataCatalogConfig` on the node. In a strategy, use the
same request parameters for T-Bank bars, T-Bank exchange trades and MOEX ISS
bars. Rust clients accept the same keys in `RequestBars.params` and
`RequestTrades.params`.

```python
params = {
    "assumed_delay_ns": 1_000_000_000,
    "update_catalog": True,
    "catalog_name": "moex",
}
self.request_bars(bar_type, start=start, end=end, params=params)
self.request_trades(instrument_id, start=start, end=end, params=params)
```

With an explicit delay, the inclusive UTC bounds select availability times
(`ts_init = ts_event + assumed_delay_ns`). The client requests the underlying
exchange interval, including the opening of a bar available exactly at the
lower bound. Calendars and dated instrument terms apply at source time.
Use zero for availability at the event itself. The delay models a research
assumption. The source archive keeps its original receipt times.

Without a delay, the ordinary broker request retains observed timestamps.
The client rejects catalog writes in this mode because receipt times can
fall outside the requested historical window. Write-back also requires an
unlimited request. A limited bar or trade response completes the strategy
request without certifying coverage of the entire interval. DataEngine
owns catalog coverage and persistence. An explicit client ID must match
the selected provider before it can read history.

When a tick or lot revision changes precision within a write, the adapter
first checks the dated grid and converts lots at each event. It then uses
the highest price and size precision in that batch for each instrument.
This preserves the exact values under a single Parquet schema.

Use a separate catalog directory per delay and source. Catalog coverage is
keyed by data type and identifier, so changing a request parameter alone
cannot invalidate existing coverage. For offline replay, register the
populated catalog as read-only and omit `update_catalog`. A fully covered
interval works without a broker connection.

A single request can produce several client requests when each instrument has
a different coverage gap. The data client admits historical bars and trades
while it has fewer than 64 outstanding request tasks. Up to four requests run
at once across history, quotes, books, reference prices and instrument refreshes.
Current observations require an immediately available slot. Disconnecting
cancels history waiting for a slot.

For recent trades, configure `cache_directory` on the T-Bank data client
when recording and retain it for offline use. The Parquet catalog extends
adjacent coverage for an empty response, but an isolated empty interval
has no file to extend. With `offline=True`, the client can recover those
minutes from the original cache. A missing minute fails the request.

### T-Bank account inventory

Use `client.open_accounts().await?` on `TBankClient` in Rust or
`await client.open_accounts()` on `TBankHistoryClient` in Python to
discover open accounts in the configured environment. The result preserves
broker order. Rust returns `(AccountId, AccountAccess)` pairs. Each Python
`TBankAccountAccess` exposes the broker ID,
environment-specific Nautilus account ID, full or read-only access, opening
time when reported and the request window in nanoseconds. Choose an account
by its explicit broker ID. Discovery never selects an account, opens an
order journal or authorizes trading. Broker access and the strategy's
production risk profile are separate checks.

```python
accounts = await client.open_accounts()
selected = next(row for row in accounts if row.broker_account == configured_id)
provider = await client.moex_account_instruments(selected.broker_account, instruments)
```

Both environments require explicit lists in live position, portfolio, order,
stop and withdrawal responses, including empty lists. Positions must report
the limit loading flag. Optional portfolio valuations cannot replace
position lists. Missing, duplicated or unexpected top-level
fields prevent reconciliation. An operations page must include its items,
continuation flag and cursor. Only a terminal page with an empty cursor
completes the interval. A missing or repeated continuation cursor fails
the entire read. These checks apply before account evidence can authorize
a new order or confirm the absence of reservations.

During derivative recovery, each active list must agree with durable
request and venue identities, cumulative fills and known trades. The
list alone cannot acknowledge an order. Sandbox recovery reads at most
two individual order states concurrently and records them in request
order. Within each margin check, purchases of the same future share one
reference margin. Each remaining order still requires its own quantity
and price when checking a price-specific broker block.

### Active derivative order reports

Use `TBankClient::active_derivative_order_reports` in Rust or the same
method on `TBankHistoryClient` in Python. The account may have active
DAY limits on the configured futures and options. The method reads the
ordinary order inventory twice and checks individual states by venue ID.
It requires stable broker request and venue identifiers, exact native
prices, quantities and order dates. With no journal, each individual
state must confirm DAY explicitly. A missing time in force or an
unconfigured order fails the whole snapshot. Stops are outside this query.

With the node stopped, supply the matching order journal to recover the
original native client IDs and instructions. The pending set must match
the entire active inventory. A broker instruction that contradicts the
journal still fails. The sandbox omitted time in force on both REST reads
for two simultaneous futures purchases.

If a DAY submission lost its first acknowledgement or a journaled order
has a partial fill, both order lists and two individual states must agree.
Even a status query requires a complete execution history from the individual
states. Each trade reported by either list, the journal or a private stream
must match that history. A private stream can start after the first trade.

The reader can associate a private event with a missing acknowledgement
for the duration of this query. It checks the original request, venue
order, listing, side, quantities, trade identities, prices and times.
Unrelated private events and unresolved replacements block the snapshot.
The journal remains unchanged. Only execution client reconciliation can
advance the durable order state.

```python
journal = TBankOrderJournal(journal_path, account)
reports = await client.active_derivative_order_reports(provider, account, journal=journal)
```

The client returns native order status reports, including partial
quantities, without creating fills or local order intents. The production
derivative observer also supports individual queries and open-only
snapshots of unfilled orders after startup. The periodic account refresh
can send newly verified acceptances and confirmed unfilled cancellations
through the standard execution report channel. The engine applies its
external order filters and strategy claims. An unchanged acceptance
already in the cache produces no additional order event.

### Active execution evidence

Use `TBankClient::active_derivative_execution_snapshot` in Rust or the
same method on `TBankHistoryClient` in Python to read statuses and trades
in one observation window. With the node stopped, the optional journal
provides the same identity and DAY checks as the status query.

```python
orders, facts = await client.active_derivative_execution_snapshot(
    provider,
    account,
    journal=journal,
)
```

For each partial order both individual states must contain the complete
set of trades. A list can omit trades. Every listed trade must agree
with the states. The client checks execution times, limit prices, ticks,
lot conversion and trade identities before returning native
`ExecutionFillFact` values. Commission stays unknown, including when a
broker aggregate is available. The read leaves the journal unchanged.
It does not settle trades or publish them to the live engine. A sparse
partial state still supports a status-only query when independently
verifiable.

### Live derivative order queries

A live batch query with `open_only=False` combines verified opening
orders with current DAY reports. The shared LiveNode time filter applies
inclusive bounds to closed orders and retains working orders even outside
the window. The instrument filter applies to both groups. If opening
orders are selected while purchases are working, the observer requires
the retained acceptances and checks the full account reserve before
returning the requested subset. A targeted historical query returns
only the requested order. The standalone opening queries still require
a quiet account for broker refresh.

If REST later omits DAY, the live observer can reuse a previously
reconciled native limit with
the same account, trader, identifiers, acceptance time, side, price
and quantity. Only an unchanged pair of reconciliation events
(initialization and acceptance) qualifies. The client checks the cache
again after the broker reads. A local intent or a contradictory broker
instruction cannot confirm DAY.

A strategy can use the standard `QueryOrder` command for a working
reconciled DAY limit. The observer verifies the strategy, execution
client, account and current venue mapping, then requests a fresh read
on the lifecycle timer. Identical probes before dispatch share one
response. A probe received during a broker read waits for the following
read. An unchanged acceptance is reported only when requested. A
confirmed cancellation still produces one report. Closed orders remain
available through historical status queries.

For a working DAY with zero executed lots, order lists, individual states
and acknowledgements can omit settlement details. If supplied, trade
stages must be empty and the executed amount, execution commission and
service commission must each be zero in RUB. A nonzero initial commission
estimate or total order amount does not establish a trade. Conflicting
details block the report and cannot advance a sandbox order journal.

When a reconciled DAY limit disappears from both active lists, the
observer requires two matching confirmations of cancellation by exchange
ID and order date. Both states must match the original acceptance, show
zero executed lots, amount and commissions, and include an empty list of
trade stages. The initial commission estimate may remain nonzero. An
open-only query omits a confirmed cancellation. Targeted and historical queries can also
return the cancellation after the engine closes the order. The original
reconciled initialization, acceptance and cancellation must be present
in the native cache with the same account, execution client and venue ID.
The observer repeats both broker state checks before returning the
report. The original cancellation observation time determines the history
window, even after restart. The new read updates only the report creation
time. These closed orders contribute no collateral and do not generate
another cancellation event. An ambiguous
disappearance fails the query. A partial external fill requires separate
reconciliation before the live engine can consume a report.

After a disconnect, startup can recover DAY cancellations when every
open native order has its original reconciled acceptance, venue mapping
and execution client. The observer checks all cancellations on
connection and reads them again during retained execution recovery.
The engine applies each terminal event before verifying the wallet
and mass status. Missing client attribution or an incomplete batch
blocks recovery.

### Retained derivative purchases

The production observer can restart and refresh the wallet with working
DAY purchases when the original native cache covers every order. The
client rechecks the complete unfilled order set before and after the
account reads. At startup and during each refresh, every open order must
be a standalone native DAY acceptance owned by the execution client.
The client and venue IDs must point to each other in the cache. An old
venue alias after replacement cannot establish an acceptance or a
cancellation. UUID spelling variants count as the same request.
The client prices each order separately, including repeated
purchases of one contract. Order margin, option premiums and estimated
commissions must sum exactly to the order block. The independent
withdrawal limits must confirm the total and the separate guarantee on
held futures. When margin attributes are available, the additional
margin for orders must equal the futures component alone.

On restart, confirmed unfilled cancellations may coexist with working
purchases. Both broker reads must identify the same surviving requests,
even when two orders share a contract and price. Only those requests
contribute to collateral. During live operation the observer sends
cancellations to the engine first and schedules a wallet refresh on
the next poll.

This path accepts unblocked long positions with unchanged history.
It rejects partial fills, working sales, stops and unsupported margin
offsets. A first connection without retained acceptances still requires
a quiet account. Standalone account snapshots and order previews keep
their existing restrictions. Observation grants no trading or
cancellation permission.

### MOEX ISS reads

The ISS client retries a first interrupted GET, timeout or HTTP 500, 502
or 504 once at the same URL and page offset. The initial delay is two
seconds. HTTP 429 and 503 defer all reads sharing the client, including
later board refreshes by cloned T-Bank data clients. These statuses
allow up to three retries in total, counting any earlier retry. A server
delay above 60 seconds ends the current operation. Existing publication
deadlines and FX expiry checks still apply.

Only complete HTTP 200 responses without a Content-Range header can
enter board or candle decoding. A failed page never contributes bars,
offsets or evidence to a returned history. Broker commands use a separate
transport.

### T-Bank REST retries

T-Bank JSON RPC decoding requires HTTP 200 without a Content-Range header.
A partial success fails even when the body parses as valid JSON. It never
triggers an automatic replay.

An initial HTTP 500, 502 or 504 on a recognized read permits one retry.
The default delay is two seconds. A longer broker delay applies up to
60 seconds. Beyond that limit the read returns the error. This wait is
local to the request. HTTP 429 and 503 still apply shared backpressure.
The caller's observation and command deadlines continue to apply.

Lot capacity and order price requests also allow one retry after a transport
interruption or timeout. Valid responses with zero available lots remain
binding. The client never automatically resends a trading command, payment
or report generation request. For ambiguous trading outcomes, recover the
original request using its journal identity.

### Comparing TQBR daily totals

Use `MoexIssClient::share_history` or `MoexHistoryClient.share_history`
for a complete session 3 page covering at most 31 prior Moscow dates.
Call `share_archive` to retain the response and its receipt time. Preserve
the digest separately. The example assumes a complete set of native
external LAST bars in shares and a session start from the exchange calendar.

```python
from nautilus_trader.adapters.russian import MoexHistoryClient, MoexShareHistory

client = MoexHistoryClient()
digest, raw = await client.share_archive("SBER", start, end)
page = MoexShareHistory.from_archive(raw, digest, "SBER", start, end)
matches = page.matches_bars(trade_date, first_date, bars, as_of_ns=cutoff)
```

The check uses Moscow dates including the first day of the selected
session. Weekend prints may contribute to a later trading date. Supply
the published schedule for that period when deciding which bars to select.
The cutoff must include both the daily receipt and all bar receipts.
A match verifies aggregate open, high, low, traded close and volume.
It cannot establish tick completeness, individual execution prices or
turnover from OHLCV alone. `TRADEDATE` and `TRADE_SESSION_DATE` remain
separate. No broker listing or execution authority is inferred.

### Historical candles and receipt times

T-Bank history, live closed bars and gap recovery share the same intraday
intervals. Use external LAST bars of 1, 2, 3, 5, 10, 15 or 30 minutes or
1, 2 or 4 hours. A transport interruption or timeout on an initial
`GetCandles` request permits one retry of that page after two seconds.
If a live gap repair still encounters a transport interruption or timeout,
it waits four seconds and reads the affected page again under the same HTTP
retry policy. All pages and close confirmations in the gap share one such
extra read. Completed pages and pending confirmation checks are preserved.
HTTP status errors and malformed responses cannot trigger this extra read.

History, archive replay and gap repair reject explicit dealer, unspecified
and unknown candle sources. Legacy MOEX responses without source metadata
remain readable. DFA history always requires an explicit exchange source.

A closed candle can arrive on the exchange stream before `GetCandles`
confirms it. For a fully elapsed provisional candle the client retries
the same read after 2, 4 and 8 seconds, stopping on confirmation. The
same retry budget covers a missing trailing interval during the first
14 seconds after a possible close. This grace period is a client policy.
The broker can still publish data later. The request budget counts
logical pages, excluding retries.

An explicitly provisional close must be confirmed. Any disappearance
of that close or change to a confirmed candle fails the page. The client
retains the final page and its actual receipt time. This check also applies
to recovery and catalog requests. A partial candle outside the requested
window does not trigger a retry.

Portable archives preserve provisional observations for inspection.
The history cache rejects pages containing unconfirmed elapsed candles
on publication and lookup, including older index entries. A missing row
has no provisional marker. Empty intervals remain valid after the grace
period. Use the calendar to check for missing trading slots.

`TBankHistoryClient.bars` reads a single window of up to 12 hours.
`bars_range` and `history` plan the entire interval before the first
request. For fixed mappings, one-hour bars use up to 30 days per page
(720 full periods). Other intervals, dated history and stream repairs keep
the 12-hour cap. See the [broker interval limits](https://developer.tbank.ru/invest/services/quotes/faq_marketdata).
The caller sets `max_requests` between 1 and 1,000. The client
aligns internal boundaries to UTC candle starts, excludes partial candles
and rejects duplicate or out-of-order bars. A successful response can
include empty sessions. Validate coverage against the trading calendar.

Use a fixed mapping only for a period with independently verified terms.
The volume multiplier converts broker lots to native units. For example,
given the broker UID, native equity and timezone-aware request bounds,
the following code retains the original observations.

```python
from nautilus_trader.adapters.russian import RussianBarMapping
from nautilus_trader.adapters.russian import TBankCandleHistory
from nautilus_trader.model import BarType

mapping = RussianBarMapping(
    BarType.from_str(f"{equity.id}-1-HOUR-LAST-EXTERNAL"),
    equity.price_precision,
    equity.size_precision,
    str(equity.lot_size),
)
history = await client.history(uid, mapping, start, end, max_requests=32)
digest, payload = history.to_archive()
observed = history.replay()
```

Store the SHA-256 in a trusted record separate from the archive.
`TBHIST01` retains the 12-hour page layout. Hourly requests with longer
pages use `TBHIST02`. Both versions bind the request identity to the original
responses. Old archives retain their exact bytes and receipt times.
Cache hits count the original pages against the budget, even when a fresh
download would use fewer requests.
`history.receipts` lists the receipt time in nanoseconds and response digest
for each page. The archive can be verified without a network connection.

```python
restored = TBankCandleHistory.from_archive(
    payload,
    digest,
    environment="sandbox",
    instrument_id=uid,
    mapping=mapping,
    start=start,
    end=end,
)
catalog.write_bars(restored.replay(assumed_delay_ns=1_000_000_000))
```

Observed bars retain the actual response time in `ts_init`. For a simulated
backtest, the example explicitly assumes availability one second after the
exclusive close in `ts_event`. Write the two series to separate catalogs.
In Rust, `CandleHistory::replay_with_availability` accepts
`ReplayAvailability::Observed` or `ReplayAvailability::AssumedDelayNs`.
The original receipt clocks are checked before applying a simulated delay.

For a changing grid, construct `TBankInstrumentProvider` from manifests and
dated terms. Call `await client.dated_history(provider, bar_type, start, end,
max_requests=32)`. Each result contains the terms ID, publication SHA-256
and a `TBankCandleHistory` for one window. Retain the publication and its
identity alongside the archive. The archive alone only binds the conversion
grid. Current listing snapshots cannot establish historical lot sizes.

### Broker identity discovery

Use `await client.moex_catalog("Shares")` to enumerate the MOEX rows of
a broker catalog before selecting instruments. Each Python tuple contains
the native ID, broker UID, optional FIGI, ticker and class code in that order.
The other accepted catalog methods are `Etfs`, `Currencies`, `Bonds`,
`Futures`, `Options`, `StructuredNotes`, `Dfas` and `Indicatives`. Rust
`TBankClient::moex_catalog` takes an `InstrumentKind` and returns the
optional native ID paired with the original `CatalogIdentity`.
Shares, bonds, funds, currencies (including metals), futures and options
require at least one MOEX row even when the broker returns HTTP 200.
Structured notes, digital assets and indicatives may have no MOEX rows.

For subsequent reads use `await client.moex_catalog("Shares", previous=rows)`
or Rust `client.refresh_moex_catalog(InstrumentKind::Shares, &rows).await`.
Pass the rows from the same broker method and environment. The check applies
to all nine methods. Each prior UID must retain its native ID, FIGI, ticker
and board, including inactive listings and boardless indicatives. New rows
are welcome and results follow current broker order. A broker delisting
requires an explicit review before replacing the baseline. An empty baseline
checks only the new response. Neither read can identify listings missing
from both responses or validate their economics.

For a current derivatives provider use
`await client.moex_active_derivatives("Futures")` or
`await client.moex_active_derivatives("Options")`. The Rust method accepts
`InstrumentKind::Futures` or `InstrumentKind::Options`. Each call takes a
single catalog snapshot. The full catalog and active selection share UID
and board checks. An inactive contract cannot reuse a MOEX instrument ID,
and a UID must be unique across venues. Each MOEX UID must be valid for
broker lookup, including in a previous catalog. A malformed API flag on
a MOEX derivative fails discovery. An omitted flag grants no access.
The selection includes API-enabled MOEX listings from
`firstTradeDate` up to but excluding the earlier of `lastTradeDate` and
`expirationDate`. An empty selection or invalid active contract fails the
request. The provider does not establish session status or account access.
Derivative capability reports include `within_derivative_lifetime` at
receipt separately from the broker API flag and the trading session.
The execution client checks the refreshed contract window before submitting
or replacing a derivative order. Cancellation and historical recovery
remain available outside that window.

Use Rust `TBankClient::refresh_active_derivatives` or Python
`await client.refresh_active_derivatives(previous)` with a catalog of futures,
options or both. This fetches every active listing for each represented family,
even when the previous selection was a subset. Surviving contracts keep their
order, original observations and dated terms. New contracts follow them.
A missing or disabled contract before its cutoff, a changed identity or a
different monetary tick rejects the entire refresh. Keep the previous snapshot
for journal recovery after contracts leave the active selection. This check
cannot detect contracts omitted from both observations or establish permission
to trade.

For structured notes use `await client.structured_notes()` and
`await client.structured_note_by_uid(uid)` in Python or the corresponding
Rust methods on `TBankClient`. Replay the original response with
`TBankStructuredNote.from_catalog_json(raw)` or Rust
`catalog::structured::StructuredNote::from_catalog`. Keep the UID for each
listing. Multiple listings may share an ISIN or position UID. An exchange
label such as `MOEX_STCKS` does not override `REAL_EXCHANGE_OTC`.

Python returns decimal strings, UTC nanoseconds, underlying tuples
`(uid, kind, initial_price)` and yield tuples `(kind, value)` in broker order.
Zero nominal, tick or initial fixing values are unavailable for calculation
and appear as `None`. A zero safety barrier remains zero. Observation rules,
coupon terms and annual yield components describe the issue. They do not
establish a current valuation, future payment or account permission.
See the [T-Bank instrument fields](https://developer.tbank.ru/invest/services/instruments/methods#structurednote).

Use `await client.structured_note_prices(notes, "last")` or `"close"`
for observations in selection order. Rust accepts `NotePriceSource::Last`
or `NotePriceSource::Close`. The client checks every UID, FIGI, ticker and
board, batches up to 16 listings per request and records each batch's
receipt time. A missing row fails the request. An explicit row without a
quotation or time has `reported_price=None`. Replay an original response
with `TBankStructuredNotePrice.from_response_json(notes, source, raw, received_at_ns)`
or `StructuredNotePrice::from_response` and the matching retained terms.

The raw quotation can be years old or dated after maturity. At decision
time use `row.last_price(at_ns, max_age_ns)` for a native price and both
timestamps or `row.session_close(at_ns, max_age_ns)` for an `InstrumentClose`.
These require an observed price on the published tick grid, placement at
or before the event, receipt by the decision and a decision strictly before
maturity. Age runs from the original event. The local identifier
`<uid>.TBANK_NOTE` keeps these data separate from MOEX. No quotation is
automatically posted to the portfolio or converted to a cash valuation.

Use `row.valuation_nanos(terms_json, quantity, at_ns, max_age_ns)` or Rust
`StructuredNotePrice::valuation` for the currency and exact value of a signed
number of individual notes. Supply independently authenticated dated terms
for the UID-based instrument. A currency-per-unit quotation values each note
directly. A clean percentage requires the same positive nominal and currency
as the listing. The version visible at the price event must still cover every
instant through the decision, including any intervening revisions known then.
The valuation excludes accrued interest, conditional income, fees and FX.

Only for a confirmed clean-percent debt issue, use
`row.bond_mark(terms_json, quote_json, at_ns, max_age_ns)` or Rust
`StructuredNotePrice::bond_mark` with an independently authenticated
`PublishedBondQuote` for the decision time. Its clean price must equal the
observed price, with matching terms through settlement. The resulting native
`Bond` supports standard observation and exact consideration with the supplied
accrual. This does not infer a redemption amount, model contingent cash flows
or authorize trading. Do not select a quotation basis from the price level.

For full broker reference data use Rust `TBankClient::instrument_catalog` or
Python `json.loads(await client.instrument_catalog_json("StructuredNotes"))`.
These return the broker response including rows outside MOEX. The same
methods accept the digital financial asset catalog (`Dfas`) and indicative
catalog (`Indicatives`). Preserve the original venue and broker identity.
An OTC instrument or a row without an exchange is not a MOEX listing.

Rows retain broker order, including inactive instruments. A MOEX indicative
without a board retains its UID and has no native ID. Catalog discovery
does not establish eligibility for streaming, valuation or execution.
The provider verifies the selected definitions independently. For a single
qualified symbol in a family, mixed discovery uses the corresponding
ticker and board lookup. It checks the returned family, ticker, board and
venue before loading the definition. This also applies to groups of
up to sixteen qualified shares (including the default weekly catalog),
eight bonds or eight options per family. For funds, currencies and
futures, the provider also looks up a single ticker on up to eight boards
directly. For example, selecting both `SBMX-TQBR.MOEX` and `SBMX-TQTF.MOEX`
requests two separate fund definitions. Each retains its own trading flags.
`moex_shares` follows the same selection policy and returns native equities
in request order. Each direct lookup observes the broker independently.
The provider is returned only after all selected definitions pass validation.
If a catalog read fails repeatedly at the transport layer, the provider
can resolve the affected family by ticker and board. This recovery applies
to explicit selections of up to 120 instruments in total, with every symbol
in the affected family board-qualified. It uses the shared reference rate
limiter. An HTTP error, malformed catalog, missing listing or identity
conflict fails discovery. Full catalog calls never return partial results.

When direct recovery is unavailable, two consecutive transport failures
or timeouts on a catalog request permit one fresh download after four
seconds. The new download uses the same rate limiter and HTTP retry policy.
The caller's deadline still applies. HTTP errors and decoding failures
do not trigger a fresh download.

Larger groups share a catalog request. Bond FX discovery always uses direct
bond lookups. A failed full catalog download cannot establish complete
coverage from a subset of direct lookups.

When an upstream position or operation supplies an instrument UID, use
`TBankHistoryClient.moex_instruments_by_uid(uids)` in Python or
`TBankClient::moex_instruments_by_uid(&uids, None)` in Rust. This accepts
instrument UIDs in order. Position UIDs can span trading boards and cannot
replace instrument UIDs. The client checks each
[GetInstrumentBy](https://developer.tbank.ru/invest/api/instruments-service-get-instrument-by)
response against a separately loaded typed listing, including board, UID,
position UID, FIGI, currency and lot size. For foreign bond FX supply
`broker_fx_account` and `max_fx_age_ns` in Python or `Some((account, age_ns))`
in Rust. The FX observation budget starts after the UID lookups.

For a known portfolio on a connection that cannot receive a large catalog,
use `TBankClient::with_direct_lookups` in Rust or the Python equivalent.
This applies to every family in `moex_instruments` and to `moex_shares`,
including groups above the automatic thresholds. The client checks the
entire selection for duplicate IDs, MOEX venue and valid ticker and board
syntax before the first lookup. Each request shares the original client's
reference rate limiter. Allow time for individual requests and a separate
provider refresh at data client startup. Existing FX freshness limits apply.

```python
direct = client.with_direct_lookups()
provider = await direct.moex_instruments(selections)
config = TBankDataClientConfig([], "sandbox", token, provider=provider)
```

This mode requires known symbols. Full catalog calls such as `moex_catalog`
still require a complete response to discover new or inactive listings.

For discovery from the ISS stock shares market, request an explicit board,
security type codes and status codes. For example, this selection uses
TQBR codes `1` and `2` with status `A`. Keep the codes specific to the
market and the required coverage.

```python
iss = MoexHistoryClient()
board = await iss.share_board("TQBR", ["1", "2"], ["A"])
provider, equities = await client.moex_board_shares(board)
config = TBankDataClientConfig([], "sandbox", token, provider=provider)
```

The same operations in Rust are `MoexIssClient::share_board` and
`TBankClient::moex_board_shares`. Each selected row must match a broker
share on native ID, ISIN, lot and price step. A missing or conflicting
row fails the entire request. The provider preserves exchange order.
The discovery performs one paced lookup per listing and the data client
refreshes the definitions on connection. Budget startup time accordingly.

`board.listings` exposes the selected rows, `board.received_ns` the local
receipt time and `board.source_sha256` the digest of the ISS response.
For trusted retained responses use `MoexShareBoard.from_response` with
the original receipt time and columns `SECID,BOARDID,ISIN,SECTYPE,LOTSIZE,MINSTEP,STATUS`
in that order. The digest covers all rows before filtering. This is a
current reference snapshot. It grants no trading authority and does not
establish historical terms or coverage of other boards.

```python
sber = provider.id_by_ticker("SBER", board="TQBR")
isin = provider.isin(sber)
if isin is not None:
    assert provider.id_by_isin(isin, board="TQBR") == sber
position_uid = provider.position_uid(sber)
assert provider.id_by_position_uid(position_uid, board="TQBR") == sber
figi = provider.figi(sber)
if figi is not None:
    assert provider.id_by_figi(figi, board="TQBR") == sber
assert provider.id_by_uid(provider.mappings[0][1]) == sber
```

Lookups are exact and scoped to the selection. A board can disambiguate
tickers, FIGIs, ISINs and broker position UIDs. Two different tickers can
still share an ISIN and position UID on the same board. In that case the
lookup raises an error. Use `id_by_uid` with the broker instrument UID to
select the exact listing. Rust exposes the same methods on
`TBankInstrumentProvider::universe()`. Explicit manifests preserve their
configured symbols and supply no FIGI. A listing captured with a FIGI
must retain it on refresh and archived replay. A conflict requires
reviewing and rebuilding the selection before adopting the new identity.

Market data can cover all these listings together. For account position
reports and execution reconciliation, select one listing per broker
position UID across the entire inventory, including holdings outside the
order scope. Use the instrument UID reported for the holding. A position
UID alone cannot establish its board. The position report request and
production scope validation reject duplicate positions before broker I/O.

In the 2026-12-15 sandbox capture, the six instrument families contained
42,392 MOEX rows. The provider resolved identities for 39,246 rows using
listing terms alone. Among the 26,430 rows flagged as API-tradeable,
26,256 passed that check. Another 171 foreign-nominal bonds loaded with
broker FX observations. The three remaining PSAU listings lacked a price
increment. All 23,824 MOEX options in this capture lacked a FIGI.
These counts describe selection and reference checks. They do not measure
order acceptance or permission to trade on a particular account.

### Digital financial asset data

Use Rust `TBankClient::dfa_instruments` or Python
`await client.dfa_instruments()` for the RUB debt and credit portfolio
issues in the Dfas catalog. Replay captured JSON with
`catalog::dfa::DfaListing::from_catalog` or `TBankDfa.from_catalog_json`.
The broker order includes matured issues. Zero nominal or price increment
appears as `None`. Python exposes known amounts as exact decimal strings.

```python
issues = await client.dfa_instruments()
issue = next(row for row in issues if row.uid == selected_uid)
bars = BarType.from_str(f"{issue.instrument_id}-1-MINUTE-LAST-EXTERNAL")
mapping, uid = issue.bar_mapping(bars)
status = await client.trading_status(uid, mapping)
config = TBankDataClientConfig([(mapping, uid)], "sandbox", token)
routing = RoutingConfig(venues=["TBANK_DFA"])
```

Register the config and routing with `TBankDataClientFactory` on a data
node. Subscribe to instrument status using `issue.instrument_id`.
`TBANK_DFA` is a local data route for issues without a published exchange.
It grants no execution privileges. Each online connection verifies the
ID, UID, lot and decimal precision against a fresh catalog. An unknown
price step prevents mapping. Offline replay uses the supplied mapping.
For any T-Bank mapping, Rust `TBankClient::trading_status` and Python
`client.trading_status` check the returned UID. The result includes the
broker status, API access, effective limit and market order flags and
local receipt time. When the broker reports [onlyBestPrice](https://github.com/RussianInvestments/investAPI/blob/main/src/docs/contracts/marketdata.proto#L473),
both ordinary order flags are false. This leaves the exchange phase
and API access unchanged.
Rust `TBankClient::trading_statuses(&mappings).await?` and Python
`await client.trading_statuses([(mapping, uid), (other_mapping, other_uid)])`
return up to 16 statuses in request order. Both reject missing, duplicate
or unexpected UIDs. The shared receipt time does not imply a simultaneous
exchange observation. Catalog flags alone cannot establish current trading
status or liquidity.

For catalog discovery, use `TBankClient::trading_status_snapshot(&mappings)`
in Rust or `client.trading_status_snapshot` in Python. A broker response
can omit an issue that still appears in the DFA catalog. The snapshot
keeps one slot per requested mapping and returns `None` for each omitted UID.

```python
selection = [issue for issue in issues if issue.price_increment is not None]
mappings = [
    issue.bar_mapping(BarType.from_str(f"{issue.instrument_id}-1-MINUTE-LAST-EXTERNAL"))
    for issue in selection
]
statuses = await client.trading_status_snapshot(mappings)
missing = [issue.uid for issue, status in zip(selection, statuses, strict=True) if status is None]
```

The selection must be nonempty and unique across all groups. Each group
of up to 16 has its own receipt time. A failed request, missing status
array, malformed row, duplicate or foreign UID fails the entire read.
An omitted status conveys no permission. Keep the strict
`trading_statuses` or `batched_trading_statuses` checks for order decisions.

Use `TBankClient::last_prices(&mappings).await?` or
`await client.last_prices([(mapping, uid), (other_mapping, other_uid)])`
for exchange prices with the same selection and ordering rules. Each
Python result contains the price, event time and receipt time in UTC
nanoseconds. This method requires an exchange observation for every UID.

For a selection from the native instrument provider, use
`await client.last_price_snapshot(provider, instrument_ids)` in Python or
`TBankClient::last_price_snapshot(&mappings).await?` in Rust. Each result
is a price with its two timestamps or `None` in the requested position.
Only a matching UID with `LAST_PRICE_UNSPECIFIED` and both price and time
absent qualifies for `None`. Explicit nulls, zero prices, missing rows,
unverified sources and incomplete observations invalidate the group.
Check event age before valuation. This read does not create trades.

For a larger selection, the following methods accept provider IDs directly.

```python
statuses = await client.batched_trading_statuses(provider, instrument_ids)
prices = await client.batched_last_price_snapshot(provider, instrument_ids)
closes = await client.batched_session_close_snapshot(provider, instrument_ids)
```

The same methods on Rust `TBankClient` take a slice of `MarketMapping`.
Each validates the entire selection before sending any request, including
duplicate IDs or UIDs across groups. Groups of at most 16 are read sequentially.
The result preserves selection order and any unavailable price slots. An
invalid response or transport error fails the read without returning a prefix.
Each group retains its receipt time. Check event and receipt ages after the
last group arrives, especially when using the results for risk decisions.
For explicit dated manifests the native data client and Python provider
methods resolve last prices, session closes and book images at the exchange
event time. In Rust, use `TBankClient::with_snapshot_terms` with the same
shared `TermsBook`. Each priced row must fall on its published tick grid.
A missing publication, a gap or an off-grid price fails the entire request.
An unpriced slot has no exchange timestamp and stays unavailable. Books
also use the lot in force at the event. Index subscriptions retain their
independent point precision during streaming and REST recovery.

A catalog discovered from current broker listings alone cannot establish
past terms. For these catalogs the mapping supplies decimal precision.
Last prices retain their original exchange values. An older observation may
fit the configured decimal precision while falling outside the current tick
grid. Verify both age and tick alignment before using it as a reference.
The single-group methods retain their size limit and shared receipt time.

Index subscriptions use the same rule for initial and periodic reconciliation.
A valid row without a price leaves the previous observation unchanged.
The subscription retries individual UIDs when the response is invalid.
For both statuses and prices, missing rows and invalid payloads identify
the affected instruments in request order. An unknown or duplicate UID
invalidates the response before any payload is used.
DFA history accepts only candles explicitly marked `CANDLE_SOURCE_EXCHANGE`.
An empty response can coexist with a last price. Unfiltered broker prices
with unspecified origin cannot fill gaps in exchange history.
This path supplies no tradable instrument definition or settlement model.

### Data subscriptions

With an empty mapping list, the online T-Bank data client resolves supported
external LAST candles from the selected provider for history, subscriptions
and calendar checks. A nonempty list restricts candles to those exact bar types.
Use `provider.bar_mapping(bar_type)` in Python or
`TBankInstrumentUniverse::bar_mapping` in Rust to build explicit entries,
including the required list for offline replay. Use the same instruments
with the ordinary Parquet catalog and backtest engine. A selected catalog row
supplies a current grid. A fixed grid can introduce historical bias. For
dated history, supply independent publications and manifests to
`TBankInstrumentProvider(manifests, terms_json)`. Each manifest is a JSON
string. Its instrument, UID, lot and precisions must match any bar mapping.
The Rust equivalents are `TBankInstrumentUniverse`, `TBankInstrumentProvider`
and `TBankProviderDataConfig`.

The provider returns a complete selection or fails before publishing a
partial refresh. In a connected selection, `ts_event` records when each
broker reference was observed. All instruments share the same `ts_init`,
taken after the last required response including futures margin and
reference price. Use `ts_event` to assess the age of a reference and
`ts_init` for availability in replay. A refresh that moves an observation
backward or fails to advance availability for any selected instrument
leaves the previous batch in place. Connection and subscription workers
check the current store before committing shared contract details, bond
FX terms and accrued interest. A cancelled selection cannot replace these
references. The client updates the full selected store before sending the
first definition event. Event delivery to the strategy remains sequential.

Data requests read the latest verified definitions. A reconnect
fetches new references. A strategy can refresh its selected definitions with
the standard Python subscriptions.

```python
self.subscribe_instruments(venue, client_id=client_id)
self.subscribe_instrument(instrument_id, client_id=client_id)
self.unsubscribe_instruments(venue, client_id=client_id)
```

The venue subscription covers the configured MOEX universe. In this example,
the individual subscription remains active after the venue subscription ends.
Use `unsubscribe_instrument` to release it. One worker verifies the combined
selection immediately and then every 60 seconds after the last attempt.
A change of selection discards any outstanding result. A failed verification
retains the previous definitions and their original timestamps. Check the
observation time before relying on a definition. This refresh cannot approve
a new listing or change a pinned lot or price grid. Rust clients use
`SubscribeInstrument` and `SubscribeInstruments` through the same data engine.

For a selection built from listings, the provider checks the broker's
asset UID alongside the FIGI and listing identifiers. It also checks
share class and nominal, fund investment focus, original bond nominal, bond type,
issue form, subordination, indexation, call date, amortization, floating
coupon flag, coupon frequency, rate basis and spread. Equivalent call
timestamps and exact spread amounts compare equal across wire formats.
A change in the reported call date requires review even if the remaining
cash flows have not yet changed. Monetary
comparisons use exact amounts and currency codes. A compact legacy share
response can omit the class marker when neither source specifies an asset
UID or nominal. Changes in accrued interest and trading availability do
not by themselves change the contract.

A conflict rejects the refresh before publication. Review the revised
reference and dated terms before building a new selection. The same
checks apply when loading archived references and when refreshing a
verified instrument for execution. A comparison can detect a change
without determining its cause or adjusting open positions.

The cash execution client compares the typed instrument response with the
original verified reference before each submission and replacement, including
list members and batched changes. It also checks the ISIN when the manifest
omits it and the investment focus of a fund. A missing previously observed
field or a regressing reference timestamp prevents admission. These checks
do not gate cancellation. The standalone Rust sandbox command accepts a
manifest and establishes its reference during that call.

Between cash replacements the worker releases the journal lock while private
observations are pending. It requires the same reconciled stream generation,
unchanged working requests and a fresh broker wallet before advancing. An
observation arriving during reconciliation permits one more wallet read.
The client never retries the replacement RPC on that basis. A batch can
finish partially, so inspect each member's native order events.

For explicit manifests without catalog rows, the first successful live
verification of each instrument establishes these details, including the
observed ISIN even when the manifest omits it. Rust universe
clones, repeated Python `load` calls, subscription workers and account
checks using the same selection share that evidence. A failed batch adds
no new details. Historical replay uses the retained response and dated
terms independently. Reconstructing the selection starts a new verification
scope, so this check alone cannot detect revisions across process restarts.

After a successful live refresh, explicit selections also expose the verified
FIGI and any previously missing ISIN through `figi`, `isin`, `id_by_figi`,
`id_by_isin` and `matching_ids`. These lookups cover the identifiers known
at the time of the query. Refresh all relevant listings before resolving a
security across boards. Use the board or the broker UID when multiple
listings share a security identifier. Restoring a provider snapshot restores
the same lookup results. Loading an archived reference alone never publishes
a live identity.

Archived definitions can be rebuilt with
`provider.load_reference(id, response_json, observed_at_ns)` at the recorded
observation time. Use `provider.load_futures_reference(response_json, observed_at_ns, quote)`
for a future. Retain the broker's buy and sell margins in the instrument
response and supply a matching QuoteTick available at the observation time.
The initial margin ratio uses the larger of the two margins and the bid.

For a stricter RFUD cross-check use a provider with its original retained
broker listing and the corresponding exchange snapshot. Both Rust
`TBankInstrumentUniverse` and Python `TBankInstrumentProvider` expose
`load_confirmed_future`.

```python
future = provider.load_confirmed_future(
    snapshot,
    quote,
    as_of_ns,
    max_reference_age_ns,
    max_margin_age_ns,
)
```

To screen the provider before requesting order books, call
`confirmed_futures_margin(snapshot, as_of_ns, max_reference_age_ns, max_margin_age_ns)`.
The result contains buy and sell amounts per contract in RUB and the inclusive
deadline for those two sources. Loading the definition also applies the bid
age limit.

To inspect all conflicts before requesting a quote, call
`TBankInstrumentUniverse::compare_futures_terms` in Rust. From Python,
read the same comparison from the provider.

```python
report = json.loads(
    provider.compare_futures_terms_json(
        snapshot, self.clock.timestamp_ns(), max_reference_age_ns, max_margin_age_ns
    )
)
if "tick_value" in report["conflicts"]:
    broker_tick = Decimal(report["broker_tick_rub"])
    exchange_tick = Decimal(report["exchange_tick_rub"])
```

The report separates `price_increment`, `tick_value`, `initial_margin`,
`stale_broker_reference`, `stale_exchange_reference` and `stale_margin`.
It includes both publication digests, the observation clocks, the age
limits and the inclusive deadline. An empty conflict list concerns these
terms only. Quote validation and order admission still apply. The broker
expiry timestamp and the exchange last delivery date are separate fields.
Invalid identities, mismatched last trading dates, missing publication
times and observations unavailable at the valuation time raise errors.

This opt-in policy accepts single-contract lots with identical price and
monetary ticks and a matching last trading date in Moscow. It requires the
published RFUD initial margin to equal the larger broker amount. This is a
strict consistency check. It does not imply that broker and exchange margin
rules are interchangeable. An FX-linked tick discrepancy blocks confirmation.
Keep both sources for diagnosis and refresh them before retrying.

Supply a valuation time when all inputs were available. The reference age
bounds the retained listing, ISS receipt and bid event. The separate margin
age starts at the source's Moscow `IMTIME`. Both limits are required. The
result records the exchange digest, receipt time, margin time and bid in
`info`. The inclusive `nautilus.futures_margin_valid_through_ns.v1` deadline
is the earliest age limit, capped before the last trade and expiration.
RiskEngine checks this window on additional margin requirements for new
orders and amendments in the standard margin account path. No new deadline
is inferred for other definitions. Expiry neither cancels resting orders
nor releases their collateral. Refresh the instrument to admit new exposure.
The method does not authorize an order or replace broker pre-trade checks.

The provider also records the exact buy and sell amounts per exchange lot
in `future.info["nautilus.futures_margin_per_lot.v1"]`. The built-in
standard and leveraged margin models use these amounts without scaling
them by the limit price or dividing them by leverage. RiskEngine passes
the side on submission and modification. Portfolio uses each resting
order's side and remaining quantity. For locally calculated accounts the
built-in models retain initial collateral for the net position as well.
Long positions use the buy amount and shorts use the sell amount.
Opposite orders share the available closing quantity. A two-lot long
position with a three-lot sell limit retains the two buy requirements
and adds one sell requirement. Other sell orders cannot reuse those
two lots. Portfolio and RiskEngine allocate closing capacity to
reduce-only orders first, since they may execute before ordinary limits.
If an ordinary limit already covers the position, adding a reduce-only
exit can turn part of that limit into opening exposure. RiskEngine checks
the extra collateral on submission and amendment, including batch
amendments. Overlapping reduce-only exits displace at most the held
quantity in total.

In a mixed list on the same margin account, RiskEngine checks each
contract against its own position and terms. A buy list requiring
10 RUB for one contract and 50 RUB for another requires 60 RUB
regardless of which contract appears first. This account check
does not extend the broker's batch routing capabilities.

Closing the position releases its share of the initial balance. This
simulation policy uses no inferred maintenance rate. Custom margin
models retain their existing position policy by default.
Contracts without this specification
retain their existing rate calculation. A malformed specification or a
fractional lot fails the calculation.

Use `account.calculate_initial_margin(future, quantity, price, order_side=OrderSide.BUY)`
in Python or `MarginAccount::calculate_initial_margin_for_side` in Rust.
Omit the side in Python or call `calculate_initial_margin` in Rust for
the larger requirement. Custom models keep their own calculation.
The amounts describe the instrument snapshot. Refresh the instrument
when the broker changes requirements. Live checks of available lots and
actual account reserves still apply.

For historical changes, write each observed definition with its actual
availability time (`ts_init`) to the same catalog as the market data.
Include an unfiltered `NautilusDataType.Instrument` data config for the
contract covering the run alongside the quote config. Set the run start
explicitly. BacktestNode registers the latest definition available at
that instant and replays subsequent revisions in both streaming and
oneshot runs. A revision of per-lot requirements also recalculates
reservations for resting orders and net positions on a simulated margin
account with locally calculated balances. For equal timestamps, feed
order sets priority. Put the instrument config first to apply a revision
before a simultaneous quote can trigger a stop or a new order.
Broker-reported balances are preserved.
The node rejects missing opening definitions and conflicting
versions with identical availability times. Without a complete instrument
stream, conflicting definitions still fail registration.

To serve strategy requests, also register the catalog in
`BacktestEngineConfig.catalogs` with read-only access. In a backtest,
`request_instrument` (one or several IDs) and `request_instruments`
(venue) limit catalog definitions to the simulation clock, inclusive.
An earlier explicit end time narrows the query further. For example, a
margin revision received at 10:30 cannot displace the 10:00 definition
in a request made at 10:15. Direct queries on `ParquetDataCatalog`
operate independently of the engine clock. Supply an explicit receipt
time bound when reading it from strategy code.

The connected provider requests margins and a book independently. Only
when both sides are explicitly empty can a dated broker close supply the
reference price for a data definition. Inspect `margin_price_source`,
`margin_price` and `margin_price_ts_event` in the future's info.
The native futures contract preserves the broker's UTF-8 underlying name
through catalog storage. A missing close timestamp leaves an empty book
without a usable margin price, even if a last trade is present. If the
monetary tick has changed since selection, request a fresh catalog for
current data and preserve the original dated terms for historical replay.
The execution client requires a two-sided snapshot within its configured
age limit. It rejects a close as an executable reference. A one-sided or
malformed snapshot never becomes a synthetic quote.

`TBankClient::moex_instruments` and the Python history client accept ordered
pairs of family and board-qualified ID. Python family names are `share`,
`fund`, `currency`, `bond`, `future` and `option`. The provider exposes
`mappings` in selection order with ID, UID, price precision, size precision
and lot size. For retained snapshots, use
`TBankInstrumentProvider.from_listings(listings_json, observed_at_ns)`
with a JSON array of pairs of family name and raw catalog row.
The Rust equivalent is `TBankInstrumentUniverse::from_listings`.

For current estimates of foreign principal in RUB, supply the broker account
and a freshness budget to the native provider. This requires access to the
broker's price estimation method.

```python
provider = await client.moex_instruments(
    [("bond", InstrumentId.from_str("RU000A10C3M0-TQCB.MOEX"))],
    broker_fx_account=account_id,
    max_fx_age_ns=30_000_000_000,
)
bonds = await provider.load("sandbox", token)
terms_json = provider.bond_terms_json
```

Rust exposes `TBankClient::moex_instruments_with_broker_fx` and
`TBankInstrumentUniverse::bond_terms`. The [provider](src/provider/bond_fx.rs)
resolves each bond by ticker and board through
[BondBy](https://developer.tbank.ru/invest/api/instruments-service-bond-by)
and checks the exchange and native identity. It reads `extraBond.nominalConversionRate` from
[GetSandboxOrderPrice](https://developer.tbank.ru/invest/api/sandbox-service-get-sandbox-order-price)
or [GetOrderPrice](https://developer.tbank.ru/invest/services/orders/methods)
for each foreign-nominal bond. A one-lot, 100 RUB per security reference
price checks the response currency and total clean amount. For production
listings with accrued interest, the provider converts the percentage tick to RUB and
rounds the probe up to that grid before applying the lot size. It checks the clean principal as the
difference between the dirty value and accrued interest, rounding each
to kopecks separately. Both the principal and accrued interest must match
the estimate exactly. Sandbox previews and listings without accrued interest
still require the unadjusted reference amount. The provider submits no order. The age budget starts before catalog discovery and
cannot exceed 120 seconds. Each observation becomes visible on receipt.
Refresh the selection when it expires. Broker observations are bound to
the selected environment and grant no historical or execution authority.

For live data, opt in before constructing the provider-backed data client.
Use the same account and environment as the original FX discovery.

```python
live_provider = provider.with_bond_fx_refresh(account_id, 120_000_000_000)
data = TBankDataClientConfig([], "production", token, 30, provider=live_provider)
```

Rust exposes `TBankInstrumentUniverse::with_bond_fx_refresh`. Initial loads
and native definition subscriptions request fresh estimates for selected
broker FX bonds. Subscribe to instrument definitions for periodic updates.
Allow for the 60-second polling interval plus broker latency. Missing updates
leave gaps when a rate expires. Failed batches and conflicting listings do
not replace published terms. Clones share successful updates. Read
`live_provider.bond_terms_json` after refresh and retain `snapshot_json()`
for replay. The snapshot contains the dated observations and excludes the
account and refresh policy. Opt in again after restoration.

Keep accrued interest separate. In sandbox observations on 2026-12-13,
`BondBy` for RU000A10C3M0 reported 11.84 USD per bond while
`GetSandboxOrderPrice` returned 11.84 labeled RUB for one bond. For
RU000A0ZYWZ2, the corresponding values were 2.51 USD per bond and
251 labeled RUB per 100-bond lot. The provider does not import these
estimates as settlement-currency accrued interest.

For a settlement-date mark, discover the bond board through ISS and
pass the same board to the broker snapshot and the provider. This
example selects a known issue and uses a hypothetical clean price.

```python
from decimal import Decimal
from nautilus_trader.model import InstrumentId

board = await MoexHistoryClient().bond_board("TQOB")
instrument_id = InstrumentId.from_str("SU26243RMFS4-TQOB.MOEX")
provider = await client.moex_board_bonds(board, [instrument_id])
snapshot = await client.bond_accrual_snapshot(provider, instrument_id, board=board)
bond, quote_json = provider.bond_mark(instrument_id, snapshot, Decimal("100"), board=board)
amounts = bond.consideration_nanos(provider.bond_terms_json, quote_json, bond.lot_size)
```

Rust exposes `MoexIssClient::bond_board`, `TBankClient::moex_board_bonds`,
`TBankClient::bond_settlement_snapshot` and
`TBankInstrumentUniverse::bond_settlement_mark`. The selection checks
identity, ISIN, lot, percentage tick, current nominal, denomination,
settlement currency and accrued amount per bond. The broker calendar
must confirm the ISS settlement date, outstanding nominal and accrued
amount. The quotation uses the start of the Moscow settlement day
or the capture time if later. This represents a date for valuation,
not a predicted funds transfer time. Terms visible at capture must
also apply at settlement. For a foreign nominal, supply independently
published conversion terms through `bond_terms_json`.

For a foreign nominal, the dated calendar may report interest in the
nominal currency. With a board, the provider accepts that amount only
if it matches the denominated broker reference and the independent FX
conversion matches ISS accrued interest exactly. Explicit currency
tags must agree. The native quote always carries RUB accrued interest.

Board discovery validates the whole selection before recording principal
requirements. If broker and ISS accrued interest differ, the error lists
each conflicting instrument in selection order with the settlement date,
both amounts per bond in settlement currency and the conversion rate when
applicable. Even a difference below one kopeck rejects the selection.
Missing evidence, invalid terms and transport errors stop discovery immediately.

To value a position at capture FX when the rate expires before settlement,
use Rust `TBankInstrumentUniverse::bond_fx_valuation` or the Python method
below. The example uses an indicative clean price and one individual bond.

```python
instrument_id = InstrumentId.from_str("RU000A10DQA8-TQOB.MOEX")
provider = await client.moex_board_bonds(
    board,
    [instrument_id],
    broker_fx_account=account_id,
    max_fx_age_ns=120_000_000_000,
)
snapshot = await client.bond_accrual_snapshot(provider, instrument_id, board=board)
clean, accrued, dirty = provider.bond_fx_valuation_nanos(
    instrument_id, snapshot, Decimal("100"), Decimal("1"), board=board
)
```

Rust exposes `TBankClient::moex_board_bonds_with_broker_fx`. The time
limit covers the whole selection, including any extra calendar reads.
A mismatch rejects the selection. Supply both broker arguments together
and omit `bond_terms_json`. Neither the account nor refresh permission
is retained in the catalog.

Bonds selected through `moex_board_bonds` retain the
requirement to check ISS during native instrument loads, definition
subscriptions and broker inventory verification. Each batch reads a
fresh public ISS response per selected board before verifying the
current broker definitions. Rust `bond_board_for` and `from_response_for`
and Python `bond_board` and `MoexBondBoard.from_response` with
`instrument_ids=[instrument_id]` preserve exchange order and the full source
digest. Native refresh applies this selection automatically. Only unselected
rows may lack a settlement date. Schema, identities and price grids are still
checked across the board. Full-board reads require every settlement date.

A missing listing, changed grid, conflicting
accrual or unavailable board prevents publication of the batch and its
new rates. Each board response must be at most 120 seconds old at
publication and from the same Moscow day. The broker FX expiry still
applies independently. Non-board catalogs keep their existing load path.

Before publishing a board-backed definition, the provider verifies the
broker calendar for the ISS settlement date, including fixed and indexed
RUB principal. Indexed bonds require the settlement nominal even when the
displayed face value differs. Amortizing issues and foreign bonds with a
blank zero use the calendar already checked during the same refresh.

For an optional watchlist, use `screen_bond_board` to isolate nominal
and accrued interest conflicts in one discovery window. In Python the
result contains the filtered provider, the original board with any
loaded schedules and a dictionary of conflicts keyed by instrument ID.

```python
provider, checked_board, rejected = await client.screen_bond_board(board, instrument_ids)
for instrument_id, reason in rejected.items():
    print(instrument_id, reason)
if provider is not None:
    snapshot = provider.snapshot_json()
```

Rust returns `BondBoardScreen` from `TBankClient::screen_bond_board` or
`TBankClient::screen_bond_board_with_broker_fx`. The latter accepts the
account and maximum observation age, corresponding to Python's
`broker_fx_account` and `max_fx_age_ns`. When every issue conflicts,
the provider is `None`. Identity, grid, schedule, transport and freshness
failures still abort discovery. Use strict `discover_bond_board` for all
required holdings, outstanding orders and recovery. The returned ISS
board alone does not establish which instruments passed screening.

When the broker also flags an indexed issue as amortizing, use
`discover_bond_board` and retain the returned board. Discovery and refresh
require an ISS schedule containing only future dates strictly after
settlement. The original nominal and maturity must match the broker.
A single projected redemption must equal the displayed face value.
Multiple installments must cover the initial nominal exactly. The provider
pins dates and contractual installments across refreshes. Use
`indexed_terms_json` for these issues. No projected payment creates income
or extends coverage beyond the settlement day. A payment at or before
settlement requires separate evidence and is currently rejected.

For RUB principal, the provider also retains whether the original
board showed indexation, a verified partial repayment or unchanged
principal. Each refresh of an attached amortization schedule retrieves
the current ISS payments. The provider compares every payment date and
amount, ignoring changes in display names and receipt timestamps.
Changed payments, a missing transition or a changed principal type
require rediscovery. No cash movement follows from a reference refresh.

Version 3 snapshots retain these RUB checks, including in mixed catalogs.
Version 2 retains only the original foreign nominal checks. Version 1
has no board evidence. All three remain readable. Rediscover earlier
selections through `moex_board_bonds` to enable missing checks. Restoring
a snapshot does not request live data or grant FX refresh access.

The result uses the ISS settlement day's accrual and returns RUB
nanounits at the snapshot time. It does not publish a settlement quote
or extend the rate's validity.

`board.listings` returns the ID, ISIN, type, status, lot, decimal step,
nominal and accrued amount as separate (amount, currency) pairs and
the settlement date. Retain the original response, receipt time and
digest alongside the broker snapshot. Use `MoexBondBoard.from_response`
to decode trusted ISS responses with columns `SECID`, `BOARDID`, `ISIN`,
`SECTYPE`, `LOTSIZE`, `MINSTEP`, `STATUS`, `FACEVALUE`, `FACEUNIT`,
`ACCRUEDINT`, `SETTLEDATE`, `CURRENCYID`, `FACEVALUEONSETTLEDATE` and
`FACEVALUE_TYPE` in order. Archived twelve-column responses ending
at `CURRENCYID` remain readable. ISS currency code `SUR` maps to RUB.
Listing status does not authorize an order.

For indexed RUB debt, keep the displayed principal and the principal
on the settlement date separate. The existing `listings` tuple retains
`FACEVALUE`. Rust exposes `BondListing::indexed` and
`BondListing::settlement_nominal`. Python returns the same pair through
`board.settlement_nominal(instrument_id)`. Both fields are absent on
legacy boards. Use the same board for discovery, capture and valuation.

```python
board = await MoexHistoryClient().bond_board("TQOB")
instrument_id = InstrumentId.from_str("SU52002RMFS1-TQOB.MOEX")
indexed, face_at_settlement = board.settlement_nominal(instrument_id)
provider = await client.moex_board_bonds(board, [instrument_id])
snapshot = await client.bond_accrual_snapshot(provider, instrument_id, board=board)
bond, quote_json = provider.bond_mark(instrument_id, snapshot, Decimal("100"), board=board)
terms_json = board.indexed_terms_json(instrument_id)
amounts = bond.consideration_nanos(terms_json, quote_json, bond.lot_size)
```

`IssBondBoard::indexed_terms` builds native publications from the ISS
receipt through the end of the Moscow settlement day. The displayed
nominal covers the interval before settlement. The settlement nominal
takes effect at the start of the settlement day or at receipt if later.
The broker must confirm indexation, settlement principal and accrued
interest. An absent settlement value blocks indexed valuation. A decline
in indexed nominal does not create a cash payment. A fixed issue with
a changed settlement nominal requires independent payment evidence.

For positions held across the boundary in a historical mixed replay,
submit an explicit `FinancialAction::BondIndexation` at the second
publication's effective time. Use the same timestamp for the financial
event's availability, and its publication digest for the event source.
In the Python replay configuration the action payload is

```python
prior, current = json.loads(terms_json)
action = {
    "BondIndexation": {
        "instrument": str(instrument_id),
        "previous_terms_id": prior["id"],
        "terms_id": current["id"],
    },
}
```

Only apply this event when there are two adjacent publications and
settled positions. Both publications must carry the same evidence and
availability, with no change in grid, lot or currency. Open orders,
pending settlement and buyback reservations block the transition.
Cash, accrued basis and clean basis stay unchanged until a separate
financial action changes them.

A broker reference may explicitly report zero interest with an empty
currency code. Require zero ISS interest and a matching settlement
calendar. For foreign principal, discovery also requests that calendar
and requires explicit zero units and nanos for both interest and its
percentage on the settlement date, with matching outstanding principal.
A production FX estimate must confirm zero RUB interest separately.
Missing fields, nonzero amounts with an empty currency code and
conflicting currency codes remain invalid.

For RUB bonds flagged as amortizing by the broker, board discovery
automatically retrieves the full ISS payment schedule for each selected
issue. A supplied schedule is checked and reused. Use `discover_bond_board`
when the caller also needs the resulting board for a settlement mark.
The original Python board remains unchanged. Use the returned board
for both the accrual snapshot and the dated terms.
If the schedule was received after a cached bond definition, use the
fresh bond returned by `bond_mark` for that valuation. A later schedule
cannot validate a definition at an earlier time.

```python
iss = MoexHistoryClient()
board = await iss.bond_board("TQCB")
instrument_id = InstrumentId.from_str("RU000A105RF6-TQCB.MOEX")
provider, board = await client.discover_bond_board(board, [instrument_id])
snapshot = await client.bond_accrual_snapshot(provider, instrument_id, board=board)
bond, quote_json = provider.bond_mark(instrument_id, snapshot, Decimal("100"), board=board)
terms_json = board.amortization_terms_json(instrument_id)
amounts = bond.consideration_nanos(terms_json, quote_json, bond.lot_size)
```

Use a TQCB issue with a complete RUB amortization schedule.
Rust exposes `TBankClient::discover_bond_board`,
`TBankClient::discover_bond_board_with_broker_fx`,
`MoexIssClient::bond_amortization` and `IssBondBoard::amortization_terms`.
Python accepts the same optional `broker_fx_account` and `max_fx_age_ns`
pair on both discovery methods. Fetching schedules counts against that
age budget. Provider-only discovery through
`moex_board_bonds` applies the same checks, including with broker FX
estimates. Rediscover an old selection if it recorded an amortizing
RUB bond as unchanged. For replay, `with_amortization`
accepts the instrument ID, authenticated ISS bondization response
with metadata disabled and all rows requested, and its receipt time.

After a successful ISS-backed RUB settlement bond load, strategies can pass the native
cached `Bond` to `TBankInstrumentUniverse::published_bond_valuation` (Python
`provider.published_bond_valuation_nanos`) with a clean percent, quantity in
securities and maximum age in nanoseconds. The provider shared with the data
client retains verified settlement terms and accrued interest in memory.
For foreign nominal currencies the provider also verifies the settlement
calendar at load time. The cached valuation uses the current conversion rate
and rejects expired FX or a rate older than the requested budget. Changing
the refresh account starts a new set of live publications. The rate does
not establish the future cash settlement amount.

Valuation requires no additional network call. Board age starts at receipt
and cannot exceed 120 seconds or cross Moscow midnight. Reload instruments
after expiry. A replaced definition or restored catalog needs a fresh matching
publication. Indicative valuation does not authorize an order.

For example, in a strategy using the same provider as the data client,
value one board lot at a hypothetical clean price of 99 percent.

```python
bond = self.cache.instrument(instrument_id)
clean, accrued, dirty = provider.published_bond_valuation_nanos(
    bond,
    Decimal("99"),
    bond.lot_size,
    max_age_ns=60_000_000_000,
)
```

For several issues, use Rust `published_bond_basket_valuation` or the
Python method below. Each tuple contains a cached bond, a clean percentage
and a positive quantity in individual securities. The provider checks
all rows at one instant and returns exact totals in nanorubles. Supply
each issue once. If a partial refresh replaced any part of the basket,
reload the whole basket together before requesting another combined value.

```python
positions = [
    (self.cache.instrument(first_id), Decimal("99"), Decimal("10")),
    (self.cache.instrument(second_id), Decimal("101"), Decimal("20")),
]
clean, accrued, dirty = provider.published_bond_basket_valuation_nanos(
    positions,
    max_age_ns=60_000_000_000,
)
```

A Rust strategy reads an observed clean price with
`self.portfolio().bond_clean_price(&instrument_id, PriceType::Bid, max_age_ns)`.
The same interface exposes `bond_session_close`, `bond_mark_values` and
[simulated order requirements](../sandbox/README.md).
In Python use `self.portfolio.bond_clean_price(instrument_id, price_type, max_age_ns)`.
BID and ASK require both sides on tick in whole lots with a positive spread.
LAST requires a trade. The portfolio clock must reach the observation's
availability time and the definition must have been available by then.
Age starts at exchange time. An absent, invalid or expired source, a zero
budget, maturity or an unsupported price type returns `None`. This read
does not update account marks, PnL or buying power.

```python
bid = self.portfolio.bond_clean_price(instrument_id, PriceType.BID, 5_000_000_000)
if bid is not None:
    bond = self.cache.instrument(instrument_id)
    clean, accrued, dirty = provider.published_bond_valuation_nanos(
        bond,
        bid.as_decimal(),
        bond.lot_size,
        max_age_ns=60_000_000_000,
    )
```

The example requires a matching live publication. Missing or expired
settlement evidence raises `ValueError` even with a fresh bid. For replay,
use dated settlement evidence available at the simulation time.

The schedule must reconcile to the current face amount, initial
principal, final maturity and complete repayment in RUB. The broker
must confirm the reduced nominal and settlement accrual.

For an explicitly non-indexed RUB issue with an already reduced face,
the broker's amortization flag can be false. In that case the provider
requires independent `GetBondEvents` confirmation of every positive ISS
payment, including past events and the final balance. The provider orders
fresh responses by event date before storing them in `redemption`.
The query covers the first payment through
31 days after the broker maturity to include a later payment date.
Payment numbers must be positive and unique. Dates and RUB amounts must match exactly,
and the broker maturity must be the final event date or its payment day.
Unresolved ISS installments still limit the valuation interval. This
verification does not relax the unchanged nominal requirement for live
orders.

ISS may retain empty dates after all projected principal has been repaid.
In this case even a flagged issue requires the full event history. The
broker maturity must match the last empty date and the final scheduled cash
payment must precede the first trailing date. Empty dates remain part of
the revision digest and never extend the valuation interval.

For a flagged amortizing issue without trailing dates whose broker maturity
follows the last ISS repayment, the provider
requests a single `EVENT_TYPE_MTY` through `GetBondEvents` across both dates.
The event date must match ISS and the scheduled payment date must match
the broker maturity. The instrument UID, final repayment type and exact
RUB amount per bond must agree. Missing or ambiguous evidence, defaults,
and earlier broker maturities block publication. For these delayed payments
the accrual snapshot retains the broker response in `redemption`. Replay
checks it again. The ISS schedule still bounds the terms. A later payment
date neither extends trading nor establishes a cash credit.

The native terms cover the interval from receipt until the next payment after
settlement. A partial repayment on the future settlement date creates
two intervals. Between repayments, or once the board already reflects
a payment on the observation date, the result contains one interval.
RUB amounts determine the principal. For payments and original principal
in whole kopecks, the percentage may be rounded to the nearest hundredth
of a percentage point, including either choice at an exact midpoint.
The RUB payment fields must still agree exactly. A future row with zero
amount, zero percent and no RUB equivalent is unresolved. Its date limits
coverage and stays in the schedule fingerprint. Such a row at or before
settlement blocks valuation. At least two positive payments are required.
The displayed principal must reflect all repayments through observation.
If payments fall strictly between observation and settlement, the board
must already reflect all of them. This requires an explicit fixed face
type, equal displayed and settlement amounts and exact agreement with
the remaining balance in the schedule. The single interval records the
published face without creating an additional reduction. A redemption
at settlement blocks the mark.
For attached schedules the provider also checks the broker calendar
against settlement principal and accrued interest at discovery and on
refresh. Refresh the board and schedule after a payment. The provider
can reuse the selection when the schedule and broker principal still agree.
This mark does not establish entitlement to cash or post
a payment to the portfolio. Execution restrictions remain in force.

For a current indicative mark, provide a clean price in percent. The
example uses a hypothetical par price. Save the original snapshot, terms
and listing together for authenticated replay.

```python
from decimal import Decimal

instrument_id = provider.mappings[0][0]
snapshot = await client.bond_accrual_snapshot(provider, instrument_id)
bond, quote_json = provider.bond_mark(instrument_id, snapshot, Decimal("100"))
amounts = bond.consideration_nanos(terms_json, quote_json, Decimal(provider.mappings[0][4]))
```

A Python strategy can inspect the resulting native `Bond` through the usual
instrument properties, including `price_precision`, `size_increment` and the
optional listing `isin`. Legacy definitions without an ISIN return `None`.
Use `maturity_at` for contractual maturity. It does not set a trading expiry.
Use `make_price_from_decimal`, `make_qty_from_decimal` and
`next_price_from_decimal` for decimal inputs. Quantities count individual bonds.
The `lot_size` property is a `Decimal`.

```python
from nautilus_trader.model import Bond, OrderSide

restored = Bond.from_dict(bond.to_dict(), terms_json)
cash_nanos, settled_units = restored.order_requirements(
    terms_json, quote_json, OrderSide.BUY, restored.lot_size, fee_bound_nanos
)
```

Supply the original published terms and a fee bound in settlement currency
nanounits. A buy requires dirty consideration plus the fee bound. A sell
requires the fee bound and settled bonds. This calculation neither reserves
funds nor submits an order. Generic `notional_value` rejects bonds because
a clean percentage alone cannot establish the nominal and accrued interest.

Rust exposes [TBankClient::bond_accrual_snapshot and
TBankInstrumentUniverse::bond_mark](src/provider/accrual.rs). The latter
replays the retained responses offline and returns a native `Bond` and
`PublishedBondQuote`. The two reads must complete within 120 seconds on
one Moscow date under unchanged terms. The mark becomes available at
the second response, never at the start of the calendar day.

[GetAccruedInterests](https://developer.tbank.ru/invest/services/instruments/methods)
returns an untagged value. Require one matching day and outstanding
nominal, then compare the amount per security against `BondBy.aciValue`
in nominal currency converted exactly to RUB at the dated rate. Reject
rounding differences, missing amounts and expired terms. A matching
value supports a valuation at capture time only. Future settlement,
historical publication times and actual coupon cash still require
separate evidence.

For a position observed across sessions, retain the provider catalog from
before the close and the original `InstrumentClose` received by the strategy.
Capture the accrual after receiving the close. In Rust, call
`TBankInstrumentUniverse::bond_close_valuation` for a native
`BondConsideration`. Python exposes the same calculation in RUB nanounits.

```python
clean, accrued, dirty = provider.bond_close_valuation_nanos(
    close, snapshot_json, quantity, max_close_age_ns=max_close_age_ns
)
```

Quantity counts individual securities. The explicit age bound runs from
exchange time through the accrual snapshot, including weekends. This values
the position at snapshot time, with the original clean percentage and the
accrual observed at capture. An observation received after the snapshot,
a catalog newer than the price, a different dated terms publication or
an expiry or settlement event invalidates this valuation. Authenticate the
archived inputs before replay. Future cash settlement still requires its
own evidence.

Strategies can also read the native close and value the account's current
net position, including unsettled trades, directly through the portfolio.

```python
close = self.portfolio.bond_session_close(instrument_id, max_close_age_ns)
if close is not None:
    currency, clean, accrued, dirty = self.portfolio.bond_close_valuation_nanos(
        account_id, terms_json, quote_json, max_close_age_ns
    )
```

The JSON inputs follow `Bond.order_requirements`. In Rust pass a `TermsBook`
and a `PublishedBondQuote` to `Portfolio::bond_close_valuation`. The quote
identifies the issue and must match its cached clean price. Supply verified
accrual captured at or after close receipt and available by quote time.
A node may reload the definition after the session and before receipt of
the close. The portfolio checks exchange age at query time and requires one continuous
publication from close through the later of query and settlement. Even a
temporary revision invalidates the price. A missing account or flat position
raises an error. The signed amounts are in billionths of settlement currency.
This indicative value leaves account marks, PnL and buying power unchanged.

On 2026-12-13 the sandbox calendar agreed exactly for 154 of 172
foreign-nominal bonds from the retained MOEX selection (94/111 USD,
48/49 CNY, 10/10 EUR, 2/2 CHF) and for the RUB control SU26238RMFS4.
The check used a hypothetical clean price of 100 percent for one lot.
Sixteen conversions disagreed with the calendar, including RU000A0ZYX28
with 251.692848 RUB expected and zero reported. Two additional conversions
required sub-nanounit rounding. All 18 marks were rejected. These
observations establish neither trade eligibility nor coupon receipt.

For independently sourced terms, pass one [DatedTerms](../../model/src/financial/terms.rs)
publication per foreign-nominal bond in a JSON array as `bond_terms_json`
to either discovery method. This input is exclusive with broker FX discovery.
The Rust entry points are `moex_instruments_with_bond_terms` and
`from_listings_with_bond_terms`. Each publication must cover the observation,
include a finite end and match both currencies, principal, tick and lot.
The caller authenticates the publication and the conversion convention.
Supply decimal values as strings. A current catalog cannot establish historical
coverage or a settlement rate.

[Bond](../../model/src/instruments/bond.rs) retains the principal currency
across revisions. Python `Bond.consideration_nanos(terms_json, quote_json, quantity)`
takes a serialized `PublishedBondQuote` and a Decimal quantity in securities.
It returns clean, accrued and dirty settlement amounts in nanounits.
The clean amount uses the settlement publication visible at trade time.
Accrued interest per security is already in settlement currency.

For historical replay, supply bounded `DatedTerms` in the strategy replay
configuration. Independent fixings meet at a boundary without a `supersedes`
link. Overlapping observations from `provider.bond_terms_json` retain their
original validity windows. A refresh must name the immediately preceding
fixing, become effective when published, and expire no earlier than that
fixing. Both observations must start at their own publication times.
A new rate can change only the conversion factor. A future observation
cannot supply the settlement terms for an earlier trade. Recorded estimates
support simulated valuation and do not establish actual broker payments.

The projection checks
all intervening terms for order reservations, fills and settlement. Both
[isolated](../../portfolio/src/bond.rs) and [mixed](../../portfolio/src/mixed.rs)
portfolio marks use that history. FX changes revalue open title while
preserving acquisition cost. Gaps, future publications and skipped lifecycle
events invalidate the transition. A reserved order keeps its original
settlement terms through execution.

Coupon detachment, amortization and redemption require explicit successor
publications. For foreign principal, end the prior fixing at the event and
start the successor at that instant. Supply actual settlement-currency cash
for each position in `ScheduledBondPrincipal.payments`. The outstanding
principal ratio determines the cost basis released. The backtest posts the
supplied amount once, without applying a second conversion. The
[Python strategy replay test](../../backtest/src/python/engine.rs) covers
a four-asset account with a new fixing after settlement, reset and recovery.
Live settlement sources and broker reconciliation for these cases remain open.

A perpetual listing requires `perpetualFlag=true` and no maturity date.
Rust `Bond::maturity_at()` now returns `Option<UnixNanos>` and Python
`maturity_at` returns an integer or `None`. Dated bonds retain their
timestamp encoding. The broker execution clients reject perpetual and
foreign-nominal bonds pending support for their cash flows and reconciliation.

On the 2026-12-12 retained T-Bank Bonds snapshot, replay of the 1,599
API-tradable MOEX rows produced 1,591 native definitions, including 26
perpetuals. Five had reached their stated maturity and three PSAU rows
lacked a tick. The 172 foreign-nominal rows (111 USD, 49 CNY, 10 EUR,
2 CHF) all failed without FX terms. Their positive valuation checks used
synthetic FX and accrued interest. These results cover structural replay only.

On 2026-12-13, read-only sandbox discovery returned broker conversion
rates and native bond definitions for all 172 API-tradable MOEX rows with
foreign principal and RUB settlement, including 16 perpetuals. The valuation
check used a test price of 100 percent and zero accrued interest. These
observations cover discovery and clean valuation, with no order or fill.

For a currency quoted per 100 base units, a native quantity of 10,000
at a displayed price of 18.4525 costs 1,845.25 RUB before fees.
The native multiplier is 0.01. The currency pair's
`nautilus_quote_nominal` metadata also tells the cache to use a per-unit
exchange rate. Precious metals retain the broker's delivery unit as
commodities. The provider records the delivery code in
`Commodity.info["nautilus_delivery_currency"]`. In a multi-currency cash
account each filled unit credits or debits one venue unit. A working
sell reserves the asset under the normal cash order rules. Portfolio
equity includes the credited balance once. The cache does not infer a
metal exchange rate from the quote. Keep venue units separate from
ounce-denominated balances. Rebuild older metal catalogs from reference
data to include the delivery code. Commodities without this field retain
their original settlement behavior.

Before registration the provider requires an integral
quote nominal with an exactly representable reciprocal. Metals require
a unit quote. The delivery asset must differ from the settlement currency.
The ISO code and nominal currency must agree regardless of case. A compact
standalone archive can identify the asset by nominal alone. A catalog
or live refresh cannot drop a previously supplied ISO code.

Currency identifiers follow the
[ISO 4217 list](https://www.six-group.com/dam/download/financial-information/data-center/iso-currrency/lists/list-one.xml).
A catalog listing alone grants no permission to submit orders.
A last price may predate the current trading session.

## Scheduled financial backtests

### Cash dividends on the standard simulated exchange

For a RUB cash venue, pass one `DatedDividendModule` in `modules` to
`BacktestEngine.add_venue` or `BacktestVenueConfig`. Matching, fees and
order handling stay with the ordinary exchange. The strategy needs no
dividend callback. The schedule registers timers for the later of the
ex-date and record cutoff and for payment, including times between quotes.

`terms` is an array of native `DatedTerms` publications. Each dividend
requires a unique `claim_id`, native `instrument`, matching `terms_id` and
`source_sha256`, publication time `available_at`, `history_start`, `ex_at`,
`record_at`, `payment_at`, decimal string `amount_per_unit`, `calendar_id`
and an array of `windows`. Each window maps trades in the half-open interval
from `from` to `until` to `settled_at`. Times are Unix nanoseconds. Retain
complete native fill history from a flat start. The calendar must cover
every fill used at the cutoff. The entitlement survives a subsequent sale.

Omit `withholding_json` for gross payments. Otherwise supply an array of
pairs as in this example. The tax is an absolute amount for the claim,
in billionths of a ruble. The source digest and publication time belong to
the tax evidence. The module does not infer a rate.

```python
withholding = [
    [
        claim_id,
        {
            "tax": {"currency": "RUB", "amount_nanos": 250_000_000},
            "source_sha256": tax_source_sha256,
            "available_at": tax_published_ns,
        },
    ],
]
```

```python
import json

from nautilus_trader.backtest import DatedDividendModule
from nautilus_trader.model import AccountId, Venue

module = DatedDividendModule(
    Venue("MOEX"),
    AccountId("MOEX-001"),
    "cash-study",
    json.dumps(terms),
    json.dumps(dividends),
    withholding_json=json.dumps(withholding),
)
```

Rust callers use `DatedDividendModule::new` and optionally
`with_withholding` with pairs of claim IDs and `DividendWithholding`.
The native configuration variant is `SimulationModuleAny::DatedDividend`.
After the exchange acknowledges the net payment the portfolio includes
it in realized and total PnL. The closed position keeps its trading result.
Reset clears the calculated income. This module covers long RUB equities
and funds represented as equities. It does not value pending rights before
payment or handle short dividend obligations. Use a single schedule per
account and keep it separate from mixed financial replay.

### External transfers and separate tax payments

Use a native `DatedCashModule` for explicitly sourced account movements.
Supply signed RUB amounts in billionths of a ruble. For example, an
external deposit of ten rubles can use the following configuration.

```python
from nautilus_trader.backtest import DatedCashModule

deposit = {
    "event_id": "deposit-1",
    "source_sha256": statement_digest,
    "effective_at": deposit_ns,
    "available_at": statement_publication_ns,
    "reason": "Transfer",
    "amount": {"currency": "RUB", "amount_nanos": 10_000_000_000},
}
cash = DatedCashModule(Venue("MOEX"), AccountId("MOEX-001"), json.dumps([deposit]))
```

Pass `modules=[module, cash]` to the venue to run both schedules. In Rust
use `DatedCashModule::new` with `DatedCashAdjustment` entries. Use negative
transfers for withdrawals. The `Tax` reason requires a debit. Each schedule
accepts one movement per timestamp. Cash event IDs must be unique across
the venue. The exchange checks simultaneous movements in module order
before applying any of them. Withdrawals cannot consume locked funds.
These movements change the balance and equity without contributing to
instrument PnL. Exclude tax already recorded in the dividend schedule to
avoid double counting.

In backtest statistics, external deposits and withdrawals are removed
from total PnL. A separate tax debit remains an account expense. The
analyzer uses closing balances net of external capital for performance
reporting. Query the account for the actual cash balance. For daily
portfolio returns, each transfer is deducted from the first observed
closing equity that includes it. The next interval starts with the
actual equity including the transfer.

For isolated bond valuations in Rust, pass the calculated
`FinancialProjection` to `Portfolio::record_bond_snapshot`. Start with a
revision-zero sample. Post transfers to the projection as
`FinancialAction::ExternalCash` with `CashReason::Transfer`. Reconcile
the cash account before sampling. The portfolio verifies the previously
accepted transfer history, requires publication by the sample time and
attributes each new transfer to the first valuation after publication.
A tax debit remains an expense. The final analyzer balance reflects bond
equity net of external transfers. The dynamic bond order interface still
requires a separate funding source.

Both scheduled and dynamic bond modules publish trade-date quantities
through `net_position` even when equity sampling is disabled. The dynamic
module updates quantities before order notifications. Settlement transfers
title without counting the same execution twice. A rejected wallet
acknowledgement leaves quantities at the last committed revision.

Without valuation samples the portfolio withholds exposure, equity and
PnL for the isolated account and excludes its cash flows from performance
statistics. Enable equity sampling to include that account in the analysis.

At a current isolated bond sample, the standard portfolio queries use
the same RUB valuation as the equity curve. `mark_values` and
`net_exposure` include clean value and accrued interest on settled
holdings and signed unsettled trades. Equity also includes settlement
cash obligations and outstanding coupon receivables. Realized and
unrealized PnL include detached coupons attributed to their original
issue. A price override cannot replace settlement evidence. Between
samples the portfolio withholds the current valuation.

### Daily derivatives observations

Configure a MOEX ISS bar mapping for the requested contract. Use
`futures/forts/RFUD` for `USDRUBF-SPBFUT.MOEX` or `futures/options/ROPD`
for `SR280CA7-SPBOPT.MOEX`. Request up to 31 completed Moscow calendar
dates inclusive from a strategy. Omit timestamps, limits and metadata.

```python
from nautilus_trader.adapters.russian import MOEX_ISS_CLIENT_ID
from nautilus_trader.model import DataType

kind = DataType("MoexFuturesSettlement", None, "USDRUBF-SPBFUT.MOEX")
self.request_data(
    kind,
    MOEX_ISS_CLIENT_ID,
    params={"trade_date_from": "2026-12-01", "trade_date_to": "2026-12-30"},
)
```

Use `MoexOptionSettlement` with the option identifier for ROPD. The
historical callback receives native `CustomData` observations. For a saved
ISS page, call `history.observations()` on the decoded futures or option
history and write `catalog.write_custom_data([CustomData(kind, obs) for obs in history.observations()])`.
Rust callers enable the adapter's `arrow` feature and call
`nautilus_russian::moex::register_moex_settlements()` before configuring
catalog replay. Python registers both types on adapter import.

On Unix, configure `MoexDataClientConfig(cache_directory=...)` alongside
the mappings to retain the first validated ISS page for each board,
contract and exact date pair. A repeated request reads the original
`.issday` archive. Set `offline=True` to prohibit downloads. A missing
index, damaged archive or changed date pair without a matching archive
fails offline. Retain the archive digest separately for independent
verification. Use a new directory when collecting revised publications.
Check both `response.completed` and `response.failure_reason is None`
in `on_data_response` before accepting the result. A failed request
also emits a terminal response.

For previously archived pages, use the public import API before starting
the node. Supply the digest retained when downloading the archive,
separate from the digest of the ISS response body. The destination must
be an existing directory. Import checks the original board, listing,
dates, page completeness, receipt and archive digest. A repeat import
verifies the existing file. Conflicting or damaged entries fail closed.

```python
from nautilus_trader.adapters.russian import MoexHistoryClient, MoexSecurity

security = MoexSecurity("futures", "forts", "RFUD", "USDRUBF")
MoexHistoryClient.publish_derivative_archive(
    archive_path.read_bytes(),
    archive_sha256,
    security,
    "2026-12-01",
    "2026-12-30",
    cache_directory,
)
```

In Rust call `MoexIssClient::publish_derivative_archive` with the
`HistoryCache`, `Security`, inclusive dates, original bytes and digest.
Use this cache with `HistoricalCachePolicy` and the matching ISS mapping.

To run the same historical request in a backtest, register the settlement
catalog in `BacktestEngineConfig(catalogs=[DataCatalogConfig(path=path)])`.
Use this engine configuration in `BacktestRunConfig` for a node. Include
the adapter import to register the observation types. The request returns
only rows within both inclusive trade dates that have reached the catalog
by the current simulation time. A successful empty response is possible
before the first receipt. If an archive includes revisions, each visible
observation retains its own receipt and digest. A registered online client
receives the original page request once, even with a catalog attached.
Intervals between receipts do not represent gaps in trading dates.

For `BacktestNode`, set `BacktestDataConfig.data_type` to
`NautilusDataType.Custom("MoexFuturesSettlement")` or its option equivalent
and set `instrument_id` to the corresponding `InstrumentId`. Subscribe with
`self.subscribe_data(kind)` and consume events in `on_data`. The identifier
selects a series. Supply instrument definitions separately for trading.

Each row retains its `trade_date` and source digest. Both observation clocks
equal the receipt time of the page. A late download cannot establish when
a past settlement became available for trading. RFUD swap amounts are
monetary values. Keep them separate from fractional `FundingRateUpdate`
observations. These rows alone cannot establish clearing times or authorize
cash movements.

For a perpetual contract, call
`row.funding_kopecks(specifications_json, self.clock.timestamp_ns())`
on the `MoexFuturesSettlement` payload in a strategy. In Rust pass
a slice of `PerpetualSpecification` and the current `UnixNanos`.
Supply the same dated specifications as for `MoexFuturesHistory.funding_kopecks`.
The event method requires a received observation and exactly one
specification covering that date and visible at the supplied time.
It returns signed kopecks per contract. The history method remains
retrospective. Both require caller-authenticated perpetual terms.
A missing swap amount is distinct from a published zero.

### Current derivative contract snapshots

Use `MoexIssClient::contract_snapshot` in Rust or
`await MoexHistoryClient().contract_snapshot("RFUD", "USDRUBF")` in Python.
For a market scan, call `contract_board("RFUD")` or `contract_board("ROPD")`
on either client. A single projected securities table supplies all listings in
response order with a shared receipt and source digest. The decoder rejects an
empty board, duplicate codes and malformed rows. Decode retained bytes with
`MoexContractSnapshot.from_board_response(body, received_ns, board)`.

For an instrument already mapped to the ISS data client, the same strategy
can request a single observation in LiveNode and in catalog replay.

```python
kind = DataType("MoexContractSnapshot", None, "USDRUBF-SPBFUT.MOEX")
self.request_data(kind, MOEX_ISS_CLIENT_ID, params={"current_snapshot": True})
```

With a live client, the engine forwards this request once, even with a
catalog attached. An offline ISS client rejects network retrieval. For
replay without a client, persist each observation as instrument-scoped
`CustomData` using `ParquetDataCatalog.write_custom_data`. The catalog returns
the latest visible receipt, an empty result before the first receipt, or an
error for a tie at the latest timestamp. Use one identifier without metadata,
dates, limits or other parameters. In Rust, register the types using
`register_moex_settlements()` before decoding catalog data.

Both clocks record receipt. The source digest identifies the projected
securities response. The exchange fields `MINSTEP`, `STEPPRICE`,
`LASTTRADEDATE` and `LASTDELDATE` describe the listing. Preserve the published
dates even for perpetual contracts. RFUD provides `INITIALMARGIN`. ROPD
provides `IMNP`, `IMP`, `IMBUY`, strike, call or put code and underlying.
Missing margin values stay absent. `IMTIME` records the source's Moscow
margin timestamp and can predate receipt by days. Expired listings may
still be returned. Check dates and freshness separately before use.

A snapshot alone establishes neither broker collateral requirements nor
option payment treatment. Never use a fresh listing to backfill earlier
monetary terms or infer clearing times.

For premium options use `provider.load_confirmed_option(snapshot, as_of_ns,
max_reference_age_ns)`. The original broker listing and the ROPD receipt
must both be visible and fresh at valuation. The provider compares the
Moscow last trading date, call or put, underlying, strike, price step and
monetary tick. The monetary tick includes the underlying multiplier once.
The returned native option retains broker expiry and payment terms, and
records the valuation time in `ts_init`. Reference freshness is checked
when building the definition. Refresh it before reuse. This check does
not validate option margin or infer a broker permission to trade.

### Premium option listing history

An option may remain in the broker catalog after it leaves the current
ROPD table. Retain the issue identity and check its individual ISS card.
For European cash-settled premium options on shares and currencies, use
`MoexIssClient::option_description` or the equivalent Python API.

```python
card = await client.option_description("GK80CM7B")
listed = provider.verify_option_description(card, as_of_ns, max_reference_age_ns)
day = card.listed_till
history = await client.option_history("GK80CM7B", day, day)
rows = history.observations_for(card, history_as_of_ns)
```

Use a clock sampled after the respective receipts. The provider checks
the original broker reference against the board listing start, underlying,
direction, strike, multiplier and Moscow expiration date and time. A false
result means the card reports an inactive listing. A mismatch or stale
source raises an error. Neither result grants order entry. Continue to
require the current ROPD grid and broker trading permissions.

The published `listed_till` bounds historical observations even for active
options. It can precede contractual expiry. `observations_for` rejects a
page containing any date outside the reported listing range. Its output
becomes available at the later of the two source receipts. Preserve the
original card and daily archive for reproducibility.

With a configured ISS mapping a strategy can request the same native card
and store it as Parquet custom data.

```python
kind = DataType("MoexOptionDescription", None, "GK80CM7B-SPBOPT.MOEX")
self.request_data(kind, MOEX_ISS_CLIENT_ID, params={"current_snapshot": True})
```

### Cash exercise of premium options on shares

For a European RUB premium option on a TQBR share, retain the native
option definition and its last trading timestamp. After the Moscow day
ends, request the option card and the underlying official closing price.

```python
card = await client.option_description(contract.raw_symbol.value)
close = await client.equity_expiration_close(card, contract)
engine.add_data([close])
```

The Rust entry point is `MoexIssClient::equity_expiration_close`. The
daily history request selects one TQBR trading date and the columns
`BOARDID,SECID,TRADEDATE,TRADE_SESSION_DATE,TRADINGSESSION,LEGALCLOSEPRICE`
with the ISS cursor. Replay the original response bytes and receipt time
through `MoexOptionDescription::equity_expiration_close` in Rust or
`MoexHistoryClient.equity_expiration_close_from_response(card, contract,
response, received_ns, as_of_ns)` in Python.

The explicit contract close records the intrinsic value per share,
floored at zero. The position applies the contract multiplier. The event
uses the exchange expiry time and becomes visible at the latest receipt
of the definition, card and official price. Include that receipt in the
replay interval. A missing payoff leaves an open position unresolved at
expiry with reason `missing-option-close`. An evening trade, a ROPD daily
settlement or a missing official price cannot establish a zero payout.
This calculation models automatic exercise. Reconcile broker cash flows
and any exceptions to exercise separately.

### Futures quotation units

Call `MoexIssClient::futures_description` or
`await MoexHistoryClient().futures_description("APM7")` for the RFUD
security card. A strategy with the corresponding ISS mapping can request
the current or latest visible archived observation.

```python
kind = DataType("MoexFuturesDescription", None, "APM7-SPBFUT.MOEX")
self.request_data(kind, MOEX_ISS_CLIENT_ID, params={"current_snapshot": True})
```

`MoexFuturesDescription.from_response(body, received_ns, secid)` verifies
the RFUD board and security identity. Archive the resulting custom data
with its original receipt time. Compare the instrument, last trade and
delivery dates with the RFUD snapshot before using the card. The fields
`face_unit`, `contract_lot` and `quotation` preserve FACEUNIT, LOTSIZE and
the original UNIT text. The RFUD board listing date (`listed_from`) and
the first trading date in the card (`first_trade_date`) may differ.
Preserve each independently of broker activation. Execution currency can differ from the currency
of broker cash postings. Keep the exchange lot distinct from broker
basicAssetSize, especially for index contracts. A dated specification
must establish how each quoted unit converts to a monetary tick.

### Reused RFUD symbols

ISS can return daily records from a previous contract under today's
short code. A matching SECID, board and instrument identifier alone cannot
establish the issue. Pin a retained security card for every RFUD instrument
in the client with `MoexDataClientConfig(mappings, futures=[card])`. In Rust
wrap the base or cached configuration in `MoexContractDataConfig` before
adding session policies. One card covers all intervals of that instrument.
This mode checks the full candle window and daily requests before cache
access, including offline reads. It also checks current snapshot dates.

For European cash-settled premium equity options, pass `options=[option_card]`
on the same client. In Rust, wrap the base or `MoexContractDataConfig` in
`MoexOptionDataConfig` before applying session policies. Once enabled, each
ROPD instrument needs exactly one card. The client bounds candles and daily
requests to the published listing interval, which can end before expiry.
Use `option_card.settlement_request(start, end, as_of_ns)` to build the
strategy request. A cached daily observation becomes visible at the later
of the archive and card receipts. A refreshed description can extend the
listing and change trading status. It cannot change the underlying, strike,
right, lot, currency or contract dates. Configure the newer card to query
new dates. A board snapshot verifies only the identity fields it publishes.

Use the same strategy for live and catalog requests. Supply a card visible
at the strategy clock. Its first and last trading dates are inclusive
Moscow dates. An earlier board listing date cannot extend that window.

```python
kind, params = card.settlement_request(start, end, self.clock.timestamp_ns())
self.request_data(kind, MOEX_ISS_CLIENT_ID, params=params)
```

For direct ingestion call `history.observations_for(card, as_of_ns)`.
It rejects the entire page on a mismatched issue or an unavailable input.
Both clocks on the bound observations reflect the later receipt.
The history and card retain their original digests and receipt clocks.
Before a direct or catalog-only candle query call
`card.check_bar_window(start_ns, end_ns, as_of_ns)` on its half-open source
window. Client-side checks cannot guard a request served entirely from a
catalog. Raw archives, `observations()` and clients without pinned cards
remain symbol-scoped. Keep separate catalog roots for different issues
under one identifier. These day bounds do not certify intraday sessions.

When a native MOEX futures or option definition is registered, the backtest
engine automatically excludes other issues of the same SPBFUT or SPBOPT
symbol. Register the instrument before loading data. The node applies
the same bounds in both full and chunked replay, before calculating the
replay horizon. Quotes and trades use event time in the half-open lifetime.
End-stamped bars exclude the activation instant and include expiration.
Daily RFUD and ROPD settlements use the Moscow trade date, inclusive of
both boundary dates. A settlement-only node can also read the definition
from the observation catalog without enabling execution for the instrument.

Provide one unambiguous issue per identifier. An instrument revision
that changes the lifetime requires a separate run. A daily archive with
no definition remains symbol-scoped. The lifetime guard does not validate
sessions, infer an intraday trading cutoff or change direct catalog reads.

Historical requests through the data engine use the definition in the cache
at response time. This applies to catalog and client responses before
aggregation, cache updates and strategy callbacks. It covers quotes, trades,
bars, funding rates, depth snapshots and daily settlements. A response
containing only rows from another issue can complete with no observations.
A book or a delta stream outside the lifetime fails the request to avoid
reconstructing a partial book. If the caller requests catalog write-back,
a clipped client response reports a write-back failure and leaves coverage
unchanged. Without a cached definition the history remains symbol-scoped.

A recent book update can leave old orders on the opposite side. The cache
checks the earliest update since a full clear or depth replacement as well
as the latest event. Registering a contract resets a mixed book in place
so the subscription can receive a new snapshot. An older Python pickle
without a lower bound requires a fresh snapshot for dated contracts.
The emulator checks both bounds before using cached levels. The matching
engine skips out-of-window depth and rejects an entire delta batch when
any row falls outside the contract lifetime.

Live and pipeline observations use the same event and settlement bounds.
For dated MOEX contracts, the exchange timestamp cannot exceed the receipt
timestamp. Direct matching engine calls also enforce these bounds for mark
prices, bars, status updates and expiration messages.
The data engine drops out-of-window updates before publication or cache
insertion. With delta buffering enabled, it checks the complete event
at the last record so a rejected prefix cannot leave a partial update.
This also covers prices, Greeks, status and close messages. Status and
close events may occur exactly at expiration.

When the data engine receives a definition for a cached derivative, it
accepts corrections within an overlapping lifetime. A disjoint lifetime
or a change of contract kind requires a separate cache. An unbounded
instrument response with conflicting issues fails before the data engine
applies any of its definitions. A bounded historical instrument request
can still return an earlier issue without replacing the active definition.

### Indicative currency fixings

Call `MoexIssClient::indicative_rates` in Rust or
`await MoexHistoryClient().indicative_rates("USD", "2026-12-29", "2026-12-30")`
in Python. Request the same observations from a strategy with a configured
ISS client or an instrument-independent custom data catalog. For a client
dedicated to currency fixings, use `MoexDataClientConfig([])` or an empty
`MoexDataConfig.instruments` in Rust. Candles and derivative requests still
require an explicit mapping.

```python
kind = DataType("MoexIndicativeRate", None, "USD")
self.request_data(
    kind,
    MOEX_ISS_CLIENT_ID,
    params={"trade_date_from": "2026-12-29", "trade_date_to": "2026-12-30"},
)
```

For direct `BacktestNode` replay, select the currency series explicitly.
The strategy can subscribe with the same `DataType` used for requests.

```python
source = BacktestDataConfig(
    NautilusDataType.Custom("MoexIndicativeRate"),
    DataCatalogConfig(path=catalog_path),
    custom_identifiers=["USD", "CNY"],
)
```

The Rust builder accepts `.custom_identifiers(vec!["USD".into(), "CNY".into()])`.
These names select custom data streams without loading tradable instruments.
Instrument-specific RFUD and ROPD settlements still require instrument IDs.

For a mixed replay, put all three sources in the same `BacktestRunConfig.data`.
Use `instrument_ids` for `MoexFuturesSettlement` and `MoexOptionSettlement`.
Subscribe to each with its full instrument ID as the `DataType` identifier.
The [mixed replay test](../../../python/tests/unit/adapters/russian/test_perpetual.py)
shows a currency fixing arriving between two settlement pages. BacktestNode
orders the records by receipt even when a chunk ends inside a daily page.
A strategy can receive several trade dates at the same clock time.
Preserve the trade date when selecting revisions. Streaming loads files on
demand and can hold several overlapping files in memory. The chunk size
limits replay batches and does not bound the size of an individual file.

For long histories, set a positive `chunk_size` on `BacktestRunConfig`.
The Parquet catalog opens dated files as their time ranges enter replay
and merges overlapping series by `ts_init`. A filter can move the first
matching row past the start time in the filename. The catalog checks the
actual row time before yielding it. The node keeps rows with the same
timestamp together, so a replay chunk can exceed the requested size.

Each open custom data file is decoded as a unit. Memory use depends on the
size and overlap of the files. Split large archives into dated partitions.
Files without a time range in their names must be read up front. A read
failure stops the session, even if earlier chunks have already run.

The identifier is the three-letter base currency. The quote is RUB.
The page covers up to 31 Moscow dates through the current date. A page
can be empty or contain only the first fixing during a session. A fixing
dated after the Moscow receipt instant invalidates the entire page.
Daily settlement queries still require past dates. Published dates,
times and clearing codes are separate from receipt. Both observation clocks
record receipt. With a Unix history cache, the ISS client pins pages for
completed dates by base currency and exact date range. An online request
including today always fetches a fresh page. An offline client rejects
that range and any cache miss. This keeps partial pages out of the index.

To transfer a page between clients, retain the archive digest separately.

```python
client = MoexHistoryClient()
start, end = "2026-12-29", "2026-12-30"
digest, page = await client.indicative_archive("USD", start, end)
history = MoexIndicativeHistory.from_archive(page, digest, "USD", start, end)
rows = history.rows
client.publish_indicative_archive(page, digest, "USD", start, end, cache_directory)
```

Rust exposes the same operations on `MoexIssClient` and `IssIndicativeHistory`.
An empty page retains its receipt and source digest.
Use `MoexIndicativeRate.archive_response` to package a retained response
with its original receipt after checking the raw digest. Never replace
that receipt with the import time. For intraday replay, validate saved pages with `MoexIndicativeRate.from_response`
and write the observations as `CustomData` with the same identifier in the catalog.

Different fixings can yield different monetary ticks. Require independent
contract terms before converting a tick. The adapter does not infer a rate
from matching amounts or relax the RFUD consistency check.

### Choosing published revisions at the strategy clock

A repeated request can return an earlier fixing again alongside a newly
published one. Keep every page in the catalog for audit. In a strategy,
select the latest visible version of each observation before iterating
over a series or comparing consecutive settlement prices.

```python
def on_historical_data(self, data):
    rates = [item.data for item in data if isinstance(item.data, MoexIndicativeRate)]
    self.rates = MoexIndicativeRate.latest_visible(rates, self.clock.timestamp_ns())
```

Rust accepts a slice and a `UnixNanos` cutoff through
`MoexIndicativeRate::latest_visible`. Both APIs return rows ordered by
Moscow fixing date and time, then currency. The same method on
`MoexFuturesSettlement` and `MoexOptionSettlement` orders rows by trading
date and instrument. A missing price on a newer row stays missing.
The cutoff includes a receipt at that exact instant. Identical repetitions
collapse. Conflicting rows at the latest visible receipt, including
different source digests, fail the selection. Pass all candidate receipts
for the requested range together. The method retains their original
timestamps and does not infer a publication time or fill absent dates.

### Indicative conversion of a settlement price

Both RFUD and ROPD observations expose `indicative_price_kopecks` in Rust
and Python. Supply a dated `TermsBook` in Rust or the corresponding JSON in
Python. The tick value must be in the original quotation currency. Select
the fixing using the contract specification and its rate identifier.

```python
kopecks = current.indicative_price_kopecks(
    terms_json,
    effective_ns,
    self.clock.timestamp_ns(),
    fixing,
)
```

For a foreign tick the currency, Moscow date and exact time of the
observation must match the terms and the valuation instant. Omit the
fixing for RUB. The settlement, terms and any fixing must already be
visible to the strategy. Following
[MOEX formula 2](https://fs.moex.com/f/23732/algoritm-rascheta-indikativnoy-varmarzhi.pdf#page=5),
the conversion rounds RUB per point to five decimal places before
multiplying by the price and rounding to kopecks. The result estimates
one contract and leaves broker margin, balances and order checks unchanged.

For the [opening position component](https://fs.moex.com/f/23732/algoritm-rascheta-indikativnoy-varmarzhi.pdf#page=6)
use `indicative_position_kopecks` on either observation type in Rust or Python.

```python
opening_vm = current.indicative_position_kopecks(
    previous,
    terms_json,
    signed_contracts,
    (previous_effective_ns, current_effective_ns),
    self.clock.timestamp_ns(),
    fixing,
)
```

Supply consecutive settlements for the same issue of a future or margined
option. The caller verifies the session sequence and contract type. The
calculation requires dated terms at both instants in the same currency.
It converts both prices with the current point value and current fixing,
rounds each to kopecks, then multiplies the difference by the signed
opening position. An unchanged price in points yields zero even when
the exchange rate changes. This historical estimate excludes intraday
trades, funding and fees and makes no ledger postings.

### Price variation between published settlements

For a constant signed number of native contracts, use
`MoexFuturesSettlement::variation_margin` or `MoexOptionSettlement::variation_margin`
with a dated `TermsBook`. Both Python observation classes expose the same operation.

```python
currency, nanos = current.variation_margin_nanos(
    previous,
    terms_json,
    treatment_json,
    contracts,
    (previous_effective_ns, current_effective_ns),
    self.clock.timestamp_ns(),
)
```

Supply the effective valuation times on the respective Moscow trade dates.
Both receipts must be visible to the strategy clock. Each observation requires
its own published `SETTLEPRICE`. The two sets of monetary terms are resolved
at their respective effective times using information available at the same
strategy clock. Later revisions may therefore affect retrospective calculations.
Use the applicable contract specification to select the treatment and formula,
for example `{"MarginedOption":"DifferenceOfMonetaryValues"}`. RFUD requires
`Futures`, ROPD requires `MarginedOption`, and premium options are rejected.
`PriceDifferenceCurrentPointValue` values the price change at today's point value.
`DifferenceOfMonetaryValues` compares the two separately valued amounts.

This calculation does not establish a clearing schedule, reconstruct intervening
fills or marks, include funding, dividends or fees, or book cash to the account.

### Daily perpetual futures clearing

Supply daily `FuturesClearingMark.perpetual` evidence for a MOEX perpetual
in a calculated RUB backtest. The same mark works in the native futures and
mixed schedules. Existing JSON without this field keeps ordinary clearing
and the original schedule digest. For Rust struct literals use
`perpetual: None` for standard futures and margined options.

Each daily settlement must identify its instrument and session timestamp.
Include the original publication clock and a separate source digest covering
the contract specification and final payments. The parent mark continues
to identify the dated monetary terms. Provide both signed amounts in
**kopecks per contract** after applying the lot and exchange rounding.
Check the historical specification and dividend eligibility. A missing
observation cannot establish a zero payment. Treat an archive downloaded
after a clearing as retrospective evidence only.

```python
mark["perpetual"] = {
    "instrument": mark["instrument"],
    "at": session["at"],
    "available_at": publication_ns,
    "source_sha256": settlement_digest,
    "funding_kopecks": 3005,
    "dividend_kopecks": 7860,
}
```

For a final publication in RUB per underlying unit, use
`moex::PerpetualSpecification::settlement` in Rust. Python exposes
the same conversion through `MoexFuturesHistory.perpetual_settlement_json`.
The operator authenticates two inputs. The specification covers the
inclusive Moscow trade date and identifies the contract multiplier.
The fixing covers both signed unit amounts, including explicit zeroes.
Both sources must be available by the clearing boundary. Supply canonical
decimal strings to keep the conversion exact.

```python
specification = {
    "secid": "IMOEXF",
    "from": "2025-01-01",
    "till": "2025-01-31",
    "units_per_contract": 10,
    "midpoint": "reject",
    "available_at": specification_ns,
    "source_sha256": specification_digest,
}
fixing = {
    "secid": "IMOEXF",
    "trade_date": "2025-01-10",
    "funding_rub": "3.0048",
    "dividend_rub": "7.86",
    "available_at": publication_ns,
    "source_sha256": fixing_digest,
}
mark["perpetual"] = json.loads(
    MoexFuturesHistory.perpetual_settlement_json(
        json.dumps(specification), json.dumps(fixing), session["at"]
    )
)
```

The converter accepts clearing on the trade date or the following Moscow
date to accommodate midnight. Supply the actual clearing timestamp.
Funding rounds to the nearest kopeck per contract. Use `reject` to stop at
a half-kopeck unless the documented rule supports `nearest_even` or
`away_from_zero`. For a dividend adjustment that leaves a fractional
kopeck per contract supply the independently confirmed final payment.
The resulting source digest binds both inputs and the clearing clock.

For retrospective analysis call `history.funding_kopecks(json.dumps([specification]))`
on a Python RFUD history or `IssFuturesHistory::funding_kopecks` in Rust.
This computes signed funding only. Historical `QTY` measures the last
trade. Never infer the historical multiplier from that field, a broker
order lot or the current listing.

Include the field consistently for every daily mark of that instrument.
Use one boundary per clearing day. Start with a flat book and include the
next daily publication after closing a carried position. The journal
subtracts funding on the current signed quantity and adds the dividend
adjustment on the previous clearing quantity. This pays an eligible closed
cycle once. Same-day additions earn no prior dividend. A reversal starts a
new cycle with its own funding exposure.

The [MOEX perpetual futures guide](https://www.moex.com/media/files/rynki/4643-gid-vechnye-fyuchersy-dekabr-2026.pdf#page=13)
gives an IMOEXF example with a three-day gain of RUB 1,218.23. The native
wallet realizes RUB 730 on the closing fills and RUB 488.23 through
clearing. `Portfolio.posted_variation_margin` reports the latter amount.
Adding the closing gain again to wallet equity would double count it.
The Python engine and node test covers both sides of this example in
`python/tests/unit/backtest/test_backtest_engine_statistics.py`.

### Clearing attribution for mixed strategies

Read `FinancialProjection::clearing_postings()` or the
`MixedRunReport.clearing_postings` vector for calculated clearing cash
in revision order. Financial archive recovery reconstructs this view
from accepted events. The original receipt and archive formats are
unchanged. Broker-reported cash and closing fills are outside this view.

In Python, read `accounts[0]["clearing_postings"]` from the decoded
`engine.mixed_run_reports_json()` or the matching BacktestNode result
summary. Each row identifies the position, native instrument, currency,
quantity and settlement time. Exact monetary fields are decimal integer
strings in nanounits. The signed `net_nanos` already includes
`variation_nanos` minus `funding_debit_nanos` plus `dividend_credit_nanos`.
A zero quantity can still have a dividend credit for a previously closed
cycle. Never apply the reported amounts to the wallet again.

The same report exposes `max_committed_collateral_nanos` in Rust and
Python. It records the largest required collateral in base currency across
acknowledged wallet changes and portfolio samples, including order reserves
that disappear before the next sample. A rejected change or a temporary
state inside one atomic operation cannot increase it. This is a cash
requirement, which can include non-futures obligations in a mixed account.
A legacy checkpoint without this history yields `None` in Rust and `null`
in JSON even after additional observations.

See the [Python calendar spread example](../../../examples/live/russian/calendar_spread.py)
and [research workflow](../../../nautilus-mcp/README.md#moex-futures-spreads)
for a fill-dependent roll using individual contract books on one account.

### Futures wallet transfers

For an isolated derivatives account use
`DatedFuturesClearingModule::with_cash_adjustments` or the
`cash_adjustments` list in `HistoricalFuturesReplayConfig`. Existing JSON
without this list loads with an empty schedule. Rust struct literals need
`cash_adjustments: vec![]` when no movements are scheduled. Use the same
deposit object as above in Python.

```python
futures_config["historical"]["cash_adjustments"] = [deposit]
engine.add_futures_strategy_replay_json(json.dumps(futures_config), contract)
```

All movements must occur after the opening and no later than the end of
the run. At the same timestamp, due premiums and order expiry precede
cash adjustments. The module processes adjustments in input order before
new reservations, fills and clearing. A debit must leave enough collateral
for positions, premiums and outstanding orders. Record a tax debit only
once. Neither a tax rate nor a tax base is inferred.

The report returned by `engine.futures_run_reports_json()` includes the
signed `net_transfers_nanos` for each account. Cash, margin and economic
equity reflect the actual wallet. The analyzer subtracts funding from
performance. With equity sampling enabled, the peak and absolute
drawdown are also measured net of transfers. Marks are still required
to value open positions.

### Scheduled runs through BacktestNode

To run the same futures strategy through the node, pass
`(FuturesStrategyReplayConfig, FuturesContract)` to the Rust
`BacktestRunConfig` builder's `futures_strategy` method. In Python the
first element is the same JSON accepted by the engine. Supply a catalog
feed of order book deltas scoped to that contract. For individual L3
updates without batch boundaries, set `batch_deltas=False` on the feed.

```python
run = BacktestRunConfig(
    venues=[],
    data=[feed],
    start=start_ns,
    end=end_ns,
    futures_strategy=(json.dumps(futures_config), contract),
    raise_exception=True,
)
node = BacktestNode([run])
node.build()
node.add_strategy(run.id, strategy)
(result,) = node.run()
reports = json.loads(result.summary["futures_run_reports_json"])
node.dispose()
```

The strategy ID must match the configuration. Chunked runs require a
catalog feed. The node retains the same final time across chunks so
the opening, UTC midnight and closing valuations remain independent
of feed boundaries. When streaming a sampled futures strategy directly
through the engine, pass the same explicit end time on every call.

For a fixed execution history, use `historical_futures` or
`historical_mixed` with the corresponding historical configuration
(struct in Rust, JSON in Python). Leave `venues` and `data` empty,
set explicit start and end times and omit the strategy and chunk size.
Each run accepts one schedule. The node retains the exact report in
`result.summary` under `futures_run_reports_json` or
`mixed_run_reports_json` after the engine is disposed.

### L2 observations and executable L3 orders

In a scheduled futures or mixed strategy, use the standard
`subscribe_book_depth(instrument_id, BookType.L2_MBP, depth=10)`
and `on_book_depth` callback with recorded `OrderBookDepth` data.
Pass a scoped `BacktestDataConfig` of type
`NautilusDataType.OrderBookDepth`. Preserve the original event and
receipt times. A snapshot with no event time or one received before its
event is rejected. Store snapshots with
`ParquetDataCatalog.write_order_book_depths` so they remain distinct from
executable order deltas.

Futures strategies can also consume quotes, trades, external bars and
end-of-session prices for their contract. Include one L3 order delta
feed for execution when supplying catalog data to the futures node.
Clearing, settlement and expiry remain part of the financial schedule.
Snapshots and other observations reach the strategy at their receipt
time without adding executable liquidity.

### Trading status in ordinary backtests and local sandbox

The simulated exchange and the local sandbox use the complete
`InstrumentStatus` for continuous matching. An explicit `is_trading=false`
prevents opening even on a `PRE_OPEN` or `TRADING` message. An unavailable
instrument closes. Quoting, pre-cross and cross phases pause continuous
execution. The original observation still reaches subscribers. A neutral
action with no trading flag leaves the ordinary matching state unchanged.
A subsequent `TRADING` with no prohibition allows new orders. This does
not simulate auction price formation or change broker order permissions.

For L1 and L2, a transition from a non-trading state to an explicit
`TRADING` with `is_trading=true` invalidates the previous executable
prices. Working orders remain active. Incoming quotes, depth snapshots,
trades and bars must have event and receipt times at least as recent as
the reopening event and its receipt. A repeated open observation during
trading leaves current prices intact. For L2, incremental updates restore
only the prices they report. A replacement beginning with a snapshot clear
stays private to the matching engine until the last row. A late batch with
pre-open timestamps cannot replace the fresh book. Action-only updates
and L3 books keep their existing continuity rules.

When streaming a catalog, an instrument status can arrive in an earlier
chunk than the first book. A depth venue still requires a book for that
instrument by the end of replay.

### Trading status in scheduled strategies

Add an `InstrumentStatus` catalog feed to the futures or mixed run and
use `subscribe_instrument_status` and `on_instrument_status` as in the
live strategy. The engine applies each change to that instrument before
the callback. Until the first status, existing calendar rules apply.
Include a status at the beginning of the data window to represent an
initially closed instrument.

Only `MarketStatusAction.TRADING` without an explicit negative trading
flag opens continuous matching. Auctions and unknown states suspend it.
New submissions and modifications are denied while the instrument is
paused. Cancellation, expiry, clearing and unrelated instruments remain
active. On reopening, an update must be at least as recent as the opening
event and must arrive no earlier than the opening notice before the book
can supply executions or forced reductions. Regressing times, conflicting
states at one event time and unsupported short-sale restrictions stop
replay. A status message does not simulate an auction uncrossing.

### Mixed financial schedules

Pass a `MixedStrategyReplayConfig` and native instruments to the Rust
`BacktestRunConfig` builder with `.mixed_strategy((replay, definitions))`.
Python accepts the same versioned configuration as JSON and a list of native
instruments. The schedule supplies depth, fees, terms, settlement evidence,
clearing and portfolio marks. Use explicit nanosecond boundaries and one
strategy matching the configured ID. The scheduled venue owns the wallet,
so leave the ordinary venue list empty.

For ordinary MOEX venues, RiskEngine and the simulated exchange enforce
the listing lot when present. Submit quantities in base units. Quote
amounts cannot guarantee whole lots and are denied. For amendments,
both the requested total and the remaining quantity must be whole lots.
On a lot change the matching engine cancels incompatible resting orders
and preserves prior fills. For example, if 10 of 40 units have traded
and the lot increases from 10 to 20, the remaining 30 units cannot trade
as whole lots. Other venues retain their existing odd-lot behavior.

To replay a listing revision in Python, register the initial instrument
with `BacktestEngine.add_instrument` and pass the revised native instrument
to `engine.add_data([revision])`. The replay applies it at its receipt time.
This uses the Rust `Data::Instrument` path and retains the restrictions on
changing definitions in dedicated settlement replays.

After an observed MOEX lot, tick or precision change,
`cache.order_grid_change(instrument_id)` returns the event and receipt
time bounds in nanoseconds. Both must be met by a trigger observation.
A refresh with unchanged terms leaves these bounds intact. The cache
tracks changes during the current run and clears them on reset.

For tick replay with a latency model, set
`BacktestEngineConfig(settle_on_command_arrival=True)` in Python or
`.settle_on_command_arrival(true)` on the Rust engine config builder.
The venue starts the latency interval when it receives the command,
including after a local stop release. Between ticks the kernel processes
arrivals against the prevailing book. Market data at the exact arrival
timestamp retains its usual priority. To deliver a fill callback after the
last tick, include its arrival in the run's explicit end time.
The default continues to settle
delayed commands on instrument data or regular timers.

For local stops, the trigger source and the traded instrument can differ.
The emulator checks both time bounds on each and calculates trailing
offsets in ticks of the current trigger source. A later grid change also
blocks an earlier release waiting in the risk or execution queue.
The simulated venue checks both instruments again on arrival. A local
release from before a halt cannot enter a reopened session, even with
a fresh quote at the destination.

For cached SPBFUT and SPBOPT contracts, activation is inclusive and
expiration is exclusive. A local trigger requires an observation from
within both lifetimes. The emulator checks both contracts at release,
including when it uses a cached price. An expired source cannot release
a held order. The order remains available for cancellation.

Risk and execution check contract lifetimes at decision time and again
when processing the command. An emulated order uses its release time
for this check. The simulated exchange checks the source again after
latency. This guard covers submissions and amendments, including batches,
and leaves cancellations available. It uses the registered contract
lifetime and does not infer a session cutoff from a delivery date.

When a sandbox matching engine starts after the feed, it restores the
cached trading phase, pending status gap, order type permissions and
MOEX grid boundary before accepting orders. Untimed last-price checkpoints
cannot establish freshness across these transitions.

The simulated exchange checks quote, trade, depth and bar quantities
against that lot before using them for execution. Trade bars and paired
bid and ask bars distribute their volume in whole lots. A change to the
required lot clears cached market liquidity before matching resumes.

For MOEX orders, the native definition and the dated terms must agree
on settlement currency, price tick, quantity increment and exchange lot.
A quantity increment of one share can coexist with a ten-share lot.
Use native units for the order quantity. The admission check also applies
to replacements and emulator releases. Recovery checks the definition
against the terms of each working reservation before restoring the wallet.

For a locally emulated DAY or GTD limit, supply the trigger feed separately
from executable depth. For example, use `emulation_trigger=TriggerType.BID_ASK`
with `strategy.order_factory.limit_if_touched` and add native quotes for the
same instrument. The quote can release the order. Only executable depth can
fill it. Mixed admission checks the transformed limit against its local event
history and applies the session and collateral rules at release. A premium
option reserves the outstanding premium and fees after each partial fill.
A checkpoint can retain an accepted or partially filled release. It can
also retain standalone local stop-limit, limit-if-touched and trailing
stop-limit orders triggered by quotes on the same instrument. The cache
restores order history and trailing activation before the native emulator
reactivates held orders. Capture rejects unsupported local instructions.

### Mixed strategy depth from Parquet

For each instrument whose executable L3 book comes from the catalog,
replace `MixedReplayAction::EnableAutoMatch` with
`MixedReplayAction::EnableCatalogMatch` using the same fee policy
and remove all `MarketDelta` actions for that instrument. The JSON
key is `enable_catalog_match`. Add one scoped `OrderBookDelta` feed
per instrument to the run configuration. Instruments may share a feed.
Other instruments can continue using scheduled depth. When using
`BacktestEngine` directly, add the same deltas via `add_data`.

Catalog records must have strictly increasing source sequences per
instrument. The executable book rejects price levels (`F_MBP`), top
of book (`F_TOB`) and snapshot orders (`F_SNAPSHOT`). A native initial
clear may carry the snapshot flag. Use the broker's aggregated L2
snapshots for observation only. Do not remove flags or synthesize
individual orders to replay these snapshots as L3 liquidity. A batch is applied in full before matching. The strategy
receives the original feed and simulated fills consume only executable
liquidity. Keep point-in-time settlement publications in the financial
schedule.

### Funding a mixed portfolio

To schedule RUB funding or taxes on this shared wallet, use
`MixedReplayAction::CashAdjustment(DatedCashAdjustment)` in Rust. Python
can reuse the deposit object from the previous section in the historical
actions of the mixed replay configuration.

```python
replay["historical"]["actions"].append({"cash_adjustment": deposit})
config = BacktestRunConfig(
    venues=[],
    data=[],
    start=start_ns,
    end=end_ns,
    mixed_strategy=(json.dumps(replay), definitions),
)
```

Each movement needs a unique event ID and a source digest. Use signed
amounts for transfers and negative amounts for taxes. A withdrawal must
leave enough collateral for open positions and reservations. Keep the
opening balance inclusive of all earlier flows and schedule movements
strictly after registration. The module assigns financial sequence
numbers as strategy orders and funding events occur.

`net_transfers_nanos` in each JSON sample is cumulative from registration.
Reported cash and equity include funding. Performance deducts changes in
external capital from the first valuation that includes them. Tax remains
an expense. The next interval uses the actual previous equity as its
denominator. Sample returns are compounded for the total return and
percentage drawdown. Monetary drawdown uses cumulative profit in integer
nanorubles. Schedule a sample at each transfer to avoid combining it with
later price changes. Daily portfolio statistics use daily closing values,
so intraday sampling can produce different returns. Recovery validates
transfer receipts against the schedule and cumulative amounts against
the sample history.

For strategies driven by market observations, pass standard
`BacktestDataConfig` entries in `data` for quotes, trades, explicit external
bars or session closes on instruments in the inventory. For session closes,
use `NautilusDataType.InstrumentClose` and subscribe with
`subscribe_instrument_close`. The catalog must contain only `EndOfSession`
events with a nonzero exchange timestamp at or before the observation time.
Settlement and expiry come from the financial schedule.
The data engine delivers observations at initialization time. The financial
module matches orders against the selected L3 source and values positions using
scheduled marks. Quotes, trades and bars alone cannot fill an order.
Set `chunk_size` to stream observations. Rows sharing a timestamp stay
together. Settlement and valuation continue to the configured end even
when the catalog ends early or the query returns no rows.

Checkpoint capture supports empty `data`, quotes, trades, externally
aggregated bars, status updates, session closes, L2 snapshots and L3 deltas for
scheduled instruments, with or without `chunk_size`. Rust and Python
also accept these rows through `BacktestEngine.add_data`. Use complete L3
frames with data engine delta buffering disabled. The checkpoint preserves
the managed L2 or L3 book seen by the strategy separately from executable
depth, including the volume already consumed by simulated orders.
Use `subscribe_book_depth(..., managed=True)` to retain the L2 levels
in the cache. L2 snapshots remain observations even when their prices
are better than the executable L3 orders.

Retrieve the requested checkpoint after the run completes successfully.
The engine collects the remaining rows across chunks, so memory usage
grows with the remaining input. The serialized limit is 1.5 GiB.

For recovery, leave `data` empty and omit `chunk_size`. The engine restores
cached quotes, trades, external bars, status history, the latest session
close and managed books before strategy startup without publishing past
callbacks. Trading restrictions and the reopening time survive eviction
of older statuses from the cache. Liquidity must still meet both event and
receipt time checks after reopening. Keep cache capacities large enough
for the saved histories. Internal bar aggregation state is outside the
checkpoint. The engine replays the remaining rows in their original order,
including ties across streams, without reopening the catalog.
The example below captures a run using only scheduled data.

```python
import json

from nautilus_trader.backtest import BacktestNode
from nautilus_trader.backtest import BacktestRunConfig

config = BacktestRunConfig(
    venues=[],
    data=[],
    start=start_ns,
    end=end_ns,
    mixed_strategy=(replay_json, instruments),
    mixed_checkpoint_at=boundary_ns,
    raise_exception=True,
)
node = BacktestNode([config])
node.build()
node.add_strategy(config.id, strategy)
(result,) = node.run()
report = json.loads(result.summary["mixed_run_reports_json"])
saved = node.take_mixed_strategy_checkpoint(config.id)
```

Check each account's completion, failure and default fields. The report
stores monetary nanounits as decimal strings. Settled and pending dirty bond
values each include their clean and accrued components. Pending cash is the
separate contractual obligation. Earlier checkpoints without a breakdown
report null components. The same summary is available from the engine.

The same run populates native `Portfolio.snapshots(account_id)` and
`Portfolio.statistics()`. For a completed node run, read
`result.stats_pnls["RUB"]["PnL (total)"]`. Rust exposes
`Portfolio::snapshots` and `Portfolio::try_analyzer`. The opening snapshot
is visible at strategy startup. Later samples appear on the portfolio
event topic after their scheduled valuation and wallet reconciliation.
Between samples, `build_snapshot` returns no current valuation. Use
`snapshots` for timestamped history. Carried prices and rates within
the freshness budget set the stale flag and identify the affected
instruments or currencies.

A strategy can read `self.portfolio.net_position(instrument_id, account_id)`
inside `on_order_filled`. The unfiltered call and long, short and flat checks
use the same signed quantities. Rust exposes `Portfolio::net_position` and
`Portfolio::net_position_for_account`. Quantity changes become visible on
acknowledgement of the financial wallet, before order notifications and
independently of scheduled valuation. A pending bond purchase increases
exposure and a sale reduces it while cash and legal title remain subject to
settlement. Recovery restores the committed quantities before strategy
startup. This integration does not create generic cache position cycles.

For mixed replay and the isolated bond ledger, Python strategies can call
`self.portfolio.dated_positions(self.strategy_id)`. Rust strategies call
`self.portfolio().dated_positions(&strategy_id)`. Each row contains an account,
instrument, position ID and signed decimal quantity. Rows are sorted by
account, instrument and position ID. A cached opening fill must confirm
the native owner. An empty result cannot establish that an entire account
is flat, since imported balances without matching orders have no strategy
owner. Use `closable_bond_positions` to check settled title before a sale.

The market-only helper `close_all_positions` rejects matching dated positions
before sending orders. Submit explicit reduce-only limits with their position
IDs and the route's supported time in force. For a full close, Rust and
Python strategies can call `close_position_limit` with the account, position
ID, limit price and time in force. Supply a future expiry only for GTD.
This helper resolves the side and exact size from the portfolio or native
cache, checks the original execution route and submits through the usual
risk path. It rejects active orders on the same position, mismatched ownership,
missing fill history, unavailable bond title and quantities that need rounding.
The resulting order can still be denied. Wait for execution before
starting a managed stop, which cancels working orders. The market exit timer
counts open dated positions even when there are no generic cache positions.
The configured attempt limit still ends the exit and reports the remaining
count in the warning. Check holdings in `post_market_exit` before assuming
the strategy has closed all positions.

Trade-date quantities are tracked by account and instrument. The unfiltered
net includes positions from other accounts in the native cache. Opposite
quantities on separate accounts can cancel in the aggregate while both
accounts remain open. Closing or redeeming one account's holding preserves
the others. A financial account cannot also supply native open positions.

At a scheduled valuation, standard Rust and Python portfolio queries expose
realized, unrealized and total PnL by instrument and account in RUB.
`net_exposure` uses the magnitude of the signed instrument value and
`net_exposures` sums those magnitudes. `mark_values` sums signed values,
including accrued interest on bonds and derivative notionals.
`bond_mark_values(account_id)` returns a pair of money amounts for the
whole account, clean value first and accrued interest second. The pair
includes signed pending trades at a current simulation sample. A stale
sample, a subsequent fill or a legacy sample without components makes
the breakdown unavailable. Broker accounts require a reconciled position
and a current mark for every bond. Amounts retain sub-kopeck precision.

For open broker positions, the portfolio requires a visible native bond
definition in the settlement currency. Marks expire at the earlier of the
contractual maturity and the first instant beyond the broker freshness
window. Confirmed realized PnL remains available while redemption is
pending. The risk engine checks definition availability, maturity, currency,
lot and price grid on new reported orders, lists and replacements. A direct
submission must match the initialized order in the native cache. After local
emulation it must match the transformed order at release. Cancellation
and reconciliation remain available after maturity.

An unresolved submission, modification or cancellation on the same account
blocks a new broker-reported bond order or list. A replacement can proceed
with its own pending updates when each target has only the matching command.
A partial batch cannot reuse another target's reservation. The T-Bank cash
and class clients check the account again before scheduling a replacement.
The class client also checks the remaining commands after each confirmed
change. An order on another account does not block this check.

For one issue, use `self.portfolio.bond_mark_values(account_id, instrument_id)`
in Python or `Portfolio::bond_mark_values_for_instrument` in Rust. This reads
the same account observation, without requesting a new broker price. The
instrument filter still requires complete account evidence. Unknown issues
and older snapshots without instrument attribution return `None`. Mixed
reports retain the settled and signed pending clean and accrued components
in each marked bond's `instrument_values` row. A detached coupon receivable
remains separate from accrued interest.

`equity`
includes the financial result of futures without adding their notional.
The report stores `instrument_values` as decimal strings in RUB nanounits.
Currency-level corporate losses reduce account realized PnL. FX on cash
is reported separately and included in equity.

Queries require the current observation timestamp and financial revision.
A fill invalidates an earlier valuation even at the same timestamp.
Instrument PnL and exposure are unavailable for older samples without
a breakdown. Price overrides and alternate reporting currencies are
unsupported for this valuation.

For decisions based on published valuations, subscribe to
[portfolio snapshots](../../../docs/concepts/portfolio.md#subscribe-to-portfolio-snapshots)
using the replay account ID. The strategy receives the same native
`PortfolioSnapshot` type for mixed valuation samples and scheduled live
observations. A strategy timer at the sample timestamp may run before
the sample is committed. A subscription does not alter the configured
sample times, availability of marks or broker reconciliation.

Ending equity includes marked assets, pending settlement, claims and FX.
Native balances and margin locks stay separate. The analyzer counts
translated foreign cash once and keeps other venues' balances in their
own currencies. Daily returns use standard portfolio sampling rules.
Individual closed-trade statistics still require native position cycles.
Recovery reinstates the committed sample history before strategy startup
without sending past events again. Reset clears that history.

Capture at a scheduled boundary after due settlement and notification
delivery. Working and partially filled DAY or GTD orders can remain open.
Recovery reconciles their scoped order and position identifiers, original
instructions, event histories and remaining quantities with reservations.
Only future fills trigger new callbacks.

For a mixed strategy, use `cancel_order`, `cancel_orders` for one instrument,
or `cancel_all_orders` with the default strategy scope. The batch validates
ownership and request identities before routing. Each cancellation then
commits separately. Unsupported parameters cause a local denial. A saved
order history must pair each pending cancellation with its own denial or
committed confirmation. Recovery preserves earlier partial fills without
repeating cancellation callbacks. Venue-wide cancellation is unavailable.

Version 2 saves order and order-list generator counts per strategy, including
unused IDs. It restores these before the strategy load hook. The native
risk engine rebuilds independent submission and modification windows from
accepted orders and acknowledged updates. Keep the same configured rates
on restart. Older checkpoints have no modification history. The stricter trading state and
lower per-instrument notional limits apply if the new configuration differs.
Version 1 lacks generator counters and risk settings. Its admission history
still counts against the configured rate. Use a new capture before relying
on deterministic ID continuity or restoration of dynamic limits.

An unreached timestamp returns `None`. Persist the checkpoint bytes and retain the digest,
revision and timestamp independently. For a fresh node use the same replay,
inventory, trader and strategy ID, set `start` to the captured timestamp,
omit `mixed_checkpoint_at` and pass `mixed_resume=(checkpoint, digest, revision)`.
Rust accepts `MixedStrategyResume` and exposes the captured bytes and digest
on the engine. Implement strategy save and load hooks and restore future
timers and subscriptions at startup. The current strategy route supports
DAY and GTD limits. It requires the scheduled input schema.

When a snapshot triggers a limit order, the published valuation precedes the
order. A checkpoint at that timestamp includes the subsequent reservation
and any fills against visible depth. If only the reservation changed, the
checkpoint also preserves the reservations used for the published valuation.
Recovery checks the restored wallet against current orders and keeps the
original observation in history. It does not publish that trigger again.
Subscribe again in `on_start` for subsequent observations.

For a single order, omit the position ID to use the standard NETTING ID
for the instrument and strategy. The financial module checks ownership
before reservation and publishes the ID to the cache on acceptance.
Rejected orders receive no inferred ID. Partial fills, changes and
checkpoint recovery retain the same ID. An explicit ID selects a specific
cycle. Independent list legs without an explicit ID keep separate cycles.

The native strategy routes registered by `register_bond_strategy_route`
and `add_futures_strategy_replay` use the same default for single orders.
The Python futures API exposes `add_futures_strategy_replay_json`.
The bond ledger permits one active reservation per cycle. A second order
cannot reserve the same NETTING position while the first is working or
its fills await settlement. Use distinct explicit IDs for independent
bond cycles. Low-level financial commands without a native cache still
require an explicit position ID.

### Single-bond strategy replay

Rust callers can pass a `BondStrategyReplayConfig` and a native `Bond` to
`BacktestEngine::add_bond_strategy_replay`. Python accepts the same serialized
configuration and definition. Choose one of these entry points and add the
same strategy to the engine or the built node.

```python
engine.add_bond_strategy_replay_json(config_json, bond)

run = BacktestRunConfig(
    id="bond",
    venues=[],
    data=[feed],
    start=start_ns,
    end=end_ns,
    bond_strategy=(config_json, bond),
    raise_exception=True,
)
node = BacktestNode([run])
node.build()
node.add_strategy("bond", strategy)
```

The schema is `nautilus-bond-strategy-replay/v1`. Supply `dataset`,
`strategy_id`, optional `client_id`, `book_type`, `opening`, dated `terms`,
`settlements`, `order_fee`, `fee_available_at`, `fee_source_sha256` and
`max_depth_age_ns` (up to 120 seconds). Both cash amounts use `currency`
(RUB) and integer `amount_nanos`. The fixed fee is charged on the first
fill of each order. Set `partial` to true to permit multiple slices.

Use a single feed for this issue. Select `L1_MBP` with QuoteTick data or
`L3_MBO` with individual order deltas. L1 quotes require increasing exchange
timestamps, positive whole lots and an uncrossed spread. A price refresh
preserves the consumed volume on that side. A change to the opposite price
does not replenish it. Matching uses the source timestamp to check age
and the arrival timestamp to schedule execution. A new or modified L1 order
can first execute on a strictly later quote arrival. This prevents a strategy
from consuming the observation that prompted its order.

Each settlement row uses the mixed replay fields `instrument`, `terms_id`,
`trade_at`, `settlement_at`, `available_at`, `accrual_source_sha256` and
`accrued_per_bond`. Supply one row per command or execution timestamp that
requires pricing. Future publications and duplicate timestamps are invalid.
Without a row at the current clock a new reservation or replacement fails
and an outstanding order cannot fill. Use GTD limits with expiry before
settlement. Wait for settled title before issuing a reduce-only sale.

For non-streaming runs optional `equity_sampling` accepts `max_age_ns`
and an array of independent `PublishedBondQuote` values in `marks`.
Provide visible marks at UTC boundaries and the run end for open positions
and pending deliveries. Without sampling, use the account and order events
to verify balances and fills. No mark is inferred from an execution.

### Reducing exposure during a scheduled replay

Use `engine.set_trading_state(TradingState.REDUCING)` or, after building
a node, `node.set_trading_state(run_config_id, TradingState.REDUCING)`.
Inspect `engine.trading_state` or `node.get_trading_state(run_config_id)`.
Rust callers can use `engine.kernel().risk_engine` on the selected engine.

Submit a DAY or GTD limit with `reduce_only=True`. A single order without
a position ID targets the strategy's NETTING position. For a different
cycle, pass the original `position_id` explicitly.
The mixed route checks the strategy, instrument, side and remaining size of
that cycle. Existing title, collateral, rate and monetary limits still apply.
Pending bond purchases cannot fund a sale before settlement.

On dedicated bond replays and simulated LiveNode cash accounts, use a GTD
or scheduled DAY reduce-only sale in REDUCING. The risk engine requires a matching opening
fill on the original route and enough settled, unreserved title in the same
cycle. An existing reduce-only sale can be repriced or reduced in size.
A halted engine denies new submissions. Cancels remain available in
either state.

The strategy can declare marks for its registered instruments before
knowing which trades will fill. Valid scheduled security marks for flat
instruments do not add exposure. All supplied marks retain their time,
terms and duplicate checks. Independent FX marks still require an actual
conversion.

In scheduled replay, a strategy limit or replacement can execute against
retained L3 depth between updates. The engine checks the book at command
time after applying updates for that timestamp. Depth at the configured
`max_age_ns` boundary is eligible. Older depth cannot fill the order.
This applies to stocks, bonds, futures and options in the mixed account.
The fee, margin, settlement and expiry checks still apply.

### Bond settlement publications

For a single eligible trade timestamp, use the existing
`bond_settlement_evidence` action. For an explicitly published interval of
unchanged settlement economics, Rust accepts
`MixedReplayAction::BondSettlementWindow`. In Python, append the following
action to `historical.actions` in the same strategy configuration.

```python
actions.append(
    {
        "bond_settlement_window": {
            "evidence": {
                "instrument": str(bond.id),
                "trade_at": first_eligible_ns,
                "settlement_at": settlement_ns,
                "available_at": publication_ns,
                "terms_id": terms_id,
                "accrual_source_sha256": source_digest,
                "accrued_per_bond": str(accrued_per_bond),
            },
            "end_exclusive": first_ineligible_ns,
        }
    }
)
```

The first eligible time is inclusive. The publication must be available
by then. The exclusive end must be later than the start and at or before
settlement. Intervals for one instrument can touch but cannot overlap,
including with single timestamps. Leave gaps where evidence is unavailable.
Use a new publication whenever the settlement date, terms or accrued
interest changes. A current valuation snapshot cannot establish these
conditions for a future settlement.

Orders and replacements use the publication covering their command time.
Each execution retains its own trade time and the original publication
time. The schedule supplies accrued interest per security in settlement
currency. Executable clean prices still come from historical L3 depth.
The interval grants no trading permission and cannot extend a DAY order.

### Ownership checks for reducing orders

On the standard RiskEngine route, a reduce-only exit in the reducing
state must identify an open position for the same trader, strategy,
account and instrument. The submitted quantity uses instrument units
and cannot exceed the position. The execution client must agree with
the order's cached route when one exists. Omitting the client uses the
venue route or its default.

The same checks apply to the exit exception when a required cache writer
is unavailable. A released stop is checked against the market or limit
order produced by OrderEmulator. Unavailable execution streams still
block submission. The broker adapter can impose additional reconciliation
requirements.

For HEDGING, ExecutionEngine also checks the position before dispatch
during active trading. An existing position must belong to the same
trader, strategy, execution account and instrument. The check covers
explicit position IDs, cached order links and links inherited from a
parent on the same instrument. A conflict on one leg denies the entire
list before the execution client receives it. An unused custom position
ID can still start a new hedging cycle. Linking an order to an existing
position leaves the position's strategy and venue unchanged in the cache,
including when execution denies the request.

The Rust and Python Strategy APIs check both trader and strategy IDs
on submission, modification and cancellation. An order cannot replace
a local order belonging to a different owner. Lists are checked before
cache insertion and before market exit can publish denials. Batch changes
and cancellations validate every owner before the first pending event.

### DAY limits across mixed replay and cash execution

For standalone DAY orders, the same Rust or Python strategy can omit the
position ID in mixed replay and with the T-Bank cash client in sandbox or
production. For a reduce-only sale, native Strategy submission binds the
open NETTING position to the routed client before RiskEngine receives the
order. The trader, strategy, instrument, account and opening client must
match. A missing or mismatched position fails submission before caching.
The cash client still verifies the retained opening trade and remaining size.

Explicit targets retain precedence. Linked orders, order lists and execution
algorithms keep their own routing rules. A direct cash execution command
for a reduction still requires its target and matching cache links.
Rust exposes `nautilus_common::cache::netting_position_id(instrument_id, strategy_id)`.
Python exposes the same function in `nautilus_trader.common`. Use the
execution configuration's `account_id` for Portfolio and cache queries.
Rust callers can derive it from `tbank::Environment::account_id`.

```python
from nautilus_trader.model import OrderSide, TimeInForce


def submit_cash_limit(self, instrument_id, quantity, price, closing):
    order = self.order_factory.limit(
        instrument_id,
        OrderSide.SELL if closing else OrderSide.BUY,
        quantity,
        price,
        time_in_force=TimeInForce.DAY,
        post_only=False,
        reduce_only=closing,
    )
    self.submit_order(order)
```

The same order in a Rust strategy uses the standard order and submission
builders. Each builder needs its own `.call()`. The second call invokes the
strategy's existing `submit_order` hook, including any override.

```rust
let side = if closing { OrderSide::Sell } else { OrderSide::Buy };
let order = self
    .order()
    .limit()
    .instrument_id(instrument_id)
    .order_side(side)
    .quantity(quantity)
    .price(price)
    .time_in_force(TimeInForce::Day)
    .post_only(false)
    .reduce_only(closing)
    .call();
self.submit_order_with(order).call()?;
```

For mixed replay, supply a `day_session` action for each instrument and
trading day in `historical.actions`. Its fields are `instrument`, `opens_at`,
`closes_at`, `available_at` and `source_sha256`. Use Unix nanoseconds and the
lowercase SHA-256 digest of the calendar source. The schedule must already
be available at the open. Windows cannot overlap or extend past the last
sample. A DAY order has no explicit expiry. The engine reserves through
the exclusive close and expires any remaining quantity before matching
at that timestamp. The original DAY instruction survives restart. A
session window defines order validity only. Supply eligible market data
and the usual fee, settlement and instrument evidence separately.

The T-Bank cash client accepts an explicit NETTING buy target only when
flat. To reduce a long position it requires its own confirmed purchase,
matched costs, the same native strategy and account, sufficient units and
no competing working order on the position. The journal retains the
reduction target on replacement and recovery. T-Bank receives a
regular sale with margin consent disabled. The restriction is enforced
locally and depends on exclusive account control. Production still
requires a configured profile, an allowed instrument and a DAY limit.
[WeeklyCash](../../../examples/live/russian/weekly_workflow.md) accepts
`limit_offset_ticks` and an explicit strategy ID. Tests cover a native
BacktestEngine cycle, BacktestNode catalog replay, cancellation of an
unfilled entry and offline registration in both LiveNode environments.
The broker builder uses verified fixed-grid data mappings and checks the
order scope and production strategy identity before building the node.
Streaming BacktestEngine tests exercise stop and resume with resting,
partially filled and filled entries at a risk halt and at the exit deadline.
Broker execution and process restart of this specific cycle remain unverified.

### Broker-reported bond orders

The execution client lists each tradable issue through
`reported_bond_instruments`. LiveNode registers the full set of RiskEngine
routes for each client together. Different accounts may trade the same
issue. RiskEngine binds submissions, lists and changes to the execution
client recorded for each cached order before checking stream readiness
or requesting a valuation. A conflicting client, missing owner or group
spanning clients is rejected. An omitted client ID uses the recorded owner.
If the owner disconnects and is deregistered before dispatch, ExecutionEngine
refuses the submission even when a default client is available. Registering
the same client ID with a different wallet cannot redirect pending bond
orders. The wallet binding lasts as long as the pricing callbacks.
Clients without a replacement quote refuse the change. Clients implementing
the original single-issue method inherit a one-element list. ExecutionEngine checks settlement ownership by account and
instrument when processing fills or cancellations. The T-Bank production
client keeps reconciliation coverage for verified bonds outside the current
order scope.

For indicative RUB prices use Rust `TBankClient::cash_order_price` or Python
`TBankHistoryClient.cash_order_price`. For both fixed and floating coupons
the price endpoints report `extraBond.aciValue` for the whole order. For
example, at RUB 23.74 accrued per security, two securities carry RUB 47.48
and three carry RUB 71.22. Both sandbox and production returned these
amounts for OFZ 29024. The reference amount per security is multiplied by
quantity once and compared with the quoted total. The same calculation
applies to the funded preview and execution checks for eligible bonds.

For an indicative quote on a non-amortizing indexed RUB bond, pass the
provider returned by `moex_board_bonds`. The client refreshes the ISS
board for the requested ID, checks the broker accrual calendar for the
settlement date and converts the clean percentage using the settlement
principal. For indexed quotes, production rounds the aggregate clean
value to kopecks, with half a kopeck rounded up. Sandbox quotes retain
the exact aggregate. On sandbox sales the broker truncates the 0.05%
fee and net proceeds independently to nanorubles. The adapter verifies
both fields independently when the fee has a fractional nanoruble.
The requested price stays exact in both environments.
The client rejects settlement on or after maturity. A missing board,
changed principal or inconsistent accrual invalidates the quote.

```python
board = await MoexHistoryClient().bond_board("TQOB", instrument_ids=[instrument_id])
provider = await client.moex_board_bonds(board, [instrument_id])
price = await client.cash_order_price(
    provider, account, instrument_id, OrderSide.BUY, 2, Price.from_str("100.00")
)
```

Funded previews for these issues also require a fresh ISS board after
the last quote. A change in the settlement date invalidates the batch even
if the nominal and accrued interest stay the same. Include the provider
from `moex_board_bonds` in `TBankInstrumentProvider.from_catalogs` alongside
the remaining account listings, selecting each position once. The cash
balance and purchase limits must cover the greater of the broker debit
and the exact clean value plus accrued interest and commission.
A profiled preview can include indexed listings when the account passes
the full history audit. Production execution still requires an explicitly
non-indexed nominal.

For a funded estimate use Rust `TBankClient::preview_cash_order` with
`OrderFunding::OwnFunds` or the matching Python method in either environment.
Supply the complete RUB account inventory of shares, funds and bonds.
The account must have no working orders, stops, collateral or blocked assets.

```python
preview = await client.preview_cash_order(
    provider,
    account,
    instrument_id,
    OrderSide.BUY,
    1,
    limit_price,
    max_age_ns=30_000_000_000,
)
```

The price is RUB per share or fund unit and a clean percentage for bonds.
The result includes the broker's own-funds lot limit in `max_lots`,
principal, commission, accrued interest for the full bond order and the
unsigned estimated cash movement. The check compares two account snapshots
around the quote and lot limit and verifies DAY availability. A sale requires
unblocked units. A purchase must cover the entire debit including fees.
The preview does not reserve anything, apply a strategy risk profile or
grant trading permission. The execution client repeats admission checks.

To check a portfolio of 1 to 16 distinct instruments, call
`TBankClient::preview_cash_orders` or `preview_cash_orders_with_limits`
in Rust. Python accepts optional `exposure_limits_json` on the same method.

```python
estimates = await client.preview_cash_orders(
    provider,
    account,
    [
        (share_id, OrderSide.BUY, 1, share_limit),
        (bond_id, OrderSide.BUY, 2, clean_percent),
    ],
    exposure_limits_json=json.dumps(
        {
            "max_purchase_rub_nanos": purchase_cap_nanos,
            "max_gross_exposure_rub_nanos": portfolio_cap_nanos,
        },
    ),
)
```

All legs share a single observation deadline and one RUB balance. The client
rechecks the selected listings after the last quote, including accrued interest
on the first bond. It returns estimates in input order only if every leg passes.
A list with several instruments must fund all purchases and sale commissions
from free cash. Each sale requires its own unblocked securities. Pending sales
cannot lower exposure or fund purchases. Both account observations must satisfy
any configured gross exposure cap for new purchases. The purchase cap includes
commission and accrued interest. A successful estimate does not establish
support for submitting the same instruments together as a native order list.

For a production preview under the operator's daily limits, supply
`risk_profile_json` together with `exposure_limits_json` in the same call.
Rust callers use `TBankClient::preview_cash_orders_with_profile`.
For a portfolio with indexed trades, also supply
`broker_report_tasks=saved_tasks` in Python or call
`TBankClient::preview_cash_orders_with_reports` in Rust. This requires
complete coverage of every account trade before checking the requests.
An empty task list is invalid. The report check uses the same deadline
as the remaining portfolio and order checks.

The client first reconciles the complete cash history. Set `max_pages`
to bound the operations query. The history and all estimates must fit
the same `max_age_ns` budget. Each request must fit the instrument's
order and position limits in native units. If any leg buys securities,
the account must remain above the daily equity floor after adjusting for
confirmed transfers and subtracting all estimated fees. A sale alone can
reduce an existing position when the floor has been reached.

The check requires full account access and no working orders or stops.
It reads no order journal and grants no strategy or order list permission.
The execution client checks the actual strategy, working orders and
current broker state at admission.

A native DAY limit can request several securities of a fixed-nominal RUB
issue with one security per lot. RiskEngine checks dirty consideration or
title for the entire order. T-Bank execution checks accrued interest again
against a fresh instrument observation and the purchase estimate. The
broker's executed operation determines the aggregate dirty payment.
Offline tests cover multiple issues, stale and changed references, remaining
reserves, split executions and recovery of buy and sell replacements.
Portfolio tests replay two issues with different accruals and a coupon on one
issue through reported account events. They check cost, exposure, equity,
PnL, expiry and renewal. Journal tests reject duplicate credits, missing
prior postings and a cash discrepancy of one nanoruble.
Broker acceptance of multiple issues, multiple lots and replacements
and actual coupon posting remain open.

### Working limits across instruments

Use the usual strategy order API for independent DAY limits in one T-Bank
cash account. The sandbox supports shares and funds. Multiple limits on
one security must belong to the same strategy and side, use the same
broker UID and lot size, and have distinct client and request IDs.
The client requires the opening REST history and checks the retained orders
against the native cache. An explicit NETTING entry can share the same
flat position route with other confirmed buys. A targeted reduction
requires exclusive use of the security.

Production requires explicit [order and exposure limits](README.md#production-cash-admission)
for more than one working order. Sharing a security requires an additional
per-instrument limit above one and is restricted to shares and funds.
The journal records each such admission separately. Reopening with tighter
limits preserves recovery and cancellation. The current caps apply to new
orders and replacements. Production bonds remain limited to one order per issue.

For shares, funds and bonds, submit sequentially.
Wait for acceptance and the reported account refresh before adding another
order. The execution client serializes submissions. It does not queue a
burst of commands or submit an atomic list. A status query for a matching
local order awaiting admission or broker acknowledgement shares the
submission worker's initial status read. A pending change or cancellation
can cover a query only for the same native command and venue order ID.
LiveNode defers inflight retries while the routed client is handling that
exact submission, modification or cancellation. The cash and class clients
check the live worker and the cached order identity. Other orders keep
their own retry budgets. When the worker exits, normal polling resumes
for unresolved orders, even if a durable intent remains.

Strategy-scoped cash cancellation accepts separate commands for up to
128 distinct orders while the broker client is busy. Each target has at
most one queued cancellation. The broker requests still run serially.

The cash and class clients resolve every cancellation target and check
each command ID against the journal before contacting the broker. An ID
retained for another operation invalidates the batch. If a target already
has a cancellation on record, the client queries its status even when a
new command ID arrives. It does not send a second cancellation or infer
a denial from a missing response. Broker cancellations commit individually.
A timeout can leave some orders working until reconciliation.

Both clients attempt the remaining cancellations in an admitted batch
before looking up final trades and commissions. The cash client releases
the journal lock between dispatch and reconciliation so queued commands
can proceed. Each subsequent status read checks the current order identity.

An accepted order awaiting cancellation can still receive a trade. With
durable execution facts, the native execution engine can reflect confirmed
quantity before the commission arrives. A partial fill preserves the
pending cancellation. A full fill closes the order. For a cash cancellation
with a complete trade history and no reported fee, the adapter publishes
the verified trades and withholds the terminal order report until costs
are matched. Missing trade details never produce an inferred fill.

The sandbox can timestamp cancellation with the REST creation time before
the client receives a terminal REST status. For a known cancellation with
matching request and venue IDs, the client queries that order immediately.
The journal still requires the exact creation timestamp, terminal status
and executed quantity. A discrepancy invalidates the stream generation.

The sandbox cash client checks for order changes every second. A new
broker status, execution, commission or confirmed replacement brings
forward the next reconciliation. Duplicate observations leave the normal
15-second schedule in place. Groups waiting for cash still check each tick.
The production cash timer remains at three seconds. These intervals do
not limit broker response time. Cancellation can arrive before the account
event that releases funds. Wait for the reported balance before reusing them.

The recovery timer, native account query and restart reconciliation verify each retained request,
its venue identity, execution facts, positions and wallet. During cash
recovery, both active order lists bracketing the wallet reads must agree
with individual share and fund order states. The checks include venue ID,
side, quantity, unfilled DAY price, executions, commission and order date.
A discrepancy blocks admission. List rows never advance the journal or
supply fills. Cancellation remains independently available.

The account reports a single RUB block. Its amount must cover the sum of remaining buy
limit notionals. An excess stays blocked without being assigned to an order
or recorded as commission. Sell blocks must match retained units by security.
A new buy requires a broker price estimate including commission within free
cash. A new sale requires unblocked units.

An unresolved acknowledgement, cancellation, partial fill, missing fee,
unrecognized order or changed wallet prevents further admission. The
recovery budget of 128 pending orders is an upper bound. Large inventories
can exceed the configured observation deadline. A replacement needs room
for both request IDs until the broker outcome is known. Linked and locally
released orders require exclusive admission. Class accounts use the
single-instrument checks described below.

A sandbox process restart on 2026-12-22 recovered two working DAY buys,
one SBER lot at 250 RUB and two SBMX lots at 14.125 RUB. The broker and
native account agreed on a combined reserve of 278.389125 RUB. Both
orders were canceled after recovery. A further restart preserved the
original order identities, two cancellations and the released balance.

The client checks the final active list against the individual order
observations during execution recovery. A partial response may omit
trades already present in the journal. Every trade it does report must
match a retained trade on the same order, including execution time,
price and quantity. A list alone cannot supply missing executions or
establish final fees. Offline restart tests cover concurrent partial
fills in both environments. A separate sandbox run recovered an open
SBER order alongside a filled SBMX order, its two-unit position and
commission. The [T-Bank sandbox](https://developer.tbank.ru/invest/intro/developer/sandbox)
can fill an entire limit order at submission when even one opposing lot
is available. A full sandbox fill leaves concurrent partial fills unverified.

### Changing a working limit

From a Python strategy use `self.modify_order(order.client_order_id, quantity=size)`
or provide `price=limit` as well. Rust strategies use `Strategy::modify_order`.
Specify the new total quantity in native units. Wait for a confirmed update
before requesting another change to that order.

For T-Bank shares, funds and production fixed-nominal RUB bonds the cash
client converts native units to whole lots. A quantity-only change keeps the previous price. By default a new price
must decrease for a buy or increase for a sale. An independent share
or fund order can opt into [passive changes](#passive-limit-changes)
while keeping or reducing its size. The client checks the
current venue ID, unfilled DAY order, active inventory and private streams.
An increase must fit the broker's own-funds limit for the full new order
even if the broker still blocks the old reservation. This conservative
check can refuse an increase until funds are released. Production also
checks the configured risk profile and estimated purchase cost. List members and sandbox bracket entries can only shrink. Reduce-only sales cannot grow.

For a bond, keep the strategy price in percent of nominal. RiskEngine
checks the entire revised dirty consideration against the monetary limit
and checks cash or title. Execution verifies the current nominal, accrued
interest and dated terms again. The replacement request carries points.
Production recovery requests currency and requires an exact clean RUB
price per security. A mismatched price leaves the replacement unresolved.

For broker-reported bonds, RiskEngine checks reservations against the cached
order side and the requested quantity. A purchase must cover at least the
clean amount plus accrued interest. A sale must reserve the exact number of
securities. Replacements use the revised quantity for this check.

In REDUCING, a single broker-reported bond sale must be reduce-only and
target the original NETTING position explicitly. Use
`Portfolio.closable_bond_positions` from Rust or Python to check the
available quantity. The broker cash account must have one open position
for this issue. Its latest reconciled statement must match the quantity
and last trade and still be valid. The closed opening order must identify
the original client and fill. A working order or a dispatch awaiting its
first acknowledgement on this issue can prevent another sale.
`Strategy.close_position_limit` uses these checks for a full exit.
For a smaller exit, call `Strategy.reduce_position_limit(account_id,
position_id, quantity, price, time_in_force, expire_time)` in Rust or Python.
Pass a `Quantity` in securities, in whole lots. The method rejects excess
quantity and never rounds the requested size. The returned client order ID
identifies the submission. Wait for order events and a refreshed position
before requesting another sale. The caller must enforce any cash limit,
including fees and accrued interest, when choosing the quantity.
The execution client still verifies the broker inventory and charges
before dispatch. Lists and modifications on this route require ACTIVE.

For RUB bonds the sandbox client checks each DAY, IOC or FOK limit,
including each list member and each DAY replacement, against
`GetSandboxOrderPrice` before recording a dispatch intent. The estimate
uses the clean RUB price per security. The exchange order keeps the
percentage of nominal. The client verifies the lot count, clean principal,
accrued interest for the entire quantity, commission against the reserved
fee and total debit or sale proceeds. It refreshes the issue after the
estimate and rejects changes in accrued interest or trading permissions.
Admission and dispatch must both fall within the issue lifetime, from
placement up to but excluding maturity.

The single-instrument sandbox client supports changing an unfilled DAY
limit on a RUB bond. It verifies the current nominal, lot size, accrued interest,
settlement currency and dated terms. When only one order is active, the
client can reuse its confirmed reservation. A larger purchase also requires broker buy capacity for the entire
revised quantity. A sale requires sufficient holdings and free cash for
the fee. A changed price must move away from the market. The sandbox
queries the successor in points and validates the exact price against
the retained intent. A queued status query may follow a confirmed prior
venue ID for the same native order. Modification and cancellation still
require the current identity.

When other cash limits are working, change one order at a time after
the reported balance has caught up. The full revised purchase including
estimated fees must fit free cash even for a price reduction. A smaller
sale uses the verified reservation of that instrument. An enlarged sale
requires enough unblocked units for the entire revised quantity. During
recovery the client refreshes other retained requests and checks the exact
set of active broker IDs before and after resolving the replacement.
A peer that has filled or closed is reconciled independently.

Each confirmed replacement retains the original client order ID and gets
its own request UUID and venue ID. Recovery checks the superseded order
for cancellation without fills and the successor for matching price and
lots. It applies the missing native updates in order, starting at the
cached venue ID. An unknown outcome blocks new admission. A restart
never resends the replacement. The execution client supplies journaled
updates to ExecutionEngine through `retained_order_updates`. If the native
cache predates the first acceptance, `retained_original_acceptance`
restores the original venue ID from the unfilled canceled predecessor.
The original submission must match the native initialization or release.
A changed list head retains the evidence for any undispatched members.
The engine validates each update on a copy and checks all reports and
execution quantities before applying the missing events. A client with no journal
evidence cannot change the cached venue identity during startup.

In the sandbox, an OFZ 26238 buy was repriced and resized from one to two
lots, reduced to one lot at the revised price, then repriced and increased
to two lots. A restart from the original cache and a journal ending at the
third replacement intent recovered all three updates in sequence.
Production broker confirmation is still outstanding.

The single-instrument sandbox client also accepts changes to an unfilled
DAY limit for a deliverable currency or metal settled in RUB. Pass the
new total in native units and the price per quote nominal. For example,
when the lot size is 1,000 CNY, a two-lot replacement uses quantity 2,000.
The client checks the retained quote nominal against the refreshed broker
definition and verifies the RUB wire price per unit. It reconciles both
wallets and the delivery position. A sole working order can reuse its block.
A larger buy requires broker capacity for the entire new quantity. A sale
requires the full asset quantity and free RUB for the commission. To increase
a sale, the additional lots must fit both the free delivery balance and the
broker's own-funds sell limit. Only the target's unfilled reservation can
be reused. For every new or revised delivery limit the client checks the
broker's price estimate against the sandbox commission allowance before
dispatch. A higher fee or an unavailable estimate prevents dispatch.
The price may stay unchanged when resizing or move away from the market.

Before recording an opening balance and on both reads during class
reconciliation, the sandbox client requires one RUB000UTSTOM row in
Portfolio. Its quantity must agree with Positions down to the nanoruble.
The client checks blocked cash separately and counts futures collateral
within total cash. A currency or metal delivery row must match the verified
ticker, instrument UID and position UID. An unexplained currency row stops
reconciliation even if the RUB wallet agrees with the execution journal.
A fresh account must have no delivery position.

For sandbox bonds, submission and modification also refresh the accrued
interest used by the next risk check. This matters when an execution
command holds the account lock across a scheduled refresh. The instrument
observation keeps its broker verification time. An expired quote still
blocks the next request.

With several sandbox limits on the same bond, currency, metal, future or
option, modify one unfilled order at a time. Other independent DAY limits of the same
strategy and side may be partially filled. Before adding or replacing a
limit, the client matches each execution against the retained trades and
the native cache. It refreshes each peer and checks the active request
set again. A new fill during this check requires reconciliation.

Free RUB must cover the proposed purchase. Total RUB must cover the
remaining lots across the group, including fees and accrued interest
where applicable. For covered sales, the proposed quantity and remaining lots
of other orders must fit the verified holdings. Free RUB must cover the
fees for all outstanding sales.

Before handing an independent DAY list to the submission worker, the
client records its parent command and every member in one durable journal
record. If startup finds no submission for the first member, ExecutionEngine
checks all initialization events and any cached list before issuing local
denials. A conflict in one member stops recovery before the first denial.
A database that restores only the individual order events can use the
journal to recover the original membership.

Once dispatch starts, the first broker intent must identify the exact
remaining members in order. On restart, the client checks any restored
list against the entire original sequence, including previously dispatched
orders. For a replaced order, the original submission still identifies
the member. A different client route or reordered list stops recovery.
Before returning the startup snapshot to LiveNode, the execution client
requires one current report for each local broker request. It checks pending
receipts against native orders, including any extra members of an
interrupted list. ExecutionEngine then restores confirmed acceptances and
fills before denying the undispatched suffix. No list is resent.
Older journals lack evidence for lists interrupted before the first
submission.

For independent DAY limits sent with `Strategy.submit_order_list`, use
`Strategy.modify_order` to reduce an unfilled member in whole lots.
This applies to shares and funds, and in the sandbox also to bonds,
deliverable currencies, metals, futures and options. Keep the dated terms
unchanged.
The client checks the original list ID, initialization and submission
events against the original quantity. It checks the current quantity
against the confirmed broker request. Each reduction records the original
list ID and initialization ID before dispatch.
It follows prior confirmed replacements back to that submission, even
when only one member remains. A changed price must move away from the
market. Broker confirmation of list amendments is still pending.

During restart, the journal retains the original and successor identities
alongside the other working orders until the broker outcome is known.

For a sandbox future, submit prices in points. The replacement preserves
the dated tick size and RUB tick value. Both must match the independent
`GetFuturesMargin` response. The client obtains fresh initial
margin and checks coverage for held contracts, remaining working lots
and estimated fees. A larger purchase also requires the broker's margin
buy limit to cover the full revised quantity. An option uses the premium
in RUB and the broker's cash buy limit. Option sales and default futures
sales may only reduce an existing long position. A targeted reduce-only order must remain on its original
netting position, cannot grow and requires exclusive admission.

### Command freshness

By default, `max_age_ns` bounds T-Bank submission and replacement
age as well as the age of broker observations. The client checks the command
before broker verification and again before dispatch. Members of an order
list or modification batch share the original command timestamp. Waiting
for earlier members consumes the same budget. An expired command cannot
authorize another request. Previously dispatched orders still require
reconciliation. Cancellations remain available independently of this check.

To set a separate deadline for `Strategy.submit_order_list`, pass
`max_list_age_ns` to `TBankSandboxExecutionClientConfig` or
`TBankProductionExecutionClientConfig.verify`. In Rust, pass the boxed
execution configuration to `execution_client::with_order_list_age`.
The value must be positive and at most 120 seconds in nanoseconds.
For example, `max_age_ns=30_000_000_000` and `max_list_age_ns=60_000_000_000`
allow a minute for the entire list while broker observations, single
orders and modifications keep their 30-second limit. Each member still
requires a fresh admission check. The client checks the original command
deadline again after pacing, before recording the intent. Multi-contract
sandbox profiles support this setting in DAY and DAY+IOC modes. The
deadline covers independent DAY buys of one contract per list. IOC-only
and cancellation-only modes reject the setting. Production requires explicit list
permission and a compatible risk profile.

For a locally held order the clock starts at the verified `OrderReleased`
event. Time spent waiting for the trigger does not consume this budget.
The class client waits for the prior list member to reach the native cache
when its exact initialization or submission is still being processed.
It checks broker inventory again before sending the next member.

### Changing multiple working limits

Use the standard Rust or Python `Strategy.modify_orders` method for
shares and funds, or for a single-instrument sandbox account trading a
bond, deliverable currency, metal, future or option. Multi-contract sandbox
profiles in DAY and DAY+IOC modes also support amendments of working
DAY purchases for one contract per batch.
Pass a distinct client order ID for each unfilled independent DAY order.
Use one strategy, instrument and side. By default lower buy prices or raise
sale prices. Shares and funds also support [passive changes](#passive-limit-changes)
toward the market when enabled.
In Python, pass `(client_order_id, None, price, None)` for a price change.

For all the classes above, you can reduce independent orders from
`submit_order` or `submit_order_list` in whole lots. Pass the new positive quantity
in native units as the second field. Leave the third field as `None` to
keep the current limit price. A batch may mix reductions and price changes.
The batch cannot increase quantities or include reduce-only orders.
After a list reduction, subsequent price changes retain the reduced size.
Older clients cannot reopen a journal containing a list reduction.

For production shares and funds, [enable order lists](README.md#production-cash-admission)
before using multiple changes. A single replacement retains its existing
permissions. Production bond changes are limited to one per call.
Before each cash replacement the client checks the remaining prices and quantities,
the working orders and the trading session. Free RUB must cover the
new purchase and all working commissions without credit for the prior
block. A sale keeps its existing title reservation. Future proceeds
cannot fund commissions. The next request waits for the confirmed
order update and the corresponding broker balance in the native cache.
If private observations arrive during wallet reconciliation, the client
drains the journal writers and repeats the read within the original command
deadline. A stream generation change stops the batch. The client never
repeats a replacement request during this reconciliation.

RiskEngine checks a reported bond batch against free cash or available
securities, including accrued interest in the dirty prices, and reserves
one rate-limit slot per change. The sandbox client checks the remaining
changes against the journal and current terms before each request.
A queued sale keeps its full reservation. The client sends the next
request only after the updated venue ID, quantity and price reach the
native cache and a fresh broker read agrees with the account.

The broker operations are sequential. A refusal can leave earlier changes
in effect. A fill, a missing confirmation or a mismatch stops the batch.
Recovery checks each command UUID independently. Only requests proven
unsent can receive a local denial. Broker verification of multi-order
changes is pending.

A local refusal produces `OrderModifyDenied` or `OrderCancelDenied` for each
matching pending command. These events leave the original order in place.
A queued duplicate or a retained broker request cannot be treated as an
unsent command. If the journal is unavailable, reconcile before retrying.

In Rust and Python, `order.has_pending_command(kind, command_id)` checks
one request even when a later event has changed the visible order status.
Pass the pending update or pending cancel status and the pending event's
`causation_id`. An event without that identifier cannot establish a match.

Mixed replay accepts `Strategy.modify_order` and `Strategy.modify_orders`
for working stock, bond, option and futures limits in active trading. For a
partially filled order, pass the new total quantity including prior fills.
The new total must exceed the executed quantity. The per-order risk ceiling
uses the full revised notional. Reservations and fee estimates cover the
remaining quantity. The venue ID and expiry stay unchanged. A successful
change resets priority time. At equal price and timestamp, mixed and
standalone futures matching use reservation acceptance order. Successful
replacements join the back of that queue. Partial fills and rejected
changes preserve the original order. Checkpoints retain this sequence.
Older snapshots without sequence data keep their historical ID ordering
for ties.

For a bond amendment, publish settlement evidence at the modification time
with the same settlement date and terms as the working order. The risk limit
uses the revised clean price plus accrued interest on the full quantity.
The reservation covers the revised leaves and their fee ceiling. Prior fills
keep their original accrued interest, commission and settlement. Unsettled
sales still consume settled title. If a batch exceeds available cash or title,
all its changes are denied and the original reservations retain priority.
Dedicated bond replay and local sandbox routes also support changes to
partially filled GTD limits when the evidence provider implements
`BondStrategyEvidence::replacement`. The T-Bank simulated route refreshes
settlement evidence and retains the remaining fixed commission. A change
preserves the original expiry. Orders replaced during a fill callback
wait for the next matching cycle. This local batch guarantee applies
only to simulated execution.

Use distinct order IDs for one instrument and one client per batch. For example,
a Python strategy can reprice one limit and resize a second limit together.

```python
self.modify_orders(
    [
        (first.client_order_id, None, revised_price, None),
        (second.client_order_id, revised_total, None, None),
    ]
)
```

The simulator stages changes in request order. Each intermediate reservation
must fit the available collateral. The risk engine reserves one modification
slot per child in the same window as single changes. A failed admission
preserves the original orders and consumes no slots. One wallet acknowledgement
precedes all successful `OrderUpdated` events. A checkpoint restores the
confirmed changes, remaining reservations and rate usage. This batch behavior
applies to the mixed backtest. The broker limitations above still apply.

## Account and instrument capabilities

Use the same instrument provider as the node. In Rust, call
`TBankClient::instrument_capabilities` with its `TBankInstrumentUniverse`,
the native ID, broker account ID and maximum observation age in nanoseconds.
The result is a serializable `InstrumentCapabilities` value. Python returns
the same report as JSON.

```python
import json

report = json.loads(
    await client.instrument_capabilities(
        provider,
        instrument_id,
        account=broker_account_id,
        max_age_ns=15_000_000_000,
    ),
)
own_buy_lots = report["own_funds"]["buy"]
margin_sell_lots = report["margin"]["sell"]
```

For 1 to 16 distinct configured listings, call
`TBankClient::instrument_capabilities_batch` in Rust with a slice of IDs,
or pass a list of IDs to the same method in Python. The result preserves
request order. The group shares one pair of account checks and one
`GetTradingStatuses` response. The client reads each lot limit separately.
If any row fails verification, the client rejects the entire group and
does not retain new listing details from that request.

```python
reports = json.loads(
    await client.instrument_capabilities_batch(
        provider,
        [gold_id, currency_id],
        account=broker_account_id,
        max_age_ns=30_000_000_000,
    ),
)
```

For larger selections use `TBankClient::batched_instrument_capabilities`
in Rust or `TBankHistoryClient.batched_instrument_capabilities` in Python.
Both accept the same arguments as the single-group method. The client
validates all IDs and UIDs before reading the account, then refreshes each
listing and its lot limits. It reads statuses in sequential groups of up
to 16. The groups share one pair of account checks and a single time
budget. The client verifies the entire selection before retaining any new
listing details. A later group cannot extend the deadline for earlier rows.

```python
reports = json.loads(
    await client.batched_instrument_capabilities(
        provider,
        instrument_ids,
        account=broker_account_id,
        max_age_ns=90_000_000_000,
    ),
)
```

The status receipt times can differ between groups. Check each observation
before use. Independent lot limits cannot be added to compute a portfolio
budget. A selection that takes too long fails as a whole.

Each report covers one account, environment, UID, board and terms revision.
The client refreshes the instrument, reads the broker's default lot limits
without submitting a price, and obtains current trading status. Account
access is checked before and after the reads. A changed access level,
clock regression, inconsistent terms, currency mismatch or exceeded time
budget fails the request. The maximum budget is 120 seconds. These reads
are separate observations. Keep the report private because it contains
the native account ID and available capacity.

`own_funds` and `margin` report whole lots. A missing side has JSON value
`null`. Within a reported side an omitted protobuf count means zero.
`buy` and `market_buy` can differ. The broker supplies a single `sell`
limit per funding source. Multiply by `lot_size` for native units.
The delivery instrument class follows the native currency pair or metal
definition. Exchange flags combine the session phase and current API
order flags. Check account access and instrument direction flags separately.

Use `order_checks` to inspect the prerequisites for each combination of
`Market`, `LimitDay`, `LimitIoc` or `LimitFok`, buy or sell, and `own_funds`
or `margin`. Each row retains the original `reported_lots` even when
another check fails. For example, a positive market buy limit can coexist
with a closed session or an unsupported order family.

```python
for check in report["order_checks"]:
    if check["instruction"] == "LimitIoc" and check["funding"] == "own_funds":
        print(check["side"], check["reported_lots"], check["constraints"])
```

The `constraints` array lists all failed checks at receipt. Account and
listing checks use `account_access`, `instrument_api`, `direction` and
`contract_lifetime`. The adapter checks `order_family` and `submission_day`
using the same rules as order preparation. The trading phase and API
order flags determine `exchange_permission`. A `missing_lot_limit` means
the broker omitted the side. A `zero_lot_limit` means no lots were
available in that bucket.

For bonds, `contract_lifetime` requires a dated issue with placement at
or before the first account request and maturity strictly after the last
account response. A missing or unverified window also fails this check.
`bond_terms` indicates that the cash route could not verify the RUB nominal,
clean percentage quotation or nonnegative accrued interest. Production
also requires one security per lot, a known coupon type and an unchanged,
explicitly non-indexed, non-amortizing principal. These checks use the
same listing rules as `check_cash_order`. They preserve the original
capacity and exchange flags even when several constraints apply.

An empty array does not authorize submission. Check the execution policy,
strategy risk, current holdings, price and funding at dispatch. In
particular, reported margin capacity cannot authorize a short sale.

The `reads` map records `sandbox_verified` or `production_verified` only
for broker methods that completed during this request. A successful read
can report zero capacity or a closed session. No order has been tested by
this query. Order admission still requires a supported execution route,
current terms, a fresh portfolio, risk checks and any price-specific
limits. Recheck before acting. A saved report cannot authorize trading.

### Inspect production futures and option routes

In Rust, pass the configured client to
`TBankProductionExecutionFactory::derivative_order_routes(config.as_ref())`.
The result contains one `DerivativeOrderRoute` per configured contract,
side and time in force. In Python, read the same rows from the production
execution client configuration. An observer or cancellation-only policy
returns an empty array.

```python
routes = json.loads(config.derivative_order_routes_json())
for route in routes:
    print(route["instrument_id"], route["side"], route["time_in_force"])
```

Match account, instrument and funding to the capability report. A route
with `order_emulator` requires a local trigger that releases a limit order.
Keep the node and feed running. A sell requires a reduce-only IOC with the
reported native netting `position_id`. Size limits use native units.
`max_entries` covers the entire journal. A working DAY group starts on
`anchor`. Subsequent purchases require all earlier orders to be working
and unfilled. Other policies list only the anchor even if the risk
profile contains more instruments.

Check a strategy order before submission by calling
`TBankProductionExecutionFactory::check_derivative_order(config.as_ref(), &init, position_id)`
in Rust or `config.check_derivative_order(order.init_event, position_id)`
in Python. Pass `None` for a buy. Use the original conditional order
before release. The result is the matching route, serialized as JSON in
Python. A mismatch raises a Python `ValueError` or returns a Rust error.

This checks the configured strategy, current Moscow day, order shape,
target, lot size, supplied prices and individual size limits. It does
not open the journal or contact the broker. The running node still
checks remaining entries, current instrument terms, held and projected
positions, open orders, funding, session and risk before dispatch.

### Inspect sandbox futures and option routes

The sandbox configuration exposes the same Python methods. In Rust, use
`TBankSandboxOrderConfig::derivative_order_routes()` and
`TBankSandboxOrderConfig::check_derivative_order(&init, position_id)`.
Both inspect standalone limit orders and local conditional orders that
release limits under an explicit derivative profile. Each
`SandboxDerivativeOrderRoute` identifies the side, time in force,
`reduce_only`, target and emulator requirement. Read `max_short_units`
separately from the long position limit. Sandbox has no production
anchor or shared production entry count.

An explicit entry target requires a flat contract. Omit it for an
increase. A reduce-only IOC always requires the exact netting target.
A positive short limit on a future adds direct IOC short entries and
targeted IOC covers. DAY routes cover purchases. Triggered entries use
a local buy without a target. Protective orders require a position.

A multi-contract profile needs an explicit DAY, IOC or combined mode.
Recovery, cancellation-only and unprofiled configurations return no
profiled routes. This table excludes lists and unprofiled execution.
As in production, the check validates the configured day and order
without accessing the journal or broker. Current terms, inventory,
market permissions and account limits still apply at execution.

### Compare configured routes with current broker permissions

Use the execution configuration to check distinct profiled contracts
without opening the journal or submitting an order. The execution profile
must cover the current Moscow day and every requested listing. The request
uses the configured account, environment and freshness budget. A changed
listing, stale observation or missing route fails the entire request.

```python
reports = json.loads(await config.derivative_order_capabilities([future_id, option_id]))
for report in reports:
    for check in report["checks"]:
        route = check["route"]
        print(
            route["instrument_id"],
            route["side"],
            route["position_id"],
            check["profile_lots"],
            check["reported_lots"],
            check["constraints"],
        )
```

Rust exposes `TBankSandboxOrderConfig::derivative_order_capabilities` and
`TBankProductionExecutionFactory::derivative_order_capabilities`.
The checks share one account interval even across several groups of 16
statuses. Each report contains one `observation` from the account capability batch.
Checks use the margin bucket for futures and the own-funds bucket for
premium options. An absent or negative broker permission to open a short
adds `short_permission` only to short entries. See `short_enabled` on
the observation for the raw flag, including `null` when unavailable.

`profile_lots` is the smaller of the per-order and directional position
limits in whole lots. A cover uses the short limit. A sale from a long
position uses the long limit. `reported_lots` comes from an unpriced
broker query and can be missing. Neither value accounts for all working
orders, actual holdings, price-specific limits or the remaining daily
budget. The running node still performs its full admission checks.

### One contract strategy across environments

[ContractWindow](../../../examples/live/russian/contract_window.py) runs on
native quotes with NETTING and an explicit strategy ID. It attempts one
long IOC entry at the ask up to a cap. From the exit time it submits
reduce-only IOC sales at the bid down to a floor. A fresh quote can
retry the remaining quantity after the configured delay. Exhausted
attempts, a low bid, a rejection or an offline node can leave exposure.
Monitor the actual position. Use a dedicated account and retain its
original cache, strategy identity and journal for recovery.

Configure the LiveNode builder with a persistent cache database,
`with_load_state(True)` and `with_save_state(True)`. On orderly shutdown
the strategy saves its quote timestamp, attempted order IDs, last exit
time and rejection flag. Restore with the same trader, route, instrument,
window and limits. A different configuration fails to load. Reconcile
broker orders and positions before resuming after a crash, since the
saved state can lag the cache. Missing attempted orders or a position
quantity inconsistent with fills block further submission. Keep closed
orders for the whole window. Losing both state and order history can
erase evidence of an earlier entry.

Both contract strategies check the cached purchase before selling.
The original direct limit order must still match its initial price and
quantity, the configured lot count and the client route. IOC purchases
can be below the cap. A DAY purchase must match the configured price
exactly. These checks also apply before extending a DAY group or
canceling a resting purchase. A partial fill preserves the order size.
An incompatible purchase or missing instrument definition can leave
an order working or a position open for operator reconciliation.

Use the same parameter dictionary for replay and live registration.
Prices are native quotes, times are Unix nanoseconds and size is in lots.
Choose a window within the authorized Moscow day. The live configuration
does not start a node or create a journal.

```python
from contract_window import ContractWindow, ContractWindowConfig

parameters = dict(
    instrument_id=contract_id,
    strategy_id=strategy_id,
    oms_type=OmsType.NETTING,
    first_trade=start_ns,
    exit_from=exit_ns,
    lots=order_lots,
    entry_cap=entry_price,
    exit_floor=minimum_sale_price,
    max_quote_age_ns=quote_budget_ns,
    retry_interval_ns=retry_delay_ns,
    max_exits=exit_attempts,
)
replay = ContractWindow(ContractWindowConfig(**parameters))
backtest_node.add_strategy(run.id, replay)

live = ContractWindow(ContractWindowConfig.for_broker(execution, **parameters))
live_node.add_strategy(live)
```

For replay, load the dated contract definitions and quote ticks into
BacktestNode. For LiveNode, register the execution configuration and
its matching data and execution factories before adding the strategy.
Use a sandbox derivative profile for one contract. For multiple
contracts also enable IOC or DAY and IOC. Production requires explicit
authorization for direct entry and reduction, for example
`with_derivative_long_only`. This configuration can send real orders.

Both Python configurations expose `long_ioc_limits_json(instrument_id)`.
In Rust use `TBankSandboxOrderConfig::long_ioc_limits` or
`TBankProductionExecutionFactory::long_ioc_limits`. Missing routes yield
`None`. The limits describe the configured day, strategy and native size
bounds. They do not prove that an entry remains available.

Before submitting a new direct limit, the strategy uses
`cache.can_release_order(order, client_id=...)`. For profiled contracts
the client checks the idle command lane, session window, journal and
netting inventory. A production sale also requires agreement between
the settled journal quantity and the native position. Pass the actual
netting target when submitting a sale. For an additional standalone
purchase under either DAY group policy, readiness checks each
native acceptance against the retained submission, account, client,
venue ID and time. The RUB balance and locked amount must match the
journal. Working quantities count toward the position limit on their
own contract. A pending cancellation or fill stops further purchases.
The same checks run before submission. Readiness does not reserve the
lane or replace the broker checks for current collateral and fees.

### A DAY group with targeted IOC sales

The same module provides `ContractGroupWindow`. Configure two to 128
distinct contracts in submission order, starting with the production
anchor. Use a dedicated strategy ID and account. The strategy posts one
DAY buy per contract at its configured limit. Each subsequent entry
requires every prior purchase to be accepted and unfilled. A partial
fill stops new purchases. The orders are independent and can fill in
any order. The group has no atomic execution guarantee.

```python
from contract_window import ContractGroupWindow, ContractGroupWindowConfig, DayContract

parameters = dict(
    contracts=(
        DayContract(future_id, future_lots, future_cap, future_floor),
        DayContract(option_id, option_lots, option_cap, option_floor),
    ),
    strategy_id=strategy_id,
    oms_type=OmsType.NETTING,
    first_trade=start_ns,
    exit_from=exit_ns,
    max_quote_age_ns=1_000_000_000,
    retry_interval_ns=5_000_000_000,
    max_exits=3,
)
replay = ContractGroupWindow(ContractGroupWindowConfig(**parameters))
live = ContractGroupWindow(ContractGroupWindowConfig.for_broker(execution, **parameters))
```

Supply native `Price` values and register one instance with the node.
For sandbox use a profiled `with_derivative_day_and_ioc()` configuration.
Production requires `with_derivative_day_long_only` and can send real
orders. Use `long_day_limits_json(instrument_id)` on either Python
configuration or `long_day_limits` on the Rust sandbox order config
or production factory. The production anchor and purchase count are
absent in sandbox. A missing route returns `None`. Sandbox readiness
accepts another direct DAY buy only after matching the pending orders
to independent unfilled acceptances with the same owner and profile.
It checks free RUB and projected units. Dispatch reprices working
orders against the broker wallet. IOC and local triggers still require
an idle account.

At the cutoff, a strategy clock alert requests cancellation of each
matching accepted or partially filled DAY purchase, even during a quote
outage. Startup and resume check for overdue orders. Late acceptances
and partial fills schedule another check. A fresh quote can also expose
a working order restored by reconciliation. Pending cancellations are
skipped. A broker rejection or a local denial confirming the request
was never dispatched schedules a retry after the configured interval.
The attempt limit per order defaults to three, including the first
request. Save and restore the strategy state and native cache together.
Older checkpoints record only the last request time for each order,
which counts as one attempt on migration.

Once all orders are terminal the strategy sells the verified remainder
of the quoted contract at a fresh bid, subject to its floor and per-contract
attempt limit. A feed outage, low bid or exhausted retries can leave
working orders or open positions.
Stopping the strategy unsubscribes from quotes and leaves orders intact.
Monitor the account independently.

## Managed L2 books

Use the standard strategy subscription to receive complete exchange books
as native `OrderBookDeltas` batches. Pass `managed=True` to have the data
engine maintain the book in the cache.

```python
def on_start(self):
    self.subscribe_book_deltas(
        self.instrument_id,
        BookType.L2_MBP,
        depth=10,
        managed=True,
        client_id=self.data_client_id,
    )


def on_book_deltas(self, deltas):
    book = self.cache.order_book(deltas.instrument_id)
    if book is not None:
        self.log.info(f"{book.best_bid_price()} / {book.best_ask_price()}")


def on_stop(self):
    self.unsubscribe_book_deltas(self.instrument_id, client_id=self.data_client_id)
```

The same strategy can subscribe through Rust. The T-Bank stream supports
1, 10, 20, 30, 40 or 50 levels per side and defaults to 10. Each observed
snapshot starts with `Clear`, then one `Add` per visible level. All records
carry `F_SNAPSHOT`. Only the final record carries `F_LAST`, including a lone
`Clear` for an empty book. Sequence zero means unavailable. A reconnect
replaces all levels with the next validated image. Within a stream session
the client suppresses consecutive identical books with the same exchange
timestamp. It preserves level changes even when timestamps match. Changes
between images are unknown. Use a single managed source for each instrument.

For a current REST snapshot, call
`await client.order_book_depth(provider, instrument_id, depth=10)` with a
`TBankHistoryClient` and a `TBankInstrumentProvider`. REST allows depths
from 1 through 50. Rust exposes `TBankClient::order_book` and
`MarketSnapshot::to_deltas`. To replay recorded observations from Python,
apply each depth to an L2 `OrderBook` with `apply_depth` and write
`book.to_deltas(depth.ts_event, depth.ts_init).deltas` to
`ParquetDataCatalog.write_order_book_deltas`. Configure BacktestNode with
`NautilusDataType.OrderBookDelta` and `DataEngineConfig(buffer_deltas=True)`
to preserve the snapshot boundaries across catalog chunks.

### Session closes

A bond registered through `BacktestEngine.add_instrument` or loaded by
`BacktestNode` can receive status changes, dated `EndOfSession` prices,
quotes, trades, external bars and full L2 images. The strategy and cache
receive native observations at their recorded availability time. The
simulated exchange checks event chronology, price precision, tick size
and whole lots for market data. A zero-volume bar is allowed.

For L2 deltas use a complete snapshot batch with an initial CLEAR and
one ADD per level. Keep the snapshot flag on every row and F_LAST only
on the final row. Use `batch_deltas=True` when reading delta rows from
Parquet. A timestamped CLEAR alone can empty the book. Individual
incremental deltas still require a dedicated execution route.

Observations do not supply generic matching liquidity, settle principal
or trigger coupons. Orders require a dated financial route. The dedicated
bond route owns the configured L1 quotes or L3 deltas. Settlement and expiry
records cannot substitute for a session close.

Subscribe with `self.subscribe_instrument_close(instrument_id, client_id=TBANK_CLIENT_ID)`
and consume `on_instrument_close` on a standard strategy. Release it with
`self.unsubscribe_instrument_close(instrument_id, client_id=TBANK_CLIENT_ID)`.
The T-Bank data client reads
[GetClosePrices](https://developer.tbank.ru/invest/services/quotes/marketdata)
on subscription and polls again 30 seconds after each response. This is
a latest-value subscription. A new subscription can repeat a previously
seen close and gaps between observations are possible.

Pass a list of IDs to the same subscription method to share a polling task
and a broker request per group of up to 16 distinct instruments. Each
member can be released independently. When a group cannot be verified,
the subscription discards that reply and requests each active UID separately.

For one complete group use `await client.session_closes(provider, instrument_ids)`
or `TBankClient::session_closes` in Rust. This read fails on missing, duplicate,
unexpected or invalid rows. The returned closes follow request order and
share a receipt time. Each keeps its own session timestamp.

For coverage checks use `await client.session_close_snapshot(provider, instrument_ids)`
or `TBankClient::session_close_snapshot` in Rust. Each of the 1 to 16 requested
instruments has a slot in request order. A broker row with the matching UID
and neither price nor time yields `None`. A missing row, duplicate or unexpected
UID, explicit null, incomplete pair or invalid value fails the request.
The live subscription uses this same read. It publishes only verified closes,
without extra requests for unpriced members of a valid response. An unavailable
observation leaves the previous cached close unchanged. Check its exchange age
before use.

For a single read use `await client.session_close(provider, instrument_id)`
on `TBankHistoryClient` or `TBankClient::session_close` in Rust. Both use
the configured UID and exact native price precision. The returned
`InstrumentClose` carries `EndOfSession`, the reported session price and
its source timestamp. The evening trade has separate semantics. A suspended
instrument's last close can be years old. Check `ts_event` before using it.
The adapter never substitutes a closing price or its timestamp for a live
book. An empty REST book without exchange time is unavailable.

Each subscription suppresses duplicates, conflicting prices at the same
time and older observations. For registered non-binary instruments,
the data engine updates the in-memory session close before callbacks.
Existing settlement and expiration evidence takes precedence. Historical
pipeline writes follow `disable_historical_cache`. Record events with
`ParquetDataCatalog.write_instrument_closes` and replay them through
`BacktestNode` with `NautilusDataType.InstrumentClose` to preserve the
exchange and observation timestamps.

### Market data from execution history

For sandbox and production configurations, use the same verified listings
and dated terms for execution and data. Register the result with the usual
`TBankDataClientFactory` on `LiveNode`.

```python
data_config = execution_config.dated_market_data_config(
    bars,
    calendars=calendars,
    max_book_age_ns=5_000_000_000,
)
```

Rust callers use `execution_config.dated_market_data_config(&bars)?` to obtain
a `TBankDatedDataConfig`. Multiple intervals share one history per instrument.
The method checks the stored broker response against the terms available at
the observation time and includes every revision for the selected instruments.
It makes no broker request and does not change order permissions.

Live and recovered bars, trades and book snapshots use event-time terms.
Supply publications covering the start of each requested candle, including
warm-up and reconnect windows. A current catalog observation cannot establish
earlier trading conditions. In Python, set `cache_directory` and `offline=True`
for cached history requests. Inspect the selected publications via
`data_config.terms_json`. The existing `market_data_config` keeps a fixed grid
and lot size.

### Book freshness

Set `max_book_age_ns` on `TBankDataClientConfig` or pass it to the sandbox
or production execution configuration's `market_data_config` method. The limit
covers native book requests, depth and delta subscriptions, and derived
quotes. Direct reads accept the same keyword on `order_book_depth`.

```python
data_config = execution_config.market_data_config(bars, max_book_age_ns=5_000_000_000)
depth = await client.order_book_depth(provider, instrument_id, max_book_age_ns=5_000_000_000)
```

In Rust, wrap the complete data configuration in `TBankBookDataConfig`
or call `TBankClient::with_max_book_age_ns` for direct requests and streams.
Use a positive `NonZeroU64`. By default there is no upper age bound.
The independent future timestamp protection always applies.

An exchange event exactly at the limit is accepted. An older image fails
the request or invalidates the stream before publication. The supervised
client uses its existing bounded reconnect policy. Even a consistent book
can have an old timestamp during a pause or on a thinly traded instrument.
After a confirmed heartbeat without a stream image, the client can use
an unchanged REST image to check continuity even if its event is old.
This comparison verifies the listing, depth, levels and timestamps. It
never publishes the REST image, refreshes the cached event time or resets
the reconnect budget. An unexpected change or regression still signals
a gap. The next stream image must pass the age check before publication.

A timestamp regression invalidates the stream and discards the frame.
For an otherwise valid image up to one second behind a usable book, the
client can skip the first one-second wait and request a new acknowledged
stream immediately. All book consumers sharing the client have one such
retry per five seconds. The retry still counts against the same three attempts.
Stale or malformed images and larger regressions retain normal delays.

A locked or crossed book closes the current RPC without publishing the
image. For this failure, an acknowledged snapshot timeout or a failed
idle check, the book supervisor checks the instrument's trading status.
During a confirmed auction or exchange pause it polls every 30 seconds
without consuming reconnect attempts. It then requires a new subscription
acknowledgement and a valid snapshot. Other failures, including a failed
status lookup, retain bounded retries. Candle subscriptions keep their
own pause policy. One-shot requests still reject locked or crossed books.

Across reconnects, idle checks compare against the last stream image.
A repeated two-sided quote with the same exchange time, prices and sizes
does not trigger another strategy callback. Changed levels at the same
exchange time and newer observations still publish. Depth and delta
consumers receive a full snapshot on a new session even if unchanged.
Once a reconnect request is accepted, the old RPC cannot enqueue another
book event. Events already in the data queue can still arrive.

The age check runs at receipt. It cannot expire previously cached data or
guarantee another update. Strategies using retained prices should check
event time again at decision time and monitor socket state.

## Current L2 book requests

A T-Bank data client can return a current book as an `OrderBook`
(`RequestBookSnapshot`), one `OrderBookDepth` (`RequestBookDepth`), or a complete
L2 snapshot batch (`RequestBookDeltas`). Each request reads one instrument
independently. Prices and sizes may change between calls.

```python
self.request_book_depth(
    instrument_id, depth=10, client_id=TBANK_CLIENT_ID, params={"schema": "mbp"}
)
self.request_book_deltas(
    instrument_id, client_id=TBANK_CLIENT_ID, params={"schema": "mbp", "depth": 10}
)
```

With a catalog attached, specify `schema="mbp"` to route these two requests
directly to the client. Omitting the schema retains normal catalog routing.
The client accepts depths from 1 through 50, defaulting to 10. Omit date
bounds and catalog writes. Only the depth request accepts a limit of one.
Strategies receive the rows via `on_historical_book_depth` and
`on_historical_book_deltas`. Replay the entire delta batch, including the
initial CLEAR, to replace prior levels. Every row carries F_SNAPSHOT and
the final row carries F_LAST, including for a timestamped empty book.
Sequence zero indicates that no exchange sequence was supplied. These
requests cannot recover intermediate changes between snapshots.

## Current best bids and offers

Use a native `RequestQuotes` from Rust or `request_quotes` from a strategy
to obtain one two-sided quote per configured instrument. The `bbo` schema
routes the request to the client even when a historical catalog is registered.

```python
self.request_quotes(
    [self.share_id, self.fund_id],
    client_id=self.data_client_id,
    params={"schema": "bbo"},
)
```

The client validates all instrument IDs and UIDs before reading level one
in request order. This sequential request can cover more than 16 instruments.
Each quote retains its exchange timestamp and native quantities. The
batch shares one availability time after the last read. The books are
observed sequentially. If configured, `max_book_age_ns` applies both
at each receipt and at batch completion. The client stops as soon as the
oldest exchange price exceeds the limit. A missing side, invalid book,
regressed receipt clock or stale member fails the entire request without
a partial response.

For direct reads, `TBankClient::current_quotes` in Rust returns the common
receipt timestamp and native quotes. Python returns a list of `QuoteTick`
objects with the same `ts_init`. For example, to require all observations
within five seconds of completion, use

```python
quotes = await history_client.current_quotes(
    provider, instrument_ids, max_book_age_ns=5_000_000_000
)
```

Without a freshness bound the broker can return a previous session's book.

Leave both time bounds unset. Only a single instrument accepts a limit
of one. The response follows the standard request callbacks, including
`on_historical_quotes`. It does not subscribe the strategy to live quotes.
Historical ranges and catalog write-back are unsupported for this snapshot.

## Live transport events

The T-Bank data client publishes gRPC transport changes through
`SocketStateChanged`. In Rust and Python, subscribe to socket state before
requesting market data. The event carries the configured data client ID.
Use the endpoint received in the event when requesting a reconnect.

```python
def on_start(self):
    self.subscribe_socket_state(client_id=self.data_client_id)
    self.subscribe_quotes(self.instrument_id, client_id=self.data_client_id)


def on_socket_state(self, event):
    self.log.info(f"{event.endpoint} {event.state}")


def on_stop(self):
    self.unsubscribe_quotes(self.instrument_id, client_id=self.data_client_id)
    self.unsubscribe_socket_state(client_id=self.data_client_id)
```

Quotes, book depth, book deltas, trades, instrument status and index prices use
`tbank-quotes-`, `tbank-depth-`, `tbank-deltas-`, `tbank-trades-`, `tbank-status-` and
`tbank-index-` followed by the instrument ID. The candle endpoint uses
`tbank-bars-` followed by the full bar type. A label outside the native
endpoint character or length limits uses a SHA-256 digest after its prefix.

A connected event marks an open transport. Continue to require a fresh,
validated observation before acting on prices. An active stream loss
publishes one disconnected event. Failed connection attempts, retry
exhaustion and deliberate unsubscribe do not add a disconnect event.
`DataClient.is_connected()` becomes false when a retained subscription
worker fails permanently. Release the failed subscription and repair any
required history before subscribing again.

For a quiet instrument, opt into a single initial quote with
`config.with_initial_quotes(max_age_ns)` in Python or wrap the online data
configuration in `TBankInitialQuoteConfig { base, max_age_ns }` in Rust.
The positive limit applies only to the initial snapshot. A stricter
`max_book_age_ns` still applies. By default the client waits for the stream.

After a verified subscription acknowledgement, a depth-one REST snapshot
can supply the first two-sided quote if the exchange event is no later
than stream opening. The pending stream read keeps its deadline and takes
priority. The quote retains its exchange and receipt times. An identical
first stream image produces no second callback. This also applies to the
quote subscriptions of native option chains. An initial quote can reach
strategies and the order emulator, so choose a limit appropriate for the
intended use. This setting never refreshes a quote on reconnect.

Quiet quote, depth and delta subscriptions can stay connected without publishing
a new price. Each idle window requires a new timestamped heartbeat from
the acknowledged stream and an independent REST book at the subscribed
depth. The exchange time and levels must match the preceding book. If the
stream has yet to send its first book, the REST observation must predate
or coincide with opening the connection and cannot precede the previous
session's last event. Quote checks require both sides. A successful check
leaves the event timestamp and retry budget untouched. Missing heartbeats
and mismatched books trigger the normal gap handling. Direct calls to
`BookStream::next_snapshot` still time out without a snapshot.

Use `self.reconnect_socket(event.client_id, event.endpoint)` for a selected
active quote, depth, delta, status, index or candle transport. The request keeps
the normal retry limits and candle overlap checks. Duplicate requests
coalesce during recovery. Anonymous trades require explicit history repair
and resubscription. A socket event cannot confirm an order outcome.

After the client accepts a reconnect, a pending status or index response
from the old connection cannot advance the comparison timestamp or suppress
a replacement event. A candle repair still waiting for history is discarded.
The next session reconciles from the last published close or the original
start time. A batch already queued before acceptance can still reach the
strategy after the request.

### Private execution streams

For T-Bank execution clients with private readers, subscribe to
`tbank-private` on the execution client ID. The endpoint groups orders,
trades and any required financial streams. The loss of any reader
invalidates the group. A deliberate client shutdown releases the handle
without publishing a transport failure.

During startup, the execution client opens four readers and verifies the
order and trade subscriptions. If the transport breaks at this stage, it
drops the group, waits 500 ms and tries once more within the node's
connection deadline. Authentication and protocol failures stop startup.
This retry never submits orders or repeats reconciliation.

Once initial financial reads begin, a failed reader aborts startup without
waiting for its peer. If both subscriptions are acknowledged but only
one of two required snapshots arrives while the other stream sends
heartbeats, the client can use the same single retry to reopen all four
streams. Both financial snapshots must then come from
the replacement group. Another incomplete pair stops startup, even if
both streams now send only heartbeats. The node connection deadline
still applies.

On the first successful handshake, two acknowledged streams with
heartbeats and no snapshots can still use repeated REST reconciliation.
A production order scope can also reconcile a positions snapshot with
REST when only the portfolio snapshot is missing.
Connection errors identify the affected stream and stage without
including provider messages or credentials.

A strategy can call
`self.reconnect_socket(event.client_id, event.endpoint)` after startup
reconciliation. An accepted request immediately suspends order admission.
The supervisor reopens all required streams together after the normal retry delay.
A connected event reports transport availability. Order admission also
requires successful reconciliation of the broker inventory and journal
and completion of pending private writes. The supervisor replays account
operations against the opening history and execution facts, including
partial fills. It checks positions, cash and withdrawal limits, verifies
reservations for working orders and rejects changes to a working order
during replay. A mismatch keeps admission suspended until reconciliation
succeeds. During startup and while a write
is pending, manual requests are unsupported. Duplicate requests during
recovery leave the current attempt in place.

For a RUB spot wallet, recovery compares the private Positions and Portfolio
streams with the corresponding REST snapshots. When Portfolio includes
currency rows, only one RUB000UTSTOM row is supported. It must match free
plus blocked RUB in Positions. The currency row's `blockedLots` is a monetary
amount. The client compares it in nanorubles, without a lot multiplier.
For working orders, the initial account state, mass status and subsequent
cash refreshes each reconcile history and withdrawal limits within a single
set of opening and closing inventory reads. Each phase requests fresh data. Each operations cutoff must
fall between matching account snapshots. The client also verifies the active
orders, their execution prefixes and stop inventory on both sides of the
refresh. Order acceptance can precede the reported account update.
After a release, a stale private block prevents reconciliation until the
streams agree. A confirmed reservation stays locked in the native account.
Portfolio alone cannot authorize spending or replace a missing wallet.

Strategies can query `self.cache.execution_streams_ready(client_id)` in
Python or `cache.execution_streams_ready(client_id)` in Rust. For T-Bank
cash clients with private streams, this returns false during startup,
after a disconnect, during reconciliation and while writes are pending.
It follows the current stream generation, including after a reconnect.
An unknown client or a client without a check returns `None`.
A true result describes stream readiness at the time of the call.
Risk checks, order admission and account updates still apply.

For a single sequential cash cycle, check
`self.cache.can_release_order(order, client_id=client_id)` in Python or
`cache.can_release_order(Some(client_id), &order)` in Rust. Omit the
Python client ID or pass `None` in Rust to use the cached order route,
then the venue or default route. A missing check imposes no restriction.
The T-Bank cash client checks stream health, command availability, pending
orders and the reconciled cash balance. A fill can arrive before this
balance refresh. On a false result, evaluate the signal and holdings again
on the next fresh quote. The check neither reserves the client nor submits
the order. It is conservative for accounts with working orders and is
also used by OrderEmulator.

RiskEngine checks the selected client's stream readiness before reserving
funds or forwarding a submission or amendment, including when standard risk
checks are bypassed. A false result denies the whole list or batch with
individual denial events. Modifications retain their original route and
command IDs. Cancellation and query paths remain available. Clients without
a stream check keep their existing behavior. The T-Bank client also verifies
the stream generation when it processes the command.

If positions and portfolio supplied the financial baseline, recovery
requires new initial snapshots from both streams and fresh acknowledgements
for orders and trades. Missing snapshots keep admission suspended. The
client checks the new financial sessions against broker inventory and
publishes their identifiers internally as a pair only after reconciliation.
A command prepared against the previous pair cannot use the new sessions
for admission. Clients with a REST baseline reopen orders and trades only.
Their commands are bound to the current private order session.
REST-only clients without private readers do not register this endpoint.

## Compare candle sources before replay

Use Rust `BarMapping::compare_bars` or Python `RussianBarMapping.compare_bars`
with two ordered series in the same native units. Include indicator warmup.
The comparison uses exchange closes in `(start_ns, end_ns]`. Both series must
have been available by `as_of_ns`. A later receipt, overlap, duplicate or
different bar type fails the comparison.

```python
report = mapping.compare_bars(
    reference, candidate, start_ns=start_ns, end_ns=end_ns, as_of_ns=as_of_ns
)
if not report.same_values or report.receipt_mismatches:
    raise ValueError("Check source coverage, prices, volumes and receipt clocks")
```

`shared` counts paired closes. Inspect `reference_only`, `candidate_only`,
`price_mismatches`, `volume_mismatches` and `receipt_mismatches` for the
affected UTC close times in nanoseconds. A close can have multiple differences.
`same_values` requires nonempty matching closes and OHLCV. Assess common gaps
against a published calendar separately. For simulated replay, apply the
same explicit availability model to each source before comparing receipts.

## Session coverage for historical requests

Attach a `RussianTradingCalendar` to a configured or provider-resolved bar type in Python.
In Rust, wrap the client configuration in `SessionDataConfig` and key each
`CalendarPolicy` by native `BarType`. Both factories support calendars on
fixed and dated mappings. The ISS factory also accepts a historical cache.
For T-Bank, a configured instrument provider supplies the authoritative
class code. Without a provider, use board-qualified native symbols. An
unqualified symbol alone cannot independently establish a board.

Use `TBankInstrumentUniverse::trading_schedule_groups` in Rust or
`TBankInstrumentProvider.trading_schedule_groups()` in Python to resolve
schedule codes from the selected listings. Codes are uppercase and each
group retains provider order. For example, CETS currency and metal
listings can use different calendars even on the same board. The
`None` group retains unresolved `UNKNOWN` listings. Leave their coverage
unknown. Never substitute the venue name or a closed day.

```python
groups = provider.trading_schedule_groups()
unresolved = groups.pop(None, [])
archives = {}
for code in groups:
    archives[code] = await client.trading_schedule_archive(code, start, end)
```

Day labels must be UTC midnight on a date in the inclusive request
range. Intraday requests can return the whole day. An end bound at
midnight can include that date. Session intervals may cross midnight.

T-Bank accepts prospective schedule requests from the current UTC day
up to seven days ahead. Retain successive publications for longer recovery
windows. In Rust, use `TradingScheduleEvidence::to_archive` and
`TradingScheduleEvidence::from_archive`. In Python, fetch once and
decode offline without a client or credentials:

```python
from nautilus_trader.adapters.russian import TBankHistoryClient

digest, archive = await client.trading_schedule_archive("MOEX", start, end)
source_sha256, received_ns, days = TBankHistoryClient.trading_schedule_from_archive(
    archive,
    digest,
    environment="sandbox",
    exchange="MOEX",
    start=start,
    end=end,
)
```

Keep the archive digest in a separate trusted record with the environment,
exchange and exact request bounds. It covers the request, receipt time and
raw response. Use the returned response digest `source_sha256` for the
calendar. As with `trading_schedule`, verify the applicable board and
phases separately. A publication cannot establish actual trading activity.

Each session is a half-open interval with UTC nanosecond bounds, the time
the evidence became available and the source SHA-256. The caller must
verify source authenticity, choose the relevant trading phases, normalize
the source's end convention and exclude breaks. A schedule can contain
aliases for the same interval. Select a single representation. Overlaps
are rejected. An empty list asserts a known closure over the entire range.

```python
from nautilus_trader.adapters.russian import RussianTradingCalendar
from nautilus_trader.adapters.russian import TBankDataClientConfig

calendar = RussianTradingCalendar(
    mapping,
    "TQBR",
    open_ns,
    close_ns,
    [(open_ns, close_ns, received_ns, source_sha256)],
    reject_outside_session=True,
)
data = TBankDataClientConfig(
    [(mapping, uid)], "sandbox", token, provider=provider, calendars=[calendar]
)
coverage = calendar.assess(bars, board="TQBR", start_ns=start_ns, end_ns=end_ns, as_of_ns=as_of_ns)
```

For board-qualified TQBR minute feeds such as `SBER-TQBR.MOEX` with
inclusive final seconds, use
`HistoricalCalendar::from_tbank_minutes` in Rust or the Python constructor
below. Select the phases for the instrument explicitly. Pass each source
interval once, in chronological order. Use calendar bounds covering
the complete candle slots. The evening opening at `hh:mm:01` contributes
to the candle starting at `hh:mm:00`. Other phases must start on a minute
boundary. This rule only controls candle coverage. The last second at
`hh:mm:59` belongs to the minute ending at the next minute boundary.
Select `opening_auction_morning` only if the feed publishes a closing
print in the last minute of that auction. The client then requires this
one candle and excludes the order collection period. Other auction
types, aliases, overlapping phases and ambiguous end times are rejected.

```python
# Use days from a verified MOEX schedule covering the requested interval.
phases = {
    "regular_trading_session_evening",
    "opening_auction_morning",
    "regular_trading_session_morning",
    "regular_trading_session_main",
}
selected = sorted(
    (
        (kind, start, end, received_ns, source_sha256)
        for _, trading, intervals in days
        if trading
        for kind, start, end in intervals
        if kind in phases
    ),
    key=lambda row: row[1],
)
calendar = RussianTradingCalendar.from_tbank_minutes(
    mapping, "TQBR", open_ns, close_ns, selected, reject_outside_session=True
)
```

A published session may end after the cutoff. The request must end by
the cutoff, and each observed bar must already have been received.
`HistoricalCalendar.validate_schedule` checks publication and consistency.
`HistoricalCalendar.validate` additionally requires the entire calendar
to have elapsed. Coverage uses the fixed UTC grid of supported intervals.
Inspect `missing_full_slots`, `outside_session` and `partial_or_unaligned`
separately. Each list contains close times in UTC nanoseconds.

Both rejection flags default to false. An illiquid listing can legitimately
have no trades for a full slot. Use `reject_missing_slots=True` only when
the source should report every full slot. Strict historical failures finish
the request without publishing the rejected bars. T-Bank reconnect repair
requires complete, aligned data for the elapsed window and checks the
overlap with the last observed candle. It never fills breaks with synthetic
trades. A historical schedule alone cannot authorize an order or establish
whether trading is currently suspended.

## Exchange sessions

Trade, index and status streams, REST last prices, REST order books,
streaming depth snapshots, private order states, trade batches and stream
heartbeats wait up to 250 ms for the local clock to reach the broker
timestamp. A private order state uses the latest of its creation, trade
and completion timestamps. The streams preserve exchange time and record
local receipt after the wait. Inconsistent event sequences still fail. Larger leads fail the request or stream. Cancel replies use
the same time bound before recording the acknowledgement. An uncertain
reply requires a status query on the original order.

When a client fails to connect, the Rust node error and Python
`RuntimeError` identify the failed client. A typed `ClientConnectionIssue`
can also report clock skew, local clock regression, or a missing, stale
or future-dated futures margin reference. The engines discard provider
error text, including context wrapped around a typed issue. A closing
price can supply market data but cannot replace an executable bid for
margin valuation.

Each market data stream checks heartbeat time independently of trade,
candle, book, index and status timestamps. A heartbeat must match the
acknowledged stream. Timestamps must be positive, no later than receipt
and strictly increasing within that connection. A new connection starts
a new heartbeat sequence. Trade streams reject heartbeats older than
150 seconds. Status and index streams reject heartbeats older than their
35-second idle timeout. A legacy status or index heartbeat with only a
stream ID cannot renew that timeout. Heartbeats never advance the candle
recovery cursor or consume a trade sequence number.

Keep the host clock synchronized and monitor its offset independently
of market data latency. A lagging host can exhaust the subscription
reconnect budget even when the network is healthy. If logs report
`broker event exceeds clock skew limit`, compare the reported lead
with the host offset. Restore clock synchronization and verify fresh
data after resubscribing. Reconcile open orders before resuming trading.

Use `subscribe_index_prices` and `unsubscribe_index_prices` on a strategy
with the T-Bank data client. The [reference list](src/catalog.rs) covers 34 TQBR indices,
including IMOEX, IMOEX2, RTSI, RGBI, RVI and the RUSFAR series.
Subscribe by board-qualified ID, for example `RTSI-TQBR.MOEX`.
A single request for new indices groups up to 16 distinct UIDs per stream.
The last published exchange timestamp can be old, especially for discontinued
or infrequently calculated series. Check it before relying on the observation.
These indices can be watched alongside
a configured instrument universe without becoming tradeable instruments.
The client publishes `IndexPriceUpdate` to `on_index_price` with nine
decimal places. It checks the stream acknowledgement, UID, exchange
source and broker event time. Duplicate and older observations are
suppressed across REST reconciliation and reconnects. An unchanged value
with a new timestamp is a new observation. A failed stream falls back to
`GetLastPrices` with a retry after 30 seconds. Intervening ticks can be lost.

For closed exchange bars, `subscribe_bars` accepts the data engine's
`start_ns` as an inclusive lower bound on close time. A non-null cursor
must be a positive integer in the recovery window. At the next live close
the client retrieves missing completed bars from `GetCandles`. The same
[reconciliation](src/subscriptions/candles.rs) runs on a gap or transport
reconnect. The previous published bar must agree with history on time,
OHLC and volume. A replay of this overlap is suppressed.

A repair partitions the requested time range into exchange pages of at most
12 hours. The client resolves all dated terms before the first request.
Each response can contain multiple lot sizes and price increments. The client
uses the terms at each candle open, including on retries. A revision between
two bars consumes no extra request. Portable dated archives still split at
each revision to retain the source evidence for each dated segment.

The repair uses the minute-aligned exchange close on the live stream as its
grid origin. For example, a four-hour candle opening at 07:00 UTC leads to
a twelve-hour history page ending at 19:00 UTC. Interior page cuts, dated
lot or tick changes and the calendar's expected closes all use that same
grid. A change inside a candle fails before any repair request. A new
close inconsistent with the previously published grid also fails. Regular
historical requests and standalone calendar checks retain the UTC epoch grid.

If the initial connection fails before the first candle, recovery starts
at the requested cursor or, by default, the time the subscription started.
Transport interruptions during connection and streaming share a budget of
three retries (2, 4 and 8 seconds) until a candle passes reconciliation.
Authentication, permission and protocol errors terminate the subscription
even during a reconnect.

Without a calendar, the cursor must be less than 12 hours old and every
intervening slot must be present. A [published calendar](#session-coverage-for-historical-requests)
allows a cursor less than seven days old by default. To change the
limit for both startup and reconnect, set `recovery_days` to an integer
from 1 through 31 in the standard Rust or Python subscription parameters.
For example, the following Python strategy call requests up to 14 days.

```python
self.subscribe_bars(
    bar_type,
    client_id=TBANK_CLIENT_ID,
    params={"start_ns": start_ns, "recovery_days": 14},
)
```

Subscribers to the same bar type share a stream. Repeating
`subscribe_bars` leaves the active cursor and recovery limit unchanged.
To change them, unsubscribe all consumers of that stream before subscribing
with the new parameters.

An explicit limit requires a published schedule covering the cursor
through subscription time. With `recovery_days`, each incoming bar must
fit entirely inside one published session, including the first bar and
the first close after reconnect. Renew the schedule before it expires.
Keep prior schedules for historical coverage.

For explicit UID mappings, pass `terms_json` to Python
`TBankDataClientConfig` or use Rust `TBankDatedDataConfig`. The JSON
array must contain dated publications for every mapped instrument.
Use this mode with separate instrument definitions or offline archives.
To load definitions through the same client, supply a dated
`TBankInstrumentProvider` instead. A current listing alone does not
establish past terms.

When the data client has a historical terms book, live and repaired
bars use the lot size and price increment known at the exchange open
of each bar. A change inside a bar, missing terms or any off-tick OHLC
price stops publication. With a published calendar, repair resolves
terms separately for the full candle intervals in each session. Terms
may lapse or change during a scheduled break. A new lot or tick must
be known by the opening of the first affected candle. A returned candle
in the break still stops publication. Without a calendar, terms must
cover the entire repair window.

Single and batched trade subscriptions resolve
terms at each trade's exchange timestamp, just like trade history. An
unresolved instrument or off-tick price stops the affected stream,
including other instruments sharing that batch.

For quotes, depth and L2 deltas, the data client resolves one set of
terms at each book image's exchange timestamp. All bid and ask levels
must match the published tick. Explicit REST snapshots, idle comparisons
and the gRPC stream use the same conversion. Without dated terms, the
fixed mapping still applies.

The entire repair, including the overlap, must fit inside the schedule
and the selected limit. Each scheduled repair allows two historical
calls per configured day plus two extra calls for dated term changes.
Each call covers at most 12 hours. The default budget remains 16 calls.
No recovered bars are published until the whole batch passes validation.
The repaired bars and pending live bar share the availability time
(`ts_init`) of the validated batch. Each `ts_event` retains its exchange
close. Direct historical requests retain their original page receipt times.
Breaks remain empty. Missing evidence, an unaligned interval or an unresolved
conflict stops publication.

After an acknowledged candle stream times out, the client queries trading
status. A confirmed exchange break, closure or dealer-only period pauses
retries and triggers a status check every 30 seconds. On reopening, the
client still verifies the overlap. Transport failures, failed status checks
and silence during open trading consume the bounded retry budget. A maximum
of three retries applies until the next validated close. Protocol errors
and excessive clock skew stop publication. Each validated bar follows
the standard live callback path.

Use `request_trades` with an explicit UTC start and an optional end. The
client requests whole minutes, then keeps only trades in the inclusive
interval. The exchange feed covers the current minute and the preceding
59 minutes. A missing minute outside that range fails the request.
The client validates the full selection against one instrument-minute budget
before fetching data. For example, 24 instruments can span 60 inclusive
minute buckets. A single instrument may specify a limit to keep the most
recent observations. Verified rows
arrive in event order through `on_historical_trades` with one batch
availability timestamp. A failed member fails the request before any
trades are delivered. The cache keeps newer live trades ahead of older history.

On Unix, set `cache_directory` on `TBankDataClientConfig` to retain completed
exchange minutes, including empty responses. The first observation wins.
The current minute remains ephemeral even if the request crosses a minute
boundary. Pass `offline=True` to replay previously captured minutes without
network fallback. Supply explicit bounds when replaying. The same index is
available from the Python history client and Rust `TBankClient::historical_trades`.

```python
ticks = await history_client.trades(
    provider, instrument_id, start, end, cache_directory=directory, offline=True
)
```

The cache binds each minute to the environment, native ID and UID. It stores
exchange observations in lots. Dated providers resolve lot size, price precision
and tick grid at each trade's exchange timestamp. A fixed mapping applies its
configured lot throughout. Requests are bounded by 1,440 instrument-minutes,
one million rows and 128 MiB of cached data. A cache hit replays an observation
and cannot establish that the venue later published no further trades.
The response timestamp reflects availability of the assembled batch. Keep
original exchange timestamps when writing observations to the catalog.

For backtests, use `TBankHistoryClient.trade_history` to retain the original
receipt times of the source responses. The corresponding Rust methods are
`TBankClient::trade_history` and `TradeHistory::replay` with `ReplayAvailability`.
The default replay uses those receipts, even if an earlier minute was fetched
later. Passing a nonnegative delay models availability relative to each exchange
event. The example uses an assumed 250 ms delay for simulation.

```python
history = await history_client.trade_history(
    provider, instrument_ids, start, end, cache_directory=directory, offline=True
)
observed = history.replay()
for trades in history.catalog_partitions(assumed_delay_ns=250_000_000):
    catalog.write_trades(trades)
```

A single-instrument `limit` selects the latest exchange observations before
replay ordering. Equal availability times retain exchange order, then instrument
request order and occurrence order. Each replay returns a separate vector of
native ticks. Rust `TradeHistory::catalog_partitions` and Python
`history.catalog_partitions()` return one nonempty group per instrument in
request order. Each group uses the widest observed price and size precision
for that instrument so that a single Parquet file can span a tick change.
The original observations retain their dated precision. Use the same
availability policy for all groups in a replay. A combined catalog query can
return equal-time trades in file order. To retain request order across
instruments in `BacktestNode`, supply one `BacktestDataConfig` per instrument
in request order. When several exchange times have the same receipt time,
set `sort_trade_ties_by_event=True` on `BacktestRunConfig` to reproduce
the exchange order across partitions. This option requires trade-only
catalog data and defaults to false. These settings do not alter `Strategy.request_trades`
or the live client clock.

Historical `TBH-` identifiers hash the instrument UID, exchange timestamp,
exact price and quantity, side and occurrence number within matching rows.
They are repeatable for the same observations across overlapping history
windows. They cannot establish continuity with a live session, distinguish
a missing identical trade from a repeated one, or identify private fills.

Use `subscribe_trades` and `unsubscribe_trades` with the T-Bank data client.
The client publishes exchange trades as `TradeTick` after acknowledgement.
A single Rust or Python strategy call with multiple distinct new instruments
shares one stream per group of up to 16 instruments. The client still limits
physical streams and polling tasks to 16 in total. Existing or unmapped
subscriptions use individual acceptance. Each group requires an exact set
of UID acknowledgements from one stream. Each UID retains its own timestamp
and lot conversion. Observation numbers span the entire group.
Unsubscribing one member stops local publication for that instrument.
The server stream remains open until the last member leaves. A protocol
failure stops the group and requires repair for each remaining member.
Each `TBM-` identifier encodes a hash of the stream, subscription and
observation number. It distinguishes equal observations within a session.
It cannot identify a broker fill or deduplicate overlapping history across
sessions. A failed session stops and requires explicit release and repair.

Use the standard strategy subscription `subscribe_instrument_status` with
the T-Bank data client. Initial and periodic snapshots use
[GetTradingStatuses](https://developer.tbank.ru/invest/api/market-data-service-get-trading-statuses)
for groups of 2 to 16 active instruments. If the broker omits a UID, the
client publishes verified statuses first and requests only the omitted
statuses individually. A malformed response, foreign UID or duplicate
invalidates the entire group. The client then checks every UID separately
with `GetTradingStatus`, which also handles single subscriptions.
One call with distinct new instruments shares an acknowledged
[status stream](src/subscriptions/snapshot.rs) per group of up to 16. The client
requires the complete set of requested UIDs before accepting stream events.
If a status subscription fails and some instruments have no status even
after individual reads, the client tries a new stream for the remaining
instruments. That stream requires its own complete acknowledgement. Only
its members report a connected socket. Periodic REST checks still include
all active subscriptions. The client also retries the full group every
30 seconds while an active subscription is excluded. It continues reading
the smaller stream during the replacement handshake. A successful stream
subscription does not require the REST status to recover first.
During a successful handover, connected members keep their socket state
and shared reconnect control. Only returning members announce a connection.
A release or explicit reconnect invalidates a pending replacement.

Each instrument has its own clock and change detection. Unsubscribing one
member fences its callbacks immediately. Reconnecting any remaining member
reopens the group and excludes released instruments. Live frames continue
during periodic REST reconciliation.
It reconciles after acknowledgement, every 30 seconds and after interruption.
The client retries failed stream subscriptions after 30 seconds. A gap can
hide intermediate transitions. Snapshots carry local observation time.
Stream changes carry broker event time and local initialization time. Unchanged
observations advance the watermark without repeating the callback.
If the stream advances while a REST status read is pending, the client
discards that instrument's ambiguous response. For a group read it retries
the affected UID individually. A concurrent update during the single read
leaves the stream status in effect until the next observation.
The reason carries the source enum or `STATUS_UNAVAILABLE` after a failed
read or interruption of an acknowledged status stream. On a transport
error or explicit reconnect the client queues the loss for every remaining
member of that stream before waiting for a REST response. A successful
handover keeps continuous coverage. Released subscriptions, unrelated
streams and instruments excluded from the acknowledgement do not receive
this notification. Socket and data callbacks can run in different orders.
Unknown states leave `is_trading` unset. Order permissions require separate
broker checks.

A T-Bank snapshot exposes `to_instrument_status()` in Rust and Python.
REST snapshots and gRPC updates (fields 4 and 5 of `TradingStatus`) carry
limit and market entry flags separately from the trading phase. Changing
either flag triggers a status callback even when the phase stays the same.
A stream gap carries no entry flags. In Python, `status.order_entry_permissions`
returns `(limit, market)` or `None` if the event has no flags. In Rust,
`status.order_entry_permissions()` returns `Option<OrderEntryPermissions>`.
These flags describe order types. Check API access and account eligibility
separately before routing.

Use `cache.order_entry_permissions(instrument_id)` to read the effective
flags from a strategy. Price indications and short sale updates without
flags leave the previous flags in effect even if the bounded status history
evicts the original event. A replacement phase without flags clears them.
The cache can retain the preceding flags during a status gap. Always check
the gap separately before interpreting the flags.

A Python strategy can read `cache.continuous_trading_session(instrument_id)`
as `(is_open, ts_event, ts_init)` with nanosecond timestamps, or `None`
when there is no explicit boundary. The Rust cache returns
`Option<ContinuousTradingSession>`. The boundary describes continuous
matching. Check the status gap and order type permissions separately.
An auction, halt or break blocks local triggers. After a confirmed opening,
a price must be current on both the event and receipt clocks. A neutral
update preserves the boundary even in a cache with capacity one.
An action-only trading or pre-open update without a trading flag retains
the existing behavior of feeds that supply no explicit opening time.

For example, a closing price session can allow limit orders while blocking
market orders. To replay this combination, pass
`trading_event=InstrumentStatus.order_entry_event(limit=True, market=False)`
to the Python status constructor, or use `OrderEntryPermissions::trading_event`
in Rust. The existing Parquet field preserves the flags and leaves the
source status in `reason`. These permissions do not simulate auction price
formation or allocation.

During L1 and L2 replay, a change from prohibited to permitted entry
during continuous trading retains the book and resting orders. Stops
and touched orders require a fresh price after the change. The simulator
checks the observation and receipt times against the corresponding
status timestamps. A delayed quote from the restricted interval cannot
trigger an order or cause an immediate rejection of a newly submitted
stop. A last-trade or mark trigger must wait for its own price channel.

For MOEX and TBANK_DFA, an explicit `STATUS_UNAVAILABLE` or unrecognized
`SECURITY_TRADING_STATUS_*` with no action or permission opens a status gap.
Rust and Python strategies can inspect `cache.has_trading_status_gap(instrument_id)`.
After recovery, `cache.trading_status_recovery(instrument_id)` returns both
timestamps in nanoseconds. Evicting status observations from the cache does
not erase the gap or recovery time. The risk and execution
engines deny submissions and amendments, including batches, while cancellation
remains available. Local stops wait if either the trigger instrument or the
target has a gap. A confirmed trading event must be current on both event
and receipt clocks. A queued submission or amendment predating recovery
stays denied after trading resumes. A locally held stop uses the verified
release time for both the target and its trigger instrument.
Emulated orders and L1/L2 replay require fresh market
data after recovery. Existing live orders remain at the broker and can fill.
Absence of a status subscription alone does not open a gap.

With the default EventStore registry, live instrument statuses replay in
durable sequence order. Pipeline messages cannot confirm a live recovery.
An encoded position anchor carries continuous session boundaries, effective
order entry flags, pending gaps and recovery clocks for instruments including those
outside the archived position. Restoring it does not invent a status
callback. Duplicate or conflicting permissions or boundaries stop restoration.
For SPBFUT and SPBOPT the flags carry exchange and receipt times. A later
neutral indication cannot refresh the original permission. The cache checks
both clocks against the registered issue, even when the checkpoint arrived
before the definition. A legacy permission without clocks blocks both order
types on these contracts until a status replaces or clears the permission.
Older anchors may lack flags or boundaries. A new status observation
establishes the missing values.
Restoring the anchor requires the original cache blob. After repeated crashes,
keep the linked run files back to the nearest anchor. Recovery reads only
instrument statuses from those earlier runs, leaving their position frames,
orders and balances untouched. A missing, cyclic or quarantined link before
that anchor stops replay. A crash between sealing a predecessor and opening
its child leaves the recovered predecessor available for the next boot.

Loading archived position cycles from Redis or PostgreSQL restores financial
history. Only the frame selected by the journal restores its trading status
checkpoint. Reusing an archived close leaves the journal anchor in place so
that newer status events remain in the replay tail. Missing archive frames
can leave historical realized PnL incomplete. Reconcile reported gaps with
the broker before relying on the totals.

Older recordings without status events or checkpoints cannot establish
these permissions.
Reconfirm the current broker status after startup. When the kernel cannot
restore the configured parent cache or open the journal, normal LiveNode
startup stops before connecting to the broker. BacktestEngine rejects
the failed start and requires successful initialization before accepting
another streaming chunk.

When the native journal writer signals a halt, ExecutionEngine denies
submissions and amendments at dispatch, including commands already queued
by RiskEngine. Cancels and queries remain available during shutdown.
LiveNode reports a failure even if the writer halts during the final flush.
Orders already handed to a client may still execute. After restoring storage,
reconcile open orders, fills, fees and balances against the broker before
resuming. A clean replay of the durable prefix cannot establish what happened
after the last successful commit.

BacktestEngine and BacktestNode can inspect a sealed live run with the same
instance ID and an explicit replay source. Simulations retain their own
history and never acknowledge a pending live recovery. Keep the live cache
available when inspecting runs that reference archived snapshots.

Dealer liquidity does not count as exchange trading. After an acknowledged
exchange book times out, a confirmed break, closure or dealer session pauses
retries until the status changes. Resumption requires a fresh acknowledgement
and a consistent snapshot. No intervening book history is reconstructed.

A locally released order requires a fresh `GetTradingStatus` response with
the configured UID, an exchange trading phase, API access and permission for
its order type. Production cash submissions and replacements use the same
check. A dealer session, an unknown phase or an unavailable status prevents
admission. Cancellation remains available. A status sample cannot guarantee
the phase will remain unchanged until the broker receives the order.
To apply this check to ordinary sandbox submissions and replacements, set
`require_exchange_session=True` on `TBankSandboxExecutionClientConfig`.
In Rust, pass `config.with_exchange_session()` to the sandbox execution
factory. For capped futures shorts, call `with_exchange_session()` on
the result of `with_futures_short_limit(lots)?`. The setting does not grant
short permission or change cancellation rules. The default preserves
ordinary sandbox admission. Existing mandatory checks for releases,
production and scoped replacements cannot be disabled by this option.

## Passive limit changes

In the sandbox, set `max_reprice_book_age_ns=5_000_000_000` on
`TBankSandboxExecutionClientConfig` or use `config.with_passive_repricing(5_000_000_000)?`
in Rust. The window must be positive and at most `max_age_ns`. This also
enables exchange session checks. The default keeps the existing restriction
on price changes toward the market.

In production, pass `max_reprice_book_age_ns` to
`TBankProductionExecutionClientConfig.verify` alongside `risk_profile_json`
and `exposure_limits_json`. In Rust, use
`config.with_passive_repricing(profile, exposure, total, per_instrument, allow_order_lists, window_ns)?`.
The profile must cover at least one share or fund in the authorized order
scope. A bond in the same inventory keeps its existing price restrictions.
This setting preserves order count and list limits. Production list members
and batches require explicit list permission. Other independent working
orders remain subject to the configured portfolio and instrument limits.
The production route rechecks the strategy, Moscow day, position limits and
equity floor including commission. Purchases also require sufficient per-order
and gross exposure headroom. New journal entries bind the quote to the native
account. Older unbound quotes are valid only in sandbox journals. Recovery
and cancellation do not require enabling repricing. Production admission and
replay have local test coverage. Broker acceptance in production is unverified.

Use `Strategy.modify_order` or `Strategy.modify_orders` for independent
unfilled DAY limits, including members of a cash order list. A move toward
the market can keep or reduce the current quantity in whole lots. A buy
must stay at or below the best bid and a sale at or above the best ask.
For example, to raise a two-lot buy to the bid and keep one 10-unit lot,
send both changes in one command.

```python
self.modify_order(order.client_order_id, quantity=Quantity.from_int(10), price=quote.bid_price)
```

The client checks each new size against the last confirmed revision.
A combined reduction requires a retained share or fund identity and
an account-bound quote. Older clients cannot replay such revisions.
Sandbox strategies can also modify an unfilled bracket entry individually
while both exits are held.

After a standalone emulated DAY limit has been released and accepted,
use a single `modify_order` on its original client order ID. The client
checks the released terms and submission event against the journal.
Each passive revision binds its book to the original release ID and
current broker request. All successors remain exclusive until closure,
including after a restart. Linked exits, algorithms and reduce-only orders
are excluded from passive repricing.
Before each batch dispatch, the client validates every remaining price
moving toward the market against the same fresh book. The next dispatch
requires a new book and a reconciled account. A later refusal leaves
confirmed changes in effect. The client
checks own-lot capacity and reserves enough free cash for the new purchase
and commissions without crediting the previous reservation. It samples a
two-sided broker book before dispatch. A higher buy must stay at or below
the bid and a lower sell at or above the ask. The journal retains the quote,
target, other working request IDs and age check for replay. This local check cannot guarantee passive
execution if the market moves before the broker processes the change.

On 2026-12-22 a sandbox LiveNode submitted an SBER-TQBR.MOEX DAY buy
for two lots at 250 RUB, raised the limit to 251 RUB while reducing the
order to one lot, then canceled it. The broker confirmed two distinct
venue IDs and no fills. The account released the entire reserve.
After a PostgreSQL and journal restart the native order retained its
original quantity, one update and the final canceled state. This check
covers a standalone sandbox buy. Production acceptance is still pending.

The broker omitted `timeInForce` on both order states. For a local order
the journal binds the instruction to the request ID. REST and private
stream observations reject a conflicting instruction. An explicit
`TIME_IN_FORCE_UNSPECIFIED` is allowed only for a local DAY or market
order. It cannot establish the duration of an external limit order.

For a new, unfilled DAY order on a share or fund, the execution client
requires `initialSecurityPrice` in RUB to match the journal exactly in
both `PostOrder` and `GetOrderState`. If the acknowledgement omits this
field, the client queries the retained request before recording acceptance.
An explicit price conflict leaves the submission unresolved. Recovery
uses the original request ID without repeating the submission. The venue
identity must agree across both responses. Replacements retain their
price check across all statuses. A fill can have a better execution
price than the initial limit.

## Price increments on MOEX

The instrument's price increment is mandatory for MOEX orders. A price can
have the correct decimal precision and still be off the exchange grid. For
example, `81.9040` is not a multiple of `0.0025`. RiskEngine rejects such
limit and trigger prices with `PRICE_NOT_MULTIPLE_OF_TICK`, including on
amendment. A locally held order uses the trigger instrument's grid for its
stop and the traded instrument's grid for its limit. Invalid modifications
leave the previously held order unchanged. A quantity-only amendment
also rechecks the retained prices. Before releasing a local stop, the
emulator checks the current lot and both applicable price increments.
If the order fails these checks, the emulator cancels it locally before
converting it to a market or limit order.

The simulator checks executable quote, trade, bar and book prices before
using them. The emulator checks both cached and incoming trigger observations.
Risk checks skip off-grid market observations and can fall back to another
eligible price. Currency conversion skips an invalid quote pair and requires
valid bid and ask bars for a bar-based rate. The raw market data remain
available for diagnostics. These checks do not round prices or replace the
age limits below.

For MOEX the simulator, local emulator, risk price selection and portfolio
valuation require a two-sided quote with positive size on each side and a
bid no higher than the ask. A last trade requires positive size. Exchange
event time must be at or before receipt. A market price must be positive
unless the instrument permits non-positive prices. These checks apply
before a tick can update the simulated book or release a local order.
Rejected observations can still reach strategy data callbacks.

MOEX conversion rates require the same quote checks. A pair of bid and
ask bars must also have uncrossed closes. When querying a time window,
a quote or bar received after the end is unavailable even if the exchange
event falls inside the window. MOEX order pricing always requires receipt by the risk check.
An optional age limit also sets the earliest eligible exchange time.
The emulator requires a visible MOEX definition and trigger observation
even without an age limit or a published trading session.

For automatic position valuation, Portfolio skips a quote if either side is
off-grid. It also checks the last trade and bar close before using them as
fallbacks. If no eligible observation remains, the existing stale-price rules
apply until a valid price arrives. Explicit scenario prices and independently
calculated mark prices can fall between ticks and keep their original meaning.

For SPBFUT and SPBOPT, the registered contract lifetime also applies to
automatic valuation, including a previously retained fallback price.
The portfolio keeps event and receipt times so that a late definition
cannot carry an earlier issue's price into the new position. Quotes,
trades, marks and indices use the half-open lifetime. End-stamped bars
exclude activation and include expiration. A price received before its
event is ineligible. Raw cache history remains available for inspection.
Use `cache.price` for the latest price checked against the definition.

## Market price age in RiskEngine

Use the same age limit in live and backtest risk configurations to bound
the age of cached market inputs at the time of an order check.

```python
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.live import LiveRiskEngineConfig, LiveNodeConfig
from nautilus_trader.risk import RiskEngineConfig

limit = 5_000_000_000
backtest = BacktestEngineConfig(risk_engine=RiskEngineConfig(max_market_price_age_ns=limit))
live = LiveNodeConfig(risk_engine=LiveRiskEngineConfig(max_market_price_age_ns=limit))
```

Both Rust configuration builders accept `max_market_price_age_ns` as a
positive `NonZeroU64`. The setting is optional and applies across the
engine. With the limit enabled, the engine compares exchange event time
with the clock at the check. It accepts prices exactly at the boundary
and excludes future events. An old price received recently is still old.

For a market order or an unpriced market-to-limit order the engine tries
the appropriate side of the quote, the last trade, an external bar for
that side, then an external last-price bar. It skips expired inputs.
A trailing order without an explicit price or trigger uses fresh inputs
allowed by its trigger type. Converting a quote-denominated limit or
stop-limit quantity requires a fresh quote for non-inverse instruments.
The engine rejects the check if no eligible price is available.

For account funding checks, the limit applies to every currency pair
used in a conversion. A current quote qualifies when its exchange timestamp
falls between the risk clock minus the limit and the risk clock, inclusive.
If that quote is missing or outside the window, both bid and ask bars must
qualify for that pair to contribute a rate. The engine can use an eligible
indirect path and rejects the check if no path qualifies.

Strategies can query the same decimal rate through
`cache.try_get_xrate_in_window(venue, from, to, price_type, start, end)`
in Rust or `self.cache.get_xrate_in_window(venue, cny, rub, PriceType.BID, start_ns, end_ns)`
in Python. The lookup considers the latest entry per stream. It does not
search the history of a stream for an older price.

The default preserves existing price selection. The risk limit leaves
cached data, portfolio valuation, mark rates, emulator trigger checks and
the configured risk bypass unchanged.

## Closed trades on reported bond accounts

For T-Bank bonds, the broker account report carries the result of each
completed long position. The dated cost calculation uses the historical
clean price, accrued interest and commission of each execution, including
partial sales. A cycle ends when the remaining quantity reaches zero.
Portfolio checks the execution IDs, close times and cumulative amount
against the native position and the latest reconciled account event.
A mark refresh preserves the breakdown.

For example, a completed trade earning 2.34567 RUB plus a separate
10 RUB coupon contributes 2.34567 RUB to the trade series and 12.34567 RUB
to aggregate realized profit. Use `recorded_realized_pnl_amounts` for the
former and `realized_pnl` for the latter in Rust or Python. Realized amounts
on the still-open cycle also contribute to the aggregate. Older reports
without a breakdown, incomplete execution history and inconsistent rows
cannot establish individual trade results. A new complete reconciliation
can supply them after restart.

## Exchange rate age in Portfolio

Set `PortfolioConfig.max_valuation_xrate_age_ns` to a positive number of
nanoseconds to limit the age of currency conversions for current valuations.
For example, pass `PortfolioConfig(max_valuation_xrate_age_ns=5_000_000_000)`
as `portfolio` to both `BacktestEngineConfig` and `LiveNodeConfig`. In Rust use
`PortfolioConfig::builder().max_valuation_xrate_age_ns(age)` with a
`NonZeroU64`. The default leaves existing selection and fallback rules intact.

When configured, each pair must qualify for the same inclusive window used
by the cache. Untimestamped mark rates cannot establish a fresh valuation,
even with `use_mark_xrates` enabled. Current exposure queries return `None`
when conversion fails. A portfolio snapshot may carry the last valid rate,
setting `is_stale` and listing its source in `stale_currencies`. A position
without an initial rate is unpriced. Inspect `unpriced_instruments` before
using a snapshot total. Scheduled snapshots use the scheduled event time
for this check.

This limit is independent of order admission, settlement and the historical
conversion recorded at a trade close. Dated bond, futures and mixed account
snapshots retain their own valuation rules.

## Corrections to realized profit and loss

When a deferred execution commission or financial reconciliation changes
the realized amount of the same recorded close, Portfolio uses the rate
captured for that close. The source currency, cycle and close timestamp
must still match. If the original conversion was unavailable, a later
quote cannot create an account-currency result for that correction.
The native amount remains available even if conversion overflows.

Use `portfolio.recorded_realized_pnl_amounts(currency)` in Rust or
`self.portfolio.recorded_realized_pnl_amounts(currency)` from a Python
strategy. Each row contains a position ID, the close time in nanoseconds
and a `Money` amount. Rows with equal close times keep ledger order.

During initialization Portfolio restores identified closed cycles from
cached positions and their trade snapshots. When the live execution engine
verifies retained fills and a position has a replay history across reopens,
it rebuilds missing NETTING history even when the current position needs
no financial repair. An incomplete archive can be rebuilt if its closes
match replay in order. The engine compares individual executions even
when several closes have the same profit. Duplicate, reordered or
conflicting closes stop recovery. With a snapshot anchorer configured,
a partially retained archive requires the original frames before startup
can proceed. Complete archives preserve their frame identities. Recovery
does not reapply fills to cash or submit orders.

Recovered amounts use their native currency. In that currency
`realized_pnl` retains fractional commissions even when the caller
explicitly selects the settlement currency. A current quote cannot
establish a historical conversion. Aggregate frames without a closing
fill identity cannot establish individual trade amounts.

## Local conditional orders

Use the standard strategy order factory. For example, submit
`self.order_factory.stop_limit` with `trigger_type=TriggerType.BID_ASK`,
`emulation_trigger=TriggerType.BID_ASK`, `time_in_force=TimeInForce.DAY`,
a trigger price and a limit price. Keep the node and quote feed running.
The broker has no resting stop while the emulator holds the order.

Subscribe to instrument status for the execution instrument and any
separate trigger instrument. The emulator checks the native status cache
even when the optional trigger age limit is disabled. A pause, halt,
auction or explicit trading prohibition holds the local order. After
explicit reopening, both the event and receipt times of the trigger price
must reach the corresponding status times. Neutral observations leave
the previous decision in effect while it remains in the bounded cache.
For a cross-instrument trigger, an execution instrument on pause holds
the order even when the signal instrument remains open. On resumption
the price must satisfy both session boundaries independently for exchange
time and receipt time. This also applies to prices cached before submission
and to trailing stop updates. Other orders sharing the signal instrument
retain their own session rules. Without status history the emulator cannot
infer a pause.

To bound the age of trigger prices, pass the same emulator policy to
the backtest and the live node. The following example permits five seconds.

```python
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.execution import OrderEmulatorConfig
from nautilus_trader.live import LiveNodeConfig

policy = OrderEmulatorConfig(max_trigger_age_ns=5_000_000_000)
backtest = BacktestEngineConfig(emulator=policy)
live = LiveNodeConfig(emulator=policy)
```

In Rust, use `OrderEmulatorConfig::builder().max_trigger_age_ns(age).build()`
with a positive `NonZeroU64`. This policy applies to all instruments on
the node. By default it is disabled. A configured emulator compares the
trigger instrument's exchange timestamp with the engine clock, including
when a cached price is used on startup, after an amendment or when a
parent closes. The boundary is inclusive. A trade cannot refresh the age
of a quote. Future and regressing updates are ignored. Trailing stops
also filter stale inputs before activation or repricing.

An emulated order held for a fresh price can miss a crossing during a
feed outage. The next valid price must independently satisfy its trigger.
Monitor the feed and the node. This check is separate from the data
client's `max_book_age_ns` at receipt and from broker admission checks.

When a private execution stream is unavailable or still reconciling,
OrderEmulator retains the local order, its original command and trigger.
Both sandbox and production cash clients also wait for a free command
lane and a reconciled cash balance with no outstanding broker orders.
An unregistered client ID can fall back to another execution route.
The emulator checks that route before transforming the local order.
Restoring the connection alone cannot release a stop. A later price update
must still meet its trigger and freshness conditions.

For sandbox bonds, currencies and single contracts, the execution client
also holds local triggers during startup, recovery, command processing and
journal access. A pending broker request, a working or in-flight order on
the account, or an already recorded client order ID prevents release.
A bond needs a current accrual reference within its lifetime. A later
qualifying tick can release the held order once the client is ready.
The cash and class clients also keep triggers local after restart until
the native cache confirms the submission caused by each interrupted release
for the same account. These checks do not reserve funds or authorize a
broker request.

For a production bond stop, the client checks accrual continuity from the
verified native release through risk admission and broker preparation.
A reference change after release invalidates the request. An ordinary
order uses its original command time. The order and release timestamps
remain distinct in the native history.

The native emulator releases a market or limit order through RiskEngine.
Both T-Bank execution clients check the cached transformation and release
events before removing trigger provenance from the outgoing limit request.
All account, instrument and instruction restrictions still apply. In particular,
production cash admission for local releases defaults to DAY limits.
For a standalone stop-limit or limit-if-touched on a share or fund, set
`time_in_force=TimeInForce.IOC` or `TimeInForce.FOK` on the original order.
The emulator preserves that instruction through release. Production also
requires the equity policy (`allow_immediate_limits=True` in Python),
exposure limits and no working orders. The broker receives a limit only
after the trigger. An unfilled cancellation does not rearm the stop.
Locally released market orders remain unavailable in production.

The [Python backtest](../../../python/tests/unit/adapters/russian/test_provider.py)
checks one release and one fill across repeated quotes. Rust tests reconstruct
a held order in a fresh cache and check the request after risk admission.
The [PostgreSQL recovery test](../../infrastructure/tests/integration/test_cache_database_postgres.rs)
kills the writer after an independent reader observes a held SBER stop-limit.
A fresh LiveNode reloads the route, subscribes to quotes and persists one
release at the trigger. A second restart loads the accountless release in the
local order index without rearming the stop. This test excludes broker I/O.

When the execution client connects, it checks locally active orders without
an account filter. A release can be durable before the first account event.
An explicit client route takes priority. A release without a route affects
each configured client covering that instrument for the same trader.
To inspect a live strategy order, use `order.is_emulated()` while the
trigger depends on the running node. The broader `is_active_local()` flag
also covers initialized and released orders. A local stop cannot monitor
prices while the node is offline.

With the node stopped, call `TBankOrderJournal.read_order_submissions()`
in Python or `OrderJournal::read_order_submissions` in Rust. An existing
Rust owner can call `order_submissions()` under its current lock. Each row
describes one local order, including submissions without a broker reply.
External opening history and commands still waiting for admission have
no row. The original `submitted` event may precede the broker RPC.

The Python source names are `direct`, `order_emulator`, `order_list`,
`bracket_entry` and `unknown`. Only `order_emulator` exposes a `release_id`.
A direct order can also have a causation ID from its initialization.
A legacy record without an event returns `unknown` and no `submitted` event.
An admitted list member or bracket entry retains its `order_list_id`.

```python
for row in journal.read_order_submissions():
    print(row.client_order_id, row.source, row.release_id)
    print(row.initial_request_id, row.request_id, row.pending_replacement_id)
```

A confirmed replacement changes `request_id` and keeps the original event.
A replacement awaiting confirmation appears separately in
`pending_replacement_id`. An abandoned attempt never becomes current.

For a new local release the T-Bank journal stores the exact `OrderSubmitted`
event with the release UUID as its cause. The broker request body is unchanged.
On startup, `ExecutionEngine` checks the original event, the client route,
the native order, the refreshed broker report and cumulative trade coverage
before replay. A rejected order gets no inferred acceptance. Replay makes
no submission RPC. Other adapters opt out by default. Older journal records
remain readable but cannot supply a missing submission event.

For cash accounts, recovery compares the released order type, time in
force, side, quantity and limit price with the original journal request.
It uses the initialization immediately preceding the release, so a later
replacement does not change the comparison. If the cache already contains
a submission, its event ID and release reference must match the journal
even for a canceled IOC with partial fills. An interrupted release can
still recover the missing submission from the journal.

An unresolved release blocks new submissions and replacements on the affected
client. Queries and cancellation of known orders retain their usual checks.
Keep the cache and journal, inspect the logged client order IDs and compare
them with broker order and trade history. Resolve the discrepancy before
reconnecting. A restart with the same unresolved release keeps the block.
Never resubmit a stop based solely on a missing local acknowledgement.

### Independent order lists in mixed replay

Use the standard strategy API for an independent group of DAY or GTD
limits in a configured mixed BacktestEngine or BacktestNode. For example,
a Python strategy can submit a stock limit and an OFZ limit together.

```python
self.submit_order_list([stock_order, bond_order])
```

The equivalent Rust call is
`self.submit_order_list(vec![stock_order, bond_order], None, None, None)?`.
Supply the configured client ID if the replay uses one. The instruments
must belong to the same registered mixed account. Omit the position ID
to open an independent position cycle for each leg. The cache indexes
each cycle as `P-<client_order_id>`. A supplied position ID targets a
single instrument and cannot reserve the same cycle twice.

RiskEngine checks ownership, list membership and each monetary limit.
The replay stages fees, title, cash and margin for the whole list before
reserving one submission slot per leg. An admission failure denies every
leg without committing reservations. After acceptance, fills, amendments
and cancellations are independent. Checkpoint recovery restores the list
in submission order together with its individual order histories and
submission budget. Reduce-only, emulated, contingent and algorithmic
orders are outside this direct mixed replay route.

### Independent lists on a dedicated simulated bond account

In a dedicated bond backtest or local sandbox, submit independent GTD
or scheduled DAY limits for one issue through the same list API. Each leg needs current
settlement evidence, a fee ceiling and a separate position cycle.
Omit the position ID on a NETTING account to assign the same
`P-<client_order_id>` identities as in mixed replay. The admission
decision covers cumulative cash, title and one submission slot per
order. A rejected list leaves the financial journal unchanged.
Accepted legs retain the list ID through independent changes and fills.

### Direct order lists at T-Bank

Use the standard `Strategy.submit_order_list` API to send independent DAY
limits in the sandbox. Use the cash client for shares and funds and the
class client for futures, options, bonds, currencies
and metals. All orders must use the same strategy, venue and execution
client. Omit the position target and algorithm. A single-instrument list
requires one side throughout.

The sandbox cash client also accepts a list of distinct shares and funds.
Each instrument, broker UID and position UID must occur only once. Buys
and sales can appear together. Free rubles must cover all purchases and
fees without credit for sales. Each sale requires unblocked units of its
own instrument. After restart the client checks each undispatched member
against its journal receipt before the engine records a local denial.

In production, first [enable cash lists](README.md#production-cash-admission)
with a scoped daily risk profile, portfolio exposure limits and order count
limits. That permission covers one share or fund per list. To use distinct
shares and funds in one list, call `with_mixed_cash_lists(config.as_ref())?`
from the Rust `execution_client` module or `config.with_mixed_cash_lists()`
in Python. Use the returned copy for execution. At least two equities must
be in both the order scope and the risk profile. Check
`allow_mixed_cash_lists` in the instrument's `cash_order_limits` result
or Python's `cash_order_limits_json`.

To limit working orders to one per instrument across standalone orders
and lists, use `execution_client::with_distinct_cash_lists(config.as_ref())?`
in Rust or `config = config.with_distinct_cash_lists()` in Python.
Apply it to a cash list configuration before registering the client.
The copy keeps the account limit and deadline. Check that
`max_working_orders_per_instrument` is 1 in the returned policy.
An existing working order occupies its instrument's slot.

Each distinct instrument consumes one slot in its own limit and one in the
account limit. A sale in the first position still requires all later buys
to fit within the gross exposure limit. Neither the proceeds nor a projected
reduction in exposure can fund the remaining orders.
Before each dispatch the client counts both working and remaining orders.
It checks each purchase cap, combined gross exposure, aggregate position
size, available cash and the equity floor after commissions. Only the
remaining orders need new reservations. Unconfirmed orders prevent
continuation. Journal recovery works with list submission disabled.
Broker acceptance and recovery of a production list remain unverified.

Shares and funds require a reconciled spot baseline and an open session.
Before each dispatch the cash client refreshes account access and the
terms of each remaining instrument. For each price it checks the
own-funds lot limit and requests a broker estimate concurrently. It
compares the active broker orders before and after each pair of reads and
checks the combined purchase cost or unblocked sale quantity. The fee
reserve includes commissions for working limits. The client waits for
the native account to reflect the new broker reserve before continuing.
A partial fill stops further cash submissions until reconciliation.
An unfilled cash list member can shrink in whole lots after dispatch.
It can move away from the market or use an enabled passive change.
Its dated terms must remain unchanged. Recovery follows the
confirmed replacement chain to verify the original list membership.

For bonds, the risk engine checks
each dirty notional and reserves cash or securities across the list using
one accrued interest observation. Before each dispatch the sandbox client
checks all remaining legs against fresh broker balances, working orders
and holdings. Sale proceeds cannot fund commissions. Locally emulated
groups follow the separate release checks below.

Submission is sequential. The client verifies list membership and checks
the order instructions before sending the first request. Each order has
its own broker request ID. The next order waits for the node to apply
the previous acceptance or fill and checks the account and working orders
against a fresh broker observation. The class client uses the five-second
lifecycle poll. While a cash list waits for a reservation, the sandbox
cash client checks recovery once per second. The production client checks
every three seconds. Each leg must pass admission before the shared
[list deadline](#command-freshness).
The same deadline bounds pre-dispatch reads. It never interrupts an
admitted submission or its reconciliation. For unsent members, the
strategy receives an `OrderDenied` linked to the initialization event.
Its reason distinguishes expiry, a future timestamp, unavailable native
state, admission refusal, production risk denial, cancellation and pending
recovery.

When the client schedules a cancellation for an active list member, it
stops waiting for synchronization or read-only checks on the remaining
orders. The broker receives cancellation requests only for the specified
targets. Orders already admitted continue through submission and
reconciliation. Unsent orders receive an `OrderDenied` with the reason
`VALIDATION_FAILED: T-Bank list interrupted by cancellation`. This does
not confirm that the broker canceled the targeted order.

For standalone orders, `cancel_order` and scoped `cancel_all_orders` can
interrupt the client's read-only checks before submission. This includes
market orders and position reductions. The client matches the original
initialization and position route before any broker normalization. The
strategy receives an `OrderDenied` linked to the initialization with
`VALIDATION_FAILED: T-Bank submission interrupted by cancellation`.
Once the worker claims the order, cancellation cannot interrupt dispatch
or settlement. Reconcile the venue state before retrying. This local
cancellation path excludes bracket entries and emulator releases.

A strategy can also call `cancel_order` for a member still in
`INITIALIZED` while the list is active. The client verifies the original
initialization and route and checks whether the worker has admitted the
order. If the order is still waiting, cancellation stops admission for
all remaining members without a broker request. Previously accepted
orders remain active. If the worker already admitted the target, the
client cannot confirm a local cancellation from the cached status.
Check the native order events and cancel the accepted order separately
if needed. Batch cancellation excludes local orders. A scoped
`cancel_all_orders` also stops waiting members of a matching list, even
before the first order has reached the broker. The strategy, instrument,
client and optional side must match, and the command must be at least
as recent as the list.

A list can have a partially submitted result. A failure stops subsequent
dispatch and produces denials for unsent orders. An uncertain request
stays under reconciliation. Already accepted orders remain active and
can be canceled separately. On restart the client verifies journaled
list submissions against broker reports and native initialization events.
Recovery never resends an interrupted list. The first dispatch records
the client order, initialization event and broker request IDs of the
remaining members in the same journal entry. After reconciling the
submitted orders, ExecutionEngine denies each still-initialized member
whose request was never journaled. A conflicting identity or a gap
between submitted members stops recovery. A restart cannot infer the
remaining members from a legacy journal or a crash before the first
entry. Check the original list and broker inventory before retrying
any order that remains initialized.

### Local OCO pairs in sandbox

The [Python strategy test](../../../python/tests/unit/adapters/russian/test_provider.py)
constructs two DAY stop-limit orders with reciprocal `linked_order_ids`,
`ContingencyType.OCO`, one order list ID and a local emulation trigger on
each leg. Use `Strategy.submit_order_list` with an explicit execution client
ID. Configure the route for the venue in backtest and the sandbox account
in LiveNode. Both legs must share a trader, strategy, instrument, side and
quantity. Parent orders and execution algorithms are outside this route.

Set the same release policy on the backtest and live kernel. This is opt-in
for the whole node. Use only locally emulated reciprocal OCO groups with
this setting. Missing or externally managed siblings prevent release.

```python
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.execution import OrderEmulatorConfig
from nautilus_trader.live import LiveNodeConfig

policy = OrderEmulatorConfig(serialize_oco_releases=True)
backtest = BacktestEngineConfig(emulator=policy)
live = LiveNodeConfig(emulator=policy)
```

Route MOEX data explicitly when building the node. The emulator subscribes
by venue on startup and recovery. A strategy subscription with a client ID
does not configure this route. Assign MOEX to the streaming client even
when a separate MOEX ISS history client is registered.

```python
from nautilus_trader.adapters.russian import TBankDataClientFactory
from nautilus_trader.live import RoutingConfig

builder = builder.with_emulator_config(policy).add_data_client(
    None,
    TBankDataClientFactory(),
    data_config,
    routing=RoutingConfig(venues=["MOEX"]),
)
```

In Rust, use `LiveNodeBuilder::add_data_client_with_routing` with
`RoutingConfig { default: false, venues: Some(vec!["MOEX".into()]) }`.
Check the quote subscription after restart. An emulated order in the
cache alone does not confirm that the feed is delivering prices.

In Rust, pass `OrderEmulatorConfig::builder().serialize_oco_releases(true).build()`
to the engine configuration builder's `emulator` method or to
`LiveNodeBuilder::with_emulator_config`. OrderEmulator holds both legs
locally. RiskEngine checks each release. The first release recorded in
the cache blocks the other leg even if one quote crossed both triggers.
The adapter admits a release only while the sibling remains emulated with
matching ownership and no execution. A first partial fill triggers local
cancellation of the held sibling. Without serialization, if both legs have already
been released when checked, neither can pass this admission check. There is no atomic
broker-side OCO. Keep the node and feed running. A disconnect can leave
a released order at the broker until reconciliation.

Rust tests restore held legs from events and exercise partial fills,
conflicting links and simultaneous triggers. The backtest crosses the
triggers on successive quotes and in a single gap. The OBLG sandbox run
confirmed one released DAY limit, a fill and local sibling cancellation.
A separate OBLG run restored a working DAY limit and its cash reservation
from PostgreSQL, the journal and broker reports. Canceling the working
leg after restart canceled the local sibling. The reservation cleared
after the account refresh. Active recovery checks the submitted event,
its release ID and the reciprocal OCO links before resuming the strategy.
Production rejects these pairs.

The sandbox cash client holds local stops while startup reconciliation,
a private stream outage, a pending account update or another command
prevents submission. The emulator checks the trigger again on the next
price update. A transient crossing can disappear before the client
becomes ready. For a subsequent direct order, wait for the reported
balance and position to reflect the fill and fees. A fill callback
can precede the broker balance update.

For sandbox share and fund IOC and FOK orders, the broker can report a
better execution price in `initialSecurityPrice`. Recovery keeps the
submitted limit in the order report. It accepts a different price only
for a full fill or a partially filled, cancelled IOC when the RUB price
times the executed units matches `executedOrderPrice` exactly. Production
and replacement orders still require the submitted price.

Sandbox DAY limits and share or fund IOC and FOK limits can execute
before the private NEW acknowledgement arrives. The journal keeps the fill
when the request, account and venue order match a single complete
allocation confirmed by Operations. This
requires matching commission and execution time, with the creation time
between order preparation and execution. If a previous version recorded
this acknowledgement as a conflict, reconnect with the same journal and
cache. Recovery checks order state and costs twice before appending the
verification record. Different fees, stages or order dates keep the
account blocked. This allocation check covers a single complete fill.

For direct and emulated share and fund limits, the journal also checks
individual trades in sandbox and production. DAY, IOC and FOK orders
can fill in several trades. DAY and IOC orders can also execute partially
before cancellation. The canceled report retains the executed quantity.
After the journal confirms all trades and costs, a queued NEW or partial
update cannot reopen the order. The order and request IDs, creation time,
side, instrument and time in force must match. A partial update must account
for every reported lot using the original trade IDs, quantities, prices
and execution times. It cannot omit an earlier trade. This check does not
map alternative trade IDs. If costs are missing, the account stays blocked
until two broker reads confirm the execution and commission. A terminal
response reporting fewer executed lots than the private stream blocks
reconciliation.

When recovering a delayed private update from a journal conflict, both
order reads must follow the conflicting message and the retained observation.
The second read must be later than the first. Sandbox REST can return the
same limit fills in a different order. If the journal already holds final
costs, a nonempty list must match every retained trade. Recovery records
the private stream sequence so that replaying the same packet after restart
fails the sequence check.

For share and fund backtests, use `MakerTakerFeeModel` with
`exact_commission=True` in Python or `.with_exact_commission()` in Rust
when the tariff retains fractional kopecks. The model applies the configured
rate to each fill before currency rounding. A commission outside the native
money precision returns an error. Default rounding remains unchanged.
A broker can allocate an aggregate fee differently across trades.

For a simulated cash venue, BacktestEngine and BacktestNode pass the
configured maker/taker schedule to RiskEngine. For equity buys, including
funds represented as equities, an order with a limit or trigger must cover
principal plus the estimated commission. Open orders retain their fee
allowance on unfilled units in risk checks. The account continues to lock
principal. A modification checks the additional funding required. A
confirmed cancellation releases the allowance. Lists of equities use each
instrument's own rate override, price and remaining quantity against one
account budget.

An unpriced market buy checks principal at the observed market price.
The cash account checks the full cost including commission on execution.
An unaffordable fill fails the run. IOC and FOK limits use the taker rate.
Post-only orders use the maker rate. Other orders use the greater rate.
Rebates cannot finance purchases before execution. The estimate uses the
risk price and remaining quantity. Slippage and separate rounding of
multiple fills can change the final charge. Frozen accounts and custom fee
models retain their existing behavior.

The client checks each execution against the reported order stages, the
price increment and the submitted limit. The signed RUB payment must equal
the sum of price times native quantity, including accrued interest for
production bonds. Fees are reconciled separately.

A dated floating-coupon issue with verified unchanged, non-indexed RUB
principal uses the same cash DAY limits as a fixed-coupon issue. The
journal retains a digest of the verified contract independently of accrued
interest. An older production order without this evidence cannot be
reclassified as a floating-coupon order. Pending commands and wallet
observations spanning an accrual reset require a fresh check. Offline
tests cover the reference reset, remaining purchase reserve, sale quote,
replacement and restart after a partial fill. Broker execution and actual
coupon posting on these issues remain unconfirmed.

The cash client can recover holdings and value them in Portfolio from
confirmed operations even outside the trading scope. A synthetic replay
covers two purchases, a partial sale, three fees and a coupon credit. Each
retained final fee must match the commission allocated to that trade. A pending
fee defers valuation of the affected issue.

For terminal share, fund and production bond fills, the client reads the
account operations for the order interval, including commissions. A fee
row can arrive before its parent, on another page or without an instrument
UID. The client joins it by the executed operation ID and requires one
matching executed debit for a nonzero commission. A conflicting instrument,
duplicate debit, ambiguous trade match or incomplete pagination blocks
publication of the fill. The configured page budget covers the entire
account interval. Retained final costs remain reusable on restart.

If a delayed IOC update conflicts with the cancellation before the fee
is final, the account remains blocked. On startup or private stream recovery,
the client can recheck a complete retained trade history against two fresh
order and operation responses. A nonzero fee requires a matching debit.
Both reads must confirm the same executions and individual commissions.
Production requires all order stages on both reads. In sandbox, Operations
can confirm trades omitted by the order endpoint. Missing retained trades,
conflicting private evidence or changes to a previously reported nonzero
fee prevent automatic recovery. The journal stores the verified costs
and terminal observation together before clearing the conflict.

For a single full sandbox fill, Operations may use the venue order ID
as the trade ID while the private stream provides a different trade ID.
Native fill reports and execution facts use the retained allocation ID.
The journal preserves the private ID and checks instrument, side, quantity,
price and time against that allocation. Missing cost evidence or mismatched
execution details prevent this mapping. For an immediate sandbox limit
fill, the private completion message can carry a creation timestamp later
than the execution. The raw stream remains strict. Only journal ingestion
can match this message within the broker clock bound against an already
confirmed allocation. The journal preserves both timestamps.

### Cash brackets in sandbox

For accounts that admit one active order at a time, enable both options
in the emulator configuration for backtest and live nodes.

```python
policy = OrderEmulatorConfig(serialize_oco_releases=True, require_closed_oto_parent=True)
backtest = BacktestEngineConfig(emulator=policy)
live = LiveNodeConfig(emulator=policy)
```

In Rust, add `.require_closed_oto_parent(true)` to the emulator builder above.
This setting applies to all locally emulated OTO children on the node and
defaults to false. During a partial entry, both exits track the filled quantity
locally. Neither can sell until the parent closes. The position remains exposed
during this interval. When the remaining entry fills, expires or is canceled,
the emulator checks the latest price again. It does not replay a trigger that
has since cleared. An active entry is never canceled automatically by this policy.

Use the native order factory with an explicit client route. The [Python test](../../../python/tests/unit/adapters/russian/test_provider.py)
exercises both exits in BacktestEngine. For a flat share or fund instrument
the following strategy method submits a long-only bracket.

```python
def enter(self, instrument_id, quantity, stop_price, target_price, execution_client):
    orders = self.order_factory.bracket(
        instrument_id=instrument_id,
        order_side=OrderSide.BUY,
        quantity=quantity,
        time_in_force=TimeInForce.DAY,
        contingency_type=ContingencyType.OCO,
        emulation_trigger=TriggerType.BID_ASK,
        tp_order_type=OrderType.MARKET_IF_TOUCHED,
        tp_trigger_price=target_price,
        tp_time_in_force=TimeInForce.DAY,
        tp_post_only=False,
        sl_trigger_price=stop_price,
        sl_time_in_force=TimeInForce.DAY,
    )
    self.submit_order_list(orders, client_id=execution_client)
```

For a DAY limit buy, add `entry_order_type=OrderType.LIMIT`,
`entry_price=limit_price` and `emulate_entry=False` to the same factory call.
In Rust use `.entry_order_type(OrderType::Limit).entry_price(limit_price).emulate_entry(false)`.
By default the trigger also applies to a limit entry. Disabling entry emulation
sends the limit to the venue and keeps both exits local. The limit must lie
strictly between the stop and target. The sandbox client requires an active
exchange session, a flat instrument and no other working orders. A working
entry can be canceled. Use the strategy's standard `modify_order` to lower
the price of an unfilled DAY limit while both original exits are still held.
With passive repricing enabled, you can also raise the limit up to the
current bid while keeping or reducing the size. Each new price must stay strictly between
the original stop and target, including after a prior reduction or restart.
You can also reduce the unfilled
entry in whole lots, with or without a price change. For example, use
`self.modify_order(entry_id, quantity=Quantity.from_int(10))` to reduce
a 20-unit entry to one 10-unit lot. The entry cannot grow again. Lot size
and dated terms must remain unchanged. Other submissions cannot share
this working entry. Older clients cannot replay a journal containing
a `ReduceBracketEntry` record.

Each replacement must reconcile the previous cancellation and the new
broker order. After a restart, the execution client replays missing price
and quantity updates in order and verifies both protective orders against
the original submission. The held exits keep their original trigger instructions.
OrderManager can mirror a reduction onto each initialized exit before
the first fill. While the broker reports an unfilled working entry,
startup, account reconciliation and later amendments accept only local quantity changes
matching confirmed entry reductions in order. A replay may lack some of
those changes. A different quantity, new trigger or broker assignment
blocks recovery and further amendments. Exit admission checks the final venue ID, price and executed
quantity against the confirmed revision. A pending replacement or a
partially filled entry cannot be repriced.

The buy triggers two local reduce-only orders. Both require the node
and feed. OrderManager sizes the exits from the filled units. On startup,
OrderEmulator resumes monitoring an unfilled parent and checks the current
position before reactivating a protective order. A conflicting route prevents
reactivation. The cash client verifies the parent, reciprocal links, opening
journal entry, account, strategy and remaining units before preparing a
market sale. The native cache retains the reduce-only flag. The broker request
uses own holdings with margin consent disabled.

The broker must confirm exchange trading for entry and exit. The single active
order restriction still applies. The sandbox cash client registers a local
readiness check with ExecutionEngine in both Rust and Python. OrderEmulator
keeps bracket exits local while the client is busy, private streams are
unhealthy, or the entry, costs and reported cash have yet to reconcile.
The next matching price update retries the check. A recovered price does
not cause a sale on the old signal. No network request is made by this check.

For new entries the sandbox journal records the original submission, list ID
and both exit initialization IDs and trigger terms before dispatch.
If the cache still holds
the initialized parent, startup requires the two original held exits and a
matching broker report. Recovery replays the submission without issuing a
second buy. Earlier journals lack this evidence and cannot repair that gap.

Startup checks the original instructions of both exits even if the entry
has filled. The exits must still identify each other as OCO siblings under
the same parent and list. Each must have started as a reduce-only DAY sale
for the original entry quantity, triggered by the same instrument. This
check uses the initialization events so an authorized resize or conversion
to a market order does not invalidate the original protection.

During a hold the broker has no protective order. If the feed stops, release
can be delayed indefinitely. Readiness does not reserve the account. RiskEngine
and the client repeat their admission checks after release, and changes in
broker state can still cause denial. A denied exit can leave a position
unprotected. A partial exit fill cancels
the sibling and can leave residual exposure. Reconcile the position and
orders before further action. Production and the single-instrument class
clients reject this route.

The OBLG sandbox run used a one-lot DAY limit buy with a stop already
above the bid and below the buy limit. After the entry filled, both exits
were emulated. The next eligible quote released the stop as a reduce-only
market sell. Its fill closed the position and canceled the local
market-if-touched sibling. Only the entry and the stop reached the broker.
This scenario exercises a trigger already crossed on activation.

The fill and sibling cancellation can precede the final reported balance.
In particular, zero open positions and zero locked cash can coincide with
a free balance that still excludes sale proceeds. Check the reported cash
against both fills and commissions before using the proceeds.
In this run, LiveNode stopped before the final balance update. After
restart with the retained journal and PostgreSQL cache, the strategy
observed the broker's final balance, a flat position and both fills.
The persisted order events were unchanged.

A second OBLG run stopped after a one-lot market buy with both exits
emulated. The sandbox confirmed the open position and no broker orders.
On restart, the emulator restored the quote subscription without a
strategy subscription. With the bid already above the take-profit trigger,
a fresh quote released the market-if-touched exit. Its fill closed the
position and canceled the local stop. The reported cash matched the two
fills and both commissions. Neither run tested a partial broker fill or
an amended entry. Local protection is inactive while the node is down.

## Execution boundaries

Use `TBankHistoryClient.moex_account_instruments` to discover current
holdings alongside additional listings. The matching Rust method is
`TBankClient::moex_account_instruments`. The client checks two observations
of Positions and Portfolio around typed listing resolution. Requested IDs
come first, followed by remaining holdings sorted by native ID. The RUB
settlement wallet is excluded from the instrument list.

```python
provider = await client.moex_account_instruments(
    account,
    [("future", future_id), ("option", option_id)],
    max_age_ns=60_000_000_000,
)
balance, reports = await client.derivative_snapshot(
    account,
    provider,
    max_age_ns=60_000_000_000,
)
```

For bonds with foreign principal and RUB settlement, pass `max_fx_age_ns`
to request current conversion estimates using the same account. Rust exposes
`TBankClient::moex_account_instruments_with_broker_fx`. The selection covers
requested listings, holdings and any traded listings added by `history_max_pages`.
The inventory timeout starts before the first account read. The FX window starts
when listing discovery begins. Each budget must be positive and at most
120 seconds. The client checks that each verified publication still applies
after the second inventory read.

```python
provider = await client.moex_account_instruments(
    account,
    [("bond", bond_id)],
    max_age_ns=60_000_000_000,
    max_fx_age_ns=110_000_000_000,
)
reports = await client.position_status_reports(account, provider, 30_000_000_000)
```

The estimate is for current valuation only. Historical settlement still
requires dated evidence. Discovery does not submit orders or retain the
account for later requests. Configure `with_bond_fx_refresh` separately
when subscribing to live definition updates.

For a cash history audit, include closed positions by passing
`history_max_pages` (1 to 100). Rust exposes
`TBankClient::moex_account_history_instruments`. The client scans executed
trades, coupons, dividends and dividend taxes since account opening.
Requested listings come first, followed by previously traded listings,
additional issues identified by income instrument UID and remaining holdings.
Each additional group is sorted by native ID. A coupon or dividend can
therefore identify an issue without a trade or current holding. A position
UID alone must match a unique listing already in the selection. Account-level
dividends and withholding without listing identifiers remain unattributed.
Both discovery and cash replay reject income with conflicting board,
ticker, family, FIGI or position evidence.
Even with a preselected provider, recovery checks trade operations,
their linked commission debits and order states against the same listing.
An optional identifier can be omitted. A conflicting identifier prevents
recovery even when cash, fees and quantities reconcile.
Discovery checks each trade listing against the current UID, position UID, family,
ticker, board and supplied FIGI. Incomplete pagination, delisted instruments
without a current definition and changed identities prevent discovery.
Keep the original provider snapshot for dated terms and expired contracts.
Discovery alone grants no execution permissions and creates no fills.
The production cash audit also accepts extra untraded futures and options
in a securities provider. Open contracts, nonzero variation margin or
derivative executions prevent a cash-only reconciliation.

```python
provider = await client.moex_account_instruments(
    account,
    history_max_pages=25,
    max_age_ns=110_000_000_000,
)
audit = await client.audit_production_cash_history(
    provider,
    account,
    max_pages=25,
    max_age_ns=110_000_000_000,
)
```

For a quiet RUB securities account in either environment, use
[`spot_execution_snapshot`](OPERATIONS.md#reconcile-a-quiet-rub-spot-account)
on the Rust or Python client to check each historical order and obtain
native fills and external positions together. A position ID can span
several cycles. Use the fills in each cycle to distinguish repeated
opens and closes. A reported bond position carries quantities, clean quotes
and fees. Its realized PnL can be absent even after closing because dated
settlement terms are required for monetary valuation. A missing PnL does
not remove the cycle from the replay archive.

Use [`spot_recovery_snapshot`](OPERATIONS.md#reconcile-cash-and-executions-together)
to obtain `AccountState`, `ExecutionMassStatus` and external netting positions
from one observation window. The positions retain their replay archives.
Check `reports_complete` and inspect the fourth result, `OpeningOrderCoverage`,
for terminal orders missing a limit or time in force.

Rust's `TBankClient::derivative_snapshot` and the Python method above
return one native RUB balance and a signed position report per listing.
The account may hold shares, funds, bonds, futures and options. Include
at least one derivative. Active orders, stops, extra wallets, missing
positions and unconfirmed collateral prevent the snapshot. For held
futures, both withdrawal observations must confirm the complete RUB
block as collateral. The balance counts this amount once within total RUB.

On a quiet sandbox or production account holding only derivatives, use
`TBankClient::derivative_fill_reports` in Rust or
`await client.derivative_fill_reports(account, provider)` in Python to read
native fills without a local order journal. Restore the original provider
snapshot covering every trade, including closed positions. Each positive
quote requires verified terms published by execution time. Futures quotes
stay in points. The RUB wallet includes deposits, commissions, option
premiums, posted variation margin and verified cash option payments. A
complete expiration must match the outstanding long quantity and both
broker identifiers after the final trade. It removes the holding without
creating a fill. Two reads must agree on operations, cash, holdings and
collateral. Missing broker orders, unsupported transfers, ambiguous
expirations or conflicting contract definitions prevent recovery.
Closed contracts remain eligible if the broker still confirms their original
identity and terms. The query leaves order ownership and the local journal
unchanged.

For a single listed contract on a mixed account, use
`TBankClient::contract_fill_reports` in Rust or the following Python call.
The selected listing is checked against the broker again. Supply the original
provider snapshot to cover the execution dates.

```python
provider = TBankInstrumentProvider.from_snapshot_json(snapshot)
fills = await client.contract_fill_reports(account, provider, instrument_id)
```

This query and the archived query below verify only the selected executions
and their linked commissions. An empty result means no matching fills in
the verified operation history. It cannot establish a flat account.
Production requires a matching broker order stage for every trade. Option
premium totals use the contract multiplier in production and the broker's
per-unit convention in the sandbox. Reported fill prices retain the original
quote in both environments. A discrepancy in totals or a missing stage
prevents publication of the entire result.

After the final trading session, the current catalog may omit the ticker
or board. Use `TBankClient::archived_derivative_fill_reports` in Rust or
the equivalent `TBankHistoryClient` method in Python to recover trades
for one contract without a journal in either environment.

```python
provider = TBankInstrumentProvider.from_snapshot_json(snapshot)
fills = await client.archived_derivative_fill_reports(account, provider, instrument_bytes)
```

Supply the trusted original provider with one dated publication for the
contract and the original broker instrument object bytes. Catalog providers
verify the serialized listing. Explicit manifests require the exact bytes
covered by the publication digest.
The query checks the instrument and position UIDs, execution timestamps,
order states and commissions against two reads of the trade and fee rows.
Other contracts may share the account. The result contains fills only.
Use account reconciliation separately to verify balances and positions.
A securities transfer cannot establish option expiration.

For shares, funds and bonds settling in RUB, use
`TBankClient::spot_account_state` in Rust or the matching Python method
in either environment. Supply a provider covering the entire account.

```python
state, reports = await client.spot_account_state(account, provider, max_age_ns=30_000_000_000)
wallet = state.balances[0]
custody = state.info["tbank.spot.v1"]["positions"]
```

The account event and reports use the same second portfolio receipt time.
Two reads of positions, portfolio and withdrawal limits must agree on
the wallet, reservations and inventory. Reports follow provider order and
include flat listings. The custody map uses native instrument IDs and
records `free_units` and `blocked_units` for reported holdings. For bonds,
`dirty_rub_nanos` and `accrued_rub_nanos` are decimal strings for the
entire holding when broker totals reconcile. A missing mark is null.
The cash balance excludes security values and accrued interest.

This observation does not identify which orders own a block, restore
historical cost or authorize submission. Sandbox execution still requires
separate scopes for equities and bonds.

For a quiet production account, supply the saved broker report descriptors
and a provider covering closed as well as open positions. Rust exposes
this mode through `TBankClient::spot_account_state_with_reports`.

```python
state, reports = await client.spot_account_state(
    account,
    provider,
    broker_report_tasks=saved_tasks,
    max_pages=25,
)
```

All reports must be ready and cover every execution. Missing trades,
unmatched payments and unresolved charges prevent publication. The event
includes cash postings and reconciled bond valuations. Each fill uses its
reported clean amount, accrued interest and commission. This preserves
historical costs across nominal changes. The portfolio matches the last
trade, timestamp and quantity to an existing native position. This read
does not create positions or supply broker average prices in the reports.

Use `TBankClient::derivative_account_state` or the corresponding Python
method when you need the native account event alongside the positions.

```python
state, reports = await client.derivative_account_state(account, provider)
balance = state.balances[0]
variation = state.info["tbank.futures_margin.v1"]
by_contract = variation["positions"]
```

The account event and reports use the receipt time of the second portfolio
response. A universe with futures uses a margin account. Without futures
the account uses cash. Confirmed collateral remains part of locked RUB.
The adapter does not allocate account collateral to individual contracts.

The same metadata is available on live derivative account events.
`account_indicative_nanos` and `account_scheduled_nanos` preserve the
broker totals. Each reported derivative row under `positions` uses its
native instrument ID and the fields `indicative_nanos` and `scheduled_nanos`.
Amounts are signed strings in billionths of a ruble. Missing amounts remain
null. In a multiple-instrument universe the two legacy position scalars
remain null. These observations can change between reads. They do not
create cash movements, historical executions or additional margin debits.

For shares, funds, futures and options, the position, delivery and
derivative snapshot queries can also return the broker's weighted average
in `PositionStatusReport.avg_px_open`. The two portfolio reads must agree
on a positive price in the instrument's quote currency or in points for
futures. The second request must start at least one second after the
first response to allow for [broker recalculation](https://developer.tbank.ru/invest/services/operations/methods).
A short freshness budget, inconsistent units, missing prices or a changed
average can leave the field unset. Flat positions, bonds and delivery wallets
do not receive a broker average. The adapter uses `AvgPxReconciliation::OpeningOnly`
so the observation cannot reprice an existing native position. No FIFO or
market price substitutes for a missing weighted average.

These methods verify custody as observed. Closed listings and their
original dated terms still require retained history. A snapshot provides
neither execution prices nor order permissions. The production derivative
execution client can also observe a mixed RUB portfolio under the
restrictions below.

For a read-only position snapshot, pass the broker account ID and a provider
covering the account's securities, derivatives and selected wallets to Python's
`TBankHistoryClient` or the equivalent universe to Rust's `TBankClient`.

```python
reports = await client.position_status_reports(account, provider, max_age_ns=30_000_000_000)
for report in reports:
    print(report.instrument_id, report.signed_decimal_qty)
```

The client verifies the instruments and requires two consistent observations
of broker positions and portfolio within the age budget. Signed decimal units
include blocked holdings. An absent holding yields a flat report for its
configured instrument.

Including RUB-settled currencies or metals requires one verified listing
per delivery asset and coverage of all nonzero delivery wallets. Portfolio
UID, position UID, ticker and quantity must match the verified listing and
the sum of free and blocked units in Positions. Reported blocks must agree.
Quantities are native units, independent of lot size and quote nominal.
A missing asset in both inventories yields a flat report only with a
reported RUB wallet. Fractional or negative deliveries are unsupported.
This read-only snapshot supplies neither cost basis nor order ownership.
Live execution still reconciles reservations and operations separately.

For delivery accounts, Rust and Python also expose `delivery_snapshot`.
It returns native balances and position reports from the same two verified
inventory reads. Between those reads, WithdrawLimits must independently
confirm the total and locked amount of every configured wallet. Missing
zero asset rows are allowed. The RUB total must be explicit, and an unknown
withdrawal currency or a nonzero guarantee prevents publication.
RUB comes first, followed by delivery wallets in provider
order. A flat currency or metal has a zero balance. Non-delivery instruments
appear only in the position reports. A blocked quantity contributes to the
total position once, and remains separate from free units in the balance.
For currencies and metals the broker may express portfolio blocks in lots.
The client accepts the reported value or its whole-lot conversion only when
it agrees with the independent native quantity in Positions. Sandbox sales
also reconcile the RUB commission block against the remaining limit quantity
and verify both wallet totals and blocks against WithdrawLimits. The
sandbox class execution client also performs this independent check for
purchases and when recovering delivery balances without working orders.

```python
balances, reports = await client.delivery_snapshot(account, provider)
for balance in balances:
    print(balance.currency, balance.total, balance.locked, balance.free)
```

This read requires at least one delivery listing and matching nonnegative
RUB wallet components. Only use it where the broker reports settlement cash
as free cash plus blocked cash. It does not attribute reservations to orders
or establish margin capacity.

A sandbox currency or metal sale can specify the strategy's netting position
explicitly. An ordinary sale must have an owned long position and a settled
opening order that matches the broker report. The execution client rechecks
ownership when modifying the order. The original reduce-only flag remains
unchanged. A reduce-only sale cannot be enlarged.

For a quiet account, use `TBankClient::delivery_fill_reports` in Rust or
`TBankHistoryClient.delivery_fill_reports` in Python to read native
`FillReport` objects from account opening. Include the listings for all
executions, even if the positions have since closed.

```python
fills = await client.delivery_fill_reports(
    account, provider, max_age_ns=60_000_000_000, max_pages=10
)
for fill in fills:
    print(fill.instrument_id, fill.last_qty, fill.last_px, fill.commission)
```

This read requires at least one configured currency or metal. The client
compares two reads of executed operations with the broker's order states,
settlement cash and current holdings. It uses broker request IDs for the
client order IDs. Prices in the resulting fills use exchange quote nominals,
and quantities are native units. The broker commission for an operation is
allocated across its trades by quantity. Output is ordered by execution
time, instrument and trade ID. Reading these reports does not assign
strategy ownership or write orders into a running node.

Use `TBankClient::delivery_positions` or the corresponding Python method
to reconstruct native `Position` objects from the same broker checks.

```python
from nautilus_trader.model import TraderId

cycles = await client.delivery_positions(
    account, provider, TraderId("REVIEW-001"), max_age_ns=60_000_000_000
)
for cycle in cycles:
    print(cycle.instrument_id, cycle.ts_opened, cycle.signed_qty, cycle.realized_pnl)
```

The result contains one entry per netting cycle, ordered by instrument
and opening time. Reopening after a full close reuses the account-scoped
position ID. Each cycle retains only its own fills and fees. The strategy
ID is `EXTERNAL`. Account-level transfers and income remain separate from
position PnL. The call leaves the LiveNode cache unchanged.

Missing order history, unsupported cash flows, inconsistent commissions,
working orders, stops or blocked balances prevent a complete result.
The time budget applies to the whole request and each operation scan is
limited to the supplied number of pages.

For a read-only estimate of a currency or metal limit, use
`TBankClient::preview_delivery_order` in Rust with `OrderFunding::OwnFunds`
or the Python method below. Supply whole lots and the exchange price per
quote nominal. The adapter converts it to a per-unit price for T-Bank.

```python
from nautilus_trader.model import InstrumentId, OrderSide, Price

instrument_id = InstrumentId.from_str("CNYRUB_TOM-CETS.MOEX")
preview = await client.preview_delivery_order(
    provider, account, instrument_id, OrderSide.BUY, 1, Price.from_str("12.3755")
)
print(preview.max_lots, preview.principal, preview.commission, preview.estimated_cash_movement)
```

Use `preview_delivery_orders` in Rust or Python for up to 16 distinct
instruments on the same account. Each purchase consumes its estimated debit
from the shared RUB balance. Each sale consumes its fee and must be covered
by existing units. Expected sale proceeds cannot fund another purchase.
If any leg fails, the whole preview fails. Results follow request order.
Each `max_lots` is an individual broker limit before the proposed orders.

```python
gold = InstrumentId.from_str("GLDRUB_TOM-CETS.MOEX")
estimates = await client.preview_delivery_orders(
    provider,
    account,
    [
        (instrument_id, OrderSide.BUY, 1, Price.from_str("12.3755")),
        (gold, OrderSide.BUY, 1, Price.from_str("9700.0")),
    ],
)
```

For a limited preview, pass `exposure_limits_json` to Python's
`preview_delivery_orders` or use Rust's `preview_delivery_orders_with_limits`
with `Some(CashExposureLimits)`. Both fields use billionths of a ruble.
`max_purchase_rub_nanos` caps each debit including the commission.
`max_gross_exposure_rub_nanos` caps marked holdings plus principal across
all buys. Each of the two broker observations must pass independently.
The valuation includes locked delivery units, reconciles currency and metal
marks against the broker's RUB totals, and excludes settlement RUB. Proposed
sales do not reduce exposure. A missing mark for a held asset prevents a
limited purchase preview. These estimates do not enable production trading.

On a multi-instrument delivery account a strategy can call `submit_order`
for several independent limits in the same callback. Sandbox DAY orders
may combine purchases and covered sales on different assets. Use one
side throughout the queue for immediate orders. Omit the position target
and use a different listing for each order. The client queues at most one
order per configured listing from the same strategy. Sandbox DAY
orders may remain open together. Production requires explicit permission
for each immediate instruction and settles one order before sending the
next. Queuing does not authorize another working order or reserve funds.

Each command retains its original deadline. Before dispatch the client
checks the preceding order in the native cache, obtains a new broker
snapshot and rechecks available cash and the strategy's inventory.
An IOC or FOK must reach a terminal state in the cache before the next
wallet check. A canceled FOK must have zero executed quantity.
A cancellation before dispatch interrupts the waiting command. A failed
admission or unresolved submission stops the remaining queue. Orders
already sent keep their individual broker outcomes.

The client records each independent delivery limit in the order journal
before accepting it into the queue. On restart, use the same journal,
native cache, client ID and listings. The execution engine denies only
orders with a receipt and no corresponding submission. It verifies
the original initialization event and time in force before applying any
denials. New queue receipts also bind the listing family, lot size, side,
native quantity and limit price. A changed lot size blocks recovery of a
waiting order. Dispatch must match the admitted quantity in native units
and the original units per lot. A production delivery client can recover these orders even when
restarted in read-only mode. Recovery never sends a waiting command or
grants trading permission. Earlier receipts identify the command and instruction
without its price, quantity or lot size. The oldest journals contain no
receipts for waiting delivery orders. An initialized order alone cannot prove non-dispatch.

For standalone commands, queued limits and independent lists, new journal
entries bind the broker instrument UID, position UID, lot size, price and
quantity precision, minimum price increment and dated terms ID before
dispatch. A mismatch prevents submission or recovery of an initialized
order. A replacement must preserve the original custody identity and
price grid. Denied orders can still be replayed after a listing leaves
the inventory. Older entries retain the checks supported by their recorded
fields. Reopening a journal never adds today's listing to an older entry.

For a native sandbox order list on one instrument, the class execution
client checks the remaining list before each dispatch. This includes
currency, metal and option limits. It checks aggregate cash, fees and
covered quantities alongside working orders. Each leg is still sent
separately and can fail after earlier legs have reached the broker.

The preview account must have full access, no working orders or stops, and matching
unblocked balances in positions, portfolio and withdrawal limits. The cash
movement is the estimated debit for a purchase or net proceeds for a sale.
A sale requires owned units and free RUB for the fee. The estimate expires
with market and account changes and reserves nothing. Sandbox execution
checks capacity and estimated cash again on new delivery orders. Production
execution permissions remain unchanged.

LiveNode's open-order lookback includes resting orders accepted before the
window. With `open_check_open_only=False`, the execution client also returns
the last status of each closed native order retained in this account journal.
The inclusive time filter uses the first durable observation of closure
(`ts_last`). A new broker observation updates the receipt time (`ts_init`)
without moving closure into a new window. Neither timestamp is an exchange execution
time. Only the current request in a replacement chain represents a native order.

The broker's first reported order date supplies `ts_accepted`. Later
responses for that request and venue order can omit the date. Replay
preserves the original date and rejects a different one even after an
omission. Without any broker date the client cannot issue a status report.
A sparse response does not inherit a previous commission.

After stopping the node, call `retained_order_status_reports()` on the sandbox
or production execution config to read the same journal offline. Optional
`instrument_id`, `start_ns`, `end_ns` and `open_only` select reports. A running
owner holds an exclusive lock. Rust exposes
`OrderJournal::read_order_status_reports` for an offline journal and
`OrderJournal::retained_order_status_reports` for its current owner.
Rust callers using a configured inventory can call
`TBankReconciliationConfig::retained_order_status_reports` and
`TBankReconciliationConfig::retained_fill_reports`. Pass the original production
anchor or `None` for sandbox. These methods and their Python execution config
counterparts verify the listing of every local order before applying filters.
Keep every journaled listing in the config and use `instrument_id` to select
one contract. An incomplete inventory fails even for an empty time window.

An order status query over the journal cannot return an empty list
while a private order or trade lacks a local venue order binding.
Live bulk queries first refresh retained orders to resolve lost
acknowledgements. An unresolved binding stops the query before filters
are applied. No external order is adopted automatically.

Offline open statuses reflect the last broker observation. A private trade
or order update can arrive before the corresponding REST response. If the
private streams already show more executed units or a terminal state, the
journal retains the delayed response for reconciliation. It rejects status
queries covering that order, complete execution prefix reads and attempts
to replace it as unfilled. This check also applies after restart. Refresh
the broker status and reconcile the executions before retrying. An
instrument filter can still select an unaffected listing.

The journal counts each trade ID once across private updates and all
retained REST stages for the order. The combined quantity must fit the
broker's executed lots, even after cancellation or a sparse response.
Equal prices and timestamps alone cannot merge different trade IDs.
A single sandbox execution may use the order ID in Operations when its
matched costs and execution details establish the alias. This exception
does not apply to production.

The execution client also checks live order status responses against
private progress before publishing them. This applies to individual
requests and paired sandbox reads. A cancellation probe can still check
whether the remaining order is active while its reported fill count lags.
The probe cannot publish a fill or confirm a cancellation on its own.

The default query covers local orders.
To include executed orders from the verified opening, use the original
instrument definitions and request the opening explicitly.

```python
reports = execution_config.retained_order_status_reports(
    instrument_id=instrument_id,
    include_opening=True,
)
```

Rust exposes `OrderJournal::read_order_status_reports_with_opening` and
`OrderJournal::retained_order_status_reports_with_opening`. Opening reports
use the first verified account observation for both `ts_last` and `ts_init`.
They retain the requested quantity and distinguish a canceled remainder
from a full fill. The limit comes from the broker's initial price, even
when the trades executed at a better price. A selected order with missing
terms, including a legacy record, fails the entire offline query. Use
`opening_order_status_reports` for fresh broker verification. Open-only
queries exclude opening orders.

For diagnostic reads, `OrderJournal::read_opening_order_coverage` and
`OrderJournal::retained_opening_order_coverage` separate complete native
reports from venue IDs missing a time in force or limit price. The Python
execution configs expose `retained_opening_order_coverage()`. This uses the
same listing, quantity, price and identity checks as the strict query and
covers only the selected opening history. Missing fields never authorize
a new order or change the journal.

```python
from nautilus_trader.live import LiveExecutionEngineConfig

# Pass the engine config to LiveNodeBuilder.with_exec_engine_config.
engine_config = LiveExecutionEngineConfig(
    open_check_interval_secs=30.0,
    open_check_open_only=False,
    open_check_lookback_mins=60,
)

# After the node releases the journal, use its execution client config.
for report in execution_config.retained_order_status_reports(instrument_id=instrument_id):
    print(report.client_order_id, report.order_status, report.ts_last)
```

For offline inspection without a token or a verified execution config,
Python exposes the same Rust order and fill readers through
`TBankOrderJournal`. Each call opens an existing file for reading,
checks its scope and records under the exclusive lock, then releases
the lock. Use the broker account string, without the Nautilus issuer
prefix. For production, supply the original first instrument in the
order scope. Omit `production_instrument` for sandbox journals.

```python
from nautilus_trader.adapters.russian import TBankOrderJournal

journal = TBankOrderJournal(
    journal_path,
    broker_account,
    production_instrument=order_scope[0],
)
orders = journal.read_order_status_reports(instrument_id=instrument_id)
fills = journal.read_fill_reports(instrument_id=instrument_id)
```

For a partial fill, use `journal.read_execution_facts(provider, instrument_id=instrument_id)`
or Rust `OrderJournal::read_local_execution_facts`. Restore the original
provider with `TBankInstrumentProvider.from_snapshot_json`. The reader checks
every local order against the listing and terms at submission before applying
filters. Legacy orders without listing details and incomplete execution
prefixes cannot establish this evidence. A pending commission is `None` in
Python and `FillCommission::Unknown` in Rust. Only settled trades can produce
final fill reports. Opening history requires the verified execution configuration.

Cash bulk fill queries require a verified opening baseline and reconciliation
of subsequent trades. Venue-specific queries identify local orders from
the journal and opening trades from verified broker order identities.
A query for an opening trade runs the same reconciliation as a bulk query.
An unknown venue order or a mismatched instrument fails the request.
Fill windows include both endpoints. A selected trade with unresolved fees
cannot produce a final fill report. Partial execution facts preserve pending fees.

After the node releases the journal, both execution configurations expose
`retained_fill_reports()`. Rust provides `OrderJournal::read_fill_reports`
and `OrderJournal::retained_fill_reports` with `GenerateFillReports`.
By default these return native fills for local orders. For the verified
opening trades as well, pass `include_opening=True` or call
`OrderJournal::read_fill_reports_with_opening` in Rust. This requires
the complete verified instrument inventory and an opening baseline.
Each time bound is inclusive and applies to trade time. Use the broker trade
ID and instrument to identify a fill across reads. A new report can have a different report ID.

```python
fills = execution_config.retained_fill_reports(
    instrument_id=instrument_id,
    start_ns=start_ns,
    end_ns=end_ns,
)
for fill in fills:
    print(fill.venue_order_id, fill.trade_id, fill.last_qty, fill.last_px, fill.commission)
```

For sandbox shares and funds, the usual cash client startup captures the
opening baseline. To inspect the account before the first local order,
call `TBankReconciliationConfig::reconcile_opening_fills` in Rust or the
following async method on the sandbox execution config. Use an existing
unlocked sandbox journal with no local orders. The reconciliation reads
broker history and inventory and persists verified opening evidence.
It cannot submit orders, and it does not grant trading readiness.

```python
opening = await execution_config.reconcile_opening_fills()
for order_id in {fill.venue_order_id for fill in opening}:
    trades = execution_config.retained_fill_reports(
        venue_order_id=order_id,
        include_opening=True,
    )
    print(order_id, [(trade.trade_id, trade.commission) for trade in trades])
```

Before recording opening history, the journal rejects private orders
and trades with no local venue order binding. This applies to both
sandbox and production. A matching wallet balance cannot establish
ownership of an unknown trade. Delivery reconciliation repeats this check
on restart, including when every local order was cancelled without a fill.
Account-wide recovery reports also require each local order observation
to cover the latest private execution progress.

After complete broker reconciliation, LiveNode rebuilds missing closed
cycles for account-scoped external netting positions from the retained
replay log. This also applies on a PostgreSQL restart. Earlier closes
appear in `cache.position_snapshots(position_id=position.id)`. The last
cycle stays in `cache.position(position.id)`, even when closed. Portfolio
includes both in realized PnL. Recovery leaves existing archives and
strategy-owned positions unchanged.

For a single executed order from that opening history, the cash client's
`generate_order_status_report` refreshes broker state. With the node stopped,
the sandbox and production execution configs expose the same query through
`opening_order_status_report`. Rust provides this method on
`TBankReconciliationConfig` for sandbox and `TBankProductionExecutionConfig`
for production. Use at least one order ID from an opening fill. The client
ID here is the original broker request ID used by opening position replay.

```python
report = await execution_config.opening_order_status_report(
    fill.venue_order_id,
    client_order_id=fill.client_order_id,
    instrument_id=fill.instrument_id,
)
print(report.order_status, report.quantity, report.filled_qty)
```

This online query compares two operation reads with broker order state and
the original journal evidence. A canceled remainder retains the original
requested quantity and the actual filled quantity. The broker order date
supplies `ts_accepted`. The current state observation supplies `ts_last` and
`ts_init`, so neither gives the cancellation time. The adapter maps market
orders to DAY as it does for local orders. Limit orders require explicit
time in force and an exact initial limit price. If either is missing the
query fails. These individual reports leave local order ownership, periodic
open-order checks and the journal unchanged.

Use the plural method to verify all executed opening orders in scope
against one account snapshot. Both execution configs expose it in Python.

```python
reports = await execution_config.opening_order_status_reports(
    instrument_id=fill.instrument_id,
)
```

In Rust, pass a `GenerateOrderStatusReports` command to
`opening_order_status_reports` on the same configs. The cash execution
client also accepts the boolean `include_opening=true` in the command
params to return these reports before the local reports. Leave it unset
for periodic open-order checks. Opening reports require `open_only=false`
and exclude external orders without executions. An inconsistency in any
selected order or execution fails the entire query.

Sandbox currency and metal accounts support the same single and batch
opening queries. The delivery client accepts `include_opening=true` and
sorts the combined reports by acceptance time, instrument and venue order.
The account must have no working orders or active stops during an opening
refresh. Each subsequent local execution needs its final settlement.
The sandbox may omit the duration of a historical limit order. In that
case the order query fails and the verified fills remain available.

For the batch, `ts_last` records when the journal first observed the opening
account snapshot. Both time bounds are inclusive on that timestamp, which
stays fixed across later income postings. It does not identify the exact
terminal event time. The fresh broker observation supplies `ts_init`.

For a running client, `ExecutionClient::generate_retained_execution_facts`
refreshes journal-scoped trades for cash and single-instrument sandbox
accounts. The class client holds the journal lock through broker and cache
checks. A conflict fails the request. Use `generate_retained_execution_recovery`
to obtain the associated order reports and option deliveries as well.

A running Rust or Python strategy can read an individual retained trade through
[`Cache.execution_fact`](../../../docs/concepts/cache.md#execution-observations)
using the account, instrument and trade IDs. The call reads the native cache
without locking the broker journal or contacting the broker.
For updates, subscribe to `EXECUTION_FACT_TOPIC` in Rust or the exact
[`ExecutionFactBatch.topic()`](../../../docs/concepts/message_bus.md#python-topic-messaging)
in Python. The engine publishes newly admitted trades and commission changes
before applying them to native orders and positions. The topic covers all
clients on the bus.

During sandbox cash submission, order queries, cancellation and automatic
recovery, a share or fund can have a posted debit that differs from the
order fee. This includes a partial execution followed by cancellation.
The client rereads the operation and debit twice. Stable, verified trades
are journaled and sent to the execution engine with an unknown fee.
The client withholds final fill reports and confirmation of any canceled
remainder, stops further list submissions and keeps new cash orders blocked
pending reconciliation. Missing or
conflicting trade evidence cannot enter this path.

For a stopped sandbox node, compare the fee on a terminal share or fund
order with the executed operation and its linked fee debit. The Rust method
`TBankSandboxExecutionConfig::audit_order_commission` and Python method
below use two independent broker reads under the journal lock. Pass the
client order ID to inspect a particular order or omit it to inspect the
quarantined request. The complete operation and linked debit must agree
across both reads, including posting times.

```python
audit = await execution_config.audit_order_commission()
difference = audit.posted_fee_rub_nanos - audit.order_fee_rub_nanos
```

Both amounts are positive costs or zero, in billionths of a ruble.
Each commission audit exposes native `execution_facts` from the linked
operation, including trades omitted by a sparse order response. These
facts use the retained observation time and preserve the broker trade
time. A fee stays unknown unless a retained allocation matches the
operation and its debit. Repeated reads do not write new trades into
the journal or publish events to a strategy.

`journal_has_conflict` concerns the entire journal. An audit records no
fills, changes no balances and leaves any quarantine in place. Check the
cash statement separately. A difference must not be silently rounded away.

For a stopped RUB share or fund sandbox with retained opening history,
call `TBankSandboxExecutionConfig::audit_cash_balance` in Rust or
`audit = await execution_config.audit_cash_balance()` in Python.
The audit requires stable custody and cash, no active orders or stops,
and a terminal journal order for every trade since opening. Later deposits
and withdrawals require separate reconciliation.

Each audit uses one `max_age_ns` budget for the entire call, including
pagination and replay. For the cash audit, both history reads must fall
between the two account snapshots. The first history cutoff must cover
every retained terminal order observation. After a timeout or clock
regression, repeat the complete audit while the node is stopped.

Compare `wallet_rub_nanos` with `operations_rub_nanos` from replay and
`orders_rub_nanos` from the same replay using order fees in place of
posted fees. Inspect `commissions` for individual discrepancies.
`amounts_match` (a method in Rust) also checks each fee so offsetting
errors cannot cancel out. Check `journal_has_conflict` separately.
Matching amounts alone do not authorize settlement or restart.

Use `retained_execution_facts` on either execution config to inspect
confirmed trades while a commission is still pending. The method reads
an unlocked journal and checks the configured instruments. Rust exposes
`OrderJournal::read_execution_facts`. The time bounds include both endpoints
and apply to trade time. Set `include_opening=True` to include verified
executions from the opening cash history.

Production cash reconciliation retains individual RUB dividend credits and
dividend tax debits. A share or fund must match the verified instrument and
position identifiers when supplied. A position alone must resolve uniquely.
A posting without either identifier stays at account level, even when the
account has a single holding. The client uses the signed payment supplied
by the broker. It never computes a withholding rate.

After a verified history refresh, Rust and Python strategies can read
`AccountState.info` under `tbank.dividends.v1` when postings exist. The list
contains the complete confirmed history in operation ID order. Each row has
`operation_id`, optional `instrument_id`, `ts_event` in Unix nanoseconds,
`type` (`dividend` or `dividend_tax`) and signed `amount_nanos` as a decimal
integer string. Cash already includes these amounts. Use operation IDs to
deduplicate repeated snapshots.

The native portfolio reads a cumulative summary from the same statement
(`nautilus.reported_dividends.v1`). Rust and Python `realized_pnls` and
`total_pnls` include signed payouts and withholding even after the last
holding has been sold. Account snapshots include this income in realized
PnL without adding it to equity a second time. Instrument queries include
only explicitly attributed payments. For example, a dividend of 10 RUB on
one share and an unallocated tax of 2 RUB contribute 10 RUB to that
instrument and 8 RUB to the account. Neither payment creates a trade close.

For a read-only account audit, pass the verified instrument selection to
a production `TBankHistoryClient`. The client checks two inventory
observations against broker operations since account opening. Active
orders or stops, an incomplete inventory, and unverified operations block
the audit. This query does not open the order journal or authorize trading.

```python
audit = await history_client.audit_production_cash_history(
    provider, broker_account, max_age_ns=30_000_000_000, max_pages=10
)
print(audit.balance.total, audit.holdings, audit.trades)
for entry in audit.transfers:
    print(entry.operation_id, entry.ts_event, entry.amount_nanos)
for entry in audit.dividends:
    print(entry.instrument_id, entry.amount_nanos)
for entry in audit.bond_coupons:
    print(entry.instrument_id, entry.ts_event, entry.amount_nanos)
```

Rust callers can use `TBankInstrumentUniverse::audit_production_cash_history`
with a production client and the same scope and limits.

Both history and opening inventory audits accept non-amortizing indexed
RUB listings supplied by `moex_board_bonds` before their first trade.
The provider verifies the current settlement face, accrual and calendar.
All holdings and operations remain in scope. A position without supporting
trades fails reconciliation. The lower-level manifest-only audit lacks
board evidence and rejects indexed listings.

For executed indexed trades, use Rust
`TBankInstrumentUniverse::audit_production_broker_reports` or Python
`TBankHistoryClient.audit_production_broker_reports` with that provider.
Each trade number and FIGI must identify a report row. The row supplies
the historical clean percentage on the verified quotation grid. Its clean
RUB amount must equal the operation's unit price times its quantity for
that individual trade. The complete operation must also agree on accrued
interest, dirty cash and commissions. Report coverage checks the listing,
side, timestamp to the second and order identity. This works for closed
positions and avoids deriving a price from today's face. It does not
reconstruct historical face values. Use `audit_production_cash_day_with_reports` for opening inventory.
Ordinary cash history and journal recovery still reject indexed trades
without report evidence.

For amortizing RUB issues, use a provider discovered with `moex_board_bonds`.
Reported execution replay checks each clean amount against its percentage
quote and the historical face from the verified ISS repayment schedule.
A trade on a repayment date has ambiguous title and stops replay.

Read principal credits through the reported cash audit.

```python
audit, coverage = await history_client.audit_production_broker_reports(
    provider, broker_account, tasks, max_age_ns=90_000_000_000, max_pages=10
)
for credit in audit.bond_principal:
    print(credit.instrument_id, credit.units, credit.amount_nanos)
    print(credit.nominal_before, credit.nominal_after)
```

Rust exposes `ProductionCashHistoryAudit.bond_principal`. The corresponding
Python type is `TBankBondPrincipalPosting`. A reported account event stores
the credits under `tbank.bond_principal.v1`. Amounts are RUB nanounits and
nominals are decimal strings in RUB per bond. The broker payment must match
the change in nominal times the independently reconstructed quantity.
Partial repayment preserves the quantity and releases proportional clean
basis. Final repayment records a native `InstrumentClose` at par at the
credit timestamp. The position retains its actual fills and has no closing
order. After a restart, `Portfolio` requires the matching principal posting
to value this closed position. The credit contributes to realized PnL
without creating a sale or a synthetic trade in execution analytics.

This path requires an executed cash credit, matching Moscow payment date,
complete trade reports and verified terms. Fixed-face redemption requires
the original unchanged RUB nominal and contractual maturity. Final portfolio
valuation requires zero attached accrued basis. Late payments, unsupported
matured listings and principal credits in a live order journal stop recovery.
This audit cannot grant permission to trade.

With the production node stopped, use the account and original header
instrument to read the last confirmed postings without a token.

```python
from nautilus_trader.adapters.russian import TBankOrderJournal

journal = TBankOrderJournal(path, account, production_instrument=first_instrument)
transfers = journal.read_cash_transfers()
rows = journal.read_dividend_postings()
net_nanos = sum(row.amount_nanos for row in rows)
coupons = journal.read_bond_coupons()
coupon_nanos = sum(row.amount_nanos for row in coupons)
```

For coupons, Rust exposes `OrderJournal::read_bond_coupons` and
`ProductionCashHistoryAudit.bond_coupons`. Each Python `TBankBondCouponPosting`
identifies one issue. A position UID must resolve uniquely when the instrument
UID is absent. An unknown or conflicting instrument UID blocks recovery.
The same credits appear under `tbank.bond_coupons.v1` in reported
`AccountState.info`. Deduplicate snapshots by operation ID. The amounts
already contribute to bond income. For an issue with no executions in the
reconciled history, the account also carries `nautilus.reported_bond_income.v1`.
Portfolio includes that income in realized and total PnL without creating a
position, recording a trade close or adding cash again. Any execution for
the issue, including a closed cycle or a fill awaiting final fees, reserves
its income for the position valuation. A calendar date or an accrued interest
payment on a trade cannot establish receipt of a coupon.

Rust exposes `OrderJournal::read_dividend_postings` and
`ProductionCashHistoryAudit.dividends`. The offline reader returns integer
nanorubles and requires an opening snapshot. Older journals retain their
original encoding. An empty list in an older journal cannot certify that no
dividends occurred. A newly discovered payment that predates the confirmed
cut requires manual reconciliation. Preserve the journal and compare it
with broker history before resuming trading.

The Rust equivalents for external transfers are
`ProductionCashHistoryAudit.transfers` and `OrderJournal::read_cash_transfers`.
The Python record type is `TBankCashTransferPosting`. Deposits are positive
and withdrawals negative. Timestamps are Unix nanoseconds. The production
history reader accepts executed RUB `OPERATION_TYPE_INPUT` and
`OPERATION_TYPE_OUTPUT` rows, checks the signed payment and reconciles the
balance. It compares operation identities, timestamps and amounts on replay,
including transfers that cancel out. A legacy journal without evidence
raises an error on the offline transfer query. The next complete production
reconciliation records the postings already reflected in opening cash
without applying them again. An empty verified list is valid.

For a newly initialized production cash account, the opening wallet
already includes earlier deposits and withdrawals. Each verified account
statement carries the cumulative signed total in
`AccountState.info["nautilus.reported_transfers.v1"]`. The amount in
`total_nanos` is a decimal integer string in billionths of the account
currency. Use the journal for individual postings.

Rust `Portfolio::try_analyzer` and Python `portfolio.statistics()` remove
only the change in external capital since the opening statement. The
first observation incorporating the change supplies the time of the
cash flow for returns. Repeated observations of the same funding total
contribute no additional flow. The account event purge retains the
opening observation, funding changes and daily closing balances. It skips
cleanup if the transfer history fails validation. An incomplete series
cannot establish performance across a migration. Reconcile from a
verified opening before using the statistics.

Cash refreshes, including those for a single production share with an
active order, now query the account history within the configured page
budget. Missing history, a changed posting or a cash discrepancy prevents
publication of the updated wallet. Live broker confirmation of actual
dividend and tax receipts remains open.

For sandbox bonds, currencies, metals, futures and options, a terminal
order can report executed volume without listing the individual trades.
With the node stopped and its journal unlocked, request native fill reports
through `TBankSandboxExecutionClientConfig`. Rust exposes the same methods
on `TBankSandboxExecutionConfig`.

```python
fills = await execution_config.refresh_settled_fills()
```

The refresh reads broker operations from account opening through the query
time and requires a recorded opening snapshot. For offline replay, pass the
combined `items` from trusted archived operations pages, including commission
debits. Python accepts a JSON array, Rust a vector of JSON values.

```python
items = [row for page in archived_pages for row in page["items"]]
fills = execution_config.replay_settled_fills(json.dumps(items))
```

For a bond, currency, future or option, replay directly from one
original publication without a token, a client or a current listing.
Pass the original instrument object bytes covered by the terms digest.
Keep the manifest, dated terms and journal from the same trusted run.

```python
from nautilus_trader.adapters.russian import TBankSandboxExecutionClientConfig

fills = TBankSandboxExecutionClientConfig.replay_archived_fills(
    broker_account,
    archive / "orders.journal",
    (archive / "manifest.json").read_text(encoding="utf-8"),
    (archive / "terms.json").read_text(encoding="utf-8"),
    (archive / "instrument.json").read_bytes(),
    json.dumps(items),
)
```

Rust callers use `TBankSandboxExecutionConfig::replay_archived_fills`
with the parsed manifest, dated terms and operation items. The method
returns native fill reports and grants no trading permissions. It
requires one terms publication and at most 10,000 operation items.
The digest checks consistency with the supplied publication. The caller
must authenticate the source of the publication.

All three queries require terminal orders and return fills for the journal's
retained orders in trade-time order. Each report preserves the exchange
trade time in `ts_event`. All reports share the time the query completed
verification in `ts_init`, including offline replay. All three queries check scope,
quantities, transaction IDs, prices, fees and previously retained evidence
before returning any fills. A missing operation for an executed order,
duplicate trade or conflicting settlement fails the query. The archive is
caller-supplied evidence. No query changes the journal or establishes
current account reconciliation. Live startup still requires its own checks.

For shares, funds and production cash accounts, disconnecting, stopping
or resetting an execution client preserves its exclusive journal for
reconnection. Dispose the live node before opening the same journal
through the public report methods. An active worker keeps the lock until
it exits. Disposal is final for that client. Keep its original journal
and cache when restarting.

During active cash recovery, purchases and sales must match the retained
terms and lot size. For both fixed and floating coupons the nominal must also match.
The client converts only the remaining lots to security units. It compares
the aggregate sale quantity per instrument with the broker's blocked
securities. A sale contributes no cash to the purchase reserve.

Cash sizing and sale coverage checks reject conflicting native IDs,
instrument UIDs, position UIDs and terms. For older journals without a
position UID the other identity checks still apply. The reported quantity
must equal free plus blocked units. Only free units can cover a new sale.

Before building another live node in the same process, drop the previous
node. In Python, call `node.dispose()` and release all references to the
node, including `del node` if it is the last reference. The process permits
only one live node at a time.

For a listed sandbox future or option, use the execution configuration
from the provider with a single contract. Stop and dispose the node before
querying. Stopping alone keeps the journal for a possible reconnect.
Disposal releases the client's ownership. A worker still shutting down
keeps the file locked until it exits.
With a new journal, the account must be flat with verified RUB funding and
no active orders or stops. For an existing account, keep the original
journal. Working orders must belong to that journal.

```python
config = await TBankSandboxExecutionClientConfig.from_provider(
    broker_account,
    token,
    journal_path,
    provider,
    [contract_id],
)
# Only for a new journal on a dedicated account
config.create_journal()
state, status = await config.refresh_derivative_state(
    ClientId("TBANK_SANDBOX_EXECUTION"),
)
```

Rust exposes `TBankSandboxExecutionConfig::refresh_derivative_state`.
The query refreshes the current contract and uses the same opening
checks and reconciliation as LiveNode. It can record a verified opening
balance, broker observations and settlements. It sends no trading commands.
When the futures book is empty, stopped sandbox and production reconciliation
can verify a current contract using the broker's timestamped close. These
temporary definitions never enter the execution cache. LiveNode and the
profiled production order preview still require a fresh bid.
Keep the original native cache for resuming a strategy with local orders.

### Several sandbox contracts on one account

For multiple listed futures and premium options, pass all the journal's
contract IDs and any additional contract to the execution configuration.
The provider must retain the original dated terms for all previous fills.

```python
contracts = await TBankSandboxExecutionClientConfig.from_provider(
    broker_account,
    token,
    journal_path,
    provider,
    [future_id, option_id],
)
state, status = await contracts.refresh_derivative_state(
    ClientId("TBANK_SANDBOX_EXECUTION"),
)
```

LiveNode defaults to read-only for this scope. With the original journal
and no admission profile, an account can recover independent DAY purchases
alongside long derivative positions. The client matches every active request with its retained
contract and price. Both active-order lists must agree with the individual
order states on venue identity, side, requested and filled lots, fees and
order date. The list can quote a future in RUB while its individual
report uses points. Both the limit and any trade prices must convert
exactly on the retained tick grid.
For a partially filled order, any trades in
either list must also match the executions confirmed by Operations.
If a submitted order first shows a partial fill during account reconciliation,
the client publishes its status before the confirmed trades. This gives
the native order its venue ID. A status already sent during the same
request is not repeated when the missing trade details arrive. A status
alone never supplies a fill or a commission. Before reading the next
list or queue snapshot, the worker waits for the native order to reflect
the confirmed cumulative fill quantity within the original deadline.

The client then adds the required futures collateral and option
premiums. Both Portfolio and
WithdrawLimits must confirm the total and the combined block. With held
futures, Positions includes the position guarantee and excludes only the
working order reserve. WithdrawLimits must independently confirm the
guarantee. Subtracting it from the block gives the reserve available to
cover outstanding orders. If this is below reference margin, the client
requires the exact sum of order-specific margin, premiums and fees from
fresh price requests. New order admission still budgets the higher of
reference and order-specific margin. An unknown
order, a stop or a guarantee inconsistent with holdings prevents this recovery.

The client reconciles
one RUB balance against both inventory and withdrawal observations.
It applies premium payments to cash, excludes futures notional, deducts
commissions once and matches variation margin to prior futures executions.
Each position and entry price uses only that contract's fills.

Before publishing production opening fills or accepting a journal baseline,
the client reconstructs signed positions and the RUB balance from retained
trades, commissions, transfers, income and clearing. Mixed histories include
security principal and accrued bond interest. Even offsetting variation
payments require a prior futures trade on the named instrument or, for
account-wide payments, somewhere in the account.

For each contract, all opening trades must agree on broker instrument and
position identifiers, settlement terms, lot size, price increment and monetary
tick even when the net position is zero. Older records without contract or
opening terms still require broker replay to verify cash and distinguish the
settlement families.

Sandbox reconciliation reads the full account operation history again after
checking orders, holdings and cash. It compares all operation IDs and fields
except the pagination cursor. Changed trades, fees or clearing entries block
new settlement records and working fill stages even when the totals match.
Both reads must fit in the configured freshness window. The client can retain
order observations for retry while withholding unconfirmed settlements.

Sandbox DAY purchases can coexist with a short future on a different
contract. Admission requires that short to be within the profile, reserves
sell-side margin for its absolute lot count and buy-side margin for longs,
then uses the greater of aggregate reference margin and the broker guarantee.
Recovery verifies the signed quantity against the journal and both broker
views, with the working purchase block separate from held margin. A purchase
on the short contract remains a cover and cannot enter this opening path.
Working sales still require a single-contract scope.

For sandbox cash-settled premium options, the journal can cover multiple
expirations on one account, including an account with futures. Each
expiration requires an explicit broker operation, an exact payout per
underlying unit, matching long exposure and no working order on that
option. Conflicting quantities, duplicate postings for one contract or a
later trade on the expired option stop recovery. A later trade on a
different listing does not change the result.

The Rust and Python mass status reports expose these settlements through
`option_deliveries`. LiveNode restores retained fills before applying
the reported closes. It checks each settled position on replay and
waits for all closes before publishing the updated broker cash balance.
The position close never adds a second credit to that balance.

Before publishing any position close, the execution engine validates
all deliveries in the broker report against the same account and cache.
A repeated contract within a single report or an inconsistent payout
blocks reconciliation. An identical delivery from a previous successful
report is safe to replay. Live reconciliation stops before inferring
trades from flat position reports if delivery validation fails.

PostgreSQL commits all affected close snapshots in one transaction
after comparing each stored position with the original cache state.
A failed settlement leaves the in-memory positions open and fences
the writer. Reload the persisted positions before retrying, including
after an ambiguous commit acknowledgement. Other persistent backings
must implement batch close storage to accept multiple new settlements
together.

For a new order estimate, call `with_derivative_risk` on this configuration,
then `preview_derivative_order` for one of the selected contracts.
The daily limit and cash budget use the shared account. Short limits apply
only to the specified future. A preview never enables multi-contract trading.

For cancellation after restart, register
`contracts.with_derivative_risk(json.dumps(derivative_risk)).with_derivative_cancellation()`
in Python or call `TBankSandboxOrderConfig::with_derivative_cancellation`
in Rust. If the persistent cache only contains the original contract,
register a TBankDataClient with an instrument provider for the added
contracts before startup. The sandbox client accepts standard cancellation
commands only for the bound strategy and contracts in its profile.
A local refusal emits `OrderCancelDenied`. Each target must match the original DAY
submission in the journal and the order in the persistent cache, including
its venue ID. All targets must pass before dispatch. The trading day limit
does not prevent cancellation. This configuration cannot submit or amend
orders and cannot be combined with IOC admission.

For independent DAY purchases, use `guarded.with_derivative_day()` in
Python or `TBankSandboxOrderConfig::with_derivative_day` in Rust. Submit
ordinary DAY buy limits. The sandbox client
retains each command before dispatch and rechecks the native account
after each leg. A burst can include several purchases of one contract,
up to 128 total requests. Each needs its own client order ID, initialization
event and command ID. The original deadlines still apply. Each open purchase
counts toward the corresponding position and the shared debit limit.
The free cash check preserves held collateral and charges each outstanding
purchase once. Cancellation uses the same profile and
journal checks as cancellation-only recovery. A targeted cancellation
identifies one waiting order. Cancel-all interrupts every matching waiting
purchase. A stopped admission can prevent the remaining queue from running.
Cancellations of accepted orders can queue behind a running worker and
are verified again under the broker lock. Sales, shorts and linked orders
are disabled in this mode.

Use the standard strategy modification commands for unfilled DAY purchases.
The DAY and combined DAY/IOC sandbox policies allow a lower limit price,
a smaller quantity or both. Each batch targets a single contract and
strategy. Other contracts can keep working orders. A partially filled
peer requires complete trade evidence. The client prices each remaining
order again and includes the revised purchase once. The existing position
guarantee stays reserved. The risk profile must still authorize the full
portfolio, including commissions and the minimum free balance.

Each replacement has its own request ID and risk decision. After a lost
response, the client reconciles both request IDs and the active inventory
before using the wallet again. The original submission establishes strategy
ownership across revisions. Use the current venue ID for cancellation.
The cancellation-only policy cannot submit replacements.

Use the standard strategy order list to submit independent DAY buys of
one contract. Submit the list when the command lane is free. The client
records the full membership before dispatch. Each leg inherits the
original command deadline. Before each submission, the outstanding list
quantity must fit the broker capacity at every remaining price. Free
cash must cover all unsent purchases. The gross debit check adds the
remaining estimates to the cost of earlier submissions in this list.
Only the current leg counts toward the next check as a submitted order.
The next leg waits for native acceptance or execution of the previous
one. The broker processes each order individually. An interruption can
leave earlier orders active. Recovery and cancellation of list members
require both the original list admission and the individual risk decision.

To use both instructions on one multi-contract sandbox client, select
`guarded.with_derivative_day_and_ioc()` in Rust or Python. The strategy
uses the ordinary limit order time in force. This mode permits standalone
IOC limits and DAY purchases with cancellation. It requires the same
profile and exchange session checks. The single-mode configurations
remain exclusive.

In one callback, send IOC limits on distinct contracts first. The client
waits for the terminal native state of each IOC before dispatching the next
order. DAY purchases can follow on other contracts. A DAY order cannot be
followed by an IOC in the same queue. Before sending another IOC, wait for
all outstanding DAY orders to fill or be confirmed canceled. Each request
retains its own deadline. The gross debit cap applies across the queue.
Preview the two instruction types separately with `preview_derivative_ioc`
and `preview_derivative_day`. The client rechecks funding at dispatch.

When a sandbox derivative DAY limit is canceled without fills, the
client checks the original limit against the broker state, including the
price unit and dated contract terms. It requires an empty trade list and
zero executed amount, execution commission and service commission before
recording the cancellation. This also applies when the cancellation is
the first state received after a lost submission reply. An initial fee
estimate can remain on the canceled order.

To submit standalone IOC limits in the sandbox, enable them explicitly
on the profiled configuration before registering the execution client.

```python
guarded = contracts.with_derivative_risk(json.dumps(derivative_risk))
execution = guarded.with_derivative_ioc()
builder = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), execution)
```

Rust exposes `TBankSandboxOrderConfig::with_derivative_ioc`. One strategy
can submit independent IOC limits for distinct contracts in the same
callback. The client queues them locally and dispatches one at a time.
Each queued order retains its own original deadline. Before the next
dispatch the client waits for the prior terminal order in the native cache,
reconciles all holdings and the wallet, and checks current broker limits.
The batch debit cap counts the full estimated cost of each dispatched
order, including any canceled remainder.

The native OrderEmulator can release standalone sandbox buy orders of
type `STOP_LIMIT`, `LIMIT_IF_TOUCHED` and `TRAILING_STOP_LIMIT` on the same
contract. Set `emulation_trigger` on the strategy's order. For a trailing
stop, the released limit uses the price updated by the emulator. Only the
resulting limit order goes to the broker. Use `with_derivative_day()` for
DAY orders, `with_derivative_ioc()` for IOC orders or
`with_derivative_day_and_ioc()` for both. The client checks the selected
contract's trading window before consuming the trigger. When a risk
profile is configured, both single-contract and multi-contract clients
check the strategy's current Moscow-day profile, whole lots, order size
and projected net position. A purchase adds to the position already
held by the strategy. A protective order must reduce its targeted position
without crossing zero. If a limit blocks release, the client is busy or
an order is unresolved, the trigger remains local until another price
update. Released orders require exclusive admission and
never join the queue. The client checks the session and funding again
before dispatch.

For standalone sandbox derivative releases the execution client records
both initialization events and the release in the journal before the
asynchronous funding checks. If startup finds this receipt without a
submission, ExecutionEngine verifies the native order and records a local
denial caused by that release. A second recovery preserves the denial.
A conflicting release, submission or broker report prevents this local
outcome. Without a receipt or a matching submission an interrupted release
still blocks new risk. No recovery path resubmits the trigger.

A released DAY order reserves the account until it closes. Recovery
checks the recorded risk decision, the transformed limit and the release
identity before applying a missing submission through ExecutionEngine.
After a partial fill, only the remaining lots count towards the working
reservation. Cancellation requires the original strategy, client and
venue order IDs. The multi-contract route excludes amendments to released
orders and linked exits. A released DAY order must be a purchase.

For a protective IOC limit, set `reduce_only=True` and use a sell to
reduce a long future or premium option, or a buy to cover a short future.
Before consuming a local trigger the client checks the original stop time,
remaining position, opening trades and final commissions in the cache.
The residual exposure must also fit the current contract limits. A trigger
stays local if a partial cover would leave an unauthorized short position.
The position must have no other active order. A later opening under the
same netting ID cannot satisfy an earlier stop. Admission checks the
opening again against broker evidence before dispatch. The journal binds
the release event, target and signed exposure to the same risk decision.

### Production opening purchase of a future or option

The production execution factory defaults to observation and recovery.
To authorize one real purchase, use an inventory of futures and options
with the intended contract as the journal anchor. Establish the opening
with `reconcile_opening_fills()` on the stopped node's production config.
The account must be flat with verified RUB funds, transfers and contract
history. Retain the journal and the native cache across restarts.

Pass `config.with_derivative_purchase(risk)?` in Rust or
`config.with_derivative_purchase(risk_profile_json)` in Python to the
standard production execution factory. The explicit
`ProductionDerivativeRisk` profile must cover the account, strategy,
Moscow trading day and anchor contract. The usual strategy submission
path accepts a standalone DAY or IOC limit buy. A successful dispatch
can create real exposure. This policy has no sell, replacement, list
or position closing capability. Live broker acceptance remains unverified.

An expired command or a definite risk denial records the interruption
before publishing `OrderDenied`. A journal failure halts the command lane.
A fresh command with its own identifiers can follow a recorded denial.
Once the journal records a submission intent the policy permits recovery
and cancellation of the local DAY order under its original limits.
Reopening the same journal cannot authorize another purchase, including
after a rejection or cancellation.

For a single conditional opening, use
`config.with_derivative_trigger_purchase(risk)?` in Rust or
`config.with_derivative_trigger_purchase(risk_profile_json)` in Python.
This separate permission accepts only an emulated stop limit, limit if
touched or trailing stop limit on the anchor future or option. Use the same
instrument for the trigger and the purchase. Subscribe to the trigger feed
and keep the node running. The trigger is local to OrderEmulator. A release
can submit a real DAY or IOC limit buy. Direct purchases, sales, lists,
replacements and additional entries are disabled.

The client checks the contract window, strategy and position limits before
release. The dispatch budget starts at release. The journal binds the
original instruction, transformed limit and release to the funded
submission. Recovery checks these events against the native cache. An
interruption before submission produces a denial linked to the release.
After submission, only recovery and cancellation of a verified working
DAY remainder are permitted. Live dispatch and cancellation of released
orders remain unverified.

For a group of live DAY purchases, use
`config.with_derivative_day_orders(risk, max_orders)?` in Rust or
`config.with_derivative_day_orders(risk_profile_json, max_orders)` in Python.
This opt-in policy can send real orders. Choose a limit from 2 through 128.
Use a reconciled flat opening and submit one standalone DAY limit at a
time. Start with the journal anchor. Wait for acceptance and account
reconciliation before the next submission. Subsequent orders may repeat
a contract or select another future or option covered by the same limits.

The first durable submission records the full profile and order count.
Keep the original journal, trader, strategy and cache on restart. The
client checks every prior order against the broker and native cache.
All must still be accepted, unfilled and free of cancellation requests.
After waiting for an execution slot, the client reads working orders,
stops, history and collateral again. A changed wallet, stale observation
or missing order prevents dispatch. A fill can still race the final RPC.
The limit counts submitted purchases and cannot be increased on restart.
A fill, rejection or cancellation ends further purchases in the group.
Use the standard single, batch or cancel-all commands for confirmed
working orders, including partially filled orders. During reconciliation
of a subsequent purchase, the client can still cancel a verified working
remainder. It checks the original strategy, contract, venue order ID and
execution history before dispatch. A disconnected or halted client rejects
the request. Cancellation does not restore purchase capacity.

This policy excludes sales, replacements, order lists, local trigger
releases and IOC orders. Model tests cover admission, recovery and
cancellation planning. Live acceptance and cancellation of concurrent
DAY orders remain unverified.

For a group that also permits exits, configure
`with_derivative_day_long_only(risk, max_orders)` in Rust or
`with_derivative_day_long_only(risk_profile_json, max_orders)` in Python
before the first purchase. The same DAY entry and cancellation rules
apply. Once every order has reached a terminal state and all execution
costs have been reconciled, submit one reduce-only IOC limit sale at a
time. Use the strategy's netting position ID for the selected contract.
The sale cannot exceed the remaining settled units of that contract.
Both strategy readiness and submission compare all group orders, fills,
netting positions and final commissions in the native cache with the
journal. A missing fee on a closed sibling position blocks further exits
until reconciliation. Wait for reconciliation before the next sale. Sales never allow reentry.
The original journal binds the exit permission. Older groups retain
purchase-only authority. Live group exits remain unverified.

The production journal can retain a first standalone DAY or IOC purchase
of its anchor future or option. Replay requires the original native
receipt, matching listing and order terms, an explicit risk profile and
a reconciled flat opening. The debit and remaining cash must reproduce
the RUB wallet. For options the debit includes the underlying multiplier
and commission. A retained request stays pending across restart until
broker evidence resolves it. Recovery checks the original limit in points
for futures and RUB for options. A working DAY order requires a dated
broker state. Cancellation and rejection require empty stages and explicit
zero execution and fees. Replay rechecks those fields before publishing a
native order status. An IOC cannot become a resting order.

The journal and execution engine can also replay a retained reduce-only
IOC sale against settled purchases. Its risk decision records the RUB
balance, locked collateral, commission reserve and adjusted equity.
Only the commission reduces free cash at admission. Replay verifies
the target, original purchased units and the remaining quantity after
earlier exits. It applies the executed quantity, including fills before
a canceled remainder. A premium option sale credits the executed premium
with the contract multiplier. Futures principal stays outside the cash
ledger. Both instruments use the posted fees for the final fills.

Both journal admission and offline replay compare the sale policy with
every filled purchase referenced by the receipt. The account, strategy,
trading day, daily loss budget, cash reserves and applicable contract
limits must match. Limits on unrelated instruments do not affect replay.

To authorize both the opening purchase and sales, select
`config.with_derivative_long_only(risk)?` in Rust or
`config.with_derivative_long_only(risk_profile_json)` in Python on the
original production configuration. The same opening requirements apply.
This policy can send real orders. Keep the profile, journal and native
cache together. The original account, trader, strategy, contract, trading
day and applicable limits must match on restart.

Submit a standalone reduce-only IOC limit sell from the strategy with the
netting position ID. Wait for the opening DAY or IOC order to become
terminal and for all fills and commissions to reconcile. The strategy can
sell part or all of the remaining lots. A further sale requires the prior
sale to settle. Reopening the journal never grants a second purchase.
The policy excludes short sales, lists, replacement and emulator releases.
A new trading day requires a separate authorization and recovery review.

For protective sales after one direct purchase, select
`config.with_derivative_trigger_exit(risk)?` in Rust or
`config.with_derivative_trigger_exit(risk_profile_json)` in Python.
This policy can send real orders. Buy the anchor future or option with
a standalone DAY or IOC limit. After the purchase settles, submit a local
reduce-only IOC stop limit, limit if touched or trailing stop limit sell
with the native netting position ID. Use the same instrument for the
trigger and execution. Keep the node and trigger feed running. A local
stop offers no protection while the node is offline.

The client checks the original trigger time against the settled position
and binds the release to its opening purchases in the journal. A reused
netting ID cannot transfer an older stop to another position. A partial
exit can leave exposure. Wait for settlement before submitting a fresh
protective order for the remaining lots. Direct sales, combinations with
a conditional opening, short sales and reentry are disabled. Keep the
original journal and native cache on restart. Live broker execution of
protective sales remains unverified.

For a conditional entry followed by conditional exits, select
`config.with_derivative_trigger_long_only(risk)?` in Rust or
`config.with_derivative_trigger_long_only(risk_profile_json)` in Python.
This policy can send real orders. Submit one local DAY or IOC buy on the
anchor future or option. Once the opening order settles, the same strategy
can submit a separate reduce-only IOC sell against the native netting
position. Both sides require a standalone stop limit, limit if touched
or trailing stop limit triggered on the same instrument.

The strategy must place each protective order explicitly, including a
fresh order after a partial exit settles. Keep the node and feed running.
There is no automatic bracket or offline protection. Direct orders, short
sales and reentry are disabled. The journal records exit authority with
the opening purchase. Changing configuration cannot grant this authority
to an earlier conditional purchase. Live broker execution of the paired
orders remains unverified.

To authorize multiple entries, use
`config.with_derivative_cycles(risk, max_entries)?` in Rust or
`config.with_derivative_cycles(risk_profile_json, max_entries)` in Python
on the original production configuration. This policy can send real
orders. Set an explicit limit of at least two purchases. Keep the same
journal on restart. Every recorded purchase intent counts, including
an unfilled cancellation or rejection. A preview consumes no entry.
At the limit, the strategy can still cancel a working DAY order or
reduce its settled long position.

Before each new entry, wait for terminal orders, final fees and a flat
account. Submit a new standalone DAY or IOC limit buy of the same
contract with a fresh client order ID and no position ID. The adapter
checks ownership, prior executions, the refreshed wallet and limits
again. Neither an outstanding order nor a partial exit permits entry.

Model broker responses cover partial and complete sales after both DAY
and IOC purchases. Live broker execution of this policy remains unverified.

With the node stopped, call `recover_derivative_fills()` on
`TBankProductionExecutionConfig` in Rust or
`TBankProductionExecutionClientConfig` in Python to reconcile a single
locally admitted contract or a group of DAY purchases on a quiet account.
For a group, recovery uses the live client's group reconciliation, requires
the original account opening date and compares two inventory snapshots.
Both active order lists must be empty and every request must be terminal.
Orders without trades require separate broker confirmation and produce no
fills. The result contains only local trades in ledger order, with final
commissions. For a single contract recovery requires a new terminal trade.
Both paths verify execution stages, limit, time in force, stable operations,
cash, positions and collateral.
A partial execution requires confirmation of cancellation of the remainder.
An order state alone cannot establish settlement.

The journal retains the verified history, native observation and allocated
fees in one record. Replay recomputes the fill quantities, quotes and fees.
Futures consideration establishes the execution value without debiting
principal. Option premiums use the admitted multiplier. Repeating recovery
returns the original client order ID and timestamps without appending
another fill. Further trades, changed evidence or missing terms prevent
automatic reconciliation. A retained local intent blocks another purchase.
The observer API still refuses a journal containing a local intent.

The standard production execution factory recognizes the same journal on
LiveNode restart. The original account, cached contract, strategy route
and order are required. On a quiet account the client reconciles the
terminal outcome, moves local fills out of opening inventory and gives
ExecutionEngine the original order status and final execution facts.
An empty operations list needs separate broker confirmation of rejection
or cancellation. The same split applies to `refresh_derivative_state()`
and subsequent status queries. Recovery does not enable new submissions.

Before publishing cash after replay or a later account poll, the client
requires the corresponding native order and matching execution history. A
purchase must have its original netting position, including each fill and
its final commission. A matching net quantity alone is insufficient.
The model tests register the production factory with ExecutionEngine and
repeat the acceptance, execution and terminal recovery sequence for DAY
and IOC orders. Live broker restart acceptance is still outstanding.

For a single unfilled local DAY purchase, the same startup path requires
matching individual and active-list observations around the wallet reads.
The reserve includes futures guarantee or option premium plus commission.
Both the total and the fee must match the original risk decision. The
broker block, available balance and margin are reconciled before publication.
The native client order ID stays distinct from the broker request UUID.
A later terminal outcome must reach the execution engine before the client
can publish released funds.

For one partially filled DAY purchase, both active-list reads must agree
with the individual order state and operation history. Only the remaining
lots are priced for the reserve. The account reflects the confirmed debit,
while individual trade commissions remain unknown until terminal settlement.
Use retained execution facts to inspect those trades. Final fill reports
require settlement. Recovery checks the earlier trades before applying any
additional executions or final fees.

A production futures or options stream may start after the first trade.
For single orders and groups, recovery requires the full trade history
from verified broker operations and individual order states. Every
previously retained execution must still be present. Each private trade
must match its venue order, instrument, side, trade ID, units, price and
time. An unrelated trade or a changed execution blocks the journal update.
Restart uses this same evidence without creating missing stream events or
charging a second commission.

For concurrent local DAY purchases, the production factory and
`refresh_derivative_state()` reconcile orders and trades in a journal whose
scope covers the contracts. Each new purchase requires an acknowledged
group, a common account, trader, strategy and funding policy, and a flat
opening. Repeated purchases share the position limit for their contract.
A retained cancel request blocks further purchases against that group,
including after restart. A cancel acknowledgement alone cannot release
the reserve. Recovery must confirm the terminal state and reconcile
the wallet before a subsequent cycle.
The difference between consecutive cumulative funding decisions gives
each individual reserve and fee. Cancellation releases only that order's
reserve. Both active lists must agree with the individual broker states,
operations, collateral and wallet. Native recovery verifies every order
and venue alias before publishing balances.

On a flat account with unfilled DAY purchases, the adapter checks
total, locked and free RUB against the last cumulative decision. Every
order must follow its immediate predecessor in the journal. Keep canceled
and rejected orders in that sequence when calculating individual charges.
Their released amounts return to free cash. A confirmed reopening starts
a new reserve calculation. After a partial fill the adapter uses the
broker valuation of the remaining lots and reconciles the position.

A group receipt preserves the operation ledger, active orders and individual
outcomes together. Recovery requires one local owner for every new execution.
The remaining lots of each active order are priced again. The broker's order
block is checked separately from collateral on held futures. Trade facts
follow ledger time across requests. A final fee on one order can coexist
with unknown fees on another order in the same netting position. The
execution engine indexes subsequent filled orders against the existing
position. Each order's fills and the combined quantity must match before
the client publishes the account.

Model tests cover three interleaved orders in both futures-first and
options-first sequences, including two partial orders alongside one
completed purchase. Recovery from the restored cache then processes a
canceled remainder and a second execution on the other contract.

The execution client and its lifecycle timer share the set of locally
admitted contracts. A durable submission activates local recovery before
broker acknowledgement. An admission receipt alone does not. Order,
execution and position queries select their source under the same lock as
the broker worker. Recovery replays a missing `OrderSubmitted` with its
original event ID. A resting acceptance follows the verified reservation.
An unchanged working report leaves a pending cancellation unresolved.
These transitions have been exercised with model broker responses.

If a process stops between `DirectAdmission` and `DerivativeSubmit`, the
execution factory checks the original trader, route and listing against
the receipt. Recovery needs the original cached order and its initialization
event. It records `InterruptedContract` before the execution engine denies
the order. The marker permanently blocks dispatch of that command. A second
restart between the journal write and the cache update repeats recovery
without duplicating the denial. A missing or conflicting order blocks
recovery. Offline previews cannot resolve an interrupted admission.

Recovery also recognizes a local reduce-only IOC sale receipt after
the purchases have settled. It checks the original netting target, the
initialization timestamps and the ordered purchase request IDs for
the contract. Only filled lots with final costs count toward the sale.
An unresolved receipt blocks further admissions. Recovery denies the
interrupted command without sending it. The production purchase policy
does not authorize submitting sales.

A standalone native DAY or IOC purchase preview on a flat production
account uses the dispatch funding checks when the exchange accepts limit
orders. The preview creates an in-memory submission event for validation.
It neither publishes the event nor writes an order intent. Lists and
multi-order estimates cannot authorize a standalone purchase.

The class worker prices an admitted purchase or reduction with the original
`SubmitOrder` and broker request ID. It checks the pending receipt before
broker reads, after refreshing the instrument and after dispatch pacing.
An observer preview still rejects a reused identity. Repricing compares
the broker inventory, history and balances with the retained opening and
the native account. Only the time remaining on the original command is
available for these checks.

After a durable intent, the node lifecycle reconciles the order against
the full account even if the submission reply is missing. The worker
cannot retry the command or issue a second submission event. Model tests
cover command identity and interrupted publication. End-to-end broker
transport for this path remains unverified.

The internal dispatch path binds the priced order and its event to the
original risk decision. After rate limiting it checks the command clock,
quote age, current terms, execution mode and applicable risk limits before
committing the intent. Tests interrupt event publication before any broker
call and recover the original intent from the journal. Factory tests cover
restart with the purchase policy and a pre-dispatch timeout on a running
command worker.

For a local production DAY purchase, pass the configuration returned by
`config.with_derivative_cancellation(risk)?` in Rust or
`config.with_derivative_cancellation(risk_profile_json)` in Python to the
standard execution factory. This enables ordinary strategy cancellation
only. New submissions and replacements remain disabled. The factory
requires retained local admission under the original limits. An external
order observed in account history cannot supply that authority.

At dispatch the adapter checks the trading day, strategy, cache ownership,
account access and a fresh broker response against the retained order,
limit, remaining quantity and executions. It records the cancellation
intent before sending it. If the probe shows additional partial fills,
the adapter can still cancel the working remainder. It requires a complete
set of trades including the previously confirmed executions and records
the new evidence with the cancellation intent. A terminal response,
missing stage or changed trade prevents dispatch. Restart preserves the
evidence without applying trades or releasing collateral. The next
account reconciliation must confirm those trades and any reported
commission for the same executed quantity. Only the documented production
timestamp truncation is allowed when comparing a trade with its operation.
A missing reply does not authorize another send.
Full reconciliation determines the outcome and accounts for any fills
that raced the cancellation. Grouped contract cancellations use one
account reconciliation after dispatch. The client matches each selected
order and its executions before publishing results in request order.

During group recovery the client reads individual unfilled order states
in pairs before and again after the wallet observation. Both passes use
the existing execution rate limiter. An incomplete pair stops the pass.
Repeated instruments share a reference refresh within that reconciliation.
Every working remainder still receives an individual collateral and fee
estimate. The full observation window must be fresh before journal update
and again before the client returns the result.

When the journal has advanced ahead of the cache, cancellation checks
each locally applied trade against the broker history. A matching prefix
can omit later trades or their unsettled fees. An already terminal
contract is reconciled without a cancellation RPC, including on a later
day. A working sibling still requires current authority and a fresh
broker check. If cancellation access fails, the client retains terminal
and previously dispatched targets for reconciliation and denies only
the new requests it could not send.

A repeated request for a journaled cancellation can trigger read-only
recovery on a later day under the original policy. The client checks
the recorded intent time and never resends it. Every target, including
a retry, must have an observation no later than the validation time.
Before sending any new request, the client checks cached fills on all
targets against the journal. A changed trade ID, execution time or
unverified commission on a retry blocks dispatch for the entire batch.
A new cancellation still requires current trading authority. A batch that includes a new request
outside the authorized day fails validation before dispatch. Tests use
model histories for working and partially filled orders. Real contract
cancellation remains unverified.

The production-node test `production_derivative_group_postgres_restart`
runs six fresh LiveNode instances against the same isolated PostgreSQL
database. It supplies model broker responses to startup reconciliation
and delegates order identity and fee capabilities to the T-Bank adapter.
It checks the restored cache before reconciliation, then verifies order
links, position quantities, trade identities, fees and the RUB wallet.
The first two runs have four trades and two pending fees. The next four
have five trades with final fees. Alongside the three dispatched orders,
a fourth purchase has only an admission receipt. Each restart checks for
one denial linked to its initialization. The final two runs also restore
an interrupted reduce-only IOC sale, verify the original netting target
and check that the sale has exactly one denial and no executions.
The separate test `production_derivative_day_policy_postgres_restart`
repeats these checks with the option first and the original three-order
DAY policy restored on each startup. Run it in its own empty database.
Broker transport and real dispatch remain outside these tests.

Run this opt-in test with the project schema in a fresh disposable
`nautilus_moex_test` database on `127.0.0.1`. Set `POSTGRES_HOST`,
`POSTGRES_PORT`, `POSTGRES_DATABASE`, `POSTGRES_USERNAME` and
`POSTGRES_PASSWORD` for that database. The test persists synthetic
records and requires a fresh database for another run.

```bash
cargo test -p nautilus-russian --features production-node --lib production_derivative_group_postgres_restart -- --ignored
```

The four cases of `production_derivative_sale_postgres_restart` use the
production factory with model broker responses. Each case starts with
six LiveNode instances against its own isolated database. The node recovers
a two-fill purchase and reloads it twice. The next node restores an
initialized IOC sale with its original netting target before applying any
sale fills. Two more restarts verify the execution identities, final fees,
RUB balance and open position index before and after reconciliation.
Partial exits leave five native units. Complete exits leave no open position.

After a complete exit, three more LiveNode instances use the same database
with the two-entry policy. The first loads the closed position and a new
initialized purchase before receiving the fifth execution. The other two
check the restored position both before and after broker reconciliation.
The original four fills belong to the closed cycle. The current position
contains only the new five-unit fill. The futures case uses a DAY purchase
and the option case uses IOC. These tests do not send broker orders.

Use the same database setup as above with a **fresh database for each
case**. For example, run the following for the partial futures exit.

```bash
cargo test -p nautilus-russian --features production-node --lib production_derivative_sale_postgres_restart::case_1_future_partial -- --ignored
```

The other case suffixes are `case_2_future_full`, `case_3_option_partial`
and `case_4_option_full`.

For sandbox derivative submissions with a risk profile, the journal stores
the decision and original request together before publishing the native
submission event. On replay it checks the account, strategy, authorized
Moscow day, contract limits, signed projection, debit, free RUB and daily
loss floor against the retained evidence. The decision alone cannot confirm
a broker acknowledgement or a fill.

With the node stopped, call `TBankOrderJournal.read_derivative_admissions_json()`
in Python or `OrderJournal::read_derivative_admissions_json` in Rust. Each row
contains the client order ID, instrument ID, side and admission.
The fields `initial_request_id`, `source` and `release_id` refer to the
original submission across all revisions. New profiled derivative releases
include `admission.trigger`. Its `original_id`, `original_type` and
`original_trigger_price` describe the initial order. A trailing stop can
move before release. The transformed order has its own `limit_id`.
The native `release_id`, `released_price` and `released_at` (Unix nanoseconds)
describe the emulator event. Only broker executions establish fill prices.

Recovery compares both initialization events and the release with the
native cache, including after a partial fill. Older journals without
trigger details retain the original checks on submission identity and
limit terms. Use the same or a newer reader for newly written journals.

The funding
fields `held` and `projected` are signed native units. The decimal strings
`debit`, `queue_debit` and `remaining` are RUB. Working orders can overlap
the current queue, so the two debits are checked separately. Equity is the
lowest transfer-adjusted observation before fees. Fields ending in `_nanos`
use billionths of a ruble. Unresolved submissions are included. Historical
orders without a retained decision are omitted. Use a reader that supports
`DerivativeSubmit` and `DerivativeReplace` for newly profiled journals.

Each profiled sandbox DAY limit replacement retains its own decision before
the broker call. In the admission, `replacement_target` identifies the previous
request and `submission` identifies the original strategy submission event.
Replay checks the revised quantity together with the unfilled quantities of
other working orders on the contract. An interrupted replacement remains
visible even before confirmation. Reopening without a risk profile blocks
further replacements of a profiled order. A profile also requires fresh
funding evidence for each replacement.

While a profiled derivative order is working, new sandbox derivative
submissions and replacements require a profile even after restart. A pending
cancel continues to count until a terminal observation. Cancellation and
reconciliation remain available. On replay, the journal checks the original
strategy of each working peer and counts unfilled lots per contract. Direct
submissions require an exact projected change. For each list submission the
journal adds the native quantities of all remaining members from the original
`ListAdmission` record. It checks whole lots, individual order limits and the
exact aggregate projection. Replacements exclude the undispatched tail.
For a profiled list, every subsequent order must use the same strategy,
Moscow day and applicable risk limits. The client refreshes funding and
holdings for each leg. The journal checks that the preceding leg was
accepted, partially filled or filled and has no cancellation request.
It rejects changes to the profile even after the preceding order has left
the working set. These checks also apply when reopening the journal.
Older lists without admission receipts retain only identities in the head,
so replay checks a lower bound of one lot per retained member for those lists.

Sandbox futures and options require a netting strategy from the first order.
Even without an explicit target, each open position on the selected contract
must belong to the submitting strategy and its opening order must use the
same execution client. The client checks ownership on each amendment, when
a queued order reaches the front and when recovering unresolved requests
after a restart.

For a new position, both IOC and DAY accept the strategy's explicit
netting position ID. In Python, use the standard strategy method
`self.submit_order(order, position_id=target, client_id=client)` with
`reduce_only=False`. Rust accepts the same target on `SubmitOrder`.
The contract must be flat across the account when the order reaches the
front of the queue, with no working order on that contract. A DAY buy
on another contract can remain active during a targeted DAY entry.
A targeted IOC sale can open a short future within its configured limit.
To increase an existing holding or place multiple DAY purchases on the
same contract, omit the entry target. Journal recovery retains the native
target even though the broker receives a regular limit order.

A sandbox IOC burst can include reduce-only limit orders on distinct
contracts. In Rust and Python, submit each exit with its native netting
position ID. A strategy may sell its long future or premium option and
buy back its short future. The client verifies the original opening order,
the position owner and the remaining quantity on the node thread. It
repeats these checks after the preceding order reaches a terminal state
and compares the opening fill against broker reports before dispatch.
The in-memory queue binds an exit to the original opening order and its
position fills. A different opening under the same netting ID invalidates
the waiting exit even if its quantity and broker timestamp match. Before
dispatch, every opening trade must match the broker report and final
commission, including fees settled later in the position. For a position
increased by subsequent orders, the client checks every increase recorded
in the current position. Each order must be terminal, belong to the same
route and strategy, and have settled fills matching the position. A later
increase invalidates a queued exit. The same checks apply during recovery,
single-contract reductions and replacements. A replacement checks
the opening against the original order creation time so a later position
under the same ID cannot satisfy the check.

On restart and when recovering a submission on a running node, the client
checks the opening against the original exit creation time, including
the time of a local stop before its release.
Each netting position must cover outstanding broker leaves plus fills
missing from the cache. This includes late fills on completed orders and
partial fills before cancellation. A terminal order already reflected in
the cache no longer reserves units on a reused position ID.
After replay the native account check verifies resting exits again.
It sums their unfilled quantities per netting position and rejects a total
above the remaining holding. Canceled remainders release that capacity.
On trading-enabled derivative sandbox clients, Strategy resolves an
omitted position ID for an independent reduce-only order through the
registered NETTING route. The position must belong to this client,
account, trader and strategy. The NETTING ID includes the instrument and strategy but
omits the account. Use distinct strategy IDs when trading the same
contract on different accounts in a shared cache. The execution client
checks the owner of the ID even when the selected account has no position.
A conflicting account or client registration keeps an emulated order
local. For clients requiring an owned NETTING target, RiskEngine checks
the opening client and registered account even for explicit exit targets.
For targeted independent MOEX futures
and option exits the standard RiskEngine
also checks the combined unfilled quantity before submission or amendment.
A reservation, dispatch and broker acceptance for the same order consume
capacity only once. A pending replacement blocks additional independent
exits on that position until the revised quantity is known. Contingent
orders retain their own lifecycle rules.
The durable queue keeps the original target and reduce-only flag. If the
position expires while waiting, the exit cannot proceed. An unconfirmed
dispatch stops the queue until reconciliation. The adapter enforces the
reduction locally because the broker receives a regular IOC limit.

For sandbox derivative IOC orders the client queries the original request
after submission. A terminal response can echo an improved execution price
instead of the submitted limit. The echo must match the executed RUB total
under the dated contract terms. The journal preserves that total across
restarts and compares it with the signed operation payment, including for
partially filled cancellations. Futures notional remains separate from cash.
The native order report continues to use the original limit.

A sandbox restart or settled fill query can recover several previously
unconfirmed contracts in one broker snapshot. Futures and options on the
same venue share a settlement batch. Trade numbers are scoped to each
instrument, while operation and fee IDs must be unique across the account.
The journal validates the complete batch before appending any new evidence.
A read-only fill query leaves the journal unchanged.

A local cancellation before admission stops that order and the rest of the
queue. A failed admission or unresolved dispatch also stops the queue.
Before accepting a queued IOC the client persists its identity, contract
family, lot size, side, native quantity and limit price in the sandbox
journal. Dispatch and restart check these terms when present. Earlier
identity-only receipts remain readable. On restart, keep the same journal and native cache.
For each receipt without a matching submission, ExecutionEngine verifies
the original client, instrument, strategy and initialization event before
denying the order locally. A second recovery leaves the denial unchanged.
Missing or conflicting evidence stops recovery. The client never replays
queued commands or infers a local denial from order status alone.
Orders with explicit position targets still require exclusive submission.
Lists, linked releases, amendments and broker cancellations remain disabled.

After a lost reply, reopen the same
journal and native cache. The client looks up the pending IOC by request
ID and requires terminal status and reconciled fills before resuming.
It never resubmits the pending request. This mode is sandbox-only.

### Delisted sandbox contracts

For a current account reconciliation after delisting, stop the node and
open its original sandbox derivative journal. Use the same publication
as the original contract. The journal must already contain a verified
flat baseline and at least one executed order. All orders must be terminal.

```python
config = TBankSandboxExecutionClientConfig.for_derivative_recovery(
    broker_account,
    token,
    journal_path,
    manifest_json,
    terms_json,
    instrument_bytes,
)
state, status = await config.refresh_derivative_state(
    ClientId("TBANK_SANDBOX_EXECUTION"),
)
```

Rust exposes `TBankSandboxDerivativeRecoveryConfig::refresh_derivative_state`.
This query checks the account opening time and uses the same reconciliation
as LiveNode. It can append verified settlements. It never submits orders.
The returned account state retains lifecycle postings, including variation
margin, separately from the execution facts in the mass status.

For a portfolio, pair each archived instrument object with its original
provider. Use the complete terminal journal, including orders for closed
positions. If some contracts are still listed, add them from the saved
providers. The client verifies those listings against the broker.

```python
config = TBankSandboxExecutionClientConfig.from_derivative_archives(
    broker_account,
    token,
    journal_path,
    [(options, option_bytes), (futures, future_bytes)],
)
config = await config.with_current_derivatives([(listed, [current_id])])
state, status = await config.refresh_derivative_state(client_id)
```

Rust exposes `TBankSandboxDerivativeRecoveryConfig::from_archives` and
`with_current_derivatives`. Each archive must match the source digest of
one original publication. Overlapping instruments or position identifiers
prevent construction. Recovery checks every order against its own dated
terms. LiveNode also requires the original cached account and all native
contracts with matching economics. Neither method enables trading.
A failed broker lookup alone cannot establish expiration or settlement.

For an open sandbox contract, LiveNode and this query report the net
entry price from confirmed executions in the current position cycle.
Partial reductions preserve the entry average. A reversal starts a new
average at the reversing trade price. Opposite sides at the same timestamp
leave the average unset until a later cycle starts from flat. A flat
report has no entry price. Custody queries use the broker average described
above when confirmed by two portfolio observations.

For sandbox class settlement and terminal operation matching, execution,
trade and commission timestamps must fall within the order's allowed
clock lag and the operations query cutoff. A fee can be posted after the
order status was observed. Refresh and startup use the exact end time
sent to the broker. Offline replay uses the local query time. Older
archives can omit the operation or commission posting date. Explicit
nulls and malformed dates fail verification. Individual trades still
require an execution timestamp.

For sandbox currencies and metals, pass the verified instruments together
to `TBankSandboxExecutionClientConfig` and include the corresponding dated
terms in `terms_json`. In Rust, set `reconciliation.instruments` and
`terms` on `TBankSandboxExecutionConfig`. Use one RUB-settled listing per
asset. A single client reconciles the shared RUB balance, every delivery
wallet and the positions before authorizing an order. The same strategy
can submit separate DAY limits on different delivery instruments. The
client waits for acceptance and the updated wallet before sending the
next order. Each remaining purchase uses its own lot size, quote nominal and
commission against the shared RUB balance. Use the standard strategy
modification API to reprice or resize an independent buy while other
delivery limits remain open. All orders must be unfilled. The new amount
must fit the free RUB balance without releasing another order's reserve.
For sales the client checks the remaining units of each asset against the
strategy's own inventory. It reconciles each asset block separately and
the sum of outstanding commissions plus purchase principal against the
RUB block. Expected sale proceeds never fund a purchase. Cancel working
orders on an asset before switching sides on that asset.

For an initial import of existing delivery history, use an empty native
account cache and a new journal. The broker account must have no working orders or stops and the
entire history must reconcile to its RUB and asset wallets. Retain the
journal and cache together for subsequent runs.

LiveNode imports the opening fills into an account-scoped `EXTERNAL`
position for each traded instrument. The native cache retains closed cycles. The strategy can sell
only its own purchases, including when submitting lists or increasing
working sales. Reconciliation checks the original operations and fee
debits separately from local orders. To inspect both sets of fills with
the node stopped, call `retained_fill_reports(include_opening=True)`
on the execution configuration. The default query covers local fills.

With the node stopped, the sandbox execution config can also refresh
delivery balances, local orders, execution facts and positions together.
Use the same client ID as the node. In Rust, call
`TBankSandboxExecutionConfig::refresh_delivery_state`. In Python use
`TBankSandboxExecutionClientConfig` as follows.

```python
from nautilus_trader.model import ClientId

state, status, opening = await execution_config.refresh_delivery_state(
    ClientId("TBANK_SANDBOX_EXECUTION"),
)
```

The journal must be unlocked and have an established opening snapshot.
For an initial import before local orders, the sandbox configuration's
`reconcile_opening_fills()` method can establish that snapshot. Keep the
original journal when restarting. Refresh can append broker observations
and settlements. It never submits, cancels or replaces orders. All working
orders must reconcile to that journal. Read local executions from
`status.execution_facts` and pre-journal executions from `opening`. Both
contribute to total positions and balances. Only the local orders appear
in `status.order_reports`. These reports preserve the original order
instructions without inferring missing parameters of external orders.

Sandbox bond and derivative reconciliation starts flat. Coupons,
variation margin and option expiration must have a verified fill at
or before the posting time, even if the operation names the instrument.
The broker can post cash after the position has closed. An option
expiration still requires matching open units and delivery evidence.
For instrument postings, partial fills and terminal costs, the broker's
ticker, board, family and FIGI must agree with the verified listing when
supplied. This includes the separate fee debit. Account-level variation
margin requires the complete unscoped cash record and remains unattributed
to any individual contract.

Within one cash account, trade numbers are scoped to the instrument.
The same number on a share and a fund or on two bond issues identifies
two separate trades. An unresolved fee on one bond does not suppress the
valuation of the other issue.
The journal checks trade ownership before appending partial fills, private
trade batches, private order states or sandbox settlements. A trade already
assigned to another venue order on that instrument is rejected. Replay
rebuilds the ownership index from opening history and local evidence.
Repeated observations of the same execution on its original order do not
increase the filled quantity. When a private trade arrives first, the first
order response must match its instrument and side even if it lacks trade
details. Once both sources identify a trade, the journal compares native
units, price and execution time before accepting the second observation.
This also applies to delayed stream packets and journal replay. The existing
microsecond rounding rule still applies to execution timestamps.

Private execution quantities accumulate once per trade across both streams
and reconnects. A working status can trail the stream up to the order size.
A terminal status must cover all confirmed native units, even if the order
response has no stages. The reverse check applies when trades arrive after
cancellation. A fresh contradiction on a verified venue order is quarantined
across restart. An unbound or stale conflict cannot replace the original
evidence.

Commission debits are joined by parent operation ID across all pages.
When a debit identifies a position or instrument, its identifiers must agree
with the execution. A conflict blocks reconciliation even if the two fees
are equal and the cash balance matches. A fee without either identifier
still requires the correct parent operation, account, currency and amount.

When a partially filled sandbox share or fund order omits trade details,
the execution client requests the executed operation and its fee debit.
It checks the operation against the order, instrument, retained trades and
available private trades before recording the missing detail. A nonzero
commission requires a matching debit. Individual commissions stay unknown
until terminal reconciliation. Offline journal queries never fetch missing
data. Live clients use `max_operation_pages` for the lookup. The standalone
Rust `SandboxOrderClient::recover_execution_facts` uses ten pages.

For a partially filled production DAY order on a share, fund or bond,
the client can recover omitted stages using the complete retained
private trade stream and an independently matched executed operation.
This also covers filled and partially executed then canceled DAY orders.
For terminal shares and funds with retained private trades, both the
execution facts query and fill dispatch require this cross-check before
recording missing trades. Without private trades, the previous terminal
operation checks for shares and funds still apply.
The client requires the original order date and listing terms, checks
every trade against the limit, verifies payment and matches the aggregate
commission to the fee debit. For bonds it checks the retained nominal
and the sum of clean consideration and accrued interest. Operations may
truncate a trade time to milliseconds. The journal preserves earlier
order stages and uses private trade timestamps for missing stages.
Incomplete or contradictory evidence stops recovery. Per-trade fees
remain unknown until terminal cost reconciliation.

When all executions of a terminal production share, fund or bond order
are already recorded, a private stream that started mid-order may cover
only the later trades. The client requires matched operation costs for
the entire order and checks every streamed trade against that history.
Restart preserves the original private observations and the final fee
for each execution. A late stream alone cannot supply missing stages.

For a terminal production fund order, an absent operation commission
does not establish a waiver. If the order reports zero and no separate
fee debit exists, the client queries the original request with its broker
order date. The response must confirm zero initial, executed and service
commissions in RUB and the complete set of trades. The trades must agree
with the executed operation and any retained stages or private trades.
Recovery keeps per-trade fees unknown until terminal reconciliation
repeats the check. A missing field or conflicting trade stops recovery.

The active cash order list also checks production bonds against their
individual order states and retained executions. The initial limit must
match the submitted clean percentage in points or its exact clean RUB
value per security. An explicit price type must agree with the unit.
Individual working order responses undergo the same check when a limit
is supplied. A sparse response may omit it. Any reported account or
position UID must match the retained bond even on cancellation.
These recovery paths have local restart coverage. Live incomplete
production reports still require broker confirmation.

For class sandbox orders, Rust exposes
`OrderJournal::read_sandbox_execution_facts` with the dated terms book.
The sandbox config supplies it automatically in Python. Complete trade
stages for bonds, deliverable currency and metals, options and futures can
establish quantity before the broker reports the final fee. For a sparse
DAY status, the client can recover missing trades from a matching executed
operation after verifying its debit and the account inventory. It checks
all earlier trade IDs, prices, quantities and timestamps before persisting
the complete prefix. It never infers trades from a cumulative quantity.

Before recording even a single trade from an incomplete futures or
option response, the journal checks its native trade ID, currency,
representable price, retained price grid and original buy or sell limit.
A reported commission must be nonnegative in RUB and must be zero for
zero executed lots. A missing fee stays unknown. The same checks apply
when independent operations supply missing trades. A bad first trade
cannot occupy a trade ID. A later change to an already retained trade
still quarantines the order across restarts.

For both working and terminal sandbox settlements the original order
determines the instrument, lot size and terms ID. The terms must have
been available and effective at submission. When the journal retains the
position UID and price increment, both must match the settlement reference,
even when the broker operation agrees with the new reference. A supplied
fee operation ID must be distinct from the trade operation ID. Replaying a
split execution in a different order preserves the fee assigned to each
trade. A mismatch in one contract rejects the settlement batch.

New futures orders retain the point increment and monetary tick value.
An explicit point stage converts to exact per-contract notional and back
to the native quote, including zero and negative points. This notional
does not move the cash balance. Legacy futures orders without retained
tick data still require terminal settlement evidence.

### Recovering a standalone submission

In both environments, a request-key lookup must return the same
`orderRequestId`. An exchange-key lookup must return the same `orderId`,
including when the client checks a superseded order after replacement.
Any supplied account ID must agree with the requested account.

For account-scoped calls the same check covers acknowledgements,
estimates, active orders and stops, positions, balances, operations and
their reported trades. A conflicting row invalidates the response before
reconciliation. Broker report pages use the account retained with the
task ID. Account discovery can still return multiple accounts. Transfer
destinations do not identify the account being reconciled.

The REST execution client rejects repeated JSON fields within an object
before interpreting order acknowledgements, individual states, account
inventories or operations. This includes nested amounts and trade rows.
Different rows can use the same field names. A malformed response after
dispatch leaves the outcome unresolved and does not trigger resubmission.

The client journals the original `OrderSubmitted` event before dispatch.
For production cash accounts this covers DAY limits on shares, funds and
bonds in the configured scope. An explicit equity order policy also permits
individual IOC and FOK limits on profiled shares and funds. The client
queries the original request after dispatch and checks the RUB limit.
When GetOrderState omits time in force, the journal retains the original
instruction. An explicit conflicting value or a partially executed FOK
cancellation blocks reconciliation. Live production execution of these
instructions remains unverified.

Sandbox accounts support market orders and IOC and FOK limits on shares
and funds. Scoped classes support DAY and IOC limits. For a standalone
bond, currency or metal limit, a strategy can also set
`time_in_force=TimeInForce.FOK`. This requires an exchange session and no
working peers. The client queries the original request after submission
and verifies the price against the dated quotation terms before recording
the result. For filled sandbox FOK orders the broker can report a better
execution price in `initialSecurityPrice`. The client preserves the original
limit and verifies every underlying trade during settlement.
Explicit conflicting instructions and partly filled FOK
cancellations stop recovery. Brackets, order lists and emulator releases
retain their existing limits.

The [broker instruction table](https://developer.tbank.ru/invest/services/orders/methods)
excludes derivatives and weekend trading from FOK. The adapter checks the
Moscow weekday at preparation and again before journal admission.
To exercise FOK with the class sandbox example, pass `--time-in-force FOK`
on initialization or on a new cycle's buy command. The sale uses the
same recorded instruction. Existing cycles without this field use IOC.

Keep the original native cache and journal together. On startup, if the
cache still shows `Initialized`, the execution engine can replay the
submission after verifying its initialization ID, route, original terms
and broker report. A reduce-only sale must still target its original
position. After replacement the client checks the submission against
the initial request and the current terms against the confirmed revision.
The journal rejects submissions from the other environment.

A mismatch stops recovery before publication. The engine never retries
the broker submission. Older journals without this evidence still need
the native submission event. Recovery does not authorize new orders.
Production admission continues to require a configured risk profile.

Restart with one partially filled DAY limit requires the original native
cache, a complete trade prefix, and an executed operation covering exactly
that prefix. The operation must agree with the reported cumulative fee,
any required fee debit, payment and broker inventory. The remaining lots
determine the cash or delivery reservation. The cumulative debit enters
the cash reconciliation only. Individual trade fees remain unknown until
terminal settlement. Missing evidence, a changing order or a native fill
without its matching position fragment prevents resume.

### Sandbox futures shorts

Short entry is disabled by default. To opt in for a single verified
futures contract on an exclusively controlled sandbox account, set
`max_short_lots` on `TBankSandboxExecutionClientConfig` in Python.
In Rust, pass the result of `config.with_futures_short_limit(2)?` to
the same sandbox execution factory. Both routes require a positive
integer lot limit. Strategy quantities remain in native units.

```python
execution = TBankSandboxExecutionClientConfig(
    account,
    token,
    journal_path,
    [verified_future],
    terms_json,
    max_short_lots=2,
)
```

With NETTING, submit an ordinary DAY or IOC sell limit from flat or
while short. A sale against a long position still requires enough free
contracts to cover it. Close the long before opening a short. A buy while
short can cover at most the unreserved short quantity. To target a
specific position use a reduce-only buy with its native position ID.
The client verifies the strategy, account, original sale and remaining
position locally. Covering does not require enabling new short sales.
After a restart the current cap applies to replacements that open short
exposure. A retained sell does not grant permission to replace it.

Short entry requires the broker's short permission and sell margin lot
limit, including on replacement. Admission counts held lots, unfilled
peers and the proposed list together. It checks collateral using the
sell amount from `GetFuturesMargin` plus estimated commissions. Only
the scoped sandbox owner sets `confirmMarginTrade` for opening or
increasing a short. Covers and production requests retain the default
false value. Do not rely on a locally computed limit to prevent trades
from other applications using the same account.

The journal retains the strategy and distinguishes opening and covering
requests across restarts. The execution history, Positions and Portfolio
must agree on the signed quantity. A negative position requires a
positive RUB block fully confirmed by WithdrawLimits. An active short
sale must also cover the remaining lots and held contracts at the
current sell margin. A cover cannot exceed the outstanding short.
Futures notional never credits the wallet. The native execution engine
can replay multiple fills with pending fees and settle each commission
once. Broker confirmation of the short lifecycle, including a restart
with a partially filled order, remains outstanding.

### Sandbox class reservations

For opening futures orders, Positions and WithdrawLimits must report the same RUB
block. A position guarantee is included in the Positions wallet. With no
position, a working entry can instead reserve cash with zero guarantee.
In that case Positions reports free cash, and free cash plus the entire
block must match both Portfolio and WithdrawLimits totals. The reserve
must still cover the required margin. A mixed block with a nonzero
guarantee smaller than the block prevents resume.

For an unfilled class DAY order, the sandbox execution client publishes
the reconciled account reservation before the strategy receives
`OrderAccepted` or `OrderUpdated`. This also applies when a running client
recovers a pending submission or replacement. The account and order events
remain separate. Keep checking command admission before submitting another
order. A fill during replacement requires the new venue identity before
the fill can be applied. An empty cancellation may be reported before the
broker confirms release of the reservation.

Sandbox class reconciliation reads up to two order states concurrently
between the initial and final account snapshots. Each response keeps its
own receipt timestamp. Journal writes remain sequential in request order.
The same freshness and convergence checks apply to the entire inventory.

For sandbox shares and funds, the cash client also reads states in pairs
when both the broker and the journal show no working orders and there is
no unresolved replacement. It checks the identities and terminal statuses
before reporting fills. The final broker inventory must still agree with
the initial one. Working cash orders and production cash orders retain
sequential reads.

If shutdown interrupts a class limit modification before dispatch,
LiveNode can restore the original working order. The latest native pending
event must identify the command. The refreshed broker report must confirm
the same unfilled order, and the original journal must contain neither
that command nor an unresolved replacement. The engine records one
`OrderModifyDenied` linked to the command. Recovery never resends it.
A changed venue ID still requires the complete confirmed replacement chain.

For sandbox accounts configured with `with_derivative_day()`, LiveNode
checks each futures contract in the configured scope before posting a
partial execution without a final fee. The execution engine requires
a broker-reported margin account, native netting and durable execution
facts. Each position can receive its final fee independently. Replaying
the same execution or its fee leaves the position quantity unchanged.

Premium options in the same DAY configuration use a cash account
when the scope contains only options. Mixed scopes use a margin
account and require explicit support for the selected option.
Both paths retain the long-only restriction for options. The broker
reports premiums, collateral and balances independently. Read-only,
cancellation-only and IOC configurations for multiple contracts
exclude early quantity posting. Existing single-contract clients
retain their original selection.

LiveNode forwards the adapter's durable storage requirement and local
order release check to the execution engine. Early quantity posting for
these class orders requires netting and a buy or reduce-only order on
the selected instrument. The broker must report a margin account for
futures and mixed derivatives or a cash account for the other classes.
PostgreSQL
persists the position replay state for deferred fills and settles the
fee against the stored predecessor in one transaction. This does not
enable persistent fee settlement for calculated account balances.

```python
for fact in execution_config.retained_execution_facts():
    print(fact.trade_id, fact.last_qty, fact.commission_state, fact.commission)
    if fact.commission_state == "final":
        report = fact.to_fill_report()
```

The native `ExecutionMassStatus.execution_facts` property exposes the same
model in Python. Unknown commission has no amount. A provisional commission
carries an estimate. Only a final commission, including an explicit zero,
allows conversion to a fill report. The separate `option_deliveries` property
provides the signed quantity and close event for each reported option delivery.
Both collections survive a `to_dict()` and `from_dict()` round trip.

An optional `venue_order_id` selects one retained exchange order. Missing
trade detail, unresolved private evidence and unknown fees on selected
executions prevent a final report. Cash orders use matched costs. Class
sandbox reconciliation retains the operation, fee debit and dated terms
after verifying balances, positions and order inventory. Repeated reads
check those inputs against the original intent and retained stages.

One reconciliation compares all previously confirmed executions before
writing new settlement evidence. A single new execution uses the existing
`SandboxSettlement` record. Multiple new executions share one
`SandboxSettlements` record and one sync. Repeating the same reconciliation
adds no settlement records. With partially filled DAY orders, a single
`SandboxReconciliation` record binds all working execution stages to the
new terminal settlements from the same broker inventory. A working trade
retains an unknown commission. A missing prefix or conflicting settlement
rejects the entire batch before append. Broker observations are still
journaled separately.
A conflict leaves the previous confirmations intact. Offline reports reflect
the last confirmed data and cannot establish that the latest online check passed.

Older sandbox journals without settlement records need a successful
online reconciliation before class fills are available offline. Back up
the journal before upgrading. Older clients reject unknown record types.
The 2 MiB limit applies to the whole new record. An oversized batch fails
before append, and an incomplete tail prevents reopening. Keep the journal
private because it contains broker transaction data.

Sandbox bonds, options and futures require one instrument per class account.
Currencies and metals can share one delivery account. DAY and IOC
limits accept multiple whole lots. Except for explicitly enabled futures
shorts, the account must own the full sale quantity. A purchase must fit
both the broker lot limit and available
cash, including collateral per futures lot or accrued interest for bonds.

For premium-style cash-settled options, Rust
`TBankClient::option_order_premium` accepts a
`ProductionOrderPreviewRequest` with `OrderFunding::OwnFunds`. In Python
use `await client.option_order_premium(provider, account, instrument_id, side, lots, price)`.
The price is a RUB quote per underlying unit. All amounts cover the full
order. `contract_premium` includes the underlying multiplier. The production
price service uses this amount, while the sandbox price service prices the
contract count alone. `broker_premium` preserves the selected service's
amount. `cash_flow` includes the broker commission, with positive values
for receipts and negative values for payments. A sale can have a negative
cash flow when its commission exceeds the premium.

For dated native valuation, risk and backtests, use Rust
`TBankInstrumentUniverse::option_premium_terms()` or the Python provider
property `option_premium_terms_json`. The monetary tick is the price
increment times the underlying multiplier. Keep prices on the original
grid and quantities in contracts. These publications preserve the source
and availability dates. They provide no information before those dates.

When adding a MOEX premium option to a mixed strategy replay, pass those
terms alongside its native `OptionContract`. The engine checks each
publication against the contract before installing the strategy routes.
A per-unit quotation is valid only for a unit multiplier. The monetary
tick must be exact in RUB nanounits, and the price grid, size increment
and lot must agree. Submission and modification repeat the check against
the cached instrument at order time. Each unfilled contract reserves the
limit premium plus its fee allowance.

The estimate does not check ownership, reserve money or authorize writing
options. Sandbox admission checks the quoted premium and commission for each
new or revised limit against the sandbox reservation. The contract premium
does not replace the broker's sandbox cash ledger.

For a futures opening limit, `TBankClient::futures_order_margin` takes a
`ProductionOrderPreviewRequest` with `OrderFunding::Margin`. Python exposes
the same read on `TBankHistoryClient`.

```python
estimate = await client.futures_order_margin(
    provider,
    account,
    instrument_id,
    OrderSide.BUY,
    lots,
    price_in_points,
)
```

All amounts cover the full order in RUB. `notional` uses the contract tick
value without rounding. `broker_notional` records the price service total
before fees. Production rounds the entire notional to kopecks, with ties
away from zero. Sandbox checks the exact amount in RUB nanounits.
`reference_margin` uses the side-specific per-lot guarantee from
`GetFuturesMargin`. `order_margin` is the account-specific initial margin
from the broker price estimate. `required_cash` adds `commission` to the
larger guarantee. This estimate does not reserve funds, check the wallet
or establish permission to open a long or short position.

Use `TBankClient::preview_derivative_orders` to check up to 16 distinct
contracts against the same free RUB balance. Supply `OrderFunding::Margin`
for futures and `OrderFunding::OwnFunds` for options. Python infers funding
from the provider. Include all existing holdings in the provider.

```python
estimates = await client.preview_derivative_orders(
    provider,
    account,
    [
        (future_id, OrderSide.BUY, 1, futures_price),
        (option_id, OrderSide.BUY, 1, option_price),
    ],
)
remaining = estimates[-1].remaining_cash
```

For native orders, use `TBankClient::preview_derivative_limits` in Rust
or pass the same initialization events to the history client in Python.

```python
estimates = await client.preview_derivative_limits(
    provider,
    account,
    [order.init_event for order in orders],
)
```

Use one trader, strategy and time in force per batch. DAY purchases can
repeat a contract with distinct client and event IDs. The client counts
lots cumulatively and prices commissions separately. An IOC batch must
use distinct contracts. An IOC reduction checks the broker holding only.
These account estimates skip local journal and operator policy checks.
Use the execution configuration below to check those before trading.

The account must have no working orders or stops. The client checks
inventory and collateral before and after pricing. Each result reports
signed native units before and after the proposed trade, the independent
broker lot limit and the remaining budget in request order. Opening or
adding to a position costs the larger futures guarantee or the broker's
option premium plus the quoted commission. Reductions cost the commission
alone. The estimate excludes sale proceeds and released collateral.
A reversal, uncovered option sale or insufficient budget fails the batch.

These read-only estimates in production and sandbox do not authorize
execution or predict fills. Check `exchange_limit_orders` separately for
each listing. The sandbox execution client can require additional cash
for its commission allowance.

For a production account with a verified opening history, use the execution
configuration to check the same batch against operator limits. Stop the
node first. The configuration acquires the journal lock, checks the
opening fills and cash postings against broker history and releases the
lock without submitting or recording any orders.

```python
estimates = await execution.preview_derivative_orders(
    strategy_id,
    requests,
    json.dumps(derivative_risk),
)
```

The Rust method is `TBankProductionExecutionConfig::preview_derivative_orders`.
After reconciling history, the client checks for active orders and stops
again, confirms full access to the same account and verifies that the
contract is still trading under the same dated terms. The estimate keeps
its original timestamp. Its exchange limit flag requires permission at
both observations, even if the session opened during reconciliation.

After pricing, derivative previews refresh each requested contract once per
confirmation pass, including repeated DAY purchases. The production execution
config repeats this check after history reconciliation. A revoked API or
directional permission invalidates the batch. Opening or increasing a short
future requires an explicit short permission. Buying to cover requires buy
permission and cannot cross through zero. The final exchange status must
follow these refreshed references within the original time budget.

Its final argument is a `ProductionDerivativeRisk` reference. Python accepts
the following fields in the JSON object. All four fields are required.

| Field                       | Meaning                                                                                                                                             |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `profile`                   | Account, strategy, Moscow day, opening equity, loss limit and instrument limits in the `ProductionCashRisk` format. Only derivatives may be listed. |
| `max_short_units`           | Map from futures instrument ID to maximum short position in native units. An empty map prohibits short positions.                                   |
| `max_batch_debit_rub_nanos` | Positive maximum sum of estimated debits, including commissions.                                                                                    |
| `min_free_rub_nanos`        | Nonnegative minimum remaining free cash after each debit.                                                                                           |

Use whole lots expressed in native units for the order and position
limits. The profile's `max_position_units` caps the projected long position.
Each risk check compares the proposed starting quantities with every
broker inventory observation. A nonzero derivative holding outside the
profile or beyond its long or short limit blocks increases across all
contracts. A batch that only reduces existing positions can proceed
subject to the usual order, projected position, funding and loss checks.
A planned exit cannot offset a simultaneous increase in another contract.
Spot holdings in a mixed account do not require derivative limits.

The loss check uses reported RUB portfolio value before and after pricing
and during final reconciliation. It removes net external transfers since
Moscow midnight and deducts all proposed commissions at each observation.
Reaching the daily loss limit fails the check. The result is a read-only
estimate. No trading permissions or risk settings persist after the call.
This check requires a reconciled opening journal. A funded account without
trades can establish its opening from verified transfers as described below.
An empty journal alone provides no evidence of funding.

To apply the same limits to sandbox execution, select one future or
premium option and bind the profile before registering the client.

```python
guarded = sandbox_config.with_derivative_risk(json.dumps(derivative_risk))
builder = builder.add_exec_client(None, TBankSandboxExecutionClientFactory(), guarded)
```

Rust exposes `TBankSandboxExecutionConfig::with_derivative_risk`. Python
returns a new configuration. Use the sandbox broker account and the
strategy ID that will submit the orders. This policy requires exchange
trading and supplies its own short limits. It cannot be combined with a
separate `max_short_lots` setting or a settlement-only recovery config.

The client checks the Moscow day and strategy for submissions and
replacements. The per-order cap applies to each proposed leg. The position
limit includes holdings, remaining lots on working orders and the pending
list. The debit cap covers proposed and outstanding reservations including
commission allowances. Existing position collateral reduces available
funds without consuming the new order budget. Only the replaced order can
release its reservation. The daily equity floor includes broker commissions
on outstanding and proposed lots. Both portfolio observations exclude
confirmed same-day opening deposits from performance. Recovery and
cancellation remain available when the profile expires. The policy
does not enable production derivative submission.

With the node stopped, call `refresh_derivative_state` to establish the
opening journal. Then estimate one limit against that journal and the bound
profile. The account must have no working orders or stops.

```python
estimate = await guarded.preview_derivative_order(
    strategy_id,
    contract_id,
    OrderSide.BUY,
    1,
    price,
)
```

Rust exposes `TBankSandboxOrderConfig::preview_derivative_order` with a
`ProductionOrderPreviewRequest`. Both bindings return the same fields as the
history client's derivative preview. Here `required_cash` and `remaining_cash`
use the execution client's conservative commission allowance and collateral
checks. The `commission` field reports the broker estimate. The client
reconciles journal entries and checks the wallet again after pricing.
Reconciliation can record verified settlements. The estimate reserves no
funds and sends no order. Check `exchange_limit_orders` separately. A price
estimate outside trading hours confers no trading permission.

For up to 16 distinct contracts, call
`TBankSandboxOrderConfig::preview_derivative_orders` in Rust or use the
same method on the profiled Python configuration.

```python
estimates = await guarded.preview_derivative_orders(
    strategy_id,
    [
        (future_id, OrderSide.BUY, 1, future_price),
        (option_id, OrderSide.BUY, 1, option_price),
    ],
)
```

All rows share one reconciled wallet and observation time. Each remaining
balance reflects earlier debits and the tightest collateral constraint so
far. The profile caps the total debit and checks the combined broker fees
against the daily loss limit. A duplicate contract or a failed check rejects
the entire estimate. Submit each IOC separately during exchange trading.
The client checks the current account again for each submission.
Repeated sandbox checks of settled IOC fills and unfilled canceled DAY
orders on futures and options update the receipt time in memory. An unchanged response adds no journal record. A newly reported
trade stage still requires verification and durable storage.

To price independent DAY or IOC limits from a strategy, pass
their native initialization events. Each order carries the strategy ID,
client order ID, quantity in native units and limit price. The adapter
checks the declared price and quantity precision before converting to
whole lots. As in RiskEngine, extra decimal places count even for trailing
zeros. The adapter checks precision again and prepares the order against the refreshed
listing. Stop the node before either call so the journal is available.

```python
events = [future_limit.init_event, option_limit.init_event]
sandbox_estimates = await guarded.preview_derivative_day(events)
production_estimates = await production.preview_derivative_day(events, risk_profile_json)
```

Use `preview_derivative_ioc` for IOC events. Both methods reject mixed
time in force and preserve the original instruction through pricing.
Rust accepts a slice of `OrderInitialized` events on
`TBankSandboxOrderConfig` and `TBankProductionExecutionConfig`. The latter
also takes a reference to `ProductionDerivativeRisk`. Both require one
trader and strategy and reject duplicate identities and unsupported instructions.

When all local orders are unfilled DAY purchases on a flat production
account, pass one further DAY purchase to `preview_derivative_day`.
The original trader, strategy, risk limits and journal scope must match.
The preview checks broker orders, collateral and cash before and after
pricing. Pending cancellations, partial fills and changing charges block
this estimate. A repeated contract starts at the quantity already on
order. Other contracts share the cash budget only. The returned
`required_cash` covers the new order including commission, and
`remaining_cash` deducts that charge from funds still free at the broker.
The estimate leaves the journal unchanged. It does not enable concurrent
production submissions.

For a reduce-only IOC estimate, pass the same limit initialization event
with `reduce_only=True` to `preview_derivative_ioc`. Both execution configs
check the signed broker holding before requesting a price. A sale can
reduce a long future or premium option. A purchase can cover a short
future. The quantity must fit the observed position in whole lots.
Flat positions, increases and reversals fail the batch. The estimate
leaves the event unchanged and grants no trading authority. For an
observer opening the estimate cannot establish strategy ownership.
Sandbox execution requires the strategy's native netting target and
opening fills.

Production IOC estimates recheck each command against the final free
RUB balance, in submission order. A closing leg reserves its commission.
Expected sale proceeds and released margin cannot fund a later purchase.
Each remaining balance must match exactly, including intermediate legs.
An option purchase also requires the full premium at the limit price
and contract multiplier, plus commission.

After a local production purchase, stop the node and use the same
journal with the original trader and strategy. Once all orders are
terminal, pass native reduce-only IOC sell events to
`preview_derivative_ioc` with the current daily profile. Each event
must be created after the last purchase observation. The calculation
adds executed units per contract across purchases, including fills
before a cancellation. It checks the complete set of purchases and
fees against broker history and the current position in every contract.
A working remainder, an unrelated execution or a discrepancy in any leg
blocks the whole estimate. The purchase policy still cannot send sales.

After all local contracts have closed, pass a fresh standalone limit buy
for the journal anchor to `preview_derivative_day` or
`preview_derivative_ioc`. Use the original trader and strategy. The
preview requires terminal orders with final costs and zero remaining
units in both the journal and the broker inventory. It checks earlier
unfilled cancellations or rejections with the broker separately, since
they have no trade in the operations ledger. The calculation uses current
free RUB and transfer-adjusted equity after settlement. An earlier
wallet balance cannot fund the next purchase.

When checking applied executions, the adapter replays the closed cycles
retained by the native netting position. Each cycle must match its own
orders, fill identities, quantities and commissions before the adapter
can publish the broker balance. A reduction can reference only the
current cycle, even when a prior cycle has the same position ID.

The journal replays contract submissions in append order. For a new
cycle, the admission records the preceding request IDs in that order
and the reconciled account history used to price the purchase. Replay
checks the settled trades, cash, ownership and original risk limits.
The new reserve excludes earlier fees and reservations. After a full
exit, purchases in that cycle no longer authorize reductions.

This preview writes no new intent. The purchase and long-only policies
still authorize at most one opening purchase per journal.

For a native DAY purchase list, pass all members' `init_event` values
in list order to the same `preview_derivative_day` method. Keep the original
`order_list_id` on each event. The adapter checks for one list ID, one
contract and one strategy, and rejects linked or contingent instructions.
It also rejects list IDs already reserved by a journaled list admission.
The caller supplies the membership because the offline estimate has no
strategy cache. A preview does not reserve the list. Sandbox submission
requires a DAY execution policy for multi-contract clients. Production
derivative lists remain read-only.

Sandbox and production `preview_derivative_day` accept multiple purchases of the same
flat or long contract. Pass up to 128 events across at most 16 contracts.
For a sandbox configuration with `with_derivative_day()`, native DAY
estimates enforce opening buys only and use the same collateral and fee
calculation as live admission. A batch reads the directional margins of
held and requested futures once per contract. Each successive estimate
deducts the cumulative purchase cost once. The general profiled preview
remains available before enabling this execution mode.

A production purchase preview reconstructs the funding for DAY and IOC
orders. Existing holdings count toward position limits. Only free cash
can fund additional purchases. The client checks each intermediate RUB
balance against the opening wallet, accumulates fees
across contracts and applies the underlying multiplier to option premiums.
The final debit and remaining cash must reconcile with the refreshed free
balance. The preview does not record an admission or send an order.

When all exchange limits are available on a flat production account,
the adapter also checks each independent DAY purchase against the
preceding reserve in submission order. It verifies the native request,
the incremental debit and fee, and the total working quantity for that
contract. A discrepancy on any leg rejects the entire preview, even if
the final total matches. This check grants no permission to submit
concurrent production orders.

For each repeated purchase, `position_units` is the preceding projection
for that contract and `projected_units` includes the new purchase.
The cumulative lots must fit the lowest quoted capacity for that contract.
The final risk check compares each original holding with its final projection.
The client requests one status per contract on each pass. It checks each
limit price, commission and debit separately, including when purchases of
different contracts alternate. IOC and tuple-based estimates require
distinct contracts.

The production execution configuration prices every limit again after
reconciling the observer journal. Each commission and required debit must
match exactly. The lower of the two broker capacities at each price must
cover all planned lots on that contract. A final account and withdrawal
check confirms the wallet and collateral. The daily loss check includes
the last portfolio valuation. An estimate grants no trading authority. Neither call
reserves order IDs or sends orders. Sandbox reconciliation can append
verified evidence for earlier fills. Check each estimate's
`exchange_limit_orders` flag separately. The broker may price an order
before its contract starts trading.

For sandbox openings and replacements, the execution client checks each
proposed leg at its own price and size. It reserves at least the existing
commission allowance for each leg, even when the quoted fee is smaller.
A higher quote cannot increase the credit for replacing an earlier order.
The client reprices the remaining lots of other working limits. Their
extra collateral and fees count against total funds, so a broker block
already reflected in free cash is not deducted twice. Recovery and
cancellation do not require these new price estimates.
The sandbox client checks the broker's quoted commission for closing
futures sales and short covers, including remaining lots on working orders.
Reductions require free RUB for the greater of the allowance and the quoted
fee. They neither reserve a new opening guarantee nor spend collateral
expected to be released. A missing or inconsistent price or fee estimate
blocks submission or replacement.

For premium options the sandbox client verifies the price, multiplier and
fee allowance for each proposed order and the remaining lots of each
working order. A replacement excludes only its own original reservation.
The fee on one order cannot consume another order's budget.

The sandbox requests `GetSandboxMaxLots` at the limit price on submission
and when a replacement increases lots or absolute price. The broker must
admit the full requested quantity. The price is per security in RUB,
excluding fees and accrued interest. The futures request uses margin limits.
When the point quote differs from the monetary value, both price checks
must pass because the endpoint has no price unit selector. Other classes
use own-funds limits. These checks do not authorize a more aggressive
replacement or change the price sent to the order endpoint.

A terminal order can have multiple trades. Reconciliation checks the
executed quantity and remainder, matches each retained stage to a trade
in the final operation, and books payment and bond interest once.
An omitted stage still constrains the trade ID, timestamp, price and lot
count after restart. Native fills allocate the confirmed aggregate
commission by lots with deterministic rounding. The Rust `reports::sandbox_settlement` function returns these
fills and the operation totals. The original `sandbox_execution` helper
still requires one fully executed lot.

The sandbox example also checks unfiltered operation history. A canceled
buy or sell can still carry the proposed payment. The example excludes
that amount only when the full quantity remains, no trades or child
operations are present and commission and accrued interest are zero.
Unresolved operations stop the audit.

Offline tests cover split fills and cancellation of an unfilled remainder.
The [broker sandbox](https://developer.tbank.ru/invest/intro/developer/sandbox)
can fill a whole order against one available lot. Sandbox execution cannot
establish production liquidity or partial-fill behavior. Live multi-lot
acceptance remains open.

A sandbox class account can hold several independent DAY limits on its
verified instrument. Submit the next order after the previous acceptance
and account update. All working limits must belong to the same strategy
and side for additional admission. A pending cancellation, a local
release or a targeted reduction requires exclusive admission. See
[changing a working limit](#changing-a-working-limit) for grouped
replacements on bonds, currencies, metals, futures and options. Position
queries include confirmed partial executions. Fill queries still require
final commissions for all selected trades. Restart requires the original
native cache, a matching order and a stable broker inventory. The client
checks the lot size, dated terms and broker's initial security price
before recording a working DAY status. This applies to individual and bulk
queries as well as startup. A bond price in points must match the clean
limit. A RUB price must match its exact nominal conversion. Concurrent
queries with identical client and venue IDs can share a pending read until
the worker starts it. Each order has its own pending read, so a status
probe for one order does not block a probe for its peer. Reconciliation
checks the entire cash or title block in Positions and Portfolio. Futures also
require independent confirmation from WithdrawLimits. The client sums
the requirements of all working limits before comparing them to the
broker block. New buys use free RUB and new sells must leave enough
units to cover every outstanding sale. During restart, an order absent
from the broker's active list still requires a terminal status. An
incomplete execution prefix, an unconfirmed debit or an unexplained block
prevents startup.

After replaying retained executions, LiveNode applies the broker's opening
cash update. For a sandbox class account it then obtains a fresh snapshot
and checks the native wallets, holdings and lifecycle entries against it.
The same snapshot supplies the order, position and execution reports.
Each restart repeats these checks. A mismatch stops startup before the
strategy runs. The execution adapter checks client, account and venue
identity before LiveNode reconciles the report.

On replay, the execution engine and the sandbox client require a single
settled position for the account and instrument. The Rust and Python method
`delivery.matches_settled_position(account_id, position)` checks the expiration
time, settlement price and signed quantity remaining after partial closes.
Rust `position.settled_signed_qty()` and Python `position.settled_signed_qty`
include quantity adjustments and return `None` without settlement evidence.
A repeated report can arrive later. A different quantity or direction
blocks reconciliation even when the price and exchange timestamp match.

If startup reports `securities transfer cannot verify option expiration`,
compare the broker's operations, holdings and original contract. The
[operation codes](https://developer.tbank.ru/invest/services/operations/methods)
distinguish a securities transfer from `OPERATION_TYPE_OPTION_EXPIRATION`.
A transfer with zero payment and an empty position after expiry does not
establish an option payout. Keep the original journal and cache intact.
Obtain corrected broker evidence before resuming the strategy. A successful
historical fill query covers the purchase and cannot settle the contract.

During routine sandbox class checks and order commands, the client can
reuse a dated cancellation from the journal when there are no executed
lots, trade stages or nonzero fees. The report retains its observation
time. Working inventory, account operations, positions and balances
still require fresh broker reads. Startup, mass status and recovery
after an uncertain command reread the entire order history.

In the T-Bank sandbox, LiveNode recovered two simultaneous one-lot OFZ
26238 DAY buys with a combined reservation of 974.9245 RUB. Cancelling
the first left the second open with 486.962 RUB blocked. After another
restart, cancelling all remaining orders released the entire block.
Neither order filled. Initial broker timestamps exceeded local receipt
times during this test. Later status reads confirmed the broker states.
Grouped sales and other instrument classes still require broker
confirmation.

If a class submission loses its acknowledgement, the client blocks new
submissions and modifications. The lifecycle timer continues to check the
original journal request against broker orders, trades and balances.
It never resends the submission. A verified missing order update or fill
uses the normal execution event stream. Admission resumes only once
the native cache confirms the order and its fills, position and a
post-acceptance account state with matching balances and lifecycle
postings. A stale response, a conflicting venue order ID or a pending
cancellation cannot restore admission.

When a sandbox cash account already exists in the native cache, its
execution client checks cached instruments against broker definitions
and publishes any missing configured shares and funds through the data
channel. This allows adding a listing when restarting with a persistent
cache. Production checks the configured order scope and retained journal
scope. A conflicting lot size, price increment, precision, currency or
instrument type prevents startup.

New broker intents retain the verified instrument family alongside the
instrument ID and broker UID. A shared currency quotation does not make
an option interchangeable with a share or fund. Queue admission, replacement
and fill recovery check the retained family. Older intents without this
field remain readable under the existing identity and terms checks.

For standalone orders the execution client persists a receipt before
handing the command to the asynchronous admission task. The receipt
records the original native price, quantity, side, time in force and
position routing, including reduce-only targets. For independent orders
already admitted through the multi-instrument queue, the queue receipt
serves this purpose. Lists, bracket entries and emulator releases use
their own lifecycle evidence.

New submissions and replacements wait for the broker request interval
before final admission. During this wait, a local cancellation can still
interrupt a pending submission. After the wait the client checks the
original metadata age, the effective interval and the current publication
in the configured terms book. Command and account freshness checks include
the wait. A timeout before admission creates no broker submission intent.
The final permit excludes other execution requests through journal admission.
Its interval begins at dispatch and the client releases the permit before
waiting for the response. A DAY group releases its preliminary permit for
the final account checks, then waits for a new one within the original
command deadline. An interrupted wait leaves no cancellation intent.
A recorded cancellation requires reconciliation, even if the response
never arrives. The client never retries a mutation automatically.

The journal retains the metadata observation time, its original maximum
age and the exclusive end of the effective interval. Expiration does not
prevent cancellation or reconciliation. Older entries without these
clocks remain readable but cannot authorize a fresh submission.

On restart, keep the same journal, client ID and persistent cache.
The execution engine applies one local denial when the receipt matches
the initialized order and no broker intent exists. Missing or conflicting
evidence stops recovery. A recorded submission always requires broker
reconciliation, even if the native cache still shows an initialized order.
The client never resends an interrupted admission. Earlier journals do
not establish which orders were waiting for admission.

If a crash interrupts a cancellation before dispatch, the native
execution engine can restore a working order with an `OrderCancelDenied`
event linked to the pending command. The order and its confirmed fills
must match the broker report. T-Bank checks both the command UUID and the
target because cancel-all can journal a separate UUID for each request.
A recorded cancellation, including one without an acknowledgement, rules
out local denial. Recovery never sends another cancellation. A repeat
command returns the original target for reconciliation without requesting
new trading authority. If a valid batch mixes new and retained targets
and the account access check fails, the client withholds all new sends
and still reconciles the retained targets. Broker reads must succeed
before the client can confirm an outcome.

Cash clients also prove interrupted modifications through the same retained journal
as the single-instrument clients.

After a modification times out, the native order can return to
`Accepted` while the venue can still fill the larger requested quantity.
The T-Bank clients check open orders on the same account for unresolved
increases before replacing orders or admitting concurrent submissions.
A matching venue rejection clears the increase. A timeout alone leaves
the extra exposure unresolved. Orders on other accounts remain independent.

During startup, the mass status must identify the queried execution client.
For clients requiring durable execution facts, an account settlement cannot
confirm a trade, even when its trade ID and commission match the journal.
The node rejects such a snapshot before publishing its raw reports.
Option delivery uses the separate delivery reconciliation path.

When restoring a confirmed replacement chain, the T-Bank client checks
any pending modification against the next command UUID, account and
superseded venue ID. The update resolves only that command. An unrelated
pending command or a missing command ID stops recovery before publication.
A cache snapshot taken before the pending event can still recover the
confirmed chain from the original acceptance.

The same gate protects a lost DAY replacement response. The broker must
confirm the old unfilled order was canceled and the replacement has a new
venue ID. The client can publish one missing update for the matching
native pending command. It then waits for the cache to reflect that update
before checking fills and balances. An absent replacement, mismatched
command or failed denial delivery still requires separate reconciliation.

`QueryAccount` requests a new reconciliation on the lifecycle timer.
Requests may coalesce. A snapshot started before the latest request cannot
satisfy it. Single, batch and cancel-all requests validate ownership before
sending cancellations. Strategy-scoped cancel-all can send one command per
order. Distinct targets share one exclusive command reservation. Broker
calls remain serialized. Submissions and modifications are refused until the
group finishes. Each target still requires its own confirmed result.
Before publishing pending events, native Strategy rejects duplicate order
IDs and conflicting cached accounts or execution clients in both
`cancel_orders` and `modify_orders`. An explicit client must agree with
each known route. Send separate batches for different accounts.
A batch does not guarantee atomic cancellation at the broker.

During an execution conflict, a connected client can still request
cancellation of a known working order. The client checks a fresh broker
response against the original request, venue ID and retained executions.
This check leaves the disputed history unchanged. A terminal response
prevents dispatch. A damaged journal or an unresolved replacement still
blocks cancellation. The journal records each cancellation intent before
dispatch and prevents a second attempt after a restart. New submissions
remain blocked until reconciliation succeeds.

A fresh order-state read can confirm an unfilled cancellation before
the full account refresh. The journal must agree on the current request
and venue ID, with no fills or nonzero commission. The client retains the
previous account reservation until the broker balances reconcile. A
cancel acknowledgement alone cannot release funds or close an order.

Python's `TBankProductionExecutionClientConfig.verify` is asynchronous and
uses the production reference service. Supply the entire account inventory
and an explicit ordered subset for order routing. Keep the first instrument
fixed across restarts. Create the production journal once and retain it with
the native cache. Register `TBankProductionExecutionClientFactory` through
`LiveNode` with that configuration. These map to Rust's
`TBankProductionExecutionConfig` and `TBankProductionExecutionFactory`.

With a native provider, reuse the catalog passed to the production data
client. For example, a provider covering SBER and SBMX can restrict order
routing to SBER while keeping SBMX in reconciliation.

```python
from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig
from nautilus_trader.model import InstrumentId

execution = await TBankProductionExecutionClientConfig.from_provider(
    broker_account,
    token,
    journal_path,
    provider,
    order_scope=[InstrumentId.from_str("SBER-TQBR.MOEX")],
)
```

Rust's `TBankProductionExecutionConfig::from_provider` accepts the same
ordered scope and a `TBankInstrumentUniverse`. Both paths reverify every
listing against production, including holdings outside the order scope.
The provider must cover the complete account inventory. Keep the original
dated publications for historical orders. A new observation cannot replace
a publication that was available at the time of execution.

Construction reads instrument definitions without opening the journal or
submitting orders. Without a risk profile the configuration cannot submit
new orders. Python accepts the same risk and routing settings as `verify`.
In Rust, apply the existing profile and route settings to the returned
configuration before registering the factory.

For production observation of futures and options, include every contract,
share, fund and bond in the provider and exactly once in the scope.
The first scope ID must be a derivative and anchors the journal independently
of provider ordering. Keep that ID on restart. Leave the trading profile unset.
A portfolio containing any future uses a margin account. Other supported portfolios
use a cash account. Each listing receives a signed position report from
the same broker observations. An invalid contract prevents
publication of the entire report.

Register the same production factory with
`LiveNode` or read the current state from an unlocked journal while the
node is stopped.

```python
from nautilus_trader.model import ClientId

state, mass = await execution.refresh_derivative_state(
    ClientId("TBANK_PRODUCTION_EXECUTION"),
)
```

Rust exposes `TBankProductionExecutionConfig::refresh_derivative_state`.
Create the scoped journal once before the first read. The observer journal
must contain no local order intents or undispatched receipts, including
list members. Both paths refresh all contracts and
require consistent cash, withdrawal limits and custody quantities. They
check active orders and stops twice and compare margin availability
before and after the account reads. Both contract-only and mixed portfolios use the same collateral
and weighted average checks as `derivative_account_state`. Margin deficits
and unexplained order reserves prevent publication. A negative
`amountOfMissingFunds` must equal initial margin minus liquid portfolio
value exactly in both observations where it occurs. An open future requires matching RUB collateral in both inventory and withdrawal
observations. The observer reports variation margin separately from wallet cash.
A nonzero margin requirement, debt,
unsettled variation margin, open position or expired contract prevents a
flat report. Futures require a fresh price for the margin calculation.

The mass report covers the observation time only. LiveNode requires the
original cache for open positions unless the journal contains an independently
verified opening. For a quiet RUB account that has traded only shares, funds
or bonds, include the complete history selection above and an untraded
option or future. For accounts with derivative trades, restore the original
provider with dated terms for every traded contract, including closed
positions. Include all traded shares, funds and bonds in the same scope.
Keep a future or option first as the journal anchor. With the node stopped,
call the following once.

```python
fills = await execution.reconcile_opening_fills()
state, mass = await execution.refresh_derivative_state(
    ClientId("TBANK_PRODUCTION_EXECUTION"),
)
```

Rust exposes `TBankProductionExecutionConfig::reconcile_opening_fills`.
Before the first trade the same method returns an empty list after verifying
a RUB deposit and any subsequent transfers against the entire wallet.
The account must have no positions, blocked funds, variation margin,
income postings or working orders. Without a verified deposit the method
fails even if the reported balance is zero. On restart the client replays
the retained transfer IDs and amounts, checks the current wallet again and
accepts only new confirmed transfers. Fill queries can then distinguish
a verified empty history from an account observed without a baseline.

For accounts with trades, the method matches every execution against broker order stages, commissions,
cash and positions before retaining the opening in the local journal.
LiveNode verifies the opening again at startup and reconstructs account-scoped
external positions. Opening fills are available through fill queries and
are excluded from the current mass report to avoid applying them twice.
Subsequent observations check the retained ledger against broker operations.

On a quiet account, the production observer's `generate_fill_reports` query
verifies the entire opening and any subsequent futures and option executions
before filtering by instrument, venue order and inclusive trade times.
With the node stopped, call `TBankProductionExecutionConfig::derivative_fill_reports`
in Rust or `await execution.derivative_fill_reports()` in Python. The configuration
query returns later fills by default. Pass `include_opening=True` in Python
to include the original executions as the native client does. A broker trade
after the opening keeps its venue order and trade IDs and has no local client
order ID. The original observation time applies only to opening fills.
When a query supplies both an instrument and a venue order ID, they must
identify the same listing. The client checks this before excluding opening
executions or applying time bounds. A known working order without executions
can return an empty result.
Before returning live order or fill reports, the client checks the native
cache. If a later external trade uses a venue ID already mapped to a local
order, the query fails as a whole. This prevents the engine from routing
that trade to a strategy using the venue ID alone. A matching pair of IDs
requires a reconciled native order from the same trader, execution client
and account. The observer checks order terms and compares known fills
against their recorded price, quantity, side, execution time and commission.
A conflict invalidates the entire query.

For example, to read the new executions first and then retrieve all fills
for one specific venue order while the node is stopped:

```python
new_fills = await execution.derivative_fill_reports()
if new_fills:
    order_fills = await execution.derivative_fill_reports(
        instrument_id=new_fills[0].instrument_id,
        venue_order_id=new_fills[0].venue_order_id,
        include_opening=True,
    )
```

A fill query cannot adopt a new position, update the journal or authorize
trading. A changed opening trade, missing fee, backdated execution or
unexplained account movement fails the query. A later external trade still
requires reconciliation before account recovery can proceed.

The native `generate_position_status_reports` query on a quiet production
derivatives account verifies the current broker inventory against execution
history, including trades after the opening. When the node is stopped,
use `derivative_position_status_reports` on the Rust or Python production
execution configuration. Only current positions are available.

```python
positions = await execution.derivative_position_status_reports()
if positions:
    selected = await execution.derivative_position_status_reports(positions[0].instrument_id)
```

The account, observation time, cash, holdings and opening operations must
agree before filtering by instrument. Reports include flat instruments.
Signed quantities are native units. Stable average prices are opening
evidence only. The query leaves the journal unchanged. A position difference
alone cannot authorize a trade or establish a local strategy position.
During continuous reconciliation LiveNode defers synthetic position
corrections for clients requiring durable execution facts. Working orders
still require the separate collateral checks on the live account.

For journal-backed clients, startup reconciliation requires a complete
broker response even before the first retained fill. LiveNode checks the
source, account and supported venues before publishing a mass snapshot.
An order linked to another cached client or account stops reconciliation.
Periodic report collection rejects the affected client's entire response
if a row belongs to another account or venue. Other clients can still
complete their checks. A client on the same venue cannot stand in for
another known account when it requires durable execution facts.

With no working orders, the read-only derivative client also returns later
executions through `generate_order_status_report` and
`generate_order_status_reports`. With the node stopped, the Rust and Python
configuration methods `derivative_order_status_report` and
`derivative_order_status_reports` perform the same verification. The latter
selects later executions by default. Pass `include_opening=True` in Python
to include opening orders. For a later executed order, supply the venue ID
or pass the exact broker request ID as `client_order_id` if the original
response was lost. When both IDs are supplied, they must identify the same
verified operation. The returned external report keeps its client ID empty.
The request key selects a report without assigning it to a local strategy.
An absent execution does not establish that an order was never received.

```python
later = await execution.derivative_order_status_reports()
if later:
    status = await execution.derivative_order_status_report(later[0].venue_order_id)
```

Instrument and inclusive time filters apply to the observation. Opening
orders retain their original observation time. For later executions each
read uses the current verified observation because the exact cancellation
time may be unknown. A partially filled IOC with the remainder canceled
reports the executed quantity and a canceled status. Missing limit duration
or price blocks the selected report. These queries leave the journal and
positions unchanged and grant no trading authority.

To diagnose incomplete broker terms on a quiet production account, call
`TBankProductionExecutionConfig::derivative_order_coverage` with the node
stopped. The equivalent Python method returns `TBankOpeningOrderCoverage`.
The default selection covers executions after the opening.

```python
coverage = await execution.derivative_order_coverage(include_opening=True)
if not coverage.is_complete:
    print(len(coverage.missing_time_in_force), len(coverage.missing_limit_price))
for report in coverage.reports:
    print(report.instrument_id, report.order_status, report.filled_qty)
```

The two lists contain venue order IDs and can overlap. Only orders with
complete terms appear in `reports`. Account reconciliation covers the full
inventory before filtering. The method reads current broker evidence and
leaves the journal unchanged. A conflicting execution, changed listing or
invalid price still fails the query. The standard status methods continue
to require complete terms for every selected order.

For opening orders alone, use the same Rust and Python methods as for cash
accounts, `opening_order_status_report` and `opening_order_status_reports`.
Queries require a verified opening and leave the journal unchanged.
The batch selects the original opening observation, including both time
bounds. A later clearing does not move that observation. An open-only
query verifies the account is quiet and excludes terminal history.

Opening reports use the original broker request ID as the client order ID.
The journal reserves that identity for the imported order. A local order
cannot reuse it as a client order ID or command ID, including before
dispatch or during replacement and cancellation. UUID spellings compare
by value while reports retain the exact broker string. Reopening an
ambiguous journal stops recovery before the client can send orders.

The observer checks the operation quantity, order stages, exact trade
prices and commissions, then reconciles the wallet and positions.
Futures limits require exchange points and option limits require RUB.
Both must follow the contract tick. A canceled IOC retains its full
requested quantity and actual filled quantity. A missing limit duration
or inconsistent status fails the entire selected batch. An instrument
filter restricts the orders requiring complete status fields. All trades
still participate in the account reconciliation.

For a securities opening, nonzero variation margin or collateral prevents
recovery. Before the first derivative trade, polling and restart can append
new transfers, dividends, dividend taxes and bond coupons. A cash change
requires two matching operation reads around a fresh check of the original
orders. The client also verifies positions and the RUB balance. The original
fill observation times survive these updates. Historical status queries
perform the same checks without recording the update. Confirmed transfers,
dividends and reported bond valuations travel with the account state.

For a contract opening, the observer verifies signed futures positions and
long option positions against custody, checks available stable entry prices
and reconciles collateral separately from total RUB cash. Futures opening
fills and limits can be zero or negative in points. Replay checks the point
currency, dated tick value, signed operation amount and order stages.
Native fill reports and position reconstruction validate each futures and
option trade against its price increment and lot size. An aggregate quantity
of whole lots cannot justify invalid individual fills.
Options and securities in the same account still require positive prices.

New production opening journals retain the contract and position UIDs,
dated terms ID, lot size, price increment, monetary tick, requested units,
signed payment and broker fee operation ID. A changed futures notional
blocks reconciliation even when cash is unchanged. Position recovery
checks the native multiplier against the monetary tick. Earlier journals
remain readable. Fields missing from an older opening cannot be compared
across restarts and are not backfilled from a later broker response.

The journal and
`AccountState.info["tbank.lifecycle.v1"]` retain posted variation margin
by operation ID. A changed posting, even for the same amount, blocks restart.
For an existing contract opening, polling and restart can append new
variation margin and external cash transfers after matching the broker's
operation history, order stages, holdings, collateral and RUB balance.
The original fill observation times survive these updates. New trades,
backdated corrections and unexplained cash changes block reconciliation.

For cash-settled options use Rust `Portfolio::posted_option_cash(&account_id, instrument_id)`
or Python `portfolio.posted_option_cash(account_id, instrument_id)`. Both return
the currency and signed cumulative nanounits before settlement fees. Premium
payments and earlier clearing payments remain separate. For a margined option,
the terminal amount reflects the remaining difference from its clearing basis.
A confirmed zero payout is distinct from `None` for missing evidence or physical
delivery. The amount already affects the wallet. Do not add it to cash or PnL.

Dated futures and mixed replay publish this value on settlement. T-Bank sandbox
recovery requires a complete long option expiration, matched quantity and
confirmed broker operations. Embedded trades, additional operations or a
nonzero commission on the expiration prevent recognition. The production
observer does not settle expired options.

In dated futures and mixed replay and on reconciled T-Bank futures accounts,
call Rust `Portfolio::posted_variation_margin(&account_id, instrument_id)` or
Python `portfolio.posted_variation_margin(account_id, instrument_id=None)`.
The result contains the currency and signed nanounits of clearing payments
already included in the wallet. Do not add them to PnL. The account total
includes unallocated cash. A contract query returns only explicitly attributed
payments. A complete empty statement gives an account total of zero.
Missing evidence or an instrument without attributed payments returns `None`.
Replay counts clearing events and excludes trading fees and closing fills.

For a reconciled futures account in either environment, use
`VariationMarginPosting::from_account_state(&event)` in Rust or
`TBankVariationMarginPosting.from_account_state(event)` in Python.
These return the cumulative postings ordered by broker operation ID.
They exclude option expiration payments and preserve unallocated margin.
Use the latest event for a given account. Summing successive events would
count the same payments more than once. Posted amounts already affect cash.
An explicit empty ledger returns an empty list. A balance snapshot without
lifecycle evidence, including older events with no recorded ledger, raises
an error. The caller must supply a trusted event.

Read a closed journal with Rust `OrderJournal::read_variation_margin` or
Python `TBankOrderJournal(path, account, production_instrument=anchor).read_variation_margin()`.
Results are ordered by operation ID. Amounts are signed RUB nanounits.
An account-wide posting has no instrument ID. A missing contract history
raises an error, while a verified history without postings returns an empty list.

A mixed opening settles securities at their cash consideration, including
bond accrued interest, and options at their premium. Futures notional is
checked against order evidence and excluded from wallet movements.
Collateral remains part of total cash. When collateral is locked, reported
dividends and bond values require a matching external capital statement
for that observation and one reconciled base wallet. Incremental reconciliation
can also retain new dividends, dividend tax and coupon credits after
the full history and wallet checks.

The observer cannot import short options, submit, modify or cancel broker
orders or settle expirations. The sandbox derivative lifecycle remains
separate from production observation.

For an account holding only RUB and deliverable currencies or precious
metals, configure every delivery listing in both the inventory and the
scope. Omitting the risk profile keeps the route read-only, including cancellation.
The first connection requires an empty native account cache and a production
journal without local orders. Keep the journal and cache together on restart.
The client verifies custody, RUB cash, withdrawal limits and broker history
before importing pre-existing executions as external fills. Previously
verified listings must remain in scope. Active orders, stops, unsupported
operations and subsequent changes to the opening ledger prevent recovery.
A status query for a historical limit order requires broker evidence of
its time in force and initial price.

Enable standalone delivery limits separately for each time in force.
Rust accepts `with_delivery_limits(profile, exposure, allow_fok, allow_ioc)`.
The existing `with_delivery_fok(profile, exposure)` enables FOK only.
Python accepts `allow_delivery_fok=True` and `allow_delivery_ioc=True`
independently with `risk_profile_json` and `exposure_limits_json`.
This setting permits real orders. Keep both working order limits at one.
The daily profile binds the account, strategy and instrument limits in
native units. Purchases require available RUB including fees and must fit
the purchase and gross exposure limits. Sales require available units.
The client records intent before submission and queries the original
request after a missing response. Recovery checks the wallet history
against the opening ledger and final local executions, including fees.
A partial FOK execution prevents reconciliation. For an IOC with a
canceled remainder, only executed lots affect positions and balances.
While the IOC is settling, the client withholds fills and further submissions
until it confirms the final order status, commissions and wallet balances.
The client can reconcile a private trade stream that started mid-order
once all delivery trades and final costs are confirmed. It checks each
private price against the broker's per-unit execution price. Reports
apply the retained quote nominal only after verifying the listing.
A changed nominal or missing execution stops recovery.
Mixed securities and
delivery accounts, margin, order lists, replacements and resting delivery
orders remain unsupported on this route. Live execution with real funds
has not been verified.

For shares, funds and bonds, a configuration without a profile permits recovery and scoped
cancellation. A production token can therefore affect real orders. Keep it
outside tests. A profile enables evaluation by the native cash admission
checks and does not guarantee acceptance. The production integration remains
under validation. The monitoring interface cannot grant trading authority.

Production cash admission now applies the estimated commission to daily
drawdown and supports additional account-wide RUB limits for new buys and
replacements through the Rust and Python execution configurations. The limits
use the latest reconciled broker marks across the entire account. They assume
exclusive control of the account. With multiple working orders the client
checks all buy estimates against the exact retained request IDs. It excludes
only the predecessor of the order being replaced and never credits projected
sale proceeds. Margin and post-fill price guarantees remain outside this check.

To recover the opening cash and signed units for the current Moscow day,
call `TBankInstrumentUniverse::audit_production_cash_day` in Rust or use
the same verified provider in Python.

```python
audit, opening = await history_client.audit_production_cash_day(provider, broker_account)
day_start_secs = opening.day_start_secs
cash_rub_nanos = opening.cash_rub_nanos
units_by_instrument = opening.holdings
opening_equity = opening.equity_rub_nanos
```

If the account has traded indexed RUB bonds, use the board-verified
provider and saved report tasks. Rust and Python expose the same method.

```python
audit, opening, coverage = await history_client.audit_production_cash_day_with_reports(
    provider, broker_account, saved_tasks, max_age_ns=90_000_000_000, max_pages=25
)
```

This method requires complete coverage across the entire account. A pending
report or an unmatched trade prevents publication of the opening. The
client uses the same report rows for the opening and the full ledger.
The freshness budget includes report retrieval after the account read.

The two reports share one set of broker operations. The client reconciles
the complete history with current custody and replays the operations dated
strictly before midnight. A transfer at midnight belongs to the new day.
The opening requires an account that already existed before midnight.
A trade split across the boundary or a fee separated from its trade by
midnight prevents reconstruction. Use the ordinary history audit when
only the current account is needed.

For a flat opening, `equity_rub_nanos` returns the opening RUB balance.
For carried securities it returns `None`. Obtain an independent valuation
for that boundary before setting the risk profile. The report never
authorizes trading or changes an existing profile.

For a quiet RUB portfolio of shares, funds and bonds, a single call can
collect the two observations. Pass the next Moscow midnight in UTC Unix
seconds. Keep the task running until the second read finishes.

```python
previous, audit, opening, observed_equity = await history_client.audit_production_cash_rollover(
    provider,
    broker_account,
    day_start_secs,
    max_span_ns=120_000_000_000,
    max_pages=10,
)
```

Rust exposes `TBankInstrumentUniverse::audit_production_cash_rollover`.
For an account with indexed fills, pass `broker_report_tasks=saved_tasks`
in Python or use `audit_production_cash_rollover_with_reports` in Rust.
The client loads the same tasks on both sides of midnight and requires
complete coverage and identical trade evidence, including individual fees.
A revision that preserves the account total still invalidates the opening.
The plan, paired audit and archive require published RUB terms covering
both read windows with an unchanged lot size. The provider rechecks
coverage immediately before the first audit after waiting. Both reads
must also satisfy the provider's current settlement checks.

By default the first audit starts 60 seconds before midnight, or immediately
if called later. It must finish before midnight. The second audit starts
at midnight and must finish within the next 60 seconds. Each half includes
instrument verification. Clock changes, a slow connection, incomplete
history or a valuation change can prevent confirmation. A failed call
does not roll forward to the following day. No journal or risk limits
are created or modified.

To manage the two reads separately, retain a reconciled audit immediately before
Moscow midnight. After midnight, request the day audit with the same
account and instrument universe. Both reads require a quiet account.

```python
# Before midnight
previous = await history_client.audit_production_cash_history(provider, broker_account)

# After midnight
audit, opening = await history_client.audit_production_cash_day(provider, broker_account)
observed_equity = audit.opening_equity_rub_nanos(previous, opening, max_span_ns=120_000_000_000)
```

Rust exposes the same comparison on `ProductionCashHistoryAudit`.
Each audit exposes its local observation interval as `window` in Rust
and `window_ns` in Python. It starts before the first account read and
ends after the last open order check. It includes all operations pages.
The two intervals must be disjoint and their combined span, including
the gap between them, must fit the supplied budget of at most 120 seconds.
For opening equity the first interval must end before Moscow midnight
and the second must start at or after midnight.

The observations must agree on account identity, cash, positions,
operation counts, executions, recorded transfers and income, exposure
and RUB value. Rust exposes the executions in `audit.executions`.
Python callers can use `json.loads(audit.executions_json())` to inspect
the same rows in broker operation ID order. Trade prices and operation
commissions retain their exact integer nanounits.
The opening cash and units must also match the observations.
Use `audit.stable_equity_rub_nanos(previous, max_span_ns=...)` to check
two successive valuations without requiring a day change.

The result gives the common broker valuation on either side of the
boundary. Changes between reads or delayed broker corrections can escape
detection. No exact midnight tick is inferred. Two daytime observations
cannot establish an earlier opening value. Neither comparison sets
the trading profile.

To bind explicit limits to these observations, use
`audit.prepare_cash_risk_json(previous, opening, limits_json, max_span_ns=...)`
in Python or `ProductionCashHistoryAudit::prepare_cash_risk` in Rust.
The [day limits](README.md#production-cash-admission) must name the same
broker account and Moscow day. They must specify a strategy, a positive
daily loss allowance smaller than opening equity and positive per-instrument
caps. The method rejects caller-supplied opening equity in the limits JSON.
It returns a new profile for private storage. Intraday restarts reuse that
profile so later losses cannot reset the original floor.

To inspect a reconciled production cash observation, use
`ProductionCashHistoryAudit::daily_equity(&profile, fees_rub_nanos)`
in Rust or `audit.daily_equity(risk_profile_json, fees_rub_nanos)` in
Python. Include outstanding and proposed fees exactly once. The result
reports the broker valuation, signed net transfers, adjusted equity,
equity after estimated fees and the daily floor in billionths of a ruble.
The Rust method `above_floor()` and Python property `above_floor` both
require equity after fees to exceed the floor. The profile must match
the account and the Moscow day of both observation windows.
This historical comparison grants no trading authority. The execution
client checks fresh observations at dispatch.

Python also exposes `audit.portfolio_value_rub_nanos` without a profile.
It returns `None` if a RUB valuation is unavailable. A current valuation
cannot establish the opening equity of an earlier observation period.

Set `opening_equity_rub_nanos` to the equity immediately before the
authorized Moscow day starts. For daily loss checks the client subtracts
net confirmed external transfers since that instant from reported equity
before applying estimated fees. A deposit cannot offset a trading loss.
Withdrawals do not count as losses. Fees, coupons, dividends and tax stay
in performance. Cash available for purchases and exposure limits use the
original broker observation. A missing transfer history or a transfer
newer than the equity observation prevents the adjusted check. This
requires a complete reconciliation and does not detect unreported cash
movements. The production path still requires live verification.

For production submissions and replacements, the command timestamp,
preparation time and final admission must fall within the same authorized
Moscow day. For emulated orders the command clock starts at release.
The client checks the day again after journaling, immediately before
calling the broker. If the day expired during the journal write or event
publication, the client skips the call and retains the intent for
reconciliation. It does not publish a second decision or resend the order.
These checks do not restrict cancellations or guarantee when the broker
will receive a request.

## Production reference and market data observations on 2026-12-29

Two consecutive reads of each MOEX catalog through the T-Bank production
endpoint retained the same identities. These catalogs include inactive
instruments. A boardless TRTI reference had no native listing ID.

| MOEX catalog          | Rows   | Board-qualified IDs |
| --------------------- | -----: | ------------------: |
| Shares                | 1,289  | 1,289               |
| Funds                 | 1,125  | 1,125               |
| Bonds                 | 13,226 | 13,226              |
| Currencies and metals | 28     | 28                  |
| Futures               | 3,191  | 3,191               |
| Options               | 24,676 | 24,676              |
| Indicatives           | 35     | 34                  |

The separate broker catalogs returned 111 structured notes and 1,265
digital financial assets. Neither catalog supplied MOEX listings through
the venue filter. A catalog entry alone establishes no execution permission.

The active derivative providers survived a snapshot round trip. All 24,676
options resolved to 42 underlying listings, including 37 securities and five
currency or metal instruments. Direct listing lookups and catalog selection
agreed on those links. An ordered status read returned all requested rows.

| Active contracts | Normal trading | Session assigned | Trading break |
| ---------------- | -------------: | ---------------: | ------------: |
| Futures          | 515            | 0                | 0             |
| Options          | 21,157         | 3,250            | 269           |

The option batches took about seven minutes. The observations have different
receipt times and cannot serve as current order permissions. No order was sent.

For spot instruments the selection below starts with the broker's catalog
API flag. Limit and market counts come from separate status reads for
successfully loaded definitions. These are exchange flags. Account limits,
permissions, current market data and order-specific checks still apply.

| Instrument family     | Catalog API flag | Native definitions | Limit flag | Market flag |
| --------------------- | ---------------: | -----------------: | ---------: | ----------: |
| Shares                | 268              | 268                | 264        | 166         |
| Funds                 | 69               | 69                 | 42         | 42          |
| Currencies and metals | 14               | 14                 | 13         | 13          |
| Bonds                 | 1,586            | 1,582              | 1,571      | 1,512       |

Of the 1,582 bond definitions, 171 required a dated conversion from
`GetOrderPrice`. The provider loaded 111 USD, 48 CNY, 10 EUR and two CHF
nominals after snapshot round trips. Three PSAU records lacked a price
increment. RU000A104XJ9 on TQRD had reached its maturity date. All four
excluded records showed trading unavailable in the catalog.

The prospective schedule query covered 27,128 distinct listings with the
catalog API flag. Replaying 18 broker schedule archives for 29 December
through 4 January reproduced calendars for 27,089 listings. The exchange
field was `UNKNOWN` for four shares, 27 funds and eight bonds. No calendar
was inferred for these listings.

During the [MOEX closure](https://www.moex.com/n107479?nt=106) from
31 December through 3 January, the broker marked dealer sessions for
148 shares and 190 bonds. It also reported regular intervals for one
`MOEX_CLOSE` listing and three `ISSUANCE` records. A broker trading day
alone cannot establish that an exchange session is open. The `FX`,
`FX_MTL` and derivatives calendars all showed four closed days.

Direct discovery returned 1,968 active options for `SBER-TQBR.MOEX` and
160 for `CNYRUB_TOM-CETS.MOEX`. For both underlyings the nearest expiry
contained 24 contracts. The filtered request, local selection and snapshot
replay yielded identical mappings. The two status batches returned all
50 requested instruments in order, including both underlyings.

For the same week, direct sandbox lookups of SBER, SBMX, SU26238RMFS4,
CNYRUB_TOM, GLDRUB_TOM, SRH7 and SR280CM7 resolved seven distinct schedule
codes. All seven sandbox calendars matched the production dates, phase
names and timestamps after offline replay. These are read-only observations.

## Native execution and MCP observations on 2026-12-30

Production market data returned trading statuses for SBER, SBMX and TPAY
on TQBR, SU26238RMFS4 on TQOB, SiH7 on SPBFUT, YD300CF9 on SPBOPT and
CNYRUB_TOM on CETS. SBMX on TQTF was unavailable. The SBER stream supplied
quotes, trades and a closed bar. These observations establish read access
only. A sandbox SBER preview included commission and rejected a budget below
the lot value.

The production account exceeded the test exposure limit. The overnight
check retained the outcome of an equity comparison without the numeric
opening equity. Two intraday observations yielded the same reference from
portfolio value and daily yield. The last traded candle marks reproduced
that reference, while regular session marks differed. The diagnostic
reference cannot restore an opening risk profile. No orders were submitted.

Native EventStore replay tests cover instrument publication and the resolved
fills of both netting and hedging strategies. MCP recovery uses private copies
and a halted risk engine. The option expiry reader requires an explicit
sandbox archive grant. It distinguishes a reported zero settlement from
missing evidence. Exercise and physical delivery use synthetic BacktestEngine
inputs. Production expiry, delivery and broker-side recovery still require
separate evidence for each account and instrument.

The exposure cap permits sales that reduce an existing long. A separate
read-only production reconciliation matched the broker reports for 20 trades
and identified seven holdings. Four of 13 retained opening orders had different
client request IDs on repeated broker reads. None of the four belonged to
a local submission. The startup identity check remains mandatory.
No production order was submitted during these checks.

On 31 December 2026 two independent read-only checks matched the 14 opening
fills and retained the same four request conflicts. Both reads left the 11
local orders and six local fills unchanged. Modified copies with a one-unit
quantity change or a one-nanoruble price or fee change failed the comparison.
A separate full discovery attempt stopped on bond accrual discrepancies.

For seven RUB issues the ISS settlement date was 4 January 2027. The
broker calendar for that date agreed with ISS. All 14 one-lot buy and sell
estimates from `GetOrderPrice` agreed with the undated broker reference and
the calendar for 5 January. This comparison does not establish a settlement
date for a new trade. Strict discovery still requires agreement on the ISS
date.

After the upstream merge, simulated LiveNode and BacktestEngine used the
same strategy on two consecutive T-Bank sandbox quotes for each issue below.
An isolated account started with 2,000 RUB per run. Each bought one security
on the second quote and charged a fixed simulated fee of 0.30 RUB. BacktestNode
read the saved ticks through Parquet both in one batch and one row per chunk.
Both modes matched the execution and published one available unit after
replayed settlement. The MCP worker separately submitted one simulated GTD
purchase per issue using fresh quotes.

| TQOB issue   | Clean fill (%) | Accrued RUB | Settled RUB balance |
| ------------ | -------------: | ----------: | ------------------: |
| SU26238RMFS4 |         49.908 |        6.42 |            1,494.20 |
| SU26243RMFS4 |         65.912 |        8.86 |            1,331.72 |
| SU26240RMFS0 |         55.850 |       27.80 |            1,413.40 |

These runs establish simulated entry and replay parity. Broker-side
settlement, real fees and production exits require independent evidence.

The same LiveNode to BacktestEngine and BacktestNode comparison covered
three TQCB issues. The first limit was 87.60. The ask moved from 87.55 to
87.56 before the simulated fill. Both replay paths used the later price.

| TQCB issue   | Clean fill (%) | Accrued RUB | Settled RUB balance |
| ------------ | -------------: | ----------: | ------------------: |
| RU000A10FA72 |          87.56 |        2.88 |            1,121.22 |
| RU000A1082Y8 |          95.28 |        6.85 |            1,040.05 |
| RU000A10C634 |          79.49 |        8.85 |            1,195.95 |

The directed paper worker obtained its clean limit requirements through
Portfolio, with no separate MCP valuation. It filled RU000A10FA72 and
RU000A1082Y8 on independent streams. A request on RU000A10C634 returned
`restricted` before submission. RU000A105RF6 produced no fresh opportunity
in its window. A separate depth read was 272 seconds old while status
permitted limit orders. RU000A10C3M0 required foreign principal terms.

In a separate replay, directed entry reserves matched all three TQOB runs
and the last two TQCB runs. After delivery, synthetic next-session bids
exercised the covered exit and returned each wallet to zero securities.
The synthetic exit prices provide no evidence about future returns.

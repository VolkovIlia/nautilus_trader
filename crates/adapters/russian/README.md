# Russian market integration (initial development)

See the [native integration audit](PARITY.md) for the current component
coverage, data configuration and production execution boundaries.
See the [operations guide](OPERATIONS.md) for installation, upgrades, recovery and rollback.

Native Rust, using Nautilus network transport and model types. No OsEngine runtime,
Python broker SDK, subprocess, or external trading engine is required.

| Capability                                 | Status                                                                                                                                                           |
| ------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| MOEX ISS board-specific intraday bars      | Native history and archived replay with explicit board and volume mapping                                                                                        |
| T-Bank reference catalog and intraday bars | REST capture, exact native grid audit and archived candle replay                                                                                                 |
| T-Bank market data                         | Native DataClient for quotes, depth snapshots and closed candles with explicit instrument mappings                                                               |
| Python bindings                            | Async history clients and native LiveNode data and sandbox execution factories                                                                                   |
| T-Bank account and order reconciliation    | Sandbox journal, retained fills and commissions, and native startup recovery for RUB shares and funds                                                            |
| T-Bank order execution                     | Sandbox routing in `LiveNode` for RUB shares and funds, and a dedicated account for each verified bond, currency pair, gold instrument, future or premium option |
| Direct MOEX FIX/FAST/TWIME                 | Requires a separate exchange UAT profile and protocol acceptance                                                                                                 |

Use explicit instrument IDs and dated instrument terms to construct BarMapping.
No assumption that MOEX ticker alone is unique. T-Bank volume is in lots and
must be converted to instrument units. ISS volume semantics depend on the market.
Prices are source quotation units; bonds and futures require instrument-specific
economic models, not naive equity cash arithmetic. This initial history API
supports minute/hour candles only, with UTC windows and receipt-time ts_init.
It does not establish point-in-time historical availability or replay completeness.

Sources:

- <https://developer.tbank.ru/invest/intro/developer/protocols/>
- <https://developer.tbank.ru/invest/services/quotes/marketdata>
- <https://docshub.moex.com/docs/protocols/ISS/developer_guide/getting_started>
- <https://www.moex.com/a2920>

Implementation is original, not a port of third-party C# source.

Register `MoexDataClientFactory` or `TBankDataClientFactory` from the Rust
`data` module or Python `nautilus_trader.adapters.russian` package.
Supply explicit mappings and UTC bounds for historical requests.
[MOEX ISS](PARITY.md#moex-iss-history-in-livenode) provides historical bars.
T-Bank also supports live market data. Execution requires a separate client.
See the [integration audit](PARITY.md) for outstanding acceptance work before
live trading.

The Python package also exposes asynchronous `MoexHistoryClient` and
`TBankHistoryClient` for direct access to native bars and portable archives.
Construction performs no network requests or order submissions.

## Feature flags

- `arrow` enables Arrow serialization of MOEX futures and option settlements.
- `extension-module` builds the Python extension.
- `high-precision` uses the high-precision model types by default.
- `production-node` enables the native production cycle example and PostgreSQL cache.
- `python` exposes the adapter bindings.

## T-Bank current market data

The native `market` module adds UID-checked REST L2 snapshots, optional two-sided QuoteTick, last exchange price, recent anonymous trades and trading status. A native DataClient book snapshot request returns a Nautilus OrderBook. No streaming completeness, continuous quote subscription or stable trade identity is claimed. Lot size and precision must come from authenticated current terms; the adapter rejects ambiguous mappings. The fork is independent of Everdeep and OsEngine at runtime.

## Explicit instrument authority

The `provider` module implements the UID/board/currency/lot/tick cross-check pattern of the original Russian adapter work using native `TermsBook`. Current broker metadata is never substituted for historical publications. Shares, funds, currency, bonds and futures are supported at the metadata validation boundary; options, complete native instrument construction and live admission remain separate work. No Everdeep runtime or Python broker SDK is required.

## Native gRPC book session

`grpc::BookStream` uses tonic HTTP/2/TLS and an explicitly chosen endpoint. Its reduced protobuf schema is pinned to RussianInvestments/investAPI commit `3eaf23a25f598fe483c913184acdbd9132bc68d2`. Only exchange order-book server-side streams with fixed depth 1/10/20/30/40/50 are admitted. A matching successful acknowledgement, UID, source, depth, consistency flag and monotonic event time are required. Loss or malformed data invalidates the session. No automatic reconnect, trade/candle stream, DataClient subscription wiring, raw-frame retention, or authenticated endpoint smoke is claimed. No Python SDK or Everdeep dependency.

## DataClient live snapshots

The T-Bank factory supports native `SubscribeQuotes`, `SubscribeBookDepth` and `SubscribeBookDeltas` on independent fixed-depth streams. [Managed L2 books](PARITY.md#managed-l2-books) receive complete snapshot batches. Each new session waits for an exact acknowledgement and a consistent full book. Up to three consecutive reconnects use exponential delays. An advancing usable book after the first usable snapshot restores the retry budget. Unsubscribing stops further publication. Previously queued events may still arrive. Reconnection cannot reconstruct changes between snapshots, and cached quotes may be stale. Strategies must enforce freshness.

Rust clients can wrap the data configuration in `TBankMonitoredDataConfig`
and retain a clone of `BookDiagnostics` to call `snapshot()`. Python clients
can read `book_stream_status_json()` on the same `TBankDataClientConfig` used
to build the node. Use one configuration per node. The counters cover
`SubscribeBookDepth` only. Received frame and image counts precede validation.
The acknowledgement count requires the expected exchange, UID and depth.
A paused session can retain previous acknowledgements while
`waiting_for_exchange` is true. These diagnostics do not establish permission
to trade or continuous book coverage.

## Exchange candle and trade streams

Native fixed gRPC streams require exchange-only source and matching ACK. Closed candle timestamps represent the interval end. Anonymous trades preserve multiplicity without fabricating stable venue IDs. Failure invalidates the session; reconnection cannot prove continuity.

The native DataClient routes closed candles and public trades through a shared
bounded stream budget. Use `subscribe_bars` or `subscribe_trades` on a strategy.
Trade ticks preserve lot conversion and exchange timestamps. Their `TBM-`
identifiers are scoped to observations in one subscription. Interrupted
trade streams require explicit history repair and resubscription.

Closed candles support a bounded `start_ns` resume point and reconnect
with historical overlap verification. Recovered bars enter `on_bar` in
close-time order before the pending live bar. Strategies should account
for delayed bars when making time-sensitive decisions. If coverage cannot
be established, repair history and explicitly release the failed feed
before subscribing again.

The [integration audit](PARITY.md) describes the separate snapshot recovery
policy for `subscribe_instrument_status`.

## Order preparation and broker observations

The native orders module validates explicit account, idempotency UUID, current instrument terms, broker permissions, integral lots, price grid and exact protobuf nanounits. Market instructions are initially restricted to shares/funds, limit DAY/IOC/FOK are explicit, and margin consent is disabled. PostOrder/GetOrderState normalization retains actual stage IDs, reported money and cumulative status without manufacturing fills from average prices or estimated fees. This boundary performs no network I/O or execution admission.

## Durable sandbox execution boundary

`SandboxOrderClient` exposes explicit sandbox-only submit, cancel, and GetOrderState recovery. It persists a single-owner account-bound intent before mutating RPCs, never retries a submission automatically, and refuses a malformed journal tail. Cancel acknowledgement is not a cancellation event. Actual broker observations retain cumulative lots and stage identities; no fills are synthesized. Storage is a trusted local file, not a distributed ledger. No production mutation, automatic account/risk admission, standard ExecutionClient integration, commission allocation, or authenticated sandbox run is claimed.

## Account observations

Sandbox access, Positions and Portfolio are now collected as scoped, timestamped read-only evidence. Explicit UID/family checks, portfolio/Positions agreement, bounded observation windows, two-read convergence and exact native position comparison are available. Reported currency quantities, money, blocked money and portfolio valuation remain distinct. No cash-total/free/locked equation, unknown acquisition history, option holdings, private-stream readiness or automatic account adoption is inferred.

## Native reconciliation reports

The reports module constructs native OrderStatusReport only with broker order date evidence. It matches terminal spot order stages against executed operation trade IDs, native units, prices, dates, and actual aggregate commissions. Deterministic largest-remainder allocation preserves the exact signed total; the result is explicitly allocated actual cost, not a per-trade broker fee. Unknown timestamps, incomplete stages, unsupported families, sandbox quantity dialect mismatches, or unrepresentable native money fail closed. These reports are not yet published through the standard ExecutionClient; the supplied operation must come from an authenticated account read. No synthetic fills or production orders are enabled.

### Authenticated sandbox cost collection

Terminal spot fill recovery now reads bounded GetSandboxOperationsByCursor pages, checks scope and cursor/operation identity, and requires a unique complete matching operation before constructing native reports. The operation aggregate must agree with the order observation. Partial or ambiguous history is rejected. No production submission or automatic report publication is enabled.

### Native read-only ExecutionClient

`TBankReconciliationFactory` registers `TBANK_SANDBOX_RECONCILE` for a preexisting sandbox journal. It exposes targeted order/fill reports and active-order inventory only after matching two active-order reads and all retained requests. The standard ExecutionClient is intentionally read-only: mutations, account-state adoption, mass status and incomplete bulk history fail explicitly. Authoritative fills and retention of unresolved submissions are required. It is not a runnable TradingNode execution venue until complete account/recovery and durable event application are integrated.

### Private execution observations

The sandbox-only TradesStream uses the pinned OrdersStreamService protobuf subset, requires successful account-scoped acknowledgement, validates heartbeat identity and real trade timestamps, and retains native-unit quantities and exact quotation nanounits. No automatic reconnect or synthetic fee/status is supplied. The session is not proof of recovery or trading readiness.

Private trade batches are now persisted in the sandbox order journal before release to a consumer. Repeated genuine trade IDs retain one immutable fact; changes in quantity, quotation, order identity or timestamp fail closed. Unmapped orders remain evidence, not adopted orders. This retains normalized observations, not original protobuf bytes. Journal format v2 intentionally refuses v1 files; no automatic migration is provided. Private facts are not yet applied to positions or used to authorize trading.

When retained private trades are present, terminal spot recovery now checks their complete identity set, native units, prices and timestamps against unary order stages before operation/commission matching. Incomplete private capture is a reconciliation error. Orders predating private capture still use the independent unary-stage/operations proof. No fill is published automatically.

### Private order states

The pinned OrderStateStream subset now captures account-scoped cumulative order state, native trade facts and separate creation/completion/receipt clocks. Journal v2 accepts an additive PrivateState record; no automatic order adoption or event publication occurs. Conflicting terminal states, immutable intent mismatches and changed genuine trade facts fail closed. Unknown orders remain evidence. Live endpoint behavior is not verified.

### Native query dispatch

The read-only ExecutionClient now accepts scoped QueryOrder commands, collects a single recovered order observation and its matched terminal fill costs in an owned, bounded task, and sends a combined OrderWithFills report to the native execution event channel. Partial executions without terminal actual cost coverage are withheld. The journal persists order observations before dispatch. Delivery is not a durable execution-engine acknowledgement; repeated queries may return the same genuine Trade IDs. No submit/cancel command routing, account adoption, or live trading readiness is enabled.

Matched terminal execution costs are now retained in journal v2 before any native report dispatch. Repeated equal evidence is idempotent; changed fees or operation identity are refused until an explicit correction path exists. This retains normalized costs, not original operation response bytes, and does not acknowledge application by the engine.

### Native command translation and atomic financial batches

`PreparedOrder::from_command` validates the standard SubmitOrder identity and rejects unrepresentable execution flags rather than silently changing semantics. The financial projection now accepts bounded atomic event batches, also exposed to research Python. This is a clone-based correctness baseline, not a benchmarked hot path or integrated engine transaction. No live submission is enabled by these changes.

### Exact retained spot replay

A research-only bridge can replay a journal's immutable matched terminal spot executions into the native financial projection using dated terms, explicit position ownership and stable event identities. The whole order batch is atomic and identical retries return the original receipts. This is not automatic live application, risk authorization, or chronological multi-order recovery; the caller must authenticate the retained source and supply original clocks/revisions. Derivatives and position flips need explicit lifecycle plans.

### Bounded cash sandbox command admission

`submit_cash_command` is an explicit standalone path from a standard Nautilus SubmitOrder to a sandbox order RPC. It refreshes broker instrument metadata, requires full account access, no active or unresolved orders, RUB share/fund terms, and broker own-funds or own-position GetSandboxMaxLots limits. Margin capacity never substitutes for cash capacity. The final broker request disables margin consent. This is not an atomic risk reservation, nor is it registered as a trading ExecutionClient. External account actors remain a race; dedicated isolated sandbox use and authenticated integration tests are required.

### Retained MOEX ISS history

`MoexIssClient::history` retains the original response bytes, SHA-256, exact request URL, offset and receipt clock for each page including the terminal empty response. `IssHistory::replay` re-decodes all evidence and compares native bars before returning observed clocks or an explicitly assumed replay delay. Source integrity is not external authentication; historical terms, session completeness and data licensing remain separate. Rust and Python provide bounded [portable archives and historical LiveNode requests](PARITY.md#moex-iss-history-in-livenode).

### Experimental native sandbox command routing

Separate `TBANK_SANDBOX_EXECUTION` factory admits native SubmitOrder/CancelOrder commands for an explicitly initialized native account, with sourced terms, exact cached order identity, broker own-lot limits, two-read position convergence, and no unresolved prior costs or active orders at new admission. Submitted is dispatched only after durable journal admission and before the RPC; ambiguous post-admission failures never synthesize rejection. Cancellation is recovered by the original request, not assumed final from an ACK. This remains experimental: no account bootstrap, mass reconciliation, durable engine application receipt, private-stream lifecycle integration or authenticated sandbox test yet. The default reconciliation factory is read-only; no production RPC is exposed.

### Owned private observation lifecycle

The experimental sandbox factory opens and acknowledges both private streams before accepting new submissions. A separate owned supervisor persists trade/state observations, cancels both readers on either failure, and clears a generation-scoped health flag on task drop. New submissions require that flag before and after admission and at the durable-intent callback. Reader persistence waits are bounded; contention with long command RPCs can invalidate the generation. No blind reconnect, gap repair, atomic external account reservation or engine receipt is implied. Queries and cancellation remain available after stream loss while the explicit connection is retained. Account bootstrap remains intentionally blocked pending a sourced cash-balance interpretation.

### Narrow empty-account bootstrap

When the experimental sandbox client has no cached account, it can dispatch a native Cash AccountState from two matching full Positions/Portfolio and WithdrawLimits reads, with explicit RUB cash, zero monetary/guarantee blocks, no nonzero securities, empty ordinary/active-stop inventories before and after, and an empty journal. No existing account is overwritten, no position basis is invented. Native account dispatch is not an engine acknowledgement; submission still requires the account in cache. This is an unencumbered-account policy, not a general balance equation. Position/portfolio private-stream coverage and durable source retention remain missing; equal reads do not prove an atomic cut. The path is sandbox-only and has not been tested against a real broker.

### Native cache recovery fence

Before new sandbox admission, every retained order must have a matching terminal native cached order and exact genuine fill events (trade IDs, amounts, prices, actual allocated commissions and event times). Missing events, duplicated fills, void corrections and unresolved private order/trade inventory block admission. This check is repeated under the journal lock after capturing the native snapshots on the core thread. It observes cached application, not a durable engine receipt or a complete financial-history proof. Imported positions and historical cache reconstruction remain unsupported; position quantities are separately compared with fresh broker inventory.

### Private financial stream decoding

PositionsStream and PortfolioStream now have separate pinned protobuf response types and account-scoped ACK/heartbeat validation. Initial cash and holdings, incremental available/blocked wallet observations, derivative holdings and portfolio quantity/valuation rows remain distinct normalized payloads. Missing monetary fields and mismatched accounts fail closed. This is a read-only decoder; the new streams are not yet automatically supervised or used to authorize cash adoption. Original protobuf bytes and nonessential valuation fields are not retained.

The experimental supervisor now owns all four acknowledged private streams and persists normalized financial observations in additive journal v2 records. New submissions additionally require a retained initial Positions snapshot and a Portfolio observation from the current session pair. Session family, chronology and initial-before-update are checked during replay. This is membership/observation evidence only; no full wallet convergence, freshness proof, automatic balance update or position adoption is inferred. A real sandbox may omit initial account echo or ACK fields; such ambiguity is currently refused. All four readers fail closed together.

### Unencumbered cash admission convergence

New native sandbox submissions require exact agreement between materialized current-session Positions rows, the independent Portfolio observation, two REST Positions/Portfolio and WithdrawLimits cuts, and the cached native RUB cash balance/positions. Incremental updates preserve omitted rows; blocked or unsupported holdings and active stop orders are refused. Pending private observations block admission while waiting for persistence. This is deliberately conservative: decoded messages may still be in flight, no atomic broker snapshot or durable engine application receipt is proven, and account cash changes are not automatically adopted. No production trading support is enabled.

### Explicit native cash refresh

The sandbox ExecutionClient now handles scoped QueryAccount commands. It requires a reported-only RUB cash account, an idle command lane, current private financial observations, exact cached application of every retained terminal execution, matching native positions, and repeated unencumbered REST/withdrawal inventory. Only a changed authoritative balance is dispatched as a reported AccountState. A locally calculated account is refused rather than silently switching cash authority. This is an explicit refresh, not automatic post-fill cash synchronization or a durable application acknowledgement; snapshots can still race an external account actor. Active orders, incomplete recovery, encumbrances and unsupported currencies remain fail-closed.

### Automatic recovery of known native orders

The experimental sandbox factory installs a 15-second owner-clock timer. It captures existing native account/order/position snapshots on the core thread, runs at most one read-only recovery worker at a time, and queries the original retained request UUID. Existing fill events must be an exact prefix/subset of genuine cost-matched reports; conflicting or closed local orders are refused. After every retained terminal execution is observed in the native cache, it refreshes the reported cash balance and waits for that balance to be visible in cache before skipping future refreshes for the same request inventory. The timer and tasks are generation-owned; no order submission or cancellation is retried automatically. This is bounded to 128 retained orders, requires existing cache identities and all four streams, and is not complete startup mass reconciliation, position reconstruction, or a durable engine receipt. Nonterminal fills without actual costs wait for terminal reconciliation. Production is not enabled.

### Native dated cash simulation

The native BacktestEngine now supports explicit scheduled module deadlines even between market-data rows. `DatedCashModule`, available through [Rust and Python venue configuration](PARITY.md#external-transfers-and-separate-tax-payments), books sourced RUB taxes and external transfers into the simulated cash account, checks publication availability and native precision, and advances its cursor only after the exchange acknowledges the single adjustment. Deadlines before the run must be reflected in opening cash; missed deadlines and ambiguous acknowledgements fail closed. Each timestamp permits one adjustment per module. This is a native cash-leg integration, not a full Russian settlement model: coupon/dividend title, bond basis, derivatives clearing, risk and dynamic strategy-dependent tax assessment still require separate integration. Source digests identify caller-supplied inputs and do not authenticate them.

### Native settled-title dividends

`DatedDividendModule` uses the existing exact financial claim ledger and native scheduled simulation module path. At the later of the ex and record timestamps it reconstructs title movements from retained native equity fills, reconciles their signed net quantity with native positions, and resolves each execution using an explicit settlement window. Entitled shares are those traded strictly before ex and settled by record. Payment uses the detached claim even after a subsequent sale; cash application commits the staged claim only after one exchange acknowledgement. Supports long-only RUB equity dividends with [optional claim-level withholding](PARITY.md#cash-dividends-on-the-standard-simulated-exchange), caller-supplied publication/terms and settlement intervals, initially flat inventory and complete retained order history. No automatic withholding, short dividend liability, bond coupon basis, source authentication, or reconstruction of purged histories is implied. Simultaneous boundaries in one module are staged in deterministic claim order and committed together; all payments at a timestamp are combined into one exact native cash adjustment. A failed claim, unrepresentable cash amount or failed acknowledgement cannot advance the claim ledger. Configure one module per account to avoid duplicated rights. Tests share the moex_cash_schedule CI filter.

### Point-in-time bond quotation bridge

`PublishedBondQuote` resolves the explicit settlement-time nominal using only terms published by trade time, binds independently sourced accrued interest to the quotation, and returns exact clean/ACI/dirty consideration for native units or lots. `dirty_unit_price` rejects rounding at the requested native price precision. This is a financial-model boundary, not a native Bond instrument or matching-engine integration. The caller supplies the settlement clock and authenticates the quote/ACI evidence. Negative ACI, unknown terms, stale term IDs and nonrepresentable prices fail closed. No automatic coupon, amortization cash payment, or redemption of a native position is implied.

## Native bond positions and strategy exits

Use the [integration audit](PARITY.md) for current [mixed replay](PARITY.md#mixed-financial-schedules),
[dedicated simulated accounts](PARITY.md#independent-lists-on-a-dedicated-simulated-bond-account)
and [broker-reported orders](PARITY.md#broker-reported-bond-orders).
In mixed replay and the isolated bond simulation, use
`Portfolio.dated_positions(strategy_id)` to check strategy exposure and
`Portfolio.closable_bond_positions(instrument_id, account_id, strategy_id)`
to select a settled position for a covered sale. The generic cache can
have no open positions while the strategy still holds bonds.

## Financial integration development history

The following milestones up to "Native T-Bank clients in Python" describe
successive implementation stages. Earlier limitations on Python bindings,
order admission and portfolio support reflect the code at each stage.
Use the current audit above when configuring strategies.

### Checked native bond definition

The model exports `instruments::Bond` as a distinct checked Rust definition with `InstrumentClass::Bond`, explicit activation/maturity, identity, lot and quoted tick. Its consideration method checks both trade and settlement terms, allows outstanding nominal revisions, and refuses changes to currency, lot or tick without a new definition. `VerifiedInstrument::bond_definition` revalidates retained T-Bank nominal/identity evidence before construction; activation and maturity still require an independent source. Current observations cannot be used for earlier trades. Same-currency, integral bonds only; settlement at or after maturity is refused pending a redemption lifecycle. Use `InstrumentAny::Bond` for native matching and portfolio accounting. The broker-reported route below requires independently confirmed operations for cash postings.

### Settled bond fill and valuation boundary

`FinancialAction::SettledBondFill` retains the published clean quotation, accrued-interest evidence and trade/settlement clocks in the replayable financial event. It posts exact dirty cash and signed commission at settlement, maintains separate clean and accrued acquisition basis, rejects short positions, duplicate trades, changed settlement terms and unapplied coupon/principal transitions. `Bond::settled_fill_action` validates instrument identity and lifecycle before creating the event; `Bond::unrealized` marks a settled long position without changing cash. The existing financial projection is reused. This is not a pending settlement ledger or a matching-engine execution path: unsettled cash reservations, native position lifecycle, order routing, automatic coupon/principal schedules and Portfolio integration still require implementation. The projection alone does not enforce order admission or cash sufficiency.

### Deferred bond settlement reservations

`ReserveBondFill` retains a confirmed deferred execution in the same replayable financial projection, reserves exact dirty buy consideration and nonnegative commissions, and does not yet post cash or title. Sells reserve settled title and their commission without counting future proceeds as available. `SettledBondFill` matches the retained execution exactly and releases its reservation only after the staged financial transition succeeds. Other cash and position mutations cannot consume the retained reserve; outstanding deferred premium collateral is counted in the same currency. Archive replay restores the pending inventory and reservations. One pending execution per financial position cycle is supported; missed deadlines, changes to pending title, and coupon cutoffs for pending instruments fail closed. The previous direct settled-fill path remains available for explicit historical imports. This is calculated-account research functionality, not a broker reservation or order-admission mechanism; automatic exchange scheduling, native matching integration, partial settlement and settlement cancellation/correction remain unsupported.

### Native simulation-clock bond replay

`DatedBondSettlementModule` is installed via `SimulationModuleHandle::new` and declares all supplied confirmed execution trade/settlement deadlines using the existing BacktestEngine scheduler. Each timestamp is staged in the financial projection; settlements precede new reserves, ties are ordered by execution identity, and one exact net RUB cash adjustment is acknowledged before committing state. Zero cash changes use an empty acknowledged batch. The module checks native wallet equality and refuses native orders/positions on its dedicated account; it is a historical execution replay adapter, not a strategy-generated bond matching path. Bond title and reserves remain in the financial projection, not the native Portfolio or native free/locked balance. Use an isolated account with no other cash modules or execution, a run window covering the supplied boundaries, and independently authenticated execution evidence. No synthetic orders, coupon/principal schedules, partial settlement, or production execution are enabled. Tests use the existing moex_cash_schedule filter.

### Bond replay coupon and principal lifecycle

`DatedBondSettlementModule::with_lifecycle` adds coupon detachment/payment and sourced principal cash per position to the same scheduled financial projection. At a shared deadline, existing settlements precede coupon detachment, coupon payments, principal changes, and new execution reserves. All boundaries stage one exact net RUB wallet adjustment and commit after acknowledgement. Coupon title rows must match the complete eligible confirmed execution history by trade identity, quantity and settlement clock; the supplied acquisition basis must reconcile with the full settled position. Only coincident ex/record cutoffs, known gross coupons, full accrued-basis transfer and no outstanding execution crossing the cutoff are supported. Principal schedules require explicit superseding terms, a declining same-currency nominal and a complete payment inventory for open position cycles; no nominal-derived payment is invented. Same-instrument simultaneous principal reduction and coupon detachment are refused. Final redemption extinguishes the financial position only when no accrued basis remains. This remains an isolated historical execution replay module, not native strategy matching, portfolio or tax accounting. Added regression vectors for a complete coupon/amortization/redemption lifecycle and failure on incomplete title/payment inventory; CI execution remains to be verified.

### Bond order economics and core admission fences

`Bond::order_economics` derives exact dirty consideration, required cash and settled-title quantity for whole board-lot orders at an explicitly supplied candidate execution price and settlement clock. A nonnegative fee bound is required; anticipated sale proceeds cannot fund orders. `BondOrderEconomics::check_available` checks supplied free cash/title, but is not an atomic reservation or a RiskEngine admission. Generic notional and quantity conversion, cash-account fill/reservation, standard risk order checks, matching validation and native Position construction reject the bond class until dated settlement is integrated. The exchange also rejects unsupported replay updates before touching the cache. This is a preparatory contract and fail-closed boundary: `Bond` is not yet an `InstrumentAny` variant, native strategy bond orders are not enabled, and Portfolio integration remains unfinished. Regression vectors cover percent-as-money refusal and exact cash/title requirements. No production execution is enabled.

### Experimental InstrumentAny integration branch

The `feat/native-bond-instrument-any` branch adds a checked serde roundtrip for Bond, implements the Rust Instrument trait with AssetClass::Debt, appends Bond to InstrumentAny, and introduces Cache::add_bond_definition for explicit point-in-time terms revalidation. Maturity remains outside the generic derivative expiration handler. Native in-memory metadata transport is the target; persistent database writes and Python conversion are explicitly refused until implemented. Generic order risk, matching and position accounting remain blocked. Other exhaustive matches across workspace features require compilation review. This branch is intentionally not merged until these checks pass.

### Bond metadata compatibility (PR #2)

The experimental branch now includes the native Python `Bond` class (checked `from_json` with a terms book, structural `to_json`, metadata getters and bidirectional InstrumentAny conversion) and a lossless versioned Arrow codec. The Parquet catalog recognizes the `bond` prefix and the codec checks duplicate identity and timestamp columns against the serialized definition. Restoring metadata does not authenticate economic publications; callers must revalidate against the dated book. Display-only Arrow output identifies the Bond class. PostgreSQL writes remain explicitly unsupported, as do persistent native cache writes; matching and order admission remain blocked. The fork CI configuration now includes the integration branch and PRs to feat/native-moex-tbank, and runs bond model, cache and Arrow tests plus persistence/infrastructure compilation. Workspace checks have not yet passed; this PR remains draft.

### Bond order collateral and execution conversion (PR #2)

The existing FinancialProjection accepts ReserveBondOrder, CancelBondOrder and ExecuteReservedBondOrder events. A full-fill limit order reserves exact dirty buy cash plus fee bound, or settled sell title plus fee bound, without changing positions or the settled wallet. One reservation or pending execution per position cycle is supported; order IDs cannot be reused after cancellation or execution. The execution must obey the clean limit, fee ceiling, reserved cash, instrument and preselected settlement terms/date; on acceptance the order reserve becomes the existing pending T+N execution atomically. Other financial writers cannot consume retained cash or title; coupon/principal transitions require cancellation of open orders for that instrument. Replay retains the original order events. This is a narrow full-fill limit-order financial contract, not yet connected to native SubmitOrder/CancelOrder routing, MatchingEngine, native account locks or Portfolio. No partial fills, modify/replace in place, market orders, automatic expiration or production execution are enabled. Tests cover reserve, overspend, cancellation, identity reuse, price violation, execution and final settlement.

### Native bond command translation (PR #2)

`nautilus_common::messages::execution::bond::BondCommandLane` translates standard SubmitOrder and CancelOrder into scoped financial events with explicit trader, strategy, client, instrument and position identities, publication and revision clocks. It accepts only full-fill GTD limit semantics within a supplied settlement window, with explicit price/ACI/fee evidence and position cycle. It rejects unsupported order flags, identity mismatches and broker cancellation IDs. `ReserveBondOrder` now optionally retains expiry (omitted for legacy records); execution at or after expiry is refused, and an outstanding expired order must be canceled at its deadline before advancing the financial event clock. The caller owns scheduling and authenticated command admission. This is a native command preparation boundary, not yet automatic RiskEngine, MatchingEngine, ExecutionClient or Portfolio routing. No partial fills or automatic expiration scheduling is claimed.

### Dynamic financial bond deadlines (PR #2)

FinancialProjection::next_bond_deadline exposes the earliest retained order expiry or confirmed-fill settlement. advance_bond_deadline accepts only that exact timestamp, orders expiries before settlements and applies the entire batch transactionally using retained event source digests and deterministic event identities. Replay restores the same events and results. The external simulation owner must invoke these methods and re-query the deadline after commands; automatic registration with BacktestEngine's clock, native order events and account-lock reconciliation remain unfinished. Portfolio generic margin updates explicitly reject Bond instead of incorrectly interpreting percent prices. The separate Lighter fuzz lockfile was synchronized with the workspace-pinned blake3 dependencies after a locked metadata audit failure; CI verification remains required.

### Dynamic BacktestEngine clock integration (PR #2)

SimulationModule::next_dynamic_deadline now participates in the native BacktestEngine clock. The engine reconciles one runtime wakeup per venue at run start and after every finalized timestamp, cancels stale alerts in both clock and accumulator, and rejects past or unconsumed deadlines. DynamicBondSettlementModule accepts prepared cash-neutral reserve/cancel/confirmed-execution events on the supplied engine clock, stages all due financial deadlines and commits the projection only after the native wallet adjustment is acknowledged. It requires an isolated calculated RUB account without native orders/positions or other cash writers. Commands at a due boundary are refused until it is processed. Native order routing, matching and order/position notifications remain unsupported; an external caller authenticates and supplies executions. Added an engine regression for two dynamically rearmed deadlines (expiry and settlement) without market data, including reset and repeat. The new path does not replace the historical coupon/principal replay module. Verification is pending.

### Native book matching preflight (PR #2)

The execution crate exposes `matching_engine::bond::preview_limit_execution`, using the native `OrderBook::simulate_fills` ladder and an existing `ReservedBondOrder`. It verifies depth identity and freshness, requires full single-price liquidity, validates the execution quote, dated settlement/fee limits and collateral, and returns a read-only observation with book sequence/update count. `OrderMatchingEngine::preview_bond_limit_execution` exposes the same check for a compatible open engine without liquidity-consumption tracking. It does not consume liquidity, admit orders, synthesize fills or emit order/position events; actual atomic matching/financial settlement ownership remains unfinished and the generic bond trading fence remains enabled. Regression tests exercise insufficient and multi-price liquidity, matching quote, stale depth and expiration. No independent matcher is introduced.

### Atomic simulated L3 bond execution (PR #2)

`matching_engine::bond::execute_reserved_limit` consumes exact FIFO depth from an exclusively owned simulated L3 order book and converts a reserved full-fill single-price order into the existing pending financial execution. Book mutations are staged; rejected financial events leave depth untouched. Source sequence and timestamp are preserved; the native update counter advances. Retry of an already executed order cannot consume more depth. `DynamicBondSettlementModule::execute_from_book` connects this operation to the existing simulation-clock settlement path. This API requires a caller-owned simulation book, not the authoritative feed book; replay update ownership and native MatchingEngine command/event routing are not integrated. L2 consumption, multi-price or partial fills, native account locks and Portfolio remain unsupported. Regression coverage extends the native matching preview fixture to test rollback, FIFO reduction, retry and final cash settlement.

### Simulated RUB bond execution with live publications

In Rust, load the selected ISS-backed bonds together through
`TBankInstrumentProvider`. Call `provider.universe().sandbox_bond_routes`
with their IDs, simulated account, calculated projection, command lane,
fixed commission per completed order in RUB nanounits and freshness limit.
Pass the routes to `SandboxExecutionClientFactory::with_bond_routes`.
Use the same universe for data refreshes. The routes share one dated terms
book and one wallet. They cannot submit broker orders.

Admission reserves the full GTD limit amount including accrued interest
and the configured fee for purchases. Sales require settled title.
A stale publication blocks admission and leaves resting orders waiting
for fresh evidence. Cancellation does not require a current publication.
Changed terms, settlement date or accrued interest during matching stop
the simulated session. Fills use the executable L1 price and charge the
fixed fee once. This fee models the simulation only.

### Native bond order notifications (PR #2)

`DynamicBondSettlementModule::order_notifications_since` reconstructs native OrderAccepted, OrderCanceled, OrderExpired and OrderFilled observations from committed financial events for BondCommandLane reservations. It retains revision/event provenance, deterministic IDs, scoped account/strategy/order/position identity and the explicit clean-price/dirty-cash quote on fills. The generic execution bus is intentionally not called: it would duplicate trade-time cash/position effects and misinterpret percent prices. The typed notification is an observation, not an ordinary accounting fill. Liquidity side is unknown unless separately sourced; no maker/taker status is invented. Historical raw-key imports do not produce native notifications. Cursor export is replay-based (sorts all retained receipts), not a durable delivery queue. Native strategy dispatch and Portfolio accounting remain unfinished.

### Exact bond portfolio snapshot (PR #2)

Portfolio::bond_account_snapshot reconciles an isolated native RUB cash wallet with the existing calculated FinancialProjection, then values settled title, pending trade exposures and settlement cash obligations, detached coupon receivables and exact realized/unrealized results. Open-order reserves reduce available cash but do not change equity. Marks must be supplied, visible at the valuation clock, same-day, and within an explicit freshness bound. Mixed books, unknown claims and unresolved deadlines fail closed. Generic ExecutionEngine order-event accounting refuses cached Bond instruments. This is a read-only portfolio method, not yet integrated with generic Portfolio equity curves, position caches or strategy event routing.

The dynamic bond module now exposes `portfolio_snapshot`, invoking the native Portfolio read API only after wallet acknowledgement. The existing no-data engine integration test additionally checks exact equity after settlement. Generic Portfolio order-event handlers and ExecutionEngine application refuse cached Bond instruments to prevent duplicate accounting. Regression coverage tests equity continuity from trade to settlement and rejects stale or missing marks; CI includes the dedicated portfolio test. The generic equity curve and standard position/account-lock APIs still do not represent bond exposure.

### Explicit native equity sampling for isolated bond accounts (PR #2)

Register the bond account with Portfolio::register_bond_snapshot_account before generic sampling, then call DynamicBondSettlementModule::record_portfolio_snapshot with explicit visible marks at opening revision zero, subsequent sample times, and the final clock. Native PortfolioSnapshot history and standard daily-return statistics consume these samples; checked analysis substitutes ending economic equity for settled cash only in the isolated account's analyzer. Missing final/opening valuations, mixed accounts, duplicate/backward sample clocks, and unsupported money precision are rejected. Generic cash-only snapshot timers are suppressed for registered accounts. Account registration survives reset; samples do not. This opt-in path does not yet auto-fetch marks, auto-sample on strategy/clock events, count native bond trades in generic trade statistics, or support mixed portfolios. The caller must supply all sampling times and ensure no external cash flows contaminate returns.

### Automatic bond equity sampling (PR #2)

`DynamicBondSettlementModule::with_equity_sampling` opts a fresh non-streaming backtest into native opening, UTC daily and final equity samples. Configure authenticated point-in-time BondMark observations and an explicit freshness bound before the run. The engine registers the isolated account before account initialization, samples opening before strategy startup and samples after financial acknowledgement at every scheduled valuation boundary, including dates without ticks. Latest visible marks are selected by instrument and timestamp, never using a future price; missing/stale marks and missed sample deadlines fail closed. Sampling timers have a bounded budget. Commands after a completed sample at the same timestamp are refused (opening excepted), and reset clears the sample cursor. Marks are supplied by the caller, not automatically fetched from MOEX; streaming, mixed accounts, dynamic mark ingestion and native strategy order routing remain unfinished.

### Typed bond command gateway with native risk admission (PR #2)

The dynamic bond module exposes `submit_native_order`, `cancel_native_order`, and `match_native_order` for standard SubmitOrder/CancelOrder and typed execution identities. The module derives clock, journal sequence and revision, stages the financial transition and its native notification, then admits submissions through RiskEngine's active trading state, configured monetary notional limit, submission-rate budget and reconciled non-borrowing cash wallet. Matching stages L3 depth and financial state together; cancellations verify optional venue-order identity. Notifications are returned only after commit and still must not enter the generic immediate-fill accounting bus. Generic RiskEngine submissions and lists reject cached Bond instruments even in bypass mode; ExecutionEngine permits denial/rejection events so unsupported orders can terminate. This explicit gateway is usable from a backtest callback but is not yet automatically wired to Strategy.submit_order or the generic queued execution client. The caller supplies lane identity, sourced quote/fee and depth; no production trading is enabled.

### Opt-in strategy command routing (PR #2)

BacktestEngine::register_bond_strategy_route installs a scoped RiskEngine submit route and ExecutionEngine cancel route for a checked cached Bond and attached dynamic module. A trusted BondStrategyEvidence source supplies dated quote/fee and cancellation evidence. The standard Rust Strategy submit/cancel commands can use the existing queued endpoints; the ledger stages financial transitions, mirrors only order state in the in-memory cache, and publishes native strategy notifications after commit. Expiry is owned by the dated ledger rather than generic strategy timers. No generic positions or cash locks are created. Generic order lists, modify and algorithm/emulator submissions remain unsupported. Explicit typed L3 execution is still required; automatic matching from replay market data, mixed portfolios, persistent cache and Python end-to-end routing are not enabled. Verification remains pending.

### Versioned futures run reports (PR #2)

For a Rust-configured dated futures simulation, call `BacktestEngine::futures_run_reports()` for typed reports or `BacktestEngine::futures_run_reports_json()` for the versioned JSON envelope `nautilus-futures-run-report/v1`. The latter is also exposed on the PyO3 backtest engine as `futures_run_reports_json()`. Parse it with `json.loads`; parse monetary nanos with `int` and quantities with `decimal.Decimal`, not binary floating point. Timestamps, financial revisions and exact monetary values are encoded as strings. Each account reports margin-call history, signed residual exposures, liquidation outcome, cash debt, optional independently marked valuation and absolute sampled drawdown. A terminal negative-cash outcome retains its unacknowledged revision separately from the native wallet; inspect the report after the run error and before reset. A missing valuation is null with a diagnostic, not a zero or cash-only estimate. Drawdown covers observed samples only; neither nominal exposure nor cash debt alone is a market-valued liability estimate.

The JSON endpoint does not change the generic BacktestResult schema. It does not configure dated futures simulation modules from Python; native module registration and market/fee evidence remain Rust-side. CI checks the backtest Python feature and tests the wire format on the native engine, including a failed run. No live execution is enabled.

### Historical futures replay configuration from Python (PR #2)

A fresh native PyO3 BacktestEngine can now configure an isolated venue from a JSON document without writing a Rust module:

```python
import json
from pathlib import Path

config = json.loads(Path("historical-futures.json").read_text())
engine.add_historical_futures_replay_json(json.dumps(config, allow_nan=False))
try:
    engine.run(start=start_ns, end=end_ns)
finally:
    report = json.loads(engine.futures_run_reports_json())
```

The versioned configuration requires `schema: "nautilus-historical-futures-replay/v1"`, `venue`, `dataset`, `opening_cash_nanos` (an integer string), `terms` (native DatedTerms records), `fills` (ScheduledFuturesFill records with explicit signed quantity, price, fee and source digest) and `sessions` (FuturesClearingSession records). Optional `order_actions`, `fill_orders`, `liquidation_fills` and `cancel_on_margin_call` configure the existing reservation/forced reduction path. Optional `equity_sampling` contains `marks` and `max_age_ns`. Use integer nanoseconds for clocks and Python integers for native ExactMoney.amount_nanos; use decimal strings rather than floats for prices and quantities. The order action variants use the native externally tagged serde format, e.g. `{"Cancel":{"id":"order-1","at":123}}` or `{"Reserve":{...FuturesOrderIntent fields...}}`.

The engine derives the native account ID from the venue (e.g. MOEX-001), constructs a dedicated RUB margin account, and installs the checked historical module. It rejects unsupported schemas, duplicate venues and invalid terms or reservation links. The zero native fee model is only an unused generic execution placeholder; historical commissions are supplied on each confirmed fill. The caller authenticates the underlying evidence; a source hash alone is not authentication. This API configures confirmed-execution replay, not an arbitrary strategy-driven L3 backtest: market matching evidence callbacks and runtime strategy routes remain Rust-side. Inspect a terminal default report before reset. CI verification of the new entry point is pending.

### Routed L3 futures strategy configuration from Python (PR #2)

The native PyO3 backtest engine exposes `add_futures_strategy_replay_json(json.dumps(config), contract)`. Pass a native FuturesContract object and a configuration with schema `nautilus-futures-strategy-replay/v1`. Its `historical` object uses `nautilus-historical-futures-replay/v1` with empty fills, order_actions, fill_orders and liquidation_fills; terms, clearing sessions, and optional independent equity marks refer to the same contract. Set `strategy_id`, optional `client_id`, `max_depth_age_ns`, optional `partial` and `liquidate` flags, and an explicit `fee_policy` object:

```json
{
  "source_sha256": "<authenticated lowercase SHA-256 digest>",
  "available_at": 1,
  "effective_from": 1,
  "effective_to": 100,
  "commission_per_contract": {"currency": "RUB", "amount_nanos": 5000000000},
  "formula": "PriceDifferenceCurrentPointValue"
}
```

This is an illustrative schema, not actual market fee evidence. The policy charges a constant exact per-contract fee on each simulated slice and requires the complete GTD order lifetime to be within the published fee interval. Simulated trades have deterministic IDs with a sim- prefix; they are not historical exchange executions. Configure before adding data or running. Add the normal Python strategy whose ID matches the lane, and feed the native engine strictly sequenced L3 OrderBookDelta records for the contract. The contract is already registered by this method; do not add a generic matching engine for it. Ordinary explicit-position GTD limit submits and cancels use the existing native risk/execution routes, order observations and isolated financial owner. Whole-contract quantities only; partial matching requires a one-contract lot. No generic Position accounting, multi-instrument venue, live routing, market-order or modify/replace support. Fees outside the configured interval are not inferred. On unexpected setup failure after venue creation discard the engine and configure a fresh instance. Rust integration coverage exercises the configured route with explicit commissions; a Python strategy end-to-end execution test and CI confirmation are still required.

### Cash-settled futures expiry (PR #2)

Historical and routed strategy configuration may declare optional `expiry_settlements` records with `id`, `instrument`, `terms_id`, `source_sha256`, `at`, `available_at`, `price`, `formula` and `fee_per_contract`. The module rejects conflicting terms and orders or historical fills beyond expiry. For a registered native contract the boundary must equal its expiration_ns. At that boundary expirations precede clearing and terminal settlement; all remaining positions in the contract close via the existing financial SettleDerivative action with explicit cash settlement and commission, not a fictional market fill. The native wallet is updated by the usual acknowledged transaction. Reports accept cash-settled futures terminal events. Physical delivery and delayed final settlement are not enabled in this contour. CI verification is pending.

### Physical delivery of RUB securities (PR #2)

Historical expiry records can now include a native `PhysicalDelivery` object with a `Position` target, Spot treatment, null expiry, StrikeBasis convention, positive units_per_contract and basis_price, and underlying_point_value of 1. Include the target security's dated CurrencyPerUnit terms and independent valuation marks. The module refuses delivery beyond owned inventory, other currencies, or mismatched security identity. The financial journal retains the delivered position and signed cash payment; the margin wallet is reconciled as before, and stock market value is not admitted as futures collateral. The run report includes delivered_positions even if marks are unavailable; equity includes separately marked securities, never cash alone. Generic spot trading, borrowing, currency delivery, delayed settlement and strategy configuration for physical contracts are not yet enabled. CI verification is pending.

### Currency delivery and native multi-currency wallet (PR #2)

Historical terminal settlement accepts a Currency target in PhysicalDelivery. The initial account contains an explicit zero balance for each configured foreign currency; no foreign funds are assumed. The financial owner books the signed foreign amount and RUB payment using the declared delivery basis. The native account acknowledges the RUB margin and every foreign balance in one state event. Foreign balances are never admitted as RUB collateral. A short physical delivery without owned currency is rejected. Reports retain the exact foreign inventory. Nonzero foreign cash without independent FX marks is not silently treated as RUB equity. Routed strategy configuration remains restricted to cash settlement. CI verification is pending.

Optional equity_sampling.fx_marks contains independent spot observations with currency, source_sha256, observed_at, available_at and rub_per_unit (a decimal string). At each sample the latest visible mark is selected for each nonzero foreign wallet within max_age_ns. Missing, stale, future or ambiguous rates are rejected. The exact RUB valuation includes FX market value but excludes it from available RUB margin and from the native cash ledger. The registered analyzer replaces ending balances with RUB equity only, avoiding double counting foreign cash. No automatic FX trades or inferred rates are generated.

The integration fixture exercises a received currency wallet, exact RUB valuation, missing FX marks, refusal of uncovered short delivery, zero-rate configuration rejection and repeat after engine reset. The fixture rates are synthetic, not actual market quotes.

### Historical options: immediate premium and variation margin (PR #2)

The existing historical JSON entry point accepts optional option_fills and option_settlements. Each fill declares the native option instrument, position_id, id, terms_id, source_sha256, at, cutoff, treatment (PremiumOption or MarginedOption with explicit variation formula), signed delta, price and commission. Confirmed terminal records declare at, available_at, source_sha256 and the native TerminalSettlement instruction (cash mode, explicit exercise/assignment/lapse, no delivery). All fills must precede the cutoff and any terminal event. Open cycles require explicit closure by cutoff; no automatic exercise decision or fabricated execution is generated. Premium buyers pay immediately, premium writers require sourced directional collateral, and margined options use the same sourced clearing schedule as futures. Independent marks value signed premium assets/liabilities and unsettled VM separately. Positive premium market value is not available cash or margin funding. No deferred premiums, physical option delivery, option order routing, or automatic liquidation of options are enabled yet. Verification is pending.

### Historical physical option exercise (PR #2)

Confirmed option terminal instructions may now name a Security target with a native PhysicalDelivery Position. A RUB spot target uses StrikeBasis with the declared strike, units and point value; outgoing securities must exist in the designated delivered inventory. A futures target uses a fresh position cycle, declared Futures treatment, and a matching explicit later expiry record with the same variation formula. StrikeBasis transfers the strike basis; FuturesBasis books the signed exercise difference and establishes the future at the published settlement basis. Later native clearing and expiry settle the remaining futures variation without a fictitious fill. A deficit after confirmed exercise is reported as a margin call; negative RUB cash remains a terminal wallet default. Independently marked delivered assets remain separate from RUB cash collateral. Historical inputs still require explicit exercise/assignment evidence, and no live routing or automatic exercise is enabled. CI verification is pending.

### Deferred option premium (PR #2)

A PremiumOption fill can declare optional deferred_premium with claim_id, payment_at (strictly later than the trade) and source_sha256 for the payment schedule. The commission posts immediately; premium consideration becomes a signed payable or receivable. Payables use FullCash funding and are locked separately from order reserves and derivative margin. Receivables cannot fund new risk. Native wallet reconciliation includes premium reserves. At the exact payment deadline the existing PayPremium event releases the reserve and posts cash once, before other scheduled actions. Payment can follow expiry, and outstanding claims remain visible after the position closes. Economic equity includes the signed outstanding premium alongside option market value, not as realized trading PnL. Explicit credit funding is intentionally not supported by this historical contour. CI verification is pending.

## Native T-Bank clients in Python

Use `TBankDataClientConfig` and `TBankDataClientFactory` to register the Rust
market-data client with `LiveNodeBuilder.add_data_client`. Supply a
`RussianBarMapping` and T-Bank instrument UID for each subscribed instrument.
Configure venue routing explicitly when an instrument can be served by
multiple clients.

Use `verify_tbank_sandbox_instrument` to check a current broker instrument
against the source manifest and the JSON array of dated terms. The manifest
contains the native instrument ID, T-Bank instrument UID, lot size and
precision in `mapping`, plus the instrument family, position UID, ticker,
class code, exchange and optional ISIN and lifecycle data. The verified
result is the input to `TBankSandboxExecutionClientConfig`. Supply the same
terms, the sandbox account, token and journal path. Call
`create_journal()` once for a fresh account and reopen the same path on
subsequent runs.

```python
node = (
    LiveNode.builder("TBANK-SANDBOX", TraderId("SANDBOX-001"), Environment.SANDBOX)
    .add_data_client(None, TBankDataClientFactory(), data_config)
    .add_exec_client(None, TBankSandboxExecutionClientFactory(), execution_config)
    .build()
)
```

The execution factory supports the sandbox cash workflow for shares and
funds. It requires independently reconciled cash, positions and retained
order history before admitting new orders. Receiving a private heartbeat
alone gives no authority over the account or its positions.

The sandbox execution client handles single market and limit orders, scoped
order and account queries, and cancellation of retained orders. It can replace
an unfilled DAY limit repeatedly. A standalone order can change size in
whole lots. By default a new price must move away from the market.
For independent share and fund orders at the same or a smaller size, the sandbox supports
[passive changes toward the market](PARITY.md#passive-limit-changes).
Each replacement
requires a confirmed predecessor. The journal stores a fresh idempotency key
before the broker call and checks both identities before emitting a native
update. See [replacement and recovery](PARITY.md#changing-a-working-limit).
Inconclusive mutations keep new admissions paused.

Batch cancellation checks the entire set against cache and journal identities
before sending the first request. Cancel-all selects only the requesting
strategy's open or inflight orders for this client, account, instrument and
side, excluding orders created after the command. Both paths use sequential
single-order RPCs. Partial success is possible. Reconcile each request after
a timeout or disconnect before taking further action. Neither path retries
a recorded cancellation automatically.

Bulk submissions, bulk historical
fill reports, and stop orders are outside this cash execution profile.

If the acknowledged financial streams send no initial snapshot, the client
uses repeated REST observations while retaining the private order and trade
streams. A sandbox wallet can report free cash in Positions and total cash in
WithdrawLimits. The portfolio RUB row and confirmed operation history provide
additional checks of the money blocked by an active order.

### Restoring an existing sandbox inventory

`SandboxOrderClient::reconcile_spot_history` reads executed operations from
account opening, checks trade totals and commission debits against broker order
state, and compares the reconstructed RUB cash and holdings with broker
inventory reads. Supply verified instruments for closed holdings as well as open
positions. `ReconciledSpotHistory::native_positions` builds standard
account-scoped positions with deterministic event IDs from the confirmed trades.
The native position builder accepts single-stage RUB equity executions without
ambiguous commission allocation. The resulting objects are staged in memory.

The standard LiveNode startup restores the account before strategy activation
and verifies the exact fees, retained order lifecycle and position quantities
against the broker. Use the same durable journal and native cache on restart
so recovery can tell which native events have already been applied.

### Production account inspection

Run the native example with a private JSON config containing `account`,
`manifests`, and `terms`. Each current holding needs a matching verified
manifest for a RUB share, fund, or fixed-nominal bond within the production
scope below. Set `audit_history` to `true` to replay the operations ledger
from account opening, with manifests for closed holdings as well.

```bash
cargo run -p nautilus-russian --example production_cash_audit -- \
  /path/to/private-config.json /path/to/production-token
```

An optional `preview` object contains an `instrument_id`, `side` (`BUY` or
`SELL`), an integer `lots`, an exact decimal string `price`, and optional
`funding` (`own_funds` by default, or `margin`). The preview verifies the
instrument and trading status and checks exact price, quantity, and fees
against the broker estimate. The own-funds mode checks spendable cash or
available units. The margin mode reads the account's margin availability and
the corresponding T-Bank buy or sell limit. Margin availability does not
prevent an own-funds preview. Both modes use read-only production endpoints.
For a bond, enter `price` as a clean percentage of nominal. The preview
reports the accrued interest separately in RUB.

For an indicative price in either sandbox or production use
`TBankHistoryClient.cash_order_price`. In Rust use `TBankClient::cash_order_price`
with `ProductionOrderPreviewRequest` and `OrderFunding::OwnFunds`. Supply a
RUB price per share or fund unit, or a clean percentage for a bond. The
quantity is in whole lots. For example, with a provider containing the issue
and the account for the selected environment:

```python
from nautilus_trader.model import InstrumentId, OrderSide, Price

quote = await client.cash_order_price(
    provider,
    account,
    InstrumentId.from_str("SU29024RMFS5-TQOB.MOEX"),
    OrderSide.BUY,
    2,
    Price.from_str("100.00"),
)
print(quote.principal, quote.accrued_interest, quote.commission)
print(quote.estimated_cash_movement)
```

All amounts cover the requested lots. Cash movement is an unsigned debit
for buys or credit for sells. Accrued interest is absent for shares and
funds. Bond estimates require a finite maturity, RUB principal, no
amortization and one security per lot. With an ordinary provider, principal
must be unchanged and explicitly non-indexed. This includes floating
coupons. For indexed bonds, build the provider with `moex_board_bonds`.
The adapter checks the settlement nominal and accrued interest against a
fresh ISS board, the broker reference and the settlement calendar. The
broker estimate must agree with accrued interest before and after the
request. The estimate does not check the session, available funds or
holdings and cannot authorize an order.

To bound buys and sales at the submitted price, use
`client.with_cash_preview_value_limit(max_order_value_rub_nanos)` in Rust
or Python. Use the returned client for cash price, securities and delivery
previews. The cap applies to each order and can only be tightened on that
client. It includes accrued bond interest and excludes commission. A broker
estimate rounded to kopecks cannot reduce the exact amount being checked.
Keep the purchase and gross exposure limits for account coverage. Set the
execution configuration's own `with_cash_order_value_limit` separately.

Use `preview_cash_order` or `preview_cash_orders` with the complete account
inventory to check available cash and securities. For indexed bonds, these
methods recheck the settlement date, principal and accrued interest against
a second ISS snapshot. The same provider can include indexed listings
in cash history audits and profiled previews before their first trade.
For historical indexed fills, supply the saved broker report tasks
described below. For a quiet production account, pass the complete set
to `client.spot_account_state(account, provider, broker_report_tasks=tasks)`
to include transfers, income and bond cost basis in the native account
event. Rust callers use `TBankClient::spot_account_state_with_reports`.
Indexed order submission remains unavailable.

A history audit proves the recorded RUB movements and instrument quantities against
current broker balances and custody. Production operations include dividends
and dividend tax alongside deposits, spot executions, their broker fees,
and verified coupon credits.

To verify historical executions independently, set `request_broker_report`
to an object with UTC `from` and `to` timestamps. Run the same command and
save its JSON output to private storage. In a separate audit config, set
`broker_report_tasks` to an array of the saved descriptors. The cash audit
loads each report page and matches the trade ID, instrument, side, execution
second and exact quantity, price, and broker commission against the
reconciled operations. A pending report or missing trade produces a nonzero
exit status. Rerunning the same descriptors compares the same report scopes.
The audit prints counts and a digest of the matched evidence.

The public Python API supports the same workflow. Use a production
`TBankHistoryClient` and timezone-aware UTC datetimes. Request each period
once and store the returned JSON string privately. It contains the broker
account and task identifiers.

```python
task = await client.request_broker_report(account, start, end)
```

Pass a sequence of saved descriptors after restart. Include closed positions
when loading the provider. The cash audit requires a quiet account with no
active orders or stops.

```python
provider = await client.moex_account_instruments(account, history_max_pages=25)
audit, coverage = await client.audit_production_broker_reports(
    provider,
    account,
    saved_tasks,
    max_pages=25,
)
if not coverage.is_complete:
    print(coverage.pending_reports, coverage.missing_trades)
```

For non-amortizing indexed RUB bonds, replace the relevant listings
with board-verified instruments before the audit. Include the full
history of closed positions in `inventory`.

```python
inventory = await client.moex_account_instruments(account, history_max_pages=25)
indexed = await client.moex_board_bonds(board, indexed_ids)
other = [row[0] for row in inventory.mappings if row[0] not in indexed_ids]
provider = (
    TBankInstrumentProvider.from_catalogs([(inventory, other), (indexed, None)])
    if other
    else indexed
)
audit, coverage = await client.audit_production_broker_reports(
    provider, account, saved_tasks, max_pages=25
)
```

Every indexed fill needs a broker report row with its percentage price,
clean RUB amount and accrued interest. Missing indexed trades fail the
audit even after the position closes. Check `coverage.is_complete` for
pending reports or gaps in other instruments. The audit is read-only and
does not install a cost basis or authorize orders.

For the opening inventory, use `audit_production_cash_day_with_reports`.
It returns the audit, Moscow opening and complete report coverage. Pass
`broker_report_tasks=saved_tasks` to Python `audit_production_cash_rollover`
for a paired midnight valuation or to `preview_cash_orders` with a daily
profile and exposure limits. These checks require coverage of all trades
on the account. In Rust use `audit_production_cash_rollover_with_reports`
and `preview_cash_orders_with_reports`, respectively.

Both Rust and Python expose `coverage.trade_commissions_rub_nanos`.
The key is a pair of native `InstrumentId` and `TradeId` values because
two instruments can share a trade number. Each amount comes from a matched
broker report row, in billionths of a ruble. A missing key means the report
has not verified that trade. A zero value confirms a zero commission.

```python
fees = coverage.trade_commissions_rub_nanos
fee_nanos = fees.get((fill.instrument_id, fill.trade_id))
if fee_nanos is None:
    raise ValueError("Missing broker report commission for this fill")
```

The Python property returns a copy. Summary JSON and debug output exclude
these trade identifiers. The audit never rewrites retained fill fees.
Use `audit_retained_broker_reports` to check the journal against individual
commissions even when their sum agrees with the operation.

In Rust use `TBankInstrumentUniverse::audit_production_broker_reports` with
the same client and saved `BrokerReportTask` values. Both APIs check all
task scopes before loading the account. A completed report must agree with
operations for each reported trade. The join uses FIGI and trade number,
then checks the listing board and ticker. Identical rows across overlapping
reports count once. Conflicting rows or one order spanning different
instruments or sides fail reconciliation. The evidence digest is independent
of task order and preserves earlier values for globally unique trade numbers.
For fixed-nominal RUB bonds the report price must be a percentage of the verified
nominal. Each trade must reconcile the clean amount, accrued interest and
total payment. A complete order must also exhaust the operation's clean
and accrued amounts separately.
Coverage measures the supplied reports against the full cash history.
Missing trades can require additional reporting periods.
If the broker advertises pages and returns an empty page, the audit fails.
Keep the original descriptors and evidence. Request a new report covering
the affected period and verify all pages before relying on its coverage.
A missing page cannot confirm an absence of trades.

Before the first local submission, a production execution configuration
can reconcile the opening inventory without starting a node. Use the same
verified provider and journal anchor as the live client. Create the journal
once with `execution_config.create_journal()` and keep it across restarts.

```python
fills = await execution_config.reconcile_opening_fills()
retained = execution_config.retained_fill_reports(include_opening=True)
```

The Rust method is `TBankProductionExecutionConfig::reconcile_opening_fills`.
For shares, funds and fixed-nominal RUB bonds include all previously traded listings,
even if only one is in order scope. Currency and metal accounts require a
complete delivery scope. Derivative inventories retain the contract observer
requirements. The broker account must have no working orders or stops.
The method refreshes listings and reconciles operations with holdings before
persisting the opening. It cannot adopt local orders or grant trading access.
After local submissions, use the live client's normal recovery path.

A verified fill can survive without a complete historical order status.
For example, T-Bank may omit the time in force on an executed limit order.
In that case a status query including that order fails instead of assigning
a default. Use `opening_order_status_report(venue_order_id)` for a specific
order or filter `retained_order_status_reports` by instrument. Fill queries
remain available across the whole account.

After the node releases its journal, inspect the verified opening orders
on either a sandbox or production configuration without a broker request.

```python
coverage = execution_config.retained_opening_order_coverage()
for report in coverage.reports:
    print(report.venue_order_id, report.order_status)
if not coverage.is_complete:
    print("Missing time in force", coverage.missing_time_in_force)
    print("Missing limit price", coverage.missing_limit_price)
```

Each list contains venue order IDs. An order can lack both fields. The
optional `instrument_id`, `start_ns` and `end_ns` arguments restrict the
result to one listing or an inclusive window around the first durable
observation. An empty selection is complete. Local submissions are excluded.
Conflicting evidence and unverified legacy records still raise errors.

For a stopped production node, compare the same tasks with all native
`FillReport` records in the execution journal, including opening trades.

```python
coverage = await execution_config.audit_retained_broker_reports(saved_tasks)
if not coverage.is_complete:
    print(coverage.pending_reports, coverage.missing_trades)
```

Rust callers use `TBankProductionExecutionConfig::audit_retained_broker_reports`.
The audit holds the journal lock while reading the broker's cash history.
It requires a quiet account and the original journal anchor. It compares
the account, listing, order and trade IDs, side, quantity, price, execution
time and aggregate fee with operations. Every available report row must
also agree with the fee on its individual fill. A different allocation
across fills fails even if the order total agrees. The audit never adjusts
commissions or writes to the journal. Resolve differences before resuming
trading.

Set `inspect_margin` to `true` to check the account with `GetMarginAttributes`.
The audit reports liquid portfolio value, initial and maintenance margin,
margin including active orders, and the reported funds shortfall in exact RUB.
Only the broker's specific account-margin-disabled response counts as
disabled. Authentication and transport failures fail the check.

Set `audit_private_streams` to `true` to check the private order and trade
subscriptions and compare the initial positions stream payload with stable
production REST inventory. The portfolio stream publishes trade-driven updates.
For an acknowledged idle session the audit uses the REST portfolio snapshot and
records its source. If a streamed portfolio arrives, it must agree with REST.

The account inspection transport is read-only. Another client can change the
account after a preview.

### Production spot execution in LiveNode

The native production factory uses a journal bound to one account and an
explicit order scope. It accepts RUB share, fund and fixed-nominal bond day
limit orders using own funds or owned units. The default configuration
permits one active order across the account. Margin can remain enabled on the account.
A share, fund or fixed-nominal RUB bond replacement can change the quantity of a standalone order, move the limit
away from the market, or do both. With an explicit profile and exposure limits,
shares and funds can also opt into [passive changes](PARITY.md#passive-limit-changes)
toward the market at the same or a smaller quantity, including batches with list permission.
The order and any other active orders must
have zero fills. An increase requires broker capacity for the full new size
from own funds or securities and passes the configured profile again. Stop-order
submission is outside this factory's supported scope.

The production cash client can route multiple bond issues in one LiveNode.
Include each tradable issue in Rust's `additional_instruments` after the
journal anchor or in Python's `order_scope`. Keep historical issues in
the reconciliation inventory even after removing them from the order scope.
Each order may contain multiple whole securities, subject to the issue's
order and position limits. The selected bonds can pay fixed or floating
coupons. Both require a fixed RUB nominal,
one security per lot, explicit placement and maturity dates and no amortization.
Order previews, submissions and replacements require an explicit
`indexedNominalFlag=false` even if current and initial nominal values
agree. Fixed-coupon history can still replay legacy references without this flag.

The journal binds a floating-coupon order to its verified contract, including
the coupon frequency, reference rate and spread when supplied. A change to
these fields blocks replacement and recovery against the revised listing.
Accrued interest can change independently. A change invalidates pending
admission and the client requires fresh price evidence. Keep historical
positions with incomplete dates outside the order scope.

The client takes accrued interest from each executed operation,
coupon credits from separate payments and current accrued interest from the
portfolio observation. It never projects coupon rates or uses today's reference
accrual to reconstruct an earlier payment.

Nautilus uses clean percentage prices for
orders and positions, including `max_price` and `min_sell_price` in the
production cycle. The adapter sends the clean RUB equivalent to the
broker cost and capacity endpoints, and verifies clean consideration,
accrued interest, dirty payment and commission from executed operations.
The execution client refreshes accrued interest separately for each issue
during the private connection. Missing or stale data and changes in accrued
interest during admission prevent submission. A purchase estimate must agree
with the accrued interest for the whole quantity. The remaining reserve after
a partial fill covers the unfilled quantity at the dirty limit.
Recovery checks that the same accrued interest remained available from
the first wallet observation through the final order and balance checks.
A reset or an expired reference during that interval invalidates the
comparison even if a later refresh restores the previous amount. Repeat
reconciliation with fresh observations before relying on the reserve.

New production bond orders and replacements must stay within the issue's
lifetime from command creation through admission. Placement is inclusive
and maturity is exclusive. Recovery and cancellation of retained orders
remain independent of this lifetime check. The funded order preview also
compares accrued interest before and after the broker price request.

For a covered production bond sale, the execution client checks the broker's
estimate of net proceeds against the clean amount plus total accrued interest
less commission. Each replacement needs its own estimate, even when reducing
the quantity. After waiting for an order slot, the client verifies that the
estimate still matches the request and current accrued interest before it
records the intent. Estimated proceeds do not increase buying power.
Cancellation does not require an estimate.

The history cut stores verified coupon postings separately from trades.
The Rust and Python cash history audits expose `bond_coupons` alongside
the existing `bond_coupon_postings` count. Each row gives the operation ID,
instrument ID, posting time (`at` in Rust, `ts_event` in Python) and positive
`amount_nanos` in billionths of a ruble. Read the same rows offline with
`OrderJournal::read_bond_coupons` or `TBankOrderJournal.read_bond_coupons()`.
The journal header identifies the account scope. Results cover all confirmed
issues in broker operation ID order.

A strategy can inspect `AccountState.info["tbank.bond_coupons.v1"]` when
coupons are present. Amounts there are decimal integer strings. The broker
instrument UID must agree with any supplied position UID. Without an
instrument UID, a coupon needs a unique verified position UID. Ambiguous
or unidentified coupons prevent recovery. These rows describe credits
already reflected in the balance and bond PnL. Do not book them again.

The running node checks for coupon credits and refreshes the reported cash
balance after verifying the operation history. A calendar entry supplies
reference data, while an executed broker operation supplies cash authority.

Startup reconciles the complete cash history and portfolios before running the
strategy. It requests historical order state with `orderDate` and verifies
each trade identity, quantity, price, timestamp, and aggregate commission.
If the broker has yet to supply the timestamp for a new order, same-day
recovery queries the original request ID without a local clock timestamp.
When Operations truncates a timestamp to milliseconds, its value must equal
the corresponding truncated `OrderState` timestamp. Multi-stage orders use
quantity-weighted allocation of the reported aggregate commission.
When the private stream delivers a delayed new-order acknowledgement for an
already filled order, the adapter preserves the executed stages. Recovery
of a retained conflict requires two fresh broker snapshots with the same
stages and posted commission. A fee shown before posting does not settle
the trade in Nautilus.
When a production fund operation omits the commission field, the adapter
requires explicit zero initial, executed, and service commissions in broker
order state and checks the operations feed for a linked debit. History replay
also verifies exact cash and positions.

The `production_spot_cycle` example takes a private JSON config with `account`,
`trader`, `instrument`, `client_order_id`, `max_price`, `manifests`, `terms`,
`journal_path`, `postgres`, and `report_path`. Include all current and historical
holdings in the verified manifests. Use a PostgreSQL cache initialized with
this repository's schema and a private report directory. `verify` performs
startup reconciliation and records the native snapshot. `submit` uses the
existing journal and sends at most one one-lot buy at a fresh executable ask
within the price cap. Market data can come from the quote stream or a native
book snapshot. Use `verify` again with the same journal and cache to
check terminal state, trade IDs, positions, and cash after restart.
To close the position opened by this cycle, use `sell` with a fresh
`client_order_id`, the original `opening_order_id`, and `min_sell_price`.
The strategy requires the exact one-lot native position and enough volume
at a fresh bid at or above the price floor. It routes the sale to that
position through the execution client.

After a bond fills, `submit` and `sell` wait for the node to reconcile the
cash ledger with the broker's executed operations, including accrued interest
and posted fees. The report sets `cash_reconciled` to `true` after the native
account receives that confirmation. If the check times out, run `verify` with
the same client order ID and recover the original outcome before any new order.

#### Pending production coupon acceptance

The December 11, 2026 production round trip in `SU26238RMFS4-TQOB.MOEX`
confirmed both executions, accrued interest, commissions and balance after
restart. That position was closed. T-Bank's coupon calendar listed June 2,
2027 at RUB 35.40 per bond as the next payment for this issue.

- [ ] Select an eligible held production bond and capture the broker position,
  coupon schedule and baseline cash before the record date. For OFZ 26238, the
  calendar observed on December 11 listed a June 1, 2027 record date.
- [ ] Capture the executed `OPERATION_TYPE_COUPON` with its unique operation ID,
  bond UID, RUB amount and posting time. Compare the posted amount with the
  entitled position and reconcile other cash movements in the same interval.
- [ ] Confirm the running production `LiveNode` updates reported cash and
  preserves position and order quantities. Run `verify` twice with the same
  journal and PostgreSQL cache and confirm the coupon is credited once.
- [ ] Cross-check the settled cash and coupon count with `production_cash_audit`
  in `audit_history` mode. Save the private evidence and record the redacted
  acceptance result here. A calendar date or accrued interest alone is
  insufficient evidence of payment.

To extend an existing journal, set `journal_instrument` to the instrument
in its header and list the added instruments in `additional_order_instruments`.
Set `instrument` to the instrument the example will trade. Run `verify`
with the same journal, cache and trader. The client registers missing native
instrument definitions from verified broker metadata. Once the account
history, wallet and positions reconcile with no active orders, it appends the
new scope to the journal. Keep the authorized instruments in the verification
manifests for later runs, including runs that trade only the original symbol.

For open-order recovery, use a fresh `client_order_id` and set `passive_price`
below the current bid and within the configured maximum. `park` opens a
one-lot order and records its native cash reservation before stopping.
`hold` also writes the `.open.json` snapshot and keeps the node running
for the interruption test. Its watchdog cancels the order if the process
continues running. `cancel` reopens the same journal and cache, records
the restored state in `.startup.json`, and sends the single retained order
cancellation. Verify the terminal journal record and released funds with a
separate `verify` process.

To check a replacement, set `replacement_price` below the price of the
unfilled buy created by `park`. Run `replace` with the same client order ID,
journal and cache. The example records the prior and replacement exchange
IDs in `.startup.json` and `.open.json`, along with the updated wallet reserve.
Run `cancel` on the same client order ID and run `verify` once more. The adapter
retains a separate broker request key for the replacement and requires stable
broker evidence for both orders before applying the native update. Recovery
reads the retained keys without resending the replacement.

The production spot route refreshes the wallet against independent broker
positions and withdrawal balances when a live order changes its reservation.
For a partially filled order, executed operations can establish the posted
aggregate cash movement while individual trade commissions remain unknown
until terminal reconciliation.

```bash
cargo run -p nautilus-russian --features production-node --example production_spot_cycle -- \
  /path/to/private-config.json /path/to/production-token verify
```

### Production cash admission

Plain production configurations support recovery and cancellation. Bind a
`ProductionCashRisk` through `TBankProductionExecutionConfig::with_risk` for new
orders or replacements. The cycle example reads the optional `risk` object from
its private JSON configuration. Set `broker_account` and `strategy_id` to the
authorized identities and `day_start_secs` to the Unix timestamp of Moscow
midnight. Refresh the profile for each day, retaining the original opening value
across intraday restarts.

To prepare the profile using [paired midnight audits](PARITY.md),
supply a private JSON object with `broker_account`, `strategy_id`,
`day_start_secs`, `max_daily_loss_rub_nanos` and `limits`. Omit
`opening_equity_rub_nanos`. The client checks the intended account and
day and derives the opening value from both observations.

```python
previous, audit, opening, _ = await client.audit_production_cash_rollover(
    provider,
    broker_account,
    day_start_secs,
)
risk_profile_json = audit.prepare_cash_risk_json(
    previous,
    opening,
    limits_json,
    max_span_ns=120_000_000_000,
)
```

In Rust, pass `ProductionCashDayLimits` to
`ProductionCashHistoryAudit::prepare_cash_risk`. Store the returned
`ProductionCashRisk` or Python JSON in private storage and reuse it for
the same Moscow day. The method does not install a configuration or
change exposure limits. The execution client checks instrument scope,
access, strategy and the current day separately.

Specify each instrument once per map. The Rust and Python configuration
readers reject duplicate IDs in `limits` and derivative `max_short_units`,
including equivalent JSON escapes. Pass the original JSON to the reader.
Converting JSON to a dictionary first can silently discard an earlier cap.

To retain the original daily floor across a process restart, capture the
profile immediately after the paired midnight audit. Supply the operator's
day limits without an opening equity value. Use a private directory separate
from market history. On Unix, the optional `directory` argument publishes
the archive as `<digest>.tbhist` without replacing an existing file.

```python
digest, archive = audit.cash_risk_archive(
    previous,
    opening,
    limits_json,
    max_span_ns=120_000_000_000,
    directory=private_directory,
)
```

Store the returned digest independently in a trusted location. The bytes
contain the broker account identifier. On other platforms omit `directory`
and retain the returned bytes in private application storage. After a
restart, read the expected digest from the trusted store and obtain a fresh
same-day audit. Use the same limits and account as at the opening.

```python
archive = (private_directory / f"{digest}.tbhist").read_bytes()
current, opening = await history_client.audit_production_cash_day(provider, broker_account)
profile_json = current.restore_cash_risk_json(opening, limits_json, archive, digest)
```

Rust exposes `ProductionCashHistoryAudit::cash_risk_archive` and
`restore_cash_risk` for the same portable bytes. Recovery checks the
account, Moscow day, strategy, limits, original opening cash and holdings,
and the history of trades, fees, income and transfers before midnight.
The archive records the daily risk profile. Apply order value limits and
gross exposure limits separately when reconstructing the execution client.
A matching digest alone cannot authenticate an untrusted source.

### Recover cash limits as a single policy

For independent DAY orders on shares, funds and bonds, retain the daily
profile and the cash limits together. Version 2 requires both sections.
Use a trusted operator configuration for the original day limits. The
example assumes `day_limits` contains the account, strategy, next Moscow
midnight in UTC seconds, daily loss limit and instrument limits described
above. All monetary limits use integer RUB nanounits.

```python
trading_limits_json = json.dumps(
    {
        "day": day_limits,
        "orders": {
            "exposure": {
                "max_purchase_rub_nanos": 1_000_000_000_000,
                "max_gross_exposure_rub_nanos": 3_000_000_000_000,
            },
            "max_order_value_rub_nanos": 1_000_000_000_000,
            "max_working_orders": 1,
            "max_working_orders_per_instrument": 1,
        },
    }
)
digest, archive = await history_client.archive_production_cash_rollover(
    provider,
    trading_limits_json,
    directory=private_directory,
)
```

This waits for Moscow midnight. The optional directory must be an existing
absolute Unix path in private storage. Save the returned digest separately.
If both audits are already available, pass the same nested JSON to
`audit.cash_risk_archive` with the original opening and span instead.
A failed capture cannot be replaced with a daytime observation.

For a same-day restart, use the independently retained digest and the
original limits. Construct an observer for the same account and scope using
`TBankProductionExecutionClientConfig.from_provider` without a risk profile.
The following calls restore the caps and inspect equity before startup.

```python
archive = (private_directory / f"{digest}.tbhist").read_bytes()
current, opening = await history_client.audit_production_cash_day(provider, broker_account)
execution = observer.with_restored_cash_risk(
    current,
    opening,
    trading_limits_json,
    archive,
    digest,
)
equity = execution.cash_daily_equity(current, outstanding_and_proposed_fees_rub_nanos)
```

The observer stays unchanged. Use the returned configuration with the
production execution factory. Recovery leaves lists, repricing and immediate
orders disabled. The order value limit applies to submitted prices on both
sides. Purchase and gross exposure limits govern buys. The daily floor
includes estimated fees and blocks new purchases at equality. All orders
remain subject to fresh admission checks. Recovery rejects a different
account, changed limits or a version 1 profile. A version 2 archive cannot
be restored through the profile-only reader.

Rust exposes `CashTradingLimits`, `TBankInstrumentUniverse::archive_production_cash_rollover`,
`ProductionCashHistoryAudit::cash_trading_archive`,
`TBankProductionExecutionConfig::with_restored_cash_risk` and
`TBankProductionExecutionFactory::cash_daily_equity`. Store the returned
archive bytes privately and retain the digest independently.

For intraday monitoring, compare two sequential cash history audits with
`audit.daily_reference_rub_nanos(previous, max_span_ns=120_000_000_000)` in
Python or `audit.daily_reference_rub_nanos(&previous, 120_000_000_000)` in Rust.
The method subtracts the broker's signed daily yield from each RUB portfolio
value and checks that both results match. It requires the same Moscow day,
unchanged inventory and activity, reconciled valuations and no locked cash.
Python exposes `reported_daily_yield_rub_nanos` and
`reported_cash_exposure_rub_nanos` on the audit. Rust exposes both on
`audit.account.inventory`. An unavailable metric yields `None`.
Retain the profile from the midnight audit for trading. Neither the intraday
reference nor a published exchange closing price establishes opening equity.

Use integer RUB nanounits for `opening_equity_rub_nanos` and
`max_daily_loss_rub_nanos`. The daily loss check subtracts confirmed net external transfers since
Moscow midnight from reported equity. This keeps deposits and withdrawals
out of the performance calculation. A missing transfer history prevents the
adjustment. The check cannot detect unreported flows or guarantee a fill
price. Map each permitted native instrument ID under `limits` to positive
`max_order_units` and `max_position_units` in security units. Existing holdings
count toward the position cap. The profile admits only covered sales at the
equity floor. The production route continues to disable margin consent.

For a per-order cap on both sides, use
`execution_client::with_cash_order_value_limit(config.as_ref(), cap)` in Rust
or `execution = execution.with_cash_order_value_limit(cap)` in Python.
The returned production cash configuration applies the cap to each submitted
limit value, including each member of a list. A second call may only preserve
or lower the cap. The value includes accrued bond interest and excludes fees.
A sale can execute at a better price and produce higher proceeds. Keep the
separate purchase debit cap for fees and the exposure cap for holdings.

For every purchase and buy replacement, equity after the broker's estimated
commission must stay strictly above the daily floor. The estimate can differ
from the final fee. For additional RUB caps, use
`with_risk_and_exposure(profile, Some(limits))` in Rust, pass
`exposure_limits_json` alongside `risk_profile_json` to Python's
`TBankProductionExecutionClientConfig.verify`, or supply `exposure_limits`
in the cycle configuration. Both fields are positive integer RUB nanounits.

- `max_purchase_rub_nanos` caps the full estimated debit including fees and accrued interest.
- `max_gross_exposure_rub_nanos` caps the sum of all marked shares, funds and
  bonds in the account plus the dirty consideration of all proposed and
  working purchases, excluding fees.

With these limits, purchases require broker totals for all three classes,
including zero amounts, and a RUB currency total matching free plus blocked
cash. The sum must equal reported equity. For held bonds, the broker's
bond total must match either the combined clean value or the combined
dirty value. The gross limit includes accrued interest once per holding
in both cases. Missing prices, missing accrued interest or conflicting
totals prevent purchases under these limits. A replacement counts only the revised consideration for
its target. Covered sales retain their existing checks.

Inspect a configured instrument with
`TBankProductionExecutionFactory::cash_order_limits(config.as_ref(), id)`
in Rust or `execution.cash_order_limits_json(instrument_id)` in Python.
Both return `None` for unprofiled instruments, observers and derivative
routes. The result describes the configured direct limit instructions,
lot size, strategy, Moscow day, unit caps, optional RUB caps in nanounits,
working order counts and list and repricing permissions. This lookup
does not open a journal, reserve funds or check current broker permissions.
Use the [weekly strategy](../../../examples/live/russian/weekly_workflow.md)
for an example of sizing an entry from the same configuration as LiveNode.

For a standalone limit, call
`TBankProductionExecutionFactory::check_cash_order(config.as_ref(), &init, position_id)`
in Rust or `execution.check_cash_order(order.init_event, position_id)` in Python.
Use the same target as the strategy. A reduce-only sale requires its native
NETTING position ID. An untargeted purchase uses `None`. The Rust result is
`CashOrderCheck`. Python returns the same fields as JSON.

```python
checked = json.loads(execution.check_cash_order(order.init_event))
lots = checked["lots"]
limit_value = Decimal(checked["limit_value_rub_nanos"]).scaleb(-9)
```

The check uses the configured listing snapshot and rejects stale metadata,
so run it shortly after configuration. It checks the current Moscow day,
strategy, side, instruction, lot and tick grids, order size and individual
purchase against the configured caps. The limit value uses the full quantity,
includes accrued interest for eligible bonds and accounts for the quotation
nominal on delivery instruments. It excludes commissions. The returned
`limits` report one working order per bond issue even if shares permit more.
The check does not query the broker, inspect holdings or reserve funds.
Use the broker preview for estimated fees. LiveNode independently checks
the current account and active orders before dispatch.

The same Python calls work on `TBankSandboxExecutionClientConfig`. In Rust,
use `TBankSandboxExecutionFactory::cash_order_limits` and
`TBankSandboxExecutionFactory::check_cash_order` with the sandbox configuration.
The result is `CashOrderCheck<SandboxCashOrderLimits>`. Both environments
report the exchange lot count, limit value and listing instructions. Sandbox
limits contain only `instrument_id`, `lot_size` and `time_in_force`. Production
also reports the operator's policy. Always check the target configuration
before switching environments.

The sandbox check accepts share and fund inventories, a single bond issue
or a delivery inventory with distinct assets. It uses the configured nominal
for delivery prices and the sandbox execution client's bond calculation
for accrued interest. A derivative recovery configuration exposes no cash
routes. Session availability, fees, balances and pending orders are checked
separately by the running client.

New production limits default to DAY. To admit standalone IOC and FOK
limits on profiled shares and funds, pass `allow_immediate_limits=True`
to Python's `TBankProductionExecutionClientConfig.verify` or set the last
argument of Rust's `with_equity_order_policy` to `true`. Both require
exposure limits and an empty working order set. This permission does
not extend to bonds, lists, replacements or locally released orders.
Recovery and cancellation remain available after disabling the option.

For multiple independent DAY limits use
`with_order_limits(profile, Some(limits), max_working_orders)` in Rust or set
`max_working_orders` in Python or the cycle configuration. The range is 1
through 127, reserving one recovery slot for a replacement in progress.
Values above 1 require both RUB caps. Keep exclusive control of the account.
The default permits one working order per instrument under the same strategy
and daily profile. To allow several independent DAY limits on one share or
fund, call `with_instrument_order_limits(profile, Some(limits), total, per_instrument)`
in Rust or pass `max_working_orders_per_instrument` to Python's
`TBankProductionExecutionClientConfig.verify`. Set the per-instrument limit
between 1 and the total inclusive. The cycle configuration retains the default.
Orders must have the same side. Purchases count held units plus all working
buys against the position cap. Sales in aggregate must be covered by holdings.
A replacement counts the revised quantity once in place of its original.

Before a new or revised purchase, the production client rechecks these
quantities for every instrument with working orders, including after restart.
Free rubles must cover the proposed debit and the estimated commissions of
all other working orders. The daily loss check also includes those commissions.
A pending sale contributes its fee without releasing proceeds or reducing
gross exposure. The client refuses the purchase if it cannot refresh a
working order's estimate.

To enable `Strategy.submit_order_list` and multi-order amendments
with `Strategy.modify_orders` for production shares and funds,
call `with_cash_order_lists(profile, limits, total, per_instrument)` in
Rust. In Python, set `allow_order_lists=True` in
`TBankProductionExecutionClientConfig.verify` with `risk_profile_json`,
`exposure_limits_json`, `max_working_orders` and
`max_working_orders_per_instrument`. Both counts must be at least two.
The default is off, including profiles that allow several standalone orders.
This enables independent same-side DAY limits on one instrument.
To submit a list of distinct shares and funds, also opt in with
`execution_client::with_mixed_cash_lists(config.as_ref())?` in Rust or
`config = config.with_mixed_cash_lists()` in Python. Both return a new
configuration. At least two shares or funds must have explicit limits in
the order scope. Multi-order amendments still require one instrument.

To limit working orders to one per instrument across standalone orders
and lists, use `execution_client::with_distinct_cash_lists(config.as_ref())?`
in Rust or `config = config.with_distinct_cash_lists()` in Python.
Apply it to a cash list configuration before registering the client.
The copy keeps the account limit and deadline. Check that
`max_working_orders_per_instrument` is 1 in the returned policy.
An existing working order occupies its instrument's slot.

Each submission requires fresh capacity for all remaining orders and the
broker's estimate of their fees. A later refusal can leave earlier limits
working. See [order list recovery](PARITY.md#direct-order-lists-at-t-bank)
before retrying an interrupted submission. Production list execution
still requires broker validation.

Wait for acceptance and a synchronized wallet before submitting
another order. The client quotes every working buy again before adding or
replacing a purchase. Combined estimated debits must fit total funds and
combined fees must leave equity above the daily floor. With other orders
active the proposed debit must also fit free funds. The broker's pooled
reservation cannot be attributed to an individual order.

Use the native account query to refresh balances during trading. Reconcile
orders before retrying a request refused due to stale or incomplete data.
See [working limits and recovery](PARITY.md#working-limits-across-instruments)
for the admission conditions and remaining broker validation.

## External acceptance

### Reproduce the catalog and market-data checks

Run the examples from the repository root with a file containing a T-Bank
sandbox token. If the machine requires an additional trusted root, set
`SSL_CERT_FILE` for the capture process. Both examples issue read-only requests.
Use a fresh output directory for each capture.

```bash
cargo run -p nautilus-russian --example catalog_audit -- \
  capture /tmp/tbank-catalog /path/to/sandbox-token
cargo run -p nautilus-russian --example catalog_audit -- \
  replay /tmp/tbank-catalog

cargo run -p nautilus-russian --example market_audit -- \
  capture /tmp/moex-market \
  crates/adapters/russian/examples/market_audit_moex_2026_12_11.json \
  /path/to/sandbox-token --books
cargo run -p nautilus-russian --example market_audit -- \
  replay /tmp/moex-market
```

`catalog_audit` captures the nine reference lists exposed by the adapter.
The `Options` list endpoint is deprecated by T-Bank. The catalog audit records
each source UID, board, lot, tick and the result of exact native conversion.
`catalog-summary.json` counts the rows by family. `catalog-grid.jsonl` records
rejections and collisions. A row passing the grid audit has a representable
ID, price increment and lot. Order admission has additional requirements.

`market_audit` uses the Unix history archives to retain broker candles and
ISS pages with their request identity and digests. The bundled manifest pins a
specific UTC interval and explicit board mappings. Use a new manifest with
current contract UIDs and precision for later sessions. Preserve the manifest,
the report with its digests and the archive objects together. Replay loads the
successful historical captures, validates the archives and rebuilds native bars
without a token or network access. The report retains empty series and capture
errors. With `--books`, it also records current REST and gRPC snapshots. The book
results refer to the capture time, and can vary with exchange activity.
For a read-only production capture, set `"tbank_environment": "Production"` in
a copy of the market manifest and use a production token. Replay uses the
environment saved in the capture manifest.

The manifest gives IMOEX an explicit T-Bank observation precision of nine
decimal places. Its volume multiplier keeps the provider's raw units.
The manifest does not supply a tradable lot or tick for the index.

[T-Bank reference methods](https://developer.tbank.ru/invest/api/instruments-service)

### MOEX UAT and T-Bank sandbox execution

The reference cycles use dedicated simulated accounts and one lot per order.
The reference script retains broker order state, executed operations, actual fees
and account snapshots. The Rust example sends both orders through
`SandboxOrderClient`, reopens its journal between orders and emits native
`FillReport` values. It reconciles one complete trade per order. Use the same
capture directories for offline replay.

```bash
python/.venv/bin/python examples/live/russian/sandbox_reference_cycle.py \
  capture bond /tmp/tbank-bond-reference /path/to/sandbox-token
python/.venv/bin/python examples/live/russian/sandbox_reference_cycle.py \
  native-input bond /tmp/tbank-bond-reference /tmp/tbank-bond-input /path/to/sandbox-token
cargo run -p nautilus-russian --example sandbox_class_cycle -- \
  /tmp/tbank-bond-input /tmp/tbank-bond-native /path/to/sandbox-token
python/.venv/bin/python examples/live/russian/sandbox_reference_cycle.py \
  native-checkpoint /tmp/tbank-bond-input /tmp/tbank-bond-native /path/to/sandbox-token
cargo run -p nautilus-russian --example sandbox_class_cycle -- \
  /tmp/tbank-bond-input /tmp/tbank-bond-native --replay
python/.venv/bin/python examples/live/russian/sandbox_reference_cycle.py \
  native-replay /tmp/tbank-bond-input /tmp/tbank-bond-native
```

The other scenarios use `fund`, `currency`, `metal`, `future` and `option`.
Use `--ticker` on capture or native input to select a current contract on the
same board. The samples cover upfront-premium cash-settled options. The futures
operation payment is notional. The example verifies the booked fee and the
observed wallet movement for the short test window. It does not model settlement
across a clearing boundary.

The fund and share example exercises the full `LiveNode` path. Supply a dedicated,
initialized PostgreSQL cache database through a JSON file with
`host`, `port`, `username`, `password` and `database`.

```bash
python/.venv/bin/python examples/live/russian/sandbox_fund_cycle.py \
  trade /tmp/tbank-fund-live --token-file /path/to/sandbox-token --postgres /path/to/postgres.json
python/.venv/bin/python examples/live/russian/sandbox_fund_cycle.py \
  restart /tmp/tbank-fund-live --token-file /path/to/sandbox-token --postgres /path/to/postgres.json
python/.venv/bin/python examples/live/russian/sandbox_fund_cycle.py \
  replay /tmp/tbank-fund-live
```

The default cycle trades one lot of OBLG with market orders. For a new
share cycle, add `--family share --ticker SBER --limit-offset-ticks 10`
to the trade command and use a separate output directory and database.
The DAY buy limit sits ten ticks above the best ask and the sell limit
ten ticks below the best bid. Zero selects the best opposite quote.
An unfilled limit can remain open after the example stops. Inspect the
sandbox account before recovery.

The strategy waits for the execution client and the updated cash balance
on fresh quotes before sending a reduce-only sale. The same
`FundCycle.configure` accepts a backtest account and instrument with no
live clients. The `resume` phase can close one retained buy with confirmed
costs. Recovery uses the saved instrument and order policy.

For a bond, currency pair, gold instrument, future or upfront-premium cash-settled
option, the same execution factory selects a scoped client for one verified
instrument on a dedicated sandbox account. The starting account must be flat
with reconciled RUB deposits. The client admits whole-lot DAY and IOC limits,
checks sales against owned quantities and checks purchases against broker
capacity for the full order. It recovers fills using the retained journal
and the actual trade IDs from broker operations. It reconciles the complete
broker operation window, positions, fees and reported wallets before admitting
further commands. The futures route also
checks the collateral block against WithdrawLimits. Reported-only accounts use
broker cash as authority. A native bond position tracks quantity, clean quotes
and fees, while monetary bond valuation requires dated dirty prices.

For this dedicated bond account the normal Rust and Python Portfolio queries
use a reconciled `AccountState`. The client replays executed trades against
dated terms, allocates clean and accrued basis on partial sales and compares
the result with cash since the opening deposits. `realized_pnl` includes
fees, completed cycles and confirmed coupon credits. `unrealized_pnl` compares
the remaining dirty cost with the broker's current clean price plus accrued
interest. `net_exposure` uses that same dirty mark. Account, instrument,
quantity and final trade must agree with the cached net position.

A missing or stale mark, a mismatch with the broker's bond total, an isolated
price override or an unsupported conversion leaves open-position valuation
unavailable. Query the account for a new observation. A missing mark does
not invalidate settled income. These queries require no extra strategy
callbacks. In a strategy, `self.portfolio.bond_mark_values(account_id)`
returns `(clean, accrued)` as two `Money` values, or `None` without a complete
breakdown. Their sum gives the dirty bond value. The Rust method takes an
`&AccountId`. For aggregate equity, check `snapshot.is_stale` and
`snapshot.unpriced_instruments` before using the result.

The production cash client values each eligible fixed-nominal RUB issue in
the reconciliation scope, including holdings outside the order scope. It
matches the sum of clean or dirty values to the broker bond total and checks
the entire portfolio against cash and securities. Missing final fees defer
valuation of the affected issue. With unchanged holdings, wallet and journal,
automatic refresh reuses settled cost and income and replaces the marks.
A balance change or an explicit account query requires history reconciliation.
Before the first local order, a new confirmed coupon can extend the journal
baseline only if earlier operations, orders and holdings are unchanged and
the coupon exactly accounts for the cash increase. After local trading starts,
the journal stores subsequent credits separately from the opening wallet.
A replay that drops a confirmed credit or changes its issue or amount blocks
reconciliation. Multi-issue coverage has
been exercised with synthetic broker observations. The dedicated sandbox
account covers one issue.

```bash
python/.venv/bin/python examples/live/russian/sandbox_class_live.py \
  init /tmp/tbank-live-bond --kind bond --token-file /path/to/sandbox-token
for phase in buy sell restart; do
  python/.venv/bin/python examples/live/russian/sandbox_class_live.py \
    "$phase" /tmp/tbank-live-bond --token-file /path/to/sandbox-token --postgres /path/to/postgres.json
done
python/.venv/bin/python examples/live/russian/sandbox_class_live.py \
  replay /tmp/tbank-live-bond
```

Use the same PostgreSQL database and journal for all three phases of one
scenario, and a separate empty database for each new account. Other values of
`--kind` are `currency`, `metal`, `future` and `option`. Set `--ticker` during
`init` to select an active contract on the same board when the default future
or option expires. Set `--lots 3` during `init` for a three-lot cycle. The
default is one lot. Later phases read the recorded size and check all
trades against the order quantity. The example stops on a partial cycle
and requires reconciliation before the next leg. The `sell` phase starts
a new node and verifies the open quantity before closing it. The `restart` phase
reopens the flat account and compares actual fills and fees without submitting
orders. With `--observe`, a buy or sell phase can recover a previously filled
leg without submitting another order. If a timeout interrupted the broker
snapshot after a native fill was saved, `--observe` verifies that the
recovered native state is identical before collecting missing responses.
The example retries timeouts only for read-only Get methods.

For explicit NETTING routing, pass the strategy's `netting_position_id`
to `submit_order`. The class client accepts a targeted entry only when
the position is flat. Set `reduce_only=True` and pass the same ID on
the exit. The adapter checks strategy ownership, opening fills and
broker holdings before admitting a sale. T-Bank receives a regular
limit order. The journal stores the local reduction target and recovery
checks it against the native cache. This protection relies on exclusive
account ownership and a single working order.

After a completed restart, use the same account, journal and PostgreSQL
database to run a second cycle with a different size. The example verifies
the earlier buy and sell against retained venue IDs, checks the previous
restart and stores each subsequent checkpoint under its cycle number.

```bash
for phase in buy sell restart; do
  size=()
  if [ "$phase" = buy ]; then size=(--lots 3); fi
  python/.venv/bin/python examples/live/russian/sandbox_class_live.py \
    "$phase" /tmp/tbank-live-bond --cycle 2 "${size[@]}" \
    --token-file /path/to/sandbox-token --postgres /path/to/postgres.json
done
python/.venv/bin/python examples/live/russian/sandbox_class_live.py \
  replay /tmp/tbank-live-bond --cycle 2
```

On December 15, 2026 the sandbox account for `SU26238RMFS4-TQOB.MOEX`
completed a second cycle with three lots. A timed-out observation after
the purchase was recovered with `--observe`. The two clean quotes were
49.922 and 49.918 percent. The two commissions totaled RUB 1.4976. Cash
fell from RUB 299,999.48101 to RUB 299,997.86341. The restart and two
additional reconciliations agreed on zero remaining units, zero blocks
and no open orders. These are broker cash and custody observations.

To recover a working DAY limit, restart LiveNode with the same cache and
order journal. One unfilled class order can remain open when the request ID,
limit, native ownership and broker reservations agree. Use the normal strategy
order query and cancellation methods. An unconfirmed reservation or active
partial fill requires reconciliation before restart. The client rejects
new submissions until the working order closes. Use `QueryAccount` to
request a fresh account observation, including locked balances.

The class client checks executed broker operations against positions, cash and
the durable order journal. It preserves the exact accrued interest and dirty
payment for each bond operation. It credits an executed coupon and applies executed
variation margin credits and debits to reported cash. Portfolio indicative
and scheduled variation margin are exposed separately in account-state
metadata. They do not change the cash balance or replace a clearing price.

A sandbox futures account can receive a variation margin posting with
explicitly empty security identifiers. The client records that posting
under its broker operation ID with `instrument_id: null` in
`tbank.lifecycle.v1`. This requires a previously executed trade, an
executed RUB debit or credit, zero quantities, no child operations,
and matching cash and custody. Partial instrument identities fail
reconciliation. The cash change belongs to the account and cannot be
used to derive a clearing price or per-contract PnL.

An identified cash-settled premium option expiration must include the complete
closed quantity and an exact RUB payment. The client matches them to retained
trades and independent broker inventory. The execution engine closes the native
position without synthesizing an order fill. It restores the same close and
cash on the next launch. Unknown postings, custody changes, corrections to
retained postings, and physical deliveries require explicit reconciliation.

Use the read-only `reconcile` phase after a retained buy, or after a complete
buy and sell. It compares current custody, cash and broker operations after
the new process has loaded the original database and journal.

```bash
python/.venv/bin/python examples/live/russian/sandbox_class_live.py \
  reconcile /tmp/tbank-live-bond --label reconcile-followup \
  --token-file /path/to/sandbox-token --postgres /path/to/postgres.json
python/.venv/bin/python examples/live/russian/sandbox_class_live.py \
  replay /tmp/tbank-live-bond --label reconcile-followup
```

Set `--wait-secs` when collecting a reconciliation snapshot to keep the node
running without sending orders. The bond check also captures the dated accrued
interest and coupon calendar.

#### Recover a sandbox derivative without current market data

For a previously traded future or cash-settled premium option, use
`TBankSandboxDerivativeRecoveryConfig::new` in Rust or
`TBankSandboxExecutionClientConfig.for_derivative_recovery` in Python with the
usual sandbox execution factory. Configure the original cache database and
omit the market data subscription for the unavailable market. The same strategy
can query its account and position. The client refuses order submission,
amendment and cancellation, including when the listing becomes available again.
Restart with the ordinary verified configuration to resume trading.

Keep the exact bytes of the original `OptionBy` or `FutureBy` instrument object and the
single dated terms publication containing its SHA-256 digest. The client
checks the archived reference against the manifest and native contract,
including the strike, multiplier and lifecycle. Recovery requires the
original account, an established journal with a fill and terminal orders,
and current broker order, account and operations responses. A missing
listing alone never creates a settlement or changes custody.

```bash
python/.venv/bin/python examples/live/russian/sandbox_class_live.py \
  reconcile /tmp/tbank-live-option --retained-derivative --label reconcile-retained \
  --token-file /path/to/sandbox-token --postgres /path/to/postgres.json
```

T-Bank Sandbox does not issue coupon payments. Calendar and accrued-interest
reference data remain available through `GetBondCoupons` and
`GetAccruedInterests`. The positive and negative variation-margin postings and
cash option expirations also have deterministic tests. A venue test of those
postings requires an actual broker operation with the corresponding type.
An active position, an indicative figure or a contract date alone is
insufficient evidence that the broker settled it.

[T-Bank Sandbox](https://developer.tbank.ru/invest/intro/developer/sandbox) ·
[Broker operation types](https://developer.tbank.ru/invest/api/operations-service-get-operations-by-cursor)

#### Sandbox settlement acceptance

On December 15, 2026 two fresh LiveNode processes per account loaded isolated
copies of the saved PostgreSQL databases and original journals. Both recorded
snapshots per account passed offline replay. These were read-only sandbox
checks. No new orders were sent.

- [x] Confirm the variation margin debit on the account that traded
  `MXZ6-SPBFUT.MOEX`. The unfiltered broker history contained one executed
  `OPERATION_TYPE_WRITING_OFF_VARMARGIN` at 2026-12-11T21:00:32.683887Z.
  The broker omitted the contract identifiers. The account-level debit
  reduced RUB 299,778.4125 by RUB 25 to RUB 299,753.4125. Both restarts
  retained the same posting ID and balance in PostgreSQL. Scheduled margin
  returned to zero. There were no positions, open orders or cash blocks.
- [x] Recover the open `SR330CX6-SPBOPT.MOEX` position when the current
  instrument lookup returns HTTP 404. Both restarts confirmed one lot,
  RUB 299,946.323175, no open orders and no cash blocks.
- [ ] Confirm an executed positive option payout. The latest history contains
  the purchase and commission, with no expiry posting. The retained
  reference gives December 16 at 19:00 Moscow time as the last trading
  time. After settlement, repeat reconciliation in two fresh processes
  and replay both snapshots. Check the same operation ID, exact cash
  change, zero position and absence of open orders and blocks.

The exchange windows are reference dates. The account debit does not
establish a contract-level clearing price. A positive option payout
requires a corresponding executed broker operation.

[MOEX clearing schedule](https://www.moex.com/ru/derivatives/unified-trading-session) ·
[MOEX option settlement](https://www.moex.com/msn/ru-stock-options-faq)

The direct MOEX scenarios below require the exchange-assigned UAT profile.
The profile owner should supply the approved network path, FAST templates and
channel assignments, transactional session identities, and enabled boards and
permissions. Include ASTS Bridge and Plaza II read permissions where the UAT
profile supports them. Record the actual board, session and permitted order
operations in each acceptance result.

| Market                           | Instruments                                 | Data               | Order and reconciliation interfaces       |
| -------------------------------- | ------------------------------------------- | ------------------ | ----------------------------------------- |
| MOEX ASTS equity and bond market | Shares, funds, bonds                        | FAST ASTS          | MFIX Transactional and ASTS Bridge        |
| MOEX ASTS FX market              | Currency spot                               | FAST ASTS          | MFIX Transactional and ASTS Bridge        |
| MOEX SPECTRA                     | Futures, options                            | FAST SPECTRA       | TWIME and Plaza II                        |
| T-Bank Invest API sandbox        | Instruments admitted by the sandbox profile | Invest API streams | Sandbox order, execution and account APIs |

For each MOEX profile, verify a limit order through placement, amendment,
partial fill and cancellation of the remainder. Disconnect with an active
order and compare the recovered open orders, executions, positions and
available limits with the exchange. Where the profile exposes both feed legs,
check duplicate suppression, loss on both legs, recovery and session rollover.
Verify that strategy-visible data stays invalid while a gap remains.

For T-Bank, use a dedicated sandbox account. The gRPC client uses platform
and bundled trust roots. When the endpoint presents a Russian Trusted CA chain,
configure the official root for the test process and keep hostname verification
enabled. Compare order state, operations, positions and cash after restarting
with outstanding orders or executions.
Record the release SHA and environment with each run. MOEX certification
requires the exchange's own procedures and acceptance results.

- [MOEX ASTS interfaces](https://www.moex.com/a1520)
- [MOEX SPECTRA interfaces](https://www.moex.com/a1558)
- [MOEX certification procedure](https://www.moex.com/files/4qg0gqtzcxkep68687ah1bwq5e)
- [T-Bank sandbox service](https://developer.tbank.ru/invest/api/sandbox-service)

## Continuous sandbox observation

Use a dedicated sandbox account after a successful flat cycle with
`sandbox_class_live.py` or `sandbox_fund_cycle.py`, including restart. Keep its PostgreSQL database running and reserve the
journal for a single node. From the repository root with the Python development
environment installed, run the following command using private local paths.

```bash
python/.venv/bin/python examples/live/russian/sandbox_soak.py "$CYCLE" \
  --token-file "$SANDBOX_TOKEN_FILE" --postgres "$POSTGRES_CONFIG"
```

The observation window defaults to seven days. Use `--seconds 65` for a smoke
test. The observer subscribes to quotes and reports RSS, quote counts and
maximum receipt delay every 30 seconds. Delay includes local clock skew.
Samples record the source trading status and seconds without a quote.
The observer keeps its subscriptions open across exchange breaks so the
data client must restore the stream itself. Every 15 minutes a worker
compares the native checkpoint against broker
cash, positions, open orders, fees and fills. Checkpoints contain private
account data. Protect stdout, stderr and the cycle directory. Replay a saved
checkpoint with `sandbox_class_live.py replay "$CYCLE" --label "$LABEL"`.

Review elapsed time, sample gaps, reconnects and audit failures before accepting
a run. A failed check stops observation. Preserve the journal and snapshots,
investigate the discrepancy and start a fresh continuous window after recovery.

## Confirmed clearing exports

Use Rust `nautilus_russian::moex::read_futures_clearing` or Python
`MoexHistoryClient.read_futures_clearing(archive, expected, bindings_json, as_of_ns)`
to import a trusted, normalized
[FORTS_CLR_REPL](https://docshub.moex.com/docs/protocols/derivatives/plaza2/plaza2_gate_specification/forts_public_overview/forts_clr_repl)
projection. Rust returns a validated `FuturesClearingSession`. Python returns
the same session as JSON. The caller authenticates the gateway and provides
the independently pinned SHA-256 of the exact UTF-8 bytes. The decoder does
not connect to CGate. Exclude intermediate replicas, cancelled rows and
unrelated contracts at the exporter. Export a completed, consistent snapshot
only after receiving the matching `clearing_data_ready` event.

The following synthetic example uses integer Unix nanoseconds for the
gateway receipt and the exchange event time. Normalize the gateway's local
times with the exchange timezone, preserve the original trade and clearing
dates separately and use decimal strings for all three financial fields.

```json
{
  "stream": "FORTS_CLR_REPL",
  "received_ns": 1750060000000000000,
  "sys_events": {
    "event_type": 3,
    "message": "clearing_data_ready",
    "sess_id": 321,
    "event_id": 789,
    "server_time_ns": 1750059999999999999
  },
  "fut_sess_settl": [
    {
      "sess_id": 321,
      "date_clr": "2025-06-16",
      "isin": "SBRF-9.25",
      "isin_id": 102,
      "settl_price": "31020",
      "swap_rate": "0",
      "index_div": "0"
    }
  ]
}
```

Pass a separate contract inventory derived from authenticated reference
data. The example uses a dated linear contract.

```json
{
  "sess_id": 321,
  "trade_date": "2025-06-16",
  "date_clr": "2025-06-16",
  "instruments": [
    {
      "isin": "SBRF-9.25",
      "isin_id": 102,
      "secid": "SRU5",
      "terms_id": "dated",
      "formula": "PriceDifferenceCurrentPointValue",
      "contract": "dated"
    }
  ]
}
```

For a perpetual contract replace `"dated"` in the `contract` field with
`{"perpetual": <PerpetualSpecification>}`. The dated specification must
declare the underlying units per contract, midpoint rule, availability and
source digest. Use only contracts whose exported adjustments are RUB per
underlying unit. Preserve explicit zeroes. A missing adjustment cannot be
interpreted as zero. Each row must match both gateway identifiers, the
session and the clearing date. The returned session uses the original
receipt time for availability and posting. Never substitute this time for
the economic position cutoff. The caller must establish the correct
position entitlement before applying the session.

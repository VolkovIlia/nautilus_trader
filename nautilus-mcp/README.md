# Nautilus MCP

This server loads a local Russian adapter catalog audit. It defaults to read-only
access. Operators can enable research jobs, sandbox observations,
read-only production account checks and one preconfigured paper strategy.
Execution uses a local simulated venue.
The server cannot submit orders to a broker. The workflow inventory in `acceptance.toml` separates native entry
points, current MCP tools and pending real-world events. A missing operation is an
open gap. Scope lists describe the factory boundaries at the baseline, without
certifying individual accounts or instruments.

## Run locally

Use the integration wheel in `python/.venv` and install the optional server dependencies
from the repository root. Start with a trusted copy of the nine JSON captures from
the adapter's `catalog_audit capture` example. Replay replaces the two audit outputs
in that copy. Older exports without a FIGI column need a fresh replay.

```bash
uv pip install --python python/.venv/bin/python -e nautilus-mcp
cargo run --locked -j 2 -p nautilus-russian --example catalog_audit -- replay /path/to/copy
python/.venv/bin/python -m nautilus_mcp.server /path/to/copy/catalog-grid.jsonl
```

Append `--parquet /path/to/catalog` to enable native MOEX intraday LAST bars
and file coverage. Only server-configured paths are used. Query times are strings of
UTC nanoseconds with an inclusive start and exclusive end on ts_init. File ranges
can include gaps. Tick prices use the original quotation units. Instrument lot sizes
and bar volumes are in instrument units. Current reference terms cannot establish
historical eligibility.

## Streamable HTTP

Run `python/.venv/bin/python -m nautilus_mcp.remote /path/to/settings.toml`.
Supply an external OAuth issuer, its pinned RSA verification key, a TLS certificate
and a private key. Use separate files for these keys. Configure the issuer for signed
RS256 access tokens of type at+jwt with the exact resource audience, expiration,
issue time, client_id, subject and read scope. The service defaults to loopback.
Configure bind explicitly for a network listener. Example settings follow.

```toml
issuer = "https://issuer.example"
resource = "https://localhost:8443/mcp"
public_key = "/etc/nautilus/issuer.pub"
certificate = "/etc/nautilus/server.crt"
private_key = "/etc/nautilus/server.key"
readers = ["operator-subject"]
catalog = "/data/reference/catalog-grid.jsonl"
parquet = "/data/history"
```

Check `system.version` for the installed package version and catalog SHA-256.
Compare `system.capabilities` with `nautilus://acceptance/matrix`. To rotate keys
or replace a snapshot, stop the server, update the operator configuration and
restart. Restore the prior configuration and matching audit file to roll back.
Keep the source capture, grid export and configuration outside the repository.

Run `python/.venv/bin/python -m pytest tests/mcp` to check the native inventory,
stdio and HTTP authentication, tool schemas, ambiguous identities and Parquet
round trips. The HTTP test uses an in-process ASGI client. It does not certify
a deployed TLS endpoint or an external OAuth server.

## Scoped acceptance reports

Run `python/.venv/bin/python -m nautilus_mcp.evidence GRID MANIFEST ARTIFACTS`
with a trusted operator-reviewed JSON manifest. Generate its schema with
`Scope.model_json_schema()` from `nautilus_mcp.evidence`. Use a separate manifest
per account alias, environment, instrument, board, catalog digest and build SHA.
Supply the class explicitly since currency and metal listings share a broker family.
Under `results`, provide the operation name and a record containing its status
and the SHA-256 of a redacted artifact stored under that digest in ARTIFACTS.

The offline report checks artifact integrity and lists missing operations and
pending events. The `unverified` list includes operations without a matching
environment verification. The `unconfirmed_production_events` list tracks
real-world events by instrument class, including when a sandbox test passed.
A reviewed production verification covers only the specified scope. The
operator must verify the meaning and provenance of each
artifact. A report grants no execution privileges. Keep manifests private.

## Reference data

Replay the capture with the current Rust example to populate specifications.
Use `instruments.specification` with a UID for published terms, including
nominal currency and amount, maturity, contract size, strike and settlement style
where supplied. Monetary amounts and constituent weights retain decimal strings.
`market.index` returns the published index composition. An empty composition
means the capture supplied no constituents. MOEX indices resolve as `data_only`
and allow historical bar queries without assigning a synthetic lot or tick.

`derivatives.chain` takes an underlying position UID, the family `Options` or
`Futures`, and an optional UTC expiry date. Use `key=broker_label` for an exact
basic asset name when the broker omits a position UID. Labels may cover different
assets. Results include expired contracts and page by offset in groups of 50.
A reference match never grants trading permission.

## Single-use sandbox accounts

Enable `--sandbox-admin FILE` for stdio or set `sandbox_admin` to a TOML file
in the HTTP configuration. Use a private directory with one durable journal
per sandbox administration deployment. Keep the token file, journal and
configuration separate. A minimal plan follows.

```toml
token_file = "/private/demo.token"
journal = "/private/demo.db"

[slots.trial]
name = "research_trial_01"
funding_kopecks = 100000
local = true
operators = ["researcher"]
```

Set `local` only for a trusted stdio operator. HTTP callers must be readers
listed in the slot's `operators` with both `read` and `sandbox_admin` scopes.
Check `system.configuration.sandbox_admin_aliases` and the granted tools in
`system.capabilities`. This grant permits administration only. Configure
account observations and trading permissions separately.

Call `sandbox.create` with `{"request":{"alias":"trial","idempotency_key":"open1"}}`.
Check `planned_kopecks` in the creation receipt. For `sandbox.fund` use the same
alias with a fresh key and confirm the exact amount inside `request` with
`"expected_kopecks":"100000"` for this example. The server deposits
the configured amount once and returns the resulting RUB balance in nanounits.
An administrator can use `sandbox.close` with another key on an empty managed
account after stopping all writers. Remaining simulated cash also prevents
closure. Each slot permits one creation, one deposit and one closure.
The server never adopts existing accounts.

Retry an identical command with the original identity and key for a saved
receipt. The journal stores broker IDs privately. A missing confirmation
blocks further changes to that slot, including after a restart. Preserve the
journal and reconcile with the broker using the native sandbox account APIs
before operator recovery. Never clear a reservation or switch journals to
repeat a deposit. Use a new name and alias for the next trial.

## Staging historical bars

Point `--parquet` at a private, existing local staging directory and enable
`--catalog-write` for stdio. For HTTP set `parquet`, include each writer in
both `readers` and `catalog_writers`, and grant both `read` and `catalog_write`
OAuth scopes. Check `system.capabilities.catalog_write` before writing.
Use a separate immutable snapshot for research workers. Only these MCP servers
may write to the staging directory. The filesystem must support hard links,
atomic replacement and durable flushes. Preserve the private
`.bar-publications.sqlite` journal with the data for recovery and source evidence.

Call `catalog.import` with a unique MOEX `instrument_id`, `interval`
(one of the supported intraday periods), `artifact` and `idempotency_key`. Pass the complete
result of a trusted `catalog.export` as the artifact. SHA-256 checks integrity.
The operator must establish source authenticity. Each export covers at most
one day, 1,440 bars and 524,288 characters. Each staging series holds at most
250,000 bars. Retry the same request with the same key to recover its receipt.
Keys belong to the HTTP issuer, subject and client together, or the local
stdio service. Never pass filesystem paths or tokens in a tool call.

To fetch share history directly, configure `--sandbox-data-token-file` and
`--repair-delay-ns 1000000000` (HTTP keys `sandbox_data_token_file` and
`repair_delay_ns`). This example models one second of replay latency.
Use a delay from zero up to but excluding one minute. Actual receipt times
are unknown. Supply an artifact with `first_close_ns` and `last_close_ns`
as inclusive UTC event times in nanosecond strings spanning at most one
day of candles. The server verifies the listing, lot and tick before replay.
For TQBR shares, SPBFUT futures and SPBOPT options set `source="moex_iss"`
inside the import artifact or as a
top-level argument to `market.gap_repair`. The default is `tbank_sandbox`.
The journal retains the selected source's original archive alongside the
receipt. Changing source requires a new key. No automatic fallback occurs.

For ISS derivatives the service checks the RFUD or ROPD instrument card and
trading dates. Volume counts contracts. An expired SPBFUT listing without
a broker tick requires a unique operator-provided native futures definition
in staging. Its grid and lifetime apply to ISS imports only. Current reference
data alone cannot establish point-in-time contract terms.

To publish from an HTTP native research server, set `catalog_staging` to a
separate existing directory with trusted native instrument definitions.
Keep `parquet` as the original read-only research catalog. Grant the writer
and research permissions separately. Share the queue directory with the
native worker, including its `catalog-revisions` subdirectory. Monitor free
space there. Each distinct publication copies up to 2 GiB of selected files.

Call `catalog.publish` with `data.series` containing the staged bars and
optional inclusive `data.start_ns` and `data.end_ns` in receipt time. The
result pins the common window, instrument definitions and overlapping files.
Pass the returned `catalog_revision`, `series`, `start_ns` and `end_ns`
inside `data` to `research.preflight_v2` and `backtest.create_v2`. Publication
requires native specifications. It does not create historical margin terms,
clearing calendars or missing book events. Further imports and gap repairs
leave published copies and the default research catalog unchanged.

With online replay enabled, publication resolves missing equities through
the T-Bank provider. For RFUD share and currency futures quoted in RUB per
lot or unit and European cash-settled ROPD premium options on shares, the
service checks the ISS card against the broker grid, underlying and expiry.
It preserves the observation timestamp and flags retrospective specifications
in the result. Static futures replay excludes the final trading day when
only a date is known. Point quotations require separate monetary tick terms.
A failed publication returns an MCP error with `code` and `reason`.
Pre-existing instrument definitions and published snapshots stay unchanged.

The default `contract_model="observed"` preserves the receipt time. Risk
checks deny derivative orders before that observation. For a hypothetical
execution test, pass `contract_model="static_at_start"` alongside `data` to
`catalog.publish`. This produces a separate revision that assumes constant
terms for automatically resolved contracts at the first receipt in the panel.
It retains the original card digest and observation time. The preflight and
reports flag hindsight. Do not use such runs as evidence of historical
performance or margin feasibility.

For SPBFUT research, `catalog.publish` also accepts an optional `status_panel`:

- `{"model":"moex_main_20260323"}` reconstructs the scheduled open for one
  weekday within the [MOEX main session](https://www.moex.com/n95317?nt=107)
  from 23 March 2026. Verify the trading date separately. This assumes
  continuous trading and cannot reconstruct holidays or unexpected halts.
- `{"model":"archive","events":[...]}` imports caller-supplied transitions.
  Each entry needs `instrument_id`, `action` (TRADING, HALT, PAUSE, SUSPEND or
  CLOSE), string UTC nanoseconds `ts_event` and `ts_init`, and `source_sha256`.
  Include the initial state at the first receipt for each leg. Subsequent
  receipts must increase. Source hashes are declarations by the caller.

Use `catalog.series(kind="status", catalog_revision=...)` to inspect these
inputs. Keep all returned series in the specified order. Preflight warns
about absent statuses and definitions received after the start. A completed
job can still contain denied or rejected orders. Check `denied_orders`,
`denial_reasons`, `rejected_orders` and `execution_valid`. New native runs also
invalidate execution when matching skips events for precision mismatches,
the kernel reports a shutdown or a settlement is unresolved. Inspect
`skipped_precision_mismatch`, `shutdown_reason` (first 1,024 characters)
and `unresolved_settlements`. A deliberate early stop also prevents a
full-period PnL comparison. Archived runners can lack these checks.
Check fills and remaining exposure separately.

For a published clearing scenario choose the entire `series` list, revision
and calendar digest returned by `research.moex_calendars`. A `bar_envelope`
panel includes one-minute or hourly bars, statuses and modeled one-lot
quotes. Keep the interval from the pinned calendar. Its
`source_revision` identifies the original bar panel. Use the scheduled
L3 configuration below. The fill count is reported as modeled.

`catalog.import_range` takes `instrument_id`, `interval`, `idempotency_key`
and a `window` with `first_close_ns`, `last_close_ns` and `source`.
It splits up to 366 days into consecutive windows and retries transient
failures twice. Repeat the identical request after an interruption. The
inserted count includes cached receipts. Review empty windows separately.

For `market.gap_repair`, replace the artifact with `left_ns` and `right_ns`
from two stored boundary candles. Use `ts_event` for both. The source must
confirm the boundaries and existing observations, including `ts_init`.
Imports add disjoint ranges. Repair can also fill a gap within one canonical
Parquet file. Split larger requests at file boundaries. Review `market.bars`
and `research.data` afterwards. Missing trading intervals can remain empty
when the broker supplies no observations.

## Archived events

Set `--parquet` for stdio or `parquet` for HTTPS. Start with
`catalog.series(kind="bars")`. It returns up to 100 accessible series
per page. Increase `offset` by 100 until a short page arrives. Set
`include_coverage=true` to get the earliest and latest file timestamps
(`first_ns`, `last_ns`, inclusive UTC nanosecond strings) and `interval_count`
for each series. A zero count with null bounds means no dated file ranges
were found. This query reads catalog metadata only. Use the same
`kind` and `instrument_id` in `catalog.coverage`. Include `interval` only for
bars. Other kinds are `quotes`, `trades`, `depth`, `status`, `greeks` and
`funding`. A file range can contain gaps. The separate `archives.list` tool
requires permission to read private order journals.

For daily MOEX settlement archives, set `--settlements /data/index.json`
or the HTTPS setting `settlements`. This read-only source works offline
without a broker token. Use `catalog.settlements` with optional `board`
and `secid` filters. Advance `offset` by 100 until a short page arrives.
The index lists requests, including empty windows. Fetch each observation
with `derivatives.settlements(archive_sha256=...)`. Pass `as_of_ns` for
a replay cutoff. A later receipt rejects the whole page. The receipt time
of a retrospective download cannot prove earlier availability.

For one series across multiple pages, call `derivatives.settlement_series`
with `board`, `secid`, inclusive Moscow dates `start` and `end`, and the UTC
receipt cutoff `as_of_ns`. Each row includes the selected mark, receipt,
source and archive digests. The native selector preserves missing prices
and rejects ties between different latest revisions. Missing dates are
omitted. A request spans up to 366 days, 64 pages and 32 MiB. Check the
contract listing dates before using a reused symbol.

List currency request windows with `catalog.fixings`. Filter by optional
`base` and advance `offset` in steps of 100. The manifest includes all indexed
requests, including those received after a simulated time.
For offline currency rates use `derivatives.indicative_series` with
`base` (for example `USD`), `start`, `end` and `as_of_ns`. The same range
and size limits apply. The result retains each fixing time separately.
Missing rates are omitted. Check `pages` for the visible request windows.
A page with `page_rows=0` records an empty exchange response. A missing
page means no matching receipt was visible at the cutoff. The row count
covers the entire source page before date filtering or revision selection.
Use `MoexHistoryClient.indicative_archive`
for completed dates. Store the bytes alongside settlement pages and add
a record with `base`, `start`, `end` and `archive_sha256` to the same index.
Currency entries are excluded from `catalog.settlements`.

To prepare a snapshot, use `MoexHistoryClient.futures_archive` for RFUD
or `option_archive` for ROPD. The Rust client is `MoexIssClient`.
Each call takes a SECID and two inclusive Moscow dates and returns a
digest and bytes. Save the bytes beside the index as `<digest>.issday`.
Pin the trusted index separately from the data and restart the server
after changing it. The JSON array contains records of this form.

```json
[
  {
    "board": "RFUD",
    "secid": "USDRUBF",
    "start": "2026-12-01",
    "end": "2026-12-30",
    "archive_sha256": "<64 lowercase hexadecimal digits>"
  }
]
```

Reads revalidate the digest, request and original ISS response. Inspect
the historical contract terms before assigning a reused SECID to a broker
UID. RFUD swap amounts and ROPD marks retain the same exchange units as
the on-demand methods described below.

Use `derivatives.contract_funding` for retrospective RUB funding on a
perpetual RFUD archive. Supply its `archive_sha256` and a list of up to
31 independently confirmed specifications. Each item requires `secid`,
inclusive Moscow dates `start` and `end`, integer `units_per_contract`,
`available_at` as a UTC nanosecond string and `source_sha256`. Specify
`midpoint` only with a documented tie rule. The default `reject` stops on
an exact half-kopeck. Alternatives are `nearest_even` and `away_from_zero`.

Each observation must match exactly one specification. The optional
`as_of_ns` cutoff checks both the RFUD receipt and the input publication
clocks. Verify contract identity independently. The caller supplies the
historical terms. The server checks their consistency and cannot authenticate
them from a digest alone. Positive `funding_kopecks` debit a long. These
amounts exclude dividend adjustments.

Use `derivatives.indicative_position` to estimate the opening position
component of variation margin. The read-only tool takes one `position`
object. Supply `instrument_id`, `treatment` (`future` or `margined_option`),
signed integer `contracts`, the original tick `currency` and an `as_of_ns`
replay cutoff. Use UTC nanosecond strings for all clocks.

For each of `previous` and `current`, pass the `archive_sha256` from
`catalog.settlements`, Moscow `trade_date`, valuation instant `effective_ns`,
and independently verified terms for that instant. Include `price_increment`
and `tick_value` as decimal strings, the terms digest `source_sha256` and
its publication clock `available_at`. Verify that both marks belong to
consecutive sessions of one issue. The server requires adjacent rows
within a page or across two contiguous page windows.

For foreign ticks pass one complete `derivatives.indicative_series` row as
`fixing`. The server rereads the indexed bytes, selects the latest revision
visible at the position cutoff and checks every field. The response sets
`fixing_archive_verified` to true only for this check. A live
`derivatives.indicative_rates` row with its `base` currency and no archive
digest remains a caller assumption. Omit `fixing` for RUB. The native calculation converts both prices with the current
fixing, rounds each price to kopecks, then applies the signed position.
The result includes the caller's assumptions and the latest receipt or
publication time. The operator index does not authenticate caller-supplied
contract terms. The estimate excludes funding, trading activity and fees.
Use `derivatives.variation_margin` for actual recorded postings when
authorized.

With a Parquet catalog configured, use `market.quotes`, `market.trades`,
`market.depth`, `market.status` and `derivatives.greeks` for native records.
Supply a unique MOEX instrument ID and UTC nanosecond strings for `start_ns`
(inclusive) and `end_ns` (exclusive). The range filters `ts_init` and spans at
most 60 seconds. Read an immutable snapshot when paging by zero-based `offset`
in increments of 100. Empty results indicate no archived rows in the range.
Concurrent prints retain their individual trade IDs. Prices, sizes, nanosecond
times and sequence numbers are decimal strings. Greeks use the native floating
point convention reported with each observation. Use `derivatives.funding`
with the same paging rules for up to 31 days per request. Rates and the
optional next funding timestamp come directly from archived updates.
An empty series provides no evidence of a zero rate.

### Read published revisions and replay multiple streams

Pass the same `catalog_revision` to `catalog.series`, `catalog.coverage`,
`market.bars`, `catalog.export`, `research.data` and the archived event
tools above. Remote access to published revisions requires research access.
Omitting the revision selects the configured default catalog. Obtain the
revision from the desired stream in `market.record_status` or from
`catalog.publish`. For a recording, keep exchange and REST revisions
separate. Check `data_source` before using the panel.

Use `market.replay` to inspect up to eight channels in one 60-second
receipt window. For example, pass the following fields together with
the relevant revision when reading a publication.

```json
{
  "streams": [
    {"instrument_id": "SBER-TQBR.MOEX", "kind": "status"},
    {"instrument_id": "SBER-TQBR.MOEX", "kind": "quotes"},
    {"instrument_id": "AFLT-TQBR.MOEX", "kind": "depth"},
    {"instrument_id": "AFLT-TQBR.MOEX", "kind": "trades"}
  ],
  "start_ns": "1700000000000000000",
  "end_ns": "1700000060000000000"
}
```

Each event references the zero-based stream index. Counts cover the full
window and include silent streams. Pass `next_offset` as `offset` with
the same selection until it is null. Events are ordered by `ts_init`.
Ties follow request order and native order within a channel. This tie
break cannot establish exchange causality. No stale prices are carried
forward. Use native backtests for execution.

### Import historical MOEX equity trades

An operator can load a single TQBR symbol and Moscow trading day from a
[MOEX Full Orders Log type A](https://www.moex.com/media/files/specifikacija-formata-dannyh.pdf)
CSV into a fresh native catalog. Use an authorized file with volume in shares.
The optional leading `DATE` column is checked against the supplied date. For
undated files, establish the trading day from the archive before importing.
Verify the board, tick size and volume units for that day independently.

```python
from pathlib import Path

from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Price
from nautilus_trader.persistence import ParquetDataCatalog

ticks = MoexHistoryClient.full_order_log_trades(
    Path("SBER-20140901.csv").read_bytes(),
    InstrumentId.from_str("SBER-TQBR.MOEX"),
    "2014-09-01",
    Price.from_str("0.01"),
    assumed_delay_ns=1_000_000_000,
)
if ticks:
    ParquetDataCatalog("isolated-sber").write_trades(ticks)
```

The Rust entry point is `nautilus_russian::moex::full_order_log_trades`.
Each matched pair produces one native trade with the exchange trade number,
unknown aggressor and a modeled receipt time. The example uses one second
of delay. Check counts, volume and turnover against exchange totals before
publishing a snapshot. Missing pairs can go undetected when both sides are
absent. Keep simulated receipt clocks separate from observed data. Serve
the snapshot via `--parquet` with an authorized instrument reference and
inspect `catalog.series(kind="trades")` and `catalog.coverage` first.

### Reconstruct sampled equity depth

For a complete single-symbol order log, use the same CSV and reference
inputs with `MoexHistoryClient.full_order_log`. The Rust entry point is
`nautilus_russian::moex::full_order_log` with `FullOrderLogSampling`.
Use a fresh destination for each import.

```python
trades, depths, quotes, excess = MoexHistoryClient.full_order_log(
    Path("SBER-20140901.csv").read_bytes(),
    InstrumentId.from_str("SBER-TQBR.MOEX"),
    "2014-09-01",
    Price.from_str("0.01"),
    interval_secs=1,
    levels=10,
    assumed_delay_ns=1_000_000_000,
)
catalog = ParquetDataCatalog("isolated-depth")
if depths:
    catalog.write_order_book_depths(depths)
if quotes:
    catalog.write_quotes(quotes)
if trades:
    catalog.write_trades(trades)
```

The native L3 order book aggregates visible quantities and counts by price.
Market orders never post. Select 1-50 levels per side and a sampling interval
of 1-3600 seconds. Buckets start at Unix epoch multiples and exclude their
right boundary. Each snapshot uses the last row's sequence and exchange time.
Its modeled receipt time is the bucket end plus the delay. Only occupied
buckets followed by a later bucket produce snapshots. Quotes require both sides.
Observe receipt times when combining trades and book data.

Unknown orders, inconsistent cancellations, backward timestamps and crossed
or locked snapshots stop the import. The default also rejects executions
larger than the displayed remainder. For exploratory analysis only,
`allow_excess_executions=True` removes the displayed remainder, retains the
reported trade size and counts affected execution rows in `excess`. This
cannot establish hidden sizes, queue position or exchange completeness.
Keep the count with the dataset and independently verify reconstructed
levels before using `market.depth` or `market.quotes` for execution research.

### Replay individual displayed orders

Use Rust `nautilus_russian::moex::full_order_log_l3` or Python
`MoexHistoryClient.full_order_log_l3` for one complete instrument session.
The Python call takes the same arguments as `full_order_log` except for
`allow_excess_executions` and returns trades, depths, quotes and L3 deltas.
Strict replay rejects executions exceeding visible size. Market orders
never become resting liquidity. Deltas use original order IDs, remaining
sizes, a one-based local sequence, and the exchange time plus modeled delay.
The final change at each exchange timestamp has flag `F_LAST` (128).

Request `kind="deltas"` from `market.order_log` to page changes. A page
can split a timestamp. To persist all four series, call
`build_order_log_catalog(index, parent, include_l3=True)` with one session
per instrument, strict sizing and independently checked tick sizes. Supply
the native instruments and dated terms separately. A sample archive only
covers its recorded interval and cannot establish a full trading day.

For a clearing calendar with observed L3 throughout, set
`quote_interval_secs` to the sampling interval and select both `deltas` and
`quotes` for each instrument. Quotes support strategy signals and execution
diagnostics. Only displayed L3 orders provide executable volume. The
`execution_quotes` artifact reports the latest two-sided sample received
by the fill timestamp, including equal timestamps. A missing or older
sample (at least one full interval since receipt) yields a null quote.
Signed `cost_vs_mid` and `cost_vs_touch` are per-unit price differences
in native quotation units. Positive values are adverse. They are never
debited from the account. These samples do not establish queue priority.

### Pull a pinned MOEX order log on demand

The stdio option `--order-logs /absolute/path/index.json` and the HTTP setting
`order_logs` enable three read tools for all readers of that server. Configure
only files those readers may access. No broker token, trading permission or
catalog write access is needed. The index is a JSON array, for example

```json
[
  {
    "instrument_id": "SBER-TQBR.MOEX",
    "trading_date": "2024-10-01",
    "archive_sha256": "941c58c975597a0706270cc0a023f426a11989b67b0f8e776aa9b6da430846e0",
    "moex_file_id": 21686,
    "sample": true,
    "price_increment": "0.01",
    "interval_secs": 1,
    "levels": 10,
    "assumed_delay_ns": "1000000000",
    "allow_excess_executions": true
  }
]
```

This [shortened MOEX equity sample](https://www.moex.com/ru/orders?orderlogs)
covers only the opening seconds. The tick and replay delay are operator inputs.
The example opts into visible-only reconstruction. Omit
`allow_excess_executions` for strict validation.

1. Call `catalog.order_logs` with an optional `instrument_id`. It lists up to
   100 approved entries per page without fetching them.
2. Pass the selected `log_id` and `kind` (`depth`, `quotes` or `trades`) to
   `market.order_log`. The ID pins the archive digest and replay settings.
   Optional `start_ns` and `end_ns` filter modeled UTC receipt times in
   `[start_ns,end_ns)`. Continue with `offset=next_offset` until null.
3. Check `source.sample`, `count`, `first_init_ns` and `last_init_ns`.
   `excess_executions` counts the entire selected instrument log for depth
   and quotes. It is null for independent trade replay. The exchange session
   coverage remains unverified even if the count of excess executions is zero.

For a cross-section, filter `catalog.order_logs` by `board`, `trading_date`
or `archive_sha256`. Call `market.order_log_scan` with `log_ids` for up to
100 distinct instruments from the same ZIP member and source. Results follow
the requested order. The first request partitions the verified file for
the listed instruments. Subsequent reads of that member reuse the partition.
A failed selection never returns partial results.

Optional `start_ns` and `end_ns` restrict the scan to modeled UTC receipts in
`[start_ns,end_ns)`. Empty windows have zero counts and null prices. Volume
is the sum of paired print sizes in source units. Maximum spread uses
two-sided snapshots only. A gap between depth samples can indicate inactivity
or missing data. Compare instruments with matching sampling policies. The
whole-file excess execution count is null for bounded windows. Replay
validates the full input, so this retrospective scan cannot prove data
availability at a historical decision time.

With `moex_file_id`, the server fetches the fixed HTTPS path
`fs.moex.com/f/{id}/orderlogYYYYMMDD.zip` (FORTS uses `orderlogYYYYMMDD-a.zip`)
without redirects. For a local
archive, omit that field and store `<archive_sha256>.zip` beside the index.
The member depends on the instrument's board.

- TQBR and CETS expect a single `OrderLogYYYYMMDD.txt`. Verify the market
  before pinning the digest since cash rows have no board field.
- TQOB uses `OrderLog_YYYYMMDD_OFZ.txt`. For TQCB set `corporate_member`
  to `Bonds` or `EuroBonds` to choose that suffix in the same archive.
  Bond prices remain in percent of face value.
- SPBFUT and SPBOPT fetch `orderlogYYYYMMDD-a.zip` and read
  `OrderLogYYYYMMDD_A/YYYYMMDD_fut_ord.csv` or the matching `opt_ord` file.
  FORTS timestamps include a calendar date. The decoder accepts the session
  date and the immediately preceding evening from 18:00 Moscow time.
  Other dates fail validation. Sequence zero indicates no exchange sequence.

Volumes and prices retain the source units. Check the historical lot and
tick before comparing these records with broker data. Limits are
128 MiB compressed and 384 MiB uncompressed. The server verifies the digest
before decompression, keeps a bounded in-memory cache and leaves the weekly
catalog untouched. The agent cannot specify a URL or filesystem path.

For a market-wide CSV in UTF-8 or BOM-marked UTF-16LE, use the public Rust
`nautilus_russian::moex::select_full_order_log` or Python
`MoexHistoryClient.select_full_order_log(csv_bytes, instrument_id, date)`.
Pass its UTF-8 output to either single-symbol decoder above. To select a
batch, use `select_full_order_logs(csv_bytes, instrument_ids, date)`. It
returns one CSV per requested instrument in input order. IDs must be unique
and share the same board. Missing symbols fail the batch.

Fractional option strikes such as `NG2.8BV4-SPBOPT.MOEX` are supported.
Set `price_increment_basis` to `exchange_tick` for a verified dated tick
or `storage_precision` when preserving raw decimals without a verified tick.
An omitted basis is unspecified. A storage increment cannot establish
valid order prices or the contract value per tick.

### Build a replay catalog from pinned logs

An operator can prepare a new snapshot once and serve it without network
access. Supply an existing private parent directory and one policy per
instrument and trading date.

```python
from pathlib import Path

from nautilus_mcp.order_logs import build_order_log_catalog
from nautilus_trader.persistence import ParquetDataCatalog

snapshot = build_order_log_catalog(Path("index.json"), Path("snapshots"))
catalog = ParquetDataCatalog(str(snapshot))
trades = catalog.query_trades(["SBER-TQBR.MOEX"])
```

The builder verifies the pinned archives, replays the native book, then
reads back and compares every trade, quote and depth snapshot. It rejects
overlapping receipt ranges for the same instrument. Keep `order_logs.jsonl`
with the returned directory. It records source IDs, sample flags, modeled
latency, visible size exceptions and counts. Session completeness remains
unverified. Supply matching historical instruments for BacktestNode.

Set `parquet` or `--parquet` to this directory to use `catalog.series`,
`catalog.coverage`, `market.trades`, `market.quotes` and `market.depth`.
Access still requires an unambiguous supported reference listing. For
expired or missing listings use `market.order_log` with the pinned ID.
The builder creates a separate directory and never updates a running server.

## Isolated Python research

This opt-in workflow runs uploaded Python in disposable Linux containers. Use
a dedicated research host, a private SQLite directory, an immutable Parquet
catalog and a local Docker daemon. Keep broker credentials, account files,
production mounts and the Docker socket out of the image. Only the worker
needs access to Docker. Restrict access to trusted researchers. Containers
share the host kernel and uploaded code can fabricate its own reports. Set
disk quotas for the queue and snapshots. Do not use this as a public code
execution service.

Build from a private wheelhouse containing the matching native Python wheel
from this fork and its complete pinned dependencies, including Pydantic,
pandas and PyArrow. Use one compatible wheel per package. The image ID and
the digest of the mounted runner files must match on the server and worker.
Restart both processes together after upgrading the runner. Keep the prior
worker release for outstanding jobs.

```bash
docker build -f nautilus-mcp/Research.Dockerfile -t nautilus-research "$WHEELHOUSE"
IMAGE=$(docker image inspect --format '{{.Id}}' nautilus-research)
python/.venv/bin/python -m nautilus_mcp.research_worker \
  --jobs "$DB" --dataset "$REVISION" --parquet "$CATALOG" --native-image "$IMAGE"
```

Start the server separately. For HTTPS set `native_image` to the same image
ID alongside `jobs`, `dataset`, `parquet` and `researchers`. Both read and
research scopes are required. If the weekly queue uses a reference catalog,
supply the same `--reference-catalog` to the worker. Weekly reference
comparisons apply only to weekly trials.

```bash
python/.venv/bin/python -m nautilus_mcp.server "$GRID" --parquet "$CATALOG" \
  --jobs "$DB" --dataset "$REVISION" --native-image "$IMAGE"
```

### Analysis without a strategy

For custom hourly RFUD calculations, pass `data.iss_hourly` directly to
`research.run_python`. This replaces repeated raw candle calls. Supply up
to six distinct SECIDs as strings, e.g. `{"iss_hourly":["MXZ6","GDH7","SiU6"]}`.
The server takes the last 366 days or less within each listing at a common
completed-hour cutoff. Retrying a key reuses the pinned observation even
after the next close. Any ticker can instead specify a UTC close window in
`(start_ns, end_ns]`, at most 366 days each. Both endpoints must align
to whole minutes, be one or more whole hours apart and stay within the
issue lifetime. The server validates trading dates and retrieves all pages
before queueing one analysis. A failed window rejects the entire panel.
Use a fresh key for a new observation. Reuse the same key to retry the
same submission. For a different hypothesis on the exact same input files,
pass `data={"from_job_id":"<job_id>"}` and a fresh key. The source must be
your own job in the current revision, with pinned hourly archives or a
catalog selection you can still access. The worker verifies the files again.
A changed or missing input fails the job. No new download occurs.

Set `wait_seconds=15` on `research.run_python` to receive short analyses in
one call. A positive wait (maximum 20 seconds) returns current state and
`trial.data_sha256` in place of the script and file list. Preparation time
reduces the remaining wait. ISS retrieval has its own 30-second timeout. Zero
preserves the original full submission receipt, including on retries.

For pending jobs read outcomes with `backtest.batch_result`, `view="metrics"` and
`wait_seconds=15`. Supply a list of job IDs, even for one analysis. Compare
`data_sha256` to check whether the input digests match. This view preserves
the job status, result, errors and artifact names while omitting trial code.
The digest can be null for jobs without a pinned dataset.

```json
{
  "data": {
    "iss_hourly": [
      {"secid":"MXZ6","start_ns":"1765843200000000000","end_ns":"1797379200000000000"},
      {"secid":"CRH7","start_ns":"1767225600000000000","end_ns":"1798675200000000000"}
    ]
  },
  "idempotency_key":"hourly-counts-01",
  "wait_seconds":15,
  "script":"def analyze(catalog, data):\n    from collections import Counter\n    counts = Counter(str(b.bar_type.instrument_id) for b in catalog.query_bars())\n    return {'metrics': dict(counts), 'artifacts': {}}"
}
```

The server pins original ISS archives and verifies them before replay.
The child receives a read-only catalog containing only the selected bars.
Each bar uses a modeled zero delay at close. Align actual close times
across legs and check missing hours. The inputs have no executable quote,
instrument terms, verified publication time or clearing model. This mode
supports analysis only. A repeat uses the same archived evidence.

Use `research.run_python` with `data` in the same format as
`research.preflight_v2`, a fresh `idempotency_key` and a UTF-8 `script` of
at most 48 KiB. It queues immediately. Define a module-level function
`analyze(catalog, data)`. The first argument is the native read-only
`ParquetDataCatalog`. The second contains the selected series, resolved
receipt-time bounds in nanoseconds and the input digest. File selection
pins whole overlapping files. After verifying the digest, the worker trims
market events in its private copy to the inclusive `ts_init` bounds. Recorded
margin histories retain the latest version at or before the start and each
revision through the end. Direct reads can still see later rows within the
window, static specifications and the full clearing calendar. Use event
callbacks for point-in-time strategy decisions. Outside mixed clearing runs,
both engine modes register this read-only copy for native history requests.
A strategy can call `request_instrument` to retrieve the latest specification
available at the simulation clock. Mixed clearing runs use their scheduled
definitions. A quote panel can be summarized with this script.

```python
def analyze(catalog, data):
    start, end = int(data["start_ns"]), int(data["end_ns"])
    rows = []
    for item in data["series"]:
        if item["kind"] == "quotes":
            key = item["instrument_id"]
            ticks = catalog.query_quotes([key], start, end)
            rows.append({"instrument_id": key, "quotes": len(ticks)})
    return {"metrics": {"series": len(rows)}, "artifacts": {"coverage": rows}}
```

Use the same job ID for `backtest.result`, `backtest.stop` and
`backtest.artifacts`. Scripts execute only inside the disposable offline
child. Treat returned metrics and rows as untrusted. Analysis has no
execution validation and cannot enter `backtest.compare`. Summaries are
limited to 128 KiB and the entire JSON response to 16 MiB. Include all
transitive wheels in the isolated image for additional imports such as
Polars, SciPy and DuckDB and build with `--build-arg ANALYTICS=1`. Query Arrow tables with DuckDB inside the script
when SQL is preferable. No scripts run in the broker process.

### Sandbox depth recording

With a stream token, native research and catalog write access, pass
`uids` (one to eight distinct catalog UIDs), `duration_seconds`, `limit`
and an `idempotency_key` to `market.record_start`. One data-only node records
ten-level depth, public trades and native instrument statuses in parallel. Recording stops at 24 hours
or earlier when either depth updates or trades across the panel reach
`limit` (maximum 250,000 per channel). Status receipts have an independent
ceiling of 250,000 across all instruments.
Use `market.record_status` with the returned `record_id` for current books,
counts, longest observed receipt intervals and skew between last receipts.
In `book_streams`, check each instrument's `attempts`, `acknowledgements`,
`acknowledged`, `messages`, `books`, `pings`, `waiting_for_exchange` and
`last_error`. Counts cover the depth RPC across reconnects and include
received frames before validation. Only matching exchange acknowledgements
count. The latest status describes the last observed session. A ping does
not establish fresh liquidity. Dealer trading can coexist with a paused
exchange stream. Check `pause_status` for the broker status delaying a retry.

For SPBFUT, recording subscribes to native T-Bank sandbox contract updates
even without a paper strategy. `margin_observations` shows the latest initial
margin in RUB per lot for buys and sells, the receipt count and the deadline.
The latest observation may have expired. Request `market.record_status` with
`record_id` and `margin_at_ns` (UTC nanoseconds as a string, without waiting)
for a compact historical lookup. Only versions captured by that instant qualify.
The deadline is inclusive and capped at 120 seconds after receipt, before
expiry and within any stricter provider bound. Missing and stale legs appear
in `unavailable`. The recorder stores the native futures definitions in a
separate Parquet catalog under the owner's recording directory. The SHA-256
covers the definition and capture time. These observations establish neither
production account requirements nor portfolio offsets or maintenance margin.
New recording checkpoints pin the ordered history of margin receipts.
Publication verifies that history and writes versioned native futures contracts
into the revision. Preflight reconstructs the original contract and checks each
receipt digest, both directional amounts and the admission deadline. When the
recorder shortens a provider deadline, it preserves the original bound for
verification. Republish from the recording if an older revision lost that bound.
Both BacktestNode and BacktestEngine seed the latest
definition available at the start and replay changes at recorder capture time.
When timestamps coincide, both modes apply the new definition before market
data. A quote one nanosecond earlier still uses the previous definition.
The admission deadline still runs from the original broker receipt. The risk
engine can deny increases during a gap while allowing reductions. Use a MARGIN
account and `replay_data` to include initial trading permissions.
Inspect `max_locked_balances` for the peak locked balance per currency across
native account events. Each changed reservation appears in the `account`
artifact at receipt time even between portfolio snapshots. Equal reservations
produce no extra account event. Currency peaks can occur at different times.
Previously published revisions and historical MOEX clearing calendars remain unchanged.

For paper sessions, `paper_feeds` reports attached workers, active links,
successful depth and quote writes, the last quote write time and any delivery error.
One quote delivered to two workers counts as two writes. Compare these
counts with the worker's `quote_coverage` to distinguish a quiet market
from a delayed consumer. A successful write does not confirm a fill.

For SPBFUT, `rfud_observations` shows the latest same-day ISS response for
each contract, including its receipt time and capture digest. The recorder
checks once at startup and again five minutes after each sweep. Each
successful page is saved under the recording's `rfud/` directory. Missing
price or swap is null. Treat the signed RUB swap as provisional, not as a
percentage, a forecast or authority to debit the account. These observations
are separate from both the exchange order book and verified paper payments.

After five seconds without depth on a listing, the recorder requests a
ten-level REST snapshot at most once per five seconds per listing, with
at least half a second between request starts across the panel. A slow
response does not block other listings. Each listing has at most one
outstanding request. Check `fallback.series` for `last_request_ns` (UTC),
`last_duration_ns` (elapsed time) and outcome counts, including requests
cancelled on shutdown. The recorder discards responses overtaken
by a stream update, non-advancing exchange times and images older than
60 seconds. REST is sampled liquidity of unverified venue origin. It never
updates the strategy cache, authorizes a trade or restores stream continuity.

Check `data_source` before using `data`. The exchange panel takes priority.
When only the REST panel is complete, `data_source=tbank_rest`.
`stream_status`, `series`, `streams` and `joint_data` always describe the
exchange subscription. `fallback.series`, `fallback.streams` and
`fallback.data` describe the separate REST revision. A single missing
listing can prevent a panel while leaving individual streams available.
The depth limit counts both sources. Their receipt skew is separate.
Receipts retain their individual timestamps. Gaps do not establish packet
loss. Use `market.record_stop` to request early publication and keep polling.

Check `coverage` in `market.record_list` or `market.record_status` before
fetching individual selections. `missing_depth` lists instruments with no
book receipts. `no_common_depth` means every leg has receipts but no usable
common interval. `rest` reports the same checks separately and includes
`last_outcomes` for missing books when available. `depth_available` identifies
a published `depth_data` selection, which contains only overlapping L2 books.
Use `fallback.depth_data` for the separate REST sample. Older recordings may
lack these selections. Neither selection includes trading permissions.
`replay_available` indicates whether `replay_data` includes initial statuses.

Each entry of `streams` is a complete individual series selection for
`research.run_python`, even when the panel is incomplete. A published
`data` selection covers the common depth and derived quote interval.
`joint_data` adds trades when all symbols have overlapping file coverage.
A broker status subscription starts with recording, even without paper workers.
Each listing in `series` reports its status count and last observed permissions.
Use `replay_data` in `research.preflight_v2` and `backtest.create_v2` for L2
replay with the initial statuses and subsequent changes at receipt time.
This selection is available only if every listing has a status strictly
before its first exchange depth and a common depth panel exists. It begins
at the earliest initial status and ends at the earliest final depth receipt
across the legs. A one-sided book remains visible to depth subscribers
after the last two-sided quote. No quote is synthesized for a missing side.
Disjoint quote windows can leave `data` incomplete while `replay_data`
still covers a common depth window. Check the latest depth on each leg
before assuming a cached quote is executable. A late or
missing status leaves individual streams available. REST never contributes
to this selection. Status receipts do not certify uninterrupted coverage.
Check actual receipt times before pairing observations. Neither a shared
file interval nor identical exchange timestamps guarantee simultaneity.
Public trade IDs identify feed observations within a subscription. They
cannot reconcile private executions or deduplicate historical downloads.
Two-sided quotes use the same depth events. A symbol without two-sided prices contributes only
depth. Missing streams, disjoint periods, empty sessions and failed checks
cannot certify a complete panel. A restart interrupts the capture.
For interrupted or failed recordings with `checkpoint_available=true`,
call `market.record_stop` to verify the last saved Parquet files against
their SHA-256 digests and publish only that prefix. Check `recovered`,
`checkpoint_depth`, `checkpoint_trades` and the resulting time window. Updates since the last
flush (normally every 30 seconds or 2,048 updates) are excluded. Use
`market.record_list` to locate recordings for the current caller.
To continue collecting the same instruments, call `market.record_resume`
with the old record ID and a fresh idempotency key. This verifies any
pending checkpoint and starts a separate segment. Retry with the same
key to retrieve that segment. Compare `previous_record_id` and
`receipt_gaps_ns` per instrument and stream. A missing endpoint yields
null. These intervals measure receipt times and cannot prove continuous
coverage. Paper strategies require a fresh heartbeat and a new launch.
 A recording after hours can be empty even when
the node started successfully. None of these calls submit orders.

### Strategy runs

1. Call `research.strategy_register` with `name`, `files`, `strategy_path`,
   `config_path` and a fresh `idempotency_key`. Use flat filenames such as
   `pair.py` and entrypoints such as `pair:Pair` and `pair:PairConfig`.
   Each version can contain 32 modules and 512 KiB of UTF-8 source in one
   request. Use `research.strategy_list` and `research.strategy_get` for
   versions and source. Registration stores bytes without importing them.
2. Submit `research.strategy_validate` with one `strategy` reference and an
   idempotency key. Read `backtest.result` with the returned job ID. A
   completed check covers import and construction for this configuration.
   Registration metadata stays immutable. Exceptions include a bounded
   traceback when the Python process can report one.
3. Pass the `data` and `settings` objects below to `research.preflight_v2`.
   Check the resolved inclusive receipt times, manifest hash and warnings.
   Replace the example ID, instrument names and rates with registered and
   verified values before submitting the full request to `backtest.create_v2`.

```json
{
  "strategies": [
    {
      "strategy_id": "0123456789abcdef0123456789abcdef",
      "version": 1,
      "config": {"order_id_tag": "001"}
    }
  ],
  "data": {
    "series": [
      {"kind": "bars", "instrument_id": "SBER-TQBR.MOEX", "interval": "1-HOUR"},
      {"kind": "bars", "instrument_id": "GAZP-TQBR.MOEX", "interval": "1-HOUR"}
    ],
    "start_ns": "earliest",
    "end_ns": "latest"
  },
  "settings": {
    "mode": "node",
    "starting_balances": ["1000000 RUB"],
    "maker_rate": "0.001",
    "taker_rate": "0.001",
    "liquidity_consumption": true
  },
  "idempotency_key": "pair-test-001"
}
```

4. Use `backtest.run` with the created job ID and a new key. Poll
   `backtest.result` or `backtest.batch_result`. Use `backtest.stop` to
   cancel. Read `result.artifact_names` and request `backtest.artifacts`
   with `job_id`, `artifact`, `offset` and `limit` (up to 1,000 JSON rows).
   The checksum covers the full compact Python JSON array with ASCII escapes.
   Repeat completed runs with `backtest.repeat`. Compare native runs on
   identical data, settings and runtime using `backtest.compare`. Check
   `same_strategy_sources` and `same_strategy_configs` in strategy order.
   Source equality is unknown for older jobs without pinned checksums.
   New validation, backtest and Python paper jobs pin each registered
   `source_sha256` automatically. Supply it with the strategy reference to
   require a specific digest. Use `backtest.batch_result` with `view="metrics"`
   for ordered `strategy_sources` without fetching full jobs. Inspect
   metrics by currency in each result. The weekly RUB difference is null.
   Python jobs cannot be used for paper registration or live orders.

Up to eight strategy configurations share a MOEX venue, account and Python
module namespace per job. Use distinct modules and order ID tags. The
`node` mode supports chunked loading and book deltas. The direct `engine`
mode loads events into memory. Both use native matching, fee, latency and
portfolio models. Set fees explicitly. The default is zero. Bar execution
cannot establish simultaneous fills on both legs. L2 needs depth or deltas,
and L3 needs deltas. Check the source for actual order-level detail.

On the generic venue both modes start the strategy clock at the resolved
`start_ns`, even between quotes. Earlier quotes stay outside the replay.
A dated MOEX calendar supplies its own run bounds through final settlement.

The snapshot includes whole files overlapping the requested range. Code
can access these files directly, including future rows. Coverage checks
cannot exclude every gap, duplicate or look-ahead bias. Static equity
definitions can be retrospective. The generic venue does not schedule
dated MOEX clearing, variation margin, corporate actions or cash funding.
Funding updates alone are informational. Do not infer futures arbitrage
profitability from these generic runs.

Run additional worker processes for concurrency. Each job has a renewable
five-minute lease. If SQLite is busy while acquiring work, the transaction
rolls back and the worker retries on its next poll. Other database errors
remain visible. Send SIGTERM or SIGINT to the Python controller to
stop it. It stops claiming work, removes the running child and releases
the current lease. Interrupted offline work restarts under the same ID
and image. A live paper window fails explicitly and requires a new job.
A completed result committed before shutdown remains final. Allow at
least 30 seconds for shutdown and more when staging large files. After
a hard kill, recovery waits for lease expiry.

The default timeout is 900 seconds. Live Python sessions
receive at least their requested duration plus 120 seconds. An explicit
`--timeout` overrides both defaults and remains a hard cap. Each container has two CPUs, 2 GiB of RAM, a 128 MiB temporary
filesystem and no network. Input files are limited to 2 GiB and the JSON
reply to 16 MiB. Oversized replies fail the job. Keep configurations within
64 KiB. No automatic retention policy is applied to the private database.

### MOEX futures spreads

Call `research.moex_calendars` without arguments to discover operator-published inputs.
To build a daily settlement calendar, supply `instrument_ids` (up to eight
native SPBFUT or SPBOPT identifiers), `start` and `end` (inclusive Moscow
dates, up to 31 completed days). For example, request `SBERF-SPBFUT.MOEX`
and `SRZ6-SPBFUT.MOEX` from `2026-11-09` through `2026-11-13`.
The result groups RFUD and ROPD observations by exchange trade date and
retains source hashes, observation times, signed swaps and missing legs.
Set `include_risk=true` to look up dated NCC rates and concentration limits
by the exchange asset code. Pass `risk_category` (L, M, H or E) for
category-specific initial margin rates from the NCC `rclimits` archive.
Daily lookups use the latest update available by 08:45 Moscow time.
Unmatched assets return null. These observations
describe risk tiers. Use verified directional collateral in dated terms for
actual margin replay. The optional Python helper `moex_risk.standalone_margin`
estimates one first-tier lot from a known RUB notional and the published
rate. This estimate excludes offsets and broker adjustments.

A missing day does not establish a holiday. These records have
`executable=false` because historical clearing instants, cash postings,
portfolio margin and order book liquidity require separate evidence.
An empty list means no calendar has been installed for the accessible
instruments. A generic venue cannot substitute for this mode. The server,
worker and native wheel must include the same clearing report support.

Register [calendar_spread.py](../examples/live/russian/calendar_spread.py)
as a research project with entrypoints `calendar_spread:CalendarSpread`
and `calendar_spread:SpreadConfig`. This example holds one long perpetual
and one short dated contract. It tests execution mechanics with operator
limits, without attempting to find a profitable spread. Provide an
`order_id_tag` such as `001`, a `perpetual` instrument ID, an ordered
`chain` of dated IDs, `ttl_ns` as a decimal string and a `limits` mapping
from every ID to a pair of decimal strings (minimum sell, maximum buy).
Use either of the following timing policies.

- Set `boundaries` to entry, each rollover and final exit in nanosecond
  strings. Leave `roll_before_days` unset.
- Set `boundaries` to entry and exit only. Set `roll_before_days` to a
  positive integer. The strategy subtracts that many 24-hour periods from
  each outgoing native expiration. Choose times within executable sessions.
  There is no implicit holiday or liquidity adjustment.

For either policy, optionally set `roll_min_volume` to a positive number
of contracts, for example `1000`. Supply completed external hourly LAST
bars stamped at the close for every dated contract. After entry, the first
matched hour with replacement volume strictly above outgoing volume and
both at or above the threshold advances the roll. Both bars must arrive
within `ttl_ns` of the same close. The roll needs a full order lifetime
before the scheduled deadline. Otherwise that deadline remains in effect.
An early roll consumes its scheduled boundary exactly once. Volume is a
signal only. The order book determines whether either order can fill.

The example submits GTD limits, waits for the outgoing contract to fill
and then submits its replacement. A blocked leg can leave an unhedged
position. An unfinished roll fails the example. With `carry_to_end=true`
the final boundary remains a scheduling horizon and no exit is submitted.
The strategy verifies the open perpetual and final hedge at shutdown.
Use this mode to inspect funding when no later book covers a close.
An open portfolio valuation is not a realized round trip. This is a research example
and has no broker recovery policy.

Use the same objects for `research.preflight_v2` and `backtest.create_v2`.

- Set `data.moex_calendar` to the chosen SHA-256. Include exactly one
  `kind="deltas"` series per calendar instrument. Use `earliest` to start
  from the first catalog receipt across the panel. Set `end_ns` to the
  last selected market receipt. Books can have different update times.
- Set `settings.account_type="MARGIN"`, `book_type="L3_MBO"`, one RUB
  starting balance and an explicit `liquidation_enabled` choice.
  Use `mode="node"` for streaming or `mode="engine"` for in-memory runs.
  The scheduled venue uses its own dated fee and matching policies.
  Generic latency and fill overrides are rejected.
- One class-derived strategy ID owns all positions. Supply its explicit
  `order_id_tag`. Verify common underlying, contract ratios, active trading
  windows and risk limits independently when using other strategies.

The operator stores the UTF-8 calendar under
`<catalog>/moex/<sha256>.json` using the digest of the complete file.
The [calendar model](nautilus_mcp/moex_calendar.py) and
[three-contract fixture](../tests/mcp/test_moex_calendar.py) define its
input format. The fixture uses synthetic prices and dates.

| Calendar field               | Contents                                                                                                                             |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `schema_version`, `open_ns`  | `moex-futures/v1` and the opening clock before any market event                                                                      |
| `instruments`, `terms`       | Native futures treatments and dated monetary terms with tick values and directional margins                                          |
| `fees`, `day_sessions`       | Catalog matching policies per instrument and any published DAY windows                                                               |
| `perpetuals`, `clearing`     | Perpetual IDs and increasing daily settlement sessions with complete marks                                                           |
| `samples`, `max_mark_age_ns` | Native mixed marks for each clearing and the final observation, with a staleness bound                                               |
| `cash_expiries`              | Explicit native cash settlement evidence for contracts expiring within the run                                                       |
| `rfud`                       | Optional RFUD page descriptors from `catalog.settlements`, with the corresponding digest-named `.issday` files in the same directory |

By default the terminal financial sample must coincide with the last
selected market receipt. To process a later clearing, pin the panel's
last L3 receipt in the optional calendar field `market_end_ns`. There
must be a clearing at the terminal sample. The book age limit for each
instrument must be shorter than the gap to the first subsequent clearing. Reports with
executions after the final receipt fail validation. No quotes are added
to extend coverage. The tool returns separate market and settlement
boundaries. Set `assumptions` on the calendar to document reconstructed
publication times, modeled costs, margin or other historical limitations.
Discovery, preflight and the result expose these operator assumptions.

For interim variation, set `variation_only_for` on the clearing session to
the Moscow date (`YYYY-MM-DD`). Omit the perpetual payment from these marks.
A final clearing for that date must follow. Only final fixings appear in
`perpetual_fixings`. The interim ledger records zero funding and dividends.
In native schedules, set `variation_only=true` on the interim perpetual
settlement. It resets the variation basis and preserves the prior daily
quantity for dividend attribution, including after a full exit. An explicit
daily fixing with zero payments still updates that quantity.

Operators can use `research_data.publish_calendar` to isolate a panel in a
content-addressed revision. Pass the returned `catalog_revision` together
with `moex_calendar` and the original ordered series. For scenarios with
modeled liquidity after observed L3, set `observed_l3_end_ns` and describe
the construction in `assumptions`. The report counts fills after that cutoff
in `modeled_fills`. The server never generates quotes from bars automatically.

Each final perpetual mark supplies a `perpetual` object with `specification` and
`fixing` as documented in the [MOEX clearing guide](../crates/adapters/russian/PARITY.md#daily-perpetual-futures-clearing).
Both funding and dividend amounts must be explicit, including zeroes.
When RFUD pages are supplied, every perpetual price and funding value
must agree with a unique observation. The default `rfud_timing="point_in_time"`
requires a receipt by the declared publication time. For a retrospective
audit of a reconstructed calendar, set `rfud_timing="retrospective"` and
provide the actual archive receipts. This mode checks the values but
cannot establish historical availability. It never substitutes a revised
value into the simulation. The calendar revision pins each archive digest.
Workers verify the files again and expose receipt times and digests in
`backtest.artifacts(artifact="rfud_evidence")`. See `rfud_verification`
and `rfud_verified_fixings` in the metrics. Without pages verification
remains `unverified`. Neither mode verifies dividend inputs.
Operators remain responsible for source authenticity, complete trading
dates, margin publications, expiry terms and dividend inputs. Only
contracts already known and active at the opening clock are admitted.
This route does not reconstruct missing history or provide portfolio
margin offsets between contracts.

Read `moex_samples`, `margin_calls`, `clearing_postings`, `perpetual_fixings`
and `fills` with `backtest.artifacts`. The per-contract fixings are input
evidence. The postings are actual cash effects from the native journal.
Positive funding debits reduce cash. Liquidation fills appear separately
in the margin calls. Use `moex_performance` for the shared ledger. Compare
`max_sampled_collateral_nanos` at portfolio observations with
`max_committed_collateral_nanos` across those observations and acknowledged
wallet changes, including temporary order reserves. The latter excludes
rejected changes and intermediate calculations within an atomic update.
It is null for older engines or runs restored without peak history.
The portfolio reports open dated positions, with lifetime position counts
unavailable. Check `pending_perpetual_carry` even after closing the spread.
Only daily fixings update dividend entitlement. Intraday variation alone
does not create it. Include the next daily fixing to settle any remaining
entitlement.

## Weekly cash research

Use an immutable native RUB equity catalog from the weekly workflow. Assign
a new dataset revision for each change to inputs or strategy code. Keep the
SQLite file in a private local directory. Run the server and worker under an
account with read-only access to the dataset and no broker credentials.

```bash
python/.venv/bin/python -m nautilus_mcp.server "$GRID" --parquet "$CATALOG" --jobs "$DB" --dataset "$REVISION"
python/.venv/bin/python examples/live/russian/weekly_worker.py "$DB" "$REVISION" "$CATALOG"
```

For a local stdio client that starts and stops its own server, use one command
to run a worker for the lifetime of that connection.

```bash
python/.venv/bin/python -m nautilus_mcp.server "$GRID" --parquet "$CATALOG" \
  --jobs "$DB" --dataset "$REVISION" \
  --weekly-worker "$PWD/examples/live/russian/weekly_worker.py"
```

Supply an absolute path to the trusted worker from the same checkout.
The option is local to the command line and incompatible with catalog writes.
Each stdio server starts one independent worker. The child receives the queue
path, revision and catalog. It inherits only temporary directory and Windows
system paths. This limits accidental credential exposure. Run under a dedicated
user for filesystem isolation. A disconnected worker finishes its current fold
and stops polling. Queued work survives disconnects and resumes when the next
worker starts. A killed fold can be reclaimed after its five-minute lease.
Use a separately supervised worker for unattended runs or HTTP clients.

The weekly worker copies the selected instrument's equity and hourly Parquet
files into a temporary directory beside the queue, verifies the copy and
runs the native backtest against it. Allow disk space for each concurrent
worker. Keep the source immutable. The worker checks for changes during
copying and rejects symlinks inside the input directories.

The first successful weekly job for each instrument in a dataset pins a
SHA-256 digest of the relative file names and contents. Inspect
`input_sha256` in `backtest.result`. Changing even one file, including bars
outside a trial's date range, requires a new dataset revision. A mismatch
fails the job and leaves prior results intact. Older jobs without a digest
cannot establish input identity. Start a fresh revision after upgrading all
workers. This check covers the worker's files only. It does not verify the
server's copy or strategy code.

For a second feed, start a fresh dataset revision and pass
`--reference-catalog /data/reference` to the stdio server. The managed
worker inherits this setting. For HTTPS set `reference_catalog` in the
server TOML and pass the same flag to the supervised weekly worker. Upgrade
all workers before enabling this mode. Both catalogs must be read-only,
distinct and expressed in the same units with the same receipt model.
The queue binds each revision to the resolved reference location, so mount
it at the same path for each process. Changing or removing it requires a
new revision. Authorized researchers see `research_reference=required` in
`system.configuration`. A trial cannot supply a path or disable the check.

In this mode, `research.preflight` compares instrument terms and hourly bars
including 14 days of warmup. Check `issues` for `reference_terms`,
`no_shared_bars`, `reference_only`, `candidate_only`, `price_mismatch`,
`volume_mismatch` and `receipt_mismatch`. The candidate is the primary
Parquet catalog. A failed read yields `invalid_data`. The weekly worker
checks its private copies even when preflight was skipped. Any discrepancy
fails the fold before execution. The combined `input_sha256` hashes the
UTF-8 string `weekly-reference-v1:<primary digest>:<reference digest>`
using both full per-instrument file manifests. Screening via `research.scan`
still reads the primary feed only.

These are separate processes. For HTTPS set `jobs`, `dataset` and `researchers`
in the server TOML. Each researcher must also be a reader and have both
`read` and `research` token scopes. Jobs are private to issuer, subject and
OAuth client. Local stdio processes sharing a database share one local owner.

For example, extend the Streamable HTTP settings above with these top-level
keys. Replace the example revision with the worker's exact revision. Set
`parquet` above to the same snapshot used by that worker.

```toml
jobs = "/data/research/jobs.sqlite"
dataset = "weekly-example-v1"
researchers = ["operator-subject"]
sandbox_data_token_file = "/etc/nautilus/sandbox-data-token"
```

Omit the token file for offline replay. After restarting the service, renew
the connection with both scopes. Verify `market_data=parquet` and
`research_access=enabled`. Check `catalog.series` and `catalog.coverage` for
each requested data kind. Read archived rows via `market.bars`, `market.trades`,
`market.quotes` and `market.depth`. Use `research.data` for a historical bar
cutoff and `market.history_bars` for a fresh download. The separate
`archives.list` permission exposes stopped account journals and is unnecessary
for market history.

Use `system.configuration` to distinguish `research_access=not_configured`
from `permission_required`. Only authorized researchers see the dataset
and `research_worker_last_poll_ns`. An empty timestamp means no worker poll
was recorded for this revision. A timestamp records a past queue check,
including from one-shot workers. An active fold can take up to 180 seconds.
Use `backtest.result` to verify actual completion. Market data, paper and
account access are configured separately.

When research and Parquet are both enabled, `research.preflight` accepts
1 to 32 `trials` and returns one coverage report per trial in request order.
Check for missing warmup, weekday entry bars and Friday exits at 16:00
through 18:00 Moscow time. The worker repeats these checks on its own
catalog. An empty issue list cannot guarantee fills or complete exchange
coverage. Keep the two catalogs on the same immutable revision.
This check inspects the full week and must stay outside signal selection.

For point-in-time screening, pass up to 32 distinct `instrument_ids` and an
exclusive `as_of_ns` cutoff to `research.scan`. Only hourly bars received in
the preceding 14 days are eligible. Set `lookback` from 2 to 64 (default 20).
The change in basis points compares the last two closes. The latest volume
is compared with the mean of the preceding window, excluding the current
bar. A zero mean yields a null ratio. Flags identify volume at least twice
that mean and closes strictly above or below the preceding high-low range.
Gaps include scheduled breaks. Review them before interpreting any signal.
A last close older than one hour produces no signal. This tool uses the
catalog's instrument definitions and assumes no intervening grid changes.

For a single weekly `trial`, call `research.features` with an exclusive
`as_of_ns` after Monday midnight and through Friday 19:00 Moscow time
(plus one nanosecond to include that instant). Replay starts 14 days before
Monday. Only hourly bars received before the cutoff can contribute.
Rows start after a full prior Donchian channel is available. The upper and
lower bounds exclude the current bar. Fast and slow EMA and fast RSI include
it. The returned gap count includes overnight and weekend breaks.
These are native indicator values before order and session checks. The
catalog supplies the instrument definition for the entire replay.

Call `backtest.create` with a fresh `idempotency_key` and this example `trial`.

```json
{
  "instrument_id": "SBER-TQBR.MOEX",
  "signal": "trend",
  "fast": 8,
  "slow": 32,
  "monday": "2026-11-23",
  "fee": "0.001"
}
```

The `signal` field accepts `passive`, `trend`, `breakout`, `reversion` or
a pair of entry and exit rules. For example, use the following object as
the value of `signal` for a trend breakout.

```json
{
  "entry": {"mode": "all", "conditions": ["fast_above_slow", "close_above_channel"]},
  "exit": {"mode": "any", "conditions": ["fast_below_slow", {"rsi_below": 20}]}
}
```

Each group accepts one to eight distinct conditions. Use `all` for conjunction
or `any` for disjunction. Compare the fast EMA to the slow EMA, or replace
`channel` with `fast` or `slow` to compare the close to an EMA. Both
`above` and `below` are strict. The EMAs and fast-period RSI include the
completed bar. The slow-period Donchian channel excludes it. RSI thresholds
are integers from 0 to 100. Exit takes precedence. Keep condition order
unchanged when reusing an idempotency key or registering a tested signal.

Rust `nautilus_trading::rules::IndicatorRules::from_json` and Python
`nautilus_trader.trading.IndicatorRules(json)` validate these rules. WeeklyCash
evaluates them without executing user code. Position sizing, forced exits and
risk checks still apply.

The fee is a fraction of turnover. WeeklyCash uses hourly bars, a 14-day
warmup window and 300000 RUB starting cash. It checks warmup and exit coverage.
Inspect data quality separately for missing sessions. The fixed strategy uses
the weekly example's simulated latency, slippage and liquidity consumption.

Supply the returned `job_id` and another key to `backtest.run`. Poll
`backtest.result` for current state. Reusing an identical command and key
returns its original reply. A conflicting command fails. Use `backtest.stop`
with a new key to cancel. A cancelled job cannot publish late results.
Compare completed jobs from one instrument and week via `backtest.compare`.
For progress checks, send up to 64 distinct IDs to `backtest.batch_result`
with `view="status"` and `wait_seconds=15`. The response contains only job
IDs and states in input order. The server waits for queued and running jobs
until they settle or the time expires. A timeout returns the latest snapshot
and leaves jobs running. Frozen revisions return immediately. Request full
results only for selected jobs. The default view still includes trial inputs.
`backtest.result` and `market.record_status` also accept `wait_seconds`
from 0 (immediate, the default) through 20.

To keep earlier experiments readable after a dataset or engine upgrade, drain
the old queue and stop writers. Use SQLite's backup API to create a private
standalone snapshot. Keep the file immutable for the server lifetime, without
WAL, shared memory or rollback journal files. Use a separate live database.
Pass `--job-archive v1 /srv/research/v1.sqlite` once per revision or set
`job_archives = { v1 = "/srv/research/v1.sqlite" }` in remote settings.
Only install trusted snapshots from the same identity and access domain.

Authorized researchers can parse `system.configuration.research_archives` as a
JSON array of labels. Supply one label as `dataset` to `backtest.list`,
`backtest.result`, `backtest.batch_result`, `backtest.compare`, `research.evaluate`,
`research.walk_forward`, `research.monte_carlo`, `optimization.sensitivity`,
`portfolio.pnl` and `optimization.stability`. All jobs in one call must belong to
that revision and the caller. Omitting the label selects the current revision.
Workers, replay, paper trading and other mutations only use the current queue.

Use `backtest.list` to recover job IDs for the current identity and revision.
Filter by `status` if needed. Pass the last ID as `before` to fetch the next
page, with up to 64 jobs per page. To repeat a completed trial, pass its
`job_id` and a new `idempotency_key` to `backtest.repeat`. This immediately
queues a new run with the saved parameters. The original result is preserved.
Poll the new ID and compare both results before relying on reproducibility.

Workers stop a fold after 180 seconds and reclaim interrupted work after
five minutes. Check private worker logs on failure. Restart against the same
database and revision after a crash. Back up the database with SQLite backup
tools before upgrading. Roll back the worker, server and backup together.

## Optional sandbox market data

Provide `--sandbox-data-token-file` for stdio or `sandbox_data_token_file` in
the HTTPS operator settings to enable outbound market data reads for readers.
Keep the sandbox token in a private file on the server. Use a separate service
from the research worker. The tools accept a catalog UID. Market data requests
share one in-flight limit per server. Account reads have separate locks.

Use `market.history_trades` with a UID and decimal strings `start_ns` and
`end_ns` for the half-open UTC exchange-time interval. The default
`tbank_sandbox` source can pull the current and preceding 59 UTC minutes.
For older prints, operators can expose an existing native sandbox history
cache with `--trade-cache` (HTTP setting `trade_cache`). Check
`system.configuration.trade_cache` and request `source="tbank_cache"` for
up to 60 completed minute buckets. Missing minutes fail without a trade
download. Both sources check the current listing and lot with the broker.
Check historical lot changes before using quantities for replay.

Repeat the query with the returned `next_page` object as `page` until null.
Each page contains up to 100 trades. A change to the query or ordered prints
invalidates continuation. Download timestamps can differ between calls.
The snapshot digest checks consistency across pages and cannot establish
exchange completeness. Use `market.trades` for Parquet replay by receipt time.

Use `market.history_bars` to pull historical candles on demand without
a local archive or catalog write permission. Supply the catalog `uid`,
`interval`, and whole-minute UTC nanosecond strings for `start_ns` and `end_ns`.
T-Bank and Parquet support `1-MINUTE`, `2-MINUTE`, `3-MINUTE`, `5-MINUTE`,
`10-MINUTE`, `15-MINUTE`, `30-MINUTE`, `1-HOUR`, `2-HOUR` and `4-HOUR`.
MOEX ISS supports `1-MINUTE`, `10-MINUTE` and `1-HOUR`. Request up to 240
whole periods spanning at most ten days. The window
excludes the starting close and includes the ending close. The default source
is `tbank_sandbox`. Choose `moex_iss` for TQBR shares, TQBR or TQTF funds,
TQOB or TQCB bonds, SPBFUT futures (RFUD) and SPBOPT options (ROPD).
The ISS derivative window must fit inside the current contract lifetime.
An empty board stays empty. For CETS use T-Bank because ISS can omit
volume. Sparse ISS candles become available only after the full interval
and receipt, even when the exchange reports an earlier end. Rebuild any
derived datasets with the new decoder and assign a new dataset revision.

Both paths verify the current broker listing and lot. Check changes to historical lot sizes
separately. The response includes the source archive digest. The receipt
clock reflects the download. For historical replay use a versioned catalog
with an explicit availability policy. Remote reads leave it unchanged.

Use `market.share_history` with `secid`, `start` and `end` for up to 31
past Moscow dates inclusive. The native ISS reader returns TQBR session 3
prices, volume in shares, number of trades, turnover, both exchange dates,
receipt time and the response digest. The close is the traded `CLOSE`.
Consult the session calendar before comparing with intraday data. The
weekend may belong to a later trading date. This query does not resolve
a broker UID or certify the underlying sequence of trades.

Call `derivatives.indicative_rates` with `base` (for example `USD`),
`start` and `end` for up to 31 Moscow dates through today. A request
during a session may return an empty page or only the earlier fixing.
Repeat the request after publication for a later fixing. Each rate against RUB
retains its trading date, time, ISS clearing code, receipt and source digest.
Use the applicable specification to select the fixing. Numerical agreement
alone cannot confirm the currency or clearing convention for a contract.

Use `derivatives.iss_contract` with `board` and `secid` to read current
RFUD or ROPD price steps, step values, contract dates and margin fields.
Check `last_trade_date` and `im_time_moscow` separately from `received_ns`.
Expired contracts and stale margin values can still be published. These
fields cannot establish historical terms or broker margin requirements.

Use `derivatives.iss_listing` with `board` and `secid` to identify a futures
contract or a cash-settled European premium option. ROPD cards include
`is_traded`, the reported listing dates and the Moscow expiration time.
An inactive option can still have daily history. The last reported date
`listed_till` can precede expiry for active options as well.

For example, fetch the `ROPD` card for `GK80CM7B`. To inspect its last
reported day, repeat the call with both `start` and `end` set to the
returned `listed_till`. The native adapter checks the daily page against
the issue. Use up to 31 past Moscow dates. Retain the card and history
digests separately and use the later receipt time for the combined result.
This read does not verify broker eligibility or authorize orders.

For an RFUD or ROPD contract scan, call `derivatives.iss_summary` once with
one board, one interval and up to 12 windows. For example, pass
`board="RFUD"`, `interval="1-HOUR"` and `windows=["MXZ6","GDH7","SiU6"]`.
Each code selects the latest completed intervals in the visible listing at a
common request cutoff. Expired contracts can cover different periods. Check
`window_start_ns` and `window_end_ns` before comparing. For exact dates supply
`secid`, `start_ns` and `end_ns` (UTC close times in `(start_ns, end_ns]`,
up to 366 days for hourly data or 744 intervals at finer resolutions).
The response contains OHLCV,
coverage and a status per window in input order. A gap can be a market break.
Up to six requests for contract histories run concurrently within one scan.
After 30 seconds, unfinished windows report `timeout`. Retry only those windows.
Use `research.run_python` for custom analysis of published catalog data and
request raw rows only for specific details.

When a broker UID is unavailable, use `derivatives.iss_bars` with
`board="RFUD"` or `board="ROPD"`, `secid`, `interval`, `start_ns` and
`end_ns`. The time bounds and three ISS intervals follow `market.history_bars`.
The native security card must cover the entire window. The result includes
the card digest in `listing.source_sha256`, the candle archive digest and
each candle's receipt time. Check `listing.broker_verified` (always false).
Prices are exchange quotes and volumes count contracts. No historical tick
grid, broker identity or execution eligibility is implied. A valid window
can contain no trades. This read leaves the research catalog unchanged.

For exchange-only daily observations, call `derivatives.iss_history` with
`board` (`RFUD` or `ROPD`), `secid`, `start` and `end` (up to 31 past Moscow
dates inclusive). For example, request `ROPD` and `SR280CA7` from
`2026-12-01` through `2026-12-30`. The server needs its market reader
enabled. This call queries MOEX directly even if a broker lookup returns
404. It reports `broker_verified=false` and omits broker identifiers.
Exchange codes may be reused. Verify contract identity and dates separately.
UID-based requests still require a matching current broker listing.

Use `derivatives.option_history` with a current SPBOPT option `uid` and
inclusive `start` and `end` dates (YYYY-MM-DD, up to 31 past Moscow dates).
Each ROPD row keeps the settlement and theoretical price separate from
`traded_close`. On days without trades the latter is null, including when
ISS sends a zero placeholder. Check `volume`, `num_trades` and `open_position`
before using a mark. A daily mark cannot establish fills or historical Greeks.
The server checks the contract's trading window before requesting the series.

For retrospective sensitivity analysis of a European RUB premium option
on a share, pass its `uid`, the share's `underlying_uid`, a `premium_source`
and a list of `scenarios` to `derivatives.option_model`. For example, the
following assumptions use a hypothetical share price and annual rates.

```json
{
  "uid": "<option-uid>",
  "underlying_uid": "<share-uid>",
  "premium_source": "settle_price",
  "scenarios": [
    {
      "valuation_ns": "1798642800000000000",
      "spot_rub": "275.00",
      "rate": "0.10",
      "dividend_yield": "0.05"
    }
  ]
}
```

Supply one UTC nanosecond clock per past Moscow date in increasing order
within a 31-day span. The provider verifies the underlying position UID,
contract currency, exercise style and trading window. Choose `settle_price`,
`theoretical_price` or `traded_close` explicitly. A missing price or unsolvable
implied volatility fails the request. The server never substitutes another mark.

The native `equity_option_mark_greeks` method uses the retained contract,
its expiration and the platform's checked implied volatility solver. Rates
are continuously compounded annual fractions. Carry is the interest rate
minus dividend yield. Time uses a fixed 365-day year. Results are per share
before the multiplier. Theta is daily. Vega and rho measure sensitivity per
percentage point, with dividend yield held fixed for rho.

The valuation clock sets time to expiry. A daily mark, the current contract
publication and the assumed spot can come from different times. Keep the
returned assumptions and digests for comparison. Never feed these estimates
into point-in-time strategy decisions. Use `derivatives.greeks` to inspect
separately archived observations with availability timestamps.

Use `derivatives.futures_history` with a current SPBFUT futures `uid` and
inclusive `start` and `end` dates (YYYY-MM-DD, up to 31 past Moscow dates).
The native client requests the corresponding RFUD security on MOEX ISS.
The MCP server rejects dates outside the verified contract lifetime to avoid
assigning old observations to a reused ticker.
This read includes the response SHA-256 and actual receipt time. The trade
date alone cannot establish when a settlement was available for replay.

`settle_price` and `open_position` preserve the published settlement and
open interest. `swap_rate_rub` and `swap_rate_curr` preserve the signed
[ISS SwapRate and SwapRateCurr fields](https://docshub.moex.com/docs/protocols/ISS/futures/iss_engines_futures_markets_forts).
Apply the contract specification before calculating account cash flows.
These amounts are separate from the fractional updates in `derivatives.funding`.
A dated future may publish zero. Missing fields are null. A valid empty
response contains no observations.

`market.last_price` returns the last exchange price in the broker's published
units with separate UTC nanosecond event and receipt times. It may be stale.
`instruments.schedule` uses the listing's exchange code, including weekend
variants. The request starts today in UTC and covers two to seven calendar days
inclusive. Intervals retain broker type and RFC 3339 times. The schedule and
its response digest describe a prospective publication. Verify actual session
coverage separately before using a calendar for historical gap analysis.

To diagnose a discrepancy, call `instruments.accrual_sources` with the
bond UID. Compare `reference_rub` from the undated broker reference,
`calendar_rub` from the broker calendar on the ISS settlement date and
`iss_rub` from the board. These are decimal RUB strings per bond.
Set `include_next_day=true` to compare the next calendar day at unchanged
principal. Check `next_day`, `next_day_rub` and `reference_matches_next_day`.
A match cannot date the reference and has no effect on `sources_agree`.
The tool checks the listing and returns `authorizes_trading=false` even
if the amounts agree. Keep the affected instrument out of trading until
strict discovery and account reconciliation succeed.

For a RUB bond, call `instruments.accrual` with its `uid`. The default
`moscow_day` basis is indicative. The `settlement` basis also checks ISS
and can represent a later date. Principal and accrued interest are RUB
nanounits per bond. Conflicting sources block the result. For amortizing
issues, `corporate_actions.amortization` gives verified principal intervals
with exclusive end times through the settlement interval. Neither operation
proves an account credit or predicts all future payments.

Use `corporate_actions.redemption(uid)` for the final scheduled principal
payment on an amortizing RUB bond. It requires a T-Bank redemption event
reconciled to the ISS schedule. The result separates the event, payment
and reference maturity dates and gives the amount per bond in nanorubles.
`cash_receipt_verified` remains false. Check account postings separately.

## Scoped sandbox account reads

Enable a separate operator-owned TOML file with `--sandbox-accounts PATH`
or the server setting `sandbox_accounts = "/private/accounts.toml"`. Restrict
the files and their parent directories to the operator. Example account entry
for a dedicated sandbox follows.

```toml
[accounts.paper]
broker_account = "operator-configured-id"
token_file = "/private/sandbox-token"
local = false
readers = ["analyst-subject"]
instruments = [
  { manifest = "/private/manifest.json", terms = "/private/terms.json" },
]
```

Set `local = true` only for aliases accessible to the local stdio process.
Remote callers need the server reader role, membership in the alias reader list
and both `read` and `accounts` token scopes. Restart the service to rotate the
configuration. `accounts.list` lists permitted aliases. Broker account IDs
and credentials stay outside the tool interface.

`accounts.balance`, `positions.list` and `portfolio.value` each read fresh
sandbox inventory after checking the configured instruments. An empty
instrument list is suitable for a cash-only account. Missing coverage of a
security or disagreement between reported holdings fails the read. The broker
reports positions and portfolio at separate times. Results preserve both UTC
nanosecond request windows. Currency amounts use signed nanounit strings.
Reported money and blocked amounts remain separate. Use the broker's own
valuation where available. These reads cannot authorize order submission.

Pass the complete structured result of `accounts.balance` or `positions.list`
as `expected` to `reconciliation.cash` or `reconciliation.positions`, respectively.
Each tool checks access to the supplied alias again and fetches fresh sandbox
data. Differences distinguish missing rows from zero and keep blocked amounts
separate. The client supplies the baseline. By default a match confirms equal
amounts across the compared snapshots.

To investigate a sandbox date conflict, set
`order_date_journal = "/private/orders.journal"` in the account table.
Stop the node and call `reconciliation.order_dates` with the authorized alias.
The result counts terminal observations and changed dates. Two overlapping
subsets count changes within local cancellation windows and changes matching
a cancelled broker operation timestamp. It excludes broker IDs and paths.
Even changes inside these windows are conflicts. This tool cannot update the
journal, authorize trading or establish that a cancellation caused the change.

For stopped sandbox share and fund accounts the operator can set
`cash_journal = "/private/orders.journal"` in the account table. Use the same
verified listings and terms as the execution client. With this setting
`reconciliation.cash` also calls the native read-only cash audit. The separate
`journal` result includes its own time window, exact wallet, operations and
order projections in RUB nanounits, and disputed commission counts by instrument.
For each instrument, `posted_fee_excess_rub_nanos` sums positive differences
between posted and order fees. `posted_fee_shortfall_rub_nanos` sums the
magnitudes of negative differences. Both maps omit zero totals and use
decimal strings so opposite discrepancies remain visible at full precision.
A conflict, any disputed fee or a changed wallet makes `matched` false even
when `differences` is empty. An unavailable audit fails the request. The tool
cannot apply corrections or resume a stopped client.

## Parameter grids and out-of-sample results

With research enabled, `research.split` partitions up to 64 consecutive
Moscow calendar weeks. Supply the first Monday and the numbers of training
and evaluation weeks. `optimization.grid` accepts a list of distinct
`candidates` using the trial schema, a `weeks` count and an idempotency key.
Every candidate must use the same instrument and starting Monday. The worker
receives one durable job for each candidate and week. The request creates
all jobs atomically, up to 64 in total. The response orders IDs by candidate
and then by week. Use the individual job tools to monitor or cancel them.

Supply completed `job_ids` to the following tools.

- `research.walk_forward` requires a complete grid at a common fee. It ranks
  candidates by summed net RUB PnL over the preceding `training` weeks.
  Ties use ascending signal, fast period and slow period. The selected
  configuration is assessed on the next week. Advance one week and repeat.
- `research.monte_carlo` draws independent weeks with replacement from
  2 to 64 consecutive results of one rule. Supply a 32-bit unsigned `seed`
  and 100 to 10000 `simulations` (default 1000). It reports the loss count,
  nearest-rank percentiles of total net RUB and the 95th percentile of
  week-end drawdown. It ignores serial dependence and intraperiod losses.
- `optimization.stability` reports best, worst, total and positive week
  counts for one configuration over consecutive weeks. Each trial starts
  with the same capital. The total is an arithmetic sum.
- `optimization.sensitivity` reports net RUB differences relative to the first
  trial, varying only the requested `parameter` (`fast`, `slow` or `fee`).

### Bayesian selection

Use `optimization.bayesian` to choose one more period pair to backtest.
Start with completed `job_ids` for at least two fast/slow settings, each
tested once per training week. Set `evaluation_start` to the first held-out
Monday. All jobs must precede that date and cover the same consecutive weeks,
instrument, starting capital, signal and fee. Supported signals are `trend`,
`reversion` and `breakout`. Rejected orders invalidate the sample.

Supply 1 to 64 distinct untested `candidates` in the same trial format as
`optimization.grid`, each dated the first training Monday. The response
identifies the training jobs, best observed total net RUB, and a suggested
candidate. To continue, pass that candidate to `optimization.grid` for
the same training weeks and include the completed jobs in the next request.
The 64-job input bound still applies. An optional `dataset` selects a
readable archive. Keep observations from different datasets separate.

Model `rbf-8-16-v1` uses a zero-mean Gaussian process on standardized totals.
The unit-variance squared exponential kernel has length scales of 8 fast and
16 slow periods and diagonal noise variance of 0.000001. Constant totals
map to zero. The acquisition score measures expected improvement over the
best observed standardized total. Ties favor smaller fast then slow periods.
The score has no currency units. The method queues no work and estimates
neither future performance nor the cost of trading.

Choose the candidate set and training horizon before inspecting holdout
outcomes. These tools enforce chronological splits within the requested grid.
They cannot detect selection bias from earlier experiments.

### Sandbox process monitoring

Set the optional `soak_log` in the matching private account table to the
absolute path of a dedicated `examples/live/russian/sandbox_soak.py` stdout
log. Start a fresh log for each run and keep it in an operator-owned directory.
The account reader permissions apply to all four tools on both transports.

- `monitoring.metrics` returns the last complete sample with its UTC timestamp.
- `monitoring.logs` returns up to 100 sanitized events in file order.
- `monitoring.alerts` flags gaps, resubscriptions, errors, invalid records,
  empty quote windows and clock or freshness problems.
- `node.diagnostics` combines the latest sample, reconciliation and warnings.

Each call reads the last 256 KiB. Check the truncation flag before interpreting
missing events. Samples older than 60 seconds and reconciliations older than
16 minutes trigger warnings. A gap warning stays visible while in the window,
even after quotes resume. Preserve the complete private log for acceptance
review. No tool returns raw lines or accepts a file path.

### Reproducible bar extracts

With the Parquet catalog enabled, `market.bars`, `catalog.export` and
`research.data` accept up to one day in UTC nanoseconds. The default
`time_basis="receipt"` selects `start_ns <= ts_init < end_ns`.

For MOEX bars timestamped at the close, use `time_basis="close"` with
`start_ns < ts_event <= end_ns` and a required `as_of_ns`. Only rows with
`ts_init < as_of_ns` are visible. For a Moscow calendar day, pass the two
local midnights converted to UTC nanoseconds. A candle closing at the
second midnight and recorded one second later becomes visible only after
that receipt. Preserve the actual decision time when evaluating a strategy.

Rust and Python callers can use `ParquetDataCatalog.query_bars_by_event`
directly. Its bounds are inclusive. Use `event_start=start_ns + 1`,
`event_end=end_ns` and `received_through=as_of_ns - 1` for the same selection.

- `catalog.export` returns JSON Lines in observation order. The first line
  records the schema, series and requested window. Verify SHA-256 over all
  UTF-8 bytes including the trailing newline. The count excludes the header.
  An explicit cutoff selects the v2 header with time basis and cutoff.
  Existing receipt exports without a cutoff retain the v1 header.
- `research.data` requires `as_of_ns`. In receipt mode observations must
  precede both that cutoff and the end of the window. Lag and maximum
  spacing use nanoseconds. A gap means adjacent event times differ by more
  than one period and can include scheduled market closures. The check
  uses the catalog's recorded timestamps and cannot detect later revisions
  that reused the original timestamps.

## Agent discovery and permissions

Use the same server for clients that support stdio or Streamable HTTP. After
initialization, call `system.guide` and `system.capabilities` with the current
credentials. The guide works as a tool for clients without resources or prompts.
The same topics (start, market, research, accounts, execution) are available
at `nautilus://guide/{topic}` and as `plan_{topic}` prompts. Repeat discovery
after switching users. A listed tool or an entry in the acceptance matrix
does not grant access. The handler checks permissions on each request.

The protocol tests exercise stdio, structured and text responses, signed
HTTP requests and scope changes. They do not certify a particular version
of Claude, ChatGPT or a Yandex client. Use a client with a compatible transport
and authorization flow. Never paste brokerage credentials into a chat.

## Synthetic execution checks

Use `orders.algorithm` with read access to inspect how native SPLIT and TWAP
divide a MOEX share order into whole lots. Resolve a unique RUB share UID
from the local catalog. Supply the following fields in `order` and replace
the example UID and prices with values on the listing's tick grid.

```json
{
  "uid": "00000000-0000-4000-8000-000000000001",
  "algorithm": "SPLIT",
  "side": "BUY",
  "lots": 5,
  "max_child_lots": 2,
  "interval_seconds": 5,
  "bid": "10.00",
  "ask": "10.01"
}
```

For TWAP, replace `max_child_lots` with `horizon_seconds` and set
`algorithm` to `TWAP`. The in-memory BacktestEngine uses a fixed synthetic
quote and zero fees. A SELL starts with a simulated purchase of the same
size. The output excludes this initial purchase. The check neither accesses
a broker account nor evaluates live liquidity.

The `synthetic_only` list in `system.capabilities` identifies tools that
run exclusively on synthetic quotes. These results cannot certify broker
execution. For `orders.market`, supply `uid`, `side`, `lots`, `bid`, `ask`
and an optional fixed `commission_rub` per fill in `order`. A covered sale
includes the simulated purchase in the report. Both `orders.market` and
`positions.long` accept RUB MOEX shares and funds with an exact lot and
tick grid. Synthetic short sales remain limited to shares.

For `positions.long` and `positions.short`, omit `side` and add `exit_bid`
and `exit_ask`. Check the reported commissions, realized RUB profit or
loss and zero final net units. Short sales use a simulated margin account
at 1x leverage. No broker receives an order.

Use `orders.concurrent` with a decimal string `cash_rub` and two `orders`
for distinct RUB shares. Each order takes `uid`, `lots`, `bid` and `ask`.
The engine submits both DAY buys at their bid prices at the same simulated
timestamp, in request order. Inspect the decisions and reserved cash before
cancellation. After cancellation the full starting balance must be free.
This scenario uses zero fees.

### Option settlement

Pass the following `scenario` to `derivatives.exercise` for cash settlement
or `derivatives.delivery` to model receipt of shares at the strike price.
Both tools use a synthetic European option and a fixed historical replay
through BacktestEngine and Portfolio. Neither sends exercise instructions.

```json
{
  "kind": "Call",
  "action": "Exercise",
  "strike_rub": "200.01",
  "settlement_price_rub": "220.02",
  "premium_per_contract_rub": "20.05",
  "contracts": 2,
  "units_per_contract": 10,
  "settlement_fee_per_contract_rub": "0.55",
  "exercise_fee_per_contract_rub": "1.25"
}
```

Cash scenarios support Exercise and Lapse for long options and Assignment
for short options. A lapse requires zero exercise fees. Physical delivery
covers incoming shares on long calls and assigned short puts. Check
`delivered_units`, `delivery_basis_rub` and the ending account values.
The option cash posting is null for share delivery and zero for explicit
lapse. The simulated account starts with one billion RUB, zero opening fees,
initial margin of 100 RUB for buys and 200 RUB for sells and maintenance
margin of 80 RUB for buys and 150 RUB for sells.

## Market and account observations

With sandbox data enabled, resolve the exact board and UID before requesting
`market.batch_status`. Listings of the same ticker on different boards can
have different trading permissions. Use up to eight unique catalog UIDs
for this operation and `market.current_quotes`.
`market.current_depth` accepts one UID and 1 to 50 levels. These tools bound
age to 1 to 60 seconds. Empty books without an exchange timestamp cannot
provide executable quotes. `market.recent_trades` covers the last 1 to 900
seconds and returns at most 100 records. Inspect the truncation flag.
Use `market.session_close` for the broker's closing observation. Check the
session and event time before comparing it with minute bars. Evening trades
can change the last price after the main session closes. Do not infer the
portfolio's Moscow midnight valuation from a published close.

Use `market.subscriptions` with a catalog `uid` and `channel` set to
`quotes`, `trades` or `bars` (closed one-minute bars). Choose
`duration_seconds` from 1 to 60 and `limit` from 1 to 100. This is a
bounded sample from a data-only sandbox LiveNode. It returns observations
together when the limit or deadline is reached. The subscription shares
the snapshot lock during discovery and then runs independently. Use a
dedicated server process with no other LiveNode. An empty timeout cannot
confirm a connection or a quiet market.

With a configured sandbox account alias, `portfolio.exposure` reports
signed units separately for each listing. `portfolio.allocation` counts
positions by side and gives the ratio of reported money to portfolio value
when measurable. The ratio is not a set of market weights.

`orders.preview` checks a single DAY limit using the server-side inventory.
For example, replace the UID and account alias with approved values.

```json
{
  "account": "demo",
  "order": {"uid": "approved-uid", "side": "BUY", "lots": 1, "price": "250.00"},
  "mode": "funded"
}
```

Use whole lots and a decimal string in the instrument's quote convention.
Bond prices are clean percentages. The funded preview checks the current
account and trading conditions. Selecting `estimate` for a security skips
coverage and session checks. Neither mode reserves cash or sends an order.

For amortizing RUB bonds, set `bond_estimate_snapshot` in the operator's
`[accounts.demo]` table to the path of a trusted native provider snapshot.
Build the provider with `moex_board_bonds` and save its `snapshot_json()`.
The snapshot must contain exactly the configured manifests in the same order
and the same dated terms. Restart the server after replacing the files.
For bond estimates, the native client refreshes the ISS schedule and checks
its digest and settlement principal against the broker. A mismatch stops the
estimate. Funded previews continue to use the configured account inventory.

Use the same account and order fields with `risk.margin` for opening
futures margin or premium-style option estimates without checking funding.
Use exchange points for futures and RUB for options. For a joint DAY
preview pass `account` and an `orders` list of one to eight distinct
contracts to `risk.limits`. This requires full sandbox token access and a
quiet RUB wallet without active orders or currency instruments in inventory.
Read the per-contract trading flags separately. Cash coverage excludes
sale proceeds and released collateral. Neither tool reserves funds,
submits orders or grants trading permission.

Use `sandbox.scenarios` with the same sandbox account permissions as
`orders.preview` to compare one to three named alternatives. Within each
alternative, use one to eight distinct UIDs on the same route. Choose
securities (shares, funds or bonds), delivery (currencies or metals), or
derivatives (futures or options). Supply whole lots and decimal strings
using the price conventions above.

```json
{
  "account": "demo",
  "scenarios": [
    {
      "name": "one",
      "orders": [{"uid": "approved-uid", "side": "BUY", "lots": 1, "price": "250.00"}]
    },
    {
      "name": "two",
      "orders": [{"uid": "approved-uid", "side": "BUY", "lots": 2, "price": "250.00"}]
    }
  ],
  "exposure": {
    "max_order_value_rub": "1000",
    "max_purchase_rub": "1000",
    "max_gross_exposure_rub": "3000"
  }
}
```

The optional `max_order_value_rub` bounds each cash purchase and sale at the
submitted price, including accrued interest and excluding fees. Both purchase
caps remain required when supplying `exposure`. They apply to buys in every
alternative. Use positive RUB strings with up to nine fractional digits.
A tighter cap on the preview does not change the execution client's policy.
Omit `exposure` when
comparing derivatives. Each alternative has its own observation window and
estimated commission. A failed preview aborts the comparison. The tool
submits no orders and reserves no money.

Use `risk.leverage` with a sandbox `account` and configured `uid` to compare
the broker's unpriced own-funds and margin capacities in lots. A missing
limit remains null. A positive sell limit alone cannot establish permission
to open a short. Check the listing, access and trading flags independently.

For a futures contract, optionally supply `opening` with `side`, `lots` and
the decimal string `price` in exchange points. Divide `notional_rub_nanos`
by `collateral_rub_nanos` for the gross multiple on that opening order.
The native estimate uses the larger of reference and broker margin and
adds commission separately to required cash. Capacity and pricing are
separate observations. This tool does not calculate portfolio leverage,
check wallet coverage, change the risk profile or authorize execution.

Use `reconciliation.collateral` with an authorized sandbox `account` alias
and a complete provider inventory including at least one future or option.
The native client checks two rounds of positions, portfolio and withdrawal
limits with no working orders or stops. It requires a single settlement
wallet in RUB. The result includes signed native units for all configured
instruments, including flat positions, and the portfolio receipt and
reconciliation times in UTC nanoseconds. The futures guarantee is part of
total cash. Variation margin is excluded from the cash calculation.

Pass the previous `wallet` as `expected` to compare total, locked and free
RUB amounts. Decimal strings support up to nine fractional digits.
A null `differences` means no comparison was requested. An empty list means
the amounts match. A nonempty list names changed fields. A failed broker
reconciliation returns an error without a wallet. This operation grants
no trading authority.

## Paired research

Recover previous paired experiments with `research.hypotheses`. Each page
returns up to 16 records for the caller in ascending key order. Pass the
last `hypothesis_key` as `after` for the next page. Repeat the scan from
the beginning to see newly added keys that sort before the cursor.
Select an archived revision with `dataset`. Records include the original
candidate, baseline, threshold and job IDs. The status `not_exceeded`
includes ties. Failed, cancelled and incomparable runs are `invalid`.
Neither pending nor invalid runs have a reported excess. These statuses
describe the original experiment and carry no permission to trade.

Call `research.hypothesis` with a candidate and a baseline using the trial
schema above, a common instrument, fee and Monday, 1 to 32 weeks, a unique
`idempotency_key` and an optional `minimum_excess_rub` decimal string.
The server queues candidate weeks first and baseline weeks second.
Read `backtest.batch_result` with the returned job IDs. Pass the original
key as `hypothesis_key` to `research.evaluate`. The candidate must beat
the fixed threshold on summed net RUB results. Incomplete pairs cannot
support a verdict. A result never authorizes execution.

For a cash P&L series pass 1 to 64 completed `job_ids` to `portfolio.pnl`.
Use consecutive weeks from the same WeeklyCash configuration and dataset.
The native runs must finish flat with no denied orders. Capital resets
every week. Net RUB P&L is added without compounding. The report separates
gross P&L, commissions, cash drawdown at week ends and peak intraperiod
drawdown. Gross results and fees remain unknown for older jobs without
commission records. Annualized Sharpe and Sortino use weekly returns with
52 periods per year and a zero target. CAGR, Calmar and compounded drawdown
describe a hypothetical reinvested series. Undefined ratios are null.
Short samples give unreliable annual estimates. Paper and broker accounts
are excluded.

## Parallel paper deployments

Use a private existing directory as `--control` for the worker and as
`--paper-control` for MCP (HTTP setting `paper_control`). Pass one to eight
different listing profiles. Each worker owns a native LiveNode, simulated
cash account, risk limits and idempotency records. The group uses separate
spawned processes because Nautilus allows one LiveNode per process.

```bash
nautilus-mcp-paper --profile cash-a.json --profile cash-b.json \
  --token-file sandbox-token.txt --control /private/paper/
```

With the existing paper permissions, use `node.list` to read up to 32
deployments per page. Pass the selected `deployment_id` to `node.status`,
`reports.strategy` and every command. File mode still supports calls
without an ID for the two observations. Each deployment starts only after
its own authorization. Check the heartbeat before starting. Provision
another worker for a new window. Terminated nodes stay in the directory.
Independent accounts do not simulate two legs sharing a margin balance.
Only operator-prepared profiles are permitted. Research scripts never run
on a node connected to the broker.

## One-shot paper execution

Follow the [weekly paper workflow](../examples/live/russian/weekly_workflow.md#forward-paper-run)
to prepare a frozen WeeklyCash candidate. Add
`--paper-control /private/run-01.sqlite` to the weekly_live.py command
and to the stdio server command. The worker creates a new file in an
operator-owned private directory. Use a local filesystem with SQLite locking.
The worker sets the strategy, instrument, time bounds and native risk settings.
There is no client-selectable module, token, account, command line or risk override.

For HTTP, set `paper_control` to that file and `paper_operators` to a
subset of `readers`. Require all three scopes `read`, `strategy` and `paper`.
Local stdio clients with file access share the local identity.

1. Call `node.status` and verify the deployment ID, instrument, strategy and
   freshness. The heartbeat is stale after five seconds.
2. Before the selected Monday, call `strategy.start` with that
   `deployment_id` and a new `idempotency_key`. The optional one-lot smoke
   run accepts a start within 30 seconds. Only one start can be accepted.
3. Poll `node.status`. Receipts record requests. The observed phase and
   native trading state confirm their application.
4. Use `risk.halt` to request HALTED at risk admission, or `node.stop`
   to request shutdown. Use a different key for each action. Previously
   admitted orders may still execute. Neither command guarantees order
   cancellation or flat positions. Check the final paper reports.

Use `reports.strategy` while the node runs. Verify freshness of both
the node heartbeat and the strategy sample. The cache counts are scoped
to the strategy. Open, emulated and in-flight groups can overlap.
Use `risk.cancel_owned` to request cancellation on the prepared instrument.
The strategy can place new orders until halted. A flat strategy with no
unfinished orders can be stopped permanently with `strategy.stop` while
the node stays up. Both commands take the deployment ID and a fresh
idempotency key and leave any risk halt in effect. Match the receipt's
`accepted_ns` to `sample.processed_ns` and check `sample.outcome`.
Only one strategy command may be pending. A cancellation request still
requires verification of the resulting orders and positions.

For selective cancellation, read `sample.cancelable` from `reports.strategy`.
It lists standalone open orders for the configured instrument when the
strategy has at most 32 open orders. Orders pending changes, emulated orders,
linked orders and algorithm orders are excluded. Each row has an opaque
`version` valid only for the observed revision in this deployment.

- Pass one `order_version` to `orders.cancel`.
- Pass 2 to 32 distinct `order_versions` to `orders.batch_cancel`.
- Pass the entire working set as `order_versions` to `orders.cancel_all`.
  This requires every working order to be eligible and no orders in flight.

Include the deployment ID and idempotency key. A reordered batch with
the same key returns the original receipt. The worker rechecks revisions
on the node thread. A change to a selected order before dispatch rejects
the request as a whole. Batch execution can still have partial outcomes.
Check the sample after dispatch and reconcile fills separately. During a
risk halt cancellations remain available.

Use `orders.modify` only when the selected row has `amendment` terms.
Supply the deployment ID, an idempotency key and an `amendment` object
with `order_version` and at least one of `total_units` or `limit_price`.
Both amounts are decimal strings. The total includes prior fills.
The remaining quantity must be positive and divisible by the listing lot.
To remove all remaining units, cancel the order.

Paper amendments support standalone RUB equity limits on MOEX. They may
reduce size, lower a buy limit or raise a sell limit. The worker excludes
reduce-only exits and rechecks the order revision and listing grid before
calling the native strategy. A risk halt blocks amendments. Verify the
resulting version, price and size after `modify_requested`. The production
spot adapter has separate restrictions on partially filled orders.

The open position count includes strategy-owned positions in the native dated
ledger, including pending bond purchases. While any are open the worker
withholds the generic exit handle and entry window. An operator-prepared
sandbox node with native bond routes can expose `sample.bond_exit` for one
fully settled RUB bond position. This requires a matching acquisition,
a fresh clean bid and no competing orders or positions. The built-in
equity deployments do not provision bond routes.

For this exit, call `positions.close` with `sample.bond_exit.version` as
`position_version`, an explicit `limit_price` in clean percentage points
aligned to `sample.bond_exit.clean_percent_tick`, and `expire_time_ns` as a
decimal string of Unix nanoseconds. Choose a future time no later than
`sample.bond_exit.latest_expiry_ns`, bounded by the native settlement time,
deployment stop and maturity. Review `settlement_ns`, `fee_bound_rub` and
`accrued_rub` for the whole holding. Changes to these values invalidate
the version before submission. For a partial sale, supply a positive integer
`units` in securities, a multiple of `sample.bond_exit.lot` up to the reported
holding. Omit it to sell the full holding. The idempotency key binds the
version, price, expiry and requested size of the reduce-only GTD limit.
Check subsequent reports for acceptance, fills or expiry before pausing.

To pause a flat strategy with no unfinished orders, call `strategy.pause`
with `paused=true`. The node remains up. To resume, use a fresh key,
`paused=false` and the current `sample.pause_id` from `reports.strategy`.
A terminal stop or a risk halt cannot be reversed. The worker uses native
stop and resume hooks, so use strategies that release and restore their
subscriptions. The worker rejects automatic exit on stop (`manage_stop`).

For one open position on the prepared instrument, check
`sample.position.signed_units` and pass `sample.position.version` as
`position_version` to `positions.close`. The version changes with the
position, price tick or lot and after dispatch. The actor requires active risk, no unfinished
orders and a valid quote at most five seconds old. Supply an optional
`limit_price` as a positive decimal string aligned to `sample.position.tick`
to request a DAY reduce-only limit through `Strategy.close_position_limit`.
For MOEX shares and funds with a reported `sample.position.lot`, pass
`units` with the price to call `Strategy.reduce_position_limit`. Use a positive
integer number of securities in whole lots up to the open quantity.
A limit can remain open. Omitting both fields requests a DAY reduce-only
market order for the tradable quantity. Any sub-lot balance stays open.
The idempotency key binds the price, quantity and position version.
Check the observed outcome and subsequent inventory. The strategy can
enter again. A halt blocks even a new closing order.

The worker polls every 250 ms. A pre-start halt prevents startup. After a crash, inspect the last observation and reconcile
the run before provisioning a fresh deployment. An old request cannot start
a different deployment. Never restore a control database over a running one.

### Select a tested strategy through MCP

By default the worker uses a frozen candidate and rejects a configuration ID.
To enable selection, run the weekly worker with `--paper-control` and
`--paper-dataset "$REVISION"` using the same immutable dataset revision
as the MCP server and research worker. Supply an instrument-only JSON file
such as `{"instrument":"SBER-TQBR.MOEX"}` in the candidate argument.
This mode excludes `--smoke`. Keep the code, capture and revision together.
The operator still chooses the instrument, trading window and risk settings.

Use the same client identity for every step. HTTP requires both researcher
and paper operator membership plus `read`, `research`, `strategy` and
`paper` scopes. Each change needs a separate idempotency key and the
current deployment ID. The server never accepts module names or code.

1. Check `node.status` for the expected `dataset`, instrument and ready phase.
2. Call `strategy.register` with a WeeklyCash preset or tested rule set.
3. Call `strategy.configure` with the returned `registration_id` and a
   completed historical `job_id` from the same revision. The trial must
   match the instrument and signal, use the paper fee fraction `0.0005`
   and finish without denied orders. Review the returned trial. Completion
   alone does not establish profitability.
4. Only when authorized, pass the returned `configuration_id` to
   `strategy.start`. Check the applied ID and running phase in `node.status`.
   The worker writes `selection.json` with the job provenance and candidate
   before starting the native node. The same key cannot launch a new selection.

## Withdrawal limits, production margin and daily cash observations

Use `accounts.limits` with an explicit `environment` and an `account`
alias. For `sandbox`, use the existing sandbox account settings and
permissions. For `production`, provide a separate file through
`--production-accounts /private/production.toml` for stdio or the
`production_accounts` HTTP setting. Use absolute paths and a private
read-only production token. The production file has its own allowlist.

```toml
[accounts.main]
broker_account = "<production account>"
token_file = "/private/read-token"
local = true
readers = ["operator"]
```

Stdio requires `local = true`. HTTP requires both `read` and
`production_accounts` scopes and the subject in both reader lists.
Check `system.configuration` for comma-separated
`production_account_aliases`. The server never grants production
order submission through these settings.

- `accounts.limits` returns the broker's money, blocked amounts and
  blocked guarantees separately as integer nanounit strings per
  currency. Totals can include reservations. Do not infer buying
  power or subtract overlapping reservations.
- `accounts.margin` takes the production account alias and returns
  liquid portfolio value, initial and maintenance margin, margin
  including orders and the reported funds shortfall in exact RUB.
  An explicit disabled response returns `enabled=false` and null
  components. Transport or authorization failure returns an error.
  For contract-specific futures estimates use `risk.margin` in sandbox.
- `accounts.cash_day` requires `cash_day = true` in the production account
  section in addition to the reader grant. Leave it disabled unless the
  configured readers may inspect aggregate portfolio value and daily yield.
  Use `system.configuration.cash_day_aliases` to discover eligible aliases.
  This read can take up to 180 seconds. It resolves the account inventory
  and reconciles two quiet cash audits on the same Moscow day. The response
  contains RUB nanounit strings for value, securities exposure, daily yield
  and the common diagnostic reference. A missing or inconsistent observation
  fails the request. The reference cannot establish opening equity or grant
  trading permission. The server omits instrument rows and broker account IDs.

To require broker evidence on both cash observations, add
`cash_day_reports = ["/private/task.json"]` alongside `cash_day = true`.
Provide one to 24 distinct absolute paths to existing report task descriptors
for this account. The server reads them once per call and uses
`TBankHistoryClient.audit_production_cash_day_with_reports` twice.
Incomplete coverage fails the request. The response exposes no report details.

With report checks enabled, set `cash_day_principal = true` only for readers
permitted to see aggregate bond repayments. `bond_principal_rub_nanos` sums
confirmed partial and final principal credits since Moscow midnight. The
credits already appear in the cash balance. The field is null by default
and returns `"0"` when enabled with no credits today.

To include the audited daily floor, enable report checks and add a
`[accounts.NAME.cash_archive]` table for authorized readers. Set `archive`
and `limits` to distinct absolute paths to the private version 2 archive and
the original trading limits JSON (each at most 1 MiB). Set `digest` to the
64 lowercase hexadecimal characters retained independently at capture.
Update the policy at each Moscow midnight. Never derive the trusted digest
from a file under review.

Both audits must reproduce the archived opening and limits. A failed
verification fails the whole request. The optional `audited_equity` object
reports the latest transfer-adjusted value, net transfers and floor in RUB
nanounits. `above_floor` requires strict inequality and assumes zero proposed
fees on a quiet account. It cannot authorize orders or broaden instrument scope.

Each observation includes the request window in Unix nanoseconds.
Without report descriptors, the daily cash observation uses `TBankHistoryClient.audit_production_cash_day`
and `TBankCashHistoryAudit.daily_reference_rub_nanos` through the Python API.
The underlying Python methods for withdrawal and margin are `TBankHistoryClient.account_withdrawal`
and `TBankHistoryClient.audit_production_margin`. Rust exposes the same
methods on `TBankClient`.

## Read-only production spot comparison

For an independent broker comparison, configure `cash_day` and
`cash_day_reports` first. Only enable the following table for readers
authorized to compare the stopped node's local history with the broker.
Use the journal's original production instrument and a native provider
snapshot covering all instruments in the account history.

```toml
[accounts.verified.spot_review]
journal = "/private/orders.journal"
production_instrument = "SBER-TQBR.MOEX"
provider_snapshot = "/private/provider.json"
```

Select a `spot_review_aliases` entry from `system.configuration` and call
`reconciliation.spot` with that account alias. It uses
`TBankHistoryClient.spot_recovery_snapshot` and the stopped journal.
A persistent request conflict returns counts only. Stop on conflicts,
incomplete terms or errors. A matched result covers this observation only.
It cannot clear a journal quarantine or satisfy daily risk checks.

For legacy journals, `reconciliation.request_ids` uses the same alias and
permissions. It queries each exchange order by execution and placement time,
even when current bond terms prevent a full comparison. The tool checks
execution prices, quantities, total amounts and fees against the journal
before returning counts. Reusing an earlier order's UUID on a different
exchange order or claiming a local command fails the entire request.
Changing the spelling of a UUID cannot bypass these checks.
Keep trading stopped until the full account checks succeed.

## Read-only production report audits

To enable `reports.broker`, supply `--broker-reports /private/reports.toml`
for stdio or set `broker_reports = "/private/reports.toml"` for HTTP.
Keep this configuration and its inputs private on the execution host.
Use a dedicated read-only production token. A minimal configuration follows.

```toml
[reports.settled]
broker_account = "<production account>"
token_file = "/private/read-token"
provider_snapshot = "/private/provider.json"
tasks = ["/private/task.json"]
local = true
readers = ["operator"]
```

Save the output of `TBankInstrumentProvider.snapshot_json()` for the
account inventory and 1 to 24 separate JSON descriptors previously
returned by `TBankHistoryClient.request_broker_report`. The server only
reads existing tasks. Stdio requires `local = true`. HTTP requires the
subject in both reader lists and the `read` and `reports` scopes.
Sandbox and offline archive permissions do not grant this access.

Read the comma-separated `broker_report_aliases` from `system.configuration`.
Call `reports.broker` with `alias` set to `settled` for this example.
The native production audit requires a quiet account without working
orders or stops. It compares current holdings, cash operations and
report trades. Treat `complete = false` as incomplete evidence.
Commission totals cover matched trades only, in RUB nanounits as a
decimal integer string. The total is null without matches. Timestamps
are Unix nanoseconds. An audit failure leaves the result unknown.

## Offline order and income archives

Set `--archives /private/archives.toml` for stdio or the `archives` path
in the HTTP settings. Use a private file and a dedicated 32-byte random key
encoded as 64 hexadecimal characters. Generate the key locally, for example
with `python -c "import secrets; print(secrets.token_hex(32))"`. Never use
a broker credential as the key. Each alias selects an absolute path and an
account. A production archive also requires the exact original header
instrument. The following example uses placeholders.

```toml
alias_key = "<private 64-character hexadecimal key>"

[archives.demo]
environment = "sandbox"
path = "/private/closed-demo.jsonl"
broker_account = "<sandbox account>"
local = true

[archives.settled]
environment = "production"
path = "/private/closed-production.jsonl"
broker_account = "<production account>"
production_instrument = "SBER-TQBR.MOEX"
readers = ["analyst"]
```

Local access is opt-in per alias. HTTP requires `read` and `archive` scopes,
server reader membership and permission on the individual alias. No archive
tool accepts a path, account identifier or credential from a client.
The native reader checks the header and acquires the normal journal lock.
Use an unchanged, stopped journal throughout pagination. An error on a
locked or inconsistent file requires operator investigation.

Select an alias with `archives.list` and pass it as `account`. Use
`orders.list` and `orders.status` for retained local observations.
Use `reconciliation.conflict` to inspect a retained execution contradiction.
The response gives the instrument, evidence source, retained stage count and
the number and verification time of proposed fee changes. A proposal leaves
the account quarantined. A null conflict cannot establish broker agreement.
Use the opaque `order_alias` to filter `orders.fills` and
`reports.commissions`. Commission totals cover one page, separately per
currency. Rotating the key changes the aliases. Recorded status cannot
confirm a current order, and local history excludes opening orders.

Production journals can also expose `accounts.transfers`,
`corporate_actions.coupon`, `corporate_actions.dividend`,
`corporate_actions.tax` (dividend withholding only) and
`derivatives.variation_margin`. Times use UTC nanosecond strings in
`[start_ns, end_ns)`. Totals are signed RUB nanounits over the entire
selected interval, including records beyond the current page. Results
cover retained postings only. Missing verification may produce an error,
and old archives can lack postings present at the broker.

Use `reconciliation.orders` to check local submissions against the last
retained order states. To enable `reconciliation.fills` and
`reconciliation.replay`, set `provider_snapshot` in the archive entry
to the absolute path of the original provider's `snapshot_json()` output.
Each check takes only `account`. Fills are compared to final reports
when commissions are resolved. Replay compares two local reads without
restoring node state. Neither check establishes live broker agreement.

## LiveNode recovery checks

Use `--recovery /private/recovery.toml` for stdio or set the HTTP
`recovery` path to the same file. Point `base_dir` at a private, immutable
copy of a native EventStore directory. Use the original trader, instance
and run IDs. Replace the example instruments and accounts with the scope
of the snapshot. Keep the instance subdirectory and its original run
files together. The server accepts up to 4,096 journal and marker files
totaling at most 512 MiB. Use regular files without links.

```toml
[runs.demo]
base_dir = "/private/snapshots/paper"
instance_id = "11111111-2222-4333-8444-555555555555"
trader_id = "RECOVERY-001"
run_id = "1798590000000000000-1a2b3c4d"
instruments = ["SBER-TQBR.MOEX"]
accounts = []
readers = ["operator-subject"]
local = true
```

Local access requires `local = true`. HTTP requires `read` and `recovery`
scopes and membership in both reader lists. Check
`system.configuration.recovery_aliases` and pass only `{"alias": "demo"}`
to each tool. `node.recovery` explicitly replays the selected run.
`reconciliation.restart` compares that replay with automatic recovery
from an interrupted run in a separate copy. Review any status gaps and
differences before making decisions. The counts describe explicit replay.
A successful restart comparison reports `matched = true`. Both checks
return `broker_checked = false` and `trading_enabled = false`.
The isolated node runs without broker clients or strategies. These checks
cannot establish agreement with a live account, start trading or modify
the source snapshot.

### Archived sandbox option expiry

Set `expiry = true` only for an archive with exactly one authorized
`TBANK_SANDBOX-` account. Restrict its instruments and reader list.
This additional permission exposes contract counts and settlement amounts
from recorded account events to those readers. Confirm the alias appears in
`system.configuration.expiry_aliases`, then call `derivatives.expiry` with
`alias` and `instrument_id`. The amount is in RUB nanounits and the event
time is UTC Unix nanoseconds. A reported zero is distinct from a missing
posting. The tool rejects missing or conflicting reports.

The source is an operator-supplied snapshot. This operation does not
authenticate its origin, contact the broker or confirm delivery of shares.
`node.recovery` and `reconciliation.restart` omit the settlement details.

Native Rust and Python callers can read these postings with
`OptionExpirationPosting::from_account_state` and
`TBankOptionExpirationPosting.from_account_state`. The caller supplies
the reported T-Bank margin account event.

## Isolated Python paper sessions

Use the same Strategy and StrategyConfig as in backtest.create_v2. The worker
imports the registered project inside a disposable networkless container.
It starts a sandbox LiveNode with one simulated MOEX account for the entire
panel. TQBR shares use CASH. SPBFUT futures use MARGIN with broker collateral
per exchange lot. Do not mix the two boards in one recording for this tool. No account
credentials, broker execution client or paper control database enter the
container. A session requires paper, strategy, research and catalog write access.

1. Register the project with `research.strategy_register`. Subscribe to
   quotes or call `self.subscribe_book_depth(key, BookType.L2_MBP, depth=10)`
   in `on_start`. The client name is MOEX.
2. Start `market.record_start` with TQBR share or SPBFUT contract UIDs. Allow time for queueing,
   container startup and the observation window. Wait for running status.
3. Call `paper.run_python` with the recording ID and the immutable version.

```json
{
  "strategy": {"strategy_id": "<strategy_id>", "version": 1, "config": {}},
  "record_id": "<record_id>",
  "cash_rub": "300000",
  "seconds": 60,
  "idempotency_key": "pair-forward-1"
}
```

The observation window is 10 to 86,390 seconds. The recording must have at least
ten additional seconds remaining both at claim and when the isolated child
has loaded its dependencies and prepared the strategy. Only then does the
worker recheck the lease and attach the recorder. `worker_startup_ms` measures
container launch through attachment, excluding queue latency. The worker
and server must share the same private jobs filesystem with hard links.
The child receives a read-only file containing instrument definitions,
exchange trading statuses, heartbeats and L2 snapshots with up to ten levels
on each side. Each snapshot supplies the matching engine before its derived
two-sided quote. `depths` counts accepted snapshots by instrument, including
one-sided books. `quotes` counts only valid two-sided observations. REST snapshots never drive fills. A lost heartbeat or stopped recorder
fails the session. A session reports `execution_valid=false` if any instrument
requested via a quote or depth subscription received no fresh quotes, even if another
leg filled. `missing_quotes` lists those instruments. `quote_coverage` reports
the first and last exchange event, largest interval between accepted events
and counts of stale or invalid and out-of-order observations per instrument.
`stale_at_receipt` counts quotes already too old at recorder receipt.
`stale_in_transit` counts quotes that crossed the freshness limit before the
worker could process them. `max_delivery_ns` measures the largest observed
delay from receipt to processing. These counts cover the full session,
including subscriptions later removed.
They do not guarantee simultaneous liquidity or a complete order book.
Check `requested_seconds`, `elapsed_ms` and `window_complete` for early shutdown.
A long session occupies a worker slot. Size the recording for queue and startup
delays. The recording event limit and the 128 MiB feed limit still apply.
A longer window alone does not provide daily settlement data.

For SPBFUT perpetuals an operator can supply a final daily fixing. Place the
original `<archive_sha256>.issday` RFUD capture under `moex/paper/` beside the
jobs database, then atomically replace `<SECID>.json` in the same directory.
Use the historical calendar's nanosecond `at`, one `mark` from its `marks`
(including perpetual specification and fixing), and one `archive` from its
`rfud` list. The operator supplies the actual cutoff. The recorder checks
the capture digest, receipt time, price and funding against the fixing.
It rejects retrospective captures and conflicting daily fixings. A session
must be attached by the cutoff. A fill after the cutoff before processing
the payment invalidates the run because the position may have changed.

The native sandbox applies the signed cash change once to the virtual RUB
balance and position. Inspect the `funding` artifact for receipts and
`funding_cash_rub` for their sum. A null sum means no verified receipt.
An operator can omit `archive` for a current Moscow day. In that case the
recorder checks its latest saved RFUD observation for that contract and day.
The receipt must fall between availability of both the mark and fixing and the
cutoff, inclusive. A newer eligible observation supersedes a matching older
one even when the new price or swap is missing. Supply the record **before**
the cutoff to allow a direct ISS lookup if the recorder has no matching
receipt. The recorder retries at most once every ten seconds per contract,
stores matching evidence as `<sha256>.issobs` and rechecks the digest, values
and confirmed mark at posting. Inspect `paper_funding` in `market.record_status`
for the receipt source (`recorder` or `direct`) and `rfud_received_ns` in the
funding artifact.
A missing or mismatched observation at the cutoff fails the paper trial.
Current-day observations cannot be used as completed historical archives.

The operator still supplies finality, the specification, price, signed swap,
dividend evidence and actual cutoff. The provisional page alone never
authorizes a payment. Without an operator record there is no scheduled
payment. Verify coverage before interpreting returns.

Inspect `backtest.result` and the `order_events` and `fills` artifacts.
Treat results as untrusted. Cancel via `backtest.stop`. A new observation
window requires a new job. No positions carry over between sessions.
The L2 model consumes displayed liquidity across price levels. A snapshot
cannot establish queue priority or simultaneous fills for two legs.
The sandbox charges 0.05% per fill and uses
a five-second market price age limit. Order submissions and modifications
each have a limit of six per minute. For futures, `margin` in the summary and the
`margin` artifact expose the current per-side requirements, contract
multipliers, admission deadlines, free cash and initial and maintenance
reserves. The artifact records changes observed by the worker loop.
The native account revalues held lots and working orders on definition
updates. A new position requires a confirmed trading session and broker
collateral received within 120 seconds or an earlier provider deadline.
An expired collateral quote cannot fund an increase in exposure. The
restriction on expired collateral still permits position reductions.

For fixed point value SPBFUT contracts the operator can publish verified
variation panels by atomically replacing `moex/paper/clearing.json`
beside the jobs database. Supply `session` (a native `FuturesClearingSession`
with no perpetual payments) and `terms` (the corresponding `DatedTerms` array).
Include every contract in the recording and use integer nanosecond clocks.
For multiple intraday clearings use `{"panels": [ ... ]}` with one complete
panel per cutoff, strictly increasing timestamps and distinct session IDs.
Keep the file under 64 KiB. Append confirmed panels and retain them through
delivery. The recorder forwards due panels once in order to sessions
attached by each cutoff. An older panel cannot follow a later funding or
variation posting. Check `paper_clearing` in `market.record_status` for
forwarding progress and the worker artifacts for actual account changes. The wallet rejects changed positions after
the cutoff, incompatible multipliers and conflicting replays. The mark
resets the basis for future fills. Inspect `variation_margin` and
`variation_cash_rub` separately from daily funding. A null total means
no panel was posted. The operator authenticates prices and source digests.
REST quotes and provisional RFUD values cannot authorize cash changes.

### Confirmed Plaza II panels

For a trusted gateway export, write the
[normalized clearing projection](../crates/adapters/russian/README.md#confirmed-clearing-exports)
as `<sha256>.clr` under `moex/paper/`. Use the same `clearing.json` path and
the same ordered panels mechanism described above. For each confirmed panel
provide `terms` and replace `session` with `forts_clr_repl`, an object with
the following fields.

| Field            | Meaning                                                                                         |
| ---------------- | ----------------------------------------------------------------------------------------------- |
| `archive_sha256` | Digest of the authenticated snapshot.                                                           |
| `bindings`       | Independent dated inventory and session IDs from the adapter guide.                             |
| `cutoff_ns`      | Actual position cutoff, no later than the exchange readiness event.                             |
| `rfud`           | Map each perpetual SECID to an independent `.issobs` digest. Use `{}` for dated contracts only. |

Keep both archives and the manifest outside writable strategy directories.
Each archive and the manifest are limited to 64 KiB each. An operator or
trusted exporter must atomically publish the manifest after the files.
A matching snapshot automatically supplies prices and funding to the
virtual wallet. Supply no parallel `<SECID>.json` for the same payment.
The worker checks the RFUD price and swap, the contract multiplier and the
absence of fills after the cutoff. Nonzero dividend carry remains unsupported.
Only workers attached at the economic cutoff can receive the panel.
The variation artifact includes the cutoff, event ID, exchange event time,
archive digest and actual receipt time (`at_ns`). Cash is never backdated.
Missing gateway access or a missing manifest cannot establish a completed
clearing. No CGate connection or live brokerage privilege is enabled by MCP.

The paper worker calls the native sandbox `process_futures_liquidations_json`
between futures updates. The simulation compares RUB balance plus unrealized
PnL at executable bids and asks to the sum of the current broker initial
collateral for held lots on their opening sides. This conservative policy
does not reproduce a broker maintenance threshold, spread credits or offsets.
A missing fresh quote, trading permission or collateral publication defers
the decision. Inspect `collateral_check` for unpriced legs and null amounts.

On a breach the virtual wallet locks submissions and modifications, cancels
resting venue orders, then issues IOC closes through the native matching
engines. An unfilled remainder needs a fresh quote. The session stops once
positions and outstanding venue orders are gone. A liquidation invalidates
the run for promotion even when the close succeeds. Inspect the
`liquidations` artifact for the trigger, generated order IDs and remaining
exposure. Check `liquidation_pending` at timeout. Restarting a paper job
creates a fresh wallet. Dividend carry still requires dated historical data.

For a scheduled roll within one paper session, register the current
[calendar spread example](../examples/live/russian/calendar_spread.py)
with the same configuration schema as the dated backtest. The recorder
must cover the perpetual and all dated legs. Supply future boundaries
inside the recording window, allowing time for queue startup and final
fills. The example uses native netting IDs and subscribes to every leg.
The paper feed supplies depth and quotes. Omit `roll_min_volume`, which
requires completed hourly trade bars. The session does not migrate open
positions across jobs or guarantee fills for either leg.

The prepared DirectedFuture node below is available for operator-directed
orders without uploading code.

After upgrading the sandbox image, operators can keep a worker for an old
image and list its immutable ID in `replay_images` in the remote TOML. This
only permits starting or repeating stored research jobs with a matching
runner digest. When the runner changes too, pin the exact pair as
`sha256:<image hex>@<runner hex>`. The original controller must serve that
pair. `backtest.repeat` copies the stored trial JSON unchanged, including
omitted fields. The current API can display defaults that did not exist in
the original worker. Old runs retain their original calculation rules. For corrected
dividend attribution on intraday calendars, create a new job.
New jobs always use `native_image`. Remove the retained ID
when the corresponding worker is decommissioned.

### On-demand archived research workers

Keep the primary controller running. On a dedicated Docker research host,
one lightweight dispatcher can wake retained controllers for older jobs.
This saves memory at the cost of a cold start. Keep one dispatcher per queue.
For each allowed image and runner pair, use `docker create` with the original
controller image, mounts and isolation, restart policy `no`, entrypoint
`python` and the following arguments in order.

```text
-IB -m nautilus_mcp.research_worker --jobs /data/jobs.sqlite --dataset revision --parquet /market --native-image sha256:<image hex> --once
```

Record the full immutable container ID in a private, read-only operator file.
Verify the runner digest in the retained image against the job before adding it.
Keep this file outside the writable catalog, job directory and strategy inputs.

```json
{
  "jobs": "/data/jobs.sqlite",
  "dataset": "revision",
  "controllers": {"sha256:<image hex>@<runner hex>": "<64 hex container ID>"}
}
```

Run `python -IB -m nautilus_mcp.replay_worker /config/replays.json` with
read-only queue access and the Docker CLI on that host. Docker access is
privileged. Never mount its socket into the strategy container or MCP server.
The dispatcher observes queued jobs and expired offline leases. It starts at
most one retained controller at a time. Only the original controller claims
jobs and writes results. No paper session is resumed. This does not grant
access to additional runtimes through `replay_images`.
Before retiring a continuously running controller, verify an isolated replay
and drain pending work. For rollback, stop the dispatcher, let any one-shot
controller finish and restart the original retained controllers.

## Directed paper orders

The operator can start a dedicated `DirectedCash` strategy on one native
sandbox LiveNode. It uses T-Bank sandbox quotes and a virtual RUB cash
account. There is no broker execution client in this worker. WeeklyCash
and other existing workers cannot accept these entry requests.

Prepare a private JSON profile on the node host. Replace both example
timestamps with UTC nanoseconds for the intended window, at most 24 hours.

```json
{
  "instrument_id": "SBER-TQBR.MOEX",
  "starting_cash_rub": "50000.00",
  "max_order_rub": "5000.00",
  "max_position_units": 10,
  "max_loss_rub": "3500.00",
  "max_entries": 2,
  "open_ns": 1800000000000000000,
  "close_ns": 1800003600000000000
}
```

For a virtual `DirectedFuture` account, set `instrument_id` to an SPBFUT
listing such as `GLDRUBF-SPBFUT.MOEX` and `max_position_units` to 1.
The contract must have a RUB settlement currency, unit lot and multiplier,
and broker collateral for each side. The worker uses simulated margin
execution and the native per-lot model. Check `reports.strategy.sample.futures`
for both per-lot amounts, their receipt time, free cash and account reservations.
The broker's margin reference price can predate the current quote.

The entry requires a continuous exchange session with limit permission, a
fresh two-sided exchange quote from this session and collateral observed
within 120 seconds. Set the order and loss limits high enough to cover
the entire contract notional plus the modeled entry fee. For a nonempty
`sample.entry.futures`, pass one unit and the exact ask to `orders.limit`.
The worker submits an IOC buy, so an unfilled remainder cannot rest.
Use `positions.close` for a reduce-only exit. This is a long-only execution
test. It does not model a clearing cycle, variation margin, funding,
expiry, or liquidation. Stop before a clearing boundary and verify that
positions are flat before stopping the node.

For RUB bonds use a TQOB listing such as `SU26238RMFS4-TQOB.MOEX` or a TQCB
listing such as `RU000A105RF6-TQCB.MOEX`. Amortizing issues require a
complete ISS payment schedule verified by the provider. Both nominal and
settlement currency must be RUB. The worker rejects foreign principal.
Set `max_position_units` to the exact purchase size in securities, a multiple
of the listing lot. Add a `bond` object with a fixed simulated `fee_rub` string
such as `"0.30"` and an integer `stop_at_ns` after delivery and the planned exit.
Keep the worker running through settlement. The entry expires at `close_ns`.
The worker requires a current ISS board, T-Bank definition and two-sided quote.
A changed issue schedule can require a new deployment.

When `sample.entry.bond` is present, use only `orders.limit` with that version,
`units` equal to `sample.entry.max_units` and `limit_price` equal to
`sample.entry.ask` in clean percent. Review the RUB cash reserve including
accrued interest and the fixed fee, settlement time and GTD expiry first.
The strategy checks the native portfolio requirements again before submission.
If the opportunity disappears or its reservation changes, the outcome is
`changed`. Read a new sample before deciding whether to submit another request.
A risk halt returns `restricted`. The same cash and loss budget applies. Wait for
`sample.bond_exit` after delivery to request a covered GTD sale.
Stop orders, brackets and amendments are unavailable for this entry.

On 30 December 2026 six independent paper workers used live T-Bank
sandbox quotes and ISS terms. Each accepted one GTD buy through MCP and
reported a native fill for one security with a fixed simulated fee of
0.30 RUB. The workers stopped before delivery. This exercise covers the
entry path only. The settlement and exit tests use replay data.

| Issue        | Clean fill (%) | Accrued (RUB) | Reserved with fee (RUB) |
| ------------ | -------------- | ------------- | ----------------------- |
| SU26238RMFS4 | 49.900         | 6.42          | 505.72                  |
| SU26243RMFS4 | 65.912         | 8.86          | 668.28                  |
| SU26240RMFS0 | 55.850         | 27.80         | 586.60                  |
| RU000A10FA72 | 87.55          | 2.88          | 878.68                  |
| RU000A1082Y8 | 95.28          | 6.85          | 959.95                  |
| RU000A10C634 | 79.58          | 8.85          | 804.95                  |

Run the installed worker with a new control file. Point the MCP server at
that same file via `--paper-control`. Keep the token and profile local.

```bash
nautilus-mcp-paper --profile profile.json --token-file sandbox-token.txt --control session.sqlite
```

1. Call `node.status` and verify the ready deployment, strategy and listing.
   Call `node.start` with the observed `deployment_id`, `strategy`, `instrument`
   and a fresh `idempotency_key`. This starts the fixed strategy together with
   its prepared paper LiveNode. Poll `node.status` for the running phase.
   Dataset workers require `strategy.start` with an owned configuration.
2. Read `reports.strategy`. A non-null `sample.entry` gives the current
   version, lot, tick, ask, timestamp, remaining entry count and limits.
   Entries require a flat idle cash account, a fresh two-sided quote
   and an active risk engine within the operator window.
3. Call `orders.limit` with `deployment_id`, `idempotency_key` and an
   `order` object containing `version`, integer `units` in whole shares
   and a decimal string `limit_price` in RUB per share. For
   `orders.stop_limit`, also supply a decimal string `trigger_price`
   above the ask and at or below the buy limit.
   For `orders.linked`, supply `stop_price` below both the current bid
   and the limit, and `profit_price` above the limit. Both are positive
   decimal strings in RUB per share on the listing tick grid.
   The native bracket attaches a reduce-only stop-market sell and a
   reduce-only limit sell to the buy. The exits update one another on
   partial fills and cancel the sibling on a full exit. Individual legs
   are excluded from amendments and selective cancellation. Use
   `risk.cancel_owned` to request cancellation of all owned orders,
   then verify the remaining position and orders before proceeding.
4. Match the receipt to `sample.processed_ns`. Check the resulting
   orders and positions. Each submission consumes one entry even if
   risk later denies it. Retrying the identical request with the same
   key returns its receipt. A new request needs a new key.

For shares these tools submit DAY buys through Strategy and RiskEngine. They never
borrow or pyramid. The admission budget includes the modeled 0.05% entry
fee rounded up to kopecks. It is the smallest of free cash, the order
cap and cash above the initial balance less the loss allowance. The loss
allowance applies to this deployment and is checked when flat. It does
not force liquidation. A fresh worker has a new simulated balance.
The native per-order notional cap also applies to exits. Verify any
rejection and the remaining position before shutdown. Halting new
orders or stopping the node does not guarantee cancellation or a flat
account. On orderly shutdown the directed bond strategy requests cancellation
of its own working orders for the configured instrument. It leaves filled
positions intact.

### Directed paper exits

After a fill, read `reports.strategy`. A non-null
`sample.position.protection` reports the bid, quote time, tick, quantity
and order cap for a single long position. Choose one exit and pass the
deployment ID, a fresh idempotency key and `sample.position.version` as
`position_version`. Use decimal strings in RUB per share.

| Tool                   | Parameter                                                   | Native DAY sell      |
| ---------------------- | ----------------------------------------------------------- | -------------------- |
| `orders.stop_loss`     | `trigger_price` below the bid                               | Stop market          |
| `orders.take_profit`   | `trigger_price` above the bid                               | Market if touched    |
| `orders.trailing_stop` | Positive `trailing_offset` in whole ticks, expressed in RUB | Trailing stop market |

The native strategy binds the entire remaining quantity and position ID,
sets `reduce_only` and uses the bid for sell triggers. A trigger initiates
market execution. The fill can differ from the trigger price. An exit needs
a fresh quote and no other working orders on the account. The worker rechecks
these conditions and the position revision before submission. A risk halt
blocks new exits. Existing orders can still fill.

Check the processed receipt, open order, trigger and resulting position.
A second independent exit is blocked while an order is working. To replace
protection, cancel the working order, verify its final state and read the
position again. The position has no working protection during that gap.

# Nautilus MCP

This read-only server loads a local Russian adapter catalog audit. It has no trading
or account access. The workflow inventory in `acceptance.toml` separates native entry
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

Append `--parquet /path/to/catalog` to enable native MOEX minute and hourly LAST bars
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
pending events. The operator must verify the meaning and provenance of each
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

## Archived events

With a Parquet catalog configured, use `market.quotes`, `market.trades`,
`market.depth`, `market.status` and `derivatives.greeks` for native records.
Supply a unique MOEX instrument ID and UTC nanosecond strings for `start_ns`
(inclusive) and `end_ns` (exclusive). The range filters `ts_init` and spans at
most 60 seconds. Read an immutable snapshot when paging by zero-based `offset`
in increments of 100. Empty results indicate no archived rows in the range.
Concurrent prints retain their individual trade IDs. Prices, sizes, nanosecond
times and sequence numbers are decimal strings. Greeks use the native floating
point convention reported with each observation.

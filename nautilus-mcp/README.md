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
uv pip install --python python/.venv/bin/python -r nautilus-mcp/requirements.txt
cargo run --locked -j 2 -p nautilus-russian --example catalog_audit -- replay /path/to/copy
python/.venv/bin/python nautilus-mcp/nautilus_mcp.py /path/to/copy/catalog-grid.jsonl
```

Append `--parquet /path/to/catalog` to enable native MOEX minute and hourly LAST bars
and file coverage. Only server-configured paths are used. Query times are strings of
UTC nanoseconds with an inclusive start and exclusive end on ts_init. File ranges
can include gaps. Tick prices use the original quotation units. Instrument lot sizes
and bar volumes are in instrument units. Current reference terms cannot establish
historical eligibility.

## Streamable HTTP

Run `python/.venv/bin/python nautilus-mcp/remote.py /path/to/settings.toml`.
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

Run `python/.venv/bin/python -m pytest nautilus-mcp` to check the native inventory,
stdio and HTTP authentication, tool schemas, ambiguous identities and Parquet
round trips. The HTTP test uses an in-process ASGI client. It does not certify
a deployed TLS endpoint or an external OAuth server.

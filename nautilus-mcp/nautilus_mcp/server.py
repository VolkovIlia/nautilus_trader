# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Serve an immutable native catalog audit through the MCP Python SDK.
"""

import argparse
import asyncio
import hashlib
import json
import os
import sys
import tomllib
from collections import Counter
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Annotated
from typing import Literal

from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.account_risk import ProductionReads
from nautilus_mcp.account_risk import register_limits
from nautilus_mcp.account_risk import register_margin
from nautilus_mcp.accounts import register_accounts
from nautilus_mcp.accrual import register_accrual
from nautilus_mcp.algorithm import register_algorithm
from nautilus_mcp.archives import register_archives
from nautilus_mcp.broker_reports import register_reports
from nautilus_mcp.catalog_write import MINUTE
from nautilus_mcp.catalog_write import principal as catalog_principal
from nautilus_mcp.catalog_write import register_publications
from nautilus_mcp.concurrent_orders import register_concurrent_orders
from nautilus_mcp.discovery import INSTRUCTIONS
from nautilus_mcp.discovery import register_discovery
from nautilus_mcp.exercise import register_exercise
from nautilus_mcp.experiments import register_experiments
from nautilus_mcp.history import register_history
from nautilus_mcp.jobs import Queue
from nautilus_mcp.jobs import register_jobs
from nautilus_mcp.market import register_market
from nautilus_mcp.market_orders import register_market_orders
from nautilus_mcp.order_logs import register_order_logs
from nautilus_mcp.paper import paper_principal
from nautilus_mcp.paper import register_paper
from nautilus_mcp.pnl import register_pnl
from nautilus_mcp.recovery import RecoveryAccess
from nautilus_mcp.recovery import register_recovery
from nautilus_mcp.research import register_research
from nautilus_mcp.sandbox_admin import register_admin
from nautilus_mcp.screening import register_screening
from nautilus_mcp.settlements import register_settlements
from nautilus_mcp.snapshots import register_snapshots
from nautilus_mcp.snapshots import sandbox_data
from nautilus_mcp.subscriptions import register_subscriptions
from nautilus_trader import __version__
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.core import NAUTILUS_VERSION


MATRIX = tomllib.loads(Path(__file__).with_name("acceptance.toml").read_text(encoding="utf-8"))
READ = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False)
Identifier = Annotated[str, Field(min_length=1, max_length=256)]
Key = Literal["uid", "figi", "native_id", "ticker"]


class Instrument(BaseModel, frozen=True, strict=True):
    """
    Represent native catalog facts without broker credentials.
    """

    family: str
    uid: Identifier
    figi: str | None
    ticker: str
    board: str
    exchange: str | None = None
    native_id: str | None
    broker_lot: int | None
    broker_tick: str | None
    api_trade_available: bool | None
    exact_native_grid: bool


class Amount(BaseModel, frozen=True, strict=True):
    """
    Preserve the exact broker money representation.
    """

    currency: str
    amount: str


class Member(BaseModel, frozen=True, strict=True):
    """
    Describe one constituent with its original published weight.
    """

    uid: str
    ticker: str
    class_code: str
    weight: str


class Specification(BaseModel, frozen=True, strict=True):
    """
    Describe one catalog observation without inferring point-in-time eligibility.
    """

    name: str | None = None
    instrument_kind: str | None = None
    position_uid: str | None = None
    isin: str | None = None
    currency: str | None = None
    nominal: Amount | None = None
    maturity_date: str | None = None
    coupon_quantity_per_year: int | None = None
    basic_asset: str | None = None
    basic_asset_position_uid: str | None = None
    basic_asset_size: str | None = None
    expiration_date: str | None = None
    direction: str | None = None
    style: str | None = None
    payment_type: str | None = None
    settlement_type: str | None = None
    strike_price: Amount | None = None
    buy_available_flag: bool | None = None
    sell_available_flag: bool | None = None
    index_composition: tuple[Member, ...] = ()


class Reference(Instrument):
    """
    Pair a broker identity with its current reference details.
    """

    specification: Specification | None = None

    @property
    def is_index(self) -> bool:
        """
        Identify MOEX index data without inferring a trading grid.
        """
        return (
            self.family == "Indicatives"
            and self.specification is not None
            and self.specification.instrument_kind == "INSTRUMENT_TYPE_INDEX"
            and bool(self.ticker and self.board)
            and self.native_id == f"{self.ticker}-{self.board}.MOEX"
        )


class Resolution(BaseModel):
    """
    Explain a unique result or a failed resolution.
    """

    status: Literal["resolved", "unknown", "ambiguous", "invalid_grid", "data_only"]
    instrument: Instrument | None = None


class Quality(BaseModel):
    """
    Summarize one immutable audit snapshot.
    """

    rows: int
    exact_native_grid: int
    families: dict[str, int]
    sha256: str


class Catalog:
    """
    Load one server-selected catalog generation and reject duplicate UIDs.
    """

    def __init__(self, path: Path) -> None:
        """
        Read a native grid audit.
        """
        data = path.read_bytes()
        rows = [Reference.model_validate_json(line) for line in data.splitlines()]
        if not rows or len({row.uid for row in rows}) != len(rows):
            raise ValueError("Empty catalog or duplicate UID")
        self.rows = tuple(sorted(rows, key=lambda row: row.uid))
        self.ids = Counter(row.native_id for row in rows)

        self.by_uid = {row.uid: row for row in rows}
        self.lookup = {key: defaultdict(list) for key in ("uid", "native_id", "ticker", "figi")}
        self.chains = defaultdict(list)

        for row in self.rows:
            for key, index in self.lookup.items():
                if value := getattr(row, key):
                    index[value].append(row)
            spec = row.specification
            if (
                row.family in {"Options", "Futures"}
                and row.native_id
                and row.native_id.endswith(".MOEX")
                and spec
                and spec.expiration_date
            ):
                if spec.basic_asset_position_uid:
                    self.chains["position_uid", spec.basic_asset_position_uid, row.family].append(
                        row,
                    )

                if spec.basic_asset:
                    self.chains["broker_label", spec.basic_asset, row.family].append(row)

        for group in self.chains.values():
            group.sort(
                key=lambda r: (
                    r.specification.expiration_date,
                    Decimal(r.specification.strike_price.amount)
                    if r.specification.strike_price
                    else Decimal(0),
                    r.uid,
                ),
            )

        self.quality = Quality(
            rows=len(rows),
            exact_native_grid=sum(row.exact_native_grid for row in rows),
            families=dict(Counter(row.family for row in rows)),
            sha256=hashlib.sha256(data).hexdigest(),
        )

    def matches(self, key: Key, value: str, board: str | None) -> list[Reference]:
        """
        Find exact matches, retaining all boards when no board is supplied.
        """
        return [
            row for row in self.lookup[key].get(value, ()) if board is None or row.board == board
        ]


@dataclass(frozen=True)
class SandboxReads:
    """
    Bind optional market access and account aliases to trusted server inputs.
    """

    market: TBankHistoryClient | None = None
    accounts: Path | None = None
    paper_control: Path | None = None


@dataclass(frozen=True)
class ServerSources(SandboxReads):
    """
    Add independent offline archive access to the configured sandbox services.
    """

    archives: Path | None = None
    stream_token_file: Path | None = None
    broker_reports: Path | None = None
    production_accounts: Path | None = None
    sandbox_admin: Path | None = None
    catalog_write: bool = False
    catalog_staging: Path | None = None
    repair_delay_ns: int | None = None
    recovery: Path | None = None
    trade_cache: Path | None = None
    settlements: Path | None = None
    order_logs: Path | None = None


def _register_sandbox(
    server: FastMCP,
    catalog: Catalog,
    sandbox: SandboxReads,
    production: ProductionReads | None = None,
    jobs: Path | None = None,
) -> Callable[[], list[str]]:
    access = (
        register_accounts(server, sandbox.accounts, production)
        if sandbox.accounts is not None
        else None
    )
    trade_cache = sandbox.trade_cache if isinstance(sandbox, ServerSources) else None
    if trade_cache is not None and (
        sandbox.market is None or os.name != "posix" or not trade_cache.is_dir()
    ):
        raise ValueError("Trade cache requires a sandbox data provider and a POSIX directory")
    stream = sandbox.stream_token_file if isinstance(sandbox, ServerSources) else None
    if sandbox.market is not None:
        lock = asyncio.Lock()
        register_snapshots(server, catalog, sandbox.market, lock)
        register_market(server, catalog, sandbox.market, lock, trade_cache)
        register_accrual(server, catalog, sandbox.market, lock)
        if stream is not None:
            register_subscriptions(server, catalog, sandbox.market, lock, stream, jobs=jobs)

    def visible() -> list[str]:
        enabled = []

        if access:
            accounts, monitoring = access()
            if accounts:
                enabled.extend(MATRIX["mcp"]["accounts"])

            if monitoring:
                enabled.extend(MATRIX["mcp"]["monitoring"])

        if sandbox.market is not None:
            enabled.extend(MATRIX["mcp"]["snapshots"])
            if stream is not None:
                enabled.extend(MATRIX["mcp"]["streams"])
        return enabled

    return visible


def _register_publications(
    server: FastMCP,
    catalog: Catalog,
    parquet: Path | None,
    sources: SandboxReads,
    queue: Queue | None,
) -> Callable[[], list[str]]:
    if not isinstance(sources, ServerSources):
        return list
    delay = sources.repair_delay_ns
    if delay is not None and (
        not sources.catalog_write or sources.market is None or not 0 <= delay < MINUTE
    ):
        raise ValueError("Expected sandbox history, catalog writes and a sub-minute replay delay")

    if not sources.catalog_write:
        return list

    if parquet is None:
        raise ValueError("Catalog writes require a Parquet directory")
    staging = sources.catalog_staging
    operations = MATRIX["mcp"]["imports"].copy()
    jobs = None

    if staging is not None:
        if not queue or not queue.native_image or not staging.is_dir() or staging.samefile(parquet):
            raise ValueError("Expected distinct staging and native research catalogs")
        jobs = queue.path
        operations.append("catalog.publish")

    if queue and queue.native_image and sources.stream_token_file and sources.market:
        operations.extend(MATRIX["mcp"]["recording"])
    register_publications(server, staging or parquet, catalog, sources.market, delay, jobs=jobs)
    if delay is not None:
        operations.extend(MATRIX["mcp"]["repair"])

    def visible() -> list[str]:
        return operations if catalog_principal(remote=server.settings.auth is not None) else []

    return visible


def _register_production(server: FastMCP, sandbox: SandboxReads) -> ProductionReads | None:
    production = None

    if isinstance(sandbox, ServerSources) and sandbox.production_accounts is not None:
        production = ProductionReads(
            sandbox.production_accounts,
            remote=server.settings.auth is not None,
        )

        register_margin(server, production)
        if sandbox.accounts is None:
            register_limits(server, production, {}, list)
    return production


def _production_reads(production: ProductionReads | None, enabled: list[str]) -> None:
    if production and production.allowed():
        enabled.extend(MATRIX["mcp"]["production_accounts"])
        if production.spot_review_aliases():
            enabled.extend(MATRIX["mcp"]["spot_review"])

        if production.cash_day_aliases():
            enabled.extend(MATRIX["mcp"]["cash_day"])

        if "accounts.limits" not in enabled:
            enabled.append("accounts.limits")


def _register_sources(  # noqa: PLR0913 - Optional recording store.
    server: FastMCP,
    catalog: Catalog,
    sources: SandboxReads,
    production: ProductionReads | None,
    recovery: RecoveryAccess | None,
    *,
    jobs: Path | None,
) -> Callable[[], list[str]]:
    sandbox = _register_sandbox(server, catalog, sources, production, jobs)
    authorized = (
        register_archives(server, sources.archives)
        if isinstance(sources, ServerSources) and sources.archives is not None
        else None
    )

    def visible() -> list[str]:
        enabled = sandbox()
        _production_reads(production, enabled)
        if recovery and recovery():
            enabled.extend(MATRIX["mcp"]["recovery"])
            if recovery(expiry=True):
                enabled.extend(MATRIX["mcp"]["expiry"])

        if authorized is None:
            return enabled
        archives, postings, replay = authorized()
        if archives:
            enabled.extend(MATRIX["mcp"]["archives"])

        if replay:
            enabled.extend(MATRIX["mcp"]["replay"])

        if postings:
            enabled.extend(MATRIX["mcp"]["postings"])
        return enabled

    return visible


def _research_access(*, remote: bool) -> bool:
    if not remote:
        return True
    token = get_access_token()
    return bool(token and token.subject and "research" in token.scopes)


def _research_configuration(queue: Queue | None, *, remote: bool) -> dict[str, str]:
    allowed = queue is not None and _research_access(remote=remote)

    return {
        "research": queue.dataset if queue and allowed else "disabled",
        "research_archives": json.dumps(sorted(queue.archives)) if queue and allowed else "[]",
        "research_access": "enabled"
        if allowed
        else ("permission_required" if queue else "not_configured"),
        "research_reference": "required"
        if queue and allowed and queue.reference_catalog
        else "disabled",
        "research_worker_last_poll_ns": queue.last_poll_ns() if queue and allowed else "",
    }


def _validate_reference(queue: Queue, parquet: Path | None, sandbox: SandboxReads) -> None:
    if queue.reference_catalog is not None:
        if parquet is None or not parquet.is_dir() or parquet.samefile(queue.reference_catalog):
            raise ValueError("Expected distinct primary and reference catalogs")

        if isinstance(sandbox, ServerSources) and sandbox.catalog_write:
            raise ValueError("Reference comparison requires a read-only catalog")


def _register_workflows(
    server: FastMCP,
    catalog: Catalog,
    queue: Queue | None,
    sandbox: SandboxReads,
    parquet: Path | None,
) -> list[str]:
    instruments: set[str] = set()
    research = []

    if queue is not None:
        _validate_reference(queue, parquet, sandbox)
        instruments = {
            r.native_id
            for r in catalog.rows
            if r.family == "Shares"
            and r.exact_native_grid
            and r.native_id
            and catalog.ids[r.native_id] == 1
        }
        register_jobs(server, queue, instruments, remote=server.settings.auth is not None)
        if queue.native_image:
            if parquet is None:
                raise ValueError("Native research requires Parquet")
            native_ids = {
                row.native_id
                for row in catalog.rows
                if row.native_id and catalog.ids[row.native_id] == 1
            }
            register_experiments(
                server,
                queue,
                parquet,
                native_ids,
                remote=server.settings.auth is not None,
            )
            research.extend(MATRIX["mcp"]["native_research"])
        register_research(server, queue, instruments)
        register_pnl(server, queue)
        research.extend(MATRIX["mcp"]["research"])

        if parquet is not None:
            register_screening(
                server,
                parquet,
                instruments,
                reference_catalog=queue.reference_catalog,
            )
            research.extend(MATRIX["mcp"]["screening"])

    paper = sandbox.paper_control
    if paper is not None:
        register_paper(server, paper, queue=queue, instruments=instruments)
    return research


def _register_history(
    server: FastMCP,
    catalog: Catalog,
    parquet: Path | None,
    settlements: Path | None,
    jobs: Path | None,
) -> list[str]:
    available = MATRIX["mcp"]["read"].copy()

    if settlements is not None:
        register_settlements(server, settlements)
        available.extend(MATRIX["mcp"]["settlements"])

    if parquet is not None:
        register_history(
            server,
            parquet,
            {
                r.native_id
                for r in catalog.rows
                if r.native_id
                and (r.exact_native_grid or r.is_index)
                and catalog.ids[r.native_id] == 1
            },
            jobs=jobs,
        )
        available.extend(MATRIX["mcp"]["parquet"])

    return available


def _paper_actions(control: list[str], experiments: list[str], writes: list[str]) -> list[str]:
    if control and experiments:
        control = control + MATRIX["mcp"]["registry"]
        if "market.record_start" in writes and "research.strategy_register" in experiments:
            control = control + MATRIX["mcp"]["python_paper"]
    return control


def register(
    server: FastMCP,
    catalog: Catalog,
    parquet: Path | None = None,
    *,
    queue: Queue | None = None,
    sandbox: SandboxReads = SandboxReads(),
) -> None:
    """
    Register the read surface shared by both transports.
    """
    settlements = sandbox.settlements if isinstance(sandbox, ServerSources) else None
    available = _register_history(
        server,
        catalog,
        parquet,
        settlements,
        queue.path if queue else None,
    )
    order_logs = sandbox.order_logs if isinstance(sandbox, ServerSources) else None
    if order_logs is not None:
        register_order_logs(server, order_logs)
        available.extend(MATRIX["mcp"]["order_logs"])

    admin = (
        register_admin(server, sandbox.sandbox_admin)
        if isinstance(sandbox, ServerSources) and sandbox.sandbox_admin
        else None
    )
    recovery = (
        register_recovery(server, sandbox.recovery)
        if isinstance(sandbox, ServerSources) and sandbox.recovery is not None
        else None
    )
    publications = _register_publications(server, catalog, parquet, sandbox, queue)
    production = _register_production(server, sandbox)
    recording = (
        queue.path
        if (
            queue
            and isinstance(sandbox, ServerSources)
            and sandbox.catalog_write
            and queue.native_image
            and sandbox.stream_token_file
        )
        else None
    )
    visible = _register_sources(server, catalog, sandbox, production, recovery, jobs=recording)
    reports = (
        register_reports(server, sandbox.broker_reports)
        if isinstance(sandbox, ServerSources) and sandbox.broker_reports is not None
        else None
    )
    research = _register_workflows(server, catalog, queue, sandbox, parquet)
    remote = server.settings.auth is not None
    paper = sandbox.paper_control

    _register_instruments(server, catalog)
    register_algorithm(server, catalog)
    register_exercise(server)
    register_concurrent_orders(server, catalog)
    register_market_orders(server, catalog)
    _register_reference(server, catalog)

    @server.tool(name="system.configuration", annotations=READ)
    def configuration() -> dict[str, str]:
        """
        Report enabled storage and execution modes without exposing paths or secrets.
        """
        aliases = reports() if reports else []

        return {
            "spot_review_aliases": ",".join(production.spot_review_aliases()) if production else "",
            "cash_day_aliases": ",".join(production.cash_day_aliases()) if production else "",
            "production_account_aliases": ",".join(production.allowed()) if production else "",
            "broker_reports": "production" if aliases else "disabled",
            "sandbox_admin_aliases": ",".join(admin()) if admin else "",
            "broker_report_aliases": ",".join(aliases),
            "recovery_aliases": ",".join(recovery()) if recovery else "",
            "expiry_aliases": ",".join(recovery(expiry=True)) if recovery else "",
            "trade_cache": "enabled"
            if isinstance(sandbox, ServerSources) and sandbox.trade_cache is not None
            else "disabled",
            "order_logs": "enabled" if order_logs is not None else "disabled",
            "settlements": "enabled" if settlements is not None else "disabled",
            "broker_data": "sandbox" if sandbox.market is not None else "disabled",
            "market_data": "parquet" if parquet else "reference",
            **_research_configuration(queue, remote=remote),
            "trading": "paper" if paper and paper_principal(remote=remote) else "disabled",
        }

    @server.tool(name="system.version", annotations=READ)
    def version() -> dict[str, str]:
        """
        Return the installed Nautilus version and exact reference snapshot digest.
        """
        version = NAUTILUS_VERSION if __version__ == "unknown" else __version__
        return {"nautilus": version, "catalog_sha256": catalog.quality.sha256}

    @server.tool(name="system.capabilities", annotations=READ)
    def capabilities() -> dict[str, list[str]]:
        """
        List available operations and uncovered workflow targets.

        Access depends on server configuration and caller permissions. The
        synthetic_only subset uses fixed quotes in isolated backtests.

        """
        targets = {
            f"{group}.{action}"
            for group, actions in MATRIX["workflow"].items()
            for action in actions
        }

        management = MATRIX["mcp"]["sandbox_admin"] if admin and admin() else []
        writes = publications()
        reads = available + visible()
        if reports and reports():
            reads.extend(MATRIX["mcp"]["broker_reports"])

        experiments = research if _research_access(remote=remote) else []
        control = MATRIX["mcp"]["paper"] if paper and paper_principal(remote=remote) else []
        control = _paper_actions(control, experiments, writes)

        return {
            "read": reads,
            "synthetic_only": MATRIX["simulation"]["tools"],
            "research": experiments,
            "paper": control,
            "catalog_write": writes,
            "sandbox_admin": management,
            "missing": sorted(targets.difference(reads, experiments, control, writes, management)),
        }

    register_discovery(server, capabilities)

    @server.tool(name="catalog.quality", annotations=READ)
    def quality() -> Quality:
        """
        Count rows and exact native price and quantity grids by capture.
        """
        return catalog.quality

    @server.resource("nautilus://acceptance/matrix", mime_type="application/json")
    def matrix() -> str:
        """
        Read baseline implementation evidence and outstanding acceptance targets.
        """
        return json.dumps(MATRIX)

    @server.prompt()
    def review_instrument(uid: str) -> str:
        """
        Prepare a read-only identity review.
        """
        return f"Resolve UID {json.dumps(uid)} and report board, lot, tick and ambiguity."


def _register_reference(server: FastMCP, catalog: Catalog) -> None:
    @server.tool(name="instruments.specification", annotations=READ)
    def specification(uid: Identifier) -> Reference:
        """
        Return broker terms as captured, including exact monetary strings and UTC dates.
        """
        row = catalog.by_uid.get(uid)
        if row is None or row.specification is None:
            raise ValueError("Reference specification unavailable")
        return row

    @server.tool(name="market.index", annotations=READ)
    def index(uid: Identifier) -> Reference:
        """
        Return MOEX index metadata and constituents with unscaled broker weights.
        """
        row = specification(uid)
        if not row.is_index or catalog.ids[row.native_id] != 1:
            raise ValueError("Expected a unique MOEX index")
        return row

    @server.tool(name="derivatives.chain", annotations=READ)
    def chain(
        underlying: Identifier,
        key: Literal["position_uid", "broker_label"] = "position_uid",
        expiry: Annotated[str, Field(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")] | None = None,
        family: Literal["Options", "Futures"] = "Options",
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> list[Reference]:
        """
        Return up to 50 contracts by position UID or label.

        Labels may span multiple assets.

        """
        rows = catalog.chains.get((key, underlying, family), ())

        if expiry is not None:
            date.fromisoformat(expiry)
            rows = [r for r in rows if r.specification.expiration_date[:10] == expiry]
        return rows[offset : offset + 50]


def _register_instruments(server: FastMCP, catalog: Catalog) -> None:
    @server.tool(name="instruments.search", annotations=READ)
    def search(
        key: Key,
        value: Identifier,
        board: Identifier | None = None,
        offset: Annotated[int, Field(ge=0)] = 0,
        limit: Annotated[int, Field(ge=1, le=100)] = 25,
    ) -> list[Instrument]:
        """
        Find exact matches ordered by UID.

        Lot is in units and tick is a decimal quote string.

        """
        return list(catalog.matches(key, value, board)[offset : offset + limit])

    @server.tool(name="instruments.resolve", annotations=READ)
    def resolve(key: Key, value: Identifier, board: Identifier | None = None) -> Resolution:
        """
        Resolve a unique instrument and distinguish data-only indices.
        """
        matches = catalog.matches(key, value, board)
        if not matches:
            return Resolution(status="unknown")
        row = matches[0]
        if len(matches) != 1 or (row.native_id and catalog.ids[row.native_id] != 1):
            return Resolution(status="ambiguous")

        if row.is_index:
            return Resolution(status="data_only", instrument=row)

        if not row.native_id or not row.exact_native_grid:
            return Resolution(status="invalid_grid")
        return Resolution(status="resolved", instrument=row)


def main() -> None:
    """
    Start the local server with optional research jobs.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("catalog", type=Path)
    parser.add_argument("--parquet", type=Path)
    parser.add_argument("--reference-catalog", type=Path)
    parser.add_argument("--catalog-write", action="store_true")
    parser.add_argument("--repair-delay-ns", type=int)
    parser.add_argument("--jobs", type=Path)
    parser.add_argument(
        "--job-archive",
        nargs=2,
        action="append",
        default=[],
        metavar=("DATASET", "FILE"),
    )
    parser.add_argument("--weekly-worker", type=Path, help="Trusted weekly_worker.py path")
    parser.add_argument("--paper-control", type=Path)
    parser.add_argument("--archives", type=Path)
    parser.add_argument("--recovery", type=Path)
    parser.add_argument("--broker-reports", type=Path)
    parser.add_argument("--production-accounts", type=Path)
    parser.add_argument("--native-image")
    parser.add_argument("--dataset")
    parser.add_argument("--sandbox-data-token-file", type=Path)
    parser.add_argument("--settlements", type=Path)
    parser.add_argument("--order-logs", type=Path)
    parser.add_argument("--trade-cache", type=Path)
    parser.add_argument("--sandbox-accounts", type=Path)
    parser.add_argument("--sandbox-admin", type=Path)
    args = parser.parse_args()
    if args.native_image and not args.jobs:
        parser.error("--native-image needs a research queue")

    if bool(args.jobs) != bool(args.dataset):
        parser.error("--jobs and --dataset must be supplied together")
    worker = args.weekly_worker
    if worker is not None and (
        not args.jobs
        or not args.parquet
        or not args.parquet.is_dir()
        or args.catalog_write
        or not worker.is_absolute()
        or worker.name != "weekly_worker.py"
        or not worker.is_file()
    ):
        parser.error(
            "--weekly-worker needs an absolute weekly_worker.py path, jobs and read-only Parquet",
        )

    if args.reference_catalog and not args.jobs:
        parser.error("--reference-catalog needs a research queue")
    archives = {revision: Path(path) for revision, path in args.job_archive}
    if len(archives) != len(args.job_archive) or (archives and not args.jobs):
        parser.error("--job-archive needs distinct revisions and a research queue")
    queue = (
        Queue(
            args.jobs,
            args.dataset,
            native_image=args.native_image,
            reference_catalog=args.reference_catalog,
            job_archives=archives,
        )
        if args.jobs
        else None
    )
    server = FastMCP("nautilus-mcp", instructions=INSTRUCTIONS)
    register(
        server,
        Catalog(args.catalog),
        args.parquet,
        queue=queue,
        sandbox=ServerSources(
            sandbox_data(args.sandbox_data_token_file),
            args.sandbox_accounts,
            args.paper_control,
            args.archives,
            stream_token_file=args.sandbox_data_token_file,
            settlements=args.settlements,
            order_logs=args.order_logs,
            trade_cache=args.trade_cache,
            broker_reports=args.broker_reports,
            production_accounts=args.production_accounts,
            sandbox_admin=args.sandbox_admin,
            recovery=args.recovery,
            catalog_write=args.catalog_write,
            repair_delay_ns=args.repair_delay_ns,
        ),
    )

    if worker is None:
        server.run(transport="stdio")
        return

    if queue is None:
        raise RuntimeError("Missing weekly queue")
    asyncio.run(_serve_weekly(server, worker, queue, args.parquet))


async def _serve_weekly(
    server: FastMCP,
    worker: Path,
    queue: Queue,
    catalog: Path,
) -> None:
    reference_catalog = queue.reference_catalog
    # Only the operator can select the worker. Keep protocol stdout and broker
    # credentials out of the backtest process and its spawned children.
    keys = ("SYSTEMROOT", "WINDIR", "TEMP", "TMP", "TMPDIR")
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-E",
        "-s",
        str(worker),
        "--until-stdin-closes",
        *([f"--reference-catalog={reference_catalog}"] if reference_catalog else []),
        "--",
        str(queue.path),
        queue.dataset,
        str(catalog),
        env={key: os.environ[key] for key in keys if key in os.environ},
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.DEVNULL,
    )
    pipe = process.stdin
    if pipe is None:
        raise RuntimeError("Missing worker control pipe")

    async def monitor() -> None:
        rc = await process.wait()
        if rc or not pipe.is_closing():
            raise RuntimeError("Weekly research worker stopped unexpectedly")

    async with asyncio.TaskGroup() as group:
        group.create_task(monitor())
        try:
            await server.run_stdio_async()
        finally:
            pipe.close()


if __name__ == "__main__":
    main()

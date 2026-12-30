# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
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
Check native order and execution records in a stopped journal.
"""

import hashlib
import json
import stat
from collections.abc import Callable
from decimal import Decimal
from decimal import localcontext
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Literal

from mcp.server.fastmcp import FastMCP

from nautilus_mcp.history import READ
from nautilus_mcp.journal import Archive
from nautilus_mcp.journal import read_journal
from nautilus_mcp.monitoring import Alias
from nautilus_trader.adapters.russian import TBankOrderJournal
from nautilus_trader.adapters.russian import TBankOrderSubmission
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import ExecutionFillFact
from nautilus_trader.model import FillReport
from nautilus_trader.model import OrderStatus
from nautilus_trader.model import OrderStatusReport


if TYPE_CHECKING:
    from nautilus_mcp.archives import Source


class OrderCheck(Archive):
    """
    Summarize local submission identity coverage and retained broker observations.
    """

    broker_checked: Literal[False] = False
    submissions: int
    statuses: int
    missing_submission_events: int
    replaced_orders: int
    open_orders: int
    orders_with_fills: int


class FillCheck(OrderCheck):
    """
    Distinguish unresolved commissions from verified final fill coverage.
    """

    execution_facts: int
    unknown_commissions: int
    provisional_commissions: int
    final_reports_compared: int | None
    comparison: Literal["no_executions", "pending_commissions", "matched"]


class RepeatedCheck(FillCheck):
    """
    Verify deterministic replay without installing any state.
    """

    identical_passes: Literal[2] = 2
    state_restored: Literal[False] = False


def _stamp(path: Path) -> tuple[int, int, int, int, int]:
    info = path.stat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("Expected a regular file")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


class _Snapshot:
    # Each native projection takes its own exclusive lock. Compare both file
    # identity and content across lock intervals, including same-sized replacements.
    def __init__(self, path: Path) -> None:
        self.path = path
        self.initial = _stamp(path)
        self.digest: bytes | None = None

    def read[T](self, operation: Callable[[], T]) -> T:
        if _stamp(self.path) != self.initial:
            raise ValueError("Journal changed")
        result = operation()

        if _stamp(self.path) != self.initial:
            raise ValueError("Journal changed")

        # Only read bytes after the native reader has validated scope, lock and size.
        with self.path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").digest()

        if _stamp(self.path) != self.initial or self.digest not in (None, digest):
            raise ValueError("Journal changed")
        self.digest = digest
        return result


def _orders(
    account: str,
    source: "Source",
    submissions: list[TBankOrderSubmission],
    statuses: list[OrderStatusReport],
) -> OrderCheck:
    by_client = {row.client_order_id: row for row in submissions}

    if (
        len(submissions) != len(statuses)
        or len(by_client) != len(submissions)
        or len({row.request_id for row in submissions}) != len(submissions)
        or len({row.venue_order_id for row in statuses}) != len(statuses)
    ):
        raise ValueError("Ambiguous order coverage")

    for row in statuses:
        if row.client_order_id is None:
            raise ValueError("Missing local order identity")
        submission = by_client.pop(row.client_order_id)
        if submission.instrument_id != row.instrument_id or submission.pending_replacement_id:
            raise ValueError("Unresolved order identity")
        event = submission.submitted
        if event is not None and (
            event.account_id != row.account_id
            or event.instrument_id != row.instrument_id
            or event.client_order_id != row.client_order_id
        ):
            raise ValueError("Inconsistent original submission")

    return OrderCheck(
        account=account,
        environment=source.environment,
        submissions=len(submissions),
        statuses=len(statuses),
        missing_submission_events=sum(row.submitted is None for row in submissions),
        replaced_orders=sum(row.initial_request_id != row.request_id for row in submissions),
        open_orders=sum(
            row.order_status in {OrderStatus.ACCEPTED, OrderStatus.PARTIALLY_FILLED}
            for row in statuses
        ),
        orders_with_fills=sum(row.filled_qty.as_decimal() > 0 for row in statuses),
    )


def _quantities(statuses: list[OrderStatusReport], facts: list[ExecutionFillFact]) -> None:
    orders = {row.client_order_id: row for row in statuses}
    totals: dict[ClientOrderId, Decimal] = {}

    if len({(fact.instrument_id, fact.trade_id) for fact in facts}) != len(facts):
        raise ValueError("Duplicate execution")

    with localcontext(prec=50):
        for fact in facts:
            client = fact.client_order_id
            if client is None:
                raise ValueError("Missing local fill identity")
            order = orders[client]

            if (
                fact.instrument_id != order.instrument_id
                or fact.account_id != order.account_id
                or fact.venue_order_id != order.venue_order_id
                or fact.order_side != order.order_side
                or fact.last_qty.as_decimal() <= 0
            ):
                raise ValueError("Execution identity mismatch")
            totals[client] = totals.get(client, Decimal(0)) + fact.last_qty.as_decimal()

    for client, order in orders.items():
        if client is None or totals.get(client, Decimal(0)) != order.filled_qty.as_decimal():
            raise ValueError("Executed quantity mismatch")


def _report(row: OrderStatusReport | FillReport) -> dict:
    # Native reports allocate a fresh envelope UUID on each reconstruction.
    values = row.to_dict()
    del values["report_id"]
    return values


def _verify_reports(facts: list[ExecutionFillFact], reports: list[FillReport]) -> None:
    for fact, report in zip(facts, reports, strict=True):
        if (
            _report(fact.to_fill_report()) != _report(report)
            or fact.commission is None
            or fact.commission.as_decimal() != report.commission.as_decimal()
        ):
            raise ValueError("Final execution report mismatch")


def _projection(
    account: str,
    source: "Source",
    journal: TBankOrderJournal,
    snapshot: _Snapshot,
) -> tuple[FillCheck, bytes]:
    provider = source.provider
    if provider is None:
        raise ValueError("Missing provider snapshot")
    submissions = snapshot.read(journal.read_order_submissions)
    statuses = snapshot.read(journal.read_order_status_reports)
    orders = _orders(account, source, submissions, statuses)
    facts = snapshot.read(lambda: journal.read_execution_facts(provider))
    _quantities(statuses, facts)
    unknown = sum(fact.commission_state == "unknown" for fact in facts)
    provisional = sum(fact.commission_state == "provisional" for fact in facts)
    compared = None

    # The native final-report read is all-or-nothing. One pending commission
    # precludes reporting a subset as the complete local history.
    if not unknown and not provisional:
        reports = snapshot.read(journal.read_fill_reports)
        _verify_reports(facts, reports)
        compared = len(reports)

    summary = FillCheck(
        **orders.model_dump(),
        execution_facts=len(facts),
        unknown_commissions=unknown,
        provisional_commissions=provisional,
        final_reports_compared=compared,
        comparison=(
            "pending_commissions" if compared is None else "matched" if facts else "no_executions"
        ),
    )

    digest = hashlib.sha256()
    for item in submissions:
        digest.update(
            json.dumps(
                [
                    str(item.initial_request_id),
                    str(item.request_id),
                    str(item.client_order_id),
                    str(item.instrument_id),
                    item.source,
                    str(item.release_id),
                    str(item.order_list_id),
                    item.submitted.to_dict() if item.submitted is not None else None,
                ],
                sort_keys=True,
            ).encode(),
        )

    for status in statuses:
        digest.update(json.dumps(_report(status), sort_keys=True).encode())

    for fact in facts:
        digest.update(json.dumps(fact.to_dict(), sort_keys=True).encode())
    return summary, digest.digest()


def register_replay(
    server: FastMCP,
    sources: dict[str, "Source"],
    accounts: Callable[[], list[str]],
) -> None:
    """
    Require authorized offline sources and verified provider snapshots for fill checks.
    """

    @server.tool(name="reconciliation.orders", annotations=READ)
    async def orders(account: Alias) -> OrderCheck:
        """
        Compare local submissions to the latest retained status for each order.

        Missing original submission events are counted. No broker refresh or repair.

        """

        def query(reader: TBankOrderJournal) -> OrderCheck:
            source = sources[account]
            snapshot = _Snapshot(source.config.path)
            return _orders(
                account,
                source,
                snapshot.read(reader.read_order_submissions),
                snapshot.read(reader.read_order_status_reports),
            )

        return await read_journal(sources, accounts, account, query)

    verified = {name: source for name, source in sources.items() if source.provider is not None}
    if not verified:
        return

    def permitted() -> list[str]:
        return [name for name in accounts() if name in verified]

    @server.tool(name="reconciliation.fills", annotations=READ)
    async def fills(account: Alias) -> FillCheck:
        """
        Check local executions against retained order quantities and final fill reports.

        A pending commission leaves the final report comparison unavailable. No broker
        query, opening history, live account state or recovery.

        """

        def query(reader: TBankOrderJournal) -> FillCheck:
            source = verified[account]
            return _projection(account, source, reader, _Snapshot(source.config.path))[0]

        return await read_journal(verified, permitted, account, query)

    @server.tool(name="reconciliation.replay", annotations=READ)
    async def replay(account: Alias) -> RepeatedCheck:
        """
        Replay local order and fill checks twice on the same stopped archive.

        Identical passes do not establish completeness or broker agreement. No orders,
        state installation, journal writes or broker calls.

        """

        def query(reader: TBankOrderJournal) -> RepeatedCheck:
            source = verified[account]
            snapshot = _Snapshot(source.config.path)
            first = _projection(account, source, reader, snapshot)
            if first != _projection(account, source, reader, snapshot):
                raise ValueError("Inconsistent replay")
            return RepeatedCheck(**first[0].model_dump())

        return await read_journal(verified, permitted, account, query)

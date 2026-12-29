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
Read confirmed RUB postings from an operator-selected stopped production journal.
"""

from collections.abc import Callable
from collections.abc import Sequence
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Literal

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel
from pydantic import Field

from nautilus_mcp.journal import read_journal
from nautilus_mcp.monitoring import Alias
from nautilus_trader.adapters.russian import TBankBondCouponPosting
from nautilus_trader.adapters.russian import TBankCashTransferPosting
from nautilus_trader.adapters.russian import TBankDividendPosting
from nautilus_trader.adapters.russian import TBankOrderJournal
from nautilus_trader.adapters.russian import TBankVariationMarginPosting


if TYPE_CHECKING:
    from nautilus_mcp.archives import Source


READ = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False)
Nanos = Annotated[str, Field(pattern=r"^[0-9]{1,20}$")]
Offset = Annotated[int, Field(strict=True, ge=0, le=2**31 - 1)]
Limit = Annotated[int, Field(strict=True, ge=1, le=100)]
type NativePosting = (
    TBankBondCouponPosting
    | TBankCashTransferPosting
    | TBankDividendPosting
    | TBankVariationMarginPosting
)


class Posting(BaseModel):
    """
    Preserve signed nanorubles and the original attribution of account-wide postings.
    """

    posting_ref: str
    ts_event: str
    instrument_id: str | None
    amount_rub_nanos: str


class PostingPage(BaseModel):
    """
    Return a bounded page and exact totals across the entire selected interval.
    """

    account: Alias
    environment: Literal["production"] = "production"
    coverage: Literal["retained_postings_only"] = "retained_postings_only"
    offset: int
    next_offset: int | None
    total_count: int
    total_rub_nanos: str
    postings: list[Posting]


def _load(journal: TBankOrderJournal, name: str) -> Sequence[NativePosting]:
    match name:
        case "corporate_actions.coupon":
            return journal.read_bond_coupons()
        case "corporate_actions.dividend":
            return [row for row in journal.read_dividend_postings() if row.amount_nanos > 0]
        case "corporate_actions.tax":
            return [row for row in journal.read_dividend_postings() if row.amount_nanos < 0]
        case "derivatives.variation_margin":
            return journal.read_variation_margin()
        case "accounts.transfers":
            return journal.read_cash_transfers()
        case _:
            raise ValueError("Unsupported journal posting")


def _posting(row: NativePosting, source: "Source") -> Posting:
    key = None if isinstance(row, TBankCashTransferPosting) else row.instrument_id

    return Posting(
        posting_ref=source.order_alias(f"posting:{row.operation_id}"),
        ts_event=str(row.ts_event),
        instrument_id=None if key is None else str(key),
        amount_rub_nanos=str(row.amount_nanos),
    )


def _page(
    rows: Sequence[NativePosting],
    account: str,
    bounds: tuple[int, int],
    source: "Source",
    page: slice,
) -> PostingPage:
    start, end = bounds
    # Native readers return operation-ID order. A stable sort preserves ties
    # without publishing broker identifiers or merging simultaneous payments.
    selected = sorted(
        (row for row in rows if start <= row.ts_event < end),
        key=lambda row: row.ts_event,
    )

    return PostingPage(
        account=account,
        offset=page.start,
        next_offset=page.stop if page.stop < len(selected) else None,
        total_count=len(selected),
        total_rub_nanos=str(sum(row.amount_nanos for row in selected)),
        postings=[_posting(row, source) for row in selected[page]],
    )


def register_postings(
    server: FastMCP,
    sources: dict[str, "Source"],
    accounts: Callable[[], list[str]],
) -> None:
    """
    Register local archive reads using the same alias checks and lock as order reports.
    """

    def register(name: str, kind: str) -> None:
        @server.tool(
            name=name,
            annotations=READ,
            description=(
                f"Read confirmed {kind} from a stopped production archive. "
                "A zero count does not establish that no payments occurred. "
                "Optional UTC nanosecond strings select [start_ns, end_ns). "
                "Return up to 100 rows in event order and signed RUB nanounit totals "
                "for the full interval. Null instrument means no attribution."
            ),
        )
        async def postings(
            account: Alias,
            start_ns: Nanos | None = None,
            end_ns: Nanos | None = None,
            offset: Offset = 0,
            limit: Limit = 50,
        ) -> PostingPage:
            start = int(start_ns) if start_ns is not None else 0
            end = int(end_ns) if end_ns is not None else 2**64
            if not start < end <= 2**64:
                raise ValueError("Invalid archive event window")

            def query(journal: TBankOrderJournal) -> PostingPage:
                return _page(
                    _load(journal, name),
                    account,
                    (start, end),
                    sources[account],
                    slice(offset, offset + limit),
                )

            return await read_journal(sources, accounts, account, query)

    register("corporate_actions.coupon", "bond coupon credits")
    register("corporate_actions.dividend", "dividend credits excluding tax debits")
    register("corporate_actions.tax", "dividend tax debits only")
    register("derivatives.variation_margin", "variation margin credits and debits")
    register("accounts.transfers", "external deposits and withdrawals")

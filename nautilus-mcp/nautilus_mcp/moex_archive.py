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
Verify immutable daily MOEX evidence in the server and isolated research worker.
"""

from decimal import Decimal
from pathlib import Path
from typing import Annotated
from typing import Literal

from pydantic import BaseModel
from pydantic import Field

from nautilus_trader.adapters.russian import MoexFuturesHistory


ExchangeDate = Annotated[str, Field(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")]
Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
Board = Literal["RFUD", "ROPD"]
Security = Annotated[str, Field(pattern=r"^[A-Za-z0-9._-]{1,128}$")]
MAX_ARCHIVE = 8 * 1024 * 1024 + 512
MAX_SERIES_BYTES = 32 * 1024 * 1024


class Page(BaseModel, extra="forbid", frozen=True):
    """
    Pin an inclusive exchange request to a specific observation.
    """

    board: Board
    secid: Security
    start: ExchangeDate
    end: ExchangeDate
    archive_sha256: Digest


def read_archive(path: Path, limit: int) -> bytes:
    """
    Read a bounded, regular archive file.
    """
    if path.is_symlink() or not path.is_file():
        raise ValueError("Expected a regular file")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)

    if len(data) > limit:
        raise ValueError("Oversized settlement archive")
    return data


def archive_args(directory: Path, page: Page) -> tuple[bytes, str, str, str, str]:
    """
    Bind the archive bytes to the declared request.
    """
    data = read_archive(directory / f"{page.archive_sha256}.issday", MAX_ARCHIVE)
    return data, page.archive_sha256, page.secid, page.start, page.end


def _rfud_observations(directory: Path, archives: list[dict]) -> dict:
    remaining = MAX_SERIES_BYTES
    observations = {}

    for entry in archives:
        page = Page.model_validate(entry)
        if page.board != "RFUD":
            raise ValueError("Expected RFUD settlement archive")
        args = archive_args(directory, page)
        remaining -= len(args[0])
        if remaining < 0:
            raise ValueError("RFUD calendar evidence exceeds 32 MiB")
        history = MoexFuturesHistory.from_archive(*args)
        for day, price, swap, _, _ in history.rows:
            key = (page.secid, day)
            if key in observations:
                raise ValueError("Ambiguous RFUD revisions in calendar")

            observations[key] = (
                history.received_ns,
                price,
                swap,
                page.archive_sha256,
                history.source_sha256,
            )
    return observations


def verify_perpetual_archive(
    directory: Path,
    archives: list[dict],
    clearing: list[dict],
    *,
    retrospective: bool = False,
) -> list[dict]:
    """
    Compare final fixings against the selected RFUD pages at their receipt times.
    """
    evidence = []
    observations = _rfud_observations(directory, archives)

    for session in clearing:
        for mark in session["marks"]:
            if "perpetual" not in mark:
                continue
            fixing = mark["perpetual"]["fixing"]
            key = (fixing["secid"], fixing["trade_date"])
            if key not in observations:
                raise ValueError("Missing daily RFUD evidence")
            received, price, swap, archive, source = observations[key]
            cutoff = min(session["at"], mark["available_at"], fixing["available_at"])
            if received > cutoff and not retrospective:
                raise ValueError("Retrospective RFUD observation")

            if (
                price is None
                or swap is None
                or Decimal(price) != Decimal(mark["price"])
                or Decimal(swap) != Decimal(fixing["funding_rub"])
            ):
                raise ValueError("RFUD settlement or funding disagreement")
            evidence.append(
                {
                    "secid": key[0],
                    "trade_date": key[1],
                    "settle_price": price,
                    "funding_rub": swap,
                    "archive_sha256": archive,
                    "source_sha256": source,
                    "received_ns": str(received),
                    "cutoff_ns": str(cutoff),
                    "received_by_cutoff": received <= cutoff,
                },
            )

    if not evidence:
        raise ValueError("No perpetual fixings to verify against RFUD")
    return evidence

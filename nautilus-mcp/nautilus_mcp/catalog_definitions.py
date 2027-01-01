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
Resolve static native instruments for retrospective bar research only.
"""

import time
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING

from nautilus_trader.adapters.russian import MoexFuturesDescription
from nautilus_trader.adapters.russian import MoexOptionDescription
from nautilus_trader.model import AssetClass
from nautilus_trader.model import Currency
from nautilus_trader.model import ExerciseStyle
from nautilus_trader.model import FuturesContract
from nautilus_trader.model import OptionContract
from nautilus_trader.model import OptionKind
from nautilus_trader.model import OptionPremiumStyle
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import SettlementType
from nautilus_trader.model import Symbol


if TYPE_CHECKING:
    from nautilus_mcp.server import Catalog
    from nautilus_mcp.server import Reference


def _moscow(day: str, clock: str = "00:00:00") -> int:
    return int(datetime.fromisoformat(f"{day}T{clock}+03:00").timestamp()) * 10**9


def _option(row: "Reference", card: MoexOptionDescription, common: dict) -> OptionContract:
    spec = row.specification
    side = {"C": OptionKind.CALL, "P": OptionKind.PUT}[card.option_type]

    if (
        not spec
        or spec.basic_asset != card.underlying_asset
        or spec.style != "OPTION_STYLE_EUROPEAN"
        or spec.payment_type != "OPTION_PAYMENT_TYPE_PREMIUM"
        or spec.settlement_type != "OPTION_EXECUTION_TYPE_CASH_SETTLEMENT"
        or spec.direction != f"OPTION_DIRECTION_{side.name}"
        or not spec.strike_price
        or spec.strike_price.currency.lower() != "rub"
        or Decimal(spec.strike_price.amount) != Decimal(str(card.strike))
    ):
        raise ValueError("ROPD option terms differ from broker specification")
    rub = Currency.from_str("RUB")

    return OptionContract(
        **common,
        option_kind=side,
        strike_price=Price.from_str(format(Decimal(str(card.strike)), "f")),
        strike_currency=rub,
        quote_currency=rub,
        settlement_currency=rub,
        expiration_ns=_moscow(card.last_trade_date, card.expiration_time),
        multiplier=Quantity.from_str(str(card.contract_lot)),
        premium_style=OptionPremiumStyle.UPFRONT,
        exercise_style=ExerciseStyle.EUROPEAN,
        settlement_type=SettlementType.CASH,
    )


def _asset_class(catalog: "Catalog", symbol: str, position: str) -> AssetClass:
    if symbol.endswith("/RUB"):
        if any(
            row.family == "Currencies"
            and row.board == "CETS"
            and row.specification
            and row.specification.position_uid == position
            for row in catalog.rows
        ):
            return AssetClass.FX
        raise ValueError("Missing CETS currency pair")
    shares = [
        item
        for item in catalog.lookup["ticker"].get(symbol, ())
        if item.family == "Shares"
        and item.board == "TQBR"
        and item.specification
        and item.specification.position_uid == position
    ]

    if len(shares) != 1:
        raise ValueError("Expected one verified TQBR underlying for an equity derivative")
    return AssetClass.EQUITY


_GOLD_RUB = "\u0417\u043e\u043b\u043e\u0442\u043e \u0432 \u0440\u0443\u0431\u043b\u044f\u0445"


def _gold_underlying(catalog: "Catalog", row: "Reference", card: MoexFuturesDescription) -> str:
    # T-Bank may omit the spot position UID for the auto-rolled gram contract.
    candidates = catalog.lookup["native_id"].get("GLDRUB_TOM-CETS.MOEX", ())
    spec = row.specification

    if (
        len(candidates) != 1
        or candidates[0].family != "Currencies"
        or not candidates[0].exact_native_grid
        or not candidates[0].specification
        or candidates[0].specification.currency != "rub"
        or not spec
        or spec.basic_asset != _GOLD_RUB
        or (
            spec.basic_asset_position_uid
            and spec.basic_asset_position_uid != candidates[0].specification.position_uid
        )
        or card.asset_code != "GLDRUBTOM"
        or Decimal(str(card.contract_lot)) != 1
        or card.quotation != "\u0412 RUB \u0437\u0430 1 \u0433\u0440\u0430\u043c\u043c"
        or Decimal(row.broker_tick or "0") != Decimal("0.1")
    ):
        raise ValueError("Cannot reconcile RFUD gold gram terms with GLDRUB_TOM")
    return candidates[0].ticker


def derivative_definition(
    catalog: "Catalog",
    row: "Reference",
    card: MoexFuturesDescription | MoexOptionDescription,
) -> FuturesContract | OptionContract:
    """
    Verify the underlying, contract dates, lot size and price quotation.
    """
    spec = row.specification

    if (
        not spec
        or str(card.instrument_id) != row.native_id
        or not spec.basic_asset
        or not spec.expiration_date
        or not spec.basic_asset_size
        or spec.currency != "rub"
        or card.face_unit != "RUB"
        or not row.broker_tick
        or row.broker_lot != 1
        or not 0 < card.ts_init == card.ts_event <= time.time_ns()
        or Decimal(spec.basic_asset_size) != Decimal(str(card.contract_lot))
    ):
        raise ValueError("Cannot reconcile MOEX contract identity, currency or lot")
    delivery = date.fromisoformat(card.last_delivery_date)
    expiry = date.fromisoformat(spec.expiration_date[:10])
    if abs((expiry - delivery).days) > 1:
        raise ValueError("Exchange code belongs to a different expiry")

    if isinstance(card, MoexFuturesDescription) and row.native_id == "GLDRUBF-SPBFUT.MOEX":
        underlying = _gold_underlying(catalog, row, card)
        asset = AssetClass.COMMODITY
    else:
        if not spec.basic_asset_position_uid:
            raise ValueError("Missing broker underlying position UID")
        underlying = spec.basic_asset
        asset = _asset_class(catalog, underlying, spec.basic_asset_position_uid)
    tick = Price.from_str(format(Decimal(row.broker_tick).normalize(), "f"))

    common = {
        "instrument_id": card.instrument_id,
        "raw_symbol": Symbol(row.ticker),
        "asset_class": asset,
        "underlying": underlying,
        "activation_ns": _moscow(card.first_trade_date),
        "price_precision": tick.precision,
        "price_increment": tick,
        "lot_size": Quantity.from_int(1),
        "ts_event": card.ts_event,
        "ts_init": card.ts_init,
        "info": {"moex_static_card": card.source_sha256, "last_trade_date": card.last_trade_date},
    }

    if isinstance(card, MoexOptionDescription):
        if asset != AssetClass.EQUITY:
            raise ValueError("Expected an underlying share for an equity option")
        return _option(row, card, common)
    # Preserve the exact ISS labels for RUB per lot, share or currency unit.
    unit = (
        "1 \u0430\u043a\u0446\u0438\u044e"
        if asset == AssetClass.EQUITY
        else f"1 \u0435\u0434\u0438\u043d\u0438\u0446\u0443 {spec.basic_asset[:-4]}"
    )

    if (
        asset == AssetClass.COMMODITY
        or card.quotation == "\u0412 RUB \u0437\u0430 \u043b\u043e\u0442"
    ):
        multiplier = Quantity.from_int(1)
    elif card.quotation == f"\u0412 RUB \u0437\u0430 {unit}":
        multiplier = Quantity.from_str(str(card.contract_lot))
    else:
        raise ValueError("Unsupported RFUD quotation, monetary tick required")

    # ISS supplies a trading date, not the expiration instant. Exclude that day
    # from static replay rather than scheduling an invented expiry.
    return FuturesContract(
        **common,
        currency=Currency.from_str("RUB"),
        multiplier=multiplier,
        expiration_ns=_moscow(card.last_trade_date),
    )

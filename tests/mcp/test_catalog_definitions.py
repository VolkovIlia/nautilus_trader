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
Check exchange-specific quotation units, expiry identity and settlement coverage.
"""

import json
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from nautilus_mcp import experiments
from nautilus_mcp.catalog_definitions import derivative_definition
from nautilus_mcp.market import Settlement
from nautilus_mcp.moex_status import StatusPanel
from nautilus_mcp.native_run import execute
from nautilus_mcp.research_data import DataSelection
from nautilus_mcp.research_data import publish_selection
from nautilus_mcp.research_data import revision_root
from nautilus_mcp.research_data import verify_published_bars
from nautilus_mcp.server import Catalog

from nautilus_trader.adapters.russian import MoexFuturesDescription
from nautilus_trader.adapters.russian import MoexOptionDescription
from nautilus_trader.model import AssetClass
from nautilus_trader.model import Bar
from nautilus_trader.model import BarType
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import OptionKind
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.persistence import ParquetDataCatalog


def _reference(tmp_path: Path, *, option: bool = False) -> Catalog:
    base = {
        "family": "Shares",
        "uid": "cash",
        "ticker": "SBER",
        "board": "TQBR",
        "figi": None,
        "native_id": "SBER-TQBR.MOEX",
        "broker_lot": 10,
        "broker_tick": "0.01",
        "api_trade_available": False,
        "exact_native_grid": True,
        "specification": {"position_uid": "cash-id"},
    }

    spec = {
        "basic_asset": "SBER",
        "basic_asset_position_uid": "cash-id",
        "basic_asset_size": "100",
        "currency": "rub",
        "expiration_date": "2026-12-18T00:00:00Z",
    }

    if option:
        spec.update(
            style="OPTION_STYLE_EUROPEAN",
            direction="OPTION_DIRECTION_CALL",
            payment_type="OPTION_PAYMENT_TYPE_PREMIUM",
            settlement_type="OPTION_EXECUTION_TYPE_CASH_SETTLEMENT",
            strike_price={"currency": "rub", "amount": "280"},
        )
    board = "SPBOPT" if option else "SPBFUT"
    row = base | {
        "uid": "derivative",
        "family": "Options" if option else "Futures",
        "broker_lot": 1,
        "native_id": f"TEST-{board}.MOEX",
        "board": board,
        "ticker": "TEST",
        "specification": spec,
    }
    path = tmp_path / "ref.jsonl"
    path.write_text(json.dumps(base) + "\n" + json.dumps(row), encoding="utf-8")
    return Catalog(path)


TERMS = {
    "face_unit": "RUB",
    "contract_lot": "100",
    "listed_from": "2026-01-01",
    "first_trade_date": "2026-01-02",
    "last_trade_date": "2026-12-17",
    "last_delivery_date": "2026-12-18",
    "source_sha256": "a" * 64,
    "ts_event": 1_790_000_000_000_000_000,
    "ts_init": 1_790_000_000_000_000_000,
}


@pytest.mark.parametrize(
    ("quotation", "expected"),
    [
        ("\u0412 RUB \u0437\u0430 \u043b\u043e\u0442", 1),
        ("\u0412 RUB \u0437\u0430 1 \u0430\u043a\u0446\u0438\u044e", 100),
    ],
)
def test_contract_quotation(tmp_path: Path, quotation: str, expected: int) -> None:
    """
    Distinguish prices per lot and per unit while preserving the original observation.
    """
    catalog = _reference(tmp_path)
    row = catalog.by_uid["derivative"]

    card = MoexFuturesDescription(
        instrument_id=InstrumentId.from_str(row.native_id),
        asset_code="SBRF",
        quotation=quotation,
        **TERMS,
    )

    definition = derivative_definition(catalog, row, card)
    assert definition.multiplier.as_decimal() == expected
    assert definition.ts_init == card.ts_init
    assert definition.info["moex_static_card"] == card.source_sha256
    other = row.specification.model_copy(update={"expiration_date": "2025-12-18"})
    with pytest.raises(ValueError, match="different expiry"):
        derivative_definition(catalog, row.model_copy(update={"specification": other}), card)


def test_premium_option(tmp_path: Path) -> None:
    """
    Match the strike and side against the ROPD card.
    """
    catalog = _reference(tmp_path, option=True)
    row = catalog.by_uid["derivative"]

    card = MoexOptionDescription(
        instrument_id=InstrumentId.from_str(row.native_id),
        underlying_asset="SBER",
        option_type="C",
        strike="280",
        listed_till="2026-12-17",
        is_traded=False,
        expiration_time="19:00:00",
        **TERMS,
    )

    definition = derivative_definition(catalog, row, card)
    assert definition.option_kind == OptionKind.CALL
    bad = row.specification.model_copy(update={"direction": "OPTION_DIRECTION_PUT"})
    with pytest.raises(ValueError, match="ROPD option terms"):
        derivative_definition(catalog, row.model_copy(update={"specification": bad}), card)


@pytest.mark.asyncio
async def test_daily_calendar(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Report absent legs without carrying forward a prior settlement.
    """
    ids = ["SBERF-SPBFUT.MOEX", "SRZ6-SPBFUT.MOEX"]

    mark = Settlement(
        trade_date="2026-11-12",
        settle_price="301",
        swap_rate_rub="-0.01",
        swap_rate_curr=None,
        open_position="100",
    )

    other = mark.model_copy(update={"trade_date": "2026-11-13"})
    pages = [
        Mock(
            history=Mock(rows=rows, received_ns="1", source_sha256="b" * 64),
            source_sha256="c" * 64,
            last_trade_date="2026-12-17",
        )
        for rows in ([mark, other], [mark])
    ]
    monkeypatch.setattr(experiments, "_listing", AsyncMock(side_effect=pages))
    data = await experiments._daily_calendar(ids, "2026-11-12", "2026-11-13")
    assert not data["executable"]
    first, last = data["daily_settlements"]
    assert first["marks"][ids[0]]["swap_rate_rub"] == "-0.01"
    assert last["missing_settlements"] == [ids[1]]
    with pytest.raises(ValueError, match="completed Moscow dates"):
        await experiments._daily_calendar(ids, "2026-10-01", "2026-11-13")


def test_static_terms_are_isolated(tmp_path: Path) -> None:
    """
    Keep the observed definition intact and label only the explicit scenario.
    """
    catalog = _reference(tmp_path)
    row = catalog.by_uid["derivative"]
    key = row.native_id

    card = MoexFuturesDescription(
        instrument_id=InstrumentId.from_str(key),
        asset_code="SBRF",
        quotation="\u0412 RUB \u0437\u0430 \u043b\u043e\u0442",
        **TERMS,
    )

    staging = tmp_path / "staging"
    staging.mkdir()
    source = ParquetDataCatalog(str(staging))
    source.write_instruments([derivative_definition(catalog, row, card)])
    start = card.ts_init - 60_000_000_000
    price = Price.from_str("301.00")
    kind = BarType.from_str(f"{key}-1-MINUTE-LAST-EXTERNAL")
    source.write_bars([Bar(kind, price, price, price, price, Quantity.from_int(1), start, start)])
    data = DataSelection(series=[{"kind": "bars", "interval": "1-MINUTE", "instrument_id": key}])
    jobs = tmp_path / "jobs.sqlite"
    observed = publish_selection(staging, jobs, data, {key})
    modeled = publish_selection(staging, jobs, data, {key}, model_static=True)
    assert modeled.catalog_revision != observed.catalog_revision
    assert modeled == publish_selection(staging, jobs, data, {key}, model_static=True)
    assert any("hindsight" in warning for warning in modeled.warnings)
    for result, ts in [(observed, card.ts_init), (modeled, start)]:
        root = revision_root(staging, jobs, result)
        (item,) = ParquetDataCatalog(str(root)).instruments()
        assert item.ts_init == ts
        if result == modeled:
            assert item.info["card_received_ns"] == str(card.ts_init)
    assert source.instruments()[0].ts_init == card.ts_init


@pytest.mark.parametrize("mode", ["engine", "node"])
@pytest.mark.parametrize("scenario", ["observed", "schedule", "halt"])
def test_status_and_execution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    scenario: str,
) -> None:
    """
    Distinguish stale contract denial, scheduled execution and exchange rejection.
    """
    catalog = _reference(tmp_path)
    row = catalog.by_uid["derivative"]
    key = row.native_id

    card = MoexFuturesDescription(
        instrument_id=InstrumentId.from_str(key),
        asset_code="SBRF",
        quotation="\u0412 RUB \u0437\u0430 \u043b\u043e\u0442",
        **TERMS,
    )

    source = ParquetDataCatalog(str(tmp_path))
    source.write_instruments([derivative_definition(catalog, row, card)])
    start = card.ts_init - 60_000_000_000
    price = Price.from_str("301.00")
    kind = BarType.from_str(f"{key}-1-MINUTE-LAST-EXTERNAL")
    source.write_bars([Bar(kind, price, price, price, price, Quantity.from_int(5), start, start)])

    selection = DataSelection(
        series=[{"kind": "bars", "interval": "1-MINUTE", "instrument_id": key}],
    )

    jobs = tmp_path / "jobs.sqlite"
    panel = None

    if scenario == "schedule":
        panel = StatusPanel(model="moex_main_20260323")
    elif scenario == "halt":
        panel = StatusPanel(
            model="archive",
            events=[
                {
                    "action": "HALT",
                    "instrument_id": key,
                    "ts_event": str(start),
                    "ts_init": str(start),
                    "source_sha256": "b" * 64,
                },
            ],
        )
    data = publish_selection(
        tmp_path,
        jobs,
        selection,
        {key},
        model_static=scenario != "observed",
        status_panel=panel,
    )
    root = revision_root(tmp_path, jobs, data)
    code = f"""
from nautilus_trader.model import BarType, OrderSide, Quantity
from nautilus_trader.trading import Strategy, StrategyConfig
class Config(StrategyConfig):
    pass
class Demo(Strategy):
    def on_start(self):
        self.subscribe_bars(BarType.from_str("{kind}"))
    def on_bar(self,bar):
        self.submit_order(self.order_factory.market(bar.bar_type.instrument_id,OrderSide.BUY,Quantity.from_int(1)))
"""
    (tmp_path / "status_example.py").write_text(code)
    monkeypatch.syspath_prepend(str(tmp_path))
    report = execute(
        [
            {
                "strategy_path": "status_example:Demo",
                "config_path": "status_example:Config",
                "config": {},
            },
        ],
        root,
        data.model_dump(),
        {"mode": mode, "account_type": "MARGIN", "starting_balances": ["100000 RUB"]},
    )
    metrics = report["metrics"]
    verify_published_bars(root, data, metrics["iterations"])
    assert metrics["execution_valid"] is (scenario == "schedule")
    assert metrics["denied_orders"] == int(scenario == "observed")
    assert metrics["rejected_orders"] == int(scenario == "halt")
    assert metrics["total_fills"] == int(scenario == "schedule")
    if scenario == "observed":
        assert metrics["denial_reasons"] == [f"Trading status unavailable for {key}"]
        assert any("will be denied" in warning for warning in data.warnings)


def test_gold_contract_without_position_uid(tmp_path: Path) -> None:
    """
    Require exact gram and spot identity when the gold UID is unavailable.
    """
    catalog = _reference(tmp_path)
    base = catalog.by_uid["cash"]
    spot = base.model_copy(
        update={
            "ticker": "GLDRUB_TOM",
            "family": "Currencies",
            "board": "CETS",
            "native_id": "GLDRUB_TOM-CETS.MOEX",
            "specification": base.specification.model_copy(update={"currency": "rub"}),
        },
    )
    original = catalog.by_uid["derivative"]
    spec = original.specification.model_copy(
        update={
            "basic_asset": "\u0417\u043e\u043b\u043e\u0442\u043e \u0432 \u0440\u0443\u0431\u043b\u044f\u0445",
            "basic_asset_position_uid": "",
            "basic_asset_size": "1",
        },
    )
    row = original.model_copy(
        update={
            "ticker": "GLDRUBF",
            "native_id": "GLDRUBF-SPBFUT.MOEX",
            "broker_tick": "0.1",
            "specification": spec,
        },
    )

    card = MoexFuturesDescription(
        instrument_id=InstrumentId.from_str(row.native_id),
        asset_code="GLDRUBTOM",
        quotation="\u0412 RUB \u0437\u0430 1 \u0433\u0440\u0430\u043c\u043c",
        **(TERMS | {"contract_lot": "1"}),
    )

    with pytest.raises(ValueError, match="gold gram"):
        derivative_definition(catalog, row, card)
    path = tmp_path / "gold.jsonl"
    path.write_text(spot.model_dump_json() + "\n" + row.model_dump_json(), encoding="utf-8")
    definition = derivative_definition(Catalog(path), row, card)
    assert definition.asset_class == AssetClass.COMMODITY
    assert definition.underlying == "GLDRUB_TOM"
    assert definition.multiplier.as_decimal() == 1
    with pytest.raises(ValueError, match="gold gram"):
        derivative_definition(Catalog(path), row.model_copy(update={"broker_tick": "1"}), card)

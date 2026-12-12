# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Exercise T-Bank instrument discovery, replay and native data-client registration.
"""

import json
from decimal import Decimal
from pathlib import Path

import pytest

from nautilus_trader.adapters.russian import TBankDataClientConfig
from nautilus_trader.adapters.russian import TBankDataClientFactory
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.model import Equity
from nautilus_trader.model import TraderId
from nautilus_trader.persistence import ParquetDataCatalog


SHARE = {
    "ticker": "SBER",
    "uid": "share-uid",
    "positionUid": "position-uid",
    "shareType": "SHARE_TYPE_COMMON",
    "classCode": "TQBR",
    "realExchange": "REAL_EXCHANGE_MOEX",
    "exchange": "moex",
    "isin": "RU0009029540",
    "currency": "rub",
    "lot": 10,
    "minPriceIncrement": {"nano": 10_000_000},
}


def test_provider_round_trip(tmp_path: Path) -> None:
    """
    Compare typed broker, replay and catalog definitions with exact lot and tick sizes.
    """
    provider, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    replayed = provider.load_reference(equity.id, json.dumps({"instrument": SHARE}), 101)
    catalog = ParquetDataCatalog(str(tmp_path))
    catalog.write_instruments([equity])
    (stored,) = catalog.instruments([str(equity.id)])

    for item in (equity, replayed, stored):
        assert isinstance(item, Equity)
        assert str(item.id) == "SBER-TQBR.MOEX"
        assert item.isin == "RU0009029540"
        assert item.price_increment.as_decimal() == Decimal("0.01")
        assert item.lot_size is not None
        assert item.lot_size.as_decimal() == 10

    assert replayed.ts_init == 101
    assert stored.ts_init == 100
    with pytest.raises(ValueError, match="lot"):
        provider.load_reference(equity.id, json.dumps({"instrument": SHARE | {"lot": 1}}), 101)


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"uid": "other"}, "duplicate T-Bank instrument identity"),
        ({"classCode": "TQTF"}, "duplicate terms ID"),
        ({"minPriceIncrement": {"nano": 0}}, "invalid share tick"),
        ({"realExchange": "REAL_EXCHANGE_RTS"}, "expected a MOEX share listing"),
    ],
)
def test_provider_rejects_bad_snapshots(change: dict, error: str) -> None:
    """
    Reject duplicate IDs, duplicate broker UIDs and malformed or foreign listings.
    """
    with pytest.raises(ValueError, match=error):
        TBankInstrumentProvider.from_shares(json.dumps([SHARE, SHARE | change]), 100)


def test_native_data_provider_factory() -> None:
    """
    Register a quote-only instrument universe without any broker calls.
    """
    provider, _ = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    config = TBankDataClientConfig([], "sandbox", "test-token", provider=provider)
    assert isinstance(config.provider, TBankInstrumentProvider)
    assert TBankDataClientConfig([], "sandbox", "test-token").provider is None
    trader = TraderId.from_str("TESTER-001")
    node = (
        LiveNode.builder("MOEX-PROVIDER", trader, Environment.SANDBOX)
        .with_reconciliation(False)
        .add_data_client(None, TBankDataClientFactory(), config)
        .build()
    )
    try:
        assert node.trader_id == trader
        assert node.environment == Environment.SANDBOX
    finally:
        node.dispose()


def test_production_configuration_rejects_empty_scope(tmp_path: Path) -> None:
    """
    Fail before network access or journal creation when scope is absent.
    """
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientConfig
    from nautilus_trader.adapters.russian import TBankProductionExecutionClientFactory

    path = tmp_path / "orders.journal"
    assert TBankProductionExecutionClientFactory().name() == "TBANK_PRODUCTION_EXECUTION"
    with pytest.raises(ValueError, match="empty production order scope"):
        TBankProductionExecutionClientConfig.verify("test", "test-token", path, [], "[]", [])
    assert not path.exists()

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
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestEngineConfig
from nautilus_trader.common import Environment
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.live import LiveNode
from nautilus_trader.model import AccountType
from nautilus_trader.model import Currency
from nautilus_trader.model import Equity
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import OrderEmulated
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderReleased
from nautilus_trader.model import OrderSide
from nautilus_trader.model import Price
from nautilus_trader.model import Quantity
from nautilus_trader.model import QuoteTick
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import TraderId
from nautilus_trader.model import TriggerType
from nautilus_trader.persistence import ParquetDataCatalog
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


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


class _ConditionalEntry(Strategy):
    def configure(self, equity: Equity, at_start: bool) -> None:
        """
        Set the instrument and submission phase before registration.
        """
        self.equity = equity
        self.at_start = at_start
        self.submitted = False
        self.lifecycle: list[tuple[str, int]] = []

    def on_start(self) -> None:
        self.subscribe_quotes(self.equity.id)

        if self.at_start:
            self._enter()

    def on_quote(self, quote: QuoteTick) -> None:
        if quote.instrument_id == self.equity.id and not self.submitted:
            self._enter()

    def _enter(self) -> None:
        self.submitted = True
        order = self.order_factory.stop_limit(
            self.equity.id,
            OrderSide.BUY,
            Quantity.from_str("20"),
            price=Price.from_str("100.25"),
            trigger_price=Price.from_str("100.00"),
            trigger_type=TriggerType.BID_ASK,
            emulation_trigger=TriggerType.BID_ASK,
            time_in_force=TimeInForce.DAY,
        )
        self.submit_order(order)

    def on_order_emulated(self, event: OrderEmulated) -> None:
        self.lifecycle.append(("held", event.ts_event))

    def on_order_released(self, event: OrderReleased) -> None:
        self.lifecycle.append(("released", event.ts_event))

    def on_order_filled(self, event: OrderFilled) -> None:
        self.lifecycle.append(("filled", event.ts_event))
        assert event.last_qty.as_decimal() == 20
        assert event.last_px.as_decimal() <= Decimal("100.25")


@pytest.mark.parametrize("at_start", [False, True])
def test_provider_equity_emulated_stop_limit(at_start: bool) -> None:
    """
    Run an ordinary MOEX strategy with a held stop and two quotes at the trigger.
    """
    _, (equity,) = TBankInstrumentProvider.from_shares(json.dumps([SHARE]), 100)
    rub = Currency.from_str("RUB")
    engine = BacktestEngine(BacktestEngineConfig(bypass_logging=True))
    try:
        engine.add_venue(
            venue=equity.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=rub,
            starting_balances=[Money.from_decimal_exact(Decimal(5000), rub)],
            fee_model=MakerTakerFeeModel(maker_rate=Decimal(0), taker_rate=Decimal(0)),
        )
        engine.add_instrument(equity)
        strategy = _ConditionalEntry(StrategyConfig())
        strategy.configure(equity, at_start)
        engine.add_strategy(strategy)
        size = Quantity.from_str("100")
        ticks = [
            QuoteTick(equity.id, Price.from_str("99.90"), Price.from_str(ask), size, size, ts, ts)
            for ts, ask in [(1000, "99.99"), (2000, "100.00"), (3000, "100.00")]
        ]
        engine.add_data(ticks)
        engine.run()
        # Hooks for events admitted during startup are suppressed across the state transition.
        expected = [] if at_start else [("held", 1000)]
        assert strategy.lifecycle == [*expected, ("released", 2000), ("filled", 2000)]
        (order,) = engine.cache.orders()
        history = order.events()
        assert [
            (type(e), e.ts_event)
            for e in history
            if isinstance(e, (OrderEmulated, OrderReleased, OrderFilled))
        ] == [
            (OrderEmulated, 1000),
            (OrderReleased, 2000),
            (OrderFilled, 2000),
        ]
        assert engine.get_result().total_orders == 1
    finally:
        engine.dispose()

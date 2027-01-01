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
Run a dedicated native paper node for operator-authorized MOEX cash orders.
"""

import argparse
import asyncio
import time
from decimal import Decimal
from multiprocessing import get_context
from pathlib import Path

from nautilus_mcp.entries import ACCOUNT
from nautilus_mcp.entries import RUB
from nautilus_mcp.entries import DirectedCash
from nautilus_mcp.entries import DirectedConfig
from nautilus_mcp.entries import EntryProfile
from nautilus_mcp.paper import PaperDeployment
from nautilus_mcp.paper import run_paper_node
from nautilus_mcp.paper_futures import DirectedFuture
from nautilus_mcp.paper_futures import valid_contract
from nautilus_mcp.paper_limits import MAX_AGE_NS
from nautilus_mcp.paper_limits import PAPER_FEE
from nautilus_trader.adapters.russian import TBANK_CLIENT_ID
from nautilus_trader.adapters.russian import MoexHistoryClient
from nautilus_trader.adapters.russian import TBankDataClientConfig
from nautilus_trader.adapters.russian import TBankDataClientFactory
from nautilus_trader.adapters.russian import TBankHistoryClient
from nautilus_trader.adapters.russian import TBankInstrumentProvider
from nautilus_trader.adapters.sandbox import SandboxExecutionClientConfig
from nautilus_trader.adapters.sandbox import SandboxExecutionClientFactory
from nautilus_trader.common import Environment
from nautilus_trader.execution import FixedFeeModel
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.live import LiveNode
from nautilus_trader.live import LiveRiskEngineConfig
from nautilus_trader.model import AccountType
from nautilus_trader.model import BookType
from nautilus_trader.model import ClientId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Money
from nautilus_trader.model import OmsType
from nautilus_trader.model import StrategyId
from nautilus_trader.model import TraderId


async def _listing(token: str, instrument: InstrumentId) -> TBankInstrumentProvider:
    client = TBankHistoryClient("sandbox", token, 12)

    board_code = str(instrument.symbol).rsplit("-", 1)[-1]
    if board_code == "SPBFUT":
        provider = await client.with_direct_lookups().moex_instruments([("future", instrument)])
        (contract,) = await provider.load("sandbox", token, [instrument], timeout_secs=12)
        if contract.id != instrument or not valid_contract(contract):
            raise ValueError(
                "Expected a RUB futures contract with unit multiplier and broker margin",
            )
        return provider

    if board_code in {"TQOB", "TQCB"}:
        board = await MoexHistoryClient().bond_board(board_code, instrument_ids=[instrument])
        provider = await client.moex_board_bonds(board, [instrument])
        await provider.load("sandbox", token, [instrument], timeout_secs=12)
        return provider
    provider, (equity,) = await client.moex_shares([instrument])
    if equity.id != instrument or equity.quote_currency != RUB or equity.lot_size is None:
        raise ValueError("Invalid paper listing")
    return provider


def _prepare(profile: EntryProfile, token_file: Path) -> tuple[LiveNode, DirectedCash]:
    """
    Use T-Bank for sandbox market data and only the simulated client for orders.
    """
    instrument = InstrumentId.from_str(profile.instrument_id)
    try:
        token = token_file.read_text(encoding="utf-8").strip()
        provider = asyncio.run(_listing(token, instrument))

        data = TBankDataClientConfig(
            [],
            "sandbox",
            token,
            12,
            provider=provider,
            max_book_age_ns=MAX_AGE_NS,
        )
    except (OSError, ValueError, RuntimeError, TypeError):
        raise ValueError("Cannot initialize sandbox market data") from None

    trader = TraderId("PAPER-001")
    bond = profile.bond

    strategy_type = DirectedFuture if profile.future else DirectedCash
    strategy = strategy_type(
        DirectedConfig(
            profile=profile,
            data_client=TBANK_CLIENT_ID,
            strategy_id=StrategyId("DirectedCash-001") if bond else None,
            order_id_tag="001" if bond else None,
        ),
    )

    execution = SandboxExecutionClientConfig(
        venue=instrument.venue,
        account_id=ACCOUNT,
        starting_balances=[Money.from_str(f"{profile.starting_cash_rub} RUB")],
        base_currency=RUB,
        oms_type=OmsType.NETTING,
        account_type=AccountType.MARGIN if profile.future else AccountType.CASH,
        book_type=BookType.L1_MBP,
        fee_model=FixedFeeModel(Money.from_str(f"{bond.fee_rub} RUB"))
        if bond
        else MakerTakerFeeModel(maker_rate=PAPER_FEE, taker_rate=PAPER_FEE),
        support_gtd_orders=True,
        bar_execution=False,
        trade_execution=False,
        liquidity_consumption=True,
    )

    factory = SandboxExecutionClientFactory()

    if bond:
        routes = provider.sandbox_bond_routes(
            [instrument],
            account_id=execution.account_id,
            trader_id=trader,
            strategy_id=strategy.strategy_id,
            client_id=ClientId("MOEX"),
            dataset="paper",
            opening_rub_nanos=int(Decimal(profile.starting_cash_rub) * 10**9),
            commission_rub_nanos=bond.fee_nanos,
            max_age_ns=120_000_000_000,
        )
        factory = factory.with_bond_routes(routes)

    risk = LiveRiskEngineConfig(
        bypass=False,
        max_market_price_age_ns=MAX_AGE_NS,
        max_order_submit_rate="6/00:01:00",
        max_order_modify_rate="6/00:01:00",
        max_notional_per_order={profile.instrument_id: profile.max_order_rub},
    )

    node = (
        LiveNode.builder("MOEX-DIRECTED", trader, Environment.SANDBOX)
        .with_reconciliation(reconciliation=False)
        .with_delay_post_stop_secs(1)
        .with_risk_engine_config(risk)
        .add_data_client(None, TBankDataClientFactory(), data)
        .add_simulated_exec_client("MOEX", factory, execution)
        .build()
    )
    return node, strategy


def build_node(profile: EntryProfile, token_file: Path) -> LiveNode:
    """
    Prepare an idle node for the configured paper listing.
    """
    return _prepare(profile, token_file)[0]


def run(profile: EntryProfile, token_file: Path, control: Path) -> bool:
    """
    Await one authenticated start within the operator's execution window.
    """
    if time.time_ns() >= profile.close_ns:
        raise ValueError("Paper window expired")
    node, strategy = _prepare(profile, token_file)
    try:
        node.add_strategy(strategy)

        config = PaperDeployment(
            control,
            "DirectedFuture" if profile.future else "DirectedCash",
            profile.instrument_id,
            profile.close_ns,
            profile.bond.stop_at_ns if profile.bond else profile.close_ns,
        )

        return run_paper_node(node, config, strategy)
    finally:
        node.dispose()


_MAX_NODES = 8


def _isolated(profile: EntryProfile, token_file: Path, control: Path) -> None:
    if not run(profile, token_file, control):
        raise SystemExit(1)


def run_group(profiles: list[EntryProfile], token_file: Path, control: Path) -> list[bool]:
    """
    Run independent data and virtual execution nodes in an operator directory.
    """
    if not control.is_dir() or not 1 <= len(profiles) <= _MAX_NODES:
        raise ValueError("Expected a paper directory and one to eight profiles")

    if len({profile.instrument_id for profile in profiles}) != len(profiles):
        raise ValueError("Duplicate paper instrument")
    # LiveNode owns process-global resources. Never fork a configured runtime.
    context = get_context("spawn")
    children = []
    try:
        for profile in profiles:
            process = context.Process(target=_isolated, args=(profile, token_file, control))
            process.start()
            children.append(process)

        for process in children:
            process.join()
        return [process.exitcode == 0 for process in children]
    finally:
        for process in children:
            if process.is_alive():
                process.terminate()
            process.join()
            process.close()


def main() -> None:
    """
    Read operator files locally without exposing credentials through MCP.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True, type=Path, action="append")
    parser.add_argument("--token-file", required=True, type=Path)
    parser.add_argument("--control", required=True, type=Path)
    args = parser.parse_args()
    try:
        profiles = [EntryProfile.model_validate_json(file.read_bytes()) for file in args.profile]
    except (ValueError, OSError):
        parser.error("Cannot load paper entry profile")

    if len(profiles) > 1:
        if not all(run_group(profiles, args.token_file, args.control)):
            raise SystemExit("One or more paper nodes did not complete")
    elif not run(profiles[0], args.token_file, args.control):
        raise SystemExit("Paper strategy did not start")


if __name__ == "__main__":
    main()

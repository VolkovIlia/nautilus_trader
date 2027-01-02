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
Run registered projects inside an isolated worker against a pinned native catalog.
"""

import inspect
import json
from collections.abc import Callable
from contextlib import ExitStack
from decimal import Decimal
from functools import wraps
from importlib import import_module
from pathlib import Path
from typing import Annotated
from typing import Any
from typing import Literal
from typing import Self

from pydantic import BaseModel
from pydantic import Field
from pydantic import model_validator

from nautilus_mcp.moex_archive import verify_perpetual_archive
from nautilus_mcp.moex_calendar import load_calendar
from nautilus_mcp.moex_calendar import prepare_calendar
from nautilus_mcp.native_reports import attach_execution_quotes
from nautilus_mcp.native_reports import collect
from nautilus_trader.backtest import BacktestEngine
from nautilus_trader.backtest import BacktestNode
from nautilus_trader.common import DataActor
from nautilus_trader.common import DataActorConfig
from nautilus_trader.common import ImportableActorConfig
from nautilus_trader.config import BacktestDataConfig
from nautilus_trader.config import BacktestEngineConfig
from nautilus_trader.config import BacktestRunConfig
from nautilus_trader.config import BacktestVenueConfig
from nautilus_trader.config import DataCatalogConfig
from nautilus_trader.execution import DefaultFillModel
from nautilus_trader.execution import FixedFeeModel
from nautilus_trader.execution import MakerTakerFeeModel
from nautilus_trader.execution import PerContractFeeModel
from nautilus_trader.execution import StaticLatencyModel
from nautilus_trader.model import AccountType
from nautilus_trader.model import BookType
from nautilus_trader.model import Currency
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import Money
from nautilus_trader.model import NautilusDataType
from nautilus_trader.model import OmsType
from nautilus_trader.model import Venue
from nautilus_trader.persistence import ParquetDataCatalog
from nautilus_trader.portfolio import PortfolioConfig
from nautilus_trader.trading import ExecutionAlgorithm
from nautilus_trader.trading import ExecutionAlgorithmConfig
from nautilus_trader.trading import ImportableExecutionAlgorithmConfig
from nautilus_trader.trading import ImportableStrategyConfig
from nautilus_trader.trading import Strategy
from nautilus_trader.trading import StrategyConfig


_DATA_TYPES = {
    "bars": NautilusDataType.Bar,
    "quotes": NautilusDataType.QuoteTick,
    "trades": NautilusDataType.TradeTick,
    "depth": NautilusDataType.OrderBookDepth,
    "deltas": NautilusDataType.OrderBookDelta,
    "status": NautilusDataType.InstrumentStatus,
    "funding": NautilusDataType.FundingRateUpdate,
    "greeks": NautilusDataType.OptionGreeks,
}


Balance = Annotated[str, Field(pattern=r"^[0-9]{1,18}(?:\.[0-9]{1,16})? [A-Z0-9]{2,12}$")]


Rate = Annotated[str, Field(pattern=r"^-?0(?:\.[0-9]{1,12})?$")]


class InstrumentRates(BaseModel, extra="forbid"):
    """
    Override maker and taker rates for a catalog instrument.
    """

    maker_rate: Rate
    taker_rate: Rate


class ActorSpec(BaseModel, extra="forbid"):
    """
    Reference a native Python actor in the isolated worker.
    """

    actor_path: str
    config_path: str
    config: dict = Field(default_factory=dict)


class AlgorithmSpec(BaseModel, extra="forbid"):
    """
    Reference an execution algorithm in the isolated worker.
    """

    exec_algorithm_path: str
    config_path: str
    config: dict = Field(default_factory=dict)


class RunSettings(BaseModel, extra="forbid", strict=True):
    """
    Configure one native venue shared by all strategies and instruments.
    """

    actors: list[ActorSpec] = Field(default_factory=list, max_length=32)
    exec_algorithms: list[AlgorithmSpec] = Field(default_factory=list, max_length=32)
    mode: Literal["node", "engine"] = "node"
    venue: Literal["MOEX"] = "MOEX"
    starting_balances: list[Balance] = Field(default=["1000000 RUB"], min_length=1, max_length=32)
    base_currency: str | None = "RUB"
    account_type: Literal["CASH", "MARGIN"] = "CASH"
    oms_type: Literal["NETTING", "HEDGING"] = "NETTING"
    book_type: Literal["L1_MBP", "L2_MBP", "L3_MBO"] = "L1_MBP"
    maker_rate: Rate | None = None
    taker_rate: Rate | None = None
    overrides: dict[str, InstrumentRates] = Field(default_factory=dict, max_length=128)
    fixed_commission: Balance | None = None
    per_contract_commission: Balance | None = None
    seed: int = Field(default=42, ge=0, lt=2**64)
    prob_slippage: float = Field(default=0, ge=0, le=1)
    prob_fill_on_limit: float = Field(default=1, ge=0, le=1)
    latency_ns: int = Field(default=0, ge=0, le=10**12)
    insert_latency_ns: int = Field(default=0, ge=0, le=10**12)
    update_latency_ns: int = Field(default=0, ge=0, le=10**12)
    cancel_latency_ns: int = Field(default=0, ge=0, le=10**12)
    liquidity_consumption: bool = True
    allow_cash_borrowing: bool = False
    queue_position: bool = False
    liquidation_enabled: bool = False
    bar_execution: bool = True
    trade_execution: bool = True
    snapshot_interval_ms: int | None = Field(default=None, ge=100, le=86400000)
    chunk_size: int | None = Field(default=None, ge=1)

    @model_validator(mode="after")
    def _check(self) -> Self:
        if (self.maker_rate is None) != (self.taker_rate is None):
            raise ValueError("Provide both maker_rate and taker_rate")

        if self.overrides and self.maker_rate is None:
            raise ValueError("Rate overrides require explicit default rates")

        if (
            sum(
                value is not None
                for value in (self.fixed_commission, self.per_contract_commission, self.maker_rate)
            )
            > 1
        ):
            raise ValueError("Select exactly one fee model")

        for text in (self.fixed_commission, self.per_contract_commission):
            if text is not None:
                _money(text)

        if self.mode == "engine" and self.chunk_size is not None:
            raise ValueError("chunk_size requires node mode")

        if self.account_type == "CASH" and self.liquidation_enabled:
            raise ValueError("liquidation_enabled requires a margin account")
        balances = [_money(value) for value in self.starting_balances]
        currencies = {str(value.currency) for value in balances}
        if len(currencies) != len(balances) or any(value.as_decimal() <= 0 for value in balances):
            raise ValueError("Supply one positive balance per currency")

        if self.base_currency is not None and currencies != {self.base_currency}:
            raise ValueError("Use base_currency=null for multiple currencies")
        return self


def _money(text: str) -> Money:
    value = Money.from_str(text)
    if Decimal(text.partition(" ")[0]) != value.as_decimal():
        raise ValueError(f"Unrepresentable amount: {text}")
    return value


def _venue_options(cfg: RunSettings) -> dict[str, Any]:
    if cfg.fixed_commission is not None:
        fee = FixedFeeModel(_money(cfg.fixed_commission), charge_commission_once=True)
    elif cfg.per_contract_commission is not None:
        fee = PerContractFeeModel(_money(cfg.per_contract_commission))
    else:
        rates = {
            InstrumentId.from_str(symbol): (Decimal(value.maker_rate), Decimal(value.taker_rate))
            for symbol, value in cfg.overrides.items()
        }

        fee = MakerTakerFeeModel(
            Decimal(cfg.maker_rate or "0"),
            Decimal(cfg.taker_rate or "0"),
            overrides=rates,
        )

    return {
        "oms_type": getattr(OmsType, cfg.oms_type),
        "account_type": getattr(AccountType, cfg.account_type),
        "book_type": getattr(BookType, cfg.book_type),
        "base_currency": Currency.from_str(cfg.base_currency) if cfg.base_currency else None,
        "fee_model": fee,
        "fill_model": DefaultFillModel(cfg.prob_fill_on_limit, cfg.prob_slippage, cfg.seed),
        "latency_model": StaticLatencyModel(
            cfg.latency_ns,
            cfg.insert_latency_ns,
            cfg.update_latency_ns,
            cfg.cancel_latency_ns,
        ),
        "bar_execution": cfg.bar_execution,
        "trade_execution": cfg.trade_execution,
        "liquidity_consumption": cfg.liquidity_consumption,
        "allow_cash_borrowing": cfg.allow_cash_borrowing,
        "queue_position": cfg.queue_position,
        "liquidation_enabled": cfg.liquidation_enabled,
    }


def moex_inputs(path: Path, data: dict, cfg: RunSettings) -> tuple:
    """
    Reject generic execution settings that the scheduled route cannot apply.
    """
    expected = RunSettings(
        account_type="MARGIN",
        book_type="L3_MBO",
        mode=cfg.mode,
        starting_balances=cfg.starting_balances,
        chunk_size=cfg.chunk_size,
        liquidation_enabled=cfg.liquidation_enabled,
        actors=cfg.actors,
        exec_algorithms=cfg.exec_algorithms,
    )

    if expected != cfg:
        raise ValueError("MOEX clearing uses MARGIN, L3_MBO and the dated calendar fee policies")
    return prepare_calendar(
        path,
        data,
        balance=cfg.starting_balances[0],
        liquidate=cfg.liquidation_enabled,
    )


def configure_series(path: Path, data: dict, cfg: RunSettings) -> list[BacktestDataConfig]:
    """
    Check execution compatibility and build native catalog readers.
    """
    catalog = DataCatalogConfig(path=str(path), read_only=True)
    series = []
    kinds: dict[str, set[str]] = {}

    for item in data["series"]:
        symbol = item["instrument_id"]
        instrument = InstrumentId.from_str(symbol)
        if str(instrument.venue) != cfg.venue:
            raise ValueError(f"Unexpected venue for {symbol}")
        kind = item["kind"]
        if kind == "deltas" and cfg.mode == "engine" and not data.get("moex_calendar"):
            raise ValueError("Book deltas require node mode for native F_LAST batching")
        kinds.setdefault(symbol, set()).add(kind)
        bars = [f"{symbol}-{item['interval']}-LAST-EXTERNAL"] if kind == "bars" else None
        series.append(
            BacktestDataConfig(
                data_type=_DATA_TYPES[kind],
                catalog=catalog,
                instrument_id=instrument,
                bar_types=bars,
                start_time=int(data["start_ns"]),
                end_time=int(data["end_ns"]),
            ),
        )

    if set(cfg.overrides) - kinds.keys():
        raise ValueError("Fee overrides must reference selected instruments")

    for symbol, inputs in kinds.items():
        if cfg.book_type == "L3_MBO" and "deltas" not in inputs:
            raise ValueError(f"L3 requires book deltas for {symbol}")

        if cfg.book_type == "L2_MBP" and not inputs.intersection({"depth", "deltas"}):
            raise ValueError(f"L2 requires book data for {symbol}")

    if not data.get("moex_calendar"):
        source = ParquetDataCatalog(str(path))
        # BacktestNode breaks timestamp ties by feed order. Match _load so a
        # quote at the capture time sees the new per-lot requirements.
        revisions = [
            BacktestDataConfig(
                data_type=NautilusDataType.Instrument,
                catalog=catalog,
                instrument_id=InstrumentId.from_str(symbol),
                start_time=int(data["start_ns"]),
                end_time=int(data["end_ns"]),
            )
            for symbol in sorted(kinds)
            if symbol.endswith("-SPBFUT.MOEX") and len(source.instruments([symbol])) > 1
        ]
        return revisions + series
    return series


def _raise_callback(errors: list[BaseException]) -> None:
    if errors:
        raise errors[0]


def _capture(method: Callable, errors: list[BaseException]) -> Callable:
    @wraps(method)
    def checked(*args: Any, **kwargs: Any) -> object:
        try:
            return method(*args, **kwargs)
        except BaseException as e:
            if not errors:
                errors.append(e)
            raise

    return checked


def _resolve(path: str, base: type) -> type:
    module, name = path.split(":")
    cls = getattr(import_module(module), name)

    if not issubclass(cls, base):
        raise TypeError(f"{path} must reference a {base.__name__} subclass")
    return cls


def _check_config(path: str, base: type, values: dict) -> None:
    cls = _resolve(path, base)
    # Native __new__ accepts unused **_kwargs for Python subclasses. Avoid
    # silently discarding misspelled native fields when __init__ is inherited.
    if cls.__init__ is base.__init__ and cls.__new__ is base.__new__:
        fields = inspect.signature(base).parameters
        unknown = set(values) - {
            k for k, v in fields.items() if v.kind != inspect.Parameter.VAR_KEYWORD
        }

        if unknown:
            raise ValueError(f"Unknown fields for {path}: {sorted(unknown)}")


def _watch(cls: type, base: type, stack: ExitStack, errors: list[BaseException]) -> None:
    # Some native dispatchers log callback exceptions and continue. Keep the
    # first original traceback so a failed run cannot publish partial results.
    for attr in dir(cls):
        if attr.startswith("on_") and hasattr(base, attr):
            method = getattr(cls, attr)
            if method is getattr(base, attr):
                continue

            if attr in vars(cls):
                stack.callback(setattr, cls, attr, method)
            else:
                stack.callback(delattr, cls, attr)
            setattr(cls, attr, _capture(method, errors))


def _prepare(
    projects: list[dict],
    cfg: RunSettings,
    stack: ExitStack,
    errors: list[BaseException],
) -> list[ImportableStrategyConfig]:
    strategies = []
    classes = {}

    for project in projects:
        config = ImportableStrategyConfig(**project)
        _check_config(config.config_path, StrategyConfig, config.config)
        classes[_resolve(config.strategy_path, Strategy)] = Strategy
        strategies.append(config)

    for actor in cfg.actors:
        _check_config(actor.config_path, DataActorConfig, actor.config)
        classes[_resolve(actor.actor_path, DataActor)] = DataActor

    for algo in cfg.exec_algorithms:
        _check_config(algo.config_path, ExecutionAlgorithmConfig, algo.config)
        classes[_resolve(algo.exec_algorithm_path, ExecutionAlgorithm)] = ExecutionAlgorithm

    for cls, base in classes.items():
        _watch(cls, base, stack, errors)
    return strategies


def _register(
    runner: BacktestEngine | BacktestNode,
    cfg: RunSettings,
    strategies: list[ImportableStrategyConfig],
    run_id: str | None = None,
) -> None:
    args = (run_id,) if run_id is not None else ()
    for actor in cfg.actors:
        runner.add_actor_from_config(*args, ImportableActorConfig(**actor.model_dump()))

    for algorithm in cfg.exec_algorithms:
        runner.add_exec_algorithm_from_config(
            *args,
            ImportableExecutionAlgorithmConfig(**algorithm.model_dump()),
        )

    for strategy in strategies:
        runner.add_strategy_from_config(*args, strategy)


def _load(engine: BacktestEngine, catalog: Path, series: list[BacktestDataConfig]) -> None:
    source = ParquetDataCatalog(str(catalog))
    ids = sorted({str(item.instrument_id) for item in series})
    revisions = {
        str(item.instrument_id): item
        for item in series
        if item.data_type == NautilusDataType.Instrument
    }

    for key in ids:
        records = sorted(source.instruments([key]), key=lambda item: item.ts_init)
        if key in revisions:
            stream = revisions[key]
            start, end = stream.start_time, stream.end_time
            if start is None or end is None:
                raise ValueError("Expected bounded instrument replay")
            seed = next(item for item in reversed(records) if item.ts_init <= start)
            engine.add_instrument(seed)
            updates = [item for item in records if start < item.ts_init <= end]
            if updates:
                engine.add_data(updates, sort=False)
        else:
            (instrument,) = records
            engine.add_instrument(instrument)

    for item in series:
        if item.data_type == NautilusDataType.Instrument:
            continue
        events = source.query(
            item.data_type,
            item.bar_types or [str(item.instrument_id)],
            item.start_time,
            item.end_time,
        )

        if not events:
            raise ValueError(f"Empty catalog input for {item.instrument_id}")
        engine.add_data(events, sort=False)
    engine.sort_data()


def _schedule(catalog: Path, data: dict, cfg: RunSettings, context: dict) -> dict:
    replay, definitions, start = moex_inputs(catalog, data, cfg)

    if len(context["strategies"]) != 1:
        raise ValueError("One strategy owns the mixed MOEX account")
    project = context["strategies"][0]
    tag = project["config"].get("order_id_tag")
    if not tag or project["config"].get("strategy_id") is not None:
        raise ValueError("Use a class-derived strategy ID with an explicit order_id_tag")
    replay["strategy_id"] = f"{project['strategy_path'].split(':')[1]}-{tag}"
    calendar = load_calendar(catalog, data["moex_calendar"])
    if calendar.quote_interval_secs:
        context["quote_interval_secs"] = calendar.quote_interval_secs

    if calendar.rfud:
        context["rfud_timing"] = calendar.rfud_timing
        context["rfud_evidence"] = verify_perpetual_archive(
            catalog / "moex",
            calendar.rfud,
            calendar.clearing,
            retrospective=calendar.rfud_timing == "retrospective",
        )

    if calendar.modeled_book:
        context["modeled_book"] = calendar.modeled_book
    observed = calendar.observed_l3_end_ns
    if observed is not None:
        context["observed_l3_end_ns"] = str(observed)
    context["variation_only_ns"] = [
        session["at"]
        for session in replay["historical"]["clearing"]
        if session.pop("variation_only_for", None)
    ]
    context["calendar"] = replay

    return {
        "start": start,
        "end": replay["historical"]["samples"][-1]["at"],
        "mixed_strategy": (json.dumps(replay), definitions),
    }


def _history_catalogs(catalog: Path | None, data: dict | None) -> list[DataCatalogConfig]:
    # Mixed clearing schedules supply their own point-in-time definitions.
    if catalog is None or data is None or data.get("moex_calendar"):
        return []
    return [DataCatalogConfig(path=str(catalog), read_only=True)]


def execute(projects: list[dict], catalog: Path | None, data: dict | None, settings: dict) -> dict:
    """
    Validate projects or run them in one shared portfolio in the isolated worker.
    """
    if not projects:
        raise ValueError("At least one strategy is required")
    cfg = RunSettings.model_validate(settings)
    errors: list[BaseException] = []
    with ExitStack() as stack:
        # Preserve the first strategy failure even if native shutdown also fails.
        stack.callback(_raise_callback, errors)
        strategies = _prepare(projects, cfg, stack, errors)

        engine_cfg = BacktestEngineConfig(
            catalogs=_history_catalogs(catalog, data),
            bypass_logging=True,
            shutdown_on_error=True,
            portfolio=PortfolioConfig(
                equity_curve=True,
                snapshot_interval_ms=cfg.snapshot_interval_ms,
            ),
        )

        if data is None:
            engine = BacktestEngine(engine_cfg)
            stack.callback(engine.dispose)
            _register(engine, cfg, strategies)
            return {"metrics": {}, "artifacts": {}}

        if catalog is None:
            raise ValueError("Missing catalog")
        series = configure_series(catalog, data, cfg)
        context = {"settings": cfg.model_dump(), "strategies": projects}
        schedule: dict[str, Any] = {}

        if data.get("moex_calendar"):
            schedule = _schedule(catalog, data, cfg, context)
        options = {} if schedule else _venue_options(cfg)

        quotes = ParquetDataCatalog(str(catalog)) if "quote_interval_secs" in context else None

        if cfg.mode == "node":
            venues = (
                []
                if schedule
                else [
                    BacktestVenueConfig(
                        name=cfg.venue,
                        starting_balances=cfg.starting_balances,
                        **options,
                    ),
                ]
            )

            if any(item.data_type == NautilusDataType.Instrument for item in series):
                schedule.update(start=int(data["start_ns"]), end=int(data["end_ns"]))

            run = BacktestRunConfig(
                venues=venues,
                data=series,
                engine=engine_cfg,
                chunk_size=cfg.chunk_size,
                dispose_on_completion=False,
                raise_exception=True,
                **schedule,
            )

            node = BacktestNode([run])
            stack.callback(node.dispose)
            node.build()
            _register(node, cfg, strategies, run.id)
            (result,) = node.run()

            _raise_callback(errors)
            return attach_execution_quotes(collect(node, result, context, data, run.id), quotes)

        engine = BacktestEngine(engine_cfg)
        stack.callback(engine.dispose)

        if schedule:
            wire, definitions = schedule["mixed_strategy"]
            engine.add_mixed_strategy_replay_json(wire, definitions)
            source = ParquetDataCatalog(str(catalog))

            for item in series:
                if item.data_type != NautilusDataType.OrderBookDelta:
                    engine.add_data(
                        source.query(
                            item.data_type,
                            item.bar_types or [str(item.instrument_id)],
                            item.start_time,
                            item.end_time,
                        ),
                        sort=False,
                    )
            engine.add_data(
                source.query_order_book_deltas(
                    [str(item.id) for item in definitions],
                    int(data["start_ns"]),
                    int(data["end_ns"]),
                ),
            )
            engine.sort_data()
        else:
            engine.add_venue(
                venue=Venue(cfg.venue),
                starting_balances=[Money.from_str(s) for s in cfg.starting_balances],
                **options,
            )
            _load(engine, catalog, series)
        _register(engine, cfg, strategies)
        engine.run(start=schedule.get("start"), end=schedule.get("end"))
        _raise_callback(errors)
        return attach_execution_quotes(collect(engine, engine.get_result(), context, data), quotes)

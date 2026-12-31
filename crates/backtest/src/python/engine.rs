// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Python bindings for [`BacktestEngine`].

use std::collections::HashMap;
#[cfg(feature = "examples")]
use std::fmt::Debug;

use ahash::AHashMap;
#[cfg(feature = "examples")]
use nautilus_common::{actor::DataActorNative, component::Component};
use nautilus_common::{
    actor::data_actor::ImportableActorConfig,
    enums::ComponentState,
    python::{
        actor::{PyDataActor, prepare_python_actor},
        cache::PyCache,
        config_error_to_pyvalue_err,
    },
};
use nautilus_core::{
    UUID4, UnixNanos,
    python::{to_pyruntime_err, to_pytype_err, to_pyvalue_err},
};
use nautilus_execution::{
    matching_engine::config::OrderPriorityResetPolicy,
    python::{
        fee::pyobject_to_fee_model_handle, fill::pyobject_to_fill_model_handle,
        latency::pyobject_to_latency_model_any,
    },
};
#[cfg(feature = "defi")]
use nautilus_model::defi::DefiData;
use nautilus_model::{
    data::{
        Bar, CustomData, Data, FundingRateUpdate, IndexPriceUpdate, InstrumentClose,
        InstrumentStatus, MarkPriceUpdate, OptionGreeks, OrderBookDelta, OrderBookDeltas,
        OrderBookDepth, QuoteTick, TradeTick,
    },
    enums::{AccountType, BookType, OmsType, OtoTriggerMode, TradingState},
    identifiers::{AccountId, ActorId, ClientId, ExecAlgorithmId, InstrumentId, TraderId, Venue},
    instruments::InstrumentAny,
    python::{
        account::margin_model::pyobject_to_margin_model_any,
        instruments::pyobject_to_instrument_any,
    },
    types::{Currency, Money},
};
use nautilus_portfolio::python::PyPortfolio;
#[cfg(feature = "examples")]
use nautilus_trading::python::examples::{NativeStrategyHost, add_example_strategy};
use nautilus_trading::{
    ImportableExecutionAlgorithmConfig, ImportableStrategyConfig,
    python::algorithm::PyExecutionAlgorithm,
};
#[cfg(feature = "examples")]
use nautilus_trading::{Strategy, StrategyNative};
use pyo3::prelude::*;
use rust_decimal::Decimal;

use super::{modules::pyobject_to_simulation_module_handle, node::create_importable_component};
use crate::{
    config::{BacktestEngineConfig, BacktestVenueConfig, BehavioralModels},
    engine::BacktestEngine,
    result::BacktestResult,
};

/// PyO3 wrapper around [`BacktestEngine`].
///
/// Exposes the backtest engine to Python as `BacktestEngine`.
/// Uses `unsendable` because the inner engine holds `Rc<RefCell<...>>`.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.backtest")]
#[pyo3::pyclass(
    module = "nautilus_trader.backtest",
    name = "BacktestEngine",
    unsendable
)]
#[derive(Debug)]
pub struct PyBacktestEngine(BacktestEngine);

// DeFi methods live in their own fully gated `#[pymethods]` block (multiple-pymethods is enabled)
// so the `gen_stub`/pyo3 expansion never references `DefiData` in non-DeFi builds.
#[cfg(feature = "defi")]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyBacktestEngine {
    /// Adds DeFi data to the engine.
    #[pyo3(name = "add_defi_data", signature = (data, client_id=None, sort=true))]
    fn py_add_defi_data(
        &mut self,
        data: Vec<DefiData>,
        client_id: Option<ClientId>,
        sort: bool,
    ) -> PyResult<()> {
        self.0
            .add_defi_data(data, client_id, sort)
            .map_err(to_pyruntime_err)
    }
}

#[cfg(unix)]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyBacktestEngine {
    /// Resume the latest complete scripted checkpoint for a bounded number
    /// of boundaries and return the committed head and exact report as JSON.
    #[staticmethod]
    #[pyo3(name = "resume_historical_mixed_checkpoint_json")]
    fn py_resume_historical_mixed_checkpoint_json(
        config_json: &str,
        directory: &str,
        minimum_generation: u64,
        max_steps: usize,
    ) -> PyResult<String> {
        BacktestEngine::resume_historical_mixed_checkpoint_json(
            config_json,
            std::path::Path::new(directory),
            minimum_generation,
            max_steps,
        )
        .map_err(to_pyvalue_err)
    }

    /// Installs a fresh historical mixed replay with durable financial checkpoints.
    #[pyo3(name = "add_checkpointed_historical_mixed_replay_json")]
    fn py_add_checkpointed_historical_mixed_replay_json(
        &mut self,
        config_json: &str,
        directory: &str,
    ) -> PyResult<()> {
        use crate::modules::dated_mixed::HistoricalMixedReplayConfig;

        if config_json.len() > 128 * 1024 * 1024 {
            return Err(to_pyvalue_err("mixed configuration size limit exceeded"));
        }
        let config: HistoricalMixedReplayConfig =
            serde_json::from_str(config_json).map_err(to_pyvalue_err)?;
        self.0
            .add_checkpointed_historical_mixed_replay(
                config.into_config().map_err(to_pyvalue_err)?,
                std::path::PathBuf::from(directory),
            )
            .map_err(to_pyvalue_err)
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyBacktestEngine {
    #[new]
    fn py_new(config: BacktestEngineConfig) -> PyResult<Self> {
        let engine = BacktestEngine::new(config).map_err(to_pyruntime_err)?;
        Ok(Self(engine))
    }

    /// Adds a simulated exchange with the given parameters to the engine.
    ///
    /// # Liquidation parameters
    ///
    /// - `liquidation_enabled` (bool, default `False`): if margin liquidation should be
    ///   triggered when the account's equity falls to or below the maintenance
    ///   margin threshold scaled by `liquidation_trigger_ratio`.
    /// - `liquidation_trigger_ratio` (float, optional, default `1.0`): the ratio of
    ///   maintenance margin used as the liquidation threshold. A value of `1.0`
    ///   liquidates when equity is at or below maintenance margin. Higher values
    ///   trigger earlier. The comparison uses the ratio's shortest round-trip
    ///   decimal representation, so `1.2` sets the threshold at 120% of maintenance.
    /// - `liquidation_cancel_open_orders` (bool, default `True`): if open resting
    ///   orders for the venue should be cancelled before synthetic close-out fills
    ///   are emitted for open positions.
    #[pyo3(
        name = "add_venue",
        signature = (
            venue,
            oms_type,
            account_type,
            starting_balances,
            base_currency = None,
            default_leverage = None,
            leverages = None,
            fill_model = None,
            fee_model = None,
            margin_model = None,
            latency_model = None,
            modules = None,
            book_type = BookType::L1_MBP,
            routing = false,
            reject_stop_orders = true,
            support_gtd_orders = true,
            support_contingent_orders = true,
            use_position_ids = true,
            use_random_ids = false,
            use_reduce_only = true,
            use_message_queue = true,
            use_market_order_acks = false,
            bar_execution = true,
            bar_adaptive_high_low_ordering = false,
            trade_execution = true,
            liquidity_consumption = false,
            queue_position = false,
            allow_cash_borrowing = false,
            frozen_account = false,
            oto_trigger_mode = OtoTriggerMode::Partial,
            price_protection_points = None,
            liquidation_enabled = false,
            liquidation_trigger_ratio = None,
            liquidation_cancel_open_orders = true,
            order_priority_reset_policy = OrderPriorityResetPolicy::PriceChange,
            defer_option_settlement = true,
        )
    )]
    #[expect(
        clippy::fn_params_excessive_bools,
        clippy::too_many_arguments,
        reason = "method mirrors the existing Python keyword API"
    )]
    fn py_add_venue(
        &mut self,
        venue: Venue,
        oms_type: OmsType,
        account_type: AccountType,
        starting_balances: Vec<Money>,
        base_currency: Option<Currency>,
        default_leverage: Option<Decimal>,
        leverages: Option<HashMap<InstrumentId, Decimal>>,
        fill_model: Option<Py<PyAny>>,
        fee_model: Option<Py<PyAny>>,
        margin_model: Option<Py<PyAny>>,
        latency_model: Option<Py<PyAny>>,
        modules: Option<Vec<Py<PyAny>>>,
        book_type: BookType,
        routing: bool,
        reject_stop_orders: bool,
        support_gtd_orders: bool,
        support_contingent_orders: bool,
        use_position_ids: bool,
        use_random_ids: bool,
        use_reduce_only: bool,
        use_message_queue: bool,
        use_market_order_acks: bool,
        bar_execution: bool,
        bar_adaptive_high_low_ordering: bool,
        trade_execution: bool,
        liquidity_consumption: bool,
        queue_position: bool,
        allow_cash_borrowing: bool,
        frozen_account: bool,
        oto_trigger_mode: OtoTriggerMode,
        price_protection_points: Option<u32>,
        liquidation_enabled: bool,
        liquidation_trigger_ratio: Option<f64>,
        liquidation_cancel_open_orders: bool,
        order_priority_reset_policy: OrderPriorityResetPolicy,
        defer_option_settlement: bool,
    ) -> PyResult<()> {
        let leverages: AHashMap<InstrumentId, Decimal> =
            leverages.map_or_default(|m| m.into_iter().collect());
        let fill_model = fill_model
            .map(|obj| Python::attach(|py| pyobject_to_fill_model_handle(obj.bind(py))))
            .transpose()?
            .unwrap_or_default();

        let fee_model = fee_model
            .map(|obj| Python::attach(|py| pyobject_to_fee_model_handle(obj.bind(py))))
            .transpose()?
            .ok_or_else(|| {
                to_pyvalue_err(
                    "Backtest venue requires an explicit fee_model, including an explicit zero-fee model",
                )
            })?;

        let margin_model = margin_model
            .map(|obj| Python::attach(|py| pyobject_to_margin_model_any(obj.bind(py))))
            .transpose()?
            .map(Into::into);

        let latency_model = latency_model
            .map(|obj| Python::attach(|py| pyobject_to_latency_model_any(obj.bind(py))))
            .transpose()?
            .map(Into::into);

        let modules = modules
            .map(|objs| {
                objs.into_iter()
                    .map(|obj| {
                        Python::attach(|py| pyobject_to_simulation_module_handle(py, obj.bind(py)))
                    })
                    .collect::<PyResult<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();

        let models = BehavioralModels {
            fill: fill_model,
            fee: fee_model,
            margin: margin_model,
            latency: latency_model,
        };

        let sim_config = BacktestVenueConfig::builder()
            .name(venue.as_str())
            .oms_type(oms_type)
            .account_type(account_type)
            .book_type(book_type)
            .maybe_base_currency(base_currency)
            .maybe_default_leverage(default_leverage)
            .leverages(leverages)
            .routing(routing)
            .reject_stop_orders(reject_stop_orders)
            .support_gtd_orders(support_gtd_orders)
            .support_contingent_orders(support_contingent_orders)
            .use_position_ids(use_position_ids)
            .use_random_ids(use_random_ids)
            .use_reduce_only(use_reduce_only)
            .use_message_queue(use_message_queue)
            .use_market_order_acks(use_market_order_acks)
            .bar_execution(bar_execution)
            .bar_adaptive_high_low_ordering(bar_adaptive_high_low_ordering)
            .trade_execution(trade_execution)
            .liquidity_consumption(liquidity_consumption)
            .allow_cash_borrowing(allow_cash_borrowing)
            .frozen_account(frozen_account)
            .queue_position(queue_position)
            .order_priority_reset_policy(order_priority_reset_policy)
            .oto_trigger_mode(oto_trigger_mode)
            .defer_option_settlement(defer_option_settlement)
            .price_protection_points(price_protection_points.unwrap_or_default())
            .liquidation_enabled(liquidation_enabled)
            .liquidation_trigger_ratio(liquidation_trigger_ratio.unwrap_or(1.0))
            .liquidation_cancel_open_orders(liquidation_cancel_open_orders)
            .build_simulated(starting_balances, models, modules)
            .map_err(config_error_to_pyvalue_err)?;

        self.0.add_venue(sim_config).map_err(to_pyruntime_err)?;

        Ok(())
    }

    /// Adds a dedicated mixed historical replay from versioned JSON.
    /// No generic native orders or positions are generated on the venue.
    #[pyo3(name = "add_historical_mixed_replay_json")]
    fn py_add_historical_mixed_replay_json(&mut self, config_json: &str) -> PyResult<()> {
        self.0
            .add_historical_mixed_replay_json(config_json)
            .map_err(to_pyvalue_err)
    }

    /// Advances an isolated scripted mixed checkpoint by one exact boundary.
    /// The bytes and digest are returned together; retain the digest independently.
    #[staticmethod]
    #[pyo3(name = "advance_historical_mixed_checkpoint")]
    fn py_advance_historical_mixed_checkpoint<'py>(
        py: Python<'py>,
        config_json: &str,
        checkpoint: &Bound<'py, pyo3::types::PyBytes>,
        digest: &str,
        revision: u64,
        at: u64,
        next_at: u64,
    ) -> PyResult<(Bound<'py, pyo3::types::PyBytes>, String)> {
        use pyo3::types::PyBytesMethods;

        use crate::modules::dated_mixed::HistoricalMixedReplayConfig;

        if config_json.len() > 128 * 1024 * 1024 {
            return Err(to_pyvalue_err("mixed configuration size limit exceeded"));
        }
        let config: HistoricalMixedReplayConfig =
            serde_json::from_str(config_json).map_err(to_pyvalue_err)?;
        let (bytes, digest) = BacktestEngine::advance_historical_mixed_checkpoint(
            config.into_config().map_err(to_pyvalue_err)?,
            checkpoint.as_bytes(),
            digest,
            revision,
            at.into(),
            next_at.into(),
        )
        .map_err(to_pyvalue_err)?;
        Ok((pyo3::types::PyBytes::new(py, &bytes), digest))
    }

    /// Adds a native mixed strategy venue using data-only historical policies.
    /// Single DAY and GTD limits default to the strategy's NETTING position.
    #[pyo3(name = "add_mixed_strategy_replay_json")]
    fn py_add_mixed_strategy_replay_json(
        &mut self,
        py: Python,
        config_json: &str,
        instruments: Vec<Py<PyAny>>,
    ) -> PyResult<()> {
        let definitions = instruments
            .into_iter()
            .map(|instrument| pyobject_to_instrument_any(py, instrument))
            .collect::<PyResult<Vec<_>>>()?;
        self.0
            .add_mixed_strategy_replay_json(config_json, definitions)
            .map_err(to_pyvalue_err)
    }

    /// Request a checkpoint at an exact settled simulation timestamp in nanoseconds.
    #[pyo3(name = "request_mixed_strategy_checkpoint")]
    fn py_request_mixed_strategy_checkpoint(&mut self, at: u64) -> PyResult<()> {
        self.0
            .request_mixed_strategy_checkpoint(at.into())
            .map_err(to_pyvalue_err)
    }

    /// Retrieve the requested checkpoint bytes and digest, or None if not reached.
    /// The caller must persist the digest independently.
    #[pyo3(name = "take_mixed_strategy_checkpoint")]
    fn py_take_mixed_strategy_checkpoint<'py>(
        &mut self,
        py: Python<'py>,
    ) -> Option<(Bound<'py, pyo3::types::PyBytes>, String)> {
        self.0
            .take_mixed_strategy_checkpoint()
            .map(|(bytes, digest)| (pyo3::types::PyBytes::new(py, &bytes), digest))
    }

    /// Resume a native mixed strategy replay from a digest-bound checkpoint.
    /// Register recovery-aware strategies on this fresh engine before calling.
    /// Their startup hooks must recreate future subscriptions and timers.
    #[expect(
        clippy::too_many_arguments,
        reason = "keeps the existing Python checkpoint continuation signature"
    )]
    #[pyo3(name = "run_recovered_mixed_strategy_json")]
    fn py_run_recovered_mixed_strategy_json(
        &mut self,
        py: Python<'_>,
        config_json: &str,
        instruments: Vec<Py<PyAny>>,
        checkpoint: &Bound<'_, pyo3::types::PyBytes>,
        digest: &str,
        revision: u64,
        at: u64,
        end: u64,
    ) -> PyResult<()> {
        use pyo3::types::PyBytesMethods;
        let definitions = instruments
            .into_iter()
            .map(|instrument| pyobject_to_instrument_any(py, instrument))
            .collect::<PyResult<Vec<_>>>()?;
        self.0
            .run_recovered_mixed_strategy_json(
                config_json,
                definitions,
                checkpoint.as_bytes(),
                digest,
                revision,
                at.into(),
                end.into(),
            )
            .map_err(to_pyvalue_err)
    }

    /// Adds an isolated historical futures replay from a versioned JSON
    /// configuration containing sourced terms, fills and clearing sessions.
    /// No ordinary strategy orders are routed to this venue.
    #[pyo3(name = "add_historical_futures_replay_json")]
    fn py_add_historical_futures_replay_json(&mut self, config_json: &str) -> PyResult<()> {
        self.0
            .add_historical_futures_replay_json(config_json)
            .map_err(to_pyvalue_err)
    }

    /// Adds an isolated cash venue for one bond, with dated L1 or L3 execution evidence.
    #[pyo3(name = "add_bond_strategy_replay_json")]
    fn py_add_bond_strategy_replay_json(
        &mut self,
        py: Python,
        config_json: &str,
        bond: Py<PyAny>,
    ) -> PyResult<()> {
        let InstrumentAny::Bond(bond) = pyobject_to_instrument_any(py, bond)? else {
            return Err(to_pyvalue_err("expected a native Bond"));
        };
        self.0
            .add_bond_strategy_replay_json(config_json, bond)
            .map_err(to_pyvalue_err)
    }

    /// Adds one isolated L3 futures venue and routes the configured strategy's
    /// ordinary GTD limit orders through native dated risk. Orders without a
    /// position ID use the strategy's NETTING position.
    /// The contract must be a native `FuturesContract`, not a generic spot instrument.
    #[pyo3(name = "add_futures_strategy_replay_json")]
    fn py_add_futures_strategy_replay_json(
        &mut self,
        py: Python,
        config_json: &str,
        contract: Py<PyAny>,
    ) -> PyResult<()> {
        let instrument = pyobject_to_instrument_any(py, contract)?;
        let InstrumentAny::FuturesContract(contract) = instrument else {
            return Err(to_pyvalue_err("expected a native FuturesContract"));
        };
        self.0
            .add_futures_strategy_replay_json(config_json, contract)
            .map_err(to_pyvalue_err)
    }

    /// Changes the fill model for a venue.
    #[pyo3(name = "change_fill_model")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_change_fill_model(
        &mut self,
        py: Python,
        venue: Venue,
        fill_model: Py<PyAny>,
    ) -> PyResult<()> {
        let fill_model = pyobject_to_fill_model_handle(fill_model.bind(py))?;
        self.0.change_fill_model(venue, fill_model);
        Ok(())
    }

    /// Adds data to the engine, including timestamped instrument revisions.
    ///
    /// Register the initial instrument with `add_instrument` before replaying updates.
    #[pyo3(
        name = "add_data",
        signature = (data, client_id=None, validate=true, sort=true)
    )]
    fn py_add_data(
        &mut self,
        py: Python,
        data: Vec<Py<PyAny>>,
        client_id: Option<ClientId>,
        validate: bool,
        sort: bool,
    ) -> PyResult<()> {
        let rust_data: Vec<Data> = data
            .into_iter()
            .map(|obj| pyobject_to_data(py, obj.bind(py)))
            .collect::<PyResult<_>>()?;
        self.0
            .add_data(rust_data, client_id, validate, sort)
            .map_err(to_pyruntime_err)
    }

    /// Adds an instrument to the engine.
    #[pyo3(name = "add_instrument")]
    fn py_add_instrument(&mut self, py: Python, instrument: Py<PyAny>) -> PyResult<()> {
        let instrument_any = pyobject_to_instrument_any(py, instrument)?;
        self.0
            .add_instrument(&instrument_any)
            .map_err(to_pyruntime_err)
    }

    /// Adds an actor from a constructed Python instance.
    ///
    /// The actor ID and logging flags are sourced from the instance's config.
    #[pyo3(name = "add_actor")]
    fn py_add_actor(&mut self, actor: &Bound<'_, PyAny>) -> PyResult<()> {
        log::debug!("`add_actor` with a constructed instance");
        Self::add_python_actor(&mut self.0, &actor.clone().unbind())
    }

    /// Adds an actor from an importable config.
    #[pyo3(name = "add_actor_from_config")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_add_actor_from_config(
        &mut self,
        _py: Python,
        config: ImportableActorConfig,
    ) -> PyResult<()> {
        log::debug!("`add_actor_from_config` with: {config:?}");
        let actor = create_importable_component(
            &config.actor_path,
            "actor_path",
            &config.config_path,
            &config.config,
            "actor",
        )?;

        Self::add_python_actor(&mut self.0, &actor)
    }

    /// Adds a constructed strategy instance.
    ///
    /// Accepts Python `Strategy` subclasses and the bundled Rust example strategies. The
    /// strategy ID, order ID tag, and logging flags are sourced from the instance's config.
    #[pyo3(name = "add_strategy")]
    fn py_add_strategy(&mut self, strategy: &Bound<'_, PyAny>) -> PyResult<()> {
        log::debug!("`add_strategy` with a constructed instance");
        Self::add_python_strategy(&mut self.0, &strategy.clone().unbind())
    }

    /// Adds a strategy from an importable config.
    #[pyo3(name = "add_strategy_from_config")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_add_strategy_from_config(
        &mut self,
        _py: Python,
        config: ImportableStrategyConfig,
    ) -> PyResult<()> {
        log::debug!("`add_strategy_from_config` with: {config:?}");
        let strategy = create_importable_component(
            &config.strategy_path,
            "strategy_path",
            &config.config_path,
            &config.config,
            "strategy",
        )?;

        Self::add_python_strategy(&mut self.0, &strategy)
    }

    /// Adds a constructed execution algorithm instance.
    ///
    /// Accepts Python execution algorithms and the Rust `SplitAlgorithm` and `TwapAlgorithm`. The
    /// execution algorithm ID and logging flags are sourced from the instance's config.
    #[pyo3(name = "add_exec_algorithm")]
    fn py_add_exec_algorithm(&mut self, exec_algorithm: &Bound<'_, PyAny>) -> PyResult<()> {
        log::debug!("`add_exec_algorithm` with a constructed instance");
        Self::add_python_exec_algorithm(&mut self.0, &exec_algorithm.clone().unbind())
    }

    /// Adds an execution algorithm from an importable config.
    #[pyo3(name = "add_exec_algorithm_from_config")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_add_exec_algorithm_from_config(
        &mut self,
        _py: Python,
        config: ImportableExecutionAlgorithmConfig,
    ) -> PyResult<()> {
        Self::ensure_can_add_exec_algorithm(&self.0)?;

        log::debug!("`add_exec_algorithm_from_config` with: {config:?}");
        let exec_algorithm = create_importable_component(
            &config.exec_algorithm_path,
            "exec_algorithm_path",
            &config.config_path,
            &config.config,
            "exec algorithm",
        )?;

        Self::add_python_exec_algorithm(&mut self.0, &exec_algorithm)
    }

    /// Runs the backtest engine.
    #[pyo3(
        name = "run",
        signature = (start=None, end=None, run_config_id=None, streaming=false)
    )]
    fn py_run(
        &mut self,
        start: Option<u64>,
        end: Option<u64>,
        run_config_id: Option<String>,
        streaming: bool,
    ) -> PyResult<()> {
        self.0
            .run(
                start.map(UnixNanos::from),
                end.map(UnixNanos::from),
                run_config_id,
                streaming,
            )
            .map_err(to_pyruntime_err)
    }

    /// Ends the backtest run, finalizing results.
    #[pyo3(name = "end")]
    fn py_end(&mut self) -> PyResult<()> {
        self.0.end().map_err(to_pyruntime_err)
    }

    /// Resets the engine state for a new run.
    #[pyo3(name = "reset")]
    fn py_reset(&mut self) -> PyResult<()> {
        self.0.reset().map_err(to_pyruntime_err)
    }

    /// Disposes of the engine, releasing all resources.
    #[pyo3(name = "dispose")]
    fn py_dispose(&mut self) {
        self.0.dispose();
    }

    /// Returns the backtest result from the last run.
    #[pyo3(name = "get_result")]
    fn py_get_result(&self) -> PyResult<BacktestResult> {
        self.0.try_get_result().map_err(to_pyruntime_err)
    }

    /// Returns versioned futures reports as JSON, preserving exact monetary
    /// nanos and decimal quantities as strings. Available after a cash default.
    #[pyo3(name = "mixed_run_reports_json")]
    fn py_mixed_run_reports_json(&self) -> PyResult<String> {
        self.0.mixed_run_reports_json().map_err(to_pyruntime_err)
    }

    #[pyo3(name = "futures_run_reports_json")]
    fn py_futures_run_reports_json(&self) -> PyResult<String> {
        self.0.futures_run_reports_json().map_err(to_pyruntime_err)
    }

    /// Clears all data from the engine.
    #[pyo3(name = "clear_data")]
    fn py_clear_data(&mut self) {
        self.0.clear_data();
    }

    /// Clears all actors from the engine.
    #[pyo3(name = "clear_actors")]
    fn py_clear_actors(&mut self) -> PyResult<()> {
        self.0.clear_actors().map_err(to_pyruntime_err)
    }

    /// Clears all strategies from the engine.
    #[pyo3(name = "clear_strategies")]
    fn py_clear_strategies(&mut self) -> PyResult<()> {
        self.0.clear_strategies().map_err(to_pyruntime_err)
    }

    /// Clears all execution algorithms from the engine.
    #[pyo3(name = "clear_exec_algorithms")]
    fn py_clear_exec_algorithms(&mut self) -> PyResult<()> {
        self.0.clear_exec_algorithms().map_err(to_pyruntime_err)
    }

    /// Adds multiple actors from importable configs. Stops at the first error.
    #[pyo3(name = "add_actors_from_configs")]
    fn py_add_actors_from_configs(
        &mut self,
        py: Python,
        configs: Vec<ImportableActorConfig>,
    ) -> PyResult<()> {
        for config in configs {
            self.py_add_actor_from_config(py, config)?;
        }
        Ok(())
    }

    /// Adds multiple strategies from importable configs. Stops at the first error.
    #[pyo3(name = "add_strategies_from_configs")]
    fn py_add_strategies_from_configs(
        &mut self,
        py: Python,
        configs: Vec<ImportableStrategyConfig>,
    ) -> PyResult<()> {
        for config in configs {
            self.py_add_strategy_from_config(py, config)?;
        }
        Ok(())
    }

    /// Adds multiple execution algorithms from importable configs. Stops at the first error.
    #[pyo3(name = "add_exec_algorithms_from_configs")]
    fn py_add_exec_algorithms_from_configs(
        &mut self,
        py: Python,
        configs: Vec<ImportableExecutionAlgorithmConfig>,
    ) -> PyResult<()> {
        for config in configs {
            self.py_add_exec_algorithm_from_config(py, config)?;
        }
        Ok(())
    }

    /// Adds multiple actors from constructed Python instances. Stops at the first error.
    #[pyo3(name = "add_actors")]
    fn py_add_actors(&mut self, actors: Vec<Py<PyAny>>) -> PyResult<()> {
        for actor in actors {
            Self::add_python_actor(&mut self.0, &actor)?;
        }
        Ok(())
    }

    /// Adds multiple strategies from constructed Python instances. Stops at the first error.
    #[pyo3(name = "add_strategies")]
    fn py_add_strategies(&mut self, strategies: Vec<Py<PyAny>>) -> PyResult<()> {
        for strategy in strategies {
            Self::add_python_strategy(&mut self.0, &strategy)?;
        }
        Ok(())
    }

    /// Adds multiple execution algorithms from constructed Python instances. Stops at the first error.
    #[pyo3(name = "add_exec_algorithms")]
    fn py_add_exec_algorithms(&mut self, exec_algorithms: Vec<Py<PyAny>>) -> PyResult<()> {
        for exec_algorithm in exec_algorithms {
            Self::add_python_exec_algorithm(&mut self.0, &exec_algorithm)?;
        }
        Ok(())
    }

    /// Sorts the engine's internal data stream by timestamp.
    #[pyo3(name = "sort_data")]
    fn py_sort_data(&mut self) {
        self.0.sort_data();
    }

    /// Returns the trader ID for this engine.
    #[getter]
    #[pyo3(name = "trader_id")]
    fn py_trader_id(&self) -> TraderId {
        self.0.trader_id()
    }

    /// Returns the machine ID for this engine.
    #[getter]
    #[pyo3(name = "machine_id")]
    fn py_machine_id(&self) -> String {
        self.0.machine_id().to_string()
    }

    /// Returns the unique instance ID for this engine.
    #[getter]
    #[pyo3(name = "instance_id")]
    fn py_instance_id(&self) -> UUID4 {
        self.0.instance_id()
    }

    /// Returns the current iteration count.
    #[getter]
    #[pyo3(name = "iteration")]
    fn py_iteration(&self) -> usize {
        self.0.iteration()
    }

    /// Returns the last run config ID, if any.
    #[getter]
    #[pyo3(name = "run_config_id")]
    fn py_run_config_id(&self) -> Option<String> {
        self.0.run_config_id().map(str::to_string)
    }

    /// Returns the journal run ID, retained until reset.
    #[getter]
    fn event_store_run_id(&self) -> Option<String> {
        self.0.event_store_run_id().map(str::to_owned)
    }

    /// Whether this run loaded an offline journal without starting the trader.
    #[getter]
    fn is_event_store_replay(&self) -> bool {
        self.0.kernel().is_event_store_replay()
    }

    /// Returns the last run ID, if any.
    #[getter]
    #[pyo3(name = "run_id")]
    fn py_run_id(&self) -> Option<UUID4> {
        self.0.run_id()
    }

    /// Returns when the last run started, in nanoseconds since the UNIX epoch.
    #[getter]
    #[pyo3(name = "run_started")]
    fn py_run_started(&self) -> Option<u64> {
        self.0.run_started().map(|n| n.as_u64())
    }

    /// Returns when the last run finished, in nanoseconds since the UNIX epoch.
    #[getter]
    #[pyo3(name = "run_finished")]
    fn py_run_finished(&self) -> Option<u64> {
        self.0.run_finished().map(|n| n.as_u64())
    }

    /// Returns the last backtest range start, in nanoseconds since the UNIX epoch.
    #[getter]
    #[pyo3(name = "backtest_start")]
    fn py_backtest_start(&self) -> Option<u64> {
        self.0.backtest_start().map(|n| n.as_u64())
    }

    /// Returns the last backtest range end, in nanoseconds since the UNIX epoch.
    #[getter]
    #[pyo3(name = "backtest_end")]
    fn py_backtest_end(&self) -> Option<u64> {
        self.0.backtest_end().map(|n| n.as_u64())
    }

    /// Returns the list of registered venue identifiers.
    #[pyo3(name = "list_venues")]
    fn py_list_venues(&self) -> Vec<Venue> {
        self.0.list_venues()
    }

    /// Returns the cache shared with the kernel and registered components.
    #[getter]
    #[pyo3(name = "cache")]
    fn py_cache(&self) -> PyCache {
        engine_cache(&self.0)
    }

    /// Returns the portfolio shared with the kernel and registered components.
    #[getter]
    #[pyo3(name = "portfolio")]
    fn py_portfolio(&self) -> PyPortfolio {
        engine_portfolio(&self.0)
    }

    /// Returns the current trading state of the native risk engine.
    #[getter]
    #[pyo3(name = "trading_state")]
    fn py_trading_state(&self) -> PyResult<TradingState> {
        Ok(self
            .0
            .kernel()
            .risk_engine
            .try_borrow()
            .map_err(to_pyruntime_err)?
            .trading_state())
    }

    /// Set the native trading state. A stricter saved state takes precedence on recovery.
    ///
    /// # Errors
    /// Returns an error if the risk engine is already borrowed.
    #[pyo3(name = "set_trading_state")]
    fn py_set_trading_state(&self, state: TradingState) -> PyResult<()> {
        self.0
            .kernel()
            .risk_engine
            .try_borrow_mut()
            .map_err(to_pyruntime_err)?
            .set_trading_state(state);
        Ok(())
    }

    /// Generates an orders report as a pandas `DataFrame`.
    ///
    /// # Errors
    ///
    /// Returns an error if the Python `ReportProvider` import or call fails.
    #[pyo3(name = "generate_orders_report")]
    fn py_generate_orders_report<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        generate_orders_report(&self.0, py)
    }

    /// Generates an order fills report as a pandas `DataFrame`.
    ///
    /// # Errors
    ///
    /// Returns an error if the Python `ReportProvider` import or call fails.
    #[pyo3(name = "generate_order_fills_report")]
    fn py_generate_order_fills_report<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        generate_order_fills_report(&self.0, py)
    }

    /// Generates a fills report as a pandas `DataFrame`.
    ///
    /// # Errors
    ///
    /// Returns an error if the Python `ReportProvider` import or call fails.
    #[pyo3(name = "generate_fills_report")]
    fn py_generate_fills_report<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        generate_fills_report(&self.0, py)
    }

    /// Generates a positions report as a pandas `DataFrame`.
    ///
    /// # Errors
    ///
    /// Returns an error if the Python `ReportProvider` import or call fails.
    #[pyo3(name = "generate_positions_report")]
    fn py_generate_positions_report<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        generate_positions_report(&self.0, py)
    }

    /// Generates an account report as a pandas `DataFrame`.
    ///
    /// At least one of `venue` or `account_id` must be provided.
    ///
    /// # Errors
    ///
    /// Returns an error if neither `venue` nor `account_id` is provided, or if the Python
    /// `ReportProvider` import or call fails.
    #[pyo3(name = "generate_account_report", signature = (venue=None, account_id=None))]
    fn py_generate_account_report<'py>(
        &self,
        py: Python<'py>,
        venue: Option<Venue>,
        account_id: Option<AccountId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        generate_account_report(&self.0, py, venue, account_id)
    }

    fn __repr__(&self) -> String {
        format!("{:?}", self.0)
    }
}

pub(super) fn engine_cache(engine: &BacktestEngine) -> PyCache {
    PyCache::from_rc(engine.kernel().cache.clone())
}

pub(super) fn engine_portfolio(engine: &BacktestEngine) -> PyPortfolio {
    PyPortfolio::from_rc(engine.kernel().portfolio.clone())
}

pub(super) fn generate_orders_report<'py>(
    engine: &BacktestEngine,
    py: Python<'py>,
) -> PyResult<Bound<'py, PyAny>> {
    let orders = cache_bound(engine, py)?.call_method0("orders")?;
    report_provider(py)?.call_method1("generate_orders_report", (orders,))
}

pub(super) fn generate_order_fills_report<'py>(
    engine: &BacktestEngine,
    py: Python<'py>,
) -> PyResult<Bound<'py, PyAny>> {
    let orders = cache_bound(engine, py)?.call_method0("orders")?;
    report_provider(py)?.call_method1("generate_order_fills_report", (orders,))
}

pub(super) fn generate_fills_report<'py>(
    engine: &BacktestEngine,
    py: Python<'py>,
) -> PyResult<Bound<'py, PyAny>> {
    let orders = cache_bound(engine, py)?.call_method0("orders")?;
    report_provider(py)?.call_method1("generate_fills_report", (orders,))
}

pub(super) fn generate_positions_report<'py>(
    engine: &BacktestEngine,
    py: Python<'py>,
) -> PyResult<Bound<'py, PyAny>> {
    let cache = cache_bound(engine, py)?;
    let positions = cache.call_method0("positions")?;
    let snapshots = cache.call_method0("position_snapshots")?;
    report_provider(py)?.call_method1("generate_positions_report", (positions, snapshots))
}

pub(super) fn generate_account_report<'py>(
    engine: &BacktestEngine,
    py: Python<'py>,
    venue: Option<Venue>,
    account_id: Option<AccountId>,
) -> PyResult<Bound<'py, PyAny>> {
    let cache = cache_bound(engine, py)?;
    let account = match (account_id, venue) {
        (Some(aid), _) => cache.call_method1("account", (aid,))?,
        (None, Some(v)) => cache.call_method1("account_for_venue", (v,))?,
        (None, None) => {
            return Err(to_pyvalue_err(
                "At least one of 'venue' or 'account_id' must be provided",
            ));
        }
    };

    if account.is_none() {
        return py.import("pandas")?.call_method0("DataFrame");
    }
    report_provider(py)?.call_method1("generate_account_report", (account,))
}

fn cache_bound<'py>(engine: &BacktestEngine, py: Python<'py>) -> PyResult<Bound<'py, PyCache>> {
    Ok(Py::new(py, engine_cache(engine))?.into_bound(py))
}

fn report_provider(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    py.import("nautilus_trader.analysis.reporter")?
        .getattr("ReportProvider")
}

impl PyBacktestEngine {
    /// Provides access to the inner [`BacktestEngine`].
    #[must_use]
    pub fn inner(&self) -> &BacktestEngine {
        &self.0
    }

    /// Provides mutable access to the inner [`BacktestEngine`].
    pub fn inner_mut(&mut self) -> &mut BacktestEngine {
        &mut self.0
    }

    /// Configures and registers a constructed Python strategy instance.
    ///
    /// Shared by `add_strategy` (caller-constructed instance) and
    /// `add_strategy_from_config` (imported and constructed here). The strategy ID,
    /// order ID tag, and logging flags are sourced from the instance's retained
    /// `.config`, so both entry points use a single config object.
    #[allow(
        unsafe_code,
        reason = "Required for Python strategy component registration"
    )]
    pub(crate) fn add_python_strategy(
        engine: &mut BacktestEngine,
        strategy: &Py<PyAny>,
    ) -> PyResult<()> {
        #[cfg(feature = "examples")]
        if Python::attach(|py| add_example_strategy(engine, strategy.bind(py)))? {
            return Ok(());
        }

        engine
            .kernel_mut()
            .trader
            .borrow_mut()
            .add_python_strategy_instance(strategy)
            .map(|_| ())
            .map_err(to_pyruntime_err)
    }

    /// Configures and registers a constructed Python actor instance.
    ///
    /// Shared by `add_actor` (caller-constructed instance) and `add_actor_from_config`
    /// (imported and constructed here). The actor ID and logging flags are sourced from
    /// the instance's retained `.config`, so both entry points use a single config object.
    pub(crate) fn add_python_actor(engine: &mut BacktestEngine, actor: &Py<PyAny>) -> PyResult<()> {
        let actor_id = Python::attach(|py| -> anyhow::Result<ActorId> {
            let bound = actor.bind(py);

            let config_instance = bound
                .getattr("config")
                .ok()
                .filter(|config| !config.is_none());

            prepare_python_actor(bound, config_instance.as_ref())
        })
        .map_err(to_pyruntime_err)?;

        if engine
            .kernel()
            .trader
            .borrow()
            .actor_ids()
            .contains(&actor_id)
        {
            return Err(to_pyruntime_err(format!(
                "Actor '{actor_id}' is already registered"
            )));
        }

        engine
            .kernel_mut()
            .trader
            .borrow_mut()
            .add_python_actor_instance(actor, actor_id)
            .map_err(to_pyruntime_err)?;

        log::info!("Registered Python actor {actor_id}");
        Ok(())
    }

    /// Configures and registers a constructed Python execution algorithm instance.
    ///
    /// Shared by `add_exec_algorithm` (caller-constructed instance) and
    /// `add_exec_algorithm_from_config` (imported and constructed here). The execution
    /// algorithm ID and logging flags are sourced from the instance's retained `.config`.
    pub(crate) fn add_python_exec_algorithm(
        engine: &mut BacktestEngine,
        exec_algorithm: &Py<PyAny>,
    ) -> PyResult<()> {
        Self::ensure_can_add_exec_algorithm(engine)?;

        let is_native = Python::attach(|py| {
            engine
                .kernel_mut()
                .trader
                .borrow_mut()
                .add_native_exec_algorithm_instance(exec_algorithm.bind(py))
        })?;

        if is_native {
            return Ok(());
        }

        if Self::try_add_py_execution_algorithm(engine, exec_algorithm)? {
            return Ok(());
        }

        let actor_id = Python::attach(|py| -> anyhow::Result<ActorId> {
            let bound = exec_algorithm.bind(py);

            let config_instance = bound
                .getattr("config")
                .ok()
                .filter(|config| !config.is_none());

            let mut py_data_actor_ref = bound
                .extract::<PyRefMut<PyDataActor>>()
                .map_err(Into::<PyErr>::into)
                .map_err(|e| anyhow::anyhow!("Failed to extract PyDataActor: {e}"))?;

            if let Some(config) = config_instance.as_ref() {
                Self::configure_python_exec_algorithm(&mut py_data_actor_ref, config)?;
            }

            py_data_actor_ref.set_python_instance(bound)?;
            let actor_id = py_data_actor_ref.actor_id()?;

            Ok(actor_id)
        })
        .map_err(to_pyruntime_err)?;

        let exec_algorithm_id = engine
            .kernel_mut()
            .trader
            .borrow_mut()
            .add_python_exec_algorithm_instance(exec_algorithm, actor_id)
            .map_err(to_pyruntime_err)?;

        log::info!("Registered Python exec algorithm {exec_algorithm_id}");
        Ok(())
    }

    fn configure_python_exec_algorithm(
        actor: &mut PyDataActor,
        config: &Bound<'_, PyAny>,
    ) -> anyhow::Result<()> {
        let id_attr = config
            .getattr("exec_algorithm_id")
            .ok()
            .filter(|v| !v.is_none())
            .or_else(|| config.getattr("actor_id").ok().filter(|v| !v.is_none()));

        if let Some(id_value) = id_attr {
            let actor_id = Self::exec_algorithm_actor_id(&id_value)?;
            actor.set_actor_id(actor_id)?;
        }

        if let Ok(log_events) = config.getattr("log_events")
            && let Ok(log_events_val) = log_events.extract::<bool>()
        {
            actor.set_log_events(log_events_val)?;
        }

        if let Ok(log_commands) = config.getattr("log_commands")
            && let Ok(log_commands_val) = log_commands.extract::<bool>()
        {
            actor.set_log_commands(log_commands_val)?;
        }

        Ok(())
    }

    fn exec_algorithm_actor_id(id_value: &Bound<'_, PyAny>) -> anyhow::Result<ActorId> {
        Ok(if let Ok(eaid) = id_value.extract::<ExecAlgorithmId>() {
            ActorId::new(eaid.inner())
        } else if let Ok(aid) = id_value.extract::<ActorId>() {
            aid
        } else if let Ok(aid_str) = id_value.extract::<String>() {
            ActorId::new_checked(&aid_str)?
        } else {
            anyhow::bail!("Invalid `exec_algorithm_id`/`actor_id` type");
        })
    }

    fn try_add_py_execution_algorithm(
        engine: &mut BacktestEngine,
        exec_algorithm: &Py<PyAny>,
    ) -> PyResult<bool> {
        let py_exec_algorithm =
            Python::attach(|py| -> anyhow::Result<Option<PyExecutionAlgorithm>> {
                let bound = exec_algorithm.bind(py);

                let config_instance = bound
                    .getattr("config")
                    .ok()
                    .filter(|config| !config.is_none());

                let Ok(mut py_exec_algorithm_ref) =
                    bound.extract::<PyRefMut<PyExecutionAlgorithm>>()
                else {
                    return Ok(None);
                };

                if let Some(config_obj) = config_instance.as_ref() {
                    py_exec_algorithm_ref.configure_from_py_config(config_obj)?;
                }

                py_exec_algorithm_ref.set_python_instance(bound)?;

                Ok(Some(py_exec_algorithm_ref.clone()))
            })
            .map_err(to_pyruntime_err)?;

        let Some(py_exec_algorithm) = py_exec_algorithm else {
            return Ok(false);
        };

        let exec_algorithm_id = engine
            .kernel_mut()
            .trader
            .borrow_mut()
            .add_py_execution_algorithm_instance(py_exec_algorithm)
            .map_err(to_pyruntime_err)?;

        log::info!("Registered Python exec algorithm {exec_algorithm_id}");
        Ok(true)
    }

    /// Rejects adding an execution algorithm when the trader is running or disposed.
    ///
    /// Checked before importing and constructing the Python class in the `from_config`
    /// path so a rejected addition never runs user constructor code.
    pub(crate) fn ensure_can_add_exec_algorithm(engine: &BacktestEngine) -> PyResult<()> {
        match engine.kernel().trader.borrow().state() {
            ComponentState::PreInitialized | ComponentState::Ready | ComponentState::Stopped => {
                Ok(())
            }
            ComponentState::Running => Err(to_pyruntime_err(
                "Cannot add execution algorithms to running trader",
            )),
            ComponentState::Disposed => {
                Err(to_pyruntime_err("Cannot add components to disposed trader"))
            }
            state => Err(to_pyruntime_err(format!(
                "Cannot add execution algorithms in current state: {state}"
            ))),
        }
    }
}

#[cfg(feature = "examples")]
impl NativeStrategyHost for BacktestEngine {
    fn add_native_strategy<T>(&mut self, strategy: T) -> anyhow::Result<()>
    where
        T: Strategy + StrategyNative + DataActorNative + Component + Debug + 'static,
    {
        self.add_strategy(strategy)
    }
}

#[cfg(all(test, feature = "examples"))]
mod tests {
    use nautilus_common::{
        actor::{DataActor, registry::try_get_actor_unchecked},
        python::actor::{PyDataActor, PyDataActorInner},
    };
    use nautilus_model::identifiers::{ActorId, ExecAlgorithmId};
    use pyo3::{
        IntoPyObjectExt, PyRefMut, Python,
        types::{PyAnyMethods, PyDict, PyDictMethods},
    };
    use rstest::rstest;

    use crate::{config::BacktestEngineConfig, engine::BacktestEngine};

    #[rstest]
    fn test_add_strategy_registers_python_instance() {
        use nautilus_model::identifiers::StrategyId;
        use nautilus_trading::python::strategy::PyStrategy;
        use pyo3::{ffi::c_str, types::PyAnyMethods};

        Python::initialize();

        let mut engine =
            super::PyBacktestEngine(BacktestEngine::new(BacktestEngineConfig::default()).unwrap());

        Python::attach(|py| {
            let config = py
                .eval(
                    c_str!("type('_Cfg', (), {'strategy_id': 'S-INSTANCE-001'})()"),
                    None,
                    None,
                )
                .unwrap();
            let instance = py
                .get_type::<PyStrategy>()
                .as_any()
                .call1((config,))
                .unwrap();

            engine.py_add_strategy(&instance).unwrap();

            assert!(
                engine
                    .0
                    .kernel()
                    .trader
                    .borrow()
                    .strategy_ids()
                    .contains(&StrategyId::from("S-INSTANCE-001"))
            );
        });
    }

    #[rstest]
    fn test_add_actor_registers_python_instance() {
        use nautilus_common::python::actor::PyDataActor;
        use nautilus_model::identifiers::ActorId;
        use pyo3::{ffi::c_str, types::PyAnyMethods};

        Python::initialize();

        let mut engine =
            super::PyBacktestEngine(BacktestEngine::new(BacktestEngineConfig::default()).unwrap());

        Python::attach(|py| {
            let config = py
                .eval(
                    c_str!("type('_Cfg', (), {'actor_id': 'A-INSTANCE-001'})()"),
                    None,
                    None,
                )
                .unwrap();
            let instance = py
                .get_type::<PyDataActor>()
                .as_any()
                .call1((config,))
                .unwrap();

            engine.py_add_actor(&instance).unwrap();

            assert!(
                engine
                    .0
                    .kernel()
                    .trader
                    .borrow()
                    .actor_ids()
                    .contains(&ActorId::from("A-INSTANCE-001"))
            );
        });
    }

    #[rstest]
    #[case::string("string", Some("EXEC-CONFIG"))]
    #[case::exec_id("exec_id", Some("EXEC-CONFIG"))]
    #[case::actor_id("actor_id", Some("EXEC-CONFIG"))]
    #[case::fallback("fallback", Some("ACTOR-FALLBACK"))]
    #[case::invalid("invalid", None)]
    fn test_add_exec_algorithm_registers_python_instance(
        #[case] id_type: &str,
        #[case] expected_id: Option<&str>,
    ) {
        Python::initialize();
        let mut engine =
            super::PyBacktestEngine(BacktestEngine::new(BacktestEngineConfig::default()).unwrap());

        Python::attach(|py| {
            let attributes = PyDict::new(py);
            attributes.set_item("actor_id", "ACTOR-FALLBACK").unwrap();
            attributes.set_item("log_events", false).unwrap();
            attributes.set_item("log_commands", true).unwrap();

            let id = match id_type {
                "string" => Some("EXEC-CONFIG".into_py_any(py).unwrap()),
                "exec_id" => Some(
                    ExecAlgorithmId::from("EXEC-CONFIG")
                        .into_py_any(py)
                        .unwrap(),
                ),
                "actor_id" => Some(ActorId::from("EXEC-CONFIG").into_py_any(py).unwrap()),
                "invalid" => Some(42.into_py_any(py).unwrap()),
                "fallback" => None,
                _ => unreachable!(),
            };

            if let Some(id) = id {
                attributes.set_item("exec_algorithm_id", id).unwrap();
            }

            let config = py
                .import("types")
                .unwrap()
                .getattr("SimpleNamespace")
                .unwrap()
                .call((), Some(&attributes))
                .unwrap();
            let instance = py.get_type::<PyDataActor>().call0().unwrap();
            {
                let mut actor = instance.extract::<PyRefMut<'_, PyDataActor>>().unwrap();
                actor.set_config(Some(config.unbind())).unwrap();
                actor.set_log_events(true).unwrap();
                actor.set_log_commands(false).unwrap();
            }

            let result = engine.py_add_exec_algorithm(&instance);
            if let Some(expected_id) = expected_id {
                result.unwrap();
                let actor =
                    try_get_actor_unchecked::<PyDataActorInner>(&expected_id.into()).unwrap();
                let config = DataActor::config(&*actor);
                assert_eq!(
                    engine.0.kernel().trader.borrow().exec_algorithm_ids(),
                    vec![ExecAlgorithmId::from(expected_id)]
                );
                assert_eq!((config.log_events, config.log_commands), (false, true));
            } else {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    "RuntimeError: Invalid `exec_algorithm_id`/`actor_id` type"
                );
                assert_eq!(
                    engine.0.kernel().trader.borrow().exec_algorithm_ids(),
                    Vec::new()
                );
            }
        });
    }

    #[rstest]
    fn test_add_exec_algorithm_retains_py_execution_algorithm_wrapper() {
        use nautilus_common::python::wrappers::get_python_wrapper;
        use nautilus_model::identifiers::{ComponentId, ExecAlgorithmId};
        use nautilus_trading::python::algorithm::PyExecutionAlgorithm;
        use pyo3::{ffi::c_str, types::PyAnyMethods};

        Python::initialize();

        let mut engine =
            super::PyBacktestEngine(BacktestEngine::new(BacktestEngineConfig::default()).unwrap());

        Python::attach(|py| {
            let config = py
                .eval(
                    c_str!("type('_Cfg', (), {'exec_algorithm_id': 'EXEC-WRAPPED-001'})()"),
                    None,
                    None,
                )
                .unwrap();
            let instance = py
                .get_type::<PyExecutionAlgorithm>()
                .as_any()
                .call1((config,))
                .unwrap();

            engine.py_add_exec_algorithm(&instance).unwrap();

            assert!(
                engine
                    .0
                    .kernel()
                    .trader
                    .borrow()
                    .exec_algorithm_ids()
                    .contains(&ExecAlgorithmId::from("EXEC-WRAPPED-001"))
            );
            assert!(
                get_python_wrapper(ComponentId::from("EXEC-WRAPPED-001"))
                    .expect("registering must retain the algorithm's Python wrapper")
                    .bind(py)
                    .is(&instance)
            );
        });
    }

    #[rstest]
    fn test_add_exec_algorithm_colliding_with_actor_leaves_the_actor_registered() {
        use nautilus_common::python::{actor::PyDataActor, wrappers::get_python_wrapper};
        use nautilus_model::identifiers::{ActorId, ComponentId};
        use nautilus_trading::python::algorithm::PyExecutionAlgorithm;
        use pyo3::{ffi::c_str, types::PyAnyMethods};

        Python::initialize();

        let mut engine =
            super::PyBacktestEngine(BacktestEngine::new(BacktestEngineConfig::default()).unwrap());

        Python::attach(|py| {
            let actor_config = py
                .eval(
                    c_str!("type('_Cfg', (), {'actor_id': 'COLLIDING-ALGO'})()"),
                    None,
                    None,
                )
                .unwrap();
            let actor = py
                .get_type::<PyDataActor>()
                .as_any()
                .call1((actor_config,))
                .unwrap();

            engine.py_add_actor(&actor).unwrap();

            let algorithm_config = py
                .eval(
                    c_str!("type('_Cfg', (), {'exec_algorithm_id': 'COLLIDING-ALGO'})()"),
                    None,
                    None,
                )
                .unwrap();
            let algorithm = py
                .get_type::<PyExecutionAlgorithm>()
                .as_any()
                .call1((algorithm_config,))
                .unwrap();

            let error = engine
                .py_add_exec_algorithm(&algorithm)
                .expect_err("an algorithm colliding with a live actor must not register");
            assert!(error.to_string().contains("already registered"));

            assert_eq!(
                engine.0.kernel().trader.borrow().actor_ids(),
                vec![ActorId::from("COLLIDING-ALGO")]
            );
            assert!(
                engine
                    .0
                    .kernel()
                    .trader
                    .borrow()
                    .exec_algorithm_ids()
                    .is_empty()
            );
            assert!(
                get_python_wrapper(ComponentId::from("COLLIDING-ALGO"))
                    .expect("the actor must still hold its wrapper")
                    .bind(py)
                    .is(&actor)
            );
        });
    }

    #[rstest]
    fn test_add_strategies_registers_multiple_python_instances() {
        use nautilus_model::identifiers::StrategyId;
        use nautilus_trading::python::strategy::PyStrategy;
        use pyo3::{ffi::c_str, types::PyAnyMethods};

        Python::initialize();

        let mut engine =
            super::PyBacktestEngine(BacktestEngine::new(BacktestEngineConfig::default()).unwrap());

        Python::attach(|py| {
            let strategy_type = py.get_type::<PyStrategy>();
            let first_config = py
                .eval(
                    c_str!("type('_Cfg', (), {'strategy_id': 'S-MULTI-001'})()"),
                    None,
                    None,
                )
                .unwrap();
            let second_config = py
                .eval(
                    c_str!("type('_Cfg', (), {'strategy_id': 'S-MULTI-002'})()"),
                    None,
                    None,
                )
                .unwrap();
            let instances = vec![
                strategy_type
                    .as_any()
                    .call1((first_config,))
                    .unwrap()
                    .unbind(),
                strategy_type
                    .as_any()
                    .call1((second_config,))
                    .unwrap()
                    .unbind(),
            ];

            engine.py_add_strategies(instances).unwrap();

            let trader = engine.0.kernel().trader.borrow();
            let strategy_ids = trader.strategy_ids();
            assert!(strategy_ids.contains(&StrategyId::from("S-MULTI-001")));
            assert!(strategy_ids.contains(&StrategyId::from("S-MULTI-002")));
        });
    }

    #[rstest]
    fn test_add_exec_algorithms_registers_multiple_python_instances() {
        use nautilus_common::python::actor::PyDataActor;
        use nautilus_model::identifiers::ExecAlgorithmId;
        use pyo3::{ffi::c_str, types::PyAnyMethods};

        Python::initialize();

        let mut engine =
            super::PyBacktestEngine(BacktestEngine::new(BacktestEngineConfig::default()).unwrap());

        Python::attach(|py| {
            let algo_type = py.get_type::<PyDataActor>();
            let first_config = py
                .eval(
                    c_str!("type('_Cfg', (), {'exec_algorithm_id': 'EXEC-MULTI-001'})()"),
                    None,
                    None,
                )
                .unwrap();
            let second_config = py
                .eval(
                    c_str!("type('_Cfg', (), {'exec_algorithm_id': 'EXEC-MULTI-002'})()"),
                    None,
                    None,
                )
                .unwrap();
            let instances = vec![
                algo_type.as_any().call1((first_config,)).unwrap().unbind(),
                algo_type.as_any().call1((second_config,)).unwrap().unbind(),
            ];

            engine.py_add_exec_algorithms(instances).unwrap();

            let trader = engine.0.kernel().trader.borrow();
            let exec_algorithm_ids = trader.exec_algorithm_ids();
            assert!(exec_algorithm_ids.contains(&ExecAlgorithmId::from("EXEC-MULTI-001")));
            assert!(exec_algorithm_ids.contains(&ExecAlgorithmId::from("EXEC-MULTI-002")));
        });
    }
}

fn pyobject_to_data(py: Python, obj: &Bound<'_, PyAny>) -> PyResult<Data> {
    if let Ok(delta) = obj.extract::<OrderBookDelta>() {
        return Ok(Data::BookDelta(delta));
    }

    if let Ok(deltas) = obj.extract::<OrderBookDeltas>() {
        return Ok(Data::BookDeltas(Box::new(deltas)));
    }

    if let Ok(quote) = obj.extract::<QuoteTick>() {
        return Ok(Data::Quote(quote));
    }

    if let Ok(trade) = obj.extract::<TradeTick>() {
        return Ok(Data::Trade(trade));
    }

    if let Ok(bar) = obj.extract::<Bar>() {
        return Ok(Data::Bar(bar));
    }

    if let Ok(depth) = obj.extract::<OrderBookDepth>() {
        return Ok(Data::BookDepth(Box::new(depth)));
    }

    if let Ok(mark) = obj.extract::<MarkPriceUpdate>() {
        return Ok(Data::MarkPrice(mark));
    }

    if let Ok(index) = obj.extract::<IndexPriceUpdate>() {
        return Ok(Data::IndexPrice(index));
    }

    if let Ok(funding_rate) = obj.extract::<FundingRateUpdate>() {
        return Ok(Data::FundingRate(funding_rate));
    }

    if let Ok(greeks) = obj.extract::<OptionGreeks>() {
        return Ok(Data::OptionGreeks(greeks));
    }

    if let Ok(status) = obj.extract::<InstrumentStatus>() {
        return Ok(Data::InstrumentStatus(status));
    }

    if let Ok(close) = obj.extract::<InstrumentClose>() {
        return Ok(Data::InstrumentClose(close));
    }

    if let Ok(custom) = obj.extract::<CustomData>() {
        return Ok(Data::Custom(custom));
    }

    #[cfg(feature = "defi")]
    if let Ok(defi) = obj.extract::<DefiData>() {
        return Ok(Data::Defi(Box::new(defi)));
    }

    if let Ok(instrument) = pyobject_to_instrument_any(py, obj.clone().unbind()) {
        return Ok(Data::Instrument(Box::new(instrument)));
    }

    let type_name = obj.get_type().name()?;
    Err(to_pytype_err(format!("Cannot convert {type_name} to Data")))
}

#[cfg(test)]
mod model_tests {
    use nautilus_execution::{
        matching_engine::config::OrderPriorityResetPolicy,
        models::fee::{FeeModelAny, MakerTakerFeeModel},
        python::{fee::PyFeeModel, fill::PyFillModel},
    };
    use nautilus_model::{
        accounts::AccountAny,
        data::{
            Bar, BarType, Data,
            stubs::{quote_audusd, stub_custom_data},
        },
        enums::{AccountType, BookType, OmsType, OptionPremiumStyle, OtoTriggerMode},
        identifiers::{InstrumentId, Venue},
        instruments::{
            InstrumentAny,
            stubs::{audusd_sim, crypto_perpetual_ethusdt},
        },
        types::{Currency, Money, Price, Quantity},
    };
    use pyo3::{
        Bound, IntoPyObjectExt, Python,
        exceptions::PyRuntimeError,
        ffi::c_str,
        types::{PyAnyMethods, PyDict, PyDictMethods},
    };
    use rstest::rstest;

    use crate::{
        config::{BacktestEngineConfig, SimulatedVenueConfig},
        engine::BacktestEngine,
    };

    fn scheduled_signals(
        py: Python<'_>,
        globals: &Bound<'_, PyDict>,
        stock: InstrumentId,
        replay: Option<&crate::modules::dated_mixed::MixedStrategyReplayConfig>,
        batched: bool,
    ) -> tempfile::TempDir {
        use nautilus_model::{
            data::{
                BookOrder, InstrumentClose, InstrumentStatus, NautilusDataType, OrderBookDepth,
                QuoteTick, TradeTick,
            },
            enums::{
                AggressorSide, InstrumentCloseType, MarketStatusAction, OrderSide, RecordFlag,
            },
            identifiers::TradeId,
        };
        use nautilus_persistence::{
            backend::parquet::catalog::ParquetDataCatalog, config::DataCatalogConfig,
        };

        use crate::{config::BacktestDataConfig, modules::dated_mixed::MixedReplayAction};

        let dir = tempfile::tempdir().unwrap();
        let catalog = ParquetDataCatalog::builder()
            .uri(dir.path())
            .build()
            .unwrap();
        let px = Price::from("100.00");
        let size = Quantity::from("1");
        let quotes = [2_u64, 3, 7].map(|t| {
            QuoteTick::new(
                stock,
                px,
                Price::from("101.00"),
                size,
                size,
                t.into(),
                t.into(),
            )
        });
        let trade = TradeTick::new(
            stock,
            px,
            size,
            AggressorSide::Buy,
            TradeId::from("T1"),
            3_u64.into(),
            3_u64.into(),
        );
        let bar_type = BarType::from(format!("{stock}-1-TICK-LAST-EXTERNAL").as_str());
        let bar = Bar::new(bar_type, px, px, px, px, size, 4_u64.into(), 5_u64.into());
        catalog.write_to_parquet(&quotes, None, None, None).unwrap();
        catalog
            .write_to_parquet(&[trade], None, None, None)
            .unwrap();
        catalog.write_to_parquet(&[bar], None, None, None).unwrap();
        let mut depth_feeds = Vec::new();

        if let Some(replay) = replay {
            for rule in &replay.instruments {
                let id = rule.instrument;
                let mut rows = Vec::new();

                for action in &replay.historical.actions {
                    if let MixedReplayAction::MarketDelta(delta) = action
                        && delta.instrument_id == id
                    {
                        let mut row = *delta;
                        if batched {
                            row.flags |= RecordFlag::F_LAST as u8;
                        }
                        rows.push(row);
                    }
                }
                catalog.write_to_parquet(&rows, None, None, None).unwrap();
                depth_feeds.push(
                    BacktestDataConfig::builder()
                        .catalog(DataCatalogConfig::new(
                            dir.path().to_str().unwrap().to_owned(),
                            None,
                            None,
                        ))
                        .data_type(NautilusDataType::OrderBookDelta)
                        .instrument_id(id)
                        .batch_deltas(batched)
                        .build()
                        .unwrap(),
                );
            }
        }
        globals.set_item("depth_feeds", depth_feeds).unwrap();
        globals.set_item("l3", BookType::L3_MBO).unwrap();

        let feed = |kind, id, bars| {
            BacktestDataConfig::builder()
                .catalog(DataCatalogConfig::new(
                    dir.path().to_str().unwrap().to_owned(),
                    None,
                    None,
                ))
                .data_type(kind)
                .maybe_instrument_id(id)
                .maybe_bar_types(bars)
                .build()
                .unwrap()
        };
        // A better ask than the executable L3 offer must reach the strategy
        // without changing fills, commissions or the financial ledger.
        let snapshot = |event: u64| {
            OrderBookDepth::new(
                stock,
                [BookOrder::new(
                    OrderSide::Buy,
                    Price::from("97.00"),
                    size,
                    0,
                )],
                [BookOrder::new(
                    OrderSide::Sell,
                    Price::from("98.00"),
                    size,
                    0,
                )],
                [0],
                [0],
                RecordFlag::F_SNAPSHOT as u8 | RecordFlag::F_LAST as u8,
                0,
                event.into(),
                3_u64.into(),
            )
        };
        let visible = snapshot(2);
        catalog
            .write_to_parquet(std::slice::from_ref(&visible), None, None, None)
            .unwrap();
        globals.set_item("visible", visible).unwrap();
        globals.set_item("l2", BookType::L2_MBP).unwrap();
        globals
            .set_item(
                "snapshot_feed",
                feed(NautilusDataType::OrderBookDepth, Some(stock), None),
            )
            .unwrap();

        for (name, event) in [("early_snapshot", 4), ("undated_snapshot", 0)] {
            let path = dir.path().join(name);
            std::fs::create_dir(&path).unwrap();
            ParquetDataCatalog::builder()
                .uri(path.as_path())
                .build()
                .unwrap()
                .write_to_parquet(&[snapshot(event)], None, None, None)
                .unwrap();
            globals
                .set_item(
                    name,
                    BacktestDataConfig::builder()
                        .catalog(DataCatalogConfig::new(
                            path.to_str().unwrap().to_owned(),
                            None,
                            None,
                        ))
                        .data_type(NautilusDataType::OrderBookDepth)
                        .instrument_id(stock)
                        .build()
                        .unwrap(),
                )
                .unwrap();
        }
        let status = |action, at: u64| {
            InstrumentStatus::new(
                stock,
                action,
                at.into(),
                at.into(),
                None,
                None,
                Some(action == MarketStatusAction::Trading),
                None,
                None,
            )
        };
        catalog
            .write_to_parquet(
                &[
                    status(MarketStatusAction::Pause, 3),
                    status(MarketStatusAction::Trading, 5),
                ],
                None,
                None,
                None,
            )
            .unwrap();
        globals
            .set_item(
                "status_feed",
                feed(NautilusDataType::InstrumentStatus, Some(stock), None),
            )
            .unwrap();
        globals.set_item("signal_bar", bar_type).unwrap();
        globals
            .set_item(
                "signals",
                vec![
                    feed(NautilusDataType::QuoteTick, Some(stock), None)
                        .into_py_any(py)
                        .unwrap(),
                    feed(NautilusDataType::TradeTick, Some(stock), None)
                        .into_py_any(py)
                        .unwrap(),
                    feed(
                        NautilusDataType::Bar,
                        None,
                        Some(vec![bar_type.to_string()]),
                    )
                    .into_py_any(py)
                    .unwrap(),
                ],
            )
            .unwrap();
        globals
            .set_item(
                "depth",
                feed(NautilusDataType::OrderBookDelta, Some(stock), None),
            )
            .unwrap();
        globals
            .set_item(
                "outside",
                feed(NautilusDataType::QuoteTick, Some("OTHER.MOEX".into()), None),
            )
            .unwrap();
        globals
            .set_item(
                "internal_bar",
                feed(
                    NautilusDataType::Bar,
                    None,
                    Some(vec!["STOCK.MOEX-1-TICK-LAST-INTERNAL".into()]),
                ),
            )
            .unwrap();
        let other = if replay.is_some() {
            InstrumentId::from("BOND.MOEX")
        } else {
            stock
        };
        let close = InstrumentClose::new(
            other,
            px,
            InstrumentCloseType::EndOfSession,
            3.into(),
            6.into(),
        );
        catalog
            .write_to_parquet(&[close], None, None, None)
            .unwrap();
        globals.set_item("session_close", close).unwrap();
        globals
            .set_item(
                "close_feed",
                feed(NautilusDataType::InstrumentClose, Some(other), None),
            )
            .unwrap();

        for (name, close_type, event) in [
            ("early_close", InstrumentCloseType::EndOfSession, 7_u64),
            ("undated_close", InstrumentCloseType::EndOfSession, 0),
            ("settlement_feed", InstrumentCloseType::Settlement, 3),
            ("expiry_feed", InstrumentCloseType::ContractExpired, 3),
        ] {
            let path = dir.path().join(name);
            std::fs::create_dir(&path).unwrap();
            let invalid = InstrumentClose::new(other, px, close_type, event.into(), 6_u64.into());
            ParquetDataCatalog::builder()
                .uri(path.as_path())
                .build()
                .unwrap()
                .write_to_parquet(&[invalid], None, None, None)
                .unwrap();
            let config = BacktestDataConfig::builder()
                .catalog(DataCatalogConfig::new(
                    path.to_str().unwrap().to_owned(),
                    None,
                    None,
                ))
                .data_type(NautilusDataType::InstrumentClose)
                .instrument_id(other)
                .build()
                .unwrap();
            globals.set_item(name, config).unwrap();
        }

        if replay.is_none() {
            return dir;
        }
        let premature = QuoteTick::new(other, px, px, size, size, 4_u64.into(), 2_u64.into());
        catalog
            .write_to_parquet(&[premature], None, None, None)
            .unwrap();
        globals
            .set_item(
                "premature",
                feed(NautilusDataType::QuoteTick, Some(other), None),
            )
            .unwrap();
        globals
            .set_item(
                "empty_feed",
                feed(NautilusDataType::QuoteTick, Some("OPT.MOEX".into()), None),
            )
            .unwrap();
        dir
    }

    #[rstest]
    #[case::domestic(
        false,
        false,
        "100000000000",
        "105000000000",
        "1121000000000",
        "121000000000"
    )]
    #[case::foreign(
        true,
        false,
        "125000000000",
        "130000000000",
        "1146000000000",
        "146000000000"
    )]
    #[case::overlapping_fx(
        true,
        true,
        "125000000000",
        "130000000000",
        "1146000000000",
        "146000000000"
    )]
    fn moex_mixed_python_strategy_four_asset_classes(
        #[case] foreign: bool,
        #[case] overlapping: bool,
        #[case] clean: &str,
        #[case] dirty: &str,
        #[case] equity_nanos: &str,
        #[case] pnl: &str,
        #[values(false, true)] day: bool,
    ) {
        use nautilus_model::{
            data::{OrderBookDelta, order::BookOrder},
            enums::{AssetClass, BookAction, OptionKind, OrderSide, TimeInForce, TradingState},
            financial::{
                DatedTerms, ExactMoney, FuturesClearingMark, FuturesClearingSession, MarginRates,
                MoneyTerms, PublishedBondQuote, QuoteConvention, TermsBook, VariationFormula,
            },
            identifiers::{AccountId, InstrumentId, PositionId, StrategyId, Symbol},
            instruments::{Bond, Equity, FuturesContract, OptionContract},
        };
        use nautilus_portfolio::{
            bond::BondMark,
            futures::FuturesMark,
            mixed::{MixedAccountSnapshot, MixedMark},
        };
        use nautilus_risk::engine::config::RiskEngineConfig;
        use nautilus_trading::python::strategy::PyStrategy;
        use rust_decimal::Decimal;

        use crate::modules::dated_mixed::{
            HistoricalMixedReplayConfig, MixedAutoMatchPolicy, MixedBondSettlementEvidence,
            MixedReplayAction, MixedSample, MixedStrategyInstrument,
            MixedStrategyInstrumentTreatment, MixedStrategyReplayConfig,
        };

        Python::initialize();
        let mut engine =
            super::PyBacktestEngine(BacktestEngine::new(BacktestEngineConfig::default()).unwrap());
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let stock = InstrumentId::from("STOCK.MOEX");
        let bond_id = InstrumentId::from("BOND.MOEX");
        let future = InstrumentId::from("FUT.MOEX");
        let option = InstrumentId::from("OPT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let term = |id: &str, instrument, quotation, margin| DatedTerms {
            id: id.into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation,
                margin,
            },
        };
        let bond_quote = |rate| QuoteConvention::CleanPercent {
            nominal: if foreign {
                Decimal::ONE
            } else {
                Decimal::from(100)
            },
            nominal_currency: if foreign { Currency::USD() } else { currency },
            nominal_fx: foreign.then_some(Decimal::from(rate)),
        };
        let mut bond_terms = term("bond", bond_id, bond_quote(100_u32), MarginRates::default());
        let mark_terms = if foreign {
            bond_terms.effective_to = Some(if overlapping { 11_u64 } else { 9_u64 }.into());
            "bond-fixing"
        } else {
            "bond"
        };
        let mut terms = vec![
            term(
                "stock",
                stock,
                QuoteConvention::CurrencyPerUnit,
                MarginRates::default(),
            ),
            bond_terms,
            term(
                "future",
                future,
                QuoteConvention::Points {
                    tick_value: Decimal::TEN,
                },
                MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            ),
            term(
                "option",
                option,
                QuoteConvention::CurrencyPerUnit,
                MarginRates::default(),
            ),
        ];

        if foreign {
            terms.push(DatedTerms {
                effective_from: 9_u64.into(),
                effective_to: Some(12_u64.into()),
                available_at: 9_u64.into(),
                source_sha256: "f".repeat(64),
                supersedes: overlapping.then(|| "bond".to_owned()),
                ..term(
                    mark_terms,
                    bond_id,
                    bond_quote(125_u32),
                    MarginRates::default(),
                )
            });
        }
        let book = TermsBook::new(terms.clone()).unwrap();
        let equity = Equity::builder()
            .instrument_id(stock)
            .raw_symbol(Symbol::from("STOCK"))
            .currency(currency)
            .price_precision(0)
            .price_increment(Price::from("1"))
            .lot_size(Quantity::from(1))
            .ts_event(1_u64.into())
            .ts_init(1_u64.into())
            .build()
            .unwrap();
        let bond = Bond::new(
            bond_id,
            Symbol::from("BOND"),
            1_u64.into(),
            100_u64.into(),
            1_u64.into(),
            1_u64.into(),
            0,
            &book,
        )
        .unwrap();
        let contract = FuturesContract::builder()
            .instrument_id(future)
            .raw_symbol(Symbol::from("FUT"))
            .asset_class(AssetClass::Index)
            .underlying(ustr::Ustr::from("INDEX"))
            .activation_ns(1_u64.into())
            .expiration_ns(100_u64.into())
            .currency(currency)
            .price_precision(0)
            .price_increment(Price::from("1"))
            .multiplier(Quantity::from(1))
            .lot_size(Quantity::from(1))
            .ts_event(1_u64.into())
            .ts_init(1_u64.into())
            .build()
            .unwrap();
        let option_contract = OptionContract::builder()
            .instrument_id(option)
            .raw_symbol(Symbol::from("OPT"))
            .asset_class(AssetClass::Index)
            .underlying(ustr::Ustr::from("INDEX"))
            .option_kind(OptionKind::Call)
            .strike_price(Price::from("100"))
            .strike_currency(currency)
            .quote_currency(currency)
            .settlement_currency(currency)
            .premium_style(OptionPremiumStyle::Upfront)
            .activation_ns(1_u64.into())
            .expiration_ns(100_u64.into())
            .price_precision(0)
            .price_increment(Price::from("1"))
            .multiplier(Quantity::from(1))
            .lot_size(Quantity::from(1))
            .ts_event(1_u64.into())
            .ts_init(1_u64.into())
            .build()
            .unwrap();
        let instruments = [stock, bond_id, future, option];
        let mut actions = instruments
            .iter()
            .map(|instrument| {
                MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                    instrument: *instrument,
                    at: 2_u64.into(),
                    fee_per_unit: money(1),
                    source_sha256: "b".repeat(64),
                    max_age_ns: 1,
                })
            })
            .collect::<Vec<_>>();

        if day {
            for instrument in instruments {
                for (open, close) in [(2_u64, 7_u64), (8, 10)] {
                    actions.push(MixedReplayAction::DaySession {
                        instrument,
                        opens_at: open.into(),
                        closes_at: close.into(),
                        available_at: 1_u64.into(),
                        source_sha256: "c".repeat(64),
                    });
                }
            }
        }

        for at in [3_u64, 4] {
            actions.push(MixedReplayAction::BondSettlementEvidence(
                MixedBondSettlementEvidence {
                    instrument: bond_id,
                    terms_id: "bond".into(),
                    trade_at: at.into(),
                    settlement_at: 8_u64.into(),
                    available_at: at.into(),
                    accrual_source_sha256: "c".repeat(64),
                    accrued_per_bond: Decimal::from(5),
                },
            ));
        }

        for (instrument, price) in [
            (stock, "100"),
            (bond_id, "90"),
            (future, "100"),
            (option, "20"),
        ] {
            actions.push(MixedReplayAction::MarketDelta(OrderBookDelta::new(
                instrument,
                BookAction::Add,
                BookOrder::new(OrderSide::Sell, Price::from(price), Quantity::from(1), 1),
                0,
                1,
                4_u64.into(),
                4_u64.into(),
            )));
        }
        let exit_index = actions.len();
        actions.push(MixedReplayAction::BondSettlementEvidence(
            MixedBondSettlementEvidence {
                instrument: bond_id,
                terms_id: mark_terms.into(),
                trade_at: 9_u64.into(),
                settlement_at: 10_u64.into(),
                available_at: 9_u64.into(),
                accrual_source_sha256: "e".repeat(64),
                accrued_per_bond: Decimal::from(5),
            },
        ));

        for (instrument, price) in [
            (stock, "110"),
            (bond_id, "100"),
            (future, "110"),
            (option, "25"),
        ] {
            actions.push(MixedReplayAction::MarketDelta(OrderBookDelta::new(
                instrument,
                BookAction::Add,
                BookOrder::new(OrderSide::Buy, Price::from(price), Quantity::from(1), 2),
                0,
                2,
                9_u64.into(),
                9_u64.into(),
            )));
        }
        let mark = |instrument, id: &str, price: i64| {
            MixedMark::Other(FuturesMark {
                instrument,
                terms_id: id.into(),
                source_sha256: "d".repeat(64),
                observed_at: 10_u64.into(),
                available_at: 10_u64.into(),
                price: Decimal::from(price),
                formula,
            })
        };
        let config = MixedStrategyReplayConfig {
            schema: "nautilus-mixed-strategy-replay/v1".into(),
            strategy_id: StrategyId::from("PY-MIX-001"),
            client_id: None,
            instruments: vec![
                MixedStrategyInstrument {
                    instrument: stock,
                    treatment: MixedStrategyInstrumentTreatment::Stock,
                },
                MixedStrategyInstrument {
                    instrument: bond_id,
                    treatment: MixedStrategyInstrumentTreatment::Bond,
                },
                MixedStrategyInstrument {
                    instrument: future,
                    treatment: MixedStrategyInstrumentTreatment::Futures(formula),
                },
                MixedStrategyInstrument {
                    instrument: option,
                    treatment: MixedStrategyInstrumentTreatment::PremiumOption,
                },
            ],
            historical: HistoricalMixedReplayConfig {
                schema: "nautilus-historical-mixed-replay/v1".into(),
                venue,
                dataset: "python-mixed".into(),
                opening_cash_nanos: money(1000).amount_nanos.to_string(),
                terms,
                actions,
                clearing: vec![FuturesClearingSession {
                    id: "day".into(),
                    at: 6_u64.into(),
                    marks: vec![FuturesClearingMark {
                        perpetual: None,
                        instrument: future,
                        terms_id: "future".into(),
                        source_sha256: "a".repeat(64),
                        available_at: 6_u64.into(),
                        price: Decimal::from(110),
                        formula,
                    }],
                }],
                samples: vec![MixedSample {
                    at: 10_u64.into(),
                    marks: vec![
                        mark(stock, "stock", 110),
                        mark(future, "future", 110),
                        mark(option, "option", 25),
                        MixedMark::Bond(BondMark {
                            bond: bond.clone(),
                            quote: PublishedBondQuote {
                                instrument: bond_id,
                                terms_id: mark_terms.into(),
                                trade_at: 10_u64.into(),
                                settlement_at: 10_u64.into(),
                                available_at: 10_u64.into(),
                                accrual_source_sha256: "e".repeat(64),
                                clean_percent: Decimal::from(100),
                                accrued_per_bond: Decimal::from(5),
                            },
                        }),
                    ],
                }],
                max_mark_age_ns: 0,
            },
        };

        Python::attach(|py| {
            let config_json = serde_json::to_string(&config).unwrap();
            let definitions = vec![
                equity.clone().into_py_any(py).unwrap(),
                bond.clone().into_py_any(py).unwrap(),
                contract.clone().into_py_any(py).unwrap(),
                option_contract.clone().into_py_any(py).unwrap(),
            ];
            engine
                .py_add_mixed_strategy_replay_json(py, &config_json, definitions)
                .unwrap();
            engine.py_request_mixed_strategy_checkpoint(4).unwrap();
            let globals = PyDict::new(py);
            globals
                .set_item("Strategy", py.get_type::<PyStrategy>())
                .unwrap();
            globals
                .set_item("instruments", instruments.to_vec())
                .unwrap();
            globals
                .set_item(
                    "positions",
                    (0..4)
                        .map(|i| {
                            if day {
                                nautilus_common::cache::netting_position_id(
                                    instruments[i],
                                    config.strategy_id,
                                )
                            } else {
                                PositionId::from(format!("MIX-P-{i}").as_str())
                            }
                        })
                        .collect::<Vec<_>>(),
                )
                .unwrap();
            globals
                .set_item(
                    "prices",
                    vec![
                        Price::from("100"),
                        Price::from("100"),
                        Price::from("100"),
                        Price::from("20"),
                    ],
                )
                .unwrap();
            globals.set_item("buy", OrderSide::Buy).unwrap();
            globals
                .set_item(
                    "tif",
                    if day {
                        TimeInForce::Day
                    } else {
                        TimeInForce::Gtd
                    },
                )
                .unwrap();
            globals.set_item("day", day).unwrap();
            globals.set_item("quantity", Quantity::from(1)).unwrap();
            globals
                .set_item("mixed_account", AccountId::from("MOEX-001"))
                .unwrap();
            globals
                .set_item("other_account", AccountId::from("OTHER-001"))
                .unwrap();
            globals.set_item("reporting_currency", currency).unwrap();
            globals.set_item("mixed_venue", venue).unwrap();
            globals
                .set_item("bond_gain", if foreign { 35 } else { 10 })
                .unwrap();
            globals.set_item("expected_equity", equity_nanos).unwrap();
            globals.set_item("expected_pnl", pnl).unwrap();
            py.run(
                c_str!(
                    r#"
def check_bond_cycles(strategy, expected_position):
    from decimal import Decimal
    cycles = strategy.portfolio.closable_bond_positions(instruments[1], mixed_account, strategy.strategy_id)
    assert cycles == [(expected_position, Decimal(1))], cycles
    rows = strategy.portfolio.dated_positions(strategy.strategy_id)
    assert len(rows) == 4 and {row[1] for row in rows} == set(instruments)
    assert all(account == mixed_account and isinstance(units, Decimal) and units == 1
               for account, _, _, units in rows)
    assert (mixed_account, instruments[1], expected_position, Decimal(1)) in rows
    assert isinstance(cycles[0][1], Decimal)
    assert strategy.portfolio.closable_bond_positions(instruments[1], other_account, strategy.strategy_id) is None

def check_quantities(strategy):
    assert strategy.opening_times == [1]
    if getattr(strategy, "restored", False):
        assert strategy.opening_quantities == [1] * 4
    else:
        assert strategy.opening_quantities == [0] * 4
        assert strategy.fill_quantities == [1] * 4
        assert strategy.fill_pnls == [None] * 4

def check_mixed_portfolio(portfolio):
    assert not portfolio.is_completely_net_flat()
    assert not portfolio.is_completely_net_flat(mixed_account)
    assert portfolio.is_completely_net_flat(other_account)
    for instrument in instruments:
        assert portfolio.net_position(instrument) == 1
        assert portfolio.net_position(instrument, mixed_account) == 1
        assert portfolio.is_net_long(instrument, mixed_account)
        assert not portfolio.is_net_short(instrument)
        assert portfolio.is_net_flat(instrument, other_account)
    for instrument, realized, unrealized in zip(instruments, [-1, -1, 99, -1], [10, bond_gain, 0, 5]):
        assert portfolio.realized_pnl(instrument, mixed_account).as_decimal() == realized
        assert portfolio.unrealized_pnl(instrument).as_decimal() == unrealized
        assert portfolio.total_pnl(instrument).as_decimal() == realized + unrealized
    assert portfolio.unrealized_pnl(instruments[1], price=prices[1]) is None
    assert portfolio.realized_pnls()[reporting_currency].as_decimal() == 96
    assert portfolio.unrealized_pnls(account_id=mixed_account)[reporting_currency].as_decimal() == 15 + bond_gain
    assert portfolio.total_pnls()[reporting_currency].as_decimal() * 10**9 == int(expected_pnl)
    marks = [110, 95 + bond_gain, 1100, 25]
    assert [portfolio.net_exposure(i).as_decimal() for i in instruments] == marks
    assert portfolio.net_exposures()[reporting_currency].as_decimal() == sum(marks)
    assert portfolio.mark_values()[reporting_currency].as_decimal() == sum(marks)
    clean_value, accrued = portfolio.bond_mark_values(mixed_account)
    assert clean_value.currency == accrued.currency == reporting_currency
    assert clean_value.as_decimal() == marks[1] - 5
    assert accrued.as_decimal() == 5
    assert portfolio.bond_mark_values(other_account) is None
    assert portfolio.bond_mark_values(mixed_account, instrument_id=instruments[1]) == (clean_value, accrued)
    assert portfolio.bond_mark_values(mixed_account, instruments[0]) is None
    assert portfolio.bond_mark_values(other_account, instruments[1]) is None
    equity = portfolio.equity(venue=mixed_venue)
    assert equity == portfolio.equity(account_id=mixed_account)
    assert equity[reporting_currency].as_decimal() * 10**9 == int(expected_equity)
    samples = portfolio.snapshots(mixed_account)
    assert [sample.ts_event for sample in samples] == [1, 10]
    assert samples[0].is_registration and not samples[1].is_registration
    assert samples[1].balances[0].total.as_decimal() == 881
    assert samples[1].total_equity[0].as_decimal() * 10**9 == int(expected_equity)
    assert portfolio.statistics().pnls["RUB"]["PnL (total)"] == int(expected_pnl) / 10**9

def duration(deadline):
    return {"time_in_force": tif} if day else {"time_in_force": tif, "expire_time": deadline}

class MixedStrategy(Strategy):
    def on_start(self):
        self.opening_times = [s.ts_event for s in self.portfolio.snapshots(mixed_account)]
        self.opening_quantities = [self.portfolio.net_position(i) for i in instruments]
        if not getattr(self, "restored", False):
            self.fills = []
            self.fill_quantities = []
            self.fill_pnls = []
            self.accepted = []
            self.clock.set_time_alert_ns("submit", 3)

    def on_save(self):
        import json
        return {"history": json.dumps([self.accepted, self.fills]).encode()}

    def on_load(self, state):
        import json
        self.accepted, self.fills = json.loads(state["history"])
        self.restored = True

    def on_time_event(self, event):
        self.place_orders()

    def place_orders(self):
        for instrument, position, price in zip(instruments, positions, prices):
            order = self.order_factory.limit(instrument, buy, quantity, price,
                **duration(7))
            self.submit_order(order, position_id=position)

    def on_order_accepted(self, event):
        self.accepted.append(str(event.instrument_id))

    def on_order_filled(self, event):
        self.fill_quantities.append(self.portfolio.net_position(event.instrument_id, mixed_account))
        self.fill_pnls.append(self.portfolio.total_pnl(event.instrument_id))
        self.fills.append(str(event.trade_id))

strategy = MixedStrategy(type("Cfg", (), {"strategy_id": "PY-MIX-001"})())
"#
                ),
                Some(&globals),
                None,
            )
            .unwrap();
            let strategy = globals.get_item("strategy").unwrap().unwrap();
            engine.py_add_strategy(&strategy).unwrap();
            engine.py_run(Some(1), Some(10), None, false).unwrap();
            py.run(
                c_str!("check_quantities(strategy)\ncheck_bond_cycles(strategy, positions[1])\ncheck_mixed_portfolio(strategy.portfolio)"),
                Some(&globals),
                None,
            )
            .unwrap();
            let accepted: Vec<String> = strategy.getattr("accepted").unwrap().extract().unwrap();
            let fills: Vec<String> = strategy.getattr("fills").unwrap().extract().unwrap();
            assert_eq!(accepted.len(), 4);
            assert_eq!(fills.len(), 4);
            assert_eq!(
                fills
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len(),
                4
            );
            assert!(
                fills
                    .iter()
                    .all(|id| id.starts_with("sim-") && id.len() <= 36)
            );
            let wire: serde_json::Value =
                serde_json::from_str(&engine.py_mixed_run_reports_json().unwrap()).unwrap();
            let report = &wire["accounts"][0];
            assert_eq!(report["complete"], true);
            assert_eq!(report["revision"], "7");
            let final_sample = &report["samples"][1];
            assert_eq!(final_sample["cash_nanos"], "881000000000");
            assert_eq!(final_sample["equity_nanos"], equity_nanos);
            assert_eq!(final_sample["required_collateral_nanos"], "150000000000");
            assert_eq!(final_sample["settled_bond_value_nanos"], dirty);
            assert_eq!(final_sample["settled_bond_clean_nanos"], clean);
            assert_eq!(final_sample["settled_bond_accrued_nanos"], "5000000000");
            assert_eq!(
                final_sample["instrument_values"]["FUT.MOEX"]["signed_notional_nanos"],
                "1100000000000"
            );
            assert_eq!(
                final_sample["instrument_values"]["FUT.MOEX"]["realized_nanos"],
                "99000000000"
            );
            let issue = &final_sample["instrument_values"]["BOND.MOEX"];
            assert_eq!(issue["settled_bond_clean_nanos"], clean);
            assert_eq!(issue["settled_bond_accrued_nanos"], "5000000000");
            assert_eq!(issue["pending_bond_clean_nanos"], "0");
            assert_eq!(issue["pending_bond_accrued_nanos"], "0");
            assert!(
                final_sample["instrument_values"]["FUT.MOEX"]
                    .get("settled_bond_clean_nanos")
                    .is_none()
            );
            let mut sample = engine.0.mixed_run_reports().remove(0).samples.remove(1);
            let mut legacy = serde_json::to_value(&sample).unwrap();
            legacy.as_object_mut().unwrap().remove("bond_values");
            legacy.as_object_mut().unwrap().remove("instrument_values");
            let restored: MixedAccountSnapshot = serde_json::from_value(legacy).unwrap();
            assert!(restored.bond_values.is_none());
            assert!(restored.instrument_values.is_none());
            assert!(restored.pnls_reconcile());
            assert!(sample.pnls_reconcile());
            sample
                .instrument_values
                .as_mut()
                .unwrap()
                .get_mut(&future)
                .unwrap()
                .realized_nanos += 1;
            assert!(!sample.pnls_reconcile());
            assert_eq!(restored.equity_nanos, sample.equity_nanos);
            assert!(sample.bond_values_reconcile());
            sample.settled_bond_value_nanos += 1;
            assert!(!sample.bond_values_reconcile());
            assert_eq!(final_sample["premium_option_value_nanos"], "25000000000");
            assert_eq!(report["performance"]["pnl_nanos"], pnl);
            let (checkpoint, digest) = engine.py_take_mixed_strategy_checkpoint(py).unwrap();
            let envelope: serde_json::Value =
                serde_json::from_slice(pyo3::types::PyBytesMethods::as_bytes(&checkpoint)).unwrap();
            let revision = envelope["revision"].as_u64().unwrap();
            assert_eq!(envelope["at"], 4);
            assert!(engine.py_take_mixed_strategy_checkpoint(py).is_none());
            engine.py_reset().unwrap();
            engine.py_run(Some(1), Some(10), None, false).unwrap();
            let repeated: serde_json::Value =
                serde_json::from_str(&engine.py_mixed_run_reports_json().unwrap()).unwrap();
            assert_eq!(repeated, wire);
            assert_eq!(
                strategy
                    .getattr("accepted")
                    .unwrap()
                    .extract::<Vec<String>>()
                    .unwrap(),
                accepted,
            );
            assert_eq!(
                strategy
                    .getattr("fills")
                    .unwrap()
                    .extract::<Vec<String>>()
                    .unwrap(),
                fills,
            );
            engine.py_dispose();
            let mut recovered = super::PyBacktestEngine(
                BacktestEngine::new(BacktestEngineConfig::default()).unwrap(),
            );
            py.run(c_str!("recovered_strategy = MixedStrategy(type('Cfg', (), {'strategy_id': 'PY-MIX-001'})())"),
                Some(&globals), None).unwrap();
            let recovered_strategy = globals.get_item("recovered_strategy").unwrap().unwrap();
            recovered.py_add_strategy(&recovered_strategy).unwrap();
            let definitions = vec![
                equity.into_py_any(py).unwrap(),
                bond.into_py_any(py).unwrap(),
                contract.into_py_any(py).unwrap(),
                option_contract.into_py_any(py).unwrap(),
            ];
            globals.set_item("definitions", &definitions).unwrap();
            recovered
                .py_run_recovered_mixed_strategy_json(
                    py,
                    &config_json,
                    definitions,
                    &checkpoint,
                    &digest,
                    revision,
                    4,
                    10,
                )
                .unwrap();
            let recovered_wire: serde_json::Value =
                serde_json::from_str(&recovered.py_mixed_run_reports_json().unwrap()).unwrap();
            assert_eq!(recovered_wire, wire);
            py.run(
                c_str!("check_quantities(recovered_strategy)\ncheck_bond_cycles(recovered_strategy, positions[1])\ncheck_mixed_portfolio(recovered_strategy.portfolio)"),
                Some(&globals),
                None,
            )
            .unwrap();
            assert_eq!(
                recovered_strategy
                    .getattr("accepted")
                    .unwrap()
                    .extract::<Vec<String>>()
                    .unwrap(),
                accepted
            );
            assert_eq!(
                recovered_strategy
                    .getattr("fills")
                    .unwrap()
                    .extract::<Vec<String>>()
                    .unwrap(),
                fills
            );
            recovered.py_dispose();
            globals.set_item("sell", OrderSide::Sell).unwrap();
            globals.set_item("twice", Quantity::from(2)).unwrap();
            globals
                .set_item("active_state", TradingState::Active)
                .unwrap();
            globals
                .set_item("wrong_position", PositionId::from("MIX-P-WRONG"))
                .unwrap();
            py.run(
                c_str!(
                    r#"
class ExitStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        self.denied = []
        self.fill_quantities = []
        self.fill_pnls = []
        self.clock.set_time_alert_ns("exit", 9)

    def on_order_denied(self, event):
        self.denied.append(str(event.reason))

    def submit_limit(self, index, side, size, cycle, reduce):
        order = self.order_factory.limit(instruments[index], side, size, prices[index],
            reduce_only=reduce, **duration(10))
        self.submit_order(order, position_id=cycle)

    def on_time_event(self, event):
        cycles = self.portfolio.closable_bond_positions(instruments[1], mixed_account, self.strategy_id)
        assert cycles == [(positions[1], 1)]
        self.blocked_market_closes = []
        for instrument in instruments:
            try:
                self.close_all_positions(instrument)
            except RuntimeError as err:
                assert "explicit reduce-only limit orders" in str(err)
                self.blocked_market_closes.append(instrument)
        if native_exit:
            for account, position in [(other_account, positions[0]), (mixed_account, wrong_position)]:
                try:
                    self.close_position_limit(account, position, prices[0], **duration(10))
                except RuntimeError as err:
                    assert "position account mismatch" in str(err) or "unknown position" in str(err)
                else:
                    raise AssertionError("unowned target accepted")
            self.exit_ids = []
            for price, cycle in zip(prices, positions):
                key = self.close_position_limit(mixed_account, cycle, price, **duration(10))
                order = self.cache.order(key)
                assert order.is_reduce_only and order.side == sell and order.quantity == quantity
                assert order.price == price and self.cache.position_id(key) == cycle
                self.exit_ids.append(key)
            return
        self.submit_limit(0, buy, quantity, positions[0], True)
        self.submit_limit(0, sell, twice, positions[0], True)
        self.submit_limit(0, sell, quantity, wrong_position, True)
        self.submit_limit(0, sell, quantity, positions[0], False)
        for i, cycle in enumerate(positions):
            self.submit_limit(i, sell, quantity, cycle, True)
        self.submit_limit(0, sell, quantity, positions[0], True)
"#
                ),
                Some(&globals),
                None,
            )
            .unwrap();

            for (state, native_exit) in [
                (TradingState::Reducing, false),
                (TradingState::Halted, false),
                (TradingState::Reducing, true),
                (TradingState::Halted, true),
            ] {
                globals.set_item("native_exit", native_exit).unwrap();
                let mut exit = super::PyBacktestEngine(
                    BacktestEngine::new(BacktestEngineConfig::default()).unwrap(),
                );
                exit.py_set_trading_state(state).unwrap();
                assert_eq!(exit.py_trading_state().unwrap(), state);
                py.run(
                    c_str!(
                        "closer = ExitStrategy(type('Cfg', (), {'strategy_id': 'PY-MIX-001'})())"
                    ),
                    Some(&globals),
                    None,
                )
                .unwrap();
                let closer = globals.get_item("closer").unwrap().unwrap();
                exit.py_add_strategy(&closer).unwrap();
                exit.py_run_recovered_mixed_strategy_json(
                    py,
                    &config_json,
                    globals
                        .get_item("definitions")
                        .unwrap()
                        .unwrap()
                        .extract()
                        .unwrap(),
                    &checkpoint,
                    &digest,
                    revision,
                    4,
                    10,
                )
                .unwrap();
                assert_eq!(exit.py_trading_state().unwrap(), state);
                let denied: Vec<String> = closer.getattr("denied").unwrap().extract().unwrap();
                let count = if state == TradingState::Reducing {
                    4
                } else {
                    0
                };
                let attempts = if native_exit {
                    assert_eq!(closer.getattr("exit_ids").unwrap().len().unwrap(), 4);
                    4
                } else {
                    9
                };
                assert_eq!(denied.len(), attempts - count, "{denied:?}");
                assert_eq!(
                    closer
                        .getattr("blocked_market_closes")
                        .unwrap()
                        .len()
                        .unwrap(),
                    4
                );
                assert_eq!(closer.getattr("fills").unwrap().len().unwrap(), 4 + count);
                assert_eq!(
                    closer.getattr("accepted").unwrap().len().unwrap(),
                    4 + count
                );

                if count > 0 {
                    py.run(
                        c_str!(r#"
assert closer.fill_quantities == [0] * 4
assert closer.portfolio.is_completely_net_flat()
assert closer.portfolio.dated_positions(closer.strategy_id) == []
assert not closer.portfolio.net_exposures()
cash_out = closer.portfolio.equity(account_id=mixed_account)[reporting_currency]
assert cash_out.as_decimal() * 10**9 == int(expected_equity) - 4 * 10**9
assert closer.portfolio.total_pnls()[reporting_currency].as_decimal() == cash_out.as_decimal() - 1000
"#),
                        Some(&globals),
                        None,
                    ).unwrap();
                } else {
                    py.run(
                        c_str!("check_mixed_portfolio(closer.portfolio)"),
                        Some(&globals),
                        None,
                    )
                    .unwrap();
                }
                exit.py_dispose();
            }
            globals
                .set_item("BacktestNode", py.get_type::<crate::node::BacktestNode>())
                .unwrap();
            globals
                .set_item(
                    "BacktestRunConfig",
                    py.get_type::<crate::config::BacktestRunConfig>(),
                )
                .unwrap();
            let _signal_dir = scheduled_signals(py, &globals, stock, Some(&config), day);
            let mut short = config.clone();

            for action in &mut short.historical.actions {
                if let MixedReplayAction::MarketDelta(delta) = action
                    && delta.instrument_id == future
                {
                    delta.order.side = Some(if delta.sequence == 1 {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    });
                }
            }
            globals
                .set_item("short_json", serde_json::to_string(&short).unwrap())
                .unwrap();
            globals.set_item("close_limit", Price::from("110")).unwrap();
            globals
                .set_item("reducing", TradingState::Reducing)
                .unwrap();
            let mut working = config.clone();
            working.historical.actions.truncate(exit_index);
            working
                .historical
                .actions
                .push(MixedReplayAction::MarketDelta(OrderBookDelta::new(
                    stock,
                    BookAction::Add,
                    BookOrder::new(OrderSide::Sell, Price::from("99"), Quantity::from(1), 2),
                    0,
                    2,
                    5_u64.into(),
                    5_u64.into(),
                )));
            globals
                .set_item("working_json", serde_json::to_string(&working).unwrap())
                .unwrap();
            globals
                .set_item(
                    "BacktestEngineConfig",
                    py.get_type::<BacktestEngineConfig>(),
                )
                .unwrap();
            globals
                .set_item("RiskEngineConfig", py.get_type::<RiskEngineConfig>())
                .unwrap();
            globals
                .set_item("new_cycle", PositionId::from("MIX-P-NEW"))
                .unwrap();
            globals
                .set_item("resting_price", Price::from("99"))
                .unwrap();
            globals.set_item("lower_price", Price::from("98")).unwrap();
            globals.set_item("two", Quantity::from(2)).unwrap();
            globals.set_item("three", Quantity::from(3)).unwrap();
            let mut partial = working.clone();

            partial
                .historical
                .actions
                .push(MixedReplayAction::BondSettlementEvidence(
                    MixedBondSettlementEvidence {
                        instrument: bond_id,
                        terms_id: "bond".into(),
                        trade_at: 5_u64.into(),
                        settlement_at: 8_u64.into(),
                        available_at: 5_u64.into(),
                        accrual_source_sha256: "d".repeat(64),
                        accrued_per_bond: Decimal::from(6),
                    },
                ));

            for (instrument, price) in [(bond_id, "99"), (future, "99"), (option, "19")] {
                partial
                    .historical
                    .actions
                    .push(MixedReplayAction::MarketDelta(OrderBookDelta::new(
                        instrument,
                        BookAction::Add,
                        BookOrder::new(OrderSide::Sell, Price::from(price), Quantity::from(1), 2),
                        0,
                        2,
                        5_u64.into(),
                        5_u64.into(),
                    )));
            }
            globals
                .set_item("partial_json", serde_json::to_string(&partial).unwrap())
                .unwrap();
            globals.set_item("option_price", Price::from("19")).unwrap();
            globals.set_item("bond_bid", Price::from("88")).unwrap();
            globals.set_item("best_offer", Price::from("90")).unwrap();
            globals.set_item("bond_reprice", Price::from("89")).unwrap();
            globals.set_item("six", Quantity::from(6)).unwrap();
            globals.set_item("config_json", &config_json).unwrap();
            globals.set_item("expected", wire.to_string()).unwrap();
            globals.set_item("expected_fills", fills).unwrap();
            py.run(
                c_str!(
                    r#"
import json

def scheduled_node(name, start, strategy_type=MixedStrategy, data=None, replay_json=config_json, **kwargs):
    config = BacktestRunConfig(
        id=name, venues=[], data=data or [], start=start, end=10, raise_exception=True,
        mixed_strategy=(replay_json, definitions), **kwargs,
    )
    replay, inventory = config.mixed_strategy
    assert json.loads(replay) == json.loads(replay_json)
    assert [inst.id for inst in inventory] == [inst.id for inst in definitions]
    node = BacktestNode([config])
    node.build()
    strategy = strategy_type(type("Cfg", (), {"strategy_id": "PY-MIX-001"})())
    node.add_strategy(name, strategy)
    return node, strategy

def check_scheduled(node, strategy, name):
    result, = node.run()
    assert result.run_config_id == name
    assert json.loads(result.summary["mixed_run_reports_json"]) == json.loads(expected)
    assert strategy.fills == expected_fills
    check_quantities(strategy)
    assert result.stats_pnls["RUB"]["PnL (total)"] == int(expected_pnl) / 10**9

# An opening deposit, a later withdrawal and tax must survive checkpoint
# recovery without changing the strategy or its four instrument PnLs.
def cash_action(event_id, at, amount, reason="Transfer"):
    return {"cash_adjustment": {
        "event_id": event_id, "source_sha256": "a" * 64, "effective_at": at,
        "available_at": 1, "reason": reason,
        "amount": {"currency": "RUB", "amount_nanos": amount},
    }}

funded = json.loads(config_json)
funded["historical"]["actions"].extend([
    cash_action("deposit", 2, 200000000001),
    cash_action("withdrawal", 8, -50000000000),
    cash_action("tax", 9, -2000000000, "Tax"),
])
funded["historical"]["samples"].insert(0, {"at": 2, "marks": []})
funded_resume = None
for name, start in [("funded", 1), ("funded-restored", 8)]:
    options = {"mixed_checkpoint_at": 8} if funded_resume is None else {"mixed_resume": funded_resume}
    node, observed = scheduled_node(name, start, replay_json=json.dumps(funded),
                                    dispose_on_completion=False, **options)
    result, = node.run()
    report = json.loads(result.summary["mixed_run_reports_json"])["accounts"][0]
    assert report["complete"]
    assert len(observed.fills) == 4
    assert [r["net_transfers_nanos"] for r in report["samples"]] == ["0", "200000000001", "150000000001"]
    assert int(report["samples"][-1]["equity_nanos"]) == int(expected_equity) + 148000000001
    assert int(report["performance"]["pnl_nanos"]) == int(expected_pnl) - 2000000000
    assert abs(report["performance"]["total_return"] - (int(expected_pnl) - 2000000000) / 1200000000001) < 1e-12
    portfolio = observed.portfolio
    assert portfolio.snapshots(mixed_account)[-1].balances[0].total.as_decimal() * 10**9 == 1029000000001
    assert portfolio.total_pnls()[reporting_currency].as_decimal() * 10**9 == int(expected_pnl)
    assert result.stats_pnls["RUB"]["PnL (total)"] == int(expected_pnl) / 10**9 - 2
    assert portfolio.statistics().pnls["RUB"]["PnL (total)"] == result.stats_pnls["RUB"]["PnL (total)"]
    if funded_resume is None:
        funded_report = report
        saved, digest = node.take_mixed_strategy_checkpoint(name)
        funded_resume = (saved, digest, json.loads(saved)["revision"])
    else:
        assert report == funded_report
    node.dispose()

# Replay the same strategy with a settled dividend and an explicit tax.
# Resume between detachment and payment to exercise the outstanding claim.
income_config = json.loads(config_json)
income_config["historical"]["actions"].append({"dividend_with_tax": {
    "dividend": {
        "claim_id": "stock-dividend", "instrument": "STOCK.MOEX", "terms_id": "stock",
        "source_sha256": "a" * 64, "available_at": 1, "history_start": 1,
        "record_at": 7, "ex_at": 6, "payment_at": 9, "amount_per_unit": "10.000000001",
        "calendar_id": "explicit", "windows": [{"from": 1, "until": 6, "settled_at": 6}],
    },
    "withholding": {
        "tax": {"currency": "RUB", "amount_nanos": 2000000000},
        "source_sha256": "d" * 64, "available_at": 9,
    },
}})
income_resume = None
for name, start in [("income", 1), ("income-restored", 7)]:
    options = {"mixed_checkpoint_at": 7} if income_resume is None else {"mixed_resume": income_resume}
    node, observed = scheduled_node(name, start, replay_json=json.dumps(income_config),
                                    dispose_on_completion=False, **options)
    result, = node.run()
    assert observed.fills == expected_fills
    portfolio = observed.portfolio
    assert portfolio.realized_pnl(instruments[0], mixed_account).as_decimal() * 10**9 == 7000000001
    assert portfolio.realized_pnls()[reporting_currency].as_decimal() * 10**9 == 104000000001
    assert portfolio.total_pnls()[reporting_currency].as_decimal() * 10**9 == int(expected_pnl) + 8000000001
    sample = portfolio.snapshots(mixed_account)[-1]
    assert sample.balances[0].total.as_decimal() * 10**9 == 889000000001
    assert sample.total_equity[0].as_decimal() * 10**9 == int(expected_equity) + 8000000001
    if income_resume is None:
        saved, digest = node.take_mixed_strategy_checkpoint(name)
        income_resume = (saved, digest, json.loads(saved)["revision"])
    node.dispose()

class RetainedStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        self.times = {}
        self.expired = []
        self.updated = []
        if self.mode == "stale":
            self.clock.cancel_timer("submit")
            self.clock.set_time_alert_ns("submit", 4)
        elif self.mode == "amend":
            self.clock.set_time_alert_ns("amend", 4)

    def on_time_event(self, event):
        if self.mode != "amend":
            return super().on_time_event(event)
        if event.name == "submit":
            bids = [lower_price, bond_bid, lower_price, option_price]
            for instrument, position, price in zip(instruments, positions, bids):
                order = self.order_factory.limit(instrument, buy, quantity, price, **duration(7))
                self.submit_order(order, position_id=position)
            return
        for instrument, price in zip(instruments, prices):
            order, = self.cache.orders_open(instrument_id=instrument)
            self.modify_order(order.client_order_id, price=price)

    def on_order_updated(self, event):
        self.updated.append(event.instrument_id)

    def on_order_filled(self, event):
        self.times[event.instrument_id] = event.ts_event
        super().on_order_filled(event)

    def on_order_expired(self, event):
        self.expired.append((event.instrument_id, event.ts_event))

for mode in ("submit", "stale", "amend"):
    retained = json.loads(config_json)
    offer_time = 3 if mode == "amend" else 2
    for action in retained["historical"]["actions"]:
        delta = action.get("market_delta")
        if delta and delta["ts_init"] == 4:
            delta.update(ts_init=offer_time, ts_event=offer_time)

    RetainedStrategy.mode = mode
    node, observed = scheduled_node("retained", 1, RetainedStrategy, replay_json=json.dumps(retained))
    result, = node.run()
    assert len(observed.accepted) == 4
    if mode == "stale":
        assert not observed.fills
        assert set(observed.expired) == {(instrument, 7) for instrument in instruments}
    else:
        if mode == "amend":
            assert len(observed.updated) == 4 and set(observed.updated) == set(instruments)
        assert observed.times == {instrument: offer_time + 1 for instrument in instruments}, observed.times
        assert len(observed.fills) == 4 and not observed.expired
        assert result.stats_pnls["RUB"]["PnL (total)"] == int(expected_pnl) / 10**9
    node.dispose()

class CatalogStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        if not getattr(self, "restored", False):
            self.clock.cancel_timer("submit")
        self.initial_trade = self.cache.trade(instruments[0])
        self.initial_bar = self.cache.bar(signal_bar)
        self.rows = []
        self.subscribe_quotes(instruments[0])
        self.subscribe_trades(instruments[0])
        self.subscribe_bars(signal_bar)

    def on_quote(self, quote):
        self.rows.append(("quote", quote.ts_init))
        if quote.ts_init == 3:
            self.place_orders()

    def on_trade(self, trade):
        self.rows.append(("trade", trade.ts_init))

    def on_bar(self, bar):
        self.rows.append(("bar", bar.ts_init))

class DepthStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        self.observed_depth = []
        self.subscribe_book_deltas([instruments[index] for index in indexes], l3)

    def on_book_deltas(self, deltas):
        self.observed_depth.extend(
            (str(delta.instrument_id), delta.sequence, delta.ts_init) for delta in deltas.deltas
        )

for indexes in ([1], [0, 1, 2, 3]):
    routed_ids = {str(instruments[index]) for index in indexes}
    routed_config = json.loads(config_json)
    routed_actions = []
    for action in routed_config["historical"]["actions"]:
        if action.get("market_delta", {}).get("instrument_id") in routed_ids:
            continue
        if action.get("enable_auto_match", {}).get("instrument") in routed_ids:
            action = {"enable_catalog_match": action["enable_auto_match"]}
        routed_actions.append(action)
    routed_config["historical"]["actions"] = routed_actions
    routed_json = json.dumps(routed_config)
    books = [depth_feeds[index] for index in indexes]
    for chunk in (None, 1):
        node, observed = scheduled_node("book", 1, DepthStrategy, data=books, replay_json=routed_json, chunk_size=chunk)
        check_scheduled(node, observed, "book")
        assert sorted(observed.observed_depth) == sorted(
            (key, sequence, at) for key in routed_ids for sequence, at in [(1, 4), (2, 9)]
        ), observed.observed_depth
        node.dispose()
    conflict = json.loads(routed_json)
    conflict["historical"]["actions"].append(next(
        action for action in json.loads(config_json)["historical"]["actions"]
        if action.get("market_delta", {}).get("instrument_id") in routed_ids
    ))
    try:
        scheduled_node("overlap", 1, data=books, replay_json=json.dumps(conflict))
    except RuntimeError as exc:
        assert "cannot overlap scheduled depth" in str(exc), exc
    else:
        raise AssertionError("scheduled and external depth accepted together")

    for rejected in (books[:-1], [*books, books[0]]):
        try:
            scheduled_node("bad-book", 1, data=rejected, replay_json=routed_json)
        except ValueError as exc:
            assert "L3" in str(exc), exc
        else:
            raise AssertionError("missing or duplicate book allowed")

for chunk in (None, 1):
    node, observed = scheduled_node("catalog", 1, CatalogStrategy, signals, chunk_size=chunk)
    check_scheduled(node, observed, "catalog")
    assert observed.rows == [("quote", 2), ("quote", 3), ("trade", 3), ("bar", 5), ("quote", 7)], observed.rows
    node.dispose()

    node, original = scheduled_node("capture", 1, CatalogStrategy, signals, chunk_size=chunk, mixed_checkpoint_at=4)
    check_scheduled(node, original, "capture")
    saved, fingerprint = node.take_mixed_strategy_checkpoint("capture")
    node.dispose()
    resume = (saved, fingerprint, json.loads(saved)["revision"])
    node, restarted = scheduled_node("restart", 4, CatalogStrategy, mixed_resume=resume)
    check_scheduled(node, restarted, "restart")
    assert restarted.initial_trade.ts_init == 3 and restarted.initial_bar is None
    assert restarted.rows == [("bar", 5), ("quote", 7)]
    node.dispose()

    node, timed = scheduled_node("empty", 1, data=[empty_feed], chunk_size=chunk)
    check_scheduled(node, timed, "empty")
    node.dispose()

    node, _ = scheduled_node("early", 1, data=[premature], chunk_size=chunk)
    try:
        node.run()
    except RuntimeError as exc:
        assert "scheduled observation precedes its event time" in str(exc), exc
    else:
        raise AssertionError("look-ahead observation accepted")
    finally:
        node.dispose()

class StatusStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        if not getattr(self, "restored", False):
            self.clock.cancel_timer("submit")
        self.initial_status = self.cache.instrument_status(instruments[0])
        self.statuses = []
        self.denied = []
        self.expired = []
        self.subscribe_instrument_status(instruments[0])

    def on_instrument_status(self, event):
        self.statuses.append((event.is_trading, self.clock.timestamp_ns()))
        if not event.is_trading:
            self.place_orders()
        else:
            order = self.order_factory.limit(instruments[0], buy, quantity, prices[0], **duration(7))
            self.submit_order(order, position_id=positions[0])

    def on_order_denied(self, event):
        self.denied.append((event.instrument_id, str(event.reason)))

    def on_order_expired(self, event):
        self.expired.append((event.instrument_id, event.ts_event))

for chunk in (None, 1):
    node, observed = scheduled_node("status", 1, StatusStrategy, [status_feed], chunk_size=chunk, mixed_checkpoint_at=4)
    baseline, = node.run()
    saved, fingerprint = node.take_mixed_strategy_checkpoint("status")
    assert observed.statuses == [(False, 3), (True, 5)], observed.statuses
    assert len(observed.denied) == 1 and observed.denied[0][0] == instruments[0], observed.denied
    assert "not trading" in observed.denied[0][1], observed.denied
    assert len(observed.fills) == 3 and len(observed.accepted) == 4, observed.accepted
    assert observed.expired == [(instruments[0], 7)], observed.expired
    node.dispose()

    resume = (saved, fingerprint, json.loads(saved)["revision"])
    node, restarted = scheduled_node("paused", 4, StatusStrategy, mixed_resume=resume)
    result, = node.run()
    assert restarted.initial_status.is_trading is False
    assert restarted.statuses == [(True, 5)]
    assert restarted.expired == [(instruments[0], 7)]
    assert restarted.accepted == observed.accepted and restarted.fills == observed.fills
    assert json.loads(result.summary["mixed_run_reports_json"]) == json.loads(baseline.summary["mixed_run_reports_json"])
    node.dispose()

class SnapshotStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        if not getattr(self, "restored", False):
            self.clock.cancel_timer("submit")
        book = self.cache.order_book(instruments[0])
        self.initial_ask = book.best_ask_price() if book else None
        self.snapshots = []
        self.subscribe_book_depth(instruments[0], l2, depth=10, managed=self.managed)

    def on_book_depth(self, book):
        self.snapshots.append((book, self.clock.timestamp_ns()))
        self.place_orders()

for chunk in (None, 1):
    node, observed = scheduled_node("snapshot", 1, SnapshotStrategy, [snapshot_feed], chunk_size=chunk)
    observed.managed = False
    check_scheduled(node, observed, "snapshot")
    assert observed.snapshots == [(visible, 3)], observed.snapshots
    node.dispose()

    node, observed = scheduled_node("snapshot", 1, SnapshotStrategy, [*signals, snapshot_feed],
                                    chunk_size=chunk, mixed_checkpoint_at=4)
    observed.managed = True
    check_scheduled(node, observed, "snapshot")
    assert observed.snapshots == [(visible, 3)], observed.snapshots
    saved, fingerprint = node.take_mixed_strategy_checkpoint("snapshot")
    node.dispose()
    resume = (saved, fingerprint, json.loads(saved)["revision"])
    node, restarted = scheduled_node("resnapshot", 4, SnapshotStrategy, mixed_resume=resume)
    restarted.managed = True
    check_scheduled(node, restarted, "resnapshot")
    assert restarted.initial_ask == visible.asks[0].price
    assert restarted.snapshots == []
    node.dispose()

class SessionStrategy(CatalogStrategy):
    def on_start(self):
        super().on_start()
        self.closes = []
        self.subscribe_instrument_close(instruments[1])

    def on_instrument_close(self, close):
        self.closes.append((close, self.clock.timestamp_ns(), self.cache.instrument_close(close.instrument_id)))

for chunk in (None, 1):
    node, observed = scheduled_node("close", 1, SessionStrategy, [*signals, close_feed], chunk_size=chunk, mixed_checkpoint_at=4)
    check_scheduled(node, observed, "close")
    assert observed.closes == [(session_close, 6, session_close)], observed.closes
    saved, fingerprint = node.take_mixed_strategy_checkpoint("close")
    node.dispose()
    resume = (saved, fingerprint, json.loads(saved)["revision"])
    node, restarted = scheduled_node("reclose", 4, SessionStrategy, mixed_resume=resume)
    check_scheduled(node, restarted, "reclose")
    assert restarted.closes == [(session_close, 6, session_close)]
    node.dispose()
    for bad_feed, reason in [
        (early_snapshot, "precedes its event"),
        (undated_snapshot, "missing depth event time"),
        (early_close, "precedes its event"),
        (undated_close, "missing session close event time"),
        (expiry_feed, "financial schedule"),
        (settlement_feed, "financial schedule"),
    ]:
        node, _ = scheduled_node("invalid-close", 1, data=[bad_feed], chunk_size=chunk)
        try:
            node.run()
        except RuntimeError as err:
            assert reason in str(err), err
        else:
            raise AssertionError("invalid close entered scheduled replay")
        finally:
            node.dispose()

class NettingStrategy(CatalogStrategy):
    def place_orders(self):
        for instrument, price in zip(instruments, prices):
            order = self.order_factory.limit(instrument, buy, quantity, price, **duration(7))
            self.submit_order(order)

node, netting = scheduled_node("netting", 1, NettingStrategy, signals, chunk_size=1, dispose_on_completion=False)
result, = node.run()
assert netting.fills == expected_fills
check_quantities(netting)
bond_order, = netting.cache.orders(instrument_id=instruments[1])
check_bond_cycles(netting, netting.cache.position_id(bond_order.client_order_id))
assert result.stats_pnls["RUB"]["PnL (total)"] == int(expected_pnl) / 10**9
for order in netting.cache.orders():
    assert str(netting.cache.position_id(order.client_order_id)) == f"{order.instrument_id}-{netting.strategy_id}"
node.dispose()

class CollisionStrategy(MixedStrategy):
    def on_time_event(self, event):
        stock = self.order_factory.limit(instruments[0], buy, quantity, prices[0], **duration(7))
        bond = self.order_factory.limit(instruments[1], buy, quantity, prices[1], **duration(7))
        self.submit_order(stock, position_id=positions[1])
        self.submit_order(bond)

    def on_order_denied(self, event):
        self.rejection = (event.client_order_id, str(event.reason))

if day:
    node, collision = scheduled_node("conflict", 1, CollisionStrategy, dispose_on_completion=False)
    node.run()
    denied, reason = collision.rejection
    assert "dated netting position owner mismatch" in reason, reason
    assert collision.cache.position_id(denied) is None
    assert collision.accepted == [str(instruments[0])]
    assert collision.portfolio.is_net_flat(instruments[1])
    node.dispose()

for invalid_config in (
    {"data": [internal_bar]},
    {"data": [*signals, snapshot_feed], "mixed_resume": (b"", "", 0)},
    {"data": [depth]},
    {"data": [outside]},
    {"chunk_size": 1},
    {"mixed_checkpoint_at": 11},
    {"mixed_checkpoint_at": 4, "mixed_resume": (b"", "", 0)},
):
    try:
        BacktestRunConfig(
            venues=[], data=invalid_config.pop("data", []), start=1, end=10,
            mixed_strategy=(config_json, definitions), **invalid_config,
        )
    except ValueError:
        pass
    else:
        raise AssertionError("incompatible scheduled run accepted")

node, fresh = scheduled_node("mixed", 1, mixed_checkpoint_at=4)
assert node.configs[0].mixed_checkpoint_at == 4
check_scheduled(node, fresh, "mixed")
saved, fingerprint = node.take_mixed_strategy_checkpoint("mixed")
assert node.take_mixed_strategy_checkpoint("mixed") is None
revision = json.loads(saved)["revision"]
resume = (saved, fingerprint, revision)
node, restored = scheduled_node("resume", 4, mixed_resume=resume)
assert node.configs[0].mixed_resume == resume
check_scheduled(node, restored, "resume")

node, invalid = scheduled_node("corrupted", 4, mixed_resume=(saved + b"x", fingerprint, revision))
try:
    node.run()
except RuntimeError as exc:
    assert "digest mismatch" in str(exc)
else:
    raise AssertionError("corrupt checkpoint accepted")
finally:
    node.dispose()

class ShortStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        self.fill_quantities = []
        self.fill_pnls = []
        self.denied = []
        self.clock.set_time_alert_ns("cover", 9)

    def on_order_denied(self, event):
        self.denied.append((event.client_order_id, str(event.reason)))

    def on_time_event(self, event):
        closing = event.name == "cover"
        if closing:
            self.before_cover = self.portfolio.dated_positions(self.strategy_id)
        if closing and self.implicit:
            oversized = self.order_factory.limit(instruments[2], buy, twice, close_limit,
                reduce_only=True, **duration(10))
            self.submit_order(oversized)
        if closing and self.use_limit_close:
            (account, instrument, cycle, units), = self.before_cover
            key = self.close_position_limit(account, cycle, close_limit, **duration(10))
            order = self.cache.order(key)
            assert order.side == buy and order.is_reduce_only and order.quantity == quantity
            self.cover_id = key
            return
        order = self.order_factory.limit(instruments[2], buy if closing else sell, quantity,
            close_limit if closing else prices[2], reduce_only=closing,
            **duration(10 if closing else 7))
        if self.implicit:
            self.submit_order(order)
        else:
            self.submit_order(order, position_id=positions[2])

def run_short(start, implicit=False, use_limit_close=False, **kwargs):
    config = BacktestRunConfig(
        id="short", venues=[], data=[], start=start, end=10, raise_exception=True,
        mixed_strategy=(short_json, definitions), dispose_on_completion=False, **kwargs,
    )
    node = BacktestNode([config])
    node.build()
    if "mixed_resume" in kwargs:
        node.set_trading_state("short", reducing)
    strategy = ShortStrategy(type("Cfg", (), {"strategy_id": "PY-MIX-001"})())
    strategy.implicit = implicit
    strategy.use_limit_close = use_limit_close
    node.add_strategy("short", strategy)
    result, = node.run()
    assert len(strategy.accepted) == len(strategy.fills) == 2
    (account, instrument, cycle, units), = strategy.before_cover
    assert (account, instrument, units) == (mixed_account, instruments[2], -1)
    assert str(cycle) == (f"{instrument}-{strategy.strategy_id}" if implicit else str(positions[2]))
    assert strategy.portfolio.dated_positions(strategy.strategy_id) == []
    assert strategy.portfolio.is_completely_net_flat()
    assert strategy.portfolio.equity(account_id=mixed_account)[reporting_currency].as_decimal() == 898
    if implicit:
        (rejected, reason), = strategy.denied
        assert "reduce-only" in reason, reason
        assert strategy.cache.position_id(rejected) is None
        assert [str(strategy.cache.position_id(o.client_order_id)) for o in strategy.cache.orders()
                if o.client_order_id != rejected] == [f"{instruments[2]}-{strategy.strategy_id}"] * 2
    return node, strategy, json.loads(result.summary["mixed_run_reports_json"])

for implicit in (False, True):
    node, short, expected_short = run_short(1, implicit=implicit, mixed_checkpoint_at=4)
    assert short.fill_quantities == [-1, 0]
    saved, fingerprint = node.take_mixed_strategy_checkpoint("short")
    node.dispose()
    node, covered, replayed = run_short(4, implicit=implicit, mixed_resume=(saved, fingerprint, json.loads(saved)["revision"]))
    assert node.get_trading_state("short") == reducing
    assert covered.opening_quantities == [0, 0, -1, 0]
    assert covered.fill_quantities == [0]
    assert covered.fills == short.fills
    assert replayed == expected_short
    node.dispose()
    node, closed, report = run_short(4, implicit=implicit, use_limit_close=True,
        mixed_resume=(saved, fingerprint, json.loads(saved)["revision"]))
    assert closed.cache.position_id(closed.cover_id) == closed.before_cover[0][2]
    assert closed.fill_quantities == [0] and report == expected_short
    node.dispose()

class CancelStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        self.canceled = []
        self.denied = []
        if not getattr(self, "restored", False):
            self.clock.set_time_alert_ns("unsupported", 4)
        self.fill_quantities = []
        self.fill_pnls = []
        if self.clock.timestamp_ns() < 5:
            self.clock.set_time_alert_ns("cancel", 5)

    def on_time_event(self, event):
        if event.name == "submit":
            order = self.order_factory.limit(instruments[0], buy, two, prices[0], **duration(7))
            if self.mode == "list":
                second = self.order_factory.limit(instruments[0], buy, quantity, lower_price, **duration(7))
                self.submit_order_list([order, second])
                return
            self.submit_order(order, position_id=positions[0])
            if self.mode != "single":
                second = self.order_factory.limit(instruments[0], buy, quantity, lower_price, **duration(7))
                self.submit_order(second, position_id=new_cycle)
            return
        orders = sorted(self.cache.orders_open(instrument_id=instruments[0]), key=lambda o: str(o.client_order_id))
        if event.name == "unsupported":
            if self.mode == "batch":
                self.cancel_orders([order.client_order_id for order in orders], params={"unsupported": True})
            else:
                self.cancel_order(orders[0].client_order_id, params={"unsupported": True})
        elif self.mode == "single":
            self.cancel_order(orders[0].client_order_id)
        elif self.mode == "batch":
            self.cancel_orders([order.client_order_id for order in orders])
        else:
            self.cancel_all_orders(instruments[0], order_side=buy)

    def on_order_cancel_denied(self, event):
        self.denied.append(event.ts_event)

    def on_order_canceled(self, event):
        order = self.cache.order(event.client_order_id)
        self.canceled.append((event.ts_event, order.filled_qty))

def run_cancel(mode, start, **kwargs):
    config = BacktestRunConfig(
        id="cancel", venues=[], data=[], start=start, end=10, raise_exception=True,
        mixed_strategy=(working_json, definitions), dispose_on_completion=False, **kwargs,
    )
    node = BacktestNode([config])
    node.build()
    strategy = CancelStrategy(type("Cfg", (), {"strategy_id": "PY-MIX-001"})())
    strategy.mode = mode
    node.add_strategy("cancel", strategy)
    result, = node.run()
    count = 1 if mode == "single" else 2
    denied = 2 if mode == "batch" else 1
    assert strategy.denied == ([4] * denied if start == 1 else []), strategy.denied
    assert len(strategy.canceled) == (count if start < 5 else 0), strategy.canceled
    if start < 5:
        assert all(t == 5 for t, _ in strategy.canceled)
        assert sum(q.as_decimal() for _, q in strategy.canceled) == 1
    assert len(strategy.accepted) == count and len(strategy.fills) == 1
    assert strategy.portfolio.net_position(instruments[0]) == 1
    assert not strategy.cache.orders_open(instrument_id=instruments[0])
    return node, strategy, json.loads(result.summary["mixed_run_reports_json"])

for mode in ("single", "batch", "all", "list"):
    for boundary in (4, 5):
        node, initial, baseline = run_cancel(mode, 1, mixed_checkpoint_at=boundary)
        saved, fingerprint = node.take_mixed_strategy_checkpoint("cancel")
        node.dispose()
        node, resumed, replayed = run_cancel(mode, boundary, mixed_resume=(saved, fingerprint, json.loads(saved)["revision"]))
        assert initial.fills == resumed.fills
        assert replayed == baseline
        node.dispose()

class BatchStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        self.updated = []
        self.denied = []
        self.duplicate_rejected = False
        self.fill_quantities = []
        self.fill_pnls = []
        if not getattr(self, "restored", False):
            self.clock.set_time_alert_ns("batch", 4)
        if self.clock.timestamp_ns() < 5:
            self.clock.set_time_alert_ns("single", 5)

    def on_time_event(self, event):
        if event.name == "submit":
            if self.listed:
                self.submit_order_list([
                    self.order_factory.limit(instruments[0], buy, quantity, lower_price, **duration(7))
                    for _ in range(2)
                ])
                return
            for position in (positions[0], new_cycle):
                order = self.order_factory.limit(instruments[0], buy, quantity, lower_price, **duration(7))
                self.submit_order(order, position_id=position)
            return
        first, second = sorted(self.cache.orders_open(instrument_id=instruments[0]), key=lambda o: str(o.client_order_id))
        if event.name == "batch":
            target = first if self.mode == "duplicate" else second
            changes = [
                (first.client_order_id, six if self.mode == "collateral" else None, resting_price, None),
                (target.client_order_id, six if self.mode == "collateral" else two, None, None),
            ]
            if self.mode == "duplicate":
                # Strategy rejects duplicate IDs before it publishes either pending event.
                before = first.event_count
                try:
                    self.modify_orders(changes)
                except RuntimeError as exc:
                    assert str(exc) == f"Cannot batch modify duplicate order {first.client_order_id}"
                    assert self.cache.order(first.client_order_id).event_count == before
                    self.duplicate_rejected = True
            else:
                self.modify_orders(changes)
        elif self.mode == "accepted":
            assert first.price == resting_price and second.quantity == two
            self.modify_order(first.client_order_id, price=lower_price)
        else:
            assert first.price == second.price == lower_price
            assert first.quantity == second.quantity == quantity
            self.modify_order(first.client_order_id, price=resting_price)

    def on_order_updated(self, event):
        self.updated.append((event.ts_event, event.quantity, event.price))

    def on_order_modify_denied(self, event):
        self.denied.append((event.ts_event, str(event.reason)))

def run_batch(mode, start, listed=False, **kwargs):
    rate = 1 if mode == "rate" else 2
    maximum = {"notional": 150, "collateral": 600}.get(mode, 200)
    risk = RiskEngineConfig(max_order_modify_rate=f"{rate}/00:00:01",
        max_notional_per_order={str(instruments[0]): maximum})
    config = BacktestRunConfig(
        id="batch", venues=[], data=[], start=start, end=10, raise_exception=True,
        engine=BacktestEngineConfig(risk_engine=risk),
        mixed_strategy=(working_json, definitions), dispose_on_completion=False, **kwargs,
    )
    node = BacktestNode([config])
    node.build()
    strategy = BatchStrategy(type("Cfg", (), {"strategy_id": "PY-MIX-001"})())
    strategy.mode = mode
    strategy.listed = listed
    node.add_strategy("batch", strategy)
    result, = node.run()
    if mode == "accepted":
        updates = [(4, quantity, resting_price), (4, two, lower_price)]
        denials = [5]
        reason = "exceeded mixed modification rate"
    else:
        updates = [(5, quantity, resting_price)]
        denials = [] if mode == "duplicate" else [4, 4]
        reason = {"rate": "exceeded mixed modification rate", "notional": "maximum monetary notional",
                  "collateral": "insufficient shared cash order collateral",
                  "duplicate": None}[mode]
    assert strategy.duplicate_rejected == (mode == "duplicate" and start == 1)
    assert strategy.updated == [item for item in updates if item[0] > start], (mode, start, strategy.updated, strategy.denied)
    assert [t for t, _ in strategy.denied] == [t for t in denials if t > start], (mode, start, strategy.updated, strategy.denied)
    assert all(reason in message for _, message in strategy.denied), strategy.denied
    assert len(strategy.accepted) == 2 and len(strategy.fills) == 1
    assert strategy.portfolio.net_position(instruments[0]) == 1
    return node, strategy, json.loads(result.summary["mixed_run_reports_json"])

for mode in ("accepted", "notional", "rate", "duplicate", "collateral"):
    for boundary in (4, 5):
        node, initial, baseline = run_batch(mode, 1, mixed_checkpoint_at=boundary)
        saved, fingerprint = node.take_mixed_strategy_checkpoint("batch")
        node.dispose()
        node, resumed, replayed = run_batch(mode, boundary, mixed_resume=(saved, fingerprint, json.loads(saved)["revision"]))
        assert initial.fills == resumed.fills
        assert replayed == baseline
        node.dispose()

node, initial, baseline = run_batch("accepted", 1, listed=True, mixed_checkpoint_at=4)
saved, fingerprint = node.take_mixed_strategy_checkpoint("batch")
node.dispose()
node, resumed, replayed = run_batch("accepted", 4, listed=True,
    mixed_resume=(saved, fingerprint, json.loads(saved)["revision"]))
assert initial.fills == resumed.fills
assert replayed == baseline
node.dispose()

class PriorityStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        self.executed = []
        self.fill_quantities = []
        self.fill_pnls = []
        if self.amend and not getattr(self, "restored", False):
            self.clock.set_time_alert_ns("amend", 4)

    def on_time_event(self, event):
        if event.name == "amend":
            self.modify_orders([(key, quantity, None, None) for key in self.priority])
            return
        price = option_price if self.index == 3 else resting_price
        orders = [self.order_factory.limit(instruments[self.index], buy,
                  two if self.amend else quantity, price, **duration(7)) for _ in range(2)]
        orders.sort(key=lambda order: str(order.client_order_id), reverse=True)
        self.priority = [order.client_order_id for order in orders]
        if self.amend:
            orders.reverse()
        for order, position in zip(orders, (positions[self.index], new_cycle)):
            self.submit_order(order, position_id=position)

    def on_order_filled(self, event):
        self.executed.append((event.ts_event, event.client_order_id))
        super().on_order_filled(event)

def run_priority(index, amend, start, **kwargs):
    config = BacktestRunConfig(
        id="priority", venues=[], data=[], start=start, end=10, raise_exception=True,
        mixed_strategy=(partial_json, definitions), dispose_on_completion=False, **kwargs,
    )
    node = BacktestNode([config])
    node.build()
    strategy = PriorityStrategy(type("Cfg", (), {"strategy_id": "PY-MIX-001"})())
    strategy.index = index
    strategy.amend = amend
    node.add_strategy("priority", strategy)
    result, = node.run()
    assert len(strategy.accepted) == 2 and len(strategy.fills) == 1
    return node, strategy, json.loads(result.summary["mixed_run_reports_json"])

# One lot becomes executable at 5. The first accepted order or replacement
# has the lexicographically larger ID. Recovery must preserve that ordering.
for index in (0, 2, 3):
    for amend in (False, True):
        node, initial, baseline = run_priority(index, amend, 1, mixed_checkpoint_at=4)
        assert initial.executed == [(5, initial.priority[0])], (initial.executed, initial.priority)
        saved, fingerprint = node.take_mixed_strategy_checkpoint("priority")
        node.dispose()
        node, resumed, replayed = run_priority(index, amend, 4,
            mixed_resume=(saved, fingerprint, json.loads(saved)["revision"]))
        assert resumed.executed == initial.executed
        assert replayed == baseline
        node.dispose()

class BondBatchStrategy(BatchStrategy):
    def on_time_event(self, event):
        if event.name == "submit":
            self.ids = []
            self.executed = []
            for position in (positions[1], new_cycle):
                order = self.order_factory.limit(instruments[1], buy, quantity, bond_bid, **duration(7))
                self.ids.append(order.client_order_id)
                self.submit_order(order, position_id=position)
            return
        if event.name == "batch":
            # Each leg fits alone. Together the dirty cash exceeds the wallet.
            self.modify_orders([(key, six, bond_reprice, None) for key in self.ids])
            return
        for key in self.ids:
            order = self.cache.order(key)
            assert order.quantity == quantity and order.price == bond_bid
        # One unit at each of two prices. The first replacement gets the best offer.
        self.modify_orders([(key, None, resting_price, None) for key in reversed(self.ids)])

    def on_order_filled(self, event):
        self.executed.append((event.client_order_id, event.last_px))
        super().on_order_filled(event)

node = BacktestNode([BacktestRunConfig(
    id="bond-batch", venues=[], data=[], start=1, end=10, raise_exception=True,
    mixed_strategy=(partial_json, definitions), dispose_on_completion=False,
)])
node.build()
pair = BondBatchStrategy(type("Cfg", (), {"strategy_id": "PY-MIX-001"})())
node.add_strategy("bond-batch", pair)
node.run()
assert len(pair.denied) == 2 and all("insufficient cash after financial reserves" in reason
                                     for _, reason in pair.denied), pair.denied
assert pair.updated == [(5, quantity, resting_price)] * 2, pair.updated
assert pair.executed == [(pair.ids[1], best_offer), (pair.ids[0], resting_price)], pair.executed
assert pair.portfolio.net_position(instruments[1]) == 2
# Both fills settle with the publication at 5 and a fee of one per unit.
assert pair.portfolio.snapshots(mixed_account)[-1].balances[0].total.as_decimal() == 797
node.dispose()

class PartialStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        self.updated = []
        self.denied = []
        self.expired = []
        self.fill_quantities = []
        self.fill_pnls = []
        self.fill_times = []
        if self.clock.timestamp_ns() < 5:
            self.clock.set_time_alert_ns("amend", 5)

    def on_time_event(self, event):
        if event.name == "submit":
            order = self.order_factory.limit(instruments[self.index], buy, two, prices[self.index], **duration(7))
            self.submit_order(order, position_id=None if self.implicit else positions[self.index])
            return
        order, = self.cache.orders_open(instrument_id=instruments[self.index])
        assert order.filled_qty == order.leaves_qty == quantity
        self.modify_order(order.client_order_id,
            quantity=quantity if self.mode == "filled" else three, price=self.revised_price)

    def on_order_filled(self, event):
        self.fill_times.append(event.ts_event)
        super().on_order_filled(event)

    def on_order_modify_denied(self, event):
        self.denied.append(str(event.reason))

    def on_order_updated(self, event):
        order = self.cache.order(event.client_order_id)
        self.updated.append((event.quantity, order.filled_qty, order.leaves_qty, order.price))

    def on_order_expired(self, event):
        order = self.cache.order(event.client_order_id)
        self.expired.append((event.ts_event, order.quantity, order.filled_qty, order.leaves_qty))

def run_partial(index, mode, start, implicit=False, replay_json=partial_json, **kwargs):
    # Bond clean value is 297. Revised dirty value is 315 including ACI.
    maximum = {0: 250, 1: 300, 2: 2500, 3: 50}[index] if mode == "ceiling" else 3000
    risk = RiskEngineConfig(max_notional_per_order={str(instruments[index]): maximum})
    config = BacktestRunConfig(
        id="partial", venues=[], data=[], start=start, end=10, raise_exception=True,
        engine=BacktestEngineConfig(risk_engine=risk),
        mixed_strategy=(replay_json, definitions), dispose_on_completion=False, **kwargs,
    )
    node = BacktestNode([config])
    node.build()
    strategy = PartialStrategy(type("Cfg", (), {"strategy_id": "PY-MIX-001"})())
    strategy.mode = mode
    strategy.index = index
    strategy.implicit = implicit
    strategy.revised_price = option_price if index == 3 else resting_price
    node.add_strategy("partial", strategy)
    result, = node.run()
    if mode == "accepted":
        assert strategy.updated == ([(three, quantity, two, strategy.revised_price)] if start < 5 else []), strategy.updated
        assert not strategy.denied
        assert strategy.expired == [(7, three, two, quantity)], strategy.expired
    else:
        assert not strategy.updated and not strategy.expired
        if start < 5:
            reason = "maximum monetary notional" if mode == "ceiling" else "exceed already filled quantity"
            assert len(strategy.denied) == 1 and reason in strategy.denied[0], strategy.denied
        else:
            assert not strategy.denied
    assert len(strategy.accepted) == 1 and len(set(strategy.fills)) == len(strategy.fills) == 2
    assert strategy.portfolio.net_position(instruments[index]) == 2
    if implicit:
        order, = strategy.cache.orders()
        assert str(strategy.cache.position_id(order.client_order_id)) == f"{instruments[index]}-{strategy.strategy_id}"
    return node, strategy, json.loads(result.summary["mixed_run_reports_json"])

for index in (0, 1, 2, 3):
    for mode, implicit in (("accepted", False), ("ceiling", False), ("filled", False), ("accepted", True)):
        for boundary in (4, 5):
            node, initial, baseline = run_partial(index, mode, 1, implicit=implicit, mixed_checkpoint_at=boundary)
            saved, fingerprint = node.take_mixed_strategy_checkpoint("partial")
            node.dispose()
            node, resumed, replayed = run_partial(index, mode, boundary, implicit=implicit, mixed_resume=(saved, fingerprint, json.loads(saved)["revision"]))
            assert initial.fills == resumed.fills
            assert replayed == baseline
            node.dispose()

# The first publication covers submission at 3 and the first fill at 4.
# The amendment at 5 must use the next, more expensive accrual.
window_config = json.loads(partial_json)
actions = window_config["historical"]["actions"]
first = next(a["bond_settlement_evidence"] for a in actions
             if a.get("bond_settlement_evidence", {}).get("trade_at") == 3)
actions[:] = [a for a in actions if a.get("bond_settlement_evidence", {}).get("trade_at") not in (3, 4)]
actions.append({"bond_settlement_window": {
    "evidence": dict(first, trade_at=2, available_at=2), "end_exclusive": 5,
}})
window_json = json.dumps(window_config)
node, _, baseline = run_partial(1, "accepted", 1)
node.dispose()
node, initial, window_report = run_partial(1, "accepted", 1, replay_json=window_json, mixed_checkpoint_at=4)
assert window_report == baseline
saved, fingerprint = node.take_mixed_strategy_checkpoint("partial")
node.dispose()
node, resumed, replayed = run_partial(1, "accepted", 4, replay_json=window_json,
    mixed_resume=(saved, fingerprint, json.loads(saved)["revision"]))
assert initial.fills == resumed.fills and replayed == baseline
node.dispose()

# A marketable limit at 3 can consume the retained offer from 2 even
# though neither the book nor the settlement window changes at 3.
offer = next(a["market_delta"] for a in actions
             if a.get("market_delta", {}).get("instrument_id") == str(instruments[1])
             and a["market_delta"]["ts_init"] == 4)
offer.update(ts_init=2, ts_event=2)
node, inside, _ = run_partial(1, "accepted", 1, replay_json=json.dumps(window_config))
assert inside.fill_times == [3, 5], inside.fill_times
node.dispose()

class ResizeStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        self.updated = []
        self.denied = []
        self.expired = []
        self.fill_quantities = []
        self.fill_pnls = []
        if not getattr(self, "restored", False):
            self.clock.set_time_alert_ns("resize", 4)
        if self.clock.timestamp_ns() < 5:
            self.clock.set_time_alert_ns("repeat", 5)

    def on_time_event(self, event):
        if event.name == "submit":
            order = self.order_factory.limit(instruments[0], buy, quantity, resting_price, **duration(7))
            self.submit_order(order, position_id=positions[0])
            return
        order, = self.cache.orders_open(instrument_id=instruments[0])
        if event.name == "resize":
            self.modify_order(order.client_order_id, quantity=two)
        else:
            assert order.quantity == two and order.price == resting_price
            self.modify_order(order.client_order_id, price=lower_price)

    def on_order_updated(self, event):
        self.updated.append((event.ts_event, event.quantity, event.price))

    def on_order_modify_denied(self, event):
        self.denied.append(str(event.reason))

    def on_order_expired(self, event):
        order = self.cache.order(event.client_order_id)
        self.expired.append((event.ts_event, order.quantity, order.filled_qty, order.price))

def run_resize(start, **kwargs):
    config = BacktestRunConfig(
        id="resize", venues=[], data=[], start=start, end=10, raise_exception=True,
        engine=BacktestEngineConfig(risk_engine=RiskEngineConfig(
            max_order_submit_rate="1/00:00:01", max_order_modify_rate="1/00:00:01")),
        mixed_strategy=(working_json, definitions), dispose_on_completion=False, **kwargs,
    )
    node = BacktestNode([config])
    node.build()
    strategy = ResizeStrategy(type("Cfg", (), {"strategy_id": "PY-MIX-001"})())
    node.add_strategy("resize", strategy)
    result, = node.run()
    assert strategy.updated == ([(4, two, resting_price)] if start == 1 else []), strategy.updated
    if start <= 4:
        assert len(strategy.denied) == 1 and "exceeded mixed modification rate" in strategy.denied[0], strategy.denied
    else:
        assert not strategy.denied
    assert strategy.expired == [(7, two, quantity, resting_price)], strategy.expired
    assert len(strategy.accepted) == len(strategy.fills) == 1
    assert strategy.portfolio.net_position(instruments[0]) == 1
    return node, strategy, json.loads(result.summary["mixed_run_reports_json"])

for boundary in (4, 5):
    node, initial, baseline = run_resize(1, mixed_checkpoint_at=boundary)
    saved, fingerprint = node.take_mixed_strategy_checkpoint("resize")
    node.dispose()
    node, resumed, replayed = run_resize(boundary, mixed_resume=(saved, fingerprint, json.loads(saved)["revision"]))
    assert initial.fills == resumed.fills
    assert replayed == baseline
    node.dispose()

class WorkingStrategy(MixedStrategy):
    def on_start(self):
        super().on_start()
        self.fill_quantities = []
        self.fill_pnls = []
        self.denials = []
        self.expired = []
        self.clock.set_time_alert_ns("extra", 5)

    def on_order_expired(self, event):
        order = self.cache.order(event.client_order_id)
        self.expired.append((str(event.client_order_id), event.ts_event, order.time_in_force, order.expire_time))

    def on_order_denied(self, event):
        self.denials.append(str(event.reason))

    def on_time_event(self, event):
        if event.name == "extra":
            order = self.order_factory.limit(instruments[0], buy, quantity, prices[0],
                **duration(7))
            self.extra_id = str(order.client_order_id)
            self.submit_order(order, position_id=new_cycle)
            return
        # Exercise a gap between generated IDs and actual submissions.
        self.order_factory.limit(instruments[0], buy, quantity, prices[0], **duration(7))
        for i, (instrument, position, price) in enumerate(zip(instruments, positions, prices)):
            order = self.order_factory.limit(instrument, buy, two if i == 0 else quantity, price,
                **duration(7))
            self.submit_order(order, position_id=position)

def run_working(name, start, capacity, **kwargs):
    config = BacktestRunConfig(
        id=name, venues=[], data=[], start=start, end=10, raise_exception=True,
        engine=BacktestEngineConfig(risk_engine=RiskEngineConfig(max_order_submit_rate=f"{capacity}/00:00:01")),
        mixed_strategy=(working_json, definitions), dispose_on_completion=False, **kwargs,
    )
    node = BacktestNode([config])
    node.build()
    node.set_trading_state(name, active_state)
    assert node.get_trading_state(name) == active_state
    strategy = WorkingStrategy(type("Cfg", (), {"strategy_id": "PY-MIX-001"})())
    node.add_strategy(name, strategy)
    result, = node.run()
    assert len(strategy.accepted) == capacity
    assert len(strategy.fills) == len(set(strategy.fills)) == 5
    if capacity == 4:
        assert len(strategy.denials) == 1 and "exceeded mixed submission rate" in strategy.denials[0], strategy.denials
    else:
        assert not strategy.denials
        assert strategy.expired == [(strategy.extra_id, 7, tif, None if day else 7)], strategy.expired
    assert strategy.fill_quantities[-1] == 2
    assert strategy.portfolio.net_position(instruments[0]) == 2
    return node, strategy, json.loads(result.summary["mixed_run_reports_json"])

for boundary, opening, remaining, capacity in ((3, [0] * 4, 5, 4), (4, [1] * 4, 1, 5), (4, [1] * 4, 1, 4)):
    node, initial, baseline = run_working("active", 1, capacity, mixed_checkpoint_at=boundary)
    saved, fingerprint = node.take_mixed_strategy_checkpoint("active")
    revision = json.loads(saved)["revision"]
    node.dispose()
    node, resumed, replayed = run_working("continued", boundary, capacity,
        mixed_resume=(saved, fingerprint, revision))
    assert resumed.opening_quantities == opening
    assert len(resumed.fill_quantities) == remaining
    assert resumed.extra_id == initial.extra_id
    assert resumed.fills == initial.fills
    assert replayed == baseline
    node.dispose()

class ListStrategy(WorkingStrategy):
    def on_time_event(self, event):
        if event.name == "extra":
            super().on_time_event(event)
            return
        orders = [
            self.order_factory.limit(instrument, buy, two if i == 0 else quantity, price, **duration(7))
            for i, (instrument, price) in enumerate(zip(instruments, prices))
        ]
        self.submit_order_list(orders)

def run_list(mode, start, **kwargs):
    rate = 3 if mode == "rate" else 4
    limits = {str(instruments[-1]): 1} if mode == "notional" else {}
    risk = RiskEngineConfig(max_order_submit_rate=f"{rate}/00:00:01", max_notional_per_order=limits)
    config = BacktestRunConfig(
        id="list", venues=[], data=[], start=start, end=10, raise_exception=True,
        engine=BacktestEngineConfig(risk_engine=risk),
        mixed_strategy=(working_json, definitions), dispose_on_completion=False, **kwargs,
    )
    node = BacktestNode([config])
    node.build()
    strategy = ListStrategy(type("Cfg", (), {"strategy_id": "PY-MIX-001"})())
    node.add_strategy("list", strategy)
    result, = node.run()
    group, = strategy.cache.order_lists()
    orders = [strategy.cache.order(key) for key in group.client_order_ids()]
    assert [o.instrument_id for o in orders] == list(instruments)
    assert all(o.order_list_id == group.id for o in orders)
    if mode == "accepted":
        assert strategy.accepted == list(map(str, instruments)), strategy.denials
        assert len(strategy.fills) == len(set(strategy.fills)) == 5
        assert len(strategy.denials) == 1 and "exceeded mixed submission rate" in strategy.denials[0]
        assert len({strategy.cache.position_id(key) for key in group.client_order_ids()}) == 4
        assert all(strategy.cache.position_id(key) is not None for key in group.client_order_ids())
        assert [strategy.portfolio.net_position(i) for i in instruments] == [2, 1, 1, 1]
    else:
        reason = "exceeded mixed submission rate" if mode == "rate" else "maximum monetary notional"
        assert len(strategy.denials) == 4 and all(reason in s for s in strategy.denials), strategy.denials
        assert all(strategy.cache.position_id(key) is None for key in group.client_order_ids())
        assert all(o.filled_qty.as_decimal() == 0 for o in orders)
        assert strategy.accepted == [str(instruments[0])]
    return node, strategy, json.loads(result.summary["mixed_run_reports_json"])

for mode in ("rate", "notional"):
    node, _, _ = run_list(mode, 1)
    node.dispose()

for boundary in (3, 4):
    node, initial, baseline = run_list("accepted", 1, mixed_checkpoint_at=boundary)
    saved, fingerprint = node.take_mixed_strategy_checkpoint("list")
    node.dispose()
    node, restored, replayed = run_list("accepted", boundary,
        mixed_resume=(saved, fingerprint, json.loads(saved)["revision"]))
    assert initial.fills == restored.fills
    assert replayed == baseline
    node.dispose()
"#
                ),
                Some(&globals),
                None,
            )
            .unwrap();
            // The defined functions retain their globals, including thread-bound
            // strategies and nodes. Release them on this test's Python thread.
            globals.clear();
        });
    }

    #[rstest]
    fn moex_bond_quote_python_strategy_round_trip() {
        use std::rc::Rc;

        use nautilus_common::timer::{TimeEvent, TimeEventCallback};
        use nautilus_core::UnixNanos;
        use nautilus_model::{
            data::{NautilusDataType, QuoteTick},
            enums::{BookType, OrderSide, TimeInForce, TradingState},
            financial::{
                DatedTerms, ExactMoney, MarginRates, MoneyTerms, QuoteConvention, TermsBook,
            },
            identifiers::{AccountId, InstrumentId, StrategyId, Symbol},
            instruments::Bond,
        };
        use nautilus_persistence::{
            backend::parquet::catalog::ParquetDataCatalog, config::DataCatalogConfig,
        };
        use nautilus_trading::python::strategy::PyStrategy;
        use rust_decimal::Decimal;

        use crate::modules::{
            bond_strategy_route::BondStrategyReplayConfig, dated_mixed::MixedBondSettlementEvidence,
        };

        Python::initialize();
        let currency = Currency::RUB();
        let instrument = InstrumentId::from("OFZ.MOEX");
        let start = UnixNanos::from(1_u64);
        let terms = vec![DatedTerms {
            id: "bond".into(),
            instrument,
            effective_from: start,
            effective_to: None,
            available_at: start,
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800),
                    nominal_currency: currency,
                    nominal_fx: None,
                },
            },
        }];
        let bond = Bond::new(
            instrument,
            Symbol::from("OFZ"),
            start,
            100_u64.into(),
            start,
            start,
            2,
            &TermsBook::new(terms.clone()).unwrap(),
        )
        .unwrap();
        let config = BondStrategyReplayConfig {
            schema: "nautilus-bond-strategy-replay/v1".into(),
            dataset: "bond-replay".into(),
            strategy_id: StrategyId::from("PY-BOND-001"),
            client_id: None,
            book_type: BookType::L1_MBP,
            opening: ExactMoney {
                currency,
                amount_nanos: 4_000_000_000_000,
            },
            terms,
            day_sessions: Vec::new(),
            settlements: [2_u64, 3, 4, 7, 8]
                .into_iter()
                .map(|at| MixedBondSettlementEvidence {
                    instrument,
                    terms_id: "bond".into(),
                    trade_at: at.into(),
                    settlement_at: if at < 7 { 6_u64 } else { 10_u64 }.into(),
                    available_at: start,
                    accrual_source_sha256: "b".repeat(64),
                    accrued_per_bond: Decimal::new(1234, 2),
                })
                .collect(),
            order_fee: ExactMoney {
                currency,
                amount_nanos: 1_000_000_000,
            },
            fee_available_at: start,
            fee_source_sha256: "c".repeat(64),
            max_depth_age_ns: 1,
            partial: true,
            equity_sampling: None,
        };
        let quote = |at: u64, bid: &str, ask: &str, size| {
            QuoteTick::new(
                instrument,
                Price::from(bid),
                Price::from(ask),
                Quantity::from(2),
                Quantity::from(size),
                at.into(),
                at.into(),
            )
        };
        let ticks = [
            quote(1, "97.00", "98.00", 1_u32),
            // The order submitted at 2 must miss this cheaper, fully executable quote.
            quote(2, "97.00", "97.50", 2),
            quote(3, "97.00", "98.00", 1),
            quote(4, "97.00", "98.00", 2),
            quote(8, "100.00", "101.00", 2),
        ];
        let dir = tempfile::tempdir().unwrap();
        let catalog = ParquetDataCatalog::builder()
            .uri(dir.path())
            .build()
            .unwrap();
        catalog.write_to_parquet(&ticks, None, None, None).unwrap();
        let feed = crate::config::BacktestDataConfig::builder()
            .catalog(DataCatalogConfig::new(
                dir.path().to_str().unwrap().to_owned(),
                None,
                None,
            ))
            .data_type(NautilusDataType::QuoteTick)
            .instrument_id(instrument)
            .build()
            .unwrap();
        Python::attach(|py| {
            let mut engine = super::PyBacktestEngine(
                BacktestEngine::new(BacktestEngineConfig::default()).unwrap(),
            );
            let json = serde_json::to_string(&config).unwrap();
            let mut invalid = config.clone();
            invalid.settlements[0].available_at = 3_u64.into();
            assert!(
                engine
                    .py_add_bond_strategy_replay_json(
                        py,
                        &serde_json::to_string(&invalid).unwrap(),
                        bond.clone().into_py_any(py).unwrap()
                    )
                    .is_err()
            );
            engine
                .py_add_bond_strategy_replay_json(py, &json, bond.clone().into_py_any(py).unwrap())
                .unwrap();
            let globals = PyDict::new(py);
            globals
                .set_item("Strategy", py.get_type::<PyStrategy>())
                .unwrap();
            globals.set_item("instrument", instrument).unwrap();
            globals
                .set_item("account", AccountId::from("MOEX-001"))
                .unwrap();
            globals.set_item("rub", currency).unwrap();
            globals.set_item("buy", OrderSide::Buy).unwrap();
            globals.set_item("gtd", TimeInForce::Gtd).unwrap();
            globals.set_item("size", Quantity::from(2)).unwrap();
            globals.set_item("one", Quantity::from(1)).unwrap();
            globals.set_item("limit", Price::from("99.00")).unwrap();
            py.run(c_str!(r#"
class BondRoundTrip(Strategy):
    partial = False

    def requirements(self):
        return self.portfolio.bond_order_requirements(instrument, account, self.strategy_id, buy, size, limit)

    def on_start(self):
        self.early = self.requirements()
        self.fills = []
        self.clock.set_time_alert_ns("entry", 2)
        if self.partial:
            self.clock.set_time_alert_ns("unsettled", 5)
        self.clock.set_time_alert_ns("exit", 7)

    def on_time_event(self, event):
        if event.name == "entry":
            self.preview = self.requirements()
            self.submit_order(self.order_factory.limit(instrument, buy, size, limit, time_in_force=gtd, expire_time=5))
        elif event.name == "unsettled":
            try:
                self.reduce_position_limit(account, self.pid, one, limit, gtd, 9)
            except RuntimeError as exc:
                self.blocked = "title" in str(exc)
            else:
                raise AssertionError("unsettled sale accepted")
        elif event.name == "exit":
            if self.partial:
                self.reduce_position_limit(account, self.pid, one, limit, gtd, 9)
            else:
                self.close_position_limit(account, self.pid, limit, gtd, 9)

    def on_order_filled(self, event):
        self.pid = event.position_id
        self.fills.append((event.ts_event, str(event.last_qty), str(event.commission)))

def check_preview(owner):
    assert owner.early is None
    row = owner.preview
    assert row.currency == rub and row.settlement_ns == 6
    assert row.clean_nanos == 1_584_000_000_000
    assert row.accrued_nanos == 24_680_000_000
    assert row.dirty_nanos == 1_608_680_000_000
    assert row.fee_bound_nanos == 1_000_000_000
    assert row.cash_required_nanos == 1_609_680_000_000
    assert row.title_required == 0
    assert owner.requirements() is None

cfg = type("Cfg", (), {"strategy_id": "PY-BOND-001"})()
strategy = BondRoundTrip(cfg)
expected = [(3, "1", "1.00 RUB"), (4, "1", "0.00 RUB"), (8, "2", "1.00 RUB")]
"#),Some(&globals),None).unwrap();
            engine
                .py_add_strategy(&globals.get_item("strategy").unwrap().unwrap())
                .unwrap();
            engine
                .py_add_data(
                    py,
                    ticks
                        .into_iter()
                        .map(|t| t.into_py_any(py).unwrap())
                        .collect(),
                    None,
                    true,
                    true,
                )
                .unwrap();
            let risk = engine.0.kernel().risk_engine.clone();
            let reduce: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
                risk.borrow_mut().set_trading_state(TradingState::Reducing);
            });
            engine
                .0
                .kernel()
                .clock
                .borrow_mut()
                .set_time_alert_ns(
                    "reduce-after-entry",
                    5_u64.into(),
                    Some(TimeEventCallback::from(reduce)),
                    Some(false),
                )
                .unwrap();
            engine.py_run(Some(1), Some(11), None, false).unwrap();
            assert_eq!(
                engine.0.kernel().risk_engine.borrow().trading_state(),
                TradingState::Reducing
            );
            py.run(
                c_str!(
                    r#"
check_preview(strategy)
assert strategy.fills == expected, strategy.fills
assert strategy.cache.account(account).balance_total(rub).as_decimal() == 4030
assert strategy.portfolio.is_completely_net_flat()
"#
                ),
                Some(&globals),
                None,
            )
            .unwrap();
            engine.py_dispose();
            globals
                .set_item("BacktestNode", py.get_type::<crate::node::BacktestNode>())
                .unwrap();
            globals
                .set_item(
                    "BacktestRunConfig",
                    py.get_type::<crate::config::BacktestRunConfig>(),
                )
                .unwrap();
            globals.set_item("feed", feed).unwrap();
            globals.set_item("bond", bond).unwrap();
            globals.set_item("config_json", json).unwrap();
            py.run(
                c_str!(
                    r#"
import json
try:
    BacktestRunConfig(id="wrong", venues=[], data=[feed, feed], start=1, end=11,
        bond_strategy=(config_json, bond))
except ValueError as exc:
    assert "single scoped" in str(exc), exc
else:
    raise AssertionError("duplicate bond liquidity feed accepted")

for chunk, sampled, skip, partial in (
    (None, False, False, False),
    (1, False, False, False),
    (None, True, False, False),
    (1, False, True, False),
    (1, False, False, True),
):
    params = json.loads(config_json)
    if skip:
        del params["settlements"][1]
    if sampled:
        params["equity_sampling"] = {"marks": [], "max_age_ns": 1}
    run = BacktestRunConfig(id="bond", venues=[], data=[feed], start=1, end=11,
        bond_strategy=(json.dumps(params), bond), chunk_size=chunk, raise_exception=True, dispose_on_completion=False)
    spec, definition = run.bond_strategy
    assert definition.id == instrument and json.loads(spec) == params
    node = BacktestNode([run])
    node.build()
    routed = BondRoundTrip(cfg)
    routed.partial = partial
    node.add_strategy("bond", routed)
    result, = node.run()
    check_preview(routed)
    if partial:
        assert routed.blocked
        assert routed.fills == [*expected[:2], (8, "1", "1.00 RUB")], routed.fills
        balance = routed.cache.account(account).balance_total(rub).as_decimal()
        assert balance * 100 == 321766, balance
        assert routed.portfolio.closable_bond_positions(instrument, account, routed.strategy_id) == [(routed.pid, 1)]
        assert not routed.portfolio.is_completely_net_flat()
        node.dispose()
        continue
    if skip:
        assert routed.fills == [(4, "2", "1.00 RUB"), (8, "2", "1.00 RUB")], routed.fills
    else:
        assert routed.fills == expected, routed.fills
    assert routed.cache.account(account).balance_total(rub).as_decimal() == 4030
    assert routed.portfolio.is_completely_net_flat()
    if sampled:
        assert result.stats_pnls["RUB"]["PnL (total)"] == 30
    node.dispose()
"#
                ),
                Some(&globals),
                None,
            )
            .unwrap();
            globals.clear();
        });
    }

    #[rstest]
    fn moex_cash_schedule_python_strategy_round_trip(
        #[values(false, true)] implicit: bool,
        #[values(false, true)] funded: bool,
        #[values(false, true)] batched: bool,
        #[values(false, true)] sampled: bool,
    ) {
        use nautilus_model::{
            data::{NautilusDataType, OrderBookDelta, OrderBookDepth, order::BookOrder},
            enums::{AssetClass, BookAction, OrderSide, RecordFlag, TimeInForce},
            financial::{
                CashReason, DatedTerms, ExactMoney, FuturesClearingMark, FuturesClearingSession,
                MarginRates, MoneyTerms, QuoteConvention, VariationFormula,
            },
            identifiers::{InstrumentId, PositionId, StrategyId, Symbol},
            instruments::FuturesContract,
        };
        use nautilus_persistence::{
            backend::parquet::catalog::ParquetDataCatalog, config::DataCatalogConfig,
        };
        use nautilus_trading::python::strategy::PyStrategy;
        use rust_decimal::Decimal;

        use crate::modules::dated_futures_clearing::{
            FuturesStrategyFeePolicy, FuturesStrategyReplayConfig, HistoricalFuturesReplayConfig,
            HistoricalFuturesSamplingConfig,
        };

        Python::initialize();
        let mut engine =
            super::PyBacktestEngine(BacktestEngine::new(BacktestEngineConfig::default()).unwrap());
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        };
        let adjustments = if funded {
            use crate::modules::dated_cash::DatedCashAdjustment;
            [(3_u64, 200), (7, -50)]
                .into_iter()
                .map(|(at, amount)| DatedCashAdjustment {
                    event_id: format!("transfer-{at}"),
                    source_sha256: "d".repeat(64),
                    effective_at: at.into(),
                    available_at: 1_u64.into(),
                    amount: money(amount),
                    reason: CashReason::Transfer,
                })
                .collect()
        } else {
            vec![]
        };
        let end = if sampled { 86_400_000_000_010_u64 } else { 10 };
        let config = FuturesStrategyReplayConfig {
            schema: "nautilus-futures-strategy-replay/v1".into(),
            historical: HistoricalFuturesReplayConfig {
                schema: "nautilus-historical-futures-replay/v1".into(),
                venue,
                dataset: "python-round-trip".into(),
                opening_cash_nanos: money(1000).amount_nanos.to_string(),
                terms: vec![terms],
                fills: vec![],
                option_fills: vec![],
                option_settlements: vec![],
                expiry_settlements: vec![],
                cash_adjustments: adjustments,
                order_actions: vec![],
                fill_orders: std::collections::BTreeMap::new(),
                liquidation_fills: std::collections::BTreeSet::new(),
                cancel_on_margin_call: true,
                equity_sampling: sampled.then(|| HistoricalFuturesSamplingConfig {
                    marks: vec![],
                    fx_marks: vec![],
                    max_age_ns: 0,
                }),
                sessions: vec![FuturesClearingSession {
                    id: "day".into(),
                    at: 5_u64.into(),
                    marks: vec![FuturesClearingMark {
                        perpetual: None,
                        instrument,
                        terms_id: "future".into(),
                        source_sha256: "a".repeat(64),
                        available_at: 5_u64.into(),
                        price: Decimal::from(110),
                        formula,
                    }],
                }],
            },
            strategy_id: StrategyId::from("PY-FUT-001"),
            client_id: None,
            max_depth_age_ns: 0,
            fee_policy: FuturesStrategyFeePolicy {
                source_sha256: "b".repeat(64),
                available_at: 1_u64.into(),
                effective_from: 1_u64.into(),
                effective_to: (end + 90).into(),
                commission_per_contract: money(5),
                formula,
            },
            partial: true,
            liquidate: false,
        };
        let contract = FuturesContract::builder()
            .instrument_id(instrument)
            .raw_symbol(Symbol::from("FUT"))
            .asset_class(AssetClass::Index)
            .underlying(ustr::Ustr::from("INDEX"))
            .activation_ns(1_u64.into())
            .expiration_ns((end + 90).into())
            .currency(currency)
            .price_precision(0)
            .price_increment(Price::from("1"))
            .multiplier(Quantity::from(1))
            .lot_size(Quantity::from(1))
            .ts_event(1_u64.into())
            .ts_init(1_u64.into())
            .build()
            .unwrap();

        Python::attach(|py| {
            let config_json = serde_json::to_string(&config).unwrap();
            engine
                .py_add_futures_strategy_replay_json(
                    py,
                    &config_json,
                    contract.clone().into_py_any(py).unwrap(),
                )
                .unwrap();
            let globals = PyDict::new(py);
            globals
                .set_item("Strategy", py.get_type::<PyStrategy>())
                .unwrap();
            globals.set_item("instrument", instrument).unwrap();
            globals
                .set_item(
                    "position",
                    (!implicit).then(|| PositionId::from("PY-POS-001")),
                )
                .unwrap();
            globals.set_item("buy", OrderSide::Buy).unwrap();
            globals.set_item("sell", OrderSide::Sell).unwrap();
            globals.set_item("gtd", TimeInForce::Gtd).unwrap();
            globals.set_item("quantity", Quantity::from(1)).unwrap();
            globals.set_item("entry_price", Price::from("100")).unwrap();
            globals.set_item("exit_price", Price::from("120")).unwrap();

            py.run(
                c_str!(
                    r#"
class RoundTrip(Strategy):
    def on_start(self):
        self.fills = []
        self.clock.set_time_alert_ns("entry", 2)
        self.clock.set_time_alert_ns("exit", 6)

    def on_time_event(self, event):
        is_entry = event.name == "entry"
        order = self.order_factory.limit(
            instrument, buy if is_entry else sell, quantity,
            entry_price if is_entry else exit_price,
            time_in_force=gtd, expire_time=9,
        )
        self.submit_order(order, position_id=position)

    def on_order_filled(self, event):
        expected = str(position) if position is not None else f"{instrument}-{self.strategy_id}"
        assert str(event.position_id) == expected
        assert self.cache.position_id(event.client_order_id) == event.position_id
        self.fills.append(str(event.trade_id))

strategy = RoundTrip(type("Cfg", (), {"strategy_id": "PY-FUT-001"})())
"#
                ),
                Some(&globals),
                None,
            )
            .unwrap();
            let strategy = globals.get_item("strategy").unwrap().unwrap();
            engine.py_add_strategy(&strategy).unwrap();

            let ask = BookOrder::new(OrderSide::Sell, Price::from("100"), Quantity::from(1), 1);
            let bid = BookOrder::new(OrderSide::Buy, Price::from("120"), Quantity::from(1), 2);
            let flags = if batched { RecordFlag::F_LAST as u8 } else { 0 };
            let mut deltas = vec![
                OrderBookDelta::new(
                    instrument,
                    BookAction::Add,
                    ask,
                    flags,
                    1,
                    4_u64.into(),
                    4_u64.into(),
                ),
                OrderBookDelta::new(
                    instrument,
                    BookAction::Delete,
                    ask,
                    flags,
                    2,
                    7_u64.into(),
                    7_u64.into(),
                ),
                OrderBookDelta::new(
                    instrument,
                    BookAction::Add,
                    bid,
                    flags,
                    3,
                    8_u64.into(),
                    8_u64.into(),
                ),
            ];

            if sampled {
                // Leave no data at midnight and no market event at the final valuation.
                deltas.push(OrderBookDelta::new(
                    instrument,
                    BookAction::Delete,
                    bid,
                    flags,
                    4,
                    (end - 2).into(),
                    (end - 2).into(),
                ));
            }
            let dir = tempfile::tempdir().unwrap();
            let catalog = ParquetDataCatalog::builder()
                .uri(dir.path())
                .build()
                .unwrap();
            catalog.write_to_parquet(&deltas, None, None, None).unwrap();
            let feed = crate::config::BacktestDataConfig::builder()
                .catalog(DataCatalogConfig::new(
                    dir.path().to_str().unwrap().to_owned(),
                    None,
                    None,
                ))
                .data_type(NautilusDataType::OrderBookDelta)
                .instrument_id(instrument)
                .batch_deltas(batched)
                .build()
                .unwrap();
            let last = (sampled && batched).then(|| deltas.pop().unwrap());
            let data = deltas
                .into_iter()
                .map(|delta| delta.into_py_any(py).unwrap())
                .collect();
            engine.py_add_data(py, data, None, true, true).unwrap();

            if sampled {
                let err = engine.py_run(Some(1), None, None, true).unwrap_err();
                assert!(err.to_string().contains("same explicit run end"));
            }

            if let Some(last) = last {
                engine.py_run(Some(1), Some(end), None, true).unwrap();
                engine.py_clear_data();
                engine
                    .py_add_data(py, vec![last.into_py_any(py).unwrap()], None, true, true)
                    .unwrap();

                for changed in [end - 1, end + 1] {
                    let err = engine
                        .py_run(Some(8), Some(changed), None, false)
                        .unwrap_err();
                    assert!(err.to_string().contains("same explicit run end"));
                }
                engine.py_run(Some(8), Some(end), None, false).unwrap();
            } else {
                engine.py_run(Some(1), Some(end), None, false).unwrap();
            }
            let fills: Vec<String> = strategy.getattr("fills").unwrap().extract().unwrap();
            assert_eq!(fills.len(), 2);
            assert!(
                fills
                    .iter()
                    .all(|id| id.starts_with("sim-") && id.len() <= 36)
            );
            assert_ne!(fills[0], fills[1]);
            let wire: serde_json::Value =
                serde_json::from_str(&engine.py_futures_run_reports_json().unwrap()).unwrap();
            let report = &wire["accounts"][0];
            assert_eq!(report["revision"], if funded { "5" } else { "3" });
            let expected = if funded {
                "1340000000000"
            } else {
                "1190000000000"
            };
            assert_eq!(
                report["net_transfers_nanos"],
                if funded { "150000000000" } else { "0" }
            );
            assert_eq!(report["collateral"]["cash_nanos"], expected);
            assert_eq!(report["valuation"]["equity_nanos"], expected);
            py.run(
                c_str!(
                    "assert strategy.portfolio.statistics().pnls['RUB']['PnL (total)'] == 190.0"
                ),
                Some(&globals),
                None,
            )
            .unwrap();
            assert_eq!(report["residual"].as_array().unwrap().len(), 0);
            assert_eq!(report["cash_default"], false);
            if sampled {
                assert_eq!(report["sampled_drawdown"]["samples"], 3);
                assert_eq!(report["sampled_drawdown"]["last_at_ns"], end.to_string());
                assert_eq!(
                    report["sampled_drawdown"]["peak_equity_nanos"],
                    "1190000000000"
                );
            }
            globals.set_item("end_ns", end).unwrap();
            globals
                .set_item("expected", engine.py_futures_run_reports_json().unwrap())
                .unwrap();
            engine.py_dispose();
            globals
                .set_item("BacktestNode", py.get_type::<crate::node::BacktestNode>())
                .unwrap();
            globals
                .set_item(
                    "BacktestRunConfig",
                    py.get_type::<crate::config::BacktestRunConfig>(),
                )
                .unwrap();
            globals.set_item("contract", contract).unwrap();
            let _signals = scheduled_signals(py, &globals, instrument, None, batched);
            globals.set_item("feed", feed).unwrap();
            globals.set_item("config_json", config_json).unwrap();
            py.run(c_str!(r#"
import json

for invalid, message in (
    (dict(historical_futures=json.dumps(json.loads(config_json)["historical"])), "only one scheduled replay"),
    (dict(mixed_checkpoint_at=3), "checkpointing requires"),
    (dict(chunk_size=1), "requires catalog data"),
):
    try:
        BacktestRunConfig(
            venues=[], data=[], start=1, end=10,
            futures_strategy=(config_json, contract), **invalid,
        )
    except ValueError as exc:
        assert message in str(exc), exc
    else:
        raise AssertionError(message)

class ObservedRoundTrip(RoundTrip):
    def on_start(self):
        super().on_start()
        self.events = []
        self.fill_times = []
        self.subscribe_book_depth(instrument, l2, depth=10)
        self.subscribe_quotes(instrument)
        self.subscribe_trades(instrument)
        self.subscribe_bars(signal_bar)
        self.subscribe_instrument_close(instrument)

    def on_book_depth(self, book):
        self.events.append(("depth", book, self.clock.timestamp_ns()))

    def on_quote(self, quote):
        self.events.append(("quote", quote.ts_init))

    def on_trade(self, trade):
        self.events.append(("trade", trade.ts_init))

    def on_bar(self, bar):
        self.events.append(("bar", bar.ts_init))

    def on_instrument_close(self, close):
        self.events.append(("close", close, self.clock.timestamp_ns()))

    def on_order_filled(self, event):
        super().on_order_filled(event)
        self.fill_times.append(self.clock.timestamp_ns())

class PausedRoundTrip(RoundTrip):
    def on_start(self):
        super().on_start()
        self.clock.cancel_timer("exit")
        self.statuses = []
        self.rejections = []
        self.canceled = []
        self.expired = []
        self.subscribe_instrument_status(instrument)

    def on_order_accepted(self, event):
        self.resting = event.client_order_id

    def on_instrument_status(self, event):
        self.statuses.append((event.is_trading, self.clock.timestamp_ns()))
        if not event.is_trading:
            if cancel:
                self.cancel_order(self.resting)
            order = self.order_factory.limit(instrument, buy, quantity, entry_price, time_in_force=gtd, expire_time=9)
            self.submit_order(order, position_id=position)

    def on_order_denied(self, event):
        self.rejections.append(str(event.reason))

    def on_order_expired(self, event):
        self.expired.append(event.ts_event)

    def on_order_canceled(self, event):
        self.canceled.append(event.ts_event)

for chunk, cancel in [(None, False), (1, True)]:
    halted = BacktestRunConfig(
        id="paused", venues=[], data=[feed, status_feed], start=1, end=end_ns,
        futures_strategy=(config_json, contract), chunk_size=chunk, raise_exception=True,
    )
    node = BacktestNode([halted])
    node.build()
    paused = PausedRoundTrip(type("Cfg", (), {"strategy_id": "PY-FUT-001"})())
    node.add_strategy("paused", paused)
    result, = node.run()
    assert paused.statuses == [(False, 3), (True, 5)], paused.statuses
    assert len(paused.rejections) == 1 and "not trading" in paused.rejections[0], paused.rejections
    assert paused.fills == [], paused.fills
    assert paused.canceled == ([3] if cancel else []), paused.canceled
    assert paused.expired == ([] if cancel else [9]), paused.expired
    account = json.loads(result.summary["futures_run_reports_json"])["accounts"][0]
    funded = bool(json.loads(config_json)["historical"].get("cash_adjustments"))
    assert account["residual"] == []
    assert account["collateral"]["cash_nanos"] == ("1150000000000" if funded else "1000000000000"), account
    assert account["net_transfers_nanos"] == ("150000000000" if funded else "0"), account
    node.dispose()

for bad in ([feed, feed], [snapshot_feed], [feed, outside], [feed, internal_bar]):
    try:
        BacktestRunConfig(venues=[], data=bad, start=1, end=end_ns, futures_strategy=(config_json, contract))
    except ValueError as exc:
        assert "L3" in str(exc), exc
    else:
        raise AssertionError("invalid futures feed accepted")

for invalid, reason in [(early_snapshot, "precedes its event"), (undated_snapshot, "missing depth event time"),
                        (settlement_feed, "financial schedule"), (expiry_feed, "financial schedule")]:
    bad = BacktestRunConfig(
        id="unsafe", venues=[], data=[feed, invalid], start=1, end=end_ns,
        futures_strategy=(config_json, contract), chunk_size=1, raise_exception=True,
    )
    node = BacktestNode([bad])
    node.build()
    node.add_strategy("unsafe", RoundTrip(type("Cfg", (), {"strategy_id": "PY-FUT-001"})()))
    try:
        node.run()
    except RuntimeError as exc:
        assert reason in str(exc), exc
    else:
        raise AssertionError("invalid futures observation entered the strategy")
    finally:
        node.dispose()

for chunk_size, observe in ((None, False), (1, False), (None, True), (1, True)):
    data = [feed, *signals, snapshot_feed, close_feed] if observe else [feed]
    run = BacktestRunConfig(
        id="scheduled", venues=[], data=data, start=1, end=end_ns,
        futures_strategy=(config_json, contract), chunk_size=chunk_size, raise_exception=True,
    )
    replay, definition = run.futures_strategy
    assert definition.id == instrument
    assert json.loads(replay) == json.loads(config_json)
    node = BacktestNode([run])
    node.build()
    try:
        node.run()
    except RuntimeError as exc:
        assert "requires its configured strategy" in str(exc), exc
    else:
        raise AssertionError("ran without configured strategy")
    routed = (ObservedRoundTrip if observe else RoundTrip)(type("Cfg", (), {"strategy_id": "PY-FUT-001"})())
    node.add_strategy("scheduled", routed)
    result, = node.run()
    assert len(routed.fills) == 2
    if observe:
        assert routed.fill_times == [4, 8], routed.fill_times
        assert ("depth", visible, 3) in routed.events, routed.events
        assert ("quote", 2) in routed.events, routed.events
        assert ("trade", 3) in routed.events, routed.events
        assert ("bar", 5) in routed.events, routed.events
        assert ("close", session_close, 6) in routed.events, routed.events
    assert result.stats_pnls["RUB"]["PnL (total)"] == 190.0
    assert json.loads(result.summary["futures_run_reports_json"]) == json.loads(expected)
    node.dispose()
"#),Some(&globals),None).unwrap();

            let mut premature: OrderBookDepth = globals
                .get_item("visible")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            premature.ts_event = 4_u64.into();
            let mut preloaded = super::PyBacktestEngine(
                BacktestEngine::new(BacktestEngineConfig::default()).unwrap(),
            );
            preloaded
                .py_add_data(
                    py,
                    vec![premature.into_py_any(py).unwrap()],
                    None,
                    false,
                    true,
                )
                .unwrap();
            preloaded
                .py_add_futures_strategy_replay_json(
                    py,
                    &serde_json::to_string(&config).unwrap(),
                    globals.get_item("contract").unwrap().unwrap().unbind(),
                )
                .unwrap();
            let err = preloaded
                .py_run(Some(1), Some(end), None, false)
                .unwrap_err();
            assert!(err.to_string().contains("precedes its event time"), "{err}");
            preloaded.py_dispose();
            // The embedded strategies retain their module dictionary through callbacks.
            // Release the node and configs before the next test thread runs Python.
            globals.clear();
        });
    }

    #[rstest]
    #[case::tick("TICK")]
    #[case::volume("VOLUME")]
    #[case::value("VALUE")]
    fn test_run_non_time_bar_raises_runtime_error(#[case] aggregation: &str) {
        Python::initialize();

        let mut engine =
            super::PyBacktestEngine(BacktestEngine::new(BacktestEngineConfig::default()).unwrap());
        let config = SimulatedVenueConfig::builder()
            .venue(Venue::from("BINANCE"))
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("1_000_000 USDT")])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        engine.0.add_venue(config).unwrap();
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
        engine.0.add_instrument(&instrument).unwrap();
        let bar_type =
            BarType::from(format!("ETHUSDT-PERP.BINANCE-200-{aggregation}-LAST-EXTERNAL").as_str());

        let bar = Bar::new(
            bar_type,
            Price::from("1500.00"),
            Price::from("1505.00"),
            Price::from("1490.00"),
            Price::from("1502.00"),
            Quantity::from("100.000"),
            1_000_000_000.into(),
            1_000_000_000.into(),
        );
        engine
            .0
            .add_data(vec![Data::Bar(bar)], None, true, true)
            .unwrap();

        let error = engine.py_run(None, None, None, false).unwrap_err();
        engine.0.dispose();

        Python::attach(|py| {
            assert!(error.is_instance_of::<PyRuntimeError>(py));
        });

        assert_eq!(
            error.to_string(),
            format!(
                "RuntimeError: Bar execution requires time-aggregated bars, received {bar_type}"
            )
        );
    }

    #[rstest]
    fn test_pyobject_to_data_accepts_custom_data() {
        Python::initialize();

        Python::attach(|py| {
            let custom = stub_custom_data(2, 42, None, None);
            let obj = custom.into_py_any(py).unwrap();
            let converted = super::pyobject_to_data(py, obj.bind(py)).unwrap();

            let Data::Custom(converted) = converted else {
                panic!("Expected Data::Custom");
            };
            assert_eq!(converted.data_type.type_name(), "StubCustomData");
            assert_eq!(converted.data.ts_init().as_u64(), 2);
        });
    }

    #[rstest]
    fn test_pyobject_to_data_rejects_duck_typed_object() {
        Python::initialize();

        Python::attach(|py| {
            // Mirrors the attribute shape the removed Cython `from_pyobject` path accepted
            let obj = py
                .eval(
                    c_str!(
                        "type('FakeQuote', (), {\
                            'instrument_id': type('I', (), {'value': 'AUD/USD.SIM'})(), \
                            'bid_price': type('P', (), {'raw': 1, 'precision': 5})(), \
                            'ask_price': type('P', (), {'raw': 1, 'precision': 5})(), \
                            'bid_size': type('Q', (), {'raw': 1, 'precision': 0})(), \
                            'ask_size': type('Q', (), {'raw': 1, 'precision': 0})(), \
                            'ts_event': 0, \
                            'ts_init': 0\
                        })()"
                    ),
                    None,
                    None,
                )
                .unwrap();

            let err = super::pyobject_to_data(py, &obj).unwrap_err();

            assert_eq!(
                err.to_string(),
                "TypeError: Cannot convert FakeQuote to Data"
            );
        });
    }

    #[rstest]
    fn test_add_venue_accepts_python_defined_fee_fill_and_margin_models() {
        Python::initialize();

        let mut engine =
            super::PyBacktestEngine(BacktestEngine::new(BacktestEngineConfig::default()).unwrap());
        Python::attach(|py| {
            let locals = PyDict::new(py);
            locals
                .set_item("FeeModel", py.get_type::<PyFeeModel>())
                .unwrap();
            locals
                .set_item("FillModel", py.get_type::<PyFillModel>())
                .unwrap();

            let fill_model = py
                .eval(
                    c_str!(
                        "type('CustomFillModel', (FillModel,), {\
                            'is_limit_filled': lambda self: True, \
                            'is_slipped': lambda self: False\
                        })()"
                    ),
                    None,
                    Some(&locals),
                )
                .unwrap();
            let fee_model = py
                .eval(
                    c_str!(
                        "type('CustomFeeModel', (FeeModel,), {\
                            'get_commission': \
                                lambda self, order, fill_quantity, fill_px, instrument: self.commission\
                        })()"
                    ),
                    None,
                    Some(&locals),
                )
                .unwrap();
            fee_model
                .setattr("commission", Money::from("0 USD").into_py_any(py).unwrap())
                .unwrap();

            locals
                .set_item("initial", Money::from("123.45 USD"))
                .unwrap();
            locals
                .set_item("maintenance", Money::from("67.89 USD"))
                .unwrap();
            let margin_model = py.eval(c_str!("type('Margin', (), {'calculate_initial_margin': lambda self, *args: initial, 'calculate_maintenance_margin': lambda self, *args: maintenance})()"), Some(&locals), None).unwrap();

            engine
                .py_add_venue(
                    Venue::from("SIM"),
                    OmsType::Netting,
                    AccountType::Margin,
                    vec![Money::from("1_000_000 USD")],
                    None::<Currency>,
                    None,
                    None,
                    Some(fill_model.unbind()),
                    Some(fee_model.unbind()),
                    Some(margin_model.unbind()),
                    None,
                    None,
                    BookType::L1_MBP,
                    false,
                    true,
                    true,
                    true,
                    true,
                    false,
                    true,
                    true,
                    false,
                    true,
                    false,
                    true,
                    false,
                    false,
                    false,
                    false,
                    OtoTriggerMode::Partial,
                    None,
                    false,
                    None,
                    true,
                    OrderPriorityResetPolicy::PriceChange,
                    true,
                )
                .unwrap();

            let instrument = InstrumentAny::CurrencyPair(audusd_sim());
            engine.0.add_instrument(&instrument).unwrap();
            engine
                .0
                .add_data(vec![Data::Quote(quote_audusd())], None, true, true)
                .unwrap();
            engine.py_run(None, None, None, false).unwrap();
            let account = engine
                .0
                .kernel()
                .cache
                .borrow()
                .account_for_venue(&Venue::from("SIM"))
                .unwrap()
                .clone();

            let AccountAny::Margin(account) = account else {
                panic!("expected margin account")
            };

            let quantity = Quantity::from(10000);
            let price = Price::from("0.81234");
            assert_eq!(
                account
                    .calculate_initial_margin(&instrument, quantity, price, None)
                    .unwrap(),
                Money::from("123.45 USD")
            );
            assert_eq!(
                account
                    .calculate_maintenance_margin(&instrument, quantity, price, None)
                    .unwrap(),
                Money::from("67.89 USD")
            );
            assert_eq!(engine.0.list_venues(), vec![Venue::from("SIM")]);
        });
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use indexmap::IndexMap;
    use nautilus_model::identifiers::ActorId;
    use nautilus_testkit::{cache::TestCacheDatabaseControl, components::StateActor};
    use pyo3::Python;
    use rstest::rstest;

    use super::PyBacktestEngine;
    use crate::{config::BacktestEngineConfig, engine::BacktestEngine};

    #[rstest]
    fn test_end_continues_after_state_persistence_error() {
        Python::initialize();

        let actor_id = ActorId::from("PY-END-FAIL-SAVE-ACTOR");
        let (database, control) = TestCacheDatabaseControl::create();
        control.set_fail_update_actor(true);
        let config = BacktestEngineConfig {
            save_state: true,
            run_analysis: false,
            ..Default::default()
        };
        let mut engine = PyBacktestEngine(BacktestEngine::new(config).unwrap());
        engine
            .0
            .kernel_mut()
            .cache
            .borrow_mut()
            .set_database(Box::new(database));
        engine
            .0
            .add_actor(StateActor::new(
                actor_id,
                control.clone(),
                IndexMap::from([("state".to_string(), b"value".to_vec())]),
            ))
            .unwrap();
        engine.0.kernel_mut().start();
        engine.0.kernel_mut().start_trader().unwrap();
        engine.0.kernel_mut().stop_trader();

        engine.py_end().unwrap();
        engine.0.dispose();

        assert_eq!(
            control.events(),
            vec![
                "actor.on_start",
                "actor.on_stop",
                "actor.on_save",
                "actor.update:PY-END-FAIL-SAVE-ACTOR",
                "database.close",
            ]
        );
    }
}

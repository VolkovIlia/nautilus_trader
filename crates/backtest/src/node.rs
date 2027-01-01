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

//! Provides a [`BacktestNode`] that orchestrates catalog-driven backtests.

use std::{
    fmt::Debug,
    iter::{Peekable, once},
    mem,
};

use ahash::{AHashMap, AHashSet};
use indexmap::{IndexMap, map::Entry};
use nautilus_common::logging::logger::InheritedLoggingThread;
use nautilus_core::{Params, UnixNanos};
use nautilus_data::replay::{DataIterator, ReplayBatch, ReplayPoll, ReplaySource};
use nautilus_model::{
    data::{
        Data, DataBatch, DataRef, HasTsInit, NautilusDataType, OrderBookDelta, OrderBookDeltas,
    },
    enums::{BookType, RecordFlag},
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};
use nautilus_persistence::{
    backend::default_catalog_factories,
    catalog::{
        factory::{self as catalog_factory, CatalogFactoryRegistry},
        traits::{CatalogInstrumentQuery, CatalogQuery, DataCatalog},
    },
};

use crate::{
    config::{BacktestDataConfig, BacktestRunConfig},
    engine::{BacktestEngine, ReplayDataMetadata},
    result::BacktestResult,
};

/// Orchestrates catalog-driven backtests from run configurations.
///
/// `BacktestNode` connects the catalog with [`BacktestEngine`] to load
/// historical data and run backtests. Supports both oneshot and streaming modes.
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.backtest", unsendable)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.backtest")
)]
pub struct BacktestNode {
    configs: Vec<BacktestRunConfig>,
    catalog_factories: CatalogFactoryRegistry,
    engines: AHashMap<String, BuiltRun>,
    disposed: bool,
}

impl BacktestNode {
    /// Creates a [`BacktestNode`] with the default catalog factory registry.
    ///
    /// Validates that configs are non-empty and internally consistent:
    /// - All data config instrument venues must have a matching venue config.
    /// - L2/L3 book types require order book data in the data configs.
    /// - Data config time ranges must be valid (start <= end).
    ///
    /// # Errors
    ///
    /// Returns an error if `configs` is empty or validation fails.
    pub fn new(configs: Vec<BacktestRunConfig>) -> anyhow::Result<Self> {
        Self::builder(configs).build()
    }

    /// Creates a builder with the default catalog factory registry.
    ///
    /// Validates the run configurations when [`BacktestNodeBuilder::build`] creates the node.
    #[must_use]
    pub fn builder(configs: Vec<BacktestRunConfig>) -> BacktestNodeBuilder {
        let catalog_factories = default_catalog_factories();

        BacktestNodeBuilder {
            configs,
            catalog_factories,
        }
    }

    /// Returns the run configurations.
    #[must_use]
    pub fn configs(&self) -> &[BacktestRunConfig] {
        &self.configs
    }

    /// Builds backtest engines from the run configurations.
    ///
    /// For each config, creates a [`BacktestEngine`], adds venues, and loads
    /// instruments from the catalog. If building a config fails with
    /// [`BacktestRunConfig::raise_exception`] disabled, logs the error and skips that config;
    /// successful return does not guarantee an engine for every config.
    /// A disposed node cannot be built again; create a new node instead.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - This node has been disposed.
    /// - The logging thread belongs to another process.
    /// - Building an engine from a config fails and
    ///   [`BacktestRunConfig::raise_exception`] is enabled for that config.
    pub fn build(&mut self) -> anyhow::Result<()> {
        self.ensure_not_disposed()?;

        for config in &self.configs {
            if self.engines.contains_key(config.id()) {
                continue;
            }

            match build_engine(config, &self.catalog_factories) {
                Ok(engine) => {
                    self.engines.insert(config.id().to_string(), engine);
                }
                Err(e) if e.is::<InheritedLoggingThread>() || config.raise_exception() => {
                    return Err(e);
                }
                Err(e) => {
                    log::error!("Error building backtest '{}': {e:#}", config.id());
                }
            }
        }

        Ok(())
    }

    /// Returns a mutable reference to the engine for the given run config ID.
    #[must_use]
    pub fn get_engine_mut(&mut self, id: &str) -> Option<&mut BacktestEngine> {
        self.engines.get_mut(id).map(|run| &mut run.engine)
    }

    /// Returns a reference to the engine for the given run config ID.
    #[must_use]
    pub fn get_engine(&self, id: &str) -> Option<&BacktestEngine> {
        self.engines.get(id).map(|run| &run.engine)
    }

    /// Returns all created backtest engines.
    #[must_use]
    pub fn get_engines(&self) -> Vec<&BacktestEngine> {
        self.engines.values().map(|run| &run.engine).collect()
    }

    /// Runs all configured backtests and returns results.
    ///
    /// Automatically calls [`build()`](Self::build) if engines have not been created yet.
    /// For each run config, loads data from the catalog and runs the engine.
    /// Supports both oneshot (`chunk_size = None`) and streaming modes.
    /// Configs without a built engine are skipped. If a run fails with
    /// [`BacktestRunConfig::raise_exception`] disabled, logs the error, clears its loaded data,
    /// leaves the engine undisposed, and omits its result. A streaming run that fails to load
    /// data after replaying earlier chunks ends its engine first, stopping the trader and engines.
    /// A node disposed by a completed run or by [`dispose()`](Self::dispose)
    /// cannot run again; create a new node instead.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - This node has been disposed.
    /// - The logging thread belongs to another process when building an engine.
    /// - Building, data loading, or engine execution fails and
    ///   [`BacktestRunConfig::raise_exception`] is enabled for the run config.
    pub fn run(&mut self) -> anyhow::Result<Vec<BacktestResult>> {
        self.ensure_not_disposed()?;

        // Auto-build if not already done
        if self.engines.is_empty() {
            self.build()?;
        }

        let mut results = Vec::new();

        for config in &self.configs {
            let Some(run) = self.engines.get_mut(config.id()) else {
                continue;
            };

            let data_checkpoint = (config.raise_exception() && run.engine.run_id().is_none())
                .then(|| run.engine.checkpoint_replay_data());
            let run_result = validate_scheduled_strategy(&run.engine, config).and_then(|()| {
                match config.chunk_size() {
                    None => run_oneshot(run, config, &self.catalog_factories),
                    Some(chunk_size) => {
                        run_streaming(run, config, chunk_size, &self.catalog_factories)
                    }
                }
            });

            match run_result.and_then(|()| run.engine.try_get_result()) {
                Ok(result) => results.push(result),
                Err(e) => {
                    run.rollback_startup(data_checkpoint)
                        .map_err(|rollback_error| {
                            rollback_error.context(format!(
                                "Failed to restore catalog instruments after {e:#}"
                            ))
                        })?;

                    if config.raise_exception() {
                        return Err(e);
                    }

                    log::error!("Error running backtest '{}': {e:#}", config.id());
                    run.engine.clear_data();
                    continue;
                }
            }

            if config.dispose_on_completion() {
                run.engine.dispose();
                run.pending_instruments.clear();
                self.disposed = true;
            } else {
                run.engine.clear_data();
            }
        }

        Ok(results)
    }

    /// Creates a catalog from a data config using the default factory registry.
    ///
    /// # Errors
    ///
    /// Returns an error if the catalog cannot be created from the URI.
    pub fn load_catalog(config: &BacktestDataConfig) -> anyhow::Result<DataCatalog> {
        create_catalog(config, &default_catalog_factories())
    }

    /// Loads data for a specific data config using the default catalog factory registry.
    ///
    /// # Errors
    ///
    /// Returns an error if catalog creation or data querying fails.
    pub fn load_data_config(
        config: &BacktestDataConfig,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
    ) -> anyhow::Result<Vec<Data>> {
        load_data(
            config,
            start,
            end,
            &default_catalog_factories(),
            QueryMode::Standalone,
        )
    }

    /// Disposes all engines and releases resources.
    /// Subsequent calls to [`run()`](Self::run) or [`build()`](Self::build)
    /// return an error; create a new node to run again.
    pub fn dispose(&mut self) {
        self.disposed = true;

        for run in self.engines.values_mut() {
            run.engine.dispose();
        }
        self.engines.clear();
    }

    fn ensure_not_disposed(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.disposed,
            "BacktestNode has been disposed; create a new BacktestNode to run again"
        );
        Ok(())
    }
}

impl Debug for BacktestNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(BacktestNode))
            .field("configs", &self.configs)
            .field("catalog_factories", &self.catalog_factories.keys())
            .field("engines", &self.engines)
            .field("disposed", &self.disposed)
            .finish()
    }
}

/// Builder for constructing a [`BacktestNode`] with a fluent API.
///
/// Engines are initialized separately by [`BacktestNode::build`] or [`BacktestNode::run`].
pub struct BacktestNodeBuilder {
    configs: Vec<BacktestRunConfig>,
    catalog_factories: CatalogFactoryRegistry,
}

impl BacktestNodeBuilder {
    /// Replaces the catalog factory registry for instrument and replay data loading.
    ///
    /// Use [`nautilus_persistence::backend::extend_catalog_factories`] to retain built-in backends
    /// alongside external factories. Both oneshot and streaming runs use this registry.
    #[must_use]
    pub fn with_catalog_factories(mut self, catalog_factories: CatalogFactoryRegistry) -> Self {
        self.catalog_factories = catalog_factories;
        self
    }

    /// Validates the run configurations and creates the node without initializing its engines.
    ///
    /// # Errors
    ///
    /// Returns an error if `configs` is empty or validation fails.
    pub fn build(self) -> anyhow::Result<BacktestNode> {
        anyhow::ensure!(
            !self.configs.is_empty(),
            "At least one run config is required"
        );
        validate_configs(&self.configs)?;
        Ok(BacktestNode {
            configs: self.configs,
            catalog_factories: self.catalog_factories,
            engines: AHashMap::new(),
            disposed: false,
        })
    }
}

impl Debug for BacktestNodeBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(BacktestNodeBuilder))
            .field("configs", &self.configs)
            .field("catalog_factories", &self.catalog_factories.keys())
            .finish()
    }
}

#[derive(Debug)]
struct BuiltRun {
    engine: BacktestEngine,
    pending_instruments: Vec<InstrumentVersions>,
}

impl BuiltRun {
    fn register_pending_instruments(&mut self, start: Option<UnixNanos>) -> anyhow::Result<()> {
        if self.pending_instruments.is_empty() || self.engine.run_id().is_some() {
            return Ok(());
        }

        let start = self.engine.replay_start(start);
        let instruments = self
            .pending_instruments
            .iter()
            .flat_map(|versions| versions.starting_definitions(Some(start)));

        self.engine.add_starting_instruments(instruments)
    }

    fn rollback_startup(
        &mut self,
        data_checkpoint: Option<ReplayDataMetadata>,
    ) -> anyhow::Result<()> {
        if self.engine.run_id().is_some() {
            return Ok(());
        }

        if let Some(checkpoint) = data_checkpoint {
            self.engine.restore_replay_data(checkpoint);
        }

        if !self.pending_instruments.is_empty() {
            self.engine.rollback_catalog_startup()?;
        }

        Ok(())
    }
}

#[derive(Debug)]
struct InstrumentVersions {
    first: InstrumentAny,
    others: Vec<InstrumentAny>,
}

impl InstrumentVersions {
    fn depends_on_start(&self) -> bool {
        self.others
            .iter()
            .any(|candidate| HasTsInit::ts_init(candidate) != HasTsInit::ts_init(&self.first))
            && self
                .others
                .iter()
                .any(|candidate| !self.first.same_definition(candidate))
    }

    fn starting_definitions(
        &self,
        start: Option<UnixNanos>,
    ) -> impl Iterator<Item = &InstrumentAny> {
        let selected = start.map_or(&self.first, |start| self.starting_at(start));
        let ts_init = HasTsInit::ts_init(selected);
        once(&self.first)
            .chain(&self.others)
            .filter(move |candidate| HasTsInit::ts_init(*candidate) == ts_init)
    }

    fn starting_at(&self, start: UnixNanos) -> &InstrumentAny {
        self.others.iter().fold(&self.first, |current, candidate| {
            let priority = |ts: UnixNanos| (ts > start, ts.as_u64().abs_diff(start.as_u64()));

            if priority(HasTsInit::ts_init(candidate)) < priority(HasTsInit::ts_init(current)) {
                candidate
            } else {
                current
            }
        })
    }
}

fn build_engine(
    config: &BacktestRunConfig,
    catalog_factories: &CatalogFactoryRegistry,
) -> anyhow::Result<BuiltRun> {
    let engine_config = config.engine().clone();
    let mut engine = BacktestEngine::new(engine_config)?;

    if let Some((replay, bond)) = config.bond_strategy() {
        engine.add_bond_strategy_replay(replay.clone(), bond.clone())?;
        return Ok(BuiltRun {
            engine,
            pending_instruments: Vec::new(),
        });
    }

    if let Some((replay, contract)) = config.futures_strategy() {
        engine.add_futures_strategy_replay(replay.clone(), contract.clone())?;
        return Ok(BuiltRun {
            engine,
            pending_instruments: Vec::new(),
        });
    }

    if let Some(replay) = config.historical_futures() {
        engine.add_historical_futures_replay(replay.clone())?;
        return Ok(BuiltRun {
            engine,
            pending_instruments: Vec::new(),
        });
    }

    if let Some(replay) = config.historical_mixed() {
        engine.add_historical_mixed_replay(replay.clone().into_config()?)?;
        return Ok(BuiltRun {
            engine,
            pending_instruments: Vec::new(),
        });
    }

    if let Some((replay, definitions)) = config.mixed_strategy() {
        engine.add_mixed_strategy_replay(replay.clone(), definitions.clone())?;

        if let Some(at) = config.mixed_checkpoint_at() {
            engine.request_mixed_strategy_checkpoint(at)?;
        }
        return Ok(BuiltRun {
            engine,
            pending_instruments: Vec::new(),
        });
    }

    for venue_config in config.venues() {
        let sim_config = venue_config.to_simulated()?;
        engine.add_venue(sim_config)?;
    }

    let start = config.start().or_else(|| {
        config
            .data()
            .iter()
            .map(BacktestDataConfig::start_time)
            .min()
            .flatten()
    });

    let mut definitions = IndexMap::new();

    for data_config in config.data() {
        // A custom identifier scopes a subscription. Tradable definitions come
        // from instrument and market streams, which may use another catalog.
        if let NautilusDataType::Custom { type_name } = data_config.data_type() {
            if matches!(
                type_name.as_str(),
                "MoexFuturesSettlement" | "MoexOptionSettlement"
            ) {
                // A custom-only source can pin a lifetime without registering a
                // tradable instrument. Standalone observation archives remain valid.
                for instrument in load_catalog_instruments(data_config, catalog_factories)? {
                    if let Some(issue) = engine.contract_windows.check_definition(&instrument)? {
                        engine.contract_windows.insert(instrument.id(), issue);
                    }
                }
            }
            continue;
        }

        let mut moex = Vec::new();

        for instrument in load_catalog_instruments(data_config, catalog_factories)? {
            if instrument.id().venue.as_str() == "MOEX" {
                moex.push(instrument);
                continue;
            }

            match definitions.entry(instrument.id()) {
                Entry::Vacant(entry) => {
                    entry.insert(InstrumentVersions {
                        first: instrument,
                        others: Vec::new(),
                    });
                }
                Entry::Occupied(mut entry) => entry.get_mut().others.push(instrument),
            }
        }

        if moex.is_empty() {
            continue;
        }

        // Quote and trade configs also read instrument metadata. Only a complete
        // definition stream from this catalog can supply subsequent revisions.
        let mut replay_ids = AHashSet::new();
        let mut replay_all = false;

        for stream in config.data().iter().filter(|source| {
            *source.data_type() == NautilusDataType::Instrument
                && source.catalog() == data_config.catalog()
                && source.filter_expr().is_none()
                && max_opt(source.start_time(), start) == start
                && min_opt(source.end_time(), config.end()) == config.end()
        }) {
            let ids = stream.get_instrument_ids()?;
            replay_all |= ids.is_empty();
            replay_ids.extend(ids);
        }
        let mut versions = IndexMap::new();

        for instrument in &moex {
            let id = instrument.id();

            if replay_all || replay_ids.contains(&id) {
                versions.entry(id).or_insert_with(Vec::new).push(instrument);
            } else {
                engine.add_instrument(instrument)?;
            }
        }

        for (id, mut records) in versions {
            let seed = initial_definition(&mut records, start, config.end())
                .map_err(|e| anyhow::anyhow!("Cannot initialize {id}: {e}"))?;
            engine.add_instrument(seed)?;
        }
    }

    let mut pending_instruments = Vec::new();
    let start = config.start();
    for versions in definitions.into_values() {
        if start.is_none() && versions.depends_on_start() {
            // Expose a definition for setup before registering the definitively selected one
            let provisional = versions.starting_at(UnixNanos::default());
            engine
                .kernel()
                .cache()
                .borrow_mut()
                .add_instrument(provisional.clone())?;
            pending_instruments.push(versions);
        } else {
            versions
                .starting_definitions(start)
                .try_for_each(|instrument| engine.add_instrument(instrument))?;
        }
    }

    Ok(BuiltRun {
        engine,
        pending_instruments,
    })
}

fn load_catalog_instruments(
    config: &BacktestDataConfig,
    catalog_factories: &CatalogFactoryRegistry,
) -> anyhow::Result<Vec<InstrumentAny>> {
    let mut catalog = create_catalog(config, catalog_factories)?;
    let ids: Vec<_> = config
        .get_instrument_ids()?
        .iter()
        .map(ToString::to_string)
        .collect();
    let query = CatalogInstrumentQuery::new()
        .with_instrument_ids((!ids.is_empty()).then_some(ids))
        .with_instrument_type(config.instrument_type());
    let instruments = catalog.instruments(&query)?;

    if let Some(ids) = query.instrument_ids
        && instruments.is_empty()
        && !matches!(config.data_type(), NautilusDataType::Custom { .. })
    {
        anyhow::bail!(
            "No instruments found in catalog for requested IDs: [{}]",
            ids.join(", ")
        );
    }

    Ok(instruments)
}

fn initial_definition<'a>(
    records: &mut [&'a InstrumentAny],
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
) -> anyhow::Result<&'a InstrumentAny> {
    records.sort_by_key(|record| HasTsInit::ts_init(*record));
    let available =
        records.partition_point(|record| end.is_none_or(|t| HasTsInit::ts_init(*record) <= t));
    let records = &records[..available];
    let seed = match start {
        Some(t) => records
            .iter()
            .rfind(|record| HasTsInit::ts_init(**record) <= t),
        None => {
            // Different IDs can have different first observations. Without
            // a common lower bound, even the earliest revision may be future data.
            anyhow::ensure!(
                records
                    .windows(2)
                    .all(|pair| pair[0].same_definition(pair[1])),
                "instrument revisions require a bounded run start"
            );
            records.first()
        }
    }
    .ok_or_else(|| anyhow::anyhow!("no instrument definition available at run start"))?;
    for pair in records.windows(2) {
        anyhow::ensure!(
            HasTsInit::ts_init(pair[0]) != HasTsInit::ts_init(pair[1])
                || pair[0].same_definition(pair[1]),
            "conflicting instrument definitions at {}",
            HasTsInit::ts_init(pair[0])
        );
    }
    Ok(seed)
}

fn validate_configs(configs: &[BacktestRunConfig]) -> anyhow::Result<()> {
    // Kernel initialization sets a thread-local MessageBus that can only be
    // initialized once per thread, so multiple engines cannot coexist
    anyhow::ensure!(
        configs.len() <= 1,
        "Only one run config per BacktestNode is supported \
         (kernel MessageBus is a thread-local singleton)"
    );

    for config in configs {
        validate_data_configs(config)?;
        validate_venue_data(config)?;
    }

    Ok(())
}

fn validate_data_configs(config: &BacktestRunConfig) -> anyhow::Result<()> {
    let venue_names: Vec<String> = config
        .venues()
        .iter()
        .map(|v| v.name().to_string())
        .collect();

    for data_config in config.data() {
        if let (Some(start), Some(end)) = (data_config.start_time(), data_config.end_time()) {
            anyhow::ensure!(
                start <= end,
                "Data config start_time ({start}) must be <= end_time ({end})"
            );
        }

        for instrument_id in data_config.get_instrument_ids()? {
            let venue = instrument_id.venue.to_string();
            anyhow::ensure!(
                venue_names.contains(&venue)
                    || config
                        .bond_strategy()
                        .is_some_and(|(_, bond)| bond.id() == instrument_id)
                    || config
                        .futures_strategy()
                        .is_some_and(|(_, contract)| contract.id() == instrument_id)
                    || config
                        .mixed_strategy()
                        .is_some_and(|(replay, _)| replay.historical.venue == instrument_id.venue),
                "No venue config found for venue '{venue}' (required by instrument {instrument_id})"
            );
        }
    }

    Ok(())
}

fn validate_venue_data(config: &BacktestRunConfig) -> anyhow::Result<()> {
    for venue_config in config.venues() {
        let needs_book_data = matches!(
            venue_config.book_type(),
            BookType::L2_MBP | BookType::L3_MBO
        );

        if !needs_book_data {
            continue;
        }

        let venue_name = venue_config.name().to_string();

        let has_book_data = config.data().iter().any(|dc| {
            let is_book_type = matches!(
                dc.data_type(),
                NautilusDataType::OrderBookDelta | NautilusDataType::OrderBookDepth
            );

            if !is_book_type {
                return false;
            }

            // Unfiltered config (no instrument filter) covers all venues
            let ids = dc.get_instrument_ids().unwrap_or_default();
            ids.is_empty() || ids.iter().any(|id| id.venue.to_string() == venue_name)
        });

        anyhow::ensure!(
            has_book_data,
            "Venue '{venue_name}' has book_type {:?} but no order book data configured",
            venue_config.book_type()
        );
    }
    Ok(())
}

fn validate_scheduled_strategy(
    engine: &BacktestEngine,
    config: &BacktestRunConfig,
) -> anyhow::Result<()> {
    if let Some((replay, _)) = config.bond_strategy() {
        anyhow::ensure!(
            engine.kernel().trader.borrow().strategy_ids() == [replay.strategy_id],
            "scheduled bond replay requires its configured strategy"
        );
    }

    if let Some((replay, _)) = config.futures_strategy() {
        anyhow::ensure!(
            engine.kernel().trader.borrow().strategy_ids() == [replay.strategy_id],
            "scheduled futures replay requires its configured strategy"
        );
    }

    if config.historical_futures().is_some() || config.historical_mixed().is_some() {
        anyhow::ensure!(
            engine.kernel().trader.borrow().strategy_ids().is_empty(),
            "historical replay does not accept strategies"
        );
    }

    if let Some((replay, _)) = config.mixed_strategy() {
        anyhow::ensure!(
            engine.kernel().trader.borrow().strategy_ids() == [replay.strategy_id],
            "scheduled mixed replay requires its configured strategy"
        );
    }

    Ok(())
}

fn run_oneshot(
    run: &mut BuiltRun,
    config: &BacktestRunConfig,
    catalog_factories: &CatalogFactoryRegistry,
) -> anyhow::Result<()> {
    if let Some(resume) = config.mixed_resume() {
        return run.engine.resume_configured_mixed_strategy(
            resume,
            config
                .start()
                .ok_or_else(|| anyhow::anyhow!("missing recovery start"))?,
            config
                .end()
                .ok_or_else(|| anyhow::anyhow!("missing recovery end"))?,
            config.id().to_owned(),
        );
    }

    let mut trades = Vec::new();

    for data_config in config.data() {
        let data = load_data(
            data_config,
            config.start(),
            config.end(),
            catalog_factories,
            QueryMode::Replay,
        )?;

        if data.is_empty() {
            log::warn!("No data found for config: {:?}", data_config.data_type());
            continue;
        }

        if config.sort_trade_ties_by_event() {
            trades.extend(data);
        } else {
            run.engine
                .add_data(data, data_config.client_id(), false, false)?;
        }
    }

    if !trades.is_empty() {
        sort_trade_ties(&mut trades)?;
        run.engine.add_data(trades, None, false, false)?;
    }

    run.register_pending_instruments(config.start())?;
    run.engine.sort_data();
    run.engine.run(
        config.start(),
        config.end(),
        Some(config.id().to_string()),
        false,
    )
}

// Stable ordering preserves catalog configuration and source order for
// simultaneous executions. The run configuration restricts this to trades.
fn sort_trade_ties(data: &mut [Data]) -> anyhow::Result<()> {
    anyhow::ensure!(
        data.iter().all(|item| matches!(item, Data::Trade(_))),
        "trade catalog returned non-trade data",
    );

    data.sort_by_key(|item| match item {
        Data::Trade(trade) => (trade.ts_init, trade.ts_event),
        _ => unreachable!("validated trade-only catalog"),
    });
    Ok(())
}

fn run_streaming(
    run: &mut BuiltRun,
    config: &BacktestRunConfig,
    chunk_size: usize,
    catalog_factories: &CatalogFactoryRegistry,
) -> anyhow::Result<()> {
    let data_configs = config.data();

    // Equal timestamps and incomplete book frames can extend beyond the target chunk size
    let mut catalogs = data_configs
        .iter()
        .map(|config| create_catalog(config, catalog_factories))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let windows = run.engine.contract_windows.clone();
    let mut queued_books = AHashSet::new();
    let mut streams = Vec::with_capacity(catalogs.len());
    let (start, end) = (config.start(), config.end());

    for (index, (catalog, data_config)) in catalogs.iter_mut().zip(data_configs).enumerate() {
        let result: Box<dyn Iterator<Item = anyhow::Result<ReplayBatch>>> =
            if batches_book_deltas(data_config) {
                let rows = dispatch_query(catalog, data_config, start, end, QueryMode::Replay)?;

                Box::new(rows.map(|item| {
                    item.map(|data| match data {
                        Data::BookDeltas(deltas) => ReplayBatch::from_book_deltas(deltas),
                        _ => unreachable!("delta query yields assembled book events"),
                    })
                }))
            } else {
                let batches = dispatch_batch_query(
                    catalog,
                    data_config,
                    start,
                    end,
                    QueryMode::Replay,
                    matches!(data_config.data_type(), NautilusDataType::Custom { .. })
                        .then_some(chunk_size),
                )?;
                Box::new(batches.map(|item| item.map(ReplayBatch::Typed)))
            };

        let mut stream = result.peekable();

        match stream.peek() {
            Some(Ok(batch)) => {
                // A trade or quote can precede the first book by several chunks.
                // Count only instruments actually present in the buffered book rows.
                match batch {
                    ReplayBatch::Typed(batch)
                        if matches!(
                            batch,
                            DataBatch::BookDepth(_)
                                | DataBatch::BookDelta(_)
                                | DataBatch::BookDeltas(_)
                        ) =>
                    {
                        for i in 0..batch.len() {
                            if let Some(row) = batch.get(i)
                                && windows.includes(row)?
                            {
                                queued_books.insert(row.instrument_id());
                            }
                        }
                    }
                    ReplayBatch::BookDeltas {
                        data: Some(rows), ..
                    } if windows.includes(DataRef::BookDeltas(rows))? => {
                        queued_books.insert(rows.instrument_id);
                    }
                    _ => {}
                }
                streams.push((
                    format!("config {index} ({:?})", data_config.data_type()),
                    stream,
                ));
            }
            // Surface a failed query in config order, before opening later ones
            Some(Err(_)) => {
                stream.next().transpose()?;
            }
            None => log::warn!("No data found for config: {:?}", data_config.data_type()),
        }
    }

    // Remove other issues before they can set chunk boundaries or advance the clock.
    let merged = merge_streams(streams)?
        .filter_map(|row| {
            row.and_then(|data| Ok(windows.includes(DataRef::from(&data))?.then_some(data)))
                .transpose()
        })
        .peekable();
    stream_chunks(run, config, merged, chunk_size, |id| {
        if queued_books.contains(&id) {
            return Ok(true);
        }

        // A multi-instrument stream may start with another instrument's book.
        // Probe just this ID under the original time and row filters.
        for data in data_configs {
            if !matches!(
                data.data_type(),
                NautilusDataType::OrderBookDepth | NautilusDataType::OrderBookDelta
            ) {
                continue;
            }
            let ids = data.get_instrument_ids()?;

            if (ids.len() == 1 && windows.is_empty()) || (!ids.is_empty() && !ids.contains(&id)) {
                continue;
            }
            let mut catalog = create_catalog(data, catalog_factories)?;
            let query = build_catalog_query(data, start, end, QueryMode::Replay)
                .with_identifiers(Some(vec![id.to_string()]));
            let mut session = catalog.query_batch_session(&query, Some(1))?;

            while let Some(batch) = session.next_batch()? {
                for row in (0..batch.len()).filter_map(|index| batch.get(index)) {
                    anyhow::ensure!(
                        row.is_order_book_data() && row.instrument_id() == id,
                        "unexpected book query result"
                    );

                    if windows.includes(row)? {
                        queued_books.insert(id);
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    })
}

fn merge_streams<I: Iterator<Item = anyhow::Result<ReplayBatch>> + 'static>(
    streams: Vec<(String, I)>,
) -> anyhow::Result<impl Iterator<Item = anyhow::Result<Data>>> {
    let mut iterator = DataIterator::new();
    for (name, stream) in streams {
        iterator.add_source(&name, Box::new(BatchSource(stream)), true)?;
    }

    let mut failed = false;
    Ok(std::iter::from_fn(move || {
        if failed {
            return None;
        }

        match iterator.next_stream_item() {
            Ok(ReplayPoll::Ready((data, _))) => Some(Ok(data)),
            Ok(ReplayPoll::Complete) => None,
            Err(e) => {
                failed = true;
                Some(Err(e))
            }
            Ok(ReplayPoll::Pending { .. }) => {
                failed = true;
                Some(Err(anyhow::anyhow!(
                    "Synchronous replay source returned Pending"
                )))
            }
        }
    }))
}

struct BatchSource<I>(I);

impl<I: Iterator<Item = anyhow::Result<ReplayBatch>>> ReplaySource for BatchSource<I> {
    fn poll_batch(&mut self) -> anyhow::Result<ReplayPoll<ReplayBatch>> {
        self.0.next().transpose().map(|batch| match batch {
            Some(batch) => ReplayPoll::Ready(batch),
            None => ReplayPoll::Complete,
        })
    }
}

// Feeds data from an iterator to the engine in timestamp-aligned chunks.
// Each chunk contains up to `chunk_size` events, extended to include all
// events sharing the boundary timestamp so timers flush correctly.
fn stream_chunks<I: Iterator<Item = anyhow::Result<Data>>>(
    run: &mut BuiltRun,
    config: &BacktestRunConfig,
    mut iter: Peekable<I>,
    chunk_size: usize,
    mut book_available: impl FnMut(InstrumentId) -> anyhow::Result<bool>,
) -> anyhow::Result<()> {
    let scheduled = config.bond_strategy().is_some()
        || config.mixed_strategy().is_some()
        || config.futures_strategy().is_some();
    let mut next_start = config.start();
    let mut started = false;
    let mut preloaded = run
        .engine
        .has_replay_data()
        .then(|| run.engine.checkpoint_replay_data());

    loop {
        let end = if iter.peek().is_some() {
            let mut chunk = take_aligned_chunk(&mut iter, chunk_size)
                .map_err(|e| end_after_load_failure(&mut run.engine, started, e))?;

            if config.sort_trade_ties_by_event() {
                sort_trade_ties(&mut chunk)
                    .map_err(|e| end_after_load_failure(&mut run.engine, started, e))?;
            }

            let end = if iter.peek().is_none() {
                config.end()
            } else {
                chunk.last().map(HasTsInit::ts_init)
            };

            run.engine
                .add_data(chunk, None, false, true)
                .map_err(|e| end_after_load_failure(&mut run.engine, started, e))?;
            end
        } else if !started && (scheduled || run.engine.has_replay_data()) {
            run.engine.sort_data();
            config.end()
        } else {
            break;
        };

        if !started {
            run.register_pending_instruments(next_start)?;
        }

        run.engine
            .check_streaming_books(&mut book_available)
            .map_err(|e| end_after_load_failure(&mut run.engine, started, e))?;

        let engine = &mut run.engine;
        // Scheduled modules register deadlines for the full horizon at startup.
        let horizon = if scheduled { config.end() } else { end };
        let finalize = scheduled && iter.peek().is_none();

        if let Err(e) = engine.run(
            next_start,
            horizon,
            Some(config.id().to_string()),
            !finalize,
        ) {
            match engine.run_id() {
                _ if engine.catalog_read_timed_out() => engine.clear_data(),
                Some(_) => engine.clear_replayed_chunk(&mut preloaded),
                None => {}
            }

            return Err(e);
        }

        let shutdown = engine.kernel().is_shutdown_requested();
        if shutdown || iter.peek().is_none() {
            engine.clear_data();
        } else {
            engine.clear_replayed_chunk(&mut preloaded);
        }

        if finalize {
            return Ok(());
        }
        started = true;

        // A shutdown request during the chunk already triggered end() inside
        // engine.run(); stop loading further chunks so later data is not processed
        if shutdown {
            return Ok(());
        }

        // Carry forward the end timestamp so the next chunk's run_impl
        // sets clocks contiguously and processes gap timers correctly
        next_start = end;
    }

    run.engine.end()
}

// Ends an engine that earlier chunks started, so a failure to load later data still stops the
// trader and engines; the load failure stays the reported error
fn end_after_load_failure(
    engine: &mut BacktestEngine,
    started: bool,
    error: anyhow::Error,
) -> anyhow::Error {
    engine.discard_mixed_checkpoint();
    if started && let Err(e) = engine.end() {
        log::error!("Failed to end backtest after a data load failure: {e:#}");
    }
    error
}

// Takes up to `chunk_size` items, then extends to include all remaining
// items sharing the boundary timestamp to avoid splitting same-ts events.
fn take_aligned_chunk<I: Iterator<Item = anyhow::Result<Data>>>(
    iter: &mut Peekable<I>,
    chunk_size: usize,
) -> anyhow::Result<Vec<Data>> {
    let mut chunk = Vec::with_capacity(chunk_size);

    for _ in 0..chunk_size {
        match iter.next() {
            Some(item) => chunk.push(item?),
            None => return Ok(chunk),
        }
    }

    if let Some(boundary_ts) = chunk.last().map(HasTsInit::ts_init) {
        // A failing item ends the extension and surfaces on the next chunk
        while let Some(item) = iter.next_if(|item| {
            item.as_ref()
                .is_ok_and(|data| data.ts_init() == boundary_ts)
        }) {
            chunk.push(item?);
        }
    }

    Ok(chunk)
}

fn create_catalog(
    config: &BacktestDataConfig,
    catalog_factories: &CatalogFactoryRegistry,
) -> anyhow::Result<DataCatalog> {
    let catalog_config = config.catalog();
    catalog_factory::create_catalog(
        catalog_config.catalog_backend(),
        &catalog_config.connect_config(),
        catalog_factories,
    )
}

fn load_data(
    config: &BacktestDataConfig,
    run_start: Option<UnixNanos>,
    run_end: Option<UnixNanos>,
    catalog_factories: &CatalogFactoryRegistry,
    mode: QueryMode,
) -> anyhow::Result<Vec<Data>> {
    let mut catalog = create_catalog(config, catalog_factories)?;
    let result = dispatch_query(&mut catalog, config, run_start, run_end, mode)?;
    result.collect::<Result<Vec<_>, _>>()
}

fn dispatch_query(
    catalog: &mut DataCatalog,
    config: &BacktestDataConfig,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
    mode: QueryMode,
) -> anyhow::Result<Box<dyn Iterator<Item = anyhow::Result<Data>>>> {
    let batches = dispatch_batch_query(catalog, config, start, end, mode, None)?;

    let rows = batches
        .map(|batch| batch.map(|batch| batch.to_data_vec_for_compat()))
        .flat_map(|batch| match batch {
            Ok(rows) => rows.into_iter().map(Ok).collect::<Vec<_>>(),
            Err(e) => vec![Err(e)],
        });

    if batches_book_deltas(config) {
        return Ok(Box::new(BookDeltasBatcher::new(rows)));
    }

    Ok(Box::new(rows))
}

#[derive(Clone, Copy)]
enum QueryMode {
    Standalone,
    Replay,
}

fn build_catalog_query(
    config: &BacktestDataConfig,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
    mode: QueryMode,
) -> CatalogQuery {
    let mut query = CatalogQuery::new(config.data_type().clone())
        .with_identifiers(config.query_identifiers())
        .with_instrument_type(config.instrument_type())
        .with_range(
            max_opt(config.start_time(), start),
            min_opt(config.end_time(), end),
        )
        .with_where_clause(config.filter_expr().map(str::to_string));

    let mut params = config.params().map_or_default(|params| (**params).clone());
    params.insert(
        "optimize_file_loading".to_string(),
        config.optimize_file_loading().into(),
    );

    if matches!(mode, QueryMode::Replay) && *config.data_type() == NautilusDataType::Instrument {
        // Instrument queries can otherwise return a definition from before the range
        params.insert("only_last".to_string(), false.into());
    }

    query.params = Some(Params::new(params));
    query
}

fn dispatch_batch_query(
    catalog: &mut DataCatalog,
    config: &BacktestDataConfig,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
    mode: QueryMode,
    chunk_size: Option<usize>,
) -> anyhow::Result<impl Iterator<Item = anyhow::Result<DataBatch>> + use<>> {
    catalog.reset_session();
    let query = build_catalog_query(config, start, end, mode);
    let start = max_opt(config.start_time(), start);
    let mut session = catalog.query_batch_session(&query, chunk_size)?;
    let mut failed = false;
    Ok(std::iter::from_fn(move || {
        if failed {
            return None;
        }

        loop {
            match session.next_batch() {
                Ok(Some(batch)) if batch.is_empty() => {}
                // Catalog queries can return a prior snapshot for IDs without
                // updates in range. It belongs to initialization only.
                Ok(Some(DataBatch::Instrument(records)))
                    if matches!(mode, QueryMode::Replay) && start.is_some() =>
                {
                    let first =
                        records.partition_point(|record| Some(HasTsInit::ts_init(record)) < start);
                    if first == 0 {
                        return Some(Ok(DataBatch::Instrument(records)));
                    }

                    if first < records.len() {
                        return Some(Ok(DataBatch::Instrument(records[first..].to_vec().into())));
                    }
                }
                Ok(batch) => return batch.map(Ok),
                Err(e) => {
                    failed = true;
                    return Some(Err(e));
                }
            }
        }
    }))
}

fn batches_book_deltas(config: &BacktestDataConfig) -> bool {
    config.batch_deltas() && *config.data_type() == NautilusDataType::OrderBookDelta
}

fn max_opt(a: Option<UnixNanos>, b: Option<UnixNanos>) -> Option<UnixNanos> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn min_opt(a: Option<UnixNanos>, b: Option<UnixNanos>) -> Option<UnixNanos> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

// Regroups flat catalog deltas into `OrderBookDeltas` closed by `F_LAST`, so the engine applies
// each book event at once. Each instrument keeps its own pending group because a multi-instrument
// query interleaves rows by `ts_init`; a group replays at its closing delta, preserving that order.
struct BookDeltasBatcher<I> {
    rows: I,
    pending: AHashMap<InstrumentId, Vec<OrderBookDelta>>,
    finished: bool,
}

impl<I> BookDeltasBatcher<I> {
    fn new(rows: I) -> Self {
        Self {
            rows,
            pending: AHashMap::new(),
            finished: false,
        }
    }
}

impl<I: Iterator<Item = anyhow::Result<Data>>> Iterator for BookDeltasBatcher<I> {
    type Item = anyhow::Result<Data>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }

        loop {
            match self.rows.next() {
                Some(Ok(Data::BookDelta(delta))) => {
                    let group = self.pending.entry(delta.instrument_id).or_default();
                    group.push(delta);

                    if RecordFlag::F_LAST.matches(delta.flags) {
                        let deltas = mem::replace(group, Vec::with_capacity(group.len()));
                        let deltas = OrderBookDeltas::new_checked(delta.instrument_id, deltas);
                        return Some(deltas.map(|deltas| Data::BookDeltas(Box::new(deltas))));
                    }
                }
                Some(item) => {
                    // A failed query must not flush its pending groups as complete events
                    if item.is_err() {
                        self.finished = true;
                    }
                    return Some(item);
                }
                None => {
                    self.finished = true;
                    return unterminated_deltas_error(&self.pending).map(Err);
                }
            }
        }
    }
}

fn unterminated_deltas_error(
    pending: &AHashMap<InstrumentId, Vec<OrderBookDelta>>,
) -> Option<anyhow::Error> {
    let mut groups: Vec<_> = pending
        .iter()
        .filter_map(|(instrument_id, group)| {
            let first = group.first()?.ts_init;
            let last = group.last()?.ts_init;
            Some((*instrument_id, group.len(), first, last))
        })
        .collect();

    if groups.is_empty() {
        return None;
    }

    groups.sort_unstable_by_key(|(instrument_id, ..)| *instrument_id);
    let details = groups
        .iter()
        .map(|(instrument_id, count, first, last)| {
            format!("{instrument_id} ({count} pending, ts_init {first} to {last})")
        })
        .collect::<Vec<_>>()
        .join(", ");

    Some(anyhow::anyhow!(
        "Order book deltas end without an `F_LAST` delta for {details}; \
         set `batch_deltas` to false to replay individual deltas"
    ))
}

#[cfg(test)]
mod tests {
    use nautilus_common::component::Component;
    use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
    #[cfg(feature = "defi")]
    use nautilus_model::defi::{
        DefiData,
        data::block::BlockPosition,
        pool_analysis::snapshot::{PoolAnalytics, PoolSnapshot, PoolState},
    };
    use nautilus_model::{
        data::{BookOrder, QuoteTick, TradeTick},
        enums::{AccountType, AggressorSide, BookAction, OmsType, OrderSide},
        identifiers::{InstrumentId, TradeId, Venue},
        instruments::NautilusInstrumentType,
        types::{Money, Price, Quantity},
    };
    use nautilus_persistence::config::DataCatalogConfig;
    #[cfg(feature = "python")]
    use pyo3::{ffi::c_str, prelude::*, types::PyDict};
    use rstest::rstest;

    use super::*;
    use crate::{
        config::{
            BacktestEngineConfig, BacktestVenueConfig, MAX_BACKTEST_CHUNK_SIZE,
            SimulatedVenueConfig,
        },
        modules::{
            AccountAdjustmentOutcome, ExchangeContext, SimulationModule, SimulationModuleHandle,
            SimulationModuleResult,
        },
    };
    #[cfg(feature = "python")]
    use crate::{
        modules::SimulationModuleAny,
        python::modules::{PySimulationModule, PythonSimulationModule},
    };

    #[rstest]
    fn initial_definition_rejects_ambiguous_revisions_only_in_scope() {
        let mut pair = nautilus_model::instruments::stubs::audusd_sim();
        pair.ts_init = UnixNanos::from(10);
        let first = InstrumentAny::CurrencyPair(pair.clone());
        pair.ts_init = UnixNanos::from(20);
        let next = InstrumentAny::CurrencyPair(pair.clone());
        pair.margin_init += rust_decimal::Decimal::ONE;
        let conflict = InstrumentAny::CurrencyPair(pair);
        let mut records = [&next, &first, &conflict];
        let seed = initial_definition(&mut records, None, Some(UnixNanos::from(19))).unwrap();
        assert_eq!(HasTsInit::ts_init(seed), UnixNanos::from(10));
        assert!(initial_definition(&mut records, Some(UnixNanos::from(10)), None).is_err());
    }

    fn quote(ts_init: u64) -> Data {
        Data::Quote(QuoteTick::new(
            InstrumentId::from("EUR/USD.SIM"),
            Price::from("1.0001"),
            Price::from("1.0002"),
            Quantity::from("100"),
            Quantity::from("100"),
            UnixNanos::from(ts_init),
            UnixNanos::from(ts_init),
        ))
    }

    fn trade(ts_init: u64) -> Data {
        Data::Trade(TradeTick::new(
            InstrumentId::from("EUR/USD.SIM"),
            Price::from("1.0001"),
            Quantity::from("100"),
            AggressorSide::Buy,
            TradeId::from("T-1"),
            UnixNanos::from(ts_init),
            UnixNanos::from(ts_init),
        ))
    }

    fn stream_failure() -> anyhow::Error {
        anyhow::anyhow!("injected stream failure")
    }

    fn row_batch(data: &Data) -> ReplayBatch {
        let batch = match data {
            Data::Quote(quote) => DataBatch::Quote(vec![*quote].into()),
            Data::Trade(trade) => DataBatch::Trade(vec![*trade].into()),
            _ => panic!("expected a quote or trade fixture"),
        };

        ReplayBatch::Typed(batch)
    }

    fn merge_rows<I: Iterator<Item = anyhow::Result<Data>> + 'static>(
        streams: Vec<Peekable<I>>,
    ) -> impl Iterator<Item = anyhow::Result<Data>> {
        let batches = streams
            .into_iter()
            .map(|stream| stream.map(|item| item.map(|data| row_batch(&data))))
            .collect();
        merge_batches(batches).expect("initial batches must load")
    }

    fn merge_batches<I: Iterator<Item = anyhow::Result<ReplayBatch>> + 'static>(
        streams: Vec<I>,
    ) -> anyhow::Result<impl Iterator<Item = anyhow::Result<Data>>> {
        merge_streams(
            streams
                .into_iter()
                .enumerate()
                .map(|(index, stream)| (index.to_string(), stream))
                .collect(),
        )
    }

    #[derive(Debug)]
    struct FailingDiagnosticsModule;

    impl SimulationModule for FailingDiagnosticsModule {
        fn pre_process(&self, _data: &Data) -> anyhow::Result<()> {
            Ok(())
        }

        fn process(
            &self,
            _ts_now: UnixNanos,
            _ctx: &ExchangeContext,
        ) -> anyhow::Result<SimulationModuleResult> {
            Ok(SimulationModuleResult::NotReady)
        }

        fn acknowledge(&self, _outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
            Ok(())
        }

        fn log_diagnostics(&self) -> anyhow::Result<()> {
            anyhow::bail!("diagnostics failure")
        }

        fn reset(&self) -> anyhow::Result<()> {
            Ok(())
        }
    }

    fn book_delta(instrument_id: &str, flags: u8, sequence: u64, ts_init: u64) -> OrderBookDelta {
        OrderBookDelta::new(
            InstrumentId::from(instrument_id),
            BookAction::Add,
            BookOrder::new(
                OrderSide::Buy,
                Price::from("1.0000"),
                Quantity::from("100"),
                sequence,
            ),
            flags,
            sequence,
            UnixNanos::from(ts_init - 1),
            UnixNanos::from(ts_init),
        )
    }

    fn batch_book_deltas(deltas: &[OrderBookDelta]) -> Vec<Data> {
        BookDeltasBatcher::new(deltas.iter().map(|delta| Ok(Data::BookDelta(*delta))))
            .collect::<anyhow::Result<_>>()
            .expect("the batcher must not fail")
    }

    type BookDeltasFields = (
        InstrumentId,
        Vec<OrderBookDelta>,
        u8,
        u64,
        UnixNanos,
        UnixNanos,
    );

    // Lists every field because `OrderBookDeltas` equality compares only instrument and sequence
    fn book_deltas_fields(data: &Data) -> BookDeltasFields {
        let Data::BookDeltas(deltas) = data else {
            panic!("expected `OrderBookDeltas`, was {data:?}");
        };
        (
            deltas.instrument_id,
            deltas.deltas.clone(),
            deltas.flags,
            deltas.sequence,
            deltas.ts_event,
            deltas.ts_init,
        )
    }

    #[rstest]
    fn trade_ties_reject_wrong_catalog_rows() {
        let mut rows = [trade(2), quote(1)];
        assert!(sort_trade_ties(&mut rows).is_err());
        assert_eq!(rows, [trade(2), quote(1)]);
    }

    #[rstest]
    fn trade_ties_keep_availability_first_and_source_order_last() {
        let timed = |event, receipt, id| {
            let Data::Trade(mut tick) = trade(receipt) else {
                unreachable!()
            };
            tick.ts_event = UnixNanos::from(event);
            tick.trade_id = TradeId::from(id);
            Data::Trade(tick)
        };
        let mut rows = [
            timed(3_u64, 5, "T-1"),
            timed(2, 5, "T-3"),
            timed(2, 5, "T-2"),
            timed(4, 4, "T-4"),
        ];
        let expected = [
            rows[3].clone(),
            rows[1].clone(),
            rows[2].clone(),
            rows[0].clone(),
        ];
        sort_trade_ties(&mut rows).unwrap();
        assert_eq!(rows, expected);
    }

    #[rstest]
    fn merge_streams_orders_items_across_streams_by_ts_init() {
        let streams = vec![
            vec![Ok(quote(1)), Ok(quote(3)), Ok(quote(3))]
                .into_iter()
                .peekable(),
            vec![Ok(trade(2)), Ok(trade(3))].into_iter().peekable(),
            vec![].into_iter().peekable(),
        ];

        let merged: Vec<(u64, bool)> = merge_rows(streams)
            .map(|item| item.expect("the merged stream must not fail"))
            .map(|data| (data.ts_init().as_u64(), matches!(data, Data::Trade(_))))
            .collect();

        assert_eq!(
            merged,
            vec![(1, false), (2, true), (3, false), (3, false), (3, true)]
        );
    }

    #[rstest]
    fn merge_streams_leaves_its_streams_undrained() {
        // Unbounded streams, so a merge that materialized its input would never return
        let ok_quote: fn(u64) -> anyhow::Result<Data> = |ts_init| Ok(quote(ts_init));
        let evens = (0_u64..).step_by(2).map(ok_quote);
        let odds = (1_u64..).step_by(2).map(ok_quote);

        let merged: Vec<u64> = merge_rows(vec![evens.peekable(), odds.peekable()])
            .take(4)
            .map(|item| item.expect("the merged stream must not fail").ts_init())
            .map(|ts_init| ts_init.as_u64())
            .collect();

        assert_eq!(merged, vec![0, 1, 2, 3]);
    }

    #[rstest]
    fn merge_streams_reports_a_stream_failure() {
        let streams = vec![
            vec![Ok(quote(1)), Err(stream_failure())]
                .into_iter()
                .peekable(),
            vec![Ok(quote(2))].into_iter().peekable(),
        ];
        let mut merged = merge_rows(streams);

        let first = merged.next().expect("the first item must be present");
        let second = merged.next().expect("the failure must be yielded");

        assert_eq!(
            first.expect("the first item must not fail").ts_init(),
            UnixNanos::from(1)
        );
        assert_eq!(
            second
                .expect_err("a failed stream must not read as exhaustion")
                .to_string(),
            "injected stream failure"
        );
    }

    #[rstest]
    fn merge_streams_reports_initial_failure_before_consumption() {
        let streams = vec![vec![Err(stream_failure())].into_iter()];

        let Err(failure) = merge_batches(streams) else {
            panic!("initial source failure must be reported");
        };

        assert_eq!(failure.to_string(), "injected stream failure");
    }

    #[rstest]
    fn merge_streams_keeps_config_order_across_typed_batch_refills() {
        let batch = |times: &[u64]| {
            let quotes = times
                .iter()
                .map(|&ts| QuoteTick {
                    ts_init: UnixNanos::from(ts),
                    ..QuoteTick::default()
                })
                .collect::<Vec<_>>();

            Ok(ReplayBatch::Typed(DataBatch::Quote(quotes.into())))
        };

        let streams = vec![
            vec![batch(&[1, 3]), batch(&[3, 4])].into_iter(),
            vec![Ok(row_batch(&trade(2))), Ok(row_batch(&trade(3)))].into_iter(),
        ];

        let merged: Vec<_> = merge_batches(streams)
            .unwrap()
            .map(|item| {
                let data = item.unwrap();
                (data.ts_init().as_u64(), matches!(data, Data::Trade(_)))
            })
            .collect();

        assert_eq!(
            merged,
            vec![
                (1, false),
                (2, true),
                (3, false),
                (3, false),
                (3, true),
                (4, false)
            ]
        );
    }

    #[cfg(feature = "defi")]
    #[rstest]
    fn merge_streams_orders_full_width_defi_positions_before_config_priority() {
        let batch = |id: &str, block, transaction_index, log_index| {
            let position =
                BlockPosition::new(block, "0xabc".to_string(), transaction_index, log_index);

            let snapshot = PoolSnapshot::new(
                InstrumentId::from(id),
                PoolState::default(),
                Vec::new(),
                Vec::new(),
                PoolAnalytics::default(),
                position,
                UnixNanos::from(10),
                UnixNanos::from(10),
            );
            let data = vec![DefiData::PoolSnapshot(snapshot)];
            ReplayBatch::Typed(DataBatch::Defi(data.into()))
        };

        let streams = vec![
            vec![Ok(batch("A.B", u64::MAX, u32::MAX, u32::MAX))].into_iter(),
            vec![
                Ok(batch("C.D", u64::MAX - 1, u32::MAX, u32::MAX)),
                Ok(batch("C.D", u64::MAX, u32::MAX - 1, u32::MAX)),
                Ok(batch("C.D", u64::MAX, u32::MAX, u32::MAX - 1)),
            ]
            .into_iter(),
        ];

        let merged: Vec<_> = merge_batches(streams)
            .unwrap()
            .map(|item| {
                let data = item.unwrap();

                let Data::Defi(defi) = data else {
                    panic!("expected DeFi data");
                };

                (defi.instrument_id(), defi.ts_init(), defi.block_position())
            })
            .collect();

        assert_eq!(
            merged,
            vec![
                (
                    InstrumentId::from("C.D"),
                    UnixNanos::from(10),
                    (u64::MAX - 1, u32::MAX, u32::MAX)
                ),
                (
                    InstrumentId::from("C.D"),
                    UnixNanos::from(10),
                    (u64::MAX, u32::MAX - 1, u32::MAX)
                ),
                (
                    InstrumentId::from("C.D"),
                    UnixNanos::from(10),
                    (u64::MAX, u32::MAX, u32::MAX - 1)
                ),
                (
                    InstrumentId::from("A.B"),
                    UnixNanos::from(10),
                    (u64::MAX, u32::MAX, u32::MAX)
                ),
            ]
        );
    }

    #[rstest]
    fn merge_streams_returns_selected_row_before_a_refill_failure() {
        let streams = vec![vec![Ok(row_batch(&quote(1))), Err(stream_failure())].into_iter()];
        let mut merged = merge_batches(streams).unwrap();
        let first = merged.next().unwrap().unwrap();
        let failure = merged.next().unwrap().unwrap_err();

        assert_eq!(first, quote(1));
        assert_eq!(failure.to_string(), "injected stream failure");
        assert!(merged.next().is_none());
    }

    #[rstest]
    fn merge_streams_rejects_a_backward_source_before_emitting_other_streams() {
        let streams = vec![
            vec![Ok(row_batch(&quote(3))), Ok(row_batch(&quote(2)))].into_iter(),
            vec![Ok(row_batch(&trade(4)))].into_iter(),
        ];
        let mut merged = merge_batches(streams).unwrap();
        let first = merged.next().unwrap().unwrap();
        let failure = merged.next().unwrap().unwrap_err();

        assert_eq!(first, quote(3));
        assert!(
            failure
                .to_string()
                .contains("moved backward across batches")
        );
        assert!(merged.next().is_none());
    }

    #[rstest]
    #[case(false)]
    #[case(true)]
    fn merge_streams_reports_original_config_after_empty_sources(#[case] include_empty: bool) {
        let mut streams = Vec::new();
        if include_empty {
            streams.push(("config 0 (TradeTick)".to_string(), Vec::new().into_iter()));
        }

        streams.push((
            "config 3 (QuoteTick)".to_string(),
            vec![Ok(row_batch(&quote(3))), Ok(row_batch(&quote(2)))].into_iter(),
        ));
        let mut merged = merge_streams(streams).unwrap();
        let first = merged.next().unwrap().unwrap();
        let failure = merged.next().unwrap().unwrap_err();

        assert_eq!(first, quote(3));
        assert!(
            failure
                .to_string()
                .starts_with("Replay stream 'config 3 (QuoteTick)' moved backward across batches:")
        );
        assert!(merged.next().is_none());
    }

    #[rstest]
    fn take_aligned_chunk_reports_a_stream_failure() {
        let mut iter = vec![Ok(quote(1)), Err(stream_failure())]
            .into_iter()
            .peekable();

        let chunk = take_aligned_chunk(&mut iter, 4);

        assert_eq!(
            chunk
                .expect_err("a failed stream must not read as a short chunk")
                .to_string(),
            "injected stream failure"
        );
    }

    #[rstest]
    fn take_aligned_chunk_reports_a_failure_found_at_the_boundary() {
        let mut iter = vec![Ok(quote(1)), Err(stream_failure()), Ok(quote(1))]
            .into_iter()
            .peekable();

        let first = take_aligned_chunk(&mut iter, 1).expect("the first chunk must be complete");
        let second = take_aligned_chunk(&mut iter, 1);

        assert_eq!(first.len(), 1);
        assert_eq!(first[0].ts_init(), UnixNanos::from(1));
        assert_eq!(
            second
                .expect_err("the failure must survive the boundary extension")
                .to_string(),
            "injected stream failure"
        );
    }

    #[rstest]
    fn take_aligned_chunk_extends_past_the_boundary_for_equal_timestamps() {
        let mut iter = vec![Ok(quote(1)), Ok(quote(1)), Ok(quote(2))]
            .into_iter()
            .peekable();

        let chunk = take_aligned_chunk(&mut iter, 1).expect("the chunk must be complete");

        assert_eq!(chunk.len(), 2);
        assert_eq!(chunk[0].ts_init(), UnixNanos::from(1));
        assert_eq!(chunk[1].ts_init(), UnixNanos::from(1));
    }

    #[rstest]
    fn take_aligned_chunk_reserves_maximum_supported_capacity() {
        let mut iter = vec![Ok(quote(1))].into_iter().peekable();

        let chunk = take_aligned_chunk(&mut iter, MAX_BACKTEST_CHUNK_SIZE).unwrap();

        assert_eq!(chunk.len(), 1);
        assert!(chunk.capacity() >= MAX_BACKTEST_CHUNK_SIZE);
        assert_eq!(chunk[0].ts_init(), UnixNanos::from(1));
    }

    #[rstest]
    fn book_deltas_batcher_closes_groups_only_on_f_last() {
        let last = RecordFlag::F_LAST as u8;
        let d1 = book_delta("EUR/USD.SIM", 0, 1, 10);
        let d2 = book_delta("EUR/USD.SIM", last, 2, 10);
        let d3 = book_delta("EUR/USD.SIM", last, 3, 10);
        let d4 = book_delta("EUR/USD.SIM", 0, 4, 20);
        let d5 = book_delta("EUR/USD.SIM", last, 5, 30);

        let batches = batch_book_deltas(&[d1, d2, d3, d4, d5]);

        // Same-timestamp events stay apart, and an event spanning timestamps replays at its close
        let instrument_id = InstrumentId::from("EUR/USD.SIM");
        assert_eq!(
            batches.iter().map(book_deltas_fields).collect::<Vec<_>>(),
            vec![
                (
                    instrument_id,
                    vec![d1, d2],
                    last,
                    2,
                    UnixNanos::from(9),
                    UnixNanos::from(10),
                ),
                (
                    instrument_id,
                    vec![d3],
                    last,
                    3,
                    UnixNanos::from(9),
                    UnixNanos::from(10),
                ),
                (
                    instrument_id,
                    vec![d4, d5],
                    last,
                    5,
                    UnixNanos::from(29),
                    UnixNanos::from(30),
                ),
            ]
        );
    }

    #[rstest]
    fn book_deltas_batcher_keeps_interleaved_instruments_apart() {
        let last = RecordFlag::F_LAST as u8;
        let aud1 = book_delta("AUD/USD.SIM", 0, 1, 10);
        let eur1 = book_delta("EUR/USD.SIM", 0, 2, 10);
        let eur2 = book_delta("EUR/USD.SIM", last, 3, 10);
        let aud2 = book_delta("AUD/USD.SIM", last, 4, 20);

        let batches = batch_book_deltas(&[aud1, eur1, eur2, aud2]);

        // The completed EUR/USD event is not held behind the pending AUD/USD event
        assert_eq!(
            batches.iter().map(book_deltas_fields).collect::<Vec<_>>(),
            vec![
                (
                    InstrumentId::from("EUR/USD.SIM"),
                    vec![eur1, eur2],
                    last,
                    3,
                    UnixNanos::from(9),
                    UnixNanos::from(10),
                ),
                (
                    InstrumentId::from("AUD/USD.SIM"),
                    vec![aud1, aud2],
                    last,
                    4,
                    UnixNanos::from(19),
                    UnixNanos::from(20),
                ),
            ]
        );
    }

    #[rstest]
    fn book_deltas_batcher_takes_flags_from_closing_delta() {
        let instrument_id = InstrumentId::from("EUR/USD.SIM");
        let clear =
            OrderBookDelta::clear(instrument_id, 1, UnixNanos::from(9), UnixNanos::from(10));
        let add = book_delta("EUR/USD.SIM", RecordFlag::F_MBP as u8, 2, 10);
        let close = book_delta("EUR/USD.SIM", RecordFlag::F_LAST as u8, 3, 10);

        let batches = batch_book_deltas(&[clear, add, close]);

        // A snapshot clear does not close the event, and earlier flags are not merged in
        assert_eq!(
            batches.iter().map(book_deltas_fields).collect::<Vec<_>>(),
            vec![(
                instrument_id,
                vec![clear, add, close],
                RecordFlag::F_LAST as u8,
                3,
                UnixNanos::from(9),
                UnixNanos::from(10),
            )]
        );
    }

    #[rstest]
    fn book_deltas_batcher_yields_nothing_for_empty_input() {
        let batches = batch_book_deltas(&[]);

        assert!(batches.is_empty());
    }

    #[rstest]
    fn book_deltas_batcher_rejects_deltas_left_without_f_last() {
        let last = RecordFlag::F_LAST as u8;
        let d1 = book_delta("EUR/USD.SIM", last, 1, 10);
        let d2 = book_delta("EUR/USD.SIM", 0, 2, 20);
        let d3 = book_delta("EUR/USD.SIM", 0, 3, 30);
        let d4 = book_delta("AUD/USD.SIM", 0, 4, 40);
        let rows = [d1, d2, d3, d4].map(|delta| Ok(Data::BookDelta(delta)));
        let mut batcher = BookDeltasBatcher::new(rows.into_iter());

        let first = batcher.next().expect("the complete event must be yielded");
        let second = batcher.next().expect("the pending deltas must be reported");
        let third = batcher.next();

        assert_eq!(
            book_deltas_fields(&first.expect("the complete event must not fail")),
            (
                InstrumentId::from("EUR/USD.SIM"),
                vec![d1],
                last,
                1,
                UnixNanos::from(9),
                UnixNanos::from(10),
            )
        );
        assert_eq!(
            second
                .expect_err("pending deltas must not replay as an event")
                .to_string(),
            "Order book deltas end without an `F_LAST` delta for \
             AUD/USD.SIM (1 pending, ts_init 40 to 40), \
             EUR/USD.SIM (2 pending, ts_init 20 to 30); \
             set `batch_deltas` to false to replay individual deltas"
        );
        assert!(third.is_none());
    }

    #[rstest]
    fn book_deltas_batcher_reports_a_query_failure_without_flushing() {
        let pending = book_delta("EUR/USD.SIM", 0, 1, 10);
        let after_failure = book_delta("EUR/USD.SIM", RecordFlag::F_LAST as u8, 2, 20);
        let rows = vec![
            Ok(Data::BookDelta(pending)),
            Err(stream_failure()),
            Ok(Data::BookDelta(after_failure)),
        ];

        let items: Vec<anyhow::Result<Data>> = BookDeltasBatcher::new(rows.into_iter()).collect();

        assert_eq!(items.len(), 1);
        assert_eq!(
            items[0]
                .as_ref()
                .expect_err("the query failure must be yielded")
                .to_string(),
            "injected stream failure"
        );
    }

    #[rstest]
    fn end_after_load_failure_reports_the_load_failure_when_ending_fails() {
        let mut engine = BacktestEngine::new(BacktestEngineConfig::default()).unwrap();
        let venue = SimulatedVenueConfig::builder()
            .venue(Venue::from("SIM"))
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec![Money::from("1_000_000 USD")])
            .modules(vec![SimulationModuleHandle::new(FailingDiagnosticsModule)])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .build()
            .unwrap();
        engine.add_venue(venue).unwrap();
        engine.run(None, None, None, true).unwrap();

        let error = end_after_load_failure(&mut engine, true, stream_failure());

        // Ending fails on the module diagnostics after the trader stops
        assert_eq!(error.to_string(), "injected stream failure");
        assert!(engine.kernel().trader.borrow().is_stopped());
        assert!(engine.get_result().run_finished.is_some());
    }

    #[cfg(feature = "python")]
    #[rstest]
    fn build_engine_accepts_python_module_from_node_config() {
        Python::initialize();

        Python::attach(|py| {
            let locals = PyDict::new(py);
            locals
                .set_item("SimulationModule", py.get_type::<PySimulationModule>())
                .unwrap();
            let module = py
                .eval(
                    c_str!(
                        "type('NodeSimulationModule', (SimulationModule,), {\
                            'process': lambda self, ts_now, context: \
                                (setattr(self, 'calls', self.calls + 1), [])[1]\
                        })()"
                    ),
                    None,
                    Some(&locals),
                )
                .unwrap();
            module.setattr("calls", 0).unwrap();

            let venue = BacktestVenueConfig::builder()
                .name("SIM")
                .oms_type(OmsType::Netting)
                .account_type(AccountType::Margin)
                .book_type(BookType::L1_MBP)
                .starting_balances(vec!["1000 USD".to_string()])
                .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()))
                .modules(vec![SimulationModuleAny::Python(
                    PythonSimulationModule::new(module.clone().unbind()),
                )])
                .build()
                .unwrap();
            let config = BacktestRunConfig::builder()
                .venues(vec![venue])
                .data(Vec::new())
                .build()
                .unwrap();
            let mut engine = build_engine(&config, &default_catalog_factories())
                .unwrap()
                .engine;

            engine.run(None, None, None, false).unwrap();

            assert_eq!(
                module.getattr("calls").unwrap().extract::<u32>().unwrap(),
                1
            );
        });
    }

    #[rstest]
    fn test_build_engine_rejects_venue_without_fee_model() {
        let venue = BacktestVenueConfig::builder()
            .name("SIM")
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(BookType::L1_MBP)
            .starting_balances(vec!["1_000_000 USD".to_string()])
            .build()
            .unwrap();
        let config = BacktestRunConfig::builder()
            .venues(vec![venue])
            .data(Vec::new())
            .build()
            .unwrap();
        let err = build_engine(&config, &default_catalog_factories()).unwrap_err();
        assert!(
            err.to_string().contains("explicit fee_model"),
            "unexpected error: {err}"
        );
    }

    #[rstest]
    fn test_build_catalog_query_forwards_instrument_type_and_params() {
        let mut custom_params = IndexMap::new();
        custom_params.insert("backend_hint".to_string(), "fast".into());

        let config = BacktestDataConfig::builder()
            .data_type(NautilusDataType::Instrument)
            .catalog(DataCatalogConfig::new(
                "/tmp/catalog".to_string(),
                None,
                None,
            ))
            .instrument_id(InstrumentId::from("AAPL.XNAS"))
            .instrument_type(NautilusInstrumentType::Equity)
            .params(Params::new(custom_params))
            .optimize_file_loading(true)
            .build()
            .unwrap();

        let standalone = build_catalog_query(&config, None, None, QueryMode::Standalone);
        assert_eq!(
            standalone.instrument_type,
            Some(NautilusInstrumentType::Equity)
        );
        let standalone_params = standalone.params.as_ref().unwrap();
        assert_eq!(
            standalone_params.get("backend_hint"),
            Some(&serde_json::json!("fast"))
        );
        assert_eq!(
            standalone_params.get("optimize_file_loading"),
            Some(&serde_json::json!(true))
        );
        assert_eq!(standalone_params.get("only_last"), None);

        let replay = build_catalog_query(&config, None, None, QueryMode::Replay);
        let replay_params = replay.params.as_ref().unwrap();
        assert_eq!(
            replay_params.get("backend_hint"),
            Some(&serde_json::json!("fast"))
        );
        assert_eq!(
            replay_params.get("only_last"),
            Some(&serde_json::json!(false))
        );
    }
}

//! Standalone async Python bindings; all transport and conversion remain in Rust.

use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroU64,
    path::PathBuf,
};

use jiff::Timestamp;
use nautilus_common::{
    factories::{ClientConfig, DataClientFactory, ExecutionClientFactory},
    messages::execution::{
        GenerateFillReports, GenerateOrderStatusReport, GenerateOrderStatusReports,
        GeneratePositionStatusReports,
    },
    providers::InstrumentProvider,
    python::PySandboxBondRoutes,
};
use nautilus_core::{
    UUID4, UnixNanos,
    datetime::try_datetime_to_unix_nanos,
    python::{to_pyruntime_err, to_pyvalue_err},
    register_pyo3_constants,
    string::secret::SecretString,
    time::get_atomic_clock_realtime,
};
use nautilus_model::{
    data::{
        Bar, BarType, BlackScholesGreeksResult, CustomDataTrait, DataType, InstrumentClose,
        InstrumentStatus, OrderBookDelta, OrderBookDepth, QuoteTick, TradeTick,
        ensure_py_extractor_registered, ensure_rust_extractor_registered, get_rust_extractor,
    },
    enums::OrderSide,
    events::{AccountState, OrderInitialized, OrderSubmitted},
    financial::{DatedTerms, ExactMoney, TermsBook},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, PositionId, StrategyId,
        TradeId, TraderId, Venue, VenueOrderId,
    },
    instruments::{Bond, Equity, FuturesContract, OptionContract},
    python::instruments::instrument_any_to_pyobject,
    reports::{ExecutionFeeCorrectionDraft, ExecutionFillFact, FillReport, OrderStatusReport},
    types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity},
};
use nautilus_system::get_global_pyo3_registry;
use pyo3::{IntoPyObjectExt, prelude::*, types::PyBytes};
use rust_decimal::Decimal;

pub use self::{PyMoexSecurity as PySecurity, PyRussianBarMapping as PyBarMapping};
use crate::{
    BarMapping,
    accounts::WithdrawalObservation,
    broker_report::{BrokerReportCoverage, BrokerReportPeriod, BrokerReportTask},
    calendar::{BarComparison, CoverageReport, HistoricalCalendar, TradingSession},
    catalog::{
        CatalogIdentity,
        dfa::DfaListing,
        structured::{NotePriceSource, StructuredNote, StructuredNotePrice},
    },
    data::{
        CalendarPolicy, HistoricalCachePolicy, MoexCachedDataConfig, MoexCalendarDataConfig,
        MoexContractDataConfig, MoexDataClientFactory, MoexDataConfig, MoexDatedDataConfig,
        MoexFixedCachedDataConfig, MoexOptionDataConfig, SessionDataConfig, TBankBookDataConfig,
        TBankCachedDataConfig, TBankCachedMarketDataConfig, TBankCalendarDataConfig,
        TBankDataClientFactory, TBankDataConfig, TBankDatedDataConfig, TBankInitialQuoteConfig,
        TBankProviderDataConfig,
    },
    execution_client::{
        ContractPolicy, DerivativeMode, TBankProductionExecutionConfig,
        TBankProductionExecutionFactory, TBankReconciliationConfig,
        TBankSandboxDerivativeRecoveryConfig, TBankSandboxExecutionConfig,
        TBankSandboxExecutionFactory, TBankSandboxOrderConfig, validate_production_scope,
    },
    history_cache::HistoryCache,
    market::{MarketMapping, TradeHistory, TradingStatus},
    moex::{
        IssHistory, IssVolumeUnit, MoexContractSnapshot, MoexFuturesDescription,
        MoexFuturesSettlement, MoexIndicativeRate, MoexIssClient, MoexOptionDescription,
        MoexOptionSettlement, Security, register_moex_settlements,
    },
    order_journal::{OpeningOrderCoverage, OrderJournal, OrderSubmission, SubmissionSource},
    production_cash::{
        CashOrderPrice, OrderFunding, ProductionCashHistoryAudit, ProductionMarginAudit,
        ProductionOrderPreview, ProductionOrderPreviewRequest,
    },
    production_risk::{CashExposureLimits, CashTradingLimits, ProductionCashRisk},
    provider::{
        FuturesOrderMargin, InstrumentManifest, OptionOrderPremium, TBankInstrumentProvider,
        TBankInstrumentUniverse, VerifiedInstrument,
    },
    tbank::{
        CandleHistory, Environment, InstrumentKind, ReplayAvailability, TBankClient,
        TradingScheduleEvidence,
    },
};

fn parse_broker_tasks(tasks: Vec<String>) -> PyResult<Vec<BrokerReportTask>> {
    tasks
        .into_iter()
        .map(|task| {
            serde_json::from_str::<BrokerReportTask>(&task)
                .map_err(|_| to_pyvalue_err("invalid broker report task descriptor"))
        })
        .collect()
}

fn opening_order_query(
    venue_order_id: Option<VenueOrderId>,
    client_order_id: Option<ClientOrderId>,
    instrument_id: Option<InstrumentId>,
) -> GenerateOrderStatusReport {
    GenerateOrderStatusReport::new(
        UUID4::new(),
        get_atomic_clock_realtime().get_time_ns(),
        instrument_id,
        client_order_id,
        venue_order_id,
        None,
        None,
        None,
    )
}

fn order_status_query(
    instrument_id: Option<InstrumentId>,
    start_ns: Option<u64>,
    end_ns: Option<u64>,
    open_only: bool,
) -> GenerateOrderStatusReports {
    GenerateOrderStatusReports::new(
        UUID4::new(),
        get_atomic_clock_realtime().get_time_ns(),
        open_only,
        instrument_id,
        start_ns.map(Into::into),
        end_ns.map(Into::into),
        None,
        None,
        None,
    )
}

#[expect(clippy::too_many_arguments)]
fn read_retained_orders(
    py: Python<'_>,
    config: &TBankReconciliationConfig,
    anchor: Option<InstrumentId>,
    instrument_id: Option<InstrumentId>,
    start_ns: Option<u64>,
    end_ns: Option<u64>,
    open_only: bool,
    include_opening: bool,
) -> PyResult<Vec<OrderStatusReport>> {
    let cmd = order_status_query(instrument_id, start_ns, end_ns, open_only);
    py.detach(|| {
        config
            .retained_order_status_reports(anchor, &cmd, include_opening)
            .map_err(to_pyruntime_err)
    })
}

fn fill_query(
    instrument_id: Option<InstrumentId>,
    venue_order_id: Option<VenueOrderId>,
    start_ns: Option<u64>,
    end_ns: Option<u64>,
) -> GenerateFillReports {
    GenerateFillReports::new(
        UUID4::new(),
        get_atomic_clock_realtime().get_time_ns(),
        instrument_id,
        venue_order_id,
        start_ns.map(Into::into),
        end_ns.map(Into::into),
        None,
        None,
        None,
    )
}

#[expect(clippy::too_many_arguments)]
fn read_retained_fills(
    py: Python<'_>,
    config: &TBankReconciliationConfig,
    anchor: Option<InstrumentId>,
    instrument_id: Option<InstrumentId>,
    venue_order_id: Option<VenueOrderId>,
    start_ns: Option<u64>,
    end_ns: Option<u64>,
    include_opening: bool,
) -> PyResult<Vec<FillReport>> {
    let cmd = fill_query(instrument_id, venue_order_id, start_ns, end_ns);
    py.detach(|| {
        config
            .retained_fill_reports(anchor, &cmd, include_opening)
            .map_err(to_pyruntime_err)
    })
}

/// Explicit native bar mapping; volume conversion is never inferred.
#[derive(Clone, Copy, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "RussianBarMapping",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
pub struct PyRussianBarMapping {
    inner: BarMapping,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyRussianBarMapping {
    #[new]
    fn py_new(
        bar_type: BarType,
        price_precision: u8,
        size_precision: u8,
        volume_multiplier: &str,
    ) -> PyResult<Self> {
        let inner = BarMapping {
            bar_type,
            price_precision,
            size_precision,
            volume_multiplier: Decimal::from_str_exact(volume_multiplier)
                .map_err(to_pyvalue_err)?,
        };
        inner.minutes().map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }

    /// Verify a 2 to 240 minute reference bar against independent minute OHLCV in the same units.
    /// The returned bar carries the latest receipt across both sources.
    #[pyo3(signature=(reference,minutes,*,as_of_ns))]
    fn confirm_from_minutes(
        &self,
        py: Python<'_>,
        reference: Bar,
        minutes: Vec<Bar>,
        as_of_ns: u64,
    ) -> PyResult<Bar> {
        let mapping = self.inner;
        py.detach(move || mapping.confirm_from_minutes(reference, &minutes, as_of_ns.into()))
            .map_err(to_pyvalue_err)
    }

    /// Compare ordered native series by close in `(start_ns, end_ns]` without filling gaps.
    #[pyo3(signature=(reference,candidate,*,start_ns,end_ns,as_of_ns))]
    fn compare_bars(
        &self,
        py: Python<'_>,
        reference: Vec<Bar>,
        candidate: Vec<Bar>,
        start_ns: u64,
        end_ns: u64,
        as_of_ns: u64,
    ) -> PyResult<PyRussianBarComparison> {
        let mapping = self.inner;
        let inner = py
            .detach(move || {
                mapping.compare_bars(
                    &reference,
                    &candidate,
                    start_ns.into(),
                    end_ns.into(),
                    as_of_ns.into(),
                )
            })
            .map_err(to_pyvalue_err)?;
        Ok(PyRussianBarComparison { inner })
    }
}

/// Exchange close times in UTC nanoseconds, grouped by discrepancy.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "RussianBarComparison",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyRussianBarComparison {
    inner: BarComparison,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyRussianBarComparison {
    #[getter]
    fn shared(&self) -> usize {
        self.inner.shared
    }

    /// True for nonempty matching close times and OHLCV, ignoring receipt times.
    #[getter]
    fn same_values(&self) -> bool {
        self.inner.same_values()
    }

    #[getter]
    fn reference_only(&self) -> Vec<u64> {
        self.inner
            .reference_only
            .iter()
            .map(|time| time.as_u64())
            .collect()
    }

    #[getter]
    fn candidate_only(&self) -> Vec<u64> {
        self.inner
            .candidate_only
            .iter()
            .map(|time| time.as_u64())
            .collect()
    }

    #[getter]
    fn price_mismatches(&self) -> Vec<u64> {
        self.inner
            .price_mismatches
            .iter()
            .map(|time| time.as_u64())
            .collect()
    }

    #[getter]
    fn volume_mismatches(&self) -> Vec<u64> {
        self.inner
            .volume_mismatches
            .iter()
            .map(|time| time.as_u64())
            .collect()
    }

    #[getter]
    fn receipt_mismatches(&self) -> Vec<u64> {
        self.inner
            .receipt_mismatches
            .iter()
            .map(|time| time.as_u64())
            .collect()
    }
}

/// Explicit exchange engine, market, board and security identity.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "MoexSecurity",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
pub struct PyMoexSecurity {
    inner: Security,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexSecurity {
    #[new]
    fn py_new(engine: String, market: String, board: String, secid: String) -> PyResult<Self> {
        let inner = Security {
            engine,
            market,
            board,
            secid,
        };
        inner.validate().map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }
}

fn iss_volume_unit(unit: &str) -> PyResult<IssVolumeUnit> {
    match unit {
        "native" => Ok(IssVolumeUnit::Native),
        "lots" => Ok(IssVolumeUnit::Lots),
        _ => Err(to_pyvalue_err("expected ISS volume unit native or lots")),
    }
}

fn history_cache_policy(
    source: &str,
    directory: Option<PathBuf>,
    offline: bool,
) -> PyResult<Option<HistoricalCachePolicy>> {
    if offline && directory.is_none() {
        return Err(to_pyvalue_err(format!(
            "offline {source} requires a cache directory"
        )));
    }

    if cfg!(not(unix)) && directory.is_some() {
        return Err(to_pyvalue_err("historical disk cache requires Unix"));
    }
    Ok(directory
        .map(HistoryCache::new)
        .transpose()
        .map_err(to_pyvalue_err)?
        .map(|cache| HistoricalCachePolicy { cache, offline }))
}

async fn iss_history(
    client: &MoexIssClient,
    security: &Security,
    mapping: BarMapping,
    start: Timestamp,
    end: Timestamp,
    max_pages: usize,
    policy: Option<&HistoricalCachePolicy>,
) -> PyResult<IssHistory> {
    match policy {
        #[cfg(unix)]
        Some(policy) => {
            client
                .cached_history(
                    &policy.cache,
                    security,
                    mapping,
                    start,
                    end,
                    max_pages,
                    policy.offline,
                )
                .await
        }
        #[cfg(not(unix))]
        Some(_) => return Err(to_pyvalue_err("historical disk cache requires Unix")),
        None => {
            client
                .history(security, mapping, start, end, max_pages)
                .await
        }
    }
    .map_err(to_pyruntime_err)
}

/// Read-only MOEX ISS client. Construction does not perform network I/O.
#[derive(Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "MoexHistoryClient",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub struct PyMoexHistoryClient {
    inner: MoexIssClient,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexHistoryClient {
    #[new]
    #[pyo3(signature = (timeout_secs=30))]
    fn py_new(timeout_secs: u64) -> PyResult<Self> {
        Ok(Self {
            inner: MoexIssClient::new(timeout_secs).map_err(to_pyvalue_err)?,
        })
    }

    /// Select one symbol from one daily UTF-8 or BOM-marked UTF-16LE market CSV.
    /// Returns UTF-8 bytes for the single-symbol decoders, preserving sequence numbers.
    #[staticmethod]
    fn select_full_order_log<'py>(
        py: Python<'py>,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        instrument_id: InstrumentId,
        date: &str,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let day = derivative_date(date)?;
        let bytes = py
            .detach(|| crate::moex::select_full_order_log(archive, instrument_id, day))
            .map_err(to_pyvalue_err)?;
        Ok(PyBytes::new(py, &bytes))
    }

    /// Select multiple symbols from one MOEX order log in request order.
    ///
    /// All IDs must be unique and share a board. Missing symbols fail the batch.
    #[staticmethod]
    fn select_full_order_logs<'py>(
        py: Python<'py>,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        instrument_ids: Vec<InstrumentId>,
        date: &str,
    ) -> PyResult<Vec<Bound<'py, PyBytes>>> {
        let day = derivative_date(date)?;
        let rows = py
            .detach(move || crate::moex::select_full_order_logs(archive, &instrument_ids, day))
            .map_err(to_pyvalue_err)?;
        Ok(rows.into_iter().map(|csv| PyBytes::new(py, &csv)).collect())
    }

    /// Extract paired trades from one instrument's session in MOEX Full Orders Log CSV.
    ///
    /// Supply the Moscow date (YYYY-MM-DD), historical tick and modeled receipt delay.
    /// Volume retains source units. The archive does not identify aggressors or prove completeness.
    #[staticmethod]
    #[pyo3(signature = (archive, instrument_id, date, price_increment, *, assumed_delay_ns))]
    fn full_order_log_trades(
        py: Python<'_>,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        instrument_id: InstrumentId,
        date: &str,
        price_increment: Price,
        assumed_delay_ns: u64,
    ) -> PyResult<Vec<TradeTick>> {
        let day = derivative_date(date)?;
        py.detach(|| {
            crate::moex::full_order_log_trades(
                archive,
                instrument_id,
                day,
                price_increment,
                assumed_delay_ns,
            )
        })
        .map_err(to_pyvalue_err)
    }

    /// Return strict single-session trades, depth, quotes and incremental L3 changes.
    ///
    /// Changes use one-based local sequences, one batch per exchange timestamp,
    /// original order IDs and remaining sizes. The receipt delay is modeled.
    #[staticmethod]
    #[pyo3(signature = (archive, instrument_id, date, price_increment, *, interval_secs, levels, assumed_delay_ns))]
    #[expect(clippy::too_many_arguments)]
    fn full_order_log_l3(
        py: Python<'_>,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        instrument_id: InstrumentId,
        date: &str,
        price_increment: Price,
        interval_secs: u32,
        levels: usize,
        assumed_delay_ns: u64,
    ) -> PyResult<PyFullOrderLogL3> {
        let day = derivative_date(date)?;
        let sampling = crate::moex::FullOrderLogSampling {
            interval_secs,
            levels,
            assumed_delay_ns,
            allow_excess_executions: false,
        };
        let (log, deltas) = py
            .detach(|| {
                crate::moex::full_order_log_l3(
                    archive,
                    instrument_id,
                    day,
                    price_increment,
                    sampling,
                )
            })
            .map_err(to_pyvalue_err)?;
        Ok((log.trades, log.depths, log.quotes, deltas))
    }

    /// Return trades, sampled depth, two-sided quotes and the excess execution count.
    ///
    /// Supply one instrument's session as Full Orders Log CSV in source units.
    /// The last incomplete bucket and intervals without events are omitted.
    /// Use the historical tick and a modeled delay. Allowing excess executions
    /// removes only the visible order and cannot recover hidden liquidity.
    #[staticmethod]
    #[pyo3(signature = (archive, instrument_id, date, price_increment, *, interval_secs, levels, assumed_delay_ns, allow_excess_executions=false))]
    #[expect(clippy::too_many_arguments)]
    fn full_order_log(
        py: Python<'_>,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        instrument_id: InstrumentId,
        date: &str,
        price_increment: Price,
        interval_secs: u32,
        levels: usize,
        assumed_delay_ns: u64,
        allow_excess_executions: bool,
    ) -> PyResult<PyFullOrderLog> {
        let day = derivative_date(date)?;
        let sampling = crate::moex::FullOrderLogSampling {
            interval_secs,
            levels,
            assumed_delay_ns,
            allow_excess_executions,
        };
        let log = py
            .detach(|| {
                crate::moex::full_order_log(archive, instrument_id, day, price_increment, sampling)
            })
            .map_err(to_pyvalue_err)?;
        Ok((log.trades, log.depths, log.quotes, log.excess_executions))
    }

    /// Verify and index an existing RFUD or ROPD page for offline `LiveNode` requests.
    #[staticmethod]
    fn publish_derivative_archive(
        py: Python<'_>,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        expected: &str,
        security: &PyMoexSecurity,
        start: &str,
        end: &str,
        directory: PathBuf,
    ) -> PyResult<String> {
        #[cfg(unix)]
        {
            let from = derivative_date(start)?;
            let till = derivative_date(end)?;
            py.detach(|| {
                MoexIssClient::publish_derivative_archive(
                    &HistoryCache::new(directory)?,
                    &security.inner,
                    from,
                    till,
                    archive,
                    expected,
                )
            })
            .map_err(to_pyvalue_err)
        }
        #[cfg(not(unix))]
        {
            let _ = (py, archive, expected, security, start, end, directory);
            Err(to_pyvalue_err("historical disk cache requires Unix"))
        }
    }

    /// Capture provisional RFUD values for the current Moscow date with a receipt clock.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[str, bytes]]", imports = ("typing",)))]
    fn futures_observation_archive<'py>(
        &self,
        py: Python<'py>,
        secid: String,
        date: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let day = derivative_date(date)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (digest, bytes) = client
                .futures_observation_archive(&secid, day)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| (digest, PyBytes::new(py, &bytes)).into_py_any(py))
        })
    }

    /// Verify a normalized `FORTS_CLR_REPL` export against independent dated instrument bindings.
    #[staticmethod]
    fn read_futures_clearing(
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        expected: &str,
        bindings_json: &str,
        as_of_ns: u64,
    ) -> PyResult<String> {
        let session =
            crate::moex::read_futures_clearing(archive, expected, bindings_json, as_of_ns.into())
                .map_err(to_pyvalue_err)?;
        serde_json::to_string(&session).map_err(to_pyvalue_err)
    }

    /// Return the original receipt ns, settlement price and RUB swap. Neither value implies finality.
    #[staticmethod]
    fn read_futures_observation(
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        expected: &str,
        secid: &str,
        date: &str,
    ) -> PyResult<(u64, Option<String>, Option<String>)> {
        let (at, row) = crate::moex::FuturesSettlement::from_observation_archive(
            archive,
            expected,
            secid,
            derivative_date(date)?,
        )
        .map_err(to_pyvalue_err)?;
        let price = row.as_ref().and_then(|item| item.settle_price);
        let swap = row.and_then(|item| item.swap_rate_rub);
        Ok((
            at.as_u64(),
            price.map(|v| v.to_string()),
            swap.map(|v| v.to_string()),
        ))
    }

    /// Download verified RFUD archive bytes and their SHA-256 digest.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[str, bytes]]", imports = ("typing",)))]
    fn futures_archive<'py>(
        &self,
        py: Python<'py>,
        secid: String,
        start: &str,
        end: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let from = derivative_date(start)?;
        let till = derivative_date(end)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (digest, bytes) = client
                .futures_archive(&secid, from, till)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| (digest, PyBytes::new(py, &bytes)).into_py_any(py))
        })
    }

    /// Retrieve up to 31 past Moscow dates of RFUD settlements, inclusive.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[MoexFuturesHistory]", imports = ("typing",)))]
    fn futures_history<'py>(
        &self,
        py: Python<'py>,
        secid: String,
        start: &str,
        end: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let from = derivative_date(start)?;
        let till = derivative_date(end)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .futures_history(&secid, from, till)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyMoexFuturesHistory { inner })
        })
    }

    /// Download verified ROPD archive bytes and their SHA-256 digest.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[str, bytes]]", imports = ("typing",)))]
    fn option_archive<'py>(
        &self,
        py: Python<'py>,
        secid: String,
        start: &str,
        end: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let from = derivative_date(start)?;
        let till = derivative_date(end)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (digest, bytes) = client
                .option_archive(&secid, from, till)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| (digest, PyBytes::new(py, &bytes)).into_py_any(py))
        })
    }

    /// Retrieve up to 31 past Moscow dates of ROPD settlements, inclusive.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[MoexOptionHistory]", imports = ("typing",)))]
    fn option_history<'py>(
        &self,
        py: Python<'py>,
        secid: String,
        start: &str,
        end: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let from = derivative_date(start)?;
        let till = derivative_date(end)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .option_history(&secid, from, till)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyMoexOptionHistory { inner })
        })
    }

    /// Verify and index a closed-date indicative page for offline `LiveNode` requests.
    #[staticmethod]
    fn publish_indicative_archive(
        py: Python<'_>,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        expected: &str,
        base: &str,
        start: &str,
        end: &str,
        directory: PathBuf,
    ) -> PyResult<String> {
        #[cfg(unix)]
        {
            let from = derivative_date(start)?;
            let till = derivative_date(end)?;
            py.detach(|| {
                MoexIssClient::publish_indicative_archive(
                    &HistoryCache::new(directory)?,
                    base,
                    from,
                    till,
                    archive,
                    expected,
                )
            })
            .map_err(to_pyvalue_err)
        }
        #[cfg(not(unix))]
        {
            let _ = (py, archive, expected, base, start, end, directory);
            Err(to_pyvalue_err("historical disk cache requires Unix"))
        }
    }

    /// Download verified indicative archive bytes and their SHA-256 digest.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[str, bytes]]", imports = ("typing",)))]
    fn indicative_archive<'py>(
        &self,
        py: Python<'py>,
        base: String,
        start: &str,
        end: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let from = derivative_date(start)?;
        let till = derivative_date(end)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (digest, bytes) = client
                .indicative_archive(&base, from, till)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| (digest, PyBytes::new(py, &bytes)).into_py_any(py))
        })
    }

    /// Return the dated derivative-market fixings for a currency against RUB.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[MoexIndicativeRate]]", imports = ("typing",)))]
    fn indicative_rates<'py>(
        &self,
        py: Python<'py>,
        base: String,
        start: &str,
        end: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let from = derivative_date(start)?;
        let till = derivative_date(end)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .indicative_rates(&base, from, till)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Fetch a projected board with all RFUD or ROPD listings.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[MoexContractSnapshot]]", imports = ("typing",)))]
    fn contract_board<'py>(&self, py: Python<'py>, board: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .contract_board(&board)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Compute an equity option close from an archived TQBR official price response.
    #[staticmethod]
    fn equity_expiration_close_from_response(
        card: &MoexOptionDescription,
        contract: &OptionContract,
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        as_of_ns: u64,
    ) -> PyResult<InstrumentClose> {
        card.equity_expiration_close(contract, response, received_ns.into(), as_of_ns.into())
            .map_err(to_pyvalue_err)
    }

    /// Fetch the official equity close and build a cash exercise event for a past session.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[nautilus_trader.model.InstrumentClose]", imports = ("typing", "nautilus_trader.model")))]
    fn equity_expiration_close<'py>(
        &self,
        py: Python<'py>,
        card: MoexOptionDescription,
        contract: OptionContract,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .equity_expiration_close(&card, &contract)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Fetch one premium option security card, including inactive listings.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[MoexOptionDescription]", imports = ("typing",)))]
    fn option_description<'py>(
        &self,
        py: Python<'py>,
        secid: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .option_description(&secid)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Fetch one current RFUD or ROPD reference observation.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[MoexFuturesDescription]", imports = ("typing",)))]
    fn futures_description<'py>(
        &self,
        py: Python<'py>,
        secid: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .futures_description(&secid)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[MoexContractSnapshot]", imports = ("typing",)))]
    fn contract_snapshot<'py>(
        &self,
        py: Python<'py>,
        board: String,
        secid: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .contract_snapshot(&board, &secid)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Download verified TQBR archive bytes and their SHA-256 digest.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[str, bytes]]", imports = ("typing",)))]
    fn share_archive<'py>(
        &self,
        py: Python<'py>,
        secid: String,
        start: &str,
        end: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let from = derivative_date(start)?;
        let till = derivative_date(end)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (digest, bytes) = client
                .share_archive(&secid, from, till)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| (digest, PyBytes::new(py, &bytes)).into_py_any(py))
        })
    }

    /// Retrieve up to 31 past Moscow dates of TQBR share totals, inclusive.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[MoexShareHistory]", imports = ("typing",)))]
    fn share_history<'py>(
        &self,
        py: Python<'py>,
        secid: String,
        start: &str,
        end: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let from = derivative_date(start)?;
        let till = derivative_date(end)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .share_history(&secid, from, till)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyMoexShareHistory { inner })
        })
    }

    /// Discover all or selected bond references and settlement dates on one ISS board.
    #[pyo3(signature = (board, *, instrument_ids=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[MoexBondBoard]", imports = ("typing",)))]
    fn bond_board<'py>(
        &self,
        py: Python<'py>,
        board: String,
        instrument_ids: Option<Vec<InstrumentId>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = match instrument_ids {
                Some(ids) => client.bond_board_for(&board, &ids).await,
                None => client.bond_board(&board).await,
            }
            .map_err(to_pyruntime_err)?;
            Ok(PyMoexBondBoard { inner })
        })
    }

    /// Verify RUB principal through settlement against the complete repayment schedule.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[MoexBondBoard]", imports = ("typing",)))]
    fn bond_amortization<'py>(
        &self,
        py: Python<'py>,
        board: &PyMoexBondBoard,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let board = board.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .bond_amortization(board, instrument_id)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyMoexBondBoard { inner })
        })
    }

    /// Discover a stock shares board using explicit ISS security types and statuses.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[MoexShareBoard]", imports = ("typing",)))]
    fn share_board<'py>(
        &self,
        py: Python<'py>,
        board: String,
        security_types: Vec<String>,
        statuses: Vec<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .share_board(&board, &security_types, &statuses)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyMoexShareBoard { inner })
        })
    }

    /// Returns fully contained native bars; the caller supplies dated instrument terms.
    #[pyo3(signature = (security, mapping, start, end, max_pages, *, cache_directory=None, offline=false))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit ISS request bounds, budget and cache policy"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.Bar]]", imports = ("typing", "nautilus_trader.model")))]
    fn bars<'py>(
        &self,
        py: Python<'py>,
        security: PyMoexSecurity,
        mapping: PyRussianBarMapping,
        start: Timestamp,
        end: Timestamp,
        max_pages: usize,
        cache_directory: Option<PathBuf>,
        offline: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let policy = history_cache_policy("ISS", cache_directory, offline)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let records = iss_history(
                &client,
                &security.inner,
                mapping.inner,
                start,
                end,
                max_pages,
                policy.as_ref(),
            )
            .await?
            .bars;
            Python::attach(|py| records.into_py_any(py))
        })
    }

    /// Capture original ISS pages, receipt times and native bars.
    #[pyo3(signature = (security, mapping, start, end, max_pages, *, cache_directory=None, offline=false))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit ISS request bounds, budget and cache policy"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[MoexCandleHistory]", imports = ("typing",)))]
    fn history<'py>(
        &self,
        py: Python<'py>,
        security: PyMoexSecurity,
        mapping: PyRussianBarMapping,
        start: Timestamp,
        end: Timestamp,
        max_pages: usize,
        cache_directory: Option<PathBuf>,
        offline: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let policy = history_cache_policy("ISS", cache_directory, offline)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = iss_history(
                &client,
                &security.inner,
                mapping.inner,
                start,
                end,
                max_pages,
                policy.as_ref(),
            )
            .await?;
            Ok(PyMoexCandleHistory {
                inner,
                security: security.inner,
                mapping: mapping.inner,
                start,
                end,
            })
        })
    }

    /// Return the terms ID, source SHA-256 and verified ISS history per dated segment.
    #[pyo3(signature=(security,mapping,start,end,*,terms_json,volume_unit,max_pages,cache_directory=None,offline=false))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[tuple[str, str, MoexCandleHistory]]]", imports = ("typing",)))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit ISS request, dated volume semantics and optional cache policy"
    )]
    fn dated_history<'py>(
        &self,
        py: Python<'py>,
        security: PyMoexSecurity,
        mapping: PyRussianBarMapping,
        start: Timestamp,
        end: Timestamp,
        terms_json: &str,
        volume_unit: &str,
        max_pages: usize,
        cache_directory: Option<PathBuf>,
        offline: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let book = TermsBook::new(parse_terms(terms_json)?).map_err(to_pyvalue_err)?;
        let unit = iss_volume_unit(volume_unit)?;
        let policy = history_cache_policy("ISS", cache_directory, offline)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let windows = match policy {
                #[cfg(unix)]
                Some(policy) => {
                    client
                        .cached_dated_history(
                            &policy.cache,
                            &security.inner,
                            mapping.inner,
                            &book,
                            start,
                            end,
                            unit,
                            max_pages,
                            policy.offline,
                        )
                        .await
                }
                #[cfg(not(unix))]
                Some(_) => return Err(to_pyvalue_err("historical disk cache requires Unix")),
                None => {
                    client
                        .dated_history(
                            &security.inner,
                            mapping.inner,
                            &book,
                            start,
                            end,
                            unit,
                            max_pages,
                        )
                        .await
                }
            }
            .map_err(to_pyruntime_err)?;
            Ok(windows
                .into_iter()
                .map(|(window, inner)| {
                    let history = PyMoexCandleHistory {
                        inner,
                        security: security.inner.clone(),
                        mapping: window.mapping,
                        start: window.from,
                        end: window.to,
                    };
                    (window.terms_id, window.source_sha256, history)
                })
                .collect::<Vec<_>>())
        })
    }
}

type PyFullOrderLogL3 = (
    Vec<TradeTick>,
    Vec<OrderBookDepth>,
    Vec<QuoteTick>,
    Vec<OrderBookDelta>,
);
type PyFullOrderLog = (Vec<TradeTick>, Vec<OrderBookDepth>, Vec<QuoteTick>, usize);

type PyBondListing = (
    InstrumentId,
    String,
    String,
    String,
    u64,
    String,
    (String, String),
    (String, String),
    String,
);

/// Current ISS bond references with exact per-bond amounts and settlement dates.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "MoexBondBoard",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyMoexBondBoard {
    inner: crate::moex::IssBondBoard,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexBondBoard {
    /// Indexed flag and settlement nominal in the face currency. Legacy fields are absent.
    fn settlement_nominal(
        &self,
        instrument_id: InstrumentId,
    ) -> PyResult<(Option<bool>, Option<String>)> {
        let row = self.inner.listing(instrument_id).map_err(to_pyvalue_err)?;
        Ok((row.indexed, row.settlement_nominal.map(|v| v.to_string())))
    }

    /// Native indexed principal terms through the end of the Moscow settlement date.
    fn indexed_terms_json(&self, instrument_id: InstrumentId) -> PyResult<String> {
        let terms = self
            .inner
            .indexed_terms(instrument_id)
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&terms).map_err(to_pyvalue_err)
    }

    /// Attach an authenticated ISS bondization response to a copy of this board.
    fn with_amortization(
        &self,
        instrument_id: InstrumentId,
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
    ) -> PyResult<Self> {
        let inner = self
            .inner
            .clone()
            .with_amortization(instrument_id, response, received_ns.into())
            .map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }

    /// Return one interval or two for a settlement repayment, if a schedule is attached.
    fn amortization_terms_json(&self, instrument_id: InstrumentId) -> PyResult<Option<String>> {
        self.inner
            .amortization_terms(instrument_id)
            .map(serde_json::to_string)
            .transpose()
            .map_err(to_pyvalue_err)
    }

    /// Decode a trusted board response using its original receipt timestamp.
    #[staticmethod]
    #[pyo3(signature = (response, received_ns, board, *, instrument_ids=None))]
    fn from_response(
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        board: &str,
        instrument_ids: Option<Vec<InstrumentId>>,
    ) -> PyResult<Self> {
        let inner = match instrument_ids {
            Some(ids) => crate::moex::IssBondBoard::from_response_for(
                response,
                received_ns.into(),
                board,
                &ids,
            ),
            None => crate::moex::IssBondBoard::from_response(response, received_ns.into(), board),
        }
        .map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }

    /// ID, ISIN, type, status, lot, step, nominal and accrued amount pairs, settlement date.
    #[getter]
    fn listings(&self) -> Vec<PyBondListing> {
        self.inner
            .listings()
            .iter()
            .map(|r| {
                (
                    r.id,
                    r.isin.clone(),
                    r.security_type.clone(),
                    r.status.clone(),
                    r.lot,
                    r.tick.to_string(),
                    (r.nominal.to_string(), r.nominal_currency.to_string()),
                    (r.accrued.to_string(), r.currency.to_string()),
                    r.settlement.to_string(),
                )
            })
            .collect()
    }

    #[getter]
    fn received_ns(&self) -> u64 {
        self.inner.received_at().as_u64()
    }

    #[getter]
    fn source_sha256(&self) -> &str {
        self.inner.source_sha256()
    }
}

fn derivative_date(text: &str) -> PyResult<jiff::civil::Date> {
    let date = text.parse::<jiff::civil::Date>().map_err(to_pyvalue_err)?;
    if date.to_string() != text {
        return Err(to_pyvalue_err("expected YYYY-MM-DD"));
    }
    Ok(date)
}

type PySettlement = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<u64>,
);

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl MoexIndicativeRate {
    /// Select the latest visible receipt per Moscow fixing time and currency.
    #[staticmethod]
    #[pyo3(name = "latest_visible")]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts an owned sequence of indicative rates"
    )]
    fn py_latest_visible(rows: Vec<Self>, as_of_ns: u64) -> PyResult<Vec<Self>> {
        Self::latest_visible(&rows, as_of_ns.into()).map_err(to_pyvalue_err)
    }

    /// Package a retained page with its original receipt and completed Moscow dates.
    #[staticmethod]
    #[pyo3(name = "archive_response")]
    fn py_archive_response<'py>(
        py: Python<'py>,
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        base: &str,
        start: &str,
        end: &str,
    ) -> PyResult<(String, Bound<'py, PyBytes>)> {
        let from = derivative_date(start)?;
        let till = derivative_date(end)?;
        let (digest, bytes) = py
            .detach(|| Self::archive_response(response, received_ns.into(), base, from, till))
            .map_err(to_pyvalue_err)?;
        Ok((digest, PyBytes::new(py, &bytes)))
    }

    /// Decode the currency-specific page with its original receipt timestamp.
    #[staticmethod]
    #[pyo3(name = "from_response")]
    fn py_from_response(
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        base: &str,
        start: &str,
        end: &str,
    ) -> PyResult<Vec<Self>> {
        Self::from_response(
            response,
            received_ns.into(),
            base,
            derivative_date(start)?,
            derivative_date(end)?,
        )
        .map_err(to_pyvalue_err)
    }
}

fn settlement_dates(params: &nautilus_core::Params) -> PyResult<HashMap<String, String>> {
    params
        .iter()
        .map(|(key, value)| {
            let text = value
                .as_str()
                .ok_or_else(|| to_pyvalue_err("invalid settlement date"))?;
            Ok((key.clone(), text.to_owned()))
        })
        .collect()
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl MoexFuturesDescription {
    /// Build a strategy request restricted to this contract at the supplied clock.
    #[pyo3(name = "settlement_request")]
    fn py_settlement_request(
        &self,
        start: &str,
        end: &str,
        as_of_ns: u64,
    ) -> PyResult<(DataType, HashMap<String, String>)> {
        let (kind, params) = self
            .settlement_request(
                derivative_date(start)?,
                derivative_date(end)?,
                as_of_ns.into(),
            )
            .map_err(to_pyvalue_err)?;
        Ok((kind, settlement_dates(&params)?))
    }

    /// Check a half-open candle range against the contract's Moscow trading dates.
    #[pyo3(name = "check_bar_window")]
    fn py_check_bar_window(&self, start_ns: u64, end_ns: u64, as_of_ns: u64) -> PyResult<()> {
        self.check_bar_window(
            UnixNanos::from(start_ns).to_datetime_utc(),
            UnixNanos::from(end_ns).to_datetime_utc(),
            as_of_ns.into(),
        )
        .map_err(to_pyvalue_err)
    }

    /// Decode an ISS security card with the original receipt time.
    #[staticmethod]
    #[pyo3(name = "from_response")]
    fn py_from_response(
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        secid: &str,
    ) -> PyResult<Self> {
        Self::from_response(response, received_ns.into(), secid).map_err(to_pyvalue_err)
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl MoexOptionDescription {
    /// Build a strategy request restricted to this contract at the supplied clock.
    #[pyo3(name = "settlement_request")]
    fn py_settlement_request(
        &self,
        start: &str,
        end: &str,
        as_of_ns: u64,
    ) -> PyResult<(DataType, HashMap<String, String>)> {
        let (kind, params) = self
            .settlement_request(
                derivative_date(start)?,
                derivative_date(end)?,
                as_of_ns.into(),
            )
            .map_err(to_pyvalue_err)?;
        Ok((kind, settlement_dates(&params)?))
    }

    /// Check a half-open candle range against the option's published Moscow listing dates.
    #[pyo3(name = "check_bar_window")]
    fn py_check_bar_window(&self, start_ns: u64, end_ns: u64, as_of_ns: u64) -> PyResult<()> {
        self.check_bar_window(
            UnixNanos::from(start_ns).to_datetime_utc(),
            UnixNanos::from(end_ns).to_datetime_utc(),
            as_of_ns.into(),
        )
        .map_err(to_pyvalue_err)
    }

    /// Decode an ISS security card with the original receipt time.
    #[staticmethod]
    #[pyo3(name = "from_response")]
    fn py_from_response(
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        secid: &str,
    ) -> PyResult<Self> {
        Self::from_response(response, received_ns.into(), secid).map_err(to_pyvalue_err)
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl MoexContractSnapshot {
    /// Decode all listings in a projected ISS securities response.
    #[staticmethod]
    #[pyo3(name = "from_board_response")]
    fn py_from_board_response(
        py: Python<'_>,
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        board: &str,
    ) -> PyResult<Vec<Self>> {
        py.detach(|| Self::from_board_response(response, received_ns.into(), board))
            .map_err(to_pyvalue_err)
    }

    /// Decode a projected ISS securities table with the original receipt time.
    #[staticmethod]
    #[pyo3(name = "from_response")]
    fn py_from_response(
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        board: &str,
        secid: &str,
    ) -> PyResult<Self> {
        Self::from_response(response, received_ns.into(), board, secid).map_err(to_pyvalue_err)
    }
}

macro_rules! daily_variation_methods {
    ($row:ident) => {
        #[pyo3_stub_gen::derive::gen_stub_pymethods]
        #[pymethods]
        impl $row {
            /// Select the latest visible receipt per trading date and instrument.
            #[staticmethod]
            #[pyo3(name = "latest_visible")]
            fn py_latest_visible(rows: Vec<$row>, as_of_ns: u64) -> PyResult<Vec<$row>> {
                Self::latest_visible(&rows, as_of_ns.into()).map_err(to_pyvalue_err)
            }

            /// Estimate one contract in RUB kopecks with an optional foreign tick fixing.
            #[pyo3(name = "indicative_price_kopecks", signature = (terms_json, effective_ns, as_of_ns, fixing=None))]
            fn py_indicative_price_kopecks(
                &self,
                terms_json: &str,
                effective_ns: u64,
                as_of_ns: u64,
                fixing: Option<&MoexIndicativeRate>,
            ) -> PyResult<i128> {
                let book = TermsBook::new(parse_terms(terms_json)?).map_err(to_pyvalue_err)?;
                self.indicative_price_kopecks(&book, effective_ns.into(), as_of_ns.into(), fixing)
                    .map_err(to_pyvalue_err)
            }

            /// Estimate opening position VM in RUB kopecks using the current fixing.
            /// Supply consecutive settlements of one futures or margined option issue.
            #[pyo3(name = "indicative_position_kopecks", signature = (previous, terms_json, contracts, effective_ns, as_of_ns, fixing=None))]
            fn py_indicative_position_kopecks(
                &self,
                previous: &$row,
                terms_json: &str,
                contracts: i64,
                effective_ns: (u64, u64),
                as_of_ns: u64,
                fixing: Option<&MoexIndicativeRate>,
            ) -> PyResult<i128> {
                let book = TermsBook::new(parse_terms(terms_json)?).map_err(to_pyvalue_err)?;
                self.indicative_position_kopecks(
                    previous, &book, contracts, (effective_ns.0.into(), effective_ns.1.into()),
                    as_of_ns.into(), fixing,
                ).map_err(to_pyvalue_err)
            }

            /// Return the currency and exact settlement price variation in nanounits.
            fn variation_margin_nanos(
                &self,
                previous: &$row,
                terms_json: &str,
                treatment_json: &str,
                contracts: i64,
                effective_ns: (u64, u64),
                as_of_ns: u64,
            ) -> PyResult<(Currency, i128)> {
                let book = TermsBook::new(parse_terms(terms_json)?).map_err(to_pyvalue_err)?;
                let treatment = serde_json::from_str(treatment_json).map_err(to_pyvalue_err)?;
                let amount = self
                    .variation_margin(
                        previous,
                        &book,
                        treatment,
                        contracts,
                        (effective_ns.0.into(), effective_ns.1.into()),
                        as_of_ns.into(),
                    )
                    .map_err(to_pyvalue_err)?;
                Ok((amount.currency, amount.amount_nanos))
            }
        }
    };
}

daily_variation_methods!(MoexFuturesSettlement);
daily_variation_methods!(MoexOptionSettlement);

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl MoexFuturesSettlement {
    /// Calculate signed funding per contract using only evidence visible at the strategy clock.
    #[pyo3(name = "funding_kopecks")]
    fn py_funding_kopecks(&self, specifications_json: &str, as_of_ns: u64) -> PyResult<i64> {
        let specs: Vec<crate::moex::PerpetualSpecification> =
            serde_json::from_str(specifications_json).map_err(to_pyvalue_err)?;
        self.funding_kopecks(&specs, as_of_ns.into())
            .map_err(to_pyvalue_err)
    }
}

/// Daily RFUD history with signed exchange funding amounts and original receipt clock.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "MoexFuturesHistory",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyMoexFuturesHistory {
    inner: crate::moex::IssFuturesHistory,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexFuturesHistory {
    /// Verify the quarterly Si expiry price against the next day's official USD rate.
    fn si_expiration_close(
        &self,
        card: &MoexFuturesDescription,
        contract: &FuturesContract,
        usd_rub: &str,
        effective: &str,
        rate_received_ns: u64,
        as_of_ns: u64,
    ) -> PyResult<InstrumentClose> {
        self.inner
            .si_expiration_close(
                card,
                contract,
                Decimal::from_str_exact(usd_rub).map_err(to_pyvalue_err)?,
                effective.parse().map_err(to_pyvalue_err)?,
                rate_received_ns.into(),
                as_of_ns.into(),
            )
            .map_err(to_pyvalue_err)
    }

    /// Bind the whole page to one contract at the later of the two receipt clocks.
    fn observations_for(
        &self,
        card: &MoexFuturesDescription,
        as_of_ns: u64,
    ) -> PyResult<Vec<MoexFuturesSettlement>> {
        self.inner
            .observations_for(card, as_of_ns.into())
            .map_err(to_pyvalue_err)
    }

    /// Return native daily observations at the original receipt time.
    fn observations(&self) -> PyResult<Vec<MoexFuturesSettlement>> {
        self.inner.observations().map_err(to_pyvalue_err)
    }

    /// Verify an archived RFUD response and restore its original receipt timestamp.
    #[staticmethod]
    fn from_archive(
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        expected: &str,
        secid: &str,
        start: &str,
        end: &str,
    ) -> PyResult<Self> {
        let inner = crate::moex::IssFuturesHistory::from_archive(
            archive,
            expected,
            secid,
            derivative_date(start)?,
            derivative_date(end)?,
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }

    /// Decode a bounded RFUD response for the given inclusive Moscow dates.
    #[staticmethod]
    fn from_response(
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        secid: &str,
        start: &str,
        end: &str,
    ) -> PyResult<Self> {
        let inner = crate::moex::IssFuturesHistory::from_response(
            response,
            received_ns.into(),
            secid,
            derivative_date(start)?,
            derivative_date(end)?,
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }

    /// Compute retrospective signed kopecks per native contract using dated RFUD specifications.
    fn funding_kopecks(&self, specifications_json: &str) -> PyResult<Vec<(String, i64)>> {
        let specs: Vec<crate::moex::PerpetualSpecification> =
            serde_json::from_str(specifications_json).map_err(to_pyvalue_err)?;
        let rows = self.inner.funding_kopecks(&specs).map_err(to_pyvalue_err)?;
        Ok(rows
            .into_iter()
            .map(|(day, amount)| (day.to_string(), amount))
            .collect())
    }

    /// Build the native perpetual mark component from separately sourced final unit amounts.
    #[staticmethod]
    fn perpetual_settlement_json(
        specification_json: &str,
        fixing_json: &str,
        at_ns: u64,
    ) -> PyResult<String> {
        let spec: crate::moex::PerpetualSpecification =
            serde_json::from_str(specification_json).map_err(to_pyvalue_err)?;
        let fixing = serde_json::from_str(fixing_json).map_err(to_pyvalue_err)?;
        let settlement = spec
            .settlement(&fixing, at_ns.into())
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&settlement).map_err(to_pyvalue_err)
    }

    /// Trade date, settlement price, `SwapRate`, `SwapRateCurr` and open interest.
    #[getter]
    fn rows(&self) -> Vec<PySettlement> {
        self.inner
            .rows
            .iter()
            .map(|row| {
                (
                    row.trade_date.to_string(),
                    row.settle_price.map(|v| v.to_string()),
                    row.swap_rate_rub.map(|v| v.to_string()),
                    row.swap_rate_curr.map(|v| v.to_string()),
                    row.open_position,
                )
            })
            .collect()
    }

    #[getter]
    fn secid(&self) -> &str {
        &self.inner.secid
    }

    #[getter]
    fn received_ns(&self) -> u64 {
        self.inner.received_at.as_u64()
    }

    #[getter]
    fn source_sha256(&self) -> &str {
        &self.inner.source_sha256
    }
}

type PyOptionSettlement = (
    String,
    Option<String>,
    Option<String>,
    Option<u64>,
    Option<String>,
    u64,
    u64,
);

/// Verified indicative rates including the receipt and source of an empty page.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "MoexIndicativeHistory",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyMoexIndicativeHistory {
    inner: crate::moex::IssIndicativeHistory,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexIndicativeHistory {
    /// Verify an indicative archive for completed Moscow dates.
    #[staticmethod]
    fn from_archive(
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        expected: &str,
        base: &str,
        start: &str,
        end: &str,
    ) -> PyResult<Self> {
        let inner = crate::moex::IssIndicativeHistory::from_archive(
            archive,
            expected,
            base,
            derivative_date(start)?,
            derivative_date(end)?,
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }

    #[getter]
    fn received_ns(&self) -> u64 {
        self.inner.received_at.as_u64()
    }

    #[getter]
    fn source_sha256(&self) -> &str {
        &self.inner.source_sha256
    }

    #[getter]
    fn rows(&self) -> Vec<MoexIndicativeRate> {
        self.inner.rows.clone()
    }
}

/// Daily ROPD history with option marks and trade observations and original receipt clock.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "MoexOptionHistory",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyMoexOptionHistory {
    inner: crate::moex::IssOptionHistory,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexOptionHistory {
    /// Bind ROPD observations to the card's inclusive board coverage at the given clock.
    fn observations_for(
        &self,
        card: &MoexOptionDescription,
        as_of_ns: u64,
    ) -> PyResult<Vec<MoexOptionSettlement>> {
        self.inner
            .observations_for(card, as_of_ns.into())
            .map_err(to_pyvalue_err)
    }

    /// Return native daily observations at the original receipt time.
    fn observations(&self) -> PyResult<Vec<MoexOptionSettlement>> {
        self.inner.observations().map_err(to_pyvalue_err)
    }

    /// Verify an archived ROPD response and restore its original receipt timestamp.
    #[staticmethod]
    fn from_archive(
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        expected: &str,
        secid: &str,
        start: &str,
        end: &str,
    ) -> PyResult<Self> {
        let inner = crate::moex::IssOptionHistory::from_archive(
            archive,
            expected,
            secid,
            derivative_date(start)?,
            derivative_date(end)?,
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }

    /// Decode a bounded ROPD response for the given inclusive Moscow dates.
    #[staticmethod]
    fn from_response(
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        secid: &str,
        start: &str,
        end: &str,
    ) -> PyResult<Self> {
        let inner = crate::moex::IssOptionHistory::from_response(
            response,
            received_ns.into(),
            secid,
            derivative_date(start)?,
            derivative_date(end)?,
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }

    /// Date, settlement, theoretical price, open interest, traded close, volume and trade count.
    #[getter]
    fn rows(&self) -> Vec<PyOptionSettlement> {
        self.inner
            .rows
            .iter()
            .map(|row| {
                (
                    row.trade_date.to_string(),
                    row.settle_price.map(|v| v.to_string()),
                    row.theoretical_price.map(|v| v.to_string()),
                    row.open_position,
                    row.traded_close.map(|v| v.to_string()),
                    row.volume,
                    row.num_trades,
                )
            })
            .collect()
    }

    #[getter]
    fn secid(&self) -> &str {
        &self.inner.secid
    }

    #[getter]
    fn received_ns(&self) -> u64 {
        self.inner.received_at.as_u64()
    }

    #[getter]
    fn source_sha256(&self) -> &str {
        &self.inner.source_sha256
    }
}

type PyShareSession = (
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    u64,
    u64,
    String,
);

/// Daily TQBR history with traded share totals and original receipt clock.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "MoexShareHistory",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyMoexShareHistory {
    inner: crate::moex::IssShareHistory,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexShareHistory {
    /// Check aggregate OHLCV with the first Moscow date selected from the exchange schedule.
    #[pyo3(signature=(trade_date,first_date,bars,*,as_of_ns))]
    fn matches_bars(
        &self,
        py: Python<'_>,
        trade_date: &str,
        first_date: &str,
        bars: Vec<Bar>,
        as_of_ns: u64,
    ) -> PyResult<bool> {
        let day = derivative_date(trade_date)?;
        let first = derivative_date(first_date)?;
        py.detach(move || self.inner.matches_bars(day, first, &bars, as_of_ns.into()))
            .map_err(to_pyvalue_err)
    }

    /// Verify an archived TQBR response and restore its original receipt timestamp.
    #[staticmethod]
    fn from_archive(
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        expected: &str,
        secid: &str,
        start: &str,
        end: &str,
    ) -> PyResult<Self> {
        let inner = crate::moex::IssShareHistory::from_archive(
            archive,
            expected,
            secid,
            derivative_date(start)?,
            derivative_date(end)?,
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }

    /// Decode a bounded TQBR response for the given inclusive Moscow dates.
    #[staticmethod]
    fn from_response(
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        secid: &str,
        start: &str,
        end: &str,
    ) -> PyResult<Self> {
        let inner = crate::moex::IssShareHistory::from_response(
            response,
            received_ns.into(),
            secid,
            derivative_date(start)?,
            derivative_date(end)?,
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }

    /// Trade date, session date, open, high, low, close, share volume, trades and turnover.
    #[getter]
    fn rows(&self) -> Vec<PyShareSession> {
        self.inner
            .rows
            .iter()
            .map(|row| {
                (
                    row.trade_date.to_string(),
                    row.session_date.to_string(),
                    row.open.map(|v| v.to_string()),
                    row.high.map(|v| v.to_string()),
                    row.low.map(|v| v.to_string()),
                    row.close.map(|v| v.to_string()),
                    row.volume,
                    row.num_trades,
                    row.turnover.to_string(),
                )
            })
            .collect()
    }

    #[getter]
    fn secid(&self) -> &str {
        &self.inner.secid
    }

    #[getter]
    fn received_ns(&self) -> u64 {
        self.inner.received_at.as_u64()
    }

    #[getter]
    fn source_sha256(&self) -> &str {
        &self.inner.source_sha256
    }
}

type PyShareListing = (InstrumentId, String, String, String, u64, String);

/// Filtered ISS reference rows with their receipt time and response digest.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "MoexShareBoard",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyMoexShareBoard {
    inner: crate::moex::IssShareBoard,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexShareBoard {
    /// Decode a trusted board response with the requested columns in ISS order.
    #[staticmethod]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts owned sequences of security types and statuses"
    )]
    fn from_response(
        #[gen_stub(override_type(type_repr = "bytes"))] response: &[u8],
        received_ns: u64,
        board: &str,
        security_types: Vec<String>,
        statuses: Vec<String>,
    ) -> PyResult<Self> {
        let inner = crate::moex::IssShareBoard::from_response(
            response,
            received_ns.into(),
            board,
            &security_types,
            &statuses,
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }

    /// Native ID, ISIN, security type, status, lot size and decimal price step.
    #[getter]
    fn listings(&self) -> Vec<PyShareListing> {
        self.inner
            .listings()
            .iter()
            .map(|row| {
                (
                    row.id,
                    row.isin.clone(),
                    row.security_type.clone(),
                    row.status.clone(),
                    row.lot,
                    row.tick.to_string(),
                )
            })
            .collect()
    }

    #[getter]
    fn received_ns(&self) -> u64 {
        self.inner.received_at().as_u64()
    }

    #[getter]
    fn source_sha256(&self) -> &str {
        self.inner.source_sha256()
    }
}

/// A verified MOEX ISS request range with its original receipt clocks and response bytes.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "MoexCandleHistory",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyMoexCandleHistory {
    inner: IssHistory,
    security: Security,
    mapping: BarMapping,
    start: Timestamp,
    end: Timestamp,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexCandleHistory {
    /// Verify a trusted SHA-256 and expected request identity without a broker connection.
    #[staticmethod]
    #[pyo3(signature = (archive, digest, *, security, mapping, start, end))]
    fn from_archive(
        py: Python<'_>,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        digest: &str,
        security: PyMoexSecurity,
        mapping: PyRussianBarMapping,
        start: Timestamp,
        end: Timestamp,
    ) -> PyResult<Self> {
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let inner = py
            .detach(|| {
                IssHistory::from_archive(
                    archive,
                    digest,
                    &security.inner,
                    mapping.inner,
                    start,
                    end,
                )
            })
            .map_err(to_pyvalue_err)?;
        Ok(Self {
            inner,
            security: security.inner,
            mapping: mapping.inner,
            start,
            end,
        })
    }

    /// Return the SHA-256 and portable archive bytes. Store the digest separately.
    fn to_archive<'py>(&self, py: Python<'py>) -> PyResult<(String, Bound<'py, PyBytes>)> {
        let (digest, bytes) = py
            .detach(|| {
                self.inner
                    .to_archive(&self.security, self.mapping, self.start, self.end)
            })
            .map_err(to_pyvalue_err)?;
        Ok((digest, PyBytes::new(py, &bytes)))
    }

    /// Replay observed bars or explicitly model availability after the close.
    #[pyo3(signature = (*, assumed_delay_ns=None))]
    fn replay(&self, py: Python<'_>, assumed_delay_ns: Option<u64>) -> PyResult<Vec<Bar>> {
        let availability = assumed_delay_ns.map_or(
            ReplayAvailability::Observed,
            ReplayAvailability::AssumedDelayNs,
        );
        py.detach(|| {
            self.inner.replay(
                &self.security,
                self.mapping,
                self.start,
                self.end,
                availability,
            )
        })
        .map_err(to_pyvalue_err)
    }

    /// Index this observation in an existing Unix cache directory for `LiveNode`.
    fn publish_to_cache(&self, py: Python<'_>, directory: PathBuf) -> PyResult<String> {
        #[cfg(unix)]
        {
            py.detach(|| {
                self.inner.publish_to_cache(
                    &HistoryCache::new(directory)?,
                    &self.security,
                    self.mapping,
                    self.start,
                    self.end,
                )
            })
            .map_err(to_pyvalue_err)
        }
        #[cfg(not(unix))]
        {
            let _ = (py, directory);
            Err(to_pyvalue_err("historical disk cache requires Unix"))
        }
    }

    /// Board-specific security used for the request.
    #[getter]
    fn security(&self) -> PyMoexSecurity {
        PyMoexSecurity {
            inner: self.security.clone(),
        }
    }

    /// Native grid used to convert this segment.
    #[getter]
    fn mapping(&self) -> PyRussianBarMapping {
        PyRussianBarMapping {
            inner: self.mapping,
        }
    }

    #[getter]
    fn start(&self) -> Timestamp {
        self.start
    }

    #[getter]
    fn end(&self) -> Timestamp {
        self.end
    }

    /// Receipt time in UTC nanoseconds and SHA-256 per response, including empty pages.
    #[getter]
    fn receipts(&self) -> Vec<(u64, String)> {
        self.inner
            .pages
            .iter()
            .map(|page| (page.received_at.as_u64(), page.sha256.clone()))
            .collect()
    }
}

/// Verified public trades retaining the receipt time of each source response.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankTradeHistory",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyTBankTradeHistory {
    inner: TradeHistory,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankTradeHistory {
    /// Return event-ordered ticks, total count and the full event digest.
    ///
    /// Individual receipt times are retained but excluded from the digest.
    fn event_page(
        &self,
        py: Python<'_>,
        offset: usize,
        limit: usize,
    ) -> PyResult<(Vec<TradeTick>, usize, String)> {
        let ticks = self.inner.event_ticks();
        if limit == 0 || offset > ticks.len() {
            return Err(to_pyvalue_err("invalid trade page"));
        }
        py.detach(|| {
            let end = offset.saturating_add(limit).min(ticks.len());
            Ok((
                ticks[offset..end].to_vec(),
                ticks.len(),
                self.inner.event_sha256(),
            ))
        })
    }

    /// Return one nonempty group per instrument for `ParquetDataCatalog.write_trades`.
    /// Groups follow request order and use a common display precision per instrument.
    #[pyo3(signature = (*, assumed_delay_ns=None))]
    fn catalog_partitions(
        &self,
        py: Python<'_>,
        assumed_delay_ns: Option<u64>,
    ) -> PyResult<Vec<Vec<TradeTick>>> {
        let availability = assumed_delay_ns.map_or(
            ReplayAvailability::Observed,
            ReplayAvailability::AssumedDelayNs,
        );
        py.detach(|| self.inner.catalog_partitions(availability))
            .map_err(to_pyvalue_err)
    }

    /// Replay by original receipt time or by exchange time plus an assumed delay.
    #[pyo3(signature = (*, assumed_delay_ns=None))]
    fn replay(&self, py: Python<'_>, assumed_delay_ns: Option<u64>) -> PyResult<Vec<TradeTick>> {
        let availability = assumed_delay_ns.map_or(
            ReplayAvailability::Observed,
            ReplayAvailability::AssumedDelayNs,
        );
        py.detach(|| self.inner.replay(availability))
            .map_err(to_pyvalue_err)
    }
}

/// A verified T-Bank request range with its original receipt clocks and response bytes.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankCandleHistory",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyTBankCandleHistory {
    inner: CandleHistory,
    environment: Environment,
    instrument_id: String,
    mapping: BarMapping,
    start: Timestamp,
    end: Timestamp,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankCandleHistory {
    /// Verify a trusted SHA-256 and expected request identity without a broker connection.
    #[staticmethod]
    #[pyo3(signature = (archive, digest, *, environment, instrument_id, mapping, start, end))]
    #[expect(
        clippy::too_many_arguments,
        reason = "offline replay requires the complete request identity"
    )]
    fn from_archive(
        py: Python<'_>,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        digest: &str,
        environment: &str,
        instrument_id: String,
        mapping: PyRussianBarMapping,
        start: Timestamp,
        end: Timestamp,
    ) -> PyResult<Self> {
        let environment = parse_tbank_environment(environment)?;
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let inner = py
            .detach(|| {
                CandleHistory::from_archive(
                    archive,
                    digest,
                    environment,
                    &instrument_id,
                    mapping.inner,
                    start,
                    end,
                )
            })
            .map_err(to_pyvalue_err)?;
        Ok(Self {
            inner,
            environment,
            instrument_id,
            mapping: mapping.inner,
            start,
            end,
        })
    }

    /// Return the SHA-256 and portable archive bytes. Store the digest separately.
    fn to_archive<'py>(&self, py: Python<'py>) -> PyResult<(String, Bound<'py, PyBytes>)> {
        let (digest, bytes) = py
            .detach(|| {
                self.inner.to_archive(
                    self.environment,
                    &self.instrument_id,
                    self.mapping,
                    self.start,
                    self.end,
                )
            })
            .map_err(to_pyvalue_err)?;
        Ok((digest, PyBytes::new(py, &bytes)))
    }

    /// Index this observation in an existing Unix cache directory for `LiveNode`.
    fn publish_to_cache(&self, py: Python<'_>, directory: PathBuf) -> PyResult<String> {
        #[cfg(unix)]
        {
            py.detach(|| {
                self.inner.publish_to_cache(
                    &HistoryCache::new(directory)?,
                    self.environment,
                    &self.instrument_id,
                    self.mapping,
                    self.start,
                    self.end,
                )
            })
            .map_err(to_pyvalue_err)
        }
        #[cfg(not(unix))]
        {
            let _ = (py, directory);
            Err(to_pyvalue_err("historical disk cache requires Unix"))
        }
    }

    /// Replay observed bars or explicitly model availability after the close.
    #[pyo3(signature = (*, assumed_delay_ns=None))]
    fn replay(&self, py: Python<'_>, assumed_delay_ns: Option<u64>) -> PyResult<Vec<Bar>> {
        let availability = assumed_delay_ns.map_or(
            ReplayAvailability::Observed,
            ReplayAvailability::AssumedDelayNs,
        );
        py.detach(|| {
            self.inner.replay_with_availability(
                self.environment,
                &self.instrument_id,
                self.mapping,
                self.start,
                self.end,
                availability,
            )
        })
        .map_err(to_pyvalue_err)
    }

    /// Broker UID used for this request.
    #[getter]
    fn instrument_id(&self) -> &str {
        &self.instrument_id
    }

    /// Native grid used to convert this segment.
    #[getter]
    fn mapping(&self) -> PyRussianBarMapping {
        PyRussianBarMapping {
            inner: self.mapping,
        }
    }

    #[getter]
    fn start(&self) -> Timestamp {
        self.start
    }

    #[getter]
    fn end(&self) -> Timestamp {
        self.end
    }

    /// Receipt time in UTC nanoseconds and SHA-256 per response, including empty pages.
    #[getter]
    fn receipts(&self) -> Vec<(u64, String)> {
        self.inner
            .evidence
            .iter()
            .map(|page| (page.received_at.as_u64(), page.sha256.clone()))
            .collect()
    }
}

type ScheduleResult = (
    String,
    u64,
    Vec<(String, bool, Vec<(String, String, String)>)>,
);

fn schedule_result(evidence: TradingScheduleEvidence) -> anyhow::Result<ScheduleResult> {
    let days = evidence
        .days()?
        .into_iter()
        .map(|day| {
            let windows = day
                .intervals
                .into_iter()
                .map(|item| {
                    (
                        item.kind,
                        item.interval.start_ts.to_string(),
                        item.interval.end_ts.to_string(),
                    )
                })
                .collect::<Vec<_>>();
            (day.date.to_string(), day.is_trading_day, windows)
        })
        .collect::<Vec<_>>();
    Ok((evidence.sha256, evidence.received_at.as_u64(), days))
}

/// Broker structured note terms, including OTC and matured listings.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankStructuredNote",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
pub struct PyTBankStructuredNote {
    inner: StructuredNote,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankStructuredNote {
    #[getter]
    fn instrument_id(&self) -> PyResult<InstrumentId> {
        self.inner.instrument_id().map_err(to_pyvalue_err)
    }

    /// Decode a captured `StructuredNotes` response in broker order.
    #[staticmethod]
    fn from_catalog_json(response: &str) -> PyResult<Vec<Self>> {
        let response = serde_json::from_str(response).map_err(to_pyvalue_err)?;
        Ok(StructuredNote::from_catalog(response)
            .map_err(to_pyvalue_err)?
            .into_iter()
            .map(|inner| Self { inner })
            .collect())
    }

    #[getter]
    fn uid(&self) -> &str {
        &self.inner.uid
    }

    #[getter]
    fn position_uid(&self) -> &str {
        &self.inner.position_uid
    }

    #[getter]
    fn ticker(&self) -> &str {
        &self.inner.ticker
    }

    #[getter]
    fn class_code(&self) -> &str {
        &self.inner.class_code
    }

    #[getter]
    fn figi(&self) -> &str {
        &self.inner.figi
    }

    #[getter]
    fn isin(&self) -> &str {
        &self.inner.isin
    }

    #[getter]
    fn name(&self) -> &str {
        &self.inner.name
    }

    #[getter]
    fn real_exchange(&self) -> &str {
        &self.inner.real_exchange
    }

    #[getter]
    fn exchange(&self) -> &str {
        &self.inner.exchange
    }

    #[getter]
    fn kind(&self) -> &str {
        &self.inner.kind
    }

    #[getter]
    fn issue_kind(&self) -> &str {
        &self.inner.issue_kind
    }

    #[getter]
    fn currency(&self) -> &str {
        &self.inner.currency
    }

    #[getter]
    fn nominal(&self) -> Option<String> {
        self.inner.nominal.map(|v| v.to_string())
    }

    #[getter]
    fn lot_size(&self) -> u32 {
        self.inner.lot_size
    }

    #[getter]
    fn price_increment(&self) -> Option<String> {
        self.inner.price_increment.map(|v| v.to_string())
    }

    #[getter]
    fn placement_ns(&self) -> Option<u64> {
        self.inner.placement_ns.map(|v| v.as_u64())
    }

    #[getter]
    fn initial_fixing_ns(&self) -> Option<u64> {
        self.inner.initial_fixing_ns.map(|v| v.as_u64())
    }

    #[getter]
    fn maturity_ns(&self) -> u64 {
        self.inner.maturity_ns.as_u64()
    }

    #[getter]
    fn safety_barrier_percent(&self) -> String {
        self.inner.safety_barrier_percent.to_string()
    }

    #[getter]
    fn observation_principle(&self) -> &str {
        &self.inner.observation_principle
    }

    #[getter]
    fn observation_frequency(&self) -> &str {
        &self.inner.observation_frequency
    }

    #[getter]
    fn portfolio_logic(&self) -> &str {
        &self.inner.portfolio_logic
    }

    #[getter]
    fn coupon_period_base(&self) -> &str {
        &self.inner.coupon_period_base
    }

    #[getter]
    fn coupon_saving(&self) -> bool {
        self.inner.coupon_saving
    }

    /// Underlying UID, asset type and optional initial price.
    #[getter]
    fn basic_assets(&self) -> Vec<(String, String, Option<String>)> {
        self.inner
            .basic_assets
            .iter()
            .map(|asset| {
                (
                    asset.uid.clone(),
                    asset.kind.clone(),
                    asset.initial_price.map(|v| v.to_string()),
                )
            })
            .collect()
    }

    /// Yield type and exact published value in broker order.
    #[getter]
    fn yields(&self) -> Vec<(String, String)> {
        self.inner
            .yields
            .iter()
            .map(|item| (item.kind.clone(), item.value.to_string()))
            .collect()
    }

    #[getter]
    fn qualified_only(&self) -> bool {
        self.inner.qualified_only
    }

    #[getter]
    fn required_tests(&self) -> Vec<String> {
        self.inner.required_tests.clone()
    }

    #[getter]
    fn api_trade_available(&self) -> bool {
        self.inner.api_trade_available
    }

    #[getter]
    fn buy_available(&self) -> bool {
        self.inner.buy_available
    }

    #[getter]
    fn sell_available(&self) -> bool {
        self.inner.sell_available
    }

    #[getter]
    fn trading_status(&self) -> &str {
        &self.inner.trading_status
    }
}

fn note_price_source(source: &str) -> PyResult<NotePriceSource> {
    match source {
        "last" => Ok(NotePriceSource::Last),
        "close" => Ok(NotePriceSource::Close),
        _ => Err(to_pyvalue_err("expected last or close")),
    }
}

/// Structured note price evidence. Recheck at the decision timestamp before use.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankStructuredNotePrice",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
pub struct PyTBankStructuredNotePrice {
    inner: StructuredNotePrice,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankStructuredNotePrice {
    /// Replay one broker response against matching terms at its original receipt time.
    #[staticmethod]
    fn from_response_json(
        notes: Vec<PyTBankStructuredNote>,
        source: &str,
        response: &str,
        received_at_ns: u64,
    ) -> PyResult<Vec<Self>> {
        let notes = notes.into_iter().map(|n| n.inner).collect::<Vec<_>>();
        let response = serde_json::from_str(response).map_err(to_pyvalue_err)?;
        Ok(StructuredNotePrice::from_response(
            &notes,
            note_price_source(source)?,
            response,
            received_at_ns.into(),
        )
        .map_err(to_pyvalue_err)?
        .into_iter()
        .map(|inner| Self { inner })
        .collect())
    }

    #[getter]
    fn uid(&self) -> &str {
        self.inner.uid()
    }

    #[getter]
    fn instrument_id(&self) -> InstrumentId {
        self.inner.instrument_id()
    }

    #[getter]
    fn source(&self) -> &str {
        match self.inner.source() {
            NotePriceSource::Last => "last",
            NotePriceSource::Close => "close",
        }
    }

    #[getter]
    fn reported_price(&self) -> Option<String> {
        self.inner.reported_price().map(|p| p.to_string())
    }

    #[getter]
    fn ts_event(&self) -> Option<u64> {
        self.inner.ts_event().map(|t| t.as_u64())
    }

    #[getter]
    fn received_at_ns(&self) -> u64 {
        self.inner.received_at().as_u64()
    }

    /// Return the currency and exact value in nanounits for signed individual notes.
    /// Prices require independent dated quotation terms. Accrued interest is excluded.
    fn valuation_nanos(
        &self,
        terms_json: &str,
        quantity: Decimal,
        at_ns: u64,
        max_age_ns: u64,
    ) -> PyResult<(Currency, i128)> {
        let book = TermsBook::new(parse_terms(terms_json)?).map_err(to_pyvalue_err)?;
        let value = self
            .inner
            .valuation(&book, quantity, at_ns.into(), max_age_ns)
            .map_err(to_pyvalue_err)?;
        Ok((value.currency, value.amount_nanos))
    }

    /// Verify a separately published clean-percent debt quote and return a native bond.
    fn bond_mark(
        &self,
        terms_json: &str,
        quote_json: &str,
        at_ns: u64,
        max_age_ns: u64,
    ) -> PyResult<Bond> {
        let book = TermsBook::new(parse_terms(terms_json)?).map_err(to_pyvalue_err)?;
        let quote = serde_json::from_str(quote_json).map_err(to_pyvalue_err)?;
        self.inner
            .bond_mark(&book, &quote, at_ns.into(), max_age_ns)
            .map_err(to_pyvalue_err)
    }

    /// Return the verified exchange price, event time and receipt time.
    fn last_price(&self, at_ns: u64, max_age_ns: u64) -> PyResult<(Price, u64, u64)> {
        let row = self
            .inner
            .last_price(at_ns.into(), max_age_ns)
            .map_err(to_pyvalue_err)?;
        Ok((row.price, row.ts_event.as_u64(), row.ts_init.as_u64()))
    }

    /// Return the verified native closing event.
    fn session_close(&self, at_ns: u64, max_age_ns: u64) -> PyResult<InstrumentClose> {
        self.inner
            .session_close(at_ns.into(), max_age_ns)
            .map_err(to_pyvalue_err)
    }
}

/// Digital financial asset reference for data subscriptions only.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankDfa",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
pub struct PyTBankDfa {
    inner: DfaListing,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankDfa {
    /// Decode a captured Dfas response without connecting to the broker.
    #[staticmethod]
    fn from_catalog_json(response: &str) -> PyResult<Vec<Self>> {
        let response = serde_json::from_str(response).map_err(to_pyvalue_err)?;
        Ok(DfaListing::from_catalog(response)
            .map_err(to_pyvalue_err)?
            .into_iter()
            .map(|inner| Self { inner })
            .collect())
    }

    /// Build an explicit mapping and UID pair for `TBankDataClientConfig`.
    fn bar_mapping(&self, bar_type: BarType) -> PyResult<(PyRussianBarMapping, String)> {
        let (inner, uid) = self.inner.bar_mapping(bar_type).map_err(to_pyvalue_err)?;
        Ok((PyRussianBarMapping { inner }, uid))
    }

    #[getter]
    fn instrument_id(&self) -> InstrumentId {
        self.inner.instrument_id
    }

    #[getter]
    fn uid(&self) -> &str {
        self.inner.uid.as_str()
    }

    #[getter]
    fn position_uid(&self) -> &str {
        self.inner.position_uid.as_str()
    }

    #[getter]
    fn name(&self) -> &str {
        self.inner.name.as_str()
    }

    #[getter]
    fn kind(&self) -> &str {
        self.inner.kind.as_str()
    }

    #[getter]
    fn maturity_ns(&self) -> u64 {
        self.inner.maturity_ns.as_u64()
    }

    #[getter]
    fn nominal_rub(&self) -> Option<String> {
        self.inner.nominal_rub.map(|amount| amount.to_string())
    }

    #[getter]
    fn price_increment(&self) -> Option<String> {
        self.inner.price_increment.map(|tick| tick.to_string())
    }

    #[getter]
    fn lot_size(&self) -> u32 {
        self.inner.lot_size
    }

    #[getter]
    fn api_trade_available(&self) -> bool {
        self.inner.api_trade_available
    }
}

/// Broker status and order flags observed for one instrument.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankTradingStatus",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
pub struct PyTBankTradingStatus {
    inner: TradingStatus,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankTradingStatus {
    /// Return the native feed event with order entry flags for replay.
    fn to_instrument_status(&self) -> InstrumentStatus {
        self.inner.to_instrument_status()
    }

    #[getter]
    fn instrument_id(&self) -> InstrumentId {
        self.inner.instrument
    }

    #[getter]
    fn source_status(&self) -> &str {
        &self.inner.source_status
    }

    #[getter]
    fn api_trading(&self) -> bool {
        self.inner.api_trading
    }

    #[getter]
    fn limit_orders(&self) -> bool {
        self.inner.limit_orders
    }

    #[getter]
    fn market_orders(&self) -> bool {
        self.inner.market_orders
    }

    #[getter]
    fn observed_at_ns(&self) -> u64 {
        self.inner.observed_at.as_u64()
    }
}

fn snapshot_client(client: &TBankClient, provider: &PyTBankInstrumentProvider) -> TBankClient {
    let mut scoped = client.clone();
    scoped.snapshot_terms = provider.universe.historical_terms();
    scoped
}

fn provider_snapshot_mappings(
    provider: &PyTBankInstrumentProvider,
    instrument_ids: Vec<InstrumentId>,
    validate: fn(&[MarketMapping]) -> anyhow::Result<()>,
) -> PyResult<Vec<MarketMapping>> {
    let mappings = instrument_ids
        .into_iter()
        .map(|id| {
            provider
                .universe
                .mapping(id)
                .cloned()
                .ok_or_else(|| to_pyvalue_err("unmapped T-Bank instrument"))
        })
        .collect::<PyResult<Vec<_>>>()?;
    validate(&mappings).map_err(to_pyvalue_err)?;
    Ok(mappings)
}

fn snapshot_mappings(
    instruments: Vec<(PyRussianBarMapping, String)>,
    validate: fn(&[MarketMapping]) -> anyhow::Result<()>,
) -> PyResult<Vec<MarketMapping>> {
    let mappings = instruments
        .into_iter()
        .map(|(mapping, uid)| MarketMapping::from_bar(mapping.inner, &uid))
        .collect::<anyhow::Result<Vec<_>>>()
        .map_err(to_pyvalue_err)?;
    validate(&mappings).map_err(to_pyvalue_err)?;
    Ok(mappings)
}

/// One limit estimate with signed native positions and remaining RUB.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankDerivativeOrderPreview",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub(crate) struct PyTBankDerivativeOrderPreview {
    inner: crate::provider::DerivativeOrderPreview,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankDerivativeOrderPreview {
    #[getter]
    fn account_id(&self) -> AccountId {
        self.inner.account_id
    }

    #[getter]
    fn instrument_id(&self) -> InstrumentId {
        self.inner.instrument_id
    }

    #[getter]
    fn side(&self) -> OrderSide {
        self.inner.side
    }

    #[getter]
    fn lots(&self) -> i64 {
        self.inner.lots
    }

    #[getter]
    fn max_lots(&self) -> i64 {
        self.inner.max_lots
    }

    #[getter]
    fn position_units(&self) -> i64 {
        self.inner.position_units
    }

    #[getter]
    fn projected_units(&self) -> i64 {
        self.inner.projected_units
    }

    #[getter]
    fn required_cash(&self) -> Money {
        self.inner.required_cash
    }

    #[getter]
    fn remaining_cash(&self) -> Money {
        self.inner.remaining_cash
    }

    #[getter]
    fn commission(&self) -> Money {
        self.inner.commission
    }

    #[getter]
    fn exchange_limit_orders(&self) -> bool {
        self.inner.exchange_limit_orders
    }

    #[getter]
    fn observed_at_ns(&self) -> u64 {
        self.inner.observed_at.as_u64()
    }
}

/// Independent withdrawal amounts in exact currency nanounits.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankWithdrawal",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub(crate) struct PyTBankWithdrawal {
    inner: WithdrawalObservation,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankWithdrawal {
    #[getter]
    fn window_ns(&self) -> (u64, u64) {
        (
            self.inner.window.started_at.as_u64(),
            self.inner.window.received_at.as_u64(),
        )
    }

    #[getter]
    fn money_nanos(&self) -> Vec<(String, i128)> {
        self.inner
            .money
            .iter()
            .map(|m| (m.currency.to_string(), m.amount_nanos))
            .collect()
    }

    #[getter]
    fn blocked_nanos(&self) -> Vec<(String, i128)> {
        self.inner
            .blocked
            .iter()
            .map(|m| (m.currency.to_string(), m.amount_nanos))
            .collect()
    }

    #[getter]
    fn guarantee_nanos(&self) -> Vec<(String, i128)> {
        self.inner
            .guarantee
            .iter()
            .map(|m| (m.currency.to_string(), m.amount_nanos))
            .collect()
    }
}

/// Account-wide production margin components in exact RUB.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankAccountMargin",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub(crate) struct PyTBankAccountMargin {
    inner: ProductionMarginAudit,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankAccountMargin {
    #[getter]
    fn liquid_portfolio(&self) -> Money {
        self.inner.liquid_portfolio
    }

    #[getter]
    fn margin(&self) -> MarginBalance {
        self.inner.margin
    }

    #[getter]
    fn margin_with_orders(&self) -> Money {
        self.inner.margin_with_orders
    }

    #[getter]
    fn funds_shortfall(&self) -> Money {
        self.inner.funds_shortfall
    }
}

/// Futures collateral and commission in RUB for the full order quantity.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankFuturesOrderMargin",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub(crate) struct PyTBankFuturesOrderMargin {
    inner: FuturesOrderMargin,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankFuturesOrderMargin {
    /// Exact opening leverage as absolute notional and collateral in RUB nanounits.
    #[getter]
    fn opening_leverage_ratio(&self) -> PyResult<(i128, i128)> {
        self.inner.opening_leverage_ratio().map_err(to_pyvalue_err)
    }

    #[getter]
    fn notional(&self) -> Money {
        self.inner.notional
    }

    #[getter]
    fn broker_notional(&self) -> Money {
        self.inner.broker_notional
    }

    #[getter]
    fn reference_margin(&self) -> Money {
        self.inner.reference_margin
    }

    #[getter]
    fn order_margin(&self) -> Money {
        self.inner.order_margin
    }

    #[getter]
    fn commission(&self) -> Money {
        self.inner.commission
    }

    #[getter]
    fn required_cash(&self) -> Money {
        self.inner.required_cash
    }
}

/// Contract and broker premiums in RUB, with signed account cash flow.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankOptionOrderPremium",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub(crate) struct PyTBankOptionOrderPremium {
    inner: OptionOrderPremium,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankOptionOrderPremium {
    #[getter]
    fn contract_premium(&self) -> Money {
        self.inner.contract_premium
    }
    #[getter]
    fn broker_premium(&self) -> Money {
        self.inner.broker_premium
    }
    #[getter]
    fn commission(&self) -> Money {
        self.inner.commission
    }
    #[getter]
    fn cash_flow(&self) -> Money {
        self.inner.cash_flow
    }
}

/// Indicative cash amounts without a funding or trading permission check.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankCashOrderPrice",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub(crate) struct PyTBankCashOrderPrice {
    inner: CashOrderPrice,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankCashOrderPrice {
    #[getter]
    fn lots(&self) -> i64 {
        self.inner.lots
    }

    #[getter]
    fn accrued_interest(&self) -> Option<Money> {
        self.inner.accrued_interest
    }

    #[getter]
    fn principal(&self) -> Money {
        self.inner.principal
    }

    #[getter]
    fn commission(&self) -> Money {
        self.inner.commission
    }

    #[getter]
    fn estimated_cash_movement(&self) -> Money {
        self.inner.estimated_cash_movement
    }
}

/// Broker-checked own-funds limit estimate. Cash movement is an unsigned amount.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankOrderPreview",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub(crate) struct PyTBankOrderPreview {
    inner: ProductionOrderPreview,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankOrderPreview {
    #[getter]
    fn lots(&self) -> i64 {
        self.inner.lots
    }

    #[getter]
    fn max_lots(&self) -> i64 {
        self.inner.max_lots
    }

    #[getter]
    fn principal(&self) -> Money {
        self.inner.principal
    }

    #[getter]
    fn accrued_interest(&self) -> Option<Money> {
        self.inner.accrued_interest
    }

    #[getter]
    fn commission(&self) -> Money {
        self.inner.commission
    }

    #[getter]
    fn estimated_cash_movement(&self) -> Money {
        self.inner.estimated_cash_movement
    }
}

/// Open account reported by the selected broker environment.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankAccountAccess",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub(crate) struct PyTBankAccountAccess {
    inner: crate::accounts::AccountAccess,
    account_id: AccountId,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankAccountAccess {
    #[getter]
    fn account_id(&self) -> AccountId {
        self.account_id
    }

    #[getter]
    fn broker_account(&self) -> &str {
        &self.inner.account
    }

    #[getter]
    fn full_access(&self) -> bool {
        self.inner.full_access
    }

    #[getter]
    fn opened_at_ns(&self) -> Option<u64> {
        self.inner.opened_at.map(|stamp| stamp.as_u64())
    }

    #[getter]
    fn window_ns(&self) -> (u64, u64) {
        (
            self.inner.window.started_at.as_u64(),
            self.inner.window.received_at.as_u64(),
        )
    }
}

/// Read-only T-Bank history client with explicit sandbox or production endpoint.
#[derive(Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankHistoryClient",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub struct PyTBankHistoryClient {
    inner: TBankClient,
}

impl PyTBankHistoryClient {
    fn read_status_snapshot<'py>(
        &self,
        py: Python<'py>,
        mappings: Vec<MarketMapping>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let statuses = client
                .trading_status_snapshot(&mappings)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(statuses
                .into_iter()
                .map(|row| row.map(|inner| PyTBankTradingStatus { inner }))
                .collect::<Vec<_>>())
        })
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankHistoryClient {
    #[new]
    #[pyo3(signature = (environment, token, timeout_secs=30))]
    fn py_new(environment: &str, token: String, timeout_secs: u64) -> PyResult<Self> {
        let environment = parse_tbank_environment(environment)?;
        Ok(Self {
            inner: TBankClient::new(environment, SecretString::from(token), timeout_secs)
                .map_err(to_pyvalue_err)?,
        })
    }

    fn __repr__(&self) -> &'static str {
        "TBankHistoryClient"
    }

    /// List open accounts without selecting one or enabling execution.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankAccountAccess]]", imports = ("typing",)))]
    fn open_accounts<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let accounts = client.open_accounts().await.map_err(to_pyruntime_err)?;
            Ok(accounts
                .into_iter()
                .map(|(account_id, inner)| PyTBankAccountAccess { inner, account_id })
                .collect::<Vec<_>>())
        })
    }

    /// Resolve a unique open sandbox account by name after a lost response.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[str | None]", imports = ("typing",)))]
    fn sandbox_account_by_name<'py>(
        &self,
        py: Python<'py>,
        name: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .sandbox_account_by_name(&name)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Open a named sandbox account and return its verified broker ID.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[str]", imports = ("typing",)))]
    fn open_sandbox_account<'py>(
        &self,
        py: Python<'py>,
        name: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .open_sandbox_account(&name)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Deposit simulated RUB once and return the resulting RUB balance in nanounits.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[int]", imports = ("typing",)))]
    fn sandbox_pay_in<'py>(
        &self,
        py: Python<'py>,
        account: String,
        name: String,
        amount: Money,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let balance = client
                .sandbox_pay_in(&account, &name, amount)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(balance.amount_nanos)
        })
    }

    /// Close an empty named sandbox account after stopping all writers.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[None]", imports = ("typing",)))]
    fn close_empty_sandbox_account<'py>(
        &self,
        py: Python<'py>,
        account: String,
        name: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .close_empty_sandbox_account(&account, &name)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Discard an exact simulated RUB balance and close a flat sandbox after stopping writers.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[None]", imports = ("typing",)))]
    fn retire_funded_sandbox_account<'py>(
        &self,
        py: Python<'py>,
        account: String,
        name: String,
        expected_rub_nanos: i128,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .retire_funded_sandbox_account(&account, &name, expected_rub_nanos)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Return a client using paced ticker and board lookups for explicit MOEX selections.
    /// This does not change full catalog discovery or the original client.
    fn with_direct_lookups(&self) -> Self {
        Self {
            inner: self.inner.clone().with_direct_lookups(),
        }
    }

    /// Tighten the per-order RUB nanounit limit on cash buy and sell previews.
    /// Includes accrued interest and excludes fees. Does not change live admission.
    fn with_cash_preview_value_limit(&self, max_order_value_rub_nanos: i128) -> PyResult<Self> {
        Ok(Self {
            inner: self
                .inner
                .clone()
                .with_cash_preview_value_limit(max_order_value_rub_nanos)
                .map_err(to_pyvalue_err)?,
        })
    }

    /// Return structured note observations in request order for source last or close.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankStructuredNotePrice]]", imports = ("typing",)))]
    fn structured_note_prices<'py>(
        &self,
        py: Python<'py>,
        notes: Vec<PyTBankStructuredNote>,
        source: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let source = note_price_source(source)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let notes = notes.into_iter().map(|n| n.inner).collect::<Vec<_>>();
            let rows = client
                .structured_note_prices(&notes, source)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(rows
                .into_iter()
                .map(|inner| PyTBankStructuredNotePrice { inner })
                .collect::<Vec<_>>())
        })
    }

    /// Return current and matured structured notes in broker order.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankStructuredNote]]", imports = ("typing",)))]
    fn structured_notes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let rows = client.structured_notes().await.map_err(to_pyruntime_err)?;
            Ok(rows
                .into_iter()
                .map(|inner| PyTBankStructuredNote { inner })
                .collect::<Vec<_>>())
        })
    }

    /// Return a single structured note by broker UID.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankStructuredNote]", imports = ("typing",)))]
    fn structured_note_by_uid<'py>(
        &self,
        py: Python<'py>,
        uid: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .structured_note_by_uid(&uid)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankStructuredNote { inner })
        })
    }

    /// Return current and matured RUB DFAs in catalog order.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankDfa]]", imports = ("typing",)))]
    fn dfa_instruments<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let rows = client.dfa_instruments().await.map_err(to_pyruntime_err)?;
            Ok(rows
                .into_iter()
                .map(|inner| PyTBankDfa { inner })
                .collect::<Vec<_>>())
        })
    }

    /// Return the full broker reference response as JSON, including non-MOEX listings.
    /// No native instrument or trading permissions are inferred from these rows.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[str]", imports = ("typing",)))]
    fn instrument_catalog_json<'py>(
        &self,
        py: Python<'py>,
        method: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let kind = parse_catalog_method(method)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let response = client
                .instrument_catalog(kind)
                .await
                .map_err(to_pyruntime_err)?;
            serde_json::to_string(&response).map_err(to_pyruntime_err)
        })
    }

    /// List native ID, UID, optional FIGI, ticker and board by broker catalog method.
    /// Indicatives without a board have None for the native ID.
    /// Inactive rows are included. Discovery grants no trading authority.
    /// Pass previous rows from the same method to require unchanged coverage.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[tuple[nautilus_trader.model.InstrumentId | None, str, str | None, str, str]]]", imports = ("typing","nautilus_trader.model")))]
    #[pyo3(signature = (method, *, previous=None))]
    fn moex_catalog<'py>(
        &self,
        py: Python<'py>,
        method: &str,
        #[gen_stub(override_type(type_repr = "typing.Sequence[tuple[nautilus_trader.model.InstrumentId | None, str, str | None, str, str]] | None", imports = ("typing","nautilus_trader.model")))]
        previous: Option<Vec<PyCatalogRow>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let kind = parse_catalog_method(method)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let previous = previous
                .unwrap_or_default()
                .into_iter()
                .map(|(id, uid, figi, ticker, class_code)| {
                    (
                        id,
                        CatalogIdentity {
                            uid,
                            figi,
                            ticker,
                            class_code,
                            real_exchange: Some("REAL_EXCHANGE_MOEX".into()),
                            exchange: None,
                        },
                    )
                })
                .collect::<Vec<_>>();
            let entries = client
                .refresh_moex_catalog(kind, &previous)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(entries
                .into_iter()
                .map(|(id, row)| (id, row.uid, row.figi, row.ticker, row.class_code))
                .collect::<Vec<_>>())
        })
    }

    /// Build a provider of current API-enabled MOEX contracts from Futures or Options.
    /// The catalog observation does not grant trading permission.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankInstrumentProvider]", imports = ("typing",)))]
    fn moex_active_derivatives<'py>(
        &self,
        py: Python<'py>,
        method: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let kind = parse_catalog_method(method)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let universe = client
                .moex_active_derivatives(kind)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankInstrumentProvider { universe })
        })
    }

    /// Discover active options on a board-qualified share, fund or currency.
    /// The first listing is the underlying. Session and account permissions are separate.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankInstrumentProvider]", imports = ("typing",)))]
    #[pyo3(signature = (family, underlying, *, expiration_ns=None))]
    fn moex_option_chain<'py>(
        &self,
        py: Python<'py>,
        family: String,
        underlying: InstrumentId,
        expiration_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let family =
            serde_json::from_value(serde_json::Value::String(family)).map_err(to_pyvalue_err)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let universe = client
                .moex_option_chain(family, underlying, expiration_ns.map(Into::into))
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankInstrumentProvider { universe })
        })
    }

    /// Refresh active derivative families or the selected underlying and option expiries.
    /// Preserve original publications for surviving contracts.
    /// Keep the previous snapshot for journal recovery, including retired contracts.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankInstrumentProvider]", imports = ("typing",)))]
    fn refresh_active_derivatives<'py>(
        &self,
        py: Python<'py>,
        previous: Py<PyTBankInstrumentProvider>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let universe = client
                .refresh_active_derivatives(&previous.get().universe)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankInstrumentProvider { universe })
        })
    }

    /// Discover current holdings and optional additional MOEX listings in one verified provider.
    /// Set `history_max_pages` to include trades and identified income since account opening.
    /// Set `max_fx_age_ns` for current foreign bond estimates using this account.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankInstrumentProvider]", imports = ("typing",)))]
    #[pyo3(signature = (account, selections=None, *, max_age_ns=30_000_000_000, history_max_pages=None, max_fx_age_ns=None))]
    fn moex_account_instruments<'py>(
        &self,
        py: Python<'py>,
        account: String,
        selections: Option<Vec<(String, InstrumentId)>>,
        max_age_ns: u64,
        history_max_pages: Option<usize>,
        max_fx_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let selections = parse_selections(selections.unwrap_or_default())?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let universe = match (max_fx_age_ns, history_max_pages) {
                (Some(age), pages) => {
                    client
                        .moex_account_instruments_with_broker_fx(
                            &account,
                            &selections,
                            max_age_ns,
                            age,
                            pages,
                        )
                        .await
                }
                (None, Some(pages)) => {
                    client
                        .moex_account_history_instruments(&account, &selections, max_age_ns, pages)
                        .await
                }
                (None, None) => {
                    client
                        .moex_account_instruments(&account, &selections, max_age_ns)
                        .await
                }
            }
            .map_err(to_pyruntime_err)?;
            Ok(PyTBankInstrumentProvider { universe })
        })
    }

    /// Discover ordered MOEX listings by instrument UID and verify their typed definitions.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankInstrumentProvider]", imports = ("typing",)))]
    #[pyo3(signature = (uids, *, broker_fx_account=None, max_fx_age_ns=None))]
    fn moex_instruments_by_uid<'py>(
        &self,
        py: Python<'py>,
        uids: Vec<String>,
        broker_fx_account: Option<String>,
        max_fx_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        parse_discovery_terms(None, broker_fx_account.as_deref(), max_fx_age_ns)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let universe = client
                .moex_instruments_by_uid(&uids, broker_fx_account.as_deref().zip(max_fx_age_ns))
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankInstrumentProvider { universe })
        })
    }

    /// Discover a mixed MOEX provider from ordered pairs of family and board-qualified ID.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankInstrumentProvider]", imports = ("typing",)))]
    #[pyo3(signature = (selections, *, bond_terms_json=None, broker_fx_account=None, max_fx_age_ns=None))]
    fn moex_instruments<'py>(
        &self,
        py: Python<'py>,
        selections: Vec<(String, InstrumentId)>,
        bond_terms_json: Option<&str>,
        broker_fx_account: Option<String>,
        max_fx_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let terms =
            parse_discovery_terms(bond_terms_json, broker_fx_account.as_deref(), max_fx_age_ns)?;
        let selections = parse_selections(selections)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let universe = if let Some((account, age)) = broker_fx_account.zip(max_fx_age_ns) {
                client
                    .moex_instruments_with_broker_fx(&selections, &account, age)
                    .await
            } else {
                client
                    .moex_instruments_with_bond_terms(&selections, terms)
                    .await
            }
            .map_err(to_pyruntime_err)?;
            Ok(PyTBankInstrumentProvider { universe })
        })
    }

    /// Request a production report and return its private JSON task descriptor for reuse.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[str]", imports = ("typing",)))]
    fn request_broker_report<'py>(
        &self,
        py: Python<'py>,
        account: String,
        start: Timestamp,
        end: Timestamp,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let task = client
                .request_broker_report(
                    &account,
                    BrokerReportPeriod {
                        from: start,
                        to: end,
                    },
                )
                .await
                .map_err(to_pyruntime_err)?;
            serde_json::to_string(&task).map_err(to_pyruntime_err)
        })
    }

    /// Read broker withdrawal limits separately from tradable cash.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankWithdrawal]", imports = ("typing",)))]
    fn account_withdrawal<'py>(
        &self,
        py: Python<'py>,
        account: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .account_withdrawal(&account)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankWithdrawal { inner })
        })
    }

    /// Read exact account margin components. Only an explicit disabled response returns None.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankAccountMargin | None]", imports = ("typing",)))]
    fn audit_production_margin<'py>(
        &self,
        py: Python<'py>,
        account: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let audit = client
                .audit_production_margin(&account)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(audit.map(|inner| PyTBankAccountMargin { inner }))
        })
    }

    /// Reconcile production inventory and compare saved broker reports with cash operations.
    /// Pending reports and missing trades yield incomplete coverage.
    #[pyo3(signature = (provider, account, tasks, *, max_age_ns=30_000_000_000, max_pages=10))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[TBankCashHistoryAudit, TBankBrokerReportCoverage]]", imports = ("typing",)))]
    fn audit_production_broker_reports<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        tasks: Vec<String>,
        max_age_ns: u64,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let tasks = parse_broker_tasks(tasks)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (audit, inner) = provider
                .get()
                .universe
                .audit_production_broker_reports(&client, &account, max_age_ns, max_pages, &tasks)
                .await
                .map_err(to_pyruntime_err)?;
            Ok((
                PyTBankCashHistoryAudit::from(audit),
                PyTBankBrokerReportCoverage { inner },
            ))
        })
    }

    /// Read a production cash history and verify it against current holdings.
    /// Requires no working orders or stops. Does not access the order journal.
    #[pyo3(signature = (provider, account, *, max_age_ns=30_000_000_000, max_pages=10))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankCashHistoryAudit]", imports = ("typing",)))]
    fn audit_production_cash_history<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        max_age_ns: u64,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = provider
                .get()
                .universe
                .audit_production_cash_history(&client, &account, max_age_ns, max_pages)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankCashHistoryAudit::from(inner))
        })
    }

    /// Reconcile the current account and its opening cash and units before Moscow midnight.
    #[pyo3(signature = (provider, account, *, max_age_ns=30_000_000_000, max_pages=10))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[TBankCashHistoryAudit, TBankCashOpening]]", imports = ("typing",)))]
    fn audit_production_cash_day<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        max_age_ns: u64,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (audit, inner) = provider
                .get()
                .universe
                .audit_production_cash_day(&client, &account, max_age_ns, max_pages)
                .await
                .map_err(to_pyruntime_err)?;
            Ok((
                PyTBankCashHistoryAudit::from(audit),
                PyTBankCashOpening::from(inner),
            ))
        })
    }

    /// Reconstruct the current and opening inventories with complete broker reports.
    #[pyo3(signature = (provider, account, tasks, *, max_age_ns=30_000_000_000, max_pages=10))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[TBankCashHistoryAudit, TBankCashOpening, TBankBrokerReportCoverage]]", imports = ("typing",)))]
    fn audit_production_cash_day_with_reports<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        tasks: Vec<String>,
        max_age_ns: u64,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let tasks = parse_broker_tasks(tasks)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (audit, opening, coverage) = provider
                .get()
                .universe
                .audit_production_cash_day_with_reports(
                    &client, &account, max_age_ns, max_pages, &tasks,
                )
                .await
                .map_err(to_pyruntime_err)?;
            Ok((
                PyTBankCashHistoryAudit::from(audit),
                PyTBankCashOpening::from(opening),
                PyTBankBrokerReportCoverage { inner: coverage },
            ))
        })
    }

    /// Await two production cash audits around the next Moscow midnight.
    /// Return the prior audit, current audit, opening inventory and equity in RUB nanounits.
    /// Optional report tasks require complete, unchanged evidence on both sides.
    #[pyo3(signature = (provider, account, day_start_secs, *, max_span_ns=120_000_000_000, max_pages=10, broker_report_tasks=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit rollover window and optional broker reports"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[TBankCashHistoryAudit, TBankCashHistoryAudit, TBankCashOpening, int]]", imports = ("typing",)))]
    fn audit_production_cash_rollover<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        day_start_secs: u64,
        max_span_ns: u64,
        max_pages: usize,
        broker_report_tasks: Option<Vec<String>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let tasks = broker_report_tasks.map(parse_broker_tasks).transpose()?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let universe = &provider.get().universe;
            let (previous, current, inner, value) = if let Some(tasks) = tasks {
                universe
                    .audit_production_cash_rollover_with_reports(
                        &client,
                        &account,
                        day_start_secs,
                        max_span_ns,
                        max_pages,
                        &tasks,
                    )
                    .await
            } else {
                universe
                    .audit_production_cash_rollover(
                        &client,
                        &account,
                        day_start_secs,
                        max_span_ns,
                        max_pages,
                    )
                    .await
            }
            .map_err(to_pyruntime_err)?;
            Ok((
                PyTBankCashHistoryAudit::from(previous),
                PyTBankCashHistoryAudit::from(current),
                PyTBankCashOpening::from(inner),
                value,
            ))
        })
    }

    /// Return the audit windows and whole-lot caps without waiting or broker I/O.
    #[pyo3(signature = (provider, limits_json, *, max_span_ns=120_000_000_000, max_pages=10, broker_report_tasks=None))]
    fn production_cash_rollover_plan_json(
        &self,
        provider: &PyTBankInstrumentProvider,
        limits_json: &str,
        max_span_ns: u64,
        max_pages: usize,
        broker_report_tasks: Option<Vec<String>>,
    ) -> PyResult<String> {
        let limits = serde_json::from_str::<CashTradingLimits>(limits_json)
            .map_err(|_| to_pyvalue_err("invalid production cash trading limits"))?;
        let tasks = broker_report_tasks.map(parse_broker_tasks).transpose()?;
        let plan = provider
            .universe
            .production_cash_rollover_plan(
                &self.inner,
                &limits,
                max_span_ns,
                max_pages,
                tasks.as_deref(),
            )
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&plan).map_err(to_pyvalue_err)
    }

    /// Reconcile Moscow midnight and retain the opening valuation and cash order limits.
    /// On Unix, optionally publish the archive before returning the digest and bytes.
    #[pyo3(signature = (provider, limits_json, *, max_span_ns=120_000_000_000, max_pages=10, broker_report_tasks=None, directory=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit audit bounds, reports and storage"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[str, bytes]]", imports = ("typing",)))]
    fn archive_production_cash_rollover<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        limits_json: &str,
        max_span_ns: u64,
        max_pages: usize,
        broker_report_tasks: Option<Vec<String>>,
        directory: Option<PathBuf>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let limits = serde_json::from_str::<CashTradingLimits>(limits_json)
            .map_err(|_| to_pyvalue_err("invalid production cash trading limits"))?;
        let tasks = broker_report_tasks.map(parse_broker_tasks).transpose()?;

        if directory
            .as_ref()
            .is_some_and(|path| !cfg!(unix) || !path.is_absolute() || !path.is_dir())
        {
            return Err(to_pyvalue_err(
                "expected an absolute Unix archive directory",
            ));
        }
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (digest, bytes) = provider
                .get()
                .universe
                .archive_production_cash_rollover(
                    &client,
                    limits,
                    max_span_ns,
                    max_pages,
                    tasks.as_deref(),
                )
                .await
                .map_err(to_pyruntime_err)?;
            #[cfg(unix)]
            if let Some(directory) = directory {
                let bytes = bytes.clone();
                tokio::task::spawn_blocking(move || {
                    crate::tbank::persist_archive(&directory, &bytes)
                })
                .await
                .map_err(to_pyruntime_err)?
                .map_err(to_pyruntime_err)?;
            }
            Python::attach(|py| (digest, PyBytes::new(py, &bytes)).into_py_any(py))
        })
    }

    /// Estimate opening margin for a futures limit in exchange points and whole lots.
    /// Does not check wallet coverage, reserve funds or grant permission to trade.
    #[pyo3(signature = (provider, account, instrument_id, side, lots, price, *, max_age_ns=30_000_000_000))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit account, order and observation budget"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankFuturesOrderMargin]", imports = ("typing",)))]
    fn futures_order_margin<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        instrument_id: InstrumentId,
        side: OrderSide,
        lots: i64,
        price: Price,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let request = ProductionOrderPreviewRequest {
            instrument_id,
            side,
            lots,
            price: price.as_decimal(),
            funding: OrderFunding::Margin,
        };
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .futures_order_margin(&account, &provider.get().universe, &request, max_age_ns)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankFuturesOrderMargin { inner })
        })
    }

    /// Estimate a share, fund or bond limit in RUB for whole lots. Bond prices are clean percentages.
    /// Does not check wallet coverage, reserve funds or grant permission to trade.
    #[pyo3(signature = (provider, account, instrument_id, side, lots, price, *, max_age_ns=30_000_000_000))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit account, order and observation budget"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankCashOrderPrice]", imports = ("typing",)))]
    fn cash_order_price<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        instrument_id: InstrumentId,
        side: OrderSide,
        lots: i64,
        price: Price,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let request = ProductionOrderPreviewRequest {
            instrument_id,
            side,
            lots,
            price: price.as_decimal(),
            funding: OrderFunding::OwnFunds,
        };
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .cash_order_price(&account, &provider.get().universe, &request, max_age_ns)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankCashOrderPrice { inner })
        })
    }

    /// Check a DAY limit against whole-lot capacity and an unencumbered RUB account.
    /// Requires the full inventory. Does not submit an order or reserve funds.
    #[pyo3(signature = (provider, account, instrument_id, side, lots, price, *, max_age_ns=30_000_000_000))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit account, order and observation budget"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankOrderPreview]", imports = ("typing",)))]
    fn preview_cash_order<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        instrument_id: InstrumentId,
        side: OrderSide,
        lots: i64,
        price: Price,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let request = ProductionOrderPreviewRequest {
            instrument_id,
            side,
            lots,
            price: price.as_decimal(),
            funding: OrderFunding::OwnFunds,
        };
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .preview_cash_order(&account, &provider.get().universe, &request, max_age_ns)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankOrderPreview { inner })
        })
    }

    /// Estimate a premium-style option limit in RUB and whole lots.
    /// Does not check wallet coverage, reserve funds or grant permission to trade.
    #[pyo3(signature = (provider, account, instrument_id, side, lots, price, *, max_age_ns=30_000_000_000))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit account, order and observation budget"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankOptionOrderPremium]", imports = ("typing",)))]
    fn option_order_premium<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        instrument_id: InstrumentId,
        side: OrderSide,
        lots: i64,
        price: Price,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let request = ProductionOrderPreviewRequest {
            instrument_id,
            side,
            lots,
            price: price.as_decimal(),
            funding: OrderFunding::OwnFunds,
        };
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .option_order_premium(&account, &provider.get().universe, &request, max_age_ns)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankOptionOrderPremium { inner })
        })
    }

    /// Estimate a currency or metal limit in whole lots using native exchange prices.
    /// Requires a quiet account and does not submit an order or reserve funds.
    #[pyo3(signature = (provider, account, instrument_id, side, lots, price, *, max_age_ns=30_000_000_000))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit account, order and observation budget"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankOrderPreview]", imports = ("typing",)))]
    fn preview_delivery_order<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        instrument_id: InstrumentId,
        side: OrderSide,
        lots: i64,
        price: Price,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let request = ProductionOrderPreviewRequest {
            instrument_id,
            side,
            lots,
            price: price.as_decimal(),
            funding: OrderFunding::OwnFunds,
        };
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .preview_delivery_order(&account, &provider.get().universe, &request, max_age_ns)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankOrderPreview { inner })
        })
    }

    /// Confirm active derivative limits against two broker lists and individual states.
    /// No stops, inferred fills or trading permissions are included.
    #[pyo3(signature = (provider, account, *, journal=None, max_age_ns=30_000_000_000))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.OrderStatusReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn active_derivative_order_reports<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        journal: Option<Py<PyTBankOrderJournal>>,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let retained = PyTBankOrderJournal::read_optional(journal.as_ref())?;
            client
                .active_derivative_order_reports(
                    &account,
                    &provider.get().universe,
                    max_age_ns,
                    retained.as_ref(),
                )
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Return active DAY statuses and complete, twice-confirmed execution facts.
    /// The per-trade commission remains unknown. No journal records are written.
    #[pyo3(signature = (provider, account, *, journal=None, max_age_ns=30_000_000_000))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[list[nautilus_trader.model.OrderStatusReport], list[nautilus_trader.model.ExecutionFillFact]]]", imports = ("typing", "nautilus_trader.model")))]
    fn active_derivative_execution_snapshot<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        journal: Option<Py<PyTBankOrderJournal>>,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let retained = PyTBankOrderJournal::read_optional(journal.as_ref())?;
            client
                .active_derivative_execution_snapshot(
                    &account,
                    &provider.get().universe,
                    max_age_ns,
                    retained.as_ref(),
                )
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Estimate native DAY or IOC limits on a quiet account, including repeated DAY buys.
    /// This read does not check local execution history or grant trading permission.
    #[pyo3(signature = (provider, account, orders, *, max_age_ns=30_000_000_000))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankDerivativeOrderPreview]]", imports = ("typing",)))]
    fn preview_derivative_limits<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        orders: Vec<OrderInitialized>,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let previews = client
                .preview_derivative_limits(&account, &provider.get().universe, &orders, max_age_ns)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(previews
                .into_iter()
                .map(|inner| PyTBankDerivativeOrderPreview { inner })
                .collect::<Vec<_>>())
        })
    }

    /// Estimate distinct futures and option limits against one free RUB balance.
    /// Sale proceeds and collateral releases are excluded. This does not reserve funds.
    #[pyo3(signature = (provider, account, requests, *, max_age_ns=30_000_000_000))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankDerivativeOrderPreview]]", imports = ("typing",)))]
    fn preview_derivative_orders<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        requests: Vec<(InstrumentId, OrderSide, i64, Price)>,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let universe = &provider.get().universe;
            let requests = requests
                .into_iter()
                .map(|(instrument_id, side, lots, price)| {
                    Ok(ProductionOrderPreviewRequest {
                        instrument_id,
                        side,
                        lots,
                        price: price.as_decimal(),
                        funding: universe
                            .derivative_funding(instrument_id)
                            .map_err(to_pyruntime_err)?,
                    })
                })
                .collect::<PyResult<Vec<_>>>()?;
            let previews = client
                .preview_derivative_orders(&account, universe, &requests, max_age_ns)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(previews
                .into_iter()
                .map(|inner| PyTBankDerivativeOrderPreview { inner })
                .collect::<Vec<_>>())
        })
    }

    /// Check distinct share, fund and bond limits against a single RUB account.
    /// A daily production profile requires explicit exposure limits and verified history.
    /// Without a profile the optional exposure limits cover each debit and aggregate purchases.
    /// Returns estimates in input order without submitting or reserving any orders.
    #[pyo3(signature = (provider, account, requests, *, max_age_ns=30_000_000_000, exposure_limits_json=None, risk_profile_json=None, max_pages=10, broker_report_tasks=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit profile and history bounds"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankOrderPreview]]", imports = ("typing",)))]
    fn preview_cash_orders<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        requests: Vec<(InstrumentId, OrderSide, i64, Price)>,
        max_age_ns: u64,
        exposure_limits_json: Option<&str>,
        risk_profile_json: Option<&str>,
        max_pages: usize,
        broker_report_tasks: Option<Vec<String>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let limits = parse_exposure_limits(exposure_limits_json)?;
        let risk = risk_profile_json
            .map(serde_json::from_str::<ProductionCashRisk>)
            .transpose()
            .map_err(|_| to_pyvalue_err("invalid production cash profile"))?;
        let profiled = match (risk, limits) {
            (Some(profile), Some(caps)) => Some((profile, caps)),
            (Some(_), None) => {
                return Err(to_pyvalue_err("profile preview requires exposure limits"));
            }
            (None, _) => None,
        };
        let tasks = broker_report_tasks.map(parse_broker_tasks).transpose()?;

        if tasks.is_some() && profiled.is_none() {
            return Err(to_pyvalue_err(
                "broker reports require a daily profile and exposure limits",
            ));
        }
        let requests = own_funds_requests(requests);
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let universe = &provider.get().universe;
            let previews = if let Some((profile, caps)) = profiled {
                if let Some(tasks) = tasks {
                    client
                        .preview_cash_orders_with_reports(
                            &account, universe, &requests, max_age_ns, caps, &profile, max_pages,
                            &tasks,
                        )
                        .await
                } else {
                    client
                        .preview_cash_orders_with_profile(
                            &account, universe, &requests, max_age_ns, caps, &profile, max_pages,
                        )
                        .await
                }
            } else {
                client
                    .preview_cash_orders_with_limits(
                        &account, universe, &requests, max_age_ns, limits,
                    )
                    .await
            }
            .map_err(to_pyruntime_err)?;
            Ok(previews
                .into_iter()
                .map(|inner| PyTBankOrderPreview { inner })
                .collect::<Vec<_>>())
        })
    }

    /// Estimate distinct (instrument, side, lots, price) limits using one RUB budget.
    /// Optional exposure limits cover each debit and aggregate marked purchases.
    /// Returns estimates in input order without submitting or reserving any orders.
    #[pyo3(signature = (provider, account, requests, *, max_age_ns=30_000_000_000, exposure_limits_json=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankOrderPreview]]", imports = ("typing",)))]
    fn preview_delivery_orders<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        account: String,
        requests: Vec<(InstrumentId, OrderSide, i64, Price)>,
        max_age_ns: u64,
        exposure_limits_json: Option<&str>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let limits = parse_exposure_limits(exposure_limits_json)?;
        let requests = own_funds_requests(requests);
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let previews = client
                .preview_delivery_orders_with_limits(
                    &account,
                    &provider.get().universe,
                    &requests,
                    max_age_ns,
                    limits,
                )
                .await
                .map_err(to_pyruntime_err)?;
            Ok(previews
                .into_iter()
                .map(|inner| PyTBankOrderPreview { inner })
                .collect::<Vec<_>>())
        })
    }

    /// Return a JSON report of broker permissions and lot limits for one account and listing.
    /// Successful reads do not authorize orders or establish execution support.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[str]", imports = ("typing",)))]
    fn instrument_capabilities<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        instrument_id: InstrumentId,
        account: String,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let report = client
                .instrument_capabilities(
                    &provider.get().universe,
                    instrument_id,
                    &account,
                    max_age_ns,
                )
                .await
                .map_err(to_pyruntime_err)?;
            serde_json::to_string(&report).map_err(to_pyvalue_err)
        })
    }

    /// Return a JSON array of permissions and lot limits for up to 16 listings in request order.
    /// Successful reads do not authorize orders or establish execution support.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[str]", imports = ("typing",)))]
    fn instrument_capabilities_batch<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        instrument_ids: Vec<InstrumentId>,
        account: String,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let report = client
                .instrument_capabilities_batch(
                    &provider.get().universe,
                    &instrument_ids,
                    &account,
                    max_age_ns,
                )
                .await
                .map_err(to_pyruntime_err)?;
            serde_json::to_string(&report).map_err(to_pyvalue_err)
        })
    }

    /// Read permissions and lot limits across status groups under one account deadline.
    /// Returns a JSON array in request order. No partial result is returned.
    /// Successful reads do not authorize orders or establish execution support.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[str]", imports = ("typing",)))]
    fn batched_instrument_capabilities<'py>(
        &self,
        py: Python<'py>,
        provider: Py<PyTBankInstrumentProvider>,
        instrument_ids: Vec<InstrumentId>,
        account: String,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let report = client
                .batched_instrument_capabilities(
                    &provider.get().universe,
                    &instrument_ids,
                    &account,
                    max_age_ns,
                )
                .await
                .map_err(to_pyruntime_err)?;
            serde_json::to_string(&report).map_err(to_pyvalue_err)
        })
    }

    /// Return the latest dated session close, independently of order book availability.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[nautilus_trader.model.InstrumentClose]", imports = ("typing", "nautilus_trader.model")))]
    fn session_close<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mapping = provider
            .universe
            .mapping(instrument_id)
            .cloned()
            .ok_or_else(|| to_pyvalue_err("unmapped T-Bank instrument"))?;
        let client = snapshot_client(&self.inner, provider);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .session_close(&mapping)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Return one complete group of session closes in request order.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.InstrumentClose]]", imports = ("typing", "nautilus_trader.model")))]
    fn session_closes<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_ids: Vec<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mappings = provider_snapshot_mappings(
            provider,
            instrument_ids,
            crate::market::validate_snapshot_batch,
        )?;
        let client = snapshot_client(&self.inner, provider);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .session_closes(&mappings)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Return closes in request order, with None for a UID without price and time.
    /// Missing UIDs and incomplete or invalid prices still fail the entire read.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.InstrumentClose | None]]", imports = ("typing", "nautilus_trader.model")))]
    fn session_close_snapshot<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_ids: Vec<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mappings = provider_snapshot_mappings(
            provider,
            instrument_ids,
            crate::market::validate_snapshot_batch,
        )?;
        let client = snapshot_client(&self.inner, provider);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .session_close_snapshot(&mappings)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Read session closes for distinct provider IDs in request order.
    /// Groups of up to 16 retain separate receipt times. Any group error fails the read.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.InstrumentClose | None]]", imports = ("typing", "nautilus_trader.model")))]
    fn batched_session_close_snapshot<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_ids: Vec<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mappings = provider_snapshot_mappings(
            provider,
            instrument_ids,
            crate::market::validate_snapshot_selection,
        )?;
        let client = snapshot_client(&self.inner, provider);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .batched_session_close_snapshot(&mappings)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Return native two-sided quotes in request order at one final receipt time.
    /// Each quote retains its own exchange time. An incomplete or stale batch fails.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.QuoteTick]]", imports = ("typing", "nautilus_trader.model")))]
    #[pyo3(signature = (provider, instrument_ids, *, max_book_age_ns=None))]
    fn current_quotes<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_ids: Vec<InstrumentId>,
        max_book_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mappings = provider_snapshot_mappings(
            provider,
            instrument_ids,
            crate::market::validate_snapshot_selection,
        )?;
        let mut client = snapshot_client(&self.inner, provider);
        if let Some(age) = checked_book_age(max_book_age_ns)? {
            client = client.with_max_book_age_ns(age);
        }
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (_, quotes) = client
                .current_quotes(&mappings)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| quotes.into_py_any(py))
        })
    }

    /// Read a current exchange L2 snapshot. Depth is per side, from 1 to 50.
    /// Counts and sequence are zero because the broker does not supply them.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[nautilus_trader.model.OrderBookDepth]", imports = ("typing", "nautilus_trader.model")))]
    #[pyo3(signature = (provider, instrument_id, depth=10, *, max_book_age_ns=None))]
    fn order_book_depth<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_id: InstrumentId,
        depth: usize,
        max_book_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if !(1..=50).contains(&depth) {
            return Err(to_pyvalue_err("snapshot depth must be 1..=50"));
        }
        let mapping = provider
            .universe
            .mapping(instrument_id)
            .cloned()
            .ok_or_else(|| to_pyvalue_err("unmapped T-Bank instrument"))?;
        let client = snapshot_client(&self.inner, provider);
        let client = match checked_book_age(max_book_age_ns)? {
            Some(age) => client.with_max_book_age_ns(age),
            None => client,
        };
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let snapshot = client
                .order_book(&mapping, depth)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(snapshot.depth)
        })
    }

    /// Verify each requested ISS bond against its broker reference and dated terms.
    #[pyo3(signature=(board,instrument_ids,*,bond_terms_json=None,broker_fx_account=None,max_fx_age_ns=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankInstrumentProvider]", imports = ("typing",)))]
    fn moex_board_bonds<'py>(
        &self,
        py: Python<'py>,
        board: &PyMoexBondBoard,
        instrument_ids: Vec<InstrumentId>,
        bond_terms_json: Option<&str>,
        broker_fx_account: Option<String>,
        max_fx_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let selection = board.inner.clone();
        let terms =
            parse_discovery_terms(bond_terms_json, broker_fx_account.as_deref(), max_fx_age_ns)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (provider, _) = discover_board(
                &client,
                selection,
                &instrument_ids,
                terms,
                broker_fx_account.zip(max_fx_age_ns),
            )
            .await?;
            Ok(provider)
        })
    }

    /// Discover bonds and return the provider and board with verified RUB payment schedules.
    #[pyo3(signature=(board,instrument_ids,*,bond_terms_json=None,broker_fx_account=None,max_fx_age_ns=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[TBankInstrumentProvider, MoexBondBoard]]", imports = ("typing",)))]
    fn discover_bond_board<'py>(
        &self,
        py: Python<'py>,
        board: &PyMoexBondBoard,
        instrument_ids: Vec<InstrumentId>,
        bond_terms_json: Option<&str>,
        broker_fx_account: Option<String>,
        max_fx_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let selection = board.inner.clone();
        let terms =
            parse_discovery_terms(bond_terms_json, broker_fx_account.as_deref(), max_fx_age_ns)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            discover_board(
                &client,
                selection,
                &instrument_ids,
                terms,
                broker_fx_account.zip(max_fx_age_ns),
            )
            .await
        })
    }

    /// Screen an optional watchlist. Return the verified provider (None if empty),
    /// original board with schedules and nominal or accrual conflicts by instrument.
    /// Use strict discovery for required holdings and open orders.
    #[pyo3(signature=(board,instrument_ids,*,bond_terms_json=None,broker_fx_account=None,max_fx_age_ns=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[TBankInstrumentProvider | None, MoexBondBoard, dict[nautilus_trader.model.InstrumentId, str]]]", imports = ("typing", "nautilus_trader.model")))]
    fn screen_bond_board<'py>(
        &self,
        py: Python<'py>,
        board: &PyMoexBondBoard,
        instrument_ids: Vec<InstrumentId>,
        bond_terms_json: Option<&str>,
        broker_fx_account: Option<String>,
        max_fx_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let selection = board.inner.clone();
        let terms =
            parse_discovery_terms(bond_terms_json, broker_fx_account.as_deref(), max_fx_age_ns)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let result = match broker_fx_account.zip(max_fx_age_ns) {
                Some((account, age)) => {
                    client
                        .screen_bond_board_with_broker_fx(selection, &instrument_ids, &account, age)
                        .await
                }
                None => {
                    client
                        .screen_bond_board(selection, &instrument_ids, terms)
                        .await
                }
            }
            .map_err(to_pyruntime_err)?;
            Ok((
                result
                    .provider
                    .map(|universe| PyTBankInstrumentProvider { universe }),
                PyMoexBondBoard {
                    inner: result.board,
                },
                result.rejected,
            ))
        })
    }

    /// Compare exact RUB amounts from the reference, settlement calendar and ISS.
    /// Returns decimal strings for diagnosis only. No prices or routes are published.
    /// Optionally compare the following calendar day at unchanged principal.
    #[pyo3(signature=(board,instrument_id,*,include_next_day=false))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[dict[str, str]]", imports = ("typing",)))]
    fn compare_bond_accrual<'py>(
        &self,
        py: Python<'py>,
        board: &PyMoexBondBoard,
        instrument_id: InstrumentId,
        include_next_day: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let board = board.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut fields = BTreeMap::new();
            let comparison = if include_next_day {
                let (comparison, date, amount) = client
                    .compare_bond_accrual_with_next_day(board, instrument_id)
                    .await
                    .map_err(to_pyruntime_err)?;
                fields.insert("next_day", date.to_string());
                fields.insert("next_day_rub", amount.normalize().to_string());
                comparison
            } else {
                client
                    .compare_bond_accrual(board, instrument_id)
                    .await
                    .map_err(to_pyruntime_err)?
            };
            fields.extend([
                ("instrument_id", comparison.instrument_id.to_string()),
                ("uid", comparison.uid),
                ("lot", comparison.lot.to_string()),
                ("tick", comparison.tick.normalize().to_string()),
                ("settlement", comparison.settlement.to_string()),
                (
                    "reference_rub",
                    comparison.reference_rub.normalize().to_string(),
                ),
                (
                    "calendar_rub",
                    comparison.calendar_rub.normalize().to_string(),
                ),
                ("iss_rub", comparison.iss_rub.normalize().to_string()),
                (
                    "available_at_ns",
                    comparison.available_at.as_u64().to_string(),
                ),
            ]);
            Ok(fields)
        })
    }

    /// Capture broker accrual for the ISS settlement date or the current Moscow day.
    #[pyo3(signature=(provider,instrument_id,*,board=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[str]", imports = ("typing",)))]
    fn bond_accrual_snapshot<'py>(
        &self,
        py: Python<'py>,
        provider: PyTBankInstrumentProvider,
        instrument_id: InstrumentId,
        board: Option<&PyMoexBondBoard>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let board = board.map(|b| b.inner.clone());
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let snapshot = match board {
                Some(board) => {
                    client
                        .bond_settlement_snapshot(&provider.universe, instrument_id, &board)
                        .await
                }
                None => {
                    client
                        .bond_accrual_snapshot(&provider.universe, instrument_id)
                        .await
                }
            }
            .map_err(to_pyruntime_err)?;
            serde_json::to_string(&snapshot).map_err(to_pyvalue_err)
        })
    }

    /// Verify trades and fees for one contract after its final session.
    /// Supply the original instrument object bytes covered by the terms digest.
    /// This query does not reconcile custody, settlement or expiration.
    #[pyo3(signature = (account, provider, instrument_bytes, *, max_age_ns=30_000_000_000, max_pages=10))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.FillReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn archived_derivative_fill_reports<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        #[gen_stub(override_type(type_repr = "bytes"))] instrument_bytes: &[u8],
        max_age_ns: u64,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let source = instrument_bytes.to_vec();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .archived_derivative_fill_reports(
                    &account,
                    &provider.universe,
                    &source,
                    max_age_ns,
                    max_pages,
                )
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Verify trades and fees for one listed future or option on a mixed account.
    /// Supply original terms covering the trades. This query does not reconcile custody.
    #[pyo3(signature = (account, provider, instrument_id, *, max_age_ns=30_000_000_000, max_pages=10))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.FillReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn contract_fill_reports<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        instrument_id: InstrumentId,
        max_age_ns: u64,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .contract_fill_reports(
                    &account,
                    &provider.universe,
                    instrument_id,
                    max_age_ns,
                    max_pages,
                )
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Recover futures and option fills without a journal on a derivatives-only account.
    /// Include original dated listings for all trades and use a quiet account with no orders or stops.
    #[pyo3(signature = (account, provider, *, max_age_ns=30_000_000_000, max_pages=10))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.FillReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn derivative_fill_reports<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        max_age_ns: u64,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .derivative_fill_reports(&account, &provider.universe, max_age_ns, max_pages)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Read native fills since account opening from independently reconciled orders and operations.
    /// Include every traded listing and use a quiet account with no orders or stops.
    #[pyo3(signature = (account, provider, *, max_age_ns=30_000_000_000, max_pages=10))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.FillReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn delivery_fill_reports<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        max_age_ns: u64,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .delivery_fill_reports(&account, &provider.universe, max_age_ns, max_pages)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Read each closed and open external netting cycle since account opening from independently reconciled orders and operations.
    /// Include every traded listing and use a quiet account with no orders or stops.
    #[pyo3(signature = (account, provider, trader_id, *, max_age_ns=30_000_000_000, max_pages=10))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.Position]]", imports = ("typing", "nautilus_trader.model")))]
    fn delivery_positions<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .delivery_positions(
                    &account,
                    &provider.universe,
                    trader_id,
                    max_age_ns,
                    max_pages,
                )
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Compare terminal sandbox dates. Return counts checked, changed, within cancellation
    /// windows and matching cancelled operations. Both subsets of changes can overlap.
    /// This diagnostic does not reconcile the account or authorize orders.
    #[pyo3(signature = (account, journal, *, max_age_ns=60_000_000_000))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[int, int, int, int]]", imports = ("typing",)))]
    fn compare_sandbox_order_dates<'py>(
        &self,
        py: Python<'py>,
        account: String,
        journal: &PyTBankOrderJournal,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        if journal.account != account {
            return Err(to_pyvalue_err("journal account mismatch"));
        }

        if journal.production_instrument.is_some() {
            return Err(to_pyvalue_err("sandbox journal required"));
        }
        let path = journal.path.clone();
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .compare_sandbox_order_dates(&account, &path, max_age_ns)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Compare request IDs on a stopped production journal. Returns (checked, changed).
    /// This diagnostic does not reconcile the account or authorize orders.
    #[pyo3(signature = (account, journal, *, max_age_ns=60_000_000_000))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[int, int]]", imports = ("typing",)))]
    fn compare_legacy_request_ids<'py>(
        &self,
        py: Python<'py>,
        account: String,
        journal: &PyTBankOrderJournal,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        if journal.account != account {
            return Err(to_pyvalue_err("journal account mismatch"));
        }
        let instrument = journal
            .production_instrument
            .ok_or_else(|| to_pyvalue_err("production journal required"))?;
        let path = journal.path.clone();
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .compare_legacy_request_ids(&account, &path, instrument, max_age_ns)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Return a quiet RUB account, mass status and external positions with replay history.
    /// Check `status.reports_complete` before relying on terminal order coverage.
    /// The fourth result identifies orders with missing terms.
    /// An optional stopped node journal can confirm missing terms for its own orders.
    /// On changed legacy request IDs, the `RuntimeError` exposes `conflicting_venue_order_ids`
    /// and `orders_checked` for private reconciliation.
    #[pyo3(signature = (account, provider, client_id, trader_id, *, max_age_ns=30_000_000_000, max_pages=10, broker_report_tasks=None, journal=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit client and trader scope, history bounds and optional reports"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[nautilus_trader.model.AccountState, nautilus_trader.model.ExecutionMassStatus, list[nautilus_trader.model.Position], TBankOpeningOrderCoverage]]", imports = ("typing", "nautilus_trader.model")))]
    fn spot_recovery_snapshot<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        client_id: ClientId,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
        broker_report_tasks: Option<Vec<String>>,
        journal: Option<Py<PyTBankOrderJournal>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let tasks = broker_report_tasks.map(parse_broker_tasks).transpose()?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let retained = PyTBankOrderJournal::read_optional(journal.as_ref())?;
            client
                .reconcile_spot_snapshot(
                    &account,
                    &provider.universe,
                    client_id,
                    trader_id,
                    max_age_ns,
                    max_pages,
                    tasks.as_deref(),
                    retained.as_ref(),
                )
                .await
                .map(|(state, status, positions, inner)| {
                    (
                        state,
                        status,
                        positions,
                        PyTBankOpeningOrderCoverage { inner },
                    )
                })
                .map_err(|e| {
                    let failure = to_pyruntime_err(&e);

                    if let Some(conflict) =
                        e.downcast_ref::<crate::history_recovery::LegacyRequestConflict>()
                    {
                        return Python::attach(|py| {
                            let value = failure.value(py);
                            value.setattr(
                                "conflicting_venue_order_ids",
                                conflict.venue_order_ids().to_vec(),
                            )?;
                            value.setattr("orders_checked", conflict.orders_checked())?;
                            Ok(failure)
                        })
                        .unwrap_or_else(|e: PyErr| e);
                    }
                    failure
                })
        })
    }

    /// Read fills and closed and open position cycles for RUB shares, funds and bonds from one reconciled history.
    /// Include every traded listing and use a quiet account with no orders or stops.
    /// Complete production broker reports supply per-trade fees and indexed bond quotes.
    #[pyo3(signature = (account, provider, trader_id, *, max_age_ns=30_000_000_000, max_pages=10, broker_report_tasks=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "preserve snapshot arguments and accept optional broker reports by keyword"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[list[nautilus_trader.model.FillReport], list[nautilus_trader.model.Position]]]", imports = ("typing", "nautilus_trader.model")))]
    fn spot_execution_snapshot<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
        broker_report_tasks: Option<Vec<String>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let tasks = broker_report_tasks.map(parse_broker_tasks).transpose()?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            if let Some(tasks) = tasks {
                client
                    .spot_execution_snapshot_with_reports(
                        &account,
                        &provider.universe,
                        trader_id,
                        max_age_ns,
                        max_pages,
                        &tasks,
                    )
                    .await
            } else {
                client
                    .spot_execution_snapshot(
                        &account,
                        &provider.universe,
                        trader_id,
                        max_age_ns,
                        max_pages,
                    )
                    .await
            }
            .map_err(to_pyruntime_err)
        })
    }

    /// Verify a quiet derivative account and return its RUB balance and signed positions.
    #[pyo3(signature = (account, provider, *, max_age_ns=30_000_000_000))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[nautilus_trader.model.AccountBalance, list[nautilus_trader.model.PositionStatusReport]]]", imports = ("typing", "nautilus_trader.model")))]
    fn derivative_snapshot<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .derivative_snapshot(&account, &provider.universe, max_age_ns)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Return verified RUB balances and positions for shares, funds and bonds.
    /// Locked securities and available bond marks are recorded in account info.
    /// Supply complete production broker reports to include cash postings and bond basis.
    #[pyo3(signature = (account, provider, *, max_age_ns=30_000_000_000, broker_report_tasks=None, max_pages=10))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[nautilus_trader.model.AccountState, list[nautilus_trader.model.PositionStatusReport]]]", imports = ("typing", "nautilus_trader.model")))]
    fn spot_account_state<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        max_age_ns: u64,
        broker_report_tasks: Option<Vec<String>>,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let tasks = broker_report_tasks.map(parse_broker_tasks).transpose()?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            if let Some(tasks) = tasks {
                client
                    .spot_account_state_with_reports(
                        &account,
                        &provider.universe,
                        max_age_ns,
                        max_pages,
                        &tasks,
                    )
                    .await
            } else {
                client
                    .spot_account_state(&account, &provider.universe, max_age_ns)
                    .await
            }
            .map_err(to_pyruntime_err)
        })
    }

    /// Verify a quiet derivative account and return reported RUB state, variation margin metadata and signed positions.
    #[pyo3(signature = (account, provider, *, max_age_ns=30_000_000_000))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[nautilus_trader.model.AccountState, list[nautilus_trader.model.PositionStatusReport]]]", imports = ("typing", "nautilus_trader.model")))]
    fn derivative_account_state<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .derivative_account_state(&account, &provider.universe, max_age_ns)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Return RUB and delivery balances plus native positions from the same inventory.
    /// The provider must cover all nonzero holdings and delivery wallets.
    #[pyo3(signature = (account, provider, *, max_age_ns=30_000_000_000))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[list[nautilus_trader.model.AccountBalance], list[nautilus_trader.model.PositionStatusReport]]]", imports = ("typing", "nautilus_trader.model")))]
    fn delivery_snapshot<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .delivery_snapshot(&account, &provider.universe, max_age_ns)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Read native net position reports after verifying the complete account universe twice.
    /// Supply the maximum inventory observation age in nanoseconds.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.PositionStatusReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn position_status_reports<'py>(
        &self,
        py: Python<'py>,
        account: String,
        provider: PyTBankInstrumentProvider,
        max_age_ns: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .position_status_reports(&account, &provider.universe, max_age_ns)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Confirm each selected ISS share with the broker before returning a provider.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[TBankInstrumentProvider, list[nautilus_trader.model.Equity]]]", imports = ("typing","nautilus_trader.model")))]
    fn moex_board_shares<'py>(
        &self,
        py: Python<'py>,
        board: &PyMoexShareBoard,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let selection = board.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (universe, equities) = client
                .moex_board_shares(&selection)
                .await
                .map_err(to_pyruntime_err)?;
            Ok((PyTBankInstrumentProvider { universe }, equities))
        })
    }

    /// Resolve board-qualified MOEX shares and return their data provider and native equities.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[TBankInstrumentProvider, list[nautilus_trader.model.Equity]]]", imports = ("typing","nautilus_trader.model")))]
    fn moex_shares<'py>(
        &self,
        py: Python<'py>,
        instrument_ids: Vec<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (universe, equities) = client
                .moex_shares(&instrument_ids)
                .await
                .map_err(to_pyruntime_err)?;
            Ok((PyTBankInstrumentProvider { universe }, equities))
        })
    }

    /// Query the current broker status, checking the response UID.
    /// These flags do not determine account or strategy permissions.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankTradingStatus]", imports = ("typing",)))]
    fn trading_status<'py>(
        &self,
        py: Python<'py>,
        uid: &str,
        mapping: PyRussianBarMapping,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mapping = MarketMapping::from_bar(mapping.inner, uid).map_err(to_pyvalue_err)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .trading_status(&mapping)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankTradingStatus { inner })
        })
    }

    /// Query up to 16 current broker statuses in the supplied mapping and UID order.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankTradingStatus]]", imports = ("typing",)))]
    fn trading_statuses<'py>(
        &self,
        py: Python<'py>,
        instruments: Vec<(PyRussianBarMapping, String)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mappings = snapshot_mappings(instruments, crate::market::validate_snapshot_batch)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let statuses = client
                .trading_statuses(&mappings)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(statuses
                .into_iter()
                .map(|inner| PyTBankTradingStatus { inner })
                .collect::<Vec<_>>())
        })
    }

    /// Discover statuses across groups of mappings, retaining None for omitted UIDs.
    /// Any malformed, duplicate or unexpected row fails the entire read.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankTradingStatus | None]]", imports = ("typing",)))]
    fn trading_status_snapshot<'py>(
        &self,
        py: Python<'py>,
        instruments: Vec<(PyRussianBarMapping, String)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mappings = snapshot_mappings(instruments, crate::market::validate_snapshot_selection)?;
        self.read_status_snapshot(py, mappings)
    }

    /// Discover statuses by provider ID, retaining None for omitted listings.
    /// An omitted status grants no trading permissions.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankTradingStatus | None]]", imports = ("typing",)))]
    fn batched_trading_status_snapshot<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_ids: Vec<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mappings = provider_snapshot_mappings(
            provider,
            instrument_ids,
            crate::market::validate_snapshot_selection,
        )?;
        self.read_status_snapshot(py, mappings)
    }

    /// Read trading statuses for distinct provider IDs in request order.
    /// Groups of up to 16 retain separate receipt times. Any group error fails the read.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankTradingStatus]]", imports = ("typing",)))]
    fn batched_trading_statuses<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_ids: Vec<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mappings = provider_snapshot_mappings(
            provider,
            instrument_ids,
            crate::market::validate_snapshot_selection,
        )?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let statuses = client
                .batched_trading_statuses(&mappings)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(statuses
                .into_iter()
                .map(|inner| PyTBankTradingStatus { inner })
                .collect::<Vec<_>>())
        })
    }

    /// Return the exchange price, event and receipt UTC nanoseconds for one broker UID.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[nautilus_trader.model.Price, int, int]]", imports = ("typing", "nautilus_trader.model")))]
    fn last_price<'py>(
        &self,
        py: Python<'py>,
        uid: &str,
        mapping: PyRussianBarMapping,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mapping = MarketMapping::from_bar(mapping.inner, uid).map_err(to_pyvalue_err)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let quote = client
                .last_price(&mapping)
                .await
                .map_err(to_pyruntime_err)?;
            Ok((quote.price, quote.ts_event.as_u64(), quote.ts_init.as_u64()))
        })
    }

    /// Return exchange price, event and receipt UTC nanoseconds in request order.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[tuple[nautilus_trader.model.Price, int, int]]]", imports = ("typing", "nautilus_trader.model")))]
    fn last_prices<'py>(
        &self,
        py: Python<'py>,
        instruments: Vec<(PyRussianBarMapping, String)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mappings = snapshot_mappings(instruments, crate::market::validate_snapshot_batch)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let quotes = client
                .last_prices(&mappings)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(quotes
                .into_iter()
                .map(|quote| (quote.price, quote.ts_event.as_u64(), quote.ts_init.as_u64()))
                .collect::<Vec<_>>())
        })
    }

    /// Return exchange prices and UTC event and receipt nanoseconds in request order.
    /// A verified UID without a published price or time and with unspecified source
    /// yields None. No price from another source is substituted.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[tuple[nautilus_trader.model.Price, int, int] | None]]", imports = ("typing", "nautilus_trader.model")))]
    fn last_price_snapshot<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_ids: Vec<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mappings = provider_snapshot_mappings(
            provider,
            instrument_ids,
            crate::market::validate_snapshot_batch,
        )?;
        let client = snapshot_client(&self.inner, provider);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let quotes = client
                .last_price_snapshot(&mappings)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(quotes
                .into_iter()
                .map(|row| {
                    row.map(|quote| (quote.price, quote.ts_event.as_u64(), quote.ts_init.as_u64()))
                })
                .collect::<Vec<_>>())
        })
    }

    /// Read exchange last prices for distinct provider IDs in request order.
    /// Groups of up to 16 retain separate receipt times. Any group error fails the read.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[tuple[nautilus_trader.model.Price, int, int] | None]]", imports = ("typing", "nautilus_trader.model")))]
    fn batched_last_price_snapshot<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_ids: Vec<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mappings = provider_snapshot_mappings(
            provider,
            instrument_ids,
            crate::market::validate_snapshot_selection,
        )?;
        let client = snapshot_client(&self.inner, provider);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let quotes = client
                .batched_last_price_snapshot(&mappings)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(quotes
                .into_iter()
                .map(|row| {
                    row.map(|quote| (quote.price, quote.ts_event.as_u64(), quote.ts_init.as_u64()))
                })
                .collect::<Vec<_>>())
        })
    }

    /// Return source SHA-256, receipt UTC nanoseconds and prospective exchange days.
    /// Each day has an RFC 3339 date, trading flag and typed start/end timestamp triples.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[str, int, list[tuple[str, bool, list[tuple[str, str, str]]]]]]", imports = ("typing",)))]
    fn trading_schedule<'py>(
        &self,
        py: Python<'py>,
        exchange: String,
        start: Timestamp,
        end: Timestamp,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let evidence = client
                .trading_schedule(&exchange, start, end)
                .await
                .map_err(to_pyruntime_err)?;
            schedule_result(evidence).map_err(to_pyruntime_err)
        })
    }

    /// Return the archive digest and original schedule publication for offline verification.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[str, bytes]]", imports = ("typing",)))]
    fn trading_schedule_archive<'py>(
        &self,
        py: Python<'py>,
        exchange: String,
        start: Timestamp,
        end: Timestamp,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let evidence = client
                .trading_schedule(&exchange, start, end)
                .await
                .map_err(to_pyruntime_err)?;
            let (digest, bytes) = evidence.to_archive().map_err(to_pyruntime_err)?;
            Python::attach(|py| (digest, PyBytes::new(py, &bytes)).into_py_any(py))
        })
    }

    /// Replay the same schedule result offline after verifying the archive and request identity.
    #[staticmethod]
    #[pyo3(signature = (archive, digest, *, environment, exchange, start, end))]
    #[gen_stub(override_return_type(
        type_repr = "tuple[str, int, list[tuple[str, bool, list[tuple[str, str, str]]]]]"
    ))]
    fn trading_schedule_from_archive(
        py: Python<'_>,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        digest: &str,
        environment: &str,
        exchange: &str,
        start: Timestamp,
        end: Timestamp,
    ) -> PyResult<ScheduleResult> {
        let environment = parse_tbank_environment(environment)?;
        py.detach(|| {
            let evidence = TradingScheduleEvidence::from_archive(
                archive,
                digest,
                environment,
                exchange,
                start,
                end,
            )?;
            schedule_result(evidence)
        })
        .map_err(to_pyvalue_err)
    }

    /// Fetch fully contained bars in bounded windows on one verified instrument grid.
    /// Split the range at lot or tick changes. Receipt times are preserved for every page.
    #[pyo3(signature = (instrument_id, mapping, start, end, *, max_requests))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.Bar]]", imports = ("typing", "nautilus_trader.model")))]
    fn bars_range<'py>(
        &self,
        py: Python<'py>,
        instrument_id: String,
        mapping: PyRussianBarMapping,
        start: Timestamp,
        end: Timestamp,
        max_requests: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let records = client
                .bars_range(&instrument_id, mapping.inner, start, end, max_requests)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| records.into_py_any(py))
        })
    }

    /// Collect one or more instruments for deterministic replay without changing live callbacks.
    #[pyo3(signature = (provider, instrument_ids, start, end, *, limit=None, cache_directory=None, offline=false))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit instrument selection, interval, limit and cache policy"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankTradeHistory]", imports = ("typing",)))]
    fn trade_history<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_ids: Vec<InstrumentId>,
        start: Timestamp,
        end: Timestamp,
        limit: Option<usize>,
        cache_directory: Option<PathBuf>,
        offline: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let markets =
            instrument_ids
                .into_iter()
                .map(|id| {
                    provider.universe.mapping(id).cloned().ok_or_else(|| {
                        to_pyvalue_err("trade instrument outside provider inventory")
                    })
                })
                .collect::<PyResult<Vec<_>>>()?;
        let terms = provider.universe.historical_terms();
        let policy = history_cache_policy("T-Bank", cache_directory, offline)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = client
                .trade_history(
                    &markets,
                    start,
                    end,
                    limit,
                    terms.as_deref(),
                    policy.as_ref(),
                )
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankTradeHistory { inner })
        })
    }

    /// Collect all exchange prints in a half-open UTC nanosecond interval.
    #[pyo3(signature = (provider, instrument_id, start_ns, end_ns, *, cache_directory=None, offline=false))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit nanosecond bounds and cache policy"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankTradeHistory]", imports = ("typing",)))]
    fn trade_history_ns<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_id: InstrumentId,
        start_ns: u64,
        end_ns: u64,
        cache_directory: Option<PathBuf>,
        offline: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        if start_ns >= end_ns {
            return Err(to_pyvalue_err("expected a nonempty trade window"));
        }
        self.trade_history(
            py,
            provider,
            vec![instrument_id],
            UnixNanos::from(start_ns).to_datetime_utc(),
            UnixNanos::from(end_ns - 1).to_datetime_utc(),
            None,
            cache_directory,
            offline,
        )
    }

    /// Request exchange trades in an inclusive UTC interval, optionally from completed cached minutes.
    #[pyo3(signature = (provider, instrument_id, start, end, *, limit=None, cache_directory=None, offline=false))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit instrument, interval, limit and cache policy"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.TradeTick]]", imports = ("typing", "nautilus_trader.model")))]
    fn trades<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        instrument_id: InstrumentId,
        start: Timestamp,
        end: Timestamp,
        limit: Option<usize>,
        cache_directory: Option<PathBuf>,
        offline: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let market = provider
            .universe
            .mapping(instrument_id)
            .cloned()
            .ok_or_else(|| to_pyvalue_err("trade instrument outside provider inventory"))?;
        let terms = provider.universe.historical_terms();
        let policy = history_cache_policy("T-Bank", cache_directory, offline)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let (ticks, _) = client
                .historical_trades(
                    &[market],
                    start,
                    end,
                    limit,
                    terms.as_deref(),
                    policy.as_ref(),
                )
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| ticks.into_py_any(py))
        })
    }

    /// Fetch fully contained bars and retain all source responses for offline verification.
    #[pyo3(signature = (instrument_id, mapping, start, end, *, max_requests, cache_directory=None, offline=false))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit request bounds, budget and cache policy"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankCandleHistory]", imports = ("typing",)))]
    fn history<'py>(
        &self,
        py: Python<'py>,
        instrument_id: String,
        mapping: PyRussianBarMapping,
        start: Timestamp,
        end: Timestamp,
        max_requests: usize,
        cache_directory: Option<PathBuf>,
        offline: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let policy = history_cache_policy("T-Bank", cache_directory, offline)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = match policy {
                #[cfg(unix)]
                Some(policy) => {
                    client
                        .cached_history(
                            &policy.cache,
                            &instrument_id,
                            mapping.inner,
                            start,
                            end,
                            max_requests,
                            policy.offline,
                        )
                        .await
                }
                #[cfg(not(unix))]
                Some(_) => return Err(to_pyvalue_err("historical disk cache requires Unix")),
                None => {
                    client
                        .history(&instrument_id, mapping.inner, start, end, max_requests)
                        .await
                }
            }
            .map_err(to_pyruntime_err)?;
            Ok(PyTBankCandleHistory {
                inner,
                environment: client.environment(),
                instrument_id,
                mapping: mapping.inner,
                start,
                end,
            })
        })
    }

    /// Resolve lot and tick changes from a provider with explicitly dated definitions.
    /// Return the terms ID, source SHA-256 and verified history for each request window.
    #[pyo3(signature = (provider, bar_type, start, end, *, max_requests, cache_directory=None, offline=false))]
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit request bounds, budget and cache policy"
    )]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[tuple[str, str, TBankCandleHistory]]]", imports = ("typing",)))]
    fn dated_history<'py>(
        &self,
        py: Python<'py>,
        provider: &PyTBankInstrumentProvider,
        bar_type: BarType,
        start: Timestamp,
        end: Timestamp,
        max_requests: usize,
        cache_directory: Option<PathBuf>,
        offline: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let book = provider
            .universe
            .historical_terms()
            .ok_or_else(|| to_pyvalue_err("dated instrument definitions required"))?;
        let (mapping, uid) = provider
            .universe
            .bar_mapping(bar_type)
            .map_err(to_pyvalue_err)?;
        let policy = history_cache_policy("T-Bank", cache_directory, offline)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let windows = match policy {
                #[cfg(unix)]
                Some(policy) => {
                    client
                        .cached_dated_history(
                            &policy.cache,
                            &uid,
                            mapping,
                            &book,
                            start,
                            end,
                            max_requests,
                            policy.offline,
                        )
                        .await
                }
                #[cfg(not(unix))]
                Some(_) => return Err(to_pyvalue_err("historical disk cache requires Unix")),
                None => {
                    client
                        .dated_history(&uid, mapping, &book, start, end, max_requests)
                        .await
                }
            }
            .map_err(to_pyruntime_err)?;
            Ok(windows
                .into_iter()
                .map(|(window, inner)| {
                    let history = PyTBankCandleHistory {
                        inner,
                        environment: client.environment(),
                        instrument_id: uid.clone(),
                        mapping: window.mapping,
                        start: window.from,
                        end: window.to,
                    };
                    (window.terms_id, window.source_sha256, history)
                })
                .collect::<Vec<_>>())
        })
    }

    /// Returns fully contained native bars, with a maximum 12-hour request window.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.Bar]]", imports = ("typing", "nautilus_trader.model")))]
    fn bars<'py>(
        &self,
        py: Python<'py>,
        instrument_id: String,
        mapping: PyRussianBarMapping,
        start: Timestamp,
        end: Timestamp,
    ) -> PyResult<Bound<'py, PyAny>> {
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let records = client
                .bars(&instrument_id, mapping.inner, start, end)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| records.into_py_any(py))
        })
    }
}

const TBANK: &str = "TBANK";
static MOEX_ISS_CLIENT_ID: std::sync::LazyLock<ClientId> =
    std::sync::LazyLock::new(|| ClientId::from(MoexDataClientFactory.name()));
static TBANK_CLIENT_ID: std::sync::LazyLock<ClientId> =
    std::sync::LazyLock::new(|| ClientId::from(TBANK));
static TBANK_VENUE: std::sync::LazyLock<Venue> = std::sync::LazyLock::new(|| Venue::from("MOEX"));

type PyCatalogRow = (Option<InstrumentId>, String, Option<String>, String, String);
type PyCatalogSelection = (Py<PyTBankInstrumentProvider>, Option<Vec<InstrumentId>>);

/// Load a configured set of MOEX instruments using published terms and broker UIDs.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankInstrumentProvider",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
struct PyTBankInstrumentProvider {
    universe: TBankInstrumentUniverse,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankInstrumentProvider {
    #[new]
    fn new(manifests: Vec<String>, terms_json: &str) -> PyResult<Self> {
        let manifests = parse_manifests(manifests)?;
        let book = TermsBook::new(parse_terms(terms_json)?).map_err(to_pyvalue_err)?;
        let universe =
            TBankInstrumentUniverse::new(manifests, book.into()).map_err(to_pyvalue_err)?;
        Ok(Self { universe })
    }

    /// Build a data provider from JSON pairs of family and raw MOEX listing.
    #[staticmethod]
    #[pyo3(signature = (listings_json, observed_at_ns, *, bond_terms_json=None))]
    fn from_listings(
        listings_json: &str,
        observed_at_ns: u64,
        bond_terms_json: Option<&str>,
    ) -> PyResult<Self> {
        let terms = bond_terms_json
            .map(parse_terms)
            .transpose()?
            .unwrap_or_default();
        let rows: Vec<_> = serde_json::from_str(listings_json).map_err(to_pyvalue_err)?;
        let universe = TBankInstrumentUniverse::from_listings_with_bond_terms(
            &rows,
            observed_at_ns.into(),
            terms,
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self { universe })
    }

    /// Combine ordered (catalog, instrument IDs or None) pairs without refreshing listings.
    /// Preserve original publication times and any broker FX environment restriction.
    #[staticmethod]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts an owned sequence"
    )]
    fn from_catalogs(catalogs: Vec<PyCatalogSelection>) -> PyResult<Self> {
        let selections = catalogs
            .iter()
            .map(|(provider, ids)| (&provider.get().universe, ids.as_deref()))
            .collect::<Vec<_>>();
        Ok(Self {
            universe: TBankInstrumentUniverse::from_catalogs(&selections)
                .map_err(to_pyvalue_err)?,
        })
    }

    /// Reprice broker FX bonds on instrument loads and live definition refreshes.
    /// The account and refresh policy are excluded from snapshots.
    fn with_bond_fx_refresh(&self, account: &str, max_age_ns: u64) -> PyResult<Self> {
        Ok(Self {
            universe: self
                .universe
                .clone()
                .with_bond_fx_refresh(account, max_age_ns)
                .map_err(to_pyvalue_err)?,
        })
    }

    /// Return the original derivative catalog bytes, if retained by the provider.
    fn derivative_source<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        self.universe
            .derivative_source(instrument_id)
            .map(|source| source.map(|bytes| PyBytes::new(py, bytes)))
            .map_err(to_pyvalue_err)
    }

    /// Export the ordered selection, contract identities and original dated publications.
    fn snapshot_json(&self) -> PyResult<String> {
        self.universe.snapshot_json().map_err(to_pyvalue_err)
    }

    /// Restore a trusted provider snapshot without changing publication times or contacting the broker.
    #[staticmethod]
    fn from_snapshot_json(snapshot: &str) -> PyResult<Self> {
        Ok(Self {
            universe: TBankInstrumentUniverse::from_snapshot_json(snapshot)
                .map_err(to_pyvalue_err)?,
        })
    }

    /// Dated premium option terms with the contract multiplier for native valuation.
    #[getter]
    fn option_premium_terms_json(&self) -> PyResult<String> {
        let terms = self
            .universe
            .option_premium_terms()
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&terms).map_err(to_pyvalue_err)
    }

    /// Selected bond terms for point-in-time valuation, including FX observation times.
    #[getter]
    fn bond_terms_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.universe.bond_terms()).map_err(to_pyvalue_err)
    }

    /// Resolve a broker UID to its configured native instrument ID.
    fn id_by_uid(&self, uid: &str) -> PyResult<InstrumentId> {
        self.universe.id_by_uid(uid).map_err(to_pyvalue_err)
    }

    /// Resolve an exact ticker within this selection, requiring a board when ambiguous.
    #[pyo3(signature = (ticker, board=None))]
    fn id_by_ticker(&self, ticker: &str, board: Option<&str>) -> PyResult<InstrumentId> {
        self.universe
            .id_by_ticker(ticker, board)
            .map_err(to_pyvalue_err)
    }

    /// Resolve a captured FIGI within this selection, requiring a board when ambiguous.
    #[pyo3(signature = (figi, board=None))]
    fn id_by_figi(&self, figi: &str, board: Option<&str>) -> PyResult<InstrumentId> {
        self.universe
            .id_by_figi(figi, board)
            .map_err(to_pyvalue_err)
    }

    /// Resolve an exact ISIN only when a single selected listing matches.
    #[pyo3(signature = (isin, board=None))]
    fn id_by_isin(&self, isin: &str, board: Option<&str>) -> PyResult<InstrumentId> {
        self.universe
            .id_by_isin(isin, board)
            .map_err(to_pyvalue_err)
    }

    /// Resolve a broker position UID only when a single selected listing matches.
    #[pyo3(signature = (position_uid, board=None))]
    fn id_by_position_uid(
        &self,
        position_uid: &str,
        board: Option<&str>,
    ) -> PyResult<InstrumentId> {
        self.universe
            .id_by_position_uid(position_uid, board)
            .map_err(to_pyvalue_err)
    }

    /// Return the configured ISIN, or None for listings without one.
    fn isin(&self, instrument_id: InstrumentId) -> PyResult<Option<&str>> {
        self.universe.isin(instrument_id).map_err(to_pyvalue_err)
    }

    /// Return first trade, last trade and expiry in Unix nanoseconds, or None
    /// if no complete contract window was captured.
    fn derivative_trading_window_ns(
        &self,
        instrument_id: InstrumentId,
    ) -> PyResult<Option<(u64, u64, u64)>> {
        self.universe
            .derivative_trading_window(instrument_id)
            .map(|window| {
                window.map(|w| {
                    (
                        w.first_trade.as_u64(),
                        w.last_trade.as_u64(),
                        w.expiry.as_u64(),
                    )
                })
            })
            .map_err(to_pyvalue_err)
    }

    /// Group provider IDs by schedule exchange, with None for unresolved listings.
    fn trading_schedule_groups(&self) -> PyResult<BTreeMap<Option<String>, Vec<InstrumentId>>> {
        self.universe
            .trading_schedule_groups()
            .map_err(to_pyvalue_err)
    }

    /// Return the broker position UID for a selected listing.
    fn position_uid(&self, instrument_id: InstrumentId) -> PyResult<&str> {
        self.universe
            .position_uid(instrument_id)
            .map_err(to_pyvalue_err)
    }

    /// Return the FIGI captured at discovery, or None for listings without one.
    fn figi(&self, instrument_id: InstrumentId) -> PyResult<Option<&str>> {
        self.universe.figi(instrument_id).map_err(to_pyvalue_err)
    }

    /// Resolve the unique selected underlying using the verified derivative position link.
    fn derivative_underlying_id(&self, instrument_id: InstrumentId) -> PyResult<InstrumentId> {
        self.universe
            .derivative_underlying_id(instrument_id)
            .map_err(to_pyvalue_err)
    }

    /// Select one explicit underlying listing and its options, optionally at one expiry.
    #[pyo3(signature = (underlying, *, expiration_ns=None))]
    fn select_option_chain(
        &self,
        underlying: InstrumentId,
        expiration_ns: Option<u64>,
    ) -> PyResult<Self> {
        Ok(Self {
            universe: self
                .universe
                .select_option_chain(underlying, expiration_ns.map(Into::into))
                .map_err(to_pyvalue_err)?,
        })
    }

    /// Reprice a European RUB option per share using explicit mark and carry inputs.
    fn equity_option_mark_greeks(
        &self,
        instrument_id: InstrumentId,
        valuation_ns: u64,
        spot: Decimal,
        premium: Decimal,
        rate: f64,
        dividend_yield: f64,
    ) -> PyResult<(OptionContract, BlackScholesGreeksResult)> {
        self.universe
            .equity_option_mark_greeks(
                instrument_id,
                valuation_ns.into(),
                spot,
                premium,
                rate,
                dividend_yield,
            )
            .map_err(to_pyvalue_err)
    }

    /// Map selected option IDs to underlying listings and exclusive trading cutoffs.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts an owned sequence"
    )]
    fn option_chain_trade_sources(
        &self,
        option_ids: Vec<InstrumentId>,
    ) -> PyResult<HashMap<InstrumentId, (InstrumentId, u64)>> {
        self.universe
            .option_chain_trade_sources(&option_ids)
            .map_err(to_pyvalue_err)
    }

    /// Resolve a supported candle for an explicit mapping list or offline replay.
    fn bar_mapping(&self, bar_type: BarType) -> PyResult<(PyRussianBarMapping, String)> {
        let (inner, uid) = self
            .universe
            .bar_mapping(bar_type)
            .map_err(to_pyvalue_err)?;
        Ok((PyRussianBarMapping { inner }, uid))
    }

    /// Native ID, broker UID, price precision, size precision and lot size in selection order.
    #[getter]
    fn mappings(&self) -> Vec<(InstrumentId, String, u8, u8, u32)> {
        self.universe
            .mappings()
            .map(|m| {
                (
                    m.instrument,
                    m.uid.clone(),
                    m.price_precision,
                    m.size_precision,
                    m.lot_size,
                )
            })
            .collect()
    }

    /// Build a data provider and equities from selected raw Shares rows at capture time.
    /// History retains the explicit fixed bar grid unless independent terms are configured.
    #[staticmethod]
    #[gen_stub(override_return_type(type_repr = "tuple[TBankInstrumentProvider, list[nautilus_trader.model.Equity]]", imports = ("nautilus_trader.model",)))]
    fn from_shares(shares_json: &str, observed_at_ns: u64) -> PyResult<(Self, Vec<Equity>)> {
        let rows = serde_json::from_str(shares_json).map_err(to_pyvalue_err)?;
        let (universe, equities) =
            TBankInstrumentUniverse::from_shares(rows, observed_at_ns.into())
                .map_err(to_pyvalue_err)?;
        Ok((Self { universe }, equities))
    }

    /// Return clean, accrued and dirty RUB nanounits at the accrual snapshot.
    /// Quantity counts individual bonds. Close age is measured from exchange time.
    #[pyo3(signature = (close, snapshot_json, quantity, *, max_close_age_ns))]
    fn bond_close_valuation_nanos(
        &self,
        close: InstrumentClose,
        snapshot_json: &str,
        quantity: Decimal,
        max_close_age_ns: u64,
    ) -> PyResult<(i128, i128, i128)> {
        let snapshot = serde_json::from_str(snapshot_json).map_err(to_pyvalue_err)?;
        let value = self
            .universe
            .bond_close_valuation(&close, &snapshot, quantity, max_close_age_ns)
            .map_err(to_pyvalue_err)?;
        Ok((
            value.clean.amount_nanos,
            value.accrued.amount_nanos,
            value.dirty().map_err(to_pyvalue_err)?.amount_nanos,
        ))
    }

    /// Return indicative clean, accrued and dirty RUB nanounits for individual bonds.
    /// Uses capture FX and ISS settlement accrual without publishing a settlement mark.
    #[pyo3(signature=(instrument_id,snapshot_json,clean_percent,quantity,*,board))]
    fn bond_fx_valuation_nanos(
        &self,
        instrument_id: InstrumentId,
        snapshot_json: &str,
        clean_percent: Decimal,
        quantity: Decimal,
        board: &PyMoexBondBoard,
    ) -> PyResult<(i128, i128, i128)> {
        let snapshot = serde_json::from_str(snapshot_json).map_err(to_pyvalue_err)?;
        let value = self
            .universe
            .bond_fx_valuation(
                instrument_id,
                &snapshot,
                clean_percent,
                quantity,
                &board.inner,
            )
            .map_err(to_pyvalue_err)?;
        Ok((
            value.clean.amount_nanos,
            value.accrued.amount_nanos,
            value.dirty().map_err(to_pyvalue_err)?.amount_nanos,
        ))
    }

    /// Sum clean, accrued and dirty nanorubles for bonds from one provider load.
    /// Supply each cached bond once with its clean percent and quantity in securities.
    /// Foreign principal uses indicative current FX. Invalid or mixed loads raise `ValueError`.
    fn published_bond_basket_valuation_nanos(
        &self,
        py: Python<'_>,
        positions: Vec<(Bond, Decimal, Decimal)>,
        max_age_ns: u64,
    ) -> PyResult<(i128, i128, i128)> {
        let value = py
            .detach(move || {
                self.universe
                    .published_bond_basket_valuation(&positions, max_age_ns)
            })
            .map_err(to_pyvalue_err)?;
        Ok((
            value.clean.amount_nanos,
            value.accrued.amount_nanos,
            value.dirty().map_err(to_pyvalue_err)?.amount_nanos,
        ))
    }

    /// Configure an isolated simulated RUB wallet from one live provider load.
    /// The first fill charges the fixed commission once, even if the remainder is canceled.
    #[expect(clippy::too_many_arguments)]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts an owned sequence"
    )]
    #[pyo3(signature=(instrument_ids, *, account_id,trader_id,strategy_id,client_id,dataset,opening_rub_nanos,commission_rub_nanos,max_age_ns,day_sessions_json=None))]
    fn sandbox_bond_routes(
        &self,
        instrument_ids: Vec<InstrumentId>,
        account_id: AccountId,
        trader_id: TraderId,
        strategy_id: StrategyId,
        client_id: ClientId,
        dataset: String,
        opening_rub_nanos: i128,
        commission_rub_nanos: i128,
        max_age_ns: u64,
        day_sessions_json: Option<&str>,
    ) -> PyResult<PySandboxBondRoutes> {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_common::messages::execution::bond::BondCommandLane;
        use nautilus_model::financial::{CashAuthority, FinancialProjection, FinancialScope};

        let scope = FinancialScope {
            dataset,
            environment: "sandbox".into(),
            account: account_id.to_string(),
        };
        let rub = |amount_nanos| ExactMoney {
            currency: Currency::RUB(),
            amount_nanos,
        };
        let wallet = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![rub(opening_rub_nanos)],
        )
        .map_err(to_pyvalue_err)?;
        let lane = BondCommandLane {
            scope,
            trader_id,
            strategy_id,
            client_id: Some(client_id),
        };
        self.universe
            .sandbox_bond_routes_with_sessions(
                &instrument_ids,
                account_id,
                &Rc::new(RefCell::new(wallet)),
                &lane,
                rub(commission_rub_nanos),
                max_age_ns,
                day_sessions_json
                    .map(serde_json::from_str)
                    .transpose()
                    .map_err(to_pyvalue_err)?
                    .unwrap_or_default(),
            )
            .map(PySandboxBondRoutes)
            .map_err(to_pyvalue_err)
    }

    /// Preview a fully marketable RUB bond limit using a cached ISS publication.
    /// Returns price, settlement timestamp in ns, clean, accrued, dirty and required
    /// cash in nanorubles, then required settled securities. None means insufficient
    /// displayed liquidity at the limit. No funds or securities are reserved.
    #[expect(clippy::too_many_arguments, clippy::type_complexity)]
    fn preview_bond_limit(
        &self,
        bond: &Bond,
        tick: &QuoteTick,
        side: OrderSide,
        quantity: Quantity,
        limit: Price,
        fee_bound_rub_nanos: i128,
        max_age_ns: u64,
    ) -> PyResult<Option<(Price, u64, i128, i128, i128, i128, Decimal)>> {
        let fee = ExactMoney {
            currency: Currency::RUB(),
            amount_nanos: fee_bound_rub_nanos,
        };
        let Some(row) = self
            .universe
            .preview_bond_limit(bond, tick, side, quantity, limit, fee, max_age_ns)
            .map_err(to_pyvalue_err)?
        else {
            return Ok(None);
        };
        Ok(Some((
            row.price,
            row.settlement_at.as_u64(),
            row.consideration.clean.amount_nanos,
            row.consideration.accrued.amount_nanos,
            row.consideration
                .dirty()
                .map_err(to_pyvalue_err)?
                .amount_nanos,
            row.reservation.cash_required.amount_nanos,
            row.reservation.title_required,
        )))
    }

    /// Value a cached RUB-settled bond using the latest provider publication.
    /// Foreign principal uses current FX and gives an indicative value only.
    /// Returns clean, accrued and dirty nanorubles for individual securities.
    /// Age is measured from ISS board receipt and capped at two minutes.
    fn published_bond_valuation_nanos(
        &self,
        bond: &Bond,
        clean_percent: Decimal,
        quantity: Decimal,
        max_age_ns: u64,
    ) -> PyResult<(i128, i128, i128)> {
        let value = self
            .universe
            .published_bond_valuation(bond, clean_percent, quantity, max_age_ns)
            .map_err(to_pyvalue_err)?;
        Ok((
            value.clean.amount_nanos,
            value.accrued.amount_nanos,
            value.dirty().map_err(to_pyvalue_err)?.amount_nanos,
        ))
    }

    /// Reconcile both accrual sources and return a native bond and indicative quote JSON.
    #[pyo3(signature=(instrument_id,snapshot_json,clean_percent,*,board=None))]
    #[gen_stub(override_return_type(type_repr = "tuple[nautilus_trader.model.Bond, str]", imports = ("nautilus_trader.model",)))]
    fn bond_mark(
        &self,
        instrument_id: InstrumentId,
        snapshot_json: &str,
        clean_percent: Decimal,
        board: Option<&PyMoexBondBoard>,
    ) -> PyResult<(Bond, String)> {
        let snapshot = serde_json::from_str(snapshot_json).map_err(to_pyvalue_err)?;
        let (bond, quote) = match board {
            Some(board) => self.universe.bond_settlement_mark(
                instrument_id,
                &snapshot,
                clean_percent,
                &board.inner,
            ),
            None => self
                .universe
                .bond_mark(instrument_id, &snapshot, clean_percent),
        }
        .map_err(to_pyvalue_err)?;
        Ok((bond, serde_json::to_string(&quote).map_err(to_pyvalue_err)?))
    }

    /// Build a native instrument from an archived broker response without network access.
    #[gen_stub(override_return_type(type_repr = "nautilus_trader.model.Equity | nautilus_trader.model.CurrencyPair | nautilus_trader.model.Commodity | nautilus_trader.model.Bond | nautilus_trader.model.FuturesContract | nautilus_trader.model.OptionContract", imports = ("nautilus_trader.model",)))]
    fn load_reference(
        &self,
        py: Python<'_>,
        instrument_id: InstrumentId,
        source_json: &str,
        observed_at_ns: u64,
    ) -> PyResult<Py<PyAny>> {
        let source = serde_json::from_str(source_json).map_err(to_pyvalue_err)?;
        let item = self
            .universe
            .load_reference(instrument_id, source, observed_at_ns.into())
            .map_err(to_pyvalue_err)?;
        instrument_any_to_pyobject(py, item)
    }

    /// Verify the issue and return the ROPD listing flag without authorizing trading.
    fn verify_option_description(
        &self,
        card: &MoexOptionDescription,
        as_of_ns: u64,
        max_reference_age_ns: u64,
    ) -> PyResult<bool> {
        self.universe
            .verify_option_description(card, as_of_ns.into(), max_reference_age_ns)
            .map_err(to_pyvalue_err)
    }

    /// Confirm a retained premium option against a time-bounded ROPD snapshot.
    fn load_confirmed_option(
        &self,
        snapshot: &MoexContractSnapshot,
        as_of_ns: u64,
        max_reference_age_ns: u64,
    ) -> PyResult<OptionContract> {
        self.universe
            .load_confirmed_option(snapshot, as_of_ns.into(), max_reference_age_ns)
            .map_err(to_pyvalue_err)
    }

    /// Return exact RFUD and broker terms, evidence clocks and all conflicts as JSON.
    fn compare_futures_terms_json(
        &self,
        snapshot: &MoexContractSnapshot,
        as_of_ns: u64,
        max_reference_age_ns: u64,
        max_margin_age_ns: u64,
    ) -> PyResult<String> {
        let report = self
            .universe
            .compare_futures_terms(
                snapshot,
                as_of_ns.into(),
                max_reference_age_ns,
                max_margin_age_ns,
            )
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&report).map_err(to_pyvalue_err)
    }

    /// Return confirmed buy and sell margin in RUB and the inclusive deadline.
    fn confirmed_futures_margin(
        &self,
        snapshot: &MoexContractSnapshot,
        as_of_ns: u64,
        max_reference_age_ns: u64,
        max_margin_age_ns: u64,
    ) -> PyResult<(String, String, u64)> {
        let (buy, sell, deadline) = self
            .universe
            .confirmed_futures_margin(
                snapshot,
                as_of_ns.into(),
                max_reference_age_ns,
                max_margin_age_ns,
            )
            .map_err(to_pyvalue_err)?;
        Ok((
            buy.normalize().to_string(),
            sell.normalize().to_string(),
            deadline.as_u64(),
        ))
    }

    /// Confirm per-side broker margin against RFUD with explicit age limits.
    #[gen_stub(override_return_type(type_repr = "nautilus_trader.model.FuturesContract", imports = ("nautilus_trader.model",)))]
    fn load_confirmed_future(
        &self,
        py: Python<'_>,
        snapshot: &MoexContractSnapshot,
        quote: QuoteTick,
        as_of_ns: u64,
        max_reference_age_ns: u64,
        max_margin_age_ns: u64,
    ) -> PyResult<Py<PyAny>> {
        let item = self
            .universe
            .load_confirmed_future(
                snapshot,
                &quote,
                as_of_ns.into(),
                max_reference_age_ns,
                max_margin_age_ns,
            )
            .map_err(to_pyvalue_err)?;
        instrument_any_to_pyobject(py, item)
    }

    /// Rebuild a future from retained broker margins and a quote available at capture time.
    #[gen_stub(override_return_type(type_repr = "nautilus_trader.model.FuturesContract", imports = ("nautilus_trader.model",)))]
    fn load_futures_reference(
        &self,
        py: Python<'_>,
        source_json: &str,
        observed_at_ns: u64,
        quote: QuoteTick,
    ) -> PyResult<Py<PyAny>> {
        let source = serde_json::from_str(source_json).map_err(to_pyvalue_err)?;
        let item = self
            .universe
            .load_futures_reference(source, observed_at_ns.into(), &quote)
            .map_err(to_pyvalue_err)?;
        instrument_any_to_pyobject(py, item)
    }

    /// Return configured IDs matching all exact filters without network access.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts an owned mapping"
    )]
    fn matching_ids(&self, filters: HashMap<String, String>) -> PyResult<Vec<InstrumentId>> {
        self.universe.matching_ids(&filters).map_err(to_pyvalue_err)
    }

    /// Verify the selection in order. Explicit IDs must all match the filters.
    #[pyo3(signature = (environment, token, instrument_ids=None, timeout_secs=30, *, filters=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.Equity | nautilus_trader.model.CurrencyPair | nautilus_trader.model.Commodity | nautilus_trader.model.Bond | nautilus_trader.model.FuturesContract | nautilus_trader.model.OptionContract]]", imports = ("typing","nautilus_trader.model")))]
    fn load<'py>(
        &self,
        py: Python<'py>,
        environment: &str,
        token: String,
        instrument_ids: Option<Vec<InstrumentId>>,
        timeout_secs: u64,
        filters: Option<HashMap<String, String>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = TBankClient::new(
            parse_tbank_environment(environment)?,
            token.into(),
            timeout_secs,
        )
        .map_err(to_pyvalue_err)?;
        let mut provider = TBankInstrumentProvider::new(client, self.universe.clone());
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            provider
                .refresh_filtered(instrument_ids.as_deref(), filters.as_ref())
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| {
                provider
                    .store()
                    .get_all()
                    .values()
                    .cloned()
                    .map(|item| instrument_any_to_pyobject(py, item))
                    .collect::<PyResult<Vec<_>>>()
            })
        })
    }
}

/// Full slot counts and exceptional candle close times in UTC nanoseconds.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "RussianBarCoverage",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyRussianBarCoverage {
    inner: CoverageReport,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyRussianBarCoverage {
    #[getter]
    fn expected_full_slots(&self) -> usize {
        self.inner.expected_full_slots
    }

    #[getter]
    fn observed_full_slots(&self) -> usize {
        self.inner.observed_full_slots
    }

    #[getter]
    fn missing_full_slots(&self) -> Vec<u64> {
        self.inner
            .missing_full_slots
            .iter()
            .map(|t| t.as_u64())
            .collect()
    }

    #[getter]
    fn outside_session(&self) -> Vec<u64> {
        self.inner
            .outside_session
            .iter()
            .map(|t| t.as_u64())
            .collect()
    }

    #[getter]
    fn partial_or_unaligned(&self) -> Vec<u64> {
        self.inner
            .partial_or_unaligned
            .iter()
            .map(|t| t.as_u64())
            .collect()
    }
}

/// Published sessions for one native bar type. Session tuples contain open,
/// exclusive close, publication time (UTC nanoseconds) and source SHA-256.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "RussianTradingCalendar",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
struct PyRussianTradingCalendar {
    mapping: BarMapping,
    policy: CalendarPolicy,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyRussianTradingCalendar {
    #[new]
    #[pyo3(signature=(mapping,board,start_ns,end_ns,sessions,*,reject_missing_slots=false,reject_outside_session=false))]
    fn new(
        mapping: PyRussianBarMapping,
        board: String,
        start_ns: u64,
        end_ns: u64,
        sessions: Vec<(u64, u64, u64, String)>,
        reject_missing_slots: bool,
        reject_outside_session: bool,
    ) -> PyResult<Self> {
        let calendar = HistoricalCalendar {
            instrument: mapping.inner.bar_type.instrument_id(),
            board,
            from: start_ns.into(),
            to: end_ns.into(),
            sessions: sessions
                .into_iter()
                .map(
                    |(open, close, available_at, source_sha256)| TradingSession {
                        open: open.into(),
                        close: close.into(),
                        available_at: available_at.into(),
                        source_sha256,
                    },
                )
                .collect(),
        };
        calendar
            .validate_schedule(get_atomic_clock_realtime().get_time_ns())
            .map_err(to_pyvalue_err)?;
        Ok(Self {
            mapping: mapping.inner,
            policy: CalendarPolicy {
                calendar,
                reject_missing_slots,
                reject_outside_session,
            },
        })
    }

    /// Build TQBR minute coverage from selected T-Bank schedule intervals.
    /// Each tuple contains kind, start and inclusive end strings, publication
    /// time in nanoseconds and source SHA-256. Select `opening_auction_morning`
    /// only when the feed reports its final minute as an auction print.
    #[staticmethod]
    #[pyo3(signature=(mapping,board,start_ns,end_ns,intervals,*,reject_missing_slots=false,reject_outside_session=false))]
    fn from_tbank_minutes(
        mapping: PyRussianBarMapping,
        board: &str,
        start_ns: u64,
        end_ns: u64,
        intervals: Vec<(String, String, String, u64, String)>,
        reject_missing_slots: bool,
        reject_outside_session: bool,
    ) -> PyResult<Self> {
        use crate::tbank::{ScheduleInterval, ScheduleTimes};
        let intervals = intervals
            .into_iter()
            .map(|(kind, start, end, received, digest)| {
                let interval = ScheduleTimes {
                    start_ts: start.parse::<Timestamp>().map_err(to_pyvalue_err)?,
                    end_ts: end.parse::<Timestamp>().map_err(to_pyvalue_err)?,
                };
                Ok((ScheduleInterval { kind, interval }, received.into(), digest))
            })
            .collect::<PyResult<Vec<_>>>()?;
        let calendar = HistoricalCalendar::from_tbank_minutes(
            mapping.inner,
            board,
            start_ns.into(),
            end_ns.into(),
            intervals,
            get_atomic_clock_realtime().get_time_ns(),
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self {
            mapping: mapping.inner,
            policy: CalendarPolicy {
                calendar,
                reject_missing_slots,
                reject_outside_session,
            },
        })
    }

    /// Compare closed candles with known sessions at an explicit information cutoff.
    #[pyo3(signature=(bars,*,board,start_ns,end_ns,as_of_ns))]
    fn assess(
        &self,
        py: Python<'_>,
        bars: Vec<Bar>,
        board: &str,
        start_ns: u64,
        end_ns: u64,
        as_of_ns: u64,
    ) -> PyResult<PyRussianBarCoverage> {
        let inner = py
            .detach(move || {
                self.policy.calendar.assess(
                    self.mapping,
                    board,
                    start_ns.into(),
                    end_ns.into(),
                    as_of_ns.into(),
                    &bars,
                )
            })
            .map_err(to_pyvalue_err)?;
        Ok(PyRussianBarCoverage { inner })
    }
}

fn checked_calendars(
    calendars: Option<Vec<PyRussianTradingCalendar>>,
) -> PyResult<Option<Vec<PyRussianTradingCalendar>>> {
    let mut seen = std::collections::HashSet::new();
    for calendar in calendars.iter().flatten() {
        if !seen.insert(calendar.mapping.bar_type) {
            return Err(to_pyvalue_err("duplicate calendar policy"));
        }
    }
    Ok(calendars)
}

fn with_calendars(
    base: Box<dyn ClientConfig>,
    calendars: Option<Vec<PyRussianTradingCalendar>>,
) -> Box<dyn ClientConfig> {
    let calendars: HashMap<_, _> = calendars
        .unwrap_or_default()
        .into_iter()
        .map(|calendar| (calendar.mapping.bar_type, calendar.policy))
        .collect();

    if calendars.is_empty() {
        base
    } else {
        Box::new(SessionDataConfig { base, calendars })
    }
}

/// Configuration for the native T-Bank market-data client.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankDataClientConfig",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
pub struct TBankDataClientConfig {
    book_diagnostics: crate::grpc::BookDiagnostics,
    dated: Option<std::sync::Arc<TermsBook>>,
    max_book_age_ns: Option<NonZeroU64>,
    initial_quote_max_age_ns: Option<NonZeroU64>,
    history: Option<HistoricalCachePolicy>,
    calendars: Option<Vec<PyRussianTradingCalendar>>,
    provider: Option<PyTBankInstrumentProvider>,
    instruments: Vec<(BarMapping, String)>,
    environment: Environment,
    token: SecretString,
    timeout_secs: u64,
}

fn checked_book_age(value: Option<u64>) -> PyResult<Option<NonZeroU64>> {
    value
        .map(|age| {
            NonZeroU64::new(age).ok_or_else(|| to_pyvalue_err("max_book_age_ns must be positive"))
        })
        .transpose()
}

impl From<TBankDataConfig> for TBankDataClientConfig {
    fn from(config: TBankDataConfig) -> Self {
        Self {
            dated: None,
            max_book_age_ns: None,
            book_diagnostics: crate::grpc::BookDiagnostics::default(),
            initial_quote_max_age_ns: None,
            history: None,
            provider: None,
            calendars: None,
            instruments: config.instruments,
            environment: config.environment,
            token: config.token,
            timeout_secs: config.timeout_secs,
        }
    }
}

impl TBankDataClientConfig {
    fn from_dated_execution(
        config: TBankDatedDataConfig,
        max_book_age_ns: Option<u64>,
        calendars: Option<Vec<PyRussianTradingCalendar>>,
        cache_directory: Option<PathBuf>,
        offline: bool,
    ) -> PyResult<Self> {
        Ok(Self {
            dated: Some(config.terms),
            max_book_age_ns: checked_book_age(max_book_age_ns)?,
            history: history_cache_policy("T-Bank", cache_directory, offline)?,
            calendars: checked_calendars(calendars)?,
            ..config.base.into()
        })
    }

    fn from_execution(config: TBankDataConfig, max_book_age_ns: Option<u64>) -> PyResult<Self> {
        Ok(Self {
            max_book_age_ns: checked_book_age(max_book_age_ns)?,
            ..config.into()
        })
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl TBankDataClientConfig {
    #[new]
    #[pyo3(signature = (instruments, environment, token, timeout_secs=30, provider=None, *, calendars=None, cache_directory=None, offline=false, max_book_age_ns=None, terms_json=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "independent market, session and cache settings"
    )]
    fn new(
        instruments: Vec<(PyRussianBarMapping, String)>,
        environment: &str,
        token: String,
        timeout_secs: u64,
        provider: Option<PyTBankInstrumentProvider>,
        calendars: Option<Vec<PyRussianTradingCalendar>>,
        cache_directory: Option<PathBuf>,
        offline: bool,
        max_book_age_ns: Option<u64>,
        terms_json: Option<&str>,
    ) -> PyResult<Self> {
        let instruments: Vec<_> = instruments
            .into_iter()
            .map(|(mapping, uid)| (mapping.inner, uid))
            .collect();

        let dated = if let Some(json) = terms_json {
            if provider.is_some() {
                return Err(to_pyvalue_err("choose either provider or terms_json"));
            }
            let book = TermsBook::new(parse_terms(json)?).map_err(to_pyvalue_err)?;
            if instruments.is_empty()
                || instruments.iter().any(|(mapping, _)| {
                    book.publications(mapping.bar_type.instrument_id())
                        .next()
                        .is_none()
                })
            {
                return Err(to_pyvalue_err(
                    "dated T-Bank mappings require terms for every instrument",
                ));
            }
            Some(std::sync::Arc::new(book))
        } else {
            None
        };

        if offline && let Some(source) = &provider {
            source
                .universe
                .validate_offline_bars(&instruments)
                .map_err(to_pyvalue_err)?;
        }
        Ok(Self {
            max_book_age_ns: checked_book_age(max_book_age_ns)?,
            book_diagnostics: crate::grpc::BookDiagnostics::default(),
            initial_quote_max_age_ns: None,
            dated,
            history: history_cache_policy("T-Bank", cache_directory, offline)?,
            calendars: checked_calendars(calendars)?,
            provider,
            instruments,
            environment: parse_tbank_environment(environment)?,
            token: token.into(),
            timeout_secs,
        })
    }

    /// Return exchange depth acknowledgements and pre-filter frame counts by instrument.
    fn book_stream_status_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.book_diagnostics.snapshot()).map_err(to_pyvalue_err)
    }

    /// Request one age-limited initial quote after the broker acknowledges the stream.
    fn with_initial_quotes(&self, max_age_ns: u64) -> PyResult<Self> {
        if self.history.as_ref().is_some_and(|policy| policy.offline) {
            return Err(to_pyvalue_err(
                "initial quotes require an online data client",
            ));
        }
        let limit = NonZeroU64::new(max_age_ns)
            .ok_or_else(|| to_pyvalue_err("initial quote age must be positive"))?;
        Ok(Self {
            initial_quote_max_age_ns: Some(limit),
            ..self.clone()
        })
    }

    #[getter]
    fn initial_quote_max_age_ns(&self) -> Option<u64> {
        self.initial_quote_max_age_ns.map(NonZeroU64::get)
    }

    #[getter]
    fn max_book_age_ns(&self) -> Option<u64> {
        self.max_book_age_ns.map(NonZeroU64::get)
    }

    #[getter]
    fn terms_json(&self) -> PyResult<Option<String>> {
        self.dated
            .as_ref()
            .map(|book| serde_json::to_string(&book.ordered_versions()).map_err(to_pyruntime_err))
            .transpose()
    }

    #[getter]
    fn provider(&self) -> Option<PyTBankInstrumentProvider> {
        self.provider.clone()
    }

    #[getter]
    fn instruments(&self) -> Vec<(PyRussianBarMapping, String)> {
        self.instruments
            .iter()
            .map(|(mapping, uid)| (PyRussianBarMapping { inner: *mapping }, uid.clone()))
            .collect()
    }

    #[getter]
    fn environment(&self) -> &'static str {
        match self.environment {
            Environment::Sandbox => "sandbox",
            Environment::Production => "production",
        }
    }

    #[getter]
    fn timeout_secs(&self) -> u64 {
        self.timeout_secs
    }

    #[getter]
    fn cache_directory(&self) -> Option<PathBuf> {
        self.history
            .as_ref()
            .map(|history| history.cache.directory().to_path_buf())
    }

    #[getter]
    fn offline(&self) -> bool {
        self.history.as_ref().is_some_and(|history| history.offline)
    }

    #[getter]
    fn calendars(&self) -> Option<Vec<PyRussianTradingCalendar>> {
        self.calendars.clone()
    }
}

/// ISS history for `LiveNode`. Pass an empty instrument list for currency
/// fixings only. Dated terms require one explicit
/// volume unit ("lots" or "native") per instrument in configuration order.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "MoexDataClientConfig",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
pub struct MoexDataClientConfig {
    futures: Option<Vec<MoexFuturesDescription>>,
    options: Option<Vec<MoexOptionDescription>>,
    terms_json: Option<String>,
    calendars: Option<Vec<PyRussianTradingCalendar>>,
    base: MoexDataConfig,
    dated: Option<(
        std::sync::Arc<TermsBook>,
        std::collections::HashMap<BarType, IssVolumeUnit>,
    )>,
    history: Option<HistoricalCachePolicy>,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl MoexDataClientConfig {
    #[new]
    #[pyo3(signature=(instruments,timeout_secs=30,max_pages=40,*,terms_json=None,volume_units=None,cache_directory=None,offline=false,calendars=None,futures=None,options=None))]
    #[expect(
        clippy::too_many_arguments,
        reason = "independent ISS request, volume, cache and session settings"
    )]
    fn new(
        instruments: Vec<(PyRussianBarMapping, PyMoexSecurity)>,
        timeout_secs: u64,
        max_pages: usize,
        terms_json: Option<&str>,
        volume_units: Option<Vec<String>>,
        cache_directory: Option<PathBuf>,
        offline: bool,
        calendars: Option<Vec<PyRussianTradingCalendar>>,
        futures: Option<Vec<MoexFuturesDescription>>,
        options: Option<Vec<MoexOptionDescription>>,
    ) -> PyResult<Self> {
        if !(1..=1000).contains(&max_pages) {
            return Err(to_pyvalue_err("expected ISS page budget in 1..=1000"));
        }

        if instruments.is_empty()
            && (terms_json.is_some() || volume_units.is_some() || calendars.is_some())
        {
            return Err(to_pyvalue_err(
                "ISS terms and calendars require instrument mappings",
            ));
        }
        let history = history_cache_policy("ISS", cache_directory, offline)?;
        let dated = match (terms_json, volume_units) {
            (None, None) => None,
            (Some(json), Some(units)) if units.len() == instruments.len() => {
                let terms = TermsBook::new(parse_terms(json)?).map_err(to_pyvalue_err)?;
                let mut volume_units = std::collections::HashMap::new();

                for ((mapping, _), unit) in instruments.iter().zip(units) {
                    let unit = iss_volume_unit(&unit)?;
                    if volume_units.insert(mapping.inner.bar_type, unit).is_some() {
                        return Err(to_pyvalue_err("duplicate ISS volume mapping"));
                    }
                }
                Some((std::sync::Arc::new(terms), volume_units))
            }
            _ => {
                return Err(to_pyvalue_err(
                    "dated ISS requires terms and one volume unit per instrument",
                ));
            }
        };
        let base = MoexDataConfig {
            instruments: instruments
                .into_iter()
                .map(|(mapping, security)| (mapping.inner, security.inner))
                .collect(),
            timeout_secs,
            max_pages,
        };

        if let Some(cards) = &futures {
            MoexContractDataConfig::validate(
                cards,
                &base,
                get_atomic_clock_realtime().get_time_ns(),
            )
            .map_err(to_pyvalue_err)?;
        }

        if let Some(cards) = &options {
            MoexOptionDataConfig::validate(cards, &base, get_atomic_clock_realtime().get_time_ns())
                .map_err(to_pyvalue_err)?;
        }
        Ok(Self {
            base,
            futures,
            options,
            terms_json: terms_json.map(str::to_owned),
            dated,
            history,
            calendars: checked_calendars(calendars)?,
        })
    }
    #[getter]
    fn options(&self) -> Option<Vec<MoexOptionDescription>> {
        self.options.clone()
    }

    #[getter]
    fn futures(&self) -> Option<Vec<MoexFuturesDescription>> {
        self.futures.clone()
    }

    #[getter]
    fn instruments(&self) -> Vec<(PyRussianBarMapping, PyMoexSecurity)> {
        self.base
            .instruments
            .iter()
            .map(|(mapping, security)| {
                (
                    PyRussianBarMapping { inner: *mapping },
                    PyMoexSecurity {
                        inner: security.clone(),
                    },
                )
            })
            .collect()
    }

    #[getter]
    fn timeout_secs(&self) -> u64 {
        self.base.timeout_secs
    }

    #[getter]
    fn max_pages(&self) -> usize {
        self.base.max_pages
    }

    #[getter]
    fn terms_json(&self) -> Option<&str> {
        self.terms_json.as_deref()
    }

    #[getter]
    fn volume_units(&self) -> Option<Vec<&'static str>> {
        let (_, units) = self.dated.as_ref()?;
        self.base
            .instruments
            .iter()
            .map(|(mapping, _)| {
                Some(match units.get(&mapping.bar_type)? {
                    IssVolumeUnit::Native => "native",
                    IssVolumeUnit::Lots => "lots",
                })
            })
            .collect()
    }

    #[getter]
    fn cache_directory(&self) -> Option<PathBuf> {
        self.history
            .as_ref()
            .map(|history| history.cache.directory().to_path_buf())
    }

    #[getter]
    fn offline(&self) -> bool {
        self.history.as_ref().is_some_and(|history| history.offline)
    }

    #[getter]
    fn calendars(&self) -> Option<Vec<PyRussianTradingCalendar>> {
        self.calendars.clone()
    }
}

impl MoexDataClientConfig {
    fn into_config(self) -> Box<dyn ClientConfig> {
        if let Some((terms, volume_units)) = self.dated {
            let base = MoexDatedDataConfig {
                base: self.base,
                terms,
                volume_units,
            };

            if let Some(history) = self.history {
                return Box::new(MoexCachedDataConfig {
                    base: MoexCalendarDataConfig {
                        base,
                        calendars: std::collections::HashMap::new(),
                    },
                    history,
                });
            }
            Box::new(base)
        } else if let Some(history) = self.history {
            Box::new(MoexFixedCachedDataConfig {
                base: self.base,
                history,
            })
        } else {
            Box::new(self.base)
        }
    }
}

/// Factory for MOEX ISS historical data in `LiveNode`.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "MoexDataClientFactory",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
struct PyMoexDataClientFactory;

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexDataClientFactory {
    #[new]
    fn new() -> Self {
        Self
    }

    fn name(&self) -> &'static str {
        MoexDataClientFactory.name()
    }
}

/// Factory for Native T-Bank market data in `LiveNode`.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankDataClientFactory",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
struct PyTBankDataClientFactory;

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankDataClientFactory {
    #[new]
    fn new() -> Self {
        Self
    }

    fn name(&self) -> &'static str {
        TBankDataClientFactory.name()
    }
}

/// Instrument verified against the authenticated sandbox and sourced terms.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankVerifiedInstrument",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
struct PyTBankVerifiedInstrument {
    inner: VerifiedInstrument,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankVerifiedInstrument {
    #[getter]
    fn instrument_id(&self) -> InstrumentId {
        self.inner.manifest.mapping.instrument
    }
}

/// Verifies a sandbox instrument against a manifest and independently published terms.
#[pyo3_stub_gen::derive::gen_stub_pyfunction(module = "nautilus_trader.adapters.russian")]
#[pyfunction]
#[pyo3(signature = (token, manifest_json, terms_json, timeout_secs=30))]
#[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankVerifiedInstrument]", imports = ("typing",)))]
fn verify_tbank_sandbox_instrument<'py>(
    py: Python<'py>,
    token: String,
    manifest_json: &str,
    terms_json: &str,
    timeout_secs: u64,
) -> PyResult<Bound<'py, PyAny>> {
    let manifest: InstrumentManifest =
        serde_json::from_str(manifest_json).map_err(to_pyvalue_err)?;
    let terms = TermsBook::new(parse_terms(terms_json)?).map_err(to_pyvalue_err)?;
    let client = TBankClient::new(Environment::Sandbox, token.into(), timeout_secs)
        .map_err(to_pyvalue_err)?;

    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let inner = client
            .verify_instrument(&manifest, &terms)
            .await
            .map_err(to_pyruntime_err)?;
        Ok(PyTBankVerifiedInstrument { inner })
    })
}

/// Native broker history reports and venue identifiers with missing limit terms.
/// Orders missing both terms appear in both identifier lists.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankOpeningOrderCoverage",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub struct PyTBankOpeningOrderCoverage {
    inner: OpeningOrderCoverage,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankOpeningOrderCoverage {
    #[getter]
    fn is_complete(&self) -> bool {
        self.inner.is_complete()
    }

    #[getter]
    fn reports(&self) -> Vec<OrderStatusReport> {
        self.inner.reports.clone()
    }

    #[getter]
    fn missing_time_in_force(&self) -> Vec<VenueOrderId> {
        self.inner.missing_time_in_force.clone()
    }

    #[getter]
    fn missing_limit_price(&self) -> Vec<VenueOrderId> {
        self.inner.missing_limit_price.clone()
    }
}

/// Sandbox wallet and reconstructed balances in billionths of a ruble.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankSandboxCashAudit",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub struct PyTBankSandboxCashAudit {
    inner: crate::history_recovery::SandboxCashAudit,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankSandboxCashAudit {
    #[getter]
    fn wallet_rub_nanos(&self) -> i128 {
        self.inner.wallet_rub_nanos
    }

    #[getter]
    fn operations_rub_nanos(&self) -> i128 {
        self.inner.operations_rub_nanos
    }

    #[getter]
    fn orders_rub_nanos(&self) -> i128 {
        self.inner.orders_rub_nanos
    }

    #[getter]
    fn journal_has_conflict(&self) -> bool {
        self.inner.journal_has_conflict
    }

    #[getter]
    fn amounts_match(&self) -> bool {
        self.inner.amounts_match()
    }

    #[getter]
    fn commissions(&self) -> Vec<PyTBankSandboxCommissionAudit> {
        self.inner
            .commissions
            .iter()
            .cloned()
            .map(|inner| PyTBankSandboxCommissionAudit { inner })
            .collect()
    }
}

/// A verified proposal. Each change contains a trade ID and the original and corrected fees.
/// The original account, positions and execution facts remain unchanged.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankSandboxFeeCorrection",
    module = "nautilus_trader.adapters.russian",
    frozen,
    get_all
)]
struct PyTBankSandboxFeeCorrection {
    client_id: ClientId,
    account_id: AccountId,
    instrument_id: InstrumentId,
    client_order_id: ClientOrderId,
    evidence_sha256: String,
    verified_at_ns: u64,
    changes: Vec<(TradeId, Money, Money)>,
}

impl From<ExecutionFeeCorrectionDraft> for PyTBankSandboxFeeCorrection {
    fn from(draft: ExecutionFeeCorrectionDraft) -> Self {
        Self {
            client_id: draft.client_id,
            account_id: draft.account_id,
            instrument_id: draft.instrument_id,
            client_order_id: draft.client_order_id,
            evidence_sha256: draft.evidence_sha256,
            verified_at_ns: draft.verified_at.as_u64(),
            changes: draft
                .changes
                .into_iter()
                .map(|change| (change.trade_id, change.previous, change.corrected))
                .collect(),
        }
    }
}

/// Order and posted sandbox fee amounts in billionths of a ruble.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankSandboxCommissionAudit",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub struct PyTBankSandboxCommissionAudit {
    inner: crate::reports::SandboxCommissionAudit,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankSandboxCommissionAudit {
    /// Verified trades with unknown fees until a retained allocation agrees.
    #[getter]
    fn execution_facts(&self) -> Vec<ExecutionFillFact> {
        self.inner.execution_facts.clone()
    }

    #[getter]
    fn client_order_id(&self) -> ClientOrderId {
        self.inner.client_order_id
    }

    #[getter]
    fn venue_order_id(&self) -> VenueOrderId {
        self.inner.venue_order_id
    }

    #[getter]
    fn instrument_id(&self) -> InstrumentId {
        self.inner.instrument_id
    }

    #[getter]
    fn order_fee_rub_nanos(&self) -> i128 {
        self.inner.order_fee_rub_nanos
    }

    #[getter]
    fn posted_fee_rub_nanos(&self) -> i128 {
        self.inner.posted_fee_rub_nanos
    }

    #[getter]
    fn journal_has_conflict(&self) -> bool {
        self.inner.journal_has_conflict
    }
}

/// Independent trade and fee evidence for a production cash history.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankBrokerReportCoverage",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub struct PyTBankBrokerReportCoverage {
    inner: BrokerReportCoverage,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankBrokerReportCoverage {
    #[getter]
    fn is_complete(&self) -> bool {
        self.inner.is_complete()
    }

    #[getter]
    fn ready_reports(&self) -> usize {
        self.inner.ready_reports
    }

    #[getter]
    fn pending_reports(&self) -> usize {
        self.inner.pending_reports
    }

    #[getter]
    fn matched_trades(&self) -> usize {
        self.inner.matched_trades
    }

    #[getter]
    fn missing_trades(&self) -> usize {
        self.inner.missing_trades
    }

    #[getter]
    fn matched_orders(&self) -> usize {
        self.inner.matched_orders
    }

    /// Exact commissions for matched trades keyed by instrument and trade ID.
    /// Missing keys have no verified report amount. Zero is an explicit amount.
    #[getter]
    fn trade_commissions_rub_nanos(&self) -> HashMap<(InstrumentId, TradeId), i128> {
        self.inner.trade_commissions_rub_nanos.clone()
    }

    #[getter]
    fn matched_evidence_sha256(&self) -> &str {
        &self.inner.matched_evidence_sha256
    }
}

/// Cash and signed units just before the audited Moscow day.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankCashOpening",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub(crate) struct PyTBankCashOpening {
    inner: crate::history_recovery::ProductionCashOpening,
}

impl From<crate::history_recovery::ProductionCashOpening> for PyTBankCashOpening {
    fn from(inner: crate::history_recovery::ProductionCashOpening) -> Self {
        Self { inner }
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankCashOpening {
    #[getter]
    fn day_start_secs(&self) -> u64 {
        self.inner.day_start_secs
    }

    #[getter]
    fn cash_rub_nanos(&self) -> i128 {
        self.inner.cash_rub_nanos
    }

    #[getter]
    fn holdings(&self) -> HashMap<InstrumentId, i64> {
        self.inner.holdings.clone()
    }

    #[getter]
    fn equity_rub_nanos(&self) -> Option<i128> {
        self.inner.equity_rub_nanos()
    }
}

/// Daily equity at a reconciled production cash observation.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankDailyCashEquity",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub(crate) struct PyTBankDailyCashEquity {
    inner: crate::production_risk::DailyCashEquity,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankDailyCashEquity {
    #[getter]
    fn reported_rub_nanos(&self) -> i128 {
        self.inner.reported_rub_nanos
    }

    #[getter]
    fn net_transfers_rub_nanos(&self) -> i128 {
        self.inner.net_transfers_rub_nanos
    }

    #[getter]
    fn adjusted_rub_nanos(&self) -> i128 {
        self.inner.adjusted_rub_nanos
    }

    #[getter]
    fn after_fees_rub_nanos(&self) -> i128 {
        self.inner.after_fees_rub_nanos
    }

    #[getter]
    fn floor_rub_nanos(&self) -> i128 {
        self.inner.floor_rub_nanos
    }

    #[getter]
    fn above_floor(&self) -> bool {
        self.inner.above_floor()
    }
}

/// Read-only cash history verified against current broker inventory.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankCashHistoryAudit",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
pub(crate) struct PyTBankCashHistoryAudit {
    inner: ProductionCashHistoryAudit,
}

impl From<ProductionCashHistoryAudit> for PyTBankCashHistoryAudit {
    fn from(inner: ProductionCashHistoryAudit) -> Self {
        Self { inner }
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankCashHistoryAudit {
    #[getter]
    fn account_id(&self) -> PyResult<AccountId> {
        Environment::Production
            .account_id(&self.inner.account.access.account)
            .map_err(to_pyvalue_err)
    }

    /// Local start and end of both account reads and operations history in Unix nanoseconds.
    #[getter]
    fn window_ns(&self) -> (u64, u64) {
        (
            self.inner.window.started_at.as_u64(),
            self.inner.window.received_at.as_u64(),
        )
    }

    /// Return executed operations with exact commission and trade amounts in broker ID order.
    fn executions_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.inner.executions).map_err(to_pyvalue_err)
    }

    /// Broker portfolio value at the observation, before adjusting for transfers.
    #[getter]
    fn portfolio_value_rub_nanos(&self) -> Option<i128> {
        self.inner
            .account
            .inventory
            .reported_portfolio_value
            .as_ref()
            .filter(|value| value.currency == Currency::RUB())
            .map(|value| value.amount_nanos)
    }

    /// Signed broker daily yield from this portfolio read, when available in RUB.
    #[getter]
    fn reported_daily_yield_rub_nanos(&self) -> Option<i128> {
        self.inner.account.inventory.reported_daily_yield_rub_nanos
    }

    /// Reconciled securities and delivery valuation, excluding settlement rubles.
    #[getter]
    fn reported_cash_exposure_rub_nanos(&self) -> Option<i128> {
        self.inner
            .account
            .inventory
            .reported_cash_exposure_rub_nanos
    }

    /// Compare equity less broker daily yield across two same-day cash audits.
    /// This does not replace the midnight audit or authorize trading.
    #[pyo3(signature = (previous, *, max_span_ns))]
    fn daily_reference_rub_nanos(&self, previous: &Self, max_span_ns: u64) -> PyResult<i128> {
        self.inner
            .daily_reference_rub_nanos(&previous.inner, max_span_ns)
            .map_err(to_pyvalue_err)
    }

    /// Return the unchanged broker valuation across two reconciled observations.
    #[pyo3(signature = (previous, *, max_span_ns))]
    fn stable_equity_rub_nanos(&self, previous: &Self, max_span_ns: u64) -> PyResult<i128> {
        self.inner
            .stable_equity_rub_nanos(&previous.inner, max_span_ns)
            .map_err(to_pyvalue_err)
    }

    /// Require matching valuations and opening inventory across Moscow midnight.
    #[pyo3(signature = (previous, opening, *, max_span_ns))]
    fn opening_equity_rub_nanos(
        &self,
        previous: &Self,
        opening: &PyTBankCashOpening,
        max_span_ns: u64,
    ) -> PyResult<i128> {
        self.inner
            .opening_equity_rub_nanos(&previous.inner, &opening.inner, max_span_ns)
            .map_err(to_pyvalue_err)
    }

    /// Return a private production profile for the specified account and Moscow day.
    /// Operator limits must omit opening equity. No configuration is modified.
    #[pyo3(signature = (previous, opening, limits_json, *, max_span_ns))]
    fn prepare_cash_risk_json(
        &self,
        previous: &Self,
        opening: &PyTBankCashOpening,
        limits_json: &str,
        max_span_ns: u64,
    ) -> PyResult<String> {
        let limits = serde_json::from_str(limits_json)
            .map_err(|_| to_pyvalue_err("invalid production cash day limits"))?;
        let risk = self
            .inner
            .prepare_cash_risk(&previous.inner, &opening.inner, limits, max_span_ns)
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&risk).map_err(to_pyvalue_err)
    }

    /// Return a private profile archive and its independently retainable digest.
    /// On Unix, optionally publish the bytes in an existing private directory.
    #[pyo3(signature = (previous, opening, limits_json, *, max_span_ns, directory=None))]
    fn cash_risk_archive<'py>(
        &self,
        py: Python<'py>,
        previous: &Self,
        opening: &PyTBankCashOpening,
        limits_json: &str,
        max_span_ns: u64,
        directory: Option<PathBuf>,
    ) -> PyResult<(String, Bound<'py, PyBytes>)> {
        let (digest, bytes) = py
            .detach(|| {
                if let Ok(limits) = serde_json::from_str::<CashTradingLimits>(limits_json) {
                    self.inner.cash_trading_archive(
                        &previous.inner,
                        &opening.inner,
                        limits,
                        max_span_ns,
                    )
                } else {
                    let limits = serde_json::from_str(limits_json)
                        .map_err(|_| anyhow::anyhow!("invalid production cash day limits"))?;
                    self.inner.cash_risk_archive(
                        &previous.inner,
                        &opening.inner,
                        limits,
                        max_span_ns,
                    )
                }
            })
            .map_err(to_pyvalue_err)?;

        if let Some(directory) = directory {
            #[cfg(unix)]
            py.detach(|| crate::tbank::persist_archive(&directory, &bytes))
                .map_err(to_pyvalue_err)?;
            #[cfg(not(unix))]
            {
                let _ = directory;
                return Err(to_pyvalue_err("cash risk disk archive requires Unix"));
            }
        }
        Ok((digest, PyBytes::new(py, &bytes)))
    }

    /// Check a trusted archive against today's reconstructed opening and operator limits.
    fn restore_cash_risk_json(
        &self,
        py: Python<'_>,
        opening: &PyTBankCashOpening,
        limits_json: &str,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        digest: &str,
    ) -> PyResult<String> {
        let limits = serde_json::from_str(limits_json)
            .map_err(|_| to_pyvalue_err("invalid production cash day limits"))?;
        let profile = py
            .detach(|| {
                self.inner
                    .restore_cash_risk(&opening.inner, &limits, archive, digest)
            })
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&profile).map_err(to_pyvalue_err)
    }

    /// Evaluate a trusted trading archive without creating an execution client.
    /// Include outstanding and proposed fees in the estimate.
    fn archived_cash_equity(
        &self,
        py: Python<'_>,
        opening: &PyTBankCashOpening,
        limits_json: &str,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        digest: &str,
        fees_rub_nanos: i128,
    ) -> PyResult<PyTBankDailyCashEquity> {
        let limits = serde_json::from_str(limits_json)
            .map_err(|_| to_pyvalue_err("invalid production cash trading limits"))?;
        let inner = py
            .detach(|| {
                self.inner.archived_cash_equity(
                    &opening.inner,
                    &limits,
                    archive,
                    digest,
                    fees_rub_nanos,
                )
            })
            .map_err(to_pyvalue_err)?;
        Ok(PyTBankDailyCashEquity { inner })
    }

    /// Evaluate the observed Moscow day including outstanding and proposed fees.
    /// This historical calculation does not authorize submission.
    fn daily_equity(
        &self,
        risk_profile_json: &str,
        fees_rub_nanos: i128,
    ) -> PyResult<PyTBankDailyCashEquity> {
        let profile = serde_json::from_str::<ProductionCashRisk>(risk_profile_json)
            .map_err(|_| to_pyvalue_err("invalid production cash profile"))?;
        let inner = self
            .inner
            .daily_equity(&profile, fees_rub_nanos)
            .map_err(to_pyvalue_err)?;
        Ok(PyTBankDailyCashEquity { inner })
    }

    /// Local receipt time of the last portfolio response in Unix nanoseconds.
    #[getter]
    fn portfolio_received_at_ns(&self) -> u64 {
        self.inner
            .account
            .inventory
            .portfolio_window
            .received_at
            .as_u64()
    }

    #[getter]
    fn balance(&self) -> AccountBalance {
        self.inner.account.balance
    }

    /// Quantities in native units, including blocked securities.
    #[getter]
    fn holdings(&self) -> HashMap<InstrumentId, i64> {
        self.inner
            .account
            .inventory
            .holdings
            .iter()
            .map(|row| (row.instrument, row.quantity))
            .collect()
    }

    #[getter]
    fn operations(&self) -> usize {
        self.inner.operations
    }

    #[getter]
    fn spot_executions(&self) -> usize {
        self.inner.spot_executions
    }

    #[getter]
    fn trades(&self) -> usize {
        self.inner.trades
    }

    #[getter]
    fn bond_coupon_postings(&self) -> usize {
        self.inner.bond_coupon_postings
    }

    /// Confirmed external RUB deposits and withdrawals in broker operation ID order.
    #[getter]
    fn transfers(&self) -> Vec<PyTBankCashTransferPosting> {
        self.inner
            .transfers
            .iter()
            .cloned()
            .map(|inner| PyTBankCashTransferPosting { inner })
            .collect()
    }

    /// Executed RUB coupon credits in broker operation ID order.
    #[getter]
    fn bond_coupons(&self) -> Vec<PyTBankBondCouponPosting> {
        self.inner
            .bond_coupons
            .iter()
            .cloned()
            .map(|inner| PyTBankBondCouponPosting { inner })
            .collect()
    }

    /// Executed RUB principal credits in broker operation ID order.
    #[getter]
    fn bond_principal(&self) -> Vec<PyTBankBondPrincipalPosting> {
        self.inner
            .bond_principal
            .iter()
            .cloned()
            .map(|inner| PyTBankBondPrincipalPosting { inner })
            .collect()
    }

    /// Includes signed tax debits even when no instrument was reported.
    #[getter]
    fn dividends(&self) -> Vec<PyTBankDividendPosting> {
        self.inner
            .dividends
            .iter()
            .cloned()
            .map(|inner| PyTBankDividendPosting { inner })
            .collect()
    }
}

/// A confirmed external RUB deposit or withdrawal.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankCashTransferPosting",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyTBankCashTransferPosting {
    inner: crate::history_recovery::CashTransferPosting,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankCashTransferPosting {
    #[getter]
    fn operation_id(&self) -> &str {
        &self.inner.operation_id
    }

    #[getter]
    fn ts_event(&self) -> u64 {
        self.inner.at.as_u64()
    }

    /// Positive for deposits and negative for withdrawals, in billionths of a ruble.
    #[getter]
    fn amount_nanos(&self) -> i128 {
        self.inner.amount_nanos
    }
}

/// A confirmed RUB bond coupon credit.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankBondCouponPosting",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyTBankBondCouponPosting {
    inner: crate::history_recovery::BondCouponPosting,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankBondCouponPosting {
    #[getter]
    fn operation_id(&self) -> &str {
        &self.inner.operation_id
    }

    #[getter]
    fn instrument_id(&self) -> InstrumentId {
        self.inner.instrument_id
    }

    #[getter]
    fn ts_event(&self) -> u64 {
        self.inner.at.as_u64()
    }

    /// Positive payment, in billionths of a ruble.
    #[getter]
    fn amount_nanos(&self) -> i128 {
        self.inner.amount_nanos
    }
}

/// A confirmed RUB bond principal credit.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankBondPrincipalPosting",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyTBankBondPrincipalPosting {
    inner: crate::history_recovery::BondPrincipalPosting,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankBondPrincipalPosting {
    #[getter]
    fn operation_id(&self) -> &str {
        &self.inner.operation_id
    }

    #[getter]
    fn instrument_id(&self) -> InstrumentId {
        self.inner.instrument_id
    }

    #[getter]
    fn ts_event(&self) -> u64 {
        self.inner.at.as_u64()
    }

    #[getter]
    fn units(&self) -> i64 {
        self.inner.units
    }

    #[getter]
    fn nominal_before(&self) -> String {
        self.inner.nominal_before.to_string()
    }

    #[getter]
    fn nominal_after(&self) -> String {
        self.inner.nominal_after.to_string()
    }

    /// Positive payment, in billionths of a ruble.
    #[getter]
    fn amount_nanos(&self) -> i128 {
        self.inner.amount_nanos
    }
}

/// A confirmed RUB dividend credit or dividend tax debit.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankDividendPosting",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyTBankDividendPosting {
    inner: crate::history_recovery::DividendPosting,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankDividendPosting {
    #[getter]
    fn operation_id(&self) -> &str {
        &self.inner.operation_id
    }

    /// Absent for account-level postings without a security identity.
    #[getter]
    fn instrument_id(&self) -> Option<InstrumentId> {
        self.inner.instrument_id
    }

    #[getter]
    fn ts_event(&self) -> u64 {
        self.inner.at.as_u64()
    }

    /// Positive for income and negative for tax, in billionths of a ruble.
    #[getter]
    fn amount_nanos(&self) -> i128 {
        self.inner.amount_nanos
    }
}

/// A reported long option expiry with an explicit RUB cash settlement.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankOptionExpirationPosting",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyTBankOptionExpirationPosting {
    inner: crate::history_recovery::OptionExpirationPosting,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankOptionExpirationPosting {
    /// Project expiry postings in operation ID order without authenticating the source.
    #[staticmethod]
    fn from_account_state(event: &AccountState) -> PyResult<Vec<Self>> {
        crate::history_recovery::OptionExpirationPosting::from_account_state(event)
            .map(|rows| rows.into_iter().map(|inner| Self { inner }).collect())
            .map_err(to_pyruntime_err)
    }

    #[getter]
    fn operation_id(&self) -> &str {
        &self.inner.operation_id
    }

    #[getter]
    fn instrument_id(&self) -> InstrumentId {
        self.inner.instrument_id
    }

    #[getter]
    fn ts_event(&self) -> u64 {
        self.inner.at.as_u64()
    }

    /// Number of long contracts closed by the operation.
    #[getter]
    fn contracts(&self) -> u64 {
        self.inner.contracts
    }

    /// Cash settlement in billionths of a ruble, including a reported zero.
    #[getter]
    fn amount_nanos(&self) -> i128 {
        self.inner.amount_nanos
    }
}

/// A confirmed RUB variation margin credit or debit.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankVariationMarginPosting",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyTBankVariationMarginPosting {
    inner: crate::history_recovery::VariationMarginPosting,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankVariationMarginPosting {
    /// Project signed RUB clearing postings in operation ID order from an account event.
    #[staticmethod]
    fn from_account_state(event: &AccountState) -> PyResult<Vec<Self>> {
        crate::history_recovery::VariationMarginPosting::from_account_state(event)
            .map(|rows| rows.into_iter().map(|inner| Self { inner }).collect())
            .map_err(to_pyruntime_err)
    }

    #[getter]
    fn operation_id(&self) -> &str {
        &self.inner.operation_id
    }

    /// Absent for account-level postings without a contract identity.
    #[getter]
    fn instrument_id(&self) -> Option<InstrumentId> {
        self.inner.instrument_id
    }

    #[getter]
    fn ts_event(&self) -> u64 {
        self.inner.at.as_u64()
    }

    /// Positive for a credit and negative for a debit, in billionths of a ruble.
    #[getter]
    fn amount_nanos(&self) -> i128 {
        self.inner.amount_nanos
    }
}

/// Native submission provenance, independent of broker acceptance or execution.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankOrderSubmission",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyTBankOrderSubmission {
    inner: OrderSubmission,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankOrderSubmission {
    #[getter]
    fn client_order_id(&self) -> ClientOrderId {
        self.inner.client_order_id
    }

    #[getter]
    fn instrument_id(&self) -> InstrumentId {
        self.inner.instrument_id
    }

    #[getter]
    fn initial_request_id(&self) -> UUID4 {
        self.inner.initial_request_id
    }

    #[getter]
    fn request_id(&self) -> UUID4 {
        self.inner.request_id
    }

    #[getter]
    fn pending_replacement_id(&self) -> Option<UUID4> {
        self.inner.pending_replacement_id
    }

    #[getter]
    fn source(&self) -> &'static str {
        match self.inner.source {
            SubmissionSource::Unknown => "unknown",
            SubmissionSource::Direct => "direct",
            SubmissionSource::OrderEmulator => "order_emulator",
            SubmissionSource::OrderList => "order_list",
            SubmissionSource::BracketEntry => "bracket_entry",
        }
    }

    #[getter]
    fn order_list_id(&self) -> Option<OrderListId> {
        self.inner.order_list_id
    }

    #[getter]
    fn submitted(&self) -> Option<OrderSubmitted> {
        self.inner.submitted
    }

    /// Only a local emulator release has an `OrderReleased` event ID.
    #[getter]
    fn release_id(&self) -> Option<UUID4> {
        self.inner.release_id()
    }
}

/// Local execution conflict. Verified fee changes remain proposals.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankExecutionConflict",
    module = "nautilus_trader.adapters.russian",
    frozen,
    get_all
)]
struct PyTBankExecutionConflict {
    instrument_id: InstrumentId,
    source: String,
    retained_stages: usize,
    fee_verified_at_ns: Option<u64>,
    fee_changes: usize,
}

/// Offline T-Bank journal queries without a broker connection or token.
/// Each call exclusively locks an existing journal and releases it on return.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankOrderJournal",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyTBankOrderJournal {
    path: PathBuf,
    account: String,
    production_instrument: Option<InstrumentId>,
}

impl PyTBankOrderJournal {
    fn read_optional(journal: Option<&Py<Self>>) -> PyResult<Option<OrderJournal>> {
        journal
            .map(|journal| {
                let reader = journal.get();
                OrderJournal::read_scoped(
                    &reader.path,
                    &reader.account,
                    reader.production_instrument,
                )
            })
            .transpose()
            .map_err(to_pyruntime_err)
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankOrderJournal {
    /// Supply the original first production instrument, or omit it for sandbox.
    #[new]
    #[pyo3(signature = (journal_path, broker_account, *, production_instrument=None))]
    fn new(
        journal_path: PathBuf,
        broker_account: String,
        production_instrument: Option<InstrumentId>,
    ) -> Self {
        Self {
            path: journal_path,
            account: broker_account,
            production_instrument,
        }
    }

    /// Read a retained execution conflict. None does not establish trading readiness.
    fn read_execution_conflict(
        &self,
        py: Python<'_>,
    ) -> PyResult<Option<PyTBankExecutionConflict>> {
        py.detach(|| {
            OrderJournal::read_execution_conflict(
                &self.path,
                &self.account,
                self.production_instrument,
            )
            .map(|row| {
                row.map(|summary| PyTBankExecutionConflict {
                    instrument_id: summary.instrument_id,
                    source: summary.source.to_owned(),
                    retained_stages: summary.retained_stages,
                    fee_verified_at_ns: summary.fee_verified_at.map(|at| at.as_u64()),
                    fee_changes: summary.fee_changes,
                })
            })
            .map_err(to_pyruntime_err)
        })
    }

    /// Read the historical sandbox proposal with the registered client ID.
    /// This does not refresh broker evidence or release quarantine.
    fn read_sandbox_fee_correction(
        &self,
        py: Python<'_>,
        client_id: ClientId,
    ) -> PyResult<Option<PyTBankSandboxFeeCorrection>> {
        if self.production_instrument.is_some() {
            return Err(to_pyvalue_err("fee correction requires a sandbox journal"));
        }
        py.detach(|| {
            OrderJournal::read_sandbox_fee_correction(&self.path, &self.account, client_id)
                .map(|row| row.map(PyTBankSandboxFeeCorrection::from))
                .map_err(to_pyruntime_err)
        })
    }

    /// Read confirmed deposits and withdrawals from a production journal.
    /// Returns rows in broker operation ID order. Requires a confirmed opening history.
    fn read_cash_transfers(&self, py: Python<'_>) -> PyResult<Vec<PyTBankCashTransferPosting>> {
        let instrument = self
            .production_instrument
            .ok_or_else(|| to_pyvalue_err("transfer history requires a production journal"))?;
        py.detach(|| {
            OrderJournal::read_cash_transfers(&self.path, &self.account, instrument)
                .map(|rows| {
                    rows.into_iter()
                        .map(|inner| PyTBankCashTransferPosting { inner })
                        .collect()
                })
                .map_err(to_pyruntime_err)
        })
    }

    /// Read confirmed bond coupon credits from a production journal.
    /// Returns rows in broker operation ID order. Requires a confirmed opening history.
    fn read_bond_coupons(&self, py: Python<'_>) -> PyResult<Vec<PyTBankBondCouponPosting>> {
        let instrument = self
            .production_instrument
            .ok_or_else(|| to_pyvalue_err("coupon history requires a production journal"))?;
        py.detach(|| {
            OrderJournal::read_bond_coupons(&self.path, &self.account, instrument)
                .map(|rows| {
                    rows.into_iter()
                        .map(|inner| PyTBankBondCouponPosting { inner })
                        .collect()
                })
                .map_err(to_pyruntime_err)
        })
    }

    /// Read confirmed dividend credits and tax debits from a production journal.
    /// Returns rows in broker operation ID order. Requires a confirmed opening history.
    fn read_dividend_postings(&self, py: Python<'_>) -> PyResult<Vec<PyTBankDividendPosting>> {
        let instrument = self
            .production_instrument
            .ok_or_else(|| to_pyvalue_err("dividend history requires a production journal"))?;
        py.detach(|| {
            OrderJournal::read_dividend_postings(&self.path, &self.account, instrument)
                .map(|rows| {
                    rows.into_iter()
                        .map(|inner| PyTBankDividendPosting { inner })
                        .collect()
                })
                .map_err(to_pyruntime_err)
        })
    }

    /// Read confirmed variation margin credits and debits from a production journal.
    /// Returns rows in broker operation ID order. Requires a confirmed opening history.
    fn read_variation_margin(
        &self,
        py: Python<'_>,
    ) -> PyResult<Vec<PyTBankVariationMarginPosting>> {
        let instrument = self.production_instrument.ok_or_else(|| {
            to_pyvalue_err("variation margin history requires a production journal")
        })?;
        py.detach(|| {
            OrderJournal::read_variation_margin(&self.path, &self.account, instrument)
                .map(|rows| {
                    rows.into_iter()
                        .map(|inner| PyTBankVariationMarginPosting { inner })
                        .collect()
                })
                .map_err(to_pyruntime_err)
        })
    }

    /// Read one row per local submission in current request ID order.
    /// Includes requests without a broker reply and retains the original event across replacements.
    fn read_order_submissions(&self, py: Python<'_>) -> PyResult<Vec<PyTBankOrderSubmission>> {
        py.detach(|| {
            OrderJournal::read_order_submissions(
                &self.path,
                &self.account,
                self.production_instrument,
            )
            .map(|rows| {
                rows.into_iter()
                    .map(|inner| PyTBankOrderSubmission { inner })
                    .collect()
            })
            .map_err(to_pyruntime_err)
        })
    }

    /// Return validated derivative admission decisions as a JSON array in request ID order.
    /// Includes unresolved requests. Older and unprofiled orders have no decision record.
    /// Admission alone does not establish receipt or execution by the broker.
    fn read_derivative_admissions_json(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| {
            OrderJournal::read_derivative_admissions_json(
                &self.path,
                &self.account,
                self.production_instrument,
            )
            .map_err(to_pyruntime_err)
        })
    }

    /// Read each local order's latest status. Bounds select terminal observations.
    #[pyo3(signature = (instrument_id=None, start_ns=None, end_ns=None, open_only=false))]
    fn read_order_status_reports(
        &self,
        py: Python<'_>,
        instrument_id: Option<InstrumentId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
        open_only: bool,
    ) -> PyResult<Vec<OrderStatusReport>> {
        let cmd = order_status_query(instrument_id, start_ns, end_ns, open_only);
        py.detach(|| {
            OrderJournal::read_order_status_reports(
                &self.path,
                &self.account,
                self.production_instrument,
                &cmd,
            )
            .map_err(to_pyruntime_err)
        })
    }

    /// Read local executions against the original provider, without broker access.
    /// Bounds are inclusive. Pending fees remain None. Excludes opening history.
    #[pyo3(signature = (provider, instrument_id=None, venue_order_id=None, start_ns=None, end_ns=None))]
    fn read_execution_facts(
        &self,
        py: Python<'_>,
        provider: &PyTBankInstrumentProvider,
        instrument_id: Option<InstrumentId>,
        venue_order_id: Option<VenueOrderId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
    ) -> PyResult<Vec<ExecutionFillFact>> {
        let cmd = fill_query(instrument_id, venue_order_id, start_ns, end_ns);
        py.detach(|| {
            OrderJournal::read_local_execution_facts(
                &self.path,
                &self.account,
                self.production_instrument,
                &cmd,
                &provider.universe,
            )
            .map_err(to_pyruntime_err)
        })
    }

    /// Read final local fills with inclusive trade-time bounds. Excludes opening history.
    #[pyo3(signature = (instrument_id=None, venue_order_id=None, start_ns=None, end_ns=None))]
    fn read_fill_reports(
        &self,
        py: Python<'_>,
        instrument_id: Option<InstrumentId>,
        venue_order_id: Option<VenueOrderId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
    ) -> PyResult<Vec<FillReport>> {
        let cmd = fill_query(instrument_id, venue_order_id, start_ns, end_ns);
        py.detach(|| {
            OrderJournal::read_fill_reports(
                &self.path,
                &self.account,
                self.production_instrument,
                &cmd,
            )
            .map_err(to_pyruntime_err)
        })
    }
}

/// Checked, non-atomic positions and portfolio observations from one sandbox account.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankSandboxAccount",
    module = "nautilus_trader.adapters.russian",
    frozen
)]
struct PyTBankSandboxAccount {
    inner: crate::accounts::AccountObservation,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankSandboxAccount {
    /// Verify account access and reconcile reported holdings against the supplied instruments.
    #[staticmethod]
    #[pyo3(signature = (broker_account, token, instruments, timeout_secs=30))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankSandboxAccount]", imports = ("typing",)))]
    fn read<'py>(
        py: Python<'py>,
        broker_account: String,
        token: String,
        instruments: Vec<PyTBankVerifiedInstrument>,
        timeout_secs: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = TBankClient::new(Environment::Sandbox, token.into(), timeout_secs)
            .map_err(to_pyvalue_err)?;
        let verified = instruments
            .into_iter()
            .map(|item| item.inner)
            .collect::<Vec<_>>();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .account_access(&broker_account)
                .await
                .map_err(to_pyruntime_err)?;
            let inner = client
                .account_observation(&broker_account, &verified)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(Self { inner })
        })
    }

    /// Request start and receipt times for positions then portfolio in UTC nanoseconds.
    #[getter]
    fn windows_ns(&self) -> ((u64, u64), (u64, u64)) {
        let positions = self.inner.positions_window;
        let portfolio = self.inner.portfolio_window;
        (
            (
                positions.started_at.as_u64(),
                positions.received_at.as_u64(),
            ),
            (
                portfolio.started_at.as_u64(),
                portfolio.received_at.as_u64(),
            ),
        )
    }

    /// Broker-reported money by currency in nanounits, without adding blocked amounts.
    #[getter]
    fn money_nanos(&self) -> Vec<(String, i128)> {
        self.inner
            .money
            .iter()
            .map(|m| (m.currency.to_string(), m.amount_nanos))
            .collect()
    }

    /// Broker-reported blocked money by currency in nanounits.
    #[getter]
    fn blocked_nanos(&self) -> Vec<(String, i128)> {
        self.inner
            .blocked_money
            .iter()
            .map(|m| (m.currency.to_string(), m.amount_nanos))
            .collect()
    }

    /// Native instrument, broker UID, total units and blocked units for each security.
    #[getter]
    fn holdings(&self) -> Vec<(InstrumentId, String, i64, i64)> {
        self.inner
            .holdings
            .iter()
            .map(|h| (h.instrument, h.uid.clone(), h.quantity, h.blocked))
            .collect()
    }

    /// Reported portfolio currency instrument UIDs and exact quantities.
    #[getter]
    fn currency_rows(&self) -> Vec<(String, String)> {
        self.inner
            .currency_rows
            .iter()
            .map(|r| (r.uid.clone(), r.quantity.to_string()))
            .collect()
    }

    /// Broker valuation as currency and nanounits when supplied.
    #[getter]
    fn portfolio_value_nanos(&self) -> Option<(String, i128)> {
        self.inner
            .reported_portfolio_value
            .as_ref()
            .map(|m| (m.currency.to_string(), m.amount_nanos))
    }
}

fn own_funds_requests(
    requests: Vec<(InstrumentId, OrderSide, i64, Price)>,
) -> Vec<ProductionOrderPreviewRequest> {
    requests
        .into_iter()
        .map(
            |(instrument_id, side, lots, price)| ProductionOrderPreviewRequest {
                instrument_id,
                side,
                lots,
                price: price.as_decimal(),
                funding: OrderFunding::OwnFunds,
            },
        )
        .collect()
}

fn derivative_requests(
    config: &TBankReconciliationConfig,
    requests: Vec<(InstrumentId, OrderSide, i64, Price)>,
) -> PyResult<Vec<ProductionOrderPreviewRequest>> {
    requests
        .into_iter()
        .map(|(instrument_id, side, lots, price)| {
            let item = config
                .instruments
                .iter()
                .find(|row| row.manifest.mapping.instrument == instrument_id)
                .ok_or_else(|| to_pyvalue_err("instrument outside derivative inventory"))?;
            let funding = item
                .manifest
                .family
                .derivative_funding()
                .map_err(to_pyvalue_err)?;
            Ok(ProductionOrderPreviewRequest {
                instrument_id,
                side,
                lots,
                price: price.as_decimal(),
                funding,
            })
        })
        .collect()
}

// Keep previews and the LiveNode factory on the same Rust order policy.
fn sandbox_derivative_policy(
    mode: DerivativeMode,
    policy: TBankSandboxOrderConfig,
) -> PyResult<TBankSandboxOrderConfig> {
    match mode {
        DerivativeMode::Standard => Ok(policy),
        DerivativeMode::Ioc => policy.with_derivative_ioc(),
        DerivativeMode::Day => policy.with_derivative_day(),
        DerivativeMode::DayAndIoc => policy.with_derivative_day_and_ioc(),
        DerivativeMode::CancelOnly => policy.with_derivative_cancellation(),
    }
    .map_err(to_pyvalue_err)
}

/// Configuration for journal-backed T-Bank sandbox execution in `LiveNode`.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankSandboxExecutionClientConfig",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
pub struct TBankSandboxExecutionClientConfig {
    derivative_mode: DerivativeMode,
    derivative_risk: Option<crate::production_risk::ProductionDerivativeRisk>,
    max_list_age_ns: Option<u64>,
    derivative_recovery: bool,
    require_exchange_session: bool,
    max_reprice_book_age_ns: Option<u64>,
    max_short_lots: Option<i64>,
    reconciliation: TBankReconciliationConfig,
    terms: Vec<DatedTerms>,
    max_age_ns: u64,
}

impl TBankSandboxExecutionClientConfig {
    fn from_recovery(config: TBankSandboxExecutionConfig) -> Self {
        Self {
            derivative_recovery: true,
            derivative_mode: DerivativeMode::Standard,
            derivative_risk: None,
            max_list_age_ns: None,
            require_exchange_session: false,
            max_reprice_book_age_ns: None,
            max_short_lots: None,
            reconciliation: config.reconciliation,
            terms: config.terms,
            max_age_ns: config.max_age_ns,
        }
    }

    fn from_base(
        base: TBankSandboxExecutionConfig,
        max_short_lots: Option<i64>,
        require_exchange_session: bool,
        max_reprice_book_age_ns: Option<u64>,
        max_list_age_ns: Option<u64>,
    ) -> PyResult<Self> {
        let TBankSandboxExecutionConfig {
            reconciliation,
            terms,
            max_age_ns,
        } = base;

        if let Some(age) = max_list_age_ns {
            crate::execution_client::validate_list_age(age).map_err(to_pyvalue_err)?;
        }
        let config = Self {
            max_list_age_ns,
            derivative_recovery: false,
            derivative_mode: DerivativeMode::Standard,
            derivative_risk: None,
            require_exchange_session: require_exchange_session || max_reprice_book_age_ns.is_some(),
            max_reprice_book_age_ns,
            max_short_lots,
            reconciliation,
            terms,
            max_age_ns,
        };

        if let Some(window) = max_reprice_book_age_ns {
            crate::execution_client::validate_reprice_window(
                &config.reconciliation,
                max_age_ns,
                window,
            )
            .map_err(to_pyvalue_err)?;
        }

        if let Some(limit) = max_short_lots {
            crate::execution_client::validate_short_limit(&config.reconciliation, limit)
                .map_err(to_pyvalue_err)?;
        }
        Ok(config)
    }

    fn settlement_config(&self) -> TBankSandboxExecutionConfig {
        TBankSandboxExecutionConfig {
            reconciliation: self.reconciliation.clone(),
            terms: self.terms.clone(),
            max_age_ns: self.max_age_ns,
        }
    }

    fn profiled_derivative_policy(&self) -> PyResult<Option<TBankSandboxOrderConfig>> {
        let Some(risk) = self.derivative_risk.clone() else {
            return Ok(None);
        };
        let config = self
            .settlement_config()
            .with_derivative_risk(risk)
            .map_err(to_pyvalue_err)?;
        sandbox_derivative_policy(self.derivative_mode, config).map(Some)
    }

    fn preview_native_derivatives<'py>(
        &self,
        instruction: crate::orders::OrderInstruction,
        py: Python<'py>,
        orders: Vec<OrderInitialized>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let config = self
            .profiled_derivative_policy()?
            .ok_or_else(|| to_pyvalue_err("missing sandbox derivative profile"))?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let previews = config
                .preview_native_derivatives(instruction, &orders)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(previews
                .into_iter()
                .map(|inner| PyTBankDerivativeOrderPreview { inner })
                .collect::<Vec<_>>())
        })
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl TBankSandboxExecutionClientConfig {
    /// Return standalone sandbox limit instructions without opening the journal.
    fn cash_order_limits_json(&self, instrument_id: InstrumentId) -> PyResult<Option<String>> {
        if self.derivative_recovery {
            return Ok(None);
        }
        TBankSandboxExecutionFactory::cash_order_limits(&self.settlement_config(), instrument_id)
            .map_err(to_pyvalue_err)?
            .map(|limits| serde_json::to_string(&limits).map_err(to_pyvalue_err))
            .transpose()
    }

    /// Check a standalone sandbox cash limit without contacting the broker.
    /// Return JSON with limits, lots and RUB nanounits including accrued interest before fees.
    #[pyo3(signature = (order, position_id=None))]
    fn check_cash_order(
        &self,
        order: &Bound<'_, OrderInitialized>,
        position_id: Option<PositionId>,
    ) -> PyResult<String> {
        if self.derivative_recovery {
            return Err(to_pyvalue_err(
                "sandbox derivative recovery cannot submit cash orders",
            ));
        }
        let checked = TBankSandboxExecutionFactory::check_cash_order(
            &self.settlement_config(),
            &*order.try_borrow()?,
            position_id,
        )
        .map_err(to_pyvalue_err)?;
        serde_json::to_string(&checked).map_err(to_pyvalue_err)
    }

    /// Return a new sandbox configuration enforcing a daily derivative risk profile.
    /// The profile owns short limits and requires an exchange session.
    fn with_derivative_risk(&self, risk_profile_json: &str) -> PyResult<Self> {
        if self.derivative_recovery
            || self.max_short_lots.is_some()
            || self.max_reprice_book_age_ns.is_some()
            || self.derivative_risk.is_some()
        {
            return Err(to_pyvalue_err("incompatible sandbox derivative policy"));
        }
        let risk = serde_json::from_str::<crate::production_risk::ProductionDerivativeRisk>(
            risk_profile_json,
        )
        .map_err(to_pyvalue_err)?;
        let policy = self
            .settlement_config()
            .with_derivative_risk(risk.clone())
            .map_err(to_pyvalue_err)?;
        let mut config = self.clone();
        config.max_short_lots = policy.max_short_lots;
        config.derivative_risk = Some(risk);
        config.require_exchange_session = true;
        Ok(config)
    }

    /// Return configured limits for direct IOC entry and reduction, or None without both routes.
    fn long_ioc_limits_json(&self, instrument_id: InstrumentId) -> PyResult<Option<String>> {
        self.profiled_derivative_policy()?
            .and_then(|policy| policy.long_ioc_limits(instrument_id))
            .map(|limits| serde_json::to_string(&limits).map_err(to_pyvalue_err))
            .transpose()
    }

    /// Return configured limits for grouped DAY entry and IOC reduction, or None without both routes.
    fn long_day_limits_json(&self, instrument_id: InstrumentId) -> PyResult<Option<String>> {
        self.profiled_derivative_policy()?
            .and_then(|policy| policy.long_day_limits(instrument_id))
            .map(|limits| serde_json::to_string(&limits).map_err(to_pyvalue_err))
            .transpose()
    }

    /// Return standalone profiled sandbox routes as JSON, without broker or journal access.
    fn derivative_order_routes_json(&self) -> PyResult<String> {
        let Some(policy) = self.profiled_derivative_policy()? else {
            return Ok("[]".to_string());
        };
        let routes = policy.derivative_order_routes().map_err(to_pyvalue_err)?;
        serde_json::to_string(&routes).map_err(to_pyvalue_err)
    }

    /// Return fresh account observations and checks for configured routes as JSON.
    /// This does not submit orders, reserve funds or open the journal.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[str]", imports = ("typing",)))]
    fn derivative_order_capabilities<'py>(
        &self,
        py: Python<'py>,
        instrument_ids: Vec<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let policy = self
            .profiled_derivative_policy()?
            .ok_or_else(|| to_pyvalue_err("missing sandbox derivative profile"))?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let reports = policy
                .derivative_order_capabilities(&instrument_ids)
                .await
                .map_err(to_pyruntime_err)?;
            serde_json::to_string(&reports).map_err(to_pyvalue_err)
        })
    }

    /// Check a native sandbox initialization and target without reserving or sending an order.
    #[pyo3(signature = (order, position_id=None))]
    fn check_derivative_order(
        &self,
        order: &Bound<'_, OrderInitialized>,
        position_id: Option<PositionId>,
    ) -> PyResult<String> {
        let policy = self
            .profiled_derivative_policy()?
            .ok_or_else(|| to_pyvalue_err("missing sandbox derivative profile"))?;
        let route = policy
            .check_derivative_order(&*order.try_borrow()?, position_id)
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&route).map_err(to_pyvalue_err)
    }

    /// Enable standalone IOC limits for a profiled multi-contract sandbox account.
    fn with_derivative_ioc(&self) -> PyResult<Self> {
        if self.max_list_age_ns.is_some()
            || self.derivative_risk.is_none()
            || self.reconciliation.instruments.len() < 2
        {
            return Err(to_pyvalue_err(
                "sandbox IOC requires multiple contracts, a derivative profile and no list deadline",
            ));
        }
        let mut config = self.clone();

        if matches!(
            self.derivative_mode,
            DerivativeMode::CancelOnly | DerivativeMode::Day | DerivativeMode::DayAndIoc
        ) {
            return Err(to_pyvalue_err(
                "incompatible sandbox cancellation policy or DAY mode",
            ));
        }
        config.derivative_mode = DerivativeMode::Ioc;
        Ok(config)
    }

    /// Enable DAY purchases, amendments and cancellation across sandbox contracts.
    /// A native order list must contain independent buys of one contract.
    fn with_derivative_day(&self) -> PyResult<Self> {
        if self.derivative_risk.is_none()
            || self.reconciliation.instruments.len() < 2
            || !matches!(
                self.derivative_mode,
                DerivativeMode::Standard | DerivativeMode::Day
            )
        {
            return Err(to_pyvalue_err(
                "sandbox DAY requires multiple contracts, a derivative profile and no other mode",
            ));
        }
        let mut config = self.clone();
        config.derivative_mode = DerivativeMode::Day;
        Ok(config)
    }

    /// Enable DAY buys, single-contract lists, amendments, cancellations and standalone IOC limits.
    /// IOC execution requires no working orders.
    fn with_derivative_day_and_ioc(&self) -> PyResult<Self> {
        if self.derivative_risk.is_none()
            || self.reconciliation.instruments.len() < 2
            || !matches!(
                self.derivative_mode,
                DerivativeMode::Standard | DerivativeMode::DayAndIoc
            )
        {
            return Err(to_pyvalue_err(
                "sandbox DAY and IOC require multiple contracts, a derivative profile and no other mode",
            ));
        }
        let mut config = self.clone();
        config.derivative_mode = DerivativeMode::DayAndIoc;
        Ok(config)
    }

    /// Allow only cancellation of the profiled strategy's retained DAY orders.
    fn with_derivative_cancellation(&self) -> PyResult<Self> {
        self.derivative_risk
            .as_ref()
            .ok_or_else(|| to_pyvalue_err("missing sandbox derivative profile"))?;
        if self.max_list_age_ns.is_some()
            || self.reconciliation.instruments.len() < 2
            || matches!(
                self.derivative_mode,
                DerivativeMode::Ioc | DerivativeMode::Day | DerivativeMode::DayAndIoc
            )
        {
            return Err(to_pyvalue_err(
                "sandbox cancellation requires multiple contracts without IOC, DAY mode or list deadline",
            ));
        }
        let mut config = self.clone();
        config.derivative_mode = DerivativeMode::CancelOnly;
        Ok(config)
    }

    /// Estimate independent IOC limit orders from native initialization events in native units.
    /// Requires a stopped node. No broker order is submitted or reserved.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankDerivativeOrderPreview]]", imports = ("typing",)))]
    fn preview_derivative_ioc<'py>(
        &self,
        py: Python<'py>,
        orders: Vec<OrderInitialized>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.preview_native_derivatives(crate::orders::OrderInstruction::LimitIoc, py, orders)
    }

    /// Estimate independent DAY limits or one DAY purchase list from native initialization events.
    /// Requires a stopped node. No broker order is submitted or reserved.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankDerivativeOrderPreview]]", imports = ("typing",)))]
    fn preview_derivative_day<'py>(
        &self,
        py: Python<'py>,
        orders: Vec<OrderInitialized>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.preview_native_derivatives(crate::orders::OrderInstruction::LimitDay, py, orders)
    }

    /// Estimate distinct limits together using one sandbox wallet and the bound profile.
    /// Requires a stopped node. No orders are sent and no funds are reserved.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankDerivativeOrderPreview]]", imports = ("typing",)))]
    fn preview_derivative_orders<'py>(
        &self,
        py: Python<'py>,
        strategy_id: StrategyId,
        requests: Vec<(InstrumentId, OrderSide, i64, Price)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let risk = self
            .derivative_risk
            .clone()
            .ok_or_else(|| to_pyvalue_err("missing sandbox derivative profile"))?;
        let config = self
            .settlement_config()
            .with_derivative_risk(risk)
            .map_err(to_pyvalue_err)?;
        let requests = derivative_requests(&self.reconciliation, requests)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let previews = config
                .preview_derivative_orders(strategy_id, &requests)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(previews
                .into_iter()
                .map(|inner| PyTBankDerivativeOrderPreview { inner })
                .collect::<Vec<_>>())
        })
    }

    /// Estimate one limit with the bound profile, reconciled journal and sandbox reserves.
    /// Stop the node first. No order is sent and no funds are reserved.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankDerivativeOrderPreview]", imports = ("typing",)))]
    fn preview_derivative_order<'py>(
        &self,
        py: Python<'py>,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        side: OrderSide,
        lots: i64,
        price: Price,
    ) -> PyResult<Bound<'py, PyAny>> {
        let risk = self
            .derivative_risk
            .clone()
            .ok_or_else(|| to_pyvalue_err("missing sandbox derivative profile"))?;
        let config = self
            .settlement_config()
            .with_derivative_risk(risk)
            .map_err(to_pyvalue_err)?;
        let item = self
            .reconciliation
            .instruments
            .iter()
            .find(|row| row.manifest.mapping.instrument == instrument_id)
            .ok_or_else(|| to_pyvalue_err("instrument outside derivative inventory"))?;
        let request = ProductionOrderPreviewRequest {
            instrument_id,
            side,
            lots,
            price: price.as_decimal(),
            funding: item
                .manifest
                .family
                .derivative_funding()
                .map_err(to_pyvalue_err)?,
        };
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = config
                .preview_derivative_order(strategy_id, &request)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankDerivativeOrderPreview { inner })
        })
    }

    /// Dispatch deadline for an entire order list. None uses the observation age.
    #[getter]
    fn max_list_age_ns(&self) -> Option<u64> {
        self.max_list_age_ns
    }

    /// Whether ordinary orders also require an exchange session and broker permission.
    #[getter]
    fn require_exchange_session(&self) -> bool {
        self.require_exchange_session
    }

    /// Maximum age of a same-side book for passive repricing, in nanoseconds.
    #[getter]
    fn max_reprice_book_age_ns(&self) -> Option<u64> {
        self.max_reprice_book_age_ns
    }

    #[getter]
    fn max_short_lots(&self) -> Option<i64> {
        self.max_short_lots
    }

    /// Derive fixed-grid bar and quote mappings from the verified execution inventory.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts an owned sequence"
    )]
    #[pyo3(signature = (bars, *, max_book_age_ns=None))]
    fn market_data_config(
        &self,
        bars: Vec<BarType>,
        max_book_age_ns: Option<u64>,
    ) -> PyResult<TBankDataClientConfig> {
        if self.derivative_recovery {
            return Err(to_pyvalue_err("derivative recovery is read-only"));
        }
        self.reconciliation
            .market_data_config(Environment::Sandbox, &bars)
            .map_err(to_pyvalue_err)
            .and_then(|config| TBankDataClientConfig::from_execution(config, max_book_age_ns))
    }

    /// Derive market data using the execution history for the selected instruments.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts an owned sequence"
    )]
    #[pyo3(signature = (bars, *, max_book_age_ns=None, calendars=None, cache_directory=None, offline=false))]
    fn dated_market_data_config(
        &self,
        bars: Vec<BarType>,
        max_book_age_ns: Option<u64>,
        calendars: Option<Vec<PyRussianTradingCalendar>>,
        cache_directory: Option<PathBuf>,
        offline: bool,
    ) -> PyResult<TBankDataClientConfig> {
        if self.derivative_recovery {
            return Err(to_pyvalue_err("derivative recovery is read-only"));
        }
        let config = self
            .reconciliation
            .dated_market_data_config(Environment::Sandbox, &bars, &self.terms)
            .map_err(to_pyvalue_err)?;
        TBankDataClientConfig::from_dated_execution(
            config,
            max_book_age_ns,
            calendars,
            cache_directory,
            offline,
        )
    }

    /// Shares and funds in order scope, subject to risk checks.
    #[getter]
    fn equity_order_scope(&self) -> Vec<InstrumentId> {
        self.reconciliation.sandbox_equity_order_scope()
    }

    /// Native account ID for strategy routing and Portfolio queries.
    #[getter]
    fn account_id(&self) -> PyResult<AccountId> {
        Environment::Sandbox
            .account_id(&self.reconciliation.broker_account)
            .map_err(to_pyvalue_err)
    }

    #[new]
    #[expect(clippy::too_many_arguments)]
    #[pyo3(signature = (broker_account, token, journal_path, instruments, terms_json, timeout_secs=30, max_operation_pages=10, max_age_ns=30_000_000_000, *, max_short_lots=None, require_exchange_session=false, max_reprice_book_age_ns=None, max_list_age_ns=None))]
    fn new(
        broker_account: String,
        token: String,
        journal_path: PathBuf,
        instruments: Vec<PyTBankVerifiedInstrument>,
        terms_json: &str,
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
        max_short_lots: Option<i64>,
        require_exchange_session: bool,
        max_reprice_book_age_ns: Option<u64>,
        max_list_age_ns: Option<u64>,
    ) -> PyResult<Self> {
        let base = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account,
                token: token.into(),
                journal_path,
                timeout_secs,
                max_operation_pages,
                instruments: instruments
                    .into_iter()
                    .map(|instrument| instrument.inner)
                    .collect(),
            },
            terms: parse_terms(terms_json)?,
            max_age_ns,
        };
        Self::from_base(
            base,
            max_short_lots,
            require_exchange_session,
            max_reprice_book_age_ns,
            max_list_age_ns,
        )
    }

    /// Reverify a provider selection for sandbox execution without opening a journal.
    #[staticmethod]
    #[expect(clippy::too_many_arguments)]
    #[pyo3(signature = (broker_account, token, journal_path, provider, instrument_ids=None, timeout_secs=30, max_operation_pages=10, max_age_ns=30_000_000_000, *, max_short_lots=None, require_exchange_session=false, max_reprice_book_age_ns=None, max_list_age_ns=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankSandboxExecutionClientConfig]", imports = ("typing",)))]
    fn from_provider<'py>(
        py: Python<'py>,
        broker_account: String,
        token: String,
        journal_path: PathBuf,
        provider: Py<PyTBankInstrumentProvider>,
        instrument_ids: Option<Vec<InstrumentId>>,
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
        max_short_lots: Option<i64>,
        require_exchange_session: bool,
        max_reprice_book_age_ns: Option<u64>,
        max_list_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::from_providers(
            py,
            broker_account,
            token,
            journal_path,
            vec![(provider, instrument_ids)],
            timeout_secs,
            max_operation_pages,
            max_age_ns,
            max_short_lots,
            require_exchange_session,
            max_reprice_book_age_ns,
            max_list_age_ns,
        )
    }

    /// Reverify ordered (provider, instrument IDs or None) pairs as one sandbox inventory.
    #[staticmethod]
    #[expect(clippy::too_many_arguments)]
    #[pyo3(signature = (broker_account, token, journal_path, providers, timeout_secs=30, max_operation_pages=10, max_age_ns=30_000_000_000, *, max_short_lots=None, require_exchange_session=false, max_reprice_book_age_ns=None, max_list_age_ns=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankSandboxExecutionClientConfig]", imports = ("typing",)))]
    fn from_providers<'py>(
        py: Python<'py>,
        broker_account: String,
        token: String,
        journal_path: PathBuf,
        providers: Vec<PyCatalogSelection>,
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
        max_short_lots: Option<i64>,
        require_exchange_session: bool,
        max_reprice_book_age_ns: Option<u64>,
        max_list_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let selections = providers
                .iter()
                .map(|(provider, ids)| (&provider.get().universe, ids.as_deref()))
                .collect::<Vec<_>>();
            let base = TBankSandboxExecutionConfig::from_providers(
                broker_account,
                token.into(),
                journal_path,
                &selections,
                timeout_secs,
                max_operation_pages,
                max_age_ns,
            )
            .await
            .map_err(to_pyruntime_err)?;
            Self::from_base(
                base,
                max_short_lots,
                require_exchange_session,
                max_reprice_book_age_ns,
                max_list_age_ns,
            )
        })
    }

    /// Reconcile a retained sandbox derivative without a current listing. Trading is disabled.
    /// Pass the exact instrument object bytes covered by the original terms digest.
    #[staticmethod]
    #[expect(clippy::too_many_arguments)]
    #[pyo3(signature = (broker_account, token, journal_path, manifest_json, terms_json, instrument_bytes, timeout_secs=30, max_operation_pages=10, max_age_ns=30_000_000_000))]
    fn for_derivative_recovery(
        broker_account: String,
        token: String,
        journal_path: PathBuf,
        manifest_json: &str,
        terms_json: &str,
        #[gen_stub(override_type(type_repr = "bytes"))] instrument_bytes: &[u8],
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
    ) -> PyResult<Self> {
        let config = TBankSandboxDerivativeRecoveryConfig::new(
            TBankReconciliationConfig {
                broker_account,
                token: token.into(),
                journal_path,
                timeout_secs,
                max_operation_pages,
                instruments: Vec::new(),
            },
            &serde_json::from_str(manifest_json).map_err(to_pyvalue_err)?,
            parse_terms(terms_json)?,
            instrument_bytes,
            max_age_ns,
        )
        .map_err(to_pyvalue_err)?
        .0;
        Ok(Self::from_recovery(config))
    }

    /// Reconcile terminal sandbox orders from original (provider, instrument bytes) pairs.
    /// The configuration cannot submit orders, refresh market data or create a journal.
    #[staticmethod]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts an owned sequence"
    )]
    #[pyo3(signature = (broker_account, token, journal_path, archives, timeout_secs=30, max_operation_pages=10, max_age_ns=30_000_000_000))]
    fn from_derivative_archives(
        broker_account: String,
        token: String,
        journal_path: PathBuf,
        #[gen_stub(override_type(
            type_repr = "typing.Sequence[tuple[TBankInstrumentProvider, bytes]]"
        ))]
        archives: Vec<(Py<PyTBankInstrumentProvider>, Bound<'_, PyBytes>)>,
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
    ) -> PyResult<Self> {
        let selections = archives
            .iter()
            .map(|(provider, source)| (&provider.get().universe, source.as_bytes()))
            .collect::<Vec<_>>();
        let config = TBankSandboxDerivativeRecoveryConfig::from_archives(
            TBankReconciliationConfig {
                broker_account,
                token: token.into(),
                journal_path,
                timeout_secs,
                max_operation_pages,
                instruments: Vec::new(),
            },
            &selections,
            max_age_ns,
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self::from_recovery(config.0))
    }

    /// Add still-listed contracts from original providers to a read-only recovery configuration.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankSandboxExecutionClientConfig]", imports = ("typing",)))]
    fn with_current_derivatives<'py>(
        &self,
        py: Python<'py>,
        providers: Vec<PyCatalogSelection>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if !self.derivative_recovery {
            return Err(to_pyvalue_err("expected read-only derivative recovery"));
        }
        let recovery = TBankSandboxDerivativeRecoveryConfig(self.settlement_config());
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let selections = providers
                .iter()
                .map(|(provider, ids)| (&provider.get().universe, ids.as_deref()))
                .collect::<Vec<_>>();
            let config = recovery
                .with_current_derivatives(&selections)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(Self::from_recovery(config.0))
        })
    }

    #[getter]
    fn broker_account(&self) -> &str {
        &self.reconciliation.broker_account
    }

    #[getter]
    fn journal_path(&self) -> PathBuf {
        self.reconciliation.journal_path.clone()
    }

    #[getter]
    fn instruments(&self) -> Vec<PyTBankVerifiedInstrument> {
        self.reconciliation
            .instruments
            .iter()
            .cloned()
            .map(|inner| PyTBankVerifiedInstrument { inner })
            .collect()
    }

    #[getter]
    fn terms_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.terms).map_err(to_pyruntime_err)
    }

    #[getter]
    fn timeout_secs(&self) -> u64 {
        self.reconciliation.timeout_secs
    }

    #[getter]
    fn max_operation_pages(&self) -> usize {
        self.reconciliation.max_operation_pages
    }

    #[getter]
    fn max_age_ns(&self) -> u64 {
        self.max_age_ns
    }

    /// Verify archived sandbox fills without credentials or a current listing.
    #[staticmethod]
    fn replay_archived_fills(
        py: Python<'_>,
        broker_account: &str,
        journal_path: PathBuf,
        manifest_json: &str,
        terms_json: &str,
        #[gen_stub(override_type(type_repr = "bytes"))] instrument_bytes: &[u8],
        operations_json: &str,
    ) -> PyResult<Vec<FillReport>> {
        py.detach(move || {
            TBankSandboxExecutionConfig::replay_archived_fills(
                broker_account,
                &journal_path,
                &serde_json::from_str(manifest_json).map_err(to_pyvalue_err)?,
                parse_terms(terms_json)?,
                instrument_bytes,
                serde_json::from_str(operations_json).map_err(to_pyvalue_err)?,
            )
            .map_err(to_pyruntime_err)
        })
    }

    /// Verify terminal sandbox fills against a trusted JSON array of archived operation items.
    /// Requires an unlocked journal. No network request or journal write is made.
    fn replay_settled_fills(
        &self,
        py: Python<'_>,
        operations_json: &str,
    ) -> PyResult<Vec<FillReport>> {
        let config = self.settlement_config();
        py.detach(|| {
            let operations = serde_json::from_str(operations_json).map_err(to_pyvalue_err)?;
            config
                .replay_settled_fills(operations)
                .map_err(to_pyruntime_err)
        })
    }

    /// Refresh terminal sandbox fills from broker operations without modifying the journal.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.FillReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn refresh_settled_fills<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let config = self.settlement_config();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .refresh_settled_fills()
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Reconcile current sandbox contracts with the node stopped. Multiple contracts require a quiet account.
    /// After delisting, use `for_derivative_recovery` with the original terminal journal.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[nautilus_trader.model.AccountState, nautilus_trader.model.ExecutionMassStatus]]", imports = ("typing", "nautilus_trader.model")))]
    fn refresh_derivative_state<'py>(
        &self,
        py: Python<'py>,
        client_id: ClientId,
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.reconciliation.instruments.is_empty() {
            return Err(to_pyvalue_err(
                "expected a current derivative or for_derivative_recovery configuration",
            ));
        }
        let retained = self.derivative_recovery;
        let config = self.settlement_config();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            if retained {
                TBankSandboxDerivativeRecoveryConfig(config)
                    .refresh_derivative_state(client_id)
                    .await
            } else {
                config.refresh_derivative_state(client_id).await
            }
            .map_err(to_pyruntime_err)
        })
    }

    /// Refresh an established sandbox currency or metal journal with the node stopped.
    /// Returns account state, mass status and pre-journal execution facts. Records
    /// verified broker observations without submitting, replacing or canceling orders.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[nautilus_trader.model.AccountState, nautilus_trader.model.ExecutionMassStatus, list[nautilus_trader.model.ExecutionFillFact]]]", imports = ("typing", "nautilus_trader.model")))]
    fn refresh_delivery_state<'py>(
        &self,
        py: Python<'py>,
        client_id: ClientId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let config = self.settlement_config();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .refresh_delivery_state(client_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Reconcile sandbox shares and funds or a delivery account before local orders.
    /// Requires an existing, unlocked journal. Persists verified opening history.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.FillReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn reconcile_opening_fills<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let config = self.settlement_config();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .reconcile_opening_fills()
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Refresh one executed opening order against current broker evidence.
    /// Requires an unlocked journal and at least one order identifier.
    #[pyo3(signature = (venue_order_id=None, *, client_order_id=None, instrument_id=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[nautilus_trader.model.OrderStatusReport]", imports = ("typing", "nautilus_trader.model")))]
    fn opening_order_status_report<'py>(
        &self,
        py: Python<'py>,
        venue_order_id: Option<VenueOrderId>,
        client_order_id: Option<ClientOrderId>,
        instrument_id: Option<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let cmd = opening_order_query(venue_order_id, client_order_id, instrument_id);
        let config = self.reconciliation.clone();
        let max_age_ns = self.max_age_ns;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .opening_order_status_report(&cmd, max_age_ns)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Reconcile executed opening orders together. Inclusive bounds select the
    /// first durable account observation, independently of the current refresh.
    #[pyo3(signature=(instrument_id=None,start_ns=None,end_ns=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.OrderStatusReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn opening_order_status_reports<'py>(
        &self,
        py: Python<'py>,
        instrument_id: Option<InstrumentId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let cmd = order_status_query(instrument_id, start_ns, end_ns, false);
        let config = self.reconciliation.clone();
        let max_age_ns = self.max_age_ns;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .opening_order_status_reports(&cmd, max_age_ns)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Inspect opening history without broker I/O. Inclusive bounds select the
    /// first durable observation. Local submissions are excluded.
    #[pyo3(signature = (instrument_id=None, start_ns=None, end_ns=None))]
    fn retained_opening_order_coverage(
        &self,
        py: Python<'_>,
        instrument_id: Option<InstrumentId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
    ) -> PyResult<PyTBankOpeningOrderCoverage> {
        let config = &self.reconciliation;
        let cmd = order_status_query(instrument_id, start_ns, end_ns, false);
        py.detach(|| {
            OrderJournal::read_opening_order_coverage(
                &config.journal_path,
                &config.broker_account,
                None,
                &cmd,
                &config.instruments,
            )
            .map(|inner| PyTBankOpeningOrderCoverage { inner })
            .map_err(to_pyruntime_err)
        })
    }

    /// Read the last durable status of each local order and optionally verified opening orders.
    /// No broker refresh. Inclusive bounds filter first terminal observations only.
    #[pyo3(signature = (instrument_id=None, start_ns=None, end_ns=None, open_only=false, *, include_opening=false))]
    fn retained_order_status_reports(
        &self,
        py: Python<'_>,
        instrument_id: Option<InstrumentId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
        open_only: bool,
        include_opening: bool,
    ) -> PyResult<Vec<OrderStatusReport>> {
        read_retained_orders(
            py,
            &self.reconciliation,
            None,
            instrument_id,
            start_ns,
            end_ns,
            open_only,
            include_opening,
        )
    }

    /// Compare the sandbox wallet with posted operations and terminal order fees.
    /// Requires a stopped node and a retained opening history. Leaves conflicts intact.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankSandboxCashAudit]", imports = ("typing",)))]
    fn audit_cash_balance<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let config = self.settlement_config();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = config
                .audit_cash_balance()
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankSandboxCashAudit { inner })
        })
    }

    /// Recheck a sandbox fee correction twice, retaining the initial proof in the stopped journal.
    /// This does not clear quarantine, post commissions or authorize trading.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankSandboxFeeCorrection]", imports = ("typing",)))]
    fn refresh_fee_correction<'py>(
        &self,
        py: Python<'py>,
        client_id: ClientId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let config = self.settlement_config();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .refresh_fee_correction(client_id)
                .await
                .map(PyTBankSandboxFeeCorrection::from)
                .map_err(to_pyruntime_err)
        })
    }

    /// Compare a terminal sandbox share or fund execution with its posted commission.
    /// Omit the client order ID to audit the quarantined request. Stop the node first.
    /// The audit does not change the journal, resolve a conflict or post any fees.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankSandboxCommissionAudit]", imports = ("typing",)))]
    #[pyo3(signature = (client_order_id=None))]
    fn audit_order_commission<'py>(
        &self,
        py: Python<'py>,
        client_order_id: Option<ClientOrderId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let config = self.settlement_config();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = config
                .audit_order_commission(client_order_id)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankSandboxCommissionAudit { inner })
        })
    }

    /// Read confirmed journal executions, preserving unknown commissions.
    /// Include verified pre-journal trades only when explicitly requested.
    #[pyo3(signature = (instrument_id=None, venue_order_id=None, start_ns=None, end_ns=None, *, include_opening=false))]
    fn retained_execution_facts(
        &self,
        py: Python<'_>,
        instrument_id: Option<InstrumentId>,
        venue_order_id: Option<VenueOrderId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
        include_opening: bool,
    ) -> PyResult<Vec<ExecutionFillFact>> {
        let cmd = fill_query(instrument_id, venue_order_id, start_ns, end_ns);
        let config = &self.reconciliation;
        py.detach(|| {
            let book = TermsBook::new(self.terms.clone()).map_err(to_pyruntime_err)?;
            OrderJournal::read_sandbox_execution_facts(
                &config.journal_path,
                &config.broker_account,
                &cmd,
                &config.instruments,
                include_opening,
                &book,
            )
            .map_err(to_pyruntime_err)
        })
    }

    /// Read reconciled local fills from an offline journal with inclusive trade-time bounds.
    /// Missing execution evidence or unresolved commissions fail the query.
    /// Set `include_opening` to include verified cash executions predating the journal.
    #[pyo3(signature = (instrument_id=None, venue_order_id=None, start_ns=None, end_ns=None, *, include_opening=false))]
    fn retained_fill_reports(
        &self,
        py: Python<'_>,
        instrument_id: Option<InstrumentId>,
        venue_order_id: Option<VenueOrderId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
        include_opening: bool,
    ) -> PyResult<Vec<FillReport>> {
        read_retained_fills(
            py,
            &self.reconciliation,
            None,
            instrument_id,
            venue_order_id,
            start_ns,
            end_ns,
            include_opening,
        )
    }

    /// Creates a fresh, empty journal for this sandbox account without contacting the broker.
    fn create_journal(&self) -> PyResult<()> {
        if self.derivative_recovery {
            return Err(to_pyvalue_err(
                "derivative recovery requires the original journal",
            ));
        }
        let config = &self.reconciliation;
        OrderJournal::create(&config.journal_path, &config.broker_account)
            .map(drop)
            .map_err(to_pyruntime_err)
    }
}

/// Factory for native T-Bank sandbox execution in `LiveNode`.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankSandboxExecutionClientFactory",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
struct PyTBankSandboxExecutionClientFactory;

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankSandboxExecutionClientFactory {
    #[new]
    fn new() -> Self {
        Self
    }

    fn name(&self) -> &'static str {
        TBankSandboxExecutionFactory.name()
    }
}

#[derive(Clone, Copy, Debug)]
enum MixedCashLists {
    Disabled,
    Enabled,
    DistinctOnly,
}

/// Production execution configuration verified against the production reference service.
/// Without a profile the Rust factory only admits recovery and scoped cancellations.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankProductionExecutionClientConfig",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
struct PyTBankProductionExecutionClientConfig {
    max_list_age_ns: Option<u64>,
    max_reprice_book_age_ns: Option<u64>,
    execution: TBankProductionExecutionConfig,
    risk: Option<ProductionCashRisk>,
    contract_policy: Option<(
        ContractPolicy,
        crate::production_risk::ProductionDerivativeRisk,
    )>,
    exposure_limits: Option<CashExposureLimits>,
    max_working_orders: usize,
    max_working_orders_per_instrument: usize,
    allow_order_lists: bool,
    max_order_value_rub_nanos: Option<i128>,
    mixed_cash_lists: MixedCashLists,
    allow_immediate_limits: bool,
    allow_delivery_fok: bool,
    allow_delivery_ioc: bool,
}

#[cfg(test)]
pub(crate) fn check_cash_order_binding(
    execution: TBankProductionExecutionConfig,
    profile: ProductionCashRisk,
    init: &OrderInitialized,
    expected: &crate::execution_client::CashOrderCheck,
) {
    let value = expected.limit_value_rub_nanos;
    let config = PyTBankProductionExecutionClientConfig {
        execution,
        max_list_age_ns: None,
        max_reprice_book_age_ns: None,
        risk: Some(profile),
        contract_policy: None,
        exposure_limits: Some(CashExposureLimits {
            max_purchase_rub_nanos: value,
            max_gross_exposure_rub_nanos: value,
        }),
        max_working_orders: 1,
        max_working_orders_per_instrument: 1,
        allow_order_lists: false,
        max_order_value_rub_nanos: None,
        mixed_cash_lists: MixedCashLists::Disabled,
        allow_immediate_limits: true,
        allow_delivery_fok: false,
        allow_delivery_ioc: false,
    };
    Python::initialize();
    Python::attach(|py| {
        let config = Py::new(py, config).unwrap();
        let order = Py::new(py, init.clone()).unwrap();
        let encoded = config
            .bind(py)
            .call_method1("check_cash_order", (&order,))
            .unwrap()
            .extract::<String>()
            .unwrap();
        assert_eq!(encoded, serde_json::to_string(expected).unwrap());
        let lower = config
            .bind(py)
            .call_method1(
                "with_cash_order_value_limit",
                (expected.limit_value_rub_nanos - 1,),
            )
            .unwrap();
        assert!(lower.call_method1("check_cash_order", (&order,)).is_err());
        assert!(
            lower
                .call_method1(
                    "with_cash_order_value_limit",
                    (expected.limit_value_rub_nanos,)
                )
                .is_err()
        );
        assert!(
            config
                .bind(py)
                .call_method1("check_cash_order", (&order,))
                .is_ok()
        );
        let wrong = Py::new(py, PositionId::from("OTHER")).unwrap();
        assert!(
            config
                .bind(py)
                .call_method1("check_cash_order", (&order, wrong))
                .is_err()
        );
    });
}

#[cfg(test)]
fn production_observer(
    execution: TBankProductionExecutionConfig,
) -> PyTBankProductionExecutionClientConfig {
    PyTBankProductionExecutionClientConfig {
        execution,
        max_list_age_ns: None,
        max_reprice_book_age_ns: None,
        risk: None,
        contract_policy: None,
        exposure_limits: None,
        max_working_orders: 1,
        max_working_orders_per_instrument: 1,
        allow_order_lists: false,
        max_order_value_rub_nanos: None,
        mixed_cash_lists: MixedCashLists::Disabled,
        allow_immediate_limits: false,
        allow_delivery_fok: false,
        allow_delivery_ioc: false,
    }
}

#[cfg(test)]
pub(crate) fn check_trading_archive(
    execution: TBankProductionExecutionConfig,
    limits: &CashTradingLimits,
    expected: &crate::execution_client::CashOrderLimits,
) {
    use crate::production_risk::tests::{boundary_audit, opening_limits};
    let json = serde_json::to_string(limits).unwrap();
    let observer = production_observer(execution);
    Python::initialize();
    Python::attach(|py| {
        let audit = |offset| PyTBankCashHistoryAudit::from(boundary_audit(offset, true));
        let opening = PyTBankCashOpening::from(opening_limits().1);
        let (digest, bytes) = audit(0)
            .cash_risk_archive(py, &audit(-1), &opening, &json, 1, None)
            .unwrap();
        let later = audit(12);
        let bind = |config: &PyTBankProductionExecutionClientConfig, key: &str| {
            config.with_restored_cash_risk(py, &later, &opening, &json, bytes.as_bytes(), key)
        };
        assert!(bind(&observer, "wrong").is_err());
        let restored = bind(&observer, &digest).unwrap();
        assert!(bind(&restored, &digest).is_err());
        assert!(observer.cash_daily_equity(&later, 0).is_err());
        assert!(restored.cash_daily_equity(&later, -1).is_err());
        let equity = restored.cash_daily_equity(&later, 100).unwrap();
        let archived = |key: &str, fees| {
            later.archived_cash_equity(py, &opening, &json, bytes.as_bytes(), key, fees)
        };
        assert_eq!(archived(&digest, 100).unwrap().inner, equity.inner);
        assert!(archived(&digest, 99).unwrap().above_floor());
        assert!(archived(&digest, -1).is_err());
        assert!(archived("wrong", 0).is_err());
        assert_eq!(equity.inner.floor_rub_nanos, 801);
        assert!(!equity.inner.above_floor());
        assert!(
            restored
                .cash_daily_equity(&later, 99)
                .unwrap()
                .inner
                .above_floor()
        );
        assert_eq!(
            restored
                .cash_order_limits_json(expected.instrument_id)
                .unwrap()
                .unwrap(),
            serde_json::to_string(expected).unwrap(),
        );
        assert!(
            restored
                .with_cash_order_value_limit(limits.orders.max_order_value_rub_nanos + 1)
                .is_err()
        );
        assert!(
            observer
                .cash_order_limits_json(expected.instrument_id)
                .unwrap()
                .is_none()
        );
    });
}

#[cfg(test)]
pub(crate) fn check_cancellation_policy(
    execution: TBankProductionExecutionConfig,
    risk: &crate::production_risk::ProductionDerivativeRisk,
) {
    let observer = production_observer(execution);
    let profile = serde_json::to_string(risk).unwrap();
    let policy = observer.with_derivative_cancellation(&profile).unwrap();
    assert!(observer.contract_policy.is_none());
    assert_eq!(
        policy.contract_policy.as_ref(),
        Some(&(ContractPolicy::CancelOnly, risk.clone()))
    );
    assert!(policy.authorized_strategy_id().is_none());
    assert!(policy.with_derivative_cancellation(&profile).is_err());
    let mut foreign = risk.clone();
    foreign.profile.broker_account = "other".into();
    let invalid = serde_json::to_string(&foreign).unwrap();
    assert!(observer.with_derivative_cancellation(&invalid).is_err());
    assert!(observer.with_derivative_cancellation("{}").is_err());
    for count in [2, 128] {
        let group = observer
            .with_derivative_day_orders(&profile, count)
            .unwrap();
        assert_eq!(
            group.authorized_strategy_id(),
            Some(risk.profile.strategy_id)
        );
        assert!(group.with_derivative_cycles(&profile, 3).is_err());
        assert!(group.with_derivative_day_orders(&profile, 4).is_err());
        assert!(
            group
                .with_derivative_day_long_only(&profile, count)
                .is_err()
        );
        let exits = observer
            .with_derivative_day_long_only(&profile, count)
            .unwrap();
        assert_eq!(
            exits.authorized_strategy_id(),
            Some(risk.profile.strategy_id)
        );
        assert!(exits.with_derivative_day_orders(&profile, count).is_err());
    }

    for count in [0, 1, 129] {
        assert!(
            observer
                .with_derivative_day_long_only(&profile, count)
                .is_err()
        );
        assert!(
            observer
                .with_derivative_day_orders(&profile, count)
                .is_err()
        );
    }
    assert!(observer.with_derivative_day_orders(&invalid, 3).is_err());
    assert!(policy.with_derivative_day_orders(&profile, 3).is_err());
    let cycles = observer.with_derivative_cycles(&profile, 2).unwrap();
    assert_eq!(
        cycles.authorized_strategy_id(),
        Some(risk.profile.strategy_id)
    );
    assert!(observer.with_derivative_cycles(&profile, 0).is_err());
    assert!(observer.with_derivative_cycles(&profile, 1).is_err());
    assert!(observer.with_derivative_cycles(&invalid, 2).is_err());
    assert!(cycles.with_derivative_cycles(&profile, 3).is_err());
    assert!(cycles.with_derivative_long_only(&profile).is_err());
    assert!(policy.with_derivative_cycles(&profile, 2).is_err());
    let long = observer.with_derivative_long_only(&profile).unwrap();
    assert_eq!(
        long.authorized_strategy_id(),
        Some(risk.profile.strategy_id)
    );
    assert!(long.with_derivative_purchase(&profile).is_err());
    assert!(long.with_derivative_cancellation(&profile).is_err());
    assert!(policy.with_derivative_long_only(&profile).is_err());
    assert!(observer.with_derivative_long_only(&invalid).is_err());
    assert!(observer.with_derivative_long_only("{}").is_err());
    let paired = observer
        .with_derivative_trigger_long_only(&profile)
        .unwrap();
    assert_eq!(
        paired.authorized_strategy_id(),
        long.authorized_strategy_id()
    );
    assert!(paired.with_derivative_trigger_exit(&profile).is_err());
    assert!(long.with_derivative_trigger_long_only(&profile).is_err());
    assert!(
        observer
            .with_derivative_trigger_long_only(&invalid)
            .is_err()
    );
    let exit = observer.with_derivative_trigger_exit(&profile).unwrap();
    assert_eq!(exit.authorized_strategy_id(), long.authorized_strategy_id());
    assert!(exit.with_derivative_trigger_purchase(&profile).is_err());
    assert!(long.with_derivative_trigger_exit(&profile).is_err());
    assert!(observer.with_derivative_trigger_exit(&invalid).is_err());
    let trigger = observer.with_derivative_trigger_purchase(&profile).unwrap();
    assert!(trigger.with_derivative_purchase(&profile).is_err());
    assert!(observer.with_derivative_trigger_purchase(&invalid).is_err());
    let purchase = observer.with_derivative_purchase(&profile).unwrap();
    assert_eq!(
        trigger.authorized_strategy_id(),
        purchase.authorized_strategy_id()
    );
    assert!(purchase.with_derivative_trigger_purchase(&profile).is_err());
    assert_eq!(
        purchase.authorized_strategy_id(),
        Some(risk.profile.strategy_id)
    );
    assert!(purchase.with_derivative_cancellation(&profile).is_err());
    assert!(purchase.with_derivative_purchase(&profile).is_err());
    assert!(policy.with_derivative_purchase(&profile).is_err());
    assert!(observer.with_derivative_purchase(&invalid).is_err());
    assert!(observer.with_derivative_purchase("{}").is_err());
}

impl PyTBankProductionExecutionClientConfig {
    fn into_native(self) -> PyResult<Box<dyn ClientConfig>> {
        if let Some((policy, risk)) = self.contract_policy {
            return self
                .execution
                .with_contract_policy(policy, risk)
                .map_err(to_pyvalue_err);
        }
        let execution: Box<dyn ClientConfig> = match (self.risk, self.max_reprice_book_age_ns) {
            (Some(risk), None) if self.allow_delivery_fok || self.allow_delivery_ioc => self
                .execution
                .with_delivery_limits(
                    risk,
                    self.exposure_limits
                        .ok_or_else(|| to_pyvalue_err("missing delivery exposure limits"))?,
                    self.allow_delivery_fok,
                    self.allow_delivery_ioc,
                )
                .map_err(to_pyvalue_err)?,
            (Some(risk), window) if self.allow_immediate_limits || window.is_some() => self
                .execution
                .with_equity_order_policy(
                    risk,
                    self.exposure_limits
                        .ok_or_else(|| to_pyvalue_err("missing production exposure limits"))?,
                    self.max_working_orders,
                    self.max_working_orders_per_instrument,
                    self.allow_order_lists,
                    window,
                    self.allow_immediate_limits,
                )
                .map_err(to_pyvalue_err)?,
            (Some(risk), None) if self.allow_order_lists => self.execution.with_cash_order_lists(
                risk,
                self.exposure_limits
                    .ok_or_else(|| to_pyvalue_err("missing production list exposure limits"))?,
                self.max_working_orders,
                self.max_working_orders_per_instrument,
            ),
            (Some(risk), None) => self.execution.with_instrument_order_limits(
                risk,
                self.exposure_limits,
                self.max_working_orders,
                self.max_working_orders_per_instrument,
            ),
            (None, None) => Box::new(self.execution),
            (_, Some(_)) => {
                return Err(to_pyvalue_err("missing production cash profile"));
            }
        };
        let execution = if let Some(cap) = self.max_order_value_rub_nanos {
            crate::execution_client::with_cash_order_value_limit(execution.as_ref(), cap)
                .map_err(to_pyvalue_err)?
        } else {
            execution
        };
        let execution = match self.mixed_cash_lists {
            MixedCashLists::Disabled => execution,
            MixedCashLists::Enabled => {
                crate::execution_client::with_mixed_cash_lists(execution.as_ref())
                    .map_err(to_pyvalue_err)?
            }
            MixedCashLists::DistinctOnly => {
                crate::execution_client::with_distinct_cash_lists(execution.as_ref())
                    .map_err(to_pyvalue_err)?
            }
        };
        with_list_age(execution, self.max_list_age_ns)
    }

    fn with_contract_policy(
        &self,
        policy: ContractPolicy,
        risk_profile_json: &str,
    ) -> PyResult<Self> {
        if self.risk.is_some() || self.contract_policy.is_some() {
            return Err(to_pyvalue_err("production order policy already configured"));
        }
        let risk = serde_json::from_str::<crate::production_risk::ProductionDerivativeRisk>(
            risk_profile_json,
        )
        .map_err(|_| to_pyvalue_err("invalid production derivative profile"))?;
        self.execution
            .clone()
            .with_contract_policy(policy, risk.clone())
            .map_err(to_pyvalue_err)?;
        let mut config = self.clone();
        config.contract_policy = Some((policy, risk));
        Ok(config)
    }

    #[expect(clippy::too_many_arguments)]
    fn configure<'py>(
        py: Python<'py>,
        broker_account: String,
        token: String,
        journal_path: PathBuf,
        source: impl FnOnce() -> PyResult<TBankInstrumentUniverse>,
        order_scope: Vec<InstrumentId>,
        risk_profile_json: Option<&str>,
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
        exposure_limits_json: Option<&str>,
        max_working_orders: usize,
        max_working_orders_per_instrument: usize,
        allow_order_lists: bool,
        max_reprice_book_age_ns: Option<u64>,
        allow_immediate_limits: bool,
        allow_delivery_fok: bool,
        allow_delivery_ioc: bool,
        max_list_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(age) = max_list_age_ns {
            if !allow_order_lists {
                return Err(to_pyvalue_err(
                    "list deadline requires production list permission",
                ));
            }
            crate::execution_client::validate_list_age(age).map_err(to_pyvalue_err)?;
        }

        if order_scope.is_empty() {
            return Err(to_pyvalue_err("empty production order scope"));
        }
        let risk = risk_profile_json
            .map(serde_json::from_str::<ProductionCashRisk>)
            .transpose()
            .map_err(|_| to_pyvalue_err("invalid production cash profile"))?;
        let exposure_limits = parse_exposure_limits(exposure_limits_json)?;
        crate::production_risk::ProductionAdmissionRisk::validate_capacity(
            max_working_orders,
            max_working_orders_per_instrument,
            exposure_limits,
        )
        .map_err(to_pyvalue_err)?;
        crate::production_risk::ProductionAdmissionRisk::validate_lists(
            allow_order_lists,
            max_working_orders_per_instrument,
        )
        .map_err(to_pyvalue_err)?;
        if exposure_limits.is_some() && risk.is_none() {
            return Err(to_pyvalue_err(
                "exposure limits require a production cash profile",
            ));
        }

        if allow_immediate_limits && exposure_limits.is_none() {
            return Err(to_pyvalue_err(
                "immediate limits require production exposure limits",
            ));
        }

        if let Some(window) = max_reprice_book_age_ns {
            crate::production_risk::ProductionAdmissionRisk::validate_repricing(
                window,
                max_age_ns,
                exposure_limits,
            )
            .map_err(to_pyvalue_err)?;
        }
        let universe = source()?;
        let inventory = universe.production_inventory();

        if allow_delivery_fok || allow_delivery_ioc {
            if allow_immediate_limits
                || allow_order_lists
                || max_reprice_book_age_ns.is_some()
                || max_working_orders != 1
                || max_working_orders_per_instrument != 1
            {
                return Err(to_pyvalue_err(
                    "delivery limits require exclusive single-order routing",
                ));
            }
            crate::execution_client::validate_delivery_limit_scope(
                inventory,
                &broker_account,
                &order_scope,
                risk.as_ref().ok_or_else(|| {
                    to_pyvalue_err(if allow_delivery_ioc {
                        "missing delivery IOC profile"
                    } else {
                        "missing delivery FOK profile"
                    })
                })?,
                exposure_limits
                    .ok_or_else(|| to_pyvalue_err("missing delivery exposure limits"))?,
            )
            .map_err(to_pyvalue_err)?;
        } else {
            validate_production_scope(inventory, &broker_account, &order_scope, risk.as_ref())
                .map_err(to_pyvalue_err)?;
        }

        if allow_immediate_limits || max_reprice_book_age_ns.is_some() {
            crate::execution_client::validate_production_equity_scope(
                inventory,
                &order_scope,
                risk.as_ref()
                    .ok_or_else(|| to_pyvalue_err("missing production cash profile"))?,
            )
            .map_err(to_pyvalue_err)?;
        }

        let verification = TBankProductionExecutionConfig::prepare_from_provider(
            broker_account,
            token.into(),
            journal_path,
            universe,
            order_scope,
            timeout_secs,
            max_operation_pages,
            max_age_ns,
        )
        .map_err(to_pyvalue_err)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let execution = verification.await.map_err(to_pyruntime_err)?;
            Ok(Self {
                max_list_age_ns,
                max_reprice_book_age_ns,
                execution,
                risk,
                contract_policy: None,
                exposure_limits,
                max_working_orders,
                max_working_orders_per_instrument,
                allow_order_lists,
                max_order_value_rub_nanos: None,
                mixed_cash_lists: MixedCashLists::Disabled,
                allow_immediate_limits,
                allow_delivery_fok,
                allow_delivery_ioc,
            })
        })
    }

    fn preview_native_derivatives<'py>(
        &self,
        instruction: crate::orders::OrderInstruction,
        py: Python<'py>,
        orders: Vec<OrderInitialized>,
        risk_profile_json: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let risk = serde_json::from_str::<crate::production_risk::ProductionDerivativeRisk>(
            risk_profile_json,
        )
        .map_err(to_pyvalue_err)?;
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let previews = config
                .preview_native_derivatives(instruction, &orders, &risk)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(previews
                .into_iter()
                .map(|inner| PyTBankDerivativeOrderPreview { inner })
                .collect::<Vec<_>>())
        })
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankProductionExecutionClientConfig {
    /// Dispatch deadline for an entire order list. None uses the observation age.
    #[getter]
    fn max_list_age_ns(&self) -> Option<u64> {
        self.max_list_age_ns
    }

    /// Maximum age of the same-side book for passive share and fund replacements.
    #[getter]
    fn max_reprice_book_age_ns(&self) -> Option<u64> {
        self.max_reprice_book_age_ns
    }

    /// Whether this profile allows individual currency and metal IOC orders.
    #[getter]
    fn allow_delivery_ioc(&self) -> bool {
        self.allow_delivery_ioc
    }

    /// Whether this profile allows individual currency and metal FOK orders.
    #[getter]
    fn allow_delivery_fok(&self) -> bool {
        self.allow_delivery_fok
    }

    /// Whether this profile allows standalone IOC and FOK limits on shares and funds.
    #[getter]
    fn allow_immediate_limits(&self) -> bool {
        self.allow_immediate_limits
    }

    /// Whether this profile explicitly enables production share and fund lists.
    #[getter]
    fn allow_order_lists(&self) -> bool {
        self.allow_order_lists
    }

    /// Derive fixed-grid bar and quote mappings from the verified execution inventory.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts an owned sequence"
    )]
    #[pyo3(signature = (bars, *, max_book_age_ns=None))]
    fn market_data_config(
        &self,
        bars: Vec<BarType>,
        max_book_age_ns: Option<u64>,
    ) -> PyResult<TBankDataClientConfig> {
        self.execution
            .market_data_config(&bars)
            .map_err(to_pyvalue_err)
            .and_then(|config| TBankDataClientConfig::from_execution(config, max_book_age_ns))
    }

    /// Derive market data using the execution history for the selected instruments.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts an owned sequence"
    )]
    #[pyo3(signature = (bars, *, max_book_age_ns=None, calendars=None, cache_directory=None, offline=false))]
    fn dated_market_data_config(
        &self,
        bars: Vec<BarType>,
        max_book_age_ns: Option<u64>,
        calendars: Option<Vec<PyRussianTradingCalendar>>,
        cache_directory: Option<PathBuf>,
        offline: bool,
    ) -> PyResult<TBankDataClientConfig> {
        let config = self
            .execution
            .dated_market_data_config(&bars)
            .map_err(to_pyvalue_err)?;
        TBankDataClientConfig::from_dated_execution(
            config,
            max_book_age_ns,
            calendars,
            cache_directory,
            offline,
        )
    }

    /// Shares and funds in order scope, subject to risk checks.
    #[getter]
    fn equity_order_scope(&self) -> Vec<InstrumentId> {
        self.execution.equity_order_scope()
    }

    /// Bind an archived DAY policy to a fresh observer configuration.
    /// Requires the original day and order limits, a trusted digest and a fresh audit.
    fn with_restored_cash_risk(
        &self,
        py: Python<'_>,
        audit: &PyTBankCashHistoryAudit,
        opening: &PyTBankCashOpening,
        limits_json: &str,
        #[gen_stub(override_type(type_repr = "bytes"))] archive: &[u8],
        digest: &str,
    ) -> PyResult<Self> {
        if self.risk.is_some() || self.contract_policy.is_some() {
            return Err(to_pyvalue_err("production order policy already configured"));
        }
        let limits: CashTradingLimits = serde_json::from_str(limits_json)
            .map_err(|_| to_pyvalue_err("invalid production cash trading limits"))?;
        let profile = py
            .detach(|| {
                self.execution.restored_cash_profile(
                    &audit.inner,
                    &opening.inner,
                    &limits,
                    archive,
                    digest,
                )
            })
            .map_err(to_pyvalue_err)?;
        let orders = limits.orders;
        let mut config = self.clone();
        config.risk = Some(profile);
        config.exposure_limits = Some(orders.exposure);
        config.max_working_orders = orders.max_working_orders;
        config.max_working_orders_per_instrument = orders.max_working_orders_per_instrument;
        config.max_order_value_rub_nanos = Some(orders.max_order_value_rub_nanos);
        config.clone().into_native()?;
        Ok(config)
    }

    /// Inspect the installed daily equity floor after estimated outstanding and proposed fees.
    fn cash_daily_equity(
        &self,
        audit: &PyTBankCashHistoryAudit,
        fees_rub_nanos: i128,
    ) -> PyResult<PyTBankDailyCashEquity> {
        let config = self.clone().into_native()?;
        let inner = TBankProductionExecutionFactory::cash_daily_equity(
            config.as_ref(),
            &audit.inner,
            fees_rub_nanos,
        )
        .map_err(to_pyvalue_err)?;
        Ok(PyTBankDailyCashEquity { inner })
    }

    /// Bound submitted limit value per cash buy or sale, including accrued
    /// interest but excluding fees. Price improvement can increase sale proceeds.
    fn with_cash_order_value_limit(&self, max_order_value_rub_nanos: i128) -> PyResult<Self> {
        let base = self.clone().into_native()?;
        crate::execution_client::with_cash_order_value_limit(
            base.as_ref(),
            max_order_value_rub_nanos,
        )
        .map_err(to_pyvalue_err)?;
        let mut config = self.clone();
        config.max_order_value_rub_nanos = Some(max_order_value_rub_nanos);
        Ok(config)
    }

    /// Return a copy permitting distinct shares and funds in a production DAY list.
    /// Requires explicit list permission and two profiled instruments.
    fn with_mixed_cash_lists(&self) -> PyResult<Self> {
        if !self.allow_order_lists {
            return Err(to_pyvalue_err(
                "mixed lists require explicit production cash list permission",
            ));
        }
        let mut config = self.clone();
        if matches!(config.mixed_cash_lists, MixedCashLists::Disabled) {
            config.mixed_cash_lists = MixedCashLists::Enabled;
        }
        config.clone().into_native()?;
        Ok(config)
    }

    /// Enable mixed lists and cap all working orders at one per instrument.
    fn with_distinct_cash_lists(&self) -> PyResult<Self> {
        let mut config = self.with_mixed_cash_lists()?;
        config.mixed_cash_lists = MixedCashLists::DistinctOnly;
        Ok(config)
    }

    /// Return the configured production limit order policy without opening the journal.
    /// Account exposure, trading status and daily loss still require dispatch checks.
    fn cash_order_limits_json(&self, instrument_id: InstrumentId) -> PyResult<Option<String>> {
        if self.risk.is_none() {
            return Ok(None);
        }
        let config = self.clone().into_native()?;
        TBankProductionExecutionFactory::cash_order_limits(config.as_ref(), instrument_id)
            .map_err(to_pyvalue_err)?
            .map(|limits| serde_json::to_string(&limits).map_err(to_pyvalue_err))
            .transpose()
    }

    /// Check a standalone cash limit against the configured listing and operator policy.
    /// Return JSON with limits, lots and RUB nanounits including accrued interest before fees.
    /// Does not contact the broker, reserve funds or authorize execution.
    #[pyo3(signature = (order, position_id=None))]
    fn check_cash_order(
        &self,
        order: &Bound<'_, OrderInitialized>,
        position_id: Option<PositionId>,
    ) -> PyResult<String> {
        let config = self.clone().into_native()?;
        let checked = TBankProductionExecutionFactory::check_cash_order(
            config.as_ref(),
            &*order.try_borrow()?,
            position_id,
        )
        .map_err(to_pyvalue_err)?;
        serde_json::to_string(&checked).map_err(to_pyvalue_err)
    }

    /// Return configured limits for direct IOC entry and reduction, or None without both routes.
    fn long_ioc_limits_json(&self, instrument_id: InstrumentId) -> PyResult<Option<String>> {
        let Some((policy, risk)) = &self.contract_policy else {
            return Ok(None);
        };
        policy
            .long_ioc_limits(&self.execution, risk, instrument_id)
            .map_err(to_pyvalue_err)?
            .map(|limits| serde_json::to_string(&limits).map_err(to_pyvalue_err))
            .transpose()
    }

    /// Return configured limits for grouped DAY entry and IOC reduction, or None without both routes.
    fn long_day_limits_json(&self, instrument_id: InstrumentId) -> PyResult<Option<String>> {
        let Some((policy, risk)) = &self.contract_policy else {
            return Ok(None);
        };
        policy
            .long_day_limits(&self.execution, risk, instrument_id)
            .map_err(to_pyvalue_err)?
            .map(|limits| serde_json::to_string(&limits).map_err(to_pyvalue_err))
            .transpose()
    }

    /// Return configured production futures and option routes as a JSON array.
    /// Counts are journal-wide limits. This does not inspect remaining capacity.
    fn derivative_order_routes_json(&self) -> PyResult<String> {
        let Some((policy, risk)) = &self.contract_policy else {
            return Ok("[]".to_string());
        };
        let routes = policy
            .routes(&self.execution, risk)
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&routes).map_err(to_pyvalue_err)
    }

    /// Return fresh account observations and checks for configured routes as JSON.
    /// This does not submit orders, reserve funds or open the journal.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[str]", imports = ("typing",)))]
    fn derivative_order_capabilities<'py>(
        &self,
        py: Python<'py>,
        instrument_ids: Vec<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let (policy, risk) = self
            .contract_policy
            .clone()
            .ok_or_else(|| to_pyvalue_err("missing production derivative policy"))?;
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let reports = policy
                .capabilities(&config, &risk, &instrument_ids)
                .await
                .map_err(to_pyruntime_err)?;
            serde_json::to_string(&reports).map_err(to_pyvalue_err)
        })
    }

    /// Check a native order against strategy, day, target and size and return its route as JSON.
    /// Does not inspect the journal, quote a price, reserve funds or authorize execution.
    #[pyo3(signature = (order, position_id=None))]
    fn check_derivative_order(
        &self,
        order: &Bound<'_, OrderInitialized>,
        position_id: Option<PositionId>,
    ) -> PyResult<String> {
        let (policy, risk) = self
            .contract_policy
            .as_ref()
            .ok_or_else(|| to_pyvalue_err("missing production derivative policy"))?;
        let route = policy
            .check_route(&self.execution, risk, &*order.try_borrow()?, position_id)
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&route).map_err(to_pyvalue_err)
    }

    /// Strategy bound to the operator profile, if new production orders are enabled.
    #[getter]
    fn authorized_strategy_id(&self) -> Option<StrategyId> {
        match &self.contract_policy {
            Some((
                ContractPolicy::OpeningPurchase
                | ContractPolicy::TriggerPurchase
                | ContractPolicy::TriggerLongOnly
                | ContractPolicy::TriggerExit
                | ContractPolicy::LongOnly
                | ContractPolicy::Cycles(_)
                | ContractPolicy::DayGroup(_)
                | ContractPolicy::DayGroupLongOnly(_),
                risk,
            )) => Some(risk.profile.strategy_id),
            _ => self.risk.as_ref().map(|profile| profile.strategy_id),
        }
    }

    /// Native account ID for strategy routing and Portfolio queries.
    #[getter]
    fn account_id(&self) -> PyResult<AccountId> {
        Environment::Production
            .account_id(&self.execution.reconciliation.broker_account)
            .map_err(to_pyvalue_err)
    }

    /// Verify the complete reconciliation inventory and explicit order scope.
    /// The first scope ID is the permanent production journal anchor.
    #[staticmethod]
    #[expect(clippy::too_many_arguments)]
    #[pyo3(signature = (broker_account, token, journal_path, manifests, terms_json, order_scope, risk_profile_json=None, timeout_secs=30, max_operation_pages=10, max_age_ns=30_000_000_000, exposure_limits_json=None, max_working_orders=1, max_working_orders_per_instrument=1, *, allow_order_lists=false, max_reprice_book_age_ns=None, allow_immediate_limits=false, allow_delivery_fok=false, allow_delivery_ioc=false, max_list_age_ns=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankProductionExecutionClientConfig]", imports = ("typing",)))]
    fn verify<'py>(
        py: Python<'py>,
        broker_account: String,
        token: String,
        journal_path: PathBuf,
        manifests: Vec<String>,
        terms_json: &str,
        order_scope: Vec<InstrumentId>,
        risk_profile_json: Option<&str>,
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
        exposure_limits_json: Option<&str>,
        max_working_orders: usize,
        max_working_orders_per_instrument: usize,
        allow_order_lists: bool,
        max_reprice_book_age_ns: Option<u64>,
        allow_immediate_limits: bool,
        allow_delivery_fok: bool,
        allow_delivery_ioc: bool,
        max_list_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::configure(
            py,
            broker_account,
            token,
            journal_path,
            || {
                let terms = parse_terms(terms_json)?;
                let book = TermsBook::new(terms).map_err(to_pyvalue_err)?;
                TBankInstrumentUniverse::new(parse_manifests(manifests)?, book.into())
                    .map_err(to_pyvalue_err)
            },
            order_scope,
            risk_profile_json,
            timeout_secs,
            max_operation_pages,
            max_age_ns,
            exposure_limits_json,
            max_working_orders,
            max_working_orders_per_instrument,
            allow_order_lists,
            max_reprice_book_age_ns,
            allow_immediate_limits,
            allow_delivery_fok,
            allow_delivery_ioc,
            max_list_age_ns,
        )
    }

    /// Reverify all provider holdings in production with a separate explicit order scope.
    /// The first scope ID is the permanent production journal anchor.
    #[staticmethod]
    #[expect(clippy::too_many_arguments)]
    #[pyo3(signature = (broker_account, token, journal_path, provider, order_scope, risk_profile_json=None, timeout_secs=30, max_operation_pages=10, max_age_ns=30_000_000_000, exposure_limits_json=None, max_working_orders=1, max_working_orders_per_instrument=1, *, allow_order_lists=false, max_reprice_book_age_ns=None, allow_immediate_limits=false, allow_delivery_fok=false, allow_delivery_ioc=false, max_list_age_ns=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankProductionExecutionClientConfig]", imports = ("typing",)))]
    fn from_provider<'py>(
        py: Python<'py>,
        broker_account: String,
        token: String,
        journal_path: PathBuf,
        provider: PyTBankInstrumentProvider,
        order_scope: Vec<InstrumentId>,
        risk_profile_json: Option<&str>,
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
        exposure_limits_json: Option<&str>,
        max_working_orders: usize,
        max_working_orders_per_instrument: usize,
        allow_order_lists: bool,
        max_reprice_book_age_ns: Option<u64>,
        allow_immediate_limits: bool,
        allow_delivery_fok: bool,
        allow_delivery_ioc: bool,
        max_list_age_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::configure(
            py,
            broker_account,
            token,
            journal_path,
            || Ok(provider.universe),
            order_scope,
            risk_profile_json,
            timeout_secs,
            max_operation_pages,
            max_age_ns,
            exposure_limits_json,
            max_working_orders,
            max_working_orders_per_instrument,
            allow_order_lists,
            max_reprice_book_age_ns,
            allow_immediate_limits,
            allow_delivery_fok,
            allow_delivery_ioc,
            max_list_age_ns,
        )
    }

    /// Refresh one executed opening order against current broker evidence.
    /// Requires an unlocked journal and at least one order identifier.
    #[pyo3(signature = (venue_order_id=None, *, client_order_id=None, instrument_id=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[nautilus_trader.model.OrderStatusReport]", imports = ("typing", "nautilus_trader.model")))]
    fn opening_order_status_report<'py>(
        &self,
        py: Python<'py>,
        venue_order_id: Option<VenueOrderId>,
        client_order_id: Option<ClientOrderId>,
        instrument_id: Option<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let cmd = opening_order_query(venue_order_id, client_order_id, instrument_id);
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .opening_order_status_report(&cmd)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Reconcile executed opening orders together. Inclusive bounds select the
    /// first durable account observation, independently of the current refresh.
    #[pyo3(signature=(instrument_id=None,start_ns=None,end_ns=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.OrderStatusReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn opening_order_status_reports<'py>(
        &self,
        py: Python<'py>,
        instrument_id: Option<InstrumentId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let cmd = order_status_query(instrument_id, start_ns, end_ns, false);
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .opening_order_status_reports(&cmd)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Inspect opening history without broker I/O. Inclusive bounds select the
    /// first durable observation. Local submissions are excluded.
    #[pyo3(signature = (instrument_id=None, start_ns=None, end_ns=None))]
    fn retained_opening_order_coverage(
        &self,
        py: Python<'_>,
        instrument_id: Option<InstrumentId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
    ) -> PyResult<PyTBankOpeningOrderCoverage> {
        let config = &self.execution.reconciliation;
        let cmd = order_status_query(instrument_id, start_ns, end_ns, false);
        py.detach(|| {
            OrderJournal::read_opening_order_coverage(
                &config.journal_path,
                &config.broker_account,
                Some(self.execution.instrument),
                &cmd,
                &config.instruments,
            )
            .map(|inner| PyTBankOpeningOrderCoverage { inner })
            .map_err(to_pyruntime_err)
        })
    }

    /// Read the last durable status of each local order and optionally verified opening orders.
    /// No broker refresh. Inclusive bounds filter first terminal observations only.
    #[pyo3(signature = (instrument_id=None, start_ns=None, end_ns=None, open_only=false, *, include_opening=false))]
    fn retained_order_status_reports(
        &self,
        py: Python<'_>,
        instrument_id: Option<InstrumentId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
        open_only: bool,
        include_opening: bool,
    ) -> PyResult<Vec<OrderStatusReport>> {
        read_retained_orders(
            py,
            &self.execution.reconciliation,
            Some(self.execution.instrument),
            instrument_id,
            start_ns,
            end_ns,
            open_only,
            include_opening,
        )
    }

    /// Read confirmed journal executions, preserving unknown commissions.
    /// Include verified pre-journal trades only when explicitly requested.
    #[pyo3(signature = (instrument_id=None, venue_order_id=None, start_ns=None, end_ns=None, *, include_opening=false))]
    fn retained_execution_facts(
        &self,
        py: Python<'_>,
        instrument_id: Option<InstrumentId>,
        venue_order_id: Option<VenueOrderId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
        include_opening: bool,
    ) -> PyResult<Vec<ExecutionFillFact>> {
        let cmd = fill_query(instrument_id, venue_order_id, start_ns, end_ns);
        let config = &self.execution.reconciliation;
        py.detach(|| {
            OrderJournal::read_execution_facts(
                &config.journal_path,
                &config.broker_account,
                Some(self.execution.instrument),
                &cmd,
                &config.instruments,
                include_opening,
            )
            .map_err(to_pyruntime_err)
        })
    }

    /// Read reconciled local fills from an offline journal with inclusive trade-time bounds.
    /// Missing execution evidence or unresolved commissions fail the query.
    /// Set `include_opening` to include verified cash executions predating the journal.
    #[pyo3(signature = (instrument_id=None, venue_order_id=None, start_ns=None, end_ns=None, *, include_opening=false))]
    fn retained_fill_reports(
        &self,
        py: Python<'_>,
        instrument_id: Option<InstrumentId>,
        venue_order_id: Option<VenueOrderId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
        include_opening: bool,
    ) -> PyResult<Vec<FillReport>> {
        read_retained_fills(
            py,
            &self.execution.reconciliation,
            Some(self.execution.instrument),
            instrument_id,
            venue_order_id,
            start_ns,
            end_ns,
            include_opening,
        )
    }

    /// Check every retained cash fill against production operations and saved broker reports.
    /// Stop the node first. The journal remains read-only throughout the audit.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankBrokerReportCoverage]", imports = ("typing",)))]
    fn audit_retained_broker_reports<'py>(
        &self,
        py: Python<'py>,
        tasks: Vec<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let tasks = parse_broker_tasks(tasks)?;
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = config
                .audit_retained_broker_reports(&tasks)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(PyTBankBrokerReportCoverage { inner })
        })
    }

    /// Verify one executed order on a quiet derivatives account with the node stopped.
    /// For a later trade, supply its venue ID or the exact broker request ID as `client_order_id`.
    #[pyo3(signature = (venue_order_id=None, *, client_order_id=None, instrument_id=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[nautilus_trader.model.OrderStatusReport]", imports = ("typing", "nautilus_trader.model")))]
    fn derivative_order_status_report<'py>(
        &self,
        py: Python<'py>,
        venue_order_id: Option<VenueOrderId>,
        client_order_id: Option<ClientOrderId>,
        instrument_id: Option<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let cmd = opening_order_query(venue_order_id, client_order_id, instrument_id);
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .derivative_order_status_report(&cmd)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Reconcile terminal derivative orders and identify missing time in force or limit price.
    /// Requires a quiet production account and a stopped node.
    #[pyo3(signature = (instrument_id=None, start_ns=None, end_ns=None, *, include_opening=false))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[TBankOpeningOrderCoverage]", imports = ("typing",)))]
    fn derivative_order_coverage<'py>(
        &self,
        py: Python<'py>,
        instrument_id: Option<InstrumentId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
        include_opening: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let cmd = order_status_query(instrument_id, start_ns, end_ns, false);
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .derivative_order_coverage(&cmd, include_opening)
                .await
                .map(|inner| PyTBankOpeningOrderCoverage { inner })
                .map_err(to_pyruntime_err)
        })
    }

    /// Read executed derivative orders after the verified opening on a quiet production account.
    /// Include opening orders explicitly. New broker executions have no local client order ID.
    #[pyo3(signature = (instrument_id=None, start_ns=None, end_ns=None, *, include_opening=false))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.OrderStatusReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn derivative_order_status_reports<'py>(
        &self,
        py: Python<'py>,
        instrument_id: Option<InstrumentId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
        include_opening: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let cmd = order_status_query(instrument_id, start_ns, end_ns, false);
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .derivative_order_status_reports(&cmd, include_opening)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Reconcile current positions against the complete account history with the node stopped.
    #[pyo3(signature = (instrument_id=None))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.PositionStatusReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn derivative_position_status_reports<'py>(
        &self,
        py: Python<'py>,
        instrument_id: Option<InstrumentId>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let cmd = GeneratePositionStatusReports::new(
            UUID4::new(),
            get_atomic_clock_realtime().get_time_ns(),
            instrument_id,
            None,
            None,
            None,
            None,
            None,
        );
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .derivative_position_status_reports(&cmd)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Query verified fills after the journal opening on a quiet production derivatives account.
    /// Set `include_opening` to include earlier trades. New fills have no local client order ID.
    /// Requires a stopped node and leaves the journal unchanged.
    #[pyo3(signature = (instrument_id=None, venue_order_id=None, start_ns=None, end_ns=None, *, include_opening=false))]
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.FillReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn derivative_fill_reports<'py>(
        &self,
        py: Python<'py>,
        instrument_id: Option<InstrumentId>,
        venue_order_id: Option<VenueOrderId>,
        start_ns: Option<u64>,
        end_ns: Option<u64>,
        include_opening: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let cmd = fill_query(instrument_id, venue_order_id, start_ns, end_ns);
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .derivative_fill_reports(&cmd, include_opening)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Reconcile a local production contract or a group of DAY purchases on a quiet account with the node stopped.
    /// Retains verified trades and fees in the journal. Never submits an order.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.FillReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn recover_derivative_fills<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .recover_derivative_fills()
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Verify and retain securities or derivative executions for a production observer.
    /// Requires a quiet account, a single history scope and an unlocked observer journal.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.FillReport]]", imports = ("typing", "nautilus_trader.model")))]
    fn reconcile_opening_fills<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .reconcile_opening_fills()
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Permit cancellation of local futures and option DAY orders under their original limits.
    /// New orders and replacements remain disabled.
    fn with_derivative_cancellation(&self, risk_profile_json: &str) -> PyResult<Self> {
        self.with_contract_policy(ContractPolicy::CancelOnly, risk_profile_json)
    }

    /// Permit one opening DAY or IOC purchase and targeted reduce-only IOC sales.
    /// Only settled long positions owned by this strategy in the original journal
    /// can be reduced. Rebooting does not renew the opening permission.
    fn with_derivative_long_only(&self, risk_profile_json: &str) -> PyResult<Self> {
        self.with_contract_policy(ContractPolicy::LongOnly, risk_profile_json)
    }

    /// Permit 2 to 128 independent DAY purchases under one immutable risk profile.
    /// Start with the anchor. All prior orders must remain accepted and unfilled.
    /// Cancellation is allowed. Restarting does not renew the order count.
    fn with_derivative_day_orders(
        &self,
        risk_profile_json: &str,
        max_orders: u32,
    ) -> PyResult<Self> {
        self.with_contract_policy(ContractPolicy::DayGroup(max_orders), risk_profile_json)
    }

    /// Permit 2 to 128 DAY purchases followed by targeted reduce-only IOC limit sales.
    /// Further purchases require all earlier orders to be working and unfilled.
    /// Sales require full settlement and never restore purchase capacity.
    fn with_derivative_day_long_only(
        &self,
        risk_profile_json: &str,
        max_orders: u32,
    ) -> PyResult<Self> {
        self.with_contract_policy(
            ContractPolicy::DayGroupLongOnly(max_orders),
            risk_profile_json,
        )
    }

    /// Permit repeated DAY or IOC purchases only after confirmed flat settlement.
    /// The original journal counts every submitted purchase, including unfilled
    /// cancellations and rejections. Require at least two entries. Sales must
    /// reduce this strategy's settled long position using IOC.
    fn with_derivative_cycles(&self, risk_profile_json: &str, max_entries: u32) -> PyResult<Self> {
        self.with_contract_policy(ContractPolicy::Cycles(max_entries), risk_profile_json)
    }

    /// Permit one emulated DAY or IOC purchase followed by emulated reduce-only
    /// IOC limit sales of the settled position. Both sides require local triggers.
    fn with_derivative_trigger_long_only(&self, risk_profile_json: &str) -> PyResult<Self> {
        self.with_contract_policy(ContractPolicy::TriggerLongOnly, risk_profile_json)
    }

    /// Permit one direct DAY or IOC purchase and protective IOC limit sales
    /// released by `OrderEmulator` against the settled local long position.
    fn with_derivative_trigger_exit(&self, risk_profile_json: &str) -> PyResult<Self> {
        self.with_contract_policy(ContractPolicy::TriggerExit, risk_profile_json)
    }

    /// Permit one standalone DAY or IOC purchase of the anchor future or option
    /// released by `OrderEmulator`. Direct orders are disabled. The original journal
    /// allows recovery and DAY cancellation after submission.
    fn with_derivative_trigger_purchase(&self, risk_profile_json: &str) -> PyResult<Self> {
        self.with_contract_policy(ContractPolicy::TriggerPurchase, risk_profile_json)
    }

    /// Permit one opening DAY or IOC limit purchase of the anchor future or option.
    /// Requires a reconciled flat account and the original journal. After submission
    /// the configuration permits recovery and DAY cancellation only.
    fn with_derivative_purchase(&self, risk_profile_json: &str) -> PyResult<Self> {
        self.with_contract_policy(ContractPolicy::OpeningPurchase, risk_profile_json)
    }

    /// Estimate independent IOC limit orders from native initialization events in native units.
    /// Requires a stopped node. No broker order is submitted or reserved.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankDerivativeOrderPreview]]", imports = ("typing",)))]
    fn preview_derivative_ioc<'py>(
        &self,
        py: Python<'py>,
        orders: Vec<OrderInitialized>,
        risk_profile_json: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.preview_native_derivatives(
            crate::orders::OrderInstruction::LimitIoc,
            py,
            orders,
            risk_profile_json,
        )
    }

    /// Estimate independent DAY limits or one DAY purchase list from native initialization events.
    /// Requires a stopped node. No broker order is submitted or reserved.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankDerivativeOrderPreview]]", imports = ("typing",)))]
    fn preview_derivative_day<'py>(
        &self,
        py: Python<'py>,
        orders: Vec<OrderInitialized>,
        risk_profile_json: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.preview_native_derivatives(
            crate::orders::OrderInstruction::LimitDay,
            py,
            orders,
            risk_profile_json,
        )
    }

    /// Check a derivative batch against an explicit daily profile and the opening journal.
    /// The node must be stopped. No order is sent and the profile is not installed.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[TBankDerivativeOrderPreview]]", imports = ("typing",)))]
    fn preview_derivative_orders<'py>(
        &self,
        py: Python<'py>,
        strategy_id: StrategyId,
        requests: Vec<(InstrumentId, OrderSide, i64, Price)>,
        risk_profile_json: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let risk = serde_json::from_str::<crate::production_risk::ProductionDerivativeRisk>(
            risk_profile_json,
        )
        .map_err(to_pyvalue_err)?;
        let config = self.execution.clone();
        let requests = derivative_requests(&config.reconciliation, requests)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let previews = config
                .preview_derivative_orders(strategy_id, &requests, &risk)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(previews
                .into_iter()
                .map(|inner| PyTBankDerivativeOrderPreview { inner })
                .collect::<Vec<_>>())
        })
    }

    /// Reconcile a production derivative account with the node stopped.
    /// Returns account state and mass status. A local contract journal also recovers
    /// concurrent DAY purchases, partial executions and remaining reserves.
    /// Individual execution fees stay unknown until the order settles.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[tuple[nautilus_trader.model.AccountState, nautilus_trader.model.ExecutionMassStatus]]", imports = ("typing", "nautilus_trader.model")))]
    fn refresh_derivative_state<'py>(
        &self,
        py: Python<'py>,
        client_id: ClientId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let config = self.execution.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            config
                .refresh_derivative_state(client_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Create a new journal without opening an existing path or sending a broker command.
    fn create_journal(&self) -> PyResult<()> {
        self.execution.create_journal().map_err(to_pyruntime_err)
    }
}

/// Native production execution factory for `LiveNode`.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(
    name = "TBankProductionExecutionClientFactory",
    module = "nautilus_trader.adapters.russian",
    frozen,
    from_py_object
)]
struct PyTBankProductionExecutionClientFactory;

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankProductionExecutionClientFactory {
    #[new]
    fn new() -> Self {
        Self
    }

    fn name(&self) -> &'static str {
        TBankProductionExecutionFactory.name()
    }
}

fn parse_selections(
    selections: Vec<(String, InstrumentId)>,
) -> PyResult<Vec<(crate::provider::InstrumentFamily, InstrumentId)>> {
    selections
        .into_iter()
        .map(|(family, id)| {
            let family = serde_json::from_value(serde_json::Value::String(family))
                .map_err(to_pyvalue_err)?;
            Ok((family, id))
        })
        .collect()
}

fn parse_manifests(rows: Vec<String>) -> PyResult<Vec<InstrumentManifest>> {
    rows.into_iter()
        .map(|row| serde_json::from_str(&row).map_err(to_pyvalue_err))
        .collect()
}

fn parse_exposure_limits(
    exposure_limits_json: Option<&str>,
) -> PyResult<Option<CashExposureLimits>> {
    exposure_limits_json
        .map(serde_json::from_str::<CashExposureLimits>)
        .transpose()
        .map_err(|_| to_pyvalue_err("invalid production cash exposure limits"))
}

async fn discover_board(
    client: &TBankClient,
    board: crate::moex::IssBondBoard,
    ids: &[InstrumentId],
    terms: Vec<DatedTerms>,
    fx: Option<(String, u64)>,
) -> PyResult<(PyTBankInstrumentProvider, PyMoexBondBoard)> {
    let (universe, inner) = match fx {
        Some((account, age)) => {
            client
                .discover_bond_board_with_broker_fx(board, ids, &account, age)
                .await
        }
        None => client.discover_bond_board(board, ids, terms).await,
    }
    .map_err(to_pyruntime_err)?;
    Ok((
        PyTBankInstrumentProvider { universe },
        PyMoexBondBoard { inner },
    ))
}

fn parse_discovery_terms(
    bond_terms_json: Option<&str>,
    broker_fx_account: Option<&str>,
    max_fx_age_ns: Option<u64>,
) -> PyResult<Vec<DatedTerms>> {
    if broker_fx_account.is_some() != max_fx_age_ns.is_some()
        || (broker_fx_account.is_some() && bond_terms_json.is_some())
    {
        return Err(to_pyvalue_err(
            "supply broker_fx_account and max_fx_age_ns together, without bond_terms_json",
        ));
    }
    Ok(bond_terms_json
        .map(parse_terms)
        .transpose()?
        .unwrap_or_default())
}

fn parse_terms(terms_json: &str) -> PyResult<Vec<DatedTerms>> {
    serde_json::from_str(terms_json).map_err(to_pyvalue_err)
}

fn parse_catalog_method(method: &str) -> PyResult<InstrumentKind> {
    InstrumentKind::ALL
        .into_iter()
        .find(|kind| kind.method() == method)
        .ok_or_else(|| to_pyvalue_err("unknown T-Bank catalog method"))
}

fn parse_tbank_environment(environment: &str) -> PyResult<Environment> {
    match environment {
        "sandbox" => Ok(Environment::Sandbox),
        "production" => Ok(Environment::Production),
        _ => Err(to_pyvalue_err("expected sandbox or production")),
    }
}

fn with_list_age(base: Box<dyn ClientConfig>, age: Option<u64>) -> PyResult<Box<dyn ClientConfig>> {
    match age {
        Some(age) => {
            crate::execution_client::with_order_list_age(base, age).map_err(to_pyvalue_err)
        }
        None => Ok(base),
    }
}

/// Registers MOEX catalog types before the adapter module is imported.
///
/// # Errors
/// Returns an error if a custom data extractor cannot be registered.
pub fn register_custom_data() -> PyResult<()> {
    register_moex_settlements();
    ensure_rust_extractor_registered::<MoexContractSnapshot>().map_err(to_pyruntime_err)?;
    ensure_rust_extractor_registered::<MoexFuturesDescription>().map_err(to_pyruntime_err)?;
    ensure_rust_extractor_registered::<MoexOptionDescription>().map_err(to_pyruntime_err)?;
    ensure_rust_extractor_registered::<MoexIndicativeRate>().map_err(to_pyruntime_err)?;
    ensure_rust_extractor_registered::<MoexFuturesSettlement>().map_err(to_pyruntime_err)?;
    ensure_rust_extractor_registered::<MoexOptionSettlement>().map_err(to_pyruntime_err)?;

    for name in [
        MoexContractSnapshot::type_name_static(),
        MoexFuturesDescription::type_name_static(),
        MoexOptionDescription::type_name_static(),
        MoexIndicativeRate::type_name_static(),
        MoexFuturesSettlement::type_name_static(),
        MoexOptionSettlement::type_name_static(),
    ] {
        if let Some(extractor) = get_rust_extractor(name) {
            ensure_py_extractor_registered(name, extractor).map_err(to_pyruntime_err)?;
        }
    }

    Ok(())
}

/// Registers market history bindings and MOEX ISS and T-Bank factories for `LiveNode`.
///
/// # Errors
/// Returns an error if Python module or factory registration fails.
#[pymodule]
pub fn russian(m: &Bound<'_, PyModule>) -> PyResult<()> {
    register_custom_data()?;
    register_pyo3_constants!(
        "nautilus_trader.adapters.russian",
        m,
        TBANK,
        MOEX_ISS_CLIENT_ID = *MOEX_ISS_CLIENT_ID,
        TBANK_CLIENT_ID = *TBANK_CLIENT_ID,
        TBANK_VENUE = *TBANK_VENUE,
    );
    m.add_class::<PyRussianBarMapping>()?;
    m.add_class::<PyRussianTradingCalendar>()?;
    m.add_class::<PyRussianBarComparison>()?;
    m.add_class::<PyRussianBarCoverage>()?;
    m.add_class::<PyMoexCandleHistory>()?;
    m.add_class::<MoexDataClientConfig>()?;
    m.add_class::<PyMoexDataClientFactory>()?;
    m.add_class::<PyMoexSecurity>()?;
    m.add_class::<PyMoexHistoryClient>()?;
    m.add_class::<MoexContractSnapshot>()?;
    m.add_class::<MoexFuturesDescription>()?;
    m.add_class::<MoexOptionDescription>()?;
    m.add_class::<MoexIndicativeRate>()?;
    m.add_class::<MoexFuturesSettlement>()?;
    m.add_class::<MoexOptionSettlement>()?;
    m.add_class::<PyMoexFuturesHistory>()?;
    m.add_class::<PyMoexIndicativeHistory>()?;
    m.add_class::<PyMoexOptionHistory>()?;
    m.add_class::<PyMoexShareHistory>()?;
    m.add_class::<PyMoexShareBoard>()?;
    m.add_class::<PyMoexBondBoard>()?;
    m.add_class::<PyTBankCandleHistory>()?;
    m.add_class::<PyTBankTradeHistory>()?;
    m.add_class::<PyTBankDfa>()?;
    m.add_class::<PyTBankStructuredNote>()?;
    m.add_class::<PyTBankStructuredNotePrice>()?;
    m.add_class::<PyTBankTradingStatus>()?;
    m.add_class::<PyTBankDerivativeOrderPreview>()?;
    m.add_class::<PyTBankWithdrawal>()?;
    m.add_class::<PyTBankAccountMargin>()?;
    m.add_class::<PyTBankFuturesOrderMargin>()?;
    m.add_class::<PyTBankCashOrderPrice>()?;
    m.add_class::<PyTBankOptionOrderPremium>()?;
    m.add_class::<PyTBankOrderPreview>()?;
    m.add_class::<PyTBankAccountAccess>()?;
    m.add_class::<PyTBankHistoryClient>()?;
    m.add_class::<PyTBankInstrumentProvider>()?;
    m.add_class::<TBankDataClientConfig>()?;
    m.add_class::<PyTBankDataClientFactory>()?;
    m.add_class::<PyTBankOpeningOrderCoverage>()?;
    m.add_class::<PyTBankSandboxCashAudit>()?;
    m.add_class::<PyTBankSandboxFeeCorrection>()?;
    m.add_class::<PyTBankSandboxCommissionAudit>()?;
    m.add_class::<PyTBankBrokerReportCoverage>()?;
    m.add_class::<PyTBankCashHistoryAudit>()?;
    m.add_class::<PyTBankCashOpening>()?;
    m.add_class::<PyTBankDailyCashEquity>()?;
    m.add_class::<PyTBankCashTransferPosting>()?;
    m.add_class::<PyTBankBondCouponPosting>()?;
    m.add_class::<PyTBankBondPrincipalPosting>()?;
    m.add_class::<PyTBankDividendPosting>()?;
    m.add_class::<PyTBankOptionExpirationPosting>()?;
    m.add_class::<PyTBankVariationMarginPosting>()?;
    m.add_class::<PyTBankExecutionConflict>()?;
    m.add_class::<PyTBankOrderJournal>()?;
    m.add_class::<PyTBankOrderSubmission>()?;
    m.add_class::<PyTBankProductionExecutionClientConfig>()?;
    m.add_class::<PyTBankProductionExecutionClientFactory>()?;
    m.add_class::<TBankSandboxExecutionClientConfig>()?;
    m.add_class::<PyTBankSandboxExecutionClientFactory>()?;
    m.add_class::<PyTBankVerifiedInstrument>()?;
    m.add_class::<PyTBankSandboxAccount>()?;
    m.add_function(wrap_pyfunction!(verify_tbank_sandbox_instrument, m)?)?;

    let registry = get_global_pyo3_registry();
    registry
        .register_factory_extractor(MoexDataClientFactory.name().to_owned(), |py, factory| {
            factory.extract::<PyMoexDataClientFactory>(py)?;
            Ok(Box::new(MoexDataClientFactory))
        })
        .map_err(to_pyruntime_err)?;
    registry
        .register_config_extractor("MoexDataClientConfig".to_owned(), |py, config| {
            let mut config = config.extract::<MoexDataClientConfig>(py)?;
            let calendars = std::mem::take(&mut config.calendars);
            let futures = config.futures.take();
            let options = config.options.take();
            let base = config.into_config();
            let scoped: Box<dyn ClientConfig> = match futures {
                Some(futures) => Box::new(MoexContractDataConfig { base, futures }),
                None => base,
            };
            let scoped: Box<dyn ClientConfig> = match options {
                Some(options) => Box::new(MoexOptionDataConfig {
                    base: scoped,
                    options,
                }),
                None => scoped,
            };
            Ok(with_calendars(scoped, calendars))
        })
        .map_err(to_pyruntime_err)?;
    registry
        .register_factory_extractor(TBankDataClientFactory.name().to_owned(), |py, factory| {
            factory.extract::<PyTBankDataClientFactory>(py)?;
            Ok(Box::new(TBankDataClientFactory))
        })
        .map_err(to_pyruntime_err)?;
    registry
        .register_exec_factory_extractor(
            TBankProductionExecutionFactory.name().to_owned(),
            |py, factory| {
                factory.extract::<PyTBankProductionExecutionClientFactory>(py)?;
                Ok(Box::new(TBankProductionExecutionFactory))
            },
        )
        .map_err(to_pyruntime_err)?;
    registry
        .register_config_extractor(
            "TBankProductionExecutionClientConfig".to_owned(),
            |py, config| {
                let config = config.extract::<PyTBankProductionExecutionClientConfig>(py)?;
                config.into_native()
            },
        )
        .map_err(to_pyruntime_err)?;
    registry
        .register_exec_factory_extractor(
            TBankSandboxExecutionFactory.name().to_owned(),
            |py, factory| {
                factory.extract::<PyTBankSandboxExecutionClientFactory>(py)?;
                Ok(Box::new(TBankSandboxExecutionFactory))
            },
        )
        .map_err(to_pyruntime_err)?;
    registry
        .register_config_extractor("TBankDataClientConfig".to_owned(), |py, config| {
            let config = config.extract::<TBankDataClientConfig>(py)?;
            let base = TBankDataConfig {
                instruments: config.instruments,
                environment: config.environment,
                token: config.token,
                timeout_secs: config.timeout_secs,
            };

            let source: Box<dyn ClientConfig> = if let Some(terms) = config.dated {
                let dated = TBankDatedDataConfig { base, terms };

                if let Some(history) = config.history {
                    Box::new(TBankCachedDataConfig {
                        base: TBankCalendarDataConfig {
                            base: dated,
                            calendars: HashMap::new(),
                        },
                        history,
                    })
                } else {
                    Box::new(dated)
                }
            } else if let Some(history) = config.history {
                Box::new(TBankCachedMarketDataConfig {
                    base,
                    universe: config.provider.map(|provider| provider.universe),
                    history,
                })
            } else if let Some(provider) = config.provider {
                Box::new(TBankProviderDataConfig {
                    base,
                    universe: provider.universe,
                })
            } else {
                Box::new(base)
            };
            let base = with_calendars(source, config.calendars);
            let base: Box<dyn ClientConfig> = match config.max_book_age_ns {
                Some(max_book_age_ns) => Box::new(TBankBookDataConfig {
                    base,
                    max_book_age_ns,
                }),
                None => base,
            };

            let base: Box<dyn ClientConfig> = match config.initial_quote_max_age_ns {
                Some(max_age_ns) => Box::new(TBankInitialQuoteConfig { base, max_age_ns }),
                None => base,
            };
            Ok(Box::new(crate::data::TBankMonitoredDataConfig {
                base,
                diagnostics: config.book_diagnostics,
            }) as Box<dyn ClientConfig>)
        })
        .map_err(to_pyruntime_err)?;
    registry
        .register_config_extractor(
            "TBankSandboxExecutionClientConfig".to_owned(),
            |py, config| {
                let config = config.extract::<TBankSandboxExecutionClientConfig>(py)?;
                let base = TBankSandboxExecutionConfig {
                    reconciliation: config.reconciliation,
                    terms: config.terms,
                    max_age_ns: config.max_age_ns,
                };

                let execution: Box<dyn ClientConfig> = if config.derivative_recovery {
                    Box::new(TBankSandboxDerivativeRecoveryConfig(base))
                } else if let Some(risk) = config.derivative_risk {
                    let policy = base.with_derivative_risk(risk).map_err(to_pyvalue_err)?;
                    Box::new(sandbox_derivative_policy(config.derivative_mode, policy)?)
                } else if let Some(limit) = config.max_short_lots {
                    let policy = base
                        .with_futures_short_limit(limit)
                        .map_err(to_pyvalue_err)?;
                    let policy = if config.require_exchange_session {
                        policy.with_exchange_session()
                    } else {
                        policy
                    };
                    Box::new(policy)
                } else if let Some(window) = config.max_reprice_book_age_ns {
                    Box::new(
                        base.with_passive_repricing(window)
                            .map_err(to_pyvalue_err)?,
                    )
                } else if config.require_exchange_session {
                    Box::new(base.with_exchange_session())
                } else {
                    Box::new(base)
                };
                with_list_age(execution, config.max_list_age_ns)
            },
        )
        .map_err(to_pyruntime_err)?;
    Ok(())
}

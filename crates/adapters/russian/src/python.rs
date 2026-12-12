//! Standalone async Python bindings; all transport and conversion remain in Rust.

use std::path::PathBuf;

use jiff::Timestamp;
use nautilus_common::factories::{ClientConfig, DataClientFactory, ExecutionClientFactory};
use nautilus_core::{
    datetime::try_datetime_to_unix_nanos,
    python::{to_pyruntime_err, to_pyvalue_err},
    register_pyo3_constants,
    string::secret::SecretString,
};
use nautilus_model::{
    data::BarType,
    financial::{DatedTerms, TermsBook},
    identifiers::{ClientId, InstrumentId, Venue},
};
use nautilus_system::get_global_pyo3_registry;
use pyo3::{IntoPyObjectExt, prelude::*};
use rust_decimal::Decimal;

pub use self::{PyMoexSecurity as PySecurity, PyRussianBarMapping as PyBarMapping};
use crate::{
    BarMapping,
    data::{TBankDataClientFactory, TBankDataConfig},
    execution_client::{
        TBankReconciliationConfig, TBankSandboxExecutionConfig, TBankSandboxExecutionFactory,
    },
    market::MarketMapping,
    moex::{MoexIssClient, Security},
    order_journal::OrderJournal,
    provider::{InstrumentManifest, VerifiedInstrument},
    tbank::{Environment, TBankClient},
};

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

    /// Returns fully contained native bars; the caller supplies dated instrument terms.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.Bar]]", imports = ("typing", "nautilus_trader.model")))]
    fn bars<'py>(
        &self,
        py: Python<'py>,
        security: PyMoexSecurity,
        mapping: PyRussianBarMapping,
        start: Timestamp,
        end: Timestamp,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let records = client
                .bars(&security.inner, mapping.inner, start, end, max_pages)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| records.into_py_any(py))
        })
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
            let days = evidence
                .days()
                .map_err(to_pyruntime_err)?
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
static TBANK_CLIENT_ID: std::sync::LazyLock<ClientId> =
    std::sync::LazyLock::new(|| ClientId::from(TBANK));
static TBANK_VENUE: std::sync::LazyLock<Venue> = std::sync::LazyLock::new(|| Venue::from("MOEX"));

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
    instruments: Vec<(BarMapping, String)>,
    environment: Environment,
    token: SecretString,
    timeout_secs: u64,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl TBankDataClientConfig {
    #[new]
    #[pyo3(signature = (instruments, environment, token, timeout_secs=30))]
    fn new(
        instruments: Vec<(PyRussianBarMapping, String)>,
        environment: &str,
        token: String,
        timeout_secs: u64,
    ) -> PyResult<Self> {
        Ok(Self {
            instruments: instruments
                .into_iter()
                .map(|(mapping, uid)| (mapping.inner, uid))
                .collect(),
            environment: parse_tbank_environment(environment)?,
            token: token.into(),
            timeout_secs,
        })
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
    reconciliation: TBankReconciliationConfig,
    terms: Vec<DatedTerms>,
    max_age_ns: u64,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl TBankSandboxExecutionClientConfig {
    #[new]
    #[expect(clippy::too_many_arguments)]
    #[pyo3(signature = (broker_account, token, journal_path, instruments, terms_json, timeout_secs=30, max_operation_pages=10, max_age_ns=30_000_000_000))]
    fn new(
        broker_account: String,
        token: String,
        journal_path: PathBuf,
        instruments: Vec<PyTBankVerifiedInstrument>,
        terms_json: &str,
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
    ) -> PyResult<Self> {
        Ok(Self {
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

    /// Creates a fresh, empty journal for this sandbox account without contacting the broker.
    fn create_journal(&self) -> PyResult<()> {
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

fn parse_terms(terms_json: &str) -> PyResult<Vec<DatedTerms>> {
    serde_json::from_str(terms_json).map_err(to_pyvalue_err)
}

fn parse_tbank_environment(environment: &str) -> PyResult<Environment> {
    match environment {
        "sandbox" => Ok(Environment::Sandbox),
        "production" => Ok(Environment::Production),
        _ => Err(to_pyvalue_err("expected sandbox or production")),
    }
}

/// Registers market history bindings and T-Bank factories for `LiveNode`.
///
/// # Errors
/// Returns an error if Python module or factory registration fails.
#[pymodule]
pub fn russian(m: &Bound<'_, PyModule>) -> PyResult<()> {
    register_pyo3_constants!(
        "nautilus_trader.adapters.russian",
        m,
        TBANK,
        TBANK_CLIENT_ID = *TBANK_CLIENT_ID,
        TBANK_VENUE = *TBANK_VENUE,
    );
    m.add_class::<PyRussianBarMapping>()?;
    m.add_class::<PyMoexSecurity>()?;
    m.add_class::<PyMoexHistoryClient>()?;
    m.add_class::<PyTBankHistoryClient>()?;
    m.add_class::<TBankDataClientConfig>()?;
    m.add_class::<PyTBankDataClientFactory>()?;
    m.add_class::<TBankSandboxExecutionClientConfig>()?;
    m.add_class::<PyTBankSandboxExecutionClientFactory>()?;
    m.add_class::<PyTBankVerifiedInstrument>()?;
    m.add_class::<PyTBankSandboxAccount>()?;
    m.add_function(wrap_pyfunction!(verify_tbank_sandbox_instrument, m)?)?;

    let registry = get_global_pyo3_registry();
    registry
        .register_factory_extractor(TBankDataClientFactory.name().to_owned(), |py, factory| {
            factory.extract::<PyTBankDataClientFactory>(py)?;
            Ok(Box::new(TBankDataClientFactory))
        })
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
            Ok(Box::new(TBankDataConfig {
                instruments: config.instruments,
                environment: config.environment,
                token: config.token,
                timeout_secs: config.timeout_secs,
            }) as Box<dyn ClientConfig>)
        })
        .map_err(to_pyruntime_err)?;
    registry
        .register_config_extractor(
            "TBankSandboxExecutionClientConfig".to_owned(),
            |py, config| {
                let config = config.extract::<TBankSandboxExecutionClientConfig>(py)?;
                Ok(Box::new(TBankSandboxExecutionConfig {
                    reconciliation: config.reconciliation,
                    terms: config.terms,
                    max_age_ns: config.max_age_ns,
                }) as Box<dyn ClientConfig>)
            },
        )
        .map_err(to_pyruntime_err)?;
    Ok(())
}

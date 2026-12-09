//! Standalone async Python bindings; all transport and conversion remain in Rust.

use jiff::Timestamp;
use nautilus_core::{
    datetime::try_datetime_to_unix_nanos,
    python::{to_pyruntime_err, to_pyvalue_err},
    string::secret::SecretString,
};
use nautilus_model::data::BarType;
use pyo3::{IntoPyObjectExt, prelude::*};
use rust_decimal::Decimal;

use crate::{
    BarMapping,
    moex::{MoexIssClient, Security},
    tbank::{Environment, TBankClient},
};

/// Explicit native bar mapping; volume conversion is never inferred.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(name = "RussianBarMapping", module = "nautilus_trader.adapters.russian", frozen, from_py_object)]
pub struct PyBarMapping {
    inner: BarMapping,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyBarMapping {
    #[new]
    fn py_new(bar_type: BarType, price_precision: u8, size_precision: u8,
        volume_multiplier: &str) -> PyResult<Self> {
        let inner = BarMapping {
            bar_type,
            price_precision,
            size_precision,
            volume_multiplier: Decimal::from_str_exact(volume_multiplier).map_err(to_pyvalue_err)?,
        };
        inner.minutes().map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }
}

/// Explicit exchange engine, market, board and security identity.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(name = "MoexSecurity", module = "nautilus_trader.adapters.russian", frozen, from_py_object)]
pub struct PySecurity {
    inner: Security,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PySecurity {
    #[new]
    fn py_new(engine: String, market: String, board: String, secid: String) -> PyResult<Self> {
        let inner = Security { engine, market, board, secid };
        inner.validate().map_err(to_pyvalue_err)?;
        Ok(Self { inner })
    }
}

/// Read-only MOEX ISS client. Construction does not perform network I/O.
#[derive(Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(name = "MoexHistoryClient", module = "nautilus_trader.adapters.russian", frozen)]
pub struct PyMoexHistoryClient {
    inner: MoexIssClient,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexHistoryClient {
    #[new]
    #[pyo3(signature = (timeout_secs=30))]
    fn py_new(timeout_secs: u64) -> PyResult<Self> {
        Ok(Self { inner: MoexIssClient::new(timeout_secs).map_err(to_pyvalue_err)? })
    }

    /// Returns fully contained native bars; the caller supplies dated instrument terms.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.Bar]]", imports = ("typing", "nautilus_trader.model")))]
    fn bars<'py>(&self, py: Python<'py>, security: PySecurity, mapping: PyBarMapping,
        start: Timestamp, end: Timestamp, max_pages: usize) -> PyResult<Bound<'py, PyAny>> {
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let records = client.bars(&security.inner, mapping.inner, start, end, max_pages)
                .await.map_err(to_pyruntime_err)?;
            Python::attach(|py| records.into_py_any(py))
        })
    }
}

/// Read-only T-Bank history client with explicit sandbox or production endpoint.
#[derive(Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.russian")]
#[pyclass(name = "TBankHistoryClient", module = "nautilus_trader.adapters.russian", frozen)]
pub struct PyTBankHistoryClient {
    inner: TBankClient,
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyTBankHistoryClient {
    #[new]
    #[pyo3(signature = (environment, token, timeout_secs=30))]
    fn py_new(environment: &str, token: String, timeout_secs: u64) -> PyResult<Self> {
        let environment = match environment {
            "sandbox" => Environment::Sandbox,
            "production" => Environment::Production,
            _ => return Err(to_pyvalue_err("expected sandbox or production")),
        };
        Ok(Self { inner: TBankClient::new(environment, SecretString::from(token), timeout_secs)
            .map_err(to_pyvalue_err)? })
    }

    fn __repr__(&self) -> &'static str {
        "TBankHistoryClient"
    }

    /// Returns fully contained native bars, with a maximum 12-hour request window.
    #[gen_stub(override_return_type(type_repr = "typing.Awaitable[list[nautilus_trader.model.Bar]]", imports = ("typing", "nautilus_trader.model")))]
    fn bars<'py>(&self, py: Python<'py>, instrument_id: String, mapping: PyBarMapping,
        start: Timestamp, end: Timestamp) -> PyResult<Bound<'py, PyAny>> {
        try_datetime_to_unix_nanos(start).map_err(to_pyvalue_err)?;
        try_datetime_to_unix_nanos(end).map_err(to_pyvalue_err)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let records = client.bars(&instrument_id, mapping.inner, start, end)
                .await.map_err(to_pyruntime_err)?;
            Python::attach(|py| records.into_py_any(py))
        })
    }
}

/// Registers read-only standalone market history clients.
///
/// # Errors
/// Returns an error if Python module registration fails.
#[pymodule]
pub fn russian(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyBarMapping>()?;
    m.add_class::<PySecurity>()?;
    m.add_class::<PyMoexHistoryClient>()?;
    m.add_class::<PyTBankHistoryClient>()?;
    Ok(())
}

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

use nautilus_core::python::to_pyvalue_err;
use pyo3::prelude::*;

use crate::financial::calculate_published_terms;

/// Calculate exact nanounits from a published terms record and a read-only request.
/// Neither source authentication nor account/event authorization is implied.
#[pyo3_stub_gen::derive::gen_stub_pyfunction(module = "nautilus_trader.model")]
#[pyfunction]
pub fn moex_calculate_nanos(terms_json: &str, request_json: &str) -> PyResult<i128> {
    calculate_published_terms(terms_json, request_json).map_err(to_pyvalue_err)
}

use pyo3::exceptions::PyValueError;

use crate::{
    financial::{
        CashAuthority, DatedTerms, ExactMoney, FinancialEvent, FinancialProjection, FinancialScope,
        TermsBook, capture_financial_archive, restore_financial_archive,
    },
    types::Currency,
};

/// Offline research financial projection. This class has no trading or broker I/O.
/// Source records must be authenticated by its caller; it is not a live engine.
/// Money amounts returned to Python are exact signed integer nanounits.
#[derive(Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.model")]
#[pyclass(name = "MoexResearchProjection", module = "nautilus_trader.model")]
pub struct PyMoexResearchProjection {
    inner: FinancialProjection,
    terms: TermsBook,
}

fn parse<T: serde::de::DeserializeOwned>(value: &str) -> PyResult<T> {
    if value.len() > 128 * 1024 * 1024 {
        return Err(PyValueError::new_err("research input exceeds size limit"));
    }
    serde_json::from_str(value).map_err(to_pyvalue_err)
}

fn research_scope(value: &str) -> PyResult<FinancialScope> {
    let scope: FinancialScope = parse(value)?;
    if scope.environment != "research" {
        return Err(PyValueError::new_err(
            "this projection admits offline research only",
        ));
    }
    Ok(scope)
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyMoexResearchProjection {
    /// Constructs a research-only ledger from explicit opening cash and native terms.
    #[new]
    fn py_new(scope_json: &str, opening_cash_json: &str, terms_json: &str) -> PyResult<Self> {
        let scope = research_scope(scope_json)?;
        let opening: Vec<ExactMoney> = parse(opening_cash_json)?;
        let terms =
            TermsBook::new(parse::<Vec<DatedTerms>>(terms_json)?).map_err(to_pyvalue_err)?;
        let inner = FinancialProjection::new(scope, CashAuthority::Calculated, opening)
            .map_err(to_pyvalue_err)?;
        Ok(Self { inner, terms })
    }

    /// Applies one already authenticated research event and returns its JSON receipt.
    fn apply(&mut self, event_json: &str) -> PyResult<String> {
        let event: FinancialEvent = parse(event_json)?;
        let receipt = self
            .inner
            .apply(&self.terms, event)
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&receipt).map_err(to_pyvalue_err)
    }

    /// Atomically apply already authenticated research events and return their receipts.
    fn apply_batch(&mut self, events_json: &str) -> PyResult<String> {
        let events: Vec<FinancialEvent> = parse(events_json)?;
        let receipts = self
            .inner
            .apply_batch(&self.terms, events)
            .map_err(to_pyvalue_err)?;
        serde_json::to_string(&receipts).map_err(to_pyvalue_err)
    }

    /// Current accepted revision.
    #[getter]
    fn revision(&self) -> u64 {
        self.inner.revision()
    }

    /// Known currency balance, or None when no opening/observed amount exists.
    fn balance(&self, currency: &str) -> PyResult<Option<i128>> {
        let currency: Currency = currency.parse().map_err(to_pyvalue_err)?;
        Ok(self.inner.balance(currency))
    }

    /// Quantity, original basis, clean basis, accrued basis and clearing basis.
    fn position(&self, id: &str) -> Option<(String, i128, i128, i128, i128)> {
        self.inner.position(id).map(|p| {
            (
                p.quantity().to_string(),
                p.original_basis(),
                p.clean_basis(),
                p.accrued_basis(),
                p.clearing_basis(),
            )
        })
    }

    /// Realized earnings for a retained position and explicit currency.
    fn realized(&self, id: &str, currency: &str) -> PyResult<Option<i128>> {
        let currency: Currency = currency.parse().map_err(to_pyvalue_err)?;
        Ok(self.inner.position(id).map(|p| p.realized(currency)))
    }

    /// Canonical replay archive JSON, BLAKE3 digest, and accepted revision.
    /// Persist these independently and atomically in a durable owner.
    fn archive(&self) -> PyResult<(String, String, u64)> {
        let result = capture_financial_archive(&self.inner, &self.terms).map_err(to_pyvalue_err)?;
        let json = String::from_utf8(result.bytes).map_err(to_pyvalue_err)?;
        Ok((json, result.blake3, result.revision))
    }

    /// Restore using the independently trusted digest, scope and revision.
    #[staticmethod]
    fn restore(
        archive_json: &str,
        expected_digest: &str,
        scope_json: &str,
        expected_revision: u64,
    ) -> PyResult<Self> {
        let scope = research_scope(scope_json)?;
        let (inner, terms) = restore_financial_archive(
            archive_json.as_bytes(),
            expected_digest,
            &scope,
            CashAuthority::Calculated,
            expected_revision,
        )
        .map_err(to_pyvalue_err)?;
        Ok(Self { inner, terms })
    }
}

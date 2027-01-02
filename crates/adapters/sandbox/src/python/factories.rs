// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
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

//! Python bindings for sandbox factories.

use nautilus_common::python::PySandboxBondRoutes;
use nautilus_model::{financial::TermsBook, types::Money};
use pyo3::prelude::*;

use crate::factory::{ConfiguredSandboxExecutionClientFactory, SandboxExecutionClientFactory};

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl SandboxExecutionClientFactory {
    /// Factory for creating sandbox execution clients.
    #[new]
    fn py_new() -> Self {
        Self
    }

    /// Bind one virtual RUB netting account to explicit perpetual funding events.
    #[pyo3(name = "with_perpetual_funding")]
    fn py_with_perpetual_funding(&self) -> ConfiguredSandboxExecutionClientFactory {
        self.clone().with_perpetual_funding()
    }

    /// Configure an isolated simulated bond wallet for native strategy commands.
    #[pyo3(name = "with_bond_routes")]
    fn py_with_bond_routes(
        &self,
        routes: PySandboxBondRoutes,
    ) -> ConfiguredSandboxExecutionClientFactory {
        ConfiguredSandboxExecutionClientFactory::for_bonds(routes.0)
    }

    #[pyo3(name = "name")]
    fn py_name(&self) -> &'static str {
        "SANDBOX"
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl ConfiguredSandboxExecutionClientFactory {
    /// Post variation on a complete linear futures panel, or return None on replay.
    #[pyo3(name = "apply_futures_clearing_json")]
    fn py_apply_futures_clearing_json(
        &self,
        session_json: &str,
        terms_json: &str,
    ) -> PyResult<Option<std::collections::BTreeMap<String, Money>>> {
        use nautilus_core::python::to_pyvalue_err;
        let session = serde_json::from_str(session_json).map_err(to_pyvalue_err)?;
        let terms = TermsBook::new(serde_json::from_str(terms_json).map_err(to_pyvalue_err)?)
            .map_err(to_pyvalue_err)?;
        Ok(self
            .apply_futures_clearing(&session, &terms)
            .map_err(to_pyvalue_err)?
            .map(|rows| {
                rows.into_iter()
                    .map(|(key, value)| (key.to_string(), value))
                    .collect()
            }))
    }

    /// Apply a daily MOEX settlement and return the cash change, or None on replay.
    #[pyo3(name = "apply_perpetual_funding_json")]
    fn py_apply_perpetual_funding_json(&self, settlement_json: &str) -> PyResult<Option<Money>> {
        let row =
            serde_json::from_str(settlement_json).map_err(nautilus_core::python::to_pyvalue_err)?;
        self.apply_perpetual_funding(&row)
            .map_err(nautilus_core::python::to_pyvalue_err)
    }

    #[pyo3(name = "name")]
    fn py_name(&self) -> &'static str {
        "SANDBOX"
    }
}

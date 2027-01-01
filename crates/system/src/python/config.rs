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

use nautilus_core::{UUID4, python::to_pyvalue_err};
pub use nautilus_persistence::config::StreamingConfig;
use pyo3::{PyResult, pymethods};

use crate::event_store::EventStoreConfig;

/// Native journal for a live node or backtest with a stable instance ID.
///
/// Live nodes can recover crashed predecessors. Simulations start fresh by default.
/// A replay ID selects a sealed run for offline cache reconstruction without trading.
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.live")]
#[pyo3::pyclass(
    name = "EventStoreConfig",
    module = "nautilus_trader.live",
    frozen,
    from_py_object
)]
pub struct PyEventStoreConfig(pub EventStoreConfig);

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PyEventStoreConfig {
    #[new]
    #[pyo3(signature = (base_dir, *, replay_from_run_id=None))]
    fn py_new(base_dir: String, replay_from_run_id: Option<String>) -> PyResult<Self> {
        if base_dir.trim().is_empty() || base_dir.contains('\0') {
            return Err(to_pyvalue_err(
                "base_dir must be a non-empty directory path",
            ));
        }

        if let Some(id) = &replay_from_run_id
            && (id.trim().is_empty()
                || matches!(id.as_str(), "." | "..")
                || id.contains(['/', '\\', ':', '\0']))
        {
            return Err(to_pyvalue_err("replay_from_run_id must be a single run ID"));
        }

        Ok(Self(EventStoreConfig {
            base_dir: base_dir.into(),
            replay_from_run_id,
            ..EventStoreConfig::default()
        }))
    }

    #[getter]
    fn base_dir(&self) -> String {
        self.0.base_dir.to_string_lossy().into_owned()
    }

    #[getter]
    fn replay_from_run_id(&self) -> Option<String> {
        self.0.replay_from_run_id.clone()
    }
}

impl PyEventStoreConfig {
    /// Resolves the shared Python configuration before building either kernel.
    ///
    /// # Errors
    ///
    /// Returns an error if the journal identity is unstable or replay loading is disabled.
    pub fn resolve_load_state(
        store: Option<&Self>,
        instance_id: Option<UUID4>,
        load_state: Option<bool>,
        default: bool,
    ) -> PyResult<bool> {
        let Some(store) = store else {
            return Ok(load_state.unwrap_or(default));
        };

        if instance_id.is_none() {
            return Err(to_pyvalue_err("event_store requires a stable instance_id"));
        }
        let load_state = load_state.unwrap_or(true);

        if !load_state && store.0.replay_from_run_id.is_some() {
            return Err(to_pyvalue_err(
                "event-store replay requires load_state=True",
            ));
        }
        Ok(load_state)
    }
}

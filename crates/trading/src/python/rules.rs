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

//! Python access to the same validated entry and exit rules.

use nautilus_core::python::to_pyvalue_err;
use nautilus_model::types::Price;
use pyo3::prelude::*;

use crate::rules::IndicatorRules;

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl IndicatorRules {
    /// Immutable, validated bar predicates. These return signals and never place orders.
    #[new]
    fn py_new(json: &str) -> PyResult<Self> {
        Self::from_json(json).map_err(to_pyvalue_err)
    }

    /// Return independent entry and exit decisions using initialized indicators.
    /// Both channel boundaries must precede the current bar.
    ///
    /// # Errors
    /// Returns an error if an input is invalid or the channel is inverted.
    #[pyo3(name = "evaluate")]
    fn py_evaluate(
        &self,
        close: Price,
        fast: f64,
        slow: f64,
        rsi: f64,
        prior_upper: f64,
        prior_lower: f64,
    ) -> PyResult<(bool, bool)> {
        self.evaluate(close, fast, slow, rsi, prior_upper, prior_lower)
            .map_err(to_pyvalue_err)
    }
}

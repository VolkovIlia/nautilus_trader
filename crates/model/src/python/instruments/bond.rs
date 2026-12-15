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

//! Python access to dated bond definitions and order requirements.

use nautilus_core::python::{
    serialization::{from_dict_pyo3, to_dict_pyo3},
    to_pyvalue_err,
};
use pyo3::{prelude::*, types::PyDict};
use rust_decimal::Decimal;

use crate::{
    enums::OrderSide,
    financial::{ExactMoney, TermsBook},
    instruments::{Bond, Instrument},
    types::{Price, Quantity},
};

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl Bond {
    #[getter]
    #[pyo3(name = "activation_ns")]
    fn py_activation_ns(&self) -> Option<u64> {
        self.activation_ns().map(|ns| ns.as_u64())
    }

    #[getter]
    #[pyo3(name = "expiration_ns")]
    fn py_expiration_ns(&self) -> Option<u64> {
        self.expiration_ns().map(|ns| ns.as_u64())
    }

    #[getter]
    #[pyo3(name = "info")]
    fn py_info(&self, py: Python<'_>) -> Py<PyDict> {
        PyDict::new(py).unbind()
    }

    /// Restore a bond only after checking its original economic publication.
    #[staticmethod]
    #[pyo3(name = "from_dict")]
    fn py_from_dict(
        py: Python<'_>,
        values: &Bound<'_, PyDict>,
        terms_json: &str,
    ) -> PyResult<Self> {
        let fields = values.copy()?;
        let kind = fields
            .get_item("type")?
            .ok_or_else(|| to_pyvalue_err("missing instrument type"))?;
        if kind.extract::<String>()? != "Bond" {
            return Err(to_pyvalue_err("expected a Bond definition"));
        }
        fields.del_item("type")?;
        let bond: Self = from_dict_pyo3(py, fields.unbind())?;
        let terms = TermsBook::new(serde_json::from_str(terms_json).map_err(to_pyvalue_err)?)
            .map_err(to_pyvalue_err)?;
        bond.validate_definition(&terms).map_err(to_pyvalue_err)?;
        Ok(bond)
    }

    #[pyo3(name = "to_dict")]
    fn py_to_dict(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let fields = to_dict_pyo3(py, self)?;
        fields.bind(py).set_item("type", "Bond")?;
        Ok(fields)
    }

    /// Round a decimal clean percentage to native price precision.
    #[pyo3(name = "make_price_from_decimal")]
    fn py_make_price_from_decimal(&self, value: Decimal) -> PyResult<Price> {
        self.try_make_price_from_decimal(value)
            .map_err(to_pyvalue_err)
    }

    /// Convert a decimal quantity in individual bonds to native units.
    #[pyo3(name = "make_qty_from_decimal", signature = (value, round_down=false))]
    fn py_make_qty_from_decimal(&self, value: Decimal, round_down: bool) -> PyResult<Quantity> {
        self.try_make_qty_from_decimal(value, Some(round_down))
            .map_err(to_pyvalue_err)
    }

    /// Find a price on the native clean-percent grid using decimal arithmetic.
    #[pyo3(name = "next_price_from_decimal", signature = (side, value, num_ticks=0))]
    fn py_next_price_from_decimal(
        &self,
        side: OrderSide,
        value: Decimal,
        num_ticks: i32,
    ) -> Option<Price> {
        self.next_price_from_decimal(side, value, num_ticks)
    }

    /// Return required settlement currency nanounits and settled individual bonds.
    /// The fee bound is in settlement currency nanounits. This calculation reserves nothing.
    #[pyo3(name = "order_requirements")]
    fn py_order_requirements(
        &self,
        terms_json: &str,
        quote_json: &str,
        side: OrderSide,
        quantity: Decimal,
        fee_bound_nanos: i128,
    ) -> PyResult<(i128, Decimal)> {
        let book = TermsBook::new(serde_json::from_str(terms_json).map_err(to_pyvalue_err)?)
            .map_err(to_pyvalue_err)?;
        let quote = serde_json::from_str(quote_json).map_err(to_pyvalue_err)?;
        let fee = ExactMoney {
            currency: self.settlement_currency(),
            amount_nanos: fee_bound_nanos,
        };
        let requirements = self
            .order_economics(&book, &quote, side, quantity, fee)
            .map_err(to_pyvalue_err)?;
        Ok((
            requirements.cash_required.amount_nanos,
            requirements.title_required,
        ))
    }
}

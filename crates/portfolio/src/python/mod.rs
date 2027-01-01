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

//! Python bindings from [PyO3](https://pyo3.rs).

use std::{cell::RefCell, rc::Rc};

use indexmap::{IndexMap, IndexSet};
use nautilus_analysis::{
    python::statistic::statistic_from_pyobject, snapshot::PortfolioStatistics,
};
use nautilus_common::python::{PySandboxBondRoutes, config_error_to_pyvalue_err};
use nautilus_core::python::{to_pyruntime_err, to_pyvalue_err};
use nautilus_model::{
    accounts::AccountAny,
    data::InstrumentClose,
    enums::{OrderSide, PriceType},
    events::PortfolioSnapshot,
    financial::TermsBook,
    identifiers::{AccountId, InstrumentId, PositionId, StrategyId, Venue},
    instruments::Bond,
    python::account::account_any_to_pyobject,
    types::{Currency, Money, Price, Quantity},
};
use pyo3::{prelude::*, types::PyDict};
use rust_decimal::Decimal;

use crate::{
    bond::{BondAccountSnapshot, BondExposure, BondMark, BondOrderRequirements},
    config::PortfolioConfig,
    mixed::MixedBondValues,
    portfolio::{Portfolio, resolve_account},
};

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pymethods]
impl PortfolioConfig {
    /// Configuration for `Portfolio` instances.
    #[new]
    #[pyo3(signature = (use_mark_prices=None, use_mark_xrates=None, bar_updates=None, convert_to_account_base_currency=None, equity_curve=None, min_account_state_logging_interval_ms=None, debug=None, snapshot_interval_ms=None, *, max_valuation_xrate_age_ns=None))]
    #[expect(clippy::too_many_arguments)]
    fn py_new(
        use_mark_prices: Option<bool>,
        use_mark_xrates: Option<bool>,
        bar_updates: Option<bool>,
        convert_to_account_base_currency: Option<bool>,
        equity_curve: Option<bool>,
        min_account_state_logging_interval_ms: Option<u64>,
        debug: Option<bool>,
        snapshot_interval_ms: Option<u64>,
        max_valuation_xrate_age_ns: Option<u64>,
    ) -> PyResult<Self> {
        let default = Self::default();
        let config = Self {
            use_mark_prices: use_mark_prices.unwrap_or(default.use_mark_prices),
            use_mark_xrates: use_mark_xrates.unwrap_or(default.use_mark_xrates),
            bar_updates: bar_updates.unwrap_or(default.bar_updates),
            convert_to_account_base_currency: convert_to_account_base_currency
                .unwrap_or(default.convert_to_account_base_currency),
            equity_curve: equity_curve.unwrap_or(default.equity_curve),
            min_account_state_logging_interval_ms,
            snapshot_interval_ms,
            max_valuation_xrate_age_ns: max_valuation_xrate_age_ns
                .map(|age| {
                    std::num::NonZeroU64::new(age).ok_or_else(|| {
                        to_pyvalue_err("max_valuation_xrate_age_ns must be positive")
                    })
                })
                .transpose()?,
            debug: debug.unwrap_or(default.debug),
        };
        config.validate().map_err(config_error_to_pyvalue_err)?;
        Ok(config)
    }

    fn __repr__(&self) -> String {
        format!("{self:?}")
    }

    fn __str__(&self) -> String {
        format!("{self:?}")
    }

    #[getter]
    fn use_mark_prices(&self) -> bool {
        self.use_mark_prices
    }

    #[getter]
    fn use_mark_xrates(&self) -> bool {
        self.use_mark_xrates
    }

    #[getter]
    fn max_valuation_xrate_age_ns(&self) -> Option<u64> {
        self.max_valuation_xrate_age_ns
            .map(std::num::NonZeroU64::get)
    }

    #[getter]
    fn bar_updates(&self) -> bool {
        self.bar_updates
    }

    #[getter]
    fn convert_to_account_base_currency(&self) -> bool {
        self.convert_to_account_base_currency
    }

    #[getter]
    fn equity_curve(&self) -> bool {
        self.equity_curve
    }

    #[getter]
    fn min_account_state_logging_interval_ms(&self) -> Option<u64> {
        self.min_account_state_logging_interval_ms
    }

    #[getter]
    fn snapshot_interval_ms(&self) -> Option<u64> {
        self.snapshot_interval_ms
    }

    #[getter]
    fn debug(&self) -> bool {
        self.debug
    }
}

/// Detached wallet valuation. Monetary amounts are signed currency nanounits.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.portfolio")]
#[pyclass(
    name = "BondAccountSnapshot",
    module = "nautilus_trader.portfolio",
    frozen,
    get_all
)]
#[derive(Debug)]
struct PyBondAccountSnapshot {
    account: AccountId,
    currency: Currency,
    revision: u64,
    at_ns: u64,
    cash_nanos: i128,
    order_reserve_nanos: i128,
    settlement_reserve_nanos: i128,
    available_cash_nanos: i128,
    coupon_receivable_nanos: i128,
    coupon_realized_nanos: i128,
    coupon_unrealized_nanos: i128,
    equity_nanos: i128,
    realized_nanos: i128,
    unrealized_nanos: i128,
    exposures: Vec<BondExposure>,
    bond_values: MixedBondValues,
}

impl From<BondAccountSnapshot> for PyBondAccountSnapshot {
    fn from(value: BondAccountSnapshot) -> Self {
        Self {
            account: value.account,
            currency: value.currency,
            revision: value.revision,
            at_ns: value.at.as_u64(),
            cash_nanos: value.cash_nanos,
            order_reserve_nanos: value.order_reserve_nanos,
            settlement_reserve_nanos: value.settlement_reserve_nanos,
            available_cash_nanos: value.available_cash_nanos,
            coupon_receivable_nanos: value.coupon_receivable_nanos,
            coupon_realized_nanos: value.coupon_realized_nanos,
            coupon_unrealized_nanos: value.coupon_unrealized_nanos,
            equity_nanos: value.equity_nanos,
            realized_nanos: value.realized_nanos,
            unrealized_nanos: value.unrealized_nanos,
            exposures: value.exposures,
            bond_values: value.bond_values,
        }
    }
}

/// Wrapper providing shared access to [`Portfolio`] from Python.
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.portfolio")]
#[pyo3::pyclass(
    module = "nautilus_trader.portfolio",
    name = "Portfolio",
    unsendable,
    from_py_object
)]
#[derive(Clone, Debug)]
pub struct PyPortfolio(Rc<RefCell<Portfolio>>);

impl PyPortfolio {
    /// Creates a [`PyPortfolio`] from a shared [`Portfolio`].
    #[must_use]
    pub fn from_rc(rc: Rc<RefCell<Portfolio>>) -> Self {
        Self(rc)
    }

    /// Returns the inner shared [`Portfolio`].
    #[must_use]
    pub fn portfolio_rc(&self) -> Rc<RefCell<Portfolio>> {
        Rc::clone(&self.0)
    }
}

#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pyo3::pymethods]
impl PyPortfolio {
    #[pyo3(name = "is_initialized")]
    fn py_is_initialized(&self) -> bool {
        self.0.borrow().is_initialized()
    }

    /// Returns a detached, point-in-time copy of the account.
    ///
    /// The copy does not reflect later account updates, and changing it does not affect the
    /// Portfolio. Call `account()` again to obtain the latest account state.
    #[pyo3(name = "account", signature = (venue=None, account_id=None))]
    fn py_account(
        &self,
        py: Python<'_>,
        venue: Option<Venue>,
        account_id: Option<AccountId>,
    ) -> PyResult<Option<Py<PyAny>>> {
        // The only query that returns the account itself, so it copies it
        match self.with_account_for_required_query(
            venue.as_ref(),
            account_id.as_ref(),
            AccountAny::clone,
        )? {
            Some(account) => Ok(Some(account_any_to_pyobject(py, account)?)),
            None => Ok(None),
        }
    }

    #[pyo3(name = "balances_locked", signature = (venue=None, account_id=None))]
    fn py_balances_locked(
        &self,
        py: Python<'_>,
        venue: Option<Venue>,
        account_id: Option<AccountId>,
    ) -> PyResult<Option<Py<PyDict>>> {
        match self.with_account_for_required_query(
            venue.as_ref(),
            account_id.as_ref(),
            AccountAny::balances_locked,
        )? {
            Some(balances) => Ok(Some(currency_money_map_to_pydict(py, balances)?)),
            None => Ok(None),
        }
    }

    #[pyo3(name = "instrument_initial_margins", signature = (venue=None, account_id=None))]
    fn py_instrument_initial_margins(
        &self,
        py: Python<'_>,
        venue: Option<Venue>,
        account_id: Option<AccountId>,
    ) -> PyResult<Option<Py<PyDict>>> {
        let margins =
            self.with_account_for_required_query(venue.as_ref(), account_id.as_ref(), |account| {
                match account {
                    AccountAny::Margin(account) => Some(account.initial_margins()),
                    AccountAny::Cash(_) | AccountAny::Betting(_) | AccountAny::Wallet(_) => None,
                }
            })?;

        match margins.flatten() {
            Some(margins) => Ok(Some(instrument_money_map_to_pydict(py, margins)?)),
            None => Ok(None),
        }
    }

    #[pyo3(name = "instrument_maintenance_margins", signature = (venue=None, account_id=None))]
    fn py_instrument_maintenance_margins(
        &self,
        py: Python<'_>,
        venue: Option<Venue>,
        account_id: Option<AccountId>,
    ) -> PyResult<Option<Py<PyDict>>> {
        let margins =
            self.with_account_for_required_query(venue.as_ref(), account_id.as_ref(), |account| {
                match account {
                    AccountAny::Margin(account) => Some(account.maintenance_margins()),
                    AccountAny::Cash(_) | AccountAny::Betting(_) | AccountAny::Wallet(_) => None,
                }
            })?;

        match margins.flatten() {
            Some(margins) => Ok(Some(instrument_money_map_to_pydict(py, margins)?)),
            None => Ok(None),
        }
    }

    #[pyo3(name = "realized_pnls", signature = (venue=None, account_id=None, target_currency=None))]
    fn py_realized_pnls(
        &self,
        py: Python<'_>,
        venue: Option<Venue>,
        account_id: Option<AccountId>,
        target_currency: Option<Currency>,
    ) -> PyResult<Py<PyDict>> {
        self.validate_query_scope(venue.as_ref(), account_id.as_ref())?;
        let Some(venue) = venue else {
            let venues = self.realized_venues(account_id.as_ref())?;
            return self.aggregate_currency_maps(py, venues, |portfolio, venue| {
                portfolio.realized_pnls(venue, account_id.as_ref(), target_currency)
            });
        };

        let map = self
            .0
            .borrow_mut()
            .realized_pnls(&venue, account_id.as_ref(), target_currency)
            .ok_or_else(|| to_pyruntime_err("failed to calculate realized PnLs"))?;
        currency_money_map_to_pydict(py, map)
    }

    #[pyo3(name = "unrealized_pnls", signature = (venue=None, account_id=None, target_currency=None))]
    fn py_unrealized_pnls(
        &self,
        py: Python<'_>,
        venue: Option<Venue>,
        account_id: Option<AccountId>,
        target_currency: Option<Currency>,
    ) -> PyResult<Py<PyDict>> {
        self.validate_query_scope(venue.as_ref(), account_id.as_ref())?;
        let Some(venue) = venue else {
            let venues = self.valuation_venues(true, account_id.as_ref());
            return self.aggregate_currency_maps(py, venues, |portfolio, venue| {
                portfolio.unrealized_pnls(venue, account_id.as_ref(), target_currency)
            });
        };

        let map = self
            .0
            .borrow_mut()
            .unrealized_pnls(&venue, account_id.as_ref(), target_currency)
            .ok_or_else(|| to_pyruntime_err("failed to calculate unrealized PnLs"))?;
        currency_money_map_to_pydict(py, map)
    }

    #[pyo3(name = "total_pnls", signature = (venue=None, account_id=None, target_currency=None))]
    fn py_total_pnls(
        &self,
        py: Python<'_>,
        venue: Option<Venue>,
        account_id: Option<AccountId>,
        target_currency: Option<Currency>,
    ) -> PyResult<Py<PyDict>> {
        self.validate_query_scope(venue.as_ref(), account_id.as_ref())?;
        let Some(venue) = venue else {
            // Closed-only venues still contribute realized PnL.
            let venues = self.realized_venues(account_id.as_ref())?;
            return self.aggregate_currency_maps(py, venues, |portfolio, venue| {
                portfolio.total_pnls(venue, account_id.as_ref(), target_currency)
            });
        };

        let map = self
            .0
            .borrow_mut()
            .total_pnls(&venue, account_id.as_ref(), target_currency)
            .ok_or_else(|| to_pyruntime_err("failed to calculate total PnLs"))?;
        currency_money_map_to_pydict(py, map)
    }

    #[pyo3(name = "net_exposures", signature = (venue=None, account_id=None, target_currency=None))]
    fn py_net_exposures(
        &self,
        py: Python<'_>,
        venue: Option<Venue>,
        account_id: Option<AccountId>,
        target_currency: Option<Currency>,
    ) -> PyResult<Option<Py<PyDict>>> {
        self.validate_query_scope(venue.as_ref(), account_id.as_ref())?;
        let Some(venue) = venue else {
            return self.aggregate_net_exposures(py, account_id.as_ref(), target_currency);
        };

        match self
            .0
            .borrow()
            .net_exposures(&venue, account_id.as_ref(), target_currency)
        {
            Some(map) => Ok(Some(currency_money_map_to_pydict(py, map)?)),
            None => Ok(None),
        }
    }

    /// Return the clean percentage from a fresh BID, ASK or LAST on the portfolio clock.
    /// Return None for an unsupported source, invalid tick or expired event. Excludes accrual.
    #[pyo3(name = "bond_clean_price")]
    fn py_bond_clean_price(
        &self,
        instrument_id: InstrumentId,
        price_type: PriceType,
        max_age_ns: u64,
    ) -> Option<Price> {
        self.0
            .borrow()
            .bond_clean_price(&instrument_id, price_type, max_age_ns)
    }

    /// Return a fresh native session close for a bond, or None.
    #[pyo3(name = "bond_session_close")]
    fn py_bond_session_close(
        &self,
        instrument_id: InstrumentId,
        max_age_ns: u64,
    ) -> Option<InstrumentClose> {
        self.0
            .borrow()
            .bond_session_close(&instrument_id, max_age_ns)
    }

    /// Return currency and signed clean, accrued and dirty values in billionths.
    /// Use the terms and quote JSON accepted by `Bond.order_requirements`.
    /// The quantity is the account's current net position, including unsettled trades.
    #[pyo3(name = "bond_close_valuation_nanos")]
    fn py_bond_close_valuation_nanos(
        &self,
        account_id: AccountId,
        terms_json: &str,
        quote_json: &str,
        max_age_ns: u64,
    ) -> PyResult<(Currency, i128, i128, i128)> {
        let book = TermsBook::new(serde_json::from_str(terms_json).map_err(to_pyvalue_err)?)
            .map_err(to_pyvalue_err)?;
        let quote = serde_json::from_str(quote_json).map_err(to_pyvalue_err)?;
        let value = self
            .0
            .borrow()
            .bond_close_valuation(&account_id, &book, &quote, max_age_ns)
            .map_err(to_pyvalue_err)?;
        let dirty = value.dirty().map_err(to_pyvalue_err)?;
        Ok((
            dirty.currency,
            value.clean.amount_nanos,
            value.accrued.amount_nanos,
            dirty.amount_nanos,
        ))
    }

    /// Reconcile an isolated sandbox bond wallet at the portfolio clock.
    /// Pass authenticated (Bond, quote JSON) pairs from the provider's `bond_mark`
    /// for each open or unsettled issue. Future settlement quotes cannot serve
    /// as current marks. Empty marks are sufficient for cash and open orders.
    /// Set record to append a checked sample to native portfolio history.
    #[pyo3(name = "bond_account_snapshot",signature=(routes,marks,max_age_ns,*,record=false))]
    fn py_bond_account_snapshot(
        &self,
        routes: &PySandboxBondRoutes,
        marks: Vec<(Bond, String)>,
        max_age_ns: u64,
        record: bool,
    ) -> PyResult<PyBondAccountSnapshot> {
        let route = routes
            .0
            .first()
            .ok_or_else(|| to_pyvalue_err("empty sandbox bond routes"))?;
        if max_age_ns == 0 || max_age_ns > route.max_age_ns {
            return Err(to_pyvalue_err("invalid sandbox bond mark freshness limit"));
        }
        let marks = marks
            .into_iter()
            .map(|(bond, data)| {
                let quote = serde_json::from_str(&data).map_err(to_pyvalue_err)?;
                Ok(BondMark { bond, quote })
            })
            .collect::<PyResult<Vec<_>>>()?;
        let ledger = route.projection.try_borrow().map_err(to_pyvalue_err)?;
        let portfolio = self.0.try_borrow().map_err(to_pyvalue_err)?;
        let sample = if record {
            portfolio.record_bond_snapshot(route.account, &ledger, &route.book, &marks, max_age_ns)
        } else {
            portfolio.bond_account_snapshot(route.account, &ledger, &route.book, &marks, max_age_ns)
        };
        sample
            .map(PyBondAccountSnapshot::from)
            .map_err(to_pyvalue_err)
    }

    /// Return clean bond value and accrued interest, or None without a complete valuation.
    /// Supply an instrument ID for one issue, including signed unsettled trades.
    #[pyo3(name = "bond_mark_values", signature = (account_id, instrument_id=None))]
    fn py_bond_mark_values(
        &self,
        account_id: AccountId,
        instrument_id: Option<InstrumentId>,
    ) -> Option<(Money, Money)> {
        let portfolio = self.0.borrow();
        match instrument_id {
            Some(id) => portfolio.bond_mark_values_for_instrument(&account_id, &id),
            None => portfolio.bond_mark_values(&account_id),
        }
    }

    /// Return currency and signed cash option settlement in nanounits before fees.
    /// No value is returned until the contract has a confirmed settlement.
    #[pyo3(name = "posted_option_cash")]
    fn py_posted_option_cash(
        &self,
        account_id: AccountId,
        instrument_id: InstrumentId,
    ) -> Option<(Currency, i128)> {
        self.0
            .borrow()
            .posted_option_cash(&account_id, instrument_id)
    }

    /// Return currency and signed nanounits of posted variation margin, including
    /// unallocated payments only when querying the whole account.
    #[pyo3(name = "posted_variation_margin", signature = (account_id, instrument_id=None))]
    fn py_posted_variation_margin(
        &self,
        account_id: AccountId,
        instrument_id: Option<InstrumentId>,
    ) -> Option<(Currency, i128)> {
        self.0
            .borrow()
            .posted_variation_margin(&account_id, instrument_id)
    }

    #[pyo3(name = "mark_values", signature = (venue=None, account_id=None))]
    fn py_mark_values(
        &self,
        py: Python<'_>,
        venue: Option<Venue>,
        account_id: Option<AccountId>,
    ) -> PyResult<Py<PyDict>> {
        self.validate_query_scope(venue.as_ref(), account_id.as_ref())?;
        let Some(venue) = venue else {
            let venues = self.valuation_venues(true, account_id.as_ref());
            return self.aggregate_currency_maps(py, venues, |portfolio, venue| {
                Some(portfolio.mark_values(venue, account_id.as_ref()))
            });
        };

        let map = self.0.borrow_mut().mark_values(&venue, account_id.as_ref());
        currency_money_map_to_pydict(py, map)
    }

    #[pyo3(name = "equity", signature = (venue=None, account_id=None))]
    fn py_equity(
        &self,
        py: Python<'_>,
        venue: Option<Venue>,
        account_id: Option<AccountId>,
    ) -> PyResult<Py<PyDict>> {
        if venue.is_none() && account_id.is_none() {
            return Err(to_pyvalue_err("venue or account_id must be provided"));
        }
        self.validate_query_scope(venue.as_ref(), account_id.as_ref())?;

        let Some(venue) = venue else {
            return self.account_equity(py, account_id.as_ref());
        };

        let map = self.0.borrow_mut().equity(&venue, account_id.as_ref());
        currency_money_map_to_pydict(py, map)
    }

    #[pyo3(name = "missing_price_instruments", signature = (venue, account_id=None))]
    fn py_missing_price_instruments(
        &self,
        venue: Venue,
        account_id: Option<AccountId>,
    ) -> PyResult<Vec<InstrumentId>> {
        self.validate_query_scope(Some(&venue), account_id.as_ref())?;
        Ok(self
            .0
            .borrow()
            .missing_price_instruments(&venue, account_id.as_ref()))
    }

    #[pyo3(name = "build_snapshot")]
    fn py_build_snapshot(&self, account_id: AccountId) -> Option<PortfolioSnapshot> {
        self.0.borrow_mut().build_snapshot(&account_id)
    }

    #[pyo3(name = "snapshots")]
    fn py_snapshots(&self, account_id: AccountId) -> Vec<PortfolioSnapshot> {
        self.0.borrow().snapshots(&account_id)
    }

    /// Returns position IDs, close times in nanoseconds and exact amounts in the requested currency.
    #[pyo3(name = "recorded_realized_pnl_amounts")]
    fn py_recorded_realized_pnl_amounts(
        &self,
        currency: Currency,
    ) -> Vec<(PositionId, u64, Money)> {
        self.0
            .borrow()
            .recorded_realized_pnl_amounts(currency)
            .into_iter()
            .map(|(id, ts, pnl)| (id, ts.as_u64(), pnl))
            .collect()
    }

    #[pyo3(name = "realized_pnl", signature = (instrument_id, account_id=None, target_currency=None))]
    fn py_realized_pnl(
        &self,
        instrument_id: InstrumentId,
        account_id: Option<AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Money> {
        self.0.borrow_mut().realized_pnl_for_account(
            &instrument_id,
            account_id.as_ref(),
            target_currency,
        )
    }

    #[pyo3(
        name = "unrealized_pnl",
        signature = (instrument_id, price=None, account_id=None, target_currency=None)
    )]
    fn py_unrealized_pnl(
        &self,
        instrument_id: InstrumentId,
        price: Option<Price>,
        account_id: Option<AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Money> {
        self.0.borrow_mut().unrealized_pnl_for_account(
            &instrument_id,
            price,
            account_id.as_ref(),
            target_currency,
        )
    }

    #[pyo3(
        name = "total_pnl",
        signature = (instrument_id, price=None, account_id=None, target_currency=None)
    )]
    fn py_total_pnl(
        &self,
        instrument_id: InstrumentId,
        price: Option<Price>,
        account_id: Option<AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Money> {
        self.0.borrow_mut().total_pnl_for_account(
            &instrument_id,
            price,
            account_id.as_ref(),
            target_currency,
        )
    }

    #[pyo3(
        name = "net_exposure",
        signature = (instrument_id, price=None, account_id=None, target_currency=None)
    )]
    fn py_net_exposure(
        &self,
        instrument_id: InstrumentId,
        price: Option<Price>,
        account_id: Option<AccountId>,
        target_currency: Option<Currency>,
    ) -> Option<Money> {
        self.0
            .borrow()
            .net_exposure(&instrument_id, price, account_id.as_ref(), target_currency)
    }

    /// Settled bond units free of issuer commitments and sale reservations.
    /// Returns None until a dated ledger has published the account's quantities.
    #[pyo3(name = "available_bond_quantity")]
    fn py_available_bond_quantity(
        &self,
        instrument_id: InstrumentId,
        account_id: AccountId,
    ) -> Option<Decimal> {
        self.0
            .borrow()
            .available_bond_quantity(&instrument_id, &account_id)
    }

    /// Signed trade-date quantities by account, instrument and native position for the strategy.
    #[pyo3(name = "dated_positions")]
    fn py_dated_positions(
        &self,
        strategy_id: StrategyId,
    ) -> Vec<(AccountId, InstrumentId, PositionId, Decimal)> {
        self.0.borrow().dated_positions(&strategy_id)
    }

    /// Read native limit requirements on the current strategy clock without reserving funds.
    #[pyo3(name = "bond_order_requirements")]
    fn py_bond_order_requirements(
        &self,
        instrument_id: InstrumentId,
        account_id: AccountId,
        strategy_id: StrategyId,
        side: OrderSide,
        quantity: Quantity,
        limit: Price,
    ) -> Option<BondOrderRequirements> {
        self.0.borrow().bond_order_requirements(
            instrument_id,
            account_id,
            strategy_id,
            side,
            quantity,
            limit,
        )
    }

    /// Settled bond position IDs with free quantities and no active order or pending fill.
    #[pyo3(name = "closable_bond_positions")]
    fn py_closable_bond_positions(
        &self,
        instrument_id: InstrumentId,
        account_id: AccountId,
        strategy_id: StrategyId,
    ) -> Option<Vec<(PositionId, Decimal)>> {
        self.0
            .borrow()
            .closable_bond_positions(&instrument_id, &account_id, &strategy_id)
    }

    #[pyo3(name = "net_position", signature = (instrument_id, account_id=None))]
    fn py_net_position(
        &self,
        instrument_id: InstrumentId,
        account_id: Option<AccountId>,
    ) -> PyResult<Decimal> {
        self.net_position_for_account(&instrument_id, account_id.as_ref())
    }

    #[pyo3(name = "is_net_long", signature = (instrument_id, account_id=None))]
    fn py_is_net_long(
        &self,
        instrument_id: InstrumentId,
        account_id: Option<AccountId>,
    ) -> PyResult<bool> {
        Ok(self.net_position_for_account(&instrument_id, account_id.as_ref())? > Decimal::ZERO)
    }

    #[pyo3(name = "is_net_short", signature = (instrument_id, account_id=None))]
    fn py_is_net_short(
        &self,
        instrument_id: InstrumentId,
        account_id: Option<AccountId>,
    ) -> PyResult<bool> {
        Ok(self.net_position_for_account(&instrument_id, account_id.as_ref())? < Decimal::ZERO)
    }

    #[pyo3(name = "is_net_flat", signature = (instrument_id, account_id=None))]
    fn py_is_net_flat(
        &self,
        instrument_id: InstrumentId,
        account_id: Option<AccountId>,
    ) -> PyResult<bool> {
        Ok(self.net_position_for_account(&instrument_id, account_id.as_ref())? == Decimal::ZERO)
    }

    #[pyo3(name = "is_completely_net_flat", signature = (account_id=None))]
    fn py_is_completely_net_flat(&self, account_id: Option<AccountId>) -> PyResult<bool> {
        self.is_completely_net_flat_for_account(account_id.as_ref())
    }

    #[pyo3(name = "statistics")]
    fn py_statistics(&self) -> PyResult<PortfolioStatistics> {
        let analyzer = self.0.borrow().try_analyzer().map_err(to_pyvalue_err)?;
        Ok(analyzer.statistics())
    }

    /// Registers a portfolio statistic for inclusion in portfolio and backtest analysis.
    ///
    /// Accepts a built-in statistic type or any user-defined object exposing a `name` and the
    /// calculation methods for the input categories it supports. The registration persists
    /// across `statistics()` calls, so it also reaches backtest results and post-run analysis
    /// logs. Registering a statistic whose name matches an existing one replaces it.
    ///
    /// # Errors
    ///
    /// Returns an error if `statistic` cannot be converted into a registrable statistic.
    #[pyo3(name = "register_statistic")]
    fn py_register_statistic(&self, py: Python, statistic: Py<PyAny>) -> PyResult<()> {
        let statistic = statistic_from_pyobject(py, statistic)?;
        self.0.borrow_mut().register_statistic(statistic);
        Ok(())
    }

    /// Removes the statistic matching `statistic` by name from analysis.
    ///
    /// Deregistering a statistic that was never registered is a no-op.
    ///
    /// # Errors
    ///
    /// Returns an error if `statistic` cannot be converted into a registrable statistic.
    #[pyo3(name = "deregister_statistic")]
    fn py_deregister_statistic(&self, py: Python, statistic: Py<PyAny>) -> PyResult<()> {
        let statistic = statistic_from_pyobject(py, statistic)?;
        self.0.borrow_mut().deregister_statistic(&statistic);
        Ok(())
    }

    /// Removes all registered statistics, including the built-in defaults.
    #[pyo3(name = "deregister_statistics")]
    fn py_deregister_statistics(&self) {
        self.0.borrow_mut().deregister_statistics();
    }
}

/// Exposed through `nautilus_trader.portfolio`.
///
/// # Errors
///
/// Returns an error if registering any module components fails.
#[pymodule]
pub fn portfolio(_: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PortfolioConfig>()?;
    m.add_class::<PyPortfolio>()?;
    m.add_class::<PyBondAccountSnapshot>()?;
    m.add_class::<BondOrderRequirements>()?;
    m.add_class::<BondExposure>()?;
    m.add_class::<MixedBondValues>()?;
    Ok(())
}

impl PyPortfolio {
    // Borrows the resolved account instead of copying its whole event history, and runs `read`
    // under the portfolio and cache borrows, so `read` must not call back into either.
    fn with_account_for_query<R>(
        &self,
        venue: Option<&Venue>,
        account_id: Option<&AccountId>,
        read: impl FnOnce(&AccountAny) -> R,
    ) -> PyResult<Option<R>> {
        self.validate_query_scope(venue, account_id)?;
        let portfolio = self.0.borrow();
        let cache = portfolio.cache().borrow();
        Ok(resolve_account(&cache, venue, account_id).map(|account| read(&account)))
    }

    fn account_exists(&self, account_id: AccountId) -> PyResult<bool> {
        Ok(self
            .with_account_for_query(None, Some(&account_id), |_| ())?
            .is_some())
    }

    fn validate_query_scope(
        &self,
        venue: Option<&Venue>,
        account_id: Option<&AccountId>,
    ) -> PyResult<()> {
        let (Some(venue), Some(account_id)) = (venue, account_id) else {
            return Ok(());
        };

        let portfolio = self.0.borrow();
        let cache = portfolio.cache().borrow();
        let account_exists = cache.account(account_id).is_some();
        let account_issued_under_venue = account_id.get_issuer() == *venue;
        let account_has_venue_position = !cache
            .positions(Some(venue), None, None, Some(account_id), None)
            .is_empty();

        if account_exists
            && (account_issued_under_venue
                || cache.sandbox_bond_venue(*account_id) == Some(*venue)
                || account_has_venue_position
                || portfolio
                    .income_venues(Some(account_id))
                    .is_some_and(|venues| venues.contains(venue)))
        {
            return Ok(());
        }

        Err(to_pyvalue_err(format!(
            "venue {venue} and account_id {account_id} do not resolve to the same account",
        )))
    }

    fn with_account_for_required_query<R>(
        &self,
        venue: Option<&Venue>,
        account_id: Option<&AccountId>,
        read: impl FnOnce(&AccountAny) -> R,
    ) -> PyResult<Option<R>> {
        if venue.is_none() && account_id.is_none() {
            return Err(to_pyvalue_err("venue or account_id must be provided"));
        }

        self.with_account_for_query(venue, account_id, read)
    }

    fn realized_venues(&self, account_id: Option<&AccountId>) -> PyResult<Vec<Venue>> {
        let mut venues = self.valuation_venues(false, account_id);
        for venue in self
            .0
            .borrow()
            .income_venues(account_id)
            .ok_or_else(|| to_pyruntime_err("invalid reported securities income"))?
        {
            if !venues.contains(&venue) {
                venues.push(venue);
            }
        }
        Ok(venues)
    }

    fn valuation_venues(&self, open_only: bool, account_id: Option<&AccountId>) -> Vec<Venue> {
        let mut venues = self.position_venues(open_only, account_id);
        for venue in self.0.borrow().dated_valuation_venues(account_id) {
            if !venues.contains(&venue) {
                venues.push(venue);
            }
        }
        venues
    }

    fn position_venues(&self, open_only: bool, account_id: Option<&AccountId>) -> Vec<Venue> {
        let portfolio = self.0.borrow();
        let cache = portfolio.cache().borrow();
        let venues: IndexSet<Venue> = if open_only {
            cache
                .positions_open(None, None, None, account_id, None)
                .iter()
                .map(|position| position.instrument_id.venue)
                .collect()
        } else {
            cache
                .positions(None, None, None, account_id, None)
                .iter()
                .map(|position| position.instrument_id.venue)
                .collect()
        };
        venues.into_iter().collect()
    }

    fn aggregate_currency_maps<F>(
        &self,
        py: Python<'_>,
        venues: Vec<Venue>,
        mut query: F,
    ) -> PyResult<Py<PyDict>>
    where
        F: FnMut(&mut Portfolio, &Venue) -> Option<IndexMap<Currency, Money>>,
    {
        let mut totals: IndexMap<Currency, Money> = IndexMap::new();
        let mut portfolio = self.0.borrow_mut();

        for venue in venues {
            let map = query(&mut portfolio, &venue)
                .ok_or_else(|| to_pyruntime_err("failed to calculate portfolio query"))?;
            add_money_map(&mut totals, map)?;
        }

        currency_money_map_to_pydict(py, totals)
    }

    fn aggregate_net_exposures(
        &self,
        py: Python<'_>,
        account_id: Option<&AccountId>,
        target_currency: Option<Currency>,
    ) -> PyResult<Option<Py<PyDict>>> {
        let venues = self.valuation_venues(true, account_id);
        if venues.is_empty() {
            let valid_scope = match account_id {
                Some(account_id) => self.account_exists(*account_id)?,
                None => !self
                    .0
                    .borrow()
                    .cache()
                    .borrow()
                    .accounts_all_owned()
                    .is_empty(),
            };
            return if valid_scope {
                Ok(Some(currency_money_map_to_pydict(py, IndexMap::new())?))
            } else {
                Ok(None)
            };
        }

        let mut totals: IndexMap<Currency, Money> = IndexMap::new();
        let portfolio = self.0.borrow();
        for venue in venues {
            let Some(exposures) = portfolio.net_exposures(&venue, account_id, target_currency)
            else {
                return Ok(None);
            };
            add_money_map(&mut totals, exposures)?;
        }

        Ok(Some(currency_money_map_to_pydict(py, totals)?))
    }

    fn account_equity(
        &self,
        py: Python<'_>,
        account_id: Option<&AccountId>,
    ) -> PyResult<Py<PyDict>> {
        let Some(account_id) = account_id else {
            return Err(to_pyvalue_err("account_id must be provided"));
        };

        if !self.account_exists(*account_id)? {
            return currency_money_map_to_pydict(py, IndexMap::new());
        }

        let snapshot = self
            .0
            .borrow_mut()
            .build_snapshot(account_id)
            .ok_or_else(|| to_pyruntime_err("failed to calculate account equity"))?;

        let map = snapshot
            .total_equity
            .into_iter()
            .map(|money| (money.currency, money))
            .collect();
        currency_money_map_to_pydict(py, map)
    }

    fn net_position_for_account(
        &self,
        instrument_id: &InstrumentId,
        account_id: Option<&AccountId>,
    ) -> PyResult<Decimal> {
        self.0
            .borrow()
            .net_position_for_account(instrument_id, account_id)
            .map_err(to_pyruntime_err)
    }

    fn is_completely_net_flat_for_account(&self, account_id: Option<&AccountId>) -> PyResult<bool> {
        self.0
            .borrow()
            .is_completely_net_flat_for_account(account_id)
            .map_err(to_pyruntime_err)
    }
}

fn currency_money_map_to_pydict(
    py: Python<'_>,
    map: IndexMap<Currency, Money>,
) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    for (currency, money) in map {
        dict.set_item(currency, money)?;
    }
    Ok(dict.unbind())
}

fn instrument_money_map_to_pydict(
    py: Python<'_>,
    map: IndexMap<InstrumentId, Money>,
) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    for (instrument_id, money) in map {
        dict.set_item(instrument_id, money)?;
    }
    Ok(dict.unbind())
}

fn add_money_map(
    totals: &mut IndexMap<Currency, Money>,
    map: IndexMap<Currency, Money>,
) -> PyResult<()> {
    for (currency, money) in map {
        if currency != money.currency {
            return Err(to_pyruntime_err(format!(
                "portfolio query returned {currency} key with {} money",
                money.currency,
            )));
        }

        if let Some(total) = totals.get_mut(&currency) {
            *total = total.checked_add(money).ok_or_else(|| {
                to_pyruntime_err(format!(
                    "portfolio query total for {currency} exceeds Money bounds",
                ))
            })?;
        } else {
            totals.insert(currency, money);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc};

    use nautilus_common::{cache::Cache, clock::VirtualClock};
    use nautilus_core::{UUID4, UnixNanos};
    use nautilus_model::{
        accounts::AccountAny,
        enums::{AccountType, OmsType, OrderSide},
        events::{
            AccountState, account::stubs::margin_account_state, order::spec::OrderFilledSpec,
        },
        identifiers::{AccountId, ClientOrderId, PositionId, Symbol, TradeId, Venue, VenueOrderId},
        instruments::{Instrument, InstrumentAny, stubs::default_fx_ccy},
        position::Position,
        types::{AccountBalance, Currency, Money, Price, Quantity, money::MONEY_MAX},
    };
    use pyo3::{
        Py, PyAny, Python,
        exceptions::{PyRuntimeError, PyValueError},
        types::{PyAnyMethods, PyDictMethods},
    };
    use rstest::rstest;

    use super::PyPortfolio;
    use crate::portfolio::Portfolio;

    fn cash_account_state(account_id: AccountId, locked: Money) -> AccountState {
        let total = Money::from("1000000.00 USD");
        let balance = AccountBalance::new(total, locked, total - locked);

        AccountState::new(
            account_id,
            AccountType::Cash,
            vec![balance],
            vec![],
            true,
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            Some(Currency::USD()),
        )
    }

    #[rstest]
    fn test_python_account_queries_match_the_cached_account() {
        Python::initialize();
        let margin_state = margin_account_state();
        let margin_id = margin_state.account_id;
        let margin_venue = margin_id.get_issuer();
        let cash_id = AccountId::from("CASH-001");
        let unknown_id = AccountId::from("OTHER-001");
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(Cache::new(None, None)));
        let mut portfolio = Portfolio::new(clock, cache, None);
        portfolio.update_account(&margin_state);
        portfolio.update_account(&cash_account_state(cash_id, Money::from("100.00 USD")));
        let expected = portfolio
            .cache()
            .borrow()
            .account(&margin_id)
            .map(|account| account.cloned())
            .unwrap();
        let AccountAny::Margin(expected_margin) = &expected else {
            panic!("expected a margin account");
        };
        assert!(!expected_margin.initial_margins().is_empty());
        assert!(!expected_margin.maintenance_margins().is_empty());
        assert!(!expected.balances_locked().is_empty());
        let portfolio = PyPortfolio::from_rc(Rc::new(RefCell::new(portfolio)));

        Python::attach(|py| {
            for (venue, account_id) in [(None, Some(margin_id)), (Some(margin_venue), None)] {
                let initial = portfolio
                    .py_instrument_initial_margins(py, venue, account_id)
                    .unwrap()
                    .unwrap();
                let maintenance = portfolio
                    .py_instrument_maintenance_margins(py, venue, account_id)
                    .unwrap()
                    .unwrap();
                let locked = portfolio
                    .py_balances_locked(py, venue, account_id)
                    .unwrap()
                    .unwrap();

                assert_eq!(
                    initial.bind(py).len(),
                    expected_margin.initial_margins().len()
                );

                for (instrument_id, margin) in expected_margin.initial_margins() {
                    let value = initial.bind(py).get_item(instrument_id).unwrap().unwrap();
                    assert_eq!(value.extract::<Money>().unwrap(), margin);
                }
                assert_eq!(
                    maintenance.bind(py).len(),
                    expected_margin.maintenance_margins().len()
                );

                for (instrument_id, margin) in expected_margin.maintenance_margins() {
                    let value = maintenance
                        .bind(py)
                        .get_item(instrument_id)
                        .unwrap()
                        .unwrap();
                    assert_eq!(value.extract::<Money>().unwrap(), margin);
                }
                assert_eq!(locked.bind(py).len(), expected.balances_locked().len());

                for (currency, balance) in expected.balances_locked() {
                    let value = locked.bind(py).get_item(currency).unwrap().unwrap();
                    assert_eq!(value.extract::<Money>().unwrap(), balance);
                }
            }

            assert!(
                portfolio
                    .py_instrument_initial_margins(py, None, Some(cash_id))
                    .unwrap()
                    .is_none()
            );
            assert!(
                portfolio
                    .py_instrument_maintenance_margins(py, None, Some(cash_id))
                    .unwrap()
                    .is_none()
            );
            assert!(
                portfolio
                    .py_balances_locked(py, None, Some(unknown_id))
                    .unwrap()
                    .is_none()
            );

            let exposures = portfolio
                .py_net_exposures(py, None, Some(margin_id), None)
                .unwrap()
                .unwrap();
            assert!(exposures.bind(py).is_empty());
            assert!(
                portfolio
                    .py_net_exposures(py, None, Some(unknown_id), None)
                    .unwrap()
                    .is_none()
            );

            let equity = portfolio.py_equity(py, None, Some(margin_id)).unwrap();
            assert!(!equity.bind(py).is_empty());
            let unknown_equity = portfolio.py_equity(py, None, Some(unknown_id)).unwrap();
            assert!(unknown_equity.bind(py).is_empty());
        });
    }

    #[rstest]
    fn test_python_account_returns_a_detached_copy() {
        Python::initialize();
        let margin_state = margin_account_state();
        let margin_id = margin_state.account_id;
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(Cache::new(None, None)));
        let mut portfolio = Portfolio::new(clock, cache, None);
        portfolio.update_account(&margin_state);
        let portfolio = PyPortfolio::from_rc(Rc::new(RefCell::new(portfolio)));

        Python::attach(|py| {
            let account = portfolio
                .py_account(py, None, Some(margin_id))
                .unwrap()
                .unwrap();
            let event_count = |account: &Py<PyAny>| {
                account
                    .bind(py)
                    .getattr("event_count")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap()
            };
            let count_before = event_count(&account);

            let mut next_state = margin_state.clone();
            next_state.event_id = UUID4::new();
            next_state.ts_event = UnixNanos::from(1);
            next_state.ts_init = UnixNanos::from(1);
            portfolio
                .portfolio_rc()
                .borrow_mut()
                .update_account(&next_state);

            let cached = portfolio
                .py_account(py, None, Some(margin_id))
                .unwrap()
                .unwrap();
            assert_eq!(event_count(&cached), count_before + 1);
            assert_eq!(event_count(&account), count_before);
        });
    }

    fn position_with_realized_pnl(
        instrument: &InstrumentAny,
        account_id: AccountId,
        position_id: PositionId,
        realized_pnl: Money,
    ) -> Position {
        let tag = position_id.as_str();
        let fill = OrderFilledSpec::builder()
            .instrument_id(instrument.id())
            .client_order_id(ClientOrderId::new(format!("O-{tag}")))
            .venue_order_id(VenueOrderId::new(format!("V-{tag}")))
            .account_id(account_id)
            .trade_id(TradeId::new(format!("T-{tag}")))
            .order_side(OrderSide::Buy)
            .last_qty(Quantity::from("1"))
            .last_px(Price::from("1.00"))
            .currency(instrument.settlement_currency())
            .position_id(position_id)
            .build();
        let mut position = Position::new(instrument, fill);
        position.realized_pnl = Some(realized_pnl);
        position
    }

    #[rstest]
    fn test_all_scope_python_aggregation_overflow_raises_runtime_error() {
        Python::initialize();
        let sim = Venue::from("SIM");
        let other = Venue::from("OTHER");
        let instrument_sim =
            InstrumentAny::CurrencyPair(default_fx_ccy(Symbol::from("AUD/USD"), Some(sim)));
        let instrument_other =
            InstrumentAny::CurrencyPair(default_fx_ccy(Symbol::from("GBP/USD"), Some(other)));
        let mut cache = Cache::new(None, None);
        cache.add_instrument(instrument_sim.clone()).unwrap();
        cache.add_instrument(instrument_other.clone()).unwrap();
        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(cache)),
            None,
        );

        for (account_id, instrument, position_id) in [
            (
                AccountId::from("SIM-001"),
                &instrument_sim,
                PositionId::from("P-PY-OVERFLOW-SIM"),
            ),
            (
                AccountId::from("OTHER-001"),
                &instrument_other,
                PositionId::from("P-PY-OVERFLOW-OTHER"),
            ),
        ] {
            portfolio.update_account(&cash_account_state(
                account_id,
                Money::zero(Currency::USD()),
            ));
            portfolio
                .cache()
                .borrow_mut()
                .add_position(
                    &position_with_realized_pnl(
                        instrument,
                        account_id,
                        position_id,
                        Money::new(MONEY_MAX, Currency::USD()),
                    ),
                    OmsType::Hedging,
                )
                .unwrap();
        }

        let portfolio = PyPortfolio::from_rc(Rc::new(RefCell::new(portfolio)));
        Python::attach(|py| {
            let error = portfolio
                .py_realized_pnls(py, None, None, None)
                .expect_err("cross-venue aggregation must reject Money overflow");

            assert!(error.is_instance_of::<PyRuntimeError>(py));
            assert_eq!(
                error.to_string(),
                "RuntimeError: portfolio query total for USD exceeds Money bounds"
            );
        });
    }

    #[rstest::rstest]
    fn test_python_statistics_remove_only_external_transfers_since_opening() {
        use nautilus_core::Params;
        use nautilus_model::financial::ReportedCashTransfers;

        Python::initialize();
        let id = AccountId::from("BROKER-001");
        let currency = Currency::USD();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let mut portfolio = Portfolio::new(
            Rc::<RefCell<VirtualClock>>::clone(&clock),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );

        for (ts, balance, funding) in [
            (1_u64, "1000 USD", 1_000_000_000_000_i128),
            (2, "1210 USD", 1_200_000_000_000),
            (3, "1160 USD", 1_150_000_000_000),
        ] {
            let at = UnixNanos::from(ts);
            clock.borrow_mut().set_time(at);
            let mut state = cash_account_state(id, Money::zero(currency));
            let amount = Money::from(balance);
            state.balances[0] = AccountBalance::new(amount, Money::zero(currency), amount);
            state.ts_event = at;
            state.ts_init = at;
            let value = ReportedCashTransfers::encode(&state, funding).unwrap();
            state.info = Some(Params::new(
                [(ReportedCashTransfers::KEY.to_owned(), value)].into(),
            ));
            portfolio.update_account(&state);
        }
        let portfolio = PyPortfolio::from_rc(Rc::new(RefCell::new(portfolio)));
        Python::attach(|py| {
            let native = Py::new(py, portfolio).unwrap();
            let statistics = native.bind(py).call_method0("statistics").unwrap();
            let pnls = statistics.getattr("pnls").unwrap().get_item("USD").unwrap();
            let total = pnls
                .get_item("PnL (total)")
                .unwrap()
                .extract::<f64>()
                .unwrap();
            assert!((total - 10.0).abs() < 1e-12);
        });
    }

    #[rstest]
    fn test_python_posted_variation_margin_preserves_account_only_cash() {
        use nautilus_core::Params;
        use nautilus_model::{financial::PostedVariationMargin, identifiers::InstrumentId};

        let account = AccountId::from("BROKER-003");
        let currency = Currency::RUB();
        let id = InstrumentId::from("SRH7.MOEX");
        let unknown = InstrumentId::from("OTHER.MOEX");
        let total = Money::from("100 RUB");
        let wallet = AccountBalance::new(total, Money::zero(currency), total);
        let mut state = AccountState::new(
            account,
            AccountType::Margin,
            vec![wallet],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(currency),
        );
        let mut statement = PostedVariationMargin::default();
        statement.record(None, 11).unwrap();
        statement.record(Some(id), -9).unwrap();
        state.info = Some(Params::new(
            [(
                PostedVariationMargin::KEY.to_owned(),
                statement.encode(account, currency, state.ts_event),
            )]
            .into(),
        ));
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(Cache::new(None, None)));
        let mut portfolio = Portfolio::new(Rc::<RefCell<VirtualClock>>::clone(&clock), cache, None);
        portfolio.update_account(&state);
        assert!(portfolio.posted_variation_margin(&account, None).is_none());
        clock.borrow_mut().set_time(1.into());
        state.event_id = UUID4::new();
        portfolio.update_account(&state);
        let portfolio = PyPortfolio::from_rc(Rc::new(RefCell::new(portfolio)));
        assert_eq!(
            portfolio.py_posted_variation_margin(account, None),
            Some((currency, 2))
        );
        assert_eq!(
            portfolio.py_posted_variation_margin(account, Some(id)),
            Some((currency, -9))
        );
        assert!(
            portfolio
                .py_posted_variation_margin(account, Some(unknown))
                .is_none()
        );
        assert!(
            portfolio
                .py_posted_variation_margin(AccountId::from("OTHER-001"), None)
                .is_none()
        );
    }

    #[rstest]
    fn test_python_bond_snapshot_preserves_pending_cash_and_exact_exposure() {
        use nautilus_model::identifiers::InstrumentId;
        use rust_decimal::Decimal;

        use super::{BondAccountSnapshot, BondExposure, MixedBondValues, PyBondAccountSnapshot};

        Python::initialize();
        let cash = 10_000_000_000_000_001_i128;
        let reserve = 505_110_000_001_i128;
        let values = MixedBondValues {
            pending_clean_nanos: 498_390_000_000,
            pending_accrued_nanos: 6_420_000_000,
            ..Default::default()
        };
        let exposure = BondExposure {
            bond_values: values,
            instrument: InstrumentId::from("OFZ.MOEX"),
            settled_quantity: Decimal::ZERO,
            available_quantity: Decimal::ZERO,
            unsettled_delta: Decimal::ONE,
            settled_value_nanos: 0,
            unsettled_value_nanos: 504_810_000_000,
            settlement_cash_nanos: -reserve,
            realized_nanos: 0,
            unrealized_nanos: -300_000_001,
        };
        let snapshot = BondAccountSnapshot {
            account: AccountId::from("MOEX-001"),
            currency: Currency::RUB(),
            revision: 2,
            at: UnixNanos::from(42),
            cash_nanos: cash,
            order_reserve_nanos: 0,
            settlement_reserve_nanos: reserve,
            available_cash_nanos: cash - reserve,
            coupon_receivable_nanos: 0,
            coupon_realized_nanos: 0,
            coupon_unrealized_nanos: 0,
            equity_nanos: cash + exposure.unrealized_nanos,
            realized_nanos: 0,
            unrealized_nanos: exposure.unrealized_nanos,
            exposures: vec![exposure],
            bond_values: values,
        };
        Python::attach(|py| {
            let value = Py::new(py, PyBondAccountSnapshot::from(snapshot)).unwrap();
            let view = value.bind(py);
            assert_eq!(
                view.getattr("available_cash_nanos")
                    .unwrap()
                    .extract::<i128>()
                    .unwrap(),
                cash - reserve
            );
            assert!(view.setattr("revision", 7).is_err());
            let rows = view.getattr("exposures").unwrap();
            let row = rows.get_item(0).unwrap();
            assert_eq!(
                row.getattr("available_quantity")
                    .unwrap()
                    .extract::<Decimal>()
                    .unwrap(),
                Decimal::ZERO
            );
            assert_eq!(
                row.getattr("unsettled_delta")
                    .unwrap()
                    .extract::<Decimal>()
                    .unwrap(),
                Decimal::ONE
            );
            assert_eq!(
                row.getattr("settlement_cash_nanos")
                    .unwrap()
                    .extract::<i128>()
                    .unwrap(),
                -reserve
            );
            assert_eq!(
                row.getattr("bond_values")
                    .unwrap()
                    .getattr("pending_accrued_nanos")
                    .unwrap()
                    .extract::<i128>()
                    .unwrap(),
                values.pending_accrued_nanos
            );
        });
    }

    #[rstest]
    fn test_python_bond_income_without_positions_and_dividend_overlap() {
        use nautilus_core::Params;
        use nautilus_model::{
            financial::{ReportedBondIncome, ReportedDividendIncome},
            identifiers::InstrumentId,
        };

        Python::initialize();
        let venue = Venue::from("SIM");
        let account = AccountId::from("BROKER-003");
        let id = InstrumentId::from("BOND.SIM");
        let currency = Currency::USD();
        let mut state = cash_account_state(account, Money::zero(currency));
        let coupons =
            ReportedBondIncome::encode(&state, venue, [(id, 3_000_000_000), (id, 2_000_000_000)])
                .unwrap();
        assert!(ReportedBondIncome::encode(&state, venue, [(id, -1)]).is_err());
        let dividend =
            ReportedDividendIncome::encode(&state, venue, [(None, 7_000_000_000)]).unwrap();
        let info = Params::new(
            [
                (ReportedBondIncome::KEY.to_owned(), coupons),
                (ReportedDividendIncome::KEY.to_owned(), dividend),
            ]
            .into(),
        );
        state.info = Some(info);
        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );
        portfolio.update_account(&state);
        assert!(portfolio.recorded_realized_pnl_amounts(currency).is_empty());
        let portfolio = PyPortfolio::from_rc(Rc::new(RefCell::new(portfolio)));
        Python::attach(|py| {
            assert_eq!(
                portfolio.py_total_pnl(id, None, Some(account), None),
                Some(Money::from("5.00 USD"))
            );

            for filter in [None, Some(venue)] {
                let total = portfolio
                    .py_total_pnls(py, filter, Some(account), None)
                    .unwrap();
                assert_eq!(
                    total
                        .bind(py)
                        .get_item(currency)
                        .unwrap()
                        .unwrap()
                        .extract::<Money>()
                        .unwrap(),
                    Money::from("12.00 USD")
                );
            }
        });
    }

    #[rstest]
    fn test_python_dividend_scopes_with_and_without_positions() {
        use nautilus_core::Params;
        use nautilus_model::{financial::ReportedDividendIncome, identifiers::InstrumentId};

        Python::initialize();
        let venue = Venue::from("SIM");
        let instrument =
            InstrumentAny::CurrencyPair(default_fx_ccy(Symbol::from("AUD/USD"), Some(venue)));
        let other = InstrumentId::from("XYZ.SIM");
        let flat = AccountId::from("BROKER-001");
        let active = AccountId::from("BROKER-002");
        let currency = Currency::USD();
        let mut cache = Cache::new(None, None);
        cache.add_instrument(instrument.clone()).unwrap();
        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(cache)),
            None,
        );

        for (account, payment) in [(flat, 10_000_000_000), (active, 20_000_000_000)] {
            let mut state = cash_account_state(account, Money::zero(currency));
            let value = ReportedDividendIncome::encode(
                &state,
                venue,
                [
                    (Some(instrument.id()), payment),
                    (Some(instrument.id()), -1_000_000_000),
                    (Some(other), 3_000_000_000),
                    (None, -2_000_000_000),
                ],
            )
            .unwrap();
            state.info = Some(Params::new(
                [(ReportedDividendIncome::KEY.to_owned(), value)].into(),
            ));
            portfolio.update_account(&state);
        }
        portfolio
            .cache()
            .borrow_mut()
            .add_position(
                &position_with_realized_pnl(
                    &instrument,
                    active,
                    PositionId::from("P-INCOME"),
                    Money::from("7.00 USD"),
                ),
                OmsType::Hedging,
            )
            .unwrap();
        assert!(portfolio.recorded_realized_pnl_amounts(currency).is_empty());
        let portfolio = PyPortfolio::from_rc(Rc::new(RefCell::new(portfolio)));
        Python::attach(|py| {
            for venue_filter in [None, Some(venue)] {
                for (account, amount) in [
                    (Some(flat), "10.00 USD"),
                    (Some(active), "27.00 USD"),
                    (None, "37.00 USD"),
                ] {
                    let result = portfolio
                        .py_realized_pnls(py, venue_filter, account, None)
                        .unwrap();
                    let money = result
                        .bind(py)
                        .get_item(currency)
                        .unwrap()
                        .unwrap()
                        .extract::<Money>()
                        .unwrap();
                    assert_eq!(money, Money::from(amount));
                }
                let total = portfolio
                    .py_total_pnls(py, venue_filter, Some(flat), None)
                    .unwrap();
                assert_eq!(
                    total
                        .bind(py)
                        .get_item(currency)
                        .unwrap()
                        .unwrap()
                        .extract::<Money>()
                        .unwrap(),
                    Money::from("10.00 USD")
                );
            }
            assert_eq!(
                portfolio.py_realized_pnl(instrument.id(), None, None),
                Some(Money::from("35.00 USD"))
            );
            assert_eq!(
                portfolio.py_total_pnl(other, None, Some(flat), None),
                Some(Money::from("3.00 USD"))
            );
            assert!(
                portfolio
                    .py_realized_pnls(py, Some(Venue::from("OTHER")), Some(flat), None)
                    .is_err()
            );
        });
    }

    #[rstest]
    fn test_dividend_statement_rejects_foreign_or_future_income() {
        use nautilus_core::Params;
        use nautilus_model::financial::ReportedDividendIncome;

        let mut state =
            cash_account_state(AccountId::from("BROKER-001"), Money::zero(Currency::USD()));
        let venue = Venue::from("SIM");
        state.ts_event = UnixNanos::from(1_u64);
        let value = ReportedDividendIncome::encode(&state, venue, [(None, 1)]).unwrap();
        state.info = Some(Params::new(
            [(ReportedDividendIncome::KEY.to_owned(), value)].into(),
        ));
        assert!(ReportedDividendIncome::resolve(&state, UnixNanos::default()).is_none());
        assert!(ReportedDividendIncome::resolve(&state, state.ts_event).is_some());
        state.account_id = AccountId::from("BROKER-002");
        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );
        assert!(ReportedDividendIncome::resolve(&state, state.ts_event).is_none());
        portfolio.update_account(&state);
        assert!(portfolio.build_snapshot(&state.account_id).is_none());
        assert!(portfolio.realized_pnls(&venue, None, None).is_none());
    }

    #[rstest]
    fn test_python_scope_accepts_secondary_account_with_position_at_venue() {
        Python::initialize();
        let venue = Venue::from("SIM");
        let instrument =
            InstrumentAny::CurrencyPair(default_fx_ccy(Symbol::from("AUD/USD"), Some(venue)));
        let mut cache = Cache::new(None, None);
        cache.add_instrument(instrument.clone()).unwrap();
        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::new(RefCell::new(cache)),
            None,
        );
        let secondary = AccountId::from("OTHER-002");
        let primary = AccountId::from("SIM-001");
        portfolio.update_account(&cash_account_state(secondary, Money::zero(Currency::USD())));
        portfolio.update_account(&cash_account_state(primary, Money::zero(Currency::USD())));
        portfolio
            .cache()
            .borrow_mut()
            .add_position(
                &position_with_realized_pnl(
                    &instrument,
                    secondary,
                    PositionId::from("P-PY-SECONDARY"),
                    Money::from("7.00 USD"),
                ),
                OmsType::Hedging,
            )
            .unwrap();
        let portfolio = PyPortfolio::from_rc(Rc::new(RefCell::new(portfolio)));

        Python::attach(|py| {
            let result = portfolio
                .py_realized_pnls(py, Some(venue), Some(secondary), None)
                .expect("secondary account position must establish the venue scope");
            let money = result
                .bind(py)
                .get_item(Currency::USD())
                .unwrap()
                .unwrap()
                .extract::<Money>()
                .unwrap();

            assert_eq!(money, Money::from("7.00 USD"));
        });
    }

    #[rstest]
    #[case::first_added_first(false)]
    #[case::second_added_first(true)]
    fn test_python_balances_locked_selects_same_issuer_accounts_by_account_id(
        #[case] reversed: bool,
    ) {
        Python::initialize();
        let venue = Venue::from("SIM");
        let other_venue = Venue::from("OTHER");
        let account_a = AccountId::from("SIM-001");
        let account_b = AccountId::from("SIM-002");
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(Cache::new(None, None)));
        let mut portfolio = Portfolio::new(clock, cache, None);
        let state_a = cash_account_state(account_a, Money::from("100.00 USD"));
        let state_b = cash_account_state(account_b, Money::from("250.00 USD"));
        let mut states = vec![state_a, state_b];

        if reversed {
            states.reverse();
        }

        for state in &states {
            portfolio.update_account(state);
        }

        let portfolio = PyPortfolio::from_rc(Rc::new(RefCell::new(portfolio)));

        Python::attach(|py| {
            let locked_usd = |account_id: Option<AccountId>| {
                portfolio
                    .py_balances_locked(py, Some(venue), account_id)
                    .expect("same-issuer account must match its venue scope")
                    .map(|locked| {
                        locked
                            .bind(py)
                            .get_item(Currency::USD())
                            .unwrap()
                            .unwrap()
                            .extract::<Money>()
                            .unwrap()
                    })
            };

            let mismatch = portfolio
                .py_balances_locked(py, Some(other_venue), Some(account_a))
                .expect_err("account issued under another venue must not match the venue scope");

            assert_eq!(locked_usd(Some(account_a)), Some(Money::from("100.00 USD")));
            assert_eq!(locked_usd(Some(account_b)), Some(Money::from("250.00 USD")));
            assert_eq!(locked_usd(None), None);
            assert!(mismatch.is_instance_of::<PyValueError>(py));
            assert_eq!(
                mismatch.to_string(),
                "ValueError: venue OTHER and account_id SIM-001 do not resolve to the same account"
            );
        });
    }
}

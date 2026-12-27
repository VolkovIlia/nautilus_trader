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

//! Simulation module trait for extending backtesting with custom venue behaviors.

pub mod bond_order_notifications;
pub mod bond_strategy_route;
pub mod cfd_swap;
pub mod dated_bond_settlement;
pub mod dated_cash;
pub mod dated_dividend;
pub mod dated_futures_clearing;
pub mod dated_mixed;
pub mod futures_order_notifications;
pub mod fx_rollover;

mod dated_position;
mod replay_sessions;

use std::{
    fmt::{Debug, Display},
    rc::Rc,
};

use ahash::AHashMap;
pub use cfd_swap::{CfdSwapModule, CfdSwapRate};
pub use dated_cash::DatedCashModule;
pub use dated_dividend::DatedDividendModule;
pub use fx_rollover::FXRolloverInterestModule;
use indexmap::IndexMap;
use nautilus_common::cache::Cache;
use nautilus_core::UnixNanos;
use nautilus_execution::matching_engine::OrderMatchingEngine;
use nautilus_model::{
    data::Data,
    financial::{PostedOptionCash, PostedVariationMargin},
    identifiers::{AccountId, InstrumentId, Venue},
    instruments::InstrumentAny,
    types::{Currency, Money},
};
use nautilus_portfolio::portfolio::Portfolio;

/// Read-only view of exchange state passed to simulation modules during processing.
#[derive(Debug)]
pub struct ExchangeContext<'a> {
    /// The venue identifier.
    pub venue: Venue,
    /// The optional base currency for single-currency accounts.
    pub base_currency: Option<Currency>,
    /// All instruments registered on the exchange.
    pub instruments: &'a AHashMap<InstrumentId, InstrumentAny>,
    /// All matching engines, providing order book access.
    pub matching_engines: &'a IndexMap<InstrumentId, OrderMatchingEngine>,
    /// Read-only cache access for querying positions and other state.
    pub cache: &'a Cache,
}

#[derive(Clone, Debug)]
pub enum SimulationModuleAny {
    CfdSwap(CfdSwapModule),
    DatedCash(Box<DatedCashModule>),
    DatedDividend(Box<DatedDividendModule>),
    FXRolloverInterest(FXRolloverInterestModule),
    #[cfg(feature = "python")]
    Python(crate::python::modules::PythonSimulationModule),
}

impl SimulationModuleAny {
    fn module(&self) -> &dyn SimulationModule {
        match self {
            Self::CfdSwap(module) => module,
            Self::DatedCash(module) => module.as_ref(),
            Self::DatedDividend(module) => module.as_ref(),
            Self::FXRolloverInterest(module) => module,
            #[cfg(feature = "python")]
            Self::Python(module) => module,
        }
    }
}

impl SimulationModule for SimulationModuleAny {
    fn pending_variation_margin(
        &self,
        at: UnixNanos,
    ) -> anyhow::Result<Option<PostedVariationMargin>> {
        self.module().pending_variation_margin(at)
    }

    fn pending_option_cash(&self, at: UnixNanos) -> anyhow::Result<Option<PostedOptionCash>> {
        self.module().pending_option_cash(at)
    }

    fn cash_event_ids(&self) -> Box<dyn Iterator<Item = &str> + '_> {
        self.module().cash_event_ids()
    }

    fn scheduled_deadlines(&self) -> Vec<UnixNanos> {
        self.module().scheduled_deadlines()
    }

    fn open_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        self.module().open_portfolio(portfolio, at)
    }

    fn sample_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        self.module().sample_portfolio(portfolio, at)
    }

    fn pre_process(&self, data: &Data) -> anyhow::Result<()> {
        self.module().pre_process(data)
    }

    fn process(
        &self,
        ts_now: UnixNanos,
        ctx: &ExchangeContext,
    ) -> anyhow::Result<SimulationModuleResult> {
        self.module().process(ts_now, ctx)
    }

    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        self.module().acknowledge(outcomes)
    }

    fn log_diagnostics(&self) -> anyhow::Result<()> {
        self.module().log_diagnostics()
    }

    fn reset(&self) -> anyhow::Result<()> {
        self.module().reset()
    }
}

/// Shared runtime handle for a simulation module.
///
/// Clones share the same module instance and state. Create a separate module for each venue or
/// run that requires isolated state.
#[derive(Clone)]
pub struct SimulationModuleHandle(Rc<dyn SimulationModule>);

impl SimulationModuleHandle {
    /// Creates a new [`SimulationModuleHandle`] from a simulation module.
    #[must_use]
    pub fn new<T>(module: T) -> Self
    where
        T: SimulationModule + 'static,
    {
        Self(Rc::new(module))
    }

    /// Creates a new [`SimulationModuleHandle`] from an existing reference-counted module.
    #[must_use]
    pub fn from_rc(module: Rc<dyn SimulationModule>) -> Self {
        Self(module)
    }

    pub(crate) fn shares(&self, module: &Rc<dyn SimulationModule>) -> bool {
        Rc::ptr_eq(&self.0, module)
    }
}

impl Debug for SimulationModuleHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple(stringify!(SimulationModuleHandle))
            .field(&"<dyn SimulationModule>")
            .finish()
    }
}

impl SimulationModule for SimulationModuleHandle {
    fn pending_variation_margin(
        &self,
        at: UnixNanos,
    ) -> anyhow::Result<Option<PostedVariationMargin>> {
        self.0.pending_variation_margin(at)
    }

    fn pending_option_cash(&self, at: UnixNanos) -> anyhow::Result<Option<PostedOptionCash>> {
        self.0.pending_option_cash(at)
    }

    fn cash_event_ids(&self) -> Box<dyn Iterator<Item = &str> + '_> {
        self.0.cash_event_ids()
    }

    fn mixed_run_report(&self) -> Option<dated_mixed::MixedRunReport> {
        self.0.mixed_run_report()
    }
    fn mixed_order_instruments(&self) -> Option<Vec<InstrumentId>> {
        self.0.mixed_order_instruments()
    }
    fn publish_mixed_notifications(&self) -> anyhow::Result<()> {
        self.0.publish_mixed_notifications()
    }

    fn futures_run_report(
        &self,
        at: UnixNanos,
    ) -> anyhow::Result<Option<dated_futures_clearing::FuturesRunReport>> {
        self.0.futures_run_report(at)
    }
    fn scheduled_deadlines(&self) -> Vec<UnixNanos> {
        self.0.scheduled_deadlines()
    }
    fn next_dynamic_deadline(&self) -> Option<UnixNanos> {
        self.0.next_dynamic_deadline()
    }

    fn prepare_portfolio(
        &self,
        portfolio: &Portfolio,
        start: UnixNanos,
        end: UnixNanos,
        streaming: bool,
    ) -> anyhow::Result<()> {
        self.0.prepare_portfolio(portfolio, start, end, streaming)
    }

    fn open_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        self.0.open_portfolio(portfolio, at)
    }

    fn sample_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        self.0.sample_portfolio(portfolio, at)
    }

    fn pre_process(&self, data: &Data) -> anyhow::Result<()> {
        self.0.pre_process(data)
    }

    fn process(
        &self,
        ts_now: UnixNanos,
        ctx: &ExchangeContext,
    ) -> anyhow::Result<SimulationModuleResult> {
        self.0.process(ts_now, ctx)
    }

    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        self.0.acknowledge(outcomes)
    }

    fn log_diagnostics(&self) -> anyhow::Result<()> {
        self.0.log_diagnostics()
    }

    fn reset(&self) -> anyhow::Result<()> {
        self.0.reset()
    }
}

impl From<SimulationModuleAny> for SimulationModuleHandle {
    fn from(module: SimulationModuleAny) -> Self {
        Self::new(module)
    }
}

/// Absolute wallet transition for a dedicated dated futures replay account.
/// Initial and maintenance are alternative gross requirements, not additive.
/// The native account is reconciled against the prior state before replacement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IsolatedFuturesWalletUpdate {
    pub account: AccountId,
    pub before_total: Money,
    pub before_foreign: Vec<Money>,
    pub foreign: Vec<Money>,
    /// Sparse exact foreign cash locks (no derivative margin in foreign currency).
    pub before_foreign_locked: Vec<Money>,
    pub foreign_locked: Vec<Money>,
    pub before_margin: Option<(Money, Money)>,
    pub total: Money,
    pub initial: Money,
    pub maintenance: Money,
}

/// Result of processing a simulation module.
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::large_enum_variant,
    reason = "preserve the existing typed wallet update for simulation-module callers"
)]
pub enum SimulationModuleResult {
    /// The module does not yet have a complete batch of adjustments.
    NotReady,
    /// The module produced a complete batch, which may be empty.
    Completed(Vec<Money>),
    /// Replace cash and gross collateral together on an isolated margin account.
    IsolatedFuturesWallet(IsolatedFuturesWalletUpdate),
}

/// Failure applying an account adjustment produced by a simulation module.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccountAdjustmentError {
    /// The adjusted total balance would exceed [`Money`] bounds.
    TotalOverflow(Currency),
    /// The adjusted free balance would exceed [`Money`] bounds.
    FreeBalanceOverflow(Currency),
    /// The account has no balance for the adjustment currency.
    MissingBalance(Currency),
    /// The exchange has no account for the venue.
    MissingAccount(Venue),
    /// Generating the updated account state failed.
    AccountStateGeneration(String),
}

impl Display for AccountAdjustmentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TotalOverflow(currency) => {
                write!(
                    f,
                    "Cannot adjust account: {currency} total exceeds Money bounds"
                )
            }
            Self::FreeBalanceOverflow(currency) => write!(
                f,
                "Cannot adjust account: {currency} free balance exceeds Money bounds"
            ),
            Self::MissingBalance(currency) => {
                write!(
                    f,
                    "Cannot adjust account: no balance for currency {currency}"
                )
            }
            Self::MissingAccount(venue) => {
                write!(f, "Cannot adjust account: no account for venue {venue}")
            }
            Self::AccountStateGeneration(error) => {
                write!(
                    f,
                    "Cannot adjust account: failed to generate account state: {error}"
                )
            }
        }
    }
}

impl std::error::Error for AccountAdjustmentError {}

impl AccountAdjustmentError {
    pub(crate) const fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::TotalOverflow(_) | Self::FreeBalanceOverflow(_) | Self::AccountStateGeneration(_)
        )
    }
}

/// Outcome of applying an account adjustment produced by a simulation module.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccountAdjustmentOutcome {
    /// The adjustment was applied successfully.
    Applied,
    /// The adjustment could not be applied.
    Failed(AccountAdjustmentError),
}

/// Trait for custom simulation modules that extend backtesting functionality.
///
/// Implementations can add specialized behavior such as rollover interest,
/// market makers, price impact models, or other venue-specific simulation
/// logic that runs alongside the core backtesting engine.
///
/// Modules use interior mutability (`Cell`/`RefCell`) for state since they
/// are stored inside `SimulatedExchange` and invoked through shared references.
pub trait SimulationModule {
    /// Return the cumulative clearing statement for the pending wallet.
    ///
    /// # Errors
    /// Returns an error if the statement is not available at the wallet timestamp.
    fn pending_variation_margin(
        &self,
        _at: UnixNanos,
    ) -> anyhow::Result<Option<PostedVariationMargin>> {
        Ok(None)
    }

    /// Return cumulative cash option payments for the pending wallet.
    ///
    /// # Errors
    /// Returns an error if the settlement is not yet available.
    fn pending_option_cash(&self, _at: UnixNanos) -> anyhow::Result<Option<PostedOptionCash>> {
        Ok(None)
    }

    /// Optional dedicated mixed financial replay report.
    fn mixed_run_report(&self) -> Option<dated_mixed::MixedRunReport> {
        None
    }

    /// Native instrument allowlist owned by an exclusive mixed replay module.
    fn mixed_order_instruments(&self) -> Option<Vec<InstrumentId>> {
        None
    }

    /// Publish committed mixed observations outside exchange and risk borrows.
    ///
    /// # Errors
    /// Returns an error if it encounters a failed financial owner.
    fn publish_mixed_notifications(&self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Optional exact financial report for dated futures modules.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent report clocks or financial state.
    fn futures_run_report(
        &self,
        _at: UnixNanos,
    ) -> anyhow::Result<Option<dated_futures_clearing::FuturesRunReport>> {
        Ok(None)
    }

    /// External cash event IDs owned by this module. Each must be unique
    /// across all transfer and tax schedules for the same venue.
    fn cash_event_ids(&self) -> Box<dyn Iterator<Item = &str> + '_> {
        Box::new(std::iter::empty())
    }

    /// Explicit simulation-clock deadlines, including those with no market data.
    /// Existing data-driven modules need not declare deadlines.
    fn scheduled_deadlines(&self) -> Vec<UnixNanos> {
        Vec::new()
    }

    /// Earliest outstanding runtime deadline, refreshed after each completed timestamp.
    /// A module must consume every due action at that timestamp before returning.
    fn next_dynamic_deadline(&self) -> Option<UnixNanos> {
        None
    }

    /// Configure optional portfolio sampling before account initialization and
    /// static timer registration. Existing modules need not implement it.
    ///
    /// # Errors
    /// Returns an error if it encounters incompatible run configuration or account registration.
    fn prepare_portfolio(
        &self,
        _portfolio: &Portfolio,
        _start: UnixNanos,
        _end: UnixNanos,
        _streaming: bool,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    /// Sample opening state after account initialization, before strategy start.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid opening valuation.
    fn open_portfolio(&self, _portfolio: &Portfolio, _at: UnixNanos) -> anyhow::Result<()> {
        Ok(())
    }

    /// Sample after venue modules have acknowledged all financial adjustments
    /// and after normal timestamp finalization. Called on timer-only timestamps too.
    ///
    /// # Errors
    /// Returns an error if it encounters missed sampling deadlines or invalid valuation evidence.
    fn sample_portfolio(&self, _portfolio: &Portfolio, _at: UnixNanos) -> anyhow::Result<()> {
        Ok(())
    }

    /// Pre-processes market data before matching engine processing.
    ///
    /// # Errors
    ///
    /// Returns an error if the module cannot accept the data.
    fn pre_process(&self, data: &Data) -> anyhow::Result<()>;

    /// Processes simulation logic at the given timestamp.
    ///
    /// Returns a complete batch of account balance adjustments, or indicates
    /// that the module is not ready.
    ///
    /// # Errors
    ///
    /// Returns an error if the module cannot process the exchange state.
    fn process(
        &self,
        ts_now: UnixNanos,
        ctx: &ExchangeContext,
    ) -> anyhow::Result<SimulationModuleResult>;

    /// Acknowledges the ordered application outcomes for a completed batch.
    ///
    /// This is called exactly once for every [`SimulationModuleResult::Completed`],
    /// including an empty batch.
    ///
    /// # Errors
    ///
    /// Returns an error if the outcomes do not match the pending completed batch or the module
    /// cannot record them. The exchange treats an acknowledgement failure as terminal until reset
    /// because account adjustments may already have been applied.
    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()>;

    /// Logs diagnostic information about the module's state.
    ///
    /// # Errors
    ///
    /// Returns an error if the module cannot produce its diagnostics.
    fn log_diagnostics(&self) -> anyhow::Result<()>;

    /// Resets the module to its initial state.
    ///
    /// # Errors
    ///
    /// Returns an error if the module cannot reset its state.
    fn reset(&self) -> anyhow::Result<()>;
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc};

    use rstest::rstest;

    use super::*;

    #[derive(Debug)]
    struct CountingModule {
        resets: Rc<Cell<u32>>,
    }

    impl SimulationModule for CountingModule {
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
            Ok(())
        }

        fn reset(&self) -> anyhow::Result<()> {
            self.resets.set(self.resets.get() + 1);
            Ok(())
        }
    }

    #[rstest]
    fn simulation_module_handle_from_rc_clones_shared_module() {
        let resets = Rc::new(Cell::new(0));
        let module: Rc<dyn SimulationModule> = Rc::new(CountingModule {
            resets: resets.clone(),
        });
        let handle = SimulationModuleHandle::from_rc(module);
        let cloned = handle.clone();

        handle.reset().unwrap();
        cloned.reset().unwrap();

        assert_eq!(resets.get(), 2);
        assert_eq!(
            format!("{handle:?}"),
            "SimulationModuleHandle(\"<dyn SimulationModule>\")"
        );
    }
}

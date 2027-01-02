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

//! Factory for creating sandbox execution clients.

use std::{any::Any, cell::RefCell, collections::BTreeMap, rc::Rc};

use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    clock::Clock,
    factories::{ClientConfig, SimulatedExecutionClientFactory},
    live::clock::LiveClock,
    messages::execution::bond::SandboxBondRoute,
};
use nautilus_execution::{client::core::ExecutionClientCore, models::fee::FeeModelHandle};
use nautilus_model::{
    financial::{FuturesClearingSession, PerpetualSettlement, TermsBook},
    identifiers::{ClientId, InstrumentId, TraderId},
    types::Money,
};

use crate::{
    config::SandboxExecutionClientConfig,
    execution::{FuturesMarginCheck, SandboxExecutionClient, funding::FundingSession},
};

impl ClientConfig for SandboxExecutionClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Factory for creating sandbox execution clients.
#[derive(Clone, Debug, Default)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(
        module = "nautilus_trader.adapters.sandbox",
        unsendable,
        from_py_object
    )
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.sandbox")
)]
pub struct SandboxExecutionClientFactory;

impl SandboxExecutionClientFactory {
    /// Creates a new [`SandboxExecutionClientFactory`] instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Bind one virtual RUB netting account to explicit perpetual funding events.
    #[must_use]
    pub fn with_perpetual_funding(self) -> ConfiguredSandboxExecutionClientFactory {
        ConfiguredSandboxExecutionClientFactory {
            fee_model_factory: None,
            bond_routes: Vec::new(),
            funding: Some(FundingSession::default()),
        }
    }

    /// Configure an isolated simulated bond wallet for native strategy commands.
    #[must_use]
    pub fn with_bond_routes(
        self,
        routes: Vec<SandboxBondRoute>,
    ) -> impl SimulatedExecutionClientFactory + Clone {
        ConfiguredSandboxExecutionClientFactory::for_bonds(routes)
    }

    /// Returns a factory using the runtime fee model factory, overriding `config.fee_model`.
    ///
    /// The function is called once per client and should return a fresh model
    /// handle to keep account-specific state isolated.
    #[must_use]
    pub const fn with_fee_model_factory(
        self,
        factory: fn() -> FeeModelHandle,
    ) -> impl SimulatedExecutionClientFactory + Clone {
        ConfiguredSandboxExecutionClientFactory {
            fee_model_factory: Some(factory),
            bond_routes: Vec::new(),
            funding: None,
        }
    }
}

impl SimulatedExecutionClientFactory for SandboxExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: Rc<RefCell<Cache>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        ConfiguredSandboxExecutionClientFactory {
            fee_model_factory: None,
            bond_routes: Vec::new(),
            funding: None,
        }
        .create(trader_id, name, config, cache)
    }

    fn name(&self) -> &'static str {
        "SANDBOX"
    }

    fn config_type(&self) -> &'static str {
        "SandboxExecutionClientConfig"
    }
}

#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(
        module = "nautilus_trader.adapters.sandbox",
        unsendable,
        from_py_object
    )
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.sandbox")
)]
/// Single-wallet sandbox factory with optional financial services.
pub struct ConfiguredSandboxExecutionClientFactory {
    fee_model_factory: Option<fn() -> FeeModelHandle>,
    bond_routes: Vec<SandboxBondRoute>,
    funding: Option<FundingSession>,
}

impl ConfiguredSandboxExecutionClientFactory {
    /// Check equity against held SPBFUT collateral in an isolated simulated wallet.
    /// Call after market and account updates and until pending liquidation completes.
    /// A breach locks submissions until the sandbox is reset.
    ///
    /// # Errors
    /// Returns an error if the session, wallet or valuation inputs are unsupported.
    pub fn process_futures_liquidations(
        &self,
        max_quote_age_ns: u64,
    ) -> anyhow::Result<FuturesMarginCheck> {
        self.funding
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing settlement session"))?
            .check_margin(max_quote_age_ns)
    }

    /// Apply a complete linear SPBFUT variation panel to one virtual RUB account.
    /// Returns signed changes by contract, or None for an identical replay.
    ///
    /// # Errors
    /// Returns an error if the panel is late, conflicting, incomplete or unsupported.
    pub fn apply_futures_clearing(
        &self,
        session: &FuturesClearingSession,
        terms: &TermsBook,
    ) -> anyhow::Result<Option<BTreeMap<InstrumentId, Money>>> {
        self.funding
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing settlement session"))?
            .clear(session, terms)
    }

    /// Post a sourced daily payment once. Returns the signed cash change or
    /// `None` if the identical fixing has already been applied.
    ///
    /// # Errors
    /// Returns an error if the session is inactive or persistent, the position changed
    /// after fixing, or the payment is invalid, premature or includes a dividend.
    pub fn apply_perpetual_funding(
        &self,
        row: &PerpetualSettlement,
    ) -> anyhow::Result<Option<Money>> {
        self.funding
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("funding not configured"))?
            .apply(row)
    }

    pub(crate) fn for_bonds(routes: Vec<SandboxBondRoute>) -> Self {
        Self {
            fee_model_factory: None,
            bond_routes: routes,
            funding: None,
        }
    }
}

impl SimulatedExecutionClientFactory for ConfiguredSandboxExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: Rc<RefCell<Cache>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let sandbox_config = config
            .as_any()
            .downcast_ref::<SandboxExecutionClientConfig>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for SandboxExecutionClientFactory. Expected SandboxExecutionClientConfig, was {config:?}",
                )
            })?
            .clone();

        let client_id = ClientId::from(name);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(LiveClock::default()));

        let core = ExecutionClientCore::new(
            trader_id,
            client_id,
            sandbox_config.venue,
            sandbox_config.oms_type,
            sandbox_config.account_id,
            sandbox_config.account_type,
            sandbox_config.base_currency,
            cache.clone(),
        );

        let mut client = match self.fee_model_factory {
            Some(factory) => SandboxExecutionClient::new_with_fee_model(
                core,
                sandbox_config,
                clock,
                cache,
                factory(),
            )?,
            None => SandboxExecutionClient::new(core, sandbox_config, clock, cache)?,
        };
        client.configure_bond_routes(&self.bond_routes)?;
        if let Some(funding) = &self.funding {
            funding.bind(&client)?;
        }
        Ok(Box::new(client))
    }

    fn name(&self) -> &'static str {
        SandboxExecutionClientFactory.name()
    }

    fn config_type(&self) -> &'static str {
        SandboxExecutionClientFactory.config_type()
    }
}

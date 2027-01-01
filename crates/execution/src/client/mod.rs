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

//! Execution client implementations for trading venue connectivity.

use std::{
    fmt::Debug,
    ops::{Deref, DerefMut},
};

use nautilus_common::messages::execution::{
    GenerateFillReports, GenerateOrderStatusReport, GenerateOrderStatusReports,
    GeneratePositionStatusReports,
};
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::OmsType,
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, Venue, VenueOrderId,
    },
    reports::{
        ExecutionFeeCorrectionDraft, ExecutionFillFact, ExecutionMassStatus, FillReport,
        OrderStatusReport, PositionStatusReport,
    },
};

pub mod core;

use nautilus_common::clients::ExecutionClient;

/// Wraps an [`ExecutionClient`], managing its lifecycle and providing access to the client.
pub struct ExecutionClientAdapter {
    pub(crate) client: Box<dyn ExecutionClient>,
    pub client_id: ClientId,
    pub venue: Venue,
    pub account_id: AccountId,
    pub oms_type: OmsType,
}

impl Deref for ExecutionClientAdapter {
    type Target = Box<dyn ExecutionClient>;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

impl DerefMut for ExecutionClientAdapter {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.client
    }
}

impl Debug for ExecutionClientAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(ExecutionClientAdapter))
            .field("client_id", &self.client_id)
            .field("venue", &self.venue)
            .field("account_id", &self.account_id)
            .field("oms_type", &self.oms_type)
            .finish()
    }
}

impl ExecutionClientAdapter {
    /// Creates a new [`ExecutionClientAdapter`] with the given client.
    #[must_use]
    pub fn new(client: Box<dyn ExecutionClient>) -> Self {
        let client_id = client.client_id();
        let venue = client.venue();
        let account_id = client.account_id();
        let oms_type = client.oms_type();

        Self {
            client,
            client_id,
            venue,
            account_id,
            oms_type,
        }
    }

    /// Connects the execution client to the venue.
    ///
    /// # Errors
    ///
    /// Returns an error if connection fails.
    pub async fn connect(&mut self) -> anyhow::Result<()> {
        self.client.connect().await
    }

    /// Disconnects the execution client from the venue.
    ///
    /// # Errors
    ///
    /// Returns an error if disconnection fails.
    pub async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.client.disconnect().await
    }

    /// Generates a single order status report.
    ///
    /// # Errors
    ///
    /// Returns an error if report generation fails.
    pub async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        self.client.generate_order_status_report(cmd).await
    }

    /// Generates multiple order status reports.
    ///
    /// # Errors
    ///
    /// Returns an error if report generation fails.
    pub async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.client.generate_order_status_reports(cmd).await
    }

    /// Generates fill reports based on execution results.
    ///
    /// # Errors
    ///
    /// Returns an error if fill report generation fails.
    pub async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        self.client.generate_fill_reports(cmd).await
    }

    /// Generates position status reports.
    ///
    /// # Errors
    ///
    /// Returns an error if generation fails.
    pub async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        self.client.generate_position_status_reports(cmd).await
    }

    /// Generates mass status for executions.
    ///
    /// # Errors
    ///
    /// Returns an error if status generation fails.
    pub async fn generate_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        let mass_status = self.client.generate_mass_status(lookback_mins).await?;
        self.validate_mass_status(mass_status)
    }

    /// Collects and scope-checks mass status after retained execution recovery.
    ///
    /// # Errors
    /// Returns an error if verification, collection or report identity checks fail.
    pub async fn generate_recovered_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        let mass_status = self
            .client
            .generate_recovered_mass_status(lookback_mins)
            .await?;
        self.validate_mass_status(mass_status)
    }

    /// Generates startup mass status with the configured reconciliation instrument scope.
    ///
    /// An empty scope includes all instruments.
    ///
    /// # Errors
    /// Returns an error if generation fails or the report identity does not match the client.
    pub async fn generate_startup_mass_status(
        &self,
        lookback_mins: Option<u64>,
        instrument_ids: &[InstrumentId],
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        let mass_status = self
            .client
            .generate_startup_mass_status(lookback_mins, instrument_ids)
            .await?;
        self.validate_mass_status(mass_status)
    }

    fn validate_mass_status(
        &self,
        mass_status: Option<ExecutionMassStatus>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        if let Some(mass_status) = &mass_status {
            anyhow::ensure!(
                mass_status.client_id == self.client_id,
                "Execution mass status client ID {} did not match source client {}",
                mass_status.client_id,
                self.client_id,
            );
            anyhow::ensure!(
                mass_status.account_id == self.account_id,
                "Execution mass status account ID {} did not match source account {}",
                mass_status.account_id,
                self.account_id,
            );
            anyhow::ensure!(
                mass_status.venue == self.venue,
                "Execution mass status venue {} did not match source venue {}",
                mass_status.venue,
                self.venue,
            );
        }

        Ok(mass_status)
    }

    /// Collect verified journal-scoped execution observations without claiming
    /// complete account reconciliation.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid facts, duplicate identities or observations
    /// outside the registered client's account and venue scope.
    pub async fn generate_retained_execution_facts(
        &self,
    ) -> anyhow::Result<Option<Vec<ExecutionFillFact>>> {
        let Some(facts) = self.client.generate_retained_execution_facts().await? else {
            return Ok(None);
        };
        let mut seen = std::collections::HashSet::with_capacity(facts.len());
        for fact in &facts {
            fact.validate()?;
            anyhow::ensure!(
                fact.account_id == self.account_id
                    && self.handles_order_venue(fact.instrument_id.venue),
                "retained execution {} outside registered client scope",
                fact.trade_id,
            );
            anyhow::ensure!(
                seen.insert((fact.account_id, fact.instrument_id, fact.trade_id)),
                "duplicate retained execution {}",
                fact.trade_id,
            );
        }
        Ok(Some(facts))
    }

    /// Refresh explicit broker correction evidence without accepting any
    /// executions. Scope-check the returned draft independently of the client.
    ///
    /// # Errors
    /// Returns an error if it encounters malformed or foreign correction evidence.
    pub async fn refresh_retained_execution_fee_correction(
        &self,
    ) -> anyhow::Result<Option<ExecutionFeeCorrectionDraft>> {
        let Some(draft) = self
            .client
            .refresh_retained_execution_fee_correction()
            .await?
        else {
            return Ok(None);
        };
        draft.validate()?;
        anyhow::ensure!(
            draft.client_id == self.client_id
                && draft.account_id == self.account_id
                && self.handles_order_venue(draft.instrument_id.venue),
            "fee correction outside registered client scope"
        );
        Ok(Some(draft))
    }

    /// Registers an external order for tracking by the execution client.
    ///
    /// This is called after reconciliation creates an external order, allowing the
    /// execution client to track it for subsequent events (e.g., cancellations).
    pub fn register_external_order(
        &self,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        ts_init: UnixNanos,
    ) {
        self.client.register_external_order(
            client_order_id,
            venue_order_id,
            instrument_id,
            strategy_id,
            ts_init,
        );
    }
}

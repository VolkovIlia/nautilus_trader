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

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc};

    use async_trait::async_trait;
    use futures::future::FutureExt;
    use nautilus_common::clients::ExecutionClient;
    use nautilus_core::{Params, UnixNanos};
    use nautilus_model::{
        accounts::AccountAny,
        enums::OmsType,
        identifiers::{AccountId, ClientId, InstrumentId, Venue},
        reports::ExecutionMassStatus,
        types::{AccountBalance, MarginBalance},
    };
    use rstest::rstest;

    use super::ExecutionClientAdapter;
    use crate::engine::stubs::StubExecutionClient;

    struct MassStatusClient {
        stub: StubExecutionClient,
        mass_status: ExecutionMassStatus,
        verification: Option<bool>,
        lookbacks: Rc<RefCell<Vec<Option<u64>>>>,
    }

    impl MassStatusClient {
        fn new(mass_status: ExecutionMassStatus, lookbacks: Rc<RefCell<Vec<Option<u64>>>>) -> Self {
            let stub = StubExecutionClient::new(
                ClientId::from("SIM"),
                AccountId::from("SIM-001"),
                Venue::from("SIM"),
                OmsType::Netting,
                None,
            );

            Self {
                stub,
                mass_status,
                verification: None,
                lookbacks,
            }
        }
    }

    #[async_trait(?Send)]
    impl ExecutionClient for MassStatusClient {
        fn is_connected(&self) -> bool {
            self.stub.is_connected()
        }

        fn client_id(&self) -> ClientId {
            self.stub.client_id()
        }

        fn account_id(&self) -> AccountId {
            self.stub.account_id()
        }

        fn venue(&self) -> Venue {
            self.stub.venue()
        }

        fn oms_type(&self) -> OmsType {
            self.stub.oms_type()
        }

        fn get_account(&self) -> Option<AccountAny> {
            self.stub.get_account()
        }

        fn generate_account_state(
            &self,
            balances: Vec<AccountBalance>,
            margins: Vec<MarginBalance>,
            reported: bool,
            ts_event: UnixNanos,
            info: Option<Params>,
        ) -> anyhow::Result<()> {
            self.stub
                .generate_account_state(balances, margins, reported, ts_event, info)
        }

        fn start(&mut self) -> anyhow::Result<()> {
            self.stub.start()
        }

        fn stop(&mut self) -> anyhow::Result<()> {
            self.stub.stop()
        }

        async fn verify_retained_financial_state(&self) -> anyhow::Result<bool> {
            assert!(self.lookbacks.borrow().is_empty());
            self.verification
                .ok_or_else(|| anyhow::anyhow!("wallet mismatch"))
        }

        async fn generate_mass_status(
            &self,
            lookback_mins: Option<u64>,
        ) -> anyhow::Result<Option<ExecutionMassStatus>> {
            self.lookbacks.borrow_mut().push(lookback_mins);

            Ok(Some(self.mass_status.clone()))
        }
    }

    #[rstest]
    #[case::matching_identity("SIM", "SIM-001", "SIM", None)]
    #[case::mismatched_client_id(
        "OTHER",
        "SIM-001",
        "SIM",
        Some("Execution mass status client ID OTHER did not match source client SIM")
    )]
    #[case::mismatched_account_id(
        "SIM",
        "OTHER-001",
        "SIM",
        Some("Execution mass status account ID OTHER-001 did not match source account SIM-001")
    )]
    #[case::mismatched_venue(
        "SIM",
        "SIM-001",
        "OTHER",
        Some("Execution mass status venue OTHER did not match source venue SIM")
    )]
    fn test_generate_mass_status_validates_identity_and_forwards_lookback(
        #[case] report_client_id: &str,
        #[case] report_account_id: &str,
        #[case] report_venue: &str,
        #[case] expected_error: Option<&str>,
        #[values(false, true)] startup: bool,
    ) {
        let mass_status = ExecutionMassStatus::new(
            ClientId::from(report_client_id),
            AccountId::from(report_account_id),
            Venue::from(report_venue),
            UnixNanos::from(42),
            None,
        );

        let lookbacks = Rc::new(RefCell::new(Vec::new()));
        let client = MassStatusClient::new(mass_status.clone(), Rc::clone(&lookbacks));
        let adapter = ExecutionClientAdapter::new(Box::new(client));

        let result = if startup {
            let scope = [InstrumentId::from("ETH-PERP.SIM")];
            adapter
                .generate_startup_mass_status(Some(23), &scope)
                .now_or_never()
        } else {
            adapter.generate_mass_status(Some(23)).now_or_never()
        }
        .expect("mass status stub should complete immediately");

        if let Some(expected_error) = expected_error {
            assert_eq!(result.unwrap_err().to_string(), expected_error);
        } else {
            assert_eq!(result.unwrap(), Some(mass_status));
        }

        assert_eq!(lookbacks.borrow().as_slice(), &[Some(23)]);
    }

    #[rstest]
    #[case::verified(Some(true), "SIM-001", true)]
    #[case::unsupported(Some(false), "SIM-001", true)]
    #[case::wrong_account(Some(true), "SIM-002", false)]
    #[case::mismatch(None, "SIM-001", false)]
    fn recovered_mass_status_requires_verification_before_collection(
        #[case] verification: Option<bool>,
        #[case] account: &str,
        #[case] accepted: bool,
    ) {
        let status = ExecutionMassStatus::new(
            ClientId::from("SIM"),
            AccountId::from(account),
            Venue::from("SIM"),
            UnixNanos::from(42),
            None,
        );
        let lookbacks = Rc::new(RefCell::new(Vec::new()));
        let mut client = MassStatusClient::new(status.clone(), Rc::clone(&lookbacks));
        client.verification = verification;
        let adapter = ExecutionClientAdapter::new(Box::new(client));
        let result = adapter
            .generate_recovered_mass_status(Some(17))
            .now_or_never()
            .unwrap();

        if accepted {
            assert_eq!(result.unwrap(), Some(status));
        } else if verification.is_none() {
            assert_eq!(
                result.unwrap_err().root_cause().to_string(),
                "wallet mismatch"
            );
        } else {
            assert!(result.unwrap_err().to_string().contains("account ID"));
        }

        if verification.is_none() {
            assert!(lookbacks.borrow().is_empty());
        } else {
            assert_eq!(lookbacks.borrow().as_slice(), &[Some(17)]);
        }
    }
}

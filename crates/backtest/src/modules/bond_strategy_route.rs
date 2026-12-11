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

//! Explicit evidence boundary for strategy-originated bond commands.

use nautilus_common::messages::execution::{CancelOrder, SubmitOrder};
use nautilus_core::UnixNanos;
use nautilus_model::{
    financial::{ExactMoney, PublishedBondQuote, ReservedBondOrder},
    identifiers::{ClientOrderId, InstrumentId},
    types::Price,
};
use rust_decimal::Decimal;

use super::dated_bond_settlement::NativeBondExecution;

/// A marketable reserved order (or slice) at a single executable price.
#[derive(Debug)]
pub struct BondExecutionCandidate<'a> {
    pub instrument: InstrumentId,
    pub client_order_id: ClientOrderId,
    pub reservation: &'a ReservedBondOrder,
    pub clean_price: Price,
    /// Exact native units requested for this fill, not the remaining order size.
    pub quantity: Decimal,
    pub now: UnixNanos,
}

/// Independently supplied settlement-date quote and fee ceiling.
#[derive(Clone, Debug)]
pub struct BondSubmissionEvidence {
    pub quote: PublishedBondQuote,
    pub fee_bound: ExactMoney,
    pub source_sha256: String,
}

/// A trusted point-in-time evidence source, configured before the backtest.
/// Implementations must not use future publications or synthesize missing
/// settlement terms. No broker interaction is authorized by this trait.
pub trait BondStrategyEvidence {
    /// Resolve quote and fee evidence visible when `RiskEngine` handles a submit.
    ///
    /// # Errors
    /// Returns an error when the evidence is absent or not applicable.
    fn submission(
        &self,
        command: &SubmitOrder,
        now: UnixNanos,
    ) -> anyhow::Result<BondSubmissionEvidence>;

    /// Explicit opt-in; existing manual providers are not inspected by the
    /// automatic scheduler, even when registered on an L3 venue.
    fn automatic_execution_enabled(&self) -> bool {
        false
    }

    /// Opt in to partial and successive price-level fills. Existing evidence
    /// providers remain full-fill only unless they support per-slice fees and IDs.
    fn partial_execution_enabled(&self) -> bool {
        false
    }

    /// Opt in to automatic execution using independently sourced settlement
    /// quote, fees and stable execution identities. None leaves the order open.
    /// The default preserves explicit/manual execution for existing providers.
    /// # Errors
    /// Returns an error when the evidence source detects invalid data.
    fn execution(
        &self,
        _candidate: &BondExecutionCandidate<'_>,
    ) -> anyhow::Result<Option<NativeBondExecution>> {
        Ok(None)
    }

    /// Provide the retained source digest for a cancellation command.
    ///
    /// # Errors
    /// Returns an error if cancellation evidence cannot be authenticated.
    fn cancellation(&self, command: &CancelOrder) -> anyhow::Result<String>;
}

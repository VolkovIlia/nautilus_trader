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

//! Client trait definitions for data and execution clients.
//!
//! Provides the core trait interfaces that define how clients interact with
//! data providers and execution venues.

mod data;
mod execution;

use std::{
    any::type_name,
    fmt::{Debug, Display},
};

pub use data::{DataClient, execute_bar_subscriptions, execute_instrument_subscriptions};
pub use execution::{
    DEFAULT_POSITION_RECONCILIATION_TOLERANCE, ExecutionClient, ExecutionReportTask,
    ExecutionStartupAccount, RetainedExecutionRecovery, UndispatchedOrderList,
    generate_mass_status,
};
use nautilus_model::identifiers::ClientId;

/// Startup operation for a private execution stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum PrivateStreamStage {
    /// Opening the order state stream.
    #[error("opening order stream")]
    OpenOrders,
    /// Opening the execution stream.
    #[error("opening trade stream")]
    OpenTrades,
    /// Opening the positions stream.
    #[error("opening positions stream")]
    OpenPositions,
    /// Opening the portfolio stream.
    #[error("opening portfolio stream")]
    OpenPortfolio,
    /// Verifying the order subscription.
    #[error("confirming order subscription")]
    ConfirmOrders,
    /// Verifying the trade subscription.
    #[error("confirming trade subscription")]
    ConfirmTrades,
    /// Receiving the initial positions.
    #[error("reading initial positions")]
    InitialPositions,
    /// Receiving the initial portfolio.
    #[error("reading initial portfolio")]
    InitialPortfolio,
}

/// Connection diagnostics safe to expose through engine errors.
///
/// Keep all text static. Provider messages and arbitrary error context may
/// contain credentials and must never be copied into a diagnostic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ClientConnectionIssue {
    /// A transport interruption or timeout during private stream startup.
    #[error("private stream interrupted while {0}")]
    PrivateStreamInterrupted(PrivateStreamStage),
    /// The subscription or its initial data could not be verified.
    #[error("private stream verification failed while {0}")]
    PrivateStreamVerification(PrivateStreamStage),
    /// The broker acknowledged the subscription without a required snapshot.
    #[error("missing private snapshot while {0}")]
    MissingPrivateSnapshot(PrivateStreamStage),
    /// An exchange timestamp exceeded the local wait budget.
    #[error("broker event exceeds clock skew limit: lead={lead_ns}ns, limit={limit_ms}ms")]
    BrokerClockSkew {
        /// Nanoseconds by which the event leads the local clock.
        lead_ns: u64,
        /// Configured maximum wait in milliseconds.
        limit_ms: u64,
    },
    /// The local clock moved backwards while waiting for an event.
    #[error("local clock regressed during broker event wait")]
    ClockRegressed,
    /// A securities transfer cannot establish option settlement.
    #[error("securities transfer cannot verify option expiration")]
    UnverifiedOptionTransfer,
    /// The broker reported an account operation that the client cannot reconcile.
    #[error("unrecognized account operation during reconciliation")]
    UnrecognizedAccountOperation,
    /// The broker changed the placement timestamp of an identified order.
    #[error("broker order date changed")]
    BrokerOrderDateChanged,
    /// Order identities changed between two otherwise reconciled opening histories.
    #[error("baseline broker order identities changed")]
    OpeningOrderIdentityChanged,
    /// A retained execution has no corresponding broker operation.
    #[error("broker operation missing for executed order")]
    MissingExecutionOperation,
    /// The broker balance or reservation disagrees with execution history.
    #[error("account balance or reservations disagree with executed operations")]
    ExecutionBalanceMismatch,
    /// The reference price is newer than the valuation timestamp.
    #[error("future-dated futures reference price")]
    FutureDatedReference,
    /// The quote used for initial margin is too old.
    #[error("stale futures quote for margin: age={age_ns}ns, limit={max_age_ns}ns")]
    StaleMarginQuote {
        /// Observed age in nanoseconds.
        age_ns: u64,
        /// Maximum quote age in nanoseconds.
        max_age_ns: u64,
    },
    /// No executable quote is available for margin valuation.
    #[error("no executable futures quote for margin")]
    MissingMarginQuote,
}

impl ClientConnectionIssue {
    /// Identifies a failed client, including only a typed diagnostic if present.
    #[must_use]
    pub fn describe_failure(client_id: ClientId, error: &anyhow::Error) -> String {
        match error.downcast_ref::<Self>() {
            Some(issue) => format!("{client_id} ({issue})"),
            None => client_id.to_string(),
        }
    }
}

#[inline(always)]
fn log_not_implemented<T>(client_id: ClientId, _cmd: &T) {
    log::warn!(
        "Handler not implemented: client {client_id}, command {}",
        type_name::<T>()
    );
}

/// Logs trusted command context without formatting the provider error.
///
/// Pass only public command metadata; omit credentials and free-form parameters.
/// Retains the error parameter for caller compatibility; its text is not logged.
#[inline(always)]
pub fn log_command_error<C: Debug, E: Display>(cmd: &C, _e: &E) {
    log::error!("Client command failed: {cmd:?}");
}

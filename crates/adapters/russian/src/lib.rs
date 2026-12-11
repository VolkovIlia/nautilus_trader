//! Direct Rust market-data access for MOEX ISS and T-Bank Invest REST.
//!
//! This initial implementation covers read-only historical intraday bars and T-Bank REST snapshots. It
//! includes a separate sandbox-only order RPC boundary, not a live ExecutionClient.
#![deny(unsafe_code)]

pub mod accounts;
pub mod calendar;
pub mod corrections;
pub mod history_cache;
pub mod history_recovery;
pub mod data;
pub mod execution;
pub mod execution_client;
pub mod financial_bridge;
pub mod financial_stream;
mod financial_inventory;
pub mod grpc;
pub mod market;
pub mod market_stream;
pub mod moex;
pub mod order_journal;
pub mod orders;
pub mod provider;
pub mod private_stream;
mod private_supervisor;
pub mod reports;
mod reconciliation;
mod recovery;
mod risk;
pub mod tbank;

mod automatic_recovery;
mod class_execution;
mod class_recovery;
mod common;
mod live_instruments;
mod lifecycle;
mod subscriptions;

pub use common::BarMapping;

#[cfg(feature = "python")]
pub mod python;

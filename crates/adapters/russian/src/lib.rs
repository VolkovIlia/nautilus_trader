//! Native MOEX ISS and T-Bank Invest market data, reconciliation, and execution.
#![deny(unsafe_code)]

pub mod accounts;
pub mod broker_report;
pub mod calendar;
pub mod corrections;
pub mod data;
pub mod execution;
pub mod execution_client;
pub mod financial_bridge;
mod financial_inventory;
pub mod financial_stream;
pub mod grpc;
pub mod history_cache;
pub mod history_recovery;
pub mod market;
pub mod market_stream;
pub mod moex;
pub mod order_journal;
pub mod orders;
pub mod private_stream;
mod private_supervisor;
pub mod production_cash;
pub mod provider;
mod reconciliation;
mod recovery;
pub mod reports;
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

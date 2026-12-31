//! Native MOEX ISS and T-Bank Invest market data, reconciliation, and execution.
//!
//! # Feature Flags
//!
//! - `arrow` enables Arrow serialization of MOEX futures and option settlements.
//! - `extension-module` builds the Python extension.
//! - `high-precision` enables the high-precision Nautilus numeric types and is enabled by default.
//! - `production-node` builds the native production cycle example with PostgreSQL cache support.
//! - `python` exposes the adapter bindings.
#![deny(unsafe_code)]

pub mod accounts;
pub mod broker_report;
pub mod calendar;
pub mod catalog;
pub mod corrections;
pub mod data;
pub mod execution;
pub mod execution_client;
pub mod financial_bridge;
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
pub mod production_cash;
pub mod production_risk;
pub mod provider;
pub mod reports;
pub mod tbank;

mod automatic_recovery;
mod bond_valuation;
mod bracket;
mod class_execution;
mod class_recovery;
mod command_outcomes;
mod common;
mod financial_inventory;
mod lifecycle;
mod live_instruments;
mod order_list;
mod private_supervisor;
mod production_bonds;
mod reconciliation;
mod recovery;
mod risk;
mod subscriptions;

pub use common::BarMapping;

#[cfg(feature = "python")]
pub mod python;

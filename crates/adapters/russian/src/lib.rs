//! Direct Rust market-data access for MOEX ISS and T-Bank Invest REST.
//!
//! This initial implementation covers read-only historical intraday bars and T-Bank REST snapshots. It
//! intentionally does not implement order execution or claim stream completeness.
#![deny(unsafe_code)]

pub mod data;
pub mod grpc;
pub mod market;
pub mod market_stream;
pub mod moex;
pub mod orders;
pub mod provider;
pub mod tbank;

mod common;
mod subscriptions;

pub use common::BarMapping;

#[cfg(feature = "python")]
pub mod python;

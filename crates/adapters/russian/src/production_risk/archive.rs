//! Retain the audited Moscow opening and the original operator limits across restarts.

use anyhow::Context;
use serde::{Deserialize, Serialize};

use super::{
    CashExposureLimits, ProductionAdmissionRisk, ProductionCashDayLimits, ProductionCashRisk,
};
use crate::{
    history_recovery::ProductionCashOpening, production_cash::ProductionCashHistoryAudit,
    tbank::evidence_digest,
};

const MAX_BYTES: usize = 1024 * 1024;

/// Complete daily cash limits for independent DAY orders on shares, funds and bonds.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CashTradingLimits {
    pub day: ProductionCashDayLimits,
    pub orders: CashAdmissionLimits,
}

/// Order and account caps retained together with the original daily floor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CashAdmissionLimits {
    pub exposure: CashExposureLimits,
    pub max_order_value_rub_nanos: i128,
    pub max_working_orders: usize,
    pub max_working_orders_per_instrument: usize,
}

impl CashAdmissionLimits {
    pub(crate) fn validate(self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.max_order_value_rub_nanos > 0,
            "invalid cash order value limit"
        );
        ProductionAdmissionRisk::validate_capacity(
            self.max_working_orders,
            self.max_working_orders_per_instrument,
            Some(self.exposure),
        )
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CashRiskArchive {
    version: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    orders: Option<CashAdmissionLimits>,
    profile: ProductionCashRisk,
    before: (u64, u64),
    after: (u64, u64),
    opening_digest: String,
}

impl ProductionCashHistoryAudit {
    // Match the history prefix even when new activity or a revaluation has occurred.
    fn cash_opening_digest(&self, opening: &ProductionCashOpening) -> anyhow::Result<String> {
        let start = opening.day_start_secs;
        let prior = |at: nautilus_core::UnixNanos| at.as_u64() / 1_000_000_000 < start;
        let opened = self
            .account
            .access
            .opened_at
            .context("missing account opening")?;
        anyhow::ensure!(prior(opened), "account opened after cash boundary");
        let mut executions = Vec::new();

        for row in &self.executions {
            let first = row.trades.first().context("missing execution trades")?;
            let before = prior(first.at);
            anyhow::ensure!(
                row.trades.iter().all(|trade| prior(trade.at) == before),
                "execution spans cash boundary"
            );

            if before {
                executions.push(row);
            }
        }
        let holdings = opening
            .holdings
            .iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        let bytes = serde_json::to_vec(&(
            opened.as_u64(),
            opening.cash_rub_nanos,
            holdings,
            executions,
            self.transfers
                .iter()
                .filter(|row| prior(row.at))
                .collect::<Vec<_>>(),
            self.bond_coupons
                .iter()
                .filter(|row| prior(row.at))
                .collect::<Vec<_>>(),
            self.dividends
                .iter()
                .filter(|row| prior(row.at))
                .collect::<Vec<_>>(),
        ))?;
        let principal = self
            .bond_principal
            .iter()
            .filter(|row| prior(row.at))
            .collect::<Vec<_>>();
        // Preserve the digest of historical archives without principal returns.
        if principal.is_empty() {
            return Ok(evidence_digest(&bytes));
        }
        Ok(evidence_digest(&serde_json::to_vec(&(
            2,
            evidence_digest(&bytes),
            principal,
        ))?))
    }

    /// Prepare a private profile from paired midnight audits and return its digest and archive.
    /// Keep the digest in a separate trusted store. The archive contains the broker account ID.
    ///
    /// # Errors
    /// Returns an error if the opening, limits or reconciled history are inconsistent.
    pub fn cash_risk_archive(
        &self,
        previous: &Self,
        opening: &ProductionCashOpening,
        limits: ProductionCashDayLimits,
        max_span_ns: u64,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        self.archive_profile(previous, opening, limits, max_span_ns, None)
    }

    /// Retain the audited daily floor and mandatory order, exposure and capacity limits.
    ///
    /// # Errors
    /// Returns an error if either audit, the opening or any operator limit is invalid.
    pub fn cash_trading_archive(
        &self,
        previous: &Self,
        opening: &ProductionCashOpening,
        limits: CashTradingLimits,
        max_span_ns: u64,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        limits.orders.validate()?;
        self.archive_profile(
            previous,
            opening,
            limits.day,
            max_span_ns,
            Some(limits.orders),
        )
    }

    fn archive_profile(
        &self,
        previous: &Self,
        opening: &ProductionCashOpening,
        limits: ProductionCashDayLimits,
        max_span_ns: u64,
        orders: Option<CashAdmissionLimits>,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        let profile = self.prepare_cash_risk(previous, opening, limits, max_span_ns)?;
        let bytes = serde_json::to_vec(&CashRiskArchive {
            version: if orders.is_some() { 2 } else { 1 },
            orders,
            profile,
            before: (
                previous.window.started_at.as_u64(),
                previous.window.received_at.as_u64(),
            ),
            after: (
                self.window.started_at.as_u64(),
                self.window.received_at.as_u64(),
            ),
            opening_digest: self.cash_opening_digest(opening)?,
        })?;
        anyhow::ensure!(bytes.len() <= MAX_BYTES, "cash risk archive too large");
        Ok((evidence_digest(&bytes), bytes))
    }

    /// Recover the original daily floor against a fresh same-day audit and opening inventory.
    /// Requires the independently retained digest and the same operator limits.
    /// Restoring a profile does not authorize submission.
    ///
    /// # Errors
    /// Returns an error if the archive is corrupt or the history, limits, account or day changed.
    pub fn restore_cash_risk(
        &self,
        opening: &ProductionCashOpening,
        limits: &ProductionCashDayLimits,
        archive: &[u8],
        digest: &str,
    ) -> anyhow::Result<ProductionCashRisk> {
        self.restore_profile(opening, limits, archive, digest, None)
    }

    /// Evaluate a complete trading archive without installing an execution policy.
    /// Include outstanding and proposed fees. The result cannot authorize an order.
    ///
    /// # Errors
    /// Returns an error if the archive, audit, opening, limits or fees are inconsistent.
    pub fn archived_cash_equity(
        &self,
        opening: &ProductionCashOpening,
        limits: &CashTradingLimits,
        archive: &[u8],
        digest: &str,
        fees_rub_nanos: i128,
    ) -> anyhow::Result<super::DailyCashEquity> {
        let profile = self.restore_trading_profile(opening, limits, archive, digest)?;
        self.daily_equity(&profile, fees_rub_nanos)
    }

    pub(crate) fn restore_trading_profile(
        &self,
        opening: &ProductionCashOpening,
        limits: &CashTradingLimits,
        archive: &[u8],
        digest: &str,
    ) -> anyhow::Result<ProductionCashRisk> {
        limits.orders.validate()?;
        self.restore_profile(opening, &limits.day, archive, digest, Some(limits.orders))
    }

    fn restore_profile(
        &self,
        opening: &ProductionCashOpening,
        limits: &ProductionCashDayLimits,
        archive: &[u8],
        digest: &str,
        orders: Option<CashAdmissionLimits>,
    ) -> anyhow::Result<ProductionCashRisk> {
        anyhow::ensure!(
            archive.len() <= MAX_BYTES && evidence_digest(archive) == digest,
            "cash risk archive digest mismatch"
        );
        let saved: CashRiskArchive =
            serde_json::from_slice(archive).context("invalid cash risk archive")?;
        let profile = saved.profile;
        let start = opening
            .day_start_secs
            .checked_mul(1_000_000_000)
            .context("invalid cash opening timestamp")?;
        anyhow::ensure!(
            saved.version == (if orders.is_some() { 2 } else { 1 })
                && saved.orders == orders
                && saved.before.0 <= saved.before.1
                && saved.before.1 < start
                && start <= saved.after.0
                && saved.after.0 <= saved.after.1
                && saved.after.1 - saved.before.0 <= 120_000_000_000
                && saved.after.1 < self.window.started_at.as_u64()
                && profile.day_start_secs == opening.day_start_secs
                && profile.day_start_secs == limits.day_start_secs
                && profile.broker_account == limits.broker_account
                && profile.strategy_id == limits.strategy_id
                && profile.max_daily_loss_rub_nanos == limits.max_daily_loss_rub_nanos
                && profile.limits == limits.limits
                && saved.opening_digest == self.cash_opening_digest(opening)?,
            "cash risk archive conflicts with audit or operator limits"
        );
        self.daily_equity(&profile, 0)?;
        Ok(profile)
    }
}

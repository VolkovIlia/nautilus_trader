//! Paired production cash audits at the next Moscow day boundary.

use std::time::Duration;

use anyhow::Context;
use nautilus_core::time::get_atomic_clock_realtime;

use super::TBankInstrumentUniverse;
use crate::{
    broker_report::{BrokerReportCoverage, BrokerReportTask, validate_tasks},
    history_recovery::ProductionCashOpening,
    production_cash::ProductionCashHistoryAudit,
    production_risk::CashTradingLimits,
    tbank::{Environment, TBankClient},
};

const SECOND: u64 = 1_000_000_000;
const DAY: u64 = 86_400;

struct CashRollover {
    start: u64,
    midnight: u64,
    end: u64,
}

impl CashRollover {
    fn new(day_start_secs: u64, max_span_ns: u64, now: u64) -> anyhow::Result<Self> {
        anyhow::ensure!(
            day_start_secs % DAY == 21 * 3600 && (2..=120 * SECOND).contains(&max_span_ns),
            "invalid Moscow midnight or cash rollover span"
        );
        let midnight = day_start_secs
            .checked_mul(SECOND)
            .context("cash rollover timestamp overflow")?;
        anyhow::ensure!(
            midnight > now && midnight - now <= DAY * SECOND,
            "cash rollover requires the next Moscow midnight"
        );
        let start = midnight - max_span_ns / 2;
        let end = start
            .checked_add(max_span_ns)
            .context("cash rollover deadline overflow")?;
        Ok(Self {
            start,
            midnight,
            end,
        })
    }

    fn remaining(&self, now: u64, previous: bool) -> anyhow::Result<u64> {
        let (start, end) = if previous {
            (self.start, self.midnight)
        } else {
            (self.midnight, self.end)
        };
        anyhow::ensure!(
            (start..end).contains(&now),
            "outside cash rollover read window"
        );
        Ok(end - now)
    }
}

fn check_reports(
    before: &BrokerReportCoverage,
    after: &BrokerReportCoverage,
) -> anyhow::Result<()> {
    before.require_complete()?;
    after.require_complete()?;
    anyhow::ensure!(
        before.matched_evidence_sha256 == after.matched_evidence_sha256
            && before.ready_reports == after.ready_reports
            && before.matched_trades == after.matched_trades
            && before.matched_orders == after.matched_orders
            && before.trade_commissions_rub_nanos == after.trade_commissions_rub_nanos,
        "broker reports changed across Moscow midnight"
    );
    Ok(())
}

impl TBankInstrumentUniverse {
    /// Wait for the next Moscow midnight and reconcile a quiet production account on both sides.
    /// The caller specifies UTC Unix seconds for that midnight and a span of at most 120 seconds.
    /// Each half bounds one complete audit including instrument verification. No orders or
    /// journals are touched. Returns both audits, the opening inventory and common RUB valuation.
    ///
    /// # Errors
    /// Returns an error if the requested day is not next, either read misses its window,
    /// or history, inventory and valuations cannot establish the opening.
    pub async fn audit_production_cash_rollover(
        &self,
        client: &TBankClient,
        account: &str,
        day_start_secs: u64,
        max_span_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<(
        ProductionCashHistoryAudit,
        ProductionCashHistoryAudit,
        ProductionCashOpening,
        i128,
    )> {
        self.cash_rollover(
            client,
            account,
            day_start_secs,
            max_span_ns,
            max_pages,
            None,
        )
        .await
    }

    /// Audit both sides of Moscow midnight with the same broker report tasks.
    /// Requires complete unchanged execution evidence across both reads.
    ///
    /// # Errors
    /// Returns an error if either audit fails, reports change or the opening
    /// valuation cannot be reconciled before the deadline.
    pub async fn audit_production_cash_rollover_with_reports(
        &self,
        client: &TBankClient,
        account: &str,
        day_start_secs: u64,
        max_span_ns: u64,
        max_pages: usize,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<(
        ProductionCashHistoryAudit,
        ProductionCashHistoryAudit,
        ProductionCashOpening,
        i128,
    )> {
        validate_tasks(client.environment(), account, tasks)?;
        self.cash_rollover(
            client,
            account,
            day_start_secs,
            max_span_ns,
            max_pages,
            Some(tasks),
        )
        .await
    }

    /// Reconcile both sides of Moscow midnight and encode the complete DAY risk archive.
    /// The caller retains the returned digest independently of the private account data.
    ///
    /// # Errors
    /// Returns an error if the requested limits or scope are invalid, either read
    /// misses its window or the two audits cannot establish the opening.
    pub async fn archive_production_cash_rollover(
        &self,
        client: &TBankClient,
        limits: CashTradingLimits,
        max_span_ns: u64,
        max_pages: usize,
        tasks: Option<&[BrokerReportTask]>,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        limits.orders.validate()?;
        let day = &limits.day;
        anyhow::ensure!(
            !day.strategy_id.is_external()
                && day.max_daily_loss_rub_nanos > 0
                && !day.limits.is_empty()
                && day
                    .limits
                    .iter()
                    .all(|(id, row)| self.positions.contains_key(id)
                        && row.max_order_units > 0
                        && row.max_position_units > 0),
            "invalid cash rollover trading scope"
        );

        if let Some(tasks) = tasks {
            validate_tasks(client.environment(), &day.broker_account, tasks)?;
        }
        let (previous, current, opening, _) = self
            .cash_rollover(
                client,
                &day.broker_account,
                day.day_start_secs,
                max_span_ns,
                max_pages,
                tasks,
            )
            .await?;
        current.cash_trading_archive(&previous, &opening, limits, max_span_ns)
    }

    async fn cash_rollover(
        &self,
        client: &TBankClient,
        account: &str,
        day_start_secs: u64,
        max_span_ns: u64,
        max_pages: usize,
        tasks: Option<&[BrokerReportTask]>,
    ) -> anyhow::Result<(
        ProductionCashHistoryAudit,
        ProductionCashHistoryAudit,
        ProductionCashOpening,
        i128,
    )> {
        anyhow::ensure!(
            client.environment() == Environment::Production,
            "production endpoint required"
        );
        Environment::Production.account_id(account)?;
        anyhow::ensure!((1..=100).contains(&max_pages), "invalid cash audit limits");
        let now = || get_atomic_clock_realtime().get_time_ns().as_u64();
        let window = CashRollover::new(day_start_secs, max_span_ns, now())?;
        self.check_position_scope()?;
        self.check_fx_environment(client)?;
        self.check_spot_inventory()?;

        // Use the wall clock again after each monotonic timer. Never carry a
        // missed read to another day or infer a valuation from the later cut.
        if let Some(wait) = window.start.checked_sub(now()) {
            tokio::time::sleep(Duration::from_nanos(wait)).await;
        }
        let remaining = window.remaining(now(), true)?;
        let (previous, evidence) = tokio::time::timeout(Duration::from_nanos(remaining), async {
            if let Some(tasks) = tasks {
                let (audit, coverage) = self
                    .audit_production_broker_reports(client, account, remaining, max_pages, tasks)
                    .await?;
                coverage.require_complete()?;
                Ok::<_, anyhow::Error>((audit, Some(coverage)))
            } else {
                let audit = self
                    .audit_production_cash_history(client, account, remaining, max_pages)
                    .await?;
                Ok((audit, None))
            }
        })
        .await
        .context("cash audit missed Moscow midnight")??;
        let wait = window.remaining(now(), true)?;
        tokio::time::sleep(Duration::from_nanos(wait)).await;
        let remaining = window.remaining(now(), false)?;
        let (current, opening) = tokio::time::timeout(Duration::from_nanos(remaining), async {
            if let Some(tasks) = tasks {
                let (current, opening, coverage) = self
                    .audit_production_cash_day_with_reports(
                        client, account, remaining, max_pages, tasks,
                    )
                    .await?;
                check_reports(
                    evidence.as_ref().context("missing prior report evidence")?,
                    &coverage,
                )?;
                Ok((current, opening))
            } else {
                self.audit_production_cash_day(client, account, remaining, max_pages)
                    .await
            }
        })
        .await
        .context("cash audit missed opening deadline")??;
        window.remaining(now(), false)?;
        anyhow::ensure!(
            opening.day_start_secs == day_start_secs
                && previous.window.started_at.as_u64() >= window.start
                && current.window.received_at.as_u64() < window.end,
            "cash audits outside requested rollover"
        );
        let value = current.opening_equity_rub_nanos(&previous, &opening, max_span_ns)?;
        Ok((previous, current, opening, value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    fn cash_rollover_requires_complete_unchanged_trade_evidence() {
        let complete = || BrokerReportCoverage {
            ready_reports: 1,
            matched_evidence_sha256: "first".to_owned(),
            ..Default::default()
        };
        let mut current = complete();
        check_reports(&complete(), &current).unwrap();
        current.pending_reports = 1;
        assert!(check_reports(&complete(), &current).is_err());
        current.pending_reports = 0;
        current.missing_trades = 1;
        assert!(check_reports(&current, &complete()).is_err());
        current.missing_trades = 0;
        current.matched_evidence_sha256 = "revised".to_owned();
        assert!(check_reports(&complete(), &current).is_err());
        current.matched_evidence_sha256.clear();
        assert!(check_reports(&current, &current).is_err());
    }

    #[rstest::rstest]
    fn cash_rollover_bounds_each_read_at_nanosecond_precision() {
        let day = DAY + 21 * 3600;
        let midnight = day * SECOND;
        let window = CashRollover::new(day, 11, midnight - DAY * SECOND).unwrap();
        assert_eq!(window.remaining(midnight - 5, true).unwrap(), 5);
        assert_eq!(window.remaining(midnight - 1, true).unwrap(), 1);
        assert!(window.remaining(midnight - 6, true).is_err());
        assert!(window.remaining(midnight, true).is_err());
        assert!(window.remaining(midnight - 1, false).is_err());
        assert_eq!(window.remaining(midnight, false).unwrap(), 6);
        assert_eq!(window.remaining(midnight + 5, false).unwrap(), 1);
        assert!(window.remaining(midnight + 6, false).is_err());
    }

    #[rstest::rstest]
    fn cash_rollover_refuses_missed_days_unbounded_spans_and_overflow() {
        let day = DAY + 21 * 3600;
        let midnight = day * SECOND;
        let now = midnight - 1;
        assert!(CashRollover::new(day, 120 * SECOND, now).is_ok());
        assert!(CashRollover::new(day, 120 * SECOND + 1, now).is_err());
        assert!(CashRollover::new(day, 1, now).is_err());
        assert!(CashRollover::new(day, 0, now).is_err());
        assert!(CashRollover::new(day, SECOND, midnight).is_err());
        assert!(CashRollover::new(day + DAY, SECOND, now).is_err());
        assert!(CashRollover::new(day + 1, SECOND, now).is_err());
        assert!(CashRollover::new(u64::MAX / DAY * DAY - 3 * 3600, SECOND, now).is_err());
    }
}

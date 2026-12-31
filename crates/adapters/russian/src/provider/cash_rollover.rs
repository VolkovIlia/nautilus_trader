//! Paired production cash audits at the next Moscow day boundary.

use std::time::Duration;

use anyhow::Context;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::{identifiers::InstrumentId, types::Currency};
use rust_decimal::Decimal;
use serde::Serialize;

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

/// Static whole-lot ceilings before cash, inventory, fee and price checks.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CashLotLimits {
    pub instrument_id: InstrumentId,
    pub lot_size: u32,
    pub max_order_lots: i64,
    pub max_position_lots: i64,
}

/// Local preparation for two half-open audit windows in UTC Unix nanoseconds.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CashRolloverPlan {
    pub start_ns: u64,
    pub midnight_ns: u64,
    pub end_ns: u64,
    /// Operator selections in provider order, excluding reconciliation-only listings.
    pub instruments: Vec<CashLotLimits>,
}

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

    fn rollover_window(
        &self,
        client: &TBankClient,
        account: &str,
        day_start_secs: u64,
        max_span_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<CashRollover> {
        anyhow::ensure!(
            client.environment() == Environment::Production,
            "production endpoint required"
        );
        Environment::Production.account_id(account)?;
        anyhow::ensure!((1..=100).contains(&max_pages), "invalid cash audit limits");
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        let window = CashRollover::new(day_start_secs, max_span_ns, now)?;
        self.check_position_scope()?;
        self.check_fx_environment(client)?;
        self.check_spot_inventory()?;
        self.check_rollover_terms(&window, now)?;
        Ok(window)
    }

    fn check_rollover_limits(
        &self,
        client: &TBankClient,
        limits: &CashTradingLimits,
        tasks: Option<&[BrokerReportTask]>,
    ) -> anyhow::Result<()> {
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
        Ok(())
    }

    fn check_rollover_terms(&self, window: &CashRollover, now: u64) -> anyhow::Result<()> {
        let book = self.current_book();
        let start = window.start.max(now);
        window.remaining(start, true)?;

        for mapping in self.mappings() {
            let terms = book.require_coverage(
                mapping.instrument,
                start.into(),
                window.end.into(),
                now.into(),
            )?;
            anyhow::ensure!(
                mapping.lot_size > 0
                    && terms.iter().all(|row| {
                        row.money.currency == Currency::RUB()
                            && row.money.lot_size == Decimal::from(mapping.lot_size)
                    }),
                "cash rollover lot or settlement currency conflicts with published terms"
            );
        }
        Ok(())
    }

    /// Check the next Moscow rollover locally without waiting or contacting the broker.
    /// A zero whole-lot ceiling is reported explicitly. Unit limits remain unchanged.
    ///
    /// # Errors
    /// Returns an error if the policy, report scope, inventory or audit bounds are invalid.
    pub fn production_cash_rollover_plan(
        &self,
        client: &TBankClient,
        limits: &CashTradingLimits,
        max_span_ns: u64,
        max_pages: usize,
        tasks: Option<&[BrokerReportTask]>,
    ) -> anyhow::Result<CashRolloverPlan> {
        self.check_rollover_limits(client, limits, tasks)?;
        let day = &limits.day;
        let window = self.rollover_window(
            client,
            &day.broker_account,
            day.day_start_secs,
            max_span_ns,
            max_pages,
        )?;
        let mut instruments = Vec::with_capacity(day.limits.len());

        for mapping in self.mappings() {
            let Some(limit) = day.limits.get(&mapping.instrument) else {
                continue;
            };
            let lot = i64::from(mapping.lot_size);
            instruments.push(CashLotLimits {
                instrument_id: mapping.instrument,
                lot_size: mapping.lot_size,
                max_order_lots: limit.max_order_units / lot,
                max_position_lots: limit.max_position_units / lot,
            });
        }
        Ok(CashRolloverPlan {
            start_ns: window.start,
            midnight_ns: window.midnight,
            end_ns: window.end,
            instruments,
        })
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
        self.check_rollover_limits(client, &limits, tasks)?;
        let day = &limits.day;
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
        let window =
            self.rollover_window(client, account, day_start_secs, max_span_ns, max_pages)?;
        let now = || get_atomic_clock_realtime().get_time_ns().as_u64();

        // Use the wall clock again after each monotonic timer. Never carry a
        // missed read to another day or infer a valuation from the later cut.
        if let Some(wait) = window.start.checked_sub(now()) {
            tokio::time::sleep(Duration::from_nanos(wait)).await;
        }
        // The provider may have been refreshed while waiting for the audit window.
        self.check_rollover_terms(&window, now())?;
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
    fn rollover_plan_uses_only_visible_terms_across_both_reads() {
        use std::sync::Arc;

        use nautilus_model::financial::{DatedTerms, TermsBook};

        use crate::provider::{InstrumentFamily, tests::listing};

        let mut provider = TBankInstrumentUniverse::from_listings(
            &[(InstrumentFamily::Share, listing())],
            10_u64.into(),
        )
        .unwrap();
        let window = CashRollover {
            start: 20,
            midnight: 30,
            end: 40,
        };
        let mut prior = provider.book.ordered_versions().remove(0);
        provider.check_rollover_terms(&window, 10).unwrap();
        assert!(provider.check_rollover_terms(&window, 30).is_err());
        let mut next = prior.clone();
        prior.effective_to = Some(30_u64.into());
        next.id = "next".into();
        next.effective_from = 30_u64.into();
        next.available_at = 15_u64.into();
        let install = |provider: &mut TBankInstrumentUniverse, next: &DatedTerms| {
            provider.book = Arc::new(TermsBook::new(vec![prior.clone(), next.clone()]).unwrap());
        };
        install(&mut provider, &next);
        assert!(provider.check_rollover_terms(&window, 14).is_err());
        provider.check_rollover_terms(&window, 15).unwrap();
        next.money.lot_size = Decimal::ONE;
        install(&mut provider, &next);
        assert!(provider.check_rollover_terms(&window, 15).is_err());
        next.money = prior.money;
        next.money.currency = Currency::USD();
        install(&mut provider, &next);
        assert!(provider.check_rollover_terms(&window, 15).is_err());
    }

    #[rstest::rstest]
    fn rollover_rejects_uncovered_opening_even_when_current_terms_are_valid() {
        use std::sync::Arc;

        use nautilus_model::financial::TermsBook;

        use crate::provider::{InstrumentFamily, tests::listing};

        let mut provider = TBankInstrumentUniverse::from_listings(
            &[(InstrumentFamily::Share, listing())],
            10_u64.into(),
        )
        .unwrap();
        let window = CashRollover {
            start: 20,
            midnight: 30,
            end: 40,
        };
        let mut terms = provider.book.ordered_versions().remove(0);
        terms.effective_to = Some(window.end.into());
        provider.book = Arc::new(TermsBook::new(vec![terms.clone()]).unwrap());
        provider.check_rollover_terms(&window, 10).unwrap();
        provider.check_rollover_terms(&window, 29).unwrap();
        terms.effective_to = Some((window.end - 1).into());
        provider.book = Arc::new(TermsBook::new(vec![terms]).unwrap());
        assert!(provider.check_rollover_terms(&window, 10).is_err());
        assert!(provider.check_rollover_terms(&window, 29).is_err());
    }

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

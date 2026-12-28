//! Read-only comparison of sandbox wallet, operation and journal evidence.

use std::collections::HashMap;

use anyhow::Context;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use serde_json::Value;

use super::{ReconciledSpotHistory, ReplayScope, spot_ledger};
use crate::{
    accounts::unencumbered_cash_balance,
    execution_client::TBankSandboxExecutionConfig,
    order_journal::OrderJournal,
    provider::VerifiedInstrument,
    reconciliation::{account_operations, active_requests, bounded_sandbox_audit},
    reports::SandboxCommissionAudit,
    tbank::{Environment, TBankClient},
};

/// Three independent RUB balances on a quiet sandbox share or fund account.
/// The order projection uses posted consideration with the fees retained on
/// local terminal orders. None of these values authorizes a cash adjustment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxCashAudit {
    pub wallet_rub_nanos: i128,
    pub operations_rub_nanos: i128,
    pub orders_rub_nanos: i128,
    pub journal_has_conflict: bool,
    pub commissions: Vec<SandboxCommissionAudit>,
}

impl SandboxCashAudit {
    /// Whether both totals and every individual commission agree.
    /// The journal can still be quarantined for other reasons.
    #[must_use]
    pub fn amounts_match(&self) -> bool {
        self.wallet_rub_nanos == self.operations_rub_nanos
            && self.operations_rub_nanos == self.orders_rub_nanos
            && self
                .commissions
                .iter()
                .all(|row| row.order_fee_rub_nanos == row.posted_fee_rub_nanos)
    }
}

impl TBankSandboxExecutionConfig {
    /// Compare cash across the entire sandbox journal without applying corrections.
    /// Requires a stopped node, a retained opening history and no active orders.
    ///
    /// # Errors
    /// Returns an error if the journal, listings, trades or custody are incomplete,
    /// the broker reads are unstable, or an operation cannot be attributed.
    pub async fn audit_cash_balance(&self) -> anyhow::Result<SandboxCashAudit> {
        bounded_sandbox_audit(self.max_age_ns, Box::pin(self.read_cash_balance())).await
    }

    async fn read_cash_balance(&self) -> anyhow::Result<SandboxCashAudit> {
        let config = &self.reconciliation;
        let account = &config.broker_account;
        let journal = OrderJournal::read_scoped(&config.journal_path, account, None)?;
        let opening = journal
            .rest_spot_baseline()
            .context("missing sandbox opening history")?;
        anyhow::ensure!(
            (1..=100).contains(&config.max_operation_pages)
                && journal.unconfirmed_replacement().is_none(),
            "invalid sandbox cash audit limits or pending replacement"
        );
        let client = TBankClient::new(
            Environment::Sandbox,
            config.token.clone(),
            config.timeout_secs,
        )?;
        let inventory = || async {
            client.account_no_stops(account).await?;
            anyhow::ensure!(
                active_requests(&client, account).await?.is_empty(),
                "working sandbox orders"
            );
            let observation = client
                .account_observation(account, &config.instruments)
                .await?;
            let withdrawal = client.account_withdrawal(account).await?;
            Ok::<_, anyhow::Error>((observation, withdrawal))
        };
        let (before, left) = inventory().await?;
        let read = || async {
            let at = get_atomic_clock_realtime().get_time_ns();
            let mut rows = account_operations(
                &client,
                account,
                opening.opened_at,
                at,
                config.max_operation_pages,
            )
            .await?;
            // Pagination order may vary. Compare the full records, including debit
            // IDs and timestamps that are not retained in the projected totals.
            rows.sort_unstable_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
            Ok::<_, anyhow::Error>((at, get_atomic_clock_realtime().get_time_ns(), rows))
        };
        let (at, end, first) = read().await?;
        let (through, finish, repeated) = read().await?;
        anyhow::ensure!(
            first == repeated,
            "sandbox operation evidence changed between reads"
        );
        drop(repeated);
        let (ledger, fees) = audit_history(&journal, opening, &config.instruments, at, first)?;
        let (after, right) = inventory().await?;
        verify_audit_sequence([
            left.window.received_at,
            at,
            end,
            through,
            finish,
            after.positions_window.started_at,
        ])?;
        after.verify_positions(&ledger.positions)?;
        unencumbered_cash_balance(
            &before,
            &left,
            &after,
            &right,
            get_atomic_clock_realtime().get_time_ns(),
            self.max_age_ns,
        )?;
        let (wallet, _) = after.recovery_cash_components()?;
        project(
            wallet.amount_nanos,
            ledger.cash_nanos,
            journal.execution_conflict().is_some(),
            fees,
        )
    }
}

fn verify_audit_sequence(times: [UnixNanos; 6]) -> anyhow::Result<()> {
    anyhow::ensure!(
        times.is_sorted(),
        "sandbox history reads outside account observation interval"
    );
    Ok(())
}

fn project(
    wallet_rub_nanos: i128,
    operations_rub_nanos: i128,
    journal_has_conflict: bool,
    commissions: Vec<SandboxCommissionAudit>,
) -> anyhow::Result<SandboxCashAudit> {
    let orders_rub_nanos = commissions
        .iter()
        .try_fold(operations_rub_nanos, |cash, row| {
            let difference = row
                .posted_fee_rub_nanos
                .checked_sub(row.order_fee_rub_nanos)?;
            cash.checked_add(difference)
        })
        .context("sandbox order cash projection overflow")?;
    Ok(SandboxCashAudit {
        wallet_rub_nanos,
        operations_rub_nanos,
        orders_rub_nanos,
        journal_has_conflict,
        commissions,
    })
}

fn audit_history(
    journal: &OrderJournal,
    opening: &ReconciledSpotHistory,
    instruments: &[VerifiedInstrument],
    at: UnixNanos,
    rows: Vec<Value>,
) -> anyhow::Result<(ReconciledSpotHistory, Vec<SandboxCommissionAudit>)> {
    anyhow::ensure!(opening.as_of <= at, "opening history is in the future");
    let mut prefix = Vec::new();
    let mut trades = HashMap::new();
    let mut debits = HashMap::new();

    for row in &rows {
        if crate::lifecycle::timestamp(&row["date"])? <= opening.as_of {
            prefix.push(row.clone());
            continue;
        }

        match row["type"].as_str() {
            Some("OPERATION_TYPE_BUY" | "OPERATION_TYPE_SELL") => {
                let id = row["id"].as_str().context("missing sandbox trade ID")?;
                anyhow::ensure!(
                    trades.insert(id, row).is_none(),
                    "duplicate sandbox execution"
                );
            }
            Some("OPERATION_TYPE_BROKER_FEE") => {
                let parent = row["parentOperationId"]
                    .as_str()
                    .context("missing sandbox fee parent")?;
                anyhow::ensure!(
                    debits.insert(parent, row).is_none(),
                    "duplicate sandbox fee"
                );
            }
            _ => anyhow::bail!("unexpected non-trade operation after sandbox opening"),
        }
    }
    let ledger = |through, operations| {
        spot_ledger(
            journal.account(),
            opening.opened_at,
            through,
            operations,
            instruments,
            ReplayScope::Spot,
        )
    };
    opening.verify_replay(&ledger(opening.as_of, prefix)?)?;
    let listings: HashMap<_, _> = instruments
        .iter()
        .map(|v| (v.manifest.mapping.instrument, v))
        .collect();
    let mut fees = Vec::new();

    for request in journal.requests() {
        let order = journal.order(request).context("missing sandbox order")?;
        let obs = journal
            .latest(request)
            .context("missing sandbox observation")?;
        anyhow::ensure!(obs.status.is_terminal(), "nonterminal sandbox order");
        anyhow::ensure!(
            obs.observed_at <= at,
            "sandbox observation after history cutoff"
        );

        if obs.lots_executed == 0 {
            continue;
        }
        let id = obs.venue_order_id.as_str();
        let operation = trades
            .remove(id)
            .context("missing retained sandbox trade")?;
        let listing = listings
            .get(&order.instrument())
            .context("missing sandbox listing")?;
        let (audit, _) = journal.audit_sandbox_execution(
            request,
            listing,
            operation.clone(),
            debits.remove(id),
        )?;
        fees.push(audit);
    }
    anyhow::ensure!(
        trades.is_empty() && debits.is_empty(),
        "unattributed sandbox execution or debit"
    );
    Ok((ledger(at, rows)?, fees))
}

#[cfg(test)]
mod tests {
    use nautilus_model::reports::FillCommission;
    use serde_json::json;

    use super::*;

    fn fee(order: i128, posted: i128) -> SandboxCommissionAudit {
        SandboxCommissionAudit {
            client_order_id: "client".into(),
            venue_order_id: "venue".into(),
            instrument_id: "SBER.MOEX".into(),
            order_fee_rub_nanos: order,
            posted_fee_rub_nanos: posted,
            journal_has_conflict: true,
            execution_facts: Vec::new(),
        }
    }

    #[rstest::rstest]
    fn rejects_clock_regression_at_each_history_boundary() {
        let times = [1, 2, 3, 4, 5, 6].map(UnixNanos::from);
        verify_audit_sequence(times).unwrap();
        verify_audit_sequence([1.into(); 6]).unwrap();

        for index in 1..times.len() {
            let mut out_of_order = times;
            out_of_order.swap(index - 1, index);
            assert!(verify_audit_sequence(out_of_order).is_err());
        }
    }

    #[rstest::rstest]
    fn detects_offsetting_errors_and_preserves_quarantine() {
        let audit = project(100, 100, true, vec![fee(500, 1000), fee(1000, 500)]).unwrap();
        assert_eq!(audit.orders_rub_nanos, 100);
        assert!(!audit.amounts_match());
        let exact = project(100, 100, true, vec![fee(500, 500)]).unwrap();
        assert!(exact.amounts_match());
        assert!(exact.journal_has_conflict);
    }

    #[rstest::rstest]
    fn projects_exact_order_fees_and_checks_overflow() {
        let audit = project(2000, 1000, true, vec![fee(7_830_500, 7_831_000)]).unwrap();
        assert_eq!(audit.orders_rub_nanos, 1500);
        assert!(!audit.amounts_match());
        assert!(!project(2000, 1000, false, vec![]).unwrap().amounts_match());
        assert!(project(0, i128::MAX, true, vec![fee(1, 2)]).is_err());
    }

    #[rstest::rstest]
    #[case::full("EXECUTION_REPORT_STATUS_FILL", 2, -2_001_000_000_000)]
    #[case::cancelled_remainder("EXECUTION_REPORT_STATUS_CANCELLED", 1, -1_001_000_000_000)]
    fn joins_terminal_order_to_trade_and_independent_debit(
        #[case] status: &str,
        #[case] lots: i64,
        #[case] expected: i128,
    ) {
        let units = lots * 10;
        let dir = tempfile::tempdir().unwrap();
        let mut journal = OrderJournal::create(&dir.path().join("orders"), "account").unwrap();
        let (listing, _) = crate::orders::tests::fixture();
        let instruments = &[listing];
        let opening = spot_ledger(
            "account",
            1.into(),
            10.into(),
            vec![],
            instruments,
            ReplayScope::Spot,
        )
        .unwrap();
        let order = crate::orders::tests::prepared();
        let observation = crate::orders::BrokerOrderObservation::decode(
            &order,
            json!({
                "orderId":"venue", "orderRequestId":order.request_id().to_string(),
                "instrumentUid":"uid", "executionReportStatus":status,
                "lotsRequested":"2", "lotsExecuted":lots.to_string(), "direction":"ORDER_DIRECTION_BUY",
                "orderType":"ORDER_TYPE_LIMIT", "stages":[],
                "executedCommission":{"currency":"rub","units":"1"}
            }),
            20.into(),
        )
        .unwrap();
        journal.admit_submit(order.clone()).unwrap();
        journal.observe(observation.clone()).unwrap();
        let at = "1970-01-01T00:00:00.000000012Z";
        let trade = json!({
            "id":"venue", "brokerAccountId":"account", "date":at, "instrumentUid":"uid",
            "positionUid":"pos", "state":"OPERATION_STATE_EXECUTED", "type":"OPERATION_TYPE_BUY",
            "quantity":"20", "quantityDone":units.to_string(),"quantityRest":(20-units).to_string(),
            "commission":{"currency":"rub","units":"-1","nano":-1},
            "payment":{"currency":"rub","units":(-100*units).to_string()},
            "tradesInfo":{"trades":[{"num":"trade","date":at,"quantity":units.to_string(),"price":{"currency":"rub","units":"100"}}]}
        });
        let debit = json!({
            "id":"fee", "brokerAccountId":"account", "date":at, "parentOperationId":"venue",
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BROKER_FEE",
            "payment":trade["commission"]
        });
        let error = audit_history(
            &journal,
            &opening,
            instruments,
            19.into(),
            vec![debit.clone(), trade.clone()],
        )
        .unwrap_err();
        assert!(error.to_string().contains("after history cutoff"));
        let read = |rows| audit_history(&journal, &opening, instruments, 20.into(), rows);
        assert!(read(vec![trade.clone()]).is_err());
        let (ledger, fees) = read(vec![debit.clone(), trade.clone()]).unwrap();
        assert_eq!(fees.len(), 1);
        assert_eq!(fees[0].execution_facts.len(), 1);
        let fact = &fees[0].execution_facts[0];
        assert_eq!(fact.ts_init, UnixNanos::from(20));
        assert_eq!(fact.commission, FillCommission::Unknown);
        assert!(journal.matched_costs(observation.request_id).is_none());
        assert!(journal.stages(observation.request_id).unwrap().is_empty());
        assert_eq!(ledger.cash_nanos, expected - 1);
        let audit = project(ledger.cash_nanos, ledger.cash_nanos, false, fees).unwrap();
        assert_eq!(audit.orders_rub_nanos, expected);
        assert!(!audit.amounts_match());

        let mut confirmed = trade.clone();
        let mut posted = debit.clone();
        confirmed["commission"]["nano"] = json!(0);
        posted["payment"] = confirmed["commission"].clone();
        let request = observation.request_id;
        let (pending, stages) = journal
            .audit_sandbox_execution(request, &instruments[0], confirmed.clone(), Some(&posted))
            .unwrap();
        assert_eq!(
            pending.execution_facts,
            audit.commissions[0].execution_facts
        );
        let matched = crate::reports::match_terminal_costs(
            &order,
            &observation,
            &stages,
            &instruments[0],
            confirmed.clone(),
        )
        .unwrap();
        let disputed_cut = (trade.clone(), Some(debit.clone()));
        let matched_cut = (confirmed.clone(), Some(posted.clone()));
        let retain = |journal: &mut OrderJournal, first, second| {
            journal.retain_disputed_sandbox_trades(request, &instruments[0], first, second)
        };
        assert!(retain(&mut journal, disputed_cut.clone(), &matched_cut).is_err());
        assert!(retain(&mut journal, matched_cut.clone(), &matched_cut).is_err());
        assert!(journal.stages(request).unwrap().is_empty());
        retain(&mut journal, disputed_cut.clone(), &disputed_cut).unwrap();
        drop(journal);
        let mut journal = OrderJournal::reopen(&dir.path().join("orders"), "account").unwrap();
        assert_eq!(journal.complete_execution_prefix(request).unwrap(), stages);
        assert!(journal.matched_costs(request).is_none());
        let before = std::fs::read(dir.path().join("orders")).unwrap();
        retain(&mut journal, disputed_cut.clone(), &disputed_cut).unwrap();
        assert_eq!(std::fs::read(dir.path().join("orders")).unwrap(), before);
        journal.retain_costs(request, matched).unwrap();
        assert!(retain(&mut journal, disputed_cut.clone(), &disputed_cut).is_err());

        let (settled, _) = journal
            .audit_sandbox_execution(request, &instruments[0], confirmed, Some(&posted))
            .unwrap();
        assert!(
            settled.execution_facts[0]
                .clone()
                .into_final_report()
                .is_ok()
        );
        let (disputed, _) = journal
            .audit_sandbox_execution(request, &instruments[0], trade, Some(&debit))
            .unwrap();
        assert_eq!(disputed.execution_facts, pending.execution_facts);
        assert!(journal.matched_costs(request).is_some());
    }

    #[rstest::rstest]
    fn replay_requires_unchanged_opening_and_attributed_trades() {
        let dir = tempfile::tempdir().unwrap();
        let journal = OrderJournal::create(&dir.path().join("orders"), "account").unwrap();
        let (listing, _) = crate::orders::tests::fixture();
        let instruments = &[listing];
        let deposit = json!({
            "id":"deposit", "brokerAccountId":"account", "date":"1970-01-01T00:00:00.000000002Z",
            "type":"OPERATION_TYPE_INPUT", "state":"OPERATION_STATE_EXECUTED",
            "payment":{"currency":"rub","units":"1000"}
        });
        let opening = spot_ledger(
            "account",
            1.into(),
            10.into(),
            vec![deposit.clone()],
            instruments,
            ReplayScope::Spot,
        )
        .unwrap();
        let read = |rows| audit_history(&journal, &opening, instruments, 20.into(), rows);
        assert!(read(vec![deposit.clone()]).unwrap().1.is_empty());
        let mut changed = deposit.clone();
        changed["payment"]["units"] = json!("999");
        assert!(read(vec![changed]).is_err());
        let trade = json!({"id":"unknown", "date":"1970-01-01T00:00:00.000000012Z", "type":"OPERATION_TYPE_BUY"});
        assert!(
            read(vec![deposit, trade])
                .unwrap_err()
                .to_string()
                .contains("unattributed")
        );
    }
}

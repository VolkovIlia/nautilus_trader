//! Converged custody and RUB wallet observations for shares, funds and bonds.

use std::{path::Path, time::Duration};

use nautilus_core::{Params, UUID4};
use nautilus_model::{
    enums::AccountType,
    events::AccountState,
    identifiers::ClientId,
    instruments::InstrumentAny,
    reports::{ExecutionFillFact, ExecutionMassStatus},
};

use super::*;
use crate::{
    order_journal::{OpeningOrderCoverage, OrderJournal},
    orders::{BrokerOrderObservation, BrokerOrderStatus},
};

fn compare_order_date(
    prior: &BrokerOrderObservation,
    mut current: BrokerOrderObservation,
    cancel: Option<UnixNanos>,
    terminal: UnixNanos,
) -> anyhow::Result<(bool, bool)> {
    let saved = prior.order_date.context("missing retained order date")?;
    let observed = current.order_date.context("missing broker order date")?;
    anyhow::ensure!(
        current.observed_at >= prior.observed_at && prior.status.is_terminal(),
        "invalid terminal observation window"
    );
    // Compare every other normalized field, including the exact commission and stages.
    current.observed_at = prior.observed_at;
    current.order_date = prior.order_date;
    anyhow::ensure!(
        &current == prior,
        "terminal broker evidence changed beyond order date"
    );
    let changed = saved != observed;
    Ok((
        changed,
        changed
            && prior.status == BrokerOrderStatus::Cancelled
            && cancel.is_some_and(|at| at <= observed && observed <= terminal),
    ))
}

pub(crate) fn cancellation_date_matches(
    order: &crate::orders::PreparedOrder,
    observation: &BrokerOrderObservation,
    operations: &[serde_json::Value],
) -> anyhow::Result<bool> {
    use nautilus_model::enums::OrderSide;

    let mut matching = operations
        .iter()
        .filter(|row| row["id"] == observation.venue_order_id);
    let Some(row) = matching.next() else {
        return Ok(false);
    };
    anyhow::ensure!(
        matching.next().is_none()
            && row["brokerAccountId"] == order.account()
            && row["instrumentUid"] == order.uid()
            && row["state"] == "OPERATION_STATE_CANCELED"
            && crate::tbank::integer(&row["quantity"])?
                == order.native_units(observation.lots_requested)?
            && crate::tbank::integer(&row["quantityDone"])?
                == order.native_units(observation.lots_executed)?
            && crate::tbank::integer(&row["quantityRest"])?
                == order.native_units(observation.lots_requested - observation.lots_executed)?
            && row["type"]
                == match order.side() {
                    OrderSide::Buy => "OPERATION_TYPE_BUY",
                    OrderSide::Sell => "OPERATION_TYPE_SELL",
                },
        "ambiguous or inconsistent sandbox cancellation identity"
    );
    Ok(Some(crate::lifecycle::timestamp(&row["date"])?) == observation.order_date)
}

impl TBankClient {
    /// Compare terminal sandbox observations by request and exchange ID, including replacements.
    /// Returns counts of checked orders, changed dates, changes within cancellation windows
    /// and changes matching a cancelled operation timestamp. The last two counts can overlap.
    /// This read-only diagnostic cannot resolve a conflict or authorize trading.
    ///
    /// # Errors
    /// Returns an error if the sandbox scope is invalid, evidence is incomplete or divergent,
    /// other observation fields change or the comparison window expires.
    pub async fn compare_sandbox_order_dates(
        &self,
        account: &str,
        path: &Path,
        max_age_ns: u64,
    ) -> anyhow::Result<(usize, usize, usize, usize)> {
        anyhow::ensure!(
            self.environment() == Environment::Sandbox
                && (1..=240_000_000_000).contains(&max_age_ns),
            "sandbox account and bounded comparison window required"
        );
        Environment::Sandbox.account_id(account)?;
        let journal = OrderJournal::read_terminal_sandbox(path, account)?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let mut counts = (0, 0, 0, 0);
            let mut cancellations = Vec::new();

            for (order, prior, terminal) in journal.terminal_observations() {
                let request = order.query_body();
                let mut exchange = request.clone();
                exchange["orderId"] = json!(prior.venue_order_id);
                exchange["orderIdType"] = json!("ORDER_ID_TYPE_EXCHANGE");
                let (left, right) =
                    tokio::try_join!(self.order_state(request), self.order_state(exchange))?;
                let at = now();
                let current = BrokerOrderObservation::decode(order, left, at)?;
                anyhow::ensure!(
                    current == BrokerOrderObservation::decode(order, right, at)?,
                    "sandbox order lookups disagree"
                );
                let (changed, within) = compare_order_date(
                    prior,
                    current.clone(),
                    journal.cancel_intent_at(prior.request_id),
                    terminal,
                )?;
                counts.0 += 1;
                counts.1 += usize::from(changed);
                counts.2 += usize::from(within);

                if changed && current.status == BrokerOrderStatus::Cancelled {
                    cancellations.push((order, current));
                }
            }

            if let Some(from) = cancellations
                .iter()
                .filter_map(|(_, obs)| obs.order_date)
                .min()
            {
                let start = from.as_u64().saturating_sub(1_000_000_000).into();
                let operations =
                    crate::reconciliation::sandbox_cancellations(self, account, start, now())
                        .await?;

                for (order, obs) in cancellations {
                    counts.3 += usize::from(cancellation_date_matches(order, &obs, &operations)?);
                }
            }
            Ok(counts)
        })
        .await
        .context("sandbox order date comparison timed out")?
    }

    /// Compare legacy request keys against two authenticated lookups per exchange order.
    /// Returns (checked, changed) only. This cannot reconcile inventory or authorize trading.
    ///
    /// # Errors
    /// Returns an error if the stopped production journal is invalid, there is missing or unstable
    /// order evidence, identities repeat or the observation deadline expires.
    pub async fn compare_legacy_request_ids(
        &self,
        account: &str,
        path: &Path,
        production_instrument: InstrumentId,
        max_age_ns: u64,
    ) -> anyhow::Result<(usize, usize)> {
        anyhow::ensure!(
            self.environment() == Environment::Production
                && (1..=240_000_000_000).contains(&max_age_ns),
            "production account and bounded comparison window required"
        );
        Environment::Production.account_id(account)?;
        let journal = OrderJournal::read_scoped(path, account, Some(production_instrument))?;
        let opening = journal
            .legacy_spot_opening()
            .context("missing legacy spot opening")?;
        anyhow::ensure!(
            opening.account == account,
            "legacy opening account mismatch"
        );
        opening.validate_opening_orders()?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let mut observed = Vec::with_capacity(opening.orders.len());
            let mut changed = 0;

            for execution in &opening.executions {
                let saved = opening
                    .orders
                    .get(&execution.operation_id)
                    .context("missing legacy broker order")?;
                let query = execution.order_query(account, Environment::Production)?;
                let first = self.order_state(query.clone()).await?;
                let request = saved.observed_request(execution, &first)?;
                confirm_placement_lookup(saved, &first, query, async |body| {
                    self.order_state(body).await
                })
                .await?;
                changed += usize::from(request != saved.request_id);
                observed.push((saved.venue_order_id, request));
            }
            journal.verify_external_requests(
                observed
                    .iter()
                    .map(|(venue, request)| (*venue, request.as_str())),
            )?;
            Ok((observed.len(), changed))
        })
        .await
        .context("legacy request comparison timed out")?
    }

    /// Reconstruct native fills and external netting cycles for RUB shares, funds and bonds.
    ///
    /// Include every traded listing, even for closed positions. This reads a quiet
    /// account twice and confirms the orders between the two operations reads.
    /// No execution journal or trading permission is required.
    ///
    /// # Errors
    ///
    /// Returns an error if the account has orders or stops, the history cannot
    /// be reconciled, a native conversion fails or the observation budget expires.
    pub async fn spot_execution_snapshot(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<(Vec<FillReport>, Vec<Position>)> {
        self.spot_executions(account, universe, trader_id, max_age_ns, max_pages, None)
            .await
    }

    /// Reconstruct production fills and position cycles with exact per-trade
    /// commissions and historical indexed bond quotes from broker reports.
    ///
    /// # Errors
    /// Returns an error if reports, order stages, operations or custody disagree,
    /// report coverage is incomplete or the observation budget expires.
    pub async fn spot_execution_snapshot_with_reports(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<(Vec<FillReport>, Vec<Position>)> {
        self.spot_executions(
            account,
            universe,
            trader_id,
            max_age_ns,
            max_pages,
            Some(tasks),
        )
        .await
    }

    async fn spot_executions(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
        tasks: Option<&[BrokerReportTask]>,
    ) -> anyhow::Result<(Vec<FillReport>, Vec<Position>)> {
        let cut = self
            .quiet_history(
                account,
                universe,
                max_age_ns,
                max_pages,
                HistoryScope::Spot {
                    tasks,
                    legacy: None,
                },
            )
            .await?;
        let definitions = universe.delivery_instruments(&cut.instruments)?;
        cut.history.spot_execution_snapshot(
            cut.account,
            trader_id,
            &definitions,
            cut.coverage.as_ref().map(|(coverage, _)| coverage),
        )
    }

    /// Reconcile a quiet RUB account, execution status and external netting positions
    /// from the same broker observations. Positions retain closed cycles for replay.
    /// The final return value identifies orders with missing terms.
    ///
    /// Inspect `reports_complete()` before using the status for order recovery.
    /// The broker can omit original limit prices or time in force for terminal orders.
    /// No records are installed in the execution journal or cache.
    ///
    /// # Errors
    /// Returns an error if history, orders, cash or holdings disagree, optional
    /// production reports are incomplete, or the snapshot expires.
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit client and trader scope, history bounds and optional reports"
    )]
    pub async fn spot_recovery_snapshot(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        client_id: ClientId,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
        tasks: Option<&[BrokerReportTask]>,
    ) -> anyhow::Result<(
        AccountState,
        ExecutionMassStatus,
        Vec<Position>,
        OpeningOrderCoverage,
    )> {
        self.reconcile_spot_snapshot(
            account, universe, client_id, trader_id, max_age_ns, max_pages, tasks, None,
        )
        .await
    }

    /// Check a stopped node's journal against the broker before filling missing
    /// order durations or prices. Supply the original header instrument for
    /// production and `None` for sandbox. The read lock covers both observations.
    /// Returned positions and reports retain their external identities.
    ///
    /// # Errors
    /// Returns an error if journal scope, orders or trades conflict, a local
    /// request is unresolved or the ordinary spot snapshot cannot be verified.
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit client and trader scope, history bounds and optional reports"
    )]
    pub async fn spot_recovery_snapshot_with_journal(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        client_id: ClientId,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
        tasks: Option<&[BrokerReportTask]>,
        path: &Path,
        production_instrument: Option<InstrumentId>,
    ) -> anyhow::Result<(
        AccountState,
        ExecutionMassStatus,
        Vec<Position>,
        OpeningOrderCoverage,
    )> {
        let journal = OrderJournal::read_scoped(path, account, production_instrument)?;
        self.reconcile_spot_snapshot(
            account,
            universe,
            client_id,
            trader_id,
            max_age_ns,
            max_pages,
            tasks,
            Some(&journal),
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "explicit client and trader scope, history bounds and optional reports"
    )]
    pub(crate) async fn reconcile_spot_snapshot(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        client_id: ClientId,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
        tasks: Option<&[BrokerReportTask]>,
        journal: Option<&OrderJournal>,
    ) -> anyhow::Result<(
        AccountState,
        ExecutionMassStatus,
        Vec<Position>,
        OpeningOrderCoverage,
    )> {
        if let Some(journal) = journal {
            anyhow::ensure!(
                journal.account() == account
                    && journal.production_instrument().is_some()
                        == (self.environment() == Environment::Production),
                "spot recovery journal account or environment mismatch"
            );
            journal.require_consistent_executions()?;
            journal.verify_private_inventory()?;
            anyhow::ensure!(
                journal.pending().is_empty() && journal.unconfirmed_replacement().is_none(),
                "unresolved spot recovery journal orders"
            );
        }
        let legacy = tasks.and_then(|_| journal?.legacy_spot_opening());
        let mut cut = self
            .quiet_history(
                account,
                universe,
                max_age_ns,
                max_pages,
                HistoryScope::Spot { tasks, legacy },
            )
            .await?;

        // The legacy cut has no saved terms to merge. Its original trades
        // and orders were checked against both operations and order stages.
        if let Some(journal) = journal.filter(|_| legacy.is_none()) {
            journal.verify_spot_income(&cut.history)?;

            if let Some(baseline) = journal.rest_spot_baseline() {
                cut.history = cut.history.with_retained_spot_terms(baseline)?;
            }
        }
        let definitions = universe.delivery_instruments(&cut.instruments)?;
        let at = now();
        universe.check_inventory_terms(&cut.instruments, at)?;
        cut.spot_recovery(&definitions, client_id, trader_id, at, max_age_ns, journal)
    }

    /// Returns reported RUB balances and net security positions from one observation window.
    /// Two independent withdrawal reads must confirm both free and locked money.
    /// This does not attribute blocks to orders or grant trading permission.
    ///
    /// # Errors
    ///
    /// Returns an error if scope, settlement terms, inventory, wallet or freshness checks fail.
    pub async fn spot_account_state(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
    ) -> anyhow::Result<(AccountState, Vec<PositionStatusReport>)> {
        let id = self.scoped_account(account)?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid spot observation budget"
        );
        universe.check_position_scope()?;
        universe.check_spot_inventory()?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let verified = universe.verify_all(self).await?;
            let before = self.account_observation(account, &verified).await?;
            let left = self.account_withdrawal(account).await?;
            before.wait_for_average_refresh(max_age_ns).await;
            let after = self.account_observation(account, &verified).await?;
            let right = self.account_withdrawal(account).await?;
            let at = now();
            universe.check_inventory_terms(&verified, at)?;
            after.spot_reports(id, &verified, &before, (&left, &right), at, max_age_ns)
        })
        .await
        .context("spot account observation timed out")?
    }

    /// Return a quiet production account with cash postings and exact bond cost basis.
    /// Include every traded security and report task needed to cover the full history.
    ///
    /// # Errors
    /// Returns an error if report coverage is incomplete, settlement or custody
    /// disagrees with operations, or the observation budget expires.
    pub async fn spot_account_state_with_reports(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
        max_pages: usize,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<(AccountState, Vec<PositionStatusReport>)> {
        let id = self.scoped_account(account)?;
        crate::broker_report::validate_tasks(self.environment(), account, tasks)?;
        universe.check_spot_inventory()?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let cut = universe
                .checked_cash_history(self, account, max_age_ns, max_pages)
                .await?;
            let (audit, history, verified, settlements) =
                self.reconcile_reported_spot(tasks, cut).await?;
            let at = now();
            audit.window.validate(at, max_age_ns, max_age_ns)?;
            universe.check_inventory_terms(&verified, at)?;
            let inventory = &audit.account.inventory;
            let reports = inventory.security_position_reports(id, &verified, None)?;
            let mut state = inventory.spot_state(id, audit.account.balance, audit.window, at)?;
            history.attach_cash_postings(&mut state)?;
            history.attach_reported_bond_values(
                &mut state,
                &verified,
                inventory,
                max_age_ns,
                settlements,
            )?;
            Ok((state, reports))
        })
        .await
        .context("reported spot account observation timed out")?
    }
}

impl QuietHistory {
    fn spot_recovery(
        self,
        definitions: &HashMap<InstrumentId, InstrumentAny>,
        client: ClientId,
        trader: TraderId,
        at: UnixNanos,
        max_age_ns: u64,
        journal: Option<&OrderJournal>,
    ) -> anyhow::Result<(
        AccountState,
        ExecutionMassStatus,
        Vec<Position>,
        OpeningOrderCoverage,
    )> {
        let window = ObservationWindow {
            started_at: self.started_at,
            received_at: self.confirmed_at,
        };
        window.validate(at, max_age_ns, max_age_ns)?;
        let inventory = &self.inventory;
        let history = &self.history;
        let account = self.account;
        anyhow::ensure!(
            self.started_at <= history.as_of
                && history.as_of <= inventory.positions_window.started_at
                && inventory.portfolio_window.received_at <= self.confirmed_at,
            "inconsistent spot recovery chronology"
        );
        let venue = self
            .instruments
            .first()
            .context("missing spot listings")?
            .manifest
            .mapping
            .instrument
            .venue;
        anyhow::ensure!(
            self.instruments
                .iter()
                .all(|item| item.manifest.mapping.instrument.venue == venue),
            "spot recovery requires a single venue"
        );
        let (fees, settlements) = self.coverage.unzip();
        let (facts, positions) =
            history.spot_recovery_facts(account, trader, definitions, fees.as_ref())?;
        inventory.verify_positions(&history.positions)?;
        let balance = inventory.recovery_cash_balance(history.cash_nanos)?;
        let mut state = inventory.spot_state(account, balance, window, at)?;
        history.attach_cash_postings(&mut state)?;

        if let Some(settlements) = settlements {
            history.attach_reported_bond_values(
                &mut state,
                &self.instruments,
                inventory,
                max_age_ns,
                settlements,
            )?;
        } else {
            history.attach_bond_values(
                &mut state,
                &self.instruments,
                inventory,
                max_age_ns,
                &facts,
            )?;
        }
        let mut orders = OpeningOrderCoverage::default();
        let by_id: HashMap<_, _> = if let Some(journal) = journal {
            journal.verify_external_clients(history)?;
            for id in journal.requests() {
                let latest = journal.latest(id).context("missing local order evidence")?;
                anyhow::ensure!(
                    latest.lots_executed == 0
                        || history.orders.contains_key(&latest.venue_order_id),
                    "executed journal order missing from broker history"
                );

                if let (Some(coverage), Some(costs)) = (&fees, journal.matched_costs(id)) {
                    let intent = journal.order(id).context("missing retained submission")?;
                    coverage.verify_retained_costs(intent.instrument(), costs)?;
                }
            }
            journal.report_inventory(&self.instruments, None)?
        } else {
            self.instruments
                .iter()
                .map(|item| (item.manifest.mapping.instrument, item))
                .collect()
        };

        for execution in &history.executions {
            let item = by_id
                .get(&execution.instrument_id)
                .context("missing opening listing")?;
            let terms = execution
                .opening
                .as_ref()
                .context("missing opening terms")?;
            let order = history
                .orders
                .get(&execution.operation_id)
                .context("missing opening order")?;
            let evidence = if let Some(journal) = journal {
                terms.report_with_journal(account, execution, order, item, at, journal)?
            } else {
                terms.report_evidence(account, execution, order, item, at)?
            };
            orders.record(order.venue_order_id, evidence);
        }
        // Check the entire retained scope, including local settlements, before
        // diagnosing external identity changes. Never publish a partial join.
        if let Some(opening) = journal.and_then(OrderJournal::legacy_spot_opening) {
            opening.verify_legacy_order_identities(history)?;
        }
        orders.sort();
        let mut status = ExecutionMassStatus::new(client, account, venue, self.started_at, None);
        status.set_report_window(Some(history.opened_at), orders.is_complete());
        status.add_order_reports(orders.reports.clone());
        status.add_position_reports(inventory.security_position_reports(
            account,
            &self.instruments,
            None,
        )?);
        status.add_fill_reports(
            facts
                .iter()
                .cloned()
                .map(ExecutionFillFact::into_final_report)
                .collect::<anyhow::Result<Vec<_>>>()?,
        );
        status.set_execution_facts(facts);
        Ok((state, status, positions, orders))
    }
}

impl AccountObservation {
    fn spot_reports(
        &self,
        account: AccountId,
        instruments: &[VerifiedInstrument],
        before: &Self,
        withdrawals: (&WithdrawalObservation, &WithdrawalObservation),
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<(AccountState, Vec<PositionStatusReport>)> {
        let (left, right) = withdrawals;
        verify_recovery_wallet_components(before, left, self, right, at, max_age_ns)?;
        let [total] = right.money.as_slice() else {
            anyhow::bail!("expected one RUB withdrawal wallet");
        };
        let balance = self.recovery_cash_balance(total.amount_nanos)?;
        let mut reports = self.security_position_reports(account, instruments, None)?;
        self.attach_reported_averages(before, &mut reports);
        let window = ObservationWindow {
            started_at: before.positions_window.started_at,
            received_at: right.window.received_at,
        };
        Ok((self.spot_state(account, balance, window, at)?, reports))
    }

    pub(crate) fn spot_state(
        &self,
        account: AccountId,
        balance: AccountBalance,
        window: ObservationWindow,
        at: UnixNanos,
    ) -> anyhow::Result<AccountState> {
        let mut positions = BTreeMap::new();

        for holding in &self.holdings {
            anyhow::ensure!(
                holding.unblocked >= 0 && holding.quantity >= 0,
                "short spot holding in recovery inventory"
            );
            let mark = self.bond_marks.get(&holding.instrument);
            positions.insert(
                holding.instrument.to_string(),
                json!({
                    "free_units": holding.unblocked,
                    "blocked_units": holding.blocked,
                    "dirty_rub_nanos": mark.map(|m| m.dirty.to_string()),
                    "accrued_rub_nanos": mark.map(|m| m.accrued.to_string()),
                }),
            );
        }
        let info = json!({
            "positions": positions,
            "started_at_ns": window.started_at.as_u64(),
            "confirmed_at_ns": window.received_at.as_u64(),
        });
        let state = AccountState::new(
            account,
            AccountType::Cash,
            vec![balance],
            vec![],
            true,
            UUID4::new(),
            self.portfolio_window.received_at,
            at,
            Some(Currency::RUB()),
        )
        .with_info(Some(Params::new(
            [("tbank.spot.v1".to_owned(), info)].into_iter().collect(),
        )));
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    fn cancelled_operation_date_requires_unique_identity_and_native_units() {
        let order = crate::orders::tests::prepared();
        let obs = BrokerOrderObservation {
            request_id: order.request_id(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Cancelled,
            lots_requested: order.lots(),
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 20.into(),
            order_date: Some(15.into()),
        };
        let row = json!({
            "id":"venue", "brokerAccountId":order.account(), "instrumentUid":order.uid(),
            "state":"OPERATION_STATE_CANCELED", "type":"OPERATION_TYPE_BUY",
            "quantity":"20", "quantityDone":0, "quantityRest":"20",
            "date":"1970-01-01T00:00:00.000000015Z",
        });
        let matches = |rows: &[serde_json::Value]| cancellation_date_matches(&order, &obs, rows);
        assert!(matches(std::slice::from_ref(&row)).unwrap());
        assert!(!matches(&[]).unwrap());
        assert!(matches(&[row.clone(), row.clone()]).is_err());

        for field in [
            "brokerAccountId",
            "instrumentUid",
            "state",
            "type",
            "quantity",
            "quantityDone",
            "quantityRest",
            "date",
        ] {
            let mut other = row.clone();
            other[field] = json!("invalid");
            assert!(matches(&[other]).is_err());
        }
        let mut later = row;
        later["date"] = json!("1970-01-01T00:00:00.000000016Z");
        assert!(!matches(&[later]).unwrap());
    }

    #[rstest::rstest]
    #[case(10, false, false)]
    #[case(11, true, false)]
    #[case(12, true, true)]
    #[case(15, true, true)]
    #[case(16, true, false)]
    fn sandbox_order_date_comparison_retains_terminal_evidence(
        #[case] date: u64,
        #[case] changed: bool,
        #[case] within: bool,
    ) {
        let saved = BrokerOrderObservation {
            request_id: UUID4::new(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Cancelled,
            lots_requested: 1,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 20.into(),
            order_date: Some(10.into()),
        };
        let mut current = saved.clone();
        current.observed_at = 30.into();
        current.order_date = Some(date.into());
        let compare = |obs| compare_order_date(&saved, obs, Some(12.into()), 15.into());
        assert_eq!(compare(current.clone()).unwrap(), (changed, within));
        assert_eq!(
            compare_order_date(&saved, current.clone(), None, 15.into()).unwrap(),
            (changed, false)
        );
        let mut other = current.clone();
        other.venue_order_id = "different".into();
        assert!(compare(other).is_err());
        let mut filled = current.clone();
        filled.lots_executed = 1;
        assert!(compare(filled).is_err());
        current.order_date = None;
        assert!(compare(current).is_err());
        assert_eq!(saved.order_date, Some(10.into()));
    }

    #[rstest::rstest]
    fn retained_opening_requires_identical_execution_and_never_guesses_order_terms() {
        use nautilus_model::enums::TimeInForce;

        use crate::history_recovery::tests::spot_fixture;

        let (start, end, issue, inventory, rows) = spot_fixture();
        let base = history_recovery::replay(
            "account",
            start,
            end,
            rows,
            &inventory,
            std::slice::from_ref(&issue),
        )
        .unwrap();
        let read = |duration: Option<&str>, limit: Option<&str>| {
            let mut raw = json!({
                "orderId":"buy", "orderRequestId":"request", "orderType":"ORDER_TYPE_LIMIT",
                "instrumentUid":"share", "direction":"ORDER_DIRECTION_BUY",
                "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL", "lotsExecuted":"1",
                "lotsRequested":"1", "orderDate":"2026-01-02T10:00:00Z",
                "executedOrderPrice":{"currency":"rub","units":"100"},
                "executedCommission":{"currency":"rub","units":"3"}
            });

            if let Some(duration) = duration {
                raw["timeInForce"] = json!(duration);
            }

            if let Some(limit) = limit {
                raw["initialSecurityPrice"] = json!({"currency":"rub","units":limit});
            }
            let mut history = base.clone();
            let execution = &mut history.executions[0];
            let order =
                history_recovery::verify_order(execution, &issue, raw.clone(), false, false)
                    .unwrap();
            execution.confirm_opening(&order, &issue, &raw).unwrap();
            history.orders.insert("buy".into(), order);
            history
        };
        let prior = read(Some("TIME_IN_FORCE_FILL_AND_KILL"), Some("11"));
        let missing = read(None, None);
        let reconciled = missing.clone().with_retained_spot_terms(&prior).unwrap();
        prior.verify_replay(&reconciled).unwrap();
        let report = |cut: &history_recovery::ReconciledSpotHistory| {
            let execution = &cut.executions[0];
            execution.opening.as_ref().unwrap().report(
                AccountId::from("TBANK_SANDBOX-account"),
                execution,
                &cut.orders["buy"],
                &issue,
                end,
            )
        };
        let restored = report(&reconciled).unwrap();
        assert_eq!(restored.time_in_force, TimeInForce::Ioc);
        assert_eq!(restored.price.unwrap().as_decimal(), Decimal::from(11));
        assert!(report(&missing.clone().with_retained_spot_terms(&missing).unwrap()).is_err());
        assert!(
            read(Some("TIME_IN_FORCE_DAY"), None)
                .with_retained_spot_terms(&prior)
                .is_err()
        );
        assert!(
            read(None, Some("12"))
                .with_retained_spot_terms(&prior)
                .is_err()
        );
        let mut changed = missing.clone();
        changed.executions[0].commission_nanos += 1;
        assert!(changed.with_retained_spot_terms(&prior).is_err());
        prior.verify_legacy_order_identities(&missing).unwrap();
        let mut shifted = missing.clone();
        shifted.orders.get_mut("buy").unwrap().placed_at = end;
        assert!(prior.verify_legacy_order_identities(&shifted).is_err());
        shifted.orders.clear();
        assert!(prior.verify_legacy_order_identities(&shifted).is_err());
        let mut changed = missing.clone();
        changed.orders.get_mut("buy").unwrap().request_id = "another".into();
        assert_eq!(
            prior
                .verify_legacy_order_identities(&changed)
                .unwrap_err()
                .to_string(),
            "broker request IDs changed for 1 of 1 legacy orders",
        );
        let error = prior.verify_legacy_order_identities(&changed).unwrap_err();
        let conflict = error
            .downcast_ref::<history_recovery::LegacyRequestConflict>()
            .unwrap();
        assert_eq!(conflict.orders_checked(), 1);
        assert_eq!(
            conflict.venue_order_ids(),
            &[prior.orders["buy"].venue_order_id]
        );
        assert_eq!(format!("{conflict:?}"), error.to_string());
        assert!(changed.with_retained_spot_terms(&prior).is_err());
        let mut changed = missing.clone();
        changed.account = "other".into();
        assert!(changed.with_retained_spot_terms(&prior).is_err());
        let mut changed = missing;
        changed.executions.clear();
        assert!(changed.with_retained_spot_terms(&prior).is_err());
    }

    #[rstest::rstest]
    #[case("market", true)]
    #[case("limit", true)]
    #[case("missing_tif", false)]
    #[case("missing_limit", false)]
    fn recovery_preserves_verified_fills_when_order_terms_are_missing(
        #[case] scenario: &str,
        #[case] complete: bool,
    ) {
        use nautilus_model::{
            identifiers::{Symbol, TradeId},
            instruments::Equity,
            types::Price,
        };

        use crate::history_recovery::tests::spot_fixture;

        let (start, end, issue, inventory, rows) = spot_fixture();
        let id = issue.manifest.mapping.instrument;
        let equity = Equity::builder()
            .instrument_id(id)
            .raw_symbol(Symbol::from("SBER"))
            .currency(Currency::RUB())
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .ts_event(end)
            .ts_init(end)
            .build()
            .unwrap();
        let definitions = HashMap::from([(id, InstrumentAny::Equity(equity))]);
        let mut history = history_recovery::replay(
            "account",
            start,
            end,
            rows,
            &inventory,
            std::slice::from_ref(&issue),
        )
        .unwrap();
        let mut raw = json!({
            "orderId":"buy", "orderRequestId":"request", "orderType":"ORDER_TYPE_MARKET",
            "instrumentUid":"share", "direction":"ORDER_DIRECTION_BUY",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL", "lotsExecuted":"1",
            "lotsRequested":"1", "orderDate":"2026-01-02T10:00:00Z",
            "executedOrderPrice":{"currency":"rub","units":"100"},
            "executedCommission":{"currency":"rub","units":"3"}
        });

        if scenario != "market" {
            raw["orderType"] = json!("ORDER_TYPE_LIMIT");

            if scenario != "missing_tif" {
                raw["timeInForce"] = json!("TIME_IN_FORCE_DAY");
            }

            if scenario != "missing_limit" {
                raw["initialSecurityPrice"] = json!({"currency":"rub","units":"10"});
            }
        }
        let execution = &mut history.executions[0];
        let order =
            history_recovery::verify_order(execution, &issue, raw.clone(), false, false).unwrap();
        execution.confirm_opening(&order, &issue, &raw).unwrap();
        history.orders.insert("buy".into(), order);
        let account = AccountId::from("TBANK_SANDBOX-account");
        let client = ClientId::from("TBANK");
        let trader = TraderId::from("TEST-001");
        let cut = || QuietHistory {
            coverage: None,
            confirmed_at: end,
            full_access: false,
            account,
            history: history.clone(),
            instruments: vec![issue.clone()],
            started_at: end,
            inventory: inventory.clone(),
        };
        let (state, status, positions, orders) = cut()
            .spot_recovery(&definitions, client, trader, end, 100, None)
            .unwrap();
        assert_eq!(state.balances[0].total.as_decimal(), Decimal::from(897));
        assert_eq!(state.account_id, status.account_id);
        assert_eq!(status.client_id, client);
        assert_eq!(status.reports_complete(), complete);
        assert_eq!(orders.is_complete(), complete);
        assert_eq!(
            orders.missing_time_in_force.len(),
            usize::from(scenario == "missing_tif")
        );
        assert_eq!(
            orders.missing_limit_price.len(),
            usize::from(scenario == "missing_limit")
        );
        assert_eq!(status.lookback_start(), Some(start));
        assert_eq!(status.order_reports().len(), usize::from(complete));
        assert_eq!(status.position_reports()[&id][0].ts_last, state.ts_event);
        assert_eq!(status.execution_facts()[0].trade_id, TradeId::from("trade"));
        let fills = status.fill_reports();
        let fill = &fills.values().next().unwrap()[0];
        assert_eq!(positions[0].signed_qty, fill.last_qty.as_decimal());
        assert_eq!(positions[0].commissions(), vec![fill.commission]);
        assert_eq!(positions[0].trade_ids(), vec![fill.trade_id]);
        let mut wrong = cut();
        wrong.inventory.holdings[0].quantity += 1;
        assert!(
            wrong
                .spot_recovery(&definitions, client, trader, end, 100, None)
                .is_err()
        );
        let stale = UnixNanos::from(end.as_u64() + 101);
        assert!(
            cut()
                .spot_recovery(&definitions, client, trader, stale, 100, None)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case("TBANK_SANDBOX-a")]
    #[case("TBANK_PRODUCTION-a")]
    fn mixed_spot_account_state_keeps_title_blocks_and_accrual_out_of_cash(#[case] id: &str) {
        let account = AccountId::from(id);
        let mut items = Vec::new();
        let mut positions = json!({"accountId":"a","money":[{"currency":"rub","units":"100"}],
            "blocked":[{"currency":"rub","units":"25"}],"securities":[]});
        let mut portfolio = json!({"accountId":"a","positions":[{
            "instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
            "ticker":"RUB000UTSTOM","quantity":{"units":"125"},"blockedLots":{"units":"25"}
        }],
            "totalAmountPortfolio":{"currency":"rub","units":"185"},
            "totalAmountCurrencies":{"currency":"rub","units":"125"},
            "totalAmountShares":{"currency":"rub","units":"10"},
            "totalAmountBonds":{"currency":"rub","units":"20"},
            "totalAmountEtf":{"currency":"rub","units":"30"}
        });

        for (family, free, locked) in [
            (InstrumentFamily::Share, 20, 10),
            (InstrumentFamily::Fund, 40, 0),
            (InstrumentFamily::Bond, 1, 1),
        ] {
            let (mut item, _) = crate::orders::tests::fixture();
            let name = family_name(family);
            item.manifest.family = family;
            item.manifest.mapping.uid = name.into();
            item.manifest.position_uid = format!("pos-{name}");
            item.manifest.mapping.instrument = format!("{name}.MOEX").parse().unwrap();
            positions["securities"].as_array_mut().unwrap().push(json!({
                "instrumentUid":name,"positionUid":format!("pos-{name}"),
                "balance":free,"blocked":locked
            }));
            portfolio["positions"].as_array_mut().unwrap().push(json!({
                "instrumentUid":name,"positionUid":format!("pos-{name}"),"instrumentType":name,
                "quantity":{"units":free+locked},"blockedLots":{"units":locked},
                "currentPrice":{"currency":"rub","units":"10"},
                "currentNkd":{"currency":"rub","units":"1","nano":1}
            }));
            items.push(item);
        }
        let window = |at: u64| ObservationWindow {
            started_at: at.into(),
            received_at: (at + 1).into(),
        };
        let read = |at| {
            decode(
                "a",
                positions.clone(),
                portfolio.clone(),
                &items,
                (window(at), window(at + 1)),
            )
            .unwrap()
        };
        let before = read(1);
        let after = read(4);
        let withdrawal = |at| {
            WithdrawalObservation::decode(
                json!({
                    "money":[{"currency":"rub","units":"125"}],
                    "blocked":[{"currency":"rub","units":"25"}]
                }),
                window(at),
            )
            .unwrap()
        };
        let left = withdrawal(3);
        let right = withdrawal(6);
        let observe = |inventory: &AccountObservation, last: &WithdrawalObservation| {
            inventory.spot_reports(account, &items, &before, (&left, last), 7.into(), 6)
        };
        let (state, reports) = observe(&after, &right).unwrap();
        assert_eq!(state.account_id, account);
        assert!(state.is_reported);
        assert_eq!(state.ts_event, after.portfolio_window.received_at);
        assert_eq!(state.ts_init, right.window.received_at);
        assert_eq!(state.balances[0].total.as_decimal(), Decimal::from(125));
        assert_eq!(state.balances[0].free.as_decimal(), Decimal::from(100));
        assert_eq!(state.balances[0].locked.as_decimal(), Decimal::from(25));
        assert_eq!(reports.len(), 3);
        for (report, units) in reports.iter().zip([30, 40, 2]) {
            assert_eq!(report.signed_decimal_qty, Decimal::from(units));
            assert_eq!(report.ts_last, state.ts_event);
            assert!(report.avg_px_open.is_none());
        }
        let meta = state.info.as_ref().unwrap().get("tbank.spot.v1").unwrap();
        let rows = &meta["positions"];
        assert_eq!(rows["share.MOEX"]["blocked_units"], 10);
        assert_eq!(rows["etf.MOEX"]["free_units"], 40);
        assert_eq!(rows["bond.MOEX"]["blocked_units"], 1);
        assert_eq!(rows["bond.MOEX"]["dirty_rub_nanos"], "22000000002");
        assert_eq!(rows["bond.MOEX"]["accrued_rub_nanos"], "2000000002");

        let mut changed = after.clone();
        changed.holdings[0].blocked += 1;
        changed.holdings[0].unblocked -= 1;
        assert!(observe(&changed, &right).is_err());
        let mut wrong = withdrawal(6);
        wrong.blocked[0].amount_nanos += 1;
        assert!(observe(&after, &wrong).is_err());
        assert!(observe(&after, &left).is_err());
        assert!(
            after
                .spot_reports(account, &items, &before, (&left, &right), 8.into(), 6)
                .is_err()
        );
    }
}

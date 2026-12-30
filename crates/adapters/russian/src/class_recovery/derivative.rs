//! Production accounts can be observed without inventing historical derivative fills.

use std::collections::hash_map::Entry;

use nautilus_common::messages::execution::{GenerateOrderStatusReport, GenerateOrderStatusReports};
use nautilus_model::enums::OrderStatus;

use super::*;
use crate::{
    history_recovery::{self, OpeningOrderEvidence, ReconciledSpotHistory},
    order_journal::OpeningOrderCoverage,
    production_cash::{ProductionCashAudit, ProductionMarginAudit},
    tbank::Environment,
};

#[derive(Default)]
pub(super) struct PurchaseReserve {
    requests: HashSet<String>,
    total: i128,
    futures: i128,
}

// Keep each pass on its own side of the wallet observation. Overlap
// only two paced status reads and retain each response's receipt time.
async fn read_contract_states<F>(
    requests: &[UUID4],
    read: impl Fn(UUID4) -> F,
) -> anyhow::Result<HashMap<UUID4, (Value, UnixNanos)>>
where
    F: Future<Output = anyhow::Result<(Value, UnixNanos)>>,
{
    let mut seen = HashSet::with_capacity(requests.len());
    anyhow::ensure!(
        requests.iter().all(|id| seen.insert(*id)),
        "duplicate contract state request"
    );
    let mut states = HashMap::with_capacity(requests.len());
    let (pairs, remainder) = requests.as_chunks::<2>();
    for &[first, second] in pairs {
        let (left, right) = tokio::try_join!(read(first), read(second))?;
        states.insert(first, left);
        states.insert(second, right);
    }

    if let [last] = remainder {
        states.insert(*last, read(*last).await?);
    }
    Ok(states)
}

fn verify_contract_group(
    journal: &OrderJournal,
    requests: &[UUID4],
    active: &[BrokerOrderObservation],
    reserve: &PurchaseReserve,
) -> anyhow::Result<()> {
    let listed: HashMap<_, _> = active.iter().map(|row| (row.request_id, row)).collect();
    anyhow::ensure!(
        listed.len() == active.len()
            && listed.len() == reserve.requests.len()
            && requests == journal.ordered_contracts()?,
        "incomplete DAY purchase inventory"
    );
    let mut remaining = reserve.requests.clone();
    for &id in requests {
        let state = journal
            .latest(id)
            .context("missing DAY purchase observation")?;
        anyhow::ensure!(
            if state.status.is_terminal() {
                !listed.contains_key(&id) && !remaining.contains(id.as_str())
            } else {
                matches!(
                    state.status,
                    BrokerOrderStatus::New | BrokerOrderStatus::Partial
                ) && state.order_date.is_some()
                    && remaining.remove(id.as_str())
                    && listed.get(&id).is_some_and(|row| {
                        let mut normalized = (*row).clone();
                        if normalized.status == BrokerOrderStatus::Partial
                            && normalized.actual_commission.is_none()
                        {
                            normalized.actual_commission = state.actual_commission;
                        }
                        same_working_order(state, &normalized)
                    })
            },
            "contract group differs from individual states"
        );
    }
    anyhow::ensure!(remaining.is_empty(), "unexplained DAY purchase reserve");
    Ok(())
}

impl PurchaseReserve {
    fn add(
        &mut self,
        request: &str,
        family: InstrumentFamily,
        amount: Money,
        fee: Money,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            amount.currency == Currency::RUB()
                && fee.currency == Currency::RUB()
                && amount.as_decimal() > Decimal::ZERO
                && fee.as_decimal() >= Decimal::ZERO
                && matches!(family, InstrumentFamily::Future | InstrumentFamily::Option)
                && !self.requests.contains(request),
            "invalid or duplicate working contract charge"
        );
        let amount = crate::execution::money_nanos(amount)?;
        let fee = crate::execution::money_nanos(fee)?;
        self.total = self
            .total
            .checked_add(amount)
            .and_then(|v| v.checked_add(fee))
            .context("working purchase reserve overflow")?;

        if family == InstrumentFamily::Future {
            self.futures = self
                .futures
                .checked_add(amount)
                .context("working futures guarantee overflow")?;
        }
        self.requests.insert(request.to_owned());
        Ok(())
    }

    fn verify_margin(
        &self,
        before: Option<&ProductionMarginAudit>,
        after: Option<&ProductionMarginAudit>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.requests.is_empty() && before.is_some() == after.is_some(),
            "unverified working margin access"
        );

        for audit in [before, after].into_iter().flatten() {
            let extra = audit
                .margin_with_orders
                .checked_sub(audit.margin.initial)
                .context("invalid working futures margin")?;
            let zero = Money::zero(Currency::RUB());
            anyhow::ensure!(
                crate::execution::money_nanos(extra)? == self.futures
                    && audit.liquid_portfolio >= audit.margin_with_orders
                    && audit.liquid_portfolio >= audit.margin.maintenance
                    && (audit.funds_shortfall == zero
                        || audit.funds_shortfall < zero
                            && audit.margin.initial.checked_sub(audit.liquid_portfolio)
                                == Some(audit.funds_shortfall)),
                "working futures guarantee or available margin differs from broker"
            );
        }
        Ok(())
    }
}

impl ReconciledSpotHistory {
    // A report may describe later broker executions without making them
    // opening inventory or assigning them to a local strategy. Validate the
    // complete prefix before applying any instrument or time filter.
    pub(crate) fn observer_fill_facts(
        &self,
        next: &Self,
        mut facts: Vec<ExecutionFillFact>,
        include_opening: bool,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        let later = self.observer_new_orders(next)?;
        facts.retain_mut(|fact| {
            if later.contains(&fact.venue_order_id) {
                // The observer has no local submission for a new broker order.
                fact.client_order_id = None;
                fact.ts_init = next.as_of;
                true
            } else {
                include_opening
            }
        });
        Ok(facts)
    }

    pub(crate) fn verify_observer_positions(
        &self,
        current: &Self,
        cut: &ClassCut,
    ) -> anyhow::Result<()> {
        let inventory = cut
            .production_inventory
            .as_ref()
            .context("missing production inventory")?;
        anyhow::ensure!(
            inventory.account == current.account
                && cut.opening_at == current.as_of
                && current.as_of <= cut.at,
            "position observation does not match verified history"
        );
        self.observer_new_orders(current)?;
        Ok(())
    }

    pub(crate) fn observer_new_orders(&self, next: &Self) -> anyhow::Result<HashSet<VenueOrderId>> {
        if self.executions.len() == next.executions.len() {
            self.verify_observer_refresh(next)?;
            return Ok(HashSet::new());
        }
        anyhow::ensure!(
            self.account == next.account
                && self.opened_at == next.opened_at
                && self.as_of < next.as_of
                && next.contract_postings.is_some()
                && self.transfers.is_some()
                && next.transfers.is_some(),
            "derivative fill history scope changed"
        );
        self.income().verify_extension(next.income(), 0)?;
        let current = next
            .contract_postings
            .as_ref()
            .context("missing contract postings")?;

        if let Some(prior) = &self.contract_postings {
            anyhow::ensure!(
                prior.iter().all(|(id, row)| current.get(id) == Some(row)),
                "confirmed clearing operation changed"
            );
        }

        for posting in next.variation_margin_postings()? {
            anyhow::ensure!(
                posting.at > self.as_of
                    || self
                        .contract_postings
                        .as_ref()
                        .is_some_and(|prior| prior.contains_key(&posting.operation_id)),
                "backdated clearing operation"
            );
        }
        let mut baseline: HashMap<_, _> = self
            .executions
            .iter()
            .map(|row| (row.operation_id.as_str(), row))
            .collect();
        let mut later = HashSet::new();

        for row in &next.executions {
            let order = next
                .orders
                .get(&row.operation_id)
                .context("missing derivative fill order")?;

            if let Some(prior) = baseline.remove(row.operation_id.as_str()) {
                anyhow::ensure!(
                    prior.matches_opening(row, true)
                        && self.orders.get(&row.operation_id) == Some(order),
                    "derivative opening execution changed"
                );
            } else {
                anyhow::ensure!(
                    row.contract.is_some()
                        && order.placed_at > self.as_of
                        && row.trades.iter().all(|trade| trade.at >= order.placed_at)
                        && later.insert(order.venue_order_id),
                    "unverified or backdated derivative execution"
                );
            }
        }
        anyhow::ensure!(baseline.is_empty(), "missing derivative opening execution");
        Ok(later)
    }

    // A lost submission response can leave the caller with only the broker
    // request key. Use it to select a verified operation, never as proof
    // of local ownership. The ordinary coverage checks still apply.
    pub(crate) fn subsequent_order_by_request(
        &self,
        current: &Self,
        instruments: &[VerifiedInstrument],
        account: AccountId,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<OrderStatusReport> {
        let request = cmd
            .client_order_id
            .context("missing derivative request ID")?;
        current.validate_opening_orders()?;
        let order = current
            .orders
            .values()
            .find(|row| row.request_id == request.as_str())
            .context("unknown derivative client order ID")?;
        anyhow::ensure!(
            cmd.params.is_none()
                && cmd
                    .venue_order_id
                    .is_none_or(|id| id == order.venue_order_id),
            "conflicting derivative request and venue identity"
        );
        let batch = GenerateOrderStatusReports::new(
            cmd.command_id,
            cmd.ts_init,
            false,
            cmd.instrument_id,
            None,
            None,
            None,
            None,
            None,
        );
        let mut reports = self.subsequent_order_reports(
            current,
            instruments,
            account,
            &batch,
            Some(order.venue_order_id),
        )?;
        anyhow::ensure!(
            reports.len() == 1 && reports[0].client_order_id.is_none(),
            "missing or ambiguous external derivative execution"
        );
        Ok(reports.remove(0))
    }

    pub(crate) fn subsequent_order_reports(
        &self,
        current: &Self,
        instruments: &[VerifiedInstrument],
        account: AccountId,
        cmd: &GenerateOrderStatusReports,
        venue: Option<VenueOrderId>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.observed_order_coverage(current, instruments, account, (cmd, venue), None)?
            .into_reports()
    }

    pub(crate) fn observed_order_coverage(
        &self,
        current: &Self,
        instruments: &[VerifiedInstrument],
        account: AccountId,
        (cmd, venue): (&GenerateOrderStatusReports, Option<VenueOrderId>),
        opening: Option<(UnixNanos, &HashSet<&str>)>,
    ) -> anyhow::Result<OpeningOrderCoverage> {
        anyhow::ensure!(
            Environment::Production.account_id(&self.account)? == account,
            "derivative order account mismatch"
        );
        let later = self.observer_new_orders(current)?;
        // The broker may omit the terminal cancellation time. Use the same
        // observation timestamp for every newly confirmed terminal order.
        let include_later = cmd.start.is_none_or(|at| current.as_of >= at)
            && cmd.end.is_none_or(|at| current.as_of <= at);
        let mut coverage = OpeningOrderCoverage::default();
        let mut selected = 0;

        for execution in &current.executions {
            if cmd
                .instrument_id
                .is_some_and(|id| id != execution.instrument_id)
            {
                continue;
            }
            let order = current
                .orders
                .get(&execution.operation_id)
                .context("missing verified derivative order")?;

            if venue.is_some_and(|id| id != order.venue_order_id) {
                continue;
            }
            let external = later.contains(&order.venue_order_id);
            let observed = if external && include_later {
                current.as_of
            } else if let Some((at, ids)) = opening
                && ids.contains(execution.operation_id.as_str())
            {
                anyhow::ensure!(
                    !external && order.placed_at <= at && at <= current.as_of,
                    "invalid opening observation interval"
                );
                selected += 1;
                at
            } else {
                continue;
            };
            let terms = execution
                .opening
                .as_ref()
                .context("missing verified order terms")?;
            let mut evidence = terms.report_evidence(
                account,
                execution,
                order,
                instruments
                    .iter()
                    .find(|item| item.manifest.mapping.instrument == execution.instrument_id)
                    .context("unverified derivative order instrument")?,
                current.as_of,
            )?;

            if let OpeningOrderEvidence::Complete(report) = &mut evidence {
                report.ts_last = observed;
                if external {
                    report.client_order_id = None;
                }
            }
            coverage.record(order.venue_order_id, evidence);
        }
        anyhow::ensure!(
            opening.is_none_or(|(_, ids)| selected == ids.len()),
            "incomplete opening order coverage"
        );
        coverage.sort();
        Ok(coverage)
    }

    // A cached cancellation has already been confirmed against the broker and
    // opening ledger. Check it against subsequent executions before merging.
    pub(crate) fn verify_observer_cancellations(
        &self,
        rows: &[OrderStatusReport],
    ) -> anyhow::Result<()> {
        for row in rows {
            let request = row
                .client_order_id
                .context("missing canceled broker request")?;
            let key = history_recovery::opening_request_key(request.as_str());
            anyhow::ensure!(
                row.order_status == OrderStatus::Canceled
                    && row.filled_qty.is_zero()
                    && self.orders.values().all(|order| {
                        row.venue_order_id != order.venue_order_id
                            && history_recovery::opening_request_key(&order.request_id) != key
                    }),
                "observed cancellation conflicts with execution history"
            );
        }
        Ok(())
    }

    // Only the live observer persists independently verified cash. Opening
    // trades must remain immutable when advancing the ledger.
    pub(crate) fn verify_observer_refresh(&self, next: &Self) -> anyhow::Result<bool> {
        if self.contract_postings.is_some() {
            return Ok(self.contract_cash_update(next)?.is_some());
        }

        if self.income().len() < next.income().len() {
            self.verify_income_extension(next)?;
            return Ok(true);
        }
        self.verify_replay(next)?;
        anyhow::ensure!(
            self.orders == next.orders,
            "opening order identities changed"
        );
        Ok(false)
    }
}

impl ClassCut {
    // Include the inventory and order reads that bracket the wallet. A
    // fresh wallet alone cannot authorize retention of an expired group.
    fn include_contract_reads(
        &mut self,
        start: UnixNanos,
        end: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<()> {
        self.require_fresh(end, max_age_ns)?;
        anyhow::ensure!(
            start <= self.started_at && end.as_u64() - start.as_u64() <= max_age_ns,
            "invalid or stale contract reconciliation window"
        );
        self.started_at = start;
        self.at = end;
        Ok(())
    }

    pub(crate) fn verify_day_refresh(
        &self,
        later: &Self,
        now: UnixNanos,
        age: u64,
    ) -> anyhow::Result<()> {
        self.require_fresh(now, age)?;
        later.require_fresh(now, age)?;
        anyhow::ensure!(
            self.at <= later.started_at
                && self.balances.len() == 1
                && self.balances == later.balances,
            "working DAY wallet or chronology changed"
        );
        let inventory = self
            .production_inventory
            .as_deref()
            .context("missing initial DAY inventory")?;
        let current = later
            .production_inventory
            .as_deref()
            .context("missing final DAY inventory")?;
        inventory.verify_convergence(current, now, age, age)
    }

    pub(crate) fn has_verified_opening(&self) -> bool {
        self.opening_info.is_some()
    }

    fn verify_quiet_inventory(
        &self,
        before: &AccountObservation,
        now: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<()> {
        before.verify_convergence(
            self.production_inventory
                .as_ref()
                .context("missing production inventory")?,
            now,
            max_age_ns,
            max_age_ns,
        )
    }

    fn settled_contract_fills(&self) -> anyhow::Result<Vec<FillReport>> {
        anyhow::ensure!(
            !self.orders.is_empty() && self.orders.iter().all(|row| row.order_status.is_closed()),
            "active orders prevent contract settlement"
        );
        self.facts
            .iter()
            .cloned()
            .map(ExecutionFillFact::into_final_report)
            .collect()
    }

    // The full broker ledger initially labels every fill as opening inventory.
    // Move only the verified local execution into the engine's replay batch.
    pub(crate) fn bind_local_contract(
        &mut self,
        journal: &OrderJournal,
        account: AccountId,
        fills: &[FillReport],
    ) -> anyhow::Result<()> {
        self.bind_contract_facts(journal, account, fills.iter().map(fact).collect(), false)
    }

    fn bind_contract_facts(
        &mut self,
        journal: &OrderJournal,
        account: AccountId,
        facts: Vec<ExecutionFillFact>,
        partial: bool,
    ) -> anyhow::Result<()> {
        let id = journal.production_contract_request()?;
        let order = journal
            .order(id)
            .context("missing local contract request")?;
        let obs = journal
            .latest(id)
            .context("missing local contract status")?;
        let report = reports::order_report(account, order, obs)?;
        anyhow::ensure!(
            self.orders.is_empty()
                && self.facts.is_empty()
                && (if partial {
                    obs.status == BrokerOrderStatus::Partial
                } else {
                    obs.status.is_terminal()
                })
                && self.units == report.filled_qty.as_decimal()
                && order.side() == OrderSide::Buy
                && order
                    .contract_submission()
                    .is_some_and(|event| event.account_id == account),
            "expected one production contract purchase from flat inventory"
        );
        let mut expected = crate::recovery::broker_fact_prefix(&report, &facts)?;
        for row in self
            .opening
            .iter()
            .filter(|row| row.venue_order_id == report.venue_order_id)
        {
            let local = expected
                .remove(&row.trade_id)
                .context("unexpected local contract trade")?;
            let mut broker = row.clone();
            anyhow::ensure!(
                broker
                    .client_order_id
                    .is_some_and(|client| client.as_str() == id.as_str()),
                "contract trade belongs to another request"
            );

            broker.client_order_id = local.client_order_id;
            broker.ts_init = local.ts_init;
            anyhow::ensure!(
                broker == *local,
                "local contract fill differs from verified ledger"
            );
        }
        anyhow::ensure!(
            expected.is_empty(),
            "local contract fills missing from broker ledger"
        );
        self.opening
            .retain(|row| row.venue_order_id != report.venue_order_id);

        if let Some(first) = self.opening.first() {
            self.opening_at = first.ts_init;
        }
        self.local_units = self.units;
        self.facts = facts;
        self.orders.push(report);
        Ok(())
    }

    fn bind_contract_group(
        &mut self,
        journal: &OrderJournal,
        account: AccountId,
        requests: &[UUID4],
        reserve: &PurchaseReserve,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            requests == journal.production_contract_requests()?,
            "unexpected contract group"
        );
        self.bind_contract_reports(journal, account, requests, reserve)
    }

    pub(crate) fn bind_settled_contracts(
        &mut self,
        journal: &OrderJournal,
        account: AccountId,
        history: &ReconciledSpotHistory,
        held: &HashMap<InstrumentId, i64>,
    ) -> anyhow::Result<()> {
        let requests = journal.verify_settled_contracts(history, held)?;
        self.bind_contract_reports(journal, account, &requests, &PurchaseReserve::default())
    }

    fn bind_contract_reports(
        &mut self,
        journal: &OrderJournal,
        account: AccountId,
        requests: &[UUID4],
        reserve: &PurchaseReserve,
    ) -> anyhow::Result<()> {
        let [wallet] = self.balances.as_slice() else {
            anyhow::bail!("expected a single contract group wallet");
        };
        let inventory = self
            .production_inventory
            .as_ref()
            .context("missing contract inventory")?;
        let locked = crate::execution::money_nanos(wallet.locked)?;
        anyhow::ensure!(
            self.orders.is_empty()
                && self.facts.is_empty()
                && if inventory.holdings.is_empty() {
                    locked == reserve.total
                } else {
                    locked >= reserve.total
                        && (reserve.total == 0
                            || inventory.derivative_order_block()? == reserve.total)
                },
            "contract group wallet differs from open purchases"
        );

        // A partial execution needs the fresh remaining-lot valuation
        // above. With a flat account, also match the journal's exact split.
        if !reserve.requests.is_empty() && inventory.holdings.is_empty() {
            journal.verify_day_wallet(requests, *wallet)?;
        }
        let mut orders = Vec::with_capacity(requests.len());
        let mut expected = HashMap::new();
        let mut held = HashMap::new();

        for &id in requests {
            let order = journal.order(id).context("missing contract")?;
            let state = journal.latest(id).context("missing contract status")?;
            let report = reports::order_report(account, order, state)?;
            let facts = journal.contract_group_facts(id)?;
            crate::recovery::broker_fact_prefix(&report, &facts)?;
            let units = held.entry(order.instrument()).or_insert(Decimal::ZERO);
            let filled = report.filled_qty.as_decimal();
            *units = match order.side() {
                OrderSide::Buy => units.checked_add(filled),
                OrderSide::Sell => units.checked_sub(filled),
            }
            .filter(|remaining| *remaining >= Decimal::ZERO)
            .context("invalid contract group quantity")?;

            for fact in facts {
                anyhow::ensure!(
                    expected
                        .insert((fact.venue_order_id, fact.trade_id), (id, fact))
                        .is_none(),
                    "duplicate group trade"
                );
            }
            orders.push(report);
        }
        held.retain(|_, units| !units.is_zero());
        inventory.verify_positions(&held)?;
        // Preserve the ledger's chronological order, even when trades from
        // repeated purchases of the same contract are interleaved.
        let mut facts = Vec::with_capacity(expected.len());
        for broker in &self.opening {
            if let Some((id, local)) = expected.remove(&(broker.venue_order_id, broker.trade_id)) {
                let mut row = broker.clone();
                anyhow::ensure!(
                    row.client_order_id
                        .is_some_and(|client| client.as_str() == id.as_str()),
                    "foreign contract group trade"
                );
                row.client_order_id = local.client_order_id;
                row.ts_init = local.ts_init;
                anyhow::ensure!(row == local, "group trade differs from broker ledger");
                facts.push(local);
            } else {
                anyhow::ensure!(
                    journal
                        .request_for_venue(broker.venue_order_id.as_str())
                        .is_none(),
                    "unexpected group trade in opening"
                );
            }
        }
        anyhow::ensure!(expected.is_empty(), "missing group trade in ledger");
        self.opening.retain(|row| {
            journal
                .request_for_venue(row.venue_order_id.as_str())
                .is_none()
        });

        if let Some(first) = self.opening.first() {
            self.opening_at = first.ts_init;
        }
        self.local_units = self.units;
        self.facts = facts;
        self.orders = orders;
        Ok(())
    }

    fn bind_working_contract(
        &mut self,
        journal: &OrderJournal,
        account: AccountId,
        listed: &BrokerOrderObservation,
        reserve: &PurchaseReserve,
        fee: i128,
    ) -> anyhow::Result<()> {
        let id = journal.production_contract_request()?;
        let order = journal.order(id).context("missing contract purchase")?;
        let state = journal
            .latest(id)
            .context("missing working contract state")?;
        journal.verify_working_contract_charge(reserve.total, fee)?;
        let [balance] = self.balances.as_slice() else {
            anyhow::bail!("expected a single contract wallet");
        };
        anyhow::ensure!(
            self.orders.is_empty()
                && self.facts.is_empty()
                && self.units.is_zero()
                && state.status == BrokerOrderStatus::New
                && state.lots_executed == 0
                && order.side() == OrderSide::Buy
                && order.instruction() == OrderInstruction::LimitDay
                && order
                    .contract_submission()
                    .is_some_and(|event| event.account_id == account)
                && same_working_order(state, listed)
                && reserve.requests.len() == 1
                && reserve.requests.contains(id.as_str())
                && crate::execution::money_nanos(balance.locked)? == reserve.total,
            "working contract order or reserve differs from broker"
        );
        journal.verify_day_wallet(&[id], *balance)?;
        self.orders
            .push(reports::order_report(account, order, state)?);
        Ok(())
    }

    fn attach_contract_opening(
        &mut self,
        scope: &ClassScope,
        history: &ReconciledSpotHistory,
        working: Option<&PurchaseReserve>,
    ) -> anyhow::Result<()> {
        let account = Environment::Production.account_id(&history.account)?;
        let inventory = self
            .production_inventory
            .as_ref()
            .context("missing production inventory")?;

        if history.executions.is_empty() {
            history.verify_transfer_opening()?;
            anyhow::ensure!(
                inventory.holdings.is_empty()
                    && inventory
                        .futures_margin
                        .as_ref()
                        .is_some_and(|margin| !margin.has_variation())
                    && self
                        .balances
                        .iter()
                        .all(|balance| crate::execution::money_nanos(balance.locked).ok()
                            == Some(working.map_or(0, |reserve| reserve.total))),
                "unexplained positions, collateral or variation before first trade"
            );
        }
        inventory.verify_positions(&history.positions)?;
        let opening = history.opening_execution_facts(account, scope.instruments())?;
        for (instrument, units) in &history.positions {
            let facts: Vec<_> = opening
                .iter()
                .filter(|fact| fact.instrument_id == *instrument)
                .cloned()
                .collect();
            let entry = Self::derivative_entry(&facts, account, *instrument, *units)?
                .context("ambiguous derivative entry")?;
            anyhow::ensure!(
                inventory
                    .reported_averages
                    .get(instrument)
                    .is_none_or(|price| *price == entry),
                "derivative opening average differs from broker"
            );
        }
        let evidence = history
            .contract_postings
            .as_ref()
            .context("missing contract ledger")?;
        let mut state = self.account_state(account, scope);
        history.attach_cash_postings(&mut state)?;
        history.attach_bond_values(
            &mut state,
            scope.instruments(),
            inventory,
            scope.max_age_ns,
            &[],
        )?;

        if !evidence.is_empty() || state.account_type == AccountType::Margin {
            let mut info = state.info.as_ref().map_or_default(Params::to_shared_map);
            info.insert(ACCOUNT_EVIDENCE.to_owned(), json!(evidence).into());
            state.info = Some(Params::from_shared(info));
        }

        if state.account_type == AccountType::Margin {
            let statement = ClassScope::verified_margin_statement(&state)?;
            let mut info = state.info.as_ref().map_or_default(Params::to_shared_map);
            info.insert(
                PostedVariationMargin::KEY.to_owned(),
                statement
                    .encode(account, Currency::RUB(), state.ts_event)
                    .into(),
            );
            state.info = Some(Params::from_shared(info));
        }
        self.evidence.clone_from(evidence);
        self.opening_info = state.info;
        self.opening = opening;
        self.opening_at = history.as_of;
        Ok(())
    }

    fn attach_securities_opening(
        &mut self,
        scope: &ClassScope,
        history: &ReconciledSpotHistory,
        working: Option<&PurchaseReserve>,
    ) -> anyhow::Result<()> {
        let account = Environment::Production.account_id(&history.account)?;
        let inventory = self
            .production_inventory
            .as_ref()
            .context("missing production inventory")?;
        let margin = inventory
            .futures_margin
            .as_ref()
            .context("missing derivative margin")?;
        anyhow::ensure!(
            self.units.is_zero()
                && self
                    .balances
                    .iter()
                    .all(|b| crate::execution::money_nanos(b.locked).ok()
                        == Some(working.map_or(0, |reserve| reserve.total)))
                && !margin.has_variation(),
            "securities opening requires verified cash and flat derivatives"
        );
        inventory.verify_positions(&history.positions)?;
        let opening = history.opening_execution_facts(account, scope.instruments())?;
        let mut state = self.account_state(account, scope);
        history.attach_cash_postings(&mut state)?;
        history.attach_bond_values(
            &mut state,
            scope.instruments(),
            inventory,
            scope.max_age_ns,
            &[],
        )?;
        self.opening_info = state.info;
        self.opening = opening;
        self.opening_at = history.as_of;
        Ok(())
    }

    // Use the same linear netting rule as the platform. Clearing changes
    // account cash separately and must not reprice historical contracts.
    pub(crate) fn derivative_entry(
        facts: &[ExecutionFillFact],
        account: AccountId,
        instrument: InstrumentId,
        units: Decimal,
    ) -> anyhow::Result<Option<Decimal>> {
        let mut legs = Vec::with_capacity(facts.len());
        let mut gross = Decimal::ZERO;
        let mut max_price = Decimal::ZERO;
        let mut previous = None;
        let mut ambiguous = false;
        let mut net = Decimal::ZERO;

        for fact in facts {
            let qty = fact.last_qty.as_decimal();
            let price = fact.last_px.as_decimal();
            anyhow::ensure!(
                fact.account_id == account
                    && fact.instrument_id == instrument
                    && qty > Decimal::ZERO
                    && qty.fract().is_zero()
                    && matches!(fact.order_side, OrderSide::Buy | OrderSide::Sell),
                "invalid derivative execution for entry price"
            );

            if let Some((at, side)) = previous {
                anyhow::ensure!(at <= fact.ts_event, "unordered derivative executions");
                // Trade IDs do not establish chronological order within a timestamp.
                ambiguous |= at == fact.ts_event && side != fact.order_side;
                if at < fact.ts_event && net.is_zero() {
                    legs.clear();
                    ambiguous = false;
                    gross = Decimal::ZERO;
                    max_price = Decimal::ZERO;
                }
            }
            previous = Some((fact.ts_event, fact.order_side));
            let signed = if fact.order_side == OrderSide::Buy {
                qty
            } else {
                -qty
            };
            net = net
                .checked_add(signed)
                .context("derivative quantity overflow")?;
            gross = gross
                .checked_add(qty)
                .context("derivative volume overflow")?;
            max_price = max_price.max(price.abs());
            legs.push((signed, price, fact.ts_event.as_u64()));
        }
        anyhow::ensure!(
            net == units,
            "derivative entry differs from broker inventory"
        );

        if ambiguous || units.is_zero() {
            return Ok(None);
        }
        // Bound all intermediate weighted sums before calling the native fold.
        gross
            .checked_mul(max_price)
            .context("derivative entry cost overflow")?;
        let (_, average) = nautilus_model::position::fold_net_position(&legs);
        Ok(Some(average))
    }
}

impl ClassScope {
    pub(super) fn contract_ledger(
        &self,
        initial: i128,
        executions: Vec<SandboxSettlement>,
    ) -> anyhow::Result<ClassLedger> {
        fold_ledger(initial, executions, |id| {
            Ok(self.listing(id)?.manifest.family)
        })
    }

    // Account-wide variation requires a preceding futures execution. A
    // premium trade cannot establish futures exposure for a clearing debit.
    pub(super) fn posting_scope(
        &self,
        row: &Value,
        executions: &[SandboxSettlement],
    ) -> anyhow::Result<(&VerifiedInstrument, Option<UnixNanos>)> {
        let uid = row["instrumentUid"]
            .as_str()
            .context("missing derivative posting UID")?;
        let mut first = None;

        for fill in executions.iter().flat_map(|settlement| &settlement.fills) {
            let item = self.listing(fill.instrument_id)?;
            let matches = if uid.is_empty() {
                item.manifest.family == InstrumentFamily::Future
            } else {
                item.manifest.mapping.uid == uid
            };

            if matches && first.is_none_or(|(_, at)| fill.ts_event < at) {
                first = Some((item, fill.ts_event));
            }
        }
        let (item, at) = first.context("derivative posting without matching execution")?;
        Ok((item, Some(at)))
    }

    pub(crate) fn is_derivative(&self) -> bool {
        matches!(
            self.verified.manifest.family,
            InstrumentFamily::Future | InstrumentFamily::Option
        )
    }

    pub(crate) fn check_observer_journal(
        journal: &OrderJournal,
        instrument: InstrumentId,
    ) -> anyhow::Result<()> {
        journal.require_consistent_executions()?;
        journal.verify_private_recovery_inventory()?;
        anyhow::ensure!(
            journal.production_scope().len() == 1
                && journal.production_scope().contains(&instrument)
                && journal.requests().is_empty()
                && journal.contract_queue_resolved(true)?
                && !journal.has_pending_list_members()?
                && journal
                    .rest_spot_baseline()
                    .is_none_or(|history| history.transfers.is_some()),
            "derivative observation requires one anchor and no local orders"
        );

        if let Some(history) = journal.rest_spot_baseline()
            && history.executions.is_empty()
        {
            history.verify_transfer_opening()?;
        }
        Ok(())
    }

    pub(crate) fn check_derivative_journal(&self, journal: &OrderJournal) -> anyhow::Result<()> {
        Self::check_observer_journal(journal, self.instrument())?;
        if let Some(history) = journal.rest_spot_baseline() {
            anyhow::ensure!(
                !self.contracts_only() || history.contract_postings.is_some(),
                "derivative journal opening scope changed"
            );
            history.opening_execution_facts(
                Environment::Production.account_id(journal.account())?,
                self.instruments(),
            )?;
        }
        Ok(())
    }

    fn contracts_only(&self) -> bool {
        self.instruments().iter().all(|item| {
            matches!(
                item.manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            )
        })
    }

    fn contract_history(
        &self,
        account: &str,
        opened: UnixNanos,
    ) -> anyhow::Result<history_recovery::ContractHistory<'_>> {
        Ok(history_recovery::ContractHistory {
            environment: Environment::Production,
            account: Environment::Production.account_id(account)?,
            opened,
            instruments: self.instruments(),
            book: &self.book,
        })
    }

    pub(crate) async fn reconcile_observer_opening(
        &self,
        client: &TBankClient,
        owner: &mut SandboxOrderClient,
    ) -> anyhow::Result<Vec<FillReport>> {
        let (history, cut, _) = self
            .verified_observer_opening(client, owner, &HashSet::new())
            .await?;
        let fills = cut
            .opening
            .into_iter()
            .map(ExecutionFillFact::into_final_report)
            .collect::<anyhow::Result<Vec<_>>>()?;
        owner.retain_observer_opening(history)?;
        Ok(fills)
    }

    pub(crate) async fn verified_observer_opening(
        &self,
        client: &TBankClient,
        owner: &SandboxOrderClient,
        report_ids: &HashSet<&str>,
    ) -> anyhow::Result<(ReconciledSpotHistory, ClassCut, Vec<OrderStatusReport>)> {
        self.check_derivative_journal(owner.journal())?;
        self.verified_contract_history(client, owner, report_ids)
            .await
    }

    pub(crate) async fn verified_contract_history(
        &self,
        client: &TBankClient,
        owner: &SandboxOrderClient,
        report_ids: &HashSet<&str>,
    ) -> anyhow::Result<(ReconciledSpotHistory, ClassCut, Vec<OrderStatusReport>)> {
        let started_at = clock();
        anyhow::ensure!(
            client.environment() == Environment::Production && self.is_derivative(),
            "expected production derivative observer"
        );
        owner.verify_no_stops().await?;
        anyhow::ensure!(
            owner.active_requests().await?.is_empty(),
            "active orders prevent observer opening"
        );
        let (history, inventory, reports) = {
            let account = owner.journal().account();
            let access = client.account_access(account).await?;
            let opened = access
                .opened_at
                .context("missing derivative account opening time")?;
            let scope = self.contract_history(account, opened)?;
            let inventory = client
                .account_observation(account, self.instruments())
                .await?;
            let (history, _, reports) = client
                .read_contract_orders(&scope, self.max_pages, None, Some(report_ids))
                .await?;
            (history, inventory, reports)
        };
        owner.journal().verify_spot_income(&history)?;
        owner.verify_no_stops().await?;
        anyhow::ensure!(
            owner.active_requests().await?.is_empty(),
            "active orders during observer opening"
        );

        if history.executions.is_empty() {
            history.verify_transfer_opening()?;
        }
        let (mut cut, update) = self
            .production_derivative_cut(client, owner.journal().account(), Some(&history), None)
            .await?;
        anyhow::ensure!(update.is_none(), "cash changed during opening verification");
        cut.verify_quiet_inventory(&inventory, clock(), self.max_age_ns)?;
        cut.started_at = started_at;
        cut.require_fresh(clock(), self.max_age_ns)?;
        owner.journal().preserve_opening_time(&mut cut.opening);
        Ok((history, cut, reports))
    }

    pub(super) async fn local_contract_cut(
        &self,
        client: &TBankClient,
        owner: &mut SandboxOrderClient,
        account: AccountId,
    ) -> anyhow::Result<ClassCut> {
        let requests = owner.journal().production_contract_requests()?;
        if requests.len() > 1 {
            return self
                .contract_group_cut(client, owner, account, &requests, clock(), None)
                .await;
        }
        let id = owner.journal().production_contract_request()?;
        let order = owner
            .journal()
            .order(id)
            .context("missing local contract intent")?;
        anyhow::ensure!(
            order.instrument() == self.instrument() && order.matches_listing(&self.verified),
            "production contract differs from retained listing"
        );
        let start = clock();
        let active =
            crate::reconciliation::active_derivative_orders(client, owner.journal(), &self.book)
                .await?;

        if let [listed] = active.as_slice() {
            return self
                .working_contract_cut(client, owner, account, listed, start)
                .await;
        }
        anyhow::ensure!(active.is_empty(), "ambiguous local contract inventory");
        let (history, mut cut, _) = self
            .verified_contract_history(client, owner, &HashSet::new())
            .await?;
        let opening = owner
            .journal()
            .rest_spot_baseline()
            .context("missing local contract opening")?;
        let fills = if opening.observer_new_orders(&history)?.is_empty() {
            // An empty operations response alone cannot resolve a lost acknowledgement.
            let state = owner.recover(id).await?;
            anyhow::ensure!(
                state.status.is_terminal() && state.lots_executed == 0,
                "unresolved production contract order"
            );
            Vec::new()
        } else {
            owner.retain_contract_execution(history)?
        };
        owner.journal().verify_private_recovery_inventory()?;
        cut.bind_local_contract(owner.journal(), account, &fills)?;
        cut.require_fresh(clock(), self.max_age_ns)?;
        Ok(cut)
    }

    pub(crate) async fn recover_contract_group(
        &self,
        client: &TBankClient,
        owner: &mut SandboxOrderClient,
        requests: &[UUID4],
    ) -> anyhow::Result<Vec<FillReport>> {
        let start = clock();
        let account = owner.account_id()?;
        let journal = owner.journal();
        let opening = journal
            .rest_spot_baseline()
            .context("missing contract opening")?;
        anyhow::ensure!(
            client.environment() == Environment::Production
                && self.is_derivative()
                && requests.len() > 1
                && requests == journal.production_contract_requests()?,
            "expected production contract group"
        );
        owner.verify_no_stops().await?;
        let access = client.account_access(journal.account()).await?;
        anyhow::ensure!(
            access.opened_at == Some(opening.opened_at),
            "contract account opening changed"
        );
        let before = client
            .account_observation(journal.account(), self.instruments())
            .await?;
        let cut = self
            .contract_group_cut(client, owner, account, requests, start, Some(&before))
            .await?;
        cut.settled_contract_fills()
    }

    // Price each outstanding purchase against its own incremental risk
    // decision. An unchanged aggregate block cannot prove the split.
    async fn contract_group_cut(
        &self,
        client: &TBankClient,
        owner: &mut SandboxOrderClient,
        account: AccountId,
        requests: &[UUID4],
        start: UnixNanos,
        quiet_inventory: Option<&AccountObservation>,
    ) -> anyhow::Result<ClassCut> {
        let active =
            crate::reconciliation::active_derivative_orders(client, owner.journal(), &self.book)
                .await?;
        anyhow::ensure!(
            quiet_inventory.is_none() || active.is_empty(),
            "active orders prevent contract settlement"
        );
        let journal = owner.journal();
        let opening = journal
            .rest_spot_baseline()
            .context("missing contract opening")?;
        let scope = self.contract_history(journal.account(), opening.opened_at)?;
        let mut partial = HashMap::new();

        for row in &active {
            if row.status == BrokerOrderStatus::Partial {
                partial.insert(
                    row.venue_order_id.as_str(),
                    journal
                        .order(row.request_id)
                        .context("unknown partial contract")?,
                );
            }
        }
        let history = client
            .read_local_contracts(&scope, self.max_pages, &partial)
            .await?;
        let executed: HashSet<_> = history
            .orders
            .values()
            .map(|order| order.request_id.as_str())
            .collect();
        let unexecuted: Vec<_> = requests
            .iter()
            .copied()
            .filter(|id| !executed.contains(id.as_str()))
            .collect();
        let unfilled =
            read_contract_states(&unexecuted, |id| owner.read_contract_state(id)).await?;
        let progress = journal.contract_group_progress(&history, &active, unfilled)?;
        let mut reserve = PurchaseReserve::default();
        let mut previous = None;
        let mut margins = HashMap::new();
        let mut listings = HashMap::new();

        for row in &progress {
            let state = &row.observation;
            let id = state.request_id;
            let order = journal.order(id).context("missing DAY purchase")?;
            let item = self.listing(order.instrument())?;
            anyhow::ensure!(
                order.matches_listing(item),
                "changed contract in working DAY group"
            );

            if !state.status.is_terminal() {
                // Repeated contracts share one verified reference in this
                // cut only. Each remaining order still gets its own price.
                let item = match listings.entry(order.instrument()) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry.insert(item.refreshed(client, &self.book).await?),
                };
                let at = clock();
                item.require_derivative_window(at)?;
                let terms = self.book.resolve(order.instrument(), at, at)?;
                anyhow::ensure!(
                    order.matches_listing(item) && terms.id == order.terms_id(),
                    "contract group terms changed"
                );
                let (amount, fee) = Self::purchase_cost(
                    client,
                    order,
                    order.lots() - state.lots_executed,
                    item,
                    terms,
                    &mut margins,
                )
                .await?;
                let before = reserve.total;
                reserve.add(id.as_str(), item.manifest.family, amount, fee)?;

                if state.lots_executed == 0 {
                    journal.verify_contract_charge(
                        id,
                        previous,
                        reserve.total - before,
                        crate::execution::money_nanos(fee)?,
                    )?;
                }
            }
            previous = Some(id);
        }
        let working = (!active.is_empty()).then_some(&reserve);
        let (mut cut, update) = self
            .production_derivative_cut(client, journal.account(), Some(&history), working)
            .await?;
        anyhow::ensure!(update.is_none(), "cash changed with working contracts");
        journal.preserve_opening_time(&mut cut.opening);
        if let Some(first) = cut.opening.first() {
            cut.opening_at = first.ts_init;
        }

        let unfilled =
            read_contract_states(&unexecuted, |id| owner.read_contract_state(id)).await?;
        let confirmed =
            crate::reconciliation::active_derivative_orders(client, journal, &self.book).await?;
        owner.verify_no_stops().await?;

        if let Some(before) = quiet_inventory {
            anyhow::ensure!(
                confirmed.is_empty(),
                "active orders during contract settlement"
            );
            cut.verify_quiet_inventory(before, clock(), self.max_age_ns)?;
        }
        let final_rows = journal.contract_group_progress(&history, &confirmed, unfilled)?;
        anyhow::ensure!(
            progress.len() == final_rows.len()
                && progress
                    .iter()
                    .zip(&final_rows)
                    .all(|(a, b)| same_working_order(&a.observation, &b.observation)),
            "contract orders changed during wallet observation"
        );
        cut.include_contract_reads(start, clock(), self.max_age_ns)?;
        owner.retain_contract_group(history, confirmed, final_rows)?;
        let journal = owner.journal();
        journal.verify_private_recovery_inventory()?;
        verify_contract_group(journal, requests, &active, &reserve)?;
        cut.bind_contract_group(journal, account, requests, &reserve)?;
        cut.require_fresh(clock(), self.max_age_ns)?;
        Ok(cut)
    }

    // A stopped-node preview must leave the journal untouched. Require
    // unfilled purchases on both sides of the collateral observation.
    pub(crate) async fn working_day_snapshot(
        &self,
        client: &TBankClient,
        owner: &SandboxOrderClient,
        requests: &[UUID4],
    ) -> anyhow::Result<ClassCut> {
        let start = clock();
        let journal = owner.journal();
        anyhow::ensure!(
            requests == journal.ordered_contracts()?
                && requests.iter().all(|id| !journal.has_cancel_intent(*id)),
            "expected the full uncanceled DAY group"
        );
        let opening = journal
            .rest_spot_baseline()
            .context("missing contract opening")?;
        let active =
            crate::reconciliation::active_derivative_orders(client, journal, &self.book).await?;
        anyhow::ensure!(active.len() == requests.len(), "incomplete DAY inventory");
        owner.verify_no_stops().await?;
        let mut reserve = PurchaseReserve::default();
        let mut margins = HashMap::new();
        let mut prior = None;
        let mut states = read_contract_states(requests, |id| owner.read_contract_state(id)).await?;

        for &id in requests {
            let order = journal.order(id).context("missing working DAY order")?;
            let saved = journal.latest(id).context("missing working DAY outcome")?;
            let (raw, observed) = states.remove(&id).context("missing working DAY state")?;
            let current = BrokerOrderObservation::decode_unfilled_contract(order, &raw, observed)?;
            anyhow::ensure!(
                current.status == BrokerOrderStatus::New
                    && same_working_order(saved, &current)
                    && observed >= saved.observed_at
                    && !journal.has_cancel_intent(id),
                "DAY purchase changed before repricing"
            );
            let item = self.listing(order.instrument())?;
            let at = clock();
            item.require_derivative_window(at)?;
            let terms = self.book.resolve(order.instrument(), at, at)?;
            anyhow::ensure!(
                order.matches_listing(item) && order.terms_id() == terms.id,
                "working DAY listing changed"
            );
            let (amount, fee) =
                Self::purchase_cost(client, order, order.lots(), item, terms, &mut margins).await?;
            let before = reserve.total;
            reserve.add(id.as_str(), item.manifest.family, amount, fee)?;
            journal.verify_contract_charge(
                id,
                prior,
                reserve.total - before,
                crate::execution::money_nanos(fee)?,
            )?;
            prior = Some(id);
        }
        verify_contract_group(journal, requests, &active, &reserve)?;
        let scope = self.contract_history(journal.account(), opening.opened_at)?;
        let (history, _, _) = client
            .read_contract_orders(&scope, self.max_pages, None, Some(&HashSet::new()))
            .await?;
        journal.verify_spot_income(&history)?;
        anyhow::ensure!(
            !opening.verify_observer_refresh(&history)? && history.positions.is_empty(),
            "working DAY ledger changed"
        );
        let (mut cut, update) = self
            .production_derivative_cut(client, journal.account(), Some(&history), Some(&reserve))
            .await?;
        anyhow::ensure!(update.is_none(), "cash changed with working DAY purchases");
        let confirmed =
            crate::reconciliation::active_derivative_orders(client, journal, &self.book).await?;
        owner.verify_no_stops().await?;
        verify_contract_group(journal, requests, &confirmed, &reserve)?;
        journal.verify_private_recovery_inventory()?;
        cut.bind_contract_reports(journal, owner.account_id()?, requests, &reserve)?;
        cut.include_contract_reads(start, clock(), self.max_age_ns)?;
        Ok(cut)
    }

    async fn working_contract_cut(
        &self,
        client: &TBankClient,
        owner: &mut SandboxOrderClient,
        account: AccountId,
        listed: &BrokerOrderObservation,
        start: UnixNanos,
    ) -> anyhow::Result<ClassCut> {
        let id = owner.journal().production_contract_request()?;
        let partial = listed.status == BrokerOrderStatus::Partial;
        anyhow::ensure!(
            listed.request_id == id
                && (partial || listed.status == BrokerOrderStatus::New)
                && listed.order_date.is_some(),
            "expected one working local DAY purchase"
        );

        if !partial {
            let initial = owner.recover(id).await?;
            anyhow::ensure!(
                same_working_order(&initial, listed),
                "working contract changed before pricing"
            );
        }
        let journal = owner.journal();
        let order = journal.order(id).context("missing contract intent")?;
        let item = self.verified.refreshed(client, &self.book).await?;
        let at = clock();
        item.require_derivative_window(at)?;
        let terms = self.book.resolve(self.instrument(), at, at)?;
        anyhow::ensure!(
            order.matches_listing(&item) && terms.id == order.terms_id(),
            "working contract terms changed"
        );
        let (amount, fee) = Self::purchase_cost(
            client,
            order,
            order.lots() - listed.lots_executed,
            &item,
            terms,
            &mut HashMap::new(),
        )
        .await?;
        let mut reserve = PurchaseReserve::default();
        reserve.add(id.as_str(), item.manifest.family, amount, fee)?;
        let fee = crate::execution::money_nanos(fee)?;
        if !partial {
            journal.verify_working_contract_charge(reserve.total, fee)?;
        }
        let opening = journal
            .rest_spot_baseline()
            .context("missing working contract opening")?;
        let scope = self.contract_history(journal.account(), opening.opened_at)?;
        let current = if partial {
            client
                .read_local_contracts(
                    &scope,
                    self.max_pages,
                    &HashMap::from([(listed.venue_order_id.as_str(), order)]),
                )
                .await?
        } else {
            let (current, _, _) = client
                .read_contract_orders(&scope, self.max_pages, None, Some(&HashSet::new()))
                .await?;
            anyhow::ensure!(
                !opening.verify_observer_refresh(&current)?,
                "working contract ledger changed"
            );
            current
        };
        journal.verify_spot_income(&current)?;
        let (mut cut, update) = self
            .production_derivative_cut(client, journal.account(), Some(&current), Some(&reserve))
            .await?;
        anyhow::ensure!(update.is_none(), "cash changed with working contract");
        journal.preserve_opening_time(&mut cut.opening);
        if let Some(first) = cut.opening.first() {
            cut.opening_at = first.ts_init;
        }

        if !partial {
            let confirmed = owner.recover(id).await?;
            anyhow::ensure!(
                same_working_order(&confirmed, listed),
                "working contract state changed"
            );
        }
        let active =
            crate::reconciliation::active_derivative_orders(client, owner.journal(), &self.book)
                .await?;
        anyhow::ensure!(
            matches!(active.as_slice(), [row] if same_working_order(row, listed)),
            "working contract changed during wallet observation"
        );
        owner.verify_no_stops().await?;
        if partial {
            owner
                .journal()
                .verify_partial_contract(&current, &active[0])?;
            let facts = owner.retain_partial_contract(current, listed)?;
            owner.journal().verify_private_recovery_inventory()?;
            cut.bind_contract_facts(owner.journal(), account, facts, true)?;
        } else {
            owner.journal().verify_private_recovery_inventory()?;
            cut.bind_working_contract(owner.journal(), account, listed, &reserve, fee)?;
        }
        let end = clock();
        cut.require_fresh(end, self.max_age_ns)?;
        cut.started_at = start;
        cut.at = end;
        cut.require_fresh(end, self.max_age_ns)?;
        Ok(cut)
    }

    pub(crate) async fn working_observer_cut(
        &self,
        client: &TBankClient,
        owner: &SandboxOrderClient,
        prior: &crate::provider::ReconciledDays,
        reports: &[OrderStatusReport],
        report_ids: &HashSet<&str>,
    ) -> anyhow::Result<(ClassCut, Vec<OrderStatusReport>)> {
        let start = reports
            .iter()
            .map(|report| report.ts_init)
            .min()
            .context("missing working reports")?;
        let journal = owner.journal();
        self.check_derivative_journal(journal)?;
        let account = journal.account();
        let id = Environment::Production.account_id(account)?;
        anyhow::ensure!(
            client.environment() == Environment::Production
                && reports.iter().all(|row| row.account_id == id),
            "working orders differ from reconciled DAY purchases"
        );
        let requests = prior
            .purchase_requests(reports)
            .context("incomplete working DAY coverage")?;
        let mut reserve = PurchaseReserve::default();
        let mut margins = HashMap::new();
        let mut verified = HashMap::new();

        for row in reports.iter().filter(|row| row.order_status.is_open()) {
            let instrument = row.instrument_id;
            if let Entry::Vacant(entry) = verified.entry(instrument) {
                entry.insert(
                    self.listing(instrument)?
                        .refreshed(client, &self.book)
                        .await?,
                );
            }
            let item = &verified[&instrument];
            let at = clock();
            item.require_derivative_window(at)?;
            let terms = self.book.resolve(instrument, at, at)?;
            let request = row.client_order_id.context("missing working request")?;
            // This local price probe never enters the submission journal.
            let order = PreparedOrder::prepare(
                account,
                UUID4::new(),
                request,
                item,
                terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                row.quantity.as_decimal(),
                row.price.map(|price| price.as_decimal()),
                at,
                self.max_age_ns,
            )?;
            let (amount, fee) =
                Self::purchase_cost(client, &order, order.lots(), item, terms, &mut margins)
                    .await?;
            reserve.add(request.as_str(), item.manifest.family, amount, fee)?;
        }

        anyhow::ensure!(requests == reserve.requests, "incomplete purchase reserve");
        let opening = journal.rest_spot_baseline();
        let historical = if let Some(history) = opening {
            let scope = self.contract_history(account, history.opened_at)?;
            let (current, _, historical) = client
                .read_contract_orders(&scope, self.max_pages, None, Some(report_ids))
                .await?;
            journal.verify_spot_income(&current)?;
            anyhow::ensure!(
                !history.verify_observer_refresh(&current)?,
                "opening ledger changed with active orders"
            );
            historical
        } else {
            anyhow::ensure!(report_ids.is_empty(), "missing opening ledger");
            Vec::new()
        };
        let (mut cut, update) = self
            .production_derivative_cut(client, account, opening, Some(&reserve))
            .await?;
        anyhow::ensure!(update.is_none(), "cash changed with working orders");
        let confirmed = self.read_observer_limits(client, owner, prior).await?;
        anyhow::ensure!(
            prior.purchase_requests(&confirmed).as_ref() == Some(&reserve.requests)
                && confirmed.iter().all(|row| row.account_id == id),
            "working purchases changed during collateral verification"
        );
        let confirmed_at = clock();
        cut.require_fresh(confirmed_at, self.max_age_ns)?;
        cut.orders = confirmed;
        cut.started_at = start;
        cut.at = confirmed_at;
        cut.require_fresh(confirmed_at, self.max_age_ns)?;
        journal.preserve_opening_time(&mut cut.opening);
        Ok((cut, historical))
    }

    pub(super) async fn production_derivative_cut(
        &self,
        client: &TBankClient,
        account: &str,
        opening: Option<&ReconciledSpotHistory>,
        working: Option<&PurchaseReserve>,
    ) -> anyhow::Result<(ClassCut, Option<ReconciledSpotHistory>)> {
        anyhow::ensure!(
            client.environment() == Environment::Production && self.is_derivative(),
            "expected production derivatives"
        );
        let started_at = clock();
        let before = client.audit_production_margin(account).await?;
        let access = client.account_access(account).await?;
        let mut update = None;

        if let Some(history) = opening {
            anyhow::ensure!(
                access.opened_at == Some(history.opened_at),
                "mixed opening account changed"
            );
            let through = clock();
            let rows = crate::reconciliation::account_operations(
                client,
                account,
                history.opened_at,
                through,
                self.max_pages,
            )
            .await?;

            let scope = self.contract_history(account, history.opened_at)?;
            let replay = scope.replay(through, rows)?;
            if history.contract_postings != replay.contract_postings
                || history.transfers != replay.transfers
                || history.dividends != replay.dividends
                || history.bond_coupons != replay.bond_coupons
            {
                // A cash change requires fresh order evidence between two
                // matching operation reads before checking the wallet.
                let (confirmed, _, _) = client
                    .read_contract_orders(&scope, self.max_pages, None, Some(&HashSet::new()))
                    .await?;
                replay.verify_replay(&confirmed)?;
                anyhow::ensure!(
                    history.verify_observer_refresh(&confirmed)?,
                    "missing observer cash update"
                );
                update = Some(confirmed);
            } else {
                history.verify_replay(&replay)?;
            }
        }
        let (prior, mut inventory, balance, _) = client
            .derivative_observations(
                account,
                self.instruments(),
                |account, positions, portfolio, items, windows| {
                    crate::production_cash::decode_derivative_inventory(
                        account,
                        positions,
                        portfolio,
                        items,
                        windows,
                        working.map(|reserve| reserve.total),
                    )
                },
                self.max_age_ns,
                working.map(|reserve| (&reserve.requests, reserve.total)),
            )
            .await?;
        let after = client.audit_production_margin(account).await?;
        let flat = inventory.holdings.iter().all(|h| h.quantity == 0);

        if let Some(reserve) = working {
            reserve.verify_margin(before.as_ref(), after.as_ref())?;
            if flat {
                for audit in [&before, &after].into_iter().flatten() {
                    anyhow::ensure!(
                        audit.liquid_portfolio == balance.total
                            && audit.margin.initial.is_zero()
                            && audit.margin.maintenance.is_zero()
                            && audit.funds_shortfall.is_zero(),
                        "unexplained exposure with only working purchases"
                    );
                }
            }
        } else if flat {
            verify_flat_margin(balance.total, before.as_ref(), after.as_ref())?;
        } else {
            verify_held_margin(before.as_ref(), after.as_ref())?;
        }
        inventory.reported_averages = inventory
            .holdings
            .iter()
            .filter_map(|h| {
                inventory
                    .stable_average(&prior, h.instrument)
                    .map(|px| (h.instrument, px))
            })
            .collect();
        let audit = ProductionCashAudit {
            access,
            balance,
            inventory,
        };
        let mut cut = if flat && working.is_none() {
            self.flat_derivative_cut(audit, started_at, clock())?
        } else {
            self.observed_derivative_cut(audit, started_at, clock())?
        };

        if let Some(reserve) = working {
            anyhow::ensure!(
                cut.balances[0].locked.as_decimal()
                    >= Decimal::try_from_i128_with_scale(reserve.total, 9)?,
                "working cash is not fully reserved"
            );
        }

        if let Some(history) = update.as_ref().or(opening) {
            if history.contract_postings.is_some() {
                cut.attach_contract_opening(self, history, working)?;
            } else {
                let current = cut
                    .production_inventory
                    .as_ref()
                    .context("missing production inventory")?;
                anyhow::ensure!(
                    current.account == history.account,
                    "history inventory account mismatch"
                );
                current.recovery_cash_balance(history.cash_nanos)?;
                cut.attach_securities_opening(self, history, working)?;
            }
        }
        Ok((cut, update))
    }

    fn flat_derivative_cut(
        &self,
        audit: ProductionCashAudit,
        started_at: UnixNanos,
        at: UnixNanos,
    ) -> anyhow::Result<ClassCut> {
        anyhow::ensure!(
            audit.access.account == audit.inventory.account
                && started_at <= audit.access.window.started_at
                && audit.inventory.portfolio_window.received_at <= at
                && audit.inventory.holdings.is_empty()
                && audit.inventory.reported_cash_exposure_rub_nanos == Some(0)
                && audit.balance.total.as_decimal() >= Decimal::ZERO
                && audit.balance.locked.as_decimal().is_zero(),
            "invalid flat production account observation"
        );

        self.observed_derivative_cut(audit, started_at, at)
    }

    fn observed_derivative_cut(
        &self,
        audit: ProductionCashAudit,
        started_at: UnixNanos,
        at: UnixNanos,
    ) -> anyhow::Result<ClassCut> {
        anyhow::ensure!(
            audit.access.account == audit.inventory.account
                && started_at <= audit.access.window.started_at
                && audit.access.window.received_at <= audit.inventory.positions_window.started_at
                && audit.inventory.portfolio_window.received_at <= at,
            "invalid production derivative chronology"
        );
        let account = Environment::Production.account_id(&audit.access.account)?;
        let positions =
            audit
                .inventory
                .security_position_reports(account, self.instruments(), None)?;
        let units = positions
            .iter()
            .find(|r| r.instrument_id == self.instrument())
            .context("missing anchor position")?
            .signed_decimal_qty;

        for listing in self.instruments() {
            let contract = matches!(
                listing.manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            );
            anyhow::ensure!(
                listing.observed_at <= started_at
                    && (!contract
                        || (listing
                            .manifest
                            .expected_activation
                            .is_some_and(|start| start <= started_at)
                            && listing
                                .manifest
                                .expected_expiry
                                .is_some_and(|expiry| at < expiry)))
                    && self
                        .book
                        .resolve(listing.manifest.mapping.instrument, at, at)?
                        .id
                        == listing.terms_id,
                "production derivative outside verified contract lifetime"
            );
        }
        let cut = ClassCut {
            sandbox_contracts: None,
            sandbox_risk: None,
            posted_margin: None,
            option_cash: None,
            opening_info: None,
            futures_margin: audit.inventory.futures_margin.clone(),
            production_inventory: Some(Box::new(audit.inventory)),
            opening: Vec::new(),
            opening_at: at,
            local_units: Decimal::ZERO,
            orders: Vec::new(),
            facts: Vec::new(),
            units,
            balances: vec![audit.balance],
            started_at,
            at,
            deliveries: BTreeMap::new(),
            evidence: BTreeMap::new(),
            bond: None,
        };
        cut.require_fresh(at, self.max_age_ns)?;
        Ok(cut)
    }
}

fn verify_held_margin(
    before: Option<&ProductionMarginAudit>,
    after: Option<&ProductionMarginAudit>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        before.is_some() == after.is_some(),
        "margin access changed during observation"
    );

    for margin in [before, after].into_iter().flatten() {
        // Some accounts report a signed shortfall even when collateral
        // exceeds requirements. Accept only the exact independently observed difference.
        let zero = Money::zero(Currency::RUB());
        let signed_shortfall = margin.margin.initial.checked_sub(margin.liquid_portfolio);
        anyhow::ensure!(
            (margin.funds_shortfall == zero
                || (margin.funds_shortfall < zero
                    && signed_shortfall == Some(margin.funds_shortfall)))
                && margin.margin.initial == margin.margin_with_orders
                && margin.liquid_portfolio >= margin.margin.initial
                && margin.liquid_portfolio >= margin.margin.maintenance,
            "production portfolio has a margin deficit or unexplained order reserve"
        );
    }
    Ok(())
}

fn verify_flat_margin(
    balance: Money,
    before: Option<&ProductionMarginAudit>,
    after: Option<&ProductionMarginAudit>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        before.is_some() == after.is_some(),
        "margin access changed during observation"
    );
    let zero = Money::zero(Currency::RUB());

    for margin in [before, after].into_iter().flatten() {
        anyhow::ensure!(
            margin.liquid_portfolio == balance
                && margin.margin.initial == zero
                && margin.margin.maintenance == zero
                && margin.margin_with_orders == zero
                && margin.funds_shortfall == zero,
            "production derivative account has unexplained collateral or debt"
        );
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use nautilus_common::cache::Cache;
    use nautilus_model::{
        enums::AvgPxReconciliation, identifiers::ClientId, orders::Order,
        reports::ExecutionMassStatus, types::MarginBalance,
    };

    use super::*;
    use crate::accounts::{AccountAccess, ObservationWindow, decode};

    #[tokio::test]
    async fn contract_state_reads_preserve_identity_across_pairs_and_tail() {
        use std::cell::Cell;

        let ids = [UUID4::new(), UUID4::new(), UUID4::new()];
        let in_flight = Cell::new(0);
        let peak = Cell::new(0);
        let completed = Cell::new(0_u64);
        let read = |id| {
            let (in_flight, peak, completed) = (&in_flight, &peak, &completed);
            async move {
                in_flight.set(in_flight.get() + 1);
                peak.set(peak.get().max(in_flight.get()));
                tokio::task::yield_now().await;

                if id == ids[0] {
                    tokio::task::yield_now().await;
                }
                completed.set(completed.get() + 1);
                in_flight.set(in_flight.get() - 1);
                Ok((json!(id), completed.get().into()))
            }
        };
        assert!(read_contract_states(&[], read).await.unwrap().is_empty());
        assert!(
            read_contract_states(&[ids[0], ids[1], ids[0]], read)
                .await
                .is_err()
        );
        assert_eq!(completed.get(), 0);
        let rows = read_contract_states(&ids, read).await.unwrap();
        assert_eq!(peak.get(), 2);
        assert_eq!(rows.len(), 3);
        for (index, time) in [(0, 2_u64), (1, 1), (2, 3)] {
            assert_eq!(rows[&ids[index]], (json!(ids[index]), time.into()));
        }
        let again = read_contract_states(&ids, read).await.unwrap();
        assert_eq!(again[&ids[0]].1.as_u64(), 5);
        assert_eq!(completed.get(), 6);
    }

    #[tokio::test]
    async fn contract_state_reads_stop_before_later_pairs_on_error() {
        use std::cell::Cell;

        let ids = [UUID4::new(), UUID4::new(), UUID4::new()];
        let calls = Cell::new(0);
        let result = read_contract_states(&ids, |id| {
            calls.set(calls.get() + 1);
            async move {
                anyhow::ensure!(id != ids[1], "unavailable state");
                Ok((json!(id), 1.into()))
            }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(calls.get(), 2);
    }

    pub(crate) fn check_local_contract_replay(
        path: &std::path::Path,
        scope: &ClassScope,
        journal: &OrderJournal,
        history: &ReconciledSpotHistory,
        fills: &[FillReport],
        cache: &Cache,
    ) -> Cache {
        contract_replay_snapshot(path, scope, journal, history, fills, cache).0
    }

    pub(crate) fn contract_replay_snapshot(
        path: &std::path::Path,
        scope: &ClassScope,
        journal: &OrderJournal,
        history: &ReconciledSpotHistory,
        fills: &[FillReport],
        cache: &Cache,
    ) -> (Cache, AccountState, ExecutionMassStatus) {
        let account = Environment::Production
            .account_id(&history.account)
            .unwrap();
        let client = ClientId::from("TBANK");
        let requests = journal.production_contract_requests().unwrap();
        let id = requests[0];
        let group = requests.len() > 1;
        let trader = journal
            .order(id)
            .unwrap()
            .contract_submission()
            .unwrap()
            .trader_id;
        let units = history
            .positions
            .get(&scope.instrument())
            .copied()
            .unwrap_or_default();
        let at = history.as_of.as_u64();
        let window = |offset: u64| ObservationWindow {
            started_at: (at + offset).into(),
            received_at: (at + offset + 1).into(),
        };
        let (key, kind) = if scope.verified.manifest.family == InstrumentFamily::Future {
            ("futures", "futures")
        } else {
            ("options", "option")
        };
        let cash = json!({"currency":"rub","units":(history.cash_nanos / 1_000_000_000).to_string(),
            "nano":history.cash_nanos % 1_000_000_000});
        let mut positions = json!({"accountId":"account","money":[cash],
            "blocked":[{"currency":"rub","units":"0"}],(key):[{"instrumentUid":"uid","positionUid":"pos",
            "balance":units.to_string()}]});
        let mut portfolio = json!({"accountId":"account","positions":[
            {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
            "ticker":"RUB000UTSTOM","currentPrice":{"currency":"rub","units":"1"},
            "quantity":cash,"blockedLots":{"units":"0"}},
            {"instrumentUid":"uid","positionUid":"pos","instrumentType":kind,
            "quantity":{"units":units.to_string()}}
        ],"totalVarMargin":{"currency":"rub","units":"0"}});

        if units.is_zero() {
            positions[key] = json!([]);
            for field in ["totalAmountShares", "totalAmountBonds", "totalAmountEtf"] {
                portfolio[field] = json!({"currency":"rub","units":"0"});
            }
            portfolio["totalAmountCurrencies"] = cash.clone();
            portfolio["totalAmountPortfolio"] = cash.clone();
            portfolio["positions"].as_array_mut().unwrap().pop();
        }

        if group && !history.positions.is_empty() {
            for item in &scope.instruments()[1..] {
                let m = &item.manifest;
                let Some(&units) = history.positions.get(&m.mapping.instrument) else {
                    continue;
                };
                let (key, kind) = if m.family == InstrumentFamily::Future {
                    ("futures", "futures")
                } else {
                    ("options", "option")
                };
                positions[key] = json!([{"instrumentUid":m.mapping.uid,"positionUid":m.position_uid,"balance":units.to_string()}]);
                portfolio["positions"].as_array_mut().unwrap().push(
                    json!({"instrumentUid":m.mapping.uid,"positionUid":m.position_uid,
                    "instrumentType":kind,"quantity":{"units":units.to_string()}}),
                );
            }
        }
        let state = journal.latest(id).unwrap();
        let partial = state.status == BrokerOrderStatus::Partial;
        let working = !journal.pending().is_empty();
        let mut reserve = PurchaseReserve::default();

        let guarantee =
            if partial && (group || scope.verified.manifest.family == InstrumentFamily::Future) {
                10
            } else {
                0
            };

        if group && working {
            for id in journal.pending() {
                let order = journal.order(id).unwrap();
                reserve
                    .add(
                        id.as_str(),
                        order.family().unwrap(),
                        if journal.latest(id).unwrap().lots_executed > 0 {
                            Money::from("12.50 RUB")
                        } else {
                            Money::from("25 RUB")
                        },
                        Money::from("0.01 RUB"),
                    )
                    .unwrap();
            }
            let free = history.cash_nanos - reserve.total;
            positions["money"][0] = json!({"currency":"rub","units":(free/1_000_000_000).to_string(),"nano":free%1_000_000_000});
            let locked = json!({"currency":"rub","units":(reserve.total/1_000_000_000+guarantee).to_string(),"nano":reserve.total%1_000_000_000});
            positions["blocked"][0] = locked.clone();
            portfolio["positions"][0]["blockedLots"] = locked;
        } else if partial {
            let free = history.cash_nanos - 12_510_000_000;
            positions["money"][0] = json!({"currency":"rub","units":(free/1_000_000_000).to_string(),"nano":free%1_000_000_000});
            positions["blocked"][0] =
                json!({"currency":"rub","units":(12+guarantee).to_string(),"nano":510_000_000});
            portfolio["positions"][0]["blockedLots"] =
                json!({"units":(12+guarantee).to_string(),"nano":510_000_000});
            reserve
                .add(
                    id.as_str(),
                    scope.verified.manifest.family,
                    Money::from("12.50 RUB"),
                    Money::from("0.01 RUB"),
                )
                .unwrap();
        } else if working {
            positions["money"][0] = json!({"currency":"rub","units":"74","nano":990_000_000});
            positions["blocked"][0] = json!({"currency":"rub","units":"25","nano":10_000_000});
            portfolio["positions"][0]["blockedLots"] = json!({"units":"25","nano":10_000_000});
            reserve
                .add(
                    id.as_str(),
                    scope.verified.manifest.family,
                    Money::from("25 RUB"),
                    Money::from("0.01 RUB"),
                )
                .unwrap();
        }
        let withdrawal = json!({"money":[cash],"blocked":positions["blocked"],
            "blockedGuarantee":[{"currency":"rub","units":guarantee.to_string()}]});
        let inventory = crate::production_cash::decode_derivative_inventory(
            "account",
            positions,
            portfolio,
            scope.instruments(),
            (window(4), window(6)),
            working.then_some(reserve.total),
        )
        .unwrap();
        let balance = if working {
            use crate::accounts::WithdrawalObservation;
            let check = |value| {
                let read = WithdrawalObservation::decode(value, window(7)).unwrap();
                inventory.priced_derivative_balance(
                    scope.instruments(),
                    &read,
                    reserve.total,
                    (at + 8).into(),
                    scope.max_age_ns,
                )
            };
            let mut changed = withdrawal.clone();
            changed["blockedGuarantee"][0]["nano"] = json!(1);
            assert!(check(changed).is_err());
            check(withdrawal).unwrap()
        } else {
            inventory.recovery_cash_balance(history.cash_nanos).unwrap()
        };
        let snapshot = |reserve: &PurchaseReserve| {
            let audit = ProductionCashAudit {
                access: AccountAccess {
                    account: "account".into(),
                    full_access: false,
                    opened_at: Some(history.opened_at),
                    window: window(2),
                },
                balance,
                inventory: inventory.clone(),
            };
            let mut cut = scope
                .observed_derivative_cut(audit, history.as_of, (at + 8).into())
                .unwrap();
            cut.attach_contract_opening(scope, history, working.then_some(reserve))
                .unwrap();

            cut
        };
        let mut cut = snapshot(&reserve);

        if group {
            let mut window = snapshot(&reserve);
            let start = (at - 1).into();
            let end = (at + 10).into();
            assert!(window.include_contract_reads(start, end, 10).is_err());
            assert!(
                window
                    .include_contract_reads((at + 1).into(), end, 11)
                    .is_err()
            );
            assert!(
                window
                    .include_contract_reads(start, (at + 7).into(), 11)
                    .is_err()
            );
            assert_eq!((window.started_at, window.at), (cut.started_at, cut.at));
            window.include_contract_reads(start, end, 11).unwrap();
            assert_eq!((window.started_at, window.at), (start, end));
        }

        if group && working {
            let mut next = snapshot(&reserve);
            let now = (at + 16).into();
            next.started_at = cut.at;
            next.at = now;
            let current = next.production_inventory.as_mut().unwrap();
            current.positions_window = window(10);
            current.portfolio_window = window(12);
            cut.verify_day_refresh(&next, now, 16).unwrap();
            assert!(cut.verify_day_refresh(&next, now, 15).is_err());
            next.started_at = (at + 7).into();
            assert!(cut.verify_day_refresh(&next, now, 16).is_err());
            next.started_at = cut.at;
            next.production_inventory
                .as_mut()
                .unwrap()
                .blocked_money
                .clear();
            assert!(cut.verify_day_refresh(&next, now, 16).is_err());
            next.production_inventory = cut.production_inventory.clone();
            let current = next.production_inventory.as_mut().unwrap();
            current.positions_window = window(10);
            current.portfolio_window = window(12);
            next.balances.clear();
            assert!(cut.verify_day_refresh(&next, now, 16).is_err());
        }

        if !fills.is_empty() {
            let mut wrong = fills.to_vec();
            wrong[0].commission = Money::zero(Currency::RUB());
            assert!(cut.bind_local_contract(journal, account, &wrong).is_err());
            assert!(cut.bind_local_contract(journal, account, &[]).is_err());
            assert_eq!(cut.opening.len(), fills.len());
        }

        let count = if group {
            history.executions.iter().map(|row| row.trades.len()).sum()
        } else if partial {
            state.stages.len()
        } else {
            fills.len()
        };

        if group {
            let mut active: Vec<_> = journal
                .pending()
                .into_iter()
                .map(|request| journal.latest(request).unwrap().clone())
                .collect();
            active.reverse();
            verify_contract_group(journal, &requests, &active, &reserve).unwrap();
            if let Some(first) = active.first() {
                let mut wrong = active.clone();
                wrong[0].venue_order_id = "foreign".into();
                assert!(verify_contract_group(journal, &requests, &wrong, &reserve).is_err());
                assert!(verify_contract_group(journal, &requests, &active[1..], &reserve).is_err());
                wrong.push(first.clone());
                assert!(verify_contract_group(journal, &requests, &wrong, &reserve).is_err());
            }
            reserve.total += 1;
            assert!(
                cut.bind_contract_group(journal, account, &requests, &reserve)
                    .is_err()
            );
            reserve.total -= 1;
            cut.bind_contract_group(journal, account, &requests, &reserve)
                .unwrap();

            if active.is_empty() {
                let mut before = cut.production_inventory.as_deref().unwrap().clone();
                let now = (at + 8).into();
                assert!(
                    cut.verify_quiet_inventory(&before, now, scope.max_age_ns)
                        .is_err()
                );
                before.positions_window = window(0);
                before.portfolio_window = window(2);
                cut.verify_quiet_inventory(&before, now, scope.max_age_ns)
                    .unwrap();
                before.money[0].amount_nanos += 1;
                assert!(
                    cut.verify_quiet_inventory(&before, now, scope.max_age_ns)
                        .is_err()
                );
                let recovered = cut.settled_contract_fills().unwrap();
                assert_eq!(recovered.len(), count);
                for (report, expected) in recovered.iter().zip(&cut.facts) {
                    assert_eq!(fact(report), *expected);
                    assert!(report.client_order_id.is_some());
                }

                if let Some(first) = cut.facts.first_mut() {
                    let commission = first.commission;
                    first.commission = FillCommission::Unknown;
                    assert!(cut.settled_contract_fills().is_err());
                    cut.facts[0].commission = commission;
                }
            } else {
                assert!(cut.settled_contract_fills().is_err());
            }
        } else if partial {
            let facts = reports::partial_contract_facts(account, journal.order(id).unwrap(), state)
                .unwrap();
            cut.bind_contract_facts(journal, account, facts, true)
                .unwrap();
        } else if working {
            let mut wrong = state.clone();
            wrong.venue_order_id = "other".into();
            assert!(
                cut.bind_working_contract(journal, account, &wrong, &reserve, 10_000_000)
                    .is_err()
            );
            assert!(
                cut.bind_working_contract(journal, account, state, &reserve, 10_000_001)
                    .is_err()
            );
            reserve.total += 1;
            assert!(
                cut.bind_working_contract(journal, account, state, &reserve, 10_000_000)
                    .is_err()
            );
            reserve.total -= 1;
            cut.bind_working_contract(journal, account, state, &reserve, 10_000_000)
                .unwrap();
        } else {
            cut.bind_local_contract(journal, account, fills).unwrap();
        }

        if !working {
            let held = history
                .positions
                .iter()
                .map(|(&id, &qty)| (id, i64::try_from(qty).unwrap()))
                .collect();
            let mut repriced = snapshot(&reserve);
            repriced
                .bind_settled_contracts(journal, account, history, &held)
                .unwrap();
            assert_eq!(repriced.local_units, cut.local_units);
            assert_eq!(repriced.facts, cut.facts);
            assert_eq!(repriced.orders.len(), cut.orders.len());
            assert!(repriced.opening.is_empty());
        }

        assert!(cut.opening.is_empty());
        assert_eq!(cut.facts.len(), count);
        assert!(cut.bind_local_contract(journal, account, fills).is_err());
        let verify = |route| {
            crate::class_execution::verify_contract_replay(
                cache,
                journal,
                trader,
                route,
                account,
                &cut.orders,
                &cut.facts,
            )
        };
        let projected = verify(client).unwrap();
        assert_eq!(projected.len(), requests.len());
        for (row, projection) in cut.orders.iter().zip(&projected) {
            let native = cache
                .try_order_owned(&row.client_order_id.unwrap())
                .unwrap();
            assert_eq!(projection.is_some(), native.status() == row.order_status);
        }
        assert!(verify(ClientId::from("OTHER")).is_err());
        let retained =
            crate::class_execution::tests::check_contract_engine(path, scope, journal, cache, &cut);
        journal
            .verify_recovery_batch(cache, client, trader, scope.instruments(), &cut.orders)
            .unwrap();
        let state = cut.account_state(account, scope);
        let (status, opening) = scope.mass_status(client, account, cut).unwrap();
        assert!(opening.is_empty());
        assert_eq!(status.execution_facts().len(), count);
        assert_eq!(status.order_reports().len(), requests.len());
        assert_eq!(
            status.position_reports()[&scope.instrument()][0].signed_decimal_qty,
            units
        );
        (retained, state, status)
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    fn mixed_contract_ledger_scopes_principal_positions_and_clearing(#[case] reverse: bool) {
        use nautilus_model::{
            enums::LiquiditySide,
            financial::ExactMoney,
            identifiers::TradeId,
            types::{Money, Price, Quantity},
        };
        let (mut future, terms) = crate::orders::tests::fixture();
        future.manifest.family = InstrumentFamily::Future;
        let future_id = future.manifest.mapping.instrument;
        let option_id = InstrumentId::from("OPTION.MOEX");
        let mut option = future.clone();
        option.manifest.family = InstrumentFamily::Option;
        option.manifest.mapping.instrument = option_id;
        option.manifest.mapping.uid = "option".into();
        option.manifest.position_uid = "option-position".into();
        let mut items = vec![future, option];
        if reverse {
            items.reverse();
        }
        let scope = ClassScope {
            max_short_lots: None,
            verified: items[0].clone(),
            listings: items.into(),
            book: Arc::new(TermsBook::new(vec![terms]).unwrap()),
            asset_wallet: None,
            max_age_ns: 10,
            max_pages: 1,
        };
        let payment = ExactMoney {
            currency: Currency::RUB(),
            amount_nanos: -2_000_000_000,
        };
        let flow = |id, side, at: u64| SandboxSettlement {
            fills: vec![FillReport::new(
                AccountId::from("TBANK_SANDBOX-account"),
                id,
                VenueOrderId::from(at.to_string().as_str()),
                TradeId::from("same"),
                side,
                Quantity::from(1_u64),
                Price::from("2.00"),
                Money::from("1 RUB"),
                LiquiditySide::NoLiquiditySide,
                None,
                None,
                at.into(),
                at.into(),
                None,
            )],
            reported_payment: payment,
            cash_principal: (id == option_id).then_some(payment),
            accrued_interest: None,
        };
        let premium = flow(option_id, OrderSide::Buy, 2);
        let short = flow(future_id, OrderSide::Sell, 5);
        let portfolio = vec![short.clone(), premium.clone()];
        let account = json!({"instrumentUid":""});
        assert!(
            scope
                .posting_scope(&account, std::slice::from_ref(&premium))
                .is_err()
        );
        let (item, first) = scope.posting_scope(&account, &portfolio).unwrap();
        assert_eq!(item.manifest.mapping.instrument, future_id);
        assert_eq!(first, Some(5.into()));
        assert!(
            scope
                .posting_scope(&json!({"instrumentUid":"other"}), &portfolio)
                .is_err()
        );
        let (_, first) = scope
            .posting_scope(&json!({"instrumentUid":"option"}), &portfolio)
            .unwrap();
        assert_eq!(first, Some(2.into()));
        let ledger = scope.contract_ledger(10_000_000_000, portfolio).unwrap();
        assert_eq!(ledger.cash, 6_000_000_000);
        assert_eq!(ledger.quantities[&future_id], -Decimal::ONE);
        assert_eq!(ledger.quantities[&option_id], Decimal::ONE);
        assert_eq!(ledger.fills[0].instrument_id, option_id);
        let mut incorrect = short;
        incorrect.cash_principal = Some(payment);
        assert!(scope.contract_ledger(0, vec![incorrect]).is_err());
        let mut missing = premium;
        missing.cash_principal = None;
        assert!(scope.contract_ledger(0, vec![missing]).is_err());
        assert!(
            scope
                .contract_ledger(0, vec![flow(option_id, OrderSide::Sell, 3)])
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case(OrderSide::Buy, OrderSide::Sell, 1)]
    #[case(OrderSide::Sell, OrderSide::Buy, -1)]
    fn derivative_entry_replays_native_netting_without_repricing_reductions(
        #[case] open: OrderSide,
        #[case] close: OrderSide,
        #[case] sign: i32,
    ) {
        use nautilus_model::{
            enums::LiquiditySide,
            identifiers::TradeId,
            types::{Price, Quantity},
        };
        let account = AccountId::from("TBANK_SANDBOX-account");
        let id = InstrumentId::from("MXZ6-SPBFUT.MOEX");
        let fill = |side, units: u64, price: &str, at: u64| {
            let key = at.to_string();
            fact(&FillReport::new(
                account,
                id,
                VenueOrderId::from(key.as_str()),
                TradeId::from(key.as_str()),
                side,
                Quantity::from(units),
                Price::from(price),
                Money::from("1 RUB"),
                LiquiditySide::NoLiquiditySide,
                None,
                None,
                at.into(),
                at.into(),
                None,
            ))
        };
        let entry = |fills: &[ExecutionFillFact], qty: i32| {
            ClassCut::derivative_entry(fills, account, id, Decimal::from(qty * sign))
        };
        let mut fills = vec![
            fill(open, 2, "101.25", 1),
            fill(open, 1, "102.00", 2),
            fill(close, 2, "99.25", 3),
        ];
        assert_eq!(entry(&fills, 1).unwrap(), Some(Decimal::new(10150, 2)));
        assert!(entry(&fills, 2).is_err());
        fills.push(fill(close, 2, "97.25", 4));
        assert_eq!(entry(&fills, -1).unwrap(), Some(Decimal::new(9725, 2)));
        fills.push(fill(open, 1, "103.00", 5));
        assert_eq!(entry(&fills, 0).unwrap(), None);
        fills[3].ts_event = 5.into();
        fills.push(fill(open, 2, "104.50", 6));
        assert_eq!(entry(&fills, 2).unwrap(), Some(Decimal::new(10450, 2)));
        fills[5].ts_event = 5.into();
        assert_eq!(entry(&fills, 2).unwrap(), None);
        fills[5].ts_event = 4.into();
        assert!(entry(&fills, 2).is_err());
        fills[5].ts_event = 6.into();
        fills[0].instrument_id = InstrumentId::from("MXH7-SPBFUT.MOEX");
        assert!(entry(&fills, 2).is_err());
    }

    #[rstest::rstest]
    fn working_purchases_separate_premiums_fees_and_futures_margin() {
        let rub = |value| Money::from_decimal_exact(Decimal::from(value), Currency::RUB()).unwrap();
        let mut reserve = PurchaseReserve::default();
        for (request, family, amount) in [
            ("first", InstrumentFamily::Future, 40),
            ("second", InstrumentFamily::Option, 30),
            ("third", InstrumentFamily::Future, 27),
        ] {
            reserve.add(request, family, rub(amount), rub(1)).unwrap();
        }
        assert!(
            reserve
                .add("first", InstrumentFamily::Future, rub(40), rub(1))
                .is_err()
        );
        assert!(
            reserve
                .add("negative", InstrumentFamily::Option, rub(1), rub(-1))
                .is_err()
        );
        assert_eq!(reserve.total, 100_000_000_000);
        assert_eq!(reserve.futures, 67_000_000_000);
        let audit = |with_orders| ProductionMarginAudit {
            liquid_portfolio: rub(1000),
            margin: MarginBalance::new_checked(rub(250), rub(100), None).unwrap(),
            margin_with_orders: rub(with_orders),
            funds_shortfall: rub(0),
        };
        let valid = audit(317);
        reserve.verify_margin(Some(&valid), Some(&valid)).unwrap();
        assert!(reserve.verify_margin(None, Some(&valid)).is_err());
        for wrong in [250, 316, 318, 350] {
            assert!(
                reserve
                    .verify_margin(Some(&valid), Some(&audit(wrong)))
                    .is_err()
            );
            assert!(
                reserve
                    .verify_margin(Some(&audit(wrong)), Some(&valid))
                    .is_err()
            );
        }
    }

    #[rstest::rstest]
    fn production_derivative_rejects_margin_changes_and_any_residual_reserve() {
        let cash = Money::from_decimal_exact(Decimal::from(100), Currency::RUB()).unwrap();
        let zero = Money::zero(Currency::RUB());
        let mut margin = ProductionMarginAudit {
            liquid_portfolio: cash,
            margin: MarginBalance::new_checked(zero, zero, None).unwrap(),
            margin_with_orders: zero,
            funds_shortfall: zero,
        };
        verify_held_margin(Some(&margin), Some(&margin)).unwrap();
        assert!(verify_held_margin(None, Some(&margin)).is_err());
        margin.margin_with_orders = cash;
        assert!(verify_held_margin(Some(&margin), Some(&margin)).is_err());
        margin.margin_with_orders = zero;
        margin.funds_shortfall = cash;
        assert!(verify_held_margin(Some(&margin), Some(&margin)).is_err());
        margin.funds_shortfall = zero.checked_sub(cash).unwrap();
        verify_held_margin(Some(&margin), Some(&margin)).unwrap();
        margin.liquid_portfolio = zero;
        assert!(verify_held_margin(Some(&margin), Some(&margin)).is_err());
        margin.liquid_portfolio = cash;
        margin.funds_shortfall = zero;
        verify_flat_margin(cash, None, None).unwrap();
        verify_flat_margin(cash, Some(&margin), Some(&margin)).unwrap();
        assert!(verify_flat_margin(cash, Some(&margin), None).is_err());
        assert!(verify_flat_margin(cash, None, Some(&margin)).is_err());

        for field in 0..5 {
            margin.liquid_portfolio = if field == 0 { zero } else { cash };
            margin.margin.initial = if field == 1 { cash } else { zero };
            margin.margin.maintenance = if field == 2 { cash } else { zero };
            margin.margin_with_orders = if field == 3 { cash } else { zero };
            margin.funds_shortfall = if field == 4 { cash } else { zero };
            assert!(verify_flat_margin(cash, Some(&margin), Some(&margin)).is_err());
        }
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, -2, 25)]
    #[case(InstrumentFamily::Future, 3, 25)]
    #[case(InstrumentFamily::Option, 1, 0)]
    fn production_contract_only_observation_preserves_custody_without_fills(
        #[case] family: InstrumentFamily,
        #[case] quantity: i64,
        #[case] locked: i64,
    ) {
        let (mut verified, terms) = crate::orders::tests::fixture();
        verified.manifest.family = family;
        verified.manifest.mapping.lot_size = 1;
        verified.manifest.expected_activation = Some(5.into());
        verified.manifest.expected_expiry = Some(30.into());
        verified.source = json!({"instrument":{"currency":"rub"}});
        let scope = ClassScope {
            verified,
            book: Arc::new(TermsBook::new(vec![terms]).unwrap()),
            listings: Arc::default(),
            max_short_lots: None,
            asset_wallet: None,
            max_age_ns: 10,
            max_pages: 1,
        };
        let window = |n: u64| ObservationWindow {
            started_at: n.into(),
            received_at: (n + 1).into(),
        };
        let amount = |n: i64| json!({"currency":"rub","units":n.to_string()});
        let (key, kind, currency) = if family == InstrumentFamily::Future {
            ("futures", "futures", "pt.")
        } else {
            ("options", "option", "rub")
        };
        let positions = json!({"accountId":"account","money":[amount(100)],
            "blocked":[amount(locked)],(key):[{"instrumentUid":"uid","positionUid":"pos",
            "balance":quantity.to_string()}]});
        let portfolio = json!({"accountId":"account","positions":[
            {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
            "ticker":"RUB000UTSTOM","currentPrice":amount(1),
            "quantity":{"units":"100"},"blockedLots":{"units":locked.to_string()}},
            {"instrumentUid":"uid","positionUid":"pos","instrumentType":kind,
            "quantity":{"units":quantity.to_string()},
            "averagePositionPrice":{"currency":currency,"units":"12","nano":500_000_000}}
        ],"totalVarMargin":amount(if locked > 0 { -1 } else { 0 })});
        let inventory = crate::production_cash::decode_derivative_inventory(
            "account",
            positions,
            portfolio,
            scope.instruments(),
            (window(14), window(16)),
            None,
        )
        .unwrap();
        let money = |n| Money::from_decimal_exact(Decimal::from(n), Currency::RUB()).unwrap();
        let audit = ProductionCashAudit {
            access: AccountAccess {
                account: "account".into(),
                full_access: false,
                opened_at: Some(1.into()),
                window: window(12),
            },
            balance: AccountBalance::new_checked(money(100), money(locked), money(100 - locked))
                .unwrap(),
            inventory,
        };
        let account = Environment::Production.account_id("account").unwrap();
        let mut recovery = scope
            .observed_derivative_cut(
                ProductionCashAudit {
                    access: audit.access.clone(),
                    balance: audit.balance,
                    inventory: audit.inventory.clone(),
                },
                11.into(),
                19.into(),
            )
            .unwrap();
        check_contract_opening(&scope, &mut recovery, quantity, account);
        let cut = scope
            .observed_derivative_cut(audit, 11.into(), 19.into())
            .unwrap();
        assert_eq!(cut.units, Decimal::from(quantity));
        assert_eq!(
            cut.account_state(account, &scope).balances[0].locked,
            money(locked)
        );
        assert!(cut.orders.is_empty() && cut.facts.is_empty());
        let (mass, opening) = scope
            .mass_status(ClientId::from("TBANK"), account, cut)
            .unwrap();
        assert!(opening.is_empty());
        let reports = mass.position_reports();
        let report = &reports[&scope.instrument()][0];
        assert_eq!(report.signed_decimal_qty, Decimal::from(quantity));
        assert_eq!(report.avg_px_open, Some(Decimal::new(125, 1)));
        assert_eq!(
            report.avg_px_open_reconciliation,
            AvgPxReconciliation::OpeningOnly
        );
    }

    fn check_contract_opening(
        scope: &ClassScope,
        cut: &mut ClassCut,
        quantity: i64,
        account: AccountId,
    ) {
        use nautilus_model::{
            enums::OrderType, financial::ReportedCashTransfers, identifiers::TradeId,
        };

        use crate::history_recovery::{
            HistoricalSpotExecution, HistoricalSpotOrder, HistoricalSpotTrade,
        };

        let instrument = scope.instrument();
        let side = if quantity > 0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut evidence = BTreeMap::new();
        if scope.verified.manifest.family == InstrumentFamily::Future {
            evidence.insert(
                "clearing".to_owned(),
                json!({
                    "type":"OPERATION_TYPE_ACCRUING_VARMARGIN","instrument_id":instrument,
                    "amount_nanos":"1000000000","ts_event":9,"closed_quantity":null,
                }),
            );
        }
        let mut history = ReconciledSpotHistory {
            account: "account".into(),
            opened_at: 1.into(),
            as_of: 10.into(),
            cash_nanos: 100_000_000_000,
            positions: HashMap::from([(instrument, Decimal::from(quantity))]),
            executions: vec![HistoricalSpotExecution {
                opening: None,
                contract: None,
                operation_id: "order".into(),
                instrument_id: instrument,
                side,
                commission_nanos: 1_000_000_000,
                bond_cash: None,
                trades: vec![HistoricalSpotTrade {
                    id: TradeId::from("first"),
                    at: 6.into(),
                    units: quantity.abs(),
                    price_nanos: 12_500_000_000,
                }],
            }],
            orders: HashMap::from([(
                "order".to_owned(),
                HistoricalSpotOrder {
                    venue_order_id: VenueOrderId::from("order"),
                    request_id: "request".into(),
                    order_type: OrderType::Limit,
                    placed_at: 5.into(),
                },
            )]),
            contract_postings: Some(evidence),
            bond_principal: vec![],
            bond_coupons: vec![],
            dividends: vec![],
            transfers: Some(vec![]),
        };
        history.cash_nanos += 1;
        assert!(cut.attach_contract_opening(scope, &history, None).is_err());
        history.cash_nanos -= 1;
        history.executions[0].trades[0].price_nanos += 10_000_000;
        assert!(cut.attach_contract_opening(scope, &history, None).is_err());
        history.executions[0].trades[0].price_nanos -= 10_000_000;
        history.positions.insert(instrument, Decimal::ZERO);
        assert!(cut.attach_contract_opening(scope, &history, None).is_err());
        history
            .positions
            .insert(instrument, Decimal::from(quantity));
        assert!(cut.opening.is_empty() && cut.opening_info.is_none());
        cut.attach_contract_opening(scope, &history, None).unwrap();
        assert_eq!(cut.opening.len(), 1);
        assert_eq!(cut.opening[0].order_side, side);
        assert!(cut.facts.is_empty() && cut.orders.is_empty());
        let state = cut.account_state(account, scope);
        assert_eq!(state.balances[0].total.as_decimal(), Decimal::from(100));
        assert!(ReportedCashTransfers::resolve(&state).unwrap().is_some());
        cut.verify_evidence(&state).unwrap();

        if scope.verified.manifest.family == InstrumentFamily::Future {
            assert_eq!(
                history_recovery::VariationMarginPosting::from_account_state(&state).unwrap(),
                history.variation_margin_postings().unwrap()
            );
            let (currency, statement) =
                PostedVariationMargin::resolve(&state, state.ts_event).unwrap();
            assert_eq!(currency, Currency::RUB());
            assert_eq!(
                statement.amount_nanos(Some(scope.instrument())),
                Some(1_000_000_000)
            );
            assert_eq!(statement.amount_nanos(None), Some(1_000_000_000));
            cut.evidence.clear();
            assert!(cut.verify_evidence(&state).is_err());
        }
        check_mixed_opening(scope, cut, account, history);
    }

    fn check_position_observation(cut: &mut ClassCut, current: &ReconciledSpotHistory) {
        let mut prior = current.clone();
        prior.as_of = 9.into();
        prior.verify_observer_positions(current, cut).unwrap();
        let mut changed = current.clone();
        changed.executions[1].trades[0].units += 1;
        assert!(prior.verify_observer_positions(&changed, cut).is_err());
        let inventory = cut.production_inventory.as_mut().unwrap();
        let account = std::mem::replace(&mut inventory.account, "other".into());
        assert!(prior.verify_observer_positions(current, cut).is_err());
        cut.production_inventory.as_mut().unwrap().account = account;
        cut.opening_at = prior.as_of;
        assert!(prior.verify_observer_positions(current, cut).is_err());
        cut.opening_at = current.as_of;
        prior.verify_observer_positions(current, cut).unwrap();
    }

    fn check_mixed_opening(
        scope: &ClassScope,
        cut: &mut ClassCut,
        account: AccountId,
        mut history: ReconciledSpotHistory,
    ) {
        let mut mixed = scope.clone();
        let other = InstrumentId::from("SECOND.MOEX");
        let mut share = scope.verified.clone();
        share.manifest.family = InstrumentFamily::Share;
        share.manifest.mapping.instrument = other;
        share.manifest.mapping.uid = "other".into();
        share.manifest.position_uid = "other-position".into();
        share.manifest.expected_expiry = None;
        share.manifest.expected_activation = None;
        mixed.listings = Arc::from([scope.verified.clone(), share]);
        let mut trade = history.executions[0].clone();
        trade.instrument_id = other;
        trade.operation_id = "second".into();
        trade.side = OrderSide::Buy;
        trade.trades[0].units = 7;
        history.executions.push(trade);
        let mut order = history.orders["order"].clone();
        order.request_id = "second-request".into();
        order.venue_order_id = VenueOrderId::from("second");
        history.orders.insert("second".into(), order);
        history.positions.insert(other, Decimal::from(7));
        history.dividends.push(history_recovery::DividendPosting {
            operation_id: "income".into(),
            instrument_id: Some(other),
            at: 8.into(),
            amount_nanos: 1_000_000_000,
        });
        assert!(cut.attach_contract_opening(&mixed, &history, None).is_err());
        let inventory = cut.production_inventory.as_mut().unwrap();
        inventory.holdings.push(crate::accounts::Holding {
            instrument: other,
            uid: "other".into(),
            position_uid: "other-position".into(),
            terms_id: "other-terms".into(),
            unblocked: 7,
            blocked: 0,
            quantity: 7,
        });
        inventory
            .reported_averages
            .insert(other, Decimal::new(125, 1));
        cut.attach_contract_opening(&mixed, &history, None).unwrap();
        assert_eq!(cut.opening.len(), 2);
        check_position_observation(cut, &history);
        let state = cut.account_state(account, &mixed);
        let info = state.info.as_ref().unwrap();
        assert!(info.contains_key(history_recovery::DIVIDEND_INFO));
        assert!(info.contains_key("tbank.futures_margin.v1"));
        assert_eq!(
            info.contains_key(ACCOUNT_EVIDENCE),
            scope.verified.manifest.family == InstrumentFamily::Future
        );
        cut.verify_evidence(&state).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mixed.journal");
        let mut journal =
            OrderJournal::create_scoped(&path, "account", Some(scope.instrument())).unwrap();
        journal.retain_rest_spot_baseline(history).unwrap();
        drop(journal);
        let journal =
            OrderJournal::reopen_scoped(&path, "account", Some(scope.instrument())).unwrap();
        mixed.check_derivative_journal(&journal).unwrap();
        assert!(scope.check_derivative_journal(&journal).is_err());
        let mut next = journal.rest_spot_baseline().unwrap().clone();
        drop(journal);
        let mut journal =
            OrderJournal::reopen_scoped(&path, "account", Some(scope.instrument())).unwrap();
        next.as_of = 14.into();
        let dividend = history_recovery::DividendPosting {
            operation_id: "income-2".into(),
            instrument_id: Some(other),
            at: 11.into(),
            amount_nanos: 20_000_000_000,
        };
        next.dividends.push(dividend);
        next.dividends.push(history_recovery::DividendPosting {
            operation_id: "tax".into(),
            instrument_id: None,
            at: 12.into(),
            amount_nanos: -3_000_000_000,
        });
        next.cash_nanos += 17_000_000_000;
        let mut changed = next.clone();
        changed.dividends[0].amount_nanos += 1;
        changed.dividends[1].amount_nanos -= 1;
        assert!(journal.retain_rest_spot_baseline(changed).is_err());
        let mut backdated = next.clone();
        backdated.dividends[1].at = 9.into();
        assert!(journal.retain_rest_spot_baseline(backdated).is_err());
        journal.retain_rest_spot_baseline(next.clone()).unwrap();
        drop(journal);
        let rows =
            OrderJournal::read_dividend_postings(&path, "account", scope.instrument()).unwrap();
        assert_eq!(rows, next.dividends);
        let journal =
            OrderJournal::reopen_scoped(&path, "account", Some(scope.instrument())).unwrap();
        journal
            .rest_spot_baseline()
            .unwrap()
            .verify_replay(&next)
            .unwrap();
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    fn derivative_transfer_opening_survives_restart_without_synthetic_fills(
        #[case] family: InstrumentFamily,
    ) {
        use history_recovery::CashTransferPosting;
        let (mut verified, terms) = crate::orders::tests::fixture();
        verified.manifest.family = family;
        verified.manifest.expected_activation = Some(5.into());
        verified.manifest.expected_expiry = Some(30.into());
        let scope = ClassScope {
            verified,
            book: Arc::new(TermsBook::new(vec![terms]).unwrap()),
            listings: Arc::default(),
            max_short_lots: None,
            asset_wallet: None,
            max_age_ns: 10,
            max_pages: 1,
        };
        let account = Environment::Production.account_id("account").unwrap();
        let ledger = scope.contract_history("account", 1.into()).unwrap();
        let mut history = ledger
            .replay(
                9.into(),
                vec![json!({
                    "id":"a","brokerAccountId":"account","date":"1970-01-01T00:00:00.000000003Z",
                    "type":"OPERATION_TYPE_INPUT","state":"OPERATION_STATE_EXECUTED",
                    "payment":{"currency":"rub","units":"120"}
                })],
            )
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("funded.journal");
        let anchor = Some(scope.instrument());
        let mut journal = OrderJournal::create_scoped(&path, "account", anchor).unwrap();
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        drop(journal);
        let mut journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        scope.check_derivative_journal(&journal).unwrap();
        history.as_of = 11.into();
        history
            .transfers
            .as_mut()
            .unwrap()
            .push(CashTransferPosting {
                operation_id: "b".into(),
                at: 10.into(),
                amount_nanos: -20_000_000_000,
            });
        history.cash_nanos -= 20_000_000_000;
        let mut changed = history.clone();
        changed.transfers.as_mut().unwrap()[0].amount_nanos += 1;
        changed.transfers.as_mut().unwrap()[1].amount_nanos -= 1;
        assert!(journal.retain_rest_spot_baseline(changed).is_err());
        let mut invalid = history.clone();
        invalid.dividends.push(history_recovery::DividendPosting {
            operation_id: "c".into(),
            instrument_id: None,
            at: 10.into(),
            amount_nanos: 1,
        });
        invalid.cash_nanos += 1;
        assert!(journal.retain_rest_spot_baseline(invalid).is_err());
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        drop(journal);
        assert!(
            OrderJournal::read_variation_margin(&path, "account", scope.instrument())
                .unwrap()
                .is_empty()
        );
        let journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        scope.check_derivative_journal(&journal).unwrap();
        let retained = journal.rest_spot_baseline().unwrap();
        retained.verify_replay(&history).unwrap();
        let window = |n: u64| ObservationWindow {
            started_at: n.into(),
            received_at: (n + 1).into(),
        };
        let wallet = json!({"currency":"rub","units":"100"});
        let zero = json!({"currency":"rub","units":"0"});
        let inventory = decode(
            "account",
            json!({"accountId":"account","money":[wallet]}),
            json!({"accountId":"account","positions":[{
                "instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
                "ticker":"RUB000UTSTOM","quantity":{"units":"100"},"blockedLots":{"units":"0"},
                "currentPrice":{"currency":"rub","units":"1"}
            }],"totalAmountShares":zero,"totalAmountBonds":zero,"totalAmountEtf":zero,
            "totalAmountCurrencies":wallet,"totalAmountPortfolio":wallet}),
            scope.instruments(),
            (window(14), window(16)),
        )
        .unwrap();
        let cash = Money::from("100 RUB");
        let mut cut = scope
            .flat_derivative_cut(
                ProductionCashAudit {
                    access: AccountAccess {
                        account: "account".into(),
                        full_access: true,
                        opened_at: Some(1.into()),
                        window: window(12),
                    },
                    balance: AccountBalance::new_checked(cash, Money::zero(Currency::RUB()), cash)
                        .unwrap(),
                    inventory,
                },
                11.into(),
                19.into(),
            )
            .unwrap();
        assert!(!cut.has_verified_opening());
        let read = history_recovery::VariationMarginPosting::from_account_state;
        assert!(read(&cut.account_state(account, &scope)).is_err());
        let mut incorrect = retained.clone();
        incorrect.transfers.as_mut().unwrap()[0].amount_nanos += 1;
        incorrect.cash_nanos += 1;
        assert!(
            cut.attach_contract_opening(&scope, &incorrect, None)
                .is_err()
        );
        cut.production_inventory
            .as_mut()
            .unwrap()
            .futures_margin
            .as_mut()
            .unwrap()
            .account_scheduled = Some(1);
        assert!(cut.attach_contract_opening(&scope, retained, None).is_err());
        cut.production_inventory
            .as_mut()
            .unwrap()
            .futures_margin
            .as_mut()
            .unwrap()
            .account_scheduled = None;
        cut.attach_contract_opening(&scope, retained, None).unwrap();
        assert!(cut.has_verified_opening());
        assert!(cut.opening.is_empty() && cut.orders.is_empty() && cut.facts.is_empty());
        let state = cut.account_state(account, &scope);
        if family == InstrumentFamily::Future {
            assert!(read(&state).unwrap().is_empty());
        } else {
            assert!(read(&state).is_err());
        }
        assert_eq!(state.balances[0].free, cash);
        assert!(
            state
                .info
                .unwrap()
                .contains_key("nautilus.reported_transfers.v1")
        );
        let (mass, fills) = scope
            .mass_status(ClientId::from("TBANK"), account, cut)
            .unwrap();
        assert!(fills.is_empty());
        assert!(mass.position_reports()[&scope.instrument()][0].is_flat());
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, AccountType::Margin)]
    #[case(InstrumentFamily::Option, AccountType::Cash)]
    fn production_derivative_flat_cut_is_bounded_and_reports_no_synthetic_fills(
        #[case] family: InstrumentFamily,
        #[case] expected: AccountType,
    ) {
        let (mut verified, terms) = crate::orders::tests::fixture();
        verified.manifest.family = family;
        verified.manifest.expected_activation = Some(5.into());
        verified.manifest.expected_expiry = Some(30.into());
        let scope = ClassScope {
            verified,
            book: Arc::new(TermsBook::new(vec![terms]).unwrap()),
            listings: Arc::default(),
            max_short_lots: None,
            asset_wallet: None,
            max_age_ns: 10,
            max_pages: 1,
        };
        let window = |n: u64| ObservationWindow {
            started_at: n.into(),
            received_at: (n + 1).into(),
        };
        let cash = Money::from_decimal_exact(Decimal::from(100), Currency::RUB()).unwrap();
        let audit = |scope: &ClassScope| {
            let zero = json!({"currency":"rub","units":"0"});
            let wallet = json!({"currency":"rub","units":"100"});
            let inventory = decode(
                "account",
                json!({"accountId":"account","money":[wallet]}),
                json!({"accountId":"account","positions":[{
                    "instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
                    "ticker":"RUB000UTSTOM","quantity":{"units":"100"},"blockedLots":{"units":"0"},
                    "currentPrice":{"currency":"rub","units":"1"}
                }],"totalAmountShares":zero,"totalAmountBonds":zero,"totalAmountEtf":zero,
                "totalAmountCurrencies":wallet,"totalAmountPortfolio":wallet}),
                scope.instruments(),
                (window(14), window(16)),
            )
            .unwrap();
            ProductionCashAudit {
                access: AccountAccess {
                    account: "account".into(),
                    full_access: false,
                    opened_at: Some(1.into()),
                    window: window(12),
                },
                balance: AccountBalance::new_checked(cash, Money::zero(Currency::RUB()), cash)
                    .unwrap(),
                inventory,
            }
        };
        let cut = scope
            .flat_derivative_cut(audit(&scope), 11.into(), 19.into())
            .unwrap();
        let state = cut.account_state(
            Environment::Production.account_id("account").unwrap(),
            &scope,
        );
        assert!(state.is_reported);
        assert_eq!(state.account_type, expected);
        assert_eq!(state.balances[0].total, cash);
        assert!(cut.facts.is_empty() && cut.orders.is_empty() && cut.opening.is_empty());
        assert!(cut.units.is_zero());
        let mut changed = audit(&scope);
        changed.inventory.reported_cash_exposure_rub_nanos = Some(1);
        assert!(
            scope
                .flat_derivative_cut(changed, 11.into(), 19.into())
                .is_err()
        );
        assert!(
            scope
                .flat_derivative_cut(audit(&scope), 11.into(), 22.into())
                .is_err()
        );
        assert!(
            scope
                .flat_derivative_cut(audit(&scope), 11.into(), 16.into())
                .is_err()
        );
        assert!(
            scope
                .flat_derivative_cut(audit(&scope), 11.into(), 30.into())
                .is_err()
        );

        let mut mixed = scope.clone();
        let mut peer = scope.verified.clone();
        peer.manifest.family = if family == InstrumentFamily::Option {
            InstrumentFamily::Future
        } else {
            InstrumentFamily::Option
        };
        let other = "OTHER.MOEX".parse().unwrap();
        peer.manifest.mapping.instrument = other;
        peer.manifest.mapping.uid = "other".into();
        peer.manifest.position_uid = "other-position".into();
        peer.terms_id = "other-terms".into();
        let (_, first) = crate::orders::tests::fixture();
        let mut second = first.clone();
        second.instrument = other;
        second.id = peer.terms_id.clone();
        mixed.book = Arc::new(TermsBook::new(vec![first, second]).unwrap());
        mixed.listings = vec![scope.verified.clone(), peer].into();
        assert_eq!(mixed.account_type(), AccountType::Margin);
        let account = Environment::Production.account_id("account").unwrap();
        let cut = mixed
            .flat_derivative_cut(audit(&mixed), 11.into(), 19.into())
            .unwrap();
        let (mass, opening) = mixed
            .mass_status(ClientId::from("TBANK"), account, cut)
            .unwrap();
        assert!(opening.is_empty());
        let positions = mass.position_reports();
        assert_eq!(positions.len(), 2);

        for id in [scope.instrument(), other] {
            let reports = &positions[&id];
            assert_eq!(reports.len(), 1);
            assert!(reports[0].is_flat());
            assert!(reports[0].avg_px_open.is_none());
        }

        let mut portfolio = mixed.clone();
        let security = &mut Arc::make_mut(&mut portfolio.listings)[1].manifest;
        security.family = InstrumentFamily::Share;
        security.expected_activation = None;
        security.expected_expiry = None;
        let mut observed = audit(&portfolio);
        observed.inventory.holdings.push(crate::accounts::Holding {
            instrument: other,
            uid: "other".into(),
            position_uid: "other-position".into(),
            terms_id: "other-terms".into(),
            unblocked: 7,
            blocked: 0,
            quantity: 7,
        });
        let average = Decimal::new(123_456, 3);
        observed.inventory.reported_averages.insert(other, average);
        let mut recovery = audit(&portfolio);
        recovery.inventory = observed.inventory.clone();
        let cut = portfolio
            .observed_derivative_cut(recovery, 11.into(), 19.into())
            .unwrap();
        check_securities_opening(&portfolio, cut, account, other);

        let cut = portfolio
            .observed_derivative_cut(observed, 11.into(), 19.into())
            .unwrap();
        assert!(cut.orders.is_empty() && cut.facts.is_empty());
        let (mass, opening) = portfolio
            .mass_status(ClientId::from("TBANK"), account, cut)
            .unwrap();
        assert!(opening.is_empty());
        let reports = mass.position_reports();
        assert!(reports[&scope.instrument()][0].is_flat());
        let share = &reports[&other][0];
        assert_eq!(share.signed_decimal_qty, Decimal::from(7));
        assert_eq!(share.avg_px_open, Some(average));
        assert_eq!(
            share.avg_px_open_reconciliation,
            AvgPxReconciliation::OpeningOnly
        );

        Arc::make_mut(&mut mixed.listings)[1]
            .manifest
            .expected_expiry = Some(19.into());
        assert!(
            mixed
                .flat_derivative_cut(audit(&mixed), 11.into(), 19.into())
                .is_err()
        );
    }
    fn securities_history(other: InstrumentId) -> ReconciledSpotHistory {
        use nautilus_model::{enums::OrderType, identifiers::TradeId};

        use crate::history_recovery::{
            DividendPosting, HistoricalSpotExecution, HistoricalSpotOrder, HistoricalSpotTrade,
        };

        ReconciledSpotHistory {
            account: "account".into(),
            opened_at: 1.into(),
            as_of: 10.into(),
            cash_nanos: 100_000_000_000,
            positions: HashMap::from([(other, Decimal::from(7))]),
            executions: vec![HistoricalSpotExecution {
                opening: None,
                contract: None,
                operation_id: "order".into(),
                instrument_id: other,
                side: OrderSide::Buy,
                commission_nanos: 1_000_000_000,
                bond_cash: None,
                trades: vec![HistoricalSpotTrade {
                    id: TradeId::from("first"),
                    at: 5.into(),
                    units: 7,
                    price_nanos: 2_000_000_000,
                }],
            }],
            orders: HashMap::from([(
                "order".to_string(),
                HistoricalSpotOrder {
                    venue_order_id: VenueOrderId::from("order"),
                    request_id: "request".into(),
                    order_type: OrderType::Limit,
                    placed_at: 4.into(),
                },
            )]),
            contract_postings: None,
            bond_principal: vec![],
            bond_coupons: Vec::new(),
            dividends: vec![DividendPosting {
                operation_id: "income".into(),
                instrument_id: Some(other),
                at: 8.into(),
                amount_nanos: 1_000_000_000,
            }],
            transfers: Some(Vec::new()),
        }
    }

    #[rstest::rstest]
    #[case::dividend(2_000_000_000, false)]
    #[case::tax(-1_000_000_000, false)]
    #[case::deposit(2_000_000_000, true)]
    #[case::withdrawal(-1_000_000_000, true)]
    fn observer_securities_income_survives_restart(
        #[case] amount_nanos: i128,
        #[case] transfer: bool,
    ) {
        let (item, _) = crate::orders::tests::fixture();
        let other = item.manifest.mapping.instrument;
        let account = Environment::Production.account_id("account").unwrap();
        let anchor = Some(InstrumentId::from("FUT.MOEX"));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("observer.journal");
        let prior = securities_history(other);
        let mut next = prior.clone();
        next.as_of = 14.into();
        assert!(!prior.verify_observer_refresh(&next).unwrap());
        if transfer {
            next.transfers
                .as_mut()
                .unwrap()
                .push(history_recovery::CashTransferPosting {
                    operation_id: "new".into(),
                    at: 12.into(),
                    amount_nanos,
                });
        } else {
            next.dividends.push(history_recovery::DividendPosting {
                operation_id: "new".into(),
                instrument_id: Some(other),
                at: 12.into(),
                amount_nanos,
            });
        }
        next.cash_nanos += amount_nanos;
        let mut journal = OrderJournal::create_scoped(&path, "account", anchor).unwrap();
        journal.retain_rest_spot_baseline(prior.clone()).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(prior.verify_observer_refresh(&next).unwrap());
        let mut changed = next.clone();
        changed.orders.get_mut("order").unwrap().request_id = "other".into();
        assert!(prior.verify_observer_refresh(&changed).is_err());
        let mut changed = next.clone();
        changed.executions[0].trades[0].price_nanos += 1;
        assert!(prior.verify_observer_refresh(&changed).is_err());
        let mut changed = next.clone();
        changed.dividends[0].amount_nanos += 1;
        changed.cash_nanos += 1;
        assert!(prior.verify_observer_refresh(&changed).is_err());
        let mut changed = next.clone();
        changed.cash_nanos += 1;
        assert!(prior.verify_observer_refresh(&changed).is_err());
        assert!(journal.retain_rest_spot_baseline(changed).is_err());
        let mut changed = next.clone();
        changed.contract_postings = Some(BTreeMap::new());
        assert!(prior.verify_observer_refresh(&changed).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        journal.retain_rest_spot_baseline(next.clone()).unwrap();
        drop(journal);
        let after = std::fs::read(&path).unwrap();
        let mut journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        let history = journal.rest_spot_baseline().unwrap();
        assert!(!history.verify_observer_refresh(&next).unwrap());
        assert!(history.verify_observer_refresh(&prior).is_err());
        let mut facts = history.opening_execution_facts(account, &[item]).unwrap();
        journal.preserve_opening_time(&mut facts);
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].ts_init, prior.as_of);
        assert_eq!(facts[0].ts_event, prior.executions[0].trades[0].at);
        journal.retain_rest_spot_baseline(next).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), after);
    }

    fn check_securities_opening(
        scope: &ClassScope,
        mut cut: ClassCut,
        account: AccountId,
        other: InstrumentId,
    ) {
        use nautilus_model::financial::ReportedCashTransfers;

        let mut history = securities_history(other);
        history.cash_nanos += 1;
        assert!(
            cut.attach_securities_opening(scope, &history, None)
                .is_err()
        );
        history.cash_nanos -= 1;
        cut.production_inventory
            .as_mut()
            .unwrap()
            .futures_margin
            .as_mut()
            .unwrap()
            .account_indicative = Some(1);
        assert!(
            cut.attach_securities_opening(scope, &history, None)
                .is_err()
        );
        cut.production_inventory
            .as_mut()
            .unwrap()
            .futures_margin
            .as_mut()
            .unwrap()
            .account_indicative = None;
        assert!(cut.opening.is_empty() && cut.opening_info.is_none());
        cut.attach_securities_opening(scope, &history, None)
            .unwrap();
        let event = cut.account_state(account, scope);
        assert!(ReportedCashTransfers::resolve(&event).unwrap().is_some());
        assert!(
            event
                .info
                .as_ref()
                .unwrap()
                .contains_key(history_recovery::DIVIDEND_INFO)
        );
        assert!(
            event
                .info
                .as_ref()
                .unwrap()
                .contains_key("tbank.futures_margin.v1")
        );
        assert_eq!(cut.opening.len(), 1);
        assert_eq!(cut.opening[0].instrument_id, other);
        assert!(cut.facts.is_empty());
    }
}

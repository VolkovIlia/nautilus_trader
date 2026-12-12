//! Process-local admission index for commission-aware execution observations.
//! Durable source journals remain authoritative; this index is not a financial ledger.
use std::collections::HashMap;

use nautilus_common::messages::execution::ExecutionFactBatch;
use nautilus_model::{
    accounts::AccountAny,
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, TradeId},
    reports::{
        ExecutionFeeCorrectionFact, ExecutionFillFact, ExecutionMassStatus, FillCommission,
        FillReport,
    },
};

type Key = (AccountId, InstrumentId, TradeId);
const MAX_FACTS: usize = 1_000_000;

#[derive(Default)]
pub(super) struct ExecutionFactIndex {
    facts: HashMap<Key, (ClientId, ExecutionFillFact)>,
}

fn same_execution(a: &ExecutionFillFact, b: &ExecutionFillFact) -> bool {
    a.same_execution(b)
}

fn advances(old: FillCommission, new: FillCommission) -> anyhow::Result<bool> {
    old.advances_to(new)
}

impl ExecutionFactIndex {
    pub(super) fn clear(&mut self) {
        self.facts.clear();
    }

    /// The distinct execution clients whose retained facts require reconciliation.
    pub(super) fn source_ids(&self) -> std::collections::HashSet<ClientId> {
        self.facts.values().map(|(source, _)| *source).collect()
    }

    /// Validate a refreshed, journal-scoped prefix without treating it as
    /// complete account history. Every locally retained fact for this source
    /// must still be evidenced by its durable broker journal.
    pub(super) fn verify_retained_source(
        &self,
        client_id: ClientId,
        observations: &[ExecutionFillFact],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            observations.len() <= MAX_FACTS,
            "execution recovery observation capacity exceeded"
        );
        let mut seen = std::collections::HashSet::with_capacity(observations.len());
        let mut additions = 0_usize;

        for fact in observations {
            fact.validate()?;
            let key = (fact.account_id, fact.instrument_id, fact.trade_id);
            anyhow::ensure!(
                seen.insert(key),
                "duplicate journal recovery execution {}",
                fact.trade_id
            );

            if let Some((source, prior)) = self.facts.get(&key) {
                anyhow::ensure!(
                    *source == client_id && same_execution(prior, fact),
                    "journal recovery execution {} conflicts with retained identity",
                    fact.trade_id
                );
                anyhow::ensure!(
                    fact.ts_init >= prior.ts_init,
                    "stale journal recovery execution {}",
                    fact.trade_id
                );
                let _ = advances(prior.commission, fact.commission)?;
                if let FillCommission::Final(fee) = prior.commission {
                    anyhow::ensure!(
                        fact.commission == FillCommission::Final(fee),
                        "journal recovery lost final commission for execution {}",
                        fact.trade_id
                    );
                }

                if let FillCommission::Provisional(_) = prior.commission {
                    anyhow::ensure!(
                        !matches!(fact.commission, FillCommission::Unknown),
                        "journal recovery lost provisional commission for execution {}",
                        fact.trade_id
                    );
                }
            } else {
                additions += 1;
            }
        }
        anyhow::ensure!(
            self.facts.len().saturating_add(additions) <= MAX_FACTS,
            "execution recovery observation capacity exceeded"
        );

        for (key, (source, fact)) in &self.facts {
            if *source == client_id {
                anyhow::ensure!(
                    seen.contains(key),
                    "retained execution {} missing from recovered broker journal",
                    fact.trade_id
                );
            }
        }
        Ok(())
    }

    /// Compare retained facts with a complete broker report before reconciliation
    /// can mutate the native order and position state.
    pub(super) fn verify_mass_status(
        &self,
        client_id: ClientId,
        status: &ExecutionMassStatus,
    ) -> anyhow::Result<()> {
        if !self.facts.values().any(|(source, _)| *source == client_id) {
            return Ok(());
        }
        anyhow::ensure!(
            status.client_id == client_id && status.reports_complete(),
            "incomplete or foreign broker report for retained execution facts"
        );
        let reports = status.fill_reports();
        let mut observed: HashMap<Key, &FillReport> = HashMap::new();

        for (venue_order_id, fills) in &reports {
            for fill in fills {
                anyhow::ensure!(
                    fill.account_id == status.account_id && fill.venue_order_id == *venue_order_id,
                    "broker execution report outside account or order scope"
                );
                let key = (fill.account_id, fill.instrument_id, fill.trade_id);
                anyhow::ensure!(
                    observed.insert(key, fill).is_none(),
                    "duplicate broker execution identity {}",
                    fill.trade_id
                );

                if let Some((source, fact)) = self.facts.get(&key) {
                    anyhow::ensure!(
                        *source == client_id,
                        "broker execution {} belongs to another retained source",
                        fill.trade_id
                    );
                    anyhow::ensure!(
                        fact.venue_order_id == fill.venue_order_id
                            && fact.order_side == fill.order_side
                            && fact.last_qty == fill.last_qty
                            && fact.last_px == fill.last_px
                            && fact.ts_event == fill.ts_event,
                        "broker execution {} differs from retained execution",
                        fill.trade_id
                    );
                    anyhow::ensure!(
                        fact.client_order_id
                            .zip(fill.client_order_id)
                            .is_none_or(|(a, b)| a == b)
                            && fact
                                .venue_position_id
                                .zip(fill.venue_position_id)
                                .is_none_or(|(a, b)| a == b),
                        "broker execution {} has conflicting routing identity",
                        fill.trade_id
                    );

                    match fact.commission {
                        FillCommission::Final(fee) => anyhow::ensure!(
                            fee == fill.commission,
                            "broker execution {} has conflicting final commission",
                            fill.trade_id
                        ),
                        FillCommission::Provisional(fee) => anyhow::ensure!(
                            fee.currency == fill.commission.currency,
                            "broker execution {} has conflicting commission currency",
                            fill.trade_id
                        ),
                        FillCommission::Unknown => {}
                    }
                }
            }
        }
        let mut native = HashMap::new();

        for fact in status.execution_facts() {
            fact.validate()?;
            anyhow::ensure!(
                fact.account_id == status.account_id,
                "native broker execution outside account scope"
            );
            let key = (fact.account_id, fact.instrument_id, fact.trade_id);
            anyhow::ensure!(
                native.insert(key, fact).is_none(),
                "duplicate native broker execution {}",
                fact.trade_id
            );

            if let Some((source, retained)) = self.facts.get(&key) {
                anyhow::ensure!(
                    *source == client_id && same_execution(retained, fact),
                    "native broker execution {} conflicts with retained identity",
                    fact.trade_id
                );

                if let FillCommission::Final(fee) = retained.commission
                    && let FillCommission::Final(observed_fee) = fact.commission
                {
                    anyhow::ensure!(
                        fee == observed_fee,
                        "native broker execution {} conflicts with retained final commission",
                        fact.trade_id
                    );
                }

                if let (
                    FillCommission::Provisional(a) | FillCommission::Final(a),
                    FillCommission::Provisional(b) | FillCommission::Final(b),
                ) = (retained.commission, fact.commission)
                {
                    anyhow::ensure!(
                        a.currency == b.currency,
                        "native broker execution {} has conflicting commission currency",
                        fact.trade_id
                    );
                }
            }

            if let Some(fill) = observed.get(&key) {
                anyhow::ensure!(
                    fact.venue_order_id == fill.venue_order_id
                        && fact.order_side == fill.order_side
                        && fact.last_qty == fill.last_qty
                        && fact.last_px == fill.last_px
                        && fact.ts_event == fill.ts_event
                        && fact
                            .client_order_id
                            .zip(fill.client_order_id)
                            .is_none_or(|(a, b)| a == b)
                        && fact
                            .venue_position_id
                            .zip(fill.venue_position_id)
                            .is_none_or(|(a, b)| a == b),
                    "native and legacy broker reports disagree for execution {}",
                    fact.trade_id
                );

                match fact.commission {
                    FillCommission::Final(fee) => anyhow::ensure!(
                        fee == fill.commission,
                        "native and legacy final commissions disagree for execution {}",
                        fact.trade_id
                    ),
                    FillCommission::Provisional(fee) => anyhow::ensure!(
                        fee.currency == fill.commission.currency,
                        "native and legacy commission currencies disagree for execution {}",
                        fact.trade_id
                    ),
                    FillCommission::Unknown => {}
                }
            }
        }

        for (key, (source, fact)) in &self.facts {
            if *source != client_id {
                continue;
            }
            anyhow::ensure!(
                fact.account_id == status.account_id,
                "retained execution {} outside broker account scope",
                fact.trade_id
            );
            // A nonfinal execution must have quantity evidence, while a final
            // execution must retain final fee authority. Never invent a zero fee.
            if fact.ts_event <= status.ts_init
                && status
                    .lookback_start()
                    .is_none_or(|start| fact.ts_event >= start)
            {
                let matching_native = native.get(key).is_some_and(|broker| match fact.commission {
                    FillCommission::Final(fee) => broker.commission == FillCommission::Final(fee),
                    _ => true,
                });
                anyhow::ensure!(
                    observed.contains_key(key) || matching_native,
                    "retained execution {} missing required evidence in covered broker report",
                    fact.trade_id
                );
            }
        }
        Ok(())
    }

    /// Inspect a complete correction without admitting any new execution or
    /// replacing original observation authority. Reconcile both the account
    /// receipt and the independent execution index before returning a
    /// financial-only view. Never feed these projections back into `admit_with`.
    pub(super) fn inspect_fee_correction(
        &self,
        account: &AccountAny,
        records: &[ExecutionFeeCorrectionFact],
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        account.validate_retained_execution_fee_correction(records)?;
        records
            .iter()
            .map(|record| {
                let fact = &record.original;
                let (source, original) = self
                    .facts
                    .get(&(fact.account_id, fact.instrument_id, fact.trade_id))
                    .ok_or_else(|| {
                        anyhow::anyhow!("missing independently retained correction execution")
                    })?;
                record.financial_projection(*source, original)
            })
            .collect()
    }

    /// Return the latest retained authority for a trade, never the stale
    /// commission supplied by a repeated broker observation.
    pub(super) fn authoritative(
        &self,
        client_id: ClientId,
        fact: &ExecutionFillFact,
    ) -> Option<&ExecutionFillFact> {
        self.facts
            .get(&(fact.account_id, fact.instrument_id, fact.trade_id))
            .filter(|(source, _)| *source == client_id)
            .map(|(_, retained)| retained)
    }

    /// Legacy reports may confirm a retained final fact, but cannot create or
    /// upgrade one. Observation timestamps may differ; execution identity and
    /// final financial authority must agree exactly.
    pub(super) fn verified_final_report(
        &self,
        client_id: ClientId,
        order_id: ClientOrderId,
        report: &FillReport,
    ) -> anyhow::Result<ExecutionFillFact> {
        let (source, fact) = self
            .facts
            .get(&(report.account_id, report.instrument_id, report.trade_id))
            .ok_or_else(|| anyhow::anyhow!("missing independently admitted execution fact"))?;
        anyhow::ensure!(
            *source == client_id
                && fact.client_order_id.is_none_or(|id| id == order_id)
                && report.client_order_id.is_none_or(|id| id == order_id)
                && fact.venue_order_id == report.venue_order_id
                && fact.order_side == report.order_side
                && fact.last_qty == report.last_qty
                && fact.last_px == report.last_px
                && fact.liquidity_side == report.liquidity_side
                && fact.venue_position_id == report.venue_position_id
                && fact.ts_event == report.ts_event
                && report.ts_event <= report.ts_init,
            "legacy fill report conflicts with retained execution identity"
        );
        anyhow::ensure!(
            fact.commission == FillCommission::Final(report.commission),
            "legacy fill report lacks matching final commission authority"
        );
        Ok(fact.clone())
    }

    /// Retrieve the immutable observation for a direct native event.
    pub(super) fn retained_fill(
        &self,
        account_id: AccountId,
        instrument_id: InstrumentId,
        trade_id: TradeId,
    ) -> Option<&(ClientId, ExecutionFillFact)> {
        self.facts.get(&(account_id, instrument_id, trade_id))
    }

    /// Deterministic recovery order, distinct from storage key order.
    pub(super) fn recovery_rows(&self) -> Vec<(ClientId, ExecutionFillFact)> {
        let mut rows = self.checkpoint();
        rows.sort_by_key(|(_, fact)| fact.ts_event);
        rows
    }

    /// Export a deterministic checkpoint without serializing tuple map keys.
    pub(super) fn checkpoint(&self) -> Vec<(ClientId, ExecutionFillFact)> {
        let mut rows: Vec<_> = self.facts.values().cloned().collect();
        rows.sort_by_cached_key(|(client, fact)| {
            (
                client.to_string(),
                fact.account_id.to_string(),
                fact.instrument_id.to_string(),
                fact.trade_id.to_string(),
            )
        });
        rows
    }

    /// Restore a complete checkpoint atomically. Reject corrupt or duplicate
    /// identities rather than silently replacing the current index.
    pub(super) fn restore(
        &mut self,
        rows: Vec<(ClientId, ExecutionFillFact)>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            rows.len() <= MAX_FACTS,
            "execution observation index capacity exceeded"
        );
        let mut next = HashMap::with_capacity(rows.len());
        for (client, fact) in rows {
            fact.validate()?;
            let key = (fact.account_id, fact.instrument_id, fact.trade_id);
            anyhow::ensure!(
                next.insert(key, (client, fact)).is_none(),
                "duplicate identity in execution observation checkpoint"
            );
        }
        self.facts = next;
        Ok(())
    }

    /// Validate the entire batch before changing the index. Return only new
    /// trades and genuine commission transitions, preserving source order.
    pub(super) fn admit_with(
        &mut self,
        batch: &ExecutionFactBatch,
        persist: impl FnOnce(&ExecutionFactBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<ExecutionFactBatch> {
        batch.validate()?;
        let mut delta = Vec::new();
        let mut authoritative = Vec::with_capacity(batch.facts.len());
        let mut additions = 0_usize;
        let mut seen = std::collections::HashSet::with_capacity(batch.facts.len());
        for fact in &batch.facts {
            let key = (fact.account_id, fact.instrument_id, fact.trade_id);
            anyhow::ensure!(
                seen.insert(key),
                "duplicate execution identity in observation batch"
            );

            if let Some((source, prior)) = self.facts.get(&key) {
                anyhow::ensure!(
                    *source == batch.client_id && same_execution(prior, fact),
                    "retained execution identity or source changed"
                );
                let upgrade = advances(prior.commission, fact.commission)?;
                anyhow::ensure!(
                    !upgrade || fact.ts_init >= prior.ts_init,
                    "stale execution commission transition"
                );

                if upgrade {
                    delta.push(fact.clone());
                    authoritative.push(fact.clone());
                } else {
                    authoritative.push(prior.clone());
                }
            } else {
                additions += 1;
                delta.push(fact.clone());
                authoritative.push(fact.clone());
            }
        }
        anyhow::ensure!(
            self.facts.len().saturating_add(additions) <= MAX_FACTS,
            "execution observation index capacity exceeded"
        );
        // Persist before publishing the delta. A failed barrier leaves the
        // old index intact and an identical retry still eligible.
        persist(&ExecutionFactBatch {
            client_id: batch.client_id,
            facts: authoritative,
        })?;

        for fact in &delta {
            self.facts.insert(
                (fact.account_id, fact.instrument_id, fact.trade_id),
                (batch.client_id, fact.clone()),
            );
        }
        Ok(ExecutionFactBatch {
            client_id: batch.client_id,
            facts: delta,
        })
    }

    #[cfg(test)]
    fn admit(&mut self, batch: &ExecutionFactBatch) -> anyhow::Result<ExecutionFactBatch> {
        self.admit_with(batch, |_| Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::{LiquiditySide, OrderSide},
        identifiers::VenueOrderId,
        types::{Currency, Money, Price, Quantity},
    };

    use super::*;

    fn batch() -> ExecutionFactBatch {
        ExecutionFactBatch {
            client_id: ClientId::from("TEST"),
            facts: vec![ExecutionFillFact {
                account_id: AccountId::from("TEST-001"),
                instrument_id: InstrumentId::from("SBER.MOEX"),
                venue_order_id: VenueOrderId::from("order"),
                trade_id: TradeId::from("trade"),
                order_side: OrderSide::Buy,
                last_qty: Quantity::from("10"),
                last_px: Price::from("100"),
                commission: FillCommission::Unknown,
                liquidity_side: LiquiditySide::NoLiquiditySide,
                client_order_id: None,
                venue_position_id: None,
                ts_event: 10_u64.into(),
                ts_init: 11_u64.into(),
            }],
        }
    }

    #[rstest::rstest]
    fn correction_inspection_requires_complete_receipt_and_original_authority() {
        use nautilus_model::{
            events::account::stubs::cash_account_state,
            reports::{
                ExecutionFeeChange, ExecutionFeeCorrectionDraft, deferred_execution_fee_key,
            },
        };
        let mut index = ExecutionFactIndex::default();
        let mut b = batch();
        let previous = Money::from("1 USD");
        let corrected = Money::from("3 USD");
        let order = ClientOrderId::from("O-CORRECTION");
        b.facts[0].commission = FillCommission::Final(previous);
        b.facts[0].client_order_id = Some(order);
        let mut second = b.facts[0].clone();
        second.trade_id = TradeId::from("trade-2");
        b.facts.push(second);
        index.admit(&b).unwrap();
        let original = index.checkpoint();

        let mut initial = cash_account_state();
        initial.account_id = b.facts[0].account_id;
        let mut account = AccountAny::try_from_state(initial).unwrap();
        account.set_calculate_account_state(true);

        for fact in &b.facts {
            let key = deferred_execution_fee_key(fact.instrument_id, fact.trade_id);
            account
                .settle_deferred_commission(&key, previous, 12_u64.into())
                .unwrap()
                .unwrap();
        }
        let draft = ExecutionFeeCorrectionDraft {
            client_id: b.client_id,
            account_id: account.id(),
            instrument_id: b.facts[0].instrument_id,
            client_order_id: order,
            evidence_sha256: "a".repeat(64),
            verified_at: 13_u64.into(),
            changes: b
                .facts
                .iter()
                .map(|fact| ExecutionFeeChange {
                    trade_id: fact.trade_id,
                    previous,
                    corrected,
                })
                .collect(),
        };
        let receipt = account
            .prepare_execution_fee_correction_event(&draft, 14_u64.into())
            .unwrap();
        let records = ExecutionFeeCorrectionFact::prepare_batch(
            &draft,
            &b.facts,
            receipt.event_id,
            receipt.ts_init,
        )
        .unwrap();
        assert!(index.inspect_fee_correction(&account, &records).is_err());
        let mut history = account.events();
        history.push(receipt);
        let recovered = AccountAny::from_events(&history).unwrap();
        let projected = index.inspect_fee_correction(&recovered, &records).unwrap();
        assert_eq!(projected.len(), 2);
        for (prior, next) in b.facts.iter().zip(&projected) {
            assert!(prior.same_execution(next));
            assert_eq!(next.commission, FillCommission::Final(corrected));
        }

        assert!(
            index
                .inspect_fee_correction(&recovered, &records[..1])
                .is_err()
        );
        let mut forged = records.clone();
        forged[0].corrected_fee = Money::from("4 USD");
        assert!(index.inspect_fee_correction(&recovered, &forged).is_err());
        let mut foreign = records.clone();
        foreign[0].client_id = ClientId::from("OTHER");
        assert!(index.inspect_fee_correction(&recovered, &foreign).is_err());
        let mut changed = records.clone();
        changed[0].original.last_px = Price::from("101");
        assert!(index.inspect_fee_correction(&recovered, &changed).is_err());

        let mut incomplete = ExecutionFactIndex::default();
        incomplete.restore(vec![original[0].clone()]).unwrap();
        assert!(
            incomplete
                .inspect_fee_correction(&recovered, &records)
                .is_err()
        );
        // Ordinary admission must continue to reject changed final fees,
        // even after a successful read-only financial inspection.
        assert!(
            index
                .admit(&ExecutionFactBatch {
                    client_id: b.client_id,
                    facts: projected
                })
                .is_err()
        );
        assert_eq!(index.checkpoint(), original);
    }

    #[rstest::rstest]
    fn failed_execution_fact_barrier_leaves_index_unchanged() {
        let mut index = ExecutionFactIndex::default();
        let mut batch = batch();
        assert!(
            index
                .admit_with(&batch, |_| anyhow::bail!("injected storage failure"))
                .is_err()
        );
        assert!(index.checkpoint().is_empty());
        index.admit(&batch).unwrap();
        let previous = index.checkpoint();
        batch.facts[0].commission = FillCommission::Final(Money::new(1.0, Currency::USD()));
        batch.facts[0].ts_init = 12_u64.into();
        assert!(
            index
                .admit_with(&batch, |_| anyhow::bail!("commit acknowledgement lost"))
                .is_err()
        );
        assert_eq!(index.checkpoint(), previous);
        assert_eq!(index.admit(&batch).unwrap().facts.len(), 1);
        let mut stale = batch.clone();
        stale.facts[0].commission = FillCommission::Unknown;
        assert!(
            index
                .admit_with(&stale, |effective| {
                    assert_eq!(effective, &batch);
                    Ok(())
                })
                .unwrap()
                .facts
                .is_empty()
        );
    }

    #[rstest::rstest]
    fn deduplicates_and_accepts_final_fee_once() {
        let mut index = ExecutionFactIndex::default();
        let mut b = batch();
        assert_eq!(index.admit(&b).unwrap().facts.len(), 1);
        assert!(index.admit(&b).unwrap().facts.is_empty());
        b.facts[0].commission = FillCommission::Final(Money::new(1.0, Currency::USD()));
        b.facts[0].ts_init = 12_u64.into();
        assert_eq!(index.admit(&b).unwrap().facts.len(), 1);
        assert!(index.admit(&b).unwrap().facts.is_empty());
        assert!(index.admit(&batch()).unwrap().facts.is_empty());
        let stale = batch();
        assert_eq!(
            index
                .authoritative(stale.client_id, &stale.facts[0])
                .unwrap()
                .commission,
            b.facts[0].commission,
        );
        b.facts[0].commission = FillCommission::Final(Money::new(2.0, Currency::USD()));
        assert!(index.admit(&b).is_err());
    }

    #[rstest::rstest]
    fn checkpoint_restores_final_authority_and_rejects_duplicate_rows() {
        let mut index = ExecutionFactIndex::default();
        let mut b = batch();
        index.admit(&b).unwrap();
        b.facts[0].commission = FillCommission::Final(Money::new(1.0, Currency::USD()));
        b.facts[0].ts_init = 12_u64.into();
        index.admit(&b).unwrap();
        let rows = index.checkpoint();
        let mut restored = ExecutionFactIndex::default();
        restored.restore(rows.clone()).unwrap();
        assert!(restored.admit(&b).unwrap().facts.is_empty());
        assert!(restored.admit(&batch()).unwrap().facts.is_empty());
        let mut corrupt = rows.clone();
        corrupt.push(rows[0].clone());
        assert!(restored.restore(corrupt).is_err());
        assert_eq!(restored.checkpoint(), rows);
        b.facts[0].commission = FillCommission::Final(Money::new(2.0, Currency::USD()));
        assert!(restored.admit(&b).is_err());
    }

    fn final_fact_and_status() -> (ExecutionFactIndex, ExecutionMassStatus, FillReport) {
        let mut index = ExecutionFactIndex::default();
        let mut b = batch();
        b.facts[0].commission = FillCommission::Final(Money::new(1.0, Currency::USD()));
        index.admit(&b).unwrap();
        let report = b.facts[0].clone().into_final_report().unwrap();
        let status = ExecutionMassStatus::new(
            b.client_id,
            report.account_id,
            report.instrument_id.venue,
            20_u64.into(),
            None,
        );
        (index, status, report)
    }

    #[rstest::rstest]
    fn broker_recovery_rejects_missing_and_conflicting_final_executions() {
        let (index, mut status, report) = final_fact_and_status();
        assert!(index.verify_mass_status(status.client_id, &status).is_err());
        status.add_fill_reports(vec![report]);
        assert!(index.verify_mass_status(status.client_id, &status).is_ok());

        let (index, mut status, mut report) = final_fact_and_status();
        report.last_qty = Quantity::from("11");
        status.add_fill_reports(vec![report]);
        assert!(index.verify_mass_status(status.client_id, &status).is_err());

        let (index, mut status, mut report) = final_fact_and_status();
        report.commission = Money::new(2.0, Currency::USD());
        status.add_fill_reports(vec![report]);
        assert!(index.verify_mass_status(status.client_id, &status).is_err());
    }

    #[rstest::rstest]
    fn broker_recovery_respects_report_window_and_rejects_duplicates() {
        let (index, mut status, report) = final_fact_and_status();
        status.set_report_window(Some(11_u64.into()), true);
        assert!(index.verify_mass_status(status.client_id, &status).is_ok());
        status.set_report_window(None, true);
        status.add_fill_reports(vec![report.clone(), report]);
        assert!(index.verify_mass_status(status.client_id, &status).is_err());
    }

    #[rstest::rstest]
    fn broker_recovery_requires_native_or_legacy_evidence_for_unknown_fee() {
        let mut index = ExecutionFactIndex::default();
        let b = batch();
        index.admit(&b).unwrap();
        let fact = &b.facts[0];
        let mut status = ExecutionMassStatus::new(
            b.client_id,
            fact.account_id,
            fact.instrument_id.venue,
            20_u64.into(),
            None,
        );
        assert!(index.verify_mass_status(b.client_id, &status).is_err());
        status.set_execution_facts(vec![fact.clone()]);
        assert!(index.verify_mass_status(b.client_id, &status).is_ok());
        let mut conflicting = fact.clone();
        conflicting.last_qty = Quantity::from("11");
        status.set_execution_facts(vec![conflicting]);
        assert!(index.verify_mass_status(b.client_id, &status).is_err());
    }

    #[rstest::rstest]
    fn native_recovery_cannot_downgrade_final_commission() {
        let (index, mut status, _) = final_fact_and_status();
        let mut fact = index.checkpoint().remove(0).1;
        let final_fact = fact.clone();
        fact.commission = FillCommission::Unknown;
        status.set_execution_facts(vec![fact]);
        assert!(index.verify_mass_status(status.client_id, &status).is_err());
        status.set_execution_facts(vec![final_fact]);
        assert!(index.verify_mass_status(status.client_id, &status).is_ok());
    }

    #[rstest::rstest]
    fn journal_recovery_requires_every_retained_identity_and_preserves_fee_authority() {
        let mut index = ExecutionFactIndex::default();
        let mut b = batch();
        index.admit(&b).unwrap();
        assert!(index.verify_retained_source(b.client_id, &[]).is_err());
        assert!(index.verify_retained_source(b.client_id, &b.facts).is_ok());
        b.facts[0].commission = FillCommission::Final(Money::new(1.0, Currency::USD()));
        b.facts[0].ts_init = 12_u64.into();
        assert!(index.verify_retained_source(b.client_id, &b.facts).is_ok());
        index.admit(&b).unwrap();
        b.facts[0].commission = FillCommission::Unknown;
        assert!(index.verify_retained_source(b.client_id, &b.facts).is_err());
    }

    #[rstest::rstest]
    fn retained_sources_survive_checkpoint_restore() {
        let mut index = ExecutionFactIndex::default();
        let b = batch();
        assert!(index.source_ids().is_empty());
        index.admit(&b).unwrap();
        let mut restored = ExecutionFactIndex::default();
        restored.restore(index.checkpoint()).unwrap();
        assert_eq!(
            restored.source_ids(),
            std::collections::HashSet::from([b.client_id])
        );
        restored.clear();
        assert!(restored.source_ids().is_empty());
    }

    #[rstest::rstest]
    fn duplicate_batch_is_rejected_without_admission() {
        let mut index = ExecutionFactIndex::default();
        let mut b = batch();
        b.facts.push(b.facts[0].clone());
        assert!(index.admit(&b).is_err());
        assert_eq!(index.admit(&batch()).unwrap().facts.len(), 1);
    }

    #[rstest::rstest]
    fn conflicting_batch_does_not_admit_other_trades() {
        let mut index = ExecutionFactIndex::default();
        let mut b = batch();
        index.admit(&b).unwrap();
        let mut new = b.facts[0].clone();
        new.trade_id = TradeId::from("new");
        b.facts[0].last_qty = Quantity::from("20");
        b.facts.insert(0, new.clone());
        assert!(index.admit(&b).is_err());
        b.facts = vec![new];
        assert_eq!(index.admit(&b).unwrap().facts.len(), 1);
    }
}

//! Explicit fee-only correction evidence for quarantined spot executions.
//! A candidate is not authority: two independent terminal-order and operations
//! cuts must agree. Research application is atomic; live accounts stay fenced.

use std::collections::HashMap;

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::OrderSide,
    financial::{
        CashAuthority, ExactMoney, FeeCorrection, FinancialAction, FinancialEvent,
        FinancialProjection, FinancialReceipt, FinancialScope, PositionTreatment, TermsBook,
    },
    identifiers::ClientId,
    reports::ExecutionFeeCorrectionDraft,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    order_journal::{ExecutionConflictEvidence, ExecutionConflictReview},
    orders::BrokerOrderObservation,
    reports::{MatchedCosts, verify_execution_prefix, verify_execution_prefix_extension},
};

/// Exact commission transition for a single immutable trade, in native money
/// units at nanounit scale.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct FeeChange {
    pub trade_id: String,
    pub previous: ExactMoney,
    pub corrected: ExactMoney,
}

/// Verified evidence is constructed only by the authenticated read boundary.
/// Serialization is for audit/export, not for granting correction authority.
/// Quantity, trade price, and order lifecycle are unchanged.
#[derive(Clone, Debug, Serialize)]
pub struct VerifiedFeeCorrection {
    review: ExecutionConflictReview,
    first: BrokerOrderObservation,
    first_costs: MatchedCosts,
    second: BrokerOrderObservation,
    second_costs: MatchedCosts,
    verified_at: UnixNanos,
    changes: Vec<FeeChange>,
    evidence_sha256: String,
}

/// Wire form for the trusted, append-only order journal. Loading these bytes
/// is insufficient to construct authority: the original quarantine and both
/// complete cuts must pass verification again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FeeCorrectionEvidence {
    first: BrokerOrderObservation,
    first_costs: MatchedCosts,
    second: BrokerOrderObservation,
    second_costs: MatchedCosts,
    verified_at: UnixNanos,
    evidence_sha256: String,
}

impl FeeCorrectionEvidence {
    pub(crate) fn verify(
        &self,
        review: ExecutionConflictReview,
    ) -> anyhow::Result<VerifiedFeeCorrection> {
        let verified = verify_fee_correction(
            review,
            self.first.clone(),
            self.first_costs.clone(),
            self.second.clone(),
            self.second_costs.clone(),
            self.verified_at,
        )?;
        anyhow::ensure!(
            verified.evidence_sha256 == self.evidence_sha256,
            "retained fee correction evidence digest mismatch"
        );
        Ok(verified)
    }
}

impl VerifiedFeeCorrection {
    pub(crate) fn journal_evidence(&self) -> FeeCorrectionEvidence {
        FeeCorrectionEvidence {
            first: self.first.clone(),
            first_costs: self.first_costs.clone(),
            second: self.second.clone(),
            second_costs: self.second_costs.clone(),
            verified_at: self.verified_at,
            evidence_sha256: self.evidence_sha256.clone(),
        }
    }

    #[must_use]
    pub fn changes(&self) -> &[FeeChange] {
        &self.changes
    }

    #[must_use]
    pub fn evidence_sha256(&self) -> &str {
        &self.evidence_sha256
    }

    #[must_use]
    pub const fn verified_at(&self) -> UnixNanos {
        self.verified_at
    }

    /// Convert independently verified broker evidence into a native staging
    /// draft. Exact monetary conversion is mandatory, including at standard
    /// precision. The draft itself cannot authorize live financial writes.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid native identifiers or inexact fee
    /// representations.
    pub fn native_draft(&self, client_id: ClientId) -> anyhow::Result<ExecutionFeeCorrectionDraft> {
        use nautilus_model::{
            identifiers::{AccountId, TradeId},
            reports::{ExecutionFeeChange, ExecutionFeeCorrectionDraft},
            types::Money,
        };
        let order = &self.review.original_order;
        let native_money = |amount: ExactMoney| -> anyhow::Result<Money> {
            let decimal = Decimal::try_from_i128_with_scale(amount.amount_nanos, 9)?;
            let money = Money::from_decimal_exact(decimal, amount.currency)?;
            anyhow::ensure!(
                money.as_decimal() == decimal,
                "inexact native correction commission"
            );
            Ok(money)
        };
        let mut changes = self
            .changes
            .iter()
            .map(|change| {
                Ok(ExecutionFeeChange {
                    trade_id: TradeId::new_checked(&change.trade_id)?,
                    previous: native_money(change.previous)?,
                    corrected: native_money(change.corrected)?,
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        changes.sort_unstable_by(|a, b| a.trade_id.as_str().cmp(b.trade_id.as_str()));
        let draft = ExecutionFeeCorrectionDraft {
            client_id,
            account_id: AccountId::new_checked(format!("TBANK_SANDBOX-{}", order.account()))?,
            instrument_id: order.instrument(),
            client_order_id: order.client_order_id(),
            evidence_sha256: self.evidence_sha256.clone(),
            verified_at: self.verified_at,
            changes,
        };
        draft.validate()?;
        Ok(draft)
    }

    /// Check a fresh authenticated broker cut against this immutable proof.
    /// No new proof identity is created when a retained correction is retried.
    /// The caller must collect the cut and complete costs independently.
    pub(crate) fn reconfirm_cut(
        &self,
        cut: &BrokerOrderObservation,
        mut costs: MatchedCosts,
    ) -> anyhow::Result<()> {
        validate_fee_only_cut(&self.review, cut)?;
        anyhow::ensure!(
            cut.observed_at > self.verified_at && cut.order_date == self.second.order_date,
            "stale correction reconfirmation or changed order date"
        );
        cut.follows(&self.second)?;
        anyhow::ensure!(
            cut.actual_commission == self.second.actual_commission,
            "broker commission changed since retained correction"
        );
        normalize_costs(&mut costs);
        check_costs(&self.review, cut, &costs)?;
        anyhow::ensure!(
            costs == self.second_costs,
            "broker costs changed since retained correction"
        );
        Ok(())
    }

    /// Apply exactly the verified fee transition to the native research ledger.
    /// No broker or live cache is modified. Original fill and correction events
    /// remain in the ledger. An exact retry returns the prior receipts.
    ///
    /// # Errors
    /// Returns an error if it encounters foreign scope, missing original fills, stale fee
    /// predecessors, conflicting correction IDs or any failed member of the atomic batch.
    pub fn apply_to_research(
        &self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        scope: &FinancialScope,
        position_id: &str,
        first_sequence: u64,
        expected_revision: u64,
    ) -> anyhow::Result<Vec<FinancialReceipt>> {
        anyhow::ensure!(
            scope.environment == "research"
                && scope.account == self.review.account
                && projection.scope() == scope
                && projection.cash_authority() == CashAuthority::Calculated,
            "fee correction requires the matching calculated research ledger"
        );
        let order = &self.review.original_order;
        let prefix = format!("broker-fill:{}:", order.request_id());
        let history = projection.committed_events();
        let by_id: HashMap<_, _> = history
            .iter()
            .map(|(event, _)| (event.event_id.as_str(), *event))
            .collect();
        let stages: HashMap<_, _> = self
            .review
            .retained_stages
            .iter()
            .map(|stage| (stage.trade_id.as_str(), stage))
            .collect();
        let mut events = Vec::with_capacity(self.changes.len());
        for (index, change) in self.changes.iter().enumerate() {
            let original_id = format!("{prefix}{}", change.trade_id);
            let original = by_id
                .get(original_id.as_str())
                .context("missing original research fill")?;
            let stage = stages
                .get(change.trade_id.as_str())
                .context("missing correction stage")?;
            let FinancialAction::Fill {
                position_id: original_position,
                instrument,
                treatment,
                trade_id,
                delta,
                price,
                commission,
                accrued_per_bond,
                ..
            } = &original.action
            else {
                anyhow::bail!("original research event is not a spot fill");
            };
            let quantity = Decimal::from(order.native_units(stage.lots)?);
            let signed = if order.side() == OrderSide::Buy {
                quantity
            } else {
                -quantity
            };
            anyhow::ensure!(
                original_position == position_id
                    && *instrument == order.instrument()
                    && *treatment == PositionTreatment::Spot
                    && trade_id == &change.trade_id
                    && *delta == signed
                    && *price == Decimal::try_from_i128_with_scale(stage.price.amount_nanos, 9)?
                    && original.effective_at == stage.execution_at
                    && accrued_per_bond.is_none(),
                "original research fill differs from verified execution"
            );
            let event_id = format!("broker-fee-review:{}:{index}", self.evidence_sha256);
            let mut latest = original.event_id.clone();
            let mut current = *commission;

            for (event, _) in &history {
                if event.event_id == event_id {
                    // Replay the original command, not a second fee debit.
                    break;
                }

                if let FinancialAction::CorrectFee(fee) = &event.action
                    && fee.instrument == order.instrument()
                    && fee.trade_id == change.trade_id
                {
                    anyhow::ensure!(
                        fee.supersedes == latest && fee.previous == current,
                        "research correction chain differs from original fill"
                    );
                    latest = event.event_id.clone();
                    current = fee.corrected;
                }
            }
            anyhow::ensure!(
                current == change.previous,
                "research fee predecessor differs from verified prior cost"
            );
            let offset = u64::try_from(index)?;
            events.push(FinancialEvent {
                scope: scope.clone(),
                event_id,
                source_sha256: self.evidence_sha256.clone(),
                effective_at: self.verified_at,
                available_at: self.verified_at,
                sequence: first_sequence
                    .checked_add(offset)
                    .context("correction sequence overflow")?,
                expected_revision: expected_revision
                    .checked_add(offset)
                    .context("correction revision overflow")?,
                action: FinancialAction::CorrectFee(FeeCorrection {
                    instrument: order.instrument(),
                    trade_id: change.trade_id.clone(),
                    supersedes: latest,
                    previous: current,
                    corrected: change.corrected,
                }),
            });
        }
        projection.apply_batch(book, events)
    }
}

/// A fee-only correction may neither reopen the order nor remove or alter
/// genuine executions. A sparse current response cannot establish full proof.
pub(crate) fn validate_fee_only_cut(
    review: &ExecutionConflictReview,
    cut: &BrokerOrderObservation,
) -> anyhow::Result<()> {
    let order = &review.original_order;
    let prior = &review.retained_observation;
    anyhow::ensure!(
        review.account == order.account()
            && review.request_id == order.request_id()
            && prior.status.is_terminal()
            && prior.lots_executed > 0
            && cut.status == prior.status
            && cut.lots_executed == prior.lots_executed
            && cut.observed_at > prior.observed_at
            && prior
                .order_date
                .is_none_or(|date| cut.order_date == Some(date)),
        "fee-only correction requires an unchanged terminal execution"
    );
    cut.follows(prior)?;
    verify_execution_prefix(order, prior, &review.retained_stages)?;
    verify_execution_prefix(order, cut, &cut.stages)?;
    verify_execution_prefix_extension(&review.retained_stages, &cut.stages)?;
    verify_execution_prefix_extension(&cut.stages, &review.retained_stages)?;
    Ok(())
}

fn normalize_costs(costs: &mut MatchedCosts) {
    costs
        .costs
        .sort_unstable_by(|a, b| a.stage.trade_id.cmp(&b.stage.trade_id));
}

// Matched costs are independently authenticated by terminal_costs; recheck
// completeness and arithmetic at this boundary, including the original costs.
fn check_costs(
    review: &ExecutionConflictReview,
    cut: &BrokerOrderObservation,
    costs: &MatchedCosts,
) -> anyhow::Result<()> {
    let actual = cut
        .actual_commission
        .context("missing actual correction commission")?;
    anyhow::ensure!(
        !costs.operation_id.is_empty() && costs.costs.len() == review.retained_stages.len(),
        "incomplete correction cost coverage"
    );
    let mut remaining: HashMap<_, _> = review
        .retained_stages
        .iter()
        .map(|stage| (stage.trade_id.as_str(), stage))
        .collect();
    let weights: Vec<_> = costs
        .costs
        .iter()
        .map(|cost| (cost.stage.trade_id.as_str(), cost.stage.lots))
        .collect();
    let expected = crate::reports::allocate_execution_commission(actual.amount_nanos, &weights)?;
    let mut total = 0_i128;

    for (cost, allocated) in costs.costs.iter().zip(expected) {
        anyhow::ensure!(
            remaining.remove(cost.stage.trade_id.as_str()) == Some(&cost.stage)
                && cost.commission.currency == actual.currency
                && cost.commission.amount_nanos == allocated,
            "correction cost identity, currency or allocation mismatch"
        );
        total = total
            .checked_add(cost.commission.amount_nanos)
            .context("correction fee overflow")?;
    }
    anyhow::ensure!(
        remaining.is_empty() && total == actual.amount_nanos,
        "correction cost total mismatch"
    );
    Ok(())
}

pub(crate) fn verify_fee_correction(
    mut review: ExecutionConflictReview,
    mut first: BrokerOrderObservation,
    mut first_costs: MatchedCosts,
    mut second: BrokerOrderObservation,
    mut second_costs: MatchedCosts,
    verified_at: UnixNanos,
) -> anyhow::Result<VerifiedFeeCorrection> {
    validate_fee_only_cut(&review, &first)?;
    validate_fee_only_cut(&review, &second)?;
    anyhow::ensure!(
        first.observed_at < second.observed_at && second.observed_at <= verified_at,
        "correction verification clock regressed"
    );
    second.follows(&first)?;
    anyhow::ensure!(
        first.actual_commission == second.actual_commission
            && first.order_date == second.order_date,
        "commission or order date changed between verification cuts"
    );
    normalize_costs(&mut first_costs);
    normalize_costs(&mut second_costs);
    anyhow::ensure!(
        first_costs == second_costs,
        "operation costs changed between verification cuts"
    );
    let mut original = review
        .retained_costs
        .clone()
        .context("missing original final costs")?;
    normalize_costs(&mut original);
    check_costs(&review, &review.retained_observation, &original)?;
    check_costs(&review, &first, &first_costs)?;
    check_costs(&review, &second, &second_costs)?;
    anyhow::ensure!(
        original.operation_id == second_costs.operation_id
            && original.bond_cash == second_costs.bond_cash,
        "fee correction cannot change broker operation or bond cash"
    );

    match &review.contradiction {
        ExecutionConflictEvidence::Observation(candidate) => {
            anyhow::ensure!(
                candidate.request_id == review.request_id
                    && candidate.venue_order_id == second.venue_order_id
                    && candidate.status == second.status
                    && candidate.lots_executed == second.lots_executed
                    && candidate.actual_commission == second.actual_commission
                    && candidate.observed_at < first.observed_at
                    && candidate
                        .order_date
                        .is_none_or(|date| second.order_date == Some(date)),
                "fresh cuts do not corroborate the quarantined fee candidate"
            );
            verify_execution_prefix_extension(&candidate.stages, &review.retained_stages)?;
        }
        ExecutionConflictEvidence::Costs {
            request_id,
            matched,
        } => {
            let mut candidate = matched.clone();
            normalize_costs(&mut candidate);
            anyhow::ensure!(
                *request_id == review.request_id && candidate == second_costs,
                "fresh costs do not corroborate the quarantined candidate"
            );
        }
        _ => anyhow::bail!(
            "private execution contradiction requires explicit quantity reconciliation"
        ),
    }
    let mut changes = Vec::new();

    for (prior, next) in original.costs.iter().zip(&second_costs.costs) {
        anyhow::ensure!(
            prior.stage == next.stage && prior.commission.currency == next.commission.currency,
            "correction changes original execution identity or fee currency"
        );

        if prior.commission != next.commission {
            changes.push(FeeChange {
                trade_id: prior.stage.trade_id.clone(),
                previous: prior.commission,
                corrected: next.commission,
            });
        }
    }
    anyhow::ensure!(
        !changes.is_empty() && changes.len() <= 4096,
        "missing or excessive fee correction changes"
    );
    // Canonicalize list order before hashing the evidence. The two cuts'
    // receipt times remain part of the proof, not a guessed broker timestamp.
    review
        .retained_stages
        .sort_unstable_by(|a, b| a.trade_id.cmp(&b.trade_id));
    first
        .stages
        .sort_unstable_by(|a, b| a.trade_id.cmp(&b.trade_id));
    second
        .stages
        .sort_unstable_by(|a, b| a.trade_id.cmp(&b.trade_id));
    review.retained_costs = Some(original);
    let bytes = serde_json::to_vec(&(
        &review,
        &first,
        &first_costs,
        &second,
        &second_costs,
        verified_at,
    ))?;
    let evidence_sha256 = format!("{:x}", Sha256::digest(bytes));
    Ok(VerifiedFeeCorrection {
        review,
        first,
        first_costs,
        second,
        second_costs,
        verified_at,
        changes,
        evidence_sha256,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        financial_bridge::{SpotReplayContext, replay_spot_order},
        orders::{
            BrokerFillStage, BrokerOrderStatus,
            tests::{fixture, prepared},
        },
        reports::AllocatedTradeCost,
    };

    fn evidence() -> (
        ExecutionConflictReview,
        BrokerOrderObservation,
        MatchedCosts,
        TermsBook,
    ) {
        let order = prepared();
        let (_, terms) = fixture();
        let money = |n| ExactMoney {
            currency: terms.money.currency,
            amount_nanos: n,
        };
        let a = BrokerFillStage {
            trade_id: "a".into(),
            lots: 1,
            price: money(100_250_000_000),
            execution_at: 12_u64.into(),
        };
        let b = BrokerFillStage {
            trade_id: "b".into(),
            lots: 1,
            price: money(100_250_000_000),
            execution_at: 13_u64.into(),
        };
        let prior = BrokerOrderObservation {
            request_id: order.request_id(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Filled,
            lots_requested: 2,
            lots_executed: 2,
            actual_commission: Some(money(20_000_000)),
            stages: vec![a.clone(), b.clone()],
            observed_at: 14_u64.into(),
            order_date: Some(11_u64.into()),
        };
        let original = MatchedCosts {
            bond_cash: None,
            operation_id: "operation".into(),
            costs: vec![
                AllocatedTradeCost {
                    stage: a.clone(),
                    commission: money(10_000_000),
                },
                AllocatedTradeCost {
                    stage: b.clone(),
                    commission: money(10_000_000),
                },
            ],
        };
        let next = BrokerOrderObservation {
            actual_commission: Some(money(40_000_000)),
            observed_at: 16_u64.into(),
            ..prior.clone()
        };
        let costs = MatchedCosts {
            bond_cash: None,
            operation_id: "operation".into(),
            costs: vec![
                AllocatedTradeCost {
                    stage: a.clone(),
                    commission: money(20_000_000),
                },
                AllocatedTradeCost {
                    stage: b.clone(),
                    commission: money(20_000_000),
                },
            ],
        };
        let review = ExecutionConflictReview {
            account: order.account().into(),
            request_id: order.request_id(),
            original_order: order,
            retained_observation: prior,
            retained_stages: vec![a, b],
            retained_costs: Some(original),
            retained_private_trades: vec![],
            retained_private_state: None,
            contradiction: ExecutionConflictEvidence::Observation(BrokerOrderObservation {
                observed_at: 15_u64.into(),
                ..next.clone()
            }),
        };
        (review, next, costs, TermsBook::new(vec![terms]).unwrap())
    }

    #[rstest::rstest]
    fn verified_fee_correction_survives_journal_restart_without_new_identity() {
        use crate::order_journal::OrderJournal;

        let (review, first, costs, book) = evidence();
        let second = BrokerOrderObservation {
            observed_at: 17_u64.into(),
            ..first.clone()
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = OrderJournal::create(&path, &review.account).unwrap();
        journal.admit_submit(review.original_order.clone()).unwrap();
        journal
            .observe(review.retained_observation.clone())
            .unwrap();
        journal
            .retain_costs(review.request_id, review.retained_costs.clone().unwrap())
            .unwrap();
        assert!(journal.verified_fee_correction().unwrap().is_none());
        let ExecutionConflictEvidence::Observation(candidate) = review.contradiction.clone() else {
            unreachable!()
        };
        assert!(journal.observe(candidate).is_err());
        let original_review = journal.execution_conflict_review().unwrap().unwrap();
        let plan = verify_fee_correction(
            original_review.clone(),
            first.clone(),
            costs.clone(),
            second.clone(),
            costs.clone(),
            18_u64.into(),
        )
        .unwrap();
        journal.retain_verified_fee_correction(&plan).unwrap();
        journal.retain_verified_fee_correction(&plan).unwrap();
        let other = verify_fee_correction(
            original_review,
            first,
            costs.clone(),
            second,
            costs,
            19_u64.into(),
        )
        .unwrap();
        assert!(journal.retain_verified_fee_correction(&other).is_err());
        assert!(journal.require_consistent_executions().is_err());

        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "research".into(),
            account: review.account.clone(),
        };
        let currency = plan.changes()[0].previous.currency;
        let mut projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 10_000_000_000_000,
            }],
        )
        .unwrap();
        let ctx = SpotReplayContext {
            scope: scope.clone(),
            position_id: "p".into(),
            source_sha256: "a".repeat(64),
            available_at: 14_u64.into(),
            first_sequence: 1,
            expected_revision: 0,
        };
        replay_spot_order(
            &mut projection,
            &book,
            &review.original_order,
            review.retained_costs.as_ref().unwrap(),
            &ctx,
        )
        .unwrap();
        let receipts = plan
            .apply_to_research(&mut projection, &book, &scope, "p", 3, 2)
            .unwrap();
        let balance = projection.balance(currency);
        let client_id = ClientId::from("TBANK");
        let read = || OrderJournal::read_sandbox_fee_correction(&path, &review.account, client_id);
        assert!(read().is_err());
        assert!(OrderJournal::read_execution_conflict(&path, &review.account, None).is_err());
        drop(journal);

        let journal = OrderJournal::reopen(&path, &review.account).unwrap();
        let restored = journal.verified_fee_correction().unwrap().unwrap();
        assert_eq!(restored.evidence_sha256(), plan.evidence_sha256());
        assert_eq!(restored.changes(), plan.changes());
        assert!(journal.require_consistent_executions().is_err());
        assert_eq!(
            restored
                .apply_to_research(&mut projection, &book, &scope, "p", 3, 2)
                .unwrap(),
            receipts
        );
        assert_eq!(projection.balance(currency), balance);
        assert_eq!(projection.revision(), 4);
        drop(journal);

        // A syntactically valid but changed digest cannot survive replay.
        let original = std::fs::read_to_string(&path).unwrap();
        let expected = plan.native_draft(client_id).unwrap();
        assert_eq!(read().unwrap().unwrap(), expected);
        assert_eq!(read().unwrap().unwrap(), expected);
        assert!(OrderJournal::read_sandbox_fee_correction(&path, "other", client_id).is_err());
        let summary = OrderJournal::read_execution_conflict(&path, &review.account, None)
            .unwrap()
            .unwrap();
        assert_eq!(summary.instrument_id, review.original_order.instrument());
        assert_eq!(summary.source, "observation");
        assert_eq!(summary.fee_verified_at, Some(plan.verified_at()));
        assert_eq!(summary.fee_changes, plan.changes().len());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);

        let corrupted = original.replace(plan.evidence_sha256(), &"0".repeat(64));
        assert_ne!(original, corrupted);
        std::fs::write(&path, corrupted).unwrap();
        assert!(read().is_err());
        assert!(OrderJournal::read_execution_conflict(&path, &review.account, None).is_err());
        assert!(OrderJournal::reopen(&path, &review.account).is_err());
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn fee_correction_requires_unique_listing_even_with_retained_proof() {
        use crate::{execution::SandboxOrderClient, order_journal::OrderJournal};

        let (review, first, costs, _) = evidence();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = OrderJournal::create(&path, &review.account).unwrap();
        journal.admit_submit(review.original_order.clone()).unwrap();
        journal
            .observe(review.retained_observation.clone())
            .unwrap();
        journal
            .retain_costs(review.request_id, review.retained_costs.unwrap())
            .unwrap();
        let ExecutionConflictEvidence::Observation(candidate) = review.contradiction else {
            unreachable!()
        };
        assert!(journal.observe(candidate).is_err());
        let second = BrokerOrderObservation {
            observed_at: 17_u64.into(),
            ..first.clone()
        };
        let proof = verify_fee_correction(
            journal.execution_conflict_review().unwrap().unwrap(),
            first,
            costs.clone(),
            second,
            costs,
            18_u64.into(),
        )
        .unwrap();
        journal.retain_verified_fee_correction(&proof).unwrap();
        drop(journal);

        let original = std::fs::read(&path).unwrap();
        let mut owner =
            SandboxOrderClient::reopen(&path, &review.account, "fixture".into(), 1).unwrap();
        let (verified, _) = fixture();
        let mut other = verified.clone();
        other.manifest.mapping.uid = "other".into();
        assert!(owner.verify_fee_correction(&other, 1).await.is_err());
        assert!(owner.verify_fee_correction(&verified, 0).await.is_err());
        let id = ClientId::from("TBANK");
        let error = owner
            .refresh_fee_correction_draft(&[verified.clone(), verified.clone()], id, 1)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("ambiguous sandbox listing"));
        let restored = owner.verify_fee_correction(&verified, 1).await.unwrap();
        assert_eq!(
            restored.native_draft(id).unwrap(),
            proof.native_draft(id).unwrap()
        );
        assert!(owner.journal().require_consistent_executions().is_err());
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    #[rstest::rstest]
    fn retained_fee_correction_reconfirmation_does_not_change_identity() {
        use nautilus_model::identifiers::ClientId;
        let (review, first, costs, _) = evidence();
        let second = BrokerOrderObservation {
            observed_at: 17_u64.into(),
            ..first.clone()
        };
        let proof = verify_fee_correction(
            review,
            first,
            costs.clone(),
            second.clone(),
            costs.clone(),
            18_u64.into(),
        )
        .unwrap();
        let draft = proof.native_draft(ClientId::from("TBANK")).unwrap();
        assert!(proof.reconfirm_cut(&second, costs.clone()).is_err());
        let fresh = BrokerOrderObservation {
            observed_at: 20_u64.into(),
            ..second
        };
        let mut reordered = costs.clone();
        reordered.costs.reverse();
        proof.reconfirm_cut(&fresh, reordered).unwrap();
        let mut redistributed = costs.clone();
        redistributed.costs[0].commission.amount_nanos += 10_000_000;
        redistributed.costs[1].commission.amount_nanos -= 10_000_000;
        assert!(proof.reconfirm_cut(&fresh, redistributed).is_err());
        let mut foreign_operation = costs.clone();
        foreign_operation.operation_id = "different-operation".into();
        assert!(proof.reconfirm_cut(&fresh, foreign_operation).is_err());
        let mut sparse = fresh.clone();
        sparse.stages.pop();
        assert!(proof.reconfirm_cut(&sparse, costs.clone()).is_err());
        let mut changed_price = fresh.clone();
        changed_price.stages[0].price.amount_nanos += 10_000_000;
        assert!(proof.reconfirm_cut(&changed_price, costs.clone()).is_err());
        proof.reconfirm_cut(&fresh, costs).unwrap();
        assert_eq!(proof.native_draft(ClientId::from("TBANK")).unwrap(), draft);
    }

    #[rstest::rstest]
    fn fee_correction_rejects_repeated_cuts_and_changed_non_fee_economics() {
        let (review, first, costs, _) = evidence();
        let second = BrokerOrderObservation {
            observed_at: 17_u64.into(),
            ..first.clone()
        };
        let verify =
            |a: &BrokerOrderObservation, b: &BrokerOrderObservation, fees: &MatchedCosts| {
                verify_fee_correction(
                    review.clone(),
                    a.clone(),
                    fees.clone(),
                    b.clone(),
                    fees.clone(),
                    18_u64.into(),
                )
            };
        let proof = verify(&first, &second, &costs).unwrap();
        assert!(verify(&first, &first, &costs).is_err());
        let ExecutionConflictEvidence::Observation(candidate) = &review.contradiction else {
            unreachable!()
        };
        assert!(verify(candidate, &second, &costs).is_err());
        let mut missing_date = second.clone();
        missing_date.order_date = None;
        assert!(verify(&first, &missing_date, &costs).is_err());
        let mut stale = second.clone();
        stale.observed_at = proof.verified_at();
        assert!(proof.reconfirm_cut(&stale, costs.clone()).is_err());

        let mut redistributed = costs.clone();
        redistributed.costs[0].commission.amount_nanos += 1;
        redistributed.costs[1].commission.amount_nanos -= 1;
        assert!(verify(&first, &second, &redistributed).is_err());

        let mut changed = costs;
        changed.bond_cash = Some(crate::reports::BondTradeCash {
            clean_nanos: 100_000_000_000,
            accrued_nanos: 1,
        });
        assert!(verify(&first, &second, &changed).is_err());
    }

    #[rstest::rstest]
    fn fee_correction_two_cuts_and_atomic_research_replay() {
        let (review, first, costs, book) = evidence();
        let second = BrokerOrderObservation {
            observed_at: 17_u64.into(),
            ..first.clone()
        };
        let plan = verify_fee_correction(
            review.clone(),
            first.clone(),
            costs.clone(),
            second.clone(),
            costs.clone(),
            18_u64.into(),
        )
        .unwrap();
        assert_eq!(plan.changes().len(), 2);
        let mut wrong = costs.clone();
        wrong.costs[0].commission.amount_nanos += 1;
        assert!(
            verify_fee_correction(
                review.clone(),
                first.clone(),
                costs.clone(),
                second.clone(),
                wrong,
                18_u64.into()
            )
            .is_err()
        );
        let mut missing = second.clone();
        missing.stages.pop();
        assert!(
            verify_fee_correction(
                review.clone(),
                first.clone(),
                costs.clone(),
                missing,
                costs.clone(),
                18_u64.into()
            )
            .is_err()
        );
        let mut reordered = costs.clone();
        reordered.costs.reverse();
        assert!(
            verify_fee_correction(
                review.clone(),
                first,
                costs,
                second,
                reordered,
                18_u64.into()
            )
            .is_ok()
        );

        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "research".into(),
            account: review.account.clone(),
        };
        let currency = plan.changes()[0].previous.currency;
        let mut projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 10_000_000_000_000,
            }],
        )
        .unwrap();
        let ctx = SpotReplayContext {
            scope: scope.clone(),
            position_id: "p".into(),
            source_sha256: "a".repeat(64),
            available_at: 14_u64.into(),
            first_sequence: 1,
            expected_revision: 0,
        };
        replay_spot_order(
            &mut projection,
            &book,
            &review.original_order,
            review.retained_costs.as_ref().unwrap(),
            &ctx,
        )
        .unwrap();
        let old = projection.balance(currency).unwrap();
        assert!(
            plan.apply_to_research(&mut projection, &book, &scope, "p", 3, 1)
                .is_err()
        );
        assert_eq!(projection.balance(currency), Some(old));
        assert_eq!(projection.revision(), 2);
        let receipts = plan
            .apply_to_research(&mut projection, &book, &scope, "p", 3, 2)
            .unwrap();
        assert_eq!(projection.balance(currency), Some(old - 20_000_000));
        assert_eq!(
            projection.position("p").unwrap().quantity(),
            Decimal::from(20)
        );
        assert_eq!(projection.revision(), 4);
        assert_eq!(
            plan.apply_to_research(&mut projection, &book, &scope, "p", 3, 2)
                .unwrap(),
            receipts
        );
        assert_eq!(projection.revision(), 4);
        assert_eq!(projection.committed_events().len(), 4);
    }
}

//! Explicit bridge from a retained, actual-cost spot order to the native
//! financial projection. This is an offline replay boundary, not a live engine
//! acknowledgement or authority to mutate a brokerage account.

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::OrderSide,
    financial::{
        FinancialAction, FinancialEvent, FinancialProjection, FinancialReceipt, FinancialScope,
        PositionTreatment, QuoteConvention, TermsBook,
    },
    identifiers::AccountId,
};
use rust_decimal::Decimal;

use crate::{orders::PreparedOrder, reports::MatchedCosts};

/// Explicit financial position ownership and source identity for an entire
/// terminal spot order. All fills must fit one position cycle.
#[derive(Clone, Debug)]
pub struct SpotReplayContext {
    pub scope: FinancialScope,
    pub position_id: String,
    pub source_sha256: String,
    pub available_at: UnixNanos,
    pub first_sequence: u64,
    pub expected_revision: u64,
}

/// Replay genuine, matched executions in exchange-time order. The caller
/// supplies the original sequence/revision on retry; identity is deterministic.
/// No opening position, short permission, source authentication or FX is inferred.
///
/// # Errors
/// Returns an error if it encounters scope, source, coverage, price/quantity and terms conflicts,
/// or any invalid member of the atomic financial batch.
pub fn replay_spot_order(
    projection: &mut FinancialProjection,
    book: &TermsBook,
    order: &PreparedOrder,
    costs: &MatchedCosts,
    context: &SpotReplayContext,
) -> anyhow::Result<Vec<FinancialReceipt>> {
    anyhow::ensure!(
        context.scope.environment == "research" && context.scope.account == order.account(),
        "research replay account mismatch"
    );
    anyhow::ensure!(
        !costs.costs.is_empty() && costs.costs.len() <= 4096,
        "invalid retained execution batch"
    );
    let mut rows: Vec<_> = costs.costs.iter().collect();
    rows.sort_unstable_by(|a, b| {
        (a.stage.execution_at, &a.stage.trade_id).cmp(&(b.stage.execution_at, &b.stage.trade_id))
    });
    let mut events = Vec::with_capacity(rows.len());
    for (index, cost) in rows.into_iter().enumerate() {
        let stage = &cost.stage;
        let terms = book.resolve(order.instrument(), stage.execution_at, context.available_at)?;
        anyhow::ensure!(
            matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit)
                && stage.price.currency == terms.money.currency
                && cost.commission.currency == terms.money.currency,
            "spot execution currency or quotation mismatch"
        );
        anyhow::ensure!(
            terms.money.lot_size == Decimal::from(order.native_units(1)?),
            "execution lot size conflicts with dated terms"
        );
        anyhow::ensure!(
            stage.lots > 0 && stage.execution_at >= order.prepared_at(),
            "invalid retained execution time or size"
        );
        let quantity = Decimal::from(order.native_units(stage.lots)?);
        let delta = if order.side() == OrderSide::Buy {
            quantity
        } else {
            -quantity
        };
        let price = Decimal::try_from_i128_with_scale(stage.price.amount_nanos, 9)?;
        let offset = u64::try_from(index)?;
        events.push(FinancialEvent {
            scope: context.scope.clone(),
            event_id: format!("broker-fill:{}:{}", order.request_id(), stage.trade_id),
            source_sha256: context.source_sha256.clone(),
            effective_at: stage.execution_at,
            available_at: context.available_at,
            sequence: context
                .first_sequence
                .checked_add(offset)
                .context("sequence overflow")?,
            expected_revision: context
                .expected_revision
                .checked_add(offset)
                .context("revision overflow")?,
            action: FinancialAction::Fill {
                position_id: context.position_id.clone(),
                instrument: order.instrument(),
                terms_id: terms.id.clone(),
                treatment: PositionTreatment::Spot,
                trade_id: stage.trade_id.clone(),
                delta,
                price,
                accrued_per_bond: None,
                commission: cost.commission,
            },
        });
    }
    projection.apply_batch(book, events)
}

/// Apply a complete observed spot prefix to a research ledger, using zero
/// provisional fees until terminal costs are independently matched.
/// No native live-account authority is implied. Late fills that predate
/// the projection clock require rebuilding the projection.
///
/// # Errors
/// Returns an error if it encounters changed facts, missing coverage, invalid fees or chronology.
pub fn replay_spot_prefix(
    projection: &mut FinancialProjection,
    book: &TermsBook,
    order: &PreparedOrder,
    observation: &crate::orders::BrokerOrderObservation,
    stages: &[crate::orders::BrokerFillStage],
    final_costs: Option<&MatchedCosts>,
    context: &SpotReplayContext,
) -> anyhow::Result<Vec<FinancialReceipt>> {
    use std::collections::{HashMap, HashSet};

    use nautilus_model::financial::{ExactMoney, FeeCorrection};
    anyhow::ensure!(
        context.scope.environment == "research"
            && context.scope.account == order.account()
            && projection.scope() == &context.scope
            && observation.observed_at <= context.available_at,
        "spot prefix scope or clock mismatch"
    );
    crate::reports::verify_execution_prefix(order, observation, stages)?;
    anyhow::ensure!(stages.len() <= 2048, "execution prefix exceeds budget");
    let mut fees = HashMap::new();

    if let Some(costs) = final_costs {
        // Reuse terminal report validation, including exact fee and lot totals.
        crate::reports::fill_reports(
            AccountId::new_checked(format!("TBANK_SANDBOX-{}", order.account()))?,
            order,
            observation,
            costs,
        )?;
        let by_id: HashMap<_, _> = stages.iter().map(|s| (s.trade_id.as_str(), s)).collect();

        for cost in &costs.costs {
            anyhow::ensure!(
                by_id
                    .get(cost.stage.trade_id.as_str())
                    .is_some_and(|s| *s == &cost.stage)
                    && fees
                        .insert(cost.stage.trade_id.as_str(), cost.commission)
                        .is_none(),
                "final fee trade mismatch"
            );
        }
        anyhow::ensure!(fees.len() == stages.len(), "incomplete final fee coverage");
    }
    let prefix = format!("broker-fill:{}:", order.request_id());
    let history = projection.committed_events();
    let mut prior = HashMap::new();
    let mut final_fees = HashMap::new();

    for (event, _) in history {
        if let Some(id) = event.event_id.strip_prefix(&prefix) {
            prior.insert(id.to_owned(), event);
        }

        if let FinancialAction::CorrectFee(fee) = &event.action
            && fee.instrument == order.instrument()
            && fee.supersedes.starts_with(&prefix)
        {
            final_fees.insert(fee.trade_id.clone(), fee.corrected);
        }
    }
    let ids: HashSet<_> = stages.iter().map(|s| s.trade_id.as_str()).collect();
    anyhow::ensure!(
        prior.keys().all(|id| ids.contains(id.as_str())),
        "retained trade disappeared"
    );
    let mut rows: Vec<_> = stages.iter().collect();
    rows.sort_unstable_by(|a, b| (a.execution_at, &a.trade_id).cmp(&(b.execution_at, &b.trade_id)));
    let mut batch = Vec::new();
    let mut corrections = Vec::new();
    let make = |id: String,
                effective_at: UnixNanos,
                action,
                offset: usize|
     -> anyhow::Result<FinancialEvent> {
        let offset = u64::try_from(offset)?;
        Ok(FinancialEvent {
            scope: context.scope.clone(),
            event_id: id,
            source_sha256: context.source_sha256.clone(),
            effective_at,
            available_at: context.available_at,
            sequence: context
                .first_sequence
                .checked_add(offset)
                .context("sequence overflow")?,
            expected_revision: context
                .expected_revision
                .checked_add(offset)
                .context("revision overflow")?,
            action,
        })
    };

    for stage in rows {
        let terms = book.resolve(order.instrument(), stage.execution_at, context.available_at)?;
        anyhow::ensure!(
            matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit)
                && stage.price.currency == terms.money.currency
                && terms.money.lot_size == Decimal::from(order.native_units(1)?),
            "spot prefix terms mismatch"
        );
        let quantity = Decimal::from(order.native_units(stage.lots)?);
        let delta = if order.side() == OrderSide::Buy {
            quantity
        } else {
            -quantity
        };
        let price = Decimal::try_from_i128_with_scale(stage.price.amount_nanos, 9)?;
        let zero = ExactMoney {
            currency: terms.money.currency,
            amount_nanos: 0,
        };
        let desired = fees.get(stage.trade_id.as_str()).copied();
        let id = format!("{prefix}{}", stage.trade_id);
        if let Some(event) = prior.get(&stage.trade_id) {
            let FinancialAction::Fill {
                position_id,
                instrument,
                terms_id,
                treatment,
                trade_id,
                delta: old_delta,
                price: old_price,
                commission,
                accrued_per_bond,
            } = &event.action
            else {
                anyhow::bail!("retained broker fill has wrong action");
            };
            anyhow::ensure!(
                position_id == &context.position_id
                    && *instrument == order.instrument()
                    && terms_id == &terms.id
                    && *treatment == PositionTreatment::Spot
                    && trade_id == &stage.trade_id
                    && *old_delta == delta
                    && *old_price == price
                    && accrued_per_bond.is_none()
                    && event.effective_at == stage.execution_at,
                "retained broker execution conflicts with prefix"
            );

            if let Some(fee) = desired {
                if let Some(final_fee) = final_fees.get(&stage.trade_id) {
                    anyhow::ensure!(*final_fee == fee, "final fee changed");
                } else if *commission != fee {
                    anyhow::ensure!(*commission == zero, "nonprovisional fee changed");
                    corrections.push((
                        format!("broker-final-fee:{}:{}", order.request_id(), stage.trade_id),
                        FinancialAction::CorrectFee(FeeCorrection {
                            instrument: order.instrument(),
                            trade_id: stage.trade_id.clone(),
                            supersedes: id,
                            previous: *commission,
                            corrected: fee,
                        }),
                    ));
                }
            }
        } else {
            batch.push(make(
                id,
                stage.execution_at,
                FinancialAction::Fill {
                    position_id: context.position_id.clone(),
                    instrument: order.instrument(),
                    terms_id: terms.id.clone(),
                    treatment: PositionTreatment::Spot,
                    trade_id: stage.trade_id.clone(),
                    delta,
                    price,
                    accrued_per_bond: None,
                    commission: desired.unwrap_or(zero),
                },
                batch.len(),
            )?);
        }
    }

    for (id, action) in corrections {
        batch.push(make(id, context.available_at, action, batch.len())?);
    }

    if batch.is_empty() {
        return Ok(Vec::new());
    }
    projection.apply_batch(book, batch)
}

#[cfg(test)]
mod tests {
    use nautilus_model::financial::{CashAuthority, ExactMoney};

    use super::*;
    use crate::{
        orders::{
            BrokerFillStage,
            tests::{fixture, prepared},
        },
        reports::AllocatedTradeCost,
    };
    #[rstest::rstest]
    fn partial_prefix_then_terminal_fee_is_atomic_and_idempotent() {
        use crate::orders::{BrokerOrderObservation, BrokerOrderStatus};
        let order = prepared();
        let (_, terms) = fixture();
        let currency = terms.money.currency;
        let book = TermsBook::new(vec![terms]).unwrap();
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "research".into(),
            account: order.account().into(),
        };
        let mut p = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 10_000_000_000_000,
            }],
        )
        .unwrap();
        let price = ExactMoney {
            currency,
            amount_nanos: 100_250_000_000,
        };
        let a = BrokerFillStage {
            trade_id: "a".into(),
            lots: 1,
            price,
            execution_at: 12_u64.into(),
        };
        let b = BrokerFillStage {
            trade_id: "b".into(),
            lots: 1,
            price,
            execution_at: 14_u64.into(),
        };
        let partial = BrokerOrderObservation {
            request_id: order.request_id(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: 2,
            lots_executed: 1,
            actual_commission: None,
            stages: vec![a.clone()],
            observed_at: 13_u64.into(),
            order_date: Some(11_u64.into()),
        };
        let mut context = SpotReplayContext {
            scope,
            position_id: "p".into(),
            source_sha256: "a".repeat(64),
            available_at: 13_u64.into(),
            first_sequence: 1,
            expected_revision: 0,
        };
        assert_eq!(
            replay_spot_prefix(
                &mut p,
                &book,
                &order,
                &partial,
                std::slice::from_ref(&a),
                None,
                &context
            )
            .unwrap()
            .len(),
            1
        );
        assert_eq!(p.position("p").unwrap().quantity(), Decimal::from(10));
        assert_eq!(p.balance(currency), Some(8_997_500_000_000));
        assert!(
            replay_spot_prefix(
                &mut p,
                &book,
                &order,
                &partial,
                std::slice::from_ref(&a),
                None,
                &context
            )
            .unwrap()
            .is_empty()
        );
        context.available_at = 15_u64.into();
        context.first_sequence = 2;
        context.expected_revision = 1;
        let money = |n| ExactMoney {
            currency,
            amount_nanos: n,
        };
        let terminal = BrokerOrderObservation {
            status: BrokerOrderStatus::Filled,
            lots_executed: 2,
            actual_commission: Some(money(30_000_000)),
            stages: vec![b.clone()],
            observed_at: 15_u64.into(),
            ..partial
        };
        let costs = MatchedCosts {
            bond_cash: None,
            operation_id: "operation".into(),
            costs: vec![
                AllocatedTradeCost {
                    stage: a.clone(),
                    commission: money(10_000_000),
                },
                AllocatedTradeCost {
                    stage: b.clone(),
                    commission: money(20_000_000),
                },
            ],
        };
        let stages = vec![a, b];
        let mut invalid = costs.clone();
        invalid.costs[0].commission = money(40_000_000);
        assert!(
            replay_spot_prefix(
                &mut p,
                &book,
                &order,
                &terminal,
                &stages,
                Some(&invalid),
                &context
            )
            .is_err()
        );
        assert_eq!(p.position("p").unwrap().quantity(), Decimal::from(10));
        assert_eq!(p.balance(currency), Some(8_997_500_000_000));
        assert_eq!(
            replay_spot_prefix(
                &mut p,
                &book,
                &order,
                &terminal,
                &stages,
                Some(&costs),
                &context
            )
            .unwrap()
            .len(),
            2
        );
        assert_eq!(p.position("p").unwrap().quantity(), Decimal::from(20));
        assert_eq!(p.balance(currency), Some(7_994_970_000_000));
        assert!(
            replay_spot_prefix(
                &mut p,
                &book,
                &order,
                &terminal,
                &stages,
                Some(&costs),
                &context
            )
            .unwrap()
            .is_empty()
        );
        assert_eq!(p.balance(currency), Some(7_994_970_000_000));
    }

    #[rstest::rstest]
    fn retained_costs_replay_exactly_once() {
        let order = prepared();
        let (_, terms) = fixture();
        let currency = terms.money.currency;
        let book = TermsBook::new(vec![terms]).unwrap();
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "research".into(),
            account: order.account().into(),
        };
        let mut p = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 10_000_000_000_000,
            }],
        )
        .unwrap();
        let costs = MatchedCosts {
            bond_cash: None,
            operation_id: "operation".into(),
            costs: vec![AllocatedTradeCost {
                stage: BrokerFillStage {
                    trade_id: "actual".into(),
                    lots: 2,
                    price: ExactMoney {
                        currency,
                        amount_nanos: 100_250_000_000,
                    },
                    execution_at: 12_u64.into(),
                },
                commission: ExactMoney {
                    currency,
                    amount_nanos: 7,
                },
            }],
        };
        let context = SpotReplayContext {
            scope,
            position_id: "p".into(),
            source_sha256: "a".repeat(64),
            available_at: 13_u64.into(),
            first_sequence: 1,
            expected_revision: 0,
        };
        let receipts = replay_spot_order(&mut p, &book, &order, &costs, &context).unwrap();
        assert_eq!(p.balance(currency), Some(7_994_999_999_993));
        assert_eq!(p.position("p").unwrap().quantity(), Decimal::from(20));
        assert_eq!(
            replay_spot_order(&mut p, &book, &order, &costs, &context).unwrap(),
            receipts
        );
    }
}

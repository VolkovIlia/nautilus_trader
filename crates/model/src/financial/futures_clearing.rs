// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Explicit account-wide futures clearing boundaries for a calculated projection.
//! This is not a native `MarginAccount` mutation or a live execution path.

use std::collections::{BTreeMap, HashSet};

use anyhow::Context;
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;

use super::{
    CashAuthority, ExactMoney, FinancialAction, FinancialEvent, FinancialProjection,
    FinancialReceipt, FinancialScope, FuturesOrderReservations, PositionTreatment, QuantityUnit,
    QuoteConvention, TermsBook, VariationFormula,
};
use crate::{identifiers::InstrumentId, types::Currency};

/// Explicit clearing publication. Its source must be authenticated by the
/// replay owner; this type never infers a session from a calendar or a quote.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FuturesClearingMark {
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub source_sha256: String,
    pub available_at: UnixNanos,
    pub price: Decimal,
    pub formula: VariationFormula,
    /// Additional evidence for daily MOEX perpetual clearing only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perpetual: Option<PerpetualSettlement>,
}

/// Final, sourced daily RUB adjustments per native contract, in kopecks.
/// A positive funding amount debits a long held at this boundary. A positive
/// dividend credits a long carried from the previous daily fixing, even if closed.
/// Supply explicit zeroes for days without payments. The source must cover
/// contract identity, lot conversion and the applicable rounding convention.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PerpetualSettlement {
    pub instrument: InstrumentId,
    pub at: UnixNanos,
    pub available_at: UnixNanos,
    pub source_sha256: String,
    pub funding_kopecks: i64,
    pub dividend_kopecks: i64,
    /// Revalue the contract without replacing the daily dividend entitlement.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub variation_only: bool,
}

impl PerpetualSettlement {
    /// Signed RUB debit in billionths for the native contracts held at fixing.
    ///
    /// # Errors
    /// Returns an error if evidence is invalid, contracts are fractional or the debit overflows.
    pub fn funding_debit_nanos(&self, quantity: Decimal) -> anyhow::Result<i128> {
        self.validate()?;
        anyhow::ensure!(quantity.fract().is_zero(), "fractional perpetual contract");
        super::arithmetic::scaled(&[quantity, Decimal::from(self.funding_kopecks)], &[], 7)
    }

    pub(super) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.instrument.venue.as_str() == "MOEX"
                && !self.available_at.is_zero()
                && self.available_at <= self.at
                && valid_digest(&self.source_sha256)
                && (!self.variation_only
                    || (self.funding_kopecks == 0 && self.dividend_kopecks == 0)),
            "invalid perpetual settlement evidence"
        );
        Ok(())
    }
}

/// All open futures in the scoped account must be covered at this boundary.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FuturesClearingSession {
    pub id: String,
    pub at: UnixNanos,
    pub marks: Vec<FuturesClearingMark>,
}

/// Gross directional collateral, without offsets, credit or inferred leverage.
/// A deficit is reported, not silently funded or liquidated.
#[derive(Clone, Debug, PartialEq)]
pub struct FuturesClearingResult {
    pub session_id: String,
    pub at: UnixNanos,
    pub receipts: Vec<FinancialReceipt>,
    pub variation: ExactMoney,
    pub cash_after: ExactMoney,
    pub initial_margin: ExactMoney,
    pub maintenance_margin: ExactMoney,
    pub initial_deficit: ExactMoney,
    pub maintenance_deficit: ExactMoney,
}

/// Cursor commitment for an authenticated simulation checkpoint.
/// Empty clearing sessions advance the cursor without journal events.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClearingCheckpoint {
    version: u32,
    schedule_digest: String,
    financial_digest: String,
    at: UnixNanos,
    applied: usize,
}

/// Single-owner schedule cursor. Advance is atomic with the financial projection.
/// Restore by replaying the same schedule and event history, not by guessing a
/// cursor from a broker balance. Only isolated, calculated futures books are
/// supported by this initial integration.
#[derive(Clone, Debug)]
pub struct FuturesClearingSchedule {
    scope: FinancialScope,
    currency: Currency,
    sessions: Vec<FuturesClearingSession>,
    next: usize,
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

impl FuturesClearingSession {
    /// Validate one session independently of the enclosing backtest schedule.
    ///
    /// # Errors
    /// Returns an error if marks are missing, ambiguous or unavailable at the boundary.
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.id.is_empty()
                && self.id.len() <= 256
                && self.id.trim() == self.id
                && !self.id.chars().any(char::is_control),
            "duplicate or invalid clearing identity"
        );
        anyhow::ensure!(!self.at.is_zero(), "duplicate or invalid clearing clock");
        anyhow::ensure!(
            !self.marks.is_empty() && self.marks.len() <= 4096,
            "invalid clearing mark inventory"
        );
        let mut instruments = HashSet::new();

        for mark in &self.marks {
            if let Some(row) = &mark.perpetual {
                row.validate()?;
                anyhow::ensure!(
                    row.at == self.at && row.instrument == mark.instrument,
                    "perpetual settlement does not match clearing mark"
                );
            }
            anyhow::ensure!(
                instruments.insert(mark.instrument)
                    && !mark.terms_id.is_empty()
                    && valid_digest(&mark.source_sha256)
                    && !mark.available_at.is_zero()
                    && mark.available_at <= self.at,
                "invalid or duplicate clearing mark"
            );
        }
        Ok(())
    }
}

impl FuturesClearingSchedule {
    /// Build a deterministic, bounded schedule of explicit clearing sessions.
    /// # Errors
    /// Returns an error if it encounters duplicate times, identities, marks and invalid
    /// publication clocks.
    pub fn new(
        scope: FinancialScope,
        currency: Currency,
        mut sessions: Vec<FuturesClearingSession>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            scope.environment == "backtest" && currency.code.as_str() == "RUB",
            "clearing requires an isolated RUB backtest scope"
        );
        anyhow::ensure!(
            sessions.len() <= 10_000,
            "invalid futures clearing schedule size"
        );
        sessions.sort_unstable_by_key(|s| s.at);
        let mut ids = HashSet::new();
        let mut perpetuals = BTreeMap::new();
        let mut prior = None;

        for session in &sessions {
            session.validate()?;
            anyhow::ensure!(
                ids.insert(session.id.as_str()),
                "duplicate or invalid clearing identity"
            );
            anyhow::ensure!(
                prior.is_none_or(|at| at < session.at),
                "duplicate or invalid clearing clock"
            );

            for mark in &session.marks {
                let perpetual = mark.perpetual.is_some();
                anyhow::ensure!(
                    *perpetuals.entry(mark.instrument).or_insert(perpetual) == perpetual,
                    "inconsistent perpetual settlement coverage"
                );
            }
            prior = Some(session.at);
        }
        Ok(Self {
            scope,
            currency,
            sessions,
            next: 0,
        })
    }

    #[must_use]
    pub fn next_deadline(&self) -> Option<UnixNanos> {
        self.sessions.get(self.next).map(|s| s.at)
    }

    #[must_use]
    pub const fn applied_count(&self) -> usize {
        self.next
    }

    fn schedule_digest(&self) -> anyhow::Result<String> {
        let bytes = serde_json::to_vec(&(&self.scope, self.currency, &self.sessions))?;
        Ok(blake3::hash(&bytes).to_hex().to_string())
    }

    /// Capture the cursor after all clearing sessions due at the observation
    /// boundary have been processed. The checkpoint must be authenticated
    /// by the simulation owner together with the other recovery components.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent clocks, scope, authority or serialization
    /// failures.
    pub fn checkpoint(
        &self,
        projection: &FinancialProjection,
        book: &TermsBook,
        at: UnixNanos,
    ) -> anyhow::Result<ClearingCheckpoint> {
        anyhow::ensure!(
            !at.is_zero()
                && projection.scope() == &self.scope
                && projection.cash_authority() == CashAuthority::Calculated
                && projection.last_effective().is_none_or(|last| last <= at)
                && self.next == self.sessions.partition_point(|session| session.at <= at),
            "clearing checkpoint requires a completed observation boundary"
        );
        let financial = super::capture_financial_archive(projection, book)?;
        Ok(ClearingCheckpoint {
            version: 1,
            schedule_digest: self.schedule_digest()?,
            financial_digest: financial.blake3,
            at,
            applied: self.next,
        })
    }

    /// Restore the cursor of the same configured schedule against the exact
    /// reconstructed financial journal. No variation margin is posted again.
    /// Empty sessions are retained through the authenticated cursor, rather
    /// than inferred from the presence of financial events.
    ///
    /// # Errors
    /// Returns an error if it encounters changed schedules, financial histories, clocks or
    /// invalid cursors.
    pub fn restore_checkpoint(
        &mut self,
        checkpoint: &ClearingCheckpoint,
        projection: &FinancialProjection,
        book: &TermsBook,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            checkpoint.version == 1
                && checkpoint.at == at
                && !at.is_zero()
                && projection.scope() == &self.scope
                && projection.cash_authority() == CashAuthority::Calculated
                && projection.last_effective().is_none_or(|last| last <= at)
                && checkpoint.schedule_digest == self.schedule_digest()?
                && checkpoint.applied == self.sessions.partition_point(|session| session.at <= at)
                && self.next <= checkpoint.applied,
            "clearing checkpoint schedule, cursor or clock mismatch"
        );
        let financial = super::capture_financial_archive(projection, book)?;
        anyhow::ensure!(
            checkpoint.financial_digest == financial.blake3,
            "clearing checkpoint financial history mismatch"
        );
        self.next = checkpoint.applied;
        Ok(())
    }

    /// Apply every open position's clearing at the exact declared boundary.
    /// Missing marks, terms, directional margin or arithmetic reject the entire
    /// session. Neither the cursor nor the projection changes on rejection.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid scope, clock, mixed books, duplicate clearing,
    /// and financial or evidence inconsistencies.
    pub fn advance(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        at: UnixNanos,
    ) -> anyhow::Result<FuturesClearingResult> {
        let reservations = FuturesOrderReservations::new(self.scope.clone(), self.currency)?;
        self.advance_with_reservations(projection, &reservations, book, at)
    }

    /// Apply clearing with the actual outstanding order book. Initial deficit
    /// includes cancellable order reserves; maintenance deficit excludes them
    /// but includes cash-backed premium obligations and short option margin.
    /// The order book is read-only and remains available for cancellation.
    ///
    /// # Errors
    /// Returns an error if the operation encounters invalid clearing evidence, reservation
    /// conflicts, or an invalid clearing clock.
    pub fn advance_with_reservations(
        &mut self,
        projection: &mut FinancialProjection,
        reservations: &FuturesOrderReservations,
        book: &TermsBook,
        at: UnixNanos,
    ) -> anyhow::Result<FuturesClearingResult> {
        let session = self
            .sessions
            .get(self.next)
            .context("no pending futures clearing")?;
        anyhow::ensure!(
            at == session.at
                && projection.scope() == &self.scope
                && projection.cash_authority() == CashAuthority::Calculated,
            "clearing clock, scope or authority mismatch"
        );
        anyhow::ensure!(
            projection.last_effective().is_none_or(|last| last <= at),
            "missed futures clearing deadline"
        );
        // The reservation owner selects isolated or explicitly mixed scope.
        reservations.check(projection, at)?;
        anyhow::ensure!(
            !projection
                .committed_events()
                .iter()
                .any(|(event, _)| event.effective_at == at
                    && matches!(
                        &event.action,
                        FinancialAction::Clearing { .. }
                            | FinancialAction::PerpetualClearing { .. }
                    )),
            "clearing already posted at this timestamp"
        );

        let marks: BTreeMap<_, _> = session.marks.iter().map(|m| (m.instrument, m)).collect();
        for mark in &session.marks {
            let terms = book.resolve(mark.instrument, at, mark.available_at)?;
            anyhow::ensure!(
                terms.id == mark.terms_id
                    && terms.source_sha256 == mark.source_sha256
                    && terms.money.currency == self.currency
                    && matches!(terms.money.quotation, QuoteConvention::Points { .. }),
                "clearing publication differs from dated futures terms"
            );
            terms
                .money
                .consideration(mark.price, Decimal::ONE, QuantityUnit::Native)?;
            // The terms active at the actual settlement boundary must agree.
            anyhow::ensure!(
                book.resolve(mark.instrument, at, at)?.id == terms.id,
                "superseded clearing publication"
            );
        }

        let mut positions: Vec<_> = projection
            .positions()
            .filter(|(_, p)| {
                (!p.quantity().is_zero() || p.has_pending_carry())
                    && matches!(
                        p.treatment(),
                        PositionTreatment::Futures(_) | PositionTreatment::MarginedOption(_)
                    )
            })
            .collect();
        positions.sort_unstable_by(|a, b| a.0.cmp(b.0));
        anyhow::ensure!(positions.len() <= 4096, "clearing position budget exceeded");
        let zero = ExactMoney {
            currency: self.currency,
            amount_nanos: 0,
        };
        let mut variation = zero;
        let mut sequence = projection.last_sequence().unwrap_or(0);
        let mut revision = projection.revision();
        let mut events = Vec::with_capacity(positions.len());
        for (id, position) in positions {
            let mark = marks
                .get(&position.instrument())
                .context("missing open futures clearing mark")?;
            anyhow::ensure!(
                matches!(position.treatment(), PositionTreatment::Futures(formula)
                | PositionTreatment::MarginedOption(formula) if formula == mark.formula),
                "clearing variation formula differs from retained position"
            );
            let terms = book.resolve(mark.instrument, at, mark.available_at)?;
            let settlement = mark.perpetual.as_ref();
            let (_, effects, _) =
                position.prepare_settlement(terms.money, at, mark.price, settlement)?;
            variation = variation.checked_add(effects.consideration)?;
            sequence = sequence
                .checked_add(1)
                .context("clearing sequence overflow")?;
            let identity = serde_json::to_vec(&(&self.scope, &session.id, at, id))?;
            events.push(FinancialEvent {
                scope: self.scope.clone(),
                event_id: format!("futures-clearing:{}", blake3::hash(&identity).to_hex()),
                source_sha256: mark.source_sha256.clone(),
                effective_at: at,
                available_at: at,
                sequence,
                expected_revision: revision,
                action: if let Some(row) = settlement {
                    FinancialAction::PerpetualClearing {
                        position_id: id.to_owned(),
                        terms_id: mark.terms_id.clone(),
                        price: mark.price,
                        settlement: Box::new(row.clone()),
                    }
                } else {
                    FinancialAction::Clearing {
                        position_id: id.to_owned(),
                        instrument: mark.instrument,
                        terms_id: mark.terms_id.clone(),
                        price: mark.price,
                    }
                },
            });
            revision = revision
                .checked_add(1)
                .context("clearing revision overflow")?;
        }
        let before = projection
            .balance(self.currency)
            .context("missing clearing wallet")?;
        let expected = before
            .checked_add(variation.amount_nanos)
            .context("clearing cash overflow")?;
        let mut staged = projection.clone();
        let receipts = if events.is_empty() {
            Vec::new()
        } else {
            staged.apply_batch(book, events)?
        };
        anyhow::ensure!(
            staged.revision() == revision && staged.balance(self.currency) == Some(expected),
            "clearing journal or cash reconciliation failed"
        );
        let deficit = |margin: ExactMoney| -> anyhow::Result<ExactMoney> {
            Ok(ExactMoney {
                currency: self.currency,
                amount_nanos: margin
                    .amount_nanos
                    .checked_sub(expected)
                    .context("clearing collateral deficit overflow")?
                    .max(0),
            })
        };
        let collateral = reservations.collateral(&staged, book, at)?;
        let maintenance_required = collateral.maintenance_required()?;
        let result = FuturesClearingResult {
            session_id: session.id.clone(),
            at,
            receipts,
            variation,
            cash_after: collateral.cash,
            initial_margin: collateral.position_initial,
            maintenance_margin: collateral.position_maintenance,
            initial_deficit: deficit(collateral.required)?,
            maintenance_deficit: deficit(maintenance_required)?,
        };
        let next = self
            .next
            .checked_add(1)
            .context("clearing cursor overflow")?;
        *projection = staged;
        self.next = next;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::financial::{DatedTerms, MarginRates, MoneyTerms};

    fn money(amount: i128) -> ExactMoney {
        ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos: amount * 1_000_000_000,
        }
    }

    fn fixture() -> (FinancialScope, InstrumentId, TermsBook) {
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let instrument = "FUT.MOEX".parse().unwrap();
        let book = TermsBook::new(vec![DatedTerms {
            id: "future".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: money(0).currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::TEN,
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        }])
        .unwrap();
        (scope, instrument, book)
    }

    fn fill(
        scope: &FinancialScope,
        instrument: InstrumentId,
        sequence: u64,
        at: u64,
        id: &str,
        delta: i64,
        price: i64,
    ) -> FinancialEvent {
        FinancialEvent {
            scope: scope.clone(),
            event_id: format!("fill-{sequence}"),
            source_sha256: "b".repeat(64),
            effective_at: at.into(),
            available_at: at.into(),
            sequence,
            expected_revision: sequence - 1,
            action: FinancialAction::Fill {
                position_id: id.into(),
                instrument,
                terms_id: "future".into(),
                treatment: PositionTreatment::Futures(
                    VariationFormula::PriceDifferenceCurrentPointValue,
                ),
                trade_id: format!("trade-{sequence}"),
                delta: Decimal::from(delta),
                price: Decimal::from(price),
                accrued_per_bond: None,
                commission: money(0),
            },
        }
    }

    fn session(instrument: InstrumentId, at: u64, price: i64) -> FuturesClearingSession {
        FuturesClearingSession {
            id: format!("session-{at}"),
            at: at.into(),
            marks: vec![FuturesClearingMark {
                perpetual: None,
                instrument,
                terms_id: "future".into(),
                source_sha256: "a".repeat(64),
                available_at: at.into(),
                price: Decimal::from(price),
                formula: VariationFormula::PriceDifferenceCurrentPointValue,
            }],
        }
    }

    fn daily(
        instrument: InstrumentId,
        at: u64,
        funding: i64,
        dividend: i64,
    ) -> FuturesClearingSession {
        let mut day = session(instrument, at, 100);
        day.marks[0].perpetual = Some(PerpetualSettlement {
            instrument,
            at: at.into(),
            available_at: at.into(),
            source_sha256: "c".repeat(64),
            funding_kopecks: funding,
            dividend_kopecks: dividend,
            variation_only: false,
        });
        day
    }

    #[rstest::rstest]
    fn intraday_variation_preserves_daily_entitlement_after_exit() {
        let (scope, instrument, book) = fixture();
        let currency = money(0).currency;
        let mut interim = daily(instrument, 5, 0, 0);
        let row = interim.marks[0].perpetual.as_mut().unwrap();
        row.variation_only = true;
        row.funding_kopecks = 1;
        assert!(row.validate().is_err());
        row.funding_kopecks = 0;
        row.dividend_kopecks = -1;
        assert!(row.validate().is_err());
        row.dividend_kopecks = 0;
        let mut schedule = FuturesClearingSchedule::new(
            scope.clone(),
            currency,
            vec![
                daily(instrument, 3, 0, 0),
                interim,
                daily(instrument, 6, 100, 320),
            ],
        )
        .unwrap();
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(1000)])
                .unwrap();
        projection
            .apply(&book, fill(&scope, instrument, 1, 2, "long", 2, 100))
            .unwrap();
        schedule
            .advance(&mut projection, &book, 3_u64.into())
            .unwrap();
        projection
            .apply(&book, fill(&scope, instrument, 3, 4, "long", -2, 100))
            .unwrap();
        let mark = schedule
            .advance(&mut projection, &book, 5_u64.into())
            .unwrap();
        assert_eq!(mark.cash_after, money(1000));
        let final_mark = schedule
            .advance(&mut projection, &book, 6_u64.into())
            .unwrap();
        assert_eq!(final_mark.cash_after.amount_nanos, 1_006_400_000_000);
    }

    #[rstest::rstest]
    fn perpetual_dividend_survives_close_and_restore_without_reposting() {
        let (scope, instrument, book) = fixture();
        let currency = money(0).currency;
        let sessions = vec![
            daily(instrument, 3, 150, 500),
            daily(instrument, 5, -200, 320),
            daily(instrument, 7, 100, 400),
        ];
        let build = |days| FuturesClearingSchedule::new(scope.clone(), currency, days).unwrap();
        let mut schedule = build(sessions.clone());
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(1000)])
                .unwrap();
        projection
            .apply(&book, fill(&scope, instrument, 1, 2, "long", 2, 100))
            .unwrap();
        let first = schedule
            .advance(&mut projection, &book, 3_u64.into())
            .unwrap();
        assert_eq!(first.variation, money(-3));
        projection
            .apply(&book, fill(&scope, instrument, 3, 4, "long", -2, 100))
            .unwrap();
        projection
            .apply(&book, fill(&scope, instrument, 4, 4, "short", -1, 100))
            .unwrap();
        let archive = crate::financial::capture_financial_archive(&projection, &book).unwrap();
        let (mut restored, terms) = crate::financial::restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope,
            CashAuthority::Calculated,
            archive.revision,
        )
        .unwrap();
        let checkpoint = schedule
            .checkpoint(&projection, &book, 4_u64.into())
            .unwrap();
        let mut recovery = build(sessions.clone());
        recovery
            .restore_checkpoint(&checkpoint, &restored, &terms, 4_u64.into())
            .unwrap();
        let mut changed = sessions;
        changed[1].marks[0]
            .perpetual
            .as_mut()
            .unwrap()
            .dividend_kopecks += 1;
        assert!(
            build(changed)
                .restore_checkpoint(&checkpoint, &restored, &terms, 4_u64.into())
                .is_err()
        );
        let expected = schedule
            .advance(&mut projection, &book, 5_u64.into())
            .unwrap();
        let second = recovery
            .advance(&mut restored, &terms, 5_u64.into())
            .unwrap();
        assert_eq!(second, expected);
        assert_eq!(second.variation.amount_nanos, 4_400_000_000);
        assert_eq!(restored.clearing_postings(), projection.clearing_postings());
        let postings = restored.clearing_postings();
        assert_eq!(postings.len(), 3);
        assert_eq!(postings[0].amounts.funding_debit, money(3));
        assert_eq!(postings[1].quantity, Decimal::ZERO);
        assert_eq!(
            postings[1].amounts.dividend_credit.amount_nanos,
            6_400_000_000
        );
        assert_eq!(postings[2].amounts.funding_debit, money(2));
        assert_eq!(postings[2].net, money(-2));
        assert_eq!(
            restored.position("long").unwrap().realized(currency),
            3_400_000_000
        );
        assert_eq!(
            restored.position("short").unwrap().realized(currency),
            -2_000_000_000
        );
        assert!(
            recovery
                .advance(&mut restored, &terms, 5_u64.into())
                .is_err()
        );
        let third = recovery
            .advance(&mut restored, &terms, 7_u64.into())
            .unwrap();
        assert_eq!(third.receipts.len(), 1);
        assert_eq!(third.variation, money(-3));
        assert_eq!(third.cash_after.amount_nanos, 998_400_000_000);
        assert_eq!(
            restored
                .posted_variation_margin(currency, 7_u64.into())
                .unwrap()
                .amount_nanos(Some(instrument)),
            Some(-1_600_000_000)
        );
    }

    #[rstest::rstest]
    fn perpetual_marks_require_consistent_evidence_and_full_coverage() {
        let (scope, instrument, _) = fixture();
        let build = |days| FuturesClearingSchedule::new(scope.clone(), money(0).currency, days);
        let day = daily(instrument, 3, 0, 0);
        assert!(build(vec![day.clone(), session(instrument, 4, 100)]).is_err());
        let mut invalid = day.clone();
        invalid.marks[0].perpetual.as_mut().unwrap().available_at = 4_u64.into();
        assert!(build(vec![invalid]).is_err());
        let mut invalid = day.clone();
        invalid.marks[0]
            .perpetual
            .as_mut()
            .unwrap()
            .source_sha256
            .clear();
        assert!(build(vec![invalid]).is_err());
        let mut invalid = day.clone();
        invalid.marks[0].perpetual.as_mut().unwrap().instrument = "OTHER.MOEX".parse().unwrap();
        assert!(build(vec![invalid]).is_err());
        let mut invalid = day;
        invalid.marks[0].perpetual.as_mut().unwrap().at = 4_u64.into();
        assert!(build(vec![invalid]).is_err());
        assert!(build(vec![daily("FUT.OTHER".parse().unwrap(), 3, 0, 0)]).is_err());
    }

    #[rstest::rstest]
    fn clearing_checkpoint_preserves_empty_sessions_and_prevents_reposting() {
        let (scope, instrument, book) = fixture();
        let currency = money(0).currency;
        let sessions = vec![
            session(instrument, 2, 100),
            session(instrument, 4, 110),
            session(instrument, 6, 120),
        ];
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(1000)])
                .unwrap();
        let mut schedule =
            FuturesClearingSchedule::new(scope.clone(), currency, sessions.clone()).unwrap();
        assert!(
            schedule
                .checkpoint(&projection, &book, 2_u64.into())
                .is_err()
        );
        assert!(
            schedule
                .advance(&mut projection, &book, 2_u64.into())
                .unwrap()
                .receipts
                .is_empty()
        );
        assert_eq!(projection.revision(), 0);
        projection
            .apply(&book, fill(&scope, instrument, 1, 3, "long", 1, 100))
            .unwrap();
        schedule
            .advance(&mut projection, &book, 4_u64.into())
            .unwrap();
        let checkpoint = schedule
            .checkpoint(&projection, &book, 4_u64.into())
            .unwrap();
        let mut restored =
            FuturesClearingSchedule::new(scope.clone(), currency, sessions.clone()).unwrap();
        restored
            .restore_checkpoint(&checkpoint, &projection, &book, 4_u64.into())
            .unwrap();
        assert_eq!(restored.applied_count(), 2);
        assert_eq!(restored.next_deadline(), Some(6_u64.into()));
        assert!(
            restored
                .advance(&mut projection, &book, 4_u64.into())
                .is_err()
        );
        let mut altered = FuturesClearingSchedule::new(
            scope,
            currency,
            vec![
                session(instrument, 2, 101),
                sessions[1].clone(),
                sessions[2].clone(),
            ],
        )
        .unwrap();
        assert!(
            altered
                .restore_checkpoint(&checkpoint, &projection, &book, 4_u64.into())
                .is_err()
        );
        assert_eq!(altered.applied_count(), 0);
        let before = projection.revision();
        assert_eq!(
            restored
                .advance(&mut projection, &book, 6_u64.into())
                .unwrap()
                .variation,
            money(100)
        );
        assert_eq!(projection.revision(), before + 1);
        assert_eq!(projection.balance(currency), Some(money(1200).amount_nanos));
    }

    #[rstest::rstest]
    fn everdeep_futures_clearing_rebases_without_double_counting_cash() {
        let (scope, instrument, book) = fixture();
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(1000)])
                .unwrap();
        projection
            .apply(&book, fill(&scope, instrument, 1, 2, "long", 1, 100))
            .unwrap();
        let mut schedule = FuturesClearingSchedule::new(
            scope.clone(),
            money(0).currency,
            vec![session(instrument, 3, 110)],
        )
        .unwrap();
        assert_eq!(
            projection.balance(money(0).currency),
            Some(money(1000).amount_nanos)
        );
        let result = schedule
            .advance(&mut projection, &book, 3_u64.into())
            .unwrap();
        assert_eq!(result.variation, money(100));
        assert_eq!(result.cash_after, money(1100));
        assert_eq!(result.initial_margin, money(150));
        assert_eq!(result.maintenance_margin, money(100));
        assert_eq!(result.maintenance_deficit, money(0));
        assert_eq!(schedule.next_deadline(), None);
        assert!(
            schedule
                .advance(&mut projection, &book, 3_u64.into())
                .is_err()
        );
        let mut duplicate = FuturesClearingSchedule::new(
            scope.clone(),
            money(0).currency,
            vec![session(instrument, 3, 110)],
        )
        .unwrap();
        assert!(
            duplicate
                .advance(&mut projection, &book, 3_u64.into())
                .is_err()
        );
        projection
            .apply(&book, fill(&scope, instrument, 3, 4, "long", -1, 120))
            .unwrap();
        assert_eq!(
            projection.balance(money(0).currency),
            Some(money(1200).amount_nanos)
        );
        assert_eq!(
            projection.position("long").unwrap().quantity(),
            Decimal::ZERO
        );
    }

    #[rstest::rstest]
    fn clearing_posts_loss_through_premium_reserve_and_reports_live_order_collateral() {
        use crate::financial::{DeferredOptionFill, FuturesOrderIntent, PremiumFunding, Side};

        let (scope, instrument, original_book) = fixture();
        let option: InstrumentId = "OPT.MOEX".parse().unwrap();
        let future_terms = original_book.get("future").unwrap().clone();
        let mut option_terms = future_terms.clone();
        option_terms.id = "option".into();
        option_terms.instrument = option;
        option_terms.money.quotation = QuoteConvention::CurrencyPerUnit;
        let book = TermsBook::new(vec![future_terms, option_terms]).unwrap();
        let currency = money(0).currency;
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(400)])
                .unwrap();
        projection
            .apply(&book, fill(&scope, instrument, 1, 2, "short", -1, 100))
            .unwrap();
        let premium = FinancialEvent {
            event_id: "premium-fill".into(),
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::DeferredOptionFill(DeferredOptionFill {
                claim_id: "premium".into(),
                position_id: "option".into(),
                instrument: option,
                terms_id: "option".into(),
                trade_id: "option-trade".into(),
                delta: Decimal::ONE,
                price: Decimal::from(50),
                commission: money(0),
                payment_at: 10_u64.into(),
                funding: PremiumFunding::FullCash,
            }),
            ..fill(&scope, instrument, 2, 2, "unused", 1, 100)
        };
        projection.apply(&book, premium).unwrap();
        let mut orders = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        orders
            .reserve(
                &projection,
                &book,
                FuturesOrderIntent {
                    id: "resting".into(),
                    position_id: "resting-long".into(),
                    instrument,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    formula: VariationFormula::PriceDifferenceCurrentPointValue,
                    side: Side::Buy,
                    quantity: Decimal::ONE,
                    limit: Decimal::from(100),
                    fee_bound: money(5),
                    at: 2_u64.into(),
                    expires_at: 5_u64.into(),
                },
                2_u64.into(),
            )
            .unwrap();
        let mut schedule =
            FuturesClearingSchedule::new(scope, currency, vec![session(instrument, 3, 137)])
                .unwrap();
        let result = schedule
            .advance_with_reservations(&mut projection, &orders, &book, 3_u64.into())
            .unwrap();
        assert_eq!(result.variation, money(-370));
        assert_eq!(result.cash_after, money(30));
        assert_eq!(result.initial_margin, money(180));
        assert_eq!(result.maintenance_margin, money(120));
        assert_eq!(result.initial_deficit, money(355));
        assert_eq!(result.maintenance_deficit, money(140));
        assert_eq!(
            projection.reserved_premium_cash(currency).unwrap(),
            money(50).amount_nanos
        );
        assert!(orders.order("resting").is_some());
        assert_eq!(projection.revision(), 3);
        assert_eq!(schedule.applied_count(), 1);
        assert!(
            schedule
                .advance_with_reservations(&mut projection, &orders, &book, 3_u64.into())
                .is_err()
        );
    }

    #[rstest::rstest]
    fn impaired_premium_reserves_allow_recovery_and_sourced_payment_but_not_new_risk() {
        use crate::financial::{CashReason, DeferredOptionFill, PremiumFunding};

        let (scope, instrument, original_book) = fixture();
        let option: InstrumentId = "OPT.MOEX".parse().unwrap();
        let future_terms = original_book.get("future").unwrap().clone();
        let mut option_terms = future_terms.clone();
        option_terms.id = "option".into();
        option_terms.instrument = option;
        option_terms.money.quotation = QuoteConvention::CurrencyPerUnit;
        let book = TermsBook::new(vec![future_terms, option_terms]).unwrap();
        let currency = money(0).currency;
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(400)])
                .unwrap();
        projection
            .apply(&book, fill(&scope, instrument, 1, 2, "short", -1, 100))
            .unwrap();

        for (sequence, claim, amount, payment) in [(2, "first", 30, 10), (3, "second", 20, 11)] {
            let event = FinancialEvent {
                action: FinancialAction::DeferredOptionFill(DeferredOptionFill {
                    claim_id: claim.into(),
                    position_id: claim.into(),
                    instrument: option,
                    terms_id: "option".into(),
                    trade_id: format!("option-{claim}"),
                    delta: Decimal::ONE,
                    price: Decimal::from(amount),
                    commission: money(0),
                    payment_at: UnixNanos::from(payment as u64),
                    funding: PremiumFunding::FullCash,
                }),
                ..fill(&scope, instrument, sequence, 2, "unused", 1, 100)
            };
            projection.apply(&book, event).unwrap();
        }
        let mut schedule = FuturesClearingSchedule::new(
            scope.clone(),
            currency,
            vec![session(instrument, 3, 137)],
        )
        .unwrap();
        schedule
            .advance(&mut projection, &book, 3_u64.into())
            .unwrap();
        assert_eq!(projection.balance(currency), Some(money(30).amount_nanos));
        assert_eq!(
            projection.reserved_premium_cash(currency).unwrap(),
            money(50).amount_nanos
        );

        let credit = FinancialEvent {
            action: FinancialAction::ExternalCash {
                money: money(5),
                reason: CashReason::Transfer,
            },
            ..fill(&scope, instrument, 5, 4, "unused", 1, 137)
        };
        projection.apply(&book, credit).unwrap();
        assert_eq!(projection.balance(currency), Some(money(35).amount_nanos));
        let withdrawal = FinancialEvent {
            action: FinancialAction::ExternalCash {
                money: money(-1),
                reason: CashReason::Transfer,
            },
            ..fill(&scope, instrument, 6, 4, "unused", 1, 137)
        };
        assert!(projection.apply(&book, withdrawal).is_err());
        assert!(
            projection
                .apply(&book, fill(&scope, instrument, 6, 4, "new", 1, 137))
                .is_err()
        );
        assert_eq!(projection.revision(), 5);
        let mut orders = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        orders
            .execute_cash_liquidation(
                &mut projection,
                &book,
                fill(&scope, instrument, 6, 5, "short", 1, 138),
                5_u64.into(),
            )
            .unwrap();
        assert_eq!(projection.balance(currency), Some(money(25).amount_nanos));
        assert!(projection.position("short").unwrap().quantity().is_zero());

        let payment = FinancialEvent {
            action: FinancialAction::PayPremium {
                claim_id: "first".into(),
                instrument: option,
            },
            ..fill(&scope, instrument, 7, 10, "unused", 1, 138)
        };
        let receipt = projection.apply(&book, payment.clone()).unwrap();
        assert_eq!(projection.balance(currency), Some(money(-5).amount_nanos));
        assert_eq!(
            projection.reserved_premium_cash(currency).unwrap(),
            money(20).amount_nanos
        );
        assert_eq!(projection.apply(&book, payment).unwrap(), receipt);
        assert_eq!(projection.revision(), 7);
        let payment = FinancialEvent {
            action: FinancialAction::PayPremium {
                claim_id: "second".into(),
                instrument: option,
            },
            ..fill(&scope, instrument, 8, 11, "unused", 1, 138)
        };
        projection.apply(&book, payment).unwrap();
        assert_eq!(projection.balance(currency), Some(money(-25).amount_nanos));
        assert_eq!(projection.reserved_premium_cash(currency).unwrap(), 0);
    }

    #[rstest::rstest]
    fn mixed_cash_owner_prevents_cross_instrument_double_spending() {
        use crate::financial::{FuturesOrderIntent, PublishedBondQuote, Side};
        let (scope, instrument, original_book) = fixture();
        let future_terms = original_book.get("future").unwrap().clone();
        let bond: InstrumentId = "BOND.MOEX".parse().unwrap();
        let stock: InstrumentId = "STOCK.MOEX".parse().unwrap();
        let mut bond_terms = future_terms.clone();
        bond_terms.id = "bond".into();
        bond_terms.instrument = bond;
        bond_terms.money.quotation = QuoteConvention::CleanPercent {
            nominal: Decimal::from(100),
            nominal_currency: money(0).currency,
            nominal_fx: None,
        };
        bond_terms.money.margin = MarginRates::default();
        let mut stock_terms = future_terms.clone();
        stock_terms.id = "stock".into();
        stock_terms.instrument = stock;
        stock_terms.money.quotation = QuoteConvention::CurrencyPerUnit;
        stock_terms.money.margin = MarginRates::default();
        let book = TermsBook::new(vec![future_terms, bond_terms, stock_terms]).unwrap();
        let currency = money(0).currency;
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(300)])
                .unwrap();
        let mut owner = FuturesOrderReservations::new_mixed_cash(scope.clone(), currency).unwrap();
        let reserve = FinancialEvent {
            action: FinancialAction::ReserveBondFill {
                position_id: "bond".into(),
                trade_id: "bond-trade".into(),
                quote: PublishedBondQuote {
                    instrument: bond,
                    terms_id: "bond".into(),
                    trade_at: 2_u64.into(),
                    settlement_at: 6_u64.into(),
                    available_at: 2_u64.into(),
                    accrual_source_sha256: "c".repeat(64),
                    clean_percent: Decimal::from(80),
                    accrued_per_bond: Decimal::ZERO,
                },
                delta: Decimal::ONE,
                commission: money(0),
            },
            ..fill(&scope, instrument, 1, 2, "unused", 1, 100)
        };
        owner
            .apply_mixed_event(&mut projection, &book, reserve, 2_u64.into())
            .unwrap();
        let order = FuturesOrderIntent {
            id: "future-order".into(),
            position_id: "long".into(),
            instrument,
            terms_id: "future".into(),
            source_sha256: "a".repeat(64),
            formula: VariationFormula::PriceDifferenceCurrentPointValue,
            side: Side::Buy,
            quantity: Decimal::ONE,
            limit: Decimal::from(100),
            fee_bound: money(5),
            at: 2_u64.into(),
            expires_at: 5_u64.into(),
        };
        let snapshot = owner
            .reserve(&projection, &book, order, 2_u64.into())
            .unwrap();
        assert_eq!(snapshot.bond_settlement_reserve, money(80));
        assert_eq!(snapshot.required, money(235));
        assert_eq!(snapshot.available().unwrap(), money(65));
        let isolated = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        assert!(
            isolated
                .collateral(&projection, &book, 2_u64.into())
                .is_err()
        );
        let purchase = |price: i64| FinancialEvent {
            action: FinancialAction::Fill {
                position_id: "stock".into(),
                instrument: stock,
                terms_id: "stock".into(),
                treatment: PositionTreatment::Spot,
                trade_id: "stock-trade".into(),
                delta: Decimal::ONE,
                price: Decimal::from(price),
                accrued_per_bond: None,
                commission: money(0),
            },
            ..fill(&scope, instrument, 2, 2, "unused", 1, 100)
        };
        assert!(
            owner
                .apply_mixed_event(&mut projection, &book, purchase(70), 2_u64.into())
                .is_err()
        );
        assert_eq!(projection.revision(), 1);
        assert!(projection.position("stock").is_none());
        owner
            .apply_mixed_event(&mut projection, &book, purchase(65), 2_u64.into())
            .unwrap();
        owner
            .execute(
                &mut projection,
                &book,
                "future-order",
                fill(&scope, instrument, 3, 3, "long", 1, 100),
                3_u64.into(),
            )
            .unwrap();
        let mut schedule =
            FuturesClearingSchedule::new(scope, currency, vec![session(instrument, 4, 98)])
                .unwrap();
        let result = schedule
            .advance_with_reservations(&mut projection, &owner, &book, 4_u64.into())
            .unwrap();
        assert_eq!(result.cash_after, money(215));
        assert_eq!(result.initial_deficit, money(15));
        assert_eq!(result.maintenance_deficit, money(0));
        assert_eq!(
            projection.position("stock").unwrap().quantity(),
            Decimal::ONE
        );
        assert_eq!(
            projection.reserved_bond_cash(currency).unwrap(),
            money(80).amount_nanos
        );
    }

    #[rstest::rstest]
    fn everdeep_futures_clearing_reports_directional_deficit_and_rolls_back_invalid_session() {
        let (scope, instrument, book) = fixture();
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(200)])
                .unwrap();
        projection
            .apply(&book, fill(&scope, instrument, 1, 2, "short", -1, 100))
            .unwrap();
        let mut invalid = session(instrument, 3, 110);
        invalid.marks[0].formula = VariationFormula::DifferenceOfMonetaryValues;
        let mut schedule =
            FuturesClearingSchedule::new(scope.clone(), money(0).currency, vec![invalid]).unwrap();
        assert!(
            schedule
                .advance(&mut projection, &book, 3_u64.into())
                .is_err()
        );
        assert_eq!(schedule.applied_count(), 0);
        assert_eq!(projection.revision(), 1);
        assert_eq!(
            projection.balance(money(0).currency),
            Some(money(200).amount_nanos)
        );

        let mut schedule = FuturesClearingSchedule::new(
            scope,
            money(0).currency,
            vec![session(instrument, 3, 110)],
        )
        .unwrap();
        assert!(
            schedule
                .advance(&mut projection, &book, 4_u64.into())
                .is_err()
        );
        let result = schedule
            .advance(&mut projection, &book, 3_u64.into())
            .unwrap();
        assert_eq!(result.variation, money(-100));
        assert_eq!(result.cash_after, money(100));
        assert_eq!(result.initial_margin, money(180));
        assert_eq!(result.maintenance_margin, money(120));
        assert_eq!(result.initial_deficit, money(80));
        assert_eq!(result.maintenance_deficit, money(20));
        assert_eq!(projection.revision(), 2);
    }
}

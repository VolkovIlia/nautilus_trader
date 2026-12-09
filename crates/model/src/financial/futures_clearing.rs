// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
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
//! This is not a native MarginAccount mutation or a live execution path.

use std::collections::{BTreeMap, HashSet};

use anyhow::{Context, ensure};
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;

use crate::{identifiers::InstrumentId, types::Currency};
use super::{
    CashAuthority, ExactMoney, FinancialAction, FinancialEvent, FinancialProjection,
    FinancialReceipt, FinancialScope, MarginKind, PositionTreatment, QuantityUnit,
    QuoteConvention, Side, TermsBook, VariationFormula,
};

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
    value.len() == 64 && value.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

impl FuturesClearingSchedule {
    /// Build a deterministic, bounded schedule of explicit clearing sessions.
    /// # Errors
    /// Rejects duplicate times, identities, marks and invalid publication clocks.
    pub fn new(scope: FinancialScope, currency: Currency, mut sessions: Vec<FuturesClearingSession>)
        -> anyhow::Result<Self> {
        ensure!(scope.environment == "backtest" && currency.code.as_str() == "RUB",
            "clearing requires an isolated RUB backtest scope");
        ensure!(!sessions.is_empty() && sessions.len() <= 10_000, "invalid futures clearing schedule size");
        sessions.sort_unstable_by_key(|s| s.at);
        let mut ids = HashSet::new();
        let mut prior = None;
        for session in &sessions {
            ensure!(!session.id.is_empty() && session.id.len() <= 256
                && session.id.trim() == session.id && !session.id.chars().any(char::is_control)
                && ids.insert(session.id.as_str()), "duplicate or invalid clearing identity");
            ensure!(!session.at.is_zero() && prior.is_none_or(|at| at < session.at),
                "duplicate or invalid clearing clock");
            ensure!(!session.marks.is_empty() && session.marks.len() <= 4096,
                "invalid clearing mark inventory");
            let mut instruments = HashSet::new();
            for mark in &session.marks {
                ensure!(instruments.insert(mark.instrument) && !mark.terms_id.is_empty()
                    && valid_digest(&mark.source_sha256) && !mark.available_at.is_zero()
                    && mark.available_at <= session.at, "invalid or duplicate clearing mark");
            }
            prior = Some(session.at);
        }
        Ok(Self { scope, currency, sessions, next: 0 })
    }

    #[must_use]
    pub fn next_deadline(&self) -> Option<UnixNanos> { self.sessions.get(self.next).map(|s| s.at) }

    #[must_use]
    pub const fn applied_count(&self) -> usize { self.next }

    /// Apply every open position's clearing at the exact declared boundary.
    /// Missing marks, terms, directional margin or arithmetic reject the entire
    /// session. Neither the cursor nor the projection changes on rejection.
    ///
    /// # Errors
    /// Rejects invalid scope, clock, mixed books, duplicate clearing, and
    /// financial or evidence inconsistencies.
    pub fn advance(&mut self, projection: &mut FinancialProjection, book: &TermsBook, at: UnixNanos)
        -> anyhow::Result<FuturesClearingResult> {
        let session = self.sessions.get(self.next).context("no pending futures clearing")?;
        ensure!(at == session.at && projection.scope() == &self.scope
            && projection.cash_authority() == CashAuthority::Calculated,
            "clearing clock, scope or authority mismatch");
        ensure!(projection.last_effective().is_none_or(|last| last <= at),
            "missed futures clearing deadline");
        ensure!(projection.is_isolated_futures_book(self.currency),
            "mixed financial book cannot use isolated futures clearing");
        ensure!(!projection.committed_events().iter().any(|(event, _)|
            event.effective_at == at && matches!(&event.action, FinancialAction::Clearing { .. })),
            "clearing already posted at this timestamp");

        let marks: BTreeMap<_, _> = session.marks.iter().map(|m| (m.instrument, m)).collect();
        for mark in &session.marks {
            let terms = book.resolve(mark.instrument, at, mark.available_at)?;
            ensure!(terms.id == mark.terms_id && terms.source_sha256 == mark.source_sha256
                && terms.money.currency == self.currency
                && matches!(terms.money.quotation, QuoteConvention::Points { .. }),
                "clearing publication differs from dated futures terms");
            terms.money.consideration(mark.price, Decimal::ONE, QuantityUnit::Native)?;
            // The terms active at the actual settlement boundary must agree.
            ensure!(book.resolve(mark.instrument, at, at)?.id == terms.id,
                "superseded clearing publication");
        }

        let mut positions: Vec<_> = projection.positions().filter(|(_, p)| !p.quantity().is_zero()).collect();
        positions.sort_unstable_by(|a, b| a.0.cmp(b.0));
        ensure!(positions.len() <= 4096, "clearing position budget exceeded");
        let zero = ExactMoney { currency: self.currency, amount_nanos: 0 };
        let mut initial = zero;
        let mut maintenance = zero;
        let mut variation = zero;
        let mut sequence = projection.last_sequence().unwrap_or(0);
        let mut revision = projection.revision();
        let mut events = Vec::with_capacity(positions.len());
        for (id, position) in positions {
            let mark = marks.get(&position.instrument()).context("missing open futures clearing mark")?;
            ensure!(position.treatment() == PositionTreatment::Futures(mark.formula),
                "clearing variation formula differs from retained position");
            let terms = book.resolve(mark.instrument, at, mark.available_at)?;
            let side = if position.quantity() > Decimal::ZERO { Side::Buy } else { Side::Sell };
            let qty = position.quantity().abs();
            initial = initial.checked_add(terms.money.margin(side, MarginKind::Initial, qty, QuantityUnit::Native)?)?;
            maintenance = maintenance.checked_add(terms.money.margin(side, MarginKind::Maintenance, qty, QuantityUnit::Native)?)?;
            let (_, effects) = position.prepare_clearing(terms.money, at, mark.price)?;
            variation = variation.checked_add(effects.consideration)?;
            sequence = sequence.checked_add(1).context("clearing sequence overflow")?;
            let identity = serde_json::to_vec(&(&self.scope, &session.id, at, id))?;
            events.push(FinancialEvent {
                scope: self.scope.clone(),
                event_id: format!("futures-clearing:{}", blake3::hash(&identity).to_hex()),
                source_sha256: mark.source_sha256.clone(), effective_at: at, available_at: at,
                sequence, expected_revision: revision,
                action: FinancialAction::Clearing {
                    position_id: id.to_owned(), instrument: mark.instrument,
                    terms_id: mark.terms_id.clone(), price: mark.price,
                },
            });
            revision = revision.checked_add(1).context("clearing revision overflow")?;
        }
        let before = projection.balance(self.currency).context("missing clearing wallet")?;
        let expected = before.checked_add(variation.amount_nanos).context("clearing cash overflow")?;
        let mut staged = projection.clone();
        let receipts = if events.is_empty() { Vec::new() } else { staged.apply_batch(book, events)? };
        ensure!(staged.revision() == revision && staged.balance(self.currency) == Some(expected),
            "clearing journal or cash reconciliation failed");
        let deficit = |margin: ExactMoney| -> anyhow::Result<ExactMoney> {
            Ok(ExactMoney { currency: self.currency,
                amount_nanos: margin.amount_nanos.checked_sub(expected)
                    .context("clearing collateral deficit overflow")?.max(0) })
        };
        let result = FuturesClearingResult {
            session_id: session.id.clone(), at, receipts, variation,
            cash_after: ExactMoney { currency: self.currency, amount_nanos: expected },
            initial_margin: initial, maintenance_margin: maintenance,
            initial_deficit: deficit(initial)?, maintenance_deficit: deficit(maintenance)?,
        };
        let next = self.next.checked_add(1).context("clearing cursor overflow")?;
        *projection = staged;
        self.next = next;
        Ok(result)
    }
}

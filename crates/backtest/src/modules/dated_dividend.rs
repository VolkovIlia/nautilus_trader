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

//! Cash dividends for a native simulated equity account, using the exact
//! settled-title claim model. Only explicit settlement calendars are accepted.

use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    sync::Arc,
};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    accounts::Account,
    data::Data,
    enums::OrderSide,
    events::OrderEventAny,
    financial::{
        CashAuthority, ClaimPayment, DatedTerms, Entitlement, ExactMoney, FinancialAction,
        FinancialEvent, FinancialProjection, FinancialScope, QuoteConvention, RightKind, TermsBook,
        TitleMovement,
    },
    identifiers::{AccountId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
    orders::Order,
    types::{Currency, Money},
};
use nautilus_portfolio::portfolio::Portfolio;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{AccountAdjustmentOutcome, ExchangeContext, SimulationModule, SimulationModuleResult};
#[cfg(feature = "python")]
use crate::python::modules::PySimulationModule;

/// Absolute withholding for one dividend claim, supplied independently at payment.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DividendWithholding {
    pub tax: ExactMoney,
    pub source_sha256: String,
    pub available_at: UnixNanos,
}

impl DividendWithholding {
    pub(super) fn validate(
        &self,
        dividend: &DatedDividend,
        currency: Currency,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.available_at.is_zero()
                && self.available_at <= dividend.payment_at
                && self.tax.currency == currency
                && self.tax.amount_nanos >= 0
                && self.source_sha256.len() == 64
                && self
                    .source_sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid dividend withholding evidence"
        );
        Ok(())
    }
}

/// A caller-sourced trading interval with its exact settlement timestamp.
/// Intervals are half-open and must not overlap. Gaps are not inferred.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettlementWindow {
    pub from: UnixNanos,
    pub until: UnixNanos,
    pub settled_at: UnixNanos,
}

/// Published gross dividend and explicit title calendar for one equity.
/// The caller must retain all account order events from an initially flat
/// inventory. No estimated settlement date or withholding rate is invented.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DatedDividend {
    pub claim_id: String,
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub source_sha256: String,
    pub available_at: UnixNanos,
    pub history_start: UnixNanos,
    pub record_at: UnixNanos,
    pub ex_at: UnixNanos,
    pub payment_at: UnixNanos,
    pub amount_per_unit: Decimal,
    pub calendar_id: String,
    pub windows: Vec<SettlementWindow>,
}

impl DatedDividend {
    pub(crate) fn detach_at(&self) -> UnixNanos {
        self.record_at.max(self.ex_at)
    }
    pub(crate) fn settled_at(&self, trade_at: UnixNanos) -> anyhow::Result<UnixNanos> {
        anyhow::ensure!(
            trade_at >= self.history_start,
            "fill precedes declared title history"
        );
        self.windows
            .iter()
            .find(|w| w.from <= trade_at && trade_at < w.until)
            .map(|w| w.settled_at)
            .context("missing explicit settlement window for fill")
    }
    pub(crate) fn validate(&self, venue: Venue, book: &TermsBook) -> anyhow::Result<()> {
        self.validate_mixed(venue, book)?;
        anyhow::ensure!(
            book.resolve(self.instrument, self.detach_at(), self.detach_at())?
                .money
                .currency
                .code
                .as_str()
                == "RUB",
            "standalone dividend requires RUB equity terms"
        );
        Ok(())
    }

    pub(crate) fn validate_mixed(&self, venue: Venue, book: &TermsBook) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.instrument.venue == venue
                && self.history_start <= self.record_at.min(self.ex_at)
                && !self.record_at.is_zero()
                && !self.ex_at.is_zero()
                && self.detach_at() < self.payment_at
                && self.available_at <= self.record_at.min(self.ex_at),
            "invalid dividend chronology"
        );
        anyhow::ensure!(
            !self.claim_id.is_empty()
                && self.claim_id.len() <= 480
                && self.claim_id.trim() == self.claim_id
                && !self.claim_id.chars().any(char::is_control)
                && !self.calendar_id.is_empty()
                && self.calendar_id.len() <= 512
                && self.calendar_id.trim() == self.calendar_id,
            "invalid claim/calendar identity"
        );
        anyhow::ensure!(
            self.amount_per_unit >= Decimal::ZERO
                && !self.windows.is_empty()
                && self.windows.len() <= 10_000,
            "invalid dividend amount or settlement calendar"
        );
        let mut previous = None;

        for w in &self.windows {
            anyhow::ensure!(
                w.from < w.until
                    && w.settled_at >= w.until
                    && previous.is_none_or(|until| until <= w.from),
                "invalid or overlapping settlement window"
            );
            previous = Some(w.until);
        }
        let terms = book.resolve(self.instrument, self.detach_at(), self.detach_at())?;
        anyhow::ensure!(
            terms.id == self.terms_id
                && terms.source_sha256 == self.source_sha256
                && matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit),
            "dividend requires matching published equity terms"
        );
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
enum Boundary {
    Detach(usize),
    Pay(usize),
}
#[derive(Clone, Debug)]
struct State {
    next: usize,
    projection: FinancialProjection,
    pending: Option<(FinancialProjection, usize)>,
    failed: bool,
}

/// One module per simulated account. Claims survive sale of the security.
/// Only long equity holdings are supported. Withholding requires an
/// explicit amount and source for each affected claim.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.backtest")
)]
#[cfg_attr(feature = "python", pyo3::pyclass(module = "nautilus_trader.backtest", extends = PySimulationModule, unsendable))]
pub struct DatedDividendModule {
    venue: Venue,
    account: AccountId,
    scope: FinancialScope,
    book: Arc<TermsBook>,
    currency: Currency,
    events: Vec<DatedDividend>,
    withholding: HashMap<String, DividendWithholding>,
    schedule: Vec<(UnixNanos, Boundary)>,
    state: RefCell<State>,
}

impl DatedDividendModule {
    /// Build a bounded, deterministic calendar and a separate exact claim ledger.
    ///
    /// # Errors
    /// Returns an error if it encounters duplicate rights, unknown terms, invalid settlement
    /// windows and malformed publication clocks. No network access.
    pub fn new(
        venue: Venue,
        account: AccountId,
        dataset: String,
        terms: Vec<DatedTerms>,
        events: Vec<DatedDividend>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !events.is_empty() && events.len() <= 5000,
            "invalid dividend schedule size"
        );
        anyhow::ensure!(
            account.get_issuer() == venue,
            "dividend account venue mismatch"
        );
        let book = TermsBook::new(terms)?;
        let currency: Currency = "RUB".parse()?;
        let scope = FinancialScope {
            dataset,
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 0,
            }],
        )?;
        let (mut ids, mut rights) = (HashSet::new(), HashSet::new());
        let mut schedule = Vec::with_capacity(events.len() * 2);
        for (index, event) in events.iter().enumerate() {
            event.validate(venue, &book)?;
            anyhow::ensure!(
                ids.insert(&event.claim_id)
                    && rights.insert((event.instrument, event.record_at, event.ex_at)),
                "duplicate dividend claim or cutoff"
            );
            schedule.push((event.detach_at(), Boundary::Detach(index)));
            schedule.push((event.payment_at, Boundary::Pay(index)));
        }
        // Detach before payment at equal timestamps; claim identity gives a
        // deterministic order independent of the caller's input order.
        schedule.sort_unstable_by(|(a, ab), (b, bb)| {
            let key = |boundary: &Boundary| match boundary {
                Boundary::Detach(i) => (0, events[*i].claim_id.as_str()),
                Boundary::Pay(i) => (1, events[*i].claim_id.as_str()),
            };
            a.cmp(b).then_with(|| key(ab).cmp(&key(bb)))
        });
        Ok(Self {
            venue,
            account,
            scope,
            book: Arc::new(book),
            currency,
            events,
            withholding: HashMap::new(),
            schedule,
            state: RefCell::new(State {
                next: 0,
                projection,
                pending: None,
                failed: false,
            }),
        })
    }

    /// Attach explicit tax amounts by claim ID before the schedule starts.
    ///
    /// # Errors
    /// Returns an error if a claim is unknown, repeated, already in progress,
    /// or the withholding source, currency or publication time is invalid.
    pub fn with_withholding(
        mut self,
        rows: Vec<(String, DividendWithholding)>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.state.get_mut().next == 0,
            "dividend schedule already started"
        );
        let claims: HashMap<_, _> = self
            .events
            .iter()
            .map(|event| (event.claim_id.as_str(), event))
            .collect();

        for (id, evidence) in rows {
            let dividend = claims
                .get(id.as_str())
                .context("unknown dividend withholding claim")?;
            evidence.validate(dividend, self.currency)?;
            let amount = Decimal::try_from_i128_with_scale(evidence.tax.amount_nanos, 9)?;
            Money::from_decimal_exact(amount, self.currency)?;
            anyhow::ensure!(
                self.withholding.insert(id, evidence).is_none(),
                "duplicate dividend withholding"
            );
        }
        Ok(self)
    }

    /// Return the detached quantity and gross outstanding nanounits.
    #[must_use]
    pub fn claim(&self, id: &str) -> Option<(Decimal, Option<i128>, bool)> {
        self.state
            .borrow()
            .projection
            .claim(id)
            .map(|c| (c.quantity(), c.outstanding(), c.settled()))
    }

    fn event(
        &self,
        state: &FinancialProjection,
        dividend: &DatedDividend,
        at: UnixNanos,
        suffix: &str,
        action: FinancialAction,
    ) -> anyhow::Result<FinancialEvent> {
        let revision = state.revision();
        Ok(FinancialEvent {
            scope: self.scope.clone(),
            event_id: format!("{}:{suffix}", dividend.claim_id),
            source_sha256: dividend.source_sha256.clone(),
            effective_at: at,
            available_at: at,
            sequence: revision
                .checked_add(1)
                .context("dividend sequence overflow")?,
            expected_revision: revision,
            action,
        })
    }

    fn detach(
        &self,
        state: &mut FinancialProjection,
        dividend: &DatedDividend,
        titles: Vec<TitleMovement>,
    ) -> anyhow::Result<()> {
        let at = dividend.detach_at();
        let entitlement = Entitlement {
            claim_id: dividend.claim_id.clone(),
            instrument: dividend.instrument,
            kind: RightKind::Dividend,
            terms_id: dividend.terms_id.clone(),
            attached_terms_id: None,
            accrual: None,
            record_at: dividend.record_at,
            ex_at: dividend.ex_at,
            payment_at: dividend.payment_at,
            title_complete_through: dividend.record_at,
            calendar_id: dividend.calendar_id.clone(),
            titles,
            amount_per_unit: Some(dividend.amount_per_unit),
            unavailable_reason: None,
            funding: vec![],
        };
        let event = self.event(
            state,
            dividend,
            at,
            "detach",
            FinancialAction::DetachRight(entitlement),
        )?;
        state.apply(&self.book, event)?;
        let claim = state
            .claim(&dividend.claim_id)
            .context("detached dividend missing")?;
        anyhow::ensure!(
            claim.quantity() >= Decimal::ZERO,
            "negative settled title unsupported"
        );
        Ok(())
    }

    fn titles(
        &self,
        ctx: &ExchangeContext,
        dividend: &DatedDividend,
        at: UnixNanos,
    ) -> anyhow::Result<Vec<TitleMovement>> {
        let instrument = ctx
            .instruments
            .get(&dividend.instrument)
            .context("dividend instrument not registered")?;
        anyhow::ensure!(
            matches!(instrument, InstrumentAny::Equity(_))
                && instrument.quote_currency() == self.currency,
            "dividend instrument must be a RUB equity"
        );
        let terms = self.book.resolve(dividend.instrument, at, at)?;
        anyhow::ensure!(
            instrument.size_increment().as_decimal() == terms.money.quantity_increment,
            "native equity quantity increment differs from dated terms"
        );
        let mut titles = Vec::new();
        let mut seen = HashSet::new();
        let mut quantity = Decimal::ZERO;
        for order in ctx.cache.orders(
            None,
            Some(&dividend.instrument),
            None,
            Some(&self.account),
            None,
        ) {
            let mut applied = Decimal::ZERO;

            for event in order.events() {
                match event {
                    OrderEventAny::Filled(fill) => {
                        anyhow::ensure!(
                            fill.account_id == self.account
                                && fill.instrument_id == dividend.instrument
                                && fill.client_order_id == order.client_order_id()
                                && fill.ts_event <= at
                                && seen.insert(fill.trade_id),
                            "duplicate, future or out-of-scope equity fill"
                        );
                        let q = fill.last_qty.as_decimal();
                        anyhow::ensure!(q > Decimal::ZERO, "invalid title quantity");
                        applied = applied
                            .checked_add(q)
                            .context("order fill total overflow")?;
                        let delta = match fill.order_side {
                            OrderSide::Buy => q,
                            OrderSide::Sell => -q,
                        };
                        quantity = quantity
                            .checked_add(delta)
                            .context("title quantity overflow")?;
                        titles.push(TitleMovement {
                            title_id: fill.trade_id.to_string(),
                            position_id: fill.client_order_id.to_string(),
                            quantity: delta,
                            acquired_basis_nanos: 0,
                            trade_at: fill.ts_event,
                            settled_at: dividend.settled_at(fill.ts_event)?,
                        });
                    }
                    OrderEventAny::FillVoided(_) => {
                        anyhow::bail!("corrected equity fills require explicit title recovery")
                    }
                    _ => {}
                }
            }
            anyhow::ensure!(
                applied == order.filled_qty().as_decimal(),
                "incomplete retained order fill history"
            );
        }
        let mut native = Decimal::ZERO;

        for position in ctx.cache.positions(
            None,
            Some(&dividend.instrument),
            None,
            Some(&self.account),
            None,
        ) {
            anyhow::ensure!(
                position.signed_qty >= Decimal::ZERO,
                "short dividend position unsupported"
            );
            native = native
                .checked_add(position.signed_qty)
                .context("position quantity overflow")?;
        }
        anyhow::ensure!(
            native == quantity,
            "retained fills and native equity positions disagree"
        );
        titles.sort_unstable_by(|a, b| (a.trade_at, &a.title_id).cmp(&(b.trade_at, &b.title_id)));
        Ok(titles)
    }

    fn payment(
        &self,
        state: &FinancialProjection,
        dividend: &DatedDividend,
    ) -> anyhow::Result<(FinancialProjection, Money)> {
        let claim = state
            .claim(&dividend.claim_id)
            .context("dividend title was not detached")?;
        anyhow::ensure!(!claim.settled(), "dividend already paid");
        let total = claim.outstanding().context("dividend amount unavailable")?;
        let evidence = self.withholding.get(&dividend.claim_id);
        let tax = evidence.map_or(0, |row| row.tax.amount_nanos);
        anyhow::ensure!(
            tax <= total,
            "dividend withholding exceeds gross entitlement"
        );
        let net = total.checked_sub(tax).context("net dividend overflow")?;
        let mut next = state.clone();
        let mut event = self.event(
            state,
            dividend,
            dividend.payment_at,
            "pay",
            FinancialAction::PayRight(ClaimPayment {
                claim_id: dividend.claim_id.clone(),
                instrument: dividend.instrument,
                kind: RightKind::Dividend,
                total,
                paid: total,
                tax,
                final_payment: true,
                supersedes: None,
                funding: vec![],
            }),
        )?;

        if let Some(evidence) = evidence {
            event.source_sha256.clone_from(&evidence.source_sha256);
        }
        let receipt = next.apply(&self.book, event)?;
        anyhow::ensure!(
            receipt.calculated_effects
                == vec![ExactMoney {
                    currency: self.currency,
                    amount_nanos: net
                }],
            "unexpected dividend cash leg"
        );
        let amount = Decimal::try_from_i128_with_scale(net, 9)?;
        let money = Money::from_decimal_exact(amount, self.currency)?;
        anyhow::ensure!(
            money.as_decimal() == amount,
            "dividend cannot be represented exactly"
        );
        Ok((next, money))
    }

    // Stage the complete timestamp against a private projection. A failed
    // claim or an overflowing aggregate leaves the committed ledger untouched.
    fn stage_batch<F>(
        &self,
        state: &State,
        at: UnixNanos,
        mut titles: F,
    ) -> anyhow::Result<(FinancialProjection, Money, usize)>
    where
        F: FnMut(&DatedDividend) -> anyhow::Result<Vec<TitleMovement>>,
    {
        let mut next = state.projection.clone();
        let mut total = Money::from_decimal_exact(Decimal::ZERO, self.currency)?;
        let mut cursor = state.next;
        while let Some(&(deadline, boundary)) = self.schedule.get(cursor) {
            if deadline != at {
                break;
            }

            match boundary {
                Boundary::Detach(index) => {
                    let dividend = &self.events[index];
                    self.detach(&mut next, dividend, titles(dividend)?)?;
                }
                Boundary::Pay(index) => {
                    let (paid, money) = self.payment(&next, &self.events[index])?;
                    total = total
                        .checked_add(money)
                        .context("aggregate dividend overflow")?;
                    next = paid;
                }
            }
            cursor += 1;
        }
        anyhow::ensure!(
            cursor > state.next,
            "no dividend boundary at requested timestamp"
        );
        Ok((next, total, cursor))
    }
}

impl SimulationModule for DatedDividendModule {
    fn scheduled_deadlines(&self) -> Vec<UnixNanos> {
        let mut deadlines: Vec<_> = self.schedule.iter().map(|(at, _)| *at).collect();
        deadlines.dedup();
        deadlines
    }
    fn open_portfolio(&self, portfolio: &Portfolio, _: UnixNanos) -> anyhow::Result<()> {
        let state = self.state.borrow();
        anyhow::ensure!(
            state.next == 0 && state.pending.is_none() && !state.failed,
            "dividend schedule requires reset"
        );
        portfolio.sync_calculated_dividends(self.account, &state.projection)
    }

    fn sample_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        let state = self.state.borrow();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "unresolved dividend adjustment"
        );

        if state.projection.last_effective() == Some(at)
            && matches!(
                self.schedule[..state.next].last(),
                Some((_, Boundary::Pay(_)))
            )
        {
            portfolio.sync_calculated_dividends(self.account, &state.projection)?;
        }
        Ok(())
    }

    fn pre_process(&self, _: &Data) -> anyhow::Result<()> {
        Ok(())
    }
    fn process(
        &self,
        ts_now: UnixNanos,
        ctx: &ExchangeContext,
    ) -> anyhow::Result<SimulationModuleResult> {
        anyhow::ensure!(ctx.venue == self.venue, "dividend venue mismatch");
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "dividend acknowledgement unresolved"
        );
        let Some(&(at, _)) = self.schedule.get(state.next) else {
            return Ok(SimulationModuleResult::NotReady);
        };
        anyhow::ensure!(ts_now <= at, "missed dividend deadline");
        if ts_now < at {
            return Ok(SimulationModuleResult::NotReady);
        }
        let account = ctx
            .cache
            .account_for_venue(&ctx.venue)
            .context("dividend account missing")?;
        anyhow::ensure!(
            Account::id(&*account) == self.account && Account::is_cash_account(&*account),
            "dividend account identity/type mismatch"
        );
        let (next, money, cursor) =
            self.stage_batch(&state, at, |dividend| self.titles(ctx, dividend, at))?;
        if money.as_decimal().is_zero() {
            state.projection = next;
            state.next = cursor;
            return Ok(SimulationModuleResult::NotReady);
        }
        let balance = account
            .balance(Some(self.currency))
            .context("RUB dividend wallet missing")?;
        balance
            .total
            .checked_add(money)
            .context("dividend balance overflow")?;
        balance
            .free
            .checked_add(money)
            .context("dividend free balance overflow")?;
        state.pending = Some((next, cursor));
        Ok(SimulationModuleResult::Completed(vec![money]))
    }
    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        if state.failed
            || state.pending.is_none()
            || outcomes != [AccountAdjustmentOutcome::Applied]
        {
            state.failed = true;
            anyhow::bail!("dividend cash application failed; reset required");
        }
        let (next, cursor) = state
            .pending
            .take()
            .context("dividend pending state missing")?;
        state.projection = next;
        state.next = cursor;
        Ok(())
    }
    fn log_diagnostics(&self) -> anyhow::Result<()> {
        let state = self.state.borrow();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "unresolved dividend cash application"
        );
        log::info!(
            "Dividend schedule: {} of {} boundaries processed",
            state.next,
            self.schedule.len()
        );
        Ok(())
    }
    fn reset(&self) -> anyhow::Result<()> {
        let projection = FinancialProjection::new(
            self.scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency: self.currency,
                amount_nanos: 0,
            }],
        )?;
        *self.state.borrow_mut() = State {
            next: 0,
            projection,
            pending: None,
            failed: false,
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::financial::{MarginRates, MoneyTerms};

    use super::*;
    use crate::modules::AccountAdjustmentError;

    fn fixture() -> (DatedTerms, DatedDividend) {
        let instrument: InstrumentId = "TEST.MOEX".parse().unwrap();
        let currency: Currency = "RUB".parse().unwrap();
        let terms = DatedTerms {
            id: "terms".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates {
                    initial_buy: None,
                    initial_sell: None,
                    maintenance_buy: None,
                    maintenance_sell: None,
                },
            },
        };
        let dividend = DatedDividend {
            claim_id: "div".into(),
            instrument,
            terms_id: terms.id.clone(),
            source_sha256: terms.source_sha256.clone(),
            available_at: 1_u64.into(),
            history_start: 1_u64.into(),
            ex_at: 5_u64.into(),
            record_at: 7_u64.into(),
            payment_at: 10_u64.into(),
            amount_per_unit: Decimal::new(125, 2),
            calendar_id: "calendar".into(),
            windows: vec![
                SettlementWindow {
                    from: 1_u64.into(),
                    until: 4_u64.into(),
                    settled_at: 5_u64.into(),
                },
                SettlementWindow {
                    from: 4_u64.into(),
                    until: 8_u64.into(),
                    settled_at: 9_u64.into(),
                },
            ],
        };
        (terms, dividend)
    }
    #[rstest::rstest]
    fn moex_cash_schedule_dividend_uses_settled_title_and_retains_claim() {
        let (terms, dividend) = fixture();
        let module = DatedDividendModule::new(
            Venue::from("MOEX"),
            AccountId::from("MOEX-001"),
            "fixture".into(),
            vec![terms],
            vec![dividend.clone()],
        )
        .unwrap();
        let row = |id: &str, qty: i64, at: u64| TitleMovement {
            title_id: id.into(),
            position_id: "p".into(),
            quantity: Decimal::from(qty),
            acquired_basis_nanos: 0,
            trade_at: at.into(),
            settled_at: dividend.settled_at(at.into()).unwrap(),
        };
        let mut projection = module.state.borrow().projection.clone();
        module
            .detach(
                &mut projection,
                &dividend,
                vec![
                    row("buy", 10, 2),
                    row("late-buy", 2, 4),
                    row("sell-after-ex", -12, 6),
                ],
            )
            .unwrap();
        let claim = projection.claim("div").unwrap();
        assert_eq!(claim.quantity(), Decimal::from(10));
        assert_eq!(claim.outstanding(), Some(12_500_000_000));
        let (paid, money) = module.payment(&projection, &dividend).unwrap();
        assert_eq!(money.as_decimal(), Decimal::new(125, 1));
        assert!(paid.claim("div").unwrap().settled());
        assert!(module.payment(&paid, &dividend).is_err());
        let evidence = DividendWithholding {
            tax: ExactMoney {
                currency: Currency::RUB(),
                amount_nanos: 12_500_000_001,
            },
            source_sha256: "b".repeat(64),
            available_at: dividend.payment_at,
        };
        let taxed = module
            .with_withholding(vec![(dividend.claim_id.clone(), evidence)])
            .unwrap();
        assert!(taxed.payment(&projection, &dividend).is_err());
        assert!(!projection.claim("div").unwrap().settled());
        assert!(dividend.settled_at(8_u64.into()).is_err());
    }
    fn cash_portfolio(calculated: bool) -> Portfolio {
        use std::rc::Rc;

        use nautilus_common::{cache::Cache, clock::VirtualClock};
        use nautilus_core::UUID4;
        use nautilus_model::{
            accounts::{AccountAny, CashAccount},
            enums::AccountType,
            events::AccountState,
            types::AccountBalance,
        };

        let currency = Currency::RUB();
        let cash = Money::from("1032.50 RUB");
        let account = AccountState::new(
            AccountId::from("MOEX-001"),
            AccountType::Cash,
            vec![AccountBalance::new(cash, Money::zero(currency), cash)],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(currency),
        );
        let mut cache = Cache::new(None, None);
        cache
            .add_account(AccountAny::Cash(CashAccount::new(
                account, calculated, false,
            )))
            .unwrap();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().set_time(10.into());
        Portfolio::new(clock, Rc::new(RefCell::new(cache)), None)
    }

    #[rstest::rstest]
    fn moex_cash_schedule_dividend_batches_shared_deadlines_atomically() {
        let (terms, first) = fixture();
        let mut other_terms = terms.clone();
        other_terms.id = "other-terms".into();
        other_terms.instrument = "OTHER.MOEX".parse().unwrap();
        let other = DatedDividend {
            claim_id: "other".into(),
            instrument: other_terms.instrument,
            terms_id: other_terms.id.clone(),
            amount_per_unit: Decimal::from(2),
            ..first.clone()
        };
        let module = DatedDividendModule::new(
            Venue::from("MOEX"),
            AccountId::from("MOEX-001"),
            "fixture".into(),
            vec![terms, other_terms],
            vec![other, first],
        )
        .unwrap();
        assert_eq!(
            module.scheduled_deadlines(),
            vec![UnixNanos::from(7_u64), UnixNanos::from(10_u64)]
        );
        let mut portfolio = cash_portfolio(true);
        assert!(
            module
                .open_portfolio(&cash_portfolio(false), 1.into())
                .is_err()
        );
        module.open_portfolio(&portfolio, 1.into()).unwrap();
        assert!(module.open_portfolio(&portfolio, 1.into()).is_err());
        let titles = |_: &DatedDividend| {
            Ok(vec![TitleMovement {
                title_id: "trade".into(),
                position_id: "p".into(),
                quantity: Decimal::from(10),
                acquired_basis_nanos: 0,
                trade_at: 2_u64.into(),
                settled_at: 5_u64.into(),
            }])
        };
        {
            let mut state = module.state.borrow_mut();
            // The second detach fails after the first was staged.
            assert!(
                module
                    .stage_batch(&state, 7_u64.into(), |d| {
                        anyhow::ensure!(d.claim_id != "other", "missing second title history");
                        titles(d)
                    })
                    .is_err()
            );
            assert_eq!(state.next, 0);
            assert!(state.projection.claim("div").is_none());
            let (next, money, cursor) = module.stage_batch(&state, 7_u64.into(), titles).unwrap();
            assert_eq!(money.as_decimal(), Decimal::ZERO);
            assert_eq!(cursor, 2);
            state.projection = next;
            state.next = cursor;
            let (paid, total, cursor) = module
                .stage_batch(&state, 10_u64.into(), |_| {
                    anyhow::bail!("payment must not require title history")
                })
                .unwrap();
            assert_eq!(total.as_decimal(), Decimal::new(325, 1));
            assert_eq!(cursor, 4);
            assert!(!state.projection.claim("div").unwrap().settled());
            state.pending = Some((paid, cursor));
        }
        assert!(module.sample_portfolio(&portfolio, 10.into()).is_err());
        let failed = module.clone();
        assert!(
            failed
                .acknowledge(&[AccountAdjustmentOutcome::Failed(
                    AccountAdjustmentError::MissingBalance(Currency::RUB()),
                )])
                .is_err()
        );
        assert!(failed.sample_portfolio(&portfolio, 10.into()).is_err());
        assert!(
            portfolio
                .realized_pnls(&module.venue, None, None)
                .unwrap()
                .is_empty()
        );
        module
            .acknowledge(&[AccountAdjustmentOutcome::Applied])
            .unwrap();
        assert_eq!(module.state.borrow().next, 4);
        assert!(module.claim("div").unwrap().2);
        assert!(module.claim("other").unwrap().2);
        for _ in 0..2 {
            module.sample_portfolio(&portfolio, 10.into()).unwrap();
            let snapshot = portfolio.build_snapshot(&module.account).unwrap();
            assert_eq!(snapshot.realized_pnls, vec![Money::from("32.50 RUB")]);
            assert_eq!(snapshot.total_equity, vec![Money::from("1032.50 RUB")]);
            assert_eq!(
                portfolio.realized_pnl(&InstrumentId::from("TEST.MOEX")),
                Some(Money::from("12.50 RUB"))
            );
            assert_eq!(
                portfolio.realized_pnl(&InstrumentId::from("OTHER.MOEX")),
                Some(Money::from("20.00 RUB"))
            );
        }
        portfolio.reset();
        assert!(
            portfolio
                .realized_pnls(&module.venue, None, None)
                .unwrap()
                .is_empty()
        );
        module.reset().unwrap();
        assert!(module.claim("div").is_none());
        assert_eq!(module.state.borrow().next, 0);
        module.open_portfolio(&portfolio, 1.into()).unwrap();
    }
    #[rstest::rstest]
    fn moex_cash_schedule_dividend_rejects_unknown_calendar_and_lookahead() {
        let (terms, mut dividend) = fixture();
        dividend.available_at = 6_u64.into();
        assert!(
            DatedDividendModule::new(
                Venue::from("MOEX"),
                AccountId::from("MOEX-001"),
                "fixture".into(),
                vec![terms],
                vec![dividend]
            )
            .is_err()
        );
    }
}

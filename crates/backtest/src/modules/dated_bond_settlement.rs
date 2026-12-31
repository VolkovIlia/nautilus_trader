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

//! Scheduled replay of externally confirmed bond executions in a dedicated
//! simulated cash account. No synthetic orders or native positions are emitted.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashSet},
    fmt::Debug,
    rc::Rc,
};

use anyhow::Context;
pub use nautilus_common::messages::execution::bond::NativeBondExecution;
use nautilus_common::{
    cache::Cache,
    clock::Clock,
    messages::execution::{
        CancelOrder, ModifyOrder, SubmitOrder, SubmitOrderList,
        bond::{BondCommandClock, BondCommandLane, BondDaySchedule},
    },
    msgbus,
};
use nautilus_core::UnixNanos;
use nautilus_execution::matching_engine::bond::{
    BondFillPreview, BondQuoteReplay, BondReplayDepth,
};
use nautilus_model::{
    accounts::Account,
    data::{Data, OrderBookDelta, OrderBookDeltas, QuoteTick},
    financial::{
        CashAuthority, ClaimPayment, DatedTerms, Entitlement, ExactMoney, FinancialAction,
        FinancialClaim, FinancialEvent, FinancialPosition, FinancialProjection, FinancialScope,
        PublishedBondQuote, QuantityUnit, RightKind, TermsBook,
    },
    identifiers::{AccountId, ClientOrderId, InstrumentId, Venue},
    instruments::{Bond, InstrumentAny},
    orderbook::OrderBook,
    types::{Currency, Money},
};
use nautilus_portfolio::{
    bond::{BondAccountSnapshot, BondMark},
    portfolio::Portfolio,
};
use nautilus_risk::engine::RiskEngine;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{AccountAdjustmentOutcome, ExchangeContext, SimulationModule, SimulationModuleResult};

/// Confirmed historical execution with explicit trade and settlement clocks.
/// The owner authenticates all supplied source evidence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduledBondExecution {
    pub execution_id: String,
    pub position_id: String,
    pub trade_id: String,
    pub source_sha256: String,
    pub quote: PublishedBondQuote,
    pub delta: Decimal,
    pub commission: ExactMoney,
}

/// Published coupon terms with explicit, retained title and acquisition-basis evidence.
/// Only coincident record/ex cutoffs and known gross payments are supported.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduledBondCoupon {
    pub source_sha256: String,
    pub available_at: UnixNanos,
    pub entitlement: Entitlement,
}

/// Explicit principal cash per financial position cycle, not an inferred nominal payment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduledBondPrincipal {
    pub action_id: String,
    pub instrument: InstrumentId,
    pub previous_terms_id: String,
    pub terms_id: String,
    pub source_sha256: String,
    pub effective_at: UnixNanos,
    pub available_at: UnixNanos,
    pub payments: Vec<(String, ExactMoney)>,
}

#[derive(Clone, Copy, Debug)]
enum Boundary {
    Reserve(usize),
    Settle(usize),
    DetachCoupon(usize),
    PayCoupon(usize),
    Principal(usize),
}

#[derive(Debug)]
struct State {
    next: usize,
    projection: FinancialProjection,
    pending: Option<(FinancialProjection, usize)>,
    failed: bool,
}

/// Native simulation-clock adapter for the existing bond projection. Only an
/// isolated RUB account without native orders or positions is supported: the
/// projection owns bond title, and the exchange owns the mirrored cash wallet.
#[derive(Debug)]
pub struct DatedBondSettlementModule {
    venue: Venue,
    account: AccountId,
    currency: Currency,
    scope: FinancialScope,
    opening: ExactMoney,
    book: TermsBook,
    executions: Vec<ScheduledBondExecution>,
    coupons: Vec<ScheduledBondCoupon>,
    principals: Vec<ScheduledBondPrincipal>,
    schedule: Vec<(UnixNanos, Boundary)>,
    state: RefCell<State>,
    portfolio: RefCell<Option<Portfolio>>,
}

pub(crate) fn native_money(value: ExactMoney) -> anyhow::Result<Money> {
    let decimal = Decimal::try_from_i128_with_scale(value.amount_nanos, 9)?;
    let money = Money::from_decimal_exact(decimal, value.currency)?;
    anyhow::ensure!(
        money.as_decimal() == decimal,
        "inexact native bond cash amount"
    );
    Ok(money)
}

impl DatedBondSettlementModule {
    /// Build immutable execution boundaries. Settlement precedes new reserves
    /// at a shared timestamp; execution ID provides deterministic ordering.
    ///
    /// # Errors
    /// Returns an error if it encounters malformed, duplicated or out-of-scope executions and
    /// opening cash.
    pub fn new(
        venue: Venue,
        account: AccountId,
        dataset: String,
        opening: ExactMoney,
        terms: Vec<DatedTerms>,
        executions: Vec<ScheduledBondExecution>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !executions.is_empty() && executions.len() <= 2048,
            "invalid bond execution schedule"
        );
        anyhow::ensure!(
            opening.currency.code.as_str() == "RUB" && opening.amount_nanos >= 0,
            "nonnegative RUB opening cash required"
        );
        native_money(opening)?;
        let book = TermsBook::new(terms)?;
        let scope = FinancialScope {
            dataset,
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![opening])?;
        let mut ids = HashSet::new();
        let mut trades = HashSet::new();
        let mut schedule = Vec::with_capacity(executions.len() * 2);
        for (i, execution) in executions.iter().enumerate() {
            let quote = &execution.quote;
            anyhow::ensure!(
                quote.instrument.venue == venue
                    && !quote.trade_at.is_zero()
                    && quote.trade_at < quote.settlement_at
                    && quote.available_at <= quote.trade_at
                    && execution.commission.currency == opening.currency
                    && !execution.delta.is_zero(),
                "invalid bond execution scope or chronology"
            );
            anyhow::ensure!(
                !execution.execution_id.is_empty()
                    && execution.execution_id.len() <= 480
                    && execution.execution_id.trim() == execution.execution_id
                    && !execution.execution_id.chars().any(char::is_control)
                    && ids.insert(&execution.execution_id)
                    && trades.insert((quote.instrument, &execution.trade_id)),
                "duplicate or invalid bond execution identity"
            );
            schedule.push((quote.trade_at, Boundary::Reserve(i)));
            schedule.push((quote.settlement_at, Boundary::Settle(i)));
        }
        schedule.sort_unstable_by(|(a, left), (b, right)| {
            let key = |boundary: &Boundary| match boundary {
                Boundary::Settle(i) => (0, executions[*i].execution_id.as_str()),
                Boundary::Reserve(i) => (4, executions[*i].execution_id.as_str()),
                _ => unreachable!("execution-only schedule"),
            };
            a.cmp(b).then_with(|| key(left).cmp(&key(right)))
        });
        Ok(Self {
            venue,
            account,
            currency: opening.currency,
            scope,
            opening,
            book,
            executions,
            coupons: Vec::new(),
            principals: Vec::new(),
            schedule,
            portfolio: RefCell::new(None),
            state: RefCell::new(State {
                next: 0,
                projection,
                pending: None,
                failed: false,
            }),
        })
    }

    /// Extend the same calendar with sourced coupons and principal repayments.
    /// All lifecycle events are staged in the existing financial projection.
    ///
    /// # Errors
    /// Returns an error if it encounters incomplete or ambiguous cutoff schedules, unsupported
    /// coupon types, duplicate identities, invalid publication clocks or principal terms.
    pub fn with_lifecycle(
        mut self,
        coupons: Vec<ScheduledBondCoupon>,
        mut principals: Vec<ScheduledBondPrincipal>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.state.borrow().next == 0 && self.coupons.is_empty() && self.principals.is_empty(),
            "lifecycle must be configured once before replay"
        );
        anyhow::ensure!(
            coupons.len() <= 2048 && principals.len() <= 2048,
            "bond lifecycle budget exceeded"
        );
        let mut ids = HashSet::new();
        let mut cutoffs = HashSet::new();

        for (i, coupon) in coupons.iter().enumerate() {
            let e = &coupon.entitlement;
            anyhow::ensure!(
                e.instrument.venue == self.venue
                    && e.kind == RightKind::Coupon
                    && !e.record_at.is_zero()
                    && e.record_at == e.ex_at
                    && e.record_at < e.payment_at
                    && coupon.available_at <= e.record_at
                    && e.title_complete_through == e.record_at
                    && e.amount_per_unit.is_some()
                    && e.unavailable_reason.is_none()
                    && e.funding.is_empty()
                    && !e.claim_id.is_empty()
                    && e.claim_id.len() <= 460
                    && ids.insert(e.claim_id.clone())
                    && cutoffs.insert((e.instrument, e.record_at)),
                "invalid or ambiguous scheduled coupon"
            );
            let terms = self.book.resolve(e.instrument, e.record_at, e.record_at)?;
            anyhow::ensure!(
                terms.id == e.terms_id
                    && terms.source_sha256 == coupon.source_sha256
                    && terms.money.currency == self.currency,
                "coupon publication mismatch"
            );
            self.schedule.push((e.record_at, Boundary::DetachCoupon(i)));
            self.schedule.push((e.payment_at, Boundary::PayCoupon(i)));
        }
        let mut principal_cutoffs = HashSet::new();

        for (i, principal) in principals.iter_mut().enumerate() {
            anyhow::ensure!(
                principal.instrument.venue == self.venue
                    && !principal.effective_at.is_zero()
                    && principal.available_at <= principal.effective_at
                    && !principal.action_id.is_empty()
                    && principal.action_id.len() <= 460
                    && ids.insert(principal.action_id.clone())
                    && !cutoffs.contains(&(principal.instrument, principal.effective_at))
                    && principal_cutoffs.insert((principal.instrument, principal.effective_at)),
                "invalid or duplicate principal schedule"
            );
            let terms = self.book.resolve(
                principal.instrument,
                principal.effective_at,
                principal.effective_at,
            )?;
            let old = self
                .book
                .get(&principal.previous_terms_id)
                .context("missing prior principal terms")?;
            anyhow::ensure!(
                terms.id == principal.terms_id
                    && terms.source_sha256 == principal.source_sha256
                    && terms.supersedes.as_ref() == Some(&old.id)
                    && old.instrument == principal.instrument
                    && old.available_at <= principal.effective_at
                    && old.money.currency == self.currency
                    && terms.money.currency == self.currency,
                "principal publication mismatch"
            );
            anyhow::ensure!(
                terms.is_bond_principal_reduction_from(old, principal.effective_at),
                "principal requires a consistent nominal reduction"
            );
            principal.payments.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            anyhow::ensure!(
                principal.payments.len() <= 2048
                    && principal.payments.windows(2).all(|p| p[0].0 != p[1].0)
                    && principal
                        .payments
                        .iter()
                        .all(|(_, m)| m.currency == self.currency && m.amount_nanos >= 0),
                "invalid principal payment inventory"
            );
            self.schedule
                .push((principal.effective_at, Boundary::Principal(i)));
        }
        anyhow::ensure!(
            self.schedule.len() <= 10_000,
            "bond deadline budget exceeded"
        );
        self.coupons = coupons;
        self.principals = principals;
        let executions = &self.executions;
        let coupons = &self.coupons;
        let principals = &self.principals;
        self.schedule.sort_unstable_by(|(a, left), (b, right)| {
            let key = |boundary: &Boundary| match boundary {
                Boundary::Settle(i) => (0, executions[*i].execution_id.as_str()),
                Boundary::DetachCoupon(i) => (1, coupons[*i].entitlement.claim_id.as_str()),
                Boundary::PayCoupon(i) => (2, coupons[*i].entitlement.claim_id.as_str()),
                Boundary::Principal(i) => (3, principals[*i].action_id.as_str()),
                Boundary::Reserve(i) => (4, executions[*i].execution_id.as_str()),
            };
            a.cmp(b).then_with(|| key(left).cmp(&key(right)))
        });
        Ok(self)
    }

    /// Committed coupon claim snapshot, separate from the position.
    #[must_use]
    pub fn claim(&self, id: &str) -> Option<FinancialClaim> {
        self.state.borrow().projection.claim(id).cloned()
    }

    /// Committed position snapshot, not a native execution-engine position.
    #[must_use]
    pub fn position(&self, id: &str) -> Option<FinancialPosition> {
        self.state.borrow().projection.position(id).cloned()
    }

    /// Number of committed trade/settlement boundaries.
    #[must_use]
    pub fn applied_count(&self) -> usize {
        self.state.borrow().next
    }

    /// Current exact reserved bond cash in nanounits.
    ///
    /// # Errors
    /// Returns an error if it encounters aggregate overflow.
    pub fn reserved_cash(&self) -> anyhow::Result<i128> {
        self.state
            .borrow()
            .projection
            .reserved_bond_cash(self.currency)
    }

    fn open_positions(
        &self,
        projection: &FinancialProjection,
        instrument: InstrumentId,
    ) -> BTreeMap<String, FinancialPosition> {
        self.executions
            .iter()
            .filter(|e| e.quote.instrument == instrument)
            .filter_map(|e| {
                projection
                    .position(&e.position_id)
                    .filter(|p| p.instrument() == instrument && p.quantity() > Decimal::ZERO)
                    .map(|p| (e.position_id.clone(), p.clone()))
            })
            .collect()
    }

    fn require_no_pending(&self, instrument: InstrumentId, at: UnixNanos) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self
                .executions
                .iter()
                .any(|e| e.quote.instrument == instrument
                    && e.quote.trade_at < at
                    && at < e.quote.settlement_at),
            "corporate action crosses unsettled bond trade"
        );
        Ok(())
    }

    fn check_coupon_titles(
        &self,
        projection: &FinancialProjection,
        e: &Entitlement,
    ) -> anyhow::Result<()> {
        self.require_no_pending(e.instrument, e.record_at)?;
        let expected: BTreeMap<_, _> = self
            .executions
            .iter()
            .filter(|x| {
                x.quote.instrument == e.instrument
                    && x.quote.trade_at < e.ex_at
                    && x.quote.settlement_at <= e.record_at
            })
            .map(|x| (x.trade_id.as_str(), x))
            .collect();
        anyhow::ensure!(
            expected.len() == e.titles.len(),
            "incomplete coupon title evidence"
        );
        let mut seen = HashSet::new();
        let mut totals: BTreeMap<String, (Decimal, i128)> = BTreeMap::new();

        for row in &e.titles {
            let execution = expected
                .get(row.title_id.as_str())
                .context("unknown coupon title movement")?;
            anyhow::ensure!(
                seen.insert(&row.title_id)
                    && row.position_id == execution.position_id
                    && row.quantity == execution.delta
                    && row.trade_at == execution.quote.trade_at
                    && row.settled_at == execution.quote.settlement_at,
                "coupon title differs from confirmed execution"
            );
            let total = totals.entry(row.position_id.clone()).or_default();
            total.0 = total
                .0
                .checked_add(row.quantity)
                .context("coupon title overflow")?;
            total.1 = total
                .1
                .checked_add(row.acquired_basis_nanos)
                .context("coupon basis overflow")?;
        }
        let open = self.open_positions(projection, e.instrument);
        for (id, (quantity, basis)) in &totals {
            if let Some(position) = open.get(id) {
                anyhow::ensure!(
                    *quantity == position.quantity() && *basis == position.accrued_basis(),
                    "coupon title/basis does not cover the full settled position"
                );
            } else {
                anyhow::ensure!(
                    quantity.is_zero() && *basis == 0,
                    "coupon title refers to closed position"
                );
            }
        }
        anyhow::ensure!(
            open.keys().all(|id| totals.contains_key(id)),
            "coupon omits an open position"
        );
        Ok(())
    }

    fn apply_action(
        &self,
        projection: &mut FinancialProjection,
        at: UnixNanos,
        event_id: String,
        source_sha256: String,
        action: FinancialAction,
    ) -> anyhow::Result<()> {
        let revision = projection.revision();
        let receipt = projection.apply(
            &self.book,
            FinancialEvent {
                scope: self.scope.clone(),
                event_id,
                source_sha256,
                effective_at: at,
                available_at: at,
                sequence: revision.checked_add(1).context("bond sequence overflow")?,
                expected_revision: revision,
                action,
            },
        )?;

        for effect in receipt.calculated_effects {
            anyhow::ensure!(
                effect.currency == self.currency,
                "non-RUB bond settlement effect"
            );
            native_money(effect)?;
        }
        Ok(())
    }

    fn stage(
        &self,
        state: &State,
        at: UnixNanos,
    ) -> anyhow::Result<(FinancialProjection, Money, usize)> {
        let mut next = state.projection.clone();
        let mut cursor = state.next;
        let before = next
            .balance(self.currency)
            .context("missing opening RUB cash")?;

        while let Some(&(deadline, boundary)) = self.schedule.get(cursor) {
            if deadline != at {
                break;
            }

            match boundary {
                Boundary::Reserve(index) | Boundary::Settle(index) => {
                    let settle = matches!(boundary, Boundary::Settle(_));
                    let execution = &self.executions[index];
                    let quote = execution.quote.clone();
                    let action = if settle {
                        anyhow::ensure!(
                            next.pending_bond(quote.instrument, &execution.trade_id)
                                .is_some(),
                            "scheduled settlement lacks retained execution"
                        );
                        FinancialAction::SettledBondFill {
                            position_id: execution.position_id.clone(),
                            trade_id: execution.trade_id.clone(),
                            quote,
                            delta: execution.delta,
                            commission: execution.commission,
                        }
                    } else {
                        FinancialAction::ReserveBondFill {
                            position_id: execution.position_id.clone(),
                            trade_id: execution.trade_id.clone(),
                            quote,
                            delta: execution.delta,
                            commission: execution.commission,
                        }
                    };
                    let suffix = if settle { "settle" } else { "reserve" };
                    self.apply_action(
                        &mut next,
                        at,
                        format!("{}:{suffix}", execution.execution_id),
                        execution.source_sha256.clone(),
                        action,
                    )?;
                }
                Boundary::DetachCoupon(index) => {
                    let coupon = &self.coupons[index];
                    let e = &coupon.entitlement;
                    self.check_coupon_titles(&next, e)?;
                    self.apply_action(
                        &mut next,
                        at,
                        format!("coupon:{}:detach", e.claim_id),
                        coupon.source_sha256.clone(),
                        FinancialAction::DetachRight(e.clone()),
                    )?;
                }
                Boundary::PayCoupon(index) => {
                    let coupon = &self.coupons[index];
                    let e = &coupon.entitlement;
                    let claim = next.claim(&e.claim_id).context("coupon not detached")?;
                    anyhow::ensure!(!claim.settled(), "coupon already settled");
                    let total = claim.outstanding().context("coupon amount unavailable")?;
                    self.apply_action(
                        &mut next,
                        at,
                        format!("coupon:{}:pay", e.claim_id),
                        coupon.source_sha256.clone(),
                        FinancialAction::PayRight(ClaimPayment {
                            claim_id: e.claim_id.clone(),
                            instrument: e.instrument,
                            kind: RightKind::Coupon,
                            total,
                            paid: total,
                            tax: 0,
                            final_payment: true,
                            supersedes: None,
                            funding: vec![],
                        }),
                    )?;
                }
                Boundary::Principal(index) => {
                    let principal = &self.principals[index];
                    self.require_no_pending(principal.instrument, at)?;
                    let open = self.open_positions(&next, principal.instrument);
                    anyhow::ensure!(
                        open.len() == principal.payments.len()
                            && principal
                                .payments
                                .iter()
                                .all(|(id, _)| open.contains_key(id)),
                        "principal payment inventory does not cover open positions"
                    );

                    for (ordinal, (id, paid)) in principal.payments.iter().enumerate() {
                        self.apply_action(
                            &mut next,
                            at,
                            format!("principal:{}:{ordinal}", principal.action_id),
                            principal.source_sha256.clone(),
                            FinancialAction::Principal {
                                position_id: id.clone(),
                                instrument: principal.instrument,
                                previous_terms_id: principal.previous_terms_id.clone(),
                                terms_id: principal.terms_id.clone(),
                                paid: *paid,
                            },
                        )?;
                    }
                }
            }
            cursor += 1;
        }
        anyhow::ensure!(cursor > state.next, "no scheduled bond boundary");
        let after = next
            .balance(self.currency)
            .context("missing settled RUB cash")?;
        let change = after
            .checked_sub(before)
            .context("bond batch cash overflow")?;
        native_money(ExactMoney {
            currency: self.currency,
            amount_nanos: after,
        })?;
        let money = native_money(ExactMoney {
            currency: self.currency,
            amount_nanos: change,
        })?;
        Ok((next, money, cursor))
    }
}

impl SimulationModule for DatedBondSettlementModule {
    fn prepare_portfolio(
        &self,
        portfolio: &Portfolio,
        _start: UnixNanos,
        _end: UnixNanos,
        _streaming: bool,
    ) -> anyhow::Result<()> {
        portfolio.register_bond_position_account(self.account)?;
        portfolio.sync_mixed_positions(self.account, &self.state.borrow().projection)?;
        *self.portfolio.borrow_mut() = Some(portfolio.clone_shallow());
        Ok(())
    }

    fn scheduled_deadlines(&self) -> Vec<UnixNanos> {
        let mut deadlines: Vec<_> = self.schedule.iter().map(|(at, _)| *at).collect();
        deadlines.dedup();
        deadlines
    }

    fn pre_process(&self, _: &Data) -> anyhow::Result<()> {
        Ok(())
    }

    fn process(
        &self,
        ts_now: UnixNanos,
        ctx: &ExchangeContext,
    ) -> anyhow::Result<SimulationModuleResult> {
        anyhow::ensure!(ctx.venue == self.venue, "bond schedule venue mismatch");
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "bond acknowledgement unresolved"
        );
        // No native fills are permitted on this dedicated account, including
        // closed orders/positions: otherwise ownership and cash could be doubled.
        anyhow::ensure!(
            ctx.cache
                .orders(None, None, None, Some(&self.account), None)
                .is_empty()
                && ctx
                    .cache
                    .positions(None, None, None, Some(&self.account), None)
                    .is_empty(),
            "bond schedule requires isolated account without native execution"
        );
        let account = ctx
            .cache
            .account_for_venue(&ctx.venue)
            .context("bond schedule account missing")?;
        anyhow::ensure!(
            Account::id(&*account) == self.account && Account::is_cash_account(&*account),
            "bond schedule account identity/type mismatch"
        );
        let balance = account
            .balance(Some(self.currency))
            .context("missing native RUB wallet")?;
        let expected = native_money(ExactMoney {
            currency: self.currency,
            amount_nanos: state
                .projection
                .balance(self.currency)
                .context("missing projected wallet")?,
        })?;
        anyhow::ensure!(
            balance.total == expected && balance.free == expected,
            "native bond wallet drift or external lock"
        );
        let Some(&(at, _)) = self.schedule.get(state.next) else {
            return Ok(SimulationModuleResult::NotReady);
        };
        anyhow::ensure!(ts_now <= at, "missed scheduled bond deadline");
        if ts_now < at {
            return Ok(SimulationModuleResult::NotReady);
        }
        let (next, money, cursor) = self.stage(&state, at)?;
        let total = balance
            .total
            .checked_add(money)
            .context("bond native total overflow")?;
        let free = balance
            .free
            .checked_add(money)
            .context("bond native free overflow")?;
        anyhow::ensure!(
            !total.is_negative() && !free.is_negative(),
            "bond native cash insufficient"
        );
        state.pending = Some((next, cursor));
        Ok(SimulationModuleResult::Completed(
            if money.as_decimal().is_zero() {
                vec![]
            } else {
                vec![money]
            },
        ))
    }

    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        let Some((next, cursor)) = state.pending.take() else {
            state.failed = true;
            anyhow::bail!("unexpected bond settlement acknowledgement");
        };
        let no_change = next.balance(self.currency) == state.projection.balance(self.currency);
        if state.failed
            || (no_change && !outcomes.is_empty())
            || (!no_change && outcomes != [AccountAdjustmentOutcome::Applied])
        {
            state.failed = true;
            anyhow::bail!("bond cash application failed; reset required");
        }
        state.projection = next;
        state.next = cursor;
        if let Some(portfolio) = self.portfolio.borrow().as_ref()
            && let Err(e) = portfolio.sync_mixed_positions(self.account, &state.projection)
        {
            state.failed = true;
            return Err(
                e.context("bond position sync failed after acknowledgement; reset required")
            );
        }
        Ok(())
    }

    fn log_diagnostics(&self) -> anyhow::Result<()> {
        let state = self.state.borrow();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "unresolved bond settlement acknowledgement"
        );
        log::info!(
            "Bond replay: {} of {} boundaries processed",
            state.next,
            self.schedule.len()
        );
        Ok(())
    }

    fn reset(&self) -> anyhow::Result<()> {
        let projection = FinancialProjection::new(
            self.scope.clone(),
            CashAuthority::Calculated,
            vec![self.opening],
        )?;
        self.portfolio.borrow_mut().take();
        *self.state.borrow_mut() = State {
            next: 0,
            projection,
            pending: None,
            failed: false,
        };
        Ok(())
    }
}

#[derive(Clone)]
enum Replay {
    Orders(Box<BondReplayDepth>),
    Quotes(Box<BondQuoteReplay>),
}

impl Replay {
    fn book(&self) -> &OrderBook {
        match self {
            Self::Orders(depth) => depth.book(),
            Self::Quotes(depth) => depth.book(),
        }
    }

    fn last_available(&self) -> Option<UnixNanos> {
        match self {
            Self::Orders(depth) => depth.last_available(),
            Self::Quotes(depth) => depth.last_available(),
        }
    }

    fn orders(&mut self) -> anyhow::Result<&mut BondReplayDepth> {
        match self {
            Self::Orders(depth) => Ok(depth),
            Self::Quotes(_) => anyhow::bail!("order deltas cannot drive an L1 bond route"),
        }
    }
}

/// Runtime financial bond lane for an isolated simulated account.
/// Registered strategy routes can match against either L1 quotes or L3 orders.
pub struct DynamicBondSettlementModule {
    venue: Venue,
    account: AccountId,
    opening: ExactMoney,
    scope: FinancialScope,
    book: TermsBook,
    clock: Rc<RefCell<dyn Clock>>,
    state: RefCell<DynamicState>,
    portfolio: RefCell<Option<Portfolio>>,
    equity_sampling: Option<BondEquitySampling>,
    native_order_cache: RefCell<Option<Rc<RefCell<Cache>>>>,
    replay_depth: RefCell<Option<Replay>>,
    automatic_replay: RefCell<
        Option<(
            BondCommandLane,
            Rc<dyn super::bond_strategy_route::BondStrategyEvidence>,
        )>,
    >,
    last_automatic_match: std::cell::Cell<Option<UnixNanos>>,
}

const UTC_DAY_NS: u64 = 86_400_000_000_000;
const MAX_EQUITY_SAMPLES: usize = 10_000;

struct BondEquitySampling {
    marks: BTreeMap<InstrumentId, Vec<BondMark>>,
    max_age_ns: u64,
    schedule: RefCell<BondSampleSchedule>,
}

#[derive(Default)]
struct BondSampleSchedule {
    start: Option<UnixNanos>,
    deadlines: Vec<UnixNanos>,
    next: usize,
    opened: bool,
}

impl BondEquitySampling {
    fn new(
        venue: Venue,
        currency: Currency,
        book: &TermsBook,
        marks: Vec<BondMark>,
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            marks.len() <= 1_000_000,
            "bond mark inventory limit exceeded"
        );
        let mut index: BTreeMap<InstrumentId, Vec<BondMark>> = BTreeMap::new();

        for mark in marks {
            let quote = &mark.quote;
            anyhow::ensure!(
                mark.bond.id().venue == venue
                    && mark.bond.currency() == currency
                    && quote.instrument == mark.bond.id()
                    && quote.trade_at == quote.settlement_at
                    && quote.available_at <= quote.trade_at,
                "invalid bond sampling mark scope or clock"
            );
            mark.bond
                .consideration(book, quote, Decimal::ONE, QuantityUnit::Native)?;
            index.entry(quote.instrument).or_default().push(mark);
        }

        for series in index.values_mut() {
            series.sort_unstable_by_key(|mark| mark.quote.trade_at);
            anyhow::ensure!(
                series
                    .windows(2)
                    .all(|pair| pair[0].quote.trade_at < pair[1].quote.trade_at),
                "duplicate bond valuation timestamp"
            );
        }
        Ok(Self {
            marks: index,
            max_age_ns,
            schedule: RefCell::new(BondSampleSchedule::default()),
        })
    }

    fn prepare(&self, start: UnixNanos, end: UnixNanos) -> anyhow::Result<()> {
        anyhow::ensure!(
            !start.is_zero() && start < end,
            "bond sampling requires a nonempty explicit run window"
        );
        let mut deadlines = Vec::new();
        let first = start.as_u64() - start.as_u64() % UTC_DAY_NS;
        let mut next = first.checked_add(UTC_DAY_NS);
        while let Some(at) = next.filter(|at| *at < end.as_u64()) {
            anyhow::ensure!(
                deadlines.len() < MAX_EQUITY_SAMPLES - 1,
                "bond equity sampling budget exceeded"
            );
            deadlines.push(UnixNanos::from(at));
            next = at.checked_add(UTC_DAY_NS);
        }
        deadlines.push(end);
        *self.schedule.borrow_mut() = BondSampleSchedule {
            start: Some(start),
            deadlines,
            next: 0,
            opened: false,
        };
        Ok(())
    }

    fn marks_at(
        &self,
        projection: &FinancialProjection,
        at: UnixNanos,
    ) -> anyhow::Result<Vec<BondMark>> {
        let instruments: BTreeSet<_> = projection
            .positions()
            .filter(|(_, position)| !position.quantity().is_zero())
            .map(|(_, position)| position.instrument())
            .chain(
                projection
                    .pending_bond_fills()
                    .map(|fill| fill.quote.instrument),
            )
            .collect();
        instruments
            .into_iter()
            .map(|instrument| {
                let series = self
                    .marks
                    .get(&instrument)
                    .context("missing bond mark series")?;
                let past = series.partition_point(|mark| mark.quote.trade_at <= at);
                let mark = past
                    .checked_sub(1)
                    .and_then(|i| series.get(i))
                    .context("no visible bond mark at sampling timestamp")?;
                anyhow::ensure!(
                    at.as_u64() - mark.quote.trade_at.as_u64() <= self.max_age_ns,
                    "bond sampling mark is stale"
                );
                Ok(mark.clone())
            })
            .collect()
    }
}

struct DynamicState {
    projection: FinancialProjection,
    pending: Option<(FinancialProjection, bool)>,
    failed: bool,
}

impl Debug for DynamicBondSettlementModule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(DynamicBondSettlementModule))
            .field("venue", &self.venue)
            .field("account", &self.account)
            .finish_non_exhaustive()
    }
}

impl DynamicBondSettlementModule {
    /// Constructs an empty, isolated RUB projection driven by the supplied
    /// `BacktestEngine` clock. All executions must be independently sourced.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid scope, opening cash or dated terms.
    pub fn new(
        venue: Venue,
        account: AccountId,
        dataset: String,
        opening: ExactMoney,
        terms: Vec<DatedTerms>,
        clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            opening.currency.code.as_str() == "RUB" && opening.amount_nanos >= 0,
            "nonnegative RUB opening cash required"
        );
        native_money(opening)?;
        let scope = FinancialScope {
            dataset,
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![opening])?;
        Ok(Self {
            venue,
            account,
            opening,
            scope,
            book: TermsBook::new(terms)?,
            clock,
            state: RefCell::new(DynamicState {
                projection,
                pending: None,
                failed: false,
            }),
            portfolio: RefCell::new(None),
            equity_sampling: None,
            native_order_cache: RefCell::new(None),
            replay_depth: RefCell::new(None),
            automatic_replay: RefCell::new(None),
            last_automatic_match: std::cell::Cell::new(None),
        })
    }

    /// Opt in to automatic native portfolio sampling at opening, UTC day
    /// boundaries and the configured run end. The caller supplies authenticated
    /// historical marks; only observations visible at each sample may be used.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid or duplicate marks, or configuration after
    /// trading starts.
    pub fn with_equity_sampling(
        mut self,
        marks: Vec<BondMark>,
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.state.borrow().projection.revision() == 0 && self.equity_sampling.is_none(),
            "configure bond equity sampling before commands"
        );
        self.equity_sampling = Some(BondEquitySampling::new(
            self.venue,
            self.opening.currency,
            &self.book,
            marks,
            max_age_ns,
        )?);
        Ok(self)
    }

    // Synchronize trade-date quantities before publishing order events. Cash
    // and title continue to move only on the settlement ledger.
    fn sync_positions(&self, state: &mut DynamicState) -> anyhow::Result<()> {
        if let Some(portfolio) = self.portfolio.borrow().as_ref()
            && let Err(e) = portfolio.sync_mixed_positions(self.account, &state.projection)
        {
            state.failed = true;
            return Err(e.context("bond position sync failed after commit; reset required"));
        }
        Ok(())
    }

    fn check_sampling_command_clock(&self, now: UnixNanos) -> anyhow::Result<()> {
        if let Some(sampling) = &self.equity_sampling {
            let schedule = sampling.schedule.borrow();
            anyhow::ensure!(schedule.opened, "record opening bond equity before trading");
            anyhow::ensure!(
                schedule.next == 0 || schedule.deadlines[schedule.next - 1] < now,
                "cannot mutate bond ledger after sampling this timestamp"
            );
            anyhow::ensure!(
                schedule.deadlines.last().is_some_and(|end| now <= *end),
                "bond command beyond sampling window"
            );
        }
        Ok(())
    }

    /// Attach the native order-state cache for a single explicit strategy lane.
    /// All trading economics remain in this module.
    ///
    /// # Errors
    /// Returns an error if it encounters wrong scope, existing trading state or incompatible
    /// cache.
    pub(crate) fn attach_native_order_cache(
        &self,
        lane: &BondCommandLane,
        bond: &Bond,
        cache: Rc<RefCell<Cache>>,
    ) -> anyhow::Result<AccountId> {
        anyhow::ensure!(
            lane.scope == self.scope
                && bond.id().venue == self.venue
                && bond.currency() == self.opening.currency
                && self.state.borrow().projection.revision() == 0
                && self.native_order_cache.borrow().is_none(),
            "invalid native bond mirror registration"
        );
        {
            let mut cache_ref = cache.borrow_mut();
            anyhow::ensure!(
                cache_ref.is_isolated_bond_account(&self.account),
                "bond cache is not isolated"
            );
            anyhow::ensure!(
                cache_ref.instrument(&bond.id()).is_none_or(
                    |current| matches!(current, InstrumentAny::Bond(value) if value == bond)
                ),
                "bond definition collides with cached instrument"
            );
            cache_ref.add_bond_definition(bond.clone(), &self.book)?;
        }
        *self.native_order_cache.borrow_mut() = Some(cache);

        Ok(self.account)
    }

    pub(crate) fn enable_registered_replay(
        &self,
        bond: &Bond,
        quotes: bool,
        lane: BondCommandLane,
        evidence: Rc<dyn super::bond_strategy_route::BondStrategyEvidence>,
    ) {
        *self.replay_depth.borrow_mut() = Some(if quotes {
            Replay::Quotes(Box::new(BondQuoteReplay::new(bond.clone())))
        } else {
            Replay::Orders(Box::new(BondReplayDepth::new(bond.id())))
        });

        if evidence.automatic_execution_enabled() {
            *self.automatic_replay.borrow_mut() = Some((lane, evidence));
        }
    }

    /// Run one deterministic matching pass after all source records at this
    /// timestamp and due financial deadlines have been processed. Evidence
    /// providers can decline an execution; no quote or fee is invented.
    pub(crate) fn match_automatic_replay(&self, now: UnixNanos) -> anyhow::Result<()> {
        const MAX_SLICES_PER_ORDER: usize = 64;

        use nautilus_model::{
            enums::OrderSide,
            identifiers::{ClientId, StrategyId, TraderId},
            types::Price,
        };

        use super::bond_strategy_route::BondExecutionCandidate;
        let Some((lane, evidence)) = self.automatic_replay.borrow().clone() else {
            return Ok(());
        };

        if self.last_automatic_match.get() == Some(now) {
            return Ok(());
        }
        let (instrument, quotes) = {
            let slot = self.replay_depth.borrow();
            let depth = slot.as_ref().context("missing automatic bond replay")?;
            if depth.last_available() != Some(now) {
                return Ok(());
            }
            (
                depth.book().instrument_id,
                matches!(depth, Replay::Quotes(_)),
            )
        };
        anyhow::ensure!(
            self.clock.borrow().timestamp_ns() == now,
            "automatic bond match clock mismatch"
        );
        self.last_automatic_match.set(Some(now));
        let mut candidates = {
            let state = self.state.borrow();
            anyhow::ensure!(
                !state.failed && state.pending.is_none(),
                "bond acknowledgement unresolved"
            );
            state
                .projection
                .reserved_bond_orders()
                // As in the live simulator, an L1 update can only fill orders
                // already working before the quote reached the strategy.
                .filter(|(_, order)| {
                    order.bond.id() == instrument && (!quotes || order.limit.trade_at < now)
                })
                .map(|(key, order)| {
                    let owner: (
                        TraderId,
                        StrategyId,
                        Option<ClientId>,
                        InstrumentId,
                        ClientOrderId,
                    ) = serde_json::from_str(key)
                        .context("invalid automatic bond order identity")?;
                    anyhow::ensure!(
                        (owner.0, owner.1, owner.2, owner.3)
                            == (lane.trader_id, lane.strategy_id, lane.client_id, instrument),
                        "automatic bond order ownership mismatch"
                    );
                    Ok((
                        key.to_owned(),
                        owner.4,
                        order.delta > Decimal::ZERO,
                        order.limit.clean_percent,
                        order.reservation_sequence,
                    ))
                })
                .collect::<anyhow::Result<Vec<_>>>()?
        };
        // Buy and sell sides consume disjoint liquidity. Within each side,
        // aggressive prices precede less aggressive prices, then admission FIFO.
        candidates.sort_unstable_by(|a, b| {
            b.2.cmp(&a.2)
                .then_with(|| if a.2 { b.3.cmp(&a.3) } else { a.3.cmp(&b.3) })
                .then_with(|| a.4.cmp(&b.4))
                .then_with(|| a.0.cmp(&b.0))
        });
        let allow_partial = evidence.partial_execution_enabled();
        // Bound per-order work at a timestamp. Every successful slice consumes
        // a price level or completes the order. Residual orders remain open.
        for (key, client_order_id, _, _, sequence) in candidates {
            for _ in 0..MAX_SLICES_PER_ORDER {
                let Some(order) = self
                    .state
                    .borrow()
                    .projection
                    .reserved_bond_order(&key)
                    .cloned()
                else {
                    break;
                };
                // Replacements made by a fill callback lose this queue slot.
                if order.reservation_sequence != sequence {
                    break;
                }
                let (price, quantity): (Price, Decimal) = {
                    let slot = self.replay_depth.borrow();
                    let depth = slot
                        .as_ref()
                        .context("missing automatic bond depth")?
                        .book();

                    if let (Some(bid), Some(ask)) = (depth.best_bid_price(), depth.best_ask_price())
                    {
                        anyhow::ensure!(bid < ask, "locked or crossed automatic bond depth");
                    }
                    let side = if order.delta > Decimal::ZERO {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    };
                    let best = if side == OrderSide::Buy {
                        depth.best_ask_price()
                    } else {
                        depth.best_bid_price()
                    };
                    let Some(price) = best else {
                        break;
                    };
                    let limit = order.limit.clean_percent;
                    if (side == OrderSide::Buy && price.as_decimal() > limit)
                        || (side == OrderSide::Sell && price.as_decimal() < limit)
                    {
                        break;
                    }
                    // Sum only up to the requested amount; do not aggregate into
                    // a native Quantity that may overflow on deep books.
                    let remaining = order.delta.abs();
                    let mut available = Decimal::ZERO;

                    for resting in depth.get_orders_at_level(price, side) {
                        anyhow::ensure!(
                            resting.size.is_positive()
                                && resting.size.as_decimal().fract().is_zero(),
                            "invalid automatic bond depth size"
                        );
                        available = available
                            .checked_add(resting.size.as_decimal().min(remaining - available))
                            .context("automatic bond depth overflow")?;

                        if available == remaining {
                            break;
                        }
                    }

                    if !allow_partial && available < remaining {
                        break;
                    }
                    let lot = order.bond.lot_size();
                    let quantity =
                        available - available.checked_rem(lot).context("invalid bond lot")?;

                    if quantity.is_zero() {
                        break;
                    }
                    (price, quantity)
                };
                let candidate = BondExecutionCandidate {
                    instrument,
                    client_order_id,
                    reservation: &order,
                    clean_price: price,
                    quantity,
                    now,
                };
                let Some(execution) = evidence.execution(&candidate)? else {
                    break;
                };
                anyhow::ensure!(
                    execution.instrument == instrument
                        && execution.client_order_id == client_order_id
                        && execution.quote.clean_percent == price.as_decimal(),
                    "automatic bond evidence differs from candidate"
                );
                let partial = quantity < order.delta.abs();
                let result = if partial {
                    self.match_registered_partial(&lane, execution, quantity)?
                } else {
                    self.match_registered_replay(&lane, execution)?
                };

                if result.is_none() || !partial {
                    break;
                }
            }
        }
        Ok(())
    }

    fn mirror_order_notifications(
        &self,
        notifications: &[super::bond_order_notifications::BondOrderNotification],
    ) -> anyhow::Result<bool> {
        let cache = self.native_order_cache.borrow();
        let Some(cache) = cache.as_ref() else {
            return Ok(false);
        };
        let events: Vec<_> = notifications
            .iter()
            .map(|notification| notification.event.clone())
            .collect();
        let mut cache = cache.try_borrow_mut()?;
        cache.apply_bond_order_observations(self.account, &events)?;
        super::dated_position::publish(&mut cache, &events)?;
        Ok(true)
    }

    fn publish_native_notifications(
        notifications: &[super::bond_order_notifications::BondOrderNotification],
    ) {
        for notification in notifications {
            let event = &notification.event;
            let topic = msgbus::switchboard::get_event_order_topic(event.strategy_id());
            msgbus::publish_order_event(topic, event);
        }
    }

    fn native_command_clock(
        &self,
        lane: &BondCommandLane,
        state: &DynamicState,
        now: UnixNanos,
        source_sha256: String,
    ) -> anyhow::Result<BondCommandClock> {
        anyhow::ensure!(
            lane.scope == self.scope && !state.failed && state.pending.is_none(),
            "native bond command outside lane or acknowledgement unresolved"
        );
        self.check_sampling_command_clock(now)?;
        BondCommandClock::next(&state.projection, now, source_sha256)
    }

    fn one_native_notification(
        &self,
        staged: &FinancialProjection,
        prior: u64,
    ) -> anyhow::Result<super::bond_order_notifications::BondOrderNotification> {
        let mut events =
            super::bond_order_notifications::reconstruct(staged, &self.book, self.account, prior)?;
        anyhow::ensure!(
            events.len() == 1,
            "expected exactly one native bond notification"
        );
        events.pop().context("missing native bond notification")
    }

    /// Admit a standard `SubmitOrder` directly to the isolated bond ledger.
    /// The native risk engine enforces its monetary order limit, active state,
    /// account reconciliation and submission-rate budget after financial staging.
    /// No generic immediate-fill order is inserted into the cache.
    ///
    /// # Errors
    /// Returns an error if it encounters unsupported command, wrong scope, insufficient
    /// collateral, invalid financial evidence or failed native risk admission.
    #[expect(clippy::too_many_arguments)]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "keeps the existing native bond submission API for quote evidence"
    )]
    pub fn submit_native_order(
        &self,
        risk: &mut RiskEngine,
        lane: &BondCommandLane,
        command: &SubmitOrder,
        bond: &Bond,
        quote: PublishedBondQuote,
        fee_bound: ExactMoney,
        source_sha256: String,
    ) -> anyhow::Result<super::bond_order_notifications::BondOrderNotification> {
        self.submit_scheduled_order(
            risk,
            lane,
            command,
            bond,
            &quote,
            fee_bound,
            source_sha256,
            None,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn submit_scheduled_order(
        &self,
        risk: &mut RiskEngine,
        lane: &BondCommandLane,
        command: &SubmitOrder,
        bond: &Bond,
        quote: &PublishedBondQuote,
        fee_bound: ExactMoney,
        source_sha256: String,
        schedule: Option<&BondDaySchedule>,
    ) -> anyhow::Result<super::bond_order_notifications::BondOrderNotification> {
        anyhow::ensure!(
            Rc::ptr_eq(risk.clock(), &self.clock)
                && bond.id().venue == self.venue
                && bond.currency() == self.opening.currency,
            "native bond risk clock or instrument mismatch"
        );
        let now = self.clock.borrow().timestamp_ns();
        let mut state = self.state.borrow_mut();
        let clock = self.native_command_clock(lane, &state, now, source_sha256)?;

        let resolved = if let Some(cache) = self.native_order_cache.borrow().as_ref() {
            let cache = cache.borrow();
            let mut resolved = lane.resolve_cached_submit(&cache, command, now)?;
            if resolved.position_id.is_none() {
                resolved.position_id = Some(cache.dated_netting_position(&resolved)?);
            }
            Some(resolved)
        } else {
            None
        };
        let command = resolved.as_ref().unwrap_or(command);
        let event = lane.submit_event_with_schedule(
            command,
            bond,
            &self.book,
            quote.clone(),
            fee_bound,
            &clock,
            schedule,
        )?;
        let mut staged = state.projection.clone();
        let receipt = staged.apply(&self.book, event)?;
        anyhow::ensure!(
            receipt.calculated_effects.is_empty() && !receipt.cash_applied,
            "native bond submit unexpectedly posts cash"
        );
        let notification = self.one_native_notification(&staged, clock.expected_revision)?;
        risk.admit_bond_submit(
            self.account,
            &state.projection,
            command,
            bond,
            &self.book,
            quote,
            fee_bound,
        )?;
        let mut notifications = Vec::with_capacity(2);
        if let Some(cache) = self.native_order_cache.borrow().as_ref()
            && let Some(event) = cache
                .try_borrow()?
                .bond_release_submission(&notification.event)
        {
            notifications.push(super::bond_order_notifications::BondOrderNotification {
                event,
                ..notification.clone()
            });
        }
        notifications.push(notification.clone());
        let mirrored = self.mirror_order_notifications(&notifications)?;
        state.projection = staged;
        self.sync_positions(&mut state)?;
        drop(state);

        if mirrored {
            Self::publish_native_notifications(&notifications);
        }
        Ok(notification)
    }

    pub(crate) fn submit_native_list(
        &self,
        risk: &mut RiskEngine,
        lane: &BondCommandLane,
        evidence: &dyn super::bond_strategy_route::BondStrategyEvidence,
        command: &SubmitOrderList,
    ) -> anyhow::Result<()> {
        let mut state = self.state.try_borrow_mut()?;
        anyhow::ensure!(
            Rc::ptr_eq(risk.clock(), &self.clock)
                && lane.scope == self.scope
                && !state.failed
                && state.pending.is_none()
                && command.instrument_id.venue == self.venue,
            "native bond list outside active venue"
        );
        self.check_sampling_command_clock(self.clock.borrow().timestamp_ns())?;
        let events = risk.reserve_bond_list(
            self.account,
            &mut state.projection,
            lane,
            &self.book,
            evidence,
            command,
        )?;
        self.sync_positions(&mut state)?;
        drop(state);
        nautilus_common::messages::execution::bond::publish_bond_observations(&events);
        Ok(())
    }

    pub(crate) fn modify_native_orders(
        &self,
        risk: &mut RiskEngine,
        lane: &BondCommandLane,
        evidence: &dyn super::bond_strategy_route::BondStrategyEvidence,
        changes: &[ModifyOrder],
    ) -> anyhow::Result<()> {
        let mut state = self.state.try_borrow_mut()?;
        anyhow::ensure!(
            Rc::ptr_eq(risk.clock(), &self.clock)
                && lane.scope == self.scope
                && !state.failed
                && state.pending.is_none()
                && changes
                    .iter()
                    .all(|change| change.instrument_id.venue == self.venue),
            "native bond modification outside active venue"
        );
        self.check_sampling_command_clock(self.clock.borrow().timestamp_ns())?;
        let events = risk.modify_bond_reservations(
            self.account,
            &mut state.projection,
            lane,
            &self.book,
            evidence,
            changes,
        )?;
        self.sync_positions(&mut state)?;
        drop(state);
        nautilus_common::messages::execution::bond::publish_bond_observations(&events);
        Ok(())
    }

    /// Cancel a reserved native bond order, including when trading is halted.
    /// An optional venue order ID must match the deterministic accepted ID.
    ///
    /// # Errors
    /// Returns an error if it encounters an unknown or mismatched order, expired command or
    /// invalid evidence.
    pub fn cancel_native_order(
        &self,
        lane: &BondCommandLane,
        command: &CancelOrder,
        source_sha256: String,
    ) -> anyhow::Result<super::bond_order_notifications::BondOrderNotification> {
        anyhow::ensure!(
            command.instrument_id.venue == self.venue,
            "native bond cancel outside venue"
        );
        let now = self.clock.borrow().timestamp_ns();
        let mut state = self.state.borrow_mut();
        let clock = self.native_command_clock(lane, &state, now, source_sha256)?;
        let order_id = lane.financial_order_id(command.instrument_id, command.client_order_id)?;
        if let Some(venue_order) = command.venue_order_id {
            anyhow::ensure!(
                venue_order
                    == super::bond_order_notifications::native_venue_order_id(
                        &self.scope,
                        &order_id
                    )?,
                "native bond cancellation venue order ID mismatch"
            );
        }
        let mut command = command.clone();
        command.venue_order_id = None;
        let event = lane.cancel_event(&command, &clock)?;
        let mut staged = state.projection.clone();
        let receipt = staged.apply(&self.book, event)?;
        anyhow::ensure!(
            receipt.calculated_effects.is_empty() && !receipt.cash_applied,
            "native bond cancel unexpectedly posts cash"
        );
        let notification = self.one_native_notification(&staged, clock.expected_revision)?;
        let mirrored = self.mirror_order_notifications(std::slice::from_ref(&notification))?;
        state.projection = staged;
        self.sync_positions(&mut state)?;
        drop(state);

        if mirrored {
            Self::publish_native_notifications(std::slice::from_ref(&notification));
        }
        Ok(notification)
    }

    /// Match a typed native order against an exclusively owned L3 simulation
    /// book. Stage the book, financial transition and notification together.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent scope/evidence, invalid quote or
    /// unsupported fill. Insufficient single-price liquidity returns None without changes.
    pub fn match_native_order(
        &self,
        lane: &BondCommandLane,
        depth: &mut OrderBook,
        execution: NativeBondExecution,
    ) -> anyhow::Result<Option<super::bond_order_notifications::BondOrderNotification>> {
        anyhow::ensure!(
            self.replay_depth.borrow().is_none(),
            "registered bond replay requires its owned depth"
        );
        anyhow::ensure!(
            execution.instrument.venue == self.venue && execution.instrument == depth.instrument_id,
            "native bond match outside venue/instrument"
        );
        let now = self.clock.borrow().timestamp_ns();
        let mut state = self.state.borrow_mut();
        let clock = self.native_command_clock(lane, &state, now, execution.source_sha256)?;
        let event = lane.execution_event(
            execution.command_id,
            execution.instrument,
            execution.client_order_id,
            execution.trade_id,
            execution.quote,
            execution.commission,
            &clock,
        )?;
        let mut staged = state.projection.clone();
        let mut staged_depth = depth.clone();
        let Some(_) = nautilus_execution::matching_engine::bond::execute_reserved_limit(
            &mut staged_depth,
            &mut staged,
            &self.book,
            event,
            now,
            execution.max_age_ns,
        )?
        else {
            return Ok(None);
        };
        let notification = self.one_native_notification(&staged, clock.expected_revision)?;
        let mirrored = self.mirror_order_notifications(std::slice::from_ref(&notification))?;
        state.projection = staged;
        self.sync_positions(&mut state)?;
        *depth = staged_depth;
        drop(state);

        if mirrored {
            Self::publish_native_notifications(std::slice::from_ref(&notification));
        }
        Ok(Some(notification))
    }

    pub(crate) fn apply_replay_quote(&self, tick: &QuoteTick) -> anyhow::Result<()> {
        let mut slot = self.replay_depth.borrow_mut();
        let Some(Replay::Quotes(depth)) = slot.as_mut() else {
            anyhow::bail!("quote ticks cannot drive an L3 bond route");
        };
        depth.apply_quote(tick, self.clock.borrow().timestamp_ns())
    }

    /// Route native L3 market data into the module-owned executable depth.
    /// No financial event is generated from a market-data observation alone.
    pub(crate) fn apply_replay_delta(&self, delta: &OrderBookDelta) -> anyhow::Result<()> {
        let now = self.clock.borrow().timestamp_ns();
        self.replay_depth
            .borrow_mut()
            .as_mut()
            .context("missing registered bond replay")?
            .orders()?
            .apply_delta(delta, now)
    }

    /// Apply a complete source batch atomically. Individual records must still
    /// obey the strict source sequencing contract of `BondReplayDepth`.
    pub(crate) fn apply_replay_deltas(&self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        let now = self.clock.borrow().timestamp_ns();
        let mut slot = self.replay_depth.borrow_mut();
        let depth = slot
            .as_mut()
            .context("missing registered bond replay")?
            .orders()?;
        anyhow::ensure!(
            deltas.instrument_id == depth.book().instrument_id
                && !deltas.deltas.is_empty()
                && deltas.ts_init <= now,
            "invalid bond replay batch"
        );
        let mut staged = depth.clone();
        for delta in &deltas.deltas {
            staged.apply_delta(delta, now)?;
        }
        *depth = staged;
        Ok(())
    }

    /// Inspect the current executable depth without exposing mutable book access.
    /// # Errors
    /// Returns an error if no strategy route has been registered.
    pub fn replay_book(&self) -> anyhow::Result<OrderBook> {
        Ok(self
            .replay_depth
            .borrow()
            .as_ref()
            .context("missing registered bond replay")?
            .book()
            .clone())
    }

    /// Execute using market data already routed through `BacktestEngine`.
    /// # Errors
    /// Returns an error if it encounters missing depth, inconsistent evidence or financial
    /// admission errors.
    pub fn match_registered_replay(
        &self,
        lane: &BondCommandLane,
        execution: NativeBondExecution,
    ) -> anyhow::Result<Option<super::bond_order_notifications::BondOrderNotification>> {
        self.match_registered_replay_quantity(lane, execution, None)
    }

    /// Execute a strictly smaller, independently evidenced quantity at a single price.
    /// The order's remaining quantity and unused fee ceiling stay reserved.
    /// # Errors
    /// Returns an error if it encounters invalid quantities, missing depth, inconsistent evidence
    /// or collateral.
    pub fn match_registered_partial(
        &self,
        lane: &BondCommandLane,
        execution: NativeBondExecution,
        quantity: Decimal,
    ) -> anyhow::Result<Option<super::bond_order_notifications::BondOrderNotification>> {
        self.match_registered_replay_quantity(lane, execution, Some(quantity))
    }

    fn match_registered_replay_quantity(
        &self,
        lane: &BondCommandLane,
        execution: NativeBondExecution,
        partial: Option<Decimal>,
    ) -> anyhow::Result<Option<super::bond_order_notifications::BondOrderNotification>> {
        let mut slot = self
            .replay_depth
            .try_borrow_mut()
            .context("bond replay already borrowed")?;
        let depth = slot.as_mut().context("missing registered bond replay")?;
        let mut staged = depth.clone();
        let result = self.stage_replay_match(lane, &mut staged, execution, partial)?;
        if result.is_some() {
            *depth = staged;
        }
        drop(slot);

        if let Some((notification, mirrored)) = result {
            if mirrored {
                Self::publish_native_notifications(std::slice::from_ref(&notification));
            }
            Ok(Some(notification))
        } else {
            Ok(None)
        }
    }

    /// Match a typed order against retained source-sequenced replay depth.
    /// The financial ledger, executable depth and native cache are committed
    /// together before publishing strategy notifications.
    /// # Errors
    /// Returns an error if it encounters inconsistent scope, clocks, liquidity or financial
    /// evidence.
    pub fn match_native_order_from_replay(
        &self,
        lane: &BondCommandLane,
        depth: &mut BondReplayDepth,
        execution: NativeBondExecution,
    ) -> anyhow::Result<Option<super::bond_order_notifications::BondOrderNotification>> {
        anyhow::ensure!(
            self.replay_depth.borrow().is_none(),
            "registered bond replay requires its owned depth"
        );
        let mut staged = Replay::Orders(Box::new(depth.clone()));
        let result = self.stage_replay_match(lane, &mut staged, execution, None)?;
        if let Replay::Orders(next) = staged {
            *depth = *next;
        }

        if let Some((notification, mirrored)) = result {
            if mirrored {
                Self::publish_native_notifications(std::slice::from_ref(&notification));
            }
            Ok(Some(notification))
        } else {
            Ok(None)
        }
    }

    fn stage_replay_match(
        &self,
        lane: &BondCommandLane,
        depth: &mut Replay,
        execution: NativeBondExecution,
        partial: Option<Decimal>,
    ) -> anyhow::Result<Option<(super::bond_order_notifications::BondOrderNotification, bool)>>
    {
        anyhow::ensure!(
            execution.instrument.venue == self.venue
                && execution.instrument == depth.book().instrument_id,
            "native bond match outside venue/instrument"
        );
        let now = self.clock.borrow().timestamp_ns();
        let mut state = self.state.borrow_mut();
        let clock =
            self.native_command_clock(lane, &state, now, execution.source_sha256.clone())?;
        let max_age_ns = execution.max_age_ns;
        let event = lane.execution_slice_event(execution, partial, &clock)?;
        let mut staged = state.projection.clone();
        let fill = match depth {
            Replay::Orders(orders) => {
                orders.execute(&mut staged, &self.book, event, now, max_age_ns)?
            }
            Replay::Quotes(quotes) => {
                quotes.execute(&mut staged, &self.book, event, now, max_age_ns)?
            }
        };

        if fill.is_none() {
            return Ok(None);
        }
        let notification = self.one_native_notification(&staged, clock.expected_revision)?;
        let mirrored = self.mirror_order_notifications(std::slice::from_ref(&notification))?;
        state.projection = staged;
        self.sync_positions(&mut state)?;
        drop(state);
        Ok(Some((notification, mirrored)))
    }

    /// The caller authenticates and prepares events using the current clock,
    /// revision and sequence. Only cash-neutral order-lifecycle commands are
    /// accepted. A due deadline has priority; retry after it has been processed.
    ///
    /// # Errors
    /// Returns an error if it encounters unsupported actions, wrong clocks or any financial
    /// admission failure.
    pub fn apply_command(&self, event: FinancialEvent) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.native_order_cache.borrow().is_none(),
            "native order mirrors require typed commands"
        );
        let now = self.clock.borrow().timestamp_ns();
        self.check_sampling_command_clock(now)?;
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "bond acknowledgement unresolved"
        );
        anyhow::ensure!(
            event.effective_at == now && event.available_at == now,
            "bond command is not on the simulation clock"
        );
        anyhow::ensure!(
            state
                .projection
                .next_bond_deadline()
                .is_none_or(|at| now < at),
            "process due bond deadline before admitting commands"
        );

        match &event.action {
            FinancialAction::ReserveBondOrder { bond, .. } => anyhow::ensure!(
                bond.id().venue == self.venue && bond.currency() == self.opening.currency,
                "bond command outside isolated venue/currency"
            ),
            FinancialAction::ExecuteReservedBondOrder { quote, .. }
            | FinancialAction::PartiallyExecuteReservedBondOrder { quote, .. } => anyhow::ensure!(
                quote.instrument.venue == self.venue,
                "bond execution outside venue"
            ),
            FinancialAction::CancelBondOrder { .. } => (),
            _ => anyhow::bail!("unsupported dynamic bond command"),
        }
        let mut staged = state.projection.clone();
        let receipt = staged.apply(&self.book, event)?;
        anyhow::ensure!(
            receipt.calculated_effects.is_empty() && !receipt.cash_applied,
            "dynamic bond command unexpectedly posts cash"
        );

        if staged.revision() == state.projection.revision() {
            return Ok(());
        }
        state.projection = staged;
        self.sync_positions(&mut state)?;
        Ok(())
    }

    /// Execute against an exclusively owned simulated L3 book and this module's
    /// ledger. The accepted trade becomes a dynamic settlement deadline.
    ///
    /// # Errors
    /// Returns an error if it encounters conflicting account state, invalid source/clock or
    /// failed execution admission without consuming book liquidity.
    pub fn execute_from_book(
        &self,
        depth: &mut OrderBook,
        event: FinancialEvent,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<BondFillPreview>> {
        anyhow::ensure!(
            self.native_order_cache.borrow().is_none(),
            "native order mirrors require typed execution"
        );
        let now = self.clock.borrow().timestamp_ns();
        self.check_sampling_command_clock(now)?;
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "bond acknowledgement unresolved"
        );
        anyhow::ensure!(
            depth.instrument_id.venue == self.venue && event.scope == self.scope,
            "bond execution outside isolated venue/account"
        );
        anyhow::ensure!(
            state
                .projection
                .next_bond_deadline()
                .is_none_or(|at| now < at),
            "process due bond deadline before matching"
        );
        let result = nautilus_execution::matching_engine::bond::execute_reserved_limit(
            depth,
            &mut state.projection,
            &self.book,
            event,
            now,
            max_age_ns,
        )?;

        if result.is_some() {
            self.sync_positions(&mut state)?;
        }
        Ok(result.map(|(preview, _)| preview))
    }

    /// Reconstructs scoped native order notifications from the committed financial
    /// journal. No generic execution-engine dispatch is performed, because that
    /// engine would apply cash/position effects at trade time a second time.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent native identity or unrepresentable
    /// notification data.
    pub fn order_notifications_since(
        &self,
        revision: u64,
    ) -> anyhow::Result<Vec<super::bond_order_notifications::BondOrderNotification>> {
        let state = self.state.borrow();
        super::bond_order_notifications::reconstruct(
            &state.projection,
            &self.book,
            self.account,
            revision,
        )
    }

    /// Reconcile the committed bond ledger with the native Portfolio wallet.
    ///
    /// # Errors
    /// Returns an error if it encounters unacknowledged state, account drift or missing valuation
    /// evidence.
    pub fn portfolio_snapshot(
        &self,
        portfolio: &Portfolio,
        marks: &[BondMark],
        max_age_ns: u64,
    ) -> anyhow::Result<BondAccountSnapshot> {
        let state = self.state.borrow();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "bond acknowledgement unresolved"
        );
        portfolio.bond_account_snapshot(
            self.account,
            &state.projection,
            &self.book,
            marks,
            max_age_ns,
        )
    }

    /// Append a checked native equity sample for this isolated account.
    /// Register the account with Portfolio before the run starts.
    ///
    /// # Errors
    /// Returns an error if it encounters unacknowledged state, inconsistent wallet or valuation
    /// evidence.
    pub fn record_portfolio_snapshot(
        &self,
        portfolio: &Portfolio,
        marks: &[BondMark],
        max_age_ns: u64,
    ) -> anyhow::Result<BondAccountSnapshot> {
        let state = self.state.borrow();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "bond acknowledgement unresolved"
        );
        portfolio.record_bond_snapshot(
            self.account,
            &state.projection,
            &self.book,
            marks,
            max_age_ns,
        )
    }

    /// Returns a snapshot of the committed ledger, including reservations.
    #[must_use]
    pub fn projection(&self) -> FinancialProjection {
        self.state.borrow().projection.clone()
    }
}

impl SimulationModule for DynamicBondSettlementModule {
    fn scheduled_deadlines(&self) -> Vec<UnixNanos> {
        self.equity_sampling
            .as_ref()
            .map_or_else(Vec::new, |sampling| {
                sampling.schedule.borrow().deadlines.clone()
            })
    }

    fn prepare_portfolio(
        &self,
        portfolio: &Portfolio,
        start: UnixNanos,
        end: UnixNanos,
        streaming: bool,
    ) -> anyhow::Result<()> {
        if let Some(sampling) = &self.equity_sampling {
            anyhow::ensure!(
                !streaming && self.state.borrow().projection.revision() == 0,
                "automatic bond sampling requires a fresh non-streaming run"
            );
            sampling.prepare(start, end)?;
            portfolio.register_bond_snapshot_account(self.account)?;
        } else {
            portfolio.register_bond_position_account(self.account)?;
        }
        portfolio.sync_mixed_positions(self.account, &self.state.borrow().projection)?;
        *self.portfolio.borrow_mut() = Some(portfolio.clone_shallow());
        Ok(())
    }

    fn open_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        let Some(sampling) = &self.equity_sampling else {
            return Ok(());
        };
        {
            let schedule = sampling.schedule.borrow();
            anyhow::ensure!(
                schedule.start == Some(at) && !schedule.opened,
                "invalid bond opening sample clock"
            );
        }
        anyhow::ensure!(
            portfolio.clock().borrow().timestamp_ns() == at,
            "portfolio opening clock mismatch"
        );
        self.record_portfolio_snapshot(portfolio, &[], sampling.max_age_ns)?;
        sampling.schedule.borrow_mut().opened = true;
        Ok(())
    }

    fn sample_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        let Some(sampling) = &self.equity_sampling else {
            return Ok(());
        };
        {
            let schedule = sampling.schedule.borrow();
            anyhow::ensure!(schedule.opened, "missing opening bond equity sample");
            let Some(due) = schedule.deadlines.get(schedule.next).copied() else {
                return Ok(());
            };
            anyhow::ensure!(at <= due, "missed automatic bond equity sample");
            if at < due {
                return Ok(());
            }
        }
        anyhow::ensure!(
            portfolio.clock().borrow().timestamp_ns() == at,
            "bond sample clock mismatch"
        );
        let marks = sampling.marks_at(&self.state.borrow().projection, at)?;
        self.record_portfolio_snapshot(portfolio, &marks, sampling.max_age_ns)?;
        sampling.schedule.borrow_mut().next += 1;
        Ok(())
    }

    fn next_dynamic_deadline(&self) -> Option<UnixNanos> {
        self.state.borrow().projection.next_bond_deadline()
    }

    fn pre_process(&self, _: &Data) -> anyhow::Result<()> {
        Ok(())
    }

    fn process(
        &self,
        ts_now: UnixNanos,
        ctx: &ExchangeContext,
    ) -> anyhow::Result<SimulationModuleResult> {
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "dynamic bond acknowledgement unresolved"
        );
        anyhow::ensure!(ctx.venue == self.venue, "dynamic bond venue mismatch");
        anyhow::ensure!(
            ctx.cache.is_isolated_bond_account(&self.account),
            "dynamic bond module requires isolated account without generic positions"
        );
        let account = ctx
            .cache
            .account_for_venue(&ctx.venue)
            .context("dynamic bond account missing")?;
        anyhow::ensure!(
            Account::id(&*account) == self.account && Account::is_cash_account(&*account),
            "dynamic bond account identity/type mismatch"
        );
        let currency = self.opening.currency;
        let balance = account
            .balance(Some(currency))
            .context("missing native RUB wallet")?;
        let before = state
            .projection
            .balance(currency)
            .context("missing projected wallet")?;
        let expected = native_money(ExactMoney {
            currency,
            amount_nanos: before,
        })?;
        anyhow::ensure!(
            balance.total == expected && balance.free == expected,
            "dynamic bond wallet drift or external lock"
        );
        let Some(at) = state.projection.next_bond_deadline() else {
            return Ok(SimulationModuleResult::NotReady);
        };
        anyhow::ensure!(ts_now <= at, "missed dynamic bond deadline");
        if ts_now < at {
            return Ok(SimulationModuleResult::NotReady);
        }
        let mut staged = state.projection.clone();
        for receipt in staged.advance_bond_deadline(&self.book, at)? {
            for effect in receipt.calculated_effects {
                anyhow::ensure!(effect.currency == currency, "non-RUB dynamic bond effect");
                native_money(effect)?;
            }
        }
        let after = staged.balance(currency).context("missing settled wallet")?;
        anyhow::ensure!(after >= 0, "negative dynamic bond cash");
        native_money(ExactMoney {
            currency,
            amount_nanos: after,
        })?;
        let adjustment = native_money(ExactMoney {
            currency,
            amount_nanos: after.checked_sub(before).context("dynamic cash overflow")?,
        })?;
        let changed = after != before;
        state.pending = Some((staged, changed));
        Ok(SimulationModuleResult::Completed(if changed {
            vec![adjustment]
        } else {
            vec![]
        }))
    }

    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        let Some((staged, changed)) = state.pending.take() else {
            state.failed = true;
            anyhow::bail!("unexpected dynamic bond acknowledgement");
        };

        if state.failed
            || (changed && outcomes != [AccountAdjustmentOutcome::Applied])
            || (!changed && !outcomes.is_empty())
        {
            state.failed = true;
            anyhow::bail!("dynamic bond cash application failed; reset required");
        }
        let notifications = if self.native_order_cache.borrow().is_some() {
            match super::bond_order_notifications::reconstruct(
                &staged,
                &self.book,
                self.account,
                state.projection.revision(),
            )
            .and_then(|events| {
                self.mirror_order_notifications(&events)?;
                Ok(events)
            }) {
                Ok(events) => events,
                Err(e) => {
                    state.failed = true;
                    return Err(e);
                }
            }
        } else {
            Vec::new()
        };
        state.projection = staged;
        self.sync_positions(&mut state)?;
        drop(state);
        Self::publish_native_notifications(&notifications);
        Ok(())
    }

    fn log_diagnostics(&self) -> anyhow::Result<()> {
        let state = self.state.borrow();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "unresolved dynamic bond acknowledgement"
        );
        Ok(())
    }

    fn reset(&self) -> anyhow::Result<()> {
        let projection = FinancialProjection::new(
            self.scope.clone(),
            CashAuthority::Calculated,
            vec![self.opening],
        )?;
        *self.state.borrow_mut() = DynamicState {
            projection,
            pending: None,
            failed: false,
        };
        self.last_automatic_match.set(None);

        if let Some(depth) = self.replay_depth.borrow_mut().as_mut() {
            match depth {
                Replay::Orders(depth) => **depth = BondReplayDepth::new(depth.book().instrument_id),
                Replay::Quotes(depth) => depth.reset(),
            }
        }

        self.portfolio.borrow_mut().take();
        if let Some(sampling) = &self.equity_sampling {
            *sampling.schedule.borrow_mut() = BondSampleSchedule::default();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::financial::{MarginRates, MoneyTerms, QuoteConvention};

    use super::*;

    fn fixture() -> (ExactMoney, DatedTerms, ScheduledBondExecution) {
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = "OFZ.MOEX".parse().unwrap();
        let opening = ExactMoney {
            currency,
            amount_nanos: 2_000_000_000_000,
        };
        let terms = DatedTerms {
            id: "bond".into(),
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
                margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800),
                    nominal_currency: currency,
                    nominal_fx: None,
                },
            },
        };
        let execution = ScheduledBondExecution {
            execution_id: "buy".into(),
            position_id: "position".into(),
            trade_id: "trade".into(),
            source_sha256: "b".repeat(64),
            delta: Decimal::from(2),
            commission: ExactMoney {
                currency,
                amount_nanos: 1_000_000_000,
            },
            quote: PublishedBondQuote {
                instrument,
                terms_id: terms.id.clone(),
                trade_at: 2_u64.into(),
                settlement_at: 4_u64.into(),
                available_at: 2_u64.into(),
                accrual_source_sha256: "c".repeat(64),
                clean_percent: Decimal::from(99),
                accrued_per_bond: Decimal::new(1234, 2),
            },
        };
        (opening, terms, execution)
    }

    #[rstest::rstest]
    fn moex_cash_schedule_bond_reserves_then_settles_on_acknowledgement() {
        let (opening, terms, execution) = fixture();
        let module = DatedBondSettlementModule::new(
            Venue::from("MOEX"),
            AccountId::from("MOEX-001"),
            "fixture".into(),
            opening,
            vec![terms],
            vec![execution],
        )
        .unwrap();
        assert_eq!(
            module.scheduled_deadlines(),
            vec![UnixNanos::from(2_u64), UnixNanos::from(4_u64)]
        );
        {
            let mut state = module.state.borrow_mut();
            let (next, money, cursor) = module.stage(&state, 2_u64.into()).unwrap();
            assert!(money.as_decimal().is_zero());
            state.pending = Some((next, cursor));
        }
        module.acknowledge(&[]).unwrap();
        assert_eq!(module.reserved_cash().unwrap(), 1_609_680_000_000);
        assert!(module.position("position").is_none());
        {
            let mut state = module.state.borrow_mut();
            let (next, money, cursor) = module.stage(&state, 4_u64.into()).unwrap();
            assert_eq!(money.as_decimal(), Decimal::new(-160_968, 2));
            state.pending = Some((next, cursor));
        }
        assert!(module.position("position").is_none());
        module
            .acknowledge(&[AccountAdjustmentOutcome::Applied])
            .unwrap();
        assert_eq!(module.applied_count(), 2);
        assert_eq!(module.reserved_cash().unwrap(), 0);
        assert_eq!(
            module.position("position").unwrap().quantity(),
            Decimal::from(2)
        );
        module.reset().unwrap();
        assert_eq!(module.applied_count(), 0);
        assert!(module.position("position").is_none());
    }

    fn lifecycle_fixture() -> (
        ExactMoney,
        Vec<DatedTerms>,
        ScheduledBondExecution,
        ScheduledBondCoupon,
        Vec<ScheduledBondPrincipal>,
    ) {
        use nautilus_model::financial::{CouponAccrual, TitleMovement};
        let (opening, mut attached, execution) = fixture();
        attached.effective_to = Some(6_u64.into());
        let ex = DatedTerms {
            id: "ex".into(),
            effective_from: 6_u64.into(),
            effective_to: Some(10_u64.into()),
            available_at: 6_u64.into(),
            source_sha256: "d".repeat(64),
            supersedes: Some(attached.id.clone()),
            ..attached
        };
        let partial = DatedTerms {
            id: "partial".into(),
            effective_from: 10_u64.into(),
            effective_to: Some(12_u64.into()),
            available_at: 10_u64.into(),
            source_sha256: "e".repeat(64),
            supersedes: Some(ex.id.clone()),
            money: MoneyTerms {
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(600),
                    nominal_currency: opening.currency,
                    nominal_fx: None,
                },
                ..ex.money
            },
            ..ex
        };
        let redeemed = DatedTerms {
            id: "redeemed".into(),
            effective_from: 12_u64.into(),
            effective_to: None,
            available_at: 12_u64.into(),
            source_sha256: "f".repeat(64),
            supersedes: Some(partial.id.clone()),
            money: MoneyTerms {
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::ZERO,
                    nominal_currency: opening.currency,
                    nominal_fx: None,
                },
                ..partial.money
            },
            ..partial
        };
        let coupon = ScheduledBondCoupon {
            source_sha256: ex.source_sha256.clone(),
            available_at: 6_u64.into(),
            entitlement: Entitlement {
                claim_id: "coupon".into(),
                instrument: attached.instrument,
                kind: RightKind::Coupon,
                terms_id: ex.id.clone(),
                attached_terms_id: Some(attached.id.clone()),
                accrual: Some(CouponAccrual {
                    date: "2026-12-09".parse().unwrap(),
                    attached_per_unit: Decimal::new(1234, 2),
                    ex_per_unit: Decimal::ZERO,
                }),
                record_at: 6_u64.into(),
                ex_at: 6_u64.into(),
                payment_at: 8_u64.into(),
                title_complete_through: 6_u64.into(),
                calendar_id: "fixture".into(),
                titles: vec![TitleMovement {
                    title_id: execution.trade_id.clone(),
                    position_id: execution.position_id.clone(),
                    quantity: execution.delta,
                    acquired_basis_nanos: 24_680_000_000,
                    trade_at: execution.quote.trade_at,
                    settled_at: execution.quote.settlement_at,
                }],
                amount_per_unit: Some(Decimal::new(1234, 2)),
                unavailable_reason: None,
                funding: vec![],
            },
        };
        let principal = |old: &DatedTerms, new: &DatedTerms, cash: i128| ScheduledBondPrincipal {
            action_id: new.id.clone(),
            instrument: new.instrument,
            previous_terms_id: old.id.clone(),
            terms_id: new.id.clone(),
            source_sha256: new.source_sha256.clone(),
            effective_at: new.effective_from,
            available_at: new.available_at,
            payments: vec![(
                execution.position_id.clone(),
                ExactMoney {
                    currency: opening.currency,
                    amount_nanos: cash,
                },
            )],
        };
        let principals = vec![
            principal(&ex, &partial, 400_000_000_000),
            principal(&partial, &redeemed, 1_200_000_000_000),
        ];
        (
            opening,
            vec![attached, ex, partial, redeemed],
            execution,
            coupon,
            principals,
        )
    }

    fn commit_boundary(module: &DatedBondSettlementModule, at: u64) -> Decimal {
        let amount = {
            let mut state = module.state.borrow_mut();
            let (next, money, cursor) = module.stage(&state, at.into()).unwrap();
            state.pending = Some((next, cursor));
            money.as_decimal()
        };

        if amount.is_zero() {
            module.acknowledge(&[]).unwrap();
        } else {
            module
                .acknowledge(&[AccountAdjustmentOutcome::Applied])
                .unwrap();
        }
        amount
    }

    #[rstest::rstest]
    fn foreign_bond_rolls_fixings_before_coupon_and_principal_without_rebasing(
        #[values(false, true)] overlapping: bool,
    ) {
        let (opening, mut terms, execution, mut coupon, mut principals) = lifecycle_fixture();
        let quotation = |nominal: u32, rate: u32| QuoteConvention::CleanPercent {
            nominal: Decimal::from(nominal),
            nominal_currency: Currency::USD(),
            nominal_fx: Some(Decimal::from(rate)),
        };
        let fixing = |prior: &DatedTerms, id: &str, from: u64, rate| DatedTerms {
            id: id.into(),
            effective_from: from.into(),
            available_at: from.into(),
            source_sha256: format!("{rate:064x}"),
            supersedes: None,
            money: MoneyTerms {
                quotation: quotation(8, rate),
                ..prior.money
            },
            ..prior.clone()
        };
        let mut attached = fixing(&terms[0], "attached-fx", 5, 101);
        let mut ex = fixing(&terms[1], "ex-fx", 9, 104);
        terms[0].money.quotation = quotation(8, 100);
        if overlapping {
            attached.supersedes = Some(terms[0].id.clone());
            ex.supersedes = Some(terms[1].id.clone());
        } else {
            terms[0].effective_to = Some(attached.effective_from);
            terms[1].effective_to = Some(ex.effective_from);
        }
        terms[1].supersedes = Some(attached.id.clone());
        terms[1].money.quotation = quotation(8, 102);
        terms[2].supersedes = Some(ex.id.clone());
        terms[2].money.quotation = quotation(6, 105);
        terms[3].money.quotation = quotation(0, 110);
        terms[3].effective_to = Some(13_u64.into());
        coupon.entitlement.attached_terms_id = Some(attached.id.clone());
        principals[0].previous_terms_id = ex.id.clone();
        principals[0].payments[0].1.amount_nanos = 420_000_000_000;
        principals[1].payments[0].1.amount_nanos = 1_320_000_000_000;
        terms.extend([attached, ex]);
        let build = |publications| {
            DatedBondSettlementModule::new(
                Venue::from("MOEX"),
                AccountId::from("MOEX-001"),
                "fixture".into(),
                opening,
                publications,
                vec![execution.clone()],
            )
            .unwrap()
            .with_lifecycle(vec![coupon.clone()], principals.clone())
        };
        let mut wrong = terms.clone();
        wrong[2].money.quotation = QuoteConvention::CleanPercent {
            nominal: Decimal::from(6),
            nominal_currency: Currency::EUR(),
            nominal_fx: Some(Decimal::from(105)),
        };
        assert!(build(wrong).is_err());
        let module = build(terms).unwrap();
        assert_eq!(commit_boundary(&module, 2), Decimal::ZERO);
        assert_eq!(commit_boundary(&module, 4), Decimal::new(-160_968, 2));
        assert_eq!(commit_boundary(&module, 6), Decimal::ZERO);
        assert_eq!(commit_boundary(&module, 8), Decimal::new(2468, 2));
        assert_eq!(commit_boundary(&module, 10), Decimal::from(420));
        assert_eq!(
            module.position("position").unwrap().clean_basis(),
            1_188_000_000_000
        );
        assert_eq!(commit_boundary(&module, 12), Decimal::from(1320));
        let position = module.position("position").unwrap();
        assert_eq!(position.quantity(), Decimal::ZERO);
        assert_eq!(position.realized(opening.currency), 155_000_000_000);
        assert_eq!(
            module.state.borrow().projection.balance(opening.currency),
            Some(2_155_000_000_000)
        );
    }

    #[rstest::rstest]
    fn scheduled_bond_positions_follow_acknowledgements_through_redemption() {
        use nautilus_common::clock::VirtualClock;

        let (opening, terms, execution, coupon, principals) = lifecycle_fixture();
        let id = execution.quote.instrument;
        let account = AccountId::from("MOEX-001");
        let module = DatedBondSettlementModule::new(
            id.venue,
            account,
            "fixture".into(),
            opening,
            terms,
            vec![execution],
        )
        .unwrap()
        .with_lifecycle(vec![coupon], principals)
        .unwrap();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let portfolio = Portfolio::new(
            clock.clone(),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );
        clock.borrow().set_time(1_u64.into());
        module
            .prepare_portfolio(&portfolio, 1_u64.into(), 12_u64.into(), false)
            .unwrap();
        assert!(portfolio.register_bond_snapshot_account(account).is_err());
        assert!(portfolio.register_mixed_snapshot_account(account).is_err());
        assert!(
            portfolio
                .register_futures_snapshot_account(account)
                .is_err()
        );

        for at in [2_u64, 4, 6, 8, 10, 12] {
            clock.borrow().set_time(at.into());
            commit_boundary(&module, at);
            let expected = if at == 12 {
                Decimal::ZERO
            } else {
                Decimal::from(2)
            };
            assert_eq!(portfolio.net_position(&id), expected);
            assert_eq!(
                portfolio
                    .net_position_for_account(&id, Some(&account))
                    .unwrap(),
                expected
            );
            assert_eq!(portfolio.is_completely_net_flat(), at == 12);
            assert!(portfolio.net_exposure(&id, None, None, None).is_none());
        }
    }

    #[rstest::rstest]
    fn failed_bond_acknowledgement_never_publishes_staged_positions() {
        use nautilus_common::clock::VirtualClock;

        let (opening, terms, execution) = fixture();
        let id = execution.quote.instrument;
        let module = DatedBondSettlementModule::new(
            id.venue,
            AccountId::from("MOEX-001"),
            "fixture".into(),
            opening,
            vec![terms],
            vec![execution],
        )
        .unwrap();
        let clock = VirtualClock::new();
        clock.set_time(2_u64.into());
        let portfolio = Portfolio::new(
            Rc::new(RefCell::new(clock)),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );
        module
            .prepare_portfolio(&portfolio, 1_u64.into(), 4_u64.into(), false)
            .unwrap();
        {
            let mut state = module.state.borrow_mut();
            let (next, _, cursor) = module.stage(&state, 2_u64.into()).unwrap();
            state.pending = Some((next, cursor));
        }
        assert!(portfolio.is_net_flat(&id));
        assert!(
            module
                .acknowledge(&[AccountAdjustmentOutcome::Applied])
                .is_err()
        );
        assert!(portfolio.is_net_flat(&id));
        assert!(module.log_diagnostics().is_err());
    }

    #[rstest::rstest]
    fn moex_cash_schedule_bond_coupon_amortization_redemption_lifecycle() {
        let (opening, terms, execution, coupon, principals) = lifecycle_fixture();
        let module = DatedBondSettlementModule::new(
            Venue::from("MOEX"),
            AccountId::from("MOEX-001"),
            "fixture".into(),
            opening,
            terms,
            vec![execution],
        )
        .unwrap()
        .with_lifecycle(vec![coupon], principals)
        .unwrap();
        assert_eq!(
            module.scheduled_deadlines(),
            [2_u64, 4, 6, 8, 10, 12]
                .into_iter()
                .map(UnixNanos::from)
                .collect::<Vec<_>>()
        );
        assert_eq!(commit_boundary(&module, 2), Decimal::ZERO);
        assert_eq!(commit_boundary(&module, 4), Decimal::new(-160_968, 2));
        assert_eq!(commit_boundary(&module, 6), Decimal::ZERO);
        assert_eq!(module.position("position").unwrap().accrued_basis(), 0);
        assert_eq!(
            module.claim("coupon").unwrap().original_basis(),
            24_680_000_000
        );
        assert_eq!(commit_boundary(&module, 8), Decimal::new(2468, 2));
        assert!(module.claim("coupon").unwrap().settled());
        assert_eq!(commit_boundary(&module, 10), Decimal::from(400));
        assert_eq!(
            module.position("position").unwrap().clean_basis(),
            1_188_000_000_000
        );
        assert_eq!(commit_boundary(&module, 12), Decimal::from(1200));
        let position = module.position("position").unwrap();
        assert_eq!(position.quantity(), Decimal::ZERO);
        assert_eq!(position.clean_basis(), 0);
        assert_eq!(position.realized(opening.currency), 15_000_000_000);
        assert_eq!(
            module.state.borrow().projection.balance(opening.currency),
            Some(2_015_000_000_000)
        );
    }

    #[rstest::rstest]
    fn moex_cash_schedule_bond_incomplete_coupon_and_principal_are_rejected_atomically() {
        let (opening, terms, execution, mut coupon, principals) = lifecycle_fixture();
        coupon.entitlement.titles.clear();
        let module = DatedBondSettlementModule::new(
            Venue::from("MOEX"),
            AccountId::from("MOEX-001"),
            "fixture".into(),
            opening,
            terms,
            vec![execution],
        )
        .unwrap()
        .with_lifecycle(vec![coupon], principals)
        .unwrap();
        commit_boundary(&module, 2);
        commit_boundary(&module, 4);
        assert!(module.stage(&module.state.borrow(), 6_u64.into()).is_err());
        assert!(module.claim("coupon").is_none());
        assert_eq!(
            module.position("position").unwrap().accrued_basis(),
            24_680_000_000
        );
        assert_eq!(module.applied_count(), 2);

        let (opening, terms, execution, coupon, mut principals) = lifecycle_fixture();
        principals[0].payments.clear();
        let module = DatedBondSettlementModule::new(
            Venue::from("MOEX"),
            AccountId::from("MOEX-001"),
            "fixture".into(),
            opening,
            terms,
            vec![execution],
        )
        .unwrap()
        .with_lifecycle(vec![coupon], principals)
        .unwrap();

        for at in [2, 4, 6, 8] {
            commit_boundary(&module, at);
        }
        assert!(module.stage(&module.state.borrow(), 10_u64.into()).is_err());
        assert_eq!(
            module.position("position").unwrap().clean_basis(),
            1_584_000_000_000
        );
        assert_eq!(module.applied_count(), 4);
    }

    #[rstest::rstest]
    fn moex_cash_schedule_bond_failed_batch_does_not_commit() {
        let (opening, terms, first) = fixture();
        let second = ScheduledBondExecution {
            execution_id: "second".into(),
            position_id: "second".into(),
            trade_id: "second".into(),
            ..first.clone()
        };
        let module = DatedBondSettlementModule::new(
            Venue::from("MOEX"),
            AccountId::from("MOEX-001"),
            "fixture".into(),
            opening,
            vec![terms],
            vec![second, first],
        )
        .unwrap();
        assert!(module.stage(&module.state.borrow(), 2_u64.into()).is_err());
        assert_eq!(module.applied_count(), 0);
        assert_eq!(module.reserved_cash().unwrap(), 0);
    }
}

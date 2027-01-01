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

//! In-memory research projection with staged, idempotent financial transitions.
//!
//! This is not the live execution engine or a durable broker journal. The caller
//! must authenticate source evidence before admission and persist events itself.

use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::Context;
use nautilus_core::{DurationNanos, UnixNanos};
use rust_decimal::Decimal;

use super::{
    ClaimPayment, Entitlement, ExactMoney, FinancialClaim, FinancialPosition, PositionEffects,
    PositionTreatment, QuoteConvention, RightKind, TermsBook, arithmetic::quantity_add,
    claims::title_totals,
};
use crate::{identifiers::InstrumentId, types::Currency};

/// Authority over account cash. Calculated deltas never overwrite broker cash.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum CashAuthority {
    Calculated,
    BrokerReported,
}

/// An isolated account and dataset. Neither sandbox nor production can share receipts.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FinancialScope {
    pub dataset: String,
    pub environment: String,
    pub account: String,
}

/// Explicit event payload. A fill represents a single financial position cycle.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum FinancialAction {
    Fill {
        position_id: String,
        instrument: InstrumentId,
        terms_id: String,
        treatment: PositionTreatment,
        trade_id: String,
        delta: Decimal,
        price: Decimal,
        accrued_per_bond: Option<Decimal>,
        commission: ExactMoney,
    },
    /// One execution crossing zero, with independent old and new cycle identities.
    FlipFill {
        closing_position_id: String,
        opening_position_id: String,
        instrument: InstrumentId,
        terms_id: String,
        trade_id: String,
        delta: Decimal,
        price: Decimal,
        accrued_per_bond: Option<Decimal>,
        commission: ExactMoney,
    },
    Clearing {
        position_id: String,
        instrument: InstrumentId,
        terms_id: String,
        price: Decimal,
    },
    /// Rebase and settle the current funding and prior dividend entitlement atomically.
    PerpetualClearing {
        position_id: String,
        terms_id: String,
        price: Decimal,
        settlement: Box<super::PerpetualSettlement>,
    },
    Principal {
        position_id: String,
        instrument: InstrumentId,
        previous_terms_id: String,
        terms_id: String,
        paid: ExactMoney,
    },
    /// Reduce bond nominal at the effective date while retaining a cash receivable.
    DeferredPrincipal {
        position_id: String,
        instrument: InstrumentId,
        previous_terms_id: String,
        terms_id: String,
        amount: ExactMoney,
        payment_at: UnixNanos,
    },
    /// Whole-cycle noncash equity exchange with an independently identified successor.
    SecurityExchange {
        source_position_id: String,
        target_position_id: String,
        source: InstrumentId,
        target: InstrumentId,
        source_terms_id: String,
        target_terms_id: String,
        source_quantity: Decimal,
        target_quantity: Decimal,
        numerator: u64,
        denominator: u64,
        /// Actual same-boundary cash and the explicitly assigned historical basis.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compensation: Option<(ExactMoney, ExactMoney)>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compensation_payment_at: Option<UnixNanos>,
    },
    /// Settle the exact retained corporate receivable once, without another gain.
    PayCorporateCompensation {
        exchange_event_id: String,
        paid: ExactMoney,
    },
    /// Explicit installment, impairment or extension of a due receivable.
    ResolveCorporateCompensation {
        exchange_event_id: String,
        paid: ExactMoney,
        written_off: ExactMoney,
        next_payment_at: Option<UnixNanos>,
    },
    /// Irrevocable acceptance of an issuer offer, locking settled title until payment.
    ReserveBondBuyback {
        position_id: String,
        instrument: InstrumentId,
        terms_id: String,
        offer_id: String,
        quantity: Decimal,
        settlement_at: UnixNanos,
    },
    /// Confirmed issuer buyback of selected settled securities, not a market fill.
    BondBuyback {
        position_id: String,
        instrument: InstrumentId,
        terms_id: String,
        offer_id: String,
        quantity: Decimal,
        paid: ExactMoney,
        commission: ExactMoney,
    },
    /// Contract-wide stock split or reverse split; no trade or cash movement.
    StockSplit {
        instrument: InstrumentId,
        previous_terms_id: String,
        terms_id: String,
        numerator: u64,
        denominator: u64,
        /// Confirmed compensation, keyed by retained position cycle.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        cash_in_lieu: BTreeMap<String, ExactMoney>,
        /// When present, cash is receivable until this separate settlement boundary.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compensation_payment_at: Option<UnixNanos>,
    },
    DetachRight(Entitlement),
    PayRight(ClaimPayment),
    SettleDerivative(super::TerminalSettlement),
    DeferredOptionFill(DeferredOptionFill),
    PayPremium {
        claim_id: String,
        instrument: InstrumentId,
    },
    CorrectFee(FeeCorrection),
    /// Executed FX conversion between a foreign wallet and RUB.
    /// Positive foreign quantity buys currency; negative quantity sells it.
    /// The rate is RUB per foreign unit and the actual fee is in RUB.
    FxConversion {
        foreign: ExactMoney,
        rub_per_unit: Decimal,
        commission: ExactMoney,
    },
    /// A sourced external cash transfer or tax debit; not a trade or coupon event.
    ExternalCash {
        money: ExactMoney,
        reason: CashReason,
    },
    /// Authoritative observed absolute balance; never a calculated delta.
    ReportedBalance {
        money: ExactMoney,
    },
    /// Reserve a confirmed long-only execution until its explicit settlement date.
    ReserveBondFill {
        position_id: String,
        trade_id: String,
        quote: super::PublishedBondQuote,
        delta: Decimal,
        commission: ExactMoney,
    },
    /// Settlement of an already executed long-only bond trade. Cash and
    /// financial ownership change at settlement, not at order acceptance.
    /// The original trade-time quotation and ACI evidence survive replay.
    SettledBondFill {
        position_id: String,
        trade_id: String,
        quote: super::PublishedBondQuote,
        delta: Decimal,
        commission: ExactMoney,
    },
    /// Reserve collateral for a single full-fill limit order. No execution is implied.
    ReserveBondOrder {
        order_id: String,
        position_id: String,
        bond: crate::instruments::Bond,
        limit: super::PublishedBondQuote,
        delta: Decimal,
        fee_bound: ExactMoney,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expires_at: Option<UnixNanos>,
    },
    /// Release an unfilled order's reservation; an executed trade cannot be canceled here.
    CancelBondOrder {
        order_id: String,
    },
    /// Atomically exchange an order reservation for a confirmed deferred execution.
    ExecuteReservedBondOrder {
        order_id: String,
        trade_id: String,
        quote: super::PublishedBondQuote,
        commission: ExactMoney,
    },
    /// Execute a strict subset of the remaining order, retaining the rest.
    PartiallyExecuteReservedBondOrder {
        order_id: String,
        trade_id: String,
        quote: super::PublishedBondQuote,
        quantity: Decimal,
        commission: ExactMoney,
    },
    /// Clock-driven expiry at the exact published order deadline.
    ExpireBondOrder {
        order_id: String,
    },
    /// Replace the unexecuted reservation while preserving its side, position,
    /// expiry and settlement cycle. Quantity excludes all prior executions.
    ReplaceBondOrder {
        order_id: String,
        expected_sequence: u64,
        limit: super::PublishedBondQuote,
        quantity: Decimal,
        fee_bound: ExactMoney,
    },
    /// Apply a published index fixing to settled bond positions without posting cash.
    BondIndexation {
        instrument: InstrumentId,
        previous_terms_id: String,
        terms_id: String,
    },
}

/// A correction of retained actual trade cost, not a new order or fill.
/// The caller must authenticate the broker observation and its account ownership.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FeeCorrection {
    pub instrument: InstrumentId,
    pub trade_id: String,
    pub supersedes: String,
    pub previous: ExactMoney,
    pub corrected: ExactMoney,
}

#[derive(Clone, Debug)]
struct TradeFee {
    latest_event: String,
    total: ExactMoney,
    closing: Option<(String, Decimal)>,
    remaining: String,
    whole: Decimal,
}

impl TradeFee {
    fn allocations(&self, cost: ExactMoney) -> anyhow::Result<Vec<(String, ExactMoney)>> {
        if let Some((id, quantity)) = &self.closing {
            let close = cost.allocate(*quantity, self.whole)?;
            Ok(vec![
                (id.clone(), close),
                (self.remaining.clone(), cost.checked_sub(close)?),
            ])
        } else {
            Ok(vec![(self.remaining.clone(), cost)])
        }
    }
}

/// Funding policy must be explicit for a deferred premium obligation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum PremiumFunding {
    FullCash,
    ExplicitCredit,
}

/// Genuine premium option fill whose consideration is payable later.
/// Crossing zero requires a separate, explicit multi-cycle event (not yet supported).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DeferredOptionFill {
    pub claim_id: String,
    pub position_id: String,
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub trade_id: String,
    pub delta: Decimal,
    pub price: Decimal,
    pub commission: ExactMoney,
    pub payment_at: UnixNanos,
    pub funding: PremiumFunding,
}

/// Retained premium payable or receivable, separate from earnings and attached position.
#[derive(Clone, Debug, PartialEq)]
pub struct DeferredPremium {
    pub instrument: InstrumentId,
    pub amount: ExactMoney,
    pub payment_at: UnixNanos,
    pub reserved_cash: ExactMoney,
    pub settled: bool,
    available_at: UnixNanos,
}

/// Only explicitly supported non-trade cash movements.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum CashReason {
    Transfer,
    Tax,
}

/// Scoped, ordered financial input. A structural digest is not source authentication.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FinancialEvent {
    pub scope: FinancialScope,
    pub event_id: String,
    pub source_sha256: String,
    pub effective_at: UnixNanos,
    pub available_at: UnixNanos,
    pub sequence: u64,
    pub expected_revision: u64,
    pub action: FinancialAction,
}

/// Calculated clearing cash committed to a single position in revision order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClearingPosting {
    pub revision: u64,
    pub at: UnixNanos,
    pub instrument: InstrumentId,
    pub position_id: String,
    pub quantity: Decimal,
    pub amounts: super::ClearingAmounts,
    pub net: ExactMoney,
}

/// Immutable receipt of an accepted transition.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FinancialReceipt {
    pub event_id: String,
    pub revision: u64,
    pub calculated_effects: Vec<ExactMoney>,
    pub cash_applied: bool,
}

#[derive(Clone, Debug)]
struct PositionRecord {
    state: FinancialPosition,
    terms_id: String,
}

impl PositionRecord {
    // A new FX fixing changes the settlement value, never the existing cost basis.
    // A supersession can detach a coupon even when the principal is unchanged.
    fn check_bond_terms(
        &self,
        book: &TermsBook,
        quote: &super::PublishedBondQuote,
        known_at: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.state.treatment() == PositionTreatment::Bond
                && self.state.instrument() == quote.instrument,
            "bond position identity mismatch"
        );

        let end = quote
            .settlement_at
            .checked_add(DurationNanos::new(1))
            .context("bond settlement clock overflow")?;
        self.check_bond_history(book, &quote.terms_id, end, known_at)
    }

    // The last covered instant is settlement for a fill, or the instant
    // immediately preceding detachment or principal repayment for a right.
    fn check_bond_history(
        &self,
        book: &TermsBook,
        target: &str,
        end: UnixNanos,
        known_at: UnixNanos,
    ) -> anyhow::Result<()> {
        let origin = book
            .get(&self.terms_id)
            .context("missing settled bond terms")?;

        if self.terms_id == target
            && matches!(origin.money.quotation, QuoteConvention::CleanPercent { nominal_currency, .. } if nominal_currency == origin.money.currency)
        {
            return Ok(());
        }
        let versions =
            book.require_coverage(self.state.instrument(), self.state.last_at(), end, known_at)?;
        anyhow::ensure!(
            versions.first().is_some_and(|v| v.id == self.terms_id)
                && versions.last().is_some_and(|v| v.id == target),
            "bond terms history disagrees with settled position"
        );

        for pair in versions.windows(2) {
            let (prior, next) = (pair[0], pair[1]);
            let mut expected = prior.money;
            let (
                QuoteConvention::CleanPercent {
                    nominal_currency,
                    nominal_fx,
                    ..
                },
                QuoteConvention::CleanPercent {
                    nominal_fx: fixing, ..
                },
            ) = (&mut expected.quotation, next.money.quotation)
            else {
                anyhow::bail!("bond terms changed instrument family");
            };
            *nominal_fx = fixing;
            // Independent fixings meet at a boundary. A continuing feed can
            // replace a still valid fixing at publication time, but must not
            // shorten coverage or permit a temporary revision to revert.
            // An adjacent explicit successor remains a lifecycle transition.
            let adjacent =
                prior.effective_to == Some(next.effective_from) && next.supersedes.is_none();
            let refresh = next.supersedes.as_ref() == Some(&prior.id)
                && prior.effective_from == prior.available_at
                && next.effective_from == next.available_at
                && prior.effective_from < next.effective_from
                && prior.effective_to.is_some_and(|end| {
                    next.effective_from < end && next.effective_to.is_some_and(|until| end <= until)
                });
            anyhow::ensure!(
                *nominal_currency != prior.money.currency
                    && next.effective_to.is_some()
                    && (adjacent || refresh)
                    && expected == next.money,
                "apply bond lifecycle transitions before changing terms"
            );
        }
        Ok(())
    }
}

/// Immutable pending execution; cash and title are reserved but not posted.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingBondFill {
    /// Originating reservation, if this execution was routed through an order.
    pub order_id: Option<String>,
    pub source_sha256: String,
    pub position_id: String,
    pub trade_id: String,
    pub quote: super::PublishedBondQuote,
    pub delta: Decimal,
    pub commission: ExactMoney,
    pub reserved_cash: ExactMoney,
}

/// Retained full-fill limit order collateral, separate from unsettled executions.
#[derive(Clone, Debug, PartialEq)]
pub struct ReservedBondOrder {
    /// Financial admission sequence used for deterministic price-time priority.
    pub reservation_sequence: u64,
    pub source_sha256: String,
    pub position_id: String,
    pub bond: crate::instruments::Bond,
    pub limit: super::PublishedBondQuote,
    pub delta: Decimal,
    pub fee_bound: ExactMoney,
    pub expires_at: Option<UnixNanos>,
    pub reserved_cash: ExactMoney,
}

/// A single-owner, in-memory projection. Stage all changes before committing them.
/// Unknown opening balances are not silently treated as zero.
#[derive(Clone, Debug)]
pub struct FinancialProjection {
    scope: FinancialScope,
    authority: CashAuthority,
    revision: u64,
    last_sequence: Option<u64>,
    last_effective: Option<UnixNanos>,
    balances: HashMap<Currency, i128>,
    opening_cash: Vec<ExactMoney>,
    positions: HashMap<String, PositionRecord>,
    trades: HashMap<(InstrumentId, String), TradeFee>,
    pending_bonds: HashMap<(InstrumentId, String), PendingBondFill>,
    bond_orders: HashMap<String, ReservedBondOrder>,
    bond_order_ids: HashSet<String>,
    buybacks: HashMap<String, (InstrumentId, String, Decimal, UnixNanos)>,
    claims: HashMap<String, FinancialClaim>,
    premiums: HashMap<String, DeferredPremium>,
    corporate_receivables: BTreeMap<String, (ExactMoney, UnixNanos)>,
    corporate_losses: HashMap<Currency, i128>,
    // Net actual cash exchange legs, including delivery and FX fees.
    // These are not position PnL and are valued at the observation FX rate.
    fx_cash_flows: HashMap<Currency, i128>,
    // Rebuilt from accepted cash receipts during recovery.
    transfers: HashMap<Currency, (i128, UnixNanos)>,
    option_cash: HashMap<Currency, (super::PostedOptionCash, UnixNanos)>,
    // Only cash applied by clearing events. Other realized effects, including
    // closing fills and fees, must never be reported as clearing payments.
    posted_margin: HashMap<Currency, (super::PostedVariationMargin, UnixNanos)>,
    rights: HashSet<(InstrumentId, RightKind, UnixNanos, UnixNanos)>,
    clearing_postings: Vec<ClearingPosting>,
    receipts: HashMap<String, (FinancialEvent, FinancialReceipt)>,
}

fn valid_identity(s: &str) -> bool {
    !s.is_empty() && s.len() <= 512 && s.trim() == s
}

fn effects(value: PositionEffects) -> Vec<ExactMoney> {
    let mut result = vec![value.consideration];
    result.extend(value.commission);
    result
}

fn stage_cash(
    balances: &HashMap<Currency, i128>,
    changes: &[ExactMoney],
) -> anyhow::Result<HashMap<Currency, i128>> {
    let mut staged = HashMap::new();

    for money in changes {
        if money.amount_nanos == 0 {
            continue;
        }
        let old = staged
            .get(&money.currency)
            .or_else(|| balances.get(&money.currency))
            .context("opening cash for effect currency is unavailable")?;
        staged.insert(
            money.currency,
            old.checked_add(money.amount_nanos)
                .context("cash overflow")?,
        );
    }
    Ok(staged)
}

// The same terms checks are used at reservation and settlement.
fn bond_fill_terms<'a>(
    book: &'a TermsBook,
    quote: &super::PublishedBondQuote,
    available_at: UnixNanos,
    commission: ExactMoney,
) -> anyhow::Result<&'a super::DatedTerms> {
    let trade_terms = book.resolve(quote.instrument, quote.trade_at, quote.trade_at)?;
    let terms = book.resolve(quote.instrument, quote.settlement_at, available_at)?;
    anyhow::ensure!(
        terms.id == quote.terms_id,
        "bond settlement terms changed after trade"
    );
    let QuoteConvention::CleanPercent {
        nominal: trade_nominal,
        nominal_currency,
        ..
    } = trade_terms.money.quotation
    else {
        anyhow::bail!("trade terms are not bond terms");
    };
    let QuoteConvention::CleanPercent {
        nominal: settlement_nominal,
        nominal_currency: settlement_nominal_currency,
        ..
    } = terms.money.quotation
    else {
        anyhow::bail!("settlement terms are not bond terms");
    };
    anyhow::ensure!(
        trade_nominal > Decimal::ZERO
            && settlement_nominal > Decimal::ZERO
            && nominal_currency == settlement_nominal_currency
            && (nominal_currency == terms.money.currency
                || (trade_terms.effective_to.is_some() && terms.effective_to.is_some()))
            && trade_terms.money.currency == terms.money.currency
            && trade_terms.money.price_increment == terms.money.price_increment
            && trade_terms.money.quantity_increment == Decimal::ONE
            && terms.money.quantity_increment == Decimal::ONE
            && trade_terms.money.lot_size == terms.money.lot_size
            && terms.money.lot_size.fract().is_zero()
            && commission.currency == terms.money.currency,
        "unsupported bond settlement economics"
    );
    Ok(terms)
}

impl FinancialProjection {
    /// Apply a bounded, ordered batch atomically, including existing idempotent receipts.
    /// This first implementation clones the projection for isolation; callers should
    /// not use it as an unbounded hot-path transaction.
    ///
    /// # Errors
    /// Returns an error if any member is invalid. The entire batch is rejected, including cash
    /// and trade identities.
    pub fn apply_batch(
        &mut self,
        book: &TermsBook,
        events: Vec<FinancialEvent>,
    ) -> anyhow::Result<Vec<FinancialReceipt>> {
        anyhow::ensure!(
            !events.is_empty() && events.len() <= 4096,
            "invalid financial batch size"
        );
        let mut seen = HashSet::new();
        anyhow::ensure!(
            events.iter().all(|e| seen.insert(e.event_id.as_str())),
            "duplicate event in batch"
        );
        let mut staged = self.clone();
        let receipts = events
            .into_iter()
            .map(|event| staged.apply(book, event))
            .collect::<anyhow::Result<Vec<_>>>()?;
        *self = staged;
        Ok(receipts)
    }

    /// Constructs a new scope with explicit opening cash in each known currency.
    ///
    /// # Errors
    /// Returns an error if it encounters malformed scope or duplicate opening currencies.
    pub fn new(
        scope: FinancialScope,
        authority: CashAuthority,
        opening: Vec<ExactMoney>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            valid_identity(&scope.dataset)
                && valid_identity(&scope.account)
                && valid_identity(&scope.environment),
            "invalid account scope"
        );
        let mut balances = HashMap::new();
        let mut opening_cash = opening;
        opening_cash
            .sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));

        for money in &opening_cash {
            anyhow::ensure!(
                balances
                    .insert(money.currency, money.amount_nanos)
                    .is_none(),
                "duplicate opening cash currency"
            );
        }
        Ok(Self {
            scope,
            authority,
            revision: 0,
            last_sequence: None,
            last_effective: None,
            balances,
            opening_cash,
            positions: HashMap::new(),
            trades: HashMap::new(),
            pending_bonds: HashMap::new(),
            bond_orders: HashMap::new(),
            bond_order_ids: HashSet::new(),
            buybacks: HashMap::new(),
            claims: HashMap::new(),
            premiums: HashMap::new(),
            corporate_receivables: BTreeMap::new(),
            corporate_losses: HashMap::new(),
            fx_cash_flows: HashMap::new(),
            transfers: HashMap::new(),
            option_cash: HashMap::new(),
            posted_margin: HashMap::new(),
            rights: HashSet::new(),
            clearing_postings: Vec::new(),
            receipts: HashMap::new(),
        })
    }

    // Serialize admitted events in receipt order, rather than arbitrary map order.
    pub(super) fn replay_parts(
        &self,
    ) -> (
        FinancialScope,
        CashAuthority,
        Vec<ExactMoney>,
        Vec<(FinancialEvent, FinancialReceipt)>,
    ) {
        let mut events: Vec<_> = self.receipts.values().cloned().collect();
        events.sort_unstable_by_key(|(_, receipt)| receipt.revision);
        (
            self.scope.clone(),
            self.authority,
            self.opening_cash.clone(),
            events,
        )
    }

    /// Returns committed events and receipts in revision order. Staged and
    /// rejected events are never visible. Intended for bounded replay/export,
    /// not a hot-path cursor (sorts the retained receipt inventory).
    #[must_use]
    pub fn committed_events(&self) -> Vec<(&FinancialEvent, &FinancialReceipt)> {
        let mut events: Vec<_> = self
            .receipts
            .values()
            .map(|(event, receipt)| (event, receipt))
            .collect();
        events.sort_unstable_by_key(|(_, receipt)| receipt.revision);
        events
    }

    /// Committed calculated cash only. Recovery rebuilds this view from the event journal.
    #[must_use]
    pub fn clearing_postings(&self) -> &[ClearingPosting] {
        &self.clearing_postings
    }

    #[must_use]
    pub const fn scope(&self) -> &FinancialScope {
        &self.scope
    }

    #[must_use]
    pub const fn cash_authority(&self) -> CashAuthority {
        self.authority
    }

    #[must_use]
    pub const fn last_effective(&self) -> Option<UnixNanos> {
        self.last_effective
    }

    /// Retained financial positions, including closed cycles.
    pub fn positions(&self) -> impl Iterator<Item = (&str, &FinancialPosition)> {
        self.positions
            .iter()
            .map(|(id, record)| (id.as_str(), &record.state))
    }

    /// Verify that a mark can revalue settled title without skipping a lifecycle event.
    ///
    /// # Errors
    /// Returns an error if the position is unknown or its terms history is inconsistent.
    pub fn validate_bond_mark(
        &self,
        book: &TermsBook,
        position_id: &str,
        quote: &super::PublishedBondQuote,
    ) -> anyhow::Result<()> {
        let record = self
            .positions
            .get(position_id)
            .context("unknown bond position")?;
        anyhow::ensure!(
            quote.trade_at == quote.settlement_at
                && record.state.last_at() <= quote.trade_at
                && book
                    .resolve(quote.instrument, quote.trade_at, quote.trade_at)?
                    .id
                    == quote.terms_id,
            "bond mark outside position or publication clock"
        );
        record.check_bond_terms(book, quote, quote.trade_at)
    }

    /// Retained detached claims, including paid rights.
    pub fn claims(&self) -> impl Iterator<Item = (&str, &FinancialClaim)> {
        self.claims.iter().map(|(id, claim)| (id.as_str(), claim))
    }

    /// Confirmed executions not yet settled.
    pub fn pending_bond_fills(&self) -> impl Iterator<Item = &PendingBondFill> {
        self.pending_bonds.values()
    }

    /// Isolated single-currency futures book, without other outstanding claims
    /// or collateral. Used by explicit futures clearing schedules.
    #[must_use]
    pub fn is_isolated_futures_book(&self, currency: Currency) -> bool {
        self.balances.len() == 1
            && self.balances.contains_key(&currency)
            && self.premiums.is_empty()
            && self.claims.is_empty()
            && self.corporate_receivables.is_empty()
            && self.corporate_losses.is_empty()
            && self.pending_bonds.is_empty()
            && self.bond_orders.is_empty()
            && self.positions.values().all(|p| {
                p.state.currency() == currency
                    && matches!(p.state.treatment(), PositionTreatment::Futures(_))
            })
    }

    /// Futures and nonnegative RUB security inventory originating exclusively
    /// from derivative delivery. Delivered securities are not cash collateral.
    #[must_use]
    pub fn is_futures_delivery_book(&self, currency: Currency) -> bool {
        self.balances.contains_key(&currency)
            && self
                .opening_cash
                .iter()
                .all(|cash| cash.currency == currency || cash.amount_nanos == 0)
            && self
                .balances
                .iter()
                .all(|(code, amount)| *code == currency || *amount >= 0)
            && self.premiums.values().all(|p| {
                p.amount.currency == currency
                    && p.reserved_cash.currency == currency
                    && if p.settled {
                        p.reserved_cash.amount_nanos == 0
                    } else {
                        p.reserved_cash.amount_nanos
                            == p.amount.amount_nanos.saturating_neg().max(0)
                    }
            })
            && self.claims.is_empty()
            && self.corporate_receivables.is_empty()
            && self.corporate_losses.is_empty()
            && self.pending_bonds.is_empty()
            && self.bond_orders.is_empty()
            && self.positions.values().all(|p| {
                p.state.currency() == currency
                    && (matches!(
                        p.state.treatment(),
                        PositionTreatment::Futures(_)
                            | PositionTreatment::PremiumOption
                            | PositionTreatment::MarginedOption(_)
                    ) || (p.state.treatment() == PositionTreatment::Spot
                        && p.state.financial_origin().is_some()
                        && p.state.quantity() >= Decimal::ZERO))
            })
    }

    /// RUB derivatives and bonds, plus fully paid long-only spot securities
    /// in declared settlement currencies and nonnegative foreign cash.
    /// Foreign cash may cover derivative margin only through the risk owner.
    #[must_use]
    pub fn is_mixed_cash_book(&self, currency: Currency) -> bool {
        self.balances.contains_key(&currency)
            && self
                .opening_cash
                .iter()
                .all(|cash| cash.currency == currency || cash.amount_nanos == 0)
            && self
                .balances
                .iter()
                .all(|(code, amount)| *code == currency || *amount >= 0)
            && self.premiums.values().all(|p| {
                p.amount.currency == currency
                    && p.reserved_cash.currency == currency
                    && if p.settled {
                        p.reserved_cash.amount_nanos == 0
                    } else {
                        p.reserved_cash.amount_nanos
                            == p.amount.amount_nanos.saturating_neg().max(0)
                    }
            })
            && self.corporate_receivables.values().all(|(money, _)| {
                money.amount_nanos > 0 && self.balances.contains_key(&money.currency)
            })
            && self.claims.values().all(|c| {
                (c.currency() == currency
                    || (c.kind() == RightKind::Dividend
                        && c.quantity() >= Decimal::ZERO
                        && self.balances.contains_key(&c.currency())))
                    && c.funding().iter().all(|money| money.amount_nanos == 0)
            })
            && self
                .pending_bonds
                .values()
                .all(|p| p.reserved_cash.currency == currency)
            && self
                .bond_orders
                .values()
                .all(|p| p.reserved_cash.currency == currency)
            && self.positions.values().all(|p| match p.state.treatment() {
                PositionTreatment::Futures(_)
                | PositionTreatment::PremiumOption
                | PositionTreatment::MarginedOption(_) => p.state.currency() == currency,
                PositionTreatment::Spot => {
                    self.balances.contains_key(&p.state.currency())
                        && p.state.quantity() >= Decimal::ZERO
                }
                PositionTreatment::Bond => {
                    p.state.currency() == currency && p.state.quantity() >= Decimal::ZERO
                }
                #[allow(unreachable_patterns)]
                _ => false,
            })
    }

    /// Refuses mixed financial books: bond snapshots cannot silently omit
    /// another currency, derivative premium or non-bond position.
    #[must_use]
    pub fn is_single_currency_bond_book(&self, currency: Currency) -> bool {
        self.balances.len() == 1
            && self.balances.contains_key(&currency)
            && self.premiums.is_empty()
            && self.corporate_receivables.is_empty()
            && self.corporate_losses.is_empty()
            && self.positions.values().all(|p| {
                p.state.currency() == currency && p.state.treatment() == PositionTreatment::Bond
            })
            && self
                .claims
                .values()
                .all(|c| c.currency() == currency && c.kind() == RightKind::Coupon)
            && self
                .pending_bonds
                .values()
                .all(|p| p.reserved_cash.currency == currency)
            && self
                .bond_orders
                .values()
                .all(|p| p.reserved_cash.currency == currency)
    }

    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    #[must_use]
    pub const fn last_sequence(&self) -> Option<u64> {
        self.last_sequence
    }

    /// Cumulative signed cash exchange legs outside the security position basis.
    /// Their observation-currency sum includes exchange fees and FX gains/losses.
    pub fn fx_cash_flows(&self) -> impl Iterator<Item = ExactMoney> + '_ {
        self.fx_cash_flows
            .iter()
            .map(|(currency, amount_nanos)| ExactMoney {
                currency: *currency,
                amount_nanos: *amount_nanos,
            })
    }

    /// Retained exact cash balances, including explicitly initialized zero wallets.
    pub fn cash_balances(&self) -> impl Iterator<Item = ExactMoney> + '_ {
        self.balances
            .iter()
            .map(|(currency, amount_nanos)| ExactMoney {
                currency: *currency,
                amount_nanos: *amount_nanos,
            })
    }

    /// Return confirmed cash option settlements before fees for this wallet.
    ///
    /// # Errors
    /// Returns an error if the wallet is missing, broker owned or contains unpublished payments.
    pub fn posted_option_cash(
        &self,
        currency: Currency,
        at: UnixNanos,
    ) -> anyhow::Result<super::PostedOptionCash> {
        anyhow::ensure!(
            self.authority == CashAuthority::Calculated && self.balances.contains_key(&currency),
            "expected calculated option wallet"
        );
        let Some((statement, published)) = self.option_cash.get(&currency) else {
            return Ok(super::PostedOptionCash::default());
        };
        anyhow::ensure!(*published <= at, "unpublished option settlement");
        Ok(statement.clone())
    }

    /// Return the cumulative clearing payments for a calculated wallet.
    /// No amount is inferred from trade prices or changes to collateral.
    ///
    /// # Errors
    /// Returns an error if the wallet is missing, broker owned or contains unpublished clearing.
    pub fn posted_variation_margin(
        &self,
        currency: Currency,
        at: UnixNanos,
    ) -> anyhow::Result<super::PostedVariationMargin> {
        anyhow::ensure!(
            self.authority == CashAuthority::Calculated && self.balances.contains_key(&currency),
            "expected calculated clearing wallet"
        );
        let Some((statement, published)) = self.posted_margin.get(&currency) else {
            return Ok(super::PostedVariationMargin::default());
        };
        anyhow::ensure!(*published <= at, "unpublished variation margin");
        Ok(statement.clone())
    }

    /// Signed external capital since opening for a single reporting currency.
    ///
    /// # Errors
    /// Returns an error if transfers require FX conversion or are not yet published.
    pub fn net_transfers_at(
        &self,
        currency: Currency,
        at: UnixNanos,
    ) -> anyhow::Result<Option<i128>> {
        if self.transfers.is_empty() {
            return Ok(None);
        }
        let (amount, published) = self
            .transfers
            .get(&currency)
            .context("foreign cash transfer")?;
        anyhow::ensure!(
            self.transfers.len() == 1 && *published <= at,
            "unsupported foreign or unpublished cash transfer"
        );
        Ok(Some(*amount))
    }

    #[must_use]
    pub fn balance(&self, currency: Currency) -> Option<i128> {
        self.balances.get(&currency).copied()
    }

    #[must_use]
    pub fn position(&self, id: &str) -> Option<&FinancialPosition> {
        self.positions.get(id).map(|record| &record.state)
    }

    #[must_use]
    pub fn claim(&self, id: &str) -> Option<&FinancialClaim> {
        self.claims.get(id)
    }

    /// Outstanding premium claims, independent of whether the option is open.
    pub fn pending_premiums(&self) -> impl Iterator<Item = (&str, &DeferredPremium)> {
        self.premiums
            .iter()
            .filter(|(_, p)| !p.settled)
            .map(|(id, p)| (id.as_str(), p))
    }

    /// Cash committed to unpaid premium payables; receivables never offset it.
    ///
    /// # Errors
    /// Returns an error if the pending premium reserves overflow.
    pub fn reserved_premium_cash(&self, currency: Currency) -> anyhow::Result<i128> {
        self.pending_premiums()
            .filter(|(_, p)| p.reserved_cash.currency == currency)
            .try_fold(0_i128, |total, (_, p)| {
                total
                    .checked_add(p.reserved_cash.amount_nanos)
                    .context("premium reserve overflow")
            })
    }

    #[must_use]
    pub fn next_premium_deadline(&self) -> Option<UnixNanos> {
        self.pending_premiums().map(|(_, p)| p.payment_at).min()
    }

    #[must_use]
    pub fn premium(&self, id: &str) -> Option<&DeferredPremium> {
        self.premiums.get(id)
    }

    /// Outstanding exact corporate compensation, not cash or margin funding.
    pub fn corporate_receivables(&self) -> impl Iterator<Item = (&str, ExactMoney, UnixNanos)> {
        self.corporate_receivables
            .iter()
            .map(|(id, (money, at))| (id.as_str(), *money, *at))
    }

    /// Cumulative independently evidenced corporate write-offs, in native currency.
    pub fn corporate_losses(&self) -> impl Iterator<Item = ExactMoney> + '_ {
        self.corporate_losses
            .iter()
            .map(|(currency, amount_nanos)| ExactMoney {
                currency: *currency,
                amount_nanos: *amount_nanos,
            })
    }

    #[must_use]
    pub fn next_corporate_deadline(&self) -> Option<UnixNanos> {
        self.corporate_receivables.values().map(|(_, at)| *at).min()
    }

    /// Read an unsettled bond execution, if retained.
    #[must_use]
    pub fn pending_bond(
        &self,
        instrument: InstrumentId,
        trade_id: &str,
    ) -> Option<&PendingBondFill> {
        self.pending_bonds.get(&(instrument, trade_id.to_owned()))
    }

    /// Returns an outstanding bond order reservation.
    #[must_use]
    pub fn reserved_bond_order(&self, order_id: &str) -> Option<&ReservedBondOrder> {
        self.bond_orders.get(order_id)
    }

    /// Iterate only active reservations; consumers must impose deterministic priority.
    pub fn reserved_bond_orders(&self) -> impl Iterator<Item = (&str, &ReservedBondOrder)> {
        self.bond_orders
            .iter()
            .map(|(id, order)| (id.as_str(), order))
    }

    /// Quantity committed to an irrevocable issuer offer (not cash collateral).
    #[must_use]
    pub fn reserved_buyback_title(&self, position_id: &str) -> Decimal {
        self.buybacks
            .get(position_id)
            .map_or(Decimal::ZERO, |entry| entry.2)
    }

    /// Settled title available after irrevocable issuer acceptance, before
    /// subtracting ordinary order and pending trade reservations.
    ///
    /// # Errors
    /// Returns an error if the operation encounters a missing or incompatible position or
    /// unrepresentable title quantities.
    pub fn untendered_bond_title(&self, position_id: &str) -> anyhow::Result<Decimal> {
        let quantity = self
            .position(position_id)
            .map_or(Decimal::ZERO, FinancialPosition::quantity);
        let free = quantity_add(quantity, -self.reserved_buyback_title(position_id))?;
        anyhow::ensure!(
            free >= Decimal::ZERO,
            "issuer reservation exceeds settled title"
        );
        Ok(free)
    }

    fn pending_bond_sales(&self, position_id: &str) -> anyhow::Result<Decimal> {
        self.pending_bonds
            .values()
            .filter(|fill| fill.position_id == position_id && fill.delta < Decimal::ZERO)
            .try_fold(Decimal::ZERO, |sum, fill| quantity_add(sum, fill.delta))
    }

    /// Settled units free of issuer commitments, unfilled sales and pending deliveries.
    /// Pending purchases add no title. Order admission still checks timing and terms.
    ///
    /// # Errors
    /// Returns an error if the position is not a bond, reservations exceed settled units
    /// or the quantity cannot be represented exactly.
    pub fn available_bond_title(&self, position_id: &str) -> anyhow::Result<Decimal> {
        anyhow::ensure!(
            self.position(position_id)
                .is_none_or(|position| position.treatment() == PositionTreatment::Bond),
            "expected bond position"
        );
        let remaining = quantity_add(
            self.untendered_bond_title(position_id)?,
            self.pending_bond_sales(position_id)?,
        )?;
        let free = self
            .bond_orders
            .values()
            .filter(|order| order.position_id == position_id && order.delta < Decimal::ZERO)
            .try_fold(remaining, |sum, order| quantity_add(sum, order.delta))?;
        anyhow::ensure!(free >= Decimal::ZERO, "bond sales exceed settled title");
        Ok(free)
    }

    /// Latest permitted settlement for new transactions on tendered title.
    #[must_use]
    pub fn buyback_settlement_at(&self, position_id: &str) -> Option<UnixNanos> {
        self.buybacks.get(position_id).map(|entry| entry.3)
    }

    /// Total collateral for unfilled bond orders in one currency.
    ///
    /// # Errors
    /// Returns an error if it encounters aggregate overflow.
    pub fn reserved_bond_order_cash(&self, currency: Currency) -> anyhow::Result<i128> {
        self.bond_orders
            .values()
            .filter(|p| p.reserved_cash.currency == currency)
            .try_fold(0_i128, |total, p| {
                total
                    .checked_add(p.reserved_cash.amount_nanos)
                    .context("bond order reserve overflow")
            })
    }

    /// Earliest retained expiry or settlement boundary. An external event
    /// scheduler must query again after every admitted command or deadline.
    #[must_use]
    pub fn next_bond_deadline(&self) -> Option<UnixNanos> {
        self.bond_orders
            .values()
            .filter_map(|order| order.expires_at)
            .chain(
                self.pending_bonds
                    .values()
                    .map(|fill| fill.quote.settlement_at),
            )
            .min()
    }

    /// Processes every retained expiry and settlement due at the earliest exact
    /// timestamp as one replayable batch. Expiries precede settlements; each
    /// group is ordered by its immutable identity, not hash iteration order.
    /// No new execution, quote, fee, calendar or broker evidence is inferred.
    ///
    /// # Errors
    /// Returns an error if it encounters skipped/early deadlines, invalid economics, oversized
    /// batches, or any failed transition, leaving all reservations and balances intact.
    pub fn advance_bond_deadline(
        &mut self,
        book: &TermsBook,
        at: UnixNanos,
    ) -> anyhow::Result<Vec<FinancialReceipt>> {
        anyhow::ensure!(
            self.authority == CashAuthority::Calculated,
            "automatic bond deadlines require calculated cash authority"
        );
        anyhow::ensure!(
            self.next_bond_deadline() == Some(at),
            "not the earliest bond deadline"
        );
        let mut due: Vec<(u8, String, String, FinancialAction)> = Vec::new();

        for (id, order) in &self.bond_orders {
            if order.expires_at == Some(at) {
                due.push((
                    0,
                    id.clone(),
                    order.source_sha256.clone(),
                    FinancialAction::ExpireBondOrder {
                        order_id: id.clone(),
                    },
                ));
            }
        }

        for ((instrument, trade_id), fill) in &self.pending_bonds {
            if fill.quote.settlement_at == at {
                let identity = serde_json::to_string(&(instrument, trade_id))?;
                due.push((
                    1,
                    identity,
                    fill.source_sha256.clone(),
                    FinancialAction::SettledBondFill {
                        position_id: fill.position_id.clone(),
                        trade_id: trade_id.clone(),
                        quote: fill.quote.clone(),
                        delta: fill.delta,
                        commission: fill.commission,
                    },
                ));
            }
        }
        anyhow::ensure!(
            !due.is_empty() && due.len() <= 4096,
            "invalid bond deadline batch size"
        );
        due.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let mut sequence = self.last_sequence.unwrap_or(0);
        let mut revision = self.revision;
        let mut events = Vec::with_capacity(due.len());
        for (kind, identity, source_sha256, action) in due {
            let key = serde_json::to_vec(&(at, kind, identity))?;
            let event_id = format!("bond-clock:{}", blake3::hash(&key).to_hex());
            anyhow::ensure!(
                !self.receipts.contains_key(&event_id),
                "bond clock event identity collision"
            );
            sequence = sequence
                .checked_add(1)
                .context("bond clock sequence overflow")?;
            events.push(FinancialEvent {
                scope: self.scope.clone(),
                event_id,
                source_sha256,
                effective_at: at,
                available_at: at,
                sequence,
                expected_revision: revision,
                action,
            });
            revision = revision
                .checked_add(1)
                .context("bond clock revision overflow")?;
        }
        self.apply_batch(book, events)
    }

    /// Cash reserved by unsettled bonds, excluding other collateral mechanisms.
    ///
    /// # Errors
    /// Returns an error if it encounters an overflowing aggregate.
    pub fn reserved_bond_cash(&self, currency: Currency) -> anyhow::Result<i128> {
        self.pending_bonds
            .values()
            .filter(|p| p.reserved_cash.currency == currency)
            .try_fold(0_i128, |total, p| {
                total
                    .checked_add(p.reserved_cash.amount_nanos)
                    .context("bond cash reserve overflow")
            })
    }

    /// Applies a staged transition. Identical event replay returns its old receipt;
    /// conflicting event identity, stale revision, unknown terms or invalid cash fail
    /// without changing positions, cash, trade identities or receipt history.
    ///
    /// # Errors
    /// Returns an error if it encounters unsupported transitions, bad scope/chronology,
    /// arithmetic or evidence conflicts.
    #[expect(clippy::too_many_lines)]
    pub fn apply(
        &mut self,
        book: &TermsBook,
        event: FinancialEvent,
    ) -> anyhow::Result<FinancialReceipt> {
        anyhow::ensure!(event.scope == self.scope, "financial scope mismatch");
        anyhow::ensure!(valid_identity(&event.event_id), "invalid event identity");
        if let Some((prior, receipt)) = self.receipts.get(&event.event_id) {
            anyhow::ensure!(prior == &event, "conflicting financial event identity");
            return Ok(receipt.clone());
        }
        anyhow::ensure!(
            event.expected_revision == self.revision,
            "stale financial projection"
        );
        anyhow::ensure!(
            event.source_sha256.len() == 64
                && event
                    .source_sha256
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
            "invalid evidence digest"
        );
        anyhow::ensure!(
            event.effective_at <= event.available_at,
            "event is not yet available"
        );
        anyhow::ensure!(
            self.last_sequence.is_none_or(|last| event.sequence > last),
            "out-of-order source sequence"
        );
        anyhow::ensure!(
            self.last_effective
                .is_none_or(|last| event.effective_at >= last),
            "out-of-order financial event"
        );
        anyhow::ensure!(
            self.pending_bonds
                .values()
                .all(|p| event.effective_at <= p.quote.settlement_at),
            "missed bond settlement deadline"
        );
        anyhow::ensure!(
            self.bond_orders
                .values()
                .all(|order| order.expires_at.is_none_or(|at| event.effective_at <= at)),
            "missed bond order expiration; cancel at deadline before advancing"
        );
        anyhow::ensure!(
            self.next_corporate_deadline()
                .is_none_or(|due| event.effective_at <= due),
            "missed corporate compensation payment deadline"
        );
        anyhow::ensure!(
            self.buybacks
                .values()
                .all(|entry| event.effective_at <= entry.3),
            "missed issuer buyback settlement deadline"
        );
        let revision = self
            .revision
            .checked_add(1)
            .context("projection revision overflow")?;
        let mut posting = None;
        let mut replacements = Vec::new();
        let mut trade = None;
        let mut reported = None;
        let mut claim = None;
        let mut option_cash = None;
        let mut premium = None;
        let mut corporate_add = None;
        let mut corporate_remove = None;
        let mut corporate_loss = None;
        let mut fx_changes = Vec::new();
        let mut right = None;
        let mut pending_add = None;
        let mut pending_remove = None;
        let mut order_add = None;
        let mut order_remove = None;
        let mut buyback_add = None;
        let mut buyback_remove = None;
        // Normalize execution of a reserved order into the existing confirmed-fill
        // path. The original event (including order identity) is retained for replay.
        let execution = match &event.action {
            FinancialAction::ExecuteReservedBondOrder {
                order_id,
                trade_id,
                quote,
                commission,
            } => Some((order_id, trade_id, quote, commission, None)),
            FinancialAction::PartiallyExecuteReservedBondOrder {
                order_id,
                trade_id,
                quote,
                quantity,
                commission,
            } => Some((order_id, trade_id, quote, commission, Some(*quantity))),
            _ => None,
        };
        let execution_order_id = execution.map(|(id, _, _, _, _)| id.clone());
        let normalized = if let Some((order_id, trade_id, quote, commission, partial)) = execution {
            let order = self
                .bond_orders
                .get(order_id)
                .context("unknown open bond order")?;
            anyhow::ensure!(
                quote.instrument == order.limit.instrument
                    && quote.trade_at >= order.limit.trade_at
                    && quote.settlement_at == order.limit.settlement_at
                    && quote.terms_id == order.limit.terms_id
                    && commission.currency == order.fee_bound.currency
                    && commission.amount_nanos <= order.fee_bound.amount_nanos,
                "bond execution differs from order settlement or fee bound"
            );
            anyhow::ensure!(
                order.expires_at.is_none_or(|at| quote.trade_at < at),
                "bond execution at or after order expiration"
            );
            let buy = order.delta > Decimal::ZERO;
            anyhow::ensure!(
                if buy {
                    quote.clean_percent <= order.limit.clean_percent
                } else {
                    quote.clean_percent >= order.limit.clean_percent
                },
                "bond execution violates clean limit"
            );
            let quantity = partial.unwrap_or(order.delta.abs());
            anyhow::ensure!(
                quantity > Decimal::ZERO && partial.is_none_or(|qty| qty < order.delta.abs()),
                "partial bond quantity must be strictly smaller than remaining quantity"
            );
            let side = if buy {
                crate::enums::OrderSide::Buy
            } else {
                crate::enums::OrderSide::Sell
            };
            order.bond.order_economics(
                book,
                quote,
                side,
                quantity,
                ExactMoney {
                    currency: commission.currency,
                    amount_nanos: commission.amount_nanos.max(0),
                },
            )?;
            let value = order
                .bond
                .consideration(book, quote, quantity, super::QuantityUnit::Native)?
                .dirty()?;
            let required = (if buy { value.amount_nanos } else { 0 })
                .checked_add(commission.amount_nanos.max(0))
                .context("bond order cost overflow")?;
            anyhow::ensure!(
                required <= order.reserved_cash.amount_nanos,
                "bond execution exceeds reserved cash"
            );
            let delta = if buy { quantity } else { -quantity };

            if partial.is_some() {
                let mut remainder = order.clone();
                remainder.delta = quantity_add(order.delta, -delta)?;
                remainder.fee_bound.amount_nanos = order
                    .fee_bound
                    .amount_nanos
                    .checked_sub(commission.amount_nanos.max(0))
                    .context("remaining bond fee overflow")?;
                remainder.reserved_cash = order
                    .bond
                    .order_economics(
                        book,
                        &order.limit,
                        side,
                        remainder.delta.abs(),
                        remainder.fee_bound,
                    )?
                    .cash_required;
                anyhow::ensure!(
                    required
                        .checked_add(remainder.reserved_cash.amount_nanos)
                        .context("combined partial bond reserve overflow")?
                        <= order.reserved_cash.amount_nanos,
                    "partial execution and remainder exceed reserved collateral"
                );
                order_add = Some((order_id.clone(), remainder));
            }
            order_remove = Some(order_id.clone());
            Some(FinancialAction::ReserveBondFill {
                position_id: order.position_id.clone(),
                trade_id: trade_id.clone(),
                quote: quote.clone(),
                delta,
                commission: *commission,
            })
        } else if let FinancialAction::ReplaceBondOrder {
            order_id,
            expected_sequence,
            limit,
            quantity,
            fee_bound,
        } = &event.action
        {
            let prior = self
                .bond_orders
                .get(order_id)
                .context("unknown open bond order")?;
            anyhow::ensure!(
                prior.reservation_sequence == *expected_sequence
                    && *quantity > Decimal::ZERO
                    && prior.limit.instrument == limit.instrument
                    && prior.limit.terms_id == limit.terms_id
                    && prior.limit.settlement_at == limit.settlement_at
                    && prior.limit.trade_at <= limit.trade_at
                    && prior.source_sha256 == event.source_sha256,
                "bond replacement differs from current reservation"
            );
            order_remove = Some(order_id.clone());
            Some(FinancialAction::ReserveBondOrder {
                order_id: order_id.clone(),
                position_id: prior.position_id.clone(),
                bond: prior.bond.clone(),
                limit: limit.clone(),
                delta: if prior.delta > Decimal::ZERO {
                    *quantity
                } else {
                    -*quantity
                },
                fee_bound: *fee_bound,
                expires_at: prior.expires_at,
            })
        } else {
            None
        };
        let changes = match normalized.as_ref().unwrap_or(&event.action) {
            FinancialAction::Fill {
                position_id,
                instrument,
                terms_id,
                treatment,
                trade_id,
                delta,
                price,
                accrued_per_bond,
                commission,
            } => {
                anyhow::ensure!(
                    valid_identity(position_id) && valid_identity(trade_id),
                    "invalid fill identity"
                );
                let key = (*instrument, trade_id.clone());
                anyhow::ensure!(
                    !self.trades.contains_key(&key),
                    "trade already applied under another event"
                );
                let terms = book.resolve(*instrument, event.effective_at, event.available_at)?;
                anyhow::ensure!(&terms.id == terms_id, "fill terms identity mismatch");
                let empty = FinancialPosition::empty(*instrument, *treatment, terms.money.currency);
                let prior = self.positions.get(position_id).map_or(&empty, |r| &r.state);
                anyhow::ensure!(
                    prior.instrument() == *instrument && prior.treatment() == *treatment,
                    "position identity/treatment mismatch"
                );
                let (state, effect) = prior.prepare_fill(
                    terms.money,
                    trade_id,
                    event.effective_at,
                    *delta,
                    *price,
                    *accrued_per_bond,
                    *commission,
                )?;
                replacements.push((
                    position_id.clone(),
                    PositionRecord {
                        state,
                        terms_id: terms_id.clone(),
                    },
                ));
                trade = Some((
                    key,
                    TradeFee {
                        latest_event: event.event_id.clone(),
                        total: *commission,
                        closing: None,
                        remaining: position_id.clone(),
                        whole: delta.abs(),
                    },
                ));
                effects(effect)
            }
            FinancialAction::ReserveBondOrder {
                order_id,
                position_id,
                bond,
                limit,
                delta,
                fee_bound,
                expires_at,
            } => {
                anyhow::ensure!(
                    self.authority == CashAuthority::Calculated
                        && valid_identity(order_id)
                        && valid_identity(position_id)
                        && (order_remove.as_ref() == Some(order_id)
                            || !self.bond_order_ids.contains(order_id))
                        && event.effective_at == limit.trade_at
                        && event.available_at == event.effective_at
                        && limit.trade_at < limit.settlement_at
                        && !delta.is_zero(),
                    "invalid bond order identity or chronology"
                );
                anyhow::ensure!(
                    expires_at.is_none_or(|at| limit.trade_at < at && at <= limit.settlement_at),
                    "invalid bond order expiration"
                );
                anyhow::ensure!(
                    self.bond_orders
                        .iter()
                        .all(|(id, order)| order.position_id != *position_id
                            || Some(id) == order_remove.as_ref()),
                    "bond position already reserved"
                );
                let mut pending_sales = Decimal::ZERO;

                for fill in self
                    .pending_bonds
                    .values()
                    .filter(|p| p.position_id == *position_id)
                {
                    anyhow::ensure!(
                        order_remove.as_ref() == Some(order_id)
                            && fill.order_id.as_ref() == Some(order_id)
                            && fill.quote.settlement_at == limit.settlement_at
                            && fill.delta.is_sign_negative() == delta.is_sign_negative(),
                        "bond position already reserved"
                    );
                    pending_sales = quantity_add(pending_sales, fill.delta.min(Decimal::ZERO))?;
                }
                let side = if *delta > Decimal::ZERO {
                    crate::enums::OrderSide::Buy
                } else {
                    crate::enums::OrderSide::Sell
                };
                let economics = bond.order_economics(book, limit, side, delta.abs(), *fee_bound)?;
                let terms = bond_fill_terms(book, limit, limit.trade_at, *fee_bound)?;
                let empty = FinancialPosition::empty(
                    bond.id(),
                    PositionTreatment::Bond,
                    terms.money.currency,
                );
                let prior = self.positions.get(position_id).map_or(&empty, |r| &r.state);
                anyhow::ensure!(
                    prior.instrument() == bond.id()
                        && prior.treatment() == PositionTreatment::Bond
                        && prior.currency() == terms.money.currency
                        && quantity_add(self.untendered_bond_title(position_id)?, pending_sales)?
                            >= economics.title_required
                        && self
                            .buyback_settlement_at(position_id)
                            .is_none_or(|at| limit.settlement_at < at),
                    "unavailable settled title for bond order"
                );

                if let Some(record) = self.positions.get(position_id) {
                    record.check_bond_terms(book, limit, limit.trade_at)?;
                }
                prior.prepare_fill(
                    terms.money,
                    order_id,
                    limit.settlement_at,
                    *delta,
                    limit.clean_percent,
                    Some(limit.accrued_per_bond),
                    *fee_bound,
                )?;
                order_add = Some((
                    order_id.clone(),
                    ReservedBondOrder {
                        reservation_sequence: event.sequence,
                        source_sha256: event.source_sha256.clone(),
                        position_id: position_id.clone(),
                        bond: bond.clone(),
                        limit: limit.clone(),
                        delta: *delta,
                        fee_bound: *fee_bound,
                        expires_at: *expires_at,
                        reserved_cash: economics.cash_required,
                    },
                ));
                Vec::new()
            }
            FinancialAction::CancelBondOrder { order_id } => {
                anyhow::ensure!(
                    self.bond_orders.contains_key(order_id),
                    "unknown open bond order"
                );
                order_remove = Some(order_id.clone());
                Vec::new()
            }
            FinancialAction::ExpireBondOrder { order_id } => {
                let order = self
                    .bond_orders
                    .get(order_id)
                    .context("unknown open bond order")?;
                anyhow::ensure!(
                    order.expires_at == Some(event.effective_at)
                        && event.available_at == event.effective_at
                        && order.source_sha256 == event.source_sha256,
                    "invalid bond expiry clock or source"
                );
                order_remove = Some(order_id.clone());
                Vec::new()
            }
            FinancialAction::ExecuteReservedBondOrder { .. }
            | FinancialAction::PartiallyExecuteReservedBondOrder { .. }
            | FinancialAction::ReplaceBondOrder { .. } => {
                anyhow::bail!("bond order action was not normalized");
            }
            FinancialAction::ReserveBondFill {
                position_id,
                trade_id,
                quote,
                delta,
                commission,
            } => {
                anyhow::ensure!(
                    self.authority == CashAuthority::Calculated,
                    "bond reserves require calculated cash authority"
                );
                anyhow::ensure!(
                    valid_identity(position_id)
                        && valid_identity(trade_id)
                        && !delta.is_zero()
                        && event.effective_at == quote.trade_at
                        && quote.trade_at < quote.settlement_at
                        && event.available_at < quote.settlement_at,
                    "invalid pending bond identity or chronology"
                );
                let key = (quote.instrument, trade_id.clone());
                anyhow::ensure!(
                    !self.trades.contains_key(&key) && !self.pending_bonds.contains_key(&key),
                    "bond trade already retained"
                );
                anyhow::ensure!(
                    self.pending_bonds
                        .values()
                        .filter(|p| p.position_id == *position_id)
                        .all(|p| execution_order_id.is_some()
                            && p.order_id == execution_order_id
                            && p.quote.settlement_at == quote.settlement_at
                            && p.delta.is_sign_negative() == delta.is_sign_negative()),
                    "unsettled bond executions must belong to the same reserved order"
                );
                let terms = bond_fill_terms(book, quote, quote.trade_at, *commission)?;
                let consideration = quote
                    .consideration(book, *delta, super::QuantityUnit::Native)?
                    .dirty()?;
                let empty = FinancialPosition::empty(
                    quote.instrument,
                    PositionTreatment::Bond,
                    terms.money.currency,
                );
                let prior = self.positions.get(position_id).map_or(&empty, |r| &r.state);
                anyhow::ensure!(
                    prior.instrument() == quote.instrument
                        && prior.treatment() == PositionTreatment::Bond
                        && prior.currency() == terms.money.currency
                        && prior.quantity() >= Decimal::ZERO
                        && quantity_add(prior.quantity(), *delta)? >= Decimal::ZERO,
                    "unavailable settled title or mismatched bond position"
                );
                // Include every unsettled sale and the unexecuted remainder when
                // testing title. Never let a pending buy finance a sale.
                let pending_sales = self.pending_bond_sales(position_id)?;
                let remaining_sale = order_add
                    .as_ref()
                    .map_or(Decimal::ZERO, |(_, order)| order.delta.min(Decimal::ZERO));
                let required_title = quantity_add(
                    quantity_add(pending_sales, (*delta).min(Decimal::ZERO))?,
                    remaining_sale,
                )?;
                anyhow::ensure!(
                    quantity_add(self.untendered_bond_title(position_id)?, required_title)?
                        >= Decimal::ZERO
                        && self
                            .buyback_settlement_at(position_id)
                            .is_none_or(|at| quote.settlement_at < at),
                    "aggregate bond sales exceed untendered settled title or cross issuer settlement"
                );
                // Validate the intended position transition without advancing the real ledger.
                if let Some(record) = self.positions.get(position_id) {
                    record.check_bond_terms(book, quote, quote.trade_at)?;
                }
                prior.prepare_fill(
                    terms.money,
                    trade_id,
                    quote.settlement_at,
                    *delta,
                    quote.clean_percent,
                    Some(quote.accrued_per_bond),
                    *commission,
                )?;
                // No anticipated sale proceeds or rebates fund another execution.
                let reserve = consideration
                    .amount_nanos
                    .max(0)
                    .checked_add(commission.amount_nanos.max(0))
                    .context("bond reserve overflow")?;
                pending_add = Some((
                    key,
                    PendingBondFill {
                        order_id: execution_order_id,
                        source_sha256: event.source_sha256.clone(),
                        position_id: position_id.clone(),
                        trade_id: trade_id.clone(),
                        quote: quote.clone(),
                        delta: *delta,
                        commission: *commission,
                        reserved_cash: ExactMoney {
                            currency: consideration.currency,
                            amount_nanos: reserve,
                        },
                    },
                ));
                Vec::new()
            }
            FinancialAction::SettledBondFill {
                position_id,
                trade_id,
                quote,
                delta,
                commission,
            } => {
                anyhow::ensure!(
                    valid_identity(position_id) && valid_identity(trade_id) && !delta.is_zero(),
                    "invalid settled bond fill identity or quantity"
                );
                anyhow::ensure!(
                    event.effective_at == quote.settlement_at,
                    "bond financial fill must occur at settlement"
                );
                let key = (quote.instrument, trade_id.clone());
                anyhow::ensure!(
                    !self.trades.contains_key(&key),
                    "bond trade already applied"
                );

                if let Some(pending) = self.pending_bonds.get(&key) {
                    anyhow::ensure!(
                        pending.position_id == *position_id
                            && pending.quote == *quote
                            && pending.delta == *delta
                            && pending.commission == *commission,
                        "settlement conflicts with retained bond execution"
                    );
                    pending_remove = Some(key.clone());
                }
                let terms = bond_fill_terms(book, quote, event.available_at, *commission)?;
                let consideration = quote
                    .consideration(book, *delta, super::QuantityUnit::Native)?
                    .dirty()?;
                let empty = FinancialPosition::empty(
                    quote.instrument,
                    PositionTreatment::Bond,
                    terms.money.currency,
                );

                if let Some(record) = self.positions.get(position_id) {
                    record.check_bond_terms(book, quote, quote.trade_at)?;

                    if event.available_at != quote.trade_at {
                        record.check_bond_terms(book, quote, event.available_at)?;
                    }
                }
                let prior = self.positions.get(position_id).map_or(&empty, |r| &r.state);
                anyhow::ensure!(
                    prior.instrument() == quote.instrument
                        && prior.treatment() == PositionTreatment::Bond
                        && prior.quantity() >= Decimal::ZERO
                        && quantity_add(prior.quantity(), *delta)? >= Decimal::ZERO,
                    "short or mismatched bond settlement position"
                );
                anyhow::ensure!(
                    self.buyback_settlement_at(position_id)
                        .is_none_or(|at| quote.settlement_at < at),
                    "market settlement must precede issuer settlement"
                );
                let (state, effect) = prior.prepare_fill(
                    terms.money,
                    trade_id,
                    event.effective_at,
                    *delta,
                    quote.clean_percent,
                    Some(quote.accrued_per_bond),
                    *commission,
                )?;
                anyhow::ensure!(
                    state.quantity() >= self.reserved_buyback_title(position_id),
                    "market settlement consumes accepted issuer title"
                );
                anyhow::ensure!(
                    effect.consideration
                        == (ExactMoney {
                            currency: consideration.currency,
                            amount_nanos: consideration
                                .amount_nanos
                                .checked_neg()
                                .context("bond cash overflow")?
                        }),
                    "bond consideration and position cash disagree"
                );
                replacements.push((
                    position_id.clone(),
                    PositionRecord {
                        state,
                        terms_id: terms.id.clone(),
                    },
                ));
                trade = Some((
                    key,
                    TradeFee {
                        latest_event: event.event_id.clone(),
                        total: *commission,
                        closing: None,
                        remaining: position_id.clone(),
                        whole: delta.abs(),
                    },
                ));
                effects(effect)
            }
            FinancialAction::FlipFill {
                closing_position_id,
                opening_position_id,
                instrument,
                terms_id,
                trade_id,
                delta,
                price,
                accrued_per_bond,
                commission,
            } => {
                anyhow::ensure!(
                    valid_identity(closing_position_id)
                        && valid_identity(opening_position_id)
                        && valid_identity(trade_id)
                        && closing_position_id != opening_position_id,
                    "invalid flip identities"
                );
                anyhow::ensure!(
                    !self.positions.contains_key(opening_position_id),
                    "opening cycle already exists"
                );
                let key = (*instrument, trade_id.clone());
                anyhow::ensure!(
                    !self.trades.contains_key(&key),
                    "trade already applied under another event"
                );
                let prior = self
                    .positions
                    .get(closing_position_id)
                    .context("unknown closing cycle")?;
                anyhow::ensure!(
                    prior.state.instrument() == *instrument,
                    "flip instrument mismatch"
                );
                let old_quantity = prior.state.quantity();
                anyhow::ensure!(
                    !old_quantity.is_zero()
                        && !delta.is_zero()
                        && old_quantity.is_sign_negative() != delta.is_sign_negative()
                        && delta.abs() > old_quantity.abs(),
                    "fill does not cross zero"
                );
                let terms = book.resolve(*instrument, event.effective_at, event.available_at)?;
                anyhow::ensure!(&terms.id == terms_id, "flip terms identity mismatch");

                let close_delta = -old_quantity;
                let open_delta = quantity_add(*delta, old_quantity)?;
                let close_fee = commission.allocate(close_delta.abs(), delta.abs())?;
                let open_fee = commission.checked_sub(close_fee)?;
                let (closed, close_effect) = prior.state.prepare_fill(
                    terms.money,
                    trade_id,
                    event.effective_at,
                    close_delta,
                    *price,
                    *accrued_per_bond,
                    close_fee,
                )?;
                let empty = FinancialPosition::empty(
                    *instrument,
                    prior.state.treatment(),
                    terms.money.currency,
                );
                let (opened, open_effect) = empty.prepare_fill(
                    terms.money,
                    trade_id,
                    event.effective_at,
                    open_delta,
                    *price,
                    *accrued_per_bond,
                    open_fee,
                )?;
                let cash = close_effect
                    .consideration
                    .checked_add(open_effect.consideration)?;
                let fee = close_effect
                    .commission
                    .context("missing close fee")?
                    .checked_add(open_effect.commission.context("missing open fee")?)?;
                replacements.push((
                    closing_position_id.clone(),
                    PositionRecord {
                        state: closed,
                        terms_id: terms_id.clone(),
                    },
                ));
                replacements.push((
                    opening_position_id.clone(),
                    PositionRecord {
                        state: opened,
                        terms_id: terms_id.clone(),
                    },
                ));
                trade = Some((
                    key,
                    TradeFee {
                        latest_event: event.event_id.clone(),
                        total: *commission,
                        closing: Some((closing_position_id.clone(), close_delta.abs())),
                        remaining: opening_position_id.clone(),
                        whole: delta.abs(),
                    },
                ));
                vec![cash, fee]
            }
            FinancialAction::Clearing {
                position_id,
                terms_id,
                price,
                ..
            }
            | FinancialAction::PerpetualClearing {
                position_id,
                terms_id,
                price,
                ..
            } => {
                let (instrument, settlement) = match &event.action {
                    FinancialAction::Clearing { instrument, .. } => (instrument, None),
                    FinancialAction::PerpetualClearing { settlement, .. } => {
                        anyhow::ensure!(
                            self.scope.environment == "backtest"
                                && self.authority == CashAuthority::Calculated,
                            "perpetual adjustments require calculated backtest cash"
                        );
                        (&settlement.instrument, Some(settlement.as_ref()))
                    }
                    _ => anyhow::bail!("unexpected clearing action"),
                };
                let prior = self
                    .positions
                    .get(position_id)
                    .context("unknown clearing position")?;
                anyhow::ensure!(
                    prior.state.instrument() == *instrument,
                    "clearing instrument mismatch"
                );
                let terms = book.resolve(*instrument, event.effective_at, event.available_at)?;
                anyhow::ensure!(
                    &terms.id == terms_id && terms.source_sha256 == event.source_sha256,
                    "clearing terms/source mismatch"
                );
                let (state, effect, amounts) = prior.state.prepare_settlement(
                    terms.money,
                    event.effective_at,
                    *price,
                    settlement,
                )?;

                if self.authority == CashAuthority::Calculated {
                    posting = Some(ClearingPosting {
                        revision,
                        at: event.effective_at,
                        instrument: *instrument,
                        position_id: position_id.clone(),
                        quantity: prior.state.quantity(),
                        amounts,
                        net: effect.consideration,
                    });
                }
                replacements.push((
                    position_id.clone(),
                    PositionRecord {
                        state,
                        terms_id: terms_id.clone(),
                    },
                ));
                effects(effect)
            }
            FinancialAction::SecurityExchange {
                source_position_id,
                target_position_id,
                source,
                target,
                source_terms_id,
                target_terms_id,
                source_quantity,
                target_quantity,
                numerator,
                denominator,
                compensation,
                compensation_payment_at,
            } => {
                anyhow::ensure!(self.authority == CashAuthority::Calculated && source != target
                    && valid_identity(target_position_id) && !self.positions.contains_key(target_position_id)
                    && !self.bond_orders.values().any(|o| o.limit.instrument == *source || o.limit.instrument == *target)
                    && !self.pending_bonds.values().any(|f| f.quote.instrument == *source || f.quote.instrument == *target),
                    "security exchange requires a fresh successor cycle and unencumbered title");
                let prior = self
                    .positions
                    .get(source_position_id)
                    .context("missing exchange source position")?;
                let old = book.resolve(*source, event.effective_at, event.available_at)?;
                let new = book.resolve(*target, event.effective_at, event.available_at)?;
                anyhow::ensure!(
                    prior.state.instrument() == *source
                        && &prior.terms_id == source_terms_id
                        && &old.id == source_terms_id
                        && &new.id == target_terms_id
                        && prior.state.quantity() == *source_quantity,
                    "security exchange terms or position mismatch"
                );
                let (retired, received) = prior.state.prepare_security_exchange_with_cash(
                    old.money,
                    new.money,
                    *target,
                    &event.event_id,
                    event.effective_at,
                    *numerator,
                    *denominator,
                    *compensation,
                )?;
                anyhow::ensure!(
                    received.quantity() == *target_quantity,
                    "security exchange successor quantity mismatch"
                );
                replacements.push((
                    source_position_id.clone(),
                    PositionRecord {
                        state: retired,
                        terms_id: source_terms_id.clone(),
                    },
                ));
                replacements.push((
                    target_position_id.clone(),
                    PositionRecord {
                        state: received,
                        terms_id: target_terms_id.clone(),
                    },
                ));

                if let Some(due) = compensation_payment_at {
                    let (paid, _) =
                        compensation.context("deferred exchange requires cash compensation")?;
                    anyhow::ensure!(
                        *due > event.effective_at && self.balances.contains_key(&paid.currency),
                        "invalid corporate compensation payment clock or wallet"
                    );
                    corporate_add = Some((event.event_id.clone(), (paid, *due)));
                    Vec::new()
                } else {
                    compensation.map_or_else(Vec::new, |(paid, _)| vec![paid])
                }
            }
            FinancialAction::PayCorporateCompensation {
                exchange_event_id,
                paid,
            } => {
                let (amount, due) = self
                    .corporate_receivables
                    .get(exchange_event_id)
                    .context("missing or already settled corporate compensation")?;
                anyhow::ensure!(
                    self.authority == CashAuthority::Calculated
                        && paid == amount
                        && event.effective_at == *due
                        && event.available_at == *due,
                    "corporate compensation differs from retained entitlement or payment clock"
                );
                corporate_remove = Some(exchange_event_id.clone());
                vec![*paid]
            }
            FinancialAction::ResolveCorporateCompensation {
                exchange_event_id,
                paid,
                written_off,
                next_payment_at,
            } => {
                let (amount, due) = self
                    .corporate_receivables
                    .get(exchange_event_id)
                    .context("missing or already settled corporate compensation")?;
                anyhow::ensure!(
                    self.authority == CashAuthority::Calculated
                        && event.effective_at == *due
                        && event.available_at == *due
                        && paid.currency == amount.currency
                        && written_off.currency == amount.currency
                        && paid.amount_nanos >= 0
                        && written_off.amount_nanos >= 0,
                    "invalid corporate resolution clock or currency"
                );
                let reduction = paid.checked_add(*written_off)?;
                anyhow::ensure!(
                    reduction.amount_nanos <= amount.amount_nanos,
                    "corporate resolution exceeds outstanding amount"
                );
                let remaining = amount.checked_sub(reduction)?;
                anyhow::ensure!(
                    if remaining.amount_nanos == 0 {
                        next_payment_at.is_none()
                    } else {
                        next_payment_at.is_some_and(|next| next > *due)
                    },
                    "remaining corporate debt requires a strictly later payment boundary"
                );
                corporate_remove = Some(exchange_event_id.clone());
                if let Some(next) = next_payment_at {
                    corporate_add = Some((exchange_event_id.clone(), (remaining, *next)));
                }

                if written_off.amount_nanos > 0 {
                    let loss = self
                        .corporate_losses
                        .get(&amount.currency)
                        .copied()
                        .unwrap_or(0)
                        .checked_add(written_off.amount_nanos)
                        .context("corporate loss overflow")?;
                    corporate_loss = Some((amount.currency, loss));
                }

                if paid.amount_nanos == 0 {
                    Vec::new()
                } else {
                    vec![*paid]
                }
            }
            FinancialAction::ReserveBondBuyback {
                position_id,
                instrument,
                terms_id,
                offer_id,
                quantity,
                settlement_at,
            } => {
                anyhow::ensure!(
                    self.authority == CashAuthority::Calculated
                        && valid_identity(offer_id)
                        && event.effective_at == event.available_at
                        && event.effective_at < *settlement_at
                        && !self.buybacks.contains_key(position_id)
                        && !self
                            .bond_orders
                            .values()
                            .any(|o| o.position_id == *position_id)
                        && !self
                            .pending_bonds
                            .values()
                            .any(|f| f.position_id == *position_id),
                    "issuer acceptance requires unencumbered settled title"
                );
                let prior = self
                    .positions
                    .get(position_id)
                    .context("missing accepted bond title")?;
                let terms = book.resolve(*instrument, event.effective_at, event.available_at)?;
                anyhow::ensure!(
                    prior.state.instrument() == *instrument
                        && prior.state.treatment() == PositionTreatment::Bond
                        && &prior.terms_id == terms_id
                        && &terms.id == terms_id
                        && *quantity > Decimal::ZERO
                        && *quantity <= prior.state.quantity()
                        && quantity
                            .checked_rem(terms.money.quantity_increment)
                            .is_some_and(|q| q.is_zero()),
                    "invalid issuer acceptance title or terms"
                );
                anyhow::ensure!(
                    !self
                        .receipts
                        .values()
                        .any(|(prior, _)| matches!(&prior.action,
                    FinancialAction::BondBuyback { instrument: i, offer_id: o, position_id: p, .. }
                    if i == instrument && o == offer_id && p == position_id)),
                    "issuer offer already settled"
                );
                buyback_add = Some((
                    position_id.clone(),
                    (*instrument, offer_id.clone(), *quantity, *settlement_at),
                ));
                Vec::new()
            }
            FinancialAction::BondBuyback {
                position_id,
                instrument,
                terms_id,
                offer_id,
                quantity,
                paid,
                commission,
            } => {
                anyhow::ensure!(
                    self.buybacks
                        .get(position_id)
                        .is_some_and(|entry| entry.0 == *instrument
                            && entry.1 == *offer_id
                            && entry.2 == *quantity
                            && entry.3 == event.effective_at),
                    "buyback settlement must match retained acceptance"
                );
                buyback_remove = Some(position_id.clone());
                anyhow::ensure!(
                    self.authority == CashAuthority::Calculated
                        && valid_identity(offer_id)
                        && !self
                            .bond_orders
                            .values()
                            .any(|order| order.limit.instrument == *instrument)
                        && !self
                            .pending_bonds
                            .values()
                            .any(|fill| fill.quote.instrument == *instrument),
                    "buyback requires settled title and no outstanding instrument orders"
                );
                anyhow::ensure!(!self.receipts.values().any(|(prior, _)| matches!(&prior.action,
                    FinancialAction::BondBuyback { instrument: previous_instrument, offer_id: previous_offer,
                        position_id: previous_position, .. }
                    if previous_instrument == instrument && previous_offer == offer_id && previous_position == position_id)),
                    "buyback offer already settled for position");
                let prior = self
                    .positions
                    .get(position_id)
                    .context("missing buyback position")?;
                let terms = book.resolve(*instrument, event.effective_at, event.available_at)?;
                anyhow::ensure!(
                    prior.state.instrument() == *instrument
                        && &prior.terms_id == terms_id
                        && &terms.id == terms_id,
                    "buyback position terms mismatch"
                );
                let (state, effect) = prior.state.prepare_bond_buyback(
                    terms.money,
                    event.effective_at,
                    *quantity,
                    *paid,
                    *commission,
                )?;
                replacements.push((
                    position_id.clone(),
                    PositionRecord {
                        state,
                        terms_id: terms_id.clone(),
                    },
                ));
                effects(effect)
            }
            FinancialAction::BondIndexation {
                instrument,
                previous_terms_id,
                terms_id,
            } => {
                let at = event.effective_at;
                let old = book
                    .get(previous_terms_id)
                    .context("missing indexation predecessor")?;
                let new = book.resolve(*instrument, at, at)?;
                anyhow::ensure!(
                    self.authority == CashAuthority::Calculated
                        && at == event.available_at
                        && old.instrument == *instrument
                        && old.effective_to == Some(at)
                        && old.available_at == new.available_at
                        && old.available_at <= old.effective_from
                        && old.supersedes.is_none()
                        && new.supersedes.is_none()
                        && new.effective_from == at
                        && new.effective_to.is_some()
                        && new.id == *terms_id
                        && old.source_sha256 == event.source_sha256
                        && new.source_sha256 == event.source_sha256,
                    "invalid indexation source or boundary"
                );
                let mut expected = old.money;
                let (
                    QuoteConvention::CleanPercent {
                        nominal: before,
                        nominal_currency,
                        nominal_fx: None,
                    },
                    QuoteConvention::CleanPercent { nominal: after, .. },
                ) = (&mut expected.quotation, new.money.quotation)
                else {
                    anyhow::bail!("indexation requires domestic bond terms");
                };
                anyhow::ensure!(
                    *nominal_currency == old.money.currency
                        && *before > Decimal::ZERO
                        && after > Decimal::ZERO,
                    "invalid indexed nominal"
                );
                *before = after;
                anyhow::ensure!(
                    expected == new.money,
                    "indexation changed other bond economics"
                );
                anyhow::ensure!(
                    !self
                        .bond_orders
                        .values()
                        .any(|o| o.bond.id() == *instrument)
                        && !self
                            .pending_bonds
                            .values()
                            .any(|f| f.quote.instrument == *instrument)
                        && !self.buybacks.values().any(|(id, ..)| id == instrument),
                    "indexation requires settled title and canceled bond orders"
                );
                let history = book.require_coverage(*instrument, old.effective_from, at, at)?;
                anyhow::ensure!(
                    history.len() == 1 && history[0].id == old.id,
                    "ambiguous indexation predecessor"
                );

                for (id, prior) in &self.positions {
                    if prior.state.instrument() != *instrument || prior.state.quantity().is_zero() {
                        continue;
                    }
                    anyhow::ensure!(
                        prior.terms_id == *previous_terms_id,
                        "indexation position predecessor mismatch"
                    );
                    replacements.push((
                        id.clone(),
                        PositionRecord {
                            state: prior.state.indexed_bond(new.money, at)?,
                            terms_id: terms_id.clone(),
                        },
                    ));
                }
                anyhow::ensure!(
                    !replacements.is_empty(),
                    "indexation requires settled positions"
                );
                Vec::new()
            }
            FinancialAction::Principal {
                position_id,
                instrument,
                previous_terms_id,
                terms_id,
                paid,
            }
            | FinancialAction::DeferredPrincipal {
                position_id,
                instrument,
                previous_terms_id,
                terms_id,
                amount: paid,
                ..
            } => {
                anyhow::ensure!(
                    !self
                        .bond_orders
                        .values()
                        .any(|p| p.bond.id() == *instrument),
                    "cancel outstanding bond orders before principal transition"
                );
                let prior = self
                    .positions
                    .get(position_id)
                    .context("unknown principal position")?;
                anyhow::ensure!(
                    prior.state.instrument() == *instrument,
                    "principal predecessor mismatch"
                );
                let terms = book.resolve(*instrument, event.effective_at, event.available_at)?;
                anyhow::ensure!(
                    &terms.id == terms_id && terms.source_sha256 == event.source_sha256,
                    "principal terms/source mismatch"
                );
                let old = book.get(previous_terms_id).context("missing prior terms")?;
                anyhow::ensure!(
                    old.instrument == *instrument && old.available_at <= event.available_at,
                    "invalid prior terms evidence"
                );
                prior.check_bond_history(
                    book,
                    previous_terms_id,
                    event.effective_at,
                    event.available_at,
                )?;
                anyhow::ensure!(
                    terms.is_bond_principal_reduction_from(old, event.effective_at),
                    "invalid bond principal transition"
                );
                let (state, effect) = prior.state.prepare_principal(
                    old.money,
                    terms.money,
                    event.effective_at,
                    *paid,
                )?;

                if let FinancialAction::DeferredPrincipal { payment_at, .. } = &event.action {
                    anyhow::ensure!(
                        self.authority == CashAuthority::Calculated
                            && *payment_at > event.effective_at
                            && prior.state.quantity() > Decimal::ZERO
                            && paid.amount_nanos > 0
                            && self.balances.contains_key(&paid.currency)
                            && !self
                                .pending_bonds
                                .values()
                                .any(|fill| fill.quote.instrument == *instrument)
                            && terms.supersedes.as_ref() == Some(previous_terms_id)
                            && terms.effective_from == event.effective_at,
                        "invalid deferred principal title, amount, terms or payment clock"
                    );
                    corporate_add = Some((event.event_id.clone(), (*paid, *payment_at)));
                    replacements.push((
                        position_id.clone(),
                        PositionRecord {
                            state,
                            terms_id: terms_id.clone(),
                        },
                    ));
                    Vec::new()
                } else {
                    replacements.push((
                        position_id.clone(),
                        PositionRecord {
                            state,
                            terms_id: terms_id.clone(),
                        },
                    ));
                    effects(effect)
                }
            }
            FinancialAction::StockSplit {
                instrument,
                previous_terms_id,
                terms_id,
                numerator,
                denominator,
                cash_in_lieu,
                compensation_payment_at,
            } => {
                anyhow::ensure!(
                    self.authority == CashAuthority::Calculated
                        && *numerator > 0
                        && *denominator > 0
                        && numerator != denominator,
                    "invalid stock split ratio or authority"
                );
                let old = book
                    .get(previous_terms_id)
                    .context("missing stock split predecessor terms")?;
                let terms = book.resolve(*instrument, event.effective_at, event.available_at)?;
                anyhow::ensure!(
                    old.instrument == *instrument
                        && old.available_at <= event.available_at
                        && terms.id == *terms_id
                        && terms.source_sha256 == event.source_sha256
                        && terms.supersedes.as_ref() == Some(previous_terms_id)
                        && old.effective_from < terms.effective_from
                        && terms.effective_from == event.effective_at
                        && old.money.currency == terms.money.currency
                        && matches!(old.money.quotation, QuoteConvention::CurrencyPerUnit)
                        && matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit),
                    "stock split requires explicit successor equity terms at the effective boundary"
                );
                let mut positions: Vec<_> = self
                    .positions
                    .iter()
                    .filter(|(_, record)| {
                        record.state.instrument() == *instrument
                            && !record.state.quantity().is_zero()
                    })
                    .collect();
                positions.sort_unstable_by(|a, b| a.0.cmp(b.0));
                let mut remaining = cash_in_lieu.clone();
                let mut payments = Vec::new();

                for (id, prior) in positions {
                    anyhow::ensure!(
                        &prior.terms_id == previous_terms_id,
                        "stock split position predecessor mismatch"
                    );
                    let (state, payment) = prior.state.prepare_stock_split_with_cash(
                        old.money,
                        terms.money,
                        event.effective_at,
                        *numerator,
                        *denominator,
                        remaining.remove(id),
                    )?;

                    if let Some(payment) = payment {
                        payments.push(payment);
                    }
                    replacements.push((
                        id.clone(),
                        PositionRecord {
                            state,
                            terms_id: terms_id.clone(),
                        },
                    ));
                }
                anyhow::ensure!(
                    remaining.is_empty(),
                    "stock split compensation refers to unknown or flat title"
                );

                if let Some(due) = compensation_payment_at {
                    let amount = payments.iter().try_fold(
                        ExactMoney {
                            currency: terms.money.currency,
                            amount_nanos: 0,
                        },
                        |sum, money| sum.checked_add(*money),
                    )?;
                    anyhow::ensure!(
                        *due > event.effective_at
                            && amount.amount_nanos > 0
                            && self.balances.contains_key(&amount.currency),
                        "invalid deferred split compensation amount, clock or wallet"
                    );
                    corporate_add = Some((event.event_id.clone(), (amount, *due)));
                    Vec::new()
                } else {
                    payments
                }
            }
            FinancialAction::DetachRight(e) => {
                anyhow::ensure!(
                    !self
                        .bond_orders
                        .values()
                        .any(|p| p.bond.id() == e.instrument),
                    "cancel outstanding bond orders before coupon transition"
                );
                anyhow::ensure!(
                    !self
                        .pending_bonds
                        .values()
                        .any(|p| p.quote.instrument == e.instrument),
                    "coupon/title cutoff with pending bond settlement requires explicit lifecycle support"
                );
                anyhow::ensure!(
                    !self.claims.contains_key(&e.claim_id)
                        && !self.premiums.contains_key(&e.claim_id),
                    "claim already detached"
                );
                let key = (e.instrument, e.kind, e.record_at, e.ex_at);
                anyhow::ensure!(
                    !self.rights.contains(&key),
                    "right already detached for cutoff"
                );
                let terms = book.resolve(e.instrument, event.effective_at, event.available_at)?;
                anyhow::ensure!(
                    terms.id == e.terms_id && terms.source_sha256 == event.source_sha256,
                    "entitlement terms/source mismatch"
                );
                let totals = title_totals(e, terms.money.quantity_increment, event.effective_at)?;
                match e.kind {
                    RightKind::Dividend => {
                        anyhow::ensure!(
                            e.attached_terms_id.is_none()
                                && e.accrual.is_none()
                                && matches!(
                                    terms.money.quotation,
                                    QuoteConvention::CurrencyPerUnit
                                ),
                            "dividend requires per-security terms"
                        );
                    }
                    RightKind::Coupon => {
                        let prior_id = e
                            .attached_terms_id
                            .as_ref()
                            .context("missing attached terms")?;
                        let attached = book.get(prior_id).context("unknown attached terms")?;
                        anyhow::ensure!(
                            attached.instrument == e.instrument
                                && attached.available_at <= event.available_at
                                && terms.supersedes.as_ref() == Some(prior_id),
                            "coupon requires explicit ex terms revision"
                        );
                        let QuoteConvention::CleanPercent {
                            nominal: before,
                            nominal_currency: old_currency,
                            ..
                        } = attached.money.quotation
                        else {
                            anyhow::bail!("attached terms are not bond terms")
                        };
                        let QuoteConvention::CleanPercent {
                            nominal: after,
                            nominal_currency: new_currency,
                            ..
                        } = terms.money.quotation
                        else {
                            anyhow::bail!("ex terms are not bond terms")
                        };
                        anyhow::ensure!(
                            before > Decimal::ZERO
                                && before == after
                                && old_currency == new_currency
                                && (old_currency == terms.money.currency
                                    || (attached.effective_to == Some(event.effective_at)
                                        && terms.effective_from == event.effective_at
                                        && terms.effective_to.is_some()))
                                && attached.money.currency == terms.money.currency
                                && attached.money.lot_size == terms.money.lot_size
                                && attached.money.quantity_increment
                                    == terms.money.quantity_increment,
                            "detachment cannot change principal, currency or quantity units"
                        );
                        let accrual = e.accrual.context("missing attached/ex ACI publication")?;
                        let detached =
                            quantity_add(accrual.attached_per_unit, -accrual.ex_per_unit)?;
                        anyhow::ensure!(
                            detached >= Decimal::ZERO
                                && e.amount_per_unit.is_none_or(|amount| amount == detached),
                            "ex terms retain or misstate detached coupon ACI"
                        );

                        for (id, (quantity, basis)) in &totals {
                            if quantity.is_zero() && *basis == 0 {
                                continue;
                            }
                            let pos = self
                                .positions
                                .get(id)
                                .context("missing coupon title position")?;
                            anyhow::ensure!(
                                pos.state.instrument() == e.instrument,
                                "coupon title position/terms mismatch"
                            );
                            pos.check_bond_history(
                                book,
                                prior_id,
                                event.effective_at,
                                event.available_at,
                            )?;
                            let state =
                                pos.state
                                    .detach_accrual(*quantity, *basis, event.effective_at)?;
                            replacements.push((
                                id.clone(),
                                PositionRecord {
                                    state,
                                    terms_id: e.terms_id.clone(),
                                },
                            ));
                        }
                    }
                }
                let detached = FinancialClaim::detach(
                    e,
                    terms.money.currency,
                    &totals,
                    event.effective_at,
                    event.available_at,
                )?;
                claim = Some((e.claim_id.clone(), detached));
                right = Some(key);
                Vec::new()
            }
            FinancialAction::PayRight(p) => {
                let current = self
                    .claims
                    .get(&p.claim_id)
                    .context("missing detached claim")?;
                let (next, money) =
                    current.payment(p, &event.event_id, event.effective_at, event.available_at)?;
                claim = Some((p.claim_id.clone(), next));
                vec![money]
            }
            FinancialAction::CorrectFee(correction) => {
                let key = (correction.instrument, correction.trade_id.clone());
                let prior = self.trades.get(&key).context("unknown fee trade")?;
                anyhow::ensure!(
                    prior.latest_event == correction.supersedes
                        && prior.total == correction.previous,
                    "fee correction predecessor or cost mismatch"
                );
                anyhow::ensure!(
                    correction.corrected.currency == prior.total.currency
                        && correction.corrected != prior.total,
                    "fee currency changed or no correction"
                );
                let old = prior.allocations(prior.total)?;
                let new = prior.allocations(correction.corrected)?;
                for ((id, previous), (_, corrected)) in old.into_iter().zip(new) {
                    let pos = self
                        .positions
                        .get(&id)
                        .context("missing retained fee position")?;
                    anyhow::ensure!(
                        pos.state.instrument() == correction.instrument,
                        "fee position instrument mismatch"
                    );
                    let delta = corrected.checked_sub(previous)?;
                    let state = pos.state.correct_fee(delta, event.effective_at)?;
                    replacements.push((
                        id,
                        PositionRecord {
                            state,
                            terms_id: pos.terms_id.clone(),
                        },
                    ));
                }
                let cash = correction.previous.checked_sub(correction.corrected)?;
                let mut next = prior.clone();
                next.latest_event.clone_from(&event.event_id);
                next.total = correction.corrected;
                trade = Some((key, next));
                vec![cash]
            }
            FinancialAction::DeferredOptionFill(f) => {
                anyhow::ensure!(
                    valid_identity(&f.claim_id)
                        && valid_identity(&f.position_id)
                        && valid_identity(&f.trade_id),
                    "invalid deferred fill identity"
                );
                anyhow::ensure!(
                    event.effective_at <= f.payment_at
                        && !self.premiums.contains_key(&f.claim_id)
                        && !self.claims.contains_key(&f.claim_id),
                    "invalid premium schedule or duplicate claim"
                );
                let key = (f.instrument, f.trade_id.clone());
                anyhow::ensure!(!self.trades.contains_key(&key), "trade already applied");
                let terms = book.resolve(f.instrument, event.effective_at, event.available_at)?;
                anyhow::ensure!(terms.id == f.terms_id, "deferred premium terms mismatch");
                let empty = FinancialPosition::empty(
                    f.instrument,
                    PositionTreatment::PremiumOption,
                    terms.money.currency,
                );
                let prior = self
                    .positions
                    .get(&f.position_id)
                    .map_or(&empty, |r| &r.state);
                anyhow::ensure!(
                    prior.instrument() == f.instrument
                        && prior.treatment() == PositionTreatment::PremiumOption,
                    "premium position identity/treatment mismatch"
                );
                let (state, effect) = prior.prepare_fill(
                    terms.money,
                    &f.trade_id,
                    event.effective_at,
                    f.delta,
                    f.price,
                    None,
                    f.commission,
                )?;
                let amount = effect.consideration;
                let reserved = if f.funding == PremiumFunding::FullCash && amount.amount_nanos < 0 {
                    amount
                        .amount_nanos
                        .checked_neg()
                        .context("premium funding overflow")?
                } else {
                    0
                };
                premium = Some((
                    f.claim_id.clone(),
                    DeferredPremium {
                        instrument: f.instrument,
                        amount,
                        payment_at: f.payment_at,
                        reserved_cash: ExactMoney {
                            currency: amount.currency,
                            amount_nanos: reserved,
                        },
                        settled: false,
                        available_at: event.available_at,
                    },
                ));
                replacements.push((
                    f.position_id.clone(),
                    PositionRecord {
                        state,
                        terms_id: f.terms_id.clone(),
                    },
                ));
                trade = Some((
                    key,
                    TradeFee {
                        latest_event: event.event_id.clone(),
                        total: f.commission,
                        closing: None,
                        remaining: f.position_id.clone(),
                        whole: f.delta.abs(),
                    },
                ));
                // Actual commission posts at the fill; premium cash is deferred.
                vec![effect.commission.context("missing actual fee")?]
            }
            FinancialAction::PayPremium {
                claim_id,
                instrument,
            } => {
                let prior = self
                    .premiums
                    .get(claim_id)
                    .context("missing deferred premium")?;
                anyhow::ensure!(
                    !prior.settled
                        && prior.instrument == *instrument
                        && event.effective_at >= prior.payment_at
                        && event.available_at >= prior.available_at,
                    "premium payment ownership, status or schedule mismatch"
                );
                let mut next = prior.clone();
                next.settled = true;
                next.reserved_cash.amount_nanos = 0;
                premium = Some((claim_id.clone(), next));
                vec![prior.amount]
            }
            FinancialAction::SettleDerivative(instruction) => {
                let prior = self
                    .positions
                    .get(&instruction.position_id)
                    .context("missing derivative position")?;
                let terms = book.resolve(
                    instruction.instrument,
                    event.effective_at,
                    event.available_at,
                )?;
                anyhow::ensure!(
                    terms.id == instruction.terms_id && terms.source_sha256 == event.source_sha256,
                    "terminal terms/source mismatch"
                );
                let amounts = instruction.amounts(&prior.state, terms.money, event.effective_at)?;
                let (state, terminal_cash) = prior.state.prepare_terminal(
                    terms.money,
                    event.effective_at,
                    amounts.payoff,
                    amounts.fee,
                )?;
                replacements.push((
                    instruction.position_id.clone(),
                    PositionRecord {
                        state,
                        terms_id: instruction.terms_id.clone(),
                    },
                ));

                if self.authority == CashAuthority::Calculated
                    && instruction.mode == super::SettlementMode::Cash
                    && matches!(instruction.contract, super::TerminalContract::Option { .. })
                {
                    let currency = terminal_cash.currency;
                    let (mut statement, published) =
                        self.option_cash.get(&currency).cloned().unwrap_or_default();
                    let gross = terminal_cash
                        .amount_nanos
                        .checked_add(amounts.fee)
                        .context("option cash before fees overflow")?;
                    statement.record(instruction.instrument, gross)?;
                    option_cash = Some((
                        currency,
                        (
                            statement,
                            published.max(event.available_at).max(event.effective_at),
                        ),
                    ));
                }
                let mut cash = vec![terminal_cash];

                if let Some(delivery) = &instruction.delivery {
                    let quantity = amounts
                        .delivery_quantity
                        .context("missing delivery quantity")?;

                    match &delivery.target {
                        super::DeliveryTarget::Position {
                            position_id,
                            instrument,
                            terms_id,
                            treatment,
                            ..
                        } => {
                            anyhow::ensure!(
                                valid_identity(position_id)
                                    && position_id != &instruction.position_id
                                    && *instrument != instruction.instrument,
                                "invalid delivered position identity"
                            );
                            let underlying =
                                book.resolve(*instrument, event.effective_at, event.available_at)?;
                            anyhow::ensure!(
                                &underlying.id == terms_id
                                    && underlying.money.currency == terms.money.currency,
                                "underlying terms/currency mismatch"
                            );
                            super::terminal::validate_delivery(
                                delivery,
                                underlying.money,
                                event.effective_at,
                            )?;
                            let empty = FinancialPosition::empty(
                                *instrument,
                                *treatment,
                                underlying.money.currency,
                            );
                            let old = self.positions.get(position_id).map_or(&empty, |r| &r.state);
                            anyhow::ensure!(
                                old.instrument() == *instrument && old.treatment() == *treatment,
                                "underlying position ownership mismatch"
                            );
                            let (state, consideration) = old.prepare_delivery(
                                underlying.money,
                                &event.event_id,
                                event.effective_at,
                                quantity,
                                delivery.basis_price,
                            )?;
                            replacements.push((
                                position_id.clone(),
                                PositionRecord {
                                    state,
                                    terms_id: terms_id.clone(),
                                },
                            ));
                            cash.push(consideration);
                        }
                        super::DeliveryTarget::Currency { currency } => {
                            let legs = super::terminal::currency_delivery(
                                delivery,
                                *currency,
                                terms.money.currency,
                                quantity,
                            )?;
                            cash.extend(legs);
                            fx_changes.extend(legs);
                        }
                    }
                }
                cash
            }
            FinancialAction::FxConversion {
                foreign,
                rub_per_unit,
                commission,
            } => {
                anyhow::ensure!(
                    self.authority == CashAuthority::Calculated
                        && foreign.currency.code.as_str() != "RUB"
                        && commission.currency.code.as_str() == "RUB"
                        && foreign.amount_nanos != 0
                        && commission.amount_nanos >= 0
                        && event.effective_at == event.available_at,
                    "invalid calculated FX conversion"
                );
                let rub = foreign.convert_at_rate(commission.currency, *rub_per_unit)?;
                let cash_change = rub
                    .amount_nanos
                    .checked_neg()
                    .context("FX cash overflow")?
                    .checked_sub(commission.amount_nanos)
                    .context("FX commission overflow")?;
                let foreign_after = self
                    .balance(foreign.currency)
                    .context("missing declared foreign wallet")?
                    .checked_add(foreign.amount_nanos)
                    .context("FX foreign balance overflow")?;
                let rub_after = self
                    .balance(commission.currency)
                    .context("missing RUB wallet")?
                    .checked_add(cash_change)
                    .context("FX RUB balance overflow")?;
                anyhow::ensure!(
                    foreign_after >= 0
                        && (if foreign.amount_nanos > 0 {
                            rub_after >= 0 && cash_change < 0
                        } else {
                            cash_change > 0
                        }),
                    "unfunded or uneconomic FX conversion"
                );
                let legs = [
                    *foreign,
                    ExactMoney {
                        currency: commission.currency,
                        amount_nanos: cash_change,
                    },
                ];
                fx_changes.extend(legs);
                legs.to_vec()
            }
            FinancialAction::ExternalCash { money, reason } => {
                anyhow::ensure!(
                    *reason != CashReason::Tax || money.amount_nanos <= 0,
                    "tax debit must not be positive"
                );
                vec![*money]
            }
            FinancialAction::ReportedBalance { money } => {
                anyhow::ensure!(
                    self.authority == CashAuthority::BrokerReported,
                    "reported balance cannot override calculated cash"
                );
                reported = Some(*money);
                Vec::new()
            }
        };
        let staged = if self.authority == CashAuthority::Calculated {
            stage_cash(&self.balances, &changes)?
        } else {
            HashMap::new()
        };
        let fx_staged = if self.authority == CashAuthority::Calculated {
            let mut next = HashMap::new();
            for money in fx_changes {
                let prior = next
                    .get(&money.currency)
                    .copied()
                    .or_else(|| self.fx_cash_flows.get(&money.currency).copied())
                    .unwrap_or(0_i128);
                next.insert(
                    money.currency,
                    prior
                        .checked_add(money.amount_nanos)
                        .context("cumulative FX cash flow overflow")?,
                );
            }
            next
        } else {
            HashMap::new()
        };
        // Normal settled bond trading can use the untendered quantity only.
        // All other corporate changes remain fenced during irrevocable acceptance.
        for (id, entry) in &self.buybacks {
            if buyback_remove.as_ref() == Some(id) {
                continue;
            }

            if let Some((_, record)) = replacements.iter().find(|(p, _)| p == id) {
                anyhow::ensure!(
                    matches!(&event.action, FinancialAction::SettledBondFill { position_id, .. }
                    if position_id == id)
                        && record.state.quantity() >= entry.2,
                    "financial transition conflicts with accepted issuer offer"
                );
            }
        }
        // Pending executions fence every other writer of their position and trade.
        // Release only the exact reservation being settled by this event.
        let settling_order_id = pending_remove
            .as_ref()
            .and_then(|key| self.pending_bonds.get(key))
            .and_then(|pending| pending.order_id.as_ref());
        let retained = self
            .pending_bonds
            .iter()
            .filter(|(key, _)| pending_remove.as_ref() != Some(*key));
        let mut reserves: HashMap<Currency, i128> = HashMap::new();

        for (key, pending) in
            retained.chain(pending_add.iter().map(|(key, pending)| (key, pending)))
        {
            anyhow::ensure!(
                (!replacements
                    .iter()
                    .any(|(id, _)| *id == pending.position_id)
                    || settling_order_id.is_some()
                        && pending.order_id.as_ref() == settling_order_id)
                    && trade.as_ref().is_none_or(|(id, _)| id != key),
                "financial transition conflicts with unsettled bond execution"
            );
            let total = reserves.entry(pending.reserved_cash.currency).or_default();
            *total = total
                .checked_add(pending.reserved_cash.amount_nanos)
                .context("aggregate bond reserve overflow")?;
        }

        if let Some(key) = &pending_remove {
            let pending = self
                .pending_bonds
                .get(key)
                .context("missing pending bond execution")?;
            reserves.entry(pending.reserved_cash.currency).or_default();
        }
        let orders = self
            .bond_orders
            .iter()
            .filter(|(id, _)| order_remove.as_ref() != Some(*id));
        for (order_id, order) in orders.chain(order_add.iter().map(|(id, order)| (id, order))) {
            anyhow::ensure!(
                (!replacements.iter().any(|(id, _)| id == &order.position_id)
                    || settling_order_id == Some(order_id))
                    && pending_add
                        .as_ref()
                        .is_none_or(|(_, fill)| fill.position_id != order.position_id
                            || fill.order_id.as_ref() == Some(order_id)),
                "financial transition conflicts with reserved bond order"
            );
            let total = reserves.entry(order.reserved_cash.currency).or_default();
            *total = total
                .checked_add(order.reserved_cash.amount_nanos)
                .context("combined bond order collateral overflow")?;
        }
        // Calculated cash backs every outstanding full-cash premium, even
        // when there are no bond orders or unsettled bond trades in this currency.
        // Broker-reported cash remains an observation, not locally funded cash.
        if self.authority == CashAuthority::Calculated {
            let retained = self
                .premiums
                .iter()
                .filter(|(id, _)| premium.as_ref().is_none_or(|(changed, _)| changed != *id))
                .map(|(_, value)| value);
            for value in retained.chain(premium.iter().map(|(_, value)| value)) {
                if value.reserved_cash.amount_nanos == 0 {
                    continue;
                }
                let total = reserves.entry(value.reserved_cash.currency).or_default();
                *total = total
                    .checked_add(value.reserved_cash.amount_nanos)
                    .context("combined collateral overflow")?;
            }
        }
        // A sourced obligation or strict risk reduction must not disappear
        // merely because an earlier clearing impaired collateral. A positive
        // cash transfer and order release may restore coverage incrementally.
        // None of these exceptions authorizes a new exposure or a withdrawal.
        let mandatory_or_recovery = match &event.action {
            FinancialAction::Clearing { .. }
            | FinancialAction::PerpetualClearing { .. }
            | FinancialAction::PayPremium { .. }
            | FinancialAction::StockSplit { .. }
            | FinancialAction::BondIndexation { .. }
            | FinancialAction::CancelBondOrder { .. }
            | FinancialAction::ExpireBondOrder { .. } => true,
            FinancialAction::Principal { paid, .. } => paid.amount_nanos >= 0,
            FinancialAction::DeferredPrincipal { .. } => true,
            FinancialAction::ReserveBondBuyback { .. }
            | FinancialAction::BondBuyback { .. }
            | FinancialAction::SecurityExchange { .. }
            | FinancialAction::PayCorporateCompensation { .. }
            | FinancialAction::ResolveCorporateCompensation { .. } => true,
            FinancialAction::DetachRight(_) | FinancialAction::PayRight(_) => {
                claim.as_ref().is_some_and(|(_, right)| {
                    right.quantity() >= Decimal::ZERO
                        && right.funding().iter().all(|money| money.amount_nanos == 0)
                }) && changes.iter().all(|money| money.amount_nanos >= 0)
            }
            FinancialAction::SettleDerivative(instruction) => instruction.delivery.is_none(),
            FinancialAction::FxConversion { foreign, .. } => foreign.amount_nanos < 0,
            FinancialAction::ExternalCash { money, .. } => money.amount_nanos > 0,
            FinancialAction::Fill {
                position_id,
                treatment:
                    PositionTreatment::Futures(_)
                    | PositionTreatment::MarginedOption(_)
                    | PositionTreatment::Spot
                    | PositionTreatment::PremiumOption,
                delta,
                ..
            } => self.positions.get(position_id).is_some_and(|prior| {
                let quantity = prior.state.quantity();
                !quantity.is_zero()
                    && !delta.is_zero()
                    && quantity.is_sign_negative() != delta.is_sign_negative()
                    && delta.abs() <= quantity.abs()
            }),
            _ => false,
        };

        for (currency, reserved) in reserves {
            let remaining = staged
                .get(&currency)
                .or_else(|| self.balances.get(&currency))
                .context("opening cash unavailable for financial reserve")?;
            anyhow::ensure!(
                mandatory_or_recovery || *remaining >= reserved,
                "insufficient cash after financial reserves"
            );
        }

        if let Some(key) = &pending_remove {
            let pending = self
                .pending_bonds
                .get(key)
                .context("missing pending bond execution")?;
            let currency = pending.reserved_cash.currency;
            let remaining = staged
                .get(&currency)
                .or_else(|| self.balances.get(&currency))
                .context("opening cash unavailable for bond settlement")?;
            anyhow::ensure!(
                *remaining >= 0,
                "negative cash after reserved bond settlement"
            );
        }
        let cash_applied = reported.is_some() || !staged.is_empty();

        let mut transfer = None;

        if cash_applied
            && let FinancialAction::ExternalCash {
                money,
                reason: CashReason::Transfer,
            } = &event.action
        {
            let (prior, published) = self
                .transfers
                .get(&money.currency)
                .copied()
                .unwrap_or_default();
            let total = prior
                .checked_add(money.amount_nanos)
                .context("net cash transfer overflow")?;
            transfer = Some((money.currency, (total, published.max(event.available_at))));
        }

        let mut clearing = None;

        let cleared = match &event.action {
            FinancialAction::Clearing { instrument, .. } => Some(instrument),
            FinancialAction::PerpetualClearing { settlement, .. } => Some(&settlement.instrument),
            _ => None,
        };

        if self.authority == CashAuthority::Calculated
            && let Some(instrument) = cleared
        {
            let [payment] = changes.as_slice() else {
                anyhow::bail!("invalid clearing effects");
            };
            let (mut statement, published) = self
                .posted_margin
                .get(&payment.currency)
                .cloned()
                .unwrap_or_default();
            statement.record(Some(*instrument), payment.amount_nanos)?;
            clearing = Some((
                payment.currency,
                (statement, published.max(event.available_at)),
            ));
        }

        // Commit only after all fallible domain checks. No external I/O is performed.
        for (id, state) in replacements {
            self.positions.insert(id, state);
        }

        if let Some((key, record)) = trade {
            self.trades.insert(key, record);
        }

        if let Some((id, state)) = claim {
            self.claims.insert(id, state);
        }

        if let Some(key) = right {
            self.rights.insert(key);
        }

        if let Some((id, state)) = premium {
            self.premiums.insert(id, state);
        }

        if let Some(key) = pending_remove {
            self.pending_bonds.remove(&key);
        }

        if let Some((key, pending)) = pending_add {
            self.pending_bonds.insert(key, pending);
        }

        if let Some(id) = order_remove {
            self.bond_orders.remove(&id);
        }

        if let Some((id, order)) = order_add {
            self.bond_order_ids.insert(id.clone());
            self.bond_orders.insert(id, order);
        }

        if let Some(id) = buyback_remove {
            self.buybacks.remove(&id);
        }

        if let Some((id, entry)) = buyback_add {
            self.buybacks.insert(id, entry);
        }

        if let Some(id) = corporate_remove {
            self.corporate_receivables.remove(&id);
        }

        if let Some((id, value)) = corporate_add {
            self.corporate_receivables.insert(id, value);
        }

        if let Some((currency, loss)) = corporate_loss {
            self.corporate_losses.insert(currency, loss);
        }
        self.option_cash.extend(option_cash);
        self.clearing_postings.extend(posting);
        self.posted_margin.extend(clearing);
        self.transfers.extend(transfer);
        self.fx_cash_flows.extend(fx_staged);
        self.balances.extend(staged);
        if let Some(money) = reported {
            self.balances.insert(money.currency, money.amount_nanos);
        }
        self.revision = revision;
        self.last_sequence = Some(event.sequence);
        self.last_effective = Some(event.effective_at);
        let receipt = FinancialReceipt {
            event_id: event.event_id.clone(),
            revision,
            calculated_effects: changes,
            cash_applied,
        };
        self.receipts
            .insert(event.event_id.clone(), (event, receipt.clone()));
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::financial::{DatedTerms, MarginRates, MoneyTerms, QuoteConvention};

    fn rub() -> Currency {
        "RUB".parse().unwrap()
    }
    fn usd() -> Currency {
        "USD".parse().unwrap()
    }
    fn id() -> InstrumentId {
        "TEST.MOEX".parse().unwrap()
    }
    fn money(currency: Currency, amount_nanos: i128) -> ExactMoney {
        ExactMoney {
            currency,
            amount_nanos,
        }
    }
    fn scope() -> FinancialScope {
        FinancialScope {
            dataset: "research".into(),
            environment: "sandbox".into(),
            account: "a".into(),
        }
    }
    fn book() -> TermsBook {
        TermsBook::new(vec![DatedTerms {
            id: "t".into(),
            instrument: id(),
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: rub(),
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        }])
        .unwrap()
    }
    fn event(fee_currency: Currency) -> FinancialEvent {
        FinancialEvent {
            scope: scope(),
            event_id: "e1".into(),
            source_sha256: "b".repeat(64),
            effective_at: 2_u64.into(),
            available_at: 2_u64.into(),
            sequence: 1,
            expected_revision: 0,
            action: FinancialAction::Fill {
                position_id: "p1".into(),
                instrument: id(),
                terms_id: "t".into(),
                treatment: PositionTreatment::Spot,
                trade_id: "trade".into(),
                delta: Decimal::ONE,
                price: Decimal::from(100),
                accrued_per_bond: None,
                commission: money(fee_currency, 7),
            },
        }
    }

    #[rstest::rstest]
    #[case::domestic(rub(), None, None, 2_000_000_000_000, 1_194_660_000_000)]
    #[case::foreign(usd(), Some(Decimal::new(125, 2)), Some(10_u64.into()), 2_006_680_000_000, 1_003_340_000_000)]
    fn everdeep_bond_clock_expires_orders_and_settles_confirmed_fills_atomically(
        #[case] nominal_currency: Currency,
        #[case] nominal_fx: Option<Decimal>,
        #[case] effective_to: Option<UnixNanos>,
        #[case] opening_balance: i128,
        #[case] expected_balance: i128,
    ) {
        use crate::{identifiers::Symbol, instruments::Bond};
        let book = TermsBook::new(vec![DatedTerms {
            id: "bond".into(),
            instrument: id(),
            effective_from: 1_u64.into(),
            effective_to,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: rub(),
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800),
                    nominal_currency,
                    nominal_fx,
                },
                margin: MarginRates::default(),
            },
        }])
        .unwrap();
        let bond = Bond::new(
            id(),
            Symbol::from("TEST"),
            1_u64.into(),
            100_u64.into(),
            2_u64.into(),
            2_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), opening_balance)],
        )
        .unwrap();
        let quote = super::super::PublishedBondQuote {
            instrument: id(),
            terms_id: "bond".into(),
            trade_at: 2_u64.into(),
            settlement_at: 5_u64.into(),
            available_at: 2_u64.into(),
            accrual_source_sha256: "c".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let fee = money(rub(), 1_000_000_000);
        let first = FinancialEvent {
            action: FinancialAction::ReserveBondOrder {
                order_id: "order".into(),
                position_id: "order-position".into(),
                bond,
                limit: quote.clone(),
                delta: Decimal::ONE,
                fee_bound: fee,
                expires_at: Some(5_u64.into()),
            },
            ..event(rub())
        };
        p.apply(&book, first.clone()).unwrap();
        p.apply(
            &book,
            FinancialEvent {
                event_id: "execution".into(),
                sequence: 2,
                expected_revision: 1,
                action: FinancialAction::ReserveBondFill {
                    position_id: "fill-position".into(),
                    trade_id: "trade".into(),
                    quote,
                    delta: Decimal::ONE,
                    commission: fee,
                },
                ..first
            },
        )
        .unwrap();
        assert_eq!(
            p.reserved_bond_cash(rub()).unwrap(),
            opening_balance - expected_balance
        );
        assert_eq!(p.next_bond_deadline(), Some(5_u64.into()));
        assert!(p.advance_bond_deadline(&book, 4_u64.into()).is_err());
        assert!(p.advance_bond_deadline(&book, 6_u64.into()).is_err());
        assert_eq!(p.revision(), 2);
        // Missing terms at settlement must roll back the preceding expiry too.
        let missing = TermsBook::new(vec![]).unwrap();
        assert!(p.advance_bond_deadline(&missing, 5_u64.into()).is_err());
        assert!(p.reserved_bond_order("order").is_some());
        assert_eq!(p.revision(), 2);
        let receipts = p.advance_bond_deadline(&book, 5_u64.into()).unwrap();
        assert_eq!(receipts.len(), 2);
        assert!(receipts[0].calculated_effects.is_empty());
        assert!(p.reserved_bond_order("order").is_none());
        assert_eq!(p.reserved_bond_cash(rub()).unwrap(), 0);
        assert_eq!(p.balance(rub()), Some(expected_balance));
        assert_eq!(
            p.position("fill-position").unwrap().quantity(),
            Decimal::ONE
        );
        assert_eq!(p.next_bond_deadline(), None);
        let archive = super::super::capture_financial_archive(&p, &book).unwrap();
        let (restored, _) = super::super::restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope(),
            CashAuthority::Calculated,
            p.revision(),
        )
        .unwrap();
        assert_eq!(restored.balance(rub()), p.balance(rub()));
        assert_eq!(restored.next_bond_deadline(), None);
    }

    #[rstest::rstest]
    fn everdeep_bond_order_reservation_cancel_and_execute_atomically() {
        use crate::{identifiers::Symbol, instruments::Bond};
        let book = TermsBook::new(vec![DatedTerms {
            id: "bond".into(),
            instrument: id(),
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: rub(),
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800),
                    nominal_currency: rub(),
                    nominal_fx: None,
                },
                margin: MarginRates::default(),
            },
        }])
        .unwrap();
        let bond = Bond::new(
            id(),
            Symbol::from("TEST"),
            1_u64.into(),
            100_u64.into(),
            2_u64.into(),
            2_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 2_000_000_000_000)],
        )
        .unwrap();
        let limit = super::super::PublishedBondQuote {
            instrument: id(),
            terms_id: "bond".into(),
            trade_at: 2_u64.into(),
            settlement_at: 5_u64.into(),
            available_at: 2_u64.into(),
            accrual_source_sha256: "c".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let placement = FinancialEvent {
            action: FinancialAction::ReserveBondOrder {
                order_id: "order-1".into(),
                position_id: "bond-position".into(),
                bond: bond.clone(),
                limit: limit.clone(),
                delta: Decimal::from(2),
                fee_bound: money(rub(), 2_000_000_000),
                expires_at: None,
            },
            ..event(rub())
        };
        let receipt = p.apply(&book, placement.clone()).unwrap();
        assert!(!receipt.cash_applied);
        assert_eq!(p.apply(&book, placement.clone()).unwrap(), receipt);
        assert_eq!(p.balance(rub()), Some(2_000_000_000_000));
        assert_eq!(
            p.reserved_bond_order_cash(rub()).unwrap(),
            1_610_680_000_000
        );
        assert!(p.position("bond-position").is_none());
        let next = FinancialEvent {
            event_id: "second".into(),
            sequence: 2,
            expected_revision: 1,
            ..placement.clone()
        };
        let overspend = FinancialEvent {
            action: FinancialAction::ExternalCash {
                money: money(rub(), -400_000_000_000),
                reason: CashReason::Transfer,
            },
            ..next.clone()
        };
        assert!(p.apply(&book, overspend).is_err());
        let duplicate = FinancialEvent {
            action: FinancialAction::ReserveBondOrder {
                order_id: "order-2".into(),
                position_id: "other-position".into(),
                bond: bond.clone(),
                limit: limit.clone(),
                delta: Decimal::ONE,
                fee_bound: money(rub(), 2_000_000_000),
                expires_at: None,
            },
            ..next.clone()
        };
        assert!(p.apply(&book, duplicate).is_err());
        let cancel = FinancialEvent {
            action: FinancialAction::CancelBondOrder {
                order_id: "order-1".into(),
            },
            ..next
        };
        p.apply(&book, cancel).unwrap();
        assert_eq!(p.reserved_bond_order_cash(rub()).unwrap(), 0);
        let reused = FinancialEvent {
            event_id: "reuse".into(),
            sequence: 3,
            expected_revision: 2,
            ..placement.clone()
        };
        assert!(p.apply(&book, reused).is_err());
        let replacement = FinancialEvent {
            action: FinancialAction::ReserveBondOrder {
                order_id: "order-3".into(),
                position_id: "bond-position".into(),
                bond,
                limit: limit.clone(),
                delta: Decimal::from(2),
                fee_bound: money(rub(), 2_000_000_000),
                expires_at: None,
            },
            event_id: "replacement".into(),
            sequence: 3,
            expected_revision: 2,
            ..placement.clone()
        };
        p.apply(&book, replacement).unwrap();
        let quote = super::super::PublishedBondQuote {
            trade_at: 3_u64.into(),
            available_at: 3_u64.into(),
            clean_percent: Decimal::from(98),
            ..limit
        };
        let execution = FinancialEvent {
            action: FinancialAction::ExecuteReservedBondOrder {
                order_id: "order-3".into(),
                trade_id: "trade-3".into(),
                quote: quote.clone(),
                commission: money(rub(), 1_000_000_000),
            },
            effective_at: 3_u64.into(),
            available_at: 3_u64.into(),
            event_id: "execution".into(),
            sequence: 4,
            expected_revision: 3,
            ..placement
        };
        let excessive = FinancialEvent {
            action: FinancialAction::ExecuteReservedBondOrder {
                order_id: "order-3".into(),
                trade_id: "trade-3".into(),
                quote: super::super::PublishedBondQuote {
                    clean_percent: Decimal::from(100),
                    ..quote.clone()
                },
                commission: money(rub(), 1_000_000_000),
            },
            ..execution.clone()
        };
        assert!(p.apply(&book, excessive).is_err());
        assert_eq!(
            p.reserved_bond_order_cash(rub()).unwrap(),
            1_610_680_000_000
        );
        p.apply(&book, execution.clone()).unwrap();
        assert!(p.reserved_bond_order("order-3").is_none());
        assert_eq!(p.reserved_bond_order_cash(rub()).unwrap(), 0);
        assert_eq!(p.reserved_bond_cash(rub()).unwrap(), 1_593_680_000_000);
        assert_eq!(p.balance(rub()), Some(2_000_000_000_000));
        assert!(
            p.apply(
                &book,
                FinancialEvent {
                    action: FinancialAction::CancelBondOrder {
                        order_id: "order-3".into()
                    },
                    event_id: "late-cancel".into(),
                    sequence: 5,
                    expected_revision: 4,
                    ..execution.clone()
                }
            )
            .is_err()
        );
        let settlement = FinancialEvent {
            action: FinancialAction::SettledBondFill {
                position_id: "bond-position".into(),
                trade_id: "trade-3".into(),
                quote,
                delta: Decimal::from(2),
                commission: money(rub(), 1_000_000_000),
            },
            event_id: "settle".into(),
            sequence: 5,
            expected_revision: 4,
            effective_at: 5_u64.into(),
            available_at: 5_u64.into(),
            ..execution
        };
        p.apply(&book, settlement).unwrap();
        assert_eq!(p.balance(rub()), Some(406_320_000_000));
        assert_eq!(p.reserved_bond_cash(rub()).unwrap(), 0);
        assert_eq!(
            p.position("bond-position").unwrap().quantity(),
            Decimal::from(2)
        );
    }

    #[rstest::rstest]
    fn everdeep_partial_bond_execution_preserves_residual_collateral_and_settles() {
        use crate::{identifiers::Symbol, instruments::Bond};
        let book = TermsBook::new(vec![DatedTerms {
            id: "bond".into(),
            instrument: id(),
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: rub(),
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800),
                    nominal_currency: rub(),
                    nominal_fx: None,
                },
                margin: MarginRates::default(),
            },
        }])
        .unwrap();
        let bond = Bond::new(
            id(),
            Symbol::from("TEST"),
            1_u64.into(),
            100_u64.into(),
            2_u64.into(),
            2_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 2_000_000_000_000)],
        )
        .unwrap();
        let limit = super::super::PublishedBondQuote {
            instrument: id(),
            terms_id: "bond".into(),
            trade_at: 2_u64.into(),
            settlement_at: 5_u64.into(),
            available_at: 2_u64.into(),
            accrual_source_sha256: "c".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let placement = FinancialEvent {
            action: FinancialAction::ReserveBondOrder {
                order_id: "order-1".into(),
                position_id: "bond-position".into(),
                bond: bond.clone(),
                limit: limit.clone(),
                delta: Decimal::from(2),
                fee_bound: money(rub(), 2_000_000_000),
                expires_at: None,
            },
            ..event(rub())
        };
        p.apply(&book, placement.clone()).unwrap();
        let quote = super::super::PublishedBondQuote {
            trade_at: 3_u64.into(),
            available_at: 3_u64.into(),
            clean_percent: Decimal::from(98),
            ..limit
        };
        let partial = FinancialEvent {
            action: FinancialAction::PartiallyExecuteReservedBondOrder {
                order_id: "order-1".into(),
                trade_id: "trade-a".into(),
                quote: quote.clone(),
                quantity: Decimal::ONE,
                commission: money(rub(), 1_000_000_000),
            },
            effective_at: 3_u64.into(),
            available_at: 3_u64.into(),
            event_id: "partial".into(),
            sequence: 2,
            expected_revision: 1,
            ..placement
        };
        let oversized = FinancialEvent {
            action: FinancialAction::PartiallyExecuteReservedBondOrder {
                order_id: "order-1".into(),
                trade_id: "trade-a".into(),
                quote: quote.clone(),
                quantity: Decimal::from(2),
                commission: money(rub(), 1_000_000_000),
            },
            ..partial.clone()
        };
        assert!(p.apply(&book, oversized).is_err());
        assert_eq!(p.revision(), 1);
        let receipt = p.apply(&book, partial.clone()).unwrap();
        assert_eq!(p.apply(&book, partial.clone()).unwrap(), receipt);
        assert_eq!(
            p.reserved_bond_order("order-1").unwrap().delta,
            Decimal::ONE
        );
        assert_eq!(p.reserved_bond_order_cash(rub()).unwrap(), 805_340_000_000);
        assert_eq!(p.reserved_bond_cash(rub()).unwrap(), 797_340_000_000);
        assert_eq!(p.balance(rub()), Some(2_000_000_000_000));

        // A replacement changes only leaves. The first fill keeps its own ACI,
        // fee and settlement even when a later publication revises the limit.
        let mut amended = p.clone();
        let revised = super::super::PublishedBondQuote {
            trade_at: 4_u64.into(),
            available_at: 4_u64.into(),
            accrued_per_bond: Decimal::from(13),
            clean_percent: Decimal::from(97),
            ..quote.clone()
        };
        let replace = |expected_sequence, quantity, limit| FinancialEvent {
            event_id: "replace".into(),
            sequence: 3,
            expected_revision: 2,
            effective_at: 4_u64.into(),
            available_at: 4_u64.into(),
            action: FinancialAction::ReplaceBondOrder {
                order_id: "order-1".into(),
                expected_sequence,
                limit,
                quantity,
                fee_bound: money(rub(), 2_000_000_000),
            },
            ..partial.clone()
        };
        let mut wrong_date = revised.clone();
        wrong_date.settlement_at = 6_u64.into();

        for rejected in [
            replace(2, Decimal::ONE, revised.clone()),
            replace(1, Decimal::ONE, wrong_date),
            replace(1, Decimal::from(2), revised.clone()),
            replace(1, -Decimal::ONE, revised.clone()),
        ] {
            assert!(amended.apply(&book, rejected).is_err());
            assert_eq!(amended.revision(), 2);
            assert_eq!(
                amended.reserved_bond_order_cash(rub()).unwrap(),
                805_340_000_000
            );
            assert_eq!(amended.reserved_bond_cash(rub()).unwrap(), 797_340_000_000);
        }
        let change = replace(1, Decimal::ONE, revised);
        let receipt = amended.apply(&book, change.clone()).unwrap();
        assert_eq!(amended.apply(&book, change).unwrap(), receipt);
        assert_eq!(
            amended
                .reserved_bond_order("order-1")
                .unwrap()
                .reservation_sequence,
            3
        );
        assert_eq!(
            amended.reserved_bond_order_cash(rub()).unwrap(),
            791_000_000_000
        );
        assert_eq!(amended.reserved_bond_cash(rub()).unwrap(), 797_340_000_000);
        assert_eq!(amended.balance(rub()), Some(2_000_000_000_000));

        let mut canceled = p.clone();
        let cancel = FinancialEvent {
            action: FinancialAction::CancelBondOrder {
                order_id: "order-1".into(),
            },
            event_id: "cancel-remainder".into(),
            sequence: 3,
            expected_revision: 2,
            ..partial.clone()
        };
        canceled.apply(&book, cancel).unwrap();
        assert_eq!(canceled.reserved_bond_order_cash(rub()).unwrap(), 0);
        assert_eq!(canceled.reserved_bond_cash(rub()).unwrap(), 797_340_000_000);
        canceled.advance_bond_deadline(&book, 5_u64.into()).unwrap();
        assert_eq!(canceled.balance(rub()), Some(1_202_660_000_000));
        assert_eq!(
            canceled.position("bond-position").unwrap().quantity(),
            Decimal::ONE
        );

        let complete = FinancialEvent {
            action: FinancialAction::ExecuteReservedBondOrder {
                order_id: "order-1".into(),
                trade_id: "trade-b".into(),
                quote,
                commission: money(rub(), 1_000_000_000),
            },
            event_id: "complete".into(),
            sequence: 3,
            expected_revision: 2,
            ..partial
        };
        p.apply(&book, complete).unwrap();
        assert!(p.reserved_bond_order("order-1").is_none());
        assert_eq!(p.reserved_bond_cash(rub()).unwrap(), 1_594_680_000_000);
        assert_eq!(p.pending_bond_fills().count(), 2);
        assert_eq!(
            p.available_bond_title("bond-position").unwrap(),
            Decimal::ZERO
        );
        p.advance_bond_deadline(&book, 5_u64.into()).unwrap();
        assert_eq!(
            p.available_bond_title("bond-position").unwrap(),
            Decimal::from(2)
        );
        assert_eq!(p.balance(rub()), Some(405_320_000_000));
        assert_eq!(p.reserved_bond_cash(rub()).unwrap(), 0);
        assert_eq!(
            p.position("bond-position").unwrap().quantity(),
            Decimal::from(2)
        );

        // Sell the settled title in two separate executions. No unsettled
        // proceeds fund the order and cancellation cannot release filled title.
        let sell_quote = super::super::PublishedBondQuote {
            instrument: id(),
            terms_id: "bond".into(),
            trade_at: 6_u64.into(),
            settlement_at: 9_u64.into(),
            available_at: 6_u64.into(),
            accrual_source_sha256: "c".repeat(64),
            clean_percent: Decimal::from(97),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let sell = FinancialEvent {
            scope: scope(),
            event_id: "sell".into(),
            source_sha256: "b".repeat(64),
            effective_at: 6_u64.into(),
            available_at: 6_u64.into(),
            sequence: 6,
            expected_revision: 5,
            action: FinancialAction::ReserveBondOrder {
                order_id: "sell-order".into(),
                position_id: "bond-position".into(),
                bond,
                limit: sell_quote.clone(),
                delta: Decimal::from(-2),
                fee_bound: money(rub(), 2_000_000_000),
                expires_at: Some(8_u64.into()),
            },
        };
        p.apply(&book, sell.clone()).unwrap();
        assert_eq!(
            p.available_bond_title("bond-position").unwrap(),
            Decimal::ZERO
        );
        let sale = FinancialEvent {
            event_id: "sell-partial".into(),
            sequence: 7,
            expected_revision: 6,
            action: FinancialAction::PartiallyExecuteReservedBondOrder {
                order_id: "sell-order".into(),
                trade_id: "sale-a".into(),
                quote: sell_quote.clone(),
                quantity: Decimal::ONE,
                commission: money(rub(), 1_000_000_000),
            },
            ..sell
        };
        p.apply(&book, sale.clone()).unwrap();
        assert_eq!(
            p.available_bond_title("bond-position").unwrap(),
            Decimal::ZERO
        );
        assert_eq!(
            p.reserved_bond_order("sell-order").unwrap().delta,
            -Decimal::ONE
        );
        assert_eq!(p.balance(rub()), Some(405_320_000_000));
        assert_eq!(
            p.position("bond-position").unwrap().quantity(),
            Decimal::from(2)
        );
        // One of the two settled bonds has already been sold for deferred delivery.
        let mut amended_sale = p.clone();
        let reprice = |quantity| FinancialEvent {
            event_id: "sell-replace".into(),
            sequence: 8,
            expected_revision: 7,
            action: FinancialAction::ReplaceBondOrder {
                order_id: "sell-order".into(),
                expected_sequence: 6,
                limit: super::super::PublishedBondQuote {
                    clean_percent: Decimal::from(98),
                    ..sell_quote.clone()
                },
                quantity,
                fee_bound: money(rub(), 1_000_000_000),
            },
            ..sale.clone()
        };
        assert!(
            amended_sale
                .apply(&book, reprice(Decimal::from(2)))
                .is_err()
        );
        assert_eq!(amended_sale.revision(), 7);
        amended_sale.apply(&book, reprice(Decimal::ONE)).unwrap();
        let remaining = amended_sale.reserved_bond_order("sell-order").unwrap();
        assert_eq!(remaining.delta, -Decimal::ONE);
        assert_eq!(remaining.expires_at, Some(8_u64.into()));
        assert_eq!(remaining.limit.clean_percent, Decimal::from(98));
        amended_sale
            .advance_bond_deadline(&book, 8_u64.into())
            .unwrap();
        amended_sale
            .advance_bond_deadline(&book, 9_u64.into())
            .unwrap();
        assert_eq!(amended_sale.balance(rub()), Some(1_192_660_000_000));
        assert_eq!(
            amended_sale.position("bond-position").unwrap().quantity(),
            Decimal::ONE
        );

        let mut expired = p.clone();
        expired.advance_bond_deadline(&book, 8_u64.into()).unwrap();
        assert_eq!(
            expired.available_bond_title("bond-position").unwrap(),
            Decimal::ONE
        );
        assert!(expired.reserved_bond_order("sell-order").is_none());
        expired.advance_bond_deadline(&book, 9_u64.into()).unwrap();
        assert_eq!(
            expired.position("bond-position").unwrap().quantity(),
            Decimal::ONE
        );
        assert_eq!(expired.balance(rub()), Some(1_192_660_000_000));
        let final_sale = FinancialEvent {
            event_id: "sell-complete".into(),
            sequence: 8,
            expected_revision: 7,
            action: FinancialAction::ExecuteReservedBondOrder {
                order_id: "sell-order".into(),
                trade_id: "sale-b".into(),
                quote: sell_quote,
                commission: money(rub(), 1_000_000_000),
            },
            ..sale
        };
        p.apply(&book, final_sale).unwrap();
        assert_eq!(
            p.available_bond_title("bond-position").unwrap(),
            Decimal::ZERO
        );
        p.advance_bond_deadline(&book, 9_u64.into()).unwrap();
        assert_eq!(
            p.position("bond-position").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(p.balance(rub()), Some(1_980_000_000_000));
    }

    #[rstest::rstest]
    fn everdeep_pending_bond_reserves_cash_and_title_until_exact_settlement() {
        let terms = DatedTerms {
            id: "bond".into(),
            instrument: id(),
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: rub(),
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800),
                    nominal_currency: rub(),
                    nominal_fx: None,
                },
                margin: MarginRates::default(),
            },
        };
        let book = TermsBook::new(vec![terms]).unwrap();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 2_000_000_000_000)],
        )
        .unwrap();
        let quote = super::super::PublishedBondQuote {
            instrument: id(),
            terms_id: "bond".into(),
            trade_at: 2_u64.into(),
            settlement_at: 4_u64.into(),
            available_at: 2_u64.into(),
            accrual_source_sha256: "c".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let commission = money(rub(), 1_000_000_000);
        let reserve = FinancialEvent {
            action: FinancialAction::ReserveBondFill {
                position_id: "bond-position".into(),
                trade_id: "buy-trade".into(),
                quote: quote.clone(),
                delta: Decimal::from(2),
                commission,
            },
            ..event(rub())
        };
        let receipt = p.apply(&book, reserve.clone()).unwrap();
        assert!(!receipt.cash_applied);
        assert_eq!(p.apply(&book, reserve.clone()).unwrap(), receipt);
        assert_eq!(p.balance(rub()), Some(2_000_000_000_000));
        assert_eq!(p.reserved_bond_cash(rub()).unwrap(), 1_609_680_000_000);
        assert!(p.position("bond-position").is_none());
        let next = FinancialEvent {
            event_id: "next".into(),
            sequence: 2,
            expected_revision: 1,
            ..reserve
        };
        assert!(p.apply(&book, next.clone()).is_err());
        let overspend = FinancialEvent {
            action: FinancialAction::ExternalCash {
                money: money(rub(), -400_000_000_000),
                reason: CashReason::Transfer,
            },
            ..next.clone()
        };
        assert!(p.apply(&book, overspend).is_err());
        let another = FinancialEvent {
            action: FinancialAction::ReserveBondFill {
                position_id: "other".into(),
                trade_id: "other".into(),
                quote: quote.clone(),
                delta: Decimal::ONE,
                commission,
            },
            ..next.clone()
        };
        assert!(p.apply(&book, another).is_err());
        let archive = super::super::capture_financial_archive(&p, &book).unwrap();
        let (mut restored, book) = super::super::restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope(),
            CashAuthority::Calculated,
            1,
        )
        .unwrap();
        assert_eq!(
            restored.pending_bond(id(), "buy-trade"),
            p.pending_bond(id(), "buy-trade")
        );
        let settle = FinancialEvent {
            effective_at: 4_u64.into(),
            available_at: 4_u64.into(),
            action: FinancialAction::SettledBondFill {
                position_id: "bond-position".into(),
                trade_id: "buy-trade".into(),
                quote: quote.clone(),
                delta: Decimal::from(2),
                commission,
            },
            ..next
        };
        let mut wrong = settle.clone();
        if let FinancialAction::SettledBondFill { delta, .. } = &mut wrong.action {
            *delta = Decimal::ONE;
        }
        assert!(restored.apply(&book, wrong).is_err());
        assert!(
            restored
                .apply(
                    &book,
                    FinancialEvent {
                        effective_at: 5_u64.into(),
                        available_at: 5_u64.into(),
                        ..settle.clone()
                    }
                )
                .is_err()
        );
        let settled = restored.apply(&book, settle.clone()).unwrap();
        assert_eq!(restored.apply(&book, settle.clone()).unwrap(), settled);
        assert_eq!(restored.reserved_bond_cash(rub()).unwrap(), 0);
        assert_eq!(restored.balance(rub()), Some(390_320_000_000));
        assert_eq!(
            restored.position("bond-position").unwrap().quantity(),
            Decimal::from(2)
        );
        let sell_quote = super::super::PublishedBondQuote {
            trade_at: 5_u64.into(),
            available_at: 5_u64.into(),
            settlement_at: 7_u64.into(),
            ..quote
        };
        let sell = FinancialEvent {
            event_id: "sell-reserve".into(),
            sequence: 3,
            expected_revision: 2,
            effective_at: 5_u64.into(),
            available_at: 5_u64.into(),
            action: FinancialAction::ReserveBondFill {
                position_id: "bond-position".into(),
                trade_id: "sell-trade".into(),
                quote: sell_quote.clone(),
                delta: -Decimal::ONE,
                commission,
            },
            ..settle
        };
        restored.apply(&book, sell.clone()).unwrap();
        assert_eq!(restored.reserved_bond_cash(rub()).unwrap(), 1_000_000_000);
        assert_eq!(
            restored.position("bond-position").unwrap().quantity(),
            Decimal::from(2)
        );
        let overlapping = FinancialEvent {
            event_id: "overlap".into(),
            sequence: 4,
            expected_revision: 3,
            action: FinancialAction::ReserveBondFill {
                position_id: "bond-position".into(),
                trade_id: "another-sell".into(),
                quote: sell_quote.clone(),
                delta: -Decimal::from(2),
                commission,
            },
            ..sell.clone()
        };
        assert!(restored.apply(&book, overlapping).is_err());
        let sale = FinancialEvent {
            event_id: "sell-settle".into(),
            sequence: 4,
            expected_revision: 3,
            effective_at: 7_u64.into(),
            available_at: 7_u64.into(),
            action: FinancialAction::SettledBondFill {
                position_id: "bond-position".into(),
                trade_id: "sell-trade".into(),
                quote: sell_quote,
                delta: -Decimal::ONE,
                commission,
            },
            ..sell
        };
        restored.apply(&book, sale).unwrap();
        assert_eq!(
            restored.position("bond-position").unwrap().quantity(),
            Decimal::ONE
        );
        assert_eq!(restored.balance(rub()), Some(1_193_660_000_000));
        assert_eq!(restored.reserved_bond_cash(rub()).unwrap(), 0);
    }

    #[rstest::rstest]
    fn bond_indexation_preserves_cost_basis_and_requires_an_explicit_fixing() {
        let term = |name: &str, start: u64, nominal: i64| {
            let mut t = book().get("t").unwrap().clone();
            t.id = name.into();
            t.effective_from = start.into();
            t.effective_to = Some((start + 5).into());
            t.money.quotation = QuoteConvention::CleanPercent {
                nominal: Decimal::from(nominal),
                nominal_currency: rub(),
                nominal_fx: None,
            };
            t
        };
        let prior = term("prior", 1, 1000);
        let after = term("indexed", 6, 995);
        let terms = TermsBook::new(vec![prior.clone(), after.clone()]).unwrap();
        let mut projection = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 10_000_000_000_000)],
        )
        .unwrap();
        let fill = |seq: u64, at: u64, name: &str, quantity: i64| FinancialEvent {
            event_id: format!("trade-{seq}"),
            sequence: seq,
            expected_revision: seq - 1,
            effective_at: at.into(),
            available_at: at.into(),
            action: FinancialAction::SettledBondFill {
                position_id: "position".into(),
                trade_id: format!("fill-{seq}"),
                quote: super::super::PublishedBondQuote {
                    instrument: id(),
                    terms_id: name.into(),
                    trade_at: (at - 1).into(),
                    settlement_at: at.into(),
                    available_at: (at - 1).into(),
                    accrual_source_sha256: "c".repeat(64),
                    clean_percent: Decimal::ONE_HUNDRED,
                    accrued_per_bond: Decimal::ONE,
                },
                delta: Decimal::from(quantity),
                commission: money(rub(), 0),
            },
            ..event(rub())
        };
        projection.apply(&terms, fill(1, 3, "prior", 2)).unwrap();
        let transition = FinancialEvent {
            event_id: "fixing".into(),
            sequence: 2,
            expected_revision: 1,
            source_sha256: after.source_sha256.clone(),
            effective_at: 6_u64.into(),
            available_at: 6_u64.into(),
            action: FinancialAction::BondIndexation {
                instrument: id(),
                previous_terms_id: "prior".into(),
                terms_id: "indexed".into(),
            },
            ..event(rub())
        };
        let balance = projection.balance(rub());
        assert!(projection.apply(&terms, fill(2, 8, "indexed", -2)).is_err());
        let mut wrong = transition.clone();
        wrong.source_sha256 = "b".repeat(64);
        assert!(projection.apply(&terms, wrong).is_err());

        for mutation in 0..4 {
            let mut changed = after.clone();
            match mutation {
                0 => changed.money.lot_size = Decimal::TEN,
                1 => changed.supersedes = Some(prior.id.clone()),
                2 => changed.available_at = 7_u64.into(),
                _ => changed.effective_to = None,
            }
            let bad = TermsBook::new(vec![prior.clone(), changed]).unwrap();
            assert!(projection.apply(&bad, transition.clone()).is_err());
        }
        assert_eq!(projection.revision(), 1);
        let receipt = projection.apply(&terms, transition.clone()).unwrap();
        assert!(receipt.calculated_effects.is_empty());
        assert_eq!(projection.apply(&terms, transition).unwrap(), receipt);
        assert_eq!(projection.balance(rub()), balance);
        let held = projection.position("position").unwrap();
        assert_eq!(held.quantity(), Decimal::from(2));
        assert_eq!(held.clean_basis(), 2_000_000_000_000);
        assert_eq!(held.accrued_basis(), 2_000_000_000);
        assert_eq!(held.realized(rub()), 0);
        projection.apply(&terms, fill(3, 8, "indexed", -2)).unwrap();
        assert_eq!(projection.balance(rub()), Some(9_990_000_000_000));
        assert_eq!(
            projection.position("position").unwrap().realized(rub()),
            -10_000_000_000
        );
    }

    #[rstest::rstest]
    fn everdeep_settled_bond_fill_preserves_quote_basis_cash_and_replay() {
        let terms = DatedTerms {
            id: "bond".into(),
            instrument: id(),
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: rub(),
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800),
                    nominal_currency: rub(),
                    nominal_fx: None,
                },
                margin: MarginRates::default(),
            },
        };
        let book = TermsBook::new(vec![terms]).unwrap();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 10_000_000_000_000)],
        )
        .unwrap();
        let quote = super::super::PublishedBondQuote {
            instrument: id(),
            terms_id: "bond".into(),
            trade_at: 2_u64.into(),
            settlement_at: 4_u64.into(),
            available_at: 2_u64.into(),
            accrual_source_sha256: "c".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let buy = FinancialEvent {
            event_id: "buy".into(),
            effective_at: 4_u64.into(),
            available_at: 4_u64.into(),
            action: FinancialAction::SettledBondFill {
                position_id: "bond-position".into(),
                trade_id: "buy-trade".into(),
                quote: quote.clone(),
                delta: Decimal::from(2),
                commission: money(rub(), 1_000_000_000),
            },
            ..event(rub())
        };
        assert!(
            p.apply(
                &book,
                FinancialEvent {
                    effective_at: 2_u64.into(),
                    ..buy.clone()
                }
            )
            .is_err()
        );
        assert_eq!(p.revision(), 0);
        let receipt = p.apply(&book, buy.clone()).unwrap();
        assert_eq!(
            receipt.calculated_effects,
            vec![
                money(rub(), -1_608_680_000_000),
                money(rub(), -1_000_000_000)
            ]
        );
        assert_eq!(p.apply(&book, buy.clone()).unwrap(), receipt);
        assert_eq!(
            p.position("bond-position").unwrap().clean_basis(),
            1_584_000_000_000
        );
        assert_eq!(
            p.position("bond-position").unwrap().accrued_basis(),
            24_680_000_000
        );
        let sell = FinancialEvent {
            event_id: "sell".into(),
            effective_at: 6_u64.into(),
            available_at: 6_u64.into(),
            expected_revision: 1,
            sequence: 2,
            action: FinancialAction::SettledBondFill {
                position_id: "bond-position".into(),
                trade_id: "sell-trade".into(),
                quote: super::super::PublishedBondQuote {
                    trade_at: 5_u64.into(),
                    available_at: 5_u64.into(),
                    settlement_at: 6_u64.into(),
                    clean_percent: Decimal::from(100),
                    accrued_per_bond: Decimal::from(15),
                    ..quote
                },
                delta: -Decimal::ONE,
                commission: money(rub(), 1_000_000_000),
            },
            ..buy
        };
        let mut oversell = sell.clone();
        if let FinancialAction::SettledBondFill { delta, .. } = &mut oversell.action {
            *delta = Decimal::from(-3);
        }
        assert!(p.apply(&book, oversell).is_err());
        assert_eq!(p.revision(), 1);
        p.apply(&book, sell).unwrap();
        let position = p.position("bond-position").unwrap();
        assert_eq!(position.quantity(), Decimal::ONE);
        assert_eq!(position.clean_basis(), 792_000_000_000);
        assert_eq!(position.accrued_basis(), 12_340_000_000);
        assert_eq!(position.realized(rub()), 8_660_000_000);
        assert_eq!(p.balance(rub()), Some(9_204_320_000_000));
        let archive = super::super::capture_financial_archive(&p, &book).unwrap();
        let (restored, _) = super::super::restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope(),
            CashAuthority::Calculated,
            2,
        )
        .unwrap();
        assert_eq!(restored.balance(rub()), p.balance(rub()));
        assert_eq!(
            restored.position("bond-position"),
            p.position("bond-position")
        );
    }

    #[rstest::rstest]
    fn batch_rolls_back_all_members_and_replays_without_double_cash() {
        let book = book();
        let mut projection = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 1_000_000_000_000)],
        )
        .unwrap();
        let first = event(rub());
        let second = FinancialEvent {
            event_id: "second".into(),
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::ExternalCash {
                money: money(usd(), 1),
                reason: CashReason::Transfer,
            },
            ..first.clone()
        };
        assert!(
            projection
                .apply_batch(&book, vec![first.clone(), second.clone()])
                .is_err()
        );
        assert_eq!(projection.revision(), 0);
        assert!(projection.position("p1").is_none());
        assert_eq!(projection.balance(rub()), Some(1_000_000_000_000));
        let second = FinancialEvent {
            action: FinancialAction::ExternalCash {
                money: money(rub(), 1),
                reason: CashReason::Transfer,
            },
            ..second
        };
        let batch = vec![first, second];
        let receipts = projection.apply_batch(&book, batch.clone()).unwrap();
        assert_eq!(projection.revision(), 2);
        assert_eq!(projection.apply_batch(&book, batch).unwrap(), receipts);
        assert_eq!(projection.balance(rub()), Some(899_999_999_994));
    }

    #[rstest::rstest]
    fn financial_archive_replays_cash_positions_and_receipts_and_refuses_tampering() {
        use super::super::{capture_financial_archive, restore_financial_archive};
        let book = book();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(usd(), 0), money(rub(), 1_000_000_000_000)],
        )
        .unwrap();
        let e = event(rub());
        let receipt = p.apply(&book, e.clone()).unwrap();
        let archive = capture_financial_archive(&p, &book).unwrap();
        let (mut restored, terms) = restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope(),
            CashAuthority::Calculated,
            archive.revision,
        )
        .unwrap();
        assert_eq!(restored.balance(rub()), p.balance(rub()));
        assert_eq!(restored.position("p1"), p.position("p1"));
        assert_eq!(restored.apply(&terms, e).unwrap(), receipt);
        assert_eq!(
            capture_financial_archive(&restored, &terms).unwrap().bytes,
            archive.bytes
        );
        assert!(
            restore_financial_archive(
                &archive.bytes[..archive.bytes.len() - 1],
                &archive.blake3,
                &scope(),
                CashAuthority::Calculated,
                archive.revision
            )
            .is_err()
        );
        assert!(
            restore_financial_archive(
                &archive.bytes,
                &archive.blake3,
                &scope(),
                CashAuthority::BrokerReported,
                archive.revision
            )
            .is_err()
        );
        assert!(
            restore_financial_archive(
                &archive.bytes,
                &archive.blake3,
                &scope(),
                CashAuthority::Calculated,
                2
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    fn failed_late_cash_leg_does_not_mutate_position_or_receipt() {
        let book = book();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 1_000_000_000_000)],
        )
        .unwrap();
        assert!(p.apply(&book, event(usd())).is_err());
        assert_eq!(p.revision(), 0);
        assert!(p.position("p1").is_none());
        assert_eq!(p.balance(rub()), Some(1_000_000_000_000));
        let e = event(rub());
        let receipt = p.apply(&book, e.clone()).unwrap();
        assert_eq!(p.balance(rub()), Some(899_999_999_993));
        assert_eq!(p.apply(&book, e.clone()).unwrap(), receipt);
        let conflict = FinancialEvent {
            source_sha256: "c".repeat(64),
            ..e.clone()
        };
        assert!(p.apply(&book, conflict).is_err());
        let duplicate_trade = FinancialEvent {
            event_id: "e2".into(),
            sequence: 2,
            expected_revision: 1,
            ..e
        };
        assert!(p.apply(&book, duplicate_trade).is_err());
        assert_eq!(p.revision(), 1);
    }

    #[rstest::rstest]
    fn flip_commits_two_cycles_and_one_fee_atomically() {
        let book = book();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 1_000_000_000_000)],
        )
        .unwrap();
        let e = event(rub());
        p.apply(&book, e.clone()).unwrap();
        let flip = FinancialEvent {
            event_id: "flip".into(),
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::FlipFill {
                closing_position_id: "p1".into(),
                opening_position_id: "p2".into(),
                instrument: id(),
                terms_id: "t".into(),
                trade_id: "flip-trade".into(),
                delta: Decimal::from(-3),
                price: Decimal::from(110),
                accrued_per_bond: None,
                commission: money(rub(), 5),
            },
            ..e
        };
        let receipt = p.apply(&book, flip.clone()).unwrap();
        assert_eq!(
            receipt.calculated_effects,
            vec![money(rub(), 330_000_000_000), money(rub(), -5)]
        );
        let old = p.position("p1").unwrap();
        assert_eq!(old.quantity(), Decimal::ZERO);
        assert_eq!(old.original_basis(), 100_000_000_000);
        assert_eq!(old.realized(rub()), 10_000_000_000 - 7 - 2);
        let new = p.position("p2").unwrap();
        assert_eq!(new.quantity(), Decimal::from(-2));
        assert_eq!(new.original_basis(), -220_000_000_000);
        assert_eq!(new.realized(rub()), -3);
        assert_eq!(p.balance(rub()), Some(1_229_999_999_988));
        assert_eq!(p.apply(&book, flip).unwrap(), receipt);
        assert_eq!(p.revision(), 2);
    }

    #[rstest::rstest]
    fn deferred_premium_payment_posts_once_and_replays_after_restart() {
        use super::super::{capture_financial_archive, restore_financial_archive};
        let book = book();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 1_000_000_000_000)],
        )
        .unwrap();
        let base = event(rub());
        let fill = FinancialEvent {
            action: FinancialAction::DeferredOptionFill(DeferredOptionFill {
                claim_id: "premium".into(),
                position_id: "opt".into(),
                instrument: id(),
                terms_id: "t".into(),
                trade_id: "opt-open".into(),
                delta: Decimal::from(2),
                price: Decimal::from(5),
                commission: money(rub(), 7),
                payment_at: 10_u64.into(),
                funding: PremiumFunding::FullCash,
            }),
            ..base.clone()
        };
        assert_eq!(
            p.apply(&book, fill).unwrap().calculated_effects,
            vec![money(rub(), -7)]
        );
        assert_eq!(p.balance(rub()), Some(999_999_999_993));
        assert_eq!(
            p.premium("premium").unwrap().reserved_cash.amount_nanos,
            10_000_000_000
        );
        let pay = FinancialEvent {
            event_id: "pay-premium".into(),
            sequence: 2,
            expected_revision: 1,
            effective_at: 10_u64.into(),
            available_at: 10_u64.into(),
            action: FinancialAction::PayPremium {
                claim_id: "premium".into(),
                instrument: id(),
            },
            ..base
        };
        let early = FinancialEvent {
            effective_at: 9_u64.into(),
            ..pay.clone()
        };
        assert!(p.apply(&book, early).is_err());
        let receipt = p.apply(&book, pay.clone()).unwrap();
        assert_eq!(
            receipt.calculated_effects,
            vec![money(rub(), -10_000_000_000)]
        );
        assert_eq!(p.position("opt").unwrap().realized(rub()), -7);
        assert_eq!(p.balance(rub()), Some(989_999_999_993));
        assert!(p.premium("premium").unwrap().settled);
        let archive = capture_financial_archive(&p, &book).unwrap();
        let (mut restored, terms) = restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope(),
            CashAuthority::Calculated,
            archive.revision,
        )
        .unwrap();
        assert_eq!(restored.premium("premium"), p.premium("premium"));
        assert_eq!(restored.apply(&terms, pay).unwrap(), receipt);
        assert_eq!(restored.balance(rub()), p.balance(rub()));
    }

    #[rstest::rstest]
    fn premium_cash_cannot_be_double_spent_by_other_instruments() {
        let stock: InstrumentId = "STOCK.MOEX".parse().unwrap();
        let option_terms = book().get("t").unwrap().clone();
        let mut stock_terms = option_terms.clone();
        stock_terms.id = "stock".into();
        stock_terms.instrument = stock;
        let book = TermsBook::new(vec![option_terms, stock_terms]).unwrap();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 15_000_000_000)],
        )
        .unwrap();
        let base = event(rub());
        let fill = FinancialEvent {
            action: FinancialAction::DeferredOptionFill(DeferredOptionFill {
                claim_id: "premium".into(),
                position_id: "option".into(),
                instrument: id(),
                terms_id: "t".into(),
                trade_id: "option-open".into(),
                delta: Decimal::from(2),
                price: Decimal::from(5),
                commission: money(rub(), 0),
                payment_at: 10_u64.into(),
                funding: PremiumFunding::FullCash,
            }),
            ..base.clone()
        };
        p.apply(&book, fill).unwrap();
        let purchase = FinancialEvent {
            event_id: "stock-buy".into(),
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::Fill {
                position_id: "stock-position".into(),
                instrument: stock,
                terms_id: "stock".into(),
                treatment: PositionTreatment::Spot,
                trade_id: "stock-trade".into(),
                delta: Decimal::ONE,
                price: Decimal::from(6),
                accrued_per_bond: None,
                commission: money(rub(), 0),
            },
            ..base.clone()
        };
        assert!(p.apply(&book, purchase.clone()).is_err());
        assert_eq!(p.revision(), 1);
        assert!(p.position("stock-position").is_none());
        assert_eq!(p.balance(rub()), Some(15_000_000_000));
        let mut affordable = purchase;
        if let FinancialAction::Fill { price, .. } = &mut affordable.action {
            *price = Decimal::from(5);
        }
        p.apply(&book, affordable).unwrap();
        assert_eq!(p.balance(rub()), Some(10_000_000_000));
        let pay = FinancialEvent {
            event_id: "pay".into(),
            sequence: 3,
            expected_revision: 2,
            effective_at: 10_u64.into(),
            available_at: 10_u64.into(),
            action: FinancialAction::PayPremium {
                claim_id: "premium".into(),
                instrument: id(),
            },
            ..base
        };
        p.apply(&book, pay).unwrap();
        assert_eq!(p.balance(rub()), Some(0));
        assert_eq!(p.reserved_premium_cash(rub()).unwrap(), 0);
    }

    #[rstest::rstest]
    fn full_cash_premium_admission_includes_actual_fee_but_credit_is_explicit() {
        let book = book();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 10_000_000_000)],
        )
        .unwrap();
        let mut fill = FinancialEvent {
            action: FinancialAction::DeferredOptionFill(DeferredOptionFill {
                claim_id: "premium".into(),
                position_id: "option".into(),
                instrument: id(),
                terms_id: "t".into(),
                trade_id: "option-open".into(),
                delta: Decimal::from(2),
                price: Decimal::from(5),
                commission: money(rub(), 1),
                payment_at: 10_u64.into(),
                funding: PremiumFunding::FullCash,
            }),
            ..event(rub())
        };
        assert!(p.apply(&book, fill.clone()).is_err());
        assert_eq!(p.revision(), 0);
        assert!(p.premium("premium").is_none());
        assert!(p.position("option").is_none());
        assert_eq!(p.balance(rub()), Some(10_000_000_000));

        if let FinancialAction::DeferredOptionFill(value) = &mut fill.action {
            value.funding = PremiumFunding::ExplicitCredit;
        }
        p.apply(&book, fill).unwrap();
        assert_eq!(p.reserved_premium_cash(rub()).unwrap(), 0);
        assert_eq!(p.balance(rub()), Some(9_999_999_999));
    }

    #[rstest::rstest]
    fn future_terminal_delivers_currency_without_double_posting_vm() {
        use super::super::{
            DeliveryConvention, DeliveryTarget, PhysicalDelivery, SettlementMode, TerminalContract,
            TerminalSettlement, VariationFormula,
        };
        let mut dated = book().get("t").unwrap().clone();
        dated.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::from(10),
        };
        let book = TermsBook::new(vec![dated]).unwrap();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 1_000_000_000_000), money(usd(), 0)],
        )
        .unwrap();
        let base = event(rub());
        let open = FinancialEvent {
            action: FinancialAction::Fill {
                position_id: "future".into(),
                instrument: id(),
                terms_id: "t".into(),
                treatment: PositionTreatment::Futures(
                    VariationFormula::PriceDifferenceCurrentPointValue,
                ),
                trade_id: "future-open".into(),
                delta: Decimal::ONE,
                price: Decimal::from(100),
                accrued_per_bond: None,
                commission: money(rub(), 0),
            },
            ..base.clone()
        };
        p.apply(&book, open).unwrap();
        let clear = FinancialEvent {
            event_id: "clear".into(),
            sequence: 2,
            expected_revision: 1,
            effective_at: 3_u64.into(),
            available_at: 3_u64.into(),
            source_sha256: "a".repeat(64),
            action: FinancialAction::Clearing {
                position_id: "future".into(),
                instrument: id(),
                terms_id: "t".into(),
                price: Decimal::from(110),
            },
            ..base.clone()
        };
        assert_eq!(
            p.apply(&book, clear).unwrap().calculated_effects,
            vec![money(rub(), 100_000_000_000)]
        );
        assert!(p.posted_variation_margin(rub(), 2.into()).is_err());
        let statement = p.posted_variation_margin(rub(), 3.into()).unwrap();
        assert_eq!(statement.amount_nanos(Some(id())), Some(100_000_000_000));
        assert_eq!(statement.amount_nanos(None), Some(100_000_000_000));
        let instruction = TerminalSettlement {
            position_id: "future".into(),
            instrument: id(),
            terms_id: "t".into(),
            authorization_id: "exchange-final".into(),
            settlement_at: 4_u64.into(),
            mode: SettlementMode::Currency(usd()),
            settlement_fee_per_contract: Decimal::ONE,
            contract: TerminalContract::Future {
                expiry: 4_u64.into(),
                settlement_price: Decimal::from(120),
            },
            delivery: Some(PhysicalDelivery {
                target: DeliveryTarget::Currency { currency: usd() },
                convention: DeliveryConvention::StrikeBasis,
                units_per_contract: Decimal::from(2),
                basis_price: Decimal::from(90),
                underlying_point_value: Decimal::ONE,
            }),
        };
        let terminal = FinancialEvent {
            event_id: "terminal".into(),
            sequence: 3,
            expected_revision: 2,
            effective_at: 4_u64.into(),
            available_at: 4_u64.into(),
            source_sha256: "a".repeat(64),
            action: FinancialAction::SettleDerivative(instruction.clone()),
            ..base
        };
        let missing = FinancialEvent {
            action: FinancialAction::SettleDerivative(TerminalSettlement {
                delivery: None,
                ..instruction
            }),
            ..terminal.clone()
        };
        assert!(p.apply(&book, missing).is_err());
        assert_eq!(p.revision(), 2);
        let receipt = p.apply(&book, terminal.clone()).unwrap();
        assert_eq!(
            receipt.calculated_effects,
            vec![
                money(rub(), 99_000_000_000),
                money(usd(), 2_000_000_000),
                money(rub(), -180_000_000_000)
            ]
        );
        assert_eq!(p.balance(rub()), Some(1_019_000_000_000));
        assert_eq!(
            p.position("future").unwrap().realized(rub()),
            199_000_000_000
        );
        assert_eq!(p.position("future").unwrap().quantity(), Decimal::ZERO);
        assert_eq!(p.apply(&book, terminal).unwrap(), receipt);
        assert_eq!(
            p.posted_variation_margin(rub(), 4.into()).unwrap(),
            statement
        );
        assert_eq!(
            p.posted_variation_margin(usd(), 4.into())
                .unwrap()
                .amount_nanos(None),
            Some(0)
        );
        let archive = super::super::capture_financial_archive(&p, &book).unwrap();
        let (restored, _) = super::super::restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope(),
            CashAuthority::Calculated,
            archive.revision,
        )
        .unwrap();
        assert_eq!(
            restored.posted_variation_margin(rub(), 4.into()).unwrap(),
            statement
        );
    }

    #[rstest::rstest]
    fn option_physical_strike_delivery_has_financial_origin_and_no_intrinsic_double_credit() {
        use super::super::{
            DeliveryConvention, DeliveryTarget, ExerciseAction, ExerciseStyle, OptionKind,
            PhysicalDelivery, SettlementMode, TerminalContract, TerminalSettlement,
        };
        let option = book().get("t").unwrap().clone();
        let underlying_id: InstrumentId = "UNDERLYING.MOEX".parse().unwrap();
        let underlying = DatedTerms {
            id: "u".into(),
            instrument: underlying_id,
            ..option.clone()
        };
        let book = TermsBook::new(vec![option, underlying]).unwrap();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 1_000_000_000_000)],
        )
        .unwrap();
        let base = event(rub());
        let open = FinancialEvent {
            action: FinancialAction::Fill {
                position_id: "opt".into(),
                instrument: id(),
                terms_id: "t".into(),
                treatment: PositionTreatment::PremiumOption,
                trade_id: "premium".into(),
                delta: Decimal::ONE,
                price: Decimal::from(5),
                accrued_per_bond: None,
                commission: money(rub(), 0),
            },
            ..base.clone()
        };
        p.apply(&book, open).unwrap();
        let instruction = TerminalSettlement {
            position_id: "opt".into(),
            instrument: id(),
            terms_id: "t".into(),
            authorization_id: "exercise".into(),
            settlement_at: 4_u64.into(),
            mode: SettlementMode::Security(underlying_id),
            settlement_fee_per_contract: Decimal::ZERO,
            contract: TerminalContract::Option {
                kind: OptionKind::Call,
                style: ExerciseStyle::European,
                action: ExerciseAction::Exercise,
                decision_at: 4_u64.into(),
                cutoff: 4_u64.into(),
                strike: Decimal::from(100),
                settlement_price: Decimal::from(120),
                units_per_contract: Decimal::from(2),
                underlying_point_value: Decimal::ONE,
                exercise_fee_per_contract: Decimal::ZERO,
            },
            delivery: Some(PhysicalDelivery {
                target: DeliveryTarget::Position {
                    position_id: "delivered".into(),
                    instrument: underlying_id,
                    terms_id: "u".into(),
                    treatment: PositionTreatment::Spot,
                    expiry: None,
                },
                convention: DeliveryConvention::StrikeBasis,
                units_per_contract: Decimal::from(2),
                basis_price: Decimal::from(100),
                underlying_point_value: Decimal::ONE,
            }),
        };
        let terminal = FinancialEvent {
            event_id: "exercise".into(),
            sequence: 2,
            expected_revision: 1,
            effective_at: 4_u64.into(),
            available_at: 4_u64.into(),
            source_sha256: "a".repeat(64),
            action: FinancialAction::SettleDerivative(instruction),
            ..base
        };
        let mut cash = p.clone();
        let mut settlement = terminal.clone();
        let FinancialAction::SettleDerivative(contract) = &mut settlement.action else {
            unreachable!();
        };
        contract.mode = SettlementMode::Cash;
        contract.delivery = None;
        contract.settlement_fee_per_contract = Decimal::ONE;
        let paid = cash.apply(&book, settlement.clone()).unwrap();
        assert_eq!(cash.apply(&book, settlement).unwrap(), paid);
        assert_eq!(cash.balance(rub()), Some(1_034_000_000_000));
        assert!(cash.posted_option_cash(rub(), 3.into()).is_err());
        let statement = cash.posted_option_cash(rub(), 4.into()).unwrap();
        assert_eq!(statement.amount_nanos(id()), Some(40_000_000_000));
        let archive = super::super::capture_financial_archive(&cash, &book).unwrap();
        let (restored, _) = super::super::restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope(),
            CashAuthority::Calculated,
            archive.revision,
        )
        .unwrap();
        assert_eq!(
            restored.posted_option_cash(rub(), 4.into()).unwrap(),
            statement
        );

        let receipt = p.apply(&book, terminal).unwrap();
        assert_eq!(
            receipt.calculated_effects,
            vec![money(rub(), 0), money(rub(), -200_000_000_000)]
        );
        assert_eq!(p.balance(rub()), Some(795_000_000_000));
        assert_eq!(
            p.posted_option_cash(rub(), 4.into())
                .unwrap()
                .amount_nanos(id()),
            None
        );
        assert_eq!(p.position("opt").unwrap().realized(rub()), -5_000_000_000);
        let delivered = p.position("delivered").unwrap();
        assert_eq!(delivered.quantity(), Decimal::from(2));
        assert_eq!(delivered.clean_basis(), 200_000_000_000);
        assert_eq!(delivered.financial_origin(), Some("exercise"));
        assert!(delivered.opening_trade().is_empty());
    }

    #[rstest::rstest]
    fn coupon_detachment_moves_basis_without_cash_and_redemption_requires_ex_terms() {
        let bond = MoneyTerms {
            currency: rub(),
            lot_size: Decimal::ONE,
            quantity_increment: Decimal::ONE,
            price_increment: Decimal::ONE,
            quotation: QuoteConvention::CleanPercent {
                nominal: Decimal::from(1000),
                nominal_currency: rub(),
                nominal_fx: None,
            },
            margin: MarginRates::default(),
        };
        let attached = DatedTerms {
            id: "attached".into(),
            instrument: id(),
            effective_from: 1_u64.into(),
            effective_to: Some(4_u64.into()),
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: bond,
        };
        let ex = DatedTerms {
            id: "ex".into(),
            effective_from: 4_u64.into(),
            effective_to: None,
            available_at: 4_u64.into(),
            source_sha256: "c".repeat(64),
            supersedes: Some("attached".into()),
            ..attached
        };
        let book = TermsBook::new(vec![attached, ex]).unwrap();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 10_000_000_000_000)],
        )
        .unwrap();
        let base = event(rub());
        let open = FinancialEvent {
            action: FinancialAction::Fill {
                position_id: "bond".into(),
                instrument: id(),
                terms_id: "attached".into(),
                treatment: PositionTreatment::Bond,
                trade_id: "buy".into(),
                delta: Decimal::from(2),
                price: Decimal::from(99),
                accrued_per_bond: Some(Decimal::new(1234, 2)),
                commission: money(rub(), 0),
            },
            ..base.clone()
        };
        p.apply(&book, open).unwrap();
        let before = p.balance(rub());
        let right = Entitlement {
            claim_id: "coupon".into(),
            instrument: id(),
            kind: RightKind::Coupon,
            terms_id: "ex".into(),
            attached_terms_id: Some("attached".into()),
            accrual: Some(super::super::CouponAccrual {
                date: "2026-12-09".parse().unwrap(),
                attached_per_unit: Decimal::new(1234, 2),
                ex_per_unit: Decimal::ZERO,
            }),
            record_at: 4_u64.into(),
            ex_at: 4_u64.into(),
            payment_at: 10_u64.into(),
            title_complete_through: 4_u64.into(),
            calendar_id: "c".into(),
            titles: vec![super::super::TitleMovement {
                title_id: "title".into(),
                position_id: "bond".into(),
                quantity: Decimal::from(2),
                acquired_basis_nanos: 24_680_000_000,
                trade_at: 2_u64.into(),
                settled_at: 3_u64.into(),
            }],
            amount_per_unit: Some(Decimal::new(1234, 2)),
            unavailable_reason: None,
            funding: vec![],
        };
        let detach = FinancialEvent {
            event_id: "detach".into(),
            source_sha256: "c".repeat(64),
            effective_at: 4_u64.into(),
            available_at: 4_u64.into(),
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::DetachRight(right.clone()),
            ..base.clone()
        };
        let bad = FinancialEvent {
            action: FinancialAction::DetachRight(Entitlement {
                amount_per_unit: Some(Decimal::ONE),
                ..right
            }),
            ..detach.clone()
        };
        assert!(p.apply(&book, bad).is_err());
        assert_eq!(p.revision(), 1);
        assert!(p.claim("coupon").is_none());
        assert_eq!(p.position("bond").unwrap().accrued_basis(), 24_680_000_000);
        assert!(
            p.apply(&book, detach)
                .unwrap()
                .calculated_effects
                .is_empty()
        );
        assert_eq!(p.balance(rub()), before);
        assert_eq!(p.position("bond").unwrap().accrued_basis(), 0);
        assert_eq!(p.claim("coupon").unwrap().original_basis(), 24_680_000_000);
        let payment = FinancialEvent {
            event_id: "paid".into(),
            effective_at: 10_u64.into(),
            available_at: 10_u64.into(),
            sequence: 3,
            expected_revision: 2,
            action: FinancialAction::PayRight(ClaimPayment {
                claim_id: "coupon".into(),
                instrument: id(),
                kind: RightKind::Coupon,
                total: 24_680_000_000,
                paid: 24_680_000_000,
                tax: 0,
                final_payment: true,
                supersedes: None,
                funding: vec![],
            }),
            ..base
        };
        p.apply(&book, payment).unwrap();
        assert_eq!(p.claim("coupon").unwrap().outstanding_basis(), 0);
        assert_eq!(p.claim("coupon").unwrap().realized(), 0);
        assert_eq!(p.balance(rub()), before.map(|x| x + 24_680_000_000));
    }

    #[rstest::rstest]
    fn fee_correction_reallocates_total_over_original_flip_targets() {
        let book = book();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 1_000_000_000_000)],
        )
        .unwrap();
        let e = event(rub());
        p.apply(&book, e.clone()).unwrap();
        let flip = FinancialEvent {
            event_id: "flip".into(),
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::FlipFill {
                closing_position_id: "p1".into(),
                opening_position_id: "p2".into(),
                instrument: id(),
                terms_id: "t".into(),
                trade_id: "flip-trade".into(),
                delta: Decimal::from(-3),
                price: Decimal::from(110),
                accrued_per_bond: None,
                commission: money(rub(), 5),
            },
            ..e
        };
        p.apply(&book, flip.clone()).unwrap();
        let correction = FinancialEvent {
            event_id: "correction".into(),
            sequence: 3,
            expected_revision: 2,
            action: FinancialAction::CorrectFee(FeeCorrection {
                instrument: id(),
                trade_id: "flip-trade".into(),
                supersedes: "flip".into(),
                previous: money(rub(), 5),
                corrected: money(rub(), 8),
            }),
            ..flip
        };
        let receipt = p.apply(&book, correction.clone()).unwrap();
        assert_eq!(receipt.calculated_effects, vec![money(rub(), -3)]);
        // Original 5 splits 2/3; corrected total 8 splits 3/5.
        assert_eq!(
            p.position("p1").unwrap().realized(rub()),
            10_000_000_000 - 7 - 3
        );
        assert_eq!(p.position("p2").unwrap().realized(rub()), -5);
        assert_eq!(p.balance(rub()), Some(1_229_999_999_985));
        assert_eq!(p.apply(&book, correction.clone()).unwrap(), receipt);
        let invalid = FinancialEvent {
            event_id: "invalid".into(),
            sequence: 4,
            expected_revision: 3,
            ..correction
        };
        assert!(p.apply(&book, invalid).is_err());
        assert_eq!(p.revision(), 3);
    }

    #[rstest::rstest]
    fn dividend_title_survives_sale_and_cumulative_tax_is_not_double_posted() {
        let book = book();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::Calculated,
            vec![money(rub(), 1_000_000_000_000)],
        )
        .unwrap();
        let base = event(rub());
        p.apply(&book, base.clone()).unwrap();
        let detach = FinancialEvent {
            event_id: "right".into(),
            source_sha256: "a".repeat(64),
            effective_at: 4_u64.into(),
            available_at: 4_u64.into(),
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::DetachRight(Entitlement {
                claim_id: "div".into(),
                instrument: id(),
                kind: RightKind::Dividend,
                terms_id: "t".into(),
                attached_terms_id: None,
                accrual: None,
                record_at: 4_u64.into(),
                ex_at: 4_u64.into(),
                payment_at: 10_u64.into(),
                title_complete_through: 4_u64.into(),
                calendar_id: "c".into(),
                titles: vec![super::super::TitleMovement {
                    title_id: "title".into(),
                    position_id: "p1".into(),
                    quantity: Decimal::ONE,
                    acquired_basis_nanos: 0,
                    trade_at: 2_u64.into(),
                    settled_at: 3_u64.into(),
                }],
                amount_per_unit: Some(Decimal::from(20)),
                unavailable_reason: None,
                funding: vec![],
            }),
            ..base.clone()
        };
        assert!(
            p.apply(&book, detach)
                .unwrap()
                .calculated_effects
                .is_empty()
        );
        assert_eq!(p.claim("div").unwrap().outstanding(), Some(20_000_000_000));
        let close = FinancialEvent {
            event_id: "sell".into(),
            effective_at: 5_u64.into(),
            available_at: 5_u64.into(),
            sequence: 3,
            expected_revision: 2,
            action: FinancialAction::Fill {
                position_id: "p1".into(),
                instrument: id(),
                terms_id: "t".into(),
                treatment: PositionTreatment::Spot,
                trade_id: "sell".into(),
                delta: -Decimal::ONE,
                price: Decimal::from(100),
                accrued_per_bond: None,
                commission: money(rub(), 0),
            },
            ..base.clone()
        };
        p.apply(&book, close).unwrap();
        let payment = ClaimPayment {
            claim_id: "div".into(),
            instrument: id(),
            kind: RightKind::Dividend,
            total: 20_000_000_000,
            paid: 10_000_000_000,
            tax: 0,
            final_payment: false,
            supersedes: None,
            funding: vec![],
        };
        let partial = FinancialEvent {
            event_id: "part".into(),
            effective_at: 10_u64.into(),
            available_at: 10_u64.into(),
            sequence: 4,
            expected_revision: 3,
            action: FinancialAction::PayRight(payment.clone()),
            ..base
        };
        p.apply(&book, partial.clone()).unwrap();
        let final_event = FinancialEvent {
            event_id: "final".into(),
            sequence: 5,
            expected_revision: 4,
            action: FinancialAction::PayRight(ClaimPayment {
                paid: payment.total,
                final_payment: true,
                tax: 2_000_000_000,
                ..payment.clone()
            }),
            ..partial
        };
        let receipt = p.apply(&book, final_event.clone()).unwrap();
        assert_eq!(
            receipt.calculated_effects,
            vec![money(rub(), 8_000_000_000)]
        );
        assert_eq!(p.apply(&book, final_event.clone()).unwrap(), receipt);
        let correction = FinancialEvent {
            event_id: "tax".into(),
            sequence: 6,
            expected_revision: 5,
            action: FinancialAction::PayRight(ClaimPayment {
                paid: payment.total,
                final_payment: true,
                tax: 3_000_000_000,
                supersedes: Some("final".into()),
                ..payment
            }),
            ..final_event
        };
        assert_eq!(
            p.apply(&book, correction).unwrap().calculated_effects,
            vec![money(rub(), -1_000_000_000)]
        );
        assert_eq!(p.claim("div").unwrap().realized(), 17_000_000_000);
        assert_eq!(p.balance(rub()), Some(1_016_999_999_993));
    }

    #[rstest::rstest]
    fn broker_balance_never_receives_calculated_cash_and_scope_isolation() {
        let book = book();
        let mut p = FinancialProjection::new(
            scope(),
            CashAuthority::BrokerReported,
            vec![money(rub(), 500)],
        )
        .unwrap();
        let e = event(rub());
        let receipt = p.apply(&book, e.clone()).unwrap();
        assert!(!receipt.cash_applied);
        assert_eq!(p.balance(rub()), Some(500));
        assert_eq!(p.position("p1").unwrap().quantity(), Decimal::ONE);
        let wrong_scope = FinancialScope {
            environment: "production".into(),
            ..scope()
        };
        assert!(
            p.apply(
                &book,
                FinancialEvent {
                    scope: wrong_scope,
                    ..e.clone()
                }
            )
            .is_err()
        );
        let balance = FinancialEvent {
            event_id: "report".into(),
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::ReportedBalance {
                money: money(rub(), 123),
            },
            ..e
        };
        assert!(p.apply(&book, balance).unwrap().cash_applied);
        assert_eq!(p.balance(rub()), Some(123));
        assert_eq!(p.revision(), 2);
    }
}

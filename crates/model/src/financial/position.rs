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

//! Exact position transitions; no mutation of the execution engine or broker cash.

use std::collections::HashMap;

use anyhow::Context;
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;

use super::{
    BondConsideration, ExactMoney, MoneyTerms, QuantityUnit, QuoteConvention, VariationFormula,
    arithmetic::{allocate, allocate_ratio, quantity_add, rescale, scaled, split_unit_parts},
};
use crate::{identifiers::InstrumentId, types::Currency};

/// Explicit financial treatment of a position. Premium options currently settle on fill.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum PositionTreatment {
    Spot,
    Bond,
    Futures(VariationFormula),
    PremiumOption,
    MarginedOption(VariationFormula),
}

/// Native cash components calculated before the clearing basis is reset.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClearingAmounts {
    pub variation: ExactMoney,
    /// Positive values debit the position.
    pub funding_debit: ExactMoney,
    pub dividend_credit: ExactMoney,
}

/// Independent money effects; commissions retain their actual currency.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PositionEffects {
    pub consideration: ExactMoney,
    pub commission: Option<ExactMoney>,
}

/// One financial position cycle with immutable opening identity.
#[derive(Clone, Debug, PartialEq)]
pub struct FinancialPosition {
    instrument: InstrumentId,
    treatment: PositionTreatment,
    currency: Currency,
    quantity: Decimal,
    original_basis: i128,
    clean_basis: i128,
    accrued_basis: i128,
    clearing_basis: i128,
    // Eligibility survives a close or a flip until the following daily clearing.
    perpetual_snapshot: Option<(UnixNanos, Decimal)>,
    clearing_tick: Option<(Decimal, Decimal)>,
    realized: HashMap<Currency, i128>,
    opening_trade: String,
    financial_origin: Option<String>,
    opened_at: UnixNanos,
    last_at: UnixNanos,
}

fn add(a: i128, b: i128) -> anyhow::Result<i128> {
    a.checked_add(b).context("monetary overflow")
}

fn sub(a: i128, b: i128) -> anyhow::Result<i128> {
    a.checked_sub(b).context("monetary overflow")
}

fn neg(a: i128) -> anyhow::Result<i128> {
    a.checked_neg().context("monetary overflow")
}

fn close_amount(prior: Decimal, delta: Decimal) -> Decimal {
    if !prior.is_zero() && prior.is_sign_negative() != delta.is_sign_negative() {
        prior.abs().min(delta.abs())
    } else {
        Decimal::ZERO
    }
}

// Both basis and whole-fill consideration are signed. Allocation consumes the
// final residual, rather than repricing the historical acquisition.
fn change_basis(
    prior: Decimal,
    delta: Decimal,
    basis: i128,
    consideration: i128,
) -> anyhow::Result<(i128, i128)> {
    let closed = close_amount(prior, delta);
    let release = if closed.is_zero() {
        0
    } else {
        allocate(basis, closed, prior.abs())?
    };
    let closing_value = allocate(consideration, closed, delta.abs())?;
    let remaining = add(sub(basis, release)?, sub(consideration, closing_value)?)?;
    let gain = sub(neg(closing_value)?, release)?;
    Ok((remaining, gain))
}

fn tick(terms: MoneyTerms) -> anyhow::Result<(Decimal, Decimal)> {
    match terms.quotation {
        QuoteConvention::Points { tick_value } => Ok((tick_value, terms.price_increment)),
        _ => anyhow::bail!("futures require point quotes"),
    }
}

fn validate_treatment(treatment: PositionTreatment, terms: MoneyTerms) -> anyhow::Result<()> {
    terms.validate()?;
    anyhow::ensure!(
        match treatment {
            PositionTreatment::Spot => matches!(
                terms.quotation,
                QuoteConvention::CurrencyPerUnit | QuoteConvention::CurrencyPerQuoteNominal { .. }
            ),
            PositionTreatment::Bond => matches!(terms.quotation,
            QuoteConvention::CleanPercent { nominal, .. } if nominal > Decimal::ZERO),
            PositionTreatment::Futures(_) | PositionTreatment::MarginedOption(_) =>
                matches!(terms.quotation, QuoteConvention::Points { .. }),
            PositionTreatment::PremiumOption => matches!(
                terms.quotation,
                QuoteConvention::Points { .. } | QuoteConvention::CurrencyPerUnit
            ),
        },
        "terms/treatment mismatch"
    );
    Ok(())
}

impl FinancialPosition {
    /// Creates an empty, not-yet-opened position projection for one cycle.
    #[must_use]
    pub fn empty(
        instrument: InstrumentId,
        treatment: PositionTreatment,
        currency: Currency,
    ) -> Self {
        Self {
            instrument,
            treatment,
            currency,
            quantity: Decimal::ZERO,
            original_basis: 0,
            clean_basis: 0,
            accrued_basis: 0,
            clearing_basis: 0,
            perpetual_snapshot: None,
            clearing_tick: None,
            realized: HashMap::new(),
            opening_trade: String::new(),
            financial_origin: None,
            opened_at: UnixNanos::default(),
            last_at: UnixNanos::default(),
        }
    }

    #[must_use]
    pub const fn instrument(&self) -> InstrumentId {
        self.instrument
    }
    #[must_use]
    pub const fn treatment(&self) -> PositionTreatment {
        self.treatment
    }
    #[must_use]
    pub const fn quantity(&self) -> Decimal {
        self.quantity
    }
    #[must_use]
    pub const fn original_basis(&self) -> i128 {
        self.original_basis
    }
    #[must_use]
    pub const fn clean_basis(&self) -> i128 {
        self.clean_basis
    }
    #[must_use]
    pub const fn accrued_basis(&self) -> i128 {
        self.accrued_basis
    }
    #[must_use]
    pub const fn clearing_basis(&self) -> i128 {
        self.clearing_basis
    }
    #[must_use]
    pub const fn last_at(&self) -> UnixNanos {
        self.last_at
    }
    #[must_use]
    pub const fn currency(&self) -> Currency {
        self.currency
    }
    #[must_use]
    pub fn opening_trade(&self) -> &str {
        &self.opening_trade
    }
    #[must_use]
    pub const fn opened_at(&self) -> UnixNanos {
        self.opened_at
    }
    #[must_use]
    pub fn realized(&self, currency: Currency) -> i128 {
        self.realized.get(&currency).copied().unwrap_or(0)
    }

    /// Realized PnL in every actual fee and settlement currency, including closed cycles.
    pub fn realized_money(&self) -> impl Iterator<Item = ExactMoney> + '_ {
        self.realized
            .iter()
            .map(|(currency, amount_nanos)| ExactMoney {
                currency: *currency,
                amount_nanos: *amount_nanos,
            })
    }

    /// Financial delivery origin, distinct from an executed trade.
    #[must_use]
    pub fn financial_origin(&self) -> Option<&str> {
        self.financial_origin.as_deref()
    }

    fn has_origin(&self) -> bool {
        !self.opening_trade.is_empty() || self.financial_origin.is_some()
    }

    fn money(&self, amount_nanos: i128) -> ExactMoney {
        ExactMoney {
            currency: self.currency,
            amount_nanos,
        }
    }

    fn admit(&self, terms: MoneyTerms, at: UnixNanos) -> anyhow::Result<()> {
        validate_treatment(self.treatment, terms)?;
        anyhow::ensure!(
            terms.currency == self.currency,
            "position currency mismatch"
        );
        anyhow::ensure!(at >= self.last_at, "out-of-order position transition");
        scaled(&[self.quantity], &[terms.quantity_increment], 0)?;
        Ok(())
    }

    // A published index fixing advances the position clock without changing
    // cost basis, entitled quantity, or realized income.
    pub(super) fn indexed_bond(&self, terms: MoneyTerms, at: UnixNanos) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.treatment == PositionTreatment::Bond && !self.quantity.is_zero(),
            "indexation requires an open bond position"
        );
        self.admit(terms, at)?;
        let mut next = self.clone();
        next.last_at = at;
        Ok(next)
    }

    fn add_realized(&mut self, money: ExactMoney) -> anyhow::Result<()> {
        let value = add(self.realized(money.currency), money.amount_nanos)?;
        self.realized.insert(money.currency, value);
        Ok(())
    }

    fn current_clearing_basis(&self, terms: MoneyTerms) -> anyhow::Result<i128> {
        let formula = match self.treatment {
            PositionTreatment::Futures(formula) | PositionTreatment::MarginedOption(formula) => {
                formula
            }
            _ => anyhow::bail!("clearing requires margined derivatives"),
        };

        if self.quantity.is_zero() {
            anyhow::ensure!(
                self.clearing_basis == 0,
                "flat futures retain clearing basis"
            );
            return Ok(0);
        }
        let (old_value, old_step) = self
            .clearing_tick
            .context("missing historical clearing context")?;
        let (new_value, new_step) = tick(terms)?;

        match formula {
            VariationFormula::PriceDifferenceCurrentPointValue => rescale(
                self.clearing_basis,
                &[new_value, old_step],
                &[new_step, old_value],
            ),
            VariationFormula::DifferenceOfMonetaryValues => Ok(self.clearing_basis),
        }
    }

    /// Prepares a new immutable position and calculated cash effects for one fill.
    ///
    /// Fills are signed native units. A flip must be split by the caller into
    /// independently identified close/open targets; this method refuses to
    /// silently merge two position cycles. Actual commissions are signed costs.
    ///
    /// # Errors
    /// Returns an error if it encounters incompatible terms, off-grid values, invalid chronology,
    /// flips, absent ACI for bonds, and any inexact or overflowing arithmetic.
    #[expect(clippy::too_many_arguments)]
    pub fn prepare_fill(
        &self,
        terms: MoneyTerms,
        trade: &str,
        at: UnixNanos,
        delta: Decimal,
        price: Decimal,
        accrued_per_bond: Option<Decimal>,
        commission: ExactMoney,
    ) -> anyhow::Result<(Self, PositionEffects)> {
        self.admit(terms, at)?;
        let (clean, accrued) = match self.treatment {
            PositionTreatment::Bond => {
                anyhow::ensure!(price >= Decimal::ZERO, "negative bond price");
                let parts = terms.bond_consideration(
                    price,
                    delta,
                    QuantityUnit::Native,
                    accrued_per_bond.context("missing dated ACI")?,
                )?;
                (parts.clean.amount_nanos, parts.accrued.amount_nanos)
            }
            PositionTreatment::Spot
            | PositionTreatment::Futures(_)
            | PositionTreatment::PremiumOption
            | PositionTreatment::MarginedOption(_) => {
                anyhow::ensure!(accrued_per_bond.is_none(), "unexpected ACI");
                if !matches!(self.treatment, PositionTreatment::Futures(_)) {
                    anyhow::ensure!(price >= Decimal::ZERO, "negative spot price");
                }
                (
                    terms
                        .consideration(price, delta, QuantityUnit::Native)?
                        .amount_nanos,
                    0,
                )
            }
        };
        self.apply_fill(Some(terms), trade, at, delta, (clean, accrued), commission)
    }

    /// Apply a settled bond fill using the signed clean and accrued totals
    /// confirmed for this trade. The caller verifies the instrument, quote
    /// grid and settlement evidence before replay. Both components are
    /// positive for purchases and negative for sales, allowing zero accrual.
    ///
    /// # Errors
    /// Returns an error if the position is not a bond, components disagree
    /// with the currency or side, or ordinary fill invariants fail.
    pub fn prepare_settled_bond_fill(
        &self,
        trade: &str,
        at: UnixNanos,
        delta: Decimal,
        amounts: BondConsideration,
        commission: ExactMoney,
    ) -> anyhow::Result<(Self, PositionEffects)> {
        let clean = amounts.clean.amount_nanos;
        let accrued = amounts.accrued.amount_nanos;
        anyhow::ensure!(
            self.treatment == PositionTreatment::Bond
                && at >= self.last_at
                && amounts.clean.currency == self.currency
                && amounts.accrued.currency == self.currency
                && clean != 0
                && (clean < 0) == delta.is_sign_negative()
                && (accrued == 0 || (accrued < 0) == delta.is_sign_negative()),
            "invalid settled bond consideration or chronology"
        );
        self.apply_fill(None, trade, at, delta, (clean, accrued), commission)
    }

    fn apply_fill(
        &self,
        terms: Option<MoneyTerms>,
        trade: &str,
        at: UnixNanos,
        delta: Decimal,
        (clean, accrued): (i128, i128),
        commission: ExactMoney,
    ) -> anyhow::Result<(Self, PositionEffects)> {
        anyhow::ensure!(
            !trade.is_empty() && !delta.is_zero(),
            "empty trade identity or quantity"
        );
        anyhow::ensure!(
            self.quantity != Decimal::ZERO || !self.has_origin(),
            "closed cycle must not reopen"
        );
        let quantity = quantity_add(self.quantity, delta)?;
        anyhow::ensure!(
            self.quantity.is_zero()
                || quantity.is_zero()
                || self.quantity.is_sign_negative() == quantity.is_sign_negative(),
            "position flip requires explicit split targets"
        );
        let mut next = self.clone();
        let (clean_basis, clean_gain) =
            change_basis(self.quantity, delta, self.clean_basis, clean)?;
        let (accrued_basis, accrued_gain) =
            change_basis(self.quantity, delta, self.accrued_basis, accrued)?;
        next.clean_basis = clean_basis;
        next.accrued_basis = accrued_basis;
        let (gain, cash) = match self.treatment {
            PositionTreatment::Futures(_) | PositionTreatment::MarginedOption(_) => {
                let terms = terms.context("missing clearing terms")?;
                let clearing = self.current_clearing_basis(terms)?;
                let (basis, gain) = change_basis(self.quantity, delta, clearing, clean)?;
                next.clearing_basis = basis;
                next.clearing_tick = Some(tick(terms)?);
                (gain, gain)
            }
            _ => (add(clean_gain, accrued_gain)?, neg(add(clean, accrued)?)?),
        };
        let fee = ExactMoney {
            amount_nanos: neg(commission.amount_nanos)?,
            ..commission
        };
        next.add_realized(self.money(gain))?;
        next.add_realized(fee)?;
        if !self.has_origin() {
            trade.clone_into(&mut next.opening_trade);
            next.opened_at = at;
            next.original_basis = add(clean, accrued)?;
        }
        next.quantity = quantity;
        next.last_at = at;

        if quantity.is_zero() {
            anyhow::ensure!(
                next.clean_basis == 0 && next.accrued_basis == 0 && next.clearing_basis == 0,
                "flat position retains outstanding basis"
            );
        }
        Ok((
            next,
            PositionEffects {
                consideration: self.money(cash),
                commission: Some(fee),
            },
        ))
    }

    /// Computes a mark without posting cash. For futures this is unsettled VM,
    /// not quoted notional. For spot/bonds it is signed asset value less basis.
    ///
    /// # Errors
    /// Returns an error if it encounters missing economic context or inexact amounts.
    pub fn unrealized(
        &self,
        terms: MoneyTerms,
        at: UnixNanos,
        price: Decimal,
        accrued_per_bond: Option<Decimal>,
    ) -> anyhow::Result<ExactMoney> {
        self.admit(terms, at)?;

        if matches!(
            self.treatment,
            PositionTreatment::PremiumOption | PositionTreatment::MarginedOption(_)
        ) {
            anyhow::ensure!(price >= Decimal::ZERO, "negative option mark");
        }
        let amount = match self.treatment {
            PositionTreatment::Futures(_) | PositionTreatment::MarginedOption(_) => {
                anyhow::ensure!(accrued_per_bond.is_none(), "unexpected ACI");
                let value = terms.consideration(price, self.quantity, QuantityUnit::Native)?;
                sub(value.amount_nanos, self.current_clearing_basis(terms)?)?
            }
            PositionTreatment::Bond => {
                anyhow::ensure!(price >= Decimal::ZERO, "negative bond price");
                let dirty = terms
                    .bond_consideration(
                        price,
                        self.quantity,
                        QuantityUnit::Native,
                        accrued_per_bond.context("missing dated ACI")?,
                    )?
                    .dirty()?;
                sub(
                    dirty.amount_nanos,
                    add(self.clean_basis, self.accrued_basis)?,
                )?
            }
            PositionTreatment::Spot | PositionTreatment::PremiumOption => {
                anyhow::ensure!(
                    accrued_per_bond.is_none() && price >= Decimal::ZERO,
                    "invalid spot mark"
                );
                let value = terms.consideration(price, self.quantity, QuantityUnit::Native)?;
                sub(value.amount_nanos, self.clean_basis)?
            }
        };
        Ok(self.money(amount))
    }

    /// Prepares a futures clearing event, rebasing only the clearing basis.
    ///
    /// # Errors
    /// Returns an error if it encounters flat/non-futures positions, incompatible terms and
    /// inexact arithmetic.
    pub fn prepare_clearing(
        &self,
        terms: MoneyTerms,
        at: UnixNanos,
        price: Decimal,
    ) -> anyhow::Result<(Self, PositionEffects)> {
        self.prepare_settlement(terms, at, price, None)
            .map(|(state, effects, _)| (state, effects))
    }

    pub(super) fn has_pending_carry(&self) -> bool {
        self.perpetual_snapshot
            .is_some_and(|(_, qty)| !qty.is_zero())
    }

    pub(super) fn prepare_settlement(
        &self,
        terms: MoneyTerms,
        at: UnixNanos,
        price: Decimal,
        settlement: Option<&super::PerpetualSettlement>,
    ) -> anyhow::Result<(Self, PositionEffects, ClearingAmounts)> {
        let Some(row) = settlement else {
            anyhow::ensure!(
                self.perpetual_snapshot.is_none(),
                "missing perpetual settlement"
            );
            let (next, effects) = self.prepare_revaluation(terms, at, price)?;
            return Ok((
                next,
                effects,
                ClearingAmounts {
                    variation: effects.consideration,
                    funding_debit: self.money(0),
                    dividend_credit: self.money(0),
                },
            ));
        };
        row.validate()?;
        anyhow::ensure!(
            row.instrument == self.instrument
                && row.at == at
                && self.last_at <= at
                && self.currency.code.as_str() == "RUB"
                && terms.currency == self.currency
                && matches!(self.treatment, PositionTreatment::Futures(_))
                && self.quantity.fract().is_zero()
                && self.perpetual_snapshot.is_none_or(|(prior, _)| prior < at),
            "invalid perpetual position or settlement clock"
        );
        let previous = self
            .perpetual_snapshot
            .map_or(Decimal::ZERO, |(_, qty)| qty);
        let (mut next, mut effects) = if self.quantity.is_zero() {
            anyhow::ensure!(!previous.is_zero(), "no remaining perpetual entitlement");
            terms.consideration(price, Decimal::ONE, QuantityUnit::Native)?;
            (
                self.clone(),
                PositionEffects {
                    consideration: self.money(0),
                    commission: None,
                },
            )
        } else {
            self.prepare_revaluation(terms, at, price)?
        };
        let funding = scaled(&[self.quantity, Decimal::from(row.funding_kopecks)], &[], 7)?;
        let dividend = scaled(&[previous, Decimal::from(row.dividend_kopecks)], &[], 7)?;
        let amounts = ClearingAmounts {
            variation: effects.consideration,
            funding_debit: self.money(funding),
            dividend_credit: self.money(dividend),
        };
        let adjustment = self.money(sub(dividend, funding)?);
        next.add_realized(adjustment)?;
        // An interim price reset is not a daily fixing, even when both cash
        // amounts are zero. Keep the prior entitlement through a partial or full exit.
        if !row.variation_only {
            next.perpetual_snapshot = Some((at, self.quantity));
        }
        next.last_at = at;
        effects.consideration = effects.consideration.checked_add(adjustment)?;
        Ok((next, effects, amounts))
    }

    fn prepare_revaluation(
        &self,
        terms: MoneyTerms,
        at: UnixNanos,
        price: Decimal,
    ) -> anyhow::Result<(Self, PositionEffects)> {
        anyhow::ensure!(
            !self.quantity.is_zero()
                && matches!(
                    self.treatment,
                    PositionTreatment::Futures(_) | PositionTreatment::MarginedOption(_)
                ),
            "clearing requires an open margined derivative"
        );
        let gain = self.unrealized(terms, at, price, None)?;
        let mut next = self.clone();
        next.clearing_basis = terms
            .consideration(price, self.quantity, QuantityUnit::Native)?
            .amount_nanos;
        next.clearing_tick = Some(tick(terms)?);
        next.add_realized(gain)?;
        next.last_at = at;
        Ok((
            next,
            PositionEffects {
                consideration: gain,
                commission: None,
            },
        ))
    }

    // Delivery is a financial lifecycle transition, not a fabricated venue fill.
    pub(super) fn prepare_delivery(
        &self,
        terms: MoneyTerms,
        origin: &str,
        at: UnixNanos,
        delta: Decimal,
        price: Decimal,
    ) -> anyhow::Result<(Self, ExactMoney)> {
        anyhow::ensure!(
            matches!(
                self.treatment,
                PositionTreatment::Spot | PositionTreatment::Futures(_)
            ),
            "unsupported delivery target"
        );
        let new_cycle = !self.has_origin();
        let (mut next, effects) =
            self.prepare_fill(terms, origin, at, delta, price, None, self.money(0))?;

        if new_cycle {
            next.opening_trade.clear();
            next.financial_origin = Some(origin.to_owned());
        }
        Ok((next, effects.consideration))
    }

    // Terminal payoff is actual signed settlement money. Premium basis and
    // uncleared VM are different accounting treatments.
    pub(super) fn prepare_terminal(
        &self,
        terms: MoneyTerms,
        at: UnixNanos,
        payoff: i128,
        fee: i128,
    ) -> anyhow::Result<(Self, ExactMoney)> {
        self.admit(terms, at)?;
        anyhow::ensure!(
            !self.quantity.is_zero() && fee >= 0,
            "invalid terminal position or fee"
        );
        let (cash, gain) = match self.treatment {
            PositionTreatment::PremiumOption => (payoff, sub(payoff, self.clean_basis)?),
            PositionTreatment::Futures(_) | PositionTreatment::MarginedOption(_) => {
                let vm = sub(payoff, self.current_clearing_basis(terms)?)?;
                (vm, vm)
            }
            _ => anyhow::bail!("terminal settlement requires a derivative"),
        };
        let mut next = self.clone();
        next.quantity = Decimal::ZERO;
        next.clean_basis = 0;
        next.clearing_basis = 0;
        next.accrued_basis = 0;
        next.last_at = at;
        next.add_realized(self.money(sub(gain, fee)?))?;
        Ok((next, self.money(sub(cash, fee)?)))
    }

    // Actual fees are retained by execution identity, not repriced as a fill.
    pub(super) fn correct_fee(&self, delta: ExactMoney, at: UnixNanos) -> anyhow::Result<Self> {
        anyhow::ensure!(
            at >= self.last_at && self.has_origin(),
            "invalid fee correction target"
        );
        let mut next = self.clone();
        let amount_nanos = neg(delta.amount_nanos)?;
        next.add_realized(ExactMoney {
            amount_nanos,
            ..delta
        })?;
        next.last_at = at;
        Ok(next)
    }

    /// Moves historical purchased ACI into a detached claim without cash or PnL.
    pub(super) fn detach_accrual(
        &self,
        quantity: Decimal,
        basis: i128,
        at: UnixNanos,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.treatment == PositionTreatment::Bond && at >= self.last_at,
            "invalid bond detachment"
        );
        anyhow::ensure!(
            quantity.is_zero()
                || (!self.quantity.is_zero()
                    && quantity.is_sign_negative() == self.quantity.is_sign_negative()
                    && quantity.abs() <= self.quantity.abs()),
            "title exceeds current bond position"
        );
        anyhow::ensure!(
            basis == 0
                || (!quantity.is_zero()
                    && self.accrued_basis != 0
                    && basis.signum() == self.accrued_basis.signum()
                    && basis.unsigned_abs() <= self.accrued_basis.unsigned_abs()),
            "title basis exceeds attached ACI"
        );
        let mut next = self.clone();
        next.accrued_basis = sub(self.accrued_basis, basis)?;
        next.last_at = at;
        Ok(next)
    }

    /// Apply a published stock split or reverse split without trading or
    /// repricing the retained aggregate cost basis. Fractional residuals
    /// requiring cash-in-lieu are deliberately not inferred.
    ///
    /// # Errors
    /// Returns an error if it encounters non-spot title, incompatible terms and off-grid
    /// quantities.
    pub fn prepare_stock_split(
        &self,
        old: MoneyTerms,
        new: MoneyTerms,
        at: UnixNanos,
        numerator: u64,
        denominator: u64,
    ) -> anyhow::Result<Self> {
        self.prepare_stock_split_with_cash(old, new, at, numerator, denominator, None)
            .map(|(position, _)| position)
    }

    // Shared exact successor-grid arithmetic for position and title replay.
    fn stock_split_parts(
        quantity: Decimal,
        numerator: u64,
        denominator: u64,
        increment: Decimal,
    ) -> anyhow::Result<(Decimal, u128, u128)> {
        let (units, remainder, total) =
            split_unit_parts(quantity, numerator, denominator, increment)?;
        let mantissa = i128::try_from(units)?
            .checked_mul(increment.mantissa())
            .context("stock split quantity overflow")?;
        Ok((
            Decimal::try_from_i128_with_scale(mantissa, increment.scale())?,
            remainder,
            total,
        ))
    }

    /// Reconstruct successor title on its published grid using the exact same
    /// arithmetic as the position transformation. Returns whether a residual
    /// needs explicit compensation.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid ratios, quantities, increments or arithmetic
    /// overflow.
    pub fn stock_split_title(
        quantity: Decimal,
        numerator: u64,
        denominator: u64,
        increment: Decimal,
    ) -> anyhow::Result<(Decimal, bool)> {
        let (title, remainder, _) =
            Self::stock_split_parts(quantity, numerator, denominator, increment)?;
        Ok((title, remainder != 0))
    }

    /// Transform a long spot position, disposing of a fractional unit only
    /// when the caller provides its actual cash compensation. Retained basis
    /// is allocated in nanounits, ties-to-even, with the final residual conserved.
    ///
    /// # Errors
    /// Returns an error if it encounters missing or extraneous compensation, currency mismatches
    /// and quantities that cannot be represented on the successor grid.
    pub fn prepare_stock_split_with_cash(
        &self,
        old: MoneyTerms,
        new: MoneyTerms,
        at: UnixNanos,
        numerator: u64,
        denominator: u64,
        paid: Option<ExactMoney>,
    ) -> anyhow::Result<(Self, Option<ExactMoney>)> {
        anyhow::ensure!(
            self.treatment == PositionTreatment::Spot
                && self.quantity > Decimal::ZERO
                && numerator > 0
                && denominator > 0
                && numerator != denominator,
            "stock split requires positive long spot title and nonunit ratio"
        );
        self.admit(old, at)?;
        new.validate()?;
        anyhow::ensure!(
            new.currency == self.currency
                && matches!(old.quotation, QuoteConvention::CurrencyPerUnit)
                && matches!(new.quotation, QuoteConvention::CurrencyPerUnit),
            "unsupported stock split terms"
        );
        let (quantity, remainder, total) = Self::stock_split_parts(
            self.quantity,
            numerator,
            denominator,
            new.quantity_increment,
        )?;
        anyhow::ensure!(
            paid.is_some() == (remainder != 0),
            "stock split requires explicit compensation exactly for fractional title"
        );
        let mut next = self.clone();

        if let Some(paid) = paid {
            anyhow::ensure!(
                paid.currency == self.currency && paid.amount_nanos >= 0,
                "invalid fractional stock compensation"
            );
            let released = allocate_ratio(self.clean_basis, remainder, total)?;
            next.clean_basis = sub(self.clean_basis, released)?;
            next.add_realized(self.money(sub(paid.amount_nanos, released)?))?;
        }
        next.quantity = quantity;
        next.last_at = at;
        Ok((next, paid))
    }

    /// Exchange all retained long spot title for a new security in the same
    /// settlement currency. Historical trade identities and realized results
    /// remain on the retired cycle; only the outstanding basis is transferred.
    ///
    /// # Errors
    /// Returns an error if it encounters incompatible title, unsupported fractional delivery or
    /// invalid terms.
    #[expect(
        clippy::too_many_arguments,
        reason = "the exchange requires both dated terms and explicit allocation inputs"
    )]
    pub fn prepare_security_exchange(
        &self,
        old: MoneyTerms,
        new: MoneyTerms,
        target: InstrumentId,
        origin: &str,
        at: UnixNanos,
        numerator: u64,
        denominator: u64,
    ) -> anyhow::Result<(Self, Self)> {
        self.prepare_security_exchange_with_cash(
            old,
            new,
            target,
            origin,
            at,
            numerator,
            denominator,
            None,
        )
    }

    /// Exchange title with an optional actual cash component and explicitly
    /// allocated acquisition basis. No tax treatment or valuation ratio is inferred.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent cash, basis, currency, title or successor
    /// terms.
    #[expect(
        clippy::too_many_arguments,
        reason = "the exchange requires terms, allocation inputs, and a distinct cash leg"
    )]
    pub fn prepare_security_exchange_with_cash(
        &self,
        old: MoneyTerms,
        new: MoneyTerms,
        target: InstrumentId,
        origin: &str,
        at: UnixNanos,
        numerator: u64,
        denominator: u64,
        compensation: Option<(ExactMoney, ExactMoney)>,
    ) -> anyhow::Result<(Self, Self)> {
        self.admit(old, at)?;
        new.validate()?;
        anyhow::ensure!(
            self.treatment == PositionTreatment::Spot
                && self.quantity > Decimal::ZERO
                && target != self.instrument
                && !origin.is_empty()
                && new.currency == self.currency
                && matches!(old.quotation, QuoteConvention::CurrencyPerUnit)
                && matches!(new.quotation, QuoteConvention::CurrencyPerUnit)
                && self.accrued_basis == 0
                && self.clearing_basis == 0,
            "unsupported security exchange title or terms"
        );
        let (quantity, residual) = Self::stock_split_title(
            self.quantity,
            numerator,
            denominator,
            new.quantity_increment,
        )?;
        anyhow::ensure!(
            !residual && quantity > Decimal::ZERO,
            "security exchange requires exact successor title"
        );
        let mut retired = self.clone();
        retired.quantity = Decimal::ZERO;
        retired.clean_basis = 0;
        retired.last_at = at;
        let mut retained_basis = self.clean_basis;

        if let Some((paid, allocated_basis)) = compensation {
            anyhow::ensure!(
                paid.currency == self.currency
                    && allocated_basis.currency == self.currency
                    && paid.amount_nanos > 0
                    && allocated_basis.amount_nanos >= 0
                    && allocated_basis.amount_nanos <= self.clean_basis,
                "invalid security exchange cash or allocated basis"
            );
            retained_basis = sub(self.clean_basis, allocated_basis.amount_nanos)?;
            retired
                .add_realized(self.money(sub(paid.amount_nanos, allocated_basis.amount_nanos)?))?;
        }
        let mut received = Self::empty(target, PositionTreatment::Spot, self.currency);
        received.quantity = quantity;
        received.clean_basis = retained_basis;
        received.original_basis = retained_basis;
        received.opened_at = self.opened_at;
        received.last_at = at;
        received.financial_origin = Some(origin.to_owned());
        Ok((retired, received))
    }

    /// Settle an explicitly accepted bond buyback without a simulated book
    /// execution or a change to the nominal of outstanding securities.
    /// The actual dirty cash payment releases the proportional clean and ACI
    /// basis; any separately detached coupon remains a distinct claim.
    ///
    /// # Errors
    /// Returns an error if it encounters unowned title, off-grid quantities or invalid cash
    /// evidence.
    pub fn prepare_bond_buyback(
        &self,
        terms: MoneyTerms,
        at: UnixNanos,
        quantity: Decimal,
        paid: ExactMoney,
        commission: ExactMoney,
    ) -> anyhow::Result<(Self, PositionEffects)> {
        self.admit(terms, at)?;
        anyhow::ensure!(
            self.treatment == PositionTreatment::Bond
                && self.quantity > Decimal::ZERO
                && quantity > Decimal::ZERO
                && quantity <= self.quantity
                && paid.currency == self.currency
                && commission.currency == self.currency
                && paid.amount_nanos > 0
                && commission.amount_nanos >= 0
                && commission.amount_nanos <= paid.amount_nanos,
            "invalid bond buyback title or cash"
        );
        scaled(&[quantity], &[terms.quantity_increment], 0)?;
        let clean = allocate(self.clean_basis, quantity, self.quantity)?;
        let accrued = allocate(self.accrued_basis, quantity, self.quantity)?;
        let mut next = self.clone();
        next.quantity = quantity_add(self.quantity, -quantity)?;
        next.clean_basis = sub(self.clean_basis, clean)?;
        next.accrued_basis = sub(self.accrued_basis, accrued)?;
        let fee = self.money(neg(commission.amount_nanos)?);
        next.add_realized(self.money(sub(sub(paid.amount_nanos, clean)?, accrued)?))?;
        next.add_realized(fee)?;
        next.last_at = at;
        Ok((
            next,
            PositionEffects {
                consideration: paid,
                commission: Some(fee),
            },
        ))
    }

    /// Prepares sourced partial principal repayment or redemption.
    /// The payment is actual signed cash, not an inferred amount from nominal.
    ///
    /// # Errors
    /// Returns an error if it encounters incompatible terms, invalid reductions, sign mismatches,
    /// and redemption with still-attached accrued interest.
    pub fn prepare_principal(
        &self,
        old: MoneyTerms,
        new: MoneyTerms,
        at: UnixNanos,
        paid: ExactMoney,
    ) -> anyhow::Result<(Self, PositionEffects)> {
        anyhow::ensure!(
            self.treatment == PositionTreatment::Bond && !self.quantity.is_zero(),
            "principal requires open bond position"
        );
        self.admit(old, at)?;
        new.validate()?;
        anyhow::ensure!(
            new.currency == self.currency
                && old.lot_size == new.lot_size
                && old.quantity_increment == new.quantity_increment,
            "unsupported principal terms change"
        );
        let QuoteConvention::CleanPercent {
            nominal: before,
            nominal_currency: old_currency,
            ..
        } = old.quotation
        else {
            anyhow::bail!("old terms require nominal")
        };
        let QuoteConvention::CleanPercent {
            nominal: after,
            nominal_currency: new_currency,
            ..
        } = new.quotation
        else {
            anyhow::bail!("new terms require nominal")
        };
        anyhow::ensure!(
            old_currency == new_currency && after < before,
            "invalid nominal reduction"
        );
        anyhow::ensure!(
            paid.currency == self.currency
                && (paid.amount_nanos == 0
                    || (paid.amount_nanos < 0) == self.quantity.is_sign_negative()),
            "principal payment currency/direction mismatch"
        );

        if after.is_zero() {
            anyhow::ensure!(
                self.accrued_basis == 0,
                "detach outstanding ACI before redemption"
            );
        }
        let reduction = quantity_add(before, -after)?;
        let released = allocate(self.clean_basis, reduction, before)?;
        let mut next = self.clone();
        next.clean_basis = sub(self.clean_basis, released)?;
        next.add_realized(self.money(sub(paid.amount_nanos, released)?))?;
        if after.is_zero() {
            next.quantity = Decimal::ZERO;
        }
        next.last_at = at;
        Ok((
            next,
            PositionEffects {
                consideration: paid,
                commission: None,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::financial::MarginRates;

    fn d(s: &str) -> Decimal {
        s.parse().unwrap()
    }
    fn rub() -> Currency {
        "RUB".parse().unwrap()
    }
    fn usd() -> Currency {
        "USD".parse().unwrap()
    }
    fn cash(currency: Currency, amount_nanos: i128) -> ExactMoney {
        ExactMoney {
            currency,
            amount_nanos,
        }
    }
    fn at(n: u64) -> UnixNanos {
        n.into()
    }
    fn instrument() -> InstrumentId {
        "TEST.MOEX".parse().unwrap()
    }
    fn terms(quotation: QuoteConvention) -> MoneyTerms {
        MoneyTerms {
            currency: rub(),
            lot_size: Decimal::ONE,
            quantity_increment: Decimal::ONE,
            price_increment: d("0.01"),
            quotation,
            margin: MarginRates::default(),
        }
    }

    #[rstest::rstest]
    fn settled_bond_closes_release_the_exact_residual_and_keep_fees_separate() {
        let amounts = |clean, accrued| BondConsideration {
            clean: cash(rub(), clean),
            accrued: cash(rub(), accrued),
        };
        let empty = FinancialPosition::empty(instrument(), PositionTreatment::Bond, rub());
        let (open, effects) = empty
            .prepare_settled_bond_fill("buy", at(1), d("3"), amounts(3001, 31), cash(rub(), 7))
            .unwrap();
        assert_eq!(effects.consideration, cash(rub(), -3032));
        assert_eq!(effects.commission, Some(cash(rub(), -7)));
        let (partial, _) = open
            .prepare_settled_bond_fill(
                "partial",
                at(2),
                d("-1"),
                amounts(-1020, -12),
                cash(rub(), 2),
            )
            .unwrap();
        assert_eq!(partial.quantity(), d("2"));
        assert_eq!(
            partial.clean_basis() + partial.accrued_basis() - partial.realized(rub()),
            2009
        );
        let (flat, _) = partial
            .prepare_settled_bond_fill("close", at(3), d("-2"), amounts(-2040, -26), cash(rub(), 3))
            .unwrap();
        assert!(flat.quantity().is_zero());
        assert_eq!(flat.realized(rub()), 54);
        assert_eq!((flat.clean_basis(), flat.accrued_basis()), (0, 0));
        let check = |position: &FinancialPosition, ts, quantity, amounts| {
            position.prepare_settled_bond_fill("bad", at(ts), quantity, amounts, cash(rub(), 0))
        };
        assert!(check(&flat, 4, d("1"), amounts(1, 0)).is_err());
        assert!(check(&open, 0, d("-1"), amounts(-1, 0)).is_err());
        assert!(check(&open, 2, d("-4"), amounts(-4, 0)).is_err());
        assert!(check(&open, 2, d("-1"), amounts(1, 0)).is_err());
        assert!(check(&open, 2, d("-1"), amounts(-1, 1)).is_err());
        assert!(check(&open, 2, d("1"), amounts(i128::MAX, 1)).is_err());
        let mut foreign = amounts(1, 0);
        foreign.accrued.currency = usd();
        assert!(check(&open, 2, d("1"), foreign).is_err());
        let spot = FinancialPosition::empty(instrument(), PositionTreatment::Spot, rub());
        assert!(check(&spot, 2, d("1"), amounts(1, 0)).is_err());
    }

    #[rstest::rstest]
    fn bond_clean_and_accrued_basis_remain_separate() {
        let t = terms(QuoteConvention::CleanPercent {
            nominal: d("1000"),
            nominal_currency: rub(),
            nominal_fx: None,
        });
        let empty = FinancialPosition::empty(instrument(), PositionTreatment::Bond, rub());
        let (opened, effect) = empty
            .prepare_fill(
                t,
                "open",
                at(1),
                d("2"),
                d("99"),
                Some(d("12.34")),
                cash(usd(), 7),
            )
            .unwrap();
        assert_eq!(effect.consideration.amount_nanos, -2_004_680_000_000);
        assert_eq!(opened.original_basis(), 2_004_680_000_000);
        assert_eq!(opened.clean_basis(), 1_980_000_000_000);
        assert_eq!(opened.accrued_basis(), 24_680_000_000);
        assert_eq!(opened.realized(usd()), -7);
        let (partial, _) = opened
            .prepare_fill(
                t,
                "partial",
                at(2),
                d("-1"),
                d("100"),
                Some(d("12.34")),
                cash(rub(), 0),
            )
            .unwrap();
        assert_eq!(partial.clean_basis(), 990_000_000_000);
        assert_eq!(partial.accrued_basis(), 12_340_000_000);
        assert_eq!(partial.realized(rub()), 10_000_000_000);
        let (flat, _) = partial
            .prepare_fill(
                t,
                "close",
                at(3),
                d("-1"),
                d("101"),
                Some(d("12.34")),
                cash(rub(), 0),
            )
            .unwrap();
        assert_eq!(flat.quantity(), Decimal::ZERO);
        assert_eq!(flat.realized(rub()), 30_000_000_000);
        assert_eq!(flat.opening_trade(), "open");
        assert_eq!(flat.original_basis(), opened.original_basis());
        assert!(
            flat.prepare_fill(
                t,
                "reopen",
                at(4),
                d("1"),
                d("99"),
                Some(d("12.34")),
                cash(rub(), 0)
            )
            .is_err()
        );
        assert!(
            opened
                .prepare_fill(
                    t,
                    "flip",
                    at(2),
                    d("-3"),
                    d("99"),
                    Some(d("12.34")),
                    cash(rub(), 0)
                )
                .is_err()
        );
    }

    #[rstest::rstest]
    fn futures_clearing_does_not_rewrite_acquisition_or_post_notional() {
        let old = terms(QuoteConvention::Points {
            tick_value: d("0.1"),
        });
        let new = terms(QuoteConvention::Points {
            tick_value: d("0.2"),
        });

        for (formula, expected) in [
            (
                VariationFormula::PriceDifferenceCurrentPointValue,
                200_000_000_000,
            ),
            (
                VariationFormula::DifferenceOfMonetaryValues,
                1_200_000_000_000,
            ),
        ] {
            let empty =
                FinancialPosition::empty(instrument(), PositionTreatment::Futures(formula), rub());
            let (open, effect) = empty
                .prepare_fill(old, "open", at(1), d("1"), d("100"), None, cash(rub(), 0))
                .unwrap();
            assert_eq!(effect.consideration.amount_nanos, 0);
            assert_eq!(open.original_basis(), 1_000_000_000_000);
            let (clear, effect) = open.prepare_clearing(new, at(2), d("110")).unwrap();
            assert_eq!(effect.consideration.amount_nanos, expected);
            assert_eq!(clear.clean_basis(), open.clean_basis());
            assert_eq!(clear.clearing_basis(), 2_200_000_000_000);
            assert_eq!(
                clear
                    .unrealized(new, at(2), d("110"), None)
                    .unwrap()
                    .amount_nanos,
                0
            );
            let (closed, effect) = clear
                .prepare_fill(new, "close", at(3), d("-1"), d("120"), None, cash(rub(), 0))
                .unwrap();
            assert_eq!(effect.consideration.amount_nanos, 200_000_000_000);
            assert_eq!(closed.realized(rub()), expected + 200_000_000_000);
        }
    }

    #[rstest::rstest]
    fn staged_principal_redemption_conserves_basis_for_long_and_short_positions() {
        let bond = |nominal| {
            terms(QuoteConvention::CleanPercent {
                nominal: d(nominal),
                nominal_currency: rub(),
                nominal_fx: None,
            })
        };
        let initial = bond("1000");

        for sign in [1_i128, -1_i128] {
            let empty = FinancialPosition::empty(instrument(), PositionTreatment::Bond, rub());
            let quantity = if sign > 0 { d("2") } else { d("-2") };
            let (mut position, opening) = empty
                .prepare_fill(
                    initial,
                    "open",
                    at(1),
                    quantity,
                    d("90"),
                    Some(Decimal::ZERO),
                    cash(rub(), 0),
                )
                .unwrap();
            let original = position.original_basis();
            let mut net_cash = opening.consideration.amount_nanos;
            let mut prior = initial;

            for (clock, nominal, paid) in [
                (2_u64, "667", 666_000_000_000_i128),
                (3, "113", 1_108_000_000_000),
                (4, "0", 200_000_000_000),
            ] {
                let next_terms = bond(nominal);
                let (next, effect) = position
                    .prepare_principal(prior, next_terms, at(clock), cash(rub(), sign * paid))
                    .unwrap();
                net_cash += effect.consideration.amount_nanos;
                assert_eq!(next.realized(rub()) - next.clean_basis(), net_cash);
                assert_eq!(next.original_basis(), original);
                assert_eq!(next.accrued_basis(), 0);
                assert_eq!(
                    next.quantity(),
                    if nominal == "0" {
                        Decimal::ZERO
                    } else {
                        quantity
                    }
                );
                position = next;
                prior = next_terms;
            }
            assert_eq!(position.clean_basis(), 0);
            assert_eq!(position.realized(rub()), sign * 174_000_000_000);
            assert!(
                position
                    .prepare_principal(bond("113"), prior, at(5), cash(rub(), 0))
                    .is_err()
            );
        }
    }

    #[rstest::rstest]
    fn principal_returns_basis_proportionally_without_repricing_original() {
        let old = terms(QuoteConvention::CleanPercent {
            nominal: d("1000"),
            nominal_currency: rub(),
            nominal_fx: None,
        });
        let new = terms(QuoteConvention::CleanPercent {
            nominal: d("600"),
            nominal_currency: rub(),
            nominal_fx: None,
        });
        let empty = FinancialPosition::empty(instrument(), PositionTreatment::Bond, rub());
        let (opened, _) = empty
            .prepare_fill(
                old,
                "open",
                at(1),
                d("2"),
                d("90"),
                Some(Decimal::ZERO),
                cash(rub(), 0),
            )
            .unwrap();
        let (amortized, _) = opened
            .prepare_principal(old, new, at(2), cash(rub(), 800_000_000_000))
            .unwrap();
        assert_eq!(amortized.clean_basis(), 1_080_000_000_000);
        assert_eq!(amortized.realized(rub()), 80_000_000_000);
        assert_eq!(amortized.original_basis(), opened.original_basis());
        assert_eq!(amortized.quantity(), d("2"));
    }
}

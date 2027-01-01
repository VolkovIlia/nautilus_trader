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

use std::{collections::HashMap, ops::Range};

use anyhow::Context;
use jiff::civil::Date;
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;

use super::{
    accrual::{DayCount, count_days},
    arithmetic::{allocate, rescale, scaled},
};
use crate::{identifiers::InstrumentId, types::Currency};

/// Exact settlement money in integer nanounits, independent of currency display precision.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ExactMoney {
    pub currency: Currency,
    pub amount_nanos: i128,
}

impl ExactMoney {
    /// Value at an explicit positive quote-currency-per-unit FX rate.
    /// Rejects overflow or a result requiring rounding to nanounits.
    ///
    /// # Errors
    /// Returns an error if the operation encounters an invalid rate or an amount that cannot be
    /// represented in the quote currency.
    pub fn convert_at_rate(self, quote: Currency, rate: Decimal) -> anyhow::Result<Self> {
        anyhow::ensure!(
            quote != self.currency && rate > Decimal::ZERO,
            "invalid explicit FX conversion"
        );
        // The amount is already in nanounits: keep its full i128 range.
        Ok(Self {
            currency: quote,
            amount_nanos: rescale(self.amount_nanos, &[rate], &[])?,
        })
    }

    /// Allocates an existing basis using ties-to-even; the last close consumes the residual.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid fractions and arithmetic outside the supported
    /// integer range.
    pub fn allocate(self, part: Decimal, whole: Decimal) -> anyhow::Result<Self> {
        Ok(Self {
            currency: self.currency,
            amount_nanos: allocate(self.amount_nanos, part, whole)?,
        })
    }

    /// Adds money without rounding or implicit currency conversion.
    ///
    /// # Errors
    /// Returns an error if it encounters mismatched currencies and overflow.
    pub fn checked_add(self, rhs: Self) -> anyhow::Result<Self> {
        anyhow::ensure!(self.currency == rhs.currency, "currency mismatch");
        Ok(Self {
            currency: self.currency,
            amount_nanos: self
                .amount_nanos
                .checked_add(rhs.amount_nanos)
                .context("money overflow")?,
        })
    }

    /// Subtracts money without rounding or implicit currency conversion.
    ///
    /// # Errors
    /// Returns an error if it encounters mismatched currencies and overflow.
    pub fn checked_sub(self, rhs: Self) -> anyhow::Result<Self> {
        anyhow::ensure!(self.currency == rhs.currency, "currency mismatch");
        Ok(Self {
            currency: self.currency,
            amount_nanos: self
                .amount_nanos
                .checked_sub(rhs.amount_nanos)
                .context("money overflow")?,
        })
    }
}

/// Quantity is either in the instrument's canonical units or explicitly in lots.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum QuantityUnit {
    Native,
    Lots,
}

/// Explicit quote convention. A missing conversion factor is not replaced by one.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum QuoteConvention {
    /// Currency per security unit (shares/funds).
    CurrencyPerUnit,
    /// Currency per quoted base-currency nominal (FX).
    CurrencyPerQuoteNominal { quote_nominal: Decimal },
    /// Bond clean price in percent of outstanding nominal.
    CleanPercent {
        nominal: Decimal,
        nominal_currency: Currency,
        nominal_fx: Option<Decimal>,
    },
    /// Derivative price points, monetary value per price increment.
    Points { tick_value: Decimal },
}

/// Explicit direction for collateral calculations.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Side {
    Buy,
    Sell,
}

/// Initial or maintenance margin, which need not be identical.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum MarginKind {
    Initial,
    Maintenance,
}

/// Monetary margin per native unit. None means unavailable, not zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct MarginRates {
    pub initial_buy: Option<Decimal>,
    pub initial_sell: Option<Decimal>,
    pub maintenance_buy: Option<Decimal>,
    pub maintenance_sell: Option<Decimal>,
}

/// Independent clean and accrued-interest components of bond consideration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BondConsideration {
    pub clean: ExactMoney,
    pub accrued: ExactMoney,
}

impl BondConsideration {
    /// Returns dirty consideration without losing its component identities.
    ///
    /// # Errors
    /// Returns an error if it encounters currency mismatch or overflow.
    pub fn dirty(self) -> anyhow::Result<ExactMoney> {
        self.clean.checked_add(self.accrued)
    }
}

/// Dated economic parameters; no inferred leverage, lot size, FX or monetary margin.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct MoneyTerms {
    pub currency: Currency,
    pub lot_size: Decimal,
    pub quantity_increment: Decimal,
    pub price_increment: Decimal,
    pub quotation: QuoteConvention,
    pub margin: MarginRates,
}

impl MoneyTerms {
    /// Checks intrinsic terms, including lot alignment and explicit currency conversion.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid or unrepresentable economic parameters.
    pub fn validate(self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.lot_size > Decimal::ZERO
                && self.quantity_increment > Decimal::ZERO
                && self.price_increment > Decimal::ZERO,
            "increments and lot size must be positive"
        );
        scaled(&[self.lot_size], &[self.quantity_increment], 0)?;

        match self.quotation {
            QuoteConvention::CurrencyPerUnit => {}
            QuoteConvention::CurrencyPerQuoteNominal { quote_nominal } => {
                anyhow::ensure!(
                    quote_nominal > Decimal::ZERO,
                    "quote nominal must be positive"
                );
            }
            QuoteConvention::CleanPercent {
                nominal,
                nominal_currency,
                nominal_fx,
            } => {
                anyhow::ensure!(nominal >= Decimal::ZERO, "nominal cannot be negative");
                if nominal_currency == self.currency {
                    anyhow::ensure!(
                        nominal_fx.is_none_or(|fx| fx == Decimal::ONE),
                        "same-currency nominal cannot use non-unit FX"
                    );
                } else {
                    anyhow::ensure!(
                        nominal_fx.is_some_and(|fx| fx > Decimal::ZERO),
                        "foreign nominal requires positive FX"
                    );
                }
            }
            QuoteConvention::Points { tick_value } => {
                anyhow::ensure!(tick_value > Decimal::ZERO, "tick value must be positive");
            }
        }

        for margin in [
            self.margin.initial_buy,
            self.margin.initial_sell,
            self.margin.maintenance_buy,
            self.margin.maintenance_sell,
        ]
        .into_iter()
        .flatten()
        {
            anyhow::ensure!(margin >= Decimal::ZERO, "margin cannot be negative");
        }
        Ok(())
    }

    /// Compute the settlement value of one price increment for one premium
    /// option contract. The multiplier is the number of underlying units.
    ///
    /// # Errors
    /// Returns an error if either factor is nonpositive or the product cannot
    /// be represented exactly in settlement nanounits.
    pub fn premium_option_tick(self, multiplier: Decimal) -> anyhow::Result<Decimal> {
        anyhow::ensure!(
            multiplier > Decimal::ZERO && self.price_increment > Decimal::ZERO,
            "invalid premium option multiplier or price increment"
        );
        let nanos = scaled(&[self.price_increment, multiplier], &[], 9)?;
        Ok(Decimal::try_from_i128_with_scale(nanos, 9)?.normalize())
    }

    fn quantity_factors(
        self,
        quantity: Decimal,
        unit: QuantityUnit,
    ) -> anyhow::Result<[Decimal; 2]> {
        let factor = match unit {
            QuantityUnit::Native => Decimal::ONE,
            QuantityUnit::Lots => self.lot_size,
        };
        scaled(&[quantity, factor], &[self.quantity_increment], 0)?;
        Ok([quantity, factor])
    }

    fn amount(self, numerator: &[Decimal], denominator: &[Decimal]) -> anyhow::Result<ExactMoney> {
        Ok(ExactMoney {
            currency: self.currency,
            amount_nanos: scaled(numerator, denominator, 9)?,
        })
    }

    /// Converts quoted price and signed quantity to consideration; excludes fees and ACI.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid terms, off-grid quantities/prices, and inexact
    /// monetary results.
    pub fn consideration(
        self,
        price: Decimal,
        quantity: Decimal,
        unit: QuantityUnit,
    ) -> anyhow::Result<ExactMoney> {
        self.validate()?;
        let [quantity, factor] = self.quantity_factors(quantity, unit)?;
        scaled(&[price], &[self.price_increment], 0)?;
        match self.quotation {
            QuoteConvention::CurrencyPerUnit => self.amount(&[price, quantity, factor], &[]),
            QuoteConvention::CurrencyPerQuoteNominal { quote_nominal } => {
                self.amount(&[price, quantity, factor], &[quote_nominal])
            }
            QuoteConvention::CleanPercent {
                nominal,
                nominal_currency,
                nominal_fx,
            } => {
                let fx = if nominal_currency == self.currency {
                    Decimal::ONE
                } else {
                    nominal_fx.context("missing nominal FX")?
                };
                self.amount(
                    &[price, quantity, factor, nominal, fx],
                    &[Decimal::from(100)],
                )
            }
            QuoteConvention::Points { tick_value } => self.amount(
                &[price, quantity, factor, tick_value],
                &[self.price_increment],
            ),
        }
    }

    /// Calculates clean and accrued components from explicit per-bond settlement-currency ACI.
    ///
    /// # Errors
    /// Returns an error if it encounters non-bonds, redeemed nominal, invalid accrued value and
    /// inexact amounts.
    pub fn bond_consideration(
        self,
        price: Decimal,
        quantity: Decimal,
        unit: QuantityUnit,
        accrued_per_bond: Decimal,
    ) -> anyhow::Result<BondConsideration> {
        anyhow::ensure!(
            matches!(self.quotation, QuoteConvention::CleanPercent { nominal, .. }
            if nominal > Decimal::ZERO),
            "positive outstanding bond nominal required"
        );
        let clean = self.consideration(price, quantity, unit)?;
        let [quantity, factor] = self.quantity_factors(quantity, unit)?;
        let accrued = self.amount(&[accrued_per_bond, quantity, factor], &[])?;
        Ok(BondConsideration { clean, accrued })
    }

    /// Calculates simple fixed-coupon ACI in settlement currency for the supplied quantity.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid dates, foreign nominal without FX, non-bonds and
    /// inexact money.
    #[expect(clippy::too_many_arguments)]
    pub fn fixed_accrual(
        self,
        quantity: Decimal,
        unit: QuantityUnit,
        annual_rate: Decimal,
        convention: DayCount,
        start: Date,
        on: Date,
        end: Date,
    ) -> anyhow::Result<ExactMoney> {
        self.validate()?;
        let QuoteConvention::CleanPercent {
            nominal,
            nominal_currency,
            nominal_fx,
        } = self.quotation
        else {
            anyhow::bail!("fixed accrual requires bond nominal")
        };
        anyhow::ensure!(
            nominal > Decimal::ZERO,
            "positive outstanding bond nominal required"
        );
        let fx = if nominal_currency == self.currency {
            Decimal::ONE
        } else {
            nominal_fx.context("missing nominal FX")?
        };
        let [quantity, factor] = self.quantity_factors(quantity, unit)?;
        let (days, denominator) = count_days(convention, start, on, end)?;
        self.amount(
            &[
                nominal,
                fx,
                annual_rate,
                Decimal::from(days),
                quantity,
                factor,
            ],
            &[Decimal::from(denominator)],
        )
    }

    /// Calculates explicit directional monetary collateral; not price times leverage.
    ///
    /// # Errors
    /// Returns an error if it encounters absent rates, negative quantities, invalid terms and
    /// inexact amounts.
    pub fn margin(
        self,
        side: Side,
        kind: MarginKind,
        quantity: Decimal,
        unit: QuantityUnit,
    ) -> anyhow::Result<ExactMoney> {
        self.validate()?;
        anyhow::ensure!(quantity >= Decimal::ZERO, "negative margin quantity");
        let rate = match (side, kind) {
            (Side::Buy, MarginKind::Initial) => self.margin.initial_buy,
            (Side::Sell, MarginKind::Initial) => self.margin.initial_sell,
            (Side::Buy, MarginKind::Maintenance) => self.margin.maintenance_buy,
            (Side::Sell, MarginKind::Maintenance) => self.margin.maintenance_sell,
        }
        .context("required margin rate unavailable")?;
        let [quantity, factor] = self.quantity_factors(quantity, unit)?;
        self.amount(&[rate, quantity, factor], &[])
    }
}

/// Exchange-specific variation margin convention; must be sourced, not inferred.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum VariationFormula {
    PriceDifferenceCurrentPointValue,
    DifferenceOfMonetaryValues,
}

/// Computes a clearing delta for signed native contracts. Does not mutate cash or positions.
///
/// # Errors
/// Returns an error if it encounters incompatible currencies, non-point quotes, invalid terms or
/// inexact money.
pub fn variation_margin(
    prior: MoneyTerms,
    current: MoneyTerms,
    prior_price: Decimal,
    clearing_price: Decimal,
    contracts: Decimal,
    formula: VariationFormula,
) -> anyhow::Result<ExactMoney> {
    prior.validate()?;
    current.validate()?;
    anyhow::ensure!(
        prior.currency == current.currency,
        "clearing currency changed"
    );
    anyhow::ensure!(
        matches!(prior.quotation, QuoteConvention::Points { .. })
            && matches!(current.quotation, QuoteConvention::Points { .. }),
        "clearing requires point quotes"
    );
    let value = current.consideration(clearing_price, contracts, QuantityUnit::Native)?;
    let old_value = prior.consideration(prior_price, contracts, QuantityUnit::Native)?;
    let basis = match formula {
        VariationFormula::PriceDifferenceCurrentPointValue => {
            let QuoteConvention::Points { tick_value } = current.quotation else {
                anyhow::bail!("current clearing terms require points");
            };
            // A historical price need not lie on the newly published tick grid.
            current.amount(
                &[prior_price, contracts, tick_value],
                &[current.price_increment],
            )?
        }
        VariationFormula::DifferenceOfMonetaryValues => old_value,
    };
    value.checked_sub(basis)
}

/// Immutable sourced economic version with half-open effective interval and publication clock.
/// The caller authenticates source bytes and supplies their verified digest.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DatedTerms {
    pub id: String,
    pub instrument: InstrumentId,
    pub effective_from: UnixNanos,
    pub effective_to: Option<UnixNanos>,
    pub available_at: UnixNanos,
    pub source_sha256: String,
    pub supersedes: Option<String>,
    pub money: MoneyTerms,
}

impl DatedTerms {
    /// Check contractual principal continuity separately from the sourced cash payment.
    /// Foreign principal requires adjacent bounded fixings and an explicit successor.
    #[must_use]
    pub fn is_bond_principal_reduction_from(&self, prior: &Self, at: UnixNanos) -> bool {
        let (
            QuoteConvention::CleanPercent {
                nominal: before,
                nominal_currency: old,
                ..
            },
            QuoteConvention::CleanPercent {
                nominal: after,
                nominal_currency: new,
                ..
            },
        ) = (prior.money.quotation, self.money.quotation)
        else {
            return false;
        };
        prior.instrument == self.instrument
            && prior.money.currency == self.money.currency
            && old == new
            && before > after
            && (new == self.money.currency
                || (at == self.effective_from
                    && prior.effective_to == Some(self.effective_from)
                    && self.effective_to.is_some()
                    && self.supersedes.as_ref() == Some(&prior.id)))
    }
}

#[derive(Debug)]
struct Publication {
    index: usize,
    // Preorder interval containing this revision and all its descendants.
    subtree: Range<usize>,
    // Latest end through this entry in effective-time order. None is unbounded.
    prefix_end: Option<UnixNanos>,
}

// Each revision has at most one parent. Walk from the roots once instead
// of retracing the full ancestry of each successive broker observation.
fn revision_ranges(
    versions: &[DatedTerms],
    by_id: &HashMap<String, usize>,
) -> anyhow::Result<Vec<Range<usize>>> {
    let mut children = vec![Vec::new(); versions.len()];
    let mut stack = Vec::new();

    for (index, version) in versions.iter().enumerate() {
        if let Some(previous) = &version.supersedes {
            let &parent = by_id.get(previous).context("missing superseded terms")?;
            let prior = &versions[parent];
            anyhow::ensure!(
                prior.instrument == version.instrument
                    && prior.money.currency == version.money.currency
                    && prior.available_at <= version.available_at,
                "invalid terms revision"
            );
            children[parent].push(index);
        } else {
            stack.push((index, false));
        }
    }

    // Use an explicit stack even for long chains of overlapping fixings.
    let mut ranges = vec![0..0; versions.len()];
    let mut visited = 0;

    while let Some((index, exiting)) = stack.pop() {
        if exiting {
            ranges[index].end = visited;
        } else {
            ranges[index].start = visited;
            visited += 1;
            stack.push((index, true));
            stack.extend(children[index].iter().map(|&child| (child, false)));
        }
    }
    anyhow::ensure!(visited == versions.len(), "cyclic terms revision");
    Ok(ranges)
}

/// Resolves terms only from publications visible at the supplied information clock.
#[derive(Debug)]
pub struct TermsBook {
    versions: Vec<DatedTerms>,
    by_id: HashMap<String, usize>,
    by_instrument: HashMap<InstrumentId, Vec<Publication>>,
}

impl TermsBook {
    /// Builds a checked immutable evidence index; duplicate IDs and revision cycles fail.
    ///
    /// # Errors
    /// Returns an error if it encounters malformed terms, digests, intervals and invalid revision
    /// links.
    pub fn new(versions: Vec<DatedTerms>) -> anyhow::Result<Self> {
        let mut by_id = HashMap::with_capacity(versions.len());

        for (index, version) in versions.iter().enumerate() {
            version.money.validate()?;
            anyhow::ensure!(!version.id.is_empty(), "empty terms ID");
            anyhow::ensure!(
                version.source_sha256.len() == 64
                    && version
                        .source_sha256
                        .bytes()
                        .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
                "source digest must be lowercase SHA-256"
            );
            anyhow::ensure!(
                version
                    .effective_to
                    .is_none_or(|end| end > version.effective_from),
                "invalid effective interval"
            );
            anyhow::ensure!(
                by_id.insert(version.id.clone(), index).is_none(),
                "duplicate terms ID"
            );
        }

        let ranges = revision_ranges(&versions, &by_id)?;
        let mut by_instrument = HashMap::<InstrumentId, Vec<Publication>>::new();

        for (index, subtree) in ranges.into_iter().enumerate() {
            let version = &versions[index];
            by_instrument
                .entry(version.instrument)
                .or_default()
                .push(Publication {
                    index,
                    subtree,
                    prefix_end: version.effective_to,
                });
        }

        for entries in by_instrument.values_mut() {
            entries.sort_unstable_by_key(|entry| versions[entry.index].effective_from);
            let mut end = Some(UnixNanos::default());

            for entry in entries {
                end = end.zip(entry.prefix_end).map(|(a, b)| a.max(b));
                entry.prefix_end = end;
            }
        }
        Ok(Self {
            versions,
            by_id,
            by_instrument,
        })
    }

    /// Iterates all publications for an instrument, including superseded and future versions.
    /// Use [`Self::resolve`] to select the version known at a particular instant.
    pub fn publications(&self, instrument: InstrumentId) -> impl Iterator<Item = &DatedTerms> {
        self.by_instrument
            .get(&instrument)
            .into_iter()
            .flatten()
            .map(|entry| &self.versions[entry.index])
    }

    // Deterministic ordering for replay archives; no hash-map iteration leaks into the wire.
    #[must_use]
    pub fn ordered_versions(&self) -> Vec<DatedTerms> {
        let mut versions = self.versions.clone();
        versions.sort_unstable_by(|left, right| left.id.cmp(&right.id));
        versions
    }

    /// Retrieves an explicitly named historical version without a new as-of lookup.
    #[must_use]
    pub fn get(&self, id: &str) -> Option<&DatedTerms> {
        self.by_id.get(id).map(|&index| &self.versions[index])
    }

    /// Resolves the unique eligible version; explicit supersession is required for overlaps.
    ///
    /// # Errors
    /// Returns an error if it encounters missing coverage or conflicting unrelated versions.
    pub fn resolve(
        &self,
        instrument: InstrumentId,
        effective: UnixNanos,
        available: UnixNanos,
    ) -> anyhow::Result<&DatedTerms> {
        let entries = self
            .by_instrument
            .get(&instrument)
            .context("missing published terms coverage")?;
        let limit =
            entries.partition_point(|entry| self.versions[entry.index].effective_from <= effective);
        let mut winner: Option<&Publication> = None;

        for entry in entries[..limit].iter().rev() {
            if entry.prefix_end.is_some_and(|end| end <= effective) {
                break;
            }
            let terms = &self.versions[entry.index];
            if terms.available_at > available
                || terms.effective_to.is_some_and(|end| end <= effective)
            {
                continue;
            }

            // Only a descendant can displace an eligible ancestor. Two
            // unrelated branches cannot have a common descendant.
            if let Some(current) = winner {
                if entry.subtree.contains(&current.subtree.start) {
                    continue;
                }
                anyhow::ensure!(
                    current.subtree.contains(&entry.subtree.start),
                    "conflicting published terms"
                );
            }
            winner = Some(entry);
        }
        winner
            .map(|entry| &self.versions[entry.index])
            .context("missing published terms coverage")
    }

    /// Requires complete published coverage for every segment of a half-open window.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid windows, gaps and conflicting overlaps.
    pub fn require_coverage(
        &self,
        instrument: InstrumentId,
        start: UnixNanos,
        end: UnixNanos,
        available: UnixNanos,
    ) -> anyhow::Result<Vec<&DatedTerms>> {
        anyhow::ensure!(start < end, "empty coverage window");
        // A series of adjacent daily fixings can cover a long-lived position.
        // Resolve each boundary individually only when revisions overlap.
        let visible: Vec<_> = self
            .publications(instrument)
            .filter(|v| {
                v.available_at <= available
                    && v.effective_from < end
                    && v.effective_to.is_none_or(|to| start < to)
            })
            .collect();

        if visible.first().is_some_and(|v| v.effective_from <= start)
            && visible
                .last()
                .is_some_and(|v| v.effective_to.is_none_or(|to| end <= to))
            && visible
                .windows(2)
                .all(|pair| pair[0].effective_to == Some(pair[1].effective_from))
        {
            return Ok(visible);
        }
        let mut boundaries = vec![start];

        for v in visible {
            if start < v.effective_from && v.effective_from < end {
                boundaries.push(v.effective_from);
            }

            if let Some(to) = v.effective_to
                && start < to
                && to < end
            {
                boundaries.push(to);
            }
        }
        boundaries.sort_unstable();
        boundaries.dedup();
        let mut result = Vec::new();

        for point in boundaries {
            let v = self.resolve(instrument, point, available)?;
            if result
                .last()
                .is_none_or(|last: &&DatedTerms| last.id != v.id)
            {
                result.push(v);
            }
        }
        Ok(result)
    }

    /// Require the publication known at observation to remain in force through
    /// the inclusive valuation or settlement time, as known at decision time.
    ///
    /// # Errors
    /// Returns an error if times are invalid or coverage changes or lapses.
    pub fn unchanged_terms(
        &self,
        instrument: InstrumentId,
        observed: UnixNanos,
        decision: UnixNanos,
        through: UnixNanos,
    ) -> anyhow::Result<&DatedTerms> {
        anyhow::ensure!(
            observed <= decision && decision <= through,
            "invalid observation window"
        );
        let terms = self.resolve(instrument, observed, observed)?;
        let end = through
            .as_u64()
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("invalid valuation time"))?;
        let visible = self.require_coverage(instrument, observed, end.into(), decision)?;
        anyhow::ensure!(
            visible.len() == 1 && visible[0].id == terms.id,
            "terms changed after observation"
        );
        Ok(terms)
    }
}

/// Point-in-time clean quotation with independently sourced accrued interest.
/// The caller authenticates the source and supplies an explicit settlement clock.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PublishedBondQuote {
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub trade_at: UnixNanos,
    pub settlement_at: UnixNanos,
    pub available_at: UnixNanos,
    pub accrual_source_sha256: String,
    pub clean_percent: Decimal,
    pub accrued_per_bond: Decimal,
}

impl PublishedBondQuote {
    /// Resolves outstanding nominal at settlement using publications visible at trade time.
    ///
    /// # Errors
    /// Returns an error if it encounters look-ahead, unknown terms, invalid evidence, negative
    /// ACI and off-grid values.
    pub fn consideration(
        &self,
        book: &TermsBook,
        quantity: Decimal,
        unit: QuantityUnit,
    ) -> anyhow::Result<BondConsideration> {
        anyhow::ensure!(
            !self.trade_at.is_zero()
                && self.trade_at <= self.settlement_at
                && self.available_at <= self.trade_at,
            "invalid bond quotation chronology"
        );
        anyhow::ensure!(
            self.accrual_source_sha256.len() == 64
                && self
                    .accrual_source_sha256
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
            "invalid accrued-interest source digest"
        );
        anyhow::ensure!(
            self.clean_percent > Decimal::ZERO && self.accrued_per_bond >= Decimal::ZERO,
            "nonpositive clean price or negative accrued interest unsupported"
        );
        let terms = book.resolve(self.instrument, self.settlement_at, self.trade_at)?;
        anyhow::ensure!(terms.id == self.terms_id, "bond settlement terms mismatch");
        terms
            .money
            .bond_consideration(self.clean_percent, quantity, unit, self.accrued_per_bond)
    }

    /// Returns exact currency-per-security dirty price, not a matching-engine tick.
    ///
    /// # Errors
    /// Returns an error if it encounters a nonpositive or rounded native price.
    pub fn dirty_unit_price(
        &self,
        book: &TermsBook,
        precision: u8,
    ) -> anyhow::Result<crate::types::Price> {
        let dirty = self
            .consideration(book, Decimal::ONE, QuantityUnit::Native)?
            .dirty()?;
        let amount = Decimal::try_from_i128_with_scale(dirty.amount_nanos, 9)?;
        let price = crate::types::Price::from_decimal_dp(amount, precision)?;
        anyhow::ensure!(
            amount > Decimal::ZERO && price.as_decimal() == amount,
            "dirty bond price not exactly representable"
        );
        Ok(price)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(value: &str) -> Decimal {
        value.parse().unwrap()
    }
    fn rub() -> Currency {
        "RUB".parse().unwrap()
    }
    fn base(quotation: QuoteConvention) -> MoneyTerms {
        MoneyTerms {
            currency: rub(),
            lot_size: d("10"),
            quantity_increment: Decimal::ONE,
            price_increment: d("0.01"),
            quotation,
            margin: MarginRates::default(),
        }
    }

    #[rstest::rstest]
    fn premium_option_tick_is_per_contract_and_never_rounded() {
        let mut terms = base(QuoteConvention::CurrencyPerUnit);
        assert_eq!(terms.premium_option_tick(d("100")).unwrap(), Decimal::ONE);
        terms.price_increment = d("0.00001");
        assert_eq!(terms.premium_option_tick(d("10000")).unwrap(), d("0.1"));
        assert_eq!(
            terms.premium_option_tick(d("0.0001")).unwrap(),
            d("0.000000001")
        );

        for size in ["0.00001", "0", "-1"] {
            assert!(terms.premium_option_tick(d(size)).is_err());
        }
        terms.price_increment = Decimal::MAX;
        assert!(terms.premium_option_tick(Decimal::TEN).is_err());
    }

    #[rstest::rstest]
    fn everdeep_lot_fx_and_bond_vectors() {
        let share = base(QuoteConvention::CurrencyPerUnit);
        assert_eq!(
            share
                .consideration(d("23.72"), d("132"), QuantityUnit::Lots)
                .unwrap()
                .amount_nanos,
            31_310_400_000_000
        );
        let fx = MoneyTerms {
            lot_size: d("1000"),
            ..base(QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: d("100"),
            })
        };
        assert_eq!(
            fx.consideration(d("9000"), d("2"), QuantityUnit::Lots)
                .unwrap()
                .amount_nanos,
            180_000_000_000_000
        );
        let bond = base(QuoteConvention::CleanPercent {
            nominal: d("1000"),
            nominal_currency: rub(),
            nominal_fx: None,
        });
        let value = bond
            .bond_consideration(d("99"), d("2"), QuantityUnit::Native, d("12.34"))
            .unwrap();
        assert_eq!(value.clean.amount_nanos, 1_980_000_000_000);
        assert_eq!(value.accrued.amount_nanos, 24_680_000_000);
        assert_eq!(value.dirty().unwrap().amount_nanos, 2_004_680_000_000);
    }

    #[rstest::rstest]
    fn everdeep_clearing_conventions_and_directional_margin() {
        let old = MoneyTerms {
            price_increment: Decimal::ONE,
            lot_size: Decimal::ONE,
            ..base(QuoteConvention::Points {
                tick_value: d("10"),
            })
        };
        let new = MoneyTerms {
            quotation: QuoteConvention::Points {
                tick_value: d("20"),
            },
            margin: MarginRates {
                initial_buy: Some(d("123.45")),
                initial_sell: Some(d("150")),
                ..MarginRates::default()
            },
            ..old
        };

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
            assert_eq!(
                variation_margin(old, new, d("100"), d("110"), Decimal::ONE, formula)
                    .unwrap()
                    .amount_nanos,
                expected
            );
            assert_eq!(
                variation_margin(old, new, d("100"), d("110"), -Decimal::ONE, formula)
                    .unwrap()
                    .amount_nanos,
                -expected
            );
        }
        assert_eq!(
            new.margin(Side::Buy, MarginKind::Initial, d("2"), QuantityUnit::Native)
                .unwrap()
                .amount_nanos,
            246_900_000_000
        );
        assert!(
            new.margin(
                Side::Sell,
                MarginKind::Maintenance,
                Decimal::ONE,
                QuantityUnit::Native
            )
            .is_err()
        );
    }

    fn publication(
        id: &str,
        prior: Option<&str>,
        start: u64,
        end: Option<u64>,
        available: u64,
    ) -> DatedTerms {
        DatedTerms {
            id: id.into(),
            instrument: InstrumentId::from("SBER.MOEX"),
            effective_from: start.into(),
            effective_to: end.map(UnixNanos::from),
            available_at: available.into(),
            source_sha256: "a".repeat(64),
            supersedes: prior.map(str::to_owned),
            money: base(QuoteConvention::CurrencyPerUnit),
        }
    }

    #[rstest::rstest]
    fn revision_index_matches_ancestry_at_every_boundary() {
        let mut versions = vec![
            publication("original", None, 2, None, 3),
            publication("short", Some("original"), 5, Some(8), 6),
            publication("correction", Some("short"), 4, Some(12), 9),
            publication("branch", Some("original"), 6, Some(10), 8),
            publication("late", Some("correction"), 4, Some(7), 12),
            publication("independent", None, 14, Some(16), 10),
        ];
        let id = versions[0].instrument;

        for _ in 0..versions.len() {
            versions.rotate_left(1);
            let book = TermsBook::new(versions.clone()).unwrap();

            for effective in 0..=17_u64 {
                for available in 0..=17_u64 {
                    let candidates: Vec<_> = versions
                        .iter()
                        .filter(|v| {
                            v.effective_from <= effective
                                && v.effective_to.is_none_or(|end| end > effective)
                                && v.available_at <= available
                        })
                        .collect();
                    let mut replaced = Vec::new();

                    for v in &candidates {
                        let mut prior = v.supersedes.as_ref();
                        while let Some(parent) = prior {
                            replaced.push(parent.as_str());
                            prior = versions
                                .iter()
                                .find(|p| &p.id == parent)
                                .unwrap()
                                .supersedes
                                .as_ref();
                        }
                    }
                    let winners: Vec<_> = candidates
                        .into_iter()
                        .filter(|v| !replaced.contains(&v.id.as_str()))
                        .collect();
                    let result = book.resolve(id, effective.into(), available.into());

                    match winners.as_slice() {
                        [winner] => assert_eq!(result.unwrap(), *winner),
                        [] => assert_eq!(
                            result.unwrap_err().to_string(),
                            "missing published terms coverage"
                        ),
                        _ => assert_eq!(
                            result.unwrap_err().to_string(),
                            "conflicting published terms"
                        ),
                    }
                }
            }
        }
    }

    #[rstest::rstest]
    fn revision_index_rejects_cycles_or_invalid_parent_links() {
        let root = publication("root", None, 0, None, 2);
        let mut other = publication("other", Some("root"), 0, None, 3);
        other.instrument = InstrumentId::from("OTHER.MOEX");
        let mut currency = publication("currency", Some("root"), 0, None, 3);
        currency.money.currency = Currency::USD();

        for invalid in [
            vec![publication("a", Some("a"), 0, None, 1)],
            vec![
                publication("a", Some("b"), 0, None, 1),
                publication("b", Some("a"), 0, None, 1),
            ],
            vec![publication("missing", Some("unknown"), 0, None, 1)],
            vec![publication("earlier", Some("root"), 0, None, 1)],
            vec![other],
            vec![currency],
        ] {
            let mut versions = vec![root.clone()];
            versions.extend(invalid);
            assert!(TermsBook::new(versions).is_err());
        }
    }

    #[rstest::rstest]
    fn recurring_fixings_resolve_across_long_reversed_revision_chain() {
        let mut versions = Vec::new();

        for i in 0..10_000_u64 {
            let previous = i.checked_sub(1).map(|p| p.to_string());
            versions.push(publication(
                &i.to_string(),
                previous.as_deref(),
                i,
                Some(i + 2),
                i,
            ));
        }
        let id = versions[0].instrument;
        versions.reverse();
        let book = TermsBook::new(versions).unwrap();
        let coverage = book
            .require_coverage(id, 0.into(), 10_001.into(), 10_000.into())
            .unwrap();
        assert_eq!(coverage.len(), 10_000);
        assert_eq!(coverage[0].id, "0");
        assert_eq!(coverage.last().unwrap().id, "9999");
        assert!(book.resolve(id, 10_001.into(), 10_001.into()).is_err());
    }

    #[rstest::rstest]
    fn published_versions_are_not_latest_wins() {
        let instrument: InstrumentId = "SBER.MOEX".parse().unwrap();
        let original = DatedTerms {
            id: "a".into(),
            instrument,
            effective_from: UnixNanos::from(10),
            effective_to: Some(UnixNanos::from(100)),
            available_at: UnixNanos::from(20),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: base(QuoteConvention::CurrencyPerUnit),
        };
        let revision = DatedTerms {
            id: "b".into(),
            available_at: UnixNanos::from(40),
            supersedes: Some("a".into()),
            ..original.clone()
        };
        let book = TermsBook::new(vec![original.clone(), revision.clone()]).unwrap();
        assert_eq!(
            book.resolve(instrument, UnixNanos::from(30), UnixNanos::from(39))
                .unwrap()
                .id,
            "a"
        );
        assert_eq!(
            book.resolve(instrument, UnixNanos::from(30), UnixNanos::from(40))
                .unwrap()
                .id,
            "b"
        );
        assert!(
            book.require_coverage(
                instrument,
                UnixNanos::from(10),
                UnixNanos::from(101),
                UnixNanos::from(40)
            )
            .is_err()
        );
        let conflict = DatedTerms {
            supersedes: None,
            ..revision
        };
        let book = TermsBook::new(vec![original, conflict]).unwrap();
        assert!(
            book.resolve(instrument, UnixNanos::from(30), UnixNanos::from(40))
                .is_err()
        );
    }

    #[rstest::rstest]
    fn everdeep_bond_quote_uses_settlement_nominal_without_lookahead() {
        let instrument: InstrumentId = "OFZ.MOEX".parse().unwrap();
        let original = DatedTerms {
            id: "original".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: Some(20_u64.into()),
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: base(QuoteConvention::CleanPercent {
                nominal: d("1000"),
                nominal_currency: rub(),
                nominal_fx: None,
            }),
        };
        let amortized = DatedTerms {
            id: "amortized".into(),
            effective_from: 20_u64.into(),
            effective_to: None,
            available_at: 5_u64.into(),
            money: base(QuoteConvention::CleanPercent {
                nominal: d("800"),
                nominal_currency: rub(),
                nominal_fx: None,
            }),
            ..original.clone()
        };
        let book = TermsBook::new(vec![original.clone(), amortized.clone()]).unwrap();
        let quote = PublishedBondQuote {
            instrument,
            terms_id: "amortized".into(),
            trade_at: 19_u64.into(),
            settlement_at: 20_u64.into(),
            available_at: 18_u64.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: d("99"),
            accrued_per_bond: d("12.34"),
        };
        let value = quote
            .consideration(&book, d("2"), QuantityUnit::Native)
            .unwrap();
        assert_eq!(value.clean.amount_nanos, 1_584_000_000_000);
        assert_eq!(value.accrued.amount_nanos, 24_680_000_000);
        assert_eq!(value.dirty().unwrap().amount_nanos, 1_608_680_000_000);
        assert_eq!(
            quote.dirty_unit_price(&book, 2).unwrap().as_decimal(),
            d("804.34")
        );
        assert!(quote.dirty_unit_price(&book, 1).is_err());
        assert_eq!(
            quote
                .consideration(&book, d("1"), QuantityUnit::Lots)
                .unwrap()
                .dirty()
                .unwrap()
                .amount_nanos,
            8_043_400_000_000
        );
        assert!(
            PublishedBondQuote {
                terms_id: "original".into(),
                ..quote.clone()
            }
            .dirty_unit_price(&book, 2)
            .is_err()
        );
        assert!(
            PublishedBondQuote {
                available_at: 20_u64.into(),
                ..quote.clone()
            }
            .dirty_unit_price(&book, 2)
            .is_err()
        );
        assert!(
            PublishedBondQuote {
                clean_percent: d("99.001"),
                ..quote.clone()
            }
            .dirty_unit_price(&book, 2)
            .is_err()
        );
        assert!(
            PublishedBondQuote {
                accrual_source_sha256: "unknown".into(),
                ..quote.clone()
            }
            .dirty_unit_price(&book, 2)
            .is_err()
        );
        assert!(
            PublishedBondQuote {
                accrued_per_bond: d("-1"),
                ..quote.clone()
            }
            .dirty_unit_price(&book, 2)
            .is_err()
        );
        let late = TermsBook::new(vec![
            original,
            DatedTerms {
                available_at: 20_u64.into(),
                ..amortized
            },
        ])
        .unwrap();
        assert!(quote.dirty_unit_price(&late, 2).is_err());
    }

    #[rstest::rstest]
    fn exact_fx_preserves_full_width_money_and_rejects_fractional_nanos() {
        let usd: Currency = "USD".parse().unwrap();

        for amount in [i128::MIN, i128::MAX, 0, -2, 2] {
            let money = ExactMoney {
                currency: rub(),
                amount_nanos: amount,
            };
            assert_eq!(
                money.convert_at_rate(usd, Decimal::ONE).unwrap(),
                ExactMoney {
                    currency: usd,
                    amount_nanos: amount
                }
            );
        }
        let money = ExactMoney {
            currency: rub(),
            amount_nanos: i128::MIN,
        };
        assert_eq!(
            money.convert_at_rate(usd, d("0.5")).unwrap().amount_nanos,
            i128::MIN / 2
        );
        assert!(money.convert_at_rate(usd, d("2")).is_err());
        assert!(money.convert_at_rate(rub(), Decimal::ONE).is_err());
        let odd = ExactMoney {
            currency: rub(),
            amount_nanos: 3,
        };
        assert!(odd.convert_at_rate(usd, d("0.5")).is_err());
        assert!(odd.convert_at_rate(usd, Decimal::ZERO).is_err());
    }

    #[rstest::rstest]
    fn no_silent_rounding_and_no_default_fx() {
        let terms = base(QuoteConvention::CurrencyPerUnit);
        assert!(
            terms
                .consideration(d("10.001"), Decimal::ONE, QuantityUnit::Native)
                .is_err()
        );
        let foreign = base(QuoteConvention::CleanPercent {
            nominal: d("1000"),
            nominal_currency: "USD".parse().unwrap(),
            nominal_fx: None,
        });
        assert!(foreign.validate().is_err());
    }
}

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

//! Exact economic equity and cash collateral for a shared RUB financial ledger.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    financial::{
        CashAuthority, ExactMoney, FinancialProjection, FuturesCollateral,
        FuturesOrderReservations, PositionTreatment, QuantityUnit, QuoteConvention, TermsBook,
    },
    identifiers::{AccountId, InstrumentId},
    types::Currency,
};
use rust_decimal::Decimal;

use crate::{
    bond::BondMark,
    futures::{FuturesFxMark, FuturesMark},
};

/// A mark carries the actual quotation convention; bond ACI is mandatory.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MixedMark {
    Bond(BondMark),
    Other(FuturesMark),
    Fx(FuturesFxMark),
}

/// Decomposition of dirty bond marks in reporting-currency nanounits.
/// Pending sales carry negative clean and accrued components.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.portfolio")
)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.portfolio", frozen, get_all, from_py_object)
)]
pub struct MixedBondValues {
    pub settled_clean_nanos: i128,
    pub settled_accrued_nanos: i128,
    pub pending_clean_nanos: i128,
    pub pending_accrued_nanos: i128,
}

impl MixedBondValues {
    pub(crate) fn net(self) -> Option<(i128, i128)> {
        Some((
            self.settled_clean_nanos
                .checked_add(self.pending_clean_nanos)?,
            self.settled_accrued_nanos
                .checked_add(self.pending_accrued_nanos)?,
        ))
    }

    pub(crate) fn accumulate(&mut self, values: Self) -> anyhow::Result<()> {
        add(&mut self.settled_clean_nanos, values.settled_clean_nanos)?;
        add(
            &mut self.settled_accrued_nanos,
            values.settled_accrued_nanos,
        )?;
        add(&mut self.pending_clean_nanos, values.pending_clean_nanos)?;
        add(
            &mut self.pending_accrued_nanos,
            values.pending_accrued_nanos,
        )
    }
}

/// Trade-date exposure and cumulative PnL across cycles, in reporting-currency nanounits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedInstrumentValue {
    /// Present only for valued bonds in samples with issue-level attribution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bond_values: Option<MixedBondValues>,
    /// Signed mark value, including dirty bond value and derivative notional.
    pub signed_notional_nanos: i128,
    pub realized_nanos: i128,
    pub unrealized_nanos: i128,
}

/// Values are signed nanounits. Cash locks are not equity expenses.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedAccountSnapshot {
    pub account: AccountId,
    pub currency: Currency,
    pub revision: u64,
    pub at: UnixNanos,
    pub collateral: FuturesCollateral,
    /// Cumulative signed deposits and withdrawals already included in cash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_transfers_nanos: Option<i128>,
    /// Exact foreign cash translated to reporting currency, never collateral.
    pub foreign_cash_value_nanos: i128,
    /// Observation-FX value of cumulative currency exchange cash legs,
    /// including conversion fees and currency delivery, outside position PnL.
    pub fx_cash_pnl_nanos: i128,
    pub foreign_cash: Vec<ExactMoney>,
    /// Exact cash reserved by active foreign spot orders, in native currencies.
    pub foreign_cash_reserves: Vec<ExactMoney>,
    pub spot_value_nanos: i128,
    /// Absent on historical checkpoints predating the component breakdown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bond_values: Option<MixedBondValues>,
    pub settled_bond_value_nanos: i128,
    pub pending_bond_value_nanos: i128,
    pub pending_bond_cash_nanos: i128,
    pub premium_option_value_nanos: i128,
    pub premium_cash_due_nanos: i128,
    pub detached_rights_value_nanos: i128,
    /// Exact contractual compensation outstanding, excluded from cash collateral.
    pub corporate_receivables_nanos: i128,
    /// Cumulative corporate write-offs translated at the observation FX rate.
    pub corporate_losses_nanos: i128,
    /// Absent on older checkpoints. Currency-level write-offs and FX cash flows
    /// have no unique instrument attribution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument_values: Option<BTreeMap<InstrumentId, MixedInstrumentValue>>,
    pub unsettled_variation_nanos: i128,
    pub realized_nanos: i128,
    pub unrealized_nanos: i128,
    pub equity_nanos: i128,
}

impl MixedAccountSnapshot {
    /// Reconcile instrument contributions and account-level corporate write-offs.
    #[must_use]
    pub fn pnls_reconcile(&self) -> bool {
        self.instrument_values.as_ref().is_none_or(|rows| {
            pnl_totals(rows, self.corporate_losses_nanos).is_ok_and(|total| {
                total.realized_nanos == self.realized_nanos
                    && total.unrealized_nanos == self.unrealized_nanos
            })
        })
    }

    /// Check the marked dirty totals when the checkpoint provides their components.
    #[must_use]
    pub fn bond_values_reconcile(&self) -> bool {
        if let Some(rows) = &self.instrument_values {
            let mut total = MixedBondValues::default();
            let mut attributed = false;

            for row in rows.values() {
                if let Some(values) = row.bond_values {
                    attributed = true;

                    if values
                        .net()
                        .and_then(|(clean, accrued)| clean.checked_add(accrued))
                        != Some(row.signed_notional_nanos)
                        || total.accumulate(values).is_err()
                    {
                        return false;
                    }
                }
            }

            if attributed && self.bond_values != Some(total) {
                return false;
            }
        }
        self.bond_values.is_none_or(|values| {
            values
                .settled_clean_nanos
                .checked_add(values.settled_accrued_nanos)
                == Some(self.settled_bond_value_nanos)
                && values
                    .pending_clean_nanos
                    .checked_add(values.pending_accrued_nanos)
                    == Some(self.pending_bond_value_nanos)
        })
    }
}

fn add(dst: &mut i128, value: i128) -> anyhow::Result<()> {
    *dst = dst.checked_add(value).context("mixed valuation overflow")?;
    Ok(())
}
fn sub(a: i128, b: i128) -> anyhow::Result<i128> {
    a.checked_sub(b).context("mixed valuation overflow")
}
fn exact(money: ExactMoney, currency: Currency) -> anyhow::Result<i128> {
    anyhow::ensure!(
        money.currency == currency,
        "mixed valuation currency mismatch"
    );
    Ok(money.amount_nanos)
}

fn pnl_totals(
    rows: &BTreeMap<InstrumentId, MixedInstrumentValue>,
    losses: i128,
) -> anyhow::Result<MixedInstrumentValue> {
    let mut total = MixedInstrumentValue::default();

    for row in rows.values() {
        add(&mut total.realized_nanos, row.realized_nanos)?;
        add(&mut total.unrealized_nanos, row.unrealized_nanos)?;
    }
    total.realized_nanos = sub(total.realized_nanos, losses)?;
    Ok(total)
}

/// Mark the entire calculated financial ledger, including pending bond trades
/// and detached claims, at an explicit observation clock. No collateral
/// haircuts, implicit FX conversion, implied netting or cash changes are performed.
/// Foreign cash is valued only by explicit independent FX marks.
///
/// # Errors
/// Returns an error if it encounters invalid scope, overdue scheduled settlements, missing,
/// stale, future, conflicting or unused marks, unknown claims and arithmetic errors.
#[expect(
    clippy::too_many_arguments,
    reason = "the valuation uses independent ledger, cash, instrument, and time evidence"
)]
pub fn value_account(
    projection: &FinancialProjection,
    reservations: &FuturesOrderReservations,
    book: &TermsBook,
    account: AccountId,
    currency: Currency,
    marks: &[MixedMark],
    at: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<MixedAccountSnapshot> {
    value_account_with_inventory(
        projection,
        reservations,
        book,
        account,
        currency,
        marks,
        at,
        max_age_ns,
        None,
    )
}

/// Value the ledger with a predeclared strategy universe. Scheduled marks for
/// flat instruments in the inventory are validated even when no fill occurred.
/// Independent FX marks must still correspond to an actual translation.
///
/// # Errors
/// Returns an error if valuation fails or an unused mark lies outside the inventory.
#[expect(
    clippy::too_many_arguments,
    reason = "extends the exact valuation with the strategy inventory"
)]
pub fn value_account_with_inventory(
    projection: &FinancialProjection,
    reservations: &FuturesOrderReservations,
    book: &TermsBook,
    account: AccountId,
    currency: Currency,
    marks: &[MixedMark],
    at: UnixNanos,
    max_age_ns: u64,
    inventory: Option<&BTreeSet<InstrumentId>>,
) -> anyhow::Result<MixedAccountSnapshot> {
    anyhow::ensure!(
        projection.scope().account == account.to_string()
            && projection.scope().environment == "backtest"
            && projection.cash_authority() == CashAuthority::Calculated
            && projection.is_mixed_cash_book(currency)
            && !at.is_zero()
            && projection.last_effective().is_none_or(|last| last <= at)
            && projection
                .next_bond_deadline()
                .is_none_or(|deadline| at < deadline)
            && projection
                .next_premium_deadline()
                .is_none_or(|deadline| at < deadline)
            && projection
                .next_corporate_deadline()
                .is_none_or(|deadline| at < deadline),
        "mixed valuation requires a current calculated cash ledger"
    );
    let collateral = reservations.collateral(projection, book, at)?;
    anyhow::ensure!(
        collateral.cash.currency == currency,
        "mixed collateral currency mismatch"
    );

    let mut index: BTreeMap<InstrumentId, (&MixedMark, bool)> = BTreeMap::new();
    let mut fx = BTreeMap::new();

    for mark in marks {
        let id = match mark {
            MixedMark::Bond(m) => {
                let q = &m.quote;
                anyhow::ensure!(
                    q.instrument == m.bond.id()
                        && m.bond.currency() == currency
                        && m.bond.maturity_at().is_none_or(|end| at < end)
                        && !q.trade_at.is_zero()
                        && q.available_at <= q.trade_at
                        && q.trade_at <= at
                        && q.trade_at == q.settlement_at
                        && at.as_u64() - q.trade_at.as_u64() <= max_age_ns
                        && book.resolve(q.instrument, at, at)?.id == q.terms_id,
                    "invalid mixed bond mark"
                );
                m.bond
                    .consideration(book, q, Decimal::ONE, QuantityUnit::Native)?;
                q.instrument
            }
            MixedMark::Fx(m) => {
                anyhow::ensure!(
                    m.currency != currency
                        && m.rub_per_unit > Decimal::ZERO
                        && !m.observed_at.is_zero()
                        && m.observed_at <= m.available_at
                        && m.available_at <= at
                        && at.as_u64() - m.observed_at.as_u64() <= max_age_ns
                        && m.source_sha256.len() == 64
                        && m.source_sha256
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                    "invalid or stale mixed FX mark"
                );
                anyhow::ensure!(
                    fx.insert(m.currency.code.as_str(), m).is_none(),
                    "duplicate mixed FX mark"
                );
                continue;
            }
            MixedMark::Other(m) => {
                anyhow::ensure!(
                    !m.observed_at.is_zero()
                        && m.observed_at <= m.available_at
                        && m.available_at <= at
                        && at.as_u64() - m.observed_at.as_u64() <= max_age_ns
                        && m.source_sha256.len() == 64
                        && m.source_sha256
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                    "invalid mixed security or derivative mark"
                );
                let terms = book.resolve(m.instrument, m.observed_at, m.available_at)?;
                anyhow::ensure!(
                    terms.id == m.terms_id
                        && m.price
                            .checked_rem(terms.money.price_increment)
                            .is_some_and(|v| v.is_zero())
                        && book.resolve(m.instrument, at, at)?.id == terms.id
                        && (terms.money.currency == currency
                            || matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit))
                        && matches!(
                            terms.money.quotation,
                            QuoteConvention::CurrencyPerUnit | QuoteConvention::Points { .. }
                        ),
                    "mixed mark terms mismatch"
                );
                m.instrument
            }
        };
        anyhow::ensure!(
            index.insert(id, (mark, false)).is_none(),
            "duplicate mixed mark"
        );
    }
    let mut foreign_cash: Vec<_> = projection
        .cash_balances()
        .filter(|cash| cash.currency != currency)
        .collect();
    foreign_cash.sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));
    let mut used_fx = BTreeSet::new();
    let mut translate = |money: ExactMoney| -> anyhow::Result<i128> {
        if money.currency == currency || money.amount_nanos == 0 {
            return Ok(money.amount_nanos);
        }
        let key = money.currency.code.as_str().to_owned();
        let mark = fx
            .get(key.as_str())
            .context("missing independent mixed FX mark")?;
        used_fx.insert(key);
        Ok(money
            .convert_at_rate(currency, mark.rub_per_unit)?
            .amount_nanos)
    };
    let mut foreign_cash_value_nanos = 0_i128;
    for cash in &foreign_cash {
        add(&mut foreign_cash_value_nanos, translate(*cash)?)?;
    }
    let foreign_cash_reserves = reservations
        .foreign_cash_reserves(projection, book, at)?
        .into_values()
        .filter(|reserve| reserve.amount_nanos != 0)
        .collect();
    let mut out = MixedAccountSnapshot {
        bond_values: None,
        account,
        currency,
        revision: projection.revision(),
        at,
        collateral,
        net_transfers_nanos: projection.net_transfers_at(currency, at)?,
        foreign_cash_value_nanos,
        foreign_cash,
        foreign_cash_reserves,
        fx_cash_pnl_nanos: 0,
        spot_value_nanos: 0,
        settled_bond_value_nanos: 0,
        pending_bond_value_nanos: 0,
        pending_bond_cash_nanos: 0,
        premium_option_value_nanos: 0,
        premium_cash_due_nanos: 0,
        detached_rights_value_nanos: 0,
        corporate_receivables_nanos: 0,
        corporate_losses_nanos: 0,
        instrument_values: None,
        unsettled_variation_nanos: 0,
        realized_nanos: 0,
        unrealized_nanos: 0,
        equity_nanos: collateral.cash.amount_nanos,
    };
    let mut pnls = BTreeMap::<InstrumentId, MixedInstrumentValue>::new();
    let mut positions: Vec<_> = projection.positions().collect();
    positions.sort_unstable_by_key(|(id, _)| *id);
    for (position_id, position) in positions {
        let contribution = pnls.entry(position.instrument()).or_default();
        // Preserve actual fee currencies, including those on closed cycles.
        // PnL is translated at observation FX, not historical RUB cost basis.
        let mut realized: Vec<_> = position.realized_money().collect();
        realized.sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));
        for money in realized {
            add(&mut contribution.realized_nanos, translate(money)?)?;
        }
        let qty = position.quantity();
        if qty.is_zero() {
            continue;
        }
        let (mark, used) = index
            .get_mut(&position.instrument())
            .context("missing open mixed position mark")?;
        *used = true;

        match (*mark, position.treatment()) {
            (MixedMark::Bond(m), PositionTreatment::Bond) => {
                projection.validate_bond_mark(book, position_id, &m.quote)?;
                let value = m
                    .bond
                    .consideration(book, &m.quote, qty, QuantityUnit::Native)?;
                let bonds = contribution.bond_values.get_or_insert_default();
                add(
                    &mut bonds.settled_clean_nanos,
                    exact(value.clean, currency)?,
                )?;
                add(
                    &mut bonds.settled_accrued_nanos,
                    exact(value.accrued, currency)?,
                )?;
                let dirty = exact(value.dirty()?, currency)?;
                add(&mut out.settled_bond_value_nanos, dirty)?;
                add(&mut contribution.signed_notional_nanos, dirty)?;
                add(
                    &mut contribution.unrealized_nanos,
                    exact(m.bond.unrealized(book, &m.quote, position)?, currency)?,
                )?;
            }
            (MixedMark::Other(m), treatment) => {
                let terms = book.resolve(m.instrument, at, at)?;
                anyhow::ensure!(
                    position.last_at() <= m.observed_at,
                    "mark predates position"
                );
                anyhow::ensure!(
                    terms.money.currency == position.currency()
                        && (position.currency() == currency
                            || treatment == PositionTreatment::Spot),
                    "unsupported foreign settlement treatment"
                );
                let pnl = translate(position.unrealized(terms.money, at, m.price, None)?)?;
                let notional = translate(terms.money.consideration(
                    m.price,
                    qty,
                    QuantityUnit::Native,
                )?)?;
                add(&mut contribution.signed_notional_nanos, notional)?;

                match treatment {
                    PositionTreatment::Spot => {
                        anyhow::ensure!(
                            matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit),
                            "invalid spot quotation"
                        );
                        add(&mut out.spot_value_nanos, notional)?;
                    }
                    PositionTreatment::PremiumOption => {
                        add(&mut out.premium_option_value_nanos, notional)?;
                    }
                    PositionTreatment::Futures(formula)
                    | PositionTreatment::MarginedOption(formula) => {
                        anyhow::ensure!(formula == m.formula, "mixed variation formula mismatch");
                        add(&mut out.unsettled_variation_nanos, pnl)?;
                    }
                    PositionTreatment::Bond => anyhow::bail!("bond requires dated ACI mark"),
                }
                add(&mut contribution.unrealized_nanos, pnl)?;
            }
            _ => anyhow::bail!("mixed mark treatment mismatch"),
        }
    }
    let mut pending: Vec<_> = projection.pending_bond_fills().collect();
    pending.sort_unstable_by(|a, b| {
        a.quote
            .instrument
            .cmp(&b.quote.instrument)
            .then_with(|| a.trade_id.cmp(&b.trade_id))
    });

    for fill in pending {
        let (mark, used) = index
            .get_mut(&fill.quote.instrument)
            .context("missing pending bond mark")?;
        let MixedMark::Bond(m) = *mark else {
            anyhow::bail!("pending bond requires ACI mark");
        };
        *used = true;
        anyhow::ensure!(
            fill.quote.trade_at <= m.quote.trade_at,
            "mark predates pending trade"
        );
        let mark_value =
            m.bond
                .consideration(book, &m.quote, fill.delta.abs(), QuantityUnit::Native)?;
        let signed_value = |money| {
            let value = exact(money, currency)?;
            if fill.delta > Decimal::ZERO {
                Ok(value)
            } else {
                sub(0, value)
            }
        };
        let contribution = pnls.entry(fill.quote.instrument).or_default();
        let bonds = contribution.bond_values.get_or_insert_default();
        add(
            &mut bonds.pending_clean_nanos,
            signed_value(mark_value.clean)?,
        )?;
        add(
            &mut bonds.pending_accrued_nanos,
            signed_value(mark_value.accrued)?,
        )?;
        let signed = signed_value(mark_value.dirty()?)?;
        let consideration = exact(
            fill.quote
                .consideration(book, fill.delta, QuantityUnit::Native)?
                .dirty()?,
            currency,
        )?;
        let cash = sub(sub(0, consideration)?, exact(fill.commission, currency)?)?;
        add(&mut out.pending_bond_value_nanos, signed)?;
        add(&mut contribution.signed_notional_nanos, signed)?;
        add(&mut out.pending_bond_cash_nanos, cash)?;
        add(
            &mut contribution.unrealized_nanos,
            signed
                .checked_add(cash)
                .context("pending bond PnL overflow")?,
        )?;
    }
    anyhow::ensure!(
        index
            .iter()
            .all(|(id, (_, used))| *used || inventory.is_some_and(|ids| ids.contains(id))),
        "unused mixed mark"
    );
    let mut claims: Vec<_> = projection.claims().collect();
    claims.sort_unstable_by_key(|(id, _)| *id);
    for (_, claim) in claims {
        let value = claim
            .outstanding()
            .context("unknown detached right amount")?;
        let currency = claim.currency();
        let contribution = pnls.entry(claim.instrument()).or_default();
        add(
            &mut out.detached_rights_value_nanos,
            translate(ExactMoney {
                currency,
                amount_nanos: value,
            })?,
        )?;
        add(
            &mut contribution.realized_nanos,
            translate(ExactMoney {
                currency,
                amount_nanos: claim.realized(),
            })?,
        )?;
        add(
            &mut contribution.unrealized_nanos,
            translate(ExactMoney {
                currency,
                amount_nanos: sub(value, claim.outstanding_basis())?,
            })?,
        )?;
    }

    for (_, money, _) in projection.corporate_receivables() {
        add(&mut out.corporate_receivables_nanos, translate(money)?)?;
    }

    for loss in projection.corporate_losses() {
        add(&mut out.corporate_losses_nanos, translate(loss)?)?;
    }
    let totals = pnl_totals(&pnls, out.corporate_losses_nanos)?;
    out.realized_nanos = totals.realized_nanos;
    out.unrealized_nanos = totals.unrealized_nanos;
    let mut bonds = MixedBondValues::default();
    for values in pnls.values().filter_map(|row| row.bond_values) {
        bonds.accumulate(values)?;
    }
    out.instrument_values = Some(pnls);
    let mut fx_flows: Vec<_> = projection.fx_cash_flows().collect();
    fx_flows.sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));
    for money in fx_flows {
        add(&mut out.fx_cash_pnl_nanos, translate(money)?)?;
    }
    anyhow::ensure!(
        fx.keys().all(|key| used_fx.contains(*key)),
        "unused mixed FX mark"
    );
    let mut premiums: Vec<_> = projection.pending_premiums().collect();
    premiums.sort_unstable_by_key(|(id, _)| *id);
    for (_, premium) in premiums {
        add(
            &mut out.premium_cash_due_nanos,
            exact(premium.amount, currency)?,
        )?;
    }

    for value in [
        out.foreign_cash_value_nanos,
        out.spot_value_nanos,
        out.settled_bond_value_nanos,
        out.pending_bond_value_nanos,
        out.pending_bond_cash_nanos,
        out.premium_option_value_nanos,
        out.premium_cash_due_nanos,
        out.detached_rights_value_nanos,
        out.corporate_receivables_nanos,
        out.unsettled_variation_nanos,
    ] {
        add(&mut out.equity_nanos, value)?;
    }
    out.bond_values = Some(bonds);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        financial::{
            DatedTerms, DeferredOptionFill, FinancialAction, FinancialEvent, FinancialScope,
            FuturesClearingMark, FuturesClearingSchedule, FuturesClearingSession, MarginRates,
            MoneyTerms, PremiumFunding, PublishedBondQuote, VariationFormula,
        },
        identifiers::Symbol,
        instruments::Bond,
    };

    use super::*;

    #[rstest::rstest]
    fn mixed_realized_pnl_preserves_foreign_fee_on_closed_rub_position() {
        let rub: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let account = AccountId::from("MOEX-001");
        let scope = FinancialScope {
            dataset: "cross-currency-fee".into(),
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let instrument: InstrumentId = "STOCK.MOEX".parse().unwrap();
        let money = |currency, v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let book = TermsBook::new(vec![DatedTerms {
            id: "stock".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: rub,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        }])
        .unwrap();
        let mut projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![money(rub, 1000), money(usd, 0)],
        )
        .unwrap();
        let mut owner = FuturesOrderReservations::new_mixed_cash(scope.clone(), rub).unwrap();
        let event = |seq: u64, action| FinancialEvent {
            scope: scope.clone(),
            event_id: format!("fee-{seq}"),
            source_sha256: "b".repeat(64),
            effective_at: seq.into(),
            available_at: seq.into(),
            sequence: seq,
            expected_revision: seq - 1,
            action,
        };
        owner
            .apply_mixed_event(
                &mut projection,
                &book,
                event(
                    1,
                    FinancialAction::FxConversion {
                        foreign: money(usd, 10),
                        rub_per_unit: Decimal::TEN,
                        commission: money(rub, 0),
                    },
                ),
                1_u64.into(),
            )
            .unwrap();

        for (seq, delta, commission) in [
            (2_u64, Decimal::ONE, money(usd, 1)),
            (3_u64, -Decimal::ONE, money(rub, 0)),
        ] {
            owner
                .apply_mixed_event(
                    &mut projection,
                    &book,
                    event(
                        seq,
                        FinancialAction::Fill {
                            position_id: "stock".into(),
                            instrument,
                            terms_id: "stock".into(),
                            treatment: PositionTreatment::Spot,
                            trade_id: format!("trade-{seq}"),
                            delta,
                            price: Decimal::TEN,
                            accrued_per_bond: None,
                            commission,
                        },
                    ),
                    seq.into(),
                )
                .unwrap();
        }
        let marks = [MixedMark::Fx(FuturesFxMark {
            currency: usd,
            source_sha256: "c".repeat(64),
            observed_at: 3_u64.into(),
            available_at: 3_u64.into(),
            rub_per_unit: Decimal::TEN,
        })];
        let value = value_account(
            &projection,
            &owner,
            &book,
            account,
            rub,
            &marks,
            3_u64.into(),
            0,
        )
        .unwrap();
        let flat_mark = MixedMark::Other(FuturesMark {
            instrument,
            terms_id: "stock".into(),
            source_sha256: "d".repeat(64),
            observed_at: 3_u64.into(),
            available_at: 3_u64.into(),
            price: Decimal::TEN,
            formula: VariationFormula::PriceDifferenceCurrentPointValue,
        });
        let mut scheduled = vec![marks[0].clone(), flat_mark.clone()];
        let inventory = BTreeSet::from([instrument]);
        let evaluate = |marks: &[MixedMark], ids| {
            value_account_with_inventory(
                &projection,
                &owner,
                &book,
                account,
                rub,
                marks,
                3_u64.into(),
                0,
                ids,
            )
        };
        assert!(evaluate(&scheduled, None).is_err());
        assert_eq!(evaluate(&scheduled, Some(&inventory)).unwrap(), value);
        scheduled.push(flat_mark);
        assert!(evaluate(&scheduled, Some(&inventory)).is_err());
        scheduled.pop();

        if let MixedMark::Other(mark) = &mut scheduled[1] {
            mark.available_at = 4_u64.into();
        }
        assert!(evaluate(&scheduled, Some(&inventory)).is_err());
        assert_eq!(
            projection.position("stock").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(value.equity_nanos, money(rub, 990).amount_nanos);
        assert_eq!(value.realized_nanos, money(rub, -10).amount_nanos);
        assert_eq!(value.unrealized_nanos, 0);
        assert!(value.pnls_reconcile());
        assert_eq!(
            value.instrument_values.as_ref().unwrap()[&instrument].realized_nanos,
            money(rub, -10).amount_nanos
        );
        assert_eq!(
            value.equity_nanos - money(rub, 1000).amount_nanos,
            value.realized_nanos
        );
    }

    #[rstest::rstest]
    fn mixed_equity_is_continuous_across_clearing_and_security_settlement() {
        let currency: Currency = "RUB".parse().unwrap();
        let account = AccountId::from("MOEX-001");
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let future: InstrumentId = "FUT.MOEX".parse().unwrap();
        let stock: InstrumentId = "STOCK.MOEX".parse().unwrap();
        let bond: InstrumentId = "BOND.MOEX".parse().unwrap();
        let option: InstrumentId = "OPT.MOEX".parse().unwrap();
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = |id: &str, instrument, quotation, margin| DatedTerms {
            id: id.into(),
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
                price_increment: Decimal::ONE,
                quotation,
                margin,
            },
        };
        let book = TermsBook::new(vec![
            terms(
                "future",
                future,
                QuoteConvention::Points {
                    tick_value: Decimal::TEN,
                },
                MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            ),
            terms(
                "stock",
                stock,
                QuoteConvention::CurrencyPerUnit,
                MarginRates::default(),
            ),
            terms(
                "option",
                option,
                QuoteConvention::CurrencyPerUnit,
                MarginRates::default(),
            ),
            terms(
                "bond",
                bond,
                QuoteConvention::CleanPercent {
                    nominal: Decimal::from(100),
                    nominal_currency: currency,
                    nominal_fx: None,
                },
                MarginRates::default(),
            ),
        ])
        .unwrap();
        let bond_object = Bond::new(
            bond,
            Symbol::from("BOND"),
            1_u64.into(),
            100_u64.into(),
            1_u64.into(),
            1_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let quote = PublishedBondQuote {
            instrument: bond,
            terms_id: "bond".into(),
            trade_at: 2_u64.into(),
            settlement_at: 5_u64.into(),
            available_at: 2_u64.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(80),
            accrued_per_bond: Decimal::ZERO,
        };
        let event = |seq: u64, at: u64, action| FinancialEvent {
            scope: scope.clone(),
            event_id: format!("event-{seq}"),
            source_sha256: "c".repeat(64),
            effective_at: at.into(),
            available_at: at.into(),
            sequence: seq,
            expected_revision: seq - 1,
            action,
        };
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(1000)])
                .unwrap();
        let mut owner = FuturesOrderReservations::new_mixed_cash(scope.clone(), currency).unwrap();

        for (seq, instrument, id, treatment) in [
            (1, future, "future", PositionTreatment::Futures(formula)),
            (2, stock, "stock", PositionTreatment::Spot),
        ] {
            let e = event(
                seq,
                2,
                FinancialAction::Fill {
                    position_id: id.into(),
                    instrument,
                    terms_id: id.into(),
                    treatment,
                    trade_id: format!("trade-{seq}"),
                    delta: Decimal::ONE,
                    price: Decimal::from(100),
                    accrued_per_bond: None,
                    commission: money(0),
                },
            );

            if seq == 1 {
                projection.apply(&book, e).unwrap();
            } else {
                owner
                    .apply_mixed_event(&mut projection, &book, e, 2_u64.into())
                    .unwrap();
            }
        }
        owner
            .apply_mixed_event(
                &mut projection,
                &book,
                event(
                    3,
                    2,
                    FinancialAction::ReserveBondFill {
                        position_id: "bond".into(),
                        trade_id: "bond-trade".into(),
                        quote: quote.clone(),
                        delta: Decimal::ONE,
                        commission: money(0),
                    },
                ),
                2_u64.into(),
            )
            .unwrap();
        owner
            .apply_mixed_event(
                &mut projection,
                &book,
                event(
                    4,
                    2,
                    FinancialAction::DeferredOptionFill(DeferredOptionFill {
                        claim_id: "premium".into(),
                        position_id: "option".into(),
                        instrument: option,
                        terms_id: "option".into(),
                        trade_id: "option-trade".into(),
                        delta: Decimal::ONE,
                        price: Decimal::from(20),
                        commission: money(0),
                        payment_at: 6_u64.into(),
                        funding: PremiumFunding::FullCash,
                    }),
                ),
                2_u64.into(),
            )
            .unwrap();

        let marks = |at: u64| {
            let mut values = vec![MixedMark::Bond(BondMark {
                bond: bond_object.clone(),
                quote: PublishedBondQuote {
                    trade_at: at.into(),
                    settlement_at: at.into(),
                    available_at: at.into(),
                    clean_percent: Decimal::from(90),
                    ..quote.clone()
                },
            })];

            for (instrument, id, price) in [
                (stock, "stock", 110),
                (future, "future", 110),
                (option, "option", 25),
            ] {
                values.push(MixedMark::Other(FuturesMark {
                    instrument,
                    terms_id: id.into(),
                    source_sha256: "c".repeat(64),
                    observed_at: at.into(),
                    available_at: at.into(),
                    price: Decimal::from(price),
                    formula,
                }));
            }
            values
        };
        let before = value_account(
            &projection,
            &owner,
            &book,
            account,
            currency,
            &marks(3),
            3_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(before.equity_nanos, money(1125).amount_nanos);
        let mut with_accrual = marks(3);
        let MixedMark::Bond(mark) = &mut with_accrual[0] else {
            unreachable!()
        };
        mark.quote.accrued_per_bond = Decimal::new(125, 2);
        let marked = value_account(
            &projection,
            &owner,
            &book,
            account,
            currency,
            &with_accrual,
            3_u64.into(),
            0,
        )
        .unwrap();
        assert!(marked.bond_values_reconcile());
        assert_eq!(
            marked.instrument_values.as_ref().unwrap()[&bond].bond_values,
            marked.bond_values
        );
        let mut changed = marked.clone();
        let row = changed
            .instrument_values
            .as_mut()
            .unwrap()
            .get_mut(&bond)
            .unwrap();
        let components = row.bond_values.as_mut().unwrap();
        components.pending_clean_nanos += 1;
        components.pending_accrued_nanos -= 1;
        assert!(!changed.bond_values_reconcile());
        let mut legacy = marked.clone();
        legacy
            .instrument_values
            .as_mut()
            .unwrap()
            .get_mut(&bond)
            .unwrap()
            .bond_values = None;
        assert!(legacy.bond_values_reconcile());
        let components = marked.bond_values.unwrap();
        assert_eq!(
            components.pending_clean_nanos,
            before.pending_bond_value_nanos
        );
        assert_eq!(components.pending_accrued_nanos, 1_250_000_000);
        let at_trade = &before.instrument_values.as_ref().unwrap()[&bond];
        assert_eq!(
            marked.instrument_values.as_ref().unwrap()[&bond].unrealized_nanos,
            at_trade.unrealized_nanos + 1_250_000_000
        );
        assert_eq!(
            marked.pending_bond_value_nanos,
            components.pending_clean_nanos + components.pending_accrued_nanos
        );
        assert_eq!(marked.equity_nanos, before.equity_nanos + 1_250_000_000);
        assert_eq!(
            marked.pending_bond_cash_nanos,
            before.pending_bond_cash_nanos
        );
        assert_eq!(marked.collateral, before.collateral);
        assert_eq!(before.unsettled_variation_nanos, money(100).amount_nanos);
        assert_eq!(before.collateral.required, money(250));
        assert!(
            value_account(
                &projection,
                &owner,
                &book,
                account,
                currency,
                &marks(4),
                3_u64.into(),
                1
            )
            .is_err()
        );
        assert!(
            value_account(
                &projection,
                &owner,
                &book,
                account,
                currency,
                &marks(3)[1..],
                3_u64.into(),
                0
            )
            .is_err()
        );

        let mut clearing = FuturesClearingSchedule::new(
            scope.clone(),
            currency,
            vec![FuturesClearingSession {
                id: "session".into(),
                at: 3_u64.into(),
                marks: vec![FuturesClearingMark {
                    perpetual: None,
                    instrument: future,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    available_at: 3_u64.into(),
                    price: Decimal::from(110),
                    formula,
                }],
            }],
        )
        .unwrap();
        clearing
            .advance_with_reservations(&mut projection, &owner, &book, 3_u64.into())
            .unwrap();
        let after = value_account(
            &projection,
            &owner,
            &book,
            account,
            currency,
            &marks(3),
            3_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(after.equity_nanos, before.equity_nanos);
        assert_eq!(after.unsettled_variation_nanos, 0);
        owner
            .apply_mixed_event(
                &mut projection,
                &book,
                event(
                    6,
                    5,
                    FinancialAction::SettledBondFill {
                        position_id: "bond".into(),
                        trade_id: "bond-trade".into(),
                        quote: quote.clone(),
                        delta: Decimal::ONE,
                        commission: money(0),
                    },
                ),
                5_u64.into(),
            )
            .unwrap();
        let settled = value_account(
            &projection,
            &owner,
            &book,
            account,
            currency,
            &marks(5),
            5_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(settled.equity_nanos, before.equity_nanos);
        assert_eq!(settled.pending_bond_cash_nanos, 0);
        let at_settlement = &settled.instrument_values.as_ref().unwrap()[&bond];
        assert_eq!(at_settlement.bond_values, settled.bond_values);
        assert!(settled.bond_values_reconcile());
        assert_eq!(
            at_settlement.realized_nanos + at_settlement.unrealized_nanos,
            at_trade.realized_nanos + at_trade.unrealized_nanos
        );
        owner
            .apply_mixed_event(
                &mut projection,
                &book,
                event(
                    7,
                    6,
                    FinancialAction::PayPremium {
                        claim_id: "premium".into(),
                        instrument: option,
                    },
                ),
                6_u64.into(),
            )
            .unwrap();
        let paid = value_account(
            &projection,
            &owner,
            &book,
            account,
            currency,
            &marks(6),
            6_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(paid.equity_nanos, before.equity_nanos);
        assert_eq!(paid.premium_cash_due_nanos, 0);
        assert_eq!(
            paid.realized_nanos + paid.unrealized_nanos,
            money(125).amount_nanos
        );
    }
}

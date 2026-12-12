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

//! Sourced settled-title claims and cumulative payment transitions.
//! No assumption about a settlement calendar, floating coupon, or broker cash.

use std::collections::{BTreeMap, HashSet};

use anyhow::Context;
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;

use super::{
    ExactMoney,
    arithmetic::{allocate_ratio, quantity_add, scaled},
};
use crate::{identifiers::InstrumentId, types::Currency};

/// Coupon or dividend entitlement. Rights survive subsequent sale of the instrument.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
pub enum RightKind {
    Coupon,
    Dividend,
}

/// One sourced, signed movement of settled title; a sell is a negative movement.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TitleMovement {
    pub title_id: String,
    pub position_id: String,
    pub quantity: Decimal,
    pub acquired_basis_nanos: i128,
    pub trade_at: UnixNanos,
    pub settled_at: UnixNanos,
}

/// Explicit, independently sourced per-unit ACI before and after the ex boundary.
/// The caller authenticates these values against their published terms.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CouponAccrual {
    pub date: jiff::civil::Date,
    pub attached_per_unit: Decimal,
    pub ex_per_unit: Decimal,
}

/// Complete publication required to detach a right. Empty funding is explicit zero.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Entitlement {
    pub claim_id: String,
    pub instrument: InstrumentId,
    pub kind: RightKind,
    pub terms_id: String,
    /// For coupons, the prior attached-ACI terms before the ex revision.
    pub attached_terms_id: Option<String>,
    pub accrual: Option<CouponAccrual>,
    pub record_at: UnixNanos,
    pub ex_at: UnixNanos,
    pub payment_at: UnixNanos,
    pub title_complete_through: UnixNanos,
    pub calendar_id: String,
    pub titles: Vec<TitleMovement>,
    pub amount_per_unit: Option<Decimal>,
    pub unavailable_reason: Option<String>,
    pub funding: Vec<ExactMoney>,
}

/// Cumulative payment facts, never a second posting of already recognized cash.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ClaimPayment {
    pub claim_id: String,
    pub instrument: InstrumentId,
    pub kind: RightKind,
    pub total: i128,
    pub paid: i128,
    pub tax: i128,
    pub final_payment: bool,
    pub supersedes: Option<String>,
    pub funding: Vec<ExactMoney>,
}

/// Retained detached claim, separate from the position and cash.
#[derive(Clone, Debug, PartialEq)]
pub struct FinancialClaim {
    instrument: InstrumentId,
    kind: RightKind,
    currency: Currency,
    quantity: Decimal,
    total: Option<i128>,
    original_basis: i128,
    outstanding_basis: i128,
    paid: i128,
    tax: i128,
    realized: i128,
    settled: bool,
    payment_at: UnixNanos,
    last_effective: UnixNanos,
    last_available: UnixNanos,
    last_payment: Option<String>,
    unavailable_reason: Option<String>,
    funding: Vec<ExactMoney>,
}

fn identity(value: &str) -> bool {
    !value.is_empty() && value.len() <= 512 && value.trim() == value
}

fn funding(values: &[ExactMoney], settled: bool) -> anyhow::Result<()> {
    let mut currencies = HashSet::new();

    for v in values {
        anyhow::ensure!(
            v.amount_nanos >= 0 && currencies.insert(v.currency),
            "invalid funding requirement"
        );
        anyhow::ensure!(
            !settled || v.amount_nanos == 0,
            "settled claim retains funding"
        );
    }
    Ok(())
}

pub(super) fn title_totals(
    e: &Entitlement,
    increment: Decimal,
    at: UnixNanos,
) -> anyhow::Result<BTreeMap<String, (Decimal, i128)>> {
    anyhow::ensure!(
        identity(&e.claim_id) && identity(&e.calendar_id),
        "invalid claim/calendar identity"
    );
    anyhow::ensure!(
        e.record_at.max(e.ex_at) <= at
            && at <= e.payment_at
            && e.title_complete_through >= e.record_at,
        "incomplete title coverage or invalid chronology"
    );
    anyhow::ensure!(increment > Decimal::ZERO, "invalid quantity increment");
    let mut seen = HashSet::new();
    let mut totals: BTreeMap<String, (Decimal, i128)> = BTreeMap::new();

    for row in &e.titles {
        anyhow::ensure!(
            identity(&row.title_id)
                && identity(&row.position_id)
                && seen.insert(row.title_id.as_str()),
            "invalid or duplicate title identity"
        );
        anyhow::ensure!(row.trade_at <= row.settled_at, "settlement precedes trade");
        anyhow::ensure!(
            e.kind == RightKind::Coupon || row.acquired_basis_nanos == 0,
            "dividend cannot detach acquisition basis"
        );
        scaled(&[row.quantity], &[increment], 0)?;
        if row.settled_at <= e.record_at && row.trade_at < e.ex_at {
            let item = totals.entry(row.position_id.clone()).or_default();
            item.0 = quantity_add(item.0, row.quantity)?;
            item.1 = item
                .1
                .checked_add(row.acquired_basis_nanos)
                .context("title basis overflow")?;
        }
    }
    Ok(totals)
}

impl FinancialClaim {
    pub(super) fn detach(
        e: &Entitlement,
        currency: Currency,
        totals: &BTreeMap<String, (Decimal, i128)>,
        at: UnixNanos,
        available: UnixNanos,
    ) -> anyhow::Result<Self> {
        funding(&e.funding, false)?;
        anyhow::ensure!(
            e.amount_per_unit.is_none() == e.unavailable_reason.is_some(),
            "right availability reason mismatch"
        );

        if let Some(reason) = &e.unavailable_reason {
            anyhow::ensure!(identity(reason), "invalid unavailable reason");
        }
        let mut quantity = Decimal::ZERO;
        let mut basis = 0_i128;

        for (q, b) in totals.values() {
            quantity = quantity_add(quantity, *q)?;
            basis = basis.checked_add(*b).context("claim basis overflow")?;
        }
        let total = e
            .amount_per_unit
            .map(|amount| {
                anyhow::ensure!(amount >= Decimal::ZERO, "negative right per unit");
                scaled(&[amount, quantity], &[], 9)
            })
            .transpose()?;
        Ok(Self {
            instrument: e.instrument,
            kind: e.kind,
            currency,
            quantity,
            total,
            original_basis: basis,
            outstanding_basis: basis,
            paid: 0,
            tax: 0,
            realized: 0,
            settled: false,
            payment_at: e.payment_at,
            last_effective: at,
            last_available: available,
            last_payment: None,
            unavailable_reason: e.unavailable_reason.clone(),
            funding: e.funding.clone(),
        })
    }

    #[must_use]
    pub const fn kind(&self) -> RightKind {
        self.kind
    }

    #[must_use]
    pub const fn instrument(&self) -> InstrumentId {
        self.instrument
    }

    #[must_use]
    pub const fn quantity(&self) -> Decimal {
        self.quantity
    }
    #[must_use]
    pub const fn currency(&self) -> Currency {
        self.currency
    }
    #[must_use]
    pub fn outstanding(&self) -> Option<i128> {
        self.total.map(|t| t - self.paid)
    }
    #[must_use]
    pub const fn original_basis(&self) -> i128 {
        self.original_basis
    }
    #[must_use]
    pub const fn outstanding_basis(&self) -> i128 {
        self.outstanding_basis
    }
    #[must_use]
    pub const fn realized(&self) -> i128 {
        self.realized
    }
    #[must_use]
    pub const fn settled(&self) -> bool {
        self.settled
    }
    #[must_use]
    pub fn unavailable_reason(&self) -> Option<&str> {
        self.unavailable_reason.as_deref()
    }
    #[must_use]
    pub fn funding(&self) -> &[ExactMoney] {
        &self.funding
    }

    pub(super) fn payment(
        &self,
        p: &ClaimPayment,
        id: &str,
        at: UnixNanos,
        available: UnixNanos,
    ) -> anyhow::Result<(Self, ExactMoney)> {
        anyhow::ensure!(
            p.instrument == self.instrument && p.kind == self.kind,
            "payment right mismatch"
        );
        anyhow::ensure!(
            at >= self.payment_at && at >= self.last_effective && available >= self.last_available,
            "payment chronology mismatch"
        );
        anyhow::ensure!(
            p.paid.unsigned_abs() <= p.total.unsigned_abs()
                && (p.paid == 0 || p.paid.signum() == p.total.signum()),
            "payment exceeds signed right"
        );
        anyhow::ensure!(
            p.total == 0
                || (!self.quantity.is_zero() && (p.total < 0) == self.quantity.is_sign_negative()),
            "entitlement sign mismatch"
        );
        anyhow::ensure!(
            p.tax >= 0 && (!p.final_payment || p.paid == p.total),
            "invalid tax/final payment"
        );
        funding(&p.funding, p.final_payment)?;
        if let Some(prior) = &p.supersedes {
            anyhow::ensure!(
                self.last_payment.as_ref() == Some(prior),
                "correction predecessor mismatch"
            );
        } else {
            anyhow::ensure!(
                !self.settled
                    && p.paid.unsigned_abs() >= self.paid.unsigned_abs()
                    && (self.paid == 0 || self.paid.signum() == p.paid.signum())
                    && p.tax >= self.tax,
                "payment reversal requires correction"
            );
            anyhow::ensure!(
                self.total.is_none_or(|t| t == p.total),
                "total change requires correction"
            );
        }
        let released = if p.final_payment {
            self.original_basis
        } else if p.total == 0 {
            0
        } else {
            allocate_ratio(
                self.original_basis,
                p.paid.unsigned_abs(),
                p.total.unsigned_abs(),
            )?
        };
        let net = p.paid.checked_sub(p.tax).context("net cash overflow")?;
        let old_net = self
            .paid
            .checked_sub(self.tax)
            .context("old net cash overflow")?;
        let delta = net.checked_sub(old_net).context("cash delta overflow")?;
        let mut next = self.clone();
        next.total = Some(p.total);
        next.paid = p.paid;
        next.tax = p.tax;
        next.outstanding_basis = self
            .original_basis
            .checked_sub(released)
            .context("basis overflow")?;
        next.realized = net
            .checked_sub(released)
            .context("claim realized overflow")?;
        next.settled = p.final_payment;
        next.last_effective = at;
        next.last_available = available;
        next.last_payment = Some(id.to_owned());
        next.unavailable_reason = None;
        next.funding.clone_from(&p.funding);
        Ok((
            next,
            ExactMoney {
                currency: self.currency,
                amount_nanos: delta,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn at(n: u64) -> UnixNanos {
        n.into()
    }

    #[rstest::rstest]
    fn cumulative_coupon_corrections_conserve_basis_and_signed_cash() {
        let instrument: InstrumentId = "TEST.MOEX".parse().unwrap();
        let currency: Currency = "RUB".parse().unwrap();

        for sign in [1_i128, -1_i128] {
            let quantity = if sign > 0 {
                Decimal::ONE
            } else {
                -Decimal::ONE
            };
            let entitlement = Entitlement {
                claim_id: "coupon".into(),
                instrument,
                kind: RightKind::Coupon,
                terms_id: "t".into(),
                attached_terms_id: None,
                accrual: None,
                record_at: at(4),
                ex_at: at(4),
                payment_at: at(10),
                title_complete_through: at(4),
                calendar_id: "calendar".into(),
                titles: vec![],
                amount_per_unit: Some(Decimal::new(11, 9)),
                unavailable_reason: None,
                funding: vec![],
            };
            let totals = BTreeMap::from([("p".to_owned(), (quantity, sign * 7))]);
            let mut claim =
                FinancialClaim::detach(&entitlement, currency, &totals, at(4), at(4)).unwrap();
            let mut cumulative_cash = 0_i128;
            let mut prior_id: Option<String> = None;
            // Payment, duplicate cumulative facts, final settlement, reversal of
            // settlement by a sourced correction, and final settlement again.
            for (index, (paid, tax, final_payment, correction, released)) in [
                (3, 0, false, false, 2),
                (3, 0, false, false, 2),
                (11, 2, true, false, 7),
                (5, 1, false, true, 3),
                (11, 1, true, false, 7),
            ]
            .into_iter()
            .enumerate()
            {
                let id = format!("payment-{index}");
                let clock = at(10 + u64::try_from(index).unwrap());
                let payment = ClaimPayment {
                    claim_id: "coupon".into(),
                    instrument,
                    kind: RightKind::Coupon,
                    total: sign * 11,
                    paid: sign * paid,
                    tax,
                    final_payment,
                    supersedes: if correction { prior_id.clone() } else { None },
                    funding: vec![],
                };

                if correction {
                    let wrong = ClaimPayment {
                        supersedes: Some("stale".into()),
                        ..payment.clone()
                    };
                    assert!(claim.payment(&wrong, &id, clock, clock).is_err());
                    let unlinked = ClaimPayment {
                        supersedes: None,
                        ..payment.clone()
                    };
                    assert!(claim.payment(&unlinked, &id, clock, clock).is_err());
                }
                let (next, delta) = claim.payment(&payment, &id, clock, clock).unwrap();
                cumulative_cash += delta.amount_nanos;
                assert_eq!(delta.currency, currency);
                if index == 1 {
                    assert_eq!(delta.amount_nanos, 0);
                }
                assert_eq!(cumulative_cash, sign * paid - tax);
                assert_eq!(next.original_basis(), sign * 7);
                assert_eq!(next.outstanding_basis(), sign * (7 - released));
                assert_eq!(next.realized(), cumulative_cash - sign * released);
                assert_eq!(next.outstanding(), Some(sign * (11 - paid)));
                assert_eq!(next.settled(), final_payment);
                claim = next;
                prior_id = Some(id);
            }
            assert_eq!(claim.outstanding_basis(), 0);
            assert_eq!(claim.realized(), sign * 4 - 1);
        }
    }

    #[rstest::rstest]
    fn title_cutoffs_and_unknown_amount() {
        let row = TitleMovement {
            title_id: "1".into(),
            position_id: "p".into(),
            quantity: Decimal::ONE,
            acquired_basis_nanos: 0,
            trade_at: at(1),
            settled_at: at(4),
        };
        let e = Entitlement {
            claim_id: "d".into(),
            instrument: "TEST.MOEX".parse().unwrap(),
            kind: RightKind::Dividend,
            terms_id: "t".into(),
            attached_terms_id: None,
            accrual: None,
            record_at: at(4),
            ex_at: at(4),
            payment_at: at(10),
            title_complete_through: at(4),
            calendar_id: "calendar".into(),
            titles: vec![
                row.clone(),
                TitleMovement {
                    title_id: "2".into(),
                    settled_at: at(5),
                    ..row.clone()
                },
                TitleMovement {
                    title_id: "3".into(),
                    trade_at: at(4),
                    ..row
                },
            ],
            amount_per_unit: None,
            unavailable_reason: Some("not published".into()),
            funding: vec![],
        };
        let totals = title_totals(&e, Decimal::ONE, at(4)).unwrap();
        let c = FinancialClaim::detach(&e, "RUB".parse().unwrap(), &totals, at(4), at(4)).unwrap();
        assert_eq!(c.quantity(), Decimal::ONE);
        assert_eq!(c.outstanding(), None);
        let p = ClaimPayment {
            claim_id: "d".into(),
            instrument: e.instrument,
            kind: e.kind,
            total: 6,
            paid: 1,
            tax: 0,
            final_payment: false,
            supersedes: None,
            funding: vec![],
        };
        let (partial, cash) = c.payment(&p, "p1", at(10), at(10)).unwrap();
        assert_eq!(cash.amount_nanos, 1);
        assert_eq!(partial.outstanding(), Some(5));
        assert!(
            partial
                .payment(&ClaimPayment { paid: 0, ..p }, "p2", at(11), at(11))
                .is_err()
        );
    }
}

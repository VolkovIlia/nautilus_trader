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

//! Explicit derivative terminal instructions; source authentication belongs to the caller.

use anyhow::Context;
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;

use super::{
    ExactMoney, FinancialPosition, MoneyTerms, PositionTreatment, QuantityUnit, QuoteConvention,
    arithmetic::{quantity_add, quantity_mul, scaled},
};
use crate::{identifiers::InstrumentId, types::Currency};

/// Underlying direction and exercise timing are explicit.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum OptionKind {
    Call,
    Put,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ExerciseStyle {
    American,
    European,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ExerciseAction {
    Exercise,
    Assignment,
    Lapse,
}

/// Delivery at the contractual strike or at a separately declared futures basis.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum DeliveryConvention {
    StrikeBasis,
    FuturesBasis,
}

/// Contract settlement mode, including the independently declared deliverable.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum SettlementMode {
    Cash,
    Security(InstrumentId),
    Currency(Currency),
}

/// Physical delivery names a distinct position cycle or a currency balance.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum DeliveryTarget {
    Position {
        position_id: String,
        instrument: InstrumentId,
        terms_id: String,
        treatment: PositionTreatment,
        expiry: Option<UnixNanos>,
    },
    Currency {
        currency: Currency,
    },
}

/// Physical delivery inputs in settlement currency, after explicit source conversion.
/// No implied currency conversion or multiplier is used.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PhysicalDelivery {
    pub target: DeliveryTarget,
    pub convention: DeliveryConvention,
    pub units_per_contract: Decimal,
    pub basis_price: Decimal,
    pub underlying_point_value: Decimal,
}

/// Independently published expiry or exercise instruction.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum TerminalContract {
    Future {
        expiry: UnixNanos,
        settlement_price: Decimal,
    },
    Option {
        kind: OptionKind,
        style: ExerciseStyle,
        action: ExerciseAction,
        decision_at: UnixNanos,
        cutoff: UnixNanos,
        strike: Decimal,
        settlement_price: Decimal,
        units_per_contract: Decimal,
        underlying_point_value: Decimal,
        exercise_fee_per_contract: Decimal,
    },
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TerminalSettlement {
    pub position_id: String,
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub authorization_id: String,
    pub settlement_at: UnixNanos,
    pub mode: SettlementMode,
    pub settlement_fee_per_contract: Decimal,
    pub contract: TerminalContract,
    pub delivery: Option<PhysicalDelivery>,
}

#[derive(Debug)]
pub(super) struct TerminalAmounts {
    pub payoff: i128,
    pub fee: i128,
    pub delivery_quantity: Option<Decimal>,
}

impl TerminalSettlement {
    pub(super) fn amounts(
        &self,
        pos: &FinancialPosition,
        terms: MoneyTerms,
        at: UnixNanos,
    ) -> anyhow::Result<TerminalAmounts> {
        anyhow::ensure!(
            !self.authorization_id.is_empty()
                && self.authorization_id.trim() == self.authorization_id,
            "missing terminal authorization"
        );
        anyhow::ensure!(
            pos.instrument() == self.instrument && !pos.quantity().is_zero(),
            "terminal position mismatch"
        );
        anyhow::ensure!(
            self.settlement_fee_per_contract >= Decimal::ZERO,
            "negative terminal fee"
        );
        let lapse = matches!(
            self.contract,
            TerminalContract::Option {
                action: ExerciseAction::Lapse,
                ..
            }
        );

        if lapse {
            anyhow::ensure!(self.delivery.is_none(), "lapse cannot deliver");
        } else {
            anyhow::ensure!(
                match (self.mode, self.delivery.as_ref().map(|d| &d.target)) {
                    (SettlementMode::Cash, None) => true,
                    (
                        SettlementMode::Security(expected),
                        Some(DeliveryTarget::Position { instrument, .. }),
                    ) => expected == *instrument,
                    (
                        SettlementMode::Currency(expected),
                        Some(DeliveryTarget::Currency { currency }),
                    ) => expected == *currency,
                    _ => false,
                },
                "delivery missing or contradicts declared contract"
            );
        }
        let q = pos.quantity();
        let mut fee = scaled(&[self.settlement_fee_per_contract, q.abs()], &[], 9)?;
        let (payoff, delivery_quantity) = match self.contract {
            TerminalContract::Future {
                expiry,
                settlement_price,
            } => {
                anyhow::ensure!(
                    matches!(pos.treatment(), PositionTreatment::Futures(_))
                        && expiry <= at
                        && at == self.settlement_at,
                    "future settlement schedule mismatch"
                );
                let value = terms
                    .consideration(settlement_price, q, QuantityUnit::Native)?
                    .amount_nanos;
                let deliver = self
                    .delivery
                    .as_ref()
                    .map(|d| quantity_mul(q, d.units_per_contract))
                    .transpose()?;
                (value, deliver)
            }
            TerminalContract::Option {
                kind,
                style,
                action,
                decision_at,
                cutoff,
                strike,
                settlement_price,
                units_per_contract,
                underlying_point_value,
                exercise_fee_per_contract,
            } => {
                anyhow::ensure!(
                    matches!(
                        pos.treatment(),
                        PositionTreatment::PremiumOption | PositionTreatment::MarginedOption(_)
                    ),
                    "option instruction requires option position"
                );
                anyhow::ensure!(
                    decision_at <= at
                        && units_per_contract > Decimal::ZERO
                        && underlying_point_value > Decimal::ZERO
                        && exercise_fee_per_contract >= Decimal::ZERO,
                    "invalid option settlement inputs"
                );

                if action == ExerciseAction::Lapse {
                    anyhow::ensure!(
                        decision_at >= cutoff
                            && at == self.settlement_at
                            && self.delivery.is_none(),
                        "lapse requires explicit final expiry without delivery"
                    );
                    return Ok(TerminalAmounts {
                        payoff: 0,
                        fee,
                        delivery_quantity: None,
                    });
                }
                anyhow::ensure!(
                    pos.opened_at() <= decision_at
                        && decision_at <= cutoff
                        && if style == ExerciseStyle::European {
                            decision_at == cutoff && at == self.settlement_at
                        } else {
                            at <= self.settlement_at
                        },
                    "exercise timing mismatch"
                );
                anyhow::ensure!(
                    (q > Decimal::ZERO && action == ExerciseAction::Exercise)
                        || (q < Decimal::ZERO && action == ExerciseAction::Assignment),
                    "exercise direction mismatch"
                );
                fee = fee
                    .checked_add(scaled(&[exercise_fee_per_contract, q.abs()], &[], 9)?)
                    .context("terminal fee overflow")?;
                let sign = if kind == OptionKind::Call {
                    Decimal::ONE
                } else {
                    -Decimal::ONE
                };
                let diff = quantity_mul(quantity_add(settlement_price, -strike)?, sign)?;
                let mut payoff_difference = diff.max(Decimal::ZERO);
                let deliver = if let Some(d) = &self.delivery {
                    anyhow::ensure!(
                        d.units_per_contract == units_per_contract
                            && d.underlying_point_value == underlying_point_value,
                        "delivery economics mismatch"
                    );

                    match d.convention {
                        DeliveryConvention::StrikeBasis => {
                            anyhow::ensure!(
                                d.basis_price == strike,
                                "delivery strike basis mismatch"
                            );
                            payoff_difference = Decimal::ZERO;
                        }
                        DeliveryConvention::FuturesBasis => {
                            anyhow::ensure!(
                                d.basis_price == settlement_price
                                    && matches!(
                                        &d.target,
                                        DeliveryTarget::Position {
                                            treatment: PositionTreatment::Futures(_),
                                            ..
                                        }
                                    ),
                                "delivery futures basis mismatch"
                            );
                            payoff_difference = diff;
                        }
                    }
                    Some(quantity_mul(quantity_mul(q, units_per_contract)?, sign)?)
                } else {
                    None
                };
                (
                    scaled(
                        &[
                            payoff_difference,
                            units_per_contract,
                            underlying_point_value,
                            q,
                        ],
                        &[],
                        9,
                    )?,
                    deliver,
                )
            }
        };

        if let Some(d) = &self.delivery {
            anyhow::ensure!(
                d.units_per_contract > Decimal::ZERO && d.underlying_point_value > Decimal::ZERO,
                "invalid physical delivery factors"
            );
        }
        Ok(TerminalAmounts {
            payoff,
            fee,
            delivery_quantity,
        })
    }
}

/// Validate the explicit underlying terms before preparing any delivery.
pub(super) fn validate_delivery(
    d: &PhysicalDelivery,
    terms: MoneyTerms,
    at: UnixNanos,
) -> anyhow::Result<()> {
    let DeliveryTarget::Position {
        treatment, expiry, ..
    } = &d.target
    else {
        anyhow::bail!("expected position delivery");
    };

    match (treatment, terms.quotation, d.convention) {
        (
            PositionTreatment::Spot,
            QuoteConvention::CurrencyPerUnit,
            DeliveryConvention::StrikeBasis,
        ) => {
            anyhow::ensure!(
                expiry.is_none()
                    && d.underlying_point_value == Decimal::ONE
                    && d.basis_price >= Decimal::ZERO,
                "invalid security delivery"
            );
        }
        (PositionTreatment::Futures(_), QuoteConvention::Points { tick_value }, _) => {
            anyhow::ensure!(
                expiry.is_some_and(|t| t > at),
                "delivered future already expired or expiry unavailable"
            );
            anyhow::ensure!(
                scaled(
                    &[d.underlying_point_value, terms.price_increment],
                    &[tick_value],
                    0
                )? == 1,
                "underlying point value mismatch"
            );
        }
        _ => anyhow::bail!("unsupported underlying delivery terms"),
    }
    Ok(())
}

pub(super) fn currency_delivery(
    d: &PhysicalDelivery,
    currency: Currency,
    settlement: Currency,
    quantity: Decimal,
) -> anyhow::Result<[ExactMoney; 2]> {
    anyhow::ensure!(
        currency != settlement
            && d.convention == DeliveryConvention::StrikeBasis
            && d.underlying_point_value == Decimal::ONE
            && d.basis_price > Decimal::ZERO,
        "invalid explicit currency delivery"
    );
    let base = scaled(&[quantity], &[], 9)?;
    let cash = scaled(&[quantity, d.basis_price], &[], 9)?
        .checked_neg()
        .context("cash overflow")?;
    Ok([
        ExactMoney {
            currency,
            amount_nanos: base,
        },
        ExactMoney {
            currency: settlement,
            amount_nanos: cash,
        },
    ])
}

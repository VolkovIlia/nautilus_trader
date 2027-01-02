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

//! Dedicated historical mixed financial ledger driven by the engine clock.
//! The existing absolute margin-wallet acknowledgement protocol is reused;
//! no generic native orders or positions are fabricated.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use anyhow::Context;
use nautilus_common::{
    cache::{Cache, MixedOrderMirrorCheckpoint},
    messages::execution::{
        CancelOrder, ModifyOrder, SubmitOrder,
        bond::{BondCommandClock, BondCommandLane},
        futures::FuturesCommandLane,
    },
};
use nautilus_core::UnixNanos;
use nautilus_execution::matching_engine::bond::{
    BondDepthCheckpoint, BondReplayDepth, preview_cash_futures_liquidation,
    preview_reserved_futures_slice,
};
use nautilus_model::{
    accounts::{Account, AccountAny},
    data::{Data, InstrumentStatus, OrderBookDelta},
    enums::{InstrumentClass, OptionPremiumStyle, OrderSide, OrderStatus, OrderType, TimeInForce},
    events::{OrderEventAny, OrderInitialized},
    financial::{
        CashAuthority, CashOrderIntent, CashReason, ClearingCheckpoint, ClearingPosting,
        DatedTerms, DeliveryTarget, ExactMoney, FinancialAction, FinancialEvent, FinancialPosition,
        FinancialProjection, FinancialScope, FuturesCashMarginStatus, FuturesClearingSchedule,
        FuturesClearingSession, FuturesOrderIntent, FuturesOrderReservations, FxMarginMark,
        OptionKind, PositionTreatment, PostedOptionCash, PostedVariationMargin, PublishedBondQuote,
        QuantityUnit, QuoteConvention, RecoveryHead, RightKind, Side, TerminalSettlement,
        TermsBook, VariationFormula,
    },
    identifiers::{AccountId, ClientId, InstrumentId, StrategyId, Venue},
    instruments::{Bond, Instrument, InstrumentAny},
    orders::{Order, OrderAny, OrderList},
    types::{Currency, Money, Price},
};
use nautilus_portfolio::{
    Portfolio,
    mixed::{MixedAccountSnapshot, MixedMark, value_account, value_account_with_inventory},
    mixed_performance::MixedPerformance,
};
use nautilus_risk::engine::{DatedRiskCheckpoint, RiskEngine};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Serialize};

use super::{
    AccountAdjustmentOutcome, ExchangeContext, IsolatedFuturesWalletUpdate, SimulationModule,
    SimulationModuleResult,
    dated_bond_settlement::ScheduledBondPrincipal,
    dated_cash::DatedCashAdjustment,
    dated_dividend::DatedDividend,
    futures_order_notifications::{FuturesOrderNotification, Transition, notification},
};

// A local trigger retains the original initialization in the cache. Verify
// the transformation using the model's replay rules before admitting the limit.
fn verify_released_limit(
    order: &OrderAny,
    command: &SubmitOrder,
    at: UnixNanos,
) -> anyhow::Result<()> {
    let events = order.events_ref();
    let [
        OrderEventAny::Initialized(original),
        ..,
        OrderEventAny::Initialized(limit),
        OrderEventAny::Released(release),
    ] = events
    else {
        anyhow::bail!("missing mixed emulator release history");
    };
    anyhow::ensure!(
        original.emulation_trigger.is_some()
            && limit == &command.order_init
            && limit.order_type == OrderType::Limit
            && limit.order_list_id.is_none()
            && limit.trigger_instrument_id == Some(command.instrument_id)
            && command.ts_init <= limit.ts_init
            && limit.ts_init == at
            && release.ts_init == at
            && release.ts_event == at
            && order.account_id().is_none()
            && order.venue_order_id().is_none()
            && order.filled_qty().is_zero()
            && OrderInitialized::from(order) == *limit,
        "mixed release differs from command"
    );
    let replayed = OrderAny::from_events(events.to_vec())?;
    anyhow::ensure!(
        replayed.status() == OrderStatus::Released && OrderInitialized::from(&replayed) == *limit,
        "invalid mixed emulator transformation"
    );
    Ok(())
}

/// Explicit simulation fee assumption for one depth-backed instrument.
/// The digest identifies the configured fee policy, not a historical trade.
/// Premium options matched by this policy settle their premium immediately.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedAutoMatchPolicy {
    pub instrument: InstrumentId,
    pub at: UnixNanos,
    pub fee_per_unit: ExactMoney,
    pub source_sha256: String,
    pub max_age_ns: u64,
}

/// Published settlement economics for a single execution timestamp. The
/// executable clean price is obtained from L3, never from this publication.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedBondSettlementEvidence {
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub trade_at: UnixNanos,
    pub settlement_at: UnixNanos,
    pub available_at: UnixNanos,
    pub accrual_source_sha256: String,
    pub accrued_per_bond: Decimal,
}

impl MixedBondSettlementEvidence {
    fn quote_at(&self, at: UnixNanos, clean_percent: Decimal) -> PublishedBondQuote {
        PublishedBondQuote {
            trade_at: at,
            ..self.quote(clean_percent)
        }
    }

    pub(super) fn quote(&self, clean_percent: Decimal) -> PublishedBondQuote {
        PublishedBondQuote {
            instrument: self.instrument,
            terms_id: self.terms_id.clone(),
            trade_at: self.trade_at,
            settlement_at: self.settlement_at,
            available_at: self.available_at,
            accrual_source_sha256: self.accrual_source_sha256.clone(),
            clean_percent,
            accrued_per_bond: self.accrued_per_bond,
        }
    }
}

/// Explicit economic treatment for a native strategy command.
#[derive(Clone, Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "preserve existing public treatment constructors and serialized variants"
)]
pub enum MixedRuntimeTreatment {
    Futures(VariationFormula),
    Cash(PositionTreatment),
    Bond {
        bond: Bond,
        limit: PublishedBondQuote,
        source_sha256: String,
    },
}

pub(crate) struct MixedRuntimeInstruction<'a> {
    pub command: SubmitOrder,
    pub modification: Option<&'a ModifyOrder>,
    pub evidence: (MixedRuntimeTreatment, ExactMoney),
}

/// Published terminal settlement, not an inferred exercise decision. The
/// sequence and optimistic revision are generated by the mixed ledger owner.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedDerivativeSettlement {
    pub at: UnixNanos,
    pub available_at: UnixNanos,
    pub source_sha256: String,
    pub instruction: TerminalSettlement,
}

/// Published contract-wide cash expiry. Exercise or assignment is determined
/// from the retained position direction and the explicit exchange fixing.
/// No physical deliverable or discretionary exercise is inferred.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedCashExpiry {
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub authorization_id: String,
    pub at: UnixNanos,
    pub available_at: UnixNanos,
    pub source_sha256: String,
    pub settlement_fee_per_contract: Decimal,
    pub contract: MixedCashExpiryContract,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum MixedCashExpiryContract {
    Future {
        formula: VariationFormula,
        settlement_price: Decimal,
    },
    EuropeanOption {
        treatment: PositionTreatment,
        kind: OptionKind,
        strike: Decimal,
        settlement_price: Decimal,
        units_per_contract: Decimal,
        underlying_point_value: Decimal,
        exercise_fee_per_contract: Decimal,
    },
}

impl MixedCashExpiry {
    fn instruction(
        &self,
        id: &str,
        position: &FinancialPosition,
    ) -> anyhow::Result<TerminalSettlement> {
        use nautilus_model::financial::{
            ExerciseAction, ExerciseStyle, OptionKind, SettlementMode, TerminalContract,
        };
        let contract = match &self.contract {
            MixedCashExpiryContract::Future {
                formula,
                settlement_price,
            } => {
                anyhow::ensure!(
                    position.treatment() == PositionTreatment::Futures(*formula),
                    "expiry formula mismatch"
                );
                TerminalContract::Future {
                    expiry: self.at,
                    settlement_price: *settlement_price,
                }
            }
            MixedCashExpiryContract::EuropeanOption {
                treatment,
                kind,
                strike,
                settlement_price,
                units_per_contract,
                underlying_point_value,
                exercise_fee_per_contract,
            } => {
                anyhow::ensure!(
                    position.treatment() == *treatment,
                    "expiry option treatment mismatch"
                );
                let itm = match kind {
                    OptionKind::Call => settlement_price > strike,
                    OptionKind::Put => settlement_price < strike,
                };
                let action = if !itm {
                    ExerciseAction::Lapse
                } else if position.quantity() > Decimal::ZERO {
                    ExerciseAction::Exercise
                } else {
                    ExerciseAction::Assignment
                };
                TerminalContract::Option {
                    kind: *kind,
                    style: ExerciseStyle::European,
                    action,
                    decision_at: self.at,
                    cutoff: self.at,
                    strike: *strike,
                    settlement_price: *settlement_price,
                    units_per_contract: *units_per_contract,
                    underlying_point_value: *underlying_point_value,
                    exercise_fee_per_contract: *exercise_fee_per_contract,
                }
            }
        };
        Ok(TerminalSettlement {
            position_id: id.to_owned(),
            instrument: self.instrument,
            terms_id: self.terms_id.clone(),
            authorization_id: self.authorization_id.clone(),
            settlement_at: self.at,
            mode: SettlementMode::Cash,
            settlement_fee_per_contract: self.settlement_fee_per_contract,
            contract,
            delivery: None,
        })
    }
}

/// Explicit simulation policy for cash margin calls. Orders are canceled on
/// initial deficit; only maintenance breaches authorize forced reductions.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedMarginPolicy {
    pub at: UnixNanos,
    pub liquidate: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedMarginCall {
    pub at: UnixNanos,
    pub before_cash_nanos: i128,
    pub before_required_nanos: i128,
    pub before_maintenance_nanos: i128,
    pub canceled_orders: usize,
    pub liquidation_fills: usize,
    pub fx_liquidation_fills: usize,
    pub fx_liquidation_net_nanos: i128,
    pub deferred_bond_sales: usize,
    pub pending_bond_sale_net_nanos: i128,
    pub after_cash_nanos: i128,
    pub after_required_nanos: i128,
    pub after_maintenance_nanos: i128,
}

/// Confirmed immediate FX settlement, not a valuation mark or external
/// deposit. The evidence identifies the executed rate and actual RUB fee.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedFxConversion {
    pub id: String,
    pub at: UnixNanos,
    pub available_at: UnixNanos,
    pub source_sha256: String,
    pub foreign: ExactMoney,
    pub rub_per_unit: Decimal,
    pub commission: ExactMoney,
}

/// Explicit executable FX bid capacity for one replay boundary. This is
/// independent of valuation and haircut marks; no mark implies a trade.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedFxLiquidationBid {
    pub id: String,
    pub observed_at: UnixNanos,
    pub available_at: UnixNanos,
    pub source_sha256: String,
    pub lot: ExactMoney,
    pub capacity_lots: u64,
    pub rub_per_unit: Decimal,
    pub commission_per_lot: ExactMoney,
}

impl MixedFxLiquidationBid {
    fn validate(&self, rub: Currency) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.id.is_empty()
                && self.id.len() <= 256
                && self.id.trim() == self.id
                && !self.observed_at.is_zero()
                && self.observed_at <= self.available_at
                && self.lot.currency != rub
                && self.lot.amount_nanos > 0
                && self.capacity_lots > 0
                && self.capacity_lots <= 1_000_000_000
                && self.commission_per_lot.currency == rub
                && self.commission_per_lot.amount_nanos >= 0
                && self.source_sha256.len() == 64
                && self
                    .source_sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid mixed FX liquidation bid"
        );
        let gross = self.lot.convert_at_rate(rub, self.rub_per_unit)?;
        anyhow::ensure!(
            gross.amount_nanos > self.commission_per_lot.amount_nanos,
            "uneconomic FX bid"
        );
        native(self.lot)?;
        native(gross)?;
        native(self.commission_per_lot)?;
        Ok(())
    }
}

pub use super::dated_dividend::DividendWithholding as MixedDividendWithholding;

/// Published instrument-wide split with exact share ratio and successor terms.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedStockSplit {
    pub instrument: InstrumentId,
    pub previous_terms_id: String,
    pub terms_id: String,
    pub numerator: u64,
    pub denominator: u64,
    /// Explicit compensation per retained position at this boundary, not a quoted price.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub cash_in_lieu: BTreeMap<String, ExactMoney>,
    /// Independently sourced aggregate cash-in-lieu payment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred_payment: Option<MixedCorporatePayment>,
    pub at: UnixNanos,
    pub available_at: UnixNanos,
    pub source_sha256: String,
}

/// Confirmed acceptance of an issuer offer, with actual dirty cash at settlement.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedBondBuyback {
    pub offer_id: String,
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub position_id: String,
    pub published_at: UnixNanos,
    pub acceptance_deadline: UnixNanos,
    pub accepted_at: UnixNanos,
    /// Independent acceptance evidence visible at `accepted_at`, not settlement evidence.
    pub acceptance_source_sha256: String,
    pub settlement_at: UnixNanos,
    pub available_at: UnixNanos,
    pub source_sha256: String,
    pub quantity: Decimal,
    pub paid: ExactMoney,
    pub commission: ExactMoney,
}

/// Confirmed exchange of a whole equity position into a distinct successor.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedSecurityExchange {
    pub source_position_id: String,
    pub target_position_id: String,
    pub source: InstrumentId,
    pub target: InstrumentId,
    pub source_terms_id: String,
    pub target_terms_id: String,
    pub source_quantity: Decimal,
    pub target_quantity: Decimal,
    pub numerator: u64,
    pub denominator: u64,
    /// Actual cash and allocated historical cost basis, in the settlement currency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compensation: Option<(ExactMoney, ExactMoney)>,
    /// Independently sourced payment boundary for deferred cash compensation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred_payment: Option<MixedCorporatePayment>,
    pub at: UnixNanos,
    pub available_at: UnixNanos,
    pub source_sha256: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedCorporatePayment {
    pub at: UnixNanos,
    pub source_sha256: String,
    /// Require explicit outcomes instead of assuming full payment on the due date.
    #[serde(default)]
    pub manual_resolution: bool,
}

/// Stable origin of a corporate receivable; never a guessed cash balance.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum MixedCorporateOrigin {
    Exchange {
        source_position_id: String,
        target_position_id: String,
        at: UnixNanos,
    },
    Split {
        instrument: InstrumentId,
        terms_id: String,
        at: UnixNanos,
    },
    Principal {
        action_id: String,
        position_id: String,
        at: UnixNanos,
    },
}

impl MixedCorporateOrigin {
    fn event_id(&self, scope: &FinancialScope) -> anyhow::Result<String> {
        let (prefix, key) = match self {
            Self::Exchange {
                source_position_id,
                target_position_id,
                at,
            } => (
                "mixed-security-exchange",
                serde_json::to_vec(&(scope, source_position_id, target_position_id, at))?,
            ),
            Self::Split {
                instrument,
                terms_id,
                at,
            } => (
                "mixed-stock-split",
                serde_json::to_vec(&(scope, instrument, terms_id, at))?,
            ),
            Self::Principal {
                action_id,
                position_id,
                at,
            } => (
                "mixed-principal",
                serde_json::to_vec(&(scope, action_id, position_id, at))?,
            ),
        };
        Ok(format!("{prefix}:{}", blake3::hash(&key).to_hex()))
    }

    fn at(&self) -> UnixNanos {
        match self {
            Self::Exchange { at, .. } | Self::Split { at, .. } | Self::Principal { at, .. } => *at,
        }
    }
}

/// Independently sourced outcome at a retained receivable's due boundary.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedCorporateResolution {
    pub origin: MixedCorporateOrigin,
    pub at: UnixNanos,
    pub source_sha256: String,
    pub paid: ExactMoney,
    pub written_off: ExactMoney,
    pub next_payment_at: Option<UnixNanos>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum MixedReplayAction {
    /// An independently sourced deposit, withdrawal or tax on the RUB wallet.
    CashAdjustment(DatedCashAdjustment),
    Financial(FinancialEvent),
    Reserve(FuturesOrderIntent),
    Execute {
        order_id: String,
        event: FinancialEvent,
        partial: bool,
    },
    Cancel {
        order_id: String,
        at: UnixNanos,
    },
    /// Historical L3 update with independent exchange and availability clocks.
    MarketDelta(OrderBookDelta),
    EnableAutoMatch(MixedAutoMatchPolicy),
    /// Use L3 deltas supplied through the standard engine data stream for this
    /// instrument. Incompatible with scheduled deltas and checkpoint recovery.
    EnableCatalogMatch(MixedAutoMatchPolicy),
    /// Published window for DAY orders, including the exclusive expiry boundary.
    DaySession {
        instrument: InstrumentId,
        opens_at: UnixNanos,
        closes_at: UnixNanos,
        available_at: UnixNanos,
        source_sha256: String,
    },
    EnableMarginControl(MixedMarginPolicy),
    BondSettlementEvidence(MixedBondSettlementEvidence),
    /// Fixed settlement economics for trades in `[evidence.trade_at, end_exclusive)`.
    /// Supply a separate window for every change in settlement, terms or accrual.
    BondSettlementWindow {
        evidence: MixedBondSettlementEvidence,
        end_exclusive: UnixNanos,
    },
    SettleDerivative(MixedDerivativeSettlement),
    CashExpiry(MixedCashExpiry),
    FxConversion(MixedFxConversion),
    FxMarginMark(FxMarginMark),
    FxLiquidationBid(MixedFxLiquidationBid),
    StockSplit(MixedStockSplit),
    /// Internal settlement generated from a deferred split.
    StockSplitPayment(MixedStockSplit),
    SecurityExchange(MixedSecurityExchange),
    /// Internal cash settlement generated from a deferred exchange.
    CorporatePayment(MixedSecurityExchange),
    CorporateResolution(MixedCorporateResolution),
    /// Published amortization or redemption with actual cash per position cycle.
    BondPrincipal(ScheduledBondPrincipal),
    /// Published reduction of nominal before actual principal settlement.
    DeferredBondPrincipal {
        principal: ScheduledBondPrincipal,
        payment: MixedCorporatePayment,
    },
    /// Internally generated payment boundary for deferred principal.
    BondPrincipalPayment {
        principal: ScheduledBondPrincipal,
        payment: MixedCorporatePayment,
    },
    BondBuyback(MixedBondBuyback),
    /// Internal title reservation boundary generated from confirmed acceptance.
    BondBuybackAcceptance(MixedBondBuyback),
    /// Coupon publication with title and basis derived from the settled journal.
    BondCoupon(super::dated_bond_settlement::ScheduledBondCoupon),
    /// Internal payment boundary derived from the coupon publication.
    BondCouponPayment(super::dated_bond_settlement::ScheduledBondCoupon),
    /// Gross equity dividend in its settlement currency with an explicit title calendar.
    Dividend(DatedDividend),
    /// A dividend with independently published, exact withholding at payment.
    DividendWithTax {
        dividend: DatedDividend,
        withholding: MixedDividendWithholding,
    },
    /// Internal payment boundary, derived at configuration time.
    DividendPayment {
        dividend: DatedDividend,
        withholding: Option<MixedDividendWithholding>,
    },
    ReserveCash(CashOrderIntent),
    MatchCash {
        order_id: String,
        event: FinancialEvent,
        max_age_ns: u64,
    },
    /// Confirmed execution must agree with the executable best level and size.
    MatchFutures {
        order_id: String,
        event: FinancialEvent,
        partial: bool,
        max_age_ns: u64,
    },
    /// Confirmed bond execution with dated settlement quote and actual fees.
    MatchBond {
        event: FinancialEvent,
        max_age_ns: u64,
    },
}
impl MixedReplayAction {
    fn bond_publication(&self) -> Option<(&MixedBondSettlementEvidence, UnixNanos)> {
        match self {
            Self::BondSettlementEvidence(evidence) => Some((
                evidence,
                evidence.trade_at.as_u64().saturating_add(1).into(),
            )),
            Self::BondSettlementWindow {
                evidence,
                end_exclusive,
            } => Some((evidence, *end_exclusive)),
            _ => None,
        }
    }

    fn at(&self) -> UnixNanos {
        match self {
            Self::CashAdjustment(cash) => cash.effective_at,
            Self::Financial(e)
            | Self::Execute { event: e, .. }
            | Self::MatchFutures { event: e, .. }
            | Self::MatchBond { event: e, .. }
            | Self::MatchCash { event: e, .. } => e.effective_at,
            Self::MarketDelta(delta) => delta.ts_init,
            Self::EnableAutoMatch(policy) | Self::EnableCatalogMatch(policy) => policy.at,
            Self::DaySession { opens_at, .. } => *opens_at,
            Self::EnableMarginControl(policy) => policy.at,
            Self::BondSettlementEvidence(evidence)
            | Self::BondSettlementWindow { evidence, .. } => evidence.trade_at,
            Self::SettleDerivative(settlement) => settlement.at,
            Self::CashExpiry(expiry) => expiry.at,
            Self::FxConversion(conversion) => conversion.at,
            Self::FxMarginMark(mark) => mark.available_at,
            Self::FxLiquidationBid(bid) => bid.available_at,
            Self::StockSplit(split) => split.at,
            Self::StockSplitPayment(split) => split
                .deferred_payment
                .as_ref()
                .map_or(split.at, |payment| payment.at),
            Self::SecurityExchange(exchange) => exchange.at,
            Self::CorporatePayment(exchange) => exchange
                .deferred_payment
                .as_ref()
                .map_or(exchange.at, |payment| payment.at),
            Self::CorporateResolution(resolution) => resolution.at,
            Self::BondPrincipal(principal) | Self::DeferredBondPrincipal { principal, .. } => {
                principal.effective_at
            }
            Self::BondPrincipalPayment { payment, .. } => payment.at,
            Self::BondBuyback(buyback) => buyback.settlement_at,
            Self::BondBuybackAcceptance(buyback) => buyback.accepted_at,
            Self::BondCoupon(coupon) => coupon.entitlement.record_at,
            Self::BondCouponPayment(coupon) => coupon.entitlement.payment_at,
            Self::Dividend(dividend) | Self::DividendWithTax { dividend, .. } => {
                dividend.detach_at()
            }
            Self::DividendPayment { dividend, .. } => dividend.payment_at,
            Self::Reserve(o) => o.at,
            Self::ReserveCash(o) => o.at,
            Self::Cancel { at, .. } => *at,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedSample {
    pub at: UnixNanos,
    pub marks: Vec<MixedMark>,
}

#[derive(Clone, Debug)]
pub struct MixedReplayConfig {
    pub venue: Venue,
    pub dataset: String,
    pub opening: ExactMoney,
    pub terms: Vec<DatedTerms>,
    pub actions: Vec<MixedReplayAction>,
    pub clearing: Vec<FuturesClearingSession>,
    pub samples: Vec<MixedSample>,
    pub max_mark_age_ns: u64,
}

/// Versioned historical input for Rust/Python clients. All nested events
/// use the native financial wire types; integer nanounits must remain exact
/// JSON integers, and opening capital is a decimal integer string.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalMixedReplayConfig {
    pub schema: String,
    pub venue: Venue,
    pub dataset: String,
    pub opening_cash_nanos: String,
    pub terms: Vec<DatedTerms>,
    #[serde(default)]
    pub actions: Vec<MixedReplayAction>,
    #[serde(default)]
    pub clearing: Vec<FuturesClearingSession>,
    pub samples: Vec<MixedSample>,
    pub max_mark_age_ns: u64,
}

impl HistoricalMixedReplayConfig {
    /// Decode the versioned RUB configuration without changing engine state.
    ///
    /// # Errors
    /// Returns an error if it encounters unsupported versions or invalid opening capital strings.
    pub fn into_config(self) -> anyhow::Result<MixedReplayConfig> {
        anyhow::ensure!(
            self.schema == "nautilus-historical-mixed-replay/v1",
            "unsupported historical mixed replay schema"
        );
        let amount_nanos = self
            .opening_cash_nanos
            .parse::<i128>()
            .context("invalid mixed opening_cash_nanos integer string")?;
        anyhow::ensure!(
            amount_nanos > 0 && amount_nanos.to_string() == self.opening_cash_nanos,
            "opening_cash_nanos must be a canonical positive integer string"
        );
        Ok(MixedReplayConfig {
            venue: self.venue,
            dataset: self.dataset,
            opening: ExactMoney {
                currency: "RUB".parse()?,
                amount_nanos,
            },
            terms: self.terms,
            actions: self.actions,
            clearing: self.clearing,
            samples: self.samples,
            max_mark_age_ns: self.max_mark_age_ns,
        })
    }
}

/// The native economic treatment of a strategy instrument is explicit, never
/// inferred from its symbol or from the fee policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MixedStrategyInstrumentTreatment {
    Stock,
    PremiumOption,
    MarginedOption(VariationFormula),
    Futures(VariationFormula),
    Bond,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedStrategyInstrument {
    pub instrument: InstrumentId,
    pub treatment: MixedStrategyInstrumentTreatment,
}

/// Versioned data-only configuration for native strategy dispatch. Historical
/// actions are restricted to depth, fee policies and published bond evidence.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedStrategyReplayConfig {
    pub schema: String,
    pub historical: HistoricalMixedReplayConfig,
    pub strategy_id: StrategyId,
    pub client_id: Option<ClientId>,
    pub instruments: Vec<MixedStrategyInstrument>,
}

#[derive(Debug)]
pub(crate) struct MixedStrategyEvidence {
    policies: BTreeMap<InstrumentId, (MixedStrategyInstrumentTreatment, MixedAutoMatchPolicy)>,
    bonds: BTreeMap<InstrumentId, Bond>,
    settlements: BTreeMap<(InstrumentId, UnixNanos), (UnixNanos, MixedBondSettlementEvidence)>,
}

// A native quantity increment can be one share even when orders must
// cover a full exchange lot. A dated lot cannot override the listing.
fn check_native_order_grid(definition: &InstrumentAny, terms: &DatedTerms) -> anyhow::Result<()> {
    anyhow::ensure!(
        definition.id() == terms.instrument
            && definition.settlement_currency() == terms.money.currency
            && definition.price_increment().as_decimal() == terms.money.price_increment
            && definition.size_increment().as_decimal() == terms.money.quantity_increment,
        "mixed runtime treatment or native definition mismatch"
    );

    if definition.id().venue.as_str() == "MOEX" {
        anyhow::ensure!(
            definition
                .lot_size()
                .is_some_and(|lot| lot.as_decimal() == terms.money.lot_size),
            "dated MOEX lot size differs from native definition"
        );
    }
    Ok(())
}

// A premium quote is per underlying unit on MOEX. The order and position
// quantity is in contracts, so the monetary tick must include the multiplier.
fn check_premium_option_terms(
    definition: &InstrumentAny,
    terms: &DatedTerms,
) -> anyhow::Result<()> {
    if definition.id().venue.as_str() != "MOEX" {
        return Ok(());
    }
    let money = terms.money;
    let expected = money.premium_option_tick(definition.multiplier().as_decimal())?;
    let tick = match money.quotation {
        QuoteConvention::CurrencyPerUnit => money.price_increment,
        QuoteConvention::Points { tick_value } => tick_value,
        _ => anyhow::bail!("invalid premium option quotation"),
    };
    anyhow::ensure!(
        tick == expected
            && definition
                .lot_size()
                .is_some_and(|lot| lot.as_decimal() == money.lot_size)
            && definition.size_increment().as_decimal() == money.quantity_increment
            && definition.price_increment().as_decimal() == money.price_increment,
        "premium option monetary tick or grid differs from native contract"
    );
    Ok(())
}

impl MixedStrategyReplayConfig {
    pub(crate) fn catalog_instruments(&self) -> BTreeSet<InstrumentId> {
        self.historical
            .actions
            .iter()
            .filter_map(|action| match action {
                MixedReplayAction::EnableCatalogMatch(policy) => Some(policy.instrument),
                _ => None,
            })
            .collect()
    }

    pub(crate) fn build(
        self,
        definitions: &[InstrumentAny],
    ) -> anyhow::Result<(MixedReplayConfig, MixedStrategyEvidence)> {
        anyhow::ensure!(
            self.schema == "nautilus-mixed-strategy-replay/v1"
                && !definitions.is_empty()
                && definitions.len() <= 4096
                && definitions.len() == self.instruments.len(),
            "invalid mixed strategy replay schema or instrument inventory"
        );
        let config = self.historical.into_config()?;
        let mut fees = BTreeMap::new();
        let mut settlements = BTreeMap::new();
        let mut markets = BTreeSet::new();

        for action in &config.actions {
            if let Some((evidence, end)) = action.bond_publication() {
                anyhow::ensure!(
                    settlements
                        .insert(
                            (evidence.instrument, evidence.trade_at),
                            (end, evidence.clone())
                        )
                        .is_none(),
                    "duplicate mixed strategy bond publication"
                );
                continue;
            }

            match action {
                MixedReplayAction::MarketDelta(delta) => {
                    markets.insert(delta.instrument_id);
                }
                MixedReplayAction::EnableAutoMatch(policy)
                | MixedReplayAction::EnableCatalogMatch(policy) => {
                    if matches!(action, MixedReplayAction::EnableCatalogMatch(_)) {
                        markets.insert(policy.instrument);
                    }
                    anyhow::ensure!(
                        fees.insert(policy.instrument, policy.clone()).is_none(),
                        "duplicate mixed strategy fee policy"
                    );
                }
                MixedReplayAction::DaySession { .. }
                | MixedReplayAction::SettleDerivative(_)
                | MixedReplayAction::CashExpiry(_)
                | MixedReplayAction::EnableMarginControl(_)
                | MixedReplayAction::CashAdjustment(_)
                | MixedReplayAction::FxConversion(_)
                | MixedReplayAction::FxMarginMark(_)
                | MixedReplayAction::FxLiquidationBid(_)
                | MixedReplayAction::Dividend(_)
                | MixedReplayAction::DividendWithTax { .. }
                | MixedReplayAction::StockSplit(_)
                | MixedReplayAction::BondPrincipal(_)
                | MixedReplayAction::BondCoupon(_)
                | MixedReplayAction::BondBuyback(_)
                | MixedReplayAction::SecurityExchange(_)
                | MixedReplayAction::DeferredBondPrincipal { .. }
                | MixedReplayAction::CorporateResolution(_) => {}
                _ => anyhow::bail!(
                    "mixed strategy replay cannot contain scheduled order or fill actions"
                ),
            }
        }
        let rules: BTreeMap<_, _> = self
            .instruments
            .iter()
            .map(|rule| (rule.instrument, rule.treatment))
            .collect();
        let ids: BTreeSet<_> = definitions.iter().map(Instrument::id).collect();
        anyhow::ensure!(
            ids.len() == definitions.len()
                && rules.len() == ids.len()
                && markets == ids
                && fees.len() == ids.len(),
            "mixed strategy instruments must match depth, definitions and fee policies"
        );
        let mut policies = BTreeMap::new();
        let mut bonds = BTreeMap::new();

        for definition in definitions {
            let id = definition.id();
            let treatment = *rules.get(&id).context("missing mixed strategy treatment")?;
            let fee = fees
                .remove(&id)
                .context("missing mixed strategy fee policy")?;
            let currency = definition.settlement_currency();
            anyhow::ensure!(
                id.venue == config.venue
                    && fee.fee_per_unit.currency == currency
                    && (currency == config.opening.currency
                        || (treatment == MixedStrategyInstrumentTreatment::Stock
                            && definition.quote_currency() == currency)),
                "mixed strategy definition venue, fee or settlement currency mismatch"
            );
            let expected = match treatment {
                MixedStrategyInstrumentTreatment::Stock => InstrumentClass::Spot,
                MixedStrategyInstrumentTreatment::PremiumOption
                | MixedStrategyInstrumentTreatment::MarginedOption(_) => InstrumentClass::Option,
                MixedStrategyInstrumentTreatment::Futures(_) => InstrumentClass::Future,
                MixedStrategyInstrumentTreatment::Bond => InstrumentClass::Bond,
            };
            anyhow::ensure!(
                definition.instrument_class() == expected,
                "mixed strategy treatment differs from native definition"
            );

            match treatment {
                MixedStrategyInstrumentTreatment::PremiumOption => {
                    anyhow::ensure!(
                        definition.premium_style() == Some(OptionPremiumStyle::Upfront),
                        "premium option requires explicit upfront premium style"
                    );
                    let mut publications = config
                        .terms
                        .iter()
                        .filter(|term| term.instrument == id)
                        .peekable();
                    anyhow::ensure!(
                        publications.peek().is_some(),
                        "missing premium option terms"
                    );

                    for terms in publications {
                        check_premium_option_terms(definition, terms)?;
                    }
                }
                MixedStrategyInstrumentTreatment::MarginedOption(_) => anyhow::ensure!(
                    definition.premium_style() == Some(OptionPremiumStyle::FuturesStyle),
                    "margined option requires explicit futures-style premium"
                ),
                _ => {}
            }

            if let InstrumentAny::Bond(bond) = definition {
                anyhow::ensure!(
                    settlements.keys().any(|(instrument, _)| *instrument == id),
                    "mixed strategy bond requires published settlement evidence"
                );
                bonds.insert(id, bond.clone());
            }
            anyhow::ensure!(
                config
                    .terms
                    .iter()
                    .filter(|terms| terms.instrument == id)
                    .all(|terms| {
                        let quotation = terms.money.quotation;
                        if terms.money.currency != currency {
                            return false;
                        }
                        match treatment {
                            MixedStrategyInstrumentTreatment::Stock => {
                                matches!(quotation, QuoteConvention::CurrencyPerUnit)
                            }
                            MixedStrategyInstrumentTreatment::PremiumOption => matches!(
                                quotation,
                                QuoteConvention::CurrencyPerUnit | QuoteConvention::Points { .. }
                            ),
                            MixedStrategyInstrumentTreatment::Futures(_)
                            | MixedStrategyInstrumentTreatment::MarginedOption(_) => {
                                matches!(quotation, QuoteConvention::Points { .. })
                            }
                            MixedStrategyInstrumentTreatment::Bond => {
                                matches!(quotation, QuoteConvention::CleanPercent { .. })
                            }
                        }
                    }),
                "mixed strategy quotation differs from configured treatment"
            );
            policies.insert(id, (treatment, fee));
        }
        anyhow::ensure!(
            settlements.keys().all(|(id, _)| bonds.contains_key(id)),
            "bond settlement evidence supplied for non-bond strategy instrument"
        );

        for mark in config.clearing.iter().flat_map(|session| &session.marks) {
            anyhow::ensure!(
                matches!(rules.get(&mark.instrument),
                Some(MixedStrategyInstrumentTreatment::Futures(formula) | MixedStrategyInstrumentTreatment::MarginedOption(formula))
                    if *formula == mark.formula),
                "clearing mark differs from mixed strategy variation formula"
            );
        }
        Ok((
            config,
            MixedStrategyEvidence {
                policies,
                bonds,
                settlements,
            },
        ))
    }
}

impl MixedStrategyEvidence {
    fn order_fee(
        &self,
        id: InstrumentId,
        quantity: Decimal,
        at: UnixNanos,
    ) -> anyhow::Result<(
        &MixedStrategyInstrumentTreatment,
        &MixedAutoMatchPolicy,
        ExactMoney,
    )> {
        let (treatment, policy) = self
            .policies
            .get(&id)
            .context("unregistered mixed strategy instrument")?;
        anyhow::ensure!(policy.at <= at, "mixed strategy fee policy not yet visible");
        anyhow::ensure!(
            quantity > Decimal::ZERO && quantity.fract().is_zero(),
            "mixed strategy requires positive whole native units"
        );
        let units = whole_native_units(quantity)?;
        let fee = ExactMoney {
            currency: policy.fee_per_unit.currency,
            amount_nanos: policy
                .fee_per_unit
                .amount_nanos
                .checked_mul(units)
                .context("mixed strategy fee ceiling overflow")?,
        };
        Ok((treatment, policy, fee))
    }

    fn bond_quote(
        &self,
        id: InstrumentId,
        at: UnixNanos,
        price: Decimal,
    ) -> anyhow::Result<PublishedBondQuote> {
        let evidence = self
            .settlements
            .range(..=(id, at))
            .next_back()
            .filter(|((instrument, _), (end, _))| *instrument == id && at < *end)
            .map(|(_, (_, evidence))| evidence)
            .context("missing point-in-time bond settlement publication")?;
        anyhow::ensure!(
            evidence.available_at <= at,
            "future bond settlement publication"
        );
        Ok(evidence.quote_at(at, price))
    }

    pub(crate) fn submission(
        &self,
        command: &SubmitOrder,
        at: UnixNanos,
    ) -> anyhow::Result<(MixedRuntimeTreatment, ExactMoney)> {
        let (treatment, policy, fee) = self.order_fee(
            command.instrument_id,
            command.order_init.quantity.as_decimal(),
            at,
        )?;
        let treatment = match treatment {
            MixedStrategyInstrumentTreatment::Stock => {
                MixedRuntimeTreatment::Cash(PositionTreatment::Spot)
            }
            MixedStrategyInstrumentTreatment::PremiumOption => {
                MixedRuntimeTreatment::Cash(PositionTreatment::PremiumOption)
            }
            MixedStrategyInstrumentTreatment::MarginedOption(formula) => {
                MixedRuntimeTreatment::Cash(PositionTreatment::MarginedOption(*formula))
            }
            MixedStrategyInstrumentTreatment::Futures(formula) => {
                MixedRuntimeTreatment::Futures(*formula)
            }
            MixedStrategyInstrumentTreatment::Bond => {
                let price = command
                    .order_init
                    .price
                    .context("missing bond clean limit")?
                    .as_decimal();
                MixedRuntimeTreatment::Bond {
                    bond: self
                        .bonds
                        .get(&command.instrument_id)
                        .context("missing bond definition")?
                        .clone(),
                    limit: self.bond_quote(command.instrument_id, at, price)?,
                    source_sha256: policy.source_sha256.clone(),
                }
            }
        };
        Ok((treatment, fee))
    }
}

/// Keep the same dated book and fee policies for admission and portfolio reads.
pub(crate) struct MixedStrategySource {
    pub(crate) module: Rc<DatedMixedModule>,
    pub(crate) evidence: MixedStrategyEvidence,
}

impl MixedStrategySource {
    pub(crate) fn limit_terms(
        &self,
        instrument: InstrumentId,
        price: Price,
        quantity: Decimal,
        now: UnixNanos,
    ) -> anyhow::Result<(&TermsBook, PublishedBondQuote, ExactMoney)> {
        let (_, _, fee) = self.evidence.order_fee(instrument, quantity, now)?;
        let quote = self
            .evidence
            .bond_quote(instrument, now, price.as_decimal())?;
        Ok((&self.module.book, quote, fee))
    }
}

/// Exact dedicated history; native generic position statistics are not used.
#[derive(Clone, Debug)]
pub struct MixedRunReport {
    pub account: AccountId,
    pub revision: u64,
    pub samples: Vec<MixedAccountSnapshot>,
    /// Peak required base-currency collateral at acknowledged wallet updates and
    /// portfolio observations. Unknown after recovery from a legacy checkpoint.
    pub max_committed_collateral_nanos: Option<i128>,
    pub clearing_postings: Vec<ClearingPosting>,
    pub failed: bool,
    pub cash_default_nanos: Option<i128>,
    pub margin_calls: Vec<MixedMarginCall>,
    pub complete: bool,
}

impl MixedRunReport {
    /// Completed, flow-adjusted performance. Partial/default reports keep their
    /// observations but do not claim a successful full-run statistic.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent sample scope, revisions or equity
    /// observations.
    pub fn performance(&self) -> anyhow::Result<Option<MixedPerformance>> {
        use nautilus_portfolio::mixed_performance::{EquityObservation, analyze_with_transfers};

        if !self.complete || self.failed || self.cash_default_nanos.is_some() {
            return Ok(None);
        }
        let first = self
            .samples
            .first()
            .context("missing mixed opening sample")?;
        anyhow::ensure!(
            first.revision == 0
                && self
                    .samples
                    .last()
                    .is_some_and(|sample| sample.revision == self.revision)
                && self
                    .samples
                    .iter()
                    .all(|sample| sample.account == self.account
                        && sample.bond_values_reconcile()
                        && sample.pnls_reconcile()
                        && sample.currency == first.currency)
                && self
                    .samples
                    .windows(2)
                    .all(|pair| pair[0].revision <= pair[1].revision),
            "mixed performance sample scope or revision mismatch"
        );
        let observations: Vec<_> = self
            .samples
            .iter()
            .map(|sample| EquityObservation {
                at: sample.at,
                equity_nanos: sample.equity_nanos,
            })
            .collect();
        let transfers = self
            .samples
            .iter()
            .map(|sample| sample.net_transfers_nanos.unwrap_or_default())
            .collect::<Vec<_>>();
        analyze_with_transfers(&observations, &transfers).map(Some)
    }
}

#[derive(Clone, Debug)]
struct Ledger {
    max_committed_collateral_nanos: Option<i128>,
    sessions: super::replay_sessions::ReplaySessions,
    projection: FinancialProjection,
    orders: FuturesOrderReservations,
    // Preserve the published reservation state only when a command changes it
    // at the sample clock. Later fills advance the financial revision instead.
    sampled_orders: Option<Rc<FuturesOrderReservations>>,
    clearing: FuturesClearingSchedule,
    next_action: usize,
    native_margin: Option<(Money, Money)>,
    native_foreign_locked: Vec<Money>,
    split_clocks: BTreeMap<InstrumentId, UnixNanos>,
    depth: BTreeMap<InstrumentId, BondReplayDepth>,
    auto_match: BTreeMap<InstrumentId, MixedAutoMatchPolicy>,
    bond_evidence: BTreeMap<InstrumentId, MixedBondSettlementEvidence>,
    // Submissions and replacements can become marketable between L3 updates.
    // These same-clock matches must drain before any checkpoint can be captured.
    pending_matches: BTreeSet<(UnixNanos, InstrumentId)>,
    immediate_bonds: BTreeMap<String, TimeInForce>,
    pending_depth: BTreeMap<InstrumentId, BondReplayDepth>,
    runtime_orders: BTreeMap<String, FuturesOrderIntent>,
    notifications: Vec<FuturesOrderNotification>,
    expired: BTreeSet<InstrumentId>,
    margin_policy: Option<MixedMarginPolicy>,
    margin_calls: Vec<MixedMarginCall>,
    fx_margin_clock: Option<UnixNanos>,
}

impl Ledger {
    fn observe_collateral(&mut self, required: i128) {
        if let Some(peak) = &mut self.max_committed_collateral_nanos {
            *peak = (*peak).max(required);
        }
    }
}

// The original intent retains the submitted quantity. Only the financial
// reservation shrinks as executions arrive.
fn validate_remaining_reservation(
    ledger: &Ledger,
    intent: &FuturesOrderIntent,
    leaves: Decimal,
) -> anyhow::Result<()> {
    let key = &intent.id;
    let valid = match (
        ledger.orders.order(key),
        ledger.orders.cash_order(key),
        ledger.projection.reserved_bond_order(key),
    ) {
        (Some(order), None, None) => {
            order.instrument == intent.instrument
                && order.position_id == intent.position_id
                && order.side == intent.side
                && order.quantity == leaves
                && order.limit == intent.limit
                && order.expires_at == intent.expires_at
                && order.formula == intent.formula
                && order.terms_id == intent.terms_id
        }
        (None, Some(order), None) => {
            order.instrument == intent.instrument
                && order.position_id == intent.position_id
                && order.side == intent.side
                && order.quantity == leaves
                && order.limit == intent.limit
                && order.expires_at == intent.expires_at
                && order.terms_id == intent.terms_id
        }
        (None, None, Some(order)) => {
            order.limit.instrument == intent.instrument
                && order.position_id == intent.position_id
                && order.delta
                    == if intent.side == Side::Buy {
                        leaves
                    } else {
                        -leaves
                    }
                && order.limit.clean_percent == intent.limit
                && order.expires_at == Some(intent.expires_at)
                && order.limit.terms_id == intent.terms_id
        }
        _ => false,
    };
    anyhow::ensure!(
        leaves > Decimal::ZERO && valid,
        "mixed order differs from remaining reservation"
    );
    Ok(())
}

/// Authenticated recovery material for the financial and market owners at
/// one completed simulation boundary. This is not a strategy/process image.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MixedCoreCheckpoint {
    version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_committed_collateral_nanos: Option<i128>,
    #[serde(
        default,
        skip_serializing_if = "super::replay_sessions::ReplaySessions::is_empty"
    )]
    sessions: super::replay_sessions::ReplaySessions,
    at: UnixNanos,
    config_digest: String,
    financial: Vec<u8>,
    financial_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sampled_orders: Option<(Vec<u8>, String)>,
    revision: u64,
    clearing: ClearingCheckpoint,
    depth: BTreeMap<InstrumentId, BondDepthCheckpoint>,
    next_action: usize,
    split_clocks: BTreeMap<InstrumentId, UnixNanos>,
    auto_match: BTreeMap<InstrumentId, MixedAutoMatchPolicy>,
    bond_evidence: BTreeMap<InstrumentId, MixedBondSettlementEvidence>,
    expired: BTreeSet<InstrumentId>,
    margin_policy: Option<MixedMarginPolicy>,
    fx_margin_clock: Option<UnixNanos>,
    runtime_orders: BTreeMap<String, FuturesOrderIntent>,
    notifications: Vec<FuturesOrderNotification>,
    published: usize,
    margin_calls: Vec<MixedMarginCall>,
    samples: Vec<MixedAccountSnapshot>,
    next_sample: usize,
}

/// Digest-bound native order mirror and core recovery envelope.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MixedRuntimeCheckpoint {
    version: u32,
    core: Vec<u8>,
    core_digest: String,
    revision: u64,
    at: UnixNanos,
    orders: Vec<MixedOrderMirrorCheckpoint>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    lists: Vec<OrderList>,
    #[serde(default)]
    risk: Option<DatedRiskCheckpoint>,
}

#[derive(Debug)]
struct MixedRuntimeCache {
    cache: Rc<RefCell<Cache>>,
    ids: Vec<InstrumentId>,
    risk: std::rc::Weak<RefCell<RiskEngine>>,
}

/// Local pointer to a complete scripted simulation checkpoint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MixedCoreHead {
    pub generation: u64,
    pub revision: u64,
    pub at: UnixNanos,
    pub digest: String,
    pub config_digest: String,
}

#[derive(Debug)]
struct State {
    committed: Ledger,
    pending: Option<Ledger>,
    #[cfg(unix)]
    pending_checkpoint_at: Option<UnixNanos>,
    samples: Vec<MixedAccountSnapshot>,
    failed: bool,
    cash_default_nanos: Option<i128>,
    attempted_margin_calls: Option<Vec<MixedMarginCall>>,
    next_sample: usize,
    opened: bool,
    recovered_at: Option<UnixNanos>,
}

#[derive(Debug)]
pub struct DatedMixedModule {
    venue: Venue,
    account: AccountId,
    opening: ExactMoney,
    book: TermsBook,
    actions: Vec<MixedReplayAction>,
    samples: Vec<MixedSample>,
    max_mark_age_ns: u64,
    deadlines: Vec<UnixNanos>,
    market_instruments: BTreeSet<InstrumentId>,
    catalog_instruments: BTreeSet<InstrumentId>,
    day_sessions: BTreeMap<InstrumentId, BTreeMap<UnixNanos, UnixNanos>>,
    bond_ends: BTreeMap<(InstrumentId, UnixNanos), UnixNanos>,
    expiries: BTreeMap<InstrumentId, UnixNanos>,
    initial: Ledger,
    state: RefCell<State>,
    runtime_cache: RefCell<Option<MixedRuntimeCache>>,
    portfolio: RefCell<Option<Portfolio>>,
    published: Cell<usize>,
    publishing: Cell<bool>,
    #[cfg(unix)]
    recovery: RefCell<Option<(std::path::PathBuf, Option<RecoveryHead>)>>,
    #[cfg(unix)]
    core_head: RefCell<Option<MixedCoreHead>>,
}
// Automatic matching fees are quoted per whole native unit. Reject a
// fractional slice instead of truncating it and understating the fee.
fn whole_native_units(quantity: Decimal) -> anyhow::Result<i128> {
    anyhow::ensure!(
        quantity > Decimal::ZERO && quantity.fract().is_zero(),
        "automatic matching requires positive whole native units"
    );
    quantity
        .to_i128()
        .context("automatic native quantity overflow")
}

fn native(value: ExactMoney) -> anyhow::Result<Money> {
    let decimal = Decimal::try_from_i128_with_scale(value.amount_nanos, 9)?;
    let nanos = decimal
        .mantissa()
        .checked_mul(10_i128.pow(9 - decimal.scale()))
        .context("mixed wallet nanounit overflow")?;
    anyhow::ensure!(
        nanos == value.amount_nanos,
        "inexact mixed wallet conversion"
    );
    let money = Money::from_decimal_exact(decimal, value.currency)?;
    anyhow::ensure!(money.as_decimal() == decimal, "inexact mixed wallet amount");
    Ok(money)
}
impl State {
    fn stage_command(&mut self, mut next: Ledger, at: UnixNanos) {
        if next.sampled_orders.is_none()
            && self.samples.last().is_some_and(|sample| {
                sample.at == at && sample.revision == next.projection.revision()
            })
        {
            next.sampled_orders = Some(Rc::new(self.committed.orders.clone()));
        }
        self.pending = Some(next);
        #[cfg(unix)]
        {
            self.pending_checkpoint_at = Some(at);
        }
    }

    fn new(initial: Ledger) -> Self {
        Self {
            committed: initial,
            pending: None,
            #[cfg(unix)]
            pending_checkpoint_at: None,
            samples: Vec::new(),
            failed: false,
            cash_default_nanos: None,
            attempted_margin_calls: None,
            next_sample: 0,
            opened: false,
            recovered_at: None,
        }
    }
}
impl DatedMixedModule {
    /// Build a bounded replay, preserving input order at equal timestamps.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid clocks, currency, scope, opening funds or terms.
    pub fn new(config: MixedReplayConfig) -> anyhow::Result<Self> {
        Self::build(config, false)
    }

    pub(crate) fn build(mut config: MixedReplayConfig, strategy: bool) -> anyhow::Result<Self> {
        anyhow::ensure!(
            config.opening.currency.code.as_str() == "RUB" && config.opening.amount_nanos > 0,
            "mixed replay requires positive RUB opening capital"
        );
        native(config.opening)?;
        anyhow::ensure!(
            config.actions.len() <= 100_000
                && config.samples.len() <= 10_000
                && config.terms.len() <= 100_000
                && config.clearing.len() <= 10_000
                && config
                    .samples
                    .iter()
                    .all(|sample| sample.marks.len() <= 4096),
            "mixed replay capacity exceeded"
        );
        anyhow::ensure!(
            config
                .terms
                .iter()
                .all(|terms| terms.instrument.venue == config.venue
                    && (terms.money.currency == config.opening.currency
                        || matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit))),
            "mixed replay foreign settlement is limited to cash securities"
        );
        anyhow::ensure!(
            !config.actions.iter().any(|action| matches!(
                action,
                MixedReplayAction::DividendPayment { .. }
                    | MixedReplayAction::BondCouponPayment(_)
                    | MixedReplayAction::BondBuybackAcceptance(_)
                    | MixedReplayAction::CorporatePayment(_)
                    | MixedReplayAction::StockSplitPayment(_)
                    | MixedReplayAction::BondPrincipalPayment { .. }
            )),
            "dividend payment boundaries are generated internally"
        );
        let mut dividend_ids = BTreeSet::new();
        let mut dividend_cutoffs = BTreeSet::new();
        let mut payments = Vec::new();

        for action in &config.actions {
            if let MixedReplayAction::DeferredBondPrincipal { principal, payment } = action {
                if !payment.manual_resolution {
                    payments.push(MixedReplayAction::BondPrincipalPayment {
                        principal: principal.clone(),
                        payment: payment.clone(),
                    });
                }
                continue;
            }

            if let MixedReplayAction::StockSplit(split) = action {
                if split
                    .deferred_payment
                    .as_ref()
                    .is_some_and(|p| !p.manual_resolution)
                {
                    payments.push(MixedReplayAction::StockSplitPayment(split.clone()));
                }
                continue;
            }

            if let MixedReplayAction::SecurityExchange(exchange) = action {
                if exchange
                    .deferred_payment
                    .as_ref()
                    .is_some_and(|p| !p.manual_resolution)
                {
                    payments.push(MixedReplayAction::CorporatePayment(exchange.clone()));
                }
                continue;
            }

            if let MixedReplayAction::BondBuyback(buyback) = action {
                payments.push(MixedReplayAction::BondBuybackAcceptance(buyback.clone()));
                continue;
            }

            if let MixedReplayAction::BondCoupon(coupon) = action {
                payments.push(MixedReplayAction::BondCouponPayment(coupon.clone()));
                continue;
            }
            let (dividend, withholding) = match action {
                MixedReplayAction::Dividend(dividend) => (dividend, None),
                MixedReplayAction::DividendWithTax {
                    dividend,
                    withholding,
                } => (dividend, Some(withholding.clone())),
                _ => continue,
            };
            anyhow::ensure!(
                dividend_ids.insert(dividend.claim_id.clone())
                    && dividend_cutoffs.insert((
                        dividend.instrument,
                        dividend.record_at,
                        dividend.ex_at
                    )),
                "duplicate mixed dividend publication"
            );
            payments.push(MixedReplayAction::DividendPayment {
                dividend: dividend.clone(),
                withholding,
            });
        }
        anyhow::ensure!(
            config.actions.len() + payments.len() <= 100_000,
            "mixed dividend schedule capacity exceeded"
        );
        config.actions.extend(payments);
        config.actions.sort_by_key(|action| {
            (
                action.at(),
                match action {
                    MixedReplayAction::DividendPayment { .. }
                    | MixedReplayAction::BondCouponPayment(_)
                    | MixedReplayAction::CorporatePayment(_)
                    | MixedReplayAction::StockSplitPayment(_)
                    | MixedReplayAction::BondPrincipalPayment { .. }
                    | MixedReplayAction::CorporateResolution(_) => 0,
                    MixedReplayAction::StockSplit(_)
                    | MixedReplayAction::BondPrincipal(_)
                    | MixedReplayAction::BondCoupon(_)
                    | MixedReplayAction::DeferredBondPrincipal { .. } => 1,
                    MixedReplayAction::BondBuybackAcceptance(_) => 3,
                    _ => 2,
                },
            )
        });
        config.samples.sort_by_key(|sample| sample.at);
        anyhow::ensure!(
            config
                .samples
                .windows(2)
                .all(|pair| pair[0].at < pair[1].at),
            "duplicate mixed sample clock"
        );
        let account = AccountId::from(format!("{}-001", config.venue).as_str());
        let scope = FinancialScope {
            dataset: config.dataset,
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let mut deadlines = BTreeSet::new();
        let mut market_instruments: BTreeSet<_> = config
            .actions
            .iter()
            .filter_map(|action| {
                if let MixedReplayAction::MarketDelta(delta) = action {
                    Some(delta.instrument_id)
                } else {
                    None
                }
            })
            .collect();
        let catalog_instruments: BTreeSet<_> = config
            .actions
            .iter()
            .filter_map(|action| match action {
                MixedReplayAction::EnableCatalogMatch(policy) => Some(policy.instrument),
                _ => None,
            })
            .collect();
        anyhow::ensure!(
            catalog_instruments.is_empty()
                || (strategy && market_instruments.is_disjoint(&catalog_instruments)),
            "catalog depth requires a strategy and cannot overlap scheduled depth"
        );
        market_instruments.extend(&catalog_instruments);
        anyhow::ensure!(
            market_instruments.len() <= 4096
                && market_instruments.iter().all(|id| id.venue == config.venue
                    && config.terms.iter().any(|terms| terms.instrument == *id)),
            "mixed market instrument lacks local dated terms"
        );
        let mut day_sessions: BTreeMap<InstrumentId, BTreeMap<UnixNanos, UnixNanos>> =
            BTreeMap::new();
        let mut automatic = BTreeSet::new();
        let mut bond_ends = BTreeMap::new();
        let mut terminal_publications = BTreeSet::new();
        let mut foreign_currencies = BTreeMap::new();

        for terms in &config.terms {
            if terms.money.currency != config.opening.currency {
                let currency = terms.money.currency;
                foreign_currencies.insert(currency.code.to_string(), currency);
            }
        }
        let mut cash_ids = BTreeSet::new();
        let mut fx_ids = BTreeSet::new();
        let mut fx_margin_publications = BTreeSet::new();
        let mut fx_bid_ids = BTreeSet::new();
        let run_end = config.samples.last().map(|sample| sample.at);
        let mut expiries = BTreeMap::new();
        let mut margin_policy_seen = false;

        for action in &config.actions {
            deadlines.insert(action.at());
            if let MixedReplayAction::EnableMarginControl(_) = action {
                anyhow::ensure!(!margin_policy_seen, "duplicate mixed margin control policy");
                margin_policy_seen = true;
            }

            if let MixedReplayAction::DaySession {
                instrument,
                opens_at,
                closes_at,
                available_at,
                source_sha256,
            } = action
            {
                let windows = day_sessions.entry(*instrument).or_default();
                anyhow::ensure!(
                    market_instruments.contains(instrument)
                        && !available_at.is_zero()
                        && available_at <= opens_at
                        && opens_at < closes_at
                        && run_end.is_some_and(|end| *closes_at <= end)
                        && windows
                            .last_key_value()
                            .is_none_or(|(_, prior)| prior <= opens_at)
                        && source_sha256.len() == 64
                        && source_sha256
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                    "invalid or overlapping mixed DAY session"
                );
                windows.insert(*opens_at, *closes_at);
                deadlines.insert(*closes_at);
            }

            if let MixedReplayAction::EnableAutoMatch(policy)
            | MixedReplayAction::EnableCatalogMatch(policy) = action
            {
                anyhow::ensure!(
                    market_instruments.contains(&policy.instrument)
                        && automatic.insert(policy.instrument)
                        && config
                            .terms
                            .iter()
                            .filter(|terms| terms.instrument == policy.instrument)
                            .all(|terms| terms.money.currency == policy.fee_per_unit.currency
                                && (terms.money.currency == config.opening.currency
                                    || matches!(
                                        terms.money.quotation,
                                        QuoteConvention::CurrencyPerUnit
                                    )))
                        && policy.fee_per_unit.amount_nanos >= 0
                        && policy.source_sha256.len() == 64
                        && policy
                            .source_sha256
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                    "invalid or duplicate mixed automatic matching policy"
                );
            }

            if let MixedReplayAction::FxLiquidationBid(bid) = action {
                bid.validate(config.opening.currency)?;
                anyhow::ensure!(
                    fx_bid_ids.insert(bid.id.clone()),
                    "duplicate mixed FX liquidation bid"
                );
                foreign_currencies.insert(bid.lot.currency.code.to_string(), bid.lot.currency);
            }

            if let MixedReplayAction::FxMarginMark(mark) = action {
                mark.validate(config.opening.currency)?;
                anyhow::ensure!(
                    fx_margin_publications.insert((mark.currency.code.as_str(), mark.available_at)),
                    "duplicate mixed FX collateral publication"
                );
                foreign_currencies.insert(mark.currency.code.to_string(), mark.currency);
                if run_end.is_none_or(|end| mark.valid_until <= end) {
                    deadlines.insert(mark.valid_until);
                }
            }

            if let MixedReplayAction::CashAdjustment(cash) = action {
                cash.validate()?;
                anyhow::ensure!(
                    cash_ids.insert(cash.event_id.clone()),
                    "duplicate mixed cash event"
                );
            }

            if let MixedReplayAction::FxConversion(conversion) = action {
                anyhow::ensure!(
                    !conversion.id.is_empty()
                        && conversion.id.len() <= 256
                        && conversion.id.trim() == conversion.id
                        && fx_ids.insert(conversion.id.clone())
                        && conversion.available_at == conversion.at
                        && conversion.foreign.currency != config.opening.currency
                        && conversion.foreign.amount_nanos != 0
                        && conversion.commission.currency == config.opening.currency
                        && conversion.commission.amount_nanos >= 0
                        && conversion.source_sha256.len() == 64
                        && conversion
                            .source_sha256
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                    "invalid or duplicate mixed FX execution"
                );
                let rub = conversion
                    .foreign
                    .convert_at_rate(config.opening.currency, conversion.rub_per_unit)?;
                native(conversion.foreign)?;
                native(rub)?;
                native(conversion.commission)?;
                foreign_currencies.insert(
                    conversion.foreign.currency.code.to_string(),
                    conversion.foreign.currency,
                );
            }

            if let MixedReplayAction::CashExpiry(expiry) = action {
                anyhow::ensure!(
                    expiry.instrument.venue == config.venue
                        && !expiry.available_at.is_zero()
                        && expiry.available_at <= expiry.at
                        && !expiry.authorization_id.is_empty()
                        && expiry.settlement_fee_per_contract >= Decimal::ZERO
                        && expiries.insert(expiry.instrument, expiry.at).is_none(),
                    "invalid or duplicate contract-wide expiry"
                );

                if let MixedCashExpiryContract::EuropeanOption {
                    treatment,
                    strike,
                    settlement_price,
                    units_per_contract,
                    underlying_point_value,
                    exercise_fee_per_contract,
                    ..
                } = &expiry.contract
                {
                    anyhow::ensure!(
                        matches!(
                            treatment,
                            PositionTreatment::PremiumOption | PositionTreatment::MarginedOption(_)
                        ) && *strike >= Decimal::ZERO
                            && *settlement_price >= Decimal::ZERO
                            && *units_per_contract > Decimal::ZERO
                            && *underlying_point_value > Decimal::ZERO
                            && *exercise_fee_per_contract >= Decimal::ZERO,
                        "invalid European expiry economics"
                    );
                }
            }

            if let MixedReplayAction::SettleDerivative(settlement) = action {
                let i = &settlement.instruction;
                anyhow::ensure!(
                    i.instrument.venue == config.venue
                        && !settlement.available_at.is_zero()
                        && settlement.available_at <= settlement.at
                        && settlement.at == i.settlement_at
                        && terminal_publications.insert((
                            i.instrument,
                            i.position_id.clone(),
                            i.authorization_id.clone()
                        ))
                        && !i.position_id.is_empty()
                        && !i.authorization_id.is_empty(),
                    "invalid or duplicate mixed terminal publication"
                );

                if let Some(DeliveryTarget::Currency { currency }) =
                    i.delivery.as_ref().map(|delivery| &delivery.target)
                {
                    anyhow::ensure!(
                        *currency != config.opening.currency,
                        "foreign delivery cannot target RUB"
                    );
                    foreign_currencies.insert(currency.code.to_string(), *currency);
                }
            }

            if let Some((evidence, end)) = action.bond_publication() {
                let key = (evidence.instrument, evidence.trade_at);
                // Actions are sorted by time, so only the preceding interval can overlap.
                anyhow::ensure!(
                    market_instruments.contains(&evidence.instrument)
                        && evidence.trade_at < end
                        && end <= evidence.settlement_at
                        && bond_ends
                            .range(..=key)
                            .next_back()
                            .is_none_or(|((id, _), prior)| *id != evidence.instrument
                                || *prior <= evidence.trade_at)
                        && !evidence.available_at.is_zero()
                        && evidence.available_at <= evidence.trade_at
                        && evidence.trade_at < evidence.settlement_at
                        && evidence.accrued_per_bond >= Decimal::ZERO
                        && evidence.accrual_source_sha256.len() == 64
                        && evidence
                            .accrual_source_sha256
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                    "invalid or duplicate mixed bond settlement publication"
                );
                bond_ends.insert(key, end);
            }

            if let MixedReplayAction::Reserve(order) = action {
                deadlines.insert(order.expires_at);
            }

            if let MixedReplayAction::ReserveCash(order) = action {
                anyhow::ensure!(
                    order.instrument.venue == config.venue && order.at < order.expires_at,
                    "invalid mixed cash order venue or expiry"
                );
                deadlines.insert(order.expires_at);
            }

            if let MixedReplayAction::Financial(event)
            | MixedReplayAction::Execute { event, .. }
            | MixedReplayAction::MatchFutures { event, .. }
            | MixedReplayAction::MatchBond { event, .. }
            | MixedReplayAction::MatchCash { event, .. } = action
            {
                anyhow::ensure!(
                    event.scope == scope && event.effective_at == event.available_at,
                    "mixed event scope or availability mismatch"
                );

                if let FinancialAction::ExternalCash {
                    money,
                    reason: CashReason::Transfer,
                } = &event.action
                {
                    anyhow::ensure!(
                        matches!(action, MixedReplayAction::Financial(_))
                            && money.currency == config.opening.currency
                            && money.amount_nanos != 0
                            && cash_ids.insert(event.event_id.clone()),
                        "invalid mixed transfer"
                    );
                    native(*money)?;
                }
                anyhow::ensure!(
                    !matches!(
                        &event.action,
                        FinancialAction::FxConversion { .. }
                            | FinancialAction::StockSplit { .. }
                            | FinancialAction::Principal { .. }
                            | FinancialAction::DeferredPrincipal { .. }
                            | FinancialAction::ReserveBondBuyback { .. }
                            | FinancialAction::BondBuyback { .. }
                            | FinancialAction::SecurityExchange { .. }
                            | FinancialAction::PayCorporateCompensation { .. }
                            | FinancialAction::ResolveCorporateCompensation { .. }
                    ),
                    "mixed replay requires dedicated FX and corporate schedules"
                );
            }

            if let MixedReplayAction::Reserve(order) = action {
                anyhow::ensure!(
                    order.instrument.venue == config.venue && order.at < order.expires_at,
                    "invalid mixed order venue or expiry"
                );
            }
        }
        deadlines.extend(config.clearing.iter().map(|session| session.at));
        deadlines.extend(config.samples.iter().map(|sample| sample.at));
        anyhow::ensure!(
            deadlines.len() <= 10_000 && deadlines.iter().all(|at| !at.is_zero()),
            "invalid mixed deadline inventory"
        );
        let book = TermsBook::new(config.terms)?;
        let mut splits = BTreeSet::new();
        let mut principal_ids = BTreeSet::new();
        let mut principal_cutoffs = BTreeSet::new();
        let mut coupon_ids = BTreeSet::new();
        let mut coupon_cutoffs = BTreeSet::new();
        let mut buyback_ids = BTreeSet::new();
        let mut exchange_targets = BTreeSet::new();
        let mut resolution_ids = BTreeSet::new();

        for action in &config.actions {
            match action {
                MixedReplayAction::BondCoupon(coupon) => {
                    let e = &coupon.entitlement;
                    let old = book
                        .get(
                            e.attached_terms_id
                                .as_deref()
                                .context("missing attached coupon terms")?,
                        )
                        .context("unknown attached coupon terms")?;
                    let terms = book.resolve(e.instrument, e.record_at, coupon.available_at)?;
                    let accrual = e.accrual.context("missing coupon accrual publication")?;
                    anyhow::ensure!(
                        e.instrument.venue == config.venue
                            && e.kind == RightKind::Coupon
                            && !coupon.available_at.is_zero()
                            && coupon.available_at <= e.record_at
                            && e.record_at == e.ex_at
                            && e.record_at < e.payment_at
                            && e.title_complete_through == e.record_at
                            && e.titles.is_empty()
                            && e.funding.is_empty()
                            && e.unavailable_reason.is_none()
                            && !e.claim_id.is_empty()
                            && coupon_ids.insert(e.claim_id.clone())
                            && !dividend_ids.contains(&e.claim_id)
                            && coupon_cutoffs.insert((e.instrument, e.record_at))
                            && terms.id == e.terms_id
                            && terms.source_sha256 == coupon.source_sha256
                            && terms.effective_from == e.record_at
                            && terms.supersedes.as_ref() == Some(&old.id)
                            && book.resolve(e.instrument, e.record_at, e.record_at)?.id == terms.id
                            && old.instrument == e.instrument
                            && old.available_at <= coupon.available_at
                            && old.effective_from < e.record_at
                            && old.money.currency == config.opening.currency
                            && terms.money.currency == config.opening.currency
                            && old.money.lot_size == terms.money.lot_size
                            && old.money.quantity_increment == terms.money.quantity_increment
                            && matches!((old.money.quotation, terms.money.quotation),
                            (QuoteConvention::CleanPercent { nominal: before, nominal_currency: a, .. },
                             QuoteConvention::CleanPercent { nominal: after, nominal_currency: b, .. })
                             if before == after && before > Decimal::ZERO && a == b)
                            && accrual.attached_per_unit >= accrual.ex_per_unit
                            && accrual.ex_per_unit >= Decimal::ZERO
                            && e.amount_per_unit
                                == accrual.attached_per_unit.checked_sub(accrual.ex_per_unit),
                        "invalid mixed coupon publication"
                    );
                }
                MixedReplayAction::CorporateResolution(resolution) => {
                    anyhow::ensure!(
                        resolution.origin.at() < resolution.at
                            && resolution
                                .next_payment_at
                                .is_none_or(|next| next > resolution.at)
                            && resolution.paid.currency == resolution.written_off.currency
                            && resolution.paid.amount_nanos >= 0
                            && resolution.written_off.amount_nanos >= 0
                            && resolution.source_sha256.len() == 64
                            && resolution
                                .source_sha256
                                .bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                            && resolution_ids
                                .insert((resolution.origin.event_id(&scope)?, resolution.at)),
                        "invalid or duplicate corporate resolution publication"
                    );
                    native(resolution.paid)?;
                    native(resolution.written_off)?;
                }
                MixedReplayAction::SecurityExchange(exchange) => {
                    let old = book.resolve(exchange.source, exchange.at, exchange.available_at)?;
                    let new = book.resolve(exchange.target, exchange.at, exchange.available_at)?;
                    let (quantity, residual) = FinancialPosition::stock_split_title(
                        exchange.source_quantity,
                        exchange.numerator,
                        exchange.denominator,
                        new.money.quantity_increment,
                    )?;
                    anyhow::ensure!(
                        exchange.source != exchange.target
                            && exchange.source.venue == config.venue
                            && exchange.target.venue == config.venue
                            && !exchange.available_at.is_zero()
                            && exchange.available_at <= exchange.at
                            && !exchange.source_position_id.is_empty()
                            && !exchange.target_position_id.is_empty()
                            && exchange.source_position_id != exchange.target_position_id
                            && exchange_targets.insert(exchange.target_position_id.clone())
                            && old.id == exchange.source_terms_id
                            && new.id == exchange.target_terms_id
                            && book.resolve(exchange.source, exchange.at, exchange.at)?.id
                                == old.id
                            && book.resolve(exchange.target, exchange.at, exchange.at)?.id
                                == new.id
                            && old.money.currency == new.money.currency
                            && matches!(old.money.quotation, QuoteConvention::CurrencyPerUnit)
                            && matches!(new.money.quotation, QuoteConvention::CurrencyPerUnit)
                            && !residual
                            && quantity > Decimal::ZERO
                            && quantity == exchange.target_quantity
                            && exchange.source_sha256.len() == 64
                            && exchange
                                .source_sha256
                                .bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                        "invalid mixed security exchange publication"
                    );

                    if let Some((paid, basis)) = exchange.compensation {
                        anyhow::ensure!(
                            paid.currency == old.money.currency
                                && basis.currency == old.money.currency
                                && paid.amount_nanos > 0
                                && basis.amount_nanos >= 0,
                            "invalid security exchange compensation evidence"
                        );
                        native(paid)?;
                        native(basis)?;
                    }

                    if let Some(payment) = &exchange.deferred_payment {
                        anyhow::ensure!(
                            exchange.compensation.is_some()
                                && payment.at > exchange.at
                                && payment.source_sha256.len() == 64
                                && payment
                                    .source_sha256
                                    .bytes()
                                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                            "invalid deferred corporate compensation schedule"
                        );
                    }
                }
                MixedReplayAction::BondBuyback(buyback) => {
                    let terms = book.resolve(
                        buyback.instrument,
                        buyback.settlement_at,
                        buyback.available_at,
                    )?;
                    anyhow::ensure!(
                        buyback.instrument.venue == config.venue
                            && !buyback.offer_id.is_empty()
                            && buyback.offer_id.len() <= 460
                            && !buyback.position_id.is_empty()
                            && buyback_ids.insert((
                                buyback.instrument,
                                buyback.offer_id.clone(),
                                buyback.position_id.clone()
                            ))
                            && !buyback.published_at.is_zero()
                            && buyback.published_at <= buyback.accepted_at
                            && buyback.accepted_at <= buyback.acceptance_deadline
                            && buyback.acceptance_deadline <= buyback.settlement_at
                            && buyback.accepted_at < buyback.settlement_at
                            && buyback.acceptance_source_sha256.len() == 64
                            && buyback
                                .acceptance_source_sha256
                                .bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                            && book
                                .resolve(
                                    buyback.instrument,
                                    buyback.accepted_at,
                                    buyback.accepted_at
                                )?
                                .id
                                == terms.id
                            && buyback.accepted_at <= buyback.available_at
                            && buyback.available_at <= buyback.settlement_at
                            && terms.id == buyback.terms_id
                            && book
                                .resolve(
                                    buyback.instrument,
                                    buyback.settlement_at,
                                    buyback.settlement_at
                                )?
                                .id
                                == terms.id
                            && matches!(terms.money.quotation, QuoteConvention::CleanPercent { nominal, .. } if nominal > Decimal::ZERO)
                            && terms.money.currency == config.opening.currency
                            && buyback.quantity > Decimal::ZERO
                            && buyback.paid.currency == config.opening.currency
                            && buyback.paid.amount_nanos > 0
                            && buyback.commission.currency == config.opening.currency
                            && buyback.commission.amount_nanos >= 0
                            && buyback.commission.amount_nanos <= buyback.paid.amount_nanos
                            && buyback.source_sha256.len() == 64
                            && buyback
                                .source_sha256
                                .bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                        "invalid or duplicate confirmed bond buyback"
                    );
                    native(buyback.paid)?;
                    native(buyback.commission)?;
                }
                MixedReplayAction::BondPrincipal(principal)
                | MixedReplayAction::DeferredBondPrincipal { principal, .. } => {
                    let old = book
                        .get(&principal.previous_terms_id)
                        .context("missing principal predecessor")?;
                    let terms = book.resolve(
                        principal.instrument,
                        principal.effective_at,
                        principal.available_at,
                    )?;
                    anyhow::ensure!(
                        principal.instrument.venue == config.venue
                            && !principal.available_at.is_zero()
                            && principal.available_at <= principal.effective_at
                            && !principal.action_id.is_empty()
                            && principal.action_id.len() <= 460
                            && principal.action_id.trim() == principal.action_id
                            && principal_ids.insert(principal.action_id.clone())
                            && principal_cutoffs
                                .insert((principal.instrument, principal.effective_at))
                            && terms.id == principal.terms_id
                            && terms.source_sha256 == principal.source_sha256
                            && terms.effective_from == principal.effective_at
                            && terms.supersedes.as_ref() == Some(&old.id)
                            && book
                                .resolve(
                                    principal.instrument,
                                    principal.effective_at,
                                    principal.effective_at
                                )?
                                .id
                                == terms.id
                            && old.instrument == principal.instrument
                            && old.available_at <= principal.available_at
                            && old.effective_from < principal.effective_at
                            && old.money.currency == config.opening.currency
                            && terms.money.currency == config.opening.currency
                            && old.money.lot_size == terms.money.lot_size
                            && old.money.quantity_increment == terms.money.quantity_increment
                            && terms.is_bond_principal_reduction_from(old, principal.effective_at),
                        "invalid or duplicate mixed bond principal publication"
                    );
                    let mut ids = BTreeSet::new();
                    anyhow::ensure!(
                        principal.payments.len() <= 4096,
                        "principal payment inventory capacity exceeded"
                    );

                    for (id, payment) in &principal.payments {
                        anyhow::ensure!(
                            !id.is_empty()
                                && ids.insert(id)
                                && payment.currency == config.opening.currency
                                && payment.amount_nanos >= 0,
                            "invalid principal payment inventory"
                        );
                        native(*payment)?;
                    }

                    if let MixedReplayAction::DeferredBondPrincipal { payment, .. } = action {
                        anyhow::ensure!(
                            payment.at > principal.effective_at
                                && !principal.payments.is_empty()
                                && principal
                                    .payments
                                    .iter()
                                    .all(|(_, amount)| amount.amount_nanos > 0)
                                && payment.source_sha256.len() == 64
                                && payment
                                    .source_sha256
                                    .bytes()
                                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                            "invalid deferred principal payment schedule"
                        );
                    }
                }
                MixedReplayAction::StockSplit(split) => {
                    let old = book
                        .get(&split.previous_terms_id)
                        .context("missing split predecessor")?;
                    let terms = book.resolve(split.instrument, split.at, split.available_at)?;
                    anyhow::ensure!(
                        split.instrument.venue == config.venue
                            && !split.available_at.is_zero()
                            && split.available_at <= split.at
                            && split.numerator > 0
                            && split.denominator > 0
                            && split.numerator != split.denominator
                            && splits.insert((split.instrument, split.at))
                            && terms.id == split.terms_id
                            && terms.source_sha256 == split.source_sha256
                            && terms.effective_from == split.at
                            && terms.supersedes.as_ref() == Some(&split.previous_terms_id)
                            && book.resolve(split.instrument, split.at, split.at)?.id == terms.id
                            && old.instrument == split.instrument
                            && old.available_at <= split.available_at
                            && old.effective_from < split.at
                            && old.money.currency == terms.money.currency
                            && matches!(old.money.quotation, QuoteConvention::CurrencyPerUnit)
                            && matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit),
                        "invalid or duplicate mixed stock split publication"
                    );
                    anyhow::ensure!(
                        split.cash_in_lieu.len() <= 4096,
                        "stock split compensation capacity exceeded"
                    );

                    for payment in split.cash_in_lieu.values() {
                        anyhow::ensure!(
                            payment.currency == terms.money.currency && payment.amount_nanos >= 0,
                            "invalid stock split compensation currency or amount"
                        );
                        native(*payment)?;
                    }

                    if let Some(payment) = &split.deferred_payment {
                        let amount = split.cash_in_lieu.values().try_fold(
                            ExactMoney {
                                currency: terms.money.currency,
                                amount_nanos: 0,
                            },
                            |sum, money| sum.checked_add(*money),
                        )?;
                        anyhow::ensure!(
                            amount.amount_nanos > 0
                                && payment.at > split.at
                                && payment.source_sha256.len() == 64
                                && payment
                                    .source_sha256
                                    .bytes()
                                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                            "invalid deferred split compensation schedule"
                        );
                        native(amount)?;
                    }
                }
                MixedReplayAction::Dividend(dividend) => {
                    dividend.validate_mixed(config.venue, &book)?;
                }
                MixedReplayAction::DividendWithTax {
                    dividend,
                    withholding,
                } => {
                    dividend.validate_mixed(config.venue, &book)?;
                    let currency = book
                        .resolve(
                            dividend.instrument,
                            dividend.detach_at(),
                            dividend.detach_at(),
                        )?
                        .money
                        .currency;
                    withholding.validate(dividend, currency)?;
                    native(withholding.tax)?;
                }
                _ => {}
            }

            if let MixedReplayAction::CashExpiry(expiry) = action {
                let terms = book.resolve(expiry.instrument, expiry.at, expiry.available_at)?;
                anyhow::ensure!(
                    terms.id == expiry.terms_id
                        && terms.source_sha256 == expiry.source_sha256
                        && book.resolve(expiry.instrument, expiry.at, expiry.at)?.id == terms.id,
                    "expiry terms differ from visible publication"
                );

                if let MixedCashExpiryContract::Future {
                    settlement_price, ..
                } = &expiry.contract
                {
                    terms.money.consideration(
                        *settlement_price,
                        Decimal::ONE,
                        QuantityUnit::Native,
                    )?;
                }
            }

            if let MixedReplayAction::SettleDerivative(settlement) = action {
                let i = &settlement.instruction;
                let visible = book.resolve(i.instrument, settlement.at, settlement.available_at)?;
                anyhow::ensure!(
                    visible.id == i.terms_id
                        && visible.source_sha256 == settlement.source_sha256
                        && book.resolve(i.instrument, settlement.at, settlement.at)?.id
                            == visible.id,
                    "terminal settlement terms differ from visible publication"
                );
            }

            if let Some((evidence, _)) = action.bond_publication() {
                let terms = book.resolve(
                    evidence.instrument,
                    evidence.settlement_at,
                    evidence.available_at,
                )?;
                anyhow::ensure!(
                    terms.id == evidence.terms_id
                        && matches!(terms.money.quotation, QuoteConvention::CleanPercent { .. }),
                    "mixed bond settlement publication differs from visible terms"
                );
            }
        }
        anyhow::ensure!(
            coupon_cutoffs.is_disjoint(&principal_cutoffs),
            "coupon and principal require distinct terms boundaries"
        );
        anyhow::ensure!(
            foreign_currencies.len() <= 32,
            "mixed foreign wallet capacity exceeded"
        );
        let mut opening = vec![config.opening];
        opening.extend(foreign_currencies.into_values().map(|currency| ExactMoney {
            currency,
            amount_nanos: 0,
        }));
        let initial = Ledger {
            max_committed_collateral_nanos: Some(0),
            sessions: super::replay_sessions::ReplaySessions::default(),
            projection: FinancialProjection::new(
                scope.clone(),
                CashAuthority::Calculated,
                opening,
            )?,
            sampled_orders: None,
            orders: FuturesOrderReservations::new_mixed_cash(
                scope.clone(),
                config.opening.currency,
            )?,
            clearing: FuturesClearingSchedule::new(
                scope,
                config.opening.currency,
                config.clearing,
            )?,
            next_action: 0,
            native_margin: None,
            native_foreign_locked: Vec::new(),
            split_clocks: BTreeMap::new(),
            depth: market_instruments
                .iter()
                .map(|id| (*id, BondReplayDepth::new(*id)))
                .collect(),
            auto_match: BTreeMap::new(),
            bond_evidence: BTreeMap::new(),
            pending_matches: BTreeSet::new(),
            immediate_bonds: BTreeMap::new(),
            pending_depth: BTreeMap::new(),
            runtime_orders: BTreeMap::new(),
            notifications: Vec::new(),
            expired: BTreeSet::new(),
            margin_policy: None,
            margin_calls: Vec::new(),
            fx_margin_clock: None,
        };
        Ok(Self {
            venue: config.venue,
            account,
            opening: config.opening,
            book,
            actions: config.actions,
            samples: config.samples,
            max_mark_age_ns: config.max_mark_age_ns,
            deadlines: deadlines.into_iter().collect(),
            market_instruments,
            catalog_instruments,
            day_sessions,
            bond_ends,
            expiries,
            state: RefCell::new(State::new(initial.clone())),
            initial,
            runtime_cache: RefCell::new(None),
            portfolio: RefCell::new(None),
            published: Cell::new(0),
            publishing: Cell::new(false),
            #[cfg(unix)]
            recovery: RefCell::new(None),
            #[cfg(unix)]
            core_head: RefCell::new(None),
        })
    }

    /// Opt in to durable financial checkpoints for a fresh mixed replay.
    /// Complete scripted boundaries also export immutable core packages.
    /// A native strategy runtime still requires a separate recovery protocol.
    ///
    /// # Errors
    /// Returns an error if it encounters an already opened replay or a directory with an existing
    /// head.
    #[cfg(unix)]
    pub fn enable_financial_checkpoints(
        &self,
        directory: std::path::PathBuf,
    ) -> anyhow::Result<()> {
        let state = self.state.borrow();
        anyhow::ensure!(
            self.catalog_instruments.is_empty()
                && !state.opened
                && !state.failed
                && state.pending.is_none()
                && state.committed.projection.revision() == 0
                && self.recovery.borrow().is_none()
                && directory.is_dir(),
            "invalid mixed recovery configuration"
        );
        anyhow::ensure!(
            FuturesOrderReservations::read_recovery_head(&directory)?.is_none()
                && Self::read_core_head(&directory)?.is_none(),
            "mixed checkpoint directory already contains a recovery head"
        );
        *self.recovery.borrow_mut() = Some((directory, None));
        Ok(())
    }

    #[cfg(unix)]
    fn checkpoint_financial(&self, ledger: &Ledger, at: UnixNanos) -> anyhow::Result<()> {
        let mut recovery = self.recovery.borrow_mut();
        if let Some((directory, head)) = recovery.as_mut() {
            let committed = ledger.orders.commit_recovery_head(
                directory,
                &ledger.projection,
                &self.book,
                at,
                head.as_ref(),
            )?;
            *head = Some(committed);
        }
        Ok(())
    }

    // Export only complete boundaries. At a sample boundary the sample
    // callback owns publication, so acknowledgement cannot save stale metrics.
    #[cfg(unix)]
    fn checkpoint_complete_core(&self, state: &State, at: UnixNanos) -> anyhow::Result<()> {
        let recovery = self.recovery.borrow();
        let Some((directory, _)) = recovery.as_ref() else {
            return Ok(());
        };

        if self.runtime_cache.borrow().is_some()
            || !state.committed.runtime_orders.is_empty()
            || !state.committed.notifications.is_empty()
            || self
                .next_boundary(&state.committed)
                .is_some_and(|next| next <= at)
            || self
                .samples
                .get(state.next_sample)
                .is_some_and(|sample| sample.at <= at)
        {
            return Ok(());
        }
        let (bytes, digest) = self.encode_core_checkpoint(
            &state.committed,
            &state.samples,
            state.next_sample,
            self.published.get(),
            at,
        )?;
        let mut head = self.core_head.borrow_mut();
        let committed = self.commit_core_head(
            directory,
            &bytes,
            &digest,
            state.committed.projection.revision(),
            at,
            head.as_ref(),
        )?;
        *head = Some(committed);
        Ok(())
    }

    fn core_config_digest(&self) -> anyhow::Result<String> {
        let bytes = serde_json::to_vec(&(
            &self.venue,
            &self.account,
            self.opening,
            &self.actions,
            &self.samples,
            self.max_mark_age_ns,
        ))?;
        Ok(blake3::hash(&bytes).to_hex().to_string())
    }

    /// Capture the acknowledged financial, clearing and market owners at
    /// a complete boundary. The caller must retain the digest independently.
    /// This does not capture strategy state or native caches.
    ///
    /// # Errors
    /// Returns an error if it encounters unacknowledged or incomplete boundaries and oversized
    /// packages.
    pub fn capture_core_checkpoint(&self, at: UnixNanos) -> anyhow::Result<(Vec<u8>, String)> {
        anyhow::ensure!(
            self.catalog_instruments.is_empty(),
            "catalog depth requires a strategy checkpoint"
        );
        self.capture_runtime_core(at)
    }

    fn capture_runtime_core(&self, at: UnixNanos) -> anyhow::Result<(Vec<u8>, String)> {
        let state = self.state.borrow();
        let ledger = &state.committed;
        anyhow::ensure!(
            ledger.pending_depth.is_empty()
                && ledger.pending_matches.is_empty()
                && ledger.immediate_bonds.is_empty()
                && state.opened
                && !state.failed
                && state.pending.is_none()
                && !at.is_zero()
                && self.next_boundary(ledger).is_none_or(|next| next > at)
                && ledger.next_action == self.actions.partition_point(|action| action.at() <= at),
            "mixed core checkpoint requires acknowledged complete boundary"
        );
        self.encode_core_checkpoint(
            ledger,
            &state.samples,
            state.next_sample,
            self.published.get(),
            at,
        )
    }

    fn encode_core_checkpoint(
        &self,
        ledger: &Ledger,
        samples: &[MixedAccountSnapshot],
        next_sample: usize,
        published: usize,
        at: UnixNanos,
    ) -> anyhow::Result<(Vec<u8>, String)> {
        let (financial, financial_digest) =
            ledger
                .orders
                .capture_recovery_package(&ledger.projection, &self.book, at)?;
        let checkpoint = MixedCoreCheckpoint {
            max_committed_collateral_nanos: ledger.max_committed_collateral_nanos,
            version: if ledger.sessions.is_empty() { 3 } else { 4 },
            sessions: ledger.sessions.clone(),
            at,
            config_digest: self.core_config_digest()?,
            financial,
            financial_digest,
            sampled_orders: ledger
                .sampled_orders
                .as_ref()
                .filter(|_| {
                    samples.last().is_some_and(|sample| {
                        sample.at == at && sample.revision == ledger.projection.revision()
                    })
                })
                .map(|orders| orders.capture_checkpoint(&ledger.projection, &self.book, at))
                .transpose()?,
            revision: ledger.projection.revision(),
            clearing: ledger
                .clearing
                .checkpoint(&ledger.projection, &self.book, at)?,
            depth: ledger
                .depth
                .iter()
                .map(|(id, depth)| (*id, depth.checkpoint()))
                .collect(),
            next_action: ledger.next_action,
            split_clocks: ledger.split_clocks.clone(),
            auto_match: ledger.auto_match.clone(),
            bond_evidence: ledger.bond_evidence.clone(),
            expired: ledger.expired.clone(),
            margin_policy: ledger.margin_policy.clone(),
            fx_margin_clock: ledger.fx_margin_clock,
            runtime_orders: ledger.runtime_orders.clone(),
            notifications: ledger.notifications.clone(),
            published,
            margin_calls: ledger.margin_calls.clone(),
            samples: samples.to_vec(),
            next_sample,
        };
        let bytes = serde_json::to_vec(&checkpoint)?;
        anyhow::ensure!(
            bytes.len() <= 768 * 1024 * 1024,
            "mixed core checkpoint too large"
        );
        let digest = blake3::hash(&bytes).to_hex().to_string();
        Ok((bytes, digest))
    }

    /// Validate and reconstruct the core owners without mutating the running
    /// simulation. Full resume additionally requires runtime and report state.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid commitments, configuration, clocks or owner
    /// states.
    pub fn verify_core_checkpoint(
        &self,
        bytes: &[u8],
        expected_digest: &str,
        expected_revision: u64,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        self.decode_core_checkpoint(bytes, expected_digest, expected_revision, at)
            .map(|_| ())
    }

    // A transfer can fall between two valuations or between the last sample
    // and a checkpoint. Match it against both the schedule and the receipt.
    fn verify_transfers(
        &self,
        checkpoint: &MixedCoreCheckpoint,
        projection: &FinancialProjection,
    ) -> anyhow::Result<()> {
        let mut scheduled = self.actions[..checkpoint.next_action]
            .iter()
            .filter_map(|action| match action {
                MixedReplayAction::CashAdjustment(cash) => Some((
                    &cash.event_id,
                    cash.effective_at,
                    &cash.source_sha256,
                    cash.amount,
                    cash.reason,
                )),
                MixedReplayAction::Financial(event) => match &event.action {
                    FinancialAction::ExternalCash { money, reason } => Some((
                        &event.event_id,
                        event.effective_at,
                        &event.source_sha256,
                        *money,
                        *reason,
                    )),
                    _ => None,
                },
                _ => None,
            });
        let mut samples = checkpoint.samples.iter().peekable();
        let mut total: Option<i128> = None;

        for (event, receipt) in projection.committed_events() {
            let FinancialAction::ExternalCash { money, reason } = &event.action else {
                continue;
            };
            anyhow::ensure!(
                receipt.cash_applied
                    && event.effective_at == event.available_at
                    && scheduled.next()
                        == Some((
                            &event.event_id,
                            event.effective_at,
                            &event.source_sha256,
                            *money,
                            *reason
                        )),
                "restored mixed cash event differs from schedule"
            );

            if *reason != CashReason::Transfer {
                continue;
            }

            while samples
                .peek()
                .is_some_and(|sample| sample.at < event.effective_at)
            {
                let sample = samples.next().context("missing mixed sample")?;
                anyhow::ensure!(
                    sample.net_transfers_nanos == total && sample.revision < receipt.revision,
                    "restored mixed transfer sample mismatch"
                );
            }
            anyhow::ensure!(
                samples
                    .peek()
                    .is_none_or(|sample| sample.revision >= receipt.revision),
                "restored mixed transfer revision mismatch"
            );
            total = Some(
                total
                    .unwrap_or_default()
                    .checked_add(money.amount_nanos)
                    .context("mixed transfer overflow")?,
            );
        }
        anyhow::ensure!(
            scheduled.next().is_none() && samples.all(|sample| sample.net_transfers_nanos == total),
            "restored mixed transfer history mismatch"
        );
        Ok(())
    }

    fn decode_core_checkpoint(
        &self,
        bytes: &[u8],
        expected_digest: &str,
        expected_revision: u64,
        at: UnixNanos,
    ) -> anyhow::Result<(Ledger, Vec<MixedAccountSnapshot>, usize, usize)> {
        anyhow::ensure!(
            self.catalog_instruments.is_empty(),
            "catalog depth cannot resume a scheduled checkpoint"
        );
        self.decode_runtime_core(bytes, expected_digest, expected_revision, at)
    }

    fn decode_runtime_core(
        &self,
        bytes: &[u8],
        expected_digest: &str,
        expected_revision: u64,
        at: UnixNanos,
    ) -> anyhow::Result<(Ledger, Vec<MixedAccountSnapshot>, usize, usize)> {
        anyhow::ensure!(
            bytes.len() <= 768 * 1024 * 1024
                && blake3::hash(bytes).to_hex().as_str() == expected_digest,
            "mixed core checkpoint size or digest mismatch"
        );
        let checkpoint: MixedCoreCheckpoint = serde_json::from_slice(bytes)?;
        checkpoint
            .sessions
            .validate_checkpoint(at, &self.market_instruments)?;
        anyhow::ensure!(
            checkpoint.version == (if checkpoint.sessions.is_empty() { 3 } else { 4 })
                && checkpoint.at == at
                && checkpoint.revision == expected_revision
                && checkpoint.config_digest == self.core_config_digest()?
                && checkpoint.next_action
                    == self.actions.partition_point(|action| action.at() <= at)
                && checkpoint
                    .depth
                    .keys()
                    .copied()
                    .eq(self.market_instruments.iter().copied()),
            "mixed core checkpoint configuration or cursor mismatch"
        );
        anyhow::ensure!(
            checkpoint.published <= checkpoint.notifications.len()
                && checkpoint
                    .notifications
                    .iter()
                    .enumerate()
                    .all(
                        |(index, n)| u64::try_from(index).ok().and_then(|i| i.checked_add(1))
                            == Some(n.sequence)
                            && n.financial_revision <= expected_revision
                    )
                && checkpoint
                    .notifications
                    .windows(2)
                    .all(|pair| pair[0].financial_revision <= pair[1].financial_revision)
                && checkpoint
                    .runtime_orders
                    .iter()
                    .all(|(id, order)| id == &order.id && order.at <= at)
                && checkpoint.margin_calls.iter().all(|call| call.at <= at)
                && checkpoint
                    .margin_calls
                    .windows(2)
                    .all(|pair| pair[0].at <= pair[1].at)
                && checkpoint.next_sample <= self.samples.len()
                && checkpoint.samples.len() == checkpoint.next_sample.saturating_add(1)
                && checkpoint
                    .samples
                    .first()
                    .is_some_and(|sample| sample.revision == 0)
                && checkpoint
                    .samples
                    .iter()
                    .all(|sample| sample.account == self.account
                        && sample.currency == self.opening.currency
                        && sample.at <= at
                        && sample.revision <= expected_revision
                        && sample.pnls_reconcile())
                && checkpoint
                    .samples
                    .windows(2)
                    .all(|pair| pair[0].at < pair[1].at && pair[0].revision <= pair[1].revision)
                && checkpoint
                    .samples
                    .iter()
                    .skip(1)
                    .zip(&self.samples)
                    .all(|(actual, configured)| actual.at == configured.at),
            "mixed core report or notification history mismatch"
        );
        // Validate policies against the processed configuration prefix.
        // Bond evidence may have been retired by a corporate action.
        let mut policies = BTreeMap::new();
        let mut evidence = BTreeMap::new();
        let mut margin = None;

        for action in &self.actions[..checkpoint.next_action] {
            match action {
                MixedReplayAction::EnableAutoMatch(policy)
                | MixedReplayAction::EnableCatalogMatch(policy) => {
                    policies.insert(policy.instrument, policy.clone());
                }
                MixedReplayAction::BondSettlementEvidence(publication)
                | MixedReplayAction::BondSettlementWindow {
                    evidence: publication,
                    ..
                } => {
                    evidence.insert(publication.instrument, publication.clone());
                }
                MixedReplayAction::EnableMarginControl(policy) => margin = Some(policy.clone()),
                _ => {}
            }
        }
        anyhow::ensure!(
            serde_json::to_vec(&checkpoint.auto_match)? == serde_json::to_vec(&policies)?
                && serde_json::to_vec(&checkpoint.margin_policy)? == serde_json::to_vec(&margin)?
                && checkpoint
                    .split_clocks
                    .values()
                    .all(|clock| !clock.is_zero() && *clock <= at)
                && checkpoint
                    .fx_margin_clock
                    .is_none_or(|clock| !clock.is_zero() && clock <= at),
            "mixed core execution metadata mismatch"
        );

        for (id, publication) in &checkpoint.bond_evidence {
            let expected = evidence.get(id).context("unknown restored bond evidence")?;
            anyhow::ensure!(
                serde_json::to_vec(publication)? == serde_json::to_vec(expected)?,
                "restored bond evidence differs from configuration"
            );
        }
        let (projection, book, orders) = FuturesOrderReservations::restore_recovery_package(
            &checkpoint.financial,
            &checkpoint.financial_digest,
            self.initial.projection.scope(),
            expected_revision,
            at,
        )?;
        anyhow::ensure!(
            book.ordered_versions() == self.book.ordered_versions(),
            "mixed core checkpoint terms mismatch"
        );
        self.verify_transfers(&checkpoint, &projection)?;
        let sampled_orders = if let Some((bytes, digest)) = &checkpoint.sampled_orders {
            anyhow::ensure!(
                checkpoint.samples.last().is_some_and(|sample| {
                    sample.at == at && sample.revision == expected_revision
                }),
                "mixed sample reservations outside their valuation boundary"
            );
            Some(Rc::new(FuturesOrderReservations::restore_checkpoint(
                bytes,
                digest,
                &projection,
                &book,
                at,
            )?))
        } else {
            None
        };
        // A digest authenticates the bytes against the supplied reference.
        // Recompute any valuation that could become visible as current on resume.
        if let Some(last) = checkpoint.samples.last()
            && last.at == at
            && last.revision == expected_revision
        {
            let marks = checkpoint
                .next_sample
                .checked_sub(1)
                .map_or(&[][..], |index| self.samples[index].marks.as_slice());
            let mut computed = value_account_with_inventory(
                &projection,
                sampled_orders.as_deref().unwrap_or(&orders),
                &book,
                self.account,
                self.opening.currency,
                marks,
                at,
                self.max_mark_age_ns,
                self.valuation_inventory(),
            )?;
            // Older checkpoints lack one or both optional breakdowns.
            if last.bond_values.is_none() {
                computed.bond_values = None;
            }

            if let Some(rows) = &last.instrument_values {
                // Older instrument rows predate the clean/accrued split. Compare
                // every supplied component if even one issue has attribution.
                if rows.values().all(|row| row.bond_values.is_none())
                    && let Some(values) = &mut computed.instrument_values
                {
                    for row in values.values_mut() {
                        row.bond_values = None;
                    }
                }
            } else {
                computed.instrument_values = None;
            }
            anyhow::ensure!(
                &computed == last,
                "restored mixed valuation differs from ledger"
            );
        }
        let mut clearing = self.initial.clearing.clone();
        clearing.restore_checkpoint(&checkpoint.clearing, &projection, &book, at)?;
        let depth = checkpoint
            .depth
            .into_iter()
            .map(|(instrument, snapshot)| {
                Ok((
                    instrument,
                    BondReplayDepth::restore_checkpoint(snapshot, instrument, at)?,
                ))
            })
            .collect::<anyhow::Result<BTreeMap<_, _>>>()?;
        let collateral = orders.collateral(&projection, &book, at)?;
        let (initial, maintenance) = collateral.native_cash_locks()?;
        let initial = native(initial)?;
        let maintenance = native(maintenance)?;
        let native_margin =
            (!(initial.is_zero() && maintenance.is_zero())).then_some((initial, maintenance));
        let native_foreign_locked = orders
            .foreign_cash_reserves(&projection, &book, at)?
            .into_values()
            .filter(|lock| lock.amount_nanos != 0)
            .map(native)
            .collect::<anyhow::Result<Vec<_>>>()?;
        if let Some(peak) = checkpoint.max_committed_collateral_nanos {
            anyhow::ensure!(
                peak >= collateral.required.amount_nanos
                    && checkpoint
                        .samples
                        .iter()
                        .all(|sample| { peak >= sample.collateral.required.amount_nanos }),
                "mixed collateral peak below observed requirement"
            );
        }
        let ledger = Ledger {
            max_committed_collateral_nanos: checkpoint.max_committed_collateral_nanos,
            sessions: checkpoint.sessions,
            projection,
            orders,
            sampled_orders,
            clearing,
            depth,
            native_margin,
            native_foreign_locked,
            next_action: checkpoint.next_action,
            split_clocks: checkpoint.split_clocks,
            auto_match: checkpoint.auto_match,
            bond_evidence: checkpoint.bond_evidence,
            pending_matches: BTreeSet::new(),
            immediate_bonds: BTreeMap::new(),
            pending_depth: BTreeMap::new(),
            runtime_orders: checkpoint.runtime_orders,
            notifications: checkpoint.notifications,
            expired: checkpoint.expired,
            margin_policy: checkpoint.margin_policy,
            margin_calls: checkpoint.margin_calls,
            fx_margin_clock: checkpoint.fx_margin_clock,
        };
        anyhow::ensure!(
            self.next_boundary(&ledger).is_none_or(|next| next > at),
            "restored mixed core has an overdue boundary"
        );
        Ok((
            ledger,
            checkpoint.samples,
            checkpoint.next_sample,
            checkpoint.published,
        ))
    }

    pub(crate) fn checkpoint_revision(&self) -> anyhow::Result<u64> {
        Ok(self.state.try_borrow()?.committed.projection.revision())
    }

    /// Capture the core and its native order mirrors as one digest-bound
    /// package. Only fully published boundaries may be exported. Strategy
    /// memory and native account restoration remain separate responsibilities.
    ///
    /// # Errors
    /// Returns an error if it encounters incomplete boundaries, missing cache or unpublished
    /// events.
    pub fn capture_runtime_checkpoint(&self, at: UnixNanos) -> anyhow::Result<(Vec<u8>, String)> {
        let (core, core_digest) = self.capture_runtime_core(at)?;
        let state = self.state.borrow();
        anyhow::ensure!(
            self.published.get() == state.committed.notifications.len(),
            "mixed runtime has unpublished notifications"
        );
        let mirror = self.runtime_cache.borrow();
        let MixedRuntimeCache { cache, ids, risk } =
            mirror.as_ref().context("missing mixed runtime cache")?;
        let orders = cache
            .try_borrow()?
            .capture_mixed_order_mirrors(self.account, ids)?;
        let mut list_ids = BTreeSet::new();

        for mirror in &orders {
            if let Some(OrderEventAny::Initialized(init)) = mirror.events.first()
                && let Some(id) = init.order_list_id
            {
                list_ids.insert(id);
            }
        }
        let cache = cache.try_borrow()?;
        let lists = list_ids
            .into_iter()
            .map(|id| cache.try_order_list(&id).cloned())
            .collect::<Result<Vec<_>, _>>()?;
        self.validate_runtime_mirrors(&state.committed, &orders, &lists)?;
        let admitted = state
            .committed
            .notifications
            .iter()
            .filter(|n| matches!(n.event, OrderEventAny::Accepted(_)))
            .count();
        let modified = state
            .committed
            .notifications
            .iter()
            .filter(|n| matches!(n.event, OrderEventAny::Updated(_)))
            .count();
        let risk = risk.upgrade().context("missing mixed risk engine")?;
        let package = MixedRuntimeCheckpoint {
            version: 2,
            risk: Some(
                risk.try_borrow()?
                    .dated_checkpoint_with_modifications(admitted, modified)?,
            ),
            core,
            core_digest,
            revision: state.committed.projection.revision(),
            at,
            orders,
            lists,
        };
        let bytes = serde_json::to_vec(&package)?;
        anyhow::ensure!(
            bytes.len() <= 1024 * 1024 * 1024,
            "mixed runtime checkpoint too large"
        );
        let digest = blake3::hash(&bytes).to_hex().to_string();
        Ok((bytes, digest))
    }

    fn valuation_inventory(&self) -> Option<&BTreeSet<InstrumentId>> {
        self.runtime_cache
            .borrow()
            .is_some()
            .then_some(&self.market_instruments)
    }

    fn validate_runtime_mirrors(
        &self,
        ledger: &Ledger,
        mirrors: &[MixedOrderMirrorCheckpoint],
        lists: &[OrderList],
    ) -> anyhow::Result<()> {
        let mut active = BTreeSet::new();
        let mut histories = BTreeMap::new();
        let mut members = BTreeMap::new();
        let mut list_ids = BTreeSet::new();

        for list in lists {
            list.validate()?;
            anyhow::ensure!(list_ids.insert(list.id), "duplicate mixed order list");
            for (index, id) in list.client_order_ids.iter().enumerate() {
                anyhow::ensure!(
                    members.insert(*id, (list, index)).is_none(),
                    "duplicate mixed list member"
                );
            }
        }

        let mut offsets = BTreeMap::new();

        for notification in &ledger.notifications {
            if let OrderEventAny::Accepted(event) = &notification.event
                && let Some((list, index)) = members.get(&event.client_order_id)
            {
                let offset = offsets.entry(list.id).or_insert(0);
                anyhow::ensure!(
                    *offset == *index && list.ts_init <= event.ts_event,
                    "mixed order list acceptance mismatch"
                );
                *offset += 1;
            }
            histories
                .entry(notification.event.client_order_id())
                .or_insert_with(Vec::new)
                .push(&notification.event);
        }

        for mirror in mirrors {
            let order = OrderAny::from_events(mirror.events.clone())?;
            let id = order.client_order_id();
            let member = members.remove(&id);
            anyhow::ensure!(
                member.map(|(list, _)| list.id) == order.order_list_id()
                    && member.is_none_or(|(list, index)| {
                        list.strategy_id == order.strategy_id()
                            && list.instrument_id.venue == order.instrument_id().venue
                            && (index != 0 || list.instrument_id == order.instrument_id())
                            && order.init_event().ts_init <= list.ts_init
                            && mirror.position_id.is_some()
                    }),
                "mixed mirror order list mismatch"
            );
            let history = histories
                .remove(&id)
                .context("unknown or duplicate mixed order mirror")?;
            // Pending requests and local denials are absent from the financial ledger.
            // Confirmed changes must match both the command and a committed notification.
            let mut committed = history.into_iter();
            // A duplicate order in a rejected batch has one pending marker
            // and one denial per child command, all on the same mirror.
            let mut pending = ahash::AHashSet::new();
            let mut cancel = None;

            // OrderAny::from_events has verified the transformation. Local
            // trailing updates precede the financial submission and are not
            // amendments to an accepted reservation.
            let financial = if order.init_event().emulation_trigger.is_some() {
                let index = mirror
                    .events
                    .iter()
                    .position(|event| matches!(event, OrderEventAny::Released(_)))
                    .context("missing mixed local release")?;
                let [
                    OrderEventAny::Initialized(limit),
                    OrderEventAny::Released(release),
                    OrderEventAny::Submitted(submission),
                    OrderEventAny::Accepted(acceptance),
                    ..,
                ] = &mirror.events[index.saturating_sub(1)..]
                else {
                    anyhow::bail!("incomplete mixed release history");
                };
                anyhow::ensure!(
                    index >= 2
                        && limit.order_type == OrderType::Limit
                        && limit.trigger_instrument_id == Some(order.instrument_id())
                        && limit.ts_init == release.ts_init
                        && release.ts_init == submission.ts_init
                        && submission.ts_init == acceptance.ts_init
                        && mirror.events[1..index - 1].iter().all(|event| matches!(
                            event,
                            OrderEventAny::Emulated(_) | OrderEventAny::Updated(_)
                        ) && event
                            .account_id()
                            .is_none()
                            && event.venue_order_id().is_none()),
                    "invalid mixed release history"
                );
                &mirror.events[index + 1..]
            } else {
                &mirror.events[1..]
            };

            for event in financial {
                match event {
                    OrderEventAny::PendingCancel(request) => {
                        anyhow::ensure!(
                            pending.is_empty()
                                && cancel.is_none()
                                && request.causation_id.is_some(),
                            "invalid pending mixed cancellation"
                        );
                        cancel = request.causation_id;
                        continue;
                    }
                    OrderEventAny::CancelDenied(denial) => {
                        anyhow::ensure!(
                            cancel.is_some() && cancel.take() == denial.causation_id,
                            "unmatched mixed cancellation denial"
                        );
                        continue;
                    }
                    OrderEventAny::Canceled(confirmation) => {
                        // A financial action can also cancel a resting order without a request.
                        anyhow::ensure!(
                            cancel.take() == confirmation.causation_id,
                            "unmatched mixed cancellation"
                        );
                    }
                    OrderEventAny::PendingUpdate(update) => {
                        anyhow::ensure!(
                            cancel.is_none()
                                && update.causation_id.is_some_and(|id| pending.insert(id)),
                            "invalid pending mixed modification"
                        );
                        continue;
                    }
                    OrderEventAny::ModifyDenied(denial) => {
                        anyhow::ensure!(
                            denial.causation_id.is_some_and(|id| pending.remove(&id)),
                            "unmatched mixed modification denial"
                        );
                        continue;
                    }
                    OrderEventAny::Updated(update) => {
                        anyhow::ensure!(
                            pending.len() == 1
                                && update.causation_id.is_some_and(|id| pending.remove(&id)),
                            "unmatched mixed modification"
                        );
                    }
                    _ => {}
                }
                anyhow::ensure!(
                    committed.next() == Some(event),
                    "mixed runtime order history mismatch"
                );
            }
            anyhow::ensure!(
                order.account_id() == Some(self.account)
                    && self.market_instruments.contains(&order.instrument_id())
                    && committed.next().is_none()
                    && pending.is_empty()
                    && cancel.is_none(),
                "mixed runtime mirror identity or history mismatch"
            );

            if !order.is_closed() {
                let owner = FuturesCommandLane {
                    trader_id: order.trader_id(),
                    strategy_id: order.strategy_id(),
                    client_id: mirror.client_id,
                };
                let key = owner.financial_order_id(order.instrument_id(), id)?;
                let position = mirror
                    .position_id
                    .context("missing mixed mirror position")?;
                let cycle = owner.financial_position_id(order.instrument_id(), position)?;
                let intent = ledger
                    .runtime_orders
                    .get(&key)
                    .context("missing active runtime reservation")?;
                let side = match order.order_side() {
                    OrderSide::Buy => Side::Buy,
                    OrderSide::Sell => Side::Sell,
                };
                anyhow::ensure!(
                    intent.instrument == order.instrument_id()
                        && intent.position_id == cycle
                        && intent.side == side
                        && intent.quantity == order.quantity().as_decimal()
                        && order
                            .price()
                            .is_some_and(|price| price.as_decimal() == intent.limit)
                        && self.runtime_expiry(
                            order.instrument_id(),
                            order.time_in_force(),
                            order.expire_time(),
                            intent.at
                        )? == intent.expires_at
                        && matches!(
                            order.status(),
                            OrderStatus::Accepted | OrderStatus::PartiallyFilled
                        ),
                    "mixed runtime order differs from accepted intent"
                );
                validate_remaining_reservation(ledger, intent, order.leaves_qty().as_decimal())?;
                active.insert(key);
            }
        }
        anyhow::ensure!(
            members.is_empty()
                && histories.is_empty()
                && active.iter().eq(ledger.runtime_orders.keys()),
            "mixed runtime mirrors differ from recorded orders"
        );
        Ok(())
    }

    /// Verify a native runtime package without mutating either owner.
    ///
    /// # Errors
    /// Returns an error if it encounters corrupted packages and inconsistent order mirrors.
    pub fn verify_runtime_checkpoint(
        &self,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        self.decode_runtime_checkpoint(bytes, digest, revision, at)
            .map(|_| ())
    }

    fn decode_runtime_checkpoint(
        &self,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
    ) -> anyhow::Result<(
        MixedRuntimeCheckpoint,
        Ledger,
        Vec<MixedAccountSnapshot>,
        usize,
        usize,
    )> {
        anyhow::ensure!(
            bytes.len() <= 1024 * 1024 * 1024 && blake3::hash(bytes).to_hex().as_str() == digest,
            "mixed runtime checkpoint digest or size mismatch"
        );
        let package: MixedRuntimeCheckpoint = serde_json::from_slice(bytes)?;
        anyhow::ensure!(
            matches!((package.version, &package.risk), (1, None) | (2, Some(_)))
                && package.revision == revision
                && package.at == at,
            "mixed runtime checkpoint metadata mismatch"
        );
        let (ledger, samples, next_sample, published) =
            self.decode_runtime_core(&package.core, &package.core_digest, revision, at)?;
        anyhow::ensure!(
            published == ledger.notifications.len(),
            "unpublished recovered notifications"
        );
        self.validate_runtime_mirrors(&ledger, &package.orders, &package.lists)?;

        // The recovered definitions are supplied separately from the digest-bound
        // ledger. Validate working reservations before restoring the wallet.
        if self.venue.as_str() == "MOEX"
            && let Some(mirror) = self.runtime_cache.try_borrow()?.as_ref()
        {
            let cache = mirror.cache.try_borrow()?;

            for intent in ledger.runtime_orders.values() {
                let definition = cache
                    .instrument(&intent.instrument)
                    .context("missing recovered mixed definition")?;
                let terms = self
                    .book
                    .get(&intent.terms_id)
                    .context("missing recovered mixed order terms")?;
                check_native_order_grid(definition, terms)?;
            }
        }
        Ok((package, ledger, samples, next_sample, published))
    }

    /// Build the native wallet adjustment required to install an authenticated
    /// runtime checkpoint on a fresh module. This is a read-only preflight:
    /// no cache, financial owner or native account is mutated.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid packages, nonfresh modules and negative
    /// recovered cash.
    pub fn runtime_recovery_wallet(
        &self,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
    ) -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        self.runtime_recovery_statement(bytes, digest, revision, at)
            .map(|(wallet, _, _)| wallet)
    }

    pub(crate) fn runtime_recovery_statement(
        &self,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
    ) -> anyhow::Result<(
        IsolatedFuturesWalletUpdate,
        PostedVariationMargin,
        PostedOptionCash,
    )> {
        let state = self.state.try_borrow()?;
        anyhow::ensure!(
            !state.opened
                && !state.failed
                && state.pending.is_none()
                && state.committed.projection.revision() == 0,
            "mixed runtime recovery requires a fresh module"
        );
        let (_, ledger, _, _, _) = self.decode_runtime_checkpoint(bytes, digest, revision, at)?;
        let total = self.cash(&ledger)?;
        anyhow::ensure!(
            total.amount_nanos >= 0,
            "negative recovered mixed native wallet"
        );
        let (initial, maintenance) = ledger.native_margin.unwrap_or((
            Money::zero(self.opening.currency),
            Money::zero(self.opening.currency),
        ));
        let statement = ledger
            .projection
            .posted_variation_margin(self.opening.currency, at)?;
        Ok((
            IsolatedFuturesWalletUpdate {
                account: self.account,
                before_total: native(self.cash(&state.committed)?)?,
                before_foreign: self.foreign_wallets(&state.committed.projection)?,
                before_margin: state.committed.native_margin,
                before_foreign_locked: state.committed.native_foreign_locked.clone(),
                total: native(total)?,
                foreign: self.foreign_wallets(&ledger.projection)?,
                foreign_locked: ledger.native_foreign_locked.clone(),
                initial,
                maintenance,
            },
            statement,
            ledger
                .projection
                .posted_option_cash(self.opening.currency, at)?,
        ))
    }

    /// Install a verified runtime package into an isolated fresh module after
    /// the native wallet has been restored by the exchange. No old events are
    /// republished. The caller must keep the engine stopped until its clock,
    /// strategy state and scheduler have also been restored.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent native wallet or cache state and invalid
    /// packages.
    pub(crate) fn install_runtime_checkpoint(
        &self,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        let (package, ledger, samples, next_sample, published) =
            self.decode_runtime_checkpoint(bytes, digest, revision, at)?;
        let mut state = self.state.try_borrow_mut()?;
        anyhow::ensure!(
            !state.opened
                && !state.failed
                && state.pending.is_none()
                && state.committed.projection.revision() == 0
                && self.published.get() == 0,
            "mixed runtime recovery requires a fresh module"
        );
        #[cfg(unix)]
        anyhow::ensure!(
            self.recovery.borrow().is_none(),
            "fresh recovery writer required"
        );
        let mirror = self.runtime_cache.try_borrow()?;
        let MixedRuntimeCache { cache, ids, risk } =
            mirror.as_ref().context("missing mixed runtime cache")?;
        let mut cache = cache.try_borrow_mut()?;
        anyhow::ensure!(
            package
                .lists
                .iter()
                .all(|list| !cache.order_list_exists(&list.id)),
            "mixed recovery order list already exists"
        );
        {
            let account = cache
                .account_for_venue(&self.venue)
                .context("missing recovered mixed wallet")?;
            let AccountAny::Margin(margin) = &*account else {
                anyhow::bail!("expected margin account");
            };
            let currency = self.opening.currency;
            let total = native(self.cash(&ledger)?)?;
            let expected = ledger.native_margin;
            let locked = expected
                .map_or(Money::zero(currency), |(i, m)| i.max(m))
                .min(total);
            let foreign = self.foreign_wallets(&ledger.projection)?;
            anyhow::ensure!(
                margin.id() == self.account
                    && margin.margins.is_empty()
                    && margin.account_margins.len() == usize::from(expected.is_some())
                    && margin
                        .account_margin(&currency)
                        .map(|m| (m.initial, m.maintenance))
                        == expected
                    && margin.balances().len() == 1 + foreign.len()
                    && margin
                        .balance(Some(currency))
                        .is_some_and(|balance| balance.total == total
                            && balance.locked == locked
                            && balance.free.checked_add(locked) == Some(total))
                    && foreign.iter().all(|total| margin
                        .balance(Some(total.currency))
                        .is_some_and(|balance| balance.total == *total
                            && balance.locked == Self::foreign_lock(&ledger, total.currency)
                            && balance.free.checked_add(balance.locked) == Some(*total))),
                "recovered mixed wallet does not match checkpoint"
            );
        }
        let admitted: Vec<_> = ledger
            .notifications
            .iter()
            .filter_map(|n| match &n.event {
                OrderEventAny::Accepted(event) => Some(event.ts_event),
                _ => None,
            })
            .collect();
        let modified = ledger
            .notifications
            .iter()
            .filter_map(|n| match &n.event {
                OrderEventAny::Updated(event) => Some(event.ts_event),
                _ => None,
            })
            .collect::<Vec<_>>();
        let risk = risk.upgrade().context("missing mixed risk engine")?;
        risk.try_borrow_mut()?
            .restore_dated_checkpoint_with_modifications(
                package.risk.as_ref(),
                &admitted,
                &modified,
            )?;
        cache.restore_mixed_order_mirrors(self.account, ids, &package.orders)?;
        for list in package.lists {
            cache.add_order_list(list)?;
        }
        state.committed = ledger;
        state.samples = samples;
        state.next_sample = next_sample;
        state.opened = true;
        state.recovered_at = Some(at);
        self.published.set(published);
        Ok(())
    }

    /// Continue a historical, scripted replay from an authenticated core
    /// checkpoint without attaching a native account or strategy runtime.
    /// The returned bytes commit the new boundary; each call is independent
    /// and never mutates the module. Native engine resume is a separate API.
    ///
    /// # Errors
    /// Returns an error if it encounters runtime orders, missed samples, invalid checkpoints or
    /// cash defaults.
    pub fn advance_core_checkpoint(
        &self,
        bytes: &[u8],
        expected_digest: &str,
        expected_revision: u64,
        at: UnixNanos,
        next_at: UnixNanos,
    ) -> anyhow::Result<(Vec<u8>, String)> {
        anyhow::ensure!(
            self.runtime_cache.borrow().is_none() && next_at > at,
            "scripted core continuation requires an isolated forward clock"
        );
        let (ledger, mut samples, mut next_sample, published) =
            self.decode_core_checkpoint(bytes, expected_digest, expected_revision, at)?;
        anyhow::ensure!(
            ledger.runtime_orders.is_empty() && ledger.notifications.is_empty() && published == 0,
            "strategy runtime checkpoint requires native recovery"
        );
        let next_boundary = self.next_boundary(&ledger);
        let sample_at = self.samples.get(next_sample).map(|sample| sample.at);
        let due = next_boundary.into_iter().chain(sample_at).min();
        anyhow::ensure!(
            due == Some(next_at),
            "core continuation must process the next exact boundary"
        );
        let mut next = if next_boundary == Some(next_at) {
            self.stage(&ledger, next_at)?
        } else {
            ledger
        };
        anyhow::ensure!(
            self.cash(&next)?.amount_nanos >= 0,
            "mixed core continuation cash default"
        );
        let collateral = next
            .orders
            .collateral(&next.projection, &self.book, next_at)?;
        next.observe_collateral(collateral.required.amount_nanos);
        let (initial, maintenance) = collateral.native_cash_locks()?;
        let initial = native(initial)?;
        let maintenance = native(maintenance)?;
        next.native_margin =
            (!(initial.is_zero() && maintenance.is_zero())).then_some((initial, maintenance));
        next.native_foreign_locked = next
            .orders
            .foreign_cash_reserves(&next.projection, &self.book, next_at)?
            .into_values()
            .filter(|lock| lock.amount_nanos != 0)
            .map(native)
            .collect::<anyhow::Result<Vec<_>>>()?;

        if sample_at == Some(next_at) {
            let configured = &self.samples[next_sample];
            samples.push(value_account(
                &next.projection,
                &next.orders,
                &self.book,
                self.account,
                self.opening.currency,
                &configured.marks,
                next_at,
                self.max_mark_age_ns,
            )?);
            next_sample += 1;
        }
        self.encode_core_checkpoint(&next, &samples, next_sample, published, next_at)
    }

    /// Persist the complete scripted core package under its content digest.
    /// The caller must retain the returned digest and revision independently.
    /// Only a complete, acknowledged boundary is eligible for publication.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent state, an invalid directory or filesystem
    /// failures.
    #[cfg(unix)]
    pub fn persist_core_checkpoint(
        &self,
        directory: &std::path::Path,
        at: UnixNanos,
    ) -> anyhow::Result<String> {
        let (bytes, digest) = self.capture_core_checkpoint(at)?;
        Self::persist_core_bytes(directory, &bytes, &digest)?;
        Ok(digest)
    }

    #[cfg(unix)]
    fn persist_core_bytes(
        directory: &std::path::Path,
        bytes: &[u8],
        digest: &str,
    ) -> anyhow::Result<()> {
        use std::{
            fs,
            io::Write,
            os::unix::fs::OpenOptionsExt,
            sync::atomic::{AtomicU64, Ordering},
        };
        static NONCE: AtomicU64 = AtomicU64::new(0);
        let dir = fs::File::open(directory)?;
        anyhow::ensure!(
            dir.metadata()?.is_dir(),
            "mixed checkpoint destination must be a directory"
        );
        let target = directory.join(format!("{digest}.mixed-core"));
        let (temporary, mut file) = (0..128)
            .find_map(|_| {
                let path = directory.join(format!(
                    ".mixed-core-{}-{}.tmp",
                    std::process::id(),
                    NONCE.fetch_add(1, Ordering::Relaxed)
                ));

                match fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&path)
                {
                    Ok(file) => Some(Ok((path, file))),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
                    Err(e) => Some(Err(e)),
                }
            })
            .context("temporary mixed checkpoint filename exhausted")??;
        let result = (|| -> anyhow::Result<()> {
            file.write_all(bytes)?;
            file.sync_all()?;
            drop(file);

            match fs::hard_link(&temporary, &target) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    anyhow::ensure!(
                        Self::read_core_checkpoint(directory, digest)? == bytes,
                        "existing mixed checkpoint differs"
                    );
                    fs::File::open(&target)?.sync_all()?;
                }
                Err(e) => return Err(e.into()),
            }
            dir.sync_all()?;
            Ok(())
        })();
        let cleanup = fs::remove_file(&temporary);
        result?;
        cleanup?;
        dir.sync_all()?;
        Ok(())
    }

    /// Read the local complete-core pointer. An external trusted generation
    /// floor is required to detect rollback of the entire directory.
    #[cfg(unix)]
    /// # Errors
    /// Returns an error if the checkpoint head cannot be read or decoded.
    pub fn read_core_head(directory: &std::path::Path) -> anyhow::Result<Option<MixedCoreHead>> {
        use std::{fs, io::Read};
        let path = directory.join("mixed-core.head");
        match fs::symlink_metadata(&path) {
            Ok(meta) => anyhow::ensure!(
                meta.file_type().is_file() && meta.len() <= 4096,
                "invalid mixed core head file"
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        let mut bytes = Vec::new();
        fs::File::open(path)?.take(4097).read_to_end(&mut bytes)?;
        anyhow::ensure!(bytes.len() <= 4096, "mixed core head too large");
        let head: MixedCoreHead = serde_json::from_slice(&bytes)?;
        let valid = |digest: &str| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        anyhow::ensure!(
            head.generation > 0
                && !head.at.is_zero()
                && valid(&head.digest)
                && valid(&head.config_digest)
                && serde_json::to_vec(&head)? == bytes,
            "invalid mixed core head"
        );
        Ok(Some(head))
    }

    // Only the acknowledged simulation owner publishes this pointer. The
    // immutable package is synced before atomic replacement of the head.
    #[cfg(unix)]
    fn commit_core_head(
        &self,
        directory: &std::path::Path,
        bytes: &[u8],
        digest: &str,
        revision: u64,
        at: UnixNanos,
        expected: Option<&MixedCoreHead>,
    ) -> anyhow::Result<MixedCoreHead> {
        use std::{
            fs,
            io::Write,
            os::unix::fs::OpenOptionsExt,
            sync::atomic::{AtomicU64, Ordering},
        };
        static NONCE: AtomicU64 = AtomicU64::new(0);
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(directory.join("mixed-core.lock"))?;
        lock.lock()?;
        let current = Self::read_core_head(directory)?;
        anyhow::ensure!(
            current.as_ref() == expected,
            "mixed core head compare-and-swap conflict"
        );
        let config_digest = self.core_config_digest()?;

        if let Some(prior) = expected {
            anyhow::ensure!(
                prior.config_digest == config_digest
                    && prior.revision <= revision
                    && prior.at <= at,
                "regressing mixed core head"
            );

            if prior.digest == digest {
                anyhow::ensure!(
                    prior.revision == revision && prior.at == at,
                    "mixed core retry metadata mismatch"
                );
                anyhow::ensure!(
                    Self::read_core_checkpoint(directory, digest)? == bytes,
                    "mixed core retry package mismatch"
                );
                fs::File::open(directory)?.sync_all()?;
                return Ok(prior.clone());
            }
            anyhow::ensure!(prior.at < at, "conflicting complete core at same boundary");
        }
        self.verify_core_checkpoint(bytes, digest, revision, at)?;
        let generation = expected.map_or(Ok(1), |prior| {
            prior
                .generation
                .checked_add(1)
                .context("mixed core generation overflow")
        })?;
        Self::persist_core_bytes(directory, bytes, digest)?;
        let head = MixedCoreHead {
            generation,
            revision,
            at,
            digest: digest.to_owned(),
            config_digest,
        };
        let encoded = serde_json::to_vec(&head)?;
        let (temporary, mut file) = (0..128)
            .find_map(|_| {
                let path = directory.join(format!(
                    ".mixed-core-head-{}-{}.tmp",
                    std::process::id(),
                    NONCE.fetch_add(1, Ordering::Relaxed)
                ));

                match fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&path)
                {
                    Ok(file) => Some(Ok((path, file))),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
                    Err(e) => Some(Err(e)),
                }
            })
            .context("temporary mixed core head filename exhausted")??;
        let result = (|| -> anyhow::Result<()> {
            file.write_all(&encoded)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temporary, directory.join("mixed-core.head"))?;
            fs::File::open(directory)?.sync_all()?;
            Ok(())
        })();

        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result?;
        Ok(head)
    }

    /// Load the latest complete scripted package, never the potentially
    /// newer financial-only head. The supplied generation floor must come
    /// from a trusted source independent of this directory.
    ///
    /// # Errors
    /// Returns an error if it encounters missing, stale, corrupt or incompatible checkpoints.
    #[cfg(unix)]
    pub fn load_latest_core_checkpoint(
        &self,
        directory: &std::path::Path,
        minimum_generation: u64,
    ) -> anyhow::Result<(MixedCoreHead, Vec<u8>)> {
        let head = Self::read_core_head(directory)?.context("missing complete mixed core head")?;
        anyhow::ensure!(
            head.generation >= minimum_generation
                && head.config_digest == self.core_config_digest()?,
            "stale or foreign complete mixed core head"
        );
        let bytes = Self::read_core_checkpoint(directory, &head.digest)?;
        self.verify_core_checkpoint(&bytes, &head.digest, head.revision, head.at)?;
        Ok((head, bytes))
    }

    /// Advance the latest durable scripted core by exactly one pending boundary.
    /// No native runtime is attached. Concurrent continuations race only at
    /// publication: a stale writer cannot replace the winning head.
    /// Returns None when all configured events and samples are exhausted.
    /// The financial-only head is not advanced by this offline API.
    ///
    /// # Errors
    /// Returns an error if it encounters stale generations, unsupported runtime state, missed
    /// boundaries, cash defaults and persistence errors. A failed fsync after publication has an
    /// uncertain outcome; reread the head before retrying.
    #[cfg(unix)]
    pub fn resume_latest_core_step(
        &self,
        directory: &std::path::Path,
        minimum_generation: u64,
    ) -> anyhow::Result<Option<MixedCoreHead>> {
        anyhow::ensure!(
            self.runtime_cache.borrow().is_none(),
            "offline mixed recovery cannot use native runtime"
        );
        let (head, bytes) = self.load_latest_core_checkpoint(directory, minimum_generation)?;
        let (ledger, _, next_sample, published) =
            self.decode_core_checkpoint(&bytes, &head.digest, head.revision, head.at)?;
        anyhow::ensure!(
            ledger.runtime_orders.is_empty() && ledger.notifications.is_empty() && published == 0,
            "strategy runtime checkpoint requires native recovery"
        );
        let due = self
            .next_boundary(&ledger)
            .into_iter()
            .chain(self.samples.get(next_sample).map(|sample| sample.at))
            .min();
        let Some(next_at) = due else {
            return Ok(None);
        };
        anyhow::ensure!(next_at > head.at, "overdue recovered simulation boundary");
        let (next_bytes, digest) =
            self.advance_core_checkpoint(&bytes, &head.digest, head.revision, head.at, next_at)?;
        let next: MixedCoreCheckpoint = serde_json::from_slice(&next_bytes)?;
        let committed = self.commit_core_head(
            directory,
            &next_bytes,
            &digest,
            next.revision,
            next_at,
            Some(&head),
        )?;
        Ok(Some(committed))
    }

    /// Resume up to a caller-specified number of complete boundaries.
    /// Each successful step is durable; failures leave the last committed
    /// head available for recovery. No native strategy runtime is resumed.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid budgets, stale checkpoints and failed replay
    /// steps.
    #[cfg(unix)]
    pub fn resume_latest_core(
        &self,
        directory: &std::path::Path,
        minimum_generation: u64,
        max_steps: usize,
    ) -> anyhow::Result<(MixedCoreHead, MixedRunReport)> {
        anyhow::ensure!(
            (1..=100_000).contains(&max_steps),
            "invalid mixed recovery step budget"
        );
        let (mut head, _) = self.load_latest_core_checkpoint(directory, minimum_generation)?;
        for _ in 0..max_steps {
            let Some(next) = self.resume_latest_core_step(directory, head.generation)? else {
                break;
            };
            head = next;
        }
        let bytes = Self::read_core_checkpoint(directory, &head.digest)?;
        let (ledger, samples, next_sample, published) =
            self.decode_core_checkpoint(&bytes, &head.digest, head.revision, head.at)?;
        anyhow::ensure!(
            ledger.runtime_orders.is_empty() && ledger.notifications.is_empty() && published == 0,
            "strategy runtime checkpoint requires native recovery"
        );
        let complete = next_sample == self.samples.len() && self.next_boundary(&ledger).is_none();
        Ok((
            head,
            MixedRunReport {
                max_committed_collateral_nanos: ledger.max_committed_collateral_nanos,
                account: self.account,
                revision: ledger.projection.revision(),
                clearing_postings: ledger.projection.clearing_postings().to_vec(),
                samples,
                failed: false,
                cash_default_nanos: None,
                margin_calls: ledger.margin_calls,
                complete,
            },
        ))
    }

    /// Read a content-addressed core package. This verifies byte integrity,
    /// not semantic compatibility; use `verify_core_checkpoint` before resuming.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid digests, nonregular files, oversized or changed
    /// bytes.
    #[cfg(unix)]
    pub fn read_core_checkpoint(
        directory: &std::path::Path,
        digest: &str,
    ) -> anyhow::Result<Vec<u8>> {
        use std::{fs, io::Read};
        const LIMIT: u64 = 768 * 1024 * 1024;
        anyhow::ensure!(
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid mixed core digest"
        );
        let path = directory.join(format!("{digest}.mixed-core"));
        let meta = fs::symlink_metadata(&path)?;
        anyhow::ensure!(
            meta.file_type().is_file() && meta.len() <= LIMIT,
            "invalid mixed core checkpoint file"
        );
        let mut bytes = Vec::new();
        fs::File::open(path)?
            .take(LIMIT + 1)
            .read_to_end(&mut bytes)?;
        anyhow::ensure!(
            u64::try_from(bytes.len())? <= LIMIT
                && blake3::hash(&bytes).to_hex().as_str() == digest,
            "mixed core checkpoint file digest mismatch"
        );
        Ok(bytes)
    }

    fn publish_committed_sample(
        &self,
        portfolio: &Portfolio,
        marks: &[MixedMark],
    ) -> anyhow::Result<()> {
        // Release the ledger borrow before dispatching synchronous portfolio callbacks.
        let committed = self
            .state
            .borrow()
            .samples
            .last()
            .context("missing committed mixed sample")?
            .clone();

        if let Err(e) = portfolio.record_mixed_snapshot(&committed, marks) {
            self.state.borrow_mut().failed = true;
            return Err(e);
        }
        Ok(())
    }

    /// Opening native wallet balances.
    ///
    /// # Errors
    /// Returns an error if it encounters amounts outside native money precision.
    pub fn starting_balances(&self) -> anyhow::Result<Vec<Money>> {
        let mut balances = vec![native(self.opening)?];
        balances.extend(self.foreign_wallets(&self.initial.projection)?);
        Ok(balances)
    }

    fn foreign_wallets(&self, projection: &FinancialProjection) -> anyhow::Result<Vec<Money>> {
        let mut balances: Vec<_> = projection
            .cash_balances()
            .filter(|cash| cash.currency != self.opening.currency)
            .collect();
        balances.sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));
        balances.into_iter().map(native).collect()
    }

    fn foreign_lock(ledger: &Ledger, currency: Currency) -> Money {
        ledger
            .native_foreign_locked
            .iter()
            .find(|lock| lock.currency == currency)
            .copied()
            .unwrap_or_else(|| Money::zero(currency))
    }

    pub(crate) fn has_day_sessions(&self, id: InstrumentId) -> bool {
        self.day_sessions.contains_key(&id)
    }

    pub(crate) const fn account_id(&self) -> AccountId {
        self.account
    }

    pub(crate) fn check_status_history(&self, statuses: &[InstrumentStatus]) -> anyhow::Result<()> {
        self.state
            .try_borrow()?
            .committed
            .sessions
            .check_history(statuses)
    }

    pub(crate) fn observe_status(&self, status: &InstrumentStatus) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            state.opened
                && !state.failed
                && state.pending.is_none()
                && self.market_instruments.contains(&status.instrument_id),
            "invalid mixed status update"
        );
        state.committed.sessions.observe(status)
    }

    pub(crate) const fn catalog_depth(&self) -> &BTreeSet<InstrumentId> {
        &self.catalog_instruments
    }

    /// Retain the source book separately from simulated consumption. Validate a
    /// complete batch before making any change visible to strategy callbacks.
    pub(crate) fn apply_catalog_depth(
        &self,
        id: InstrumentId,
        deltas: &[OrderBookDelta],
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            self.catalog_instruments.contains(&id)
                && state.opened
                && !state.failed
                && state.pending.is_none()
                && !deltas.is_empty()
                && self
                    .next_boundary(&state.committed)
                    .is_none_or(|due| due >= at),
            "invalid mixed catalog depth or clock"
        );
        let ledger = &mut state.committed;
        // A coupon, principal change or split retires the previous source
        // book before matching. Validate the first new batch against a fresh
        // sequence and install it only after the scheduled reset.
        let reset = self.actions[ledger.next_action..]
            .iter()
            .take_while(|action| action.at() == at)
            .any(|action| match action {
                MixedReplayAction::BondCoupon(coupon) => coupon.entitlement.instrument == id,
                MixedReplayAction::BondPrincipal(principal)
                | MixedReplayAction::DeferredBondPrincipal { principal, .. } => {
                    principal.instrument == id
                }
                MixedReplayAction::StockSplit(split) => split.instrument == id,
                _ => false,
            });
        let cutoff = if reset {
            Some(at)
        } else {
            ledger.split_clocks.get(&id).copied()
        };
        let mut staged = if let Some(book) = ledger.pending_depth.get(&id) {
            book.clone()
        } else if reset {
            BondReplayDepth::new(id)
        } else {
            ledger
                .depth
                .get(&id)
                .context("unregistered mixed catalog depth")?
                .clone()
        };

        for delta in deltas {
            anyhow::ensure!(
                cutoff.is_none_or(|time| delta.ts_event >= time),
                "pre-reset market data cannot enter mixed catalog depth"
            );
            staged.apply_delta(delta, at)?;
        }
        ledger.pending_depth.insert(id, staged);
        ledger.pending_matches.insert((at, id));
        Ok(())
    }

    pub(crate) fn attach_runtime_cache(
        &self,
        cache: Rc<RefCell<Cache>>,
        risk: std::rc::Weak<RefCell<RiskEngine>>,
        definitions: Vec<InstrumentAny>,
    ) -> anyhow::Result<Vec<InstrumentId>> {
        anyhow::ensure!(
            self.runtime_cache.borrow().is_none()
                && !self.state.borrow().opened
                && self.actions.iter().all(|action| matches!(
                    action,
                    MixedReplayAction::MarketDelta(_)
                        | MixedReplayAction::EnableAutoMatch(_)
                        | MixedReplayAction::EnableCatalogMatch(_)
                        | MixedReplayAction::DaySession { .. }
                        | MixedReplayAction::BondSettlementEvidence(_)
                        | MixedReplayAction::BondSettlementWindow { .. }
                        | MixedReplayAction::SettleDerivative(_)
                        | MixedReplayAction::CashExpiry(_)
                        | MixedReplayAction::EnableMarginControl(_)
                        | MixedReplayAction::CashAdjustment(_)
                        | MixedReplayAction::FxConversion(_)
                        | MixedReplayAction::FxMarginMark(_)
                        | MixedReplayAction::FxLiquidationBid(_)
                        | MixedReplayAction::Dividend(_)
                        | MixedReplayAction::DividendWithTax { .. }
                        | MixedReplayAction::DividendPayment { .. }
                        | MixedReplayAction::StockSplit(_)
                        | MixedReplayAction::BondPrincipal(_)
                        | MixedReplayAction::BondCoupon(_)
                        | MixedReplayAction::BondCouponPayment(_)
                        | MixedReplayAction::BondBuyback(_)
                        | MixedReplayAction::BondBuybackAcceptance(_)
                        | MixedReplayAction::SecurityExchange(_)
                        | MixedReplayAction::CorporatePayment(_)
                        | MixedReplayAction::StockSplitPayment(_)
                        | MixedReplayAction::DeferredBondPrincipal { .. }
                        | MixedReplayAction::BondPrincipalPayment { .. }
                        | MixedReplayAction::CorporateResolution(_)
                )),
            "native mixed mirrors require an exclusive runtime-only replay"
        );
        let ids: BTreeSet<_> = definitions.iter().map(Instrument::id).collect();
        anyhow::ensure!(
            !ids.is_empty() && ids.len() == definitions.len() && ids == self.market_instruments,
            "mixed runtime definitions must cover exactly the replay instruments"
        );

        for definition in &definitions {
            anyhow::ensure!(
                matches!(
                    definition.instrument_class(),
                    InstrumentClass::Spot
                        | InstrumentClass::Bond
                        | InstrumentClass::Future
                        | InstrumentClass::Option
                ) && (definition.settlement_currency() == self.opening.currency
                    || (definition.instrument_class() == InstrumentClass::Spot
                        && definition.quote_currency() == definition.settlement_currency()
                        && self
                            .initial
                            .projection
                            .balance(definition.settlement_currency())
                            .is_some())),
                "unsupported mixed runtime native definition or foreign wallet"
            );

            if let InstrumentAny::Bond(bond) = definition {
                bond.validate_definition(&self.book)?;
            }

            if matches!(
                definition.instrument_class(),
                InstrumentClass::Future | InstrumentClass::Option
            ) {
                let end = self
                    .samples
                    .last()
                    .context("missing mixed final sample")?
                    .at;
                if let Some(expiration) = definition.expiration_ns().filter(|at| *at <= end) {
                    anyhow::ensure!(
                        self.expiries.get(&definition.id()) == Some(&expiration),
                        "mixed derivative expires within run without contract-wide cash expiry"
                    );
                }

                if let Some(at) = self.expiries.get(&definition.id()) {
                    anyhow::ensure!(
                        definition.expiration_ns() == Some(*at),
                        "expiry differs from native contract"
                    );
                }
            }
        }
        let ids: Vec<_> = ids.into_iter().collect();
        {
            let mut native = cache.try_borrow_mut()?;

            for definition in &definitions {
                anyhow::ensure!(
                    native
                        .instrument(&definition.id())
                        .is_none_or(|prior| prior.same_definition(definition)),
                    "mixed runtime definition conflicts with cache"
                );
            }

            for definition in definitions {
                native.add_instrument(definition)?;
            }
            anyhow::ensure!(
                native.is_isolated_mixed_account(&self.account, &ids),
                "mixed runtime cache not isolated"
            );
        }
        *self.runtime_cache.borrow_mut() = Some(MixedRuntimeCache {
            cache,
            ids: ids.clone(),
            risk,
        });
        Ok(ids)
    }

    fn observe(
        &self,
        ledger: &mut Ledger,
        id: &str,
        at: UnixNanos,
        transition: Transition<'_>,
    ) -> anyhow::Result<()> {
        let Some(order) = ledger.runtime_orders.get(id) else {
            return Ok(());
        };
        anyhow::ensure!(
            ledger.notifications.len() < 100_000,
            "mixed observation capacity exceeded"
        );
        let sequence = u64::try_from(ledger.notifications.len())?
            .checked_add(1)
            .context("mixed observation sequence overflow")?;
        let event = notification(
            ledger.projection.scope(),
            self.account,
            order,
            sequence,
            ledger.projection.revision(),
            at,
            transition,
        )?;
        ledger.notifications.push(event);
        Ok(())
    }

    fn mirror_pending(&self, prior: &Ledger, next: &Ledger, apply: bool) -> anyhow::Result<()> {
        let mirror = self.runtime_cache.borrow();
        let Some(MixedRuntimeCache { cache, ids, .. }) = mirror.as_ref() else {
            return Ok(());
        };
        let events: Vec<OrderEventAny> = next
            .notifications
            .get(prior.notifications.len()..)
            .context("mixed notification cursor regressed")?
            .iter()
            .map(|n| n.event.clone())
            .collect();

        if events.is_empty() {
            return Ok(());
        }

        if apply {
            let mut cache = cache.try_borrow_mut()?;
            cache.apply_mixed_order_observations(self.account, ids, &events)?;

            super::dated_position::publish(&mut cache, &events)
        } else {
            cache
                .try_borrow()?
                .validate_mixed_order_observations(self.account, ids, &events)
        }
    }

    fn check_runtime(
        &self,
        state: &State,
        instrument: InstrumentId,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        // A timer callback may submit when market data arrives. Mandatory
        // clearing, expiry and settlement take priority.
        anyhow::ensure!(
            state.opened
                && !state.failed
                && state.pending.is_none()
                && self.market_instruments.contains(&instrument)
                && state.committed.auto_match.contains_key(&instrument)
                && !state.committed.expired.contains(&instrument)
                && self
                    .expiries
                    .get(&instrument)
                    .is_none_or(|expiry| at < *expiry)
                && self
                    .next_boundary(&state.committed)
                    .is_none_or(|due| at <= due)
                && state
                    .committed
                    .clearing
                    .next_deadline()
                    .is_none_or(|due| at < due)
                && state
                    .committed
                    .orders
                    .next_expiry()
                    .is_none_or(|due| at < due)
                && state
                    .committed
                    .projection
                    .next_bond_deadline()
                    .is_none_or(|due| at < due)
                && state
                    .committed
                    .projection
                    .next_premium_deadline()
                    .is_none_or(|due| at < due)
                && state
                    .committed
                    .projection
                    .next_corporate_deadline()
                    .is_none_or(|due| at < due)
                && self.actions[state.committed.next_action..]
                    .iter()
                    .take_while(|action| action.at() == at)
                    .all(|action| matches!(
                        action,
                        MixedReplayAction::MarketDelta(_)
                            | MixedReplayAction::DaySession { .. }
                            | MixedReplayAction::BondSettlementEvidence(_)
                            | MixedReplayAction::BondSettlementWindow { .. }
                    ))
                && self.samples.last().is_some_and(|sample| at < sample.at)
                && state.samples.last().is_some_and(|sample| sample.at <= at),
            "mixed runtime command outside active automatic matching window"
        );
        Ok(())
    }

    fn bond_lane(lane: &FuturesCommandLane, ledger: &Ledger) -> BondCommandLane {
        BondCommandLane {
            scope: ledger.projection.scope().clone(),
            trader_id: lane.trader_id,
            strategy_id: lane.strategy_id,
            client_id: lane.client_id,
        }
    }

    fn command_clock(
        ledger: &Ledger,
        at: UnixNanos,
        source_sha256: String,
    ) -> anyhow::Result<BondCommandClock> {
        Ok(BondCommandClock {
            at,
            sequence: ledger
                .projection
                .last_sequence()
                .unwrap_or(0)
                .checked_add(1)
                .context("mixed runtime sequence overflow")?,
            expected_revision: ledger.projection.revision(),
            source_sha256,
        })
    }

    fn runtime_expiry(
        &self,
        instrument: InstrumentId,
        tif: TimeInForce,
        explicit: Option<UnixNanos>,
        at: UnixNanos,
    ) -> anyhow::Result<UnixNanos> {
        match (tif, explicit) {
            (TimeInForce::Gtd, Some(expiry)) if at < expiry => Ok(expiry),
            (TimeInForce::Day, None) => self
                .day_sessions
                .get(&instrument)
                .and_then(|windows| windows.range(..=at).next_back())
                .map(|(_, close)| *close)
                .filter(|close| at < *close)
                .context("no published DAY session at submission"),
            _ => anyhow::bail!("mixed limit requires DAY or a future GTD deadline"),
        }
    }

    /// Reuse the original order instructions when obtaining dated fee and
    /// treatment evidence for the unfilled quantity. The native update and
    /// per-order risk limit still refer to the full amended quantity.
    pub(crate) fn project_modification(
        &self,
        command: &ModifyOrder,
    ) -> anyhow::Result<SubmitOrder> {
        let mirror = self.runtime_cache.borrow();
        let cache = mirror
            .as_ref()
            .context("missing mixed modify cache")?
            .cache
            .try_borrow()?;
        let order = cache.try_order_owned(&command.client_order_id)?;
        anyhow::ensure!(
            order.account_id() == Some(self.account)
                && order.strategy_id() == command.strategy_id
                && order.instrument_id() == command.instrument_id
                && order.trader_id() == command.trader_id
                && order.venue_order_id().is_some()
                && order.venue_order_id() == command.venue_order_id
                && order.is_pending_update()
                && matches!(order.last_event(), OrderEventAny::PendingUpdate(pending)
                    if pending.causation_id == Some(command.command_id))
                && command.trigger_price.is_none()
                && command.params.is_none()
                && cache.client_id(&command.client_order_id).copied() == command.client_id,
            "mixed modification requires the owned working limit"
        );
        let mut init = if order.init_event().emulation_trigger.is_some() {
            // The first initialization describes the local trigger. A replacement
            // revises the accepted limit without arming the trigger again.
            let mut effective = OrderInitialized::from(&order);
            anyhow::ensure!(
                effective.order_type == OrderType::Limit
                    && effective.emulation_trigger.is_none()
                    && effective.trigger_instrument_id == Some(command.instrument_id)
                    && order.events_ref().windows(3).any(|events| matches!(
                        events,
                        [
                            OrderEventAny::Released(_),
                            OrderEventAny::Submitted(_),
                            OrderEventAny::Accepted(_)
                        ]
                    )),
                "missing accepted mixed release"
            );
            effective.trigger_instrument_id = None;
            effective
        } else {
            order.init_event().clone()
        };
        let total = command.quantity.unwrap_or(order.quantity());
        init.quantity = total
            .checked_sub(order.filled_qty())
            .filter(|remaining| remaining.is_positive())
            .context("mixed replacement must exceed already filled quantity")?;
        init.price = command.price.or(order.price());
        anyhow::ensure!(
            !init.reduce_only || total <= order.quantity(),
            "cannot increase a reduce-only working order"
        );
        Ok(SubmitOrder::new(
            command.trader_id,
            command.client_id,
            command.strategy_id,
            command.instrument_id,
            command.client_order_id,
            init,
            None,
            cache.position_id(&command.client_order_id).copied(),
            None,
            command.command_id,
            command.ts_init,
            command.correlation_id,
            None,
        ))
    }

    pub(crate) fn stage_runtime_instructions(
        &self,
        risk: &mut RiskEngine,
        lane: &FuturesCommandLane,
        instructions: &[MixedRuntimeInstruction<'_>],
        at: UnixNanos,
    ) -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        let first = instructions.first().context("empty mixed command")?;
        let command = &first.command;
        let modifying = first.modification.is_some();
        let list = command.order_init.order_list_id.filter(|_| !modifying);
        anyhow::ensure!(
            (modifying || list.is_some() || instructions.len() == 1)
                && instructions.iter().all(|item| {
                    item.modification.is_some() == modifying
                        && if modifying {
                            item.command.instrument_id == command.instrument_id
                        } else {
                            item.command.order_init.order_list_id == list
                        }
                }),
            "mixed batch contains inconsistent instructions"
        );

        if let Some(id) = list {
            let mirror = self.runtime_cache.try_borrow()?;
            let cache = mirror
                .as_ref()
                .context("missing mixed list owner")?
                .cache
                .try_borrow()?;
            let stored = cache.try_order_list(&id)?;
            anyhow::ensure!(
                stored
                    .client_order_ids
                    .iter()
                    .copied()
                    .eq(instructions.iter().map(|item| item.command.client_order_id))
                    && instructions
                        .iter()
                        .all(|item| !item.command.order_init.reduce_only),
                "mixed submission must cover the entire independent list"
            );
        }
        let mut state = self
            .state
            .try_borrow_mut()
            .context("mixed state is borrowed")?;

        for item in instructions {
            self.check_runtime(&state, item.command.instrument_id, at)?;
            state
                .committed
                .sessions
                .check_submission(item.command.instrument_id)?;
        }
        let prior =
            state
                .committed
                .orders
                .collateral(&state.committed.projection, &self.book, at)?;
        let mut next = state.committed.clone();
        let mut notionals = Vec::with_capacity(instructions.len());
        let mut reduction = None;

        // Stage in command order against one private ledger. No wallet,
        // notification or rate capacity changes until every child validates.
        for item in instructions {
            let (notional, dated) =
                self.stage_instruction(lane, item, &state.committed, &mut next, at)?;
            next.pending_matches
                .insert((at, item.command.instrument_id));
            notionals.push(notional);

            if dated.order_init.reduce_only {
                reduction = Some(dated);
            }
        }
        let mirror = self.runtime_cache.borrow();
        let allowed = mirror.as_ref().map(|mirror| mirror.ids.as_slice());
        let update = self.wallet_update(&state.committed, &mut next, at)?;

        if modifying {
            risk.admit_mixed_runtime_modifications(
                self.account,
                command.instrument_id,
                at,
                &prior,
                &notionals,
                allowed.context("missing mixed modify scope")?,
            )?;
        } else if list.is_some() {
            let amounts: Vec<_> = instructions
                .iter()
                .map(|item| item.command.instrument_id)
                .zip(notionals)
                .collect();
            risk.admit_mixed_runtime_list(
                self.account,
                at,
                &prior,
                &amounts,
                allowed.context("missing mixed list scope")?,
            )?;
        } else {
            let notional = notionals[0];

            if let Some(reduction) = reduction {
                risk.admit_mixed_runtime_reduction(
                    &reduction,
                    &state.committed.projection,
                    at,
                    &prior,
                    notional,
                    allowed,
                )?;
            } else {
                risk.admit_mixed_runtime_order(
                    self.account,
                    command.instrument_id,
                    at,
                    prior,
                    notional,
                    allowed,
                )?;
            }
        }
        state.stage_command(next, at);
        Ok(update)
    }

    fn stage_instruction(
        &self,
        lane: &FuturesCommandLane,
        item: &MixedRuntimeInstruction<'_>,
        committed: &Ledger,
        next: &mut Ledger,
        at: UnixNanos,
    ) -> anyhow::Result<(ExactMoney, SubmitOrder)> {
        let command = &item.command;
        let modification = item.modification;
        let (treatment, fee_bound) = item.evidence.clone();

        if let Some(change) = modification {
            let expected = self.project_modification(change)?;
            anyhow::ensure!(
                expected.order_init == command.order_init
                    && expected.command_id == command.command_id,
                "conflicting mixed modification"
            );
        }
        let end = self
            .samples
            .last()
            .context("missing mixed final sample")?
            .at;
        let tif = command.order_init.time_in_force;
        let immediate = matches!(tif, TimeInForce::Ioc | TimeInForce::Fok);
        let expiry = if immediate {
            anyhow::ensure!(
                modification.is_none()
                    && matches!(treatment, MixedRuntimeTreatment::Bond { .. })
                    && command.order_init.expire_time.is_none(),
                "mixed IOC or FOK requires a new bond limit without expiry"
            );
            // Bound the internal reservation to this clock tick. The native
            // order retains its time in force through the same-clock match.
            UnixNanos::from(
                at.as_u64()
                    .checked_add(1)
                    .context("mixed immediate order clock overflow")?,
            )
        } else {
            self.runtime_expiry(
                command.instrument_id,
                command.order_init.time_in_force,
                command.order_init.expire_time,
                at,
            )?
        };
        anyhow::ensure!(
            expiry <= end
                && self
                    .expiries
                    .get(&command.instrument_id)
                    .is_none_or(|terminal| expiry <= *terminal),
            "mixed runtime order expiry exceeds replay or contract end"
        );
        let mut total = command.order_init.quantity;
        let mut dated = command.clone();
        let mut released = false;
        let mirror = self.runtime_cache.borrow();
        if let Some(MixedRuntimeCache { cache, ids, .. }) = mirror.as_ref() {
            let cache = cache.try_borrow()?;
            let cached = cache
                .order_owned(&command.client_order_id)
                .context("missing mixed native order")?;

            if let Some(change) = modification {
                let key =
                    lane.financial_order_id(command.instrument_id, command.client_order_id)?;
                let prior = committed
                    .runtime_orders
                    .get(&key)
                    .context("missing original mixed reservation")?;
                anyhow::ensure!(
                    prior.quantity == cached.quantity().as_decimal()
                        && cached.filled_qty().checked_add(cached.leaves_qty())
                            == Some(cached.quantity()),
                    "mixed replacement quantity differs from cached fills"
                );
                validate_remaining_reservation(committed, prior, cached.leaves_qty().as_decimal())?;
                total = change.quantity.unwrap_or(cached.quantity());
            }
            let definition = cache
                .instrument(&command.instrument_id)
                .context("missing mixed instrument definition")?;
            let compatible = match &treatment {
                MixedRuntimeTreatment::Futures(_) => {
                    definition.instrument_class() == InstrumentClass::Future
                }
                MixedRuntimeTreatment::Cash(PositionTreatment::Spot) => {
                    definition.instrument_class() == InstrumentClass::Spot
                }
                MixedRuntimeTreatment::Cash(PositionTreatment::PremiumOption) => {
                    definition.instrument_class() == InstrumentClass::Option
                        && definition.premium_style() == Some(OptionPremiumStyle::Upfront)
                }
                MixedRuntimeTreatment::Cash(PositionTreatment::MarginedOption(_)) => {
                    definition.instrument_class() == InstrumentClass::Option
                        && definition.premium_style() == Some(OptionPremiumStyle::FuturesStyle)
                }
                MixedRuntimeTreatment::Bond { bond, .. } => {
                    definition.same_definition(&InstrumentAny::Bond(bond.clone()))
                }
                MixedRuntimeTreatment::Cash(_) => false,
            };
            let terms = self.book.resolve(command.instrument_id, at, at)?;
            check_native_order_grid(definition, terms)?;

            if matches!(
                treatment,
                MixedRuntimeTreatment::Cash(PositionTreatment::PremiumOption)
            ) {
                check_premium_option_terms(definition, terms)?;
            }

            if terms.money.currency != self.opening.currency {
                let account = cache.try_account(&self.account)?;
                let expected = native(ExactMoney {
                    currency: terms.money.currency,
                    amount_nanos: committed
                        .projection
                        .balance(terms.money.currency)
                        .context("missing committed foreign wallet")?,
                })?;
                anyhow::ensure!(
                    matches!(
                        &treatment,
                        MixedRuntimeTreatment::Cash(PositionTreatment::Spot)
                    ) && account
                        .balance(Some(expected.currency))
                        .is_some_and(|balance| balance.total == expected
                            && balance.locked == Self::foreign_lock(committed, expected.currency)
                            && balance.free.checked_add(balance.locked) == Some(expected)),
                    "foreign mixed strategy wallet drift or unsupported treatment"
                );
            }
            anyhow::ensure!(
                compatible
                    && definition.ts_init() <= at
                    && definition.activation_ns().is_none_or(|start| start <= at)
                    && definition.expiration_ns().is_none_or(|end| expiry <= end),
                "mixed runtime treatment or native definition mismatch"
            );
            released = modification.is_none() && cached.status() == OrderStatus::Released;
            if released && matches!(treatment, MixedRuntimeTreatment::Bond { .. }) {
                dated =
                    Self::bond_lane(lane, committed).resolve_cached_submit(&cache, command, at)?;
                anyhow::ensure!(
                    dated.ts_init == at
                        && matches!(cached.last_event(), OrderEventAny::Released(release) if release.ts_init == at)
                        && command.order_init.ts_init == at
                        && command.order_init.order_list_id.is_none()
                        && cached.account_id().is_none()
                        && OrderInitialized::from(&cached) == command.order_init,
                    "mixed bond release differs from command"
                );
            } else if released {
                verify_released_limit(&cached, command, at)?;
                // The emulator retains the original submission time. Admit the
                // transformed limit at release, using the current session and terms.
                dated.ts_init = at;
                dated.order_init.trigger_instrument_id = None;
            }
            anyhow::ensure!(
                ids.contains(&command.instrument_id)
                    && (modification.is_some()
                        || released
                        || (cached.init_event() == &command.order_init
                            && cached.status() == OrderStatus::Initialized))
                    && cache.position_id(&command.client_order_id).copied() == command.position_id,
                "mixed native order differs from command"
            );
        }
        // The financial lanes consume individual GTD reservations. Keep the
        // original list and time in force in the native cache and callbacks.
        let listed = dated.order_init.order_list_id.take().is_some();
        if dated.position_id.is_none() {
            anyhow::ensure!(modification.is_none(), "missing original mixed position");
            let cache = mirror
                .as_ref()
                .context("missing mixed position cache")?
                .cache
                .try_borrow()?;
            dated.position_id = Some(super::dated_position::resolve(&cache, command, listed)?);
        }

        if immediate || dated.order_init.time_in_force == TimeInForce::Day {
            dated.order_init.time_in_force = TimeInForce::Gtd;
            dated.order_init.expire_time = Some(expiry);
        }
        let command = &dated;
        let (notional, mut observed) = match treatment {
            MixedRuntimeTreatment::Futures(formula) => {
                let order = lane.submit_mixed_intent(
                    command,
                    Some(&next.projection),
                    &self.book,
                    PositionTreatment::Futures(formula),
                    fee_bound,
                    at,
                )?;
                let terms = self.book.resolve(order.instrument, at, at)?;
                let notional = terms.money.consideration(
                    order.limit,
                    total.as_decimal(),
                    QuantityUnit::Native,
                )?;

                if modification.is_some() {
                    next.orders.replace_limit(
                        &next.projection,
                        &self.book,
                        order.clone(),
                        PositionTreatment::Futures(formula),
                        at,
                    )?;
                } else {
                    next.orders
                        .reserve(&next.projection, &self.book, order.clone(), at)?;
                }
                (notional, order)
            }
            MixedRuntimeTreatment::Cash(treatment) => {
                let order = lane.submit_mixed_intent(
                    command,
                    Some(&next.projection),
                    &self.book,
                    treatment,
                    fee_bound,
                    at,
                )?;
                let terms = self.book.resolve(order.instrument, at, at)?;
                let notional = terms.money.consideration(
                    order.limit,
                    total.as_decimal(),
                    QuantityUnit::Native,
                )?;

                if modification.is_some() {
                    next.orders.replace_limit(
                        &next.projection,
                        &self.book,
                        order.clone(),
                        treatment,
                        at,
                    )?;
                } else {
                    next.orders.reserve_cash(
                        &next.projection,
                        &self.book,
                        CashOrderIntent {
                            id: order.id.clone(),
                            position_id: order.position_id.clone(),
                            instrument: order.instrument,
                            terms_id: order.terms_id.clone(),
                            source_sha256: order.source_sha256.clone(),
                            treatment,
                            side: order.side,
                            quantity: order.quantity,
                            limit: order.limit,
                            fee_bound: order.fee_bound,
                            at: order.at,
                            expires_at: order.expires_at,
                        },
                        at,
                    )?;
                }
                (notional, order)
            }
            MixedRuntimeTreatment::Bond {
                bond,
                limit,
                source_sha256,
            } => {
                anyhow::ensure!(
                    limit.settlement_at <= end,
                    "mixed runtime bond settlement exceeds replay end"
                );
                let clock = Self::command_clock(next, at, source_sha256)?;
                let mut event = Self::bond_lane(lane, next).submit_event(
                    command,
                    &bond,
                    &self.book,
                    limit.clone(),
                    fee_bound,
                    &clock,
                )?;
                let notional = limit
                    .consideration(&self.book, total.as_decimal(), QuantityUnit::Native)?
                    .dirty()?;
                let FinancialAction::ReserveBondOrder {
                    order_id,
                    position_id,
                    delta,
                    expires_at,
                    ..
                } = &event.action
                else {
                    anyhow::bail!("unexpected mixed bond reservation");
                };
                let observed = FuturesOrderIntent {
                    id: order_id.clone(),
                    position_id: position_id.clone(),
                    instrument: limit.instrument,
                    terms_id: limit.terms_id.clone(),
                    source_sha256: clock.source_sha256,
                    formula: VariationFormula::PriceDifferenceCurrentPointValue,
                    side: if *delta > Decimal::ZERO {
                        Side::Buy
                    } else {
                        Side::Sell
                    },
                    quantity: delta.abs(),
                    limit: limit.clean_percent,
                    fee_bound,
                    at,
                    expires_at: expires_at.context("missing native bond expiration")?,
                };

                if modification.is_some() {
                    let prior = next
                        .projection
                        .reserved_bond_order(order_id)
                        .context("missing mixed bond reservation")?;
                    anyhow::ensure!(
                        prior.position_id == *position_id
                            && prior.expires_at == *expires_at
                            && prior.delta.is_sign_negative() == delta.is_sign_negative(),
                        "mixed bond replacement changed position, expiry or side"
                    );
                    event.action = FinancialAction::ReplaceBondOrder {
                        order_id: order_id.clone(),
                        expected_sequence: prior.reservation_sequence,
                        limit,
                        quantity: delta.abs(),
                        fee_bound,
                    };
                }
                next.orders
                    .apply_mixed_event(&mut next.projection, &self.book, event, at)?;
                (notional, observed)
            }
        };

        if immediate {
            anyhow::ensure!(
                next.immediate_bonds
                    .insert(observed.id.clone(), tif)
                    .is_none(),
                "duplicate pending immediate bond order"
            );
        }

        if mirror.is_some() {
            let id = observed.id.clone();
            // The order mirror retains the native total. The reservation
            // above covers only the leaves and their remaining fee bound.
            observed.quantity = total.as_decimal();
            let previous = next.runtime_orders.insert(id.clone(), observed);
            let transition = if let Some(change) = modification {
                anyhow::ensure!(previous.is_some(), "missing mixed replacement order");
                Transition::Updated {
                    price: command.order_init.price.context("missing revised limit")?,
                    quantity: total,
                    command_id: change.command_id,
                }
            } else {
                anyhow::ensure!(previous.is_none(), "duplicate mixed native reservation");

                if released {
                    self.observe(next, &id, at, Transition::Submitted(command.command_id))?;
                }
                Transition::Accepted(command.command_id)
            };
            self.observe(next, &id, at, transition)?;
        }
        Ok((notional, dated))
    }

    pub(crate) fn stage_runtime_cancel(
        &self,
        lane: &FuturesCommandLane,
        command: &CancelOrder,
        at: UnixNanos,
    ) -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        let mut state = self
            .state
            .try_borrow_mut()
            .context("mixed state is borrowed")?;
        self.check_runtime(&state, command.instrument_id, at)?;
        let mirror = self.runtime_cache.borrow();
        let transition = if let Some(MixedRuntimeCache { cache, ids, .. }) = mirror.as_ref() {
            let cache = cache.try_borrow()?;
            let order = cache
                .order_owned(&command.client_order_id)
                .context("missing mixed native cancel order")?;
            anyhow::ensure!(
                ids.contains(&command.instrument_id)
                    && order.account_id() == Some(self.account)
                    && order.strategy_id() == command.strategy_id
                    && order.instrument_id() == command.instrument_id
                    && order.trader_id() == command.trader_id
                    && cache.client_id(&command.client_order_id).copied() == command.client_id
                    && order.venue_order_id().is_some()
                    && order.venue_order_id() == command.venue_order_id
                    && order.is_pending_cancel()
                    && matches!(order.last_event(), OrderEventAny::PendingCancel(request)
                        if request.causation_id == Some(command.command_id)),
                "mixed native cancel identity mismatch"
            );
            Transition::CancelConfirmed(command.command_id)
        } else {
            anyhow::ensure!(
                command.venue_order_id.is_none(),
                "explicit mixed runtime has no native venue order mirror"
            );
            Transition::Canceled
        };
        let id = lane.cancel_key(command, at)?;
        let mut next = state.committed.clone();
        if let Some(order) = next.projection.reserved_bond_order(&id) {
            let clock = Self::command_clock(&next, at, order.source_sha256.clone())?;
            let mut local = command.clone();
            local.venue_order_id = None;
            let event = Self::bond_lane(lane, &next).cancel_event(&local, &clock)?;
            next.orders
                .apply_mixed_event(&mut next.projection, &self.book, event, at)?;
        } else {
            next.orders.cancel(&id, at)?;
        }
        self.observe(&mut next, &id, at, transition)?;
        next.runtime_orders.remove(&id);
        let update = self.wallet_update(&state.committed, &mut next, at)?;
        state.stage_command(next, at);
        Ok(update)
    }

    fn wallet_update(
        &self,
        prior: &Ledger,
        next: &mut Ledger,
        at: UnixNanos,
    ) -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        let cash = self.cash(next)?;
        anyhow::ensure!(cash.amount_nanos >= 0, "negative mixed native wallet");
        let collateral = next.orders.collateral(&next.projection, &self.book, at)?;
        // Pending ledger changes become visible only after wallet acknowledgement.
        next.observe_collateral(collateral.required.amount_nanos);
        let (initial_lock, maintenance_lock) = collateral.native_cash_locks()?;
        let initial = native(initial_lock)?;
        let maintenance = native(maintenance_lock)?;
        next.native_margin =
            (!(initial.is_zero() && maintenance.is_zero())).then_some((initial, maintenance));
        next.native_foreign_locked = next
            .orders
            .foreign_cash_reserves(&next.projection, &self.book, at)?
            .into_values()
            .filter(|lock| lock.amount_nanos != 0)
            .map(native)
            .collect::<anyhow::Result<Vec<_>>>()?;
        self.mirror_pending(prior, next, false)?;
        Ok(IsolatedFuturesWalletUpdate {
            account: self.account,
            before_total: native(self.cash(prior)?)?,
            before_foreign: self.foreign_wallets(&prior.projection)?,
            foreign: self.foreign_wallets(&next.projection)?,
            before_margin: prior.native_margin,
            before_foreign_locked: prior.native_foreign_locked.clone(),
            foreign_locked: next.native_foreign_locked.clone(),
            total: native(cash)?,
            initial,
            maintenance,
        })
    }

    fn cash(&self, ledger: &Ledger) -> anyhow::Result<ExactMoney> {
        Ok(ExactMoney {
            currency: self.opening.currency,
            amount_nanos: ledger
                .projection
                .balance(self.opening.currency)
                .context("missing mixed wallet")?,
        })
    }
    pub(crate) fn has_pending_match_at(&self, at: UnixNanos) -> bool {
        self.state
            .borrow()
            .committed
            .pending_matches
            .first()
            .is_some_and(|(due, _)| *due == at)
    }

    fn next_boundary(&self, ledger: &Ledger) -> Option<UnixNanos> {
        self.actions
            .get(ledger.next_action)
            .map(MixedReplayAction::at)
            .into_iter()
            .chain(ledger.pending_matches.first().map(|(at, _)| *at))
            .chain(ledger.clearing.next_deadline())
            .chain(ledger.orders.next_expiry())
            .chain(ledger.projection.next_bond_deadline())
            .chain(ledger.projection.next_premium_deadline())
            .chain(ledger.projection.next_corporate_deadline())
            .chain(self.fx_margin_deadline(ledger))
            .min()
    }
    // Expiration is a financial risk boundary even without market events.
    // Already consumed or superseded publications do not create new clocks.
    fn fx_margin_deadline(&self, ledger: &Ledger) -> Option<UnixNanos> {
        self.actions[..ledger.next_action]
            .iter()
            .filter_map(|action| {
                let MixedReplayAction::FxMarginMark(mark) = action else {
                    return None;
                };
                (ledger
                    .fx_margin_clock
                    .is_none_or(|clock| clock < mark.valid_until)
                    && self
                        .samples
                        .last()
                        .is_none_or(|sample| mark.valid_until <= sample.at))
                .then_some(mark.valid_until)
            })
            .min()
    }

    // Generate simulated executions from the actual best executable level,
    // with an explicit fee policy. No synthetic passive queue fills.
    fn match_automatic(
        &self,
        ledger: &mut Ledger,
        instrument: InstrumentId,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        if ledger.expired.contains(&instrument) {
            return Ok(());
        }
        let Some(policy) = ledger.auto_match.get(&instrument).cloned() else {
            return Ok(());
        };
        let depth = ledger
            .depth
            .get(&instrument)
            .context("missing automatic matching book")?;

        if !ledger
            .sessions
            .can_match(instrument, depth.book().ts_last, depth.last_available())
            || depth.book().update_count == 0
            || depth.book().ts_last.is_zero()
            || at.as_u64().saturating_sub(depth.book().ts_last.as_u64()) > policy.max_age_ns
        {
            return Ok(());
        }
        // Cancellable locks can exceed cash after clearing. Do not generate
        // new exposures on a distressed account until coverage is restored.
        if ledger
            .orders
            .collateral(&ledger.projection, &self.book, at)?
            .available()?
            .amount_nanos
            < 0
        {
            return Ok(());
        }

        if matches!(
            self.book.resolve(instrument, at, at)?.money.quotation,
            QuoteConvention::CleanPercent { .. }
        ) {
            return self.match_automatic_bonds(ledger, instrument, at, &policy);
        }
        let mut candidates: Vec<_> = ledger
            .orders
            .orders()
            .filter(|o| o.instrument == instrument)
            .map(|o| (o.id.clone(), o.side, o.limit, o.at, false))
            .chain(
                ledger
                    .orders
                    .cash_orders()
                    .filter(|o| o.instrument == instrument)
                    .map(|o| (o.id.clone(), o.side, o.limit, o.at, true)),
            )
            .collect();
        candidates.sort_by(|a, b| {
            (b.1 == Side::Buy)
                .cmp(&(a.1 == Side::Buy))
                .then_with(|| {
                    if a.1 == Side::Buy {
                        b.2.cmp(&a.2)
                    } else {
                        a.2.cmp(&b.2)
                    }
                })
                .then_with(|| a.3.cmp(&b.3))
                .then_with(|| {
                    ledger
                        .orders
                        .admission_rank(&a.0)
                        .cmp(&ledger.orders.admission_rank(&b.0))
                })
        });
        let mut slices = 0_usize;

        for (id, _, _, _, cash) in candidates {
            loop {
                let depth = ledger
                    .depth
                    .get_mut(&instrument)
                    .context("missing automatic matching book")?;
                let (preview, position_id, terms_id, treatment, quantity, fee_bound, side) = if cash
                {
                    let Some(order) = ledger.orders.cash_order(&id) else {
                        break;
                    };
                    let Some(preview) = depth.preview_cash_slice(order, at, policy.max_age_ns)?
                    else {
                        break;
                    };
                    (
                        preview,
                        order.position_id.clone(),
                        order.terms_id.clone(),
                        order.treatment,
                        order.quantity,
                        order.fee_bound,
                        order.side,
                    )
                } else {
                    let Some(order) = ledger.orders.order(&id) else {
                        break;
                    };
                    let Some(preview) =
                        preview_reserved_futures_slice(depth.book(), order, at, policy.max_age_ns)?
                    else {
                        break;
                    };
                    (
                        preview,
                        order.position_id.clone(),
                        order.terms_id.clone(),
                        PositionTreatment::Futures(order.formula),
                        order.quantity,
                        order.fee_bound,
                        order.side,
                    )
                };
                anyhow::ensure!(slices < 4096, "automatic matching slice budget exceeded");
                slices += 1;
                let units = whole_native_units(preview.quantity.as_decimal())?;
                let fee = policy
                    .fee_per_unit
                    .amount_nanos
                    .checked_mul(units)
                    .context("automatic fee overflow")?;
                anyhow::ensure!(
                    policy.fee_per_unit.currency == fee_bound.currency
                        && units > 0
                        && fee <= fee_bound.amount_nanos,
                    "automatic fee currency or remaining order ceiling mismatch"
                );
                let sequence = ledger
                    .projection
                    .last_sequence()
                    .unwrap_or(0)
                    .checked_add(1)
                    .context("automatic financial sequence overflow")?;
                let identity = serde_json::to_vec(&(
                    ledger.projection.scope(),
                    instrument,
                    &id,
                    at,
                    sequence,
                    preview.source_sequence,
                ))?;
                let digest = blake3::hash(&identity).to_hex();
                let trade_id = format!("sim-{}", &digest.as_str()[..32]);
                let event = FinancialEvent {
                    scope: ledger.projection.scope().clone(),
                    event_id: trade_id.clone(),
                    source_sha256: policy.source_sha256.clone(),
                    effective_at: at,
                    available_at: at,
                    sequence,
                    expected_revision: ledger.projection.revision(),
                    action: FinancialAction::Fill {
                        position_id,
                        instrument,
                        terms_id,
                        treatment,
                        trade_id: trade_id.clone(),
                        delta: if side == Side::Buy {
                            preview.quantity.as_decimal()
                        } else {
                            -preview.quantity.as_decimal()
                        },
                        price: preview.price.as_decimal(),
                        accrued_per_bond: None,
                        commission: ExactMoney {
                            currency: fee_bound.currency,
                            amount_nanos: fee,
                        },
                    },
                };
                let matched = if cash {
                    depth.execute_cash_slice(
                        &mut ledger.orders,
                        &mut ledger.projection,
                        &self.book,
                        &id,
                        event,
                        at,
                        policy.max_age_ns,
                    )?
                } else if preview.quantity.as_decimal() < quantity {
                    depth.execute_futures_slice(
                        &mut ledger.orders,
                        &mut ledger.projection,
                        &self.book,
                        &id,
                        event,
                        at,
                        policy.max_age_ns,
                    )?
                } else {
                    depth.execute_futures(
                        &mut ledger.orders,
                        &mut ledger.projection,
                        &self.book,
                        &id,
                        event,
                        at,
                        policy.max_age_ns,
                    )?
                };
                anyhow::ensure!(
                    matched.is_some(),
                    "automatic executable depth changed during matching"
                );
                self.observe(
                    ledger,
                    &id,
                    at,
                    Transition::Filled {
                        trade: &trade_id,
                        price: preview.price,
                        quantity: preview.quantity,
                        commission: ExactMoney {
                            currency: fee_bound.currency,
                            amount_nanos: fee,
                        },
                    },
                )?;

                if ledger.orders.order(&id).is_none() && ledger.orders.cash_order(&id).is_none() {
                    ledger.runtime_orders.remove(&id);
                }
            }
        }
        Ok(())
    }

    fn bond_evidence_active(&self, evidence: &MixedBondSettlementEvidence, at: UnixNanos) -> bool {
        evidence.trade_at <= at
            && self
                .bond_ends
                .get(&(evidence.instrument, evidence.trade_at))
                .is_some_and(|end| at < *end)
    }

    fn cancel_reserved_bond(
        &self,
        ledger: &mut Ledger,
        id: &str,
        at: UnixNanos,
        source_sha256: String,
        prefix: &str,
    ) -> anyhow::Result<()> {
        let sequence = ledger
            .projection
            .last_sequence()
            .unwrap_or(0)
            .checked_add(1)
            .context("mixed bond cancellation sequence overflow")?;
        let key = serde_json::to_vec(&(ledger.projection.scope(), id, at, sequence))?;
        let event = FinancialEvent {
            scope: ledger.projection.scope().clone(),
            event_id: format!("{prefix}:{}", blake3::hash(&key).to_hex()),
            source_sha256,
            effective_at: at,
            available_at: at,
            sequence,
            expected_revision: ledger.projection.revision(),
            action: FinancialAction::CancelBondOrder {
                order_id: id.to_owned(),
            },
        };
        ledger
            .orders
            .apply_mixed_event(&mut ledger.projection, &self.book, event, at)?;
        self.observe(ledger, id, at, Transition::Canceled)?;
        ledger.runtime_orders.remove(id);
        Ok(())
    }

    fn match_automatic_bonds(
        &self,
        ledger: &mut Ledger,
        instrument: InstrumentId,
        at: UnixNanos,
        policy: &MixedAutoMatchPolicy,
    ) -> anyhow::Result<()> {
        let Some(evidence) = ledger
            .bond_evidence
            .get(&instrument)
            .filter(|e| self.bond_evidence_active(e, at))
            .cloned()
        else {
            return Ok(());
        };
        let mut candidates: Vec<_> = ledger
            .projection
            .reserved_bond_orders()
            .filter(|(_, o)| o.limit.instrument == instrument)
            .map(|(id, o)| {
                (
                    id.to_owned(),
                    o.delta > Decimal::ZERO,
                    o.limit.clean_percent,
                    o.reservation_sequence,
                )
            })
            .collect();
        candidates.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then_with(|| if a.1 { b.2.cmp(&a.2) } else { a.2.cmp(&b.2) })
                .then_with(|| a.3.cmp(&b.3))
                .then_with(|| a.0.cmp(&b.0))
        });
        let mut slices = 0_usize;

        for (id, _, _, _) in candidates {
            let fok = ledger.immediate_bonds.get(&id) == Some(&TimeInForce::Fok);
            let before = slices;

            while let Some(order) = ledger.projection.reserved_bond_order(&id).cloned() {
                if order.expires_at.is_some_and(|end| at >= end)
                    || evidence.settlement_at != order.limit.settlement_at
                    || evidence.terms_id != order.limit.terms_id
                {
                    break;
                }
                let depth = ledger
                    .depth
                    .get_mut(&instrument)
                    .context("missing automatic bond book")?;
                let preview = if fok && slices == before {
                    depth.preview_bond_fok_slice(&order, at, policy.max_age_ns)?
                } else {
                    depth.preview_bond_slice(&order, at, policy.max_age_ns)?
                };
                let Some(preview) = preview else {
                    break;
                };
                anyhow::ensure!(slices < 4096, "automatic bond slice budget exceeded");
                slices += 1;
                let qty = preview.quantity.as_decimal();
                let units = whole_native_units(qty)?;
                let fee = policy
                    .fee_per_unit
                    .amount_nanos
                    .checked_mul(units)
                    .context("automatic bond fee overflow")?;
                anyhow::ensure!(
                    units > 0 && fee <= order.fee_bound.amount_nanos,
                    "automatic bond fee exceeds remaining order ceiling"
                );
                let commission = ExactMoney {
                    currency: order.fee_bound.currency,
                    amount_nanos: fee,
                };
                let sequence = ledger
                    .projection
                    .last_sequence()
                    .unwrap_or(0)
                    .checked_add(1)
                    .context("automatic bond sequence overflow")?;
                let identity = serde_json::to_vec(&(
                    ledger.projection.scope(),
                    instrument,
                    &id,
                    at,
                    sequence,
                    preview.source_sequence,
                ))?;
                let digest = blake3::hash(&identity).to_hex();
                let trade_id = format!("sim-{}", &digest.as_str()[..32]);
                let quote = evidence.quote_at(at, preview.price.as_decimal());
                let action = if qty < order.delta.abs() {
                    FinancialAction::PartiallyExecuteReservedBondOrder {
                        order_id: id.clone(),
                        trade_id: trade_id.clone(),
                        quote,
                        quantity: qty,
                        commission,
                    }
                } else {
                    FinancialAction::ExecuteReservedBondOrder {
                        order_id: id.clone(),
                        trade_id: trade_id.clone(),
                        quote,
                        commission,
                    }
                };
                let event = FinancialEvent {
                    scope: ledger.projection.scope().clone(),
                    event_id: trade_id.clone(),
                    source_sha256: policy.source_sha256.clone(),
                    effective_at: at,
                    available_at: at,
                    sequence,
                    expected_revision: ledger.projection.revision(),
                    action,
                };
                anyhow::ensure!(
                    depth
                        .execute(
                            &mut ledger.projection,
                            &self.book,
                            event,
                            at,
                            policy.max_age_ns
                        )?
                        .is_some(),
                    "automatic bond executable depth changed during matching"
                );
                anyhow::ensure!(
                    ledger
                        .orders
                        .collateral(&ledger.projection, &self.book, at)?
                        .available()?
                        .amount_nanos
                        >= 0,
                    "insufficient shared collateral after automatic bond match"
                );
                self.observe(
                    ledger,
                    &id,
                    at,
                    Transition::Filled {
                        trade: &trade_id,
                        price: preview.price,
                        quantity: preview.quantity,
                        commission,
                    },
                )?;

                if ledger.projection.reserved_bond_order(&id).is_none() {
                    ledger.runtime_orders.remove(&id);
                }
            }

            // Fail the whole staged ledger if execution ever diverges from
            // the full-depth preview. No partial FOK may reach the cache.
            anyhow::ensure!(
                !fok || slices == before || ledger.projection.reserved_bond_order(&id).is_none(),
                "mixed bond FOK left a partial execution"
            );
        }
        Ok(())
    }

    // Only opted-in automatic bond orders/fills may use the generated clock
    // transitions. Explicit replay retains its original evidence boundary.
    fn advance_automatic_bonds(&self, ledger: &mut Ledger, at: UnixNanos) -> anyhow::Result<()> {
        if ledger.projection.next_bond_deadline() != Some(at) {
            return Ok(());
        }
        let automatic = |instrument: InstrumentId| ledger.auto_match.contains_key(&instrument);
        anyhow::ensure!(
            ledger
                .projection
                .reserved_bond_orders()
                .filter(|(_, o)| o.expires_at == Some(at))
                .all(|(_, o)| automatic(o.limit.instrument))
                && ledger
                    .projection
                    .pending_bond_fills()
                    .filter(|f| f.quote.settlement_at == at)
                    .all(|f| automatic(f.quote.instrument)),
            "missing explicit due bond expiry or settlement"
        );
        let mut expired: Vec<_> = ledger
            .projection
            .reserved_bond_orders()
            .filter(|(_, o)| o.expires_at == Some(at))
            .map(|(id, _)| id.to_owned())
            .collect();
        expired.sort_unstable();
        ledger.projection.advance_bond_deadline(&self.book, at)?;
        for id in expired {
            self.observe(ledger, &id, at, Transition::Expired)?;
            ledger.runtime_orders.remove(&id);
        }
        let _ = ledger
            .orders
            .collateral(&ledger.projection, &self.book, at)?;
        Ok(())
    }

    fn manage_margin(
        &self,
        ledger: &mut Ledger,
        at: UnixNanos,
        fx_bids: &mut Vec<MixedFxLiquidationBid>,
    ) -> anyhow::Result<()> {
        let Some(policy) = ledger.margin_policy.clone() else {
            return Ok(());
        };
        let before = ledger
            .orders
            .collateral(&ledger.projection, &self.book, at)?;

        if before.cash_status() == FuturesCashMarginStatus::Funded {
            return Ok(());
        }
        anyhow::ensure!(
            ledger.margin_calls.len() < 100_000,
            "mixed margin report capacity exceeded"
        );
        let mut ids: Vec<_> = ledger
            .orders
            .orders()
            .map(|o| o.id.clone())
            .chain(ledger.orders.cash_orders().map(|o| o.id.clone()))
            .collect();
        ids.sort_unstable();
        let mut canceled = ids.len();
        for id in ids {
            ledger.orders.cancel(&id, at)?;
            self.observe(ledger, &id, at, Transition::Canceled)?;
            ledger.runtime_orders.remove(&id);
        }
        let mut bonds: Vec<_> = ledger
            .projection
            .reserved_bond_orders()
            .map(|(id, o)| (id.to_owned(), o.source_sha256.clone()))
            .collect();
        bonds.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        canceled += bonds.len();
        for (id, source_sha256) in bonds {
            self.cancel_reserved_bond(ledger, &id, at, source_sha256, "mixed-margin-cancel")?;
        }
        let (mut fx_liquidation_fills, mut fx_liquidation_net_nanos) = if policy.liquidate {
            self.liquidate_fx(ledger, at, fx_bids)?
        } else {
            (0, 0)
        };
        let mut fills = 0_usize;

        if policy.liquidate {
            // Deterministic simulation priority: variation-margin exposure,
            // then premium shorts, then settled liquid cash assets.
            // A real broker may choose a different order.
            let mut candidates: Vec<_> = ledger
                .projection
                .positions()
                .filter(|(_, position)| {
                    !position.quantity().is_zero()
                        && (position.currency() == self.opening.currency
                            || position.treatment() == PositionTreatment::Spot)
                })
                .filter_map(|(id, position)| {
                    let priority = match position.treatment() {
                        PositionTreatment::Spot if position.currency() != self.opening.currency => {
                            3
                        }
                        PositionTreatment::Futures(_) | PositionTreatment::MarginedOption(_) => 0,
                        PositionTreatment::PremiumOption if position.quantity() < Decimal::ZERO => {
                            1
                        }
                        PositionTreatment::Spot | PositionTreatment::PremiumOption => 2,
                        PositionTreatment::Bond => return None,
                    };
                    Some((priority, id.to_owned(), position.instrument()))
                })
                .collect();
            candidates.sort_unstable();
            'positions: for (_, id, instrument) in candidates {
                let Some(fee) = ledger.auto_match.get(&instrument).cloned() else {
                    continue;
                };

                loop {
                    let collateral =
                        ledger
                            .orders
                            .collateral(&ledger.projection, &self.book, at)?;

                    if !matches!(
                        collateral.cash_status(),
                        FuturesCashMarginStatus::MaintenanceDeficit
                            | FuturesCashMarginStatus::NegativeCash
                    ) {
                        break 'positions;
                    }
                    let Some(depth) = ledger.depth.get_mut(&instrument) else {
                        break;
                    };

                    if !ledger.sessions.can_match(
                        instrument,
                        depth.book().ts_last,
                        depth.last_available(),
                    ) || depth.book().update_count == 0
                        || depth.book().ts_last.is_zero()
                        || at.as_u64().saturating_sub(depth.book().ts_last.as_u64())
                            > fee.max_age_ns
                    {
                        break;
                    }
                    let Some(position) = ledger
                        .projection
                        .position(&id)
                        .filter(|p| !p.quantity().is_zero())
                    else {
                        break;
                    };
                    let treatment = position.treatment();
                    let Some(preview) = preview_cash_futures_liquidation(
                        depth.book(),
                        &ledger.projection,
                        &self.book,
                        &id,
                        at,
                        fee.max_age_ns,
                    )?
                    else {
                        break;
                    };
                    anyhow::ensure!(fills < 4096, "mixed liquidation slice budget exceeded");
                    let quantity = preview.quantity.as_decimal();
                    let units = whole_native_units(quantity)?;
                    let commission = ExactMoney {
                        currency: fee.fee_per_unit.currency,
                        amount_nanos: fee
                            .fee_per_unit
                            .amount_nanos
                            .checked_mul(units)
                            .context("mixed liquidation fee overflow")?,
                    };
                    let terms = self.book.resolve(instrument, at, at)?;
                    let sequence = ledger
                        .projection
                        .last_sequence()
                        .unwrap_or(0)
                        .checked_add(1)
                        .context("mixed liquidation sequence overflow")?;
                    let key = serde_json::to_vec(&(
                        ledger.projection.scope(),
                        &id,
                        at,
                        sequence,
                        preview.source_sequence,
                    ))?;
                    let digest = blake3::hash(&key).to_hex();
                    let trade_id = format!("liq-{}", &digest.as_str()[..32]);
                    let event = FinancialEvent {
                        scope: ledger.projection.scope().clone(),
                        event_id: trade_id.clone(),
                        source_sha256: fee.source_sha256.clone(),
                        effective_at: at,
                        available_at: at,
                        sequence,
                        expected_revision: ledger.projection.revision(),
                        action: FinancialAction::Fill {
                            position_id: id.clone(),
                            instrument,
                            terms_id: terms.id.clone(),
                            treatment,
                            trade_id,
                            delta: if preview.side == OrderSide::Buy {
                                quantity
                            } else {
                                -quantity
                            },
                            price: preview.price.as_decimal(),
                            accrued_per_bond: None,
                            commission,
                        },
                    };
                    // Try a same-boundary executable FX bid before a standalone
                    // foreign sale. The bid is consumed only after both legs commit.
                    let mut paired = false;

                    if treatment == PositionTreatment::Spot
                        && commission.currency != self.opening.currency
                    {
                        let net = terms
                            .money
                            .consideration(
                                preview.price.as_decimal(),
                                quantity,
                                QuantityUnit::Native,
                            )?
                            .checked_sub(commission)?;

                        if net.amount_nanos > 0 {
                            for index in 0..fx_bids.len() {
                                let bid = &fx_bids[index];
                                if bid.lot.currency != commission.currency {
                                    continue;
                                }
                                anyhow::ensure!(
                                    bid.available_at == at,
                                    "paired FX bid outside execution clock"
                                );
                                let lots = (net.amount_nanos / bid.lot.amount_nanos)
                                    .min(i128::from(bid.capacity_lots));

                                if lots <= 0 {
                                    continue;
                                }
                                let amount = bid
                                    .lot
                                    .amount_nanos
                                    .checked_mul(lots)
                                    .context("paired FX quantity overflow")?;
                                let fx_fee = ExactMoney {
                                    currency: self.opening.currency,
                                    amount_nanos: bid
                                        .commission_per_lot
                                        .amount_nanos
                                        .checked_mul(lots)
                                        .context("paired FX commission overflow")?,
                                };
                                let foreign = ExactMoney {
                                    currency: bid.lot.currency,
                                    amount_nanos: -amount,
                                };
                                native(foreign)?;
                                native(fx_fee)?;
                                let key = serde_json::to_vec(&(
                                    ledger.projection.scope(),
                                    &bid.id,
                                    at,
                                    sequence,
                                ))?;
                                let conversion = FinancialEvent {
                                    scope: ledger.projection.scope().clone(),
                                    event_id: format!(
                                        "mixed-fx-liquidation:{}",
                                        blake3::hash(&key).to_hex()
                                    ),
                                    source_sha256: bid.source_sha256.clone(),
                                    effective_at: at,
                                    available_at: at,
                                    sequence: sequence
                                        .checked_add(1)
                                        .context("paired FX sequence overflow")?,
                                    expected_revision: event
                                        .expected_revision
                                        .checked_add(1)
                                        .context("paired FX revision overflow")?,
                                    action: FinancialAction::FxConversion {
                                        foreign,
                                        rub_per_unit: bid.rub_per_unit,
                                        commission: fx_fee,
                                    },
                                };

                                if depth
                                    .execute_foreign_spot_fx_liquidation(
                                        &mut ledger.orders,
                                        &mut ledger.projection,
                                        &self.book,
                                        event.clone(),
                                        conversion,
                                        at,
                                        fee.max_age_ns,
                                    )?
                                    .is_some()
                                {
                                    let cash = ledger
                                        .projection
                                        .balance(self.opening.currency)
                                        .context("missing paired RUB wallet")?;
                                    fx_liquidation_net_nanos = fx_liquidation_net_nanos
                                        .checked_add(
                                            cash.checked_sub(collateral.cash.amount_nanos)
                                                .context("paired FX proceeds overflow")?,
                                        )
                                        .context("aggregate FX proceeds overflow")?;
                                    fx_liquidation_fills += 1;
                                    let consumed = u64::try_from(lots)
                                        .context("paired FX lot count overflow")?;
                                    fx_bids[index].capacity_lots = fx_bids[index]
                                        .capacity_lots
                                        .checked_sub(consumed)
                                        .context("paired FX bid overconsumption")?;

                                    if fx_bids[index].capacity_lots == 0 {
                                        fx_bids.remove(index);
                                    }
                                    paired = true;
                                    break;
                                }
                            }
                        }
                    }

                    if !paired
                        && depth
                            .execute_futures_liquidation(
                                &mut ledger.orders,
                                &mut ledger.projection,
                                &self.book,
                                event,
                                at,
                                fee.max_age_ns,
                            )?
                            .is_none()
                    {
                        // An uneconomic cash asset slice must not consume
                        // depth or prevent trying other positions.
                        break;
                    }
                    fills += 1;
                }
            }
        }
        let deferred_bond_sales = if policy.liquidate {
            self.liquidate_bonds(ledger, at)?
        } else {
            0
        };
        let pending_bond_sale_net_nanos = self.pending_bond_sale_net(ledger)?;
        let after = ledger
            .orders
            .collateral(&ledger.projection, &self.book, at)?;
        ledger.margin_calls.push(MixedMarginCall {
            at,
            before_cash_nanos: before.cash.amount_nanos,
            before_required_nanos: before.required.amount_nanos,
            before_maintenance_nanos: before.maintenance_required()?.amount_nanos,
            canceled_orders: canceled,
            liquidation_fills: fills,
            fx_liquidation_fills,
            fx_liquidation_net_nanos,
            deferred_bond_sales,
            pending_bond_sale_net_nanos,
            after_cash_nanos: after.cash.amount_nanos,
            after_required_nanos: after.required.amount_nanos,
            after_maintenance_nanos: after.maintenance_required()?.amount_nanos,
        });
        Ok(())
    }

    // A bid is usable only at its availability boundary, up to its remaining lots.
    // Prefer owned FX cash to selling other positions. Bids have deterministic
    // currency/price/id priority and execution is bounded by published lots.
    fn liquidate_fx(
        &self,
        ledger: &mut Ledger,
        at: UnixNanos,
        bids: &mut Vec<MixedFxLiquidationBid>,
    ) -> anyhow::Result<(usize, i128)> {
        bids.sort_unstable_by(|a, b| {
            a.lot
                .currency
                .code
                .as_str()
                .cmp(b.lot.currency.code.as_str())
                .then_with(|| b.rub_per_unit.cmp(&a.rub_per_unit))
                .then_with(|| a.id.cmp(&b.id))
        });
        let mut fills = 0_usize;
        let mut proceeds = 0_i128;

        for mut bid in std::mem::take(bids) {
            let collateral = ledger
                .orders
                .collateral(&ledger.projection, &self.book, at)?;

            if !matches!(
                collateral.cash_status(),
                FuturesCashMarginStatus::MaintenanceDeficit | FuturesCashMarginStatus::NegativeCash
            ) {
                bids.push(bid);
                continue;
            }
            anyhow::ensure!(
                bid.available_at == at,
                "FX liquidation bid outside execution clock"
            );
            let balance = ledger
                .projection
                .balance(bid.lot.currency)
                .context("missing FX bid wallet")?;
            let lots = (balance / bid.lot.amount_nanos).min(i128::from(bid.capacity_lots));
            if lots <= 0 {
                bids.push(bid);
                continue;
            }
            let quantity = bid
                .lot
                .amount_nanos
                .checked_mul(lots)
                .context("FX liquidation quantity overflow")?;
            let commission = ExactMoney {
                currency: self.opening.currency,
                amount_nanos: bid
                    .commission_per_lot
                    .amount_nanos
                    .checked_mul(lots)
                    .context("FX liquidation fee overflow")?,
            };
            let foreign = ExactMoney {
                currency: bid.lot.currency,
                amount_nanos: -quantity,
            };
            native(foreign)?;
            native(commission)?;
            let sequence = ledger
                .projection
                .last_sequence()
                .unwrap_or(0)
                .checked_add(1)
                .context("FX liquidation sequence overflow")?;
            let key = serde_json::to_vec(&(ledger.projection.scope(), &bid.id, at, sequence))?;
            let event = FinancialEvent {
                scope: ledger.projection.scope().clone(),
                event_id: format!("mixed-fx-liquidation:{}", blake3::hash(&key).to_hex()),
                source_sha256: bid.source_sha256.clone(),
                effective_at: at,
                available_at: at,
                sequence,
                expected_revision: ledger.projection.revision(),
                action: FinancialAction::FxConversion {
                    foreign,
                    rub_per_unit: bid.rub_per_unit,
                    commission,
                },
            };

            if ledger
                .orders
                .try_execute_fx_liquidation(&mut ledger.projection, &self.book, event, at)?
                .is_some()
            {
                let after = ledger
                    .projection
                    .balance(self.opening.currency)
                    .context("missing RUB liquidation wallet")?;
                proceeds = proceeds
                    .checked_add(
                        after
                            .checked_sub(collateral.cash.amount_nanos)
                            .context("FX liquidation proceeds overflow")?,
                    )
                    .context("aggregate FX liquidation proceeds overflow")?;
                fills += 1;
                bid.capacity_lots = bid
                    .capacity_lots
                    .checked_sub(u64::try_from(lots)?)
                    .context("FX bid overconsumption")?;

                if bid.capacity_lots > 0 {
                    bids.push(bid);
                }
            } else {
                bids.push(bid);
            }
        }
        Ok((fills, proceeds))
    }

    // Pending receivables are used only to avoid scheduling redundant sales,
    // never to admit trades, clear a margin breach or fund the native wallet.
    fn pending_bond_sale_net(&self, ledger: &Ledger) -> anyhow::Result<i128> {
        ledger
            .projection
            .pending_bond_fills()
            .filter(|fill| fill.delta < Decimal::ZERO)
            .try_fold(0_i128, |sum, fill| {
                let gross = fill
                    .quote
                    .consideration(&self.book, fill.delta.abs(), QuantityUnit::Native)?
                    .dirty()?;
                let net = gross
                    .amount_nanos
                    .checked_sub(fill.commission.amount_nanos)
                    .context("pending bond proceeds overflow")?;
                sum.checked_add(net)
                    .context("aggregate pending bond proceeds overflow")
            })
    }

    fn liquidate_bonds(&self, ledger: &mut Ledger, at: UnixNanos) -> anyhow::Result<usize> {
        let mut candidates: Vec<_> = ledger
            .projection
            .positions()
            .filter(|(_, position)| {
                position.treatment() == PositionTreatment::Bond
                    && position.quantity() > Decimal::ZERO
            })
            .map(|(id, position)| (id.to_owned(), position.instrument()))
            .collect();
        candidates.sort_unstable();
        let mut sales = 0_usize;

        for (id, instrument) in candidates {
            let collateral = ledger
                .orders
                .collateral(&ledger.projection, &self.book, at)?;
            if collateral.cash_status() != FuturesCashMarginStatus::MaintenanceDeficit {
                break;
            }
            let deficit = collateral
                .maintenance_required()?
                .checked_sub(collateral.cash)?
                .amount_nanos;
            // Maintenance already includes reserved commission on pending sales.
            // Compare gross receivable (net plus reserved fees) to avoid double
            // counting that fee in the projected coverage test.
            let pending = ledger
                .projection
                .pending_bond_fills()
                .filter(|fill| fill.delta < Decimal::ZERO)
                .try_fold(0_i128, |sum, fill| {
                    let gross = fill
                        .quote
                        .consideration(&self.book, fill.delta.abs(), QuantityUnit::Native)?
                        .dirty()?;
                    sum.checked_add(gross.amount_nanos)
                        .context("pending bond gross overflow")
                })?;

            if pending >= deficit {
                break;
            }

            if ledger
                .projection
                .pending_bond_fills()
                .any(|fill| fill.position_id == id)
                || ledger.projection.available_bond_title(&id)?.is_zero()
            {
                continue;
            }
            let Some(policy) = ledger.auto_match.get(&instrument) else {
                continue;
            };
            let Some(evidence) = ledger
                .bond_evidence
                .get(&instrument)
                .filter(|e| self.bond_evidence_active(e, at))
            else {
                continue;
            };

            if ledger
                .projection
                .buyback_settlement_at(&id)
                .is_some_and(|due| evidence.settlement_at >= due)
            {
                continue;
            }

            if self
                .samples
                .last()
                .is_some_and(|sample| evidence.settlement_at > sample.at)
            {
                continue;
            }
            let Some(depth) = ledger.depth.get_mut(&instrument) else {
                continue;
            };

            if !ledger
                .sessions
                .can_match(instrument, depth.book().ts_last, depth.last_available())
                || depth.book().update_count == 0
                || depth.book().ts_last.is_zero()
                || at.as_u64().saturating_sub(depth.book().ts_last.as_u64()) > policy.max_age_ns
            {
                continue;
            }
            let Some(preview) = preview_cash_futures_liquidation(
                depth.book(),
                &ledger.projection,
                &self.book,
                &id,
                at,
                policy.max_age_ns,
            )?
            else {
                continue;
            };
            anyhow::ensure!(sales < 4096, "bond liquidation budget exceeded");
            let quantity = preview.quantity.as_decimal();
            let units = whole_native_units(quantity)?;
            let commission = ExactMoney {
                currency: policy.fee_per_unit.currency,
                amount_nanos: policy
                    .fee_per_unit
                    .amount_nanos
                    .checked_mul(units)
                    .context("bond liquidation fee overflow")?,
            };
            let sequence = ledger
                .projection
                .last_sequence()
                .unwrap_or(0)
                .checked_add(1)
                .context("bond liquidation sequence overflow")?;
            let key = serde_json::to_vec(&(
                ledger.projection.scope(),
                instrument,
                &id,
                at,
                sequence,
                preview.source_sequence,
            ))?;
            let digest = blake3::hash(&key).to_hex();
            let trade_id = format!("liq-{}", &digest.as_str()[..32]);
            let event = FinancialEvent {
                scope: ledger.projection.scope().clone(),
                event_id: trade_id.clone(),
                source_sha256: policy.source_sha256.clone(),
                effective_at: at,
                available_at: at,
                sequence,
                expected_revision: ledger.projection.revision(),
                action: FinancialAction::ReserveBondFill {
                    position_id: id,
                    trade_id,
                    quote: evidence.quote_at(at, preview.price.as_decimal()),
                    delta: -quantity,
                    commission,
                },
            };

            if depth
                .execute_bond_liquidation(
                    &mut ledger.orders,
                    &mut ledger.projection,
                    &self.book,
                    event,
                    at,
                    policy.max_age_ns,
                )?
                .is_some()
            {
                sales += 1;
            }
        }
        Ok(sales)
    }

    // The mixed projection, rather than a generic Position cache, owns title.
    // Reconstruct from admitted fills and the supplied settlement calendar.
    fn apply_dividend(
        &self,
        ledger: &mut Ledger,
        dividend: &DatedDividend,
        at: UnixNanos,
        payment: bool,
        withholding: Option<&MixedDividendWithholding>,
    ) -> anyhow::Result<()> {
        use nautilus_model::financial::{
            ClaimPayment, DeliveryTarget, Entitlement, RightKind, TitleMovement,
        };
        let currency = self
            .book
            .resolve(
                dividend.instrument,
                dividend.detach_at(),
                dividend.detach_at(),
            )?
            .money
            .currency;
        anyhow::ensure!(
            ledger.projection.balance(currency).is_some(),
            "missing dividend settlement wallet"
        );
        let action = if payment {
            let claim = ledger
                .projection
                .claim(&dividend.claim_id)
                .context("missing mixed dividend claim")?;
            anyhow::ensure!(
                !claim.settled()
                    && claim.quantity() >= Decimal::ZERO
                    && claim.currency() == currency,
                "invalid mixed dividend claim"
            );
            let total = claim
                .outstanding()
                .context("missing mixed dividend amount")?;
            let tax = withholding.map_or(0, |evidence| evidence.tax.amount_nanos);
            anyhow::ensure!(
                tax <= total
                    && withholding
                        .is_none_or(|evidence| evidence.tax.currency == currency
                            && evidence.available_at <= at),
                "dividend withholding exceeds gross entitlement or lacks valid evidence"
            );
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
            })
        } else {
            let mut titles: Vec<TitleMovement> = Vec::new();
            let mut totals = BTreeMap::<String, Decimal>::new();

            for (event, _) in ledger.projection.committed_events() {
                match &event.action {
                    FinancialAction::Fill { position_id, instrument, treatment, trade_id, delta, .. }
                        if *instrument == dividend.instrument => {
                        anyhow::ensure!(*treatment == PositionTreatment::Spot, "dividend requires spot title");
                        let total = totals.entry(position_id.clone()).or_default();
                        *total = total.checked_add(*delta).context("mixed dividend title overflow")?;
                        anyhow::ensure!(*total >= Decimal::ZERO, "short mixed dividend title");
                        titles.push(TitleMovement {
                            title_id: trade_id.clone(), position_id: position_id.clone(), quantity: *delta,
                            acquired_basis_nanos: 0, trade_at: event.effective_at,
                            settled_at: dividend.settled_at(event.effective_at)?,
                        });
                    }
                    FinancialAction::SecurityExchange { source_position_id, target_position_id, source, target,
                        source_quantity, target_quantity, .. } if *source == dividend.instrument || *target == dividend.instrument => {
                        anyhow::ensure!(event.effective_at < dividend.record_at.min(dividend.ex_at)
                            && titles.iter().all(|title| title.settled_at <= event.effective_at),
                            "security exchange overlaps dividend cutoff or unsettled title");
                        let (id, delta) = if *source == dividend.instrument {
                            (source_position_id, -*source_quantity)
                        } else { (target_position_id, *target_quantity) };
                        let total = totals.entry(id.clone()).or_default();
                        *total = total.checked_add(delta).context("exchanged dividend title overflow")?;
                        anyhow::ensure!(*total >= Decimal::ZERO, "exchanged dividend title underflow");
                        titles.push(TitleMovement {
                            title_id: event.event_id.clone(), position_id: id.clone(), quantity: delta,
                            acquired_basis_nanos: 0, trade_at: event.effective_at, settled_at: event.effective_at,
                        });
                    }
                    FinancialAction::StockSplit { instrument, terms_id, numerator, denominator, cash_in_lieu, .. }
                        if *instrument == dividend.instrument => {
                        // Only an unambiguous successor-basis cutoff is admitted.
                        // A split cannot retroactively re-denominate a detached right,
                        // or silently transform an unsettled pre-split trade.
                        anyhow::ensure!(event.effective_at < dividend.record_at.min(dividend.ex_at)
                            && titles.iter().all(|title| title.settled_at <= event.effective_at),
                            "dividend cutoff overlaps split or unsettled pre-split title");
                        let terms = self.book.get(terms_id).context("missing split title terms")?;
                        anyhow::ensure!(terms.instrument == *instrument && terms.money.currency == currency,
                            "split title terms mismatch");
                        let mut normalized = Vec::new();

                        for (id, total) in &mut totals {
                            if total.is_zero() {
                                anyhow::ensure!(!cash_in_lieu.contains_key(id), "compensation for flat dividend title");
                                continue;
                            }
                            let (quantity, residual) = FinancialPosition::stock_split_title(
                                *total, *numerator, *denominator, terms.money.quantity_increment)?;
                            anyhow::ensure!(residual == cash_in_lieu.contains_key(id),
                                "split compensation and dividend title disagree");
                            *total = quantity;
                            if quantity.is_zero() { continue; }
                            let key = serde_json::to_vec(&(&event.event_id, id))?;
                            normalized.push(TitleMovement {
                                title_id: format!("split-title:{}", blake3::hash(&key).to_hex()),
                                position_id: id.clone(), quantity, acquired_basis_nanos: 0,
                                trade_at: event.effective_at, settled_at: event.effective_at,
                            });
                        }
                        titles = normalized;
                    }
                    FinancialAction::SettleDerivative(instruction) if instruction.delivery.as_ref().is_some_and(|delivery|
                        matches!(&delivery.target, DeliveryTarget::Position { instrument, .. } if *instrument == dividend.instrument)) =>
                        anyhow::bail!("mixed dividend physical delivery title requires explicit calendar support"),
                    _ => {}
                }
            }

            for (id, position) in ledger
                .projection
                .positions()
                .filter(|(_, position)| position.instrument() == dividend.instrument)
            {
                anyhow::ensure!(
                    position.treatment() == PositionTreatment::Spot
                        && position.currency() == currency
                        && totals.remove(id).unwrap_or_default() == position.quantity(),
                    "mixed dividend journal and retained title disagree"
                );
            }
            anyhow::ensure!(
                totals.values().all(Decimal::is_zero),
                "unreconciled mixed dividend title"
            );
            FinancialAction::DetachRight(Entitlement {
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
            })
        };
        let sequence = ledger
            .projection
            .last_sequence()
            .unwrap_or(0)
            .checked_add(1)
            .context("mixed dividend sequence overflow")?;
        let key =
            serde_json::to_vec(&(ledger.projection.scope(), &dividend.claim_id, payment, at))?;
        let event = FinancialEvent {
            scope: ledger.projection.scope().clone(),
            event_id: format!("mixed-dividend:{}", blake3::hash(&key).to_hex()),
            source_sha256: withholding.map_or_else(
                || dividend.source_sha256.clone(),
                |evidence| evidence.source_sha256.clone(),
            ),
            effective_at: at,
            available_at: at,
            sequence,
            expected_revision: ledger.projection.revision(),
            action,
        };
        ledger
            .orders
            .apply_mixed_event(&mut ledger.projection, &self.book, event, at)?;
        let claim = ledger
            .projection
            .claim(&dividend.claim_id)
            .context("missing admitted dividend")?;
        anyhow::ensure!(
            claim.quantity() >= Decimal::ZERO && claim.settled() == payment,
            "invalid mixed dividend lifecycle"
        );
        Ok(())
    }

    fn apply_bond_coupon(
        &self,
        ledger: &mut Ledger,
        coupon: &super::dated_bond_settlement::ScheduledBondCoupon,
        at: UnixNanos,
        payment: bool,
    ) -> anyhow::Result<()> {
        use nautilus_model::financial::{ClaimPayment, RightKind, TitleMovement};
        let e = &coupon.entitlement;
        let instrument = e.instrument;
        let action = if payment {
            let claim = ledger
                .projection
                .claim(&e.claim_id)
                .context("missing detached coupon")?;
            anyhow::ensure!(
                !claim.settled()
                    && claim.kind() == RightKind::Coupon
                    && claim.quantity() >= Decimal::ZERO,
                "invalid retained coupon claim"
            );
            let total = claim.outstanding().context("unknown coupon payment")?;
            FinancialAction::PayRight(ClaimPayment {
                claim_id: e.claim_id.clone(),
                instrument,
                kind: RightKind::Coupon,
                total,
                paid: total,
                tax: 0,
                final_payment: true,
                supersedes: None,
                funding: vec![],
            })
        } else {
            anyhow::ensure!(
                !ledger.expired.contains(&instrument)
                    && !ledger
                        .projection
                        .pending_bond_fills()
                        .any(|fill| fill.quote.instrument == instrument),
                "coupon boundary crosses pending settlement or redemption"
            );
            let mut ids: Vec<_> = ledger
                .projection
                .reserved_bond_orders()
                .filter(|(_, order)| order.limit.instrument == instrument)
                .map(|(id, _)| id.to_owned())
                .collect();
            ids.sort_unstable();
            for id in ids {
                let sequence = ledger
                    .projection
                    .last_sequence()
                    .unwrap_or(0)
                    .checked_add(1)
                    .context("coupon cancellation sequence overflow")?;
                let key = serde_json::to_vec(&(ledger.projection.scope(), &e.claim_id, &id, at))?;
                let event = FinancialEvent {
                    scope: ledger.projection.scope().clone(),
                    event_id: format!("mixed-coupon-cancel:{}", blake3::hash(&key).to_hex()),
                    source_sha256: coupon.source_sha256.clone(),
                    effective_at: at,
                    available_at: at,
                    sequence,
                    expected_revision: ledger.projection.revision(),
                    action: FinancialAction::CancelBondOrder {
                        order_id: id.clone(),
                    },
                };
                ledger.projection.apply(&self.book, event)?;
                self.observe(ledger, &id, at, Transition::Canceled)?;
                ledger.runtime_orders.remove(&id);
            }
            let mut titles = Vec::new();
            let mut totals: BTreeMap<String, Decimal> = BTreeMap::new();
            let mut last_row: BTreeMap<String, usize> = BTreeMap::new();

            for (event, _) in ledger.projection.committed_events() {
                if let FinancialAction::SettledBondFill {
                    position_id,
                    trade_id,
                    quote,
                    delta,
                    ..
                } = &event.action
                {
                    if quote.instrument != instrument {
                        continue;
                    }
                    anyhow::ensure!(
                        quote.trade_at < e.ex_at && quote.settlement_at <= e.record_at,
                        "coupon title settlement crosses cutoff"
                    );
                    let total = totals.entry(position_id.clone()).or_default();
                    *total = total.checked_add(*delta).context("coupon title overflow")?;
                    anyhow::ensure!(*total >= Decimal::ZERO, "short coupon title");
                    last_row.insert(position_id.clone(), titles.len());
                    titles.push(TitleMovement {
                        title_id: trade_id.clone(),
                        position_id: position_id.clone(),
                        quantity: *delta,
                        acquired_basis_nanos: 0,
                        trade_at: quote.trade_at,
                        settled_at: quote.settlement_at,
                    });
                } else if let FinancialAction::BondBuyback {
                    position_id,
                    instrument: id,
                    quantity,
                    ..
                } = &event.action
                {
                    if *id != instrument {
                        continue;
                    }
                    anyhow::ensure!(
                        event.effective_at < e.ex_at,
                        "buyback overlaps coupon cutoff"
                    );
                    let total = totals.entry(position_id.clone()).or_default();
                    *total = total
                        .checked_sub(*quantity)
                        .context("coupon buyback title overflow")?;
                    anyhow::ensure!(*total >= Decimal::ZERO, "buyback exceeds coupon title");
                    last_row.insert(position_id.clone(), titles.len());
                    titles.push(TitleMovement {
                        title_id: event.event_id.clone(),
                        position_id: position_id.clone(),
                        quantity: -*quantity,
                        acquired_basis_nanos: 0,
                        trade_at: event.effective_at,
                        settled_at: event.effective_at,
                    });
                }
            }

            for (id, position) in ledger
                .projection
                .positions()
                .filter(|(_, p)| p.instrument() == instrument)
            {
                anyhow::ensure!(
                    position.treatment() == PositionTreatment::Bond
                        && totals.remove(id).unwrap_or_default() == position.quantity(),
                    "coupon journal and retained title disagree"
                );

                if !position.quantity().is_zero() {
                    let index = *last_row.get(id).context("missing coupon title movement")?;
                    titles[index].acquired_basis_nanos = position.accrued_basis();
                }
            }
            anyhow::ensure!(
                totals.values().all(Decimal::is_zero),
                "unreconciled coupon title"
            );
            let mut entitlement = e.clone();
            entitlement.titles = titles;

            if let Some(depth) = ledger.depth.get_mut(&instrument) {
                *depth = BondReplayDepth::new(instrument);
            }
            ledger.bond_evidence.remove(&instrument);
            ledger.split_clocks.insert(instrument, at);
            FinancialAction::DetachRight(entitlement)
        };
        let sequence = ledger
            .projection
            .last_sequence()
            .unwrap_or(0)
            .checked_add(1)
            .context("mixed coupon sequence overflow")?;
        let key = serde_json::to_vec(&(ledger.projection.scope(), &e.claim_id, payment, at))?;
        let event = FinancialEvent {
            scope: ledger.projection.scope().clone(),
            event_id: format!("mixed-coupon:{}", blake3::hash(&key).to_hex()),
            source_sha256: coupon.source_sha256.clone(),
            effective_at: at,
            available_at: at,
            sequence,
            expected_revision: ledger.projection.revision(),
            action,
        };
        ledger
            .orders
            .apply_mixed_event(&mut ledger.projection, &self.book, event, at)?;
        Ok(())
    }

    fn apply_bond_buyback(
        &self,
        ledger: &mut Ledger,
        buyback: &MixedBondBuyback,
        at: UnixNanos,
        acceptance: bool,
    ) -> anyhow::Result<()> {
        let instrument = buyback.instrument;
        let source = if acceptance {
            &buyback.acceptance_source_sha256
        } else {
            &buyback.source_sha256
        };
        anyhow::ensure!(
            !ledger.expired.contains(&instrument)
                && !ledger
                    .projection
                    .pending_bond_fills()
                    .any(|fill| fill.quote.instrument == instrument),
            "buyback crosses pending settlement or redemption"
        );
        let mut ids: Vec<_> = ledger
            .projection
            .reserved_bond_orders()
            .filter(|(_, order)| order.limit.instrument == instrument)
            .map(|(id, _)| id.to_owned())
            .collect();
        ids.sort_unstable();
        for id in ids {
            let sequence = ledger
                .projection
                .last_sequence()
                .unwrap_or(0)
                .checked_add(1)
                .context("buyback cancellation sequence overflow")?;
            let key = serde_json::to_vec(&(ledger.projection.scope(), &buyback.offer_id, &id, at))?;
            let event = FinancialEvent {
                scope: ledger.projection.scope().clone(),
                event_id: format!("mixed-buyback-cancel:{}", blake3::hash(&key).to_hex()),
                source_sha256: source.clone(),
                effective_at: at,
                available_at: at,
                sequence,
                expected_revision: ledger.projection.revision(),
                action: FinancialAction::CancelBondOrder {
                    order_id: id.clone(),
                },
            };
            ledger.projection.apply(&self.book, event)?;
            self.observe(ledger, &id, at, Transition::Canceled)?;
            ledger.runtime_orders.remove(&id);
        }
        let sequence = ledger
            .projection
            .last_sequence()
            .unwrap_or(0)
            .checked_add(1)
            .context("buyback sequence overflow")?;
        let key = serde_json::to_vec(&(
            ledger.projection.scope(),
            instrument,
            &buyback.offer_id,
            &buyback.position_id,
            at,
        ))?;
        let event = FinancialEvent {
            scope: ledger.projection.scope().clone(),
            event_id: format!("mixed-buyback:{}", blake3::hash(&key).to_hex()),
            source_sha256: source.clone(),
            effective_at: at,
            available_at: at,
            sequence,
            expected_revision: ledger.projection.revision(),
            action: if acceptance {
                FinancialAction::ReserveBondBuyback {
                    position_id: buyback.position_id.clone(),
                    instrument,
                    terms_id: buyback.terms_id.clone(),
                    offer_id: buyback.offer_id.clone(),
                    quantity: buyback.quantity,
                    settlement_at: buyback.settlement_at,
                }
            } else {
                FinancialAction::BondBuyback {
                    position_id: buyback.position_id.clone(),
                    instrument,
                    terms_id: buyback.terms_id.clone(),
                    offer_id: buyback.offer_id.clone(),
                    quantity: buyback.quantity,
                    paid: buyback.paid,
                    commission: buyback.commission,
                }
            },
        };
        ledger
            .orders
            .apply_mixed_event(&mut ledger.projection, &self.book, event, at)?;
        Ok(())
    }

    fn apply_bond_principal(
        &self,
        ledger: &mut Ledger,
        principal: &ScheduledBondPrincipal,
        at: UnixNanos,
        payment_at: Option<UnixNanos>,
    ) -> anyhow::Result<()> {
        let instrument = principal.instrument;
        anyhow::ensure!(
            !ledger.expired.contains(&instrument)
                && !ledger
                    .projection
                    .pending_bond_fills()
                    .any(|fill| fill.quote.instrument == instrument),
            "bond principal boundary crosses pending settlement or redeemed instrument"
        );
        let open: BTreeSet<_> = ledger
            .projection
            .positions()
            .filter(|(_, position)| {
                position.instrument() == instrument && !position.quantity().is_zero()
            })
            .map(|(id, _)| id.to_owned())
            .collect();
        let payments: BTreeMap<_, _> = principal.payments.iter().cloned().collect();
        anyhow::ensure!(
            payments.len() == principal.payments.len()
                && open.len() == payments.len()
                && open.iter().all(|id| payments.contains_key(id)),
            "principal payment inventory does not cover all retained open title"
        );
        let mut ids: Vec<_> = ledger
            .projection
            .reserved_bond_orders()
            .filter(|(_, order)| order.limit.instrument == instrument)
            .map(|(id, _)| id.to_owned())
            .collect();
        ids.sort_unstable();
        for id in ids {
            let sequence = ledger
                .projection
                .last_sequence()
                .unwrap_or(0)
                .checked_add(1)
                .context("principal cancellation sequence overflow")?;
            let key =
                serde_json::to_vec(&(ledger.projection.scope(), &principal.action_id, &id, at))?;
            let event = FinancialEvent {
                scope: ledger.projection.scope().clone(),
                event_id: format!("mixed-principal-cancel:{}", blake3::hash(&key).to_hex()),
                source_sha256: principal.source_sha256.clone(),
                effective_at: at,
                available_at: at,
                sequence,
                expected_revision: ledger.projection.revision(),
                action: FinancialAction::CancelBondOrder {
                    order_id: id.clone(),
                },
            };
            // Cancel the whole affected inventory before recalculating margin.
            ledger.projection.apply(&self.book, event)?;
            self.observe(ledger, &id, at, Transition::Canceled)?;
            ledger.runtime_orders.remove(&id);
        }

        for (id, paid) in payments {
            let sequence = ledger
                .projection
                .last_sequence()
                .unwrap_or(0)
                .checked_add(1)
                .context("principal payment sequence overflow")?;
            let key =
                serde_json::to_vec(&(ledger.projection.scope(), &principal.action_id, &id, at))?;
            let event = FinancialEvent {
                scope: ledger.projection.scope().clone(),
                event_id: format!("mixed-principal:{}", blake3::hash(&key).to_hex()),
                source_sha256: principal.source_sha256.clone(),
                effective_at: at,
                available_at: at,
                sequence,
                expected_revision: ledger.projection.revision(),
                action: if let Some(payment_at) = payment_at {
                    FinancialAction::DeferredPrincipal {
                        position_id: id,
                        instrument,
                        previous_terms_id: principal.previous_terms_id.clone(),
                        terms_id: principal.terms_id.clone(),
                        amount: paid,
                        payment_at,
                    }
                } else {
                    FinancialAction::Principal {
                        position_id: id,
                        instrument,
                        previous_terms_id: principal.previous_terms_id.clone(),
                        terms_id: principal.terms_id.clone(),
                        paid,
                    }
                },
            };
            ledger
                .orders
                .apply_mixed_event(&mut ledger.projection, &self.book, event, at)?;
        }
        let terms = self.book.resolve(instrument, at, at)?;
        if matches!(terms.money.quotation, QuoteConvention::CleanPercent { nominal, .. } if nominal.is_zero())
        {
            ledger.expired.insert(instrument);
        }

        if let Some(depth) = ledger.depth.get_mut(&instrument) {
            *depth = BondReplayDepth::new(instrument);
        }
        ledger.bond_evidence.remove(&instrument);
        ledger.split_clocks.insert(instrument, at);
        Ok(())
    }

    fn apply_bond_principal_payment(
        &self,
        ledger: &mut Ledger,
        principal: &ScheduledBondPrincipal,
        payment: &MixedCorporatePayment,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(at == payment.at, "principal payment clock mismatch");
        let payments: BTreeMap<_, _> = principal.payments.iter().cloned().collect();
        for (id, paid) in payments {
            let key = serde_json::to_vec(&(
                ledger.projection.scope(),
                &principal.action_id,
                &id,
                principal.effective_at,
            ))?;
            let exchange_event_id = format!("mixed-principal:{}", blake3::hash(&key).to_hex());
            let sequence = ledger
                .projection
                .last_sequence()
                .unwrap_or(0)
                .checked_add(1)
                .context("deferred principal settlement sequence overflow")?;
            let event = FinancialEvent {
                scope: ledger.projection.scope().clone(),
                event_id: format!("mixed-principal-pay:{}", blake3::hash(&key).to_hex()),
                source_sha256: payment.source_sha256.clone(),
                effective_at: at,
                available_at: at,
                sequence,
                expected_revision: ledger.projection.revision(),
                action: FinancialAction::PayCorporateCompensation {
                    exchange_event_id,
                    paid,
                },
            };
            ledger
                .orders
                .apply_mixed_event(&mut ledger.projection, &self.book, event, at)?;
        }
        Ok(())
    }

    fn apply_corporate_resolution(
        &self,
        ledger: &mut Ledger,
        resolution: &MixedCorporateResolution,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(at == resolution.at, "corporate resolution clock mismatch");
        let exchange_event_id = resolution.origin.event_id(ledger.projection.scope())?;
        let key = serde_json::to_vec(&(ledger.projection.scope(), &exchange_event_id, at))?;
        let sequence = ledger
            .projection
            .last_sequence()
            .unwrap_or(0)
            .checked_add(1)
            .context("corporate resolution sequence overflow")?;
        let event = FinancialEvent {
            scope: ledger.projection.scope().clone(),
            event_id: format!("mixed-corporate-resolution:{}", blake3::hash(&key).to_hex()),
            source_sha256: resolution.source_sha256.clone(),
            effective_at: at,
            available_at: at,
            sequence,
            expected_revision: ledger.projection.revision(),
            action: FinancialAction::ResolveCorporateCompensation {
                exchange_event_id,
                paid: resolution.paid,
                written_off: resolution.written_off,
                next_payment_at: resolution.next_payment_at,
            },
        };
        ledger
            .orders
            .apply_mixed_event(&mut ledger.projection, &self.book, event, at)?;
        Ok(())
    }

    fn apply_corporate_payment(
        &self,
        ledger: &mut Ledger,
        exchange: &MixedSecurityExchange,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        let payment = exchange
            .deferred_payment
            .as_ref()
            .context("missing corporate payment evidence")?;
        let (paid, _) = exchange
            .compensation
            .context("missing corporate payment amount")?;
        anyhow::ensure!(at == payment.at, "corporate payment clock mismatch");
        let key = serde_json::to_vec(&(
            ledger.projection.scope(),
            &exchange.source_position_id,
            &exchange.target_position_id,
            exchange.at,
        ))?;
        let exchange_event_id = format!("mixed-security-exchange:{}", blake3::hash(&key).to_hex());
        let sequence = ledger
            .projection
            .last_sequence()
            .unwrap_or(0)
            .checked_add(1)
            .context("corporate payment sequence overflow")?;
        let event = FinancialEvent {
            scope: ledger.projection.scope().clone(),
            event_id: format!("mixed-corporate-pay:{}", blake3::hash(&key).to_hex()),
            source_sha256: payment.source_sha256.clone(),
            effective_at: at,
            available_at: at,
            sequence,
            expected_revision: ledger.projection.revision(),
            action: FinancialAction::PayCorporateCompensation {
                exchange_event_id,
                paid,
            },
        };
        ledger
            .orders
            .apply_mixed_event(&mut ledger.projection, &self.book, event, at)?;
        Ok(())
    }

    fn apply_security_exchange(
        &self,
        ledger: &mut Ledger,
        exchange: &MixedSecurityExchange,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        let affected = |instrument| instrument == exchange.source || instrument == exchange.target;
        anyhow::ensure!(
            !ledger.expired.contains(&exchange.source)
                && !ledger.expired.contains(&exchange.target),
            "security exchange crosses retired instrument"
        );
        let mut ids: Vec<_> = ledger
            .orders
            .orders()
            .filter(|o| affected(o.instrument))
            .map(|o| o.id.clone())
            .chain(
                ledger
                    .orders
                    .cash_orders()
                    .filter(|o| affected(o.instrument))
                    .map(|o| o.id.clone()),
            )
            .collect();
        ids.sort_unstable();
        for id in ids {
            ledger.orders.cancel(&id, at)?;
            self.observe(ledger, &id, at, Transition::Canceled)?;
            ledger.runtime_orders.remove(&id);
        }
        let sequence = ledger
            .projection
            .last_sequence()
            .unwrap_or(0)
            .checked_add(1)
            .context("security exchange sequence overflow")?;
        let key = serde_json::to_vec(&(
            ledger.projection.scope(),
            &exchange.source_position_id,
            &exchange.target_position_id,
            at,
        ))?;
        let event = FinancialEvent {
            scope: ledger.projection.scope().clone(),
            event_id: format!("mixed-security-exchange:{}", blake3::hash(&key).to_hex()),
            source_sha256: exchange.source_sha256.clone(),
            effective_at: at,
            available_at: at,
            sequence,
            expected_revision: ledger.projection.revision(),
            action: FinancialAction::SecurityExchange {
                source_position_id: exchange.source_position_id.clone(),
                target_position_id: exchange.target_position_id.clone(),
                source: exchange.source,
                target: exchange.target,
                source_terms_id: exchange.source_terms_id.clone(),
                target_terms_id: exchange.target_terms_id.clone(),
                source_quantity: exchange.source_quantity,
                target_quantity: exchange.target_quantity,
                numerator: exchange.numerator,
                denominator: exchange.denominator,
                compensation: exchange.compensation,
                compensation_payment_at: exchange
                    .deferred_payment
                    .as_ref()
                    .map(|payment| payment.at),
            },
        };
        ledger
            .orders
            .apply_mixed_event(&mut ledger.projection, &self.book, event, at)?;
        Ok(())
    }

    fn apply_stock_split_payment(
        &self,
        ledger: &mut Ledger,
        split: &MixedStockSplit,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        let payment = split
            .deferred_payment
            .as_ref()
            .context("missing split payment evidence")?;
        anyhow::ensure!(
            at == payment.at,
            "split compensation payment clock mismatch"
        );
        let terms = self
            .book
            .get(&split.terms_id)
            .context("missing original split terms")?;
        let paid = split.cash_in_lieu.values().try_fold(
            ExactMoney {
                currency: terms.money.currency,
                amount_nanos: 0,
            },
            |sum, money| sum.checked_add(*money),
        )?;
        let key = serde_json::to_vec(&(
            ledger.projection.scope(),
            split.instrument,
            &split.terms_id,
            split.at,
        ))?;
        let exchange_event_id = format!("mixed-stock-split:{}", blake3::hash(&key).to_hex());
        let sequence = ledger
            .projection
            .last_sequence()
            .unwrap_or(0)
            .checked_add(1)
            .context("split compensation sequence overflow")?;
        let event = FinancialEvent {
            scope: ledger.projection.scope().clone(),
            event_id: format!("mixed-split-pay:{}", blake3::hash(&key).to_hex()),
            source_sha256: payment.source_sha256.clone(),
            effective_at: at,
            available_at: at,
            sequence,
            expected_revision: ledger.projection.revision(),
            action: FinancialAction::PayCorporateCompensation {
                exchange_event_id,
                paid,
            },
        };
        ledger
            .orders
            .apply_mixed_event(&mut ledger.projection, &self.book, event, at)?;
        Ok(())
    }

    fn apply_stock_split(
        &self,
        ledger: &mut Ledger,
        split: &MixedStockSplit,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        let terms = self.book.resolve(split.instrument, at, at)?;

        if let Some(MixedRuntimeCache { cache, .. }) = self.runtime_cache.borrow().as_ref() {
            let cache = cache.try_borrow()?;
            let definition = cache
                .instrument(&split.instrument)
                .context("missing native split definition")?;
            anyhow::ensure!(
                definition.instrument_class() == InstrumentClass::Spot
                    && definition.settlement_currency() == terms.money.currency
                    && definition.price_increment().as_decimal() == terms.money.price_increment
                    && definition.size_increment().as_decimal() == terms.money.quantity_increment,
                "stock split requires compatible native instrument increments"
            );
        }
        let mut ids: Vec<_> = ledger
            .orders
            .orders()
            .filter(|o| o.instrument == split.instrument)
            .map(|o| o.id.clone())
            .chain(
                ledger
                    .orders
                    .cash_orders()
                    .filter(|o| o.instrument == split.instrument)
                    .map(|o| o.id.clone()),
            )
            .collect();
        ids.sort_unstable();
        for id in ids {
            ledger.orders.cancel(&id, at)?;
            self.observe(ledger, &id, at, Transition::Canceled)?;
            ledger.runtime_orders.remove(&id);
        }
        let sequence = ledger
            .projection
            .last_sequence()
            .unwrap_or(0)
            .checked_add(1)
            .context("stock split sequence overflow")?;
        let key = serde_json::to_vec(&(
            ledger.projection.scope(),
            split.instrument,
            &split.terms_id,
            at,
        ))?;
        let event = FinancialEvent {
            scope: ledger.projection.scope().clone(),
            event_id: format!("mixed-stock-split:{}", blake3::hash(&key).to_hex()),
            source_sha256: split.source_sha256.clone(),
            effective_at: at,
            available_at: at,
            sequence,
            expected_revision: ledger.projection.revision(),
            action: FinancialAction::StockSplit {
                instrument: split.instrument,
                previous_terms_id: split.previous_terms_id.clone(),
                terms_id: split.terms_id.clone(),
                numerator: split.numerator,
                denominator: split.denominator,
                cash_in_lieu: split.cash_in_lieu.clone(),
                compensation_payment_at: split.deferred_payment.as_ref().map(|payment| payment.at),
            },
        };
        ledger
            .orders
            .apply_mixed_event(&mut ledger.projection, &self.book, event, at)?;
        // Pre-split resting prices and quantities are never reused.
        if let Some(depth) = ledger.depth.get_mut(&split.instrument) {
            *depth = BondReplayDepth::new(split.instrument);
        }
        ledger.split_clocks.insert(split.instrument, at);
        Ok(())
    }

    fn stage(&self, ledger: &Ledger, at: UnixNanos) -> anyhow::Result<Ledger> {
        let mut next = ledger.clone();
        next.fx_margin_clock = Some(at);
        let mut touched = BTreeSet::new();

        for (submitted, instrument) in std::mem::take(&mut next.pending_matches) {
            anyhow::ensure!(submitted == at, "missed mixed matching clock");
            touched.insert(instrument);
        }
        let mut terminals = Vec::new();
        let mut expirations = Vec::new();
        let mut fx_bids = Vec::new();

        for id in next.orders.expire(at)? {
            self.observe(&mut next, &id, at, Transition::Expired)?;
            next.runtime_orders.remove(&id);
        }

        while let Some(action) = self
            .actions
            .get(next.next_action)
            .filter(|action| action.at() == at)
        {
            match action {
                MixedReplayAction::Financial(event) => {
                    if let FinancialAction::ReplaceBondOrder { order_id, .. } = &event.action {
                        anyhow::ensure!(
                            !next.runtime_orders.contains_key(order_id),
                            "strategy bond replacements require a native modify command"
                        );
                    }
                    // For a depth-backed instrument, confirmed executions must
                    // consume the same simulated book as all other fills.
                    let instrument = match &event.action {
                        FinancialAction::Fill { instrument, .. } => Some(*instrument),
                        FinancialAction::DeferredOptionFill(fill) => Some(fill.instrument),
                        FinancialAction::ExecuteReservedBondOrder { quote, .. }
                        | FinancialAction::PartiallyExecuteReservedBondOrder { quote, .. }
                        | FinancialAction::ReserveBondFill { quote, .. } => Some(quote.instrument),
                        FinancialAction::SettledBondFill {
                            quote, trade_id, ..
                        } if next
                            .projection
                            .pending_bond(quote.instrument, trade_id)
                            .is_none() =>
                        {
                            Some(quote.instrument)
                        }
                        _ => None,
                    };
                    anyhow::ensure!(
                        instrument.is_none_or(|id| !self.market_instruments.contains(&id)
                            && self.expiries.get(&id).is_none_or(|end| at < *end)),
                        "depth-backed or expired instrument cannot use direct execution"
                    );
                    let before = next.projection.revision();
                    let receipt = next.orders.apply_mixed_event(
                        &mut next.projection,
                        &self.book,
                        event.clone(),
                        at,
                    )?;
                    anyhow::ensure!(
                        receipt.revision > before,
                        "duplicate scheduled financial event"
                    );

                    if let FinancialAction::ReserveBondOrder { limit, .. }
                    | FinancialAction::ReplaceBondOrder { limit, .. } = &event.action
                    {
                        touched.insert(limit.instrument);
                    }
                }
                MixedReplayAction::Reserve(order) => {
                    anyhow::ensure!(
                        self.expiries
                            .get(&order.instrument)
                            .is_none_or(|end| at < *end && order.expires_at <= *end),
                        "futures order exceeds contract expiry"
                    );
                    next.orders
                        .reserve(&next.projection, &self.book, order.clone(), at)?;
                    touched.insert(order.instrument);
                }
                MixedReplayAction::Execute {
                    order_id,
                    event,
                    partial,
                } => {
                    let order = next
                        .orders
                        .order(order_id)
                        .context("missing mixed futures reservation")?;
                    anyhow::ensure!(
                        !self.market_instruments.contains(&order.instrument),
                        "depth-backed futures execution requires MatchFutures"
                    );

                    if *partial {
                        next.orders.execute_partial(
                            &mut next.projection,
                            &self.book,
                            order_id,
                            event.clone(),
                            at,
                        )?;
                    } else {
                        next.orders.execute(
                            &mut next.projection,
                            &self.book,
                            order_id,
                            event.clone(),
                            at,
                        )?;
                    }
                }
                MixedReplayAction::Cancel { order_id, .. } => {
                    next.orders.cancel(order_id, at)?;
                }
                MixedReplayAction::MarketDelta(delta) => {
                    anyhow::ensure!(
                        next.split_clocks
                            .get(&delta.instrument_id)
                            .is_none_or(|split| delta.ts_event >= *split),
                        "pre-split market data cannot enter post-split depth"
                    );
                    next.depth
                        .get_mut(&delta.instrument_id)
                        .context("unregistered mixed L3 instrument")?
                        .apply_delta(delta, at)?;
                    touched.insert(delta.instrument_id);
                }
                MixedReplayAction::FxLiquidationBid(bid) => {
                    fx_bids.push(bid.clone());
                }
                MixedReplayAction::BondCoupon(coupon) => {
                    self.apply_bond_coupon(&mut next, coupon, at, false)?;
                    touched.remove(&coupon.entitlement.instrument);
                }
                MixedReplayAction::BondCouponPayment(coupon) => {
                    self.apply_bond_coupon(&mut next, coupon, at, true)?;
                }
                MixedReplayAction::BondBuybackAcceptance(buyback) => {
                    self.apply_bond_buyback(&mut next, buyback, at, true)?;
                }
                MixedReplayAction::BondBuyback(buyback) => {
                    self.apply_bond_buyback(&mut next, buyback, at, false)?;
                }
                MixedReplayAction::BondPrincipal(principal) => {
                    self.apply_bond_principal(&mut next, principal, at, None)?;
                    touched.remove(&principal.instrument);
                }
                MixedReplayAction::DeferredBondPrincipal { principal, payment } => {
                    self.apply_bond_principal(&mut next, principal, at, Some(payment.at))?;
                    touched.remove(&principal.instrument);
                }
                MixedReplayAction::BondPrincipalPayment { principal, payment } => {
                    self.apply_bond_principal_payment(&mut next, principal, payment, at)?;
                }
                MixedReplayAction::CorporatePayment(exchange) => {
                    self.apply_corporate_payment(&mut next, exchange, at)?;
                }
                MixedReplayAction::CorporateResolution(resolution) => {
                    self.apply_corporate_resolution(&mut next, resolution, at)?;
                }
                MixedReplayAction::SecurityExchange(exchange) => {
                    self.apply_security_exchange(&mut next, exchange, at)?;
                }
                MixedReplayAction::StockSplitPayment(split) => {
                    self.apply_stock_split_payment(&mut next, split, at)?;
                }
                MixedReplayAction::StockSplit(split) => {
                    self.apply_stock_split(&mut next, split, at)?;
                    touched.remove(&split.instrument);
                }
                MixedReplayAction::Dividend(dividend)
                | MixedReplayAction::DividendWithTax { dividend, .. } => {
                    self.apply_dividend(&mut next, dividend, at, false, None)?;
                }
                MixedReplayAction::DividendPayment {
                    dividend,
                    withholding,
                } => {
                    self.apply_dividend(&mut next, dividend, at, true, withholding.as_ref())?;
                }
                MixedReplayAction::FxMarginMark(mark) => {
                    next.orders
                        .set_fx_margin_mark(&next.projection, mark.clone(), at)?;
                }
                MixedReplayAction::CashAdjustment(cash) => {
                    let before = next.projection.revision();
                    let event = FinancialEvent {
                        scope: next.projection.scope().clone(),
                        event_id: cash.event_id.clone(),
                        source_sha256: cash.source_sha256.clone(),
                        effective_at: at,
                        available_at: at,
                        sequence: next
                            .projection
                            .last_sequence()
                            .unwrap_or(0)
                            .checked_add(1)
                            .context("mixed cash sequence overflow")?,
                        expected_revision: before,
                        action: FinancialAction::ExternalCash {
                            money: cash.amount,
                            reason: cash.reason,
                        },
                    };
                    let receipt = next.orders.apply_mixed_event(
                        &mut next.projection,
                        &self.book,
                        event,
                        at,
                    )?;
                    anyhow::ensure!(
                        receipt.revision > before && receipt.cash_applied,
                        "unacknowledged mixed cash movement"
                    );
                }
                MixedReplayAction::FxConversion(conversion) => {
                    let sequence = next
                        .projection
                        .last_sequence()
                        .unwrap_or(0)
                        .checked_add(1)
                        .context("mixed FX sequence overflow")?;
                    let key = serde_json::to_vec(&(next.projection.scope(), &conversion.id))?;
                    let event = FinancialEvent {
                        scope: next.projection.scope().clone(),
                        event_id: format!("mixed-fx:{}", blake3::hash(&key).to_hex()),
                        source_sha256: conversion.source_sha256.clone(),
                        effective_at: at,
                        available_at: at,
                        sequence,
                        expected_revision: next.projection.revision(),
                        action: FinancialAction::FxConversion {
                            foreign: conversion.foreign,
                            rub_per_unit: conversion.rub_per_unit,
                            commission: conversion.commission,
                        },
                    };
                    next.orders
                        .apply_mixed_event(&mut next.projection, &self.book, event, at)?;
                }
                MixedReplayAction::EnableMarginControl(policy) => {
                    anyhow::ensure!(
                        next.margin_policy.replace(policy.clone()).is_none(),
                        "margin control already enabled"
                    );
                }
                MixedReplayAction::DaySession { .. } => {}
                MixedReplayAction::EnableAutoMatch(policy)
                | MixedReplayAction::EnableCatalogMatch(policy) => {
                    anyhow::ensure!(
                        next.auto_match
                            .insert(policy.instrument, policy.clone())
                            .is_none(),
                        "automatic matching already enabled"
                    );
                    touched.insert(policy.instrument);
                }
                MixedReplayAction::BondSettlementEvidence(evidence)
                | MixedReplayAction::BondSettlementWindow { evidence, .. } => {
                    anyhow::ensure!(
                        next.bond_evidence
                            .get(&evidence.instrument)
                            .is_none_or(|prior| prior.trade_at < evidence.trade_at),
                        "out-of-order mixed bond settlement evidence"
                    );
                    next.bond_evidence
                        .insert(evidence.instrument, evidence.clone());
                    touched.insert(evidence.instrument);
                }
                MixedReplayAction::SettleDerivative(settlement) => {
                    terminals.push(settlement);
                }
                MixedReplayAction::CashExpiry(expiry) => {
                    expirations.push(expiry);
                }
                MixedReplayAction::MatchFutures {
                    order_id,
                    event,
                    partial,
                    max_age_ns,
                } => {
                    let instrument = next
                        .orders
                        .order(order_id)
                        .context("missing mixed futures reservation")?
                        .instrument;
                    anyhow::ensure!(
                        !next.auto_match.contains_key(&instrument),
                        "explicit and automatic futures matching cannot mix"
                    );
                    let depth = next
                        .depth
                        .get_mut(&instrument)
                        .context("missing mixed futures L3 book")?;
                    let result = if *partial {
                        depth.execute_futures_slice(
                            &mut next.orders,
                            &mut next.projection,
                            &self.book,
                            order_id,
                            event.clone(),
                            at,
                            *max_age_ns,
                        )?
                    } else {
                        depth.execute_futures(
                            &mut next.orders,
                            &mut next.projection,
                            &self.book,
                            order_id,
                            event.clone(),
                            at,
                            *max_age_ns,
                        )?
                    };
                    anyhow::ensure!(
                        result.is_some(),
                        "confirmed futures execution lacks executable depth"
                    );
                }
                MixedReplayAction::ReserveCash(order) => {
                    anyhow::ensure!(
                        self.expiries
                            .get(&order.instrument)
                            .is_none_or(|end| at < *end && order.expires_at <= *end),
                        "cash order exceeds contract expiry"
                    );
                    anyhow::ensure!(
                        next.depth.contains_key(&order.instrument),
                        "missing cash order L3 book"
                    );
                    next.orders
                        .reserve_cash(&next.projection, &self.book, order.clone(), at)?;
                    touched.insert(order.instrument);
                }
                MixedReplayAction::MatchCash {
                    order_id,
                    event,
                    max_age_ns,
                } => {
                    let instrument = next
                        .orders
                        .cash_order(order_id)
                        .context("missing mixed cash reservation")?
                        .instrument;
                    anyhow::ensure!(
                        !next.auto_match.contains_key(&instrument),
                        "explicit and automatic cash matching cannot mix"
                    );
                    let depth = next
                        .depth
                        .get_mut(&instrument)
                        .context("missing mixed cash L3 book")?;
                    let matched = depth.execute_cash_slice(
                        &mut next.orders,
                        &mut next.projection,
                        &self.book,
                        order_id,
                        event.clone(),
                        at,
                        *max_age_ns,
                    )?;
                    anyhow::ensure!(
                        matched.is_some(),
                        "confirmed cash execution lacks executable depth"
                    );
                }
                MixedReplayAction::MatchBond { event, max_age_ns } => {
                    let instrument = match &event.action {
                        FinancialAction::ExecuteReservedBondOrder { quote, .. }
                        | FinancialAction::PartiallyExecuteReservedBondOrder { quote, .. } => {
                            quote.instrument
                        }
                        _ => anyhow::bail!(
                            "mixed bond matching requires reserved execution evidence"
                        ),
                    };
                    anyhow::ensure!(
                        !next.auto_match.contains_key(&instrument),
                        "explicit and automatic bond matching cannot mix"
                    );
                    let depth = next
                        .depth
                        .get_mut(&instrument)
                        .context("missing mixed bond L3 book")?;
                    let matched = depth.execute(
                        &mut next.projection,
                        &self.book,
                        event.clone(),
                        at,
                        *max_age_ns,
                    )?;
                    anyhow::ensure!(
                        matched.is_some(),
                        "confirmed bond execution lacks executable depth"
                    );
                    // The entire ledger and all books are staged together,
                    // so failed cross-asset collateral checks undo consumption.
                    let collateral = next.orders.collateral(&next.projection, &self.book, at)?;
                    anyhow::ensure!(
                        collateral.available()?.amount_nanos >= 0,
                        "insufficient shared collateral after bond match"
                    );
                }
            }
            next.next_action += 1;
        }

        for (id, depth) in std::mem::take(&mut next.pending_depth) {
            anyhow::ensure!(
                !next.expired.contains(&id),
                "catalog depth after instrument expiry"
            );
            next.depth.insert(id, depth);
            touched.insert(id);
        }
        self.advance_automatic_bonds(&mut next, at)?;
        if next.clearing.next_deadline() == Some(at) {
            next.clearing.advance_with_reservations(
                &mut next.projection,
                &next.orders,
                &self.book,
                at,
            )?;
        }
        // Clearing precedes terminal settlement. Do not trade affected
        // instruments again at the same clock after their terminal transition.
        for terminal in terminals {
            let i = &terminal.instruction;
            let sequence = next
                .projection
                .last_sequence()
                .unwrap_or(0)
                .checked_add(1)
                .context("mixed terminal sequence overflow")?;
            let key = serde_json::to_vec(&(
                next.projection.scope(),
                &i.authorization_id,
                &i.position_id,
                at,
            ))?;
            let event = FinancialEvent {
                scope: next.projection.scope().clone(),
                event_id: format!("mixed-terminal:{}", blake3::hash(&key).to_hex()),
                source_sha256: terminal.source_sha256.clone(),
                effective_at: at,
                available_at: at,
                sequence,
                expected_revision: next.projection.revision(),
                action: FinancialAction::SettleDerivative(i.clone()),
            };
            next.orders
                .settle_mixed_derivative(&mut next.projection, &self.book, event, at)?;
            touched.remove(&i.instrument);
        }

        for expiry in expirations {
            anyhow::ensure!(
                !next
                    .orders
                    .orders()
                    .any(|o| o.instrument == expiry.instrument)
                    && !next
                        .orders
                        .cash_orders()
                        .any(|o| o.instrument == expiry.instrument),
                "active order at contract expiry"
            );
            let mut ids: Vec<_> = next
                .projection
                .positions()
                .filter(|(_, position)| {
                    position.instrument() == expiry.instrument && !position.quantity().is_zero()
                })
                .map(|(id, _)| id.to_owned())
                .collect();
            ids.sort_unstable();
            anyhow::ensure!(
                ids.len() <= 4096,
                "contract-wide expiry position budget exceeded"
            );

            for id in ids {
                let instruction = expiry.instruction(
                    &id,
                    next.projection
                        .position(&id)
                        .context("missing expiry position")?,
                )?;
                let sequence = next
                    .projection
                    .last_sequence()
                    .unwrap_or(0)
                    .checked_add(1)
                    .context("mixed expiry sequence overflow")?;
                let key = serde_json::to_vec(&(
                    next.projection.scope(),
                    &expiry.authorization_id,
                    expiry.instrument,
                    &id,
                    at,
                ))?;
                let event = FinancialEvent {
                    scope: next.projection.scope().clone(),
                    event_id: format!("mixed-expiry:{}", blake3::hash(&key).to_hex()),
                    source_sha256: expiry.source_sha256.clone(),
                    effective_at: at,
                    available_at: at,
                    sequence,
                    expected_revision: next.projection.revision(),
                    action: FinancialAction::SettleDerivative(instruction),
                };
                next.orders
                    .settle_mixed_derivative(&mut next.projection, &self.book, event, at)?;
            }
            anyhow::ensure!(
                next.expired.insert(expiry.instrument),
                "duplicate processed expiry"
            );
            touched.remove(&expiry.instrument);
        }
        self.manage_margin(&mut next, at, &mut fx_bids)?;
        for instrument in touched {
            self.match_automatic(&mut next, instrument, at)?;
        }

        // Even a missing, stale or non-marketable book consumes the immediate
        // opportunity. Never carry the remaining cash or title lock forward.
        for (id, tif) in std::mem::take(&mut next.immediate_bonds) {
            if let Some(order) = next.projection.reserved_bond_order(&id) {
                let source = order.source_sha256.clone();
                let prefix = if tif == TimeInForce::Fok {
                    "mixed-fok-cancel"
                } else {
                    "mixed-ioc-cancel"
                };
                self.cancel_reserved_bond(&mut next, &id, at, source, prefix)?;
            }
        }
        anyhow::ensure!(
            next.projection
                .next_bond_deadline()
                .is_none_or(|due| at < due)
                && next
                    .projection
                    .next_premium_deadline()
                    .is_none_or(|due| at < due)
                && next
                    .projection
                    .next_corporate_deadline()
                    .is_none_or(|due| at < due),
            "missing explicit due bond, premium or corporate settlement"
        );
        Ok(next)
    }
}
impl SimulationModule for DatedMixedModule {
    fn pending_variation_margin(
        &self,
        at: UnixNanos,
    ) -> anyhow::Result<Option<PostedVariationMargin>> {
        let state = self.state.try_borrow()?;
        let next = state
            .pending
            .as_ref()
            .context("missing staged clearing wallet")?;
        next.projection
            .posted_variation_margin(self.opening.currency, at)
            .map(Some)
    }

    fn pending_option_cash(&self, at: UnixNanos) -> anyhow::Result<Option<PostedOptionCash>> {
        let state = self.state.try_borrow()?;
        let next = state
            .pending
            .as_ref()
            .context("missing staged option wallet")?;
        next.projection
            .posted_option_cash(self.opening.currency, at)
            .map(Some)
    }

    fn mixed_order_instruments(&self) -> Option<Vec<InstrumentId>> {
        self.runtime_cache
            .borrow()
            .as_ref()
            .map(|mirror| mirror.ids.clone())
    }

    fn publish_mixed_notifications(&self) -> anyhow::Result<()> {
        struct Guard<'a>(&'a Cell<bool>);
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.set(false);
            }
        }

        if self.runtime_cache.borrow().is_none() || self.publishing.replace(true) {
            return Ok(());
        }
        let _guard = Guard(&self.publishing);

        loop {
            let notification = {
                let state = self.state.borrow();
                anyhow::ensure!(!state.failed, "failed mixed order owner");
                state
                    .committed
                    .notifications
                    .get(self.published.get())
                    .cloned()
            };
            let Some(notification) = notification else {
                break;
            };
            self.published.set(self.published.get() + 1);
            let event = &notification.event;
            let topic =
                nautilus_common::msgbus::switchboard::get_event_order_topic(event.strategy_id());
            nautilus_common::msgbus::publish_order_event(topic, event);
        }
        Ok(())
    }

    fn mixed_run_report(&self) -> Option<MixedRunReport> {
        let state = self.state.borrow();
        Some(MixedRunReport {
            max_committed_collateral_nanos: state.committed.max_committed_collateral_nanos,
            account: self.account,
            revision: state.committed.projection.revision(),
            samples: state.samples.clone(),
            clearing_postings: state.committed.projection.clearing_postings().to_vec(),
            failed: state.failed,
            cash_default_nanos: state.cash_default_nanos,
            margin_calls: state
                .attempted_margin_calls
                .as_ref()
                .unwrap_or(&state.committed.margin_calls)
                .clone(),
            complete: state.opened
                && !state.failed
                && state.pending.is_none()
                && state.next_sample == self.samples.len()
                && self.next_boundary(&state.committed).is_none(),
        })
    }

    fn scheduled_deadlines(&self) -> Vec<UnixNanos> {
        match self.state.borrow().recovered_at {
            Some(at) => self
                .deadlines
                .iter()
                .copied()
                .filter(|due| *due > at)
                .collect(),
            None => self.deadlines.clone(),
        }
    }

    fn next_dynamic_deadline(&self) -> Option<UnixNanos> {
        let state = self.state.borrow();
        state
            .committed
            .projection
            .next_bond_deadline()
            .into_iter()
            .chain(state.committed.pending_matches.first().map(|(at, _)| *at))
            .chain(state.committed.projection.next_premium_deadline())
            .chain(state.committed.projection.next_corporate_deadline())
            .chain(state.committed.orders.next_expiry())
            .chain(self.fx_margin_deadline(&state.committed))
            .min()
    }

    fn prepare_portfolio(
        &self,
        portfolio: &Portfolio,
        start: UnixNanos,
        end: UnixNanos,
        streaming: bool,
    ) -> anyhow::Result<()> {
        let state = self.state.borrow();
        anyhow::ensure!(
            (!streaming || self.runtime_cache.borrow().is_some())
                && !state.failed
                && state.pending.is_none()
                && self.samples.last().is_some_and(|sample| sample.at == end),
            "mixed replay requires healthy bounded schedule and strategy for streaming"
        );

        if let Some(at) = state.recovered_at {
            anyhow::ensure!(
                state.opened
                    && at == start
                    && start < end
                    && self
                        .next_boundary(&state.committed)
                        .is_none_or(|due| due > start)
                    && self
                        .samples
                        .get(state.next_sample)
                        .is_none_or(|sample| sample.at > start)
                    && self
                        .deadlines
                        .iter()
                        .filter(|due| **due > start)
                        .all(|due| *due <= end),
                "invalid recovered mixed schedule"
            );
        } else {
            anyhow::ensure!(
                !state.opened && self.deadlines.iter().all(|at| start < *at && *at <= end),
                "invalid fresh mixed schedule"
            );
        }
        portfolio.register_mixed_snapshot_account(self.account)?;
        portfolio.sync_mixed_positions(self.account, &state.committed.projection)?;
        *self.portfolio.borrow_mut() = Some(portfolio.clone_shallow());
        Ok(())
    }

    fn open_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        if let Some(recovered_at) = state.recovered_at {
            anyhow::ensure!(
                state.opened && !state.failed && state.pending.is_none() && at == recovered_at,
                "invalid mixed recovery opening"
            );
            let marks = std::iter::once(&[][..])
                .chain(self.samples.iter().map(|sample| sample.marks.as_slice()));
            let history: Vec<_> = state.samples.iter().zip(marks).collect();
            anyhow::ensure!(
                history.len() == state.samples.len(),
                "missing restored marks"
            );
            let ledger = &state.committed;
            if state.samples.last().is_some_and(|sample| {
                sample.at == at
                    && (sample.revision < ledger.projection.revision()
                        || ledger.sampled_orders.is_some())
            }) {
                return portfolio.restore_mixed_snapshots_after_orders(
                    &history,
                    &ledger.projection,
                    &ledger.orders,
                    &self.book,
                );
            }
            return portfolio.restore_mixed_snapshots(&history);
        }
        anyhow::ensure!(
            !state.opened && state.committed.projection.revision() == 0,
            "invalid mixed opening"
        );
        let sample = value_account(
            &state.committed.projection,
            &state.committed.orders,
            &self.book,
            self.account,
            self.opening.currency,
            &[],
            at,
            self.max_mark_age_ns,
        )?;
        #[cfg(unix)]
        if let Err(e) = self.checkpoint_financial(&state.committed, at) {
            state.failed = true;
            return Err(e.context("mixed opening checkpoint failed"));
        }
        state
            .committed
            .observe_collateral(sample.collateral.required.amount_nanos);
        state.samples.push(sample);
        state.opened = true;
        #[cfg(unix)]
        if let Err(e) = self.checkpoint_complete_core(&state, at) {
            state.failed = true;
            return Err(e.context("mixed opening core checkpoint failed"));
        }
        drop(state);
        self.publish_committed_sample(portfolio, &[])
    }

    fn sample_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            state.opened && !state.failed && state.pending.is_none(),
            "mixed sample before acknowledgement"
        );
        let Some(sample) = self.samples.get(state.next_sample) else {
            return Ok(());
        };
        anyhow::ensure!(at <= sample.at, "missed mixed sample deadline");
        if at != sample.at {
            return Ok(());
        }
        let value = value_account_with_inventory(
            &state.committed.projection,
            &state.committed.orders,
            &self.book,
            self.account,
            self.opening.currency,
            &sample.marks,
            at,
            self.max_mark_age_ns,
            self.valuation_inventory(),
        )?;
        state
            .committed
            .observe_collateral(value.collateral.required.amount_nanos);
        state.committed.sampled_orders = None;
        state.samples.push(value);
        state.next_sample += 1;
        #[cfg(unix)]
        if let Err(e) = self.checkpoint_complete_core(&state, at) {
            state.failed = true;
            return Err(e.context("mixed sample core checkpoint failed"));
        }
        drop(state);
        self.publish_committed_sample(portfolio, &sample.marks)
    }

    fn pre_process(&self, _: &Data) -> anyhow::Result<()> {
        Ok(())
    }

    fn process(
        &self,
        at: UnixNanos,
        ctx: &ExchangeContext,
    ) -> anyhow::Result<SimulationModuleResult> {
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            !state.failed
                && state.pending.is_none()
                && ctx.venue == self.venue
                && ctx.instruments.is_empty()
                && ctx.matching_engines.is_empty()
                && if let Some(ids) = self.mixed_order_instruments() {
                    ctx.cache.is_isolated_mixed_account(&self.account, &ids)
                } else {
                    ctx.cache
                        .orders(None, None, None, Some(&self.account), None)
                        .is_empty()
                        && ctx
                            .cache
                            .positions(None, None, None, Some(&self.account), None)
                            .is_empty()
                },
            "mixed replay requires exclusive native account ownership"
        );
        let account = ctx
            .cache
            .account_for_venue(&self.venue)
            .context("missing mixed native wallet")?;
        let AccountAny::Margin(margin) = &*account else {
            anyhow::bail!("mixed replay requires margin account");
        };
        let currency: Currency = self.opening.currency;
        let before = native(self.cash(&state.committed)?)?;
        let balance = margin
            .balance(Some(currency))
            .context("missing native RUB balance")?;
        let expected = state.committed.native_margin;
        let lock = expected
            .map_or(Money::zero(currency), |(i, m)| i.max(m))
            .min(before);
        let foreign = self.foreign_wallets(&state.committed.projection)?;
        anyhow::ensure!(
            margin.id() == self.account
                && margin.margins.is_empty()
                && margin.balances().len() == 1 + foreign.len()
                && foreign.iter().all(|expected| margin
                    .balance(Some(expected.currency))
                    .is_some_and(|actual| actual.total == *expected
                        && actual.locked
                            == Self::foreign_lock(&state.committed, expected.currency)
                        && actual.free.checked_add(actual.locked) == Some(*expected)))
                && margin.account_margins.len() == usize::from(expected.is_some())
                && margin
                    .account_margin(&currency)
                    .map(|m| (m.initial, m.maintenance))
                    == expected
                && balance.total == before
                && balance.locked == lock
                && balance.free.checked_add(balance.locked) == Some(before),
            "mixed wallet drift"
        );
        let due = self.next_boundary(&state.committed);
        anyhow::ensure!(
            due.is_none_or(|due| at <= due),
            "missed mixed replay deadline"
        );

        if due != Some(at) {
            return Ok(SimulationModuleResult::NotReady);
        }
        let mut next = self.stage(&state.committed, at)?;
        let cash = self.cash(&next)?;
        if cash.amount_nanos < 0 {
            state.failed = true;
            state.cash_default_nanos = Some(cash.amount_nanos);
            state.attempted_margin_calls = Some(next.margin_calls);
            anyhow::bail!("mixed cash default; native wallet unchanged");
        }
        let update = self.wallet_update(&state.committed, &mut next, at)?;
        state.pending = Some(next);
        #[cfg(unix)]
        {
            state.pending_checkpoint_at = Some(at);
        }
        Ok(SimulationModuleResult::IsolatedFuturesWallet(update))
    }

    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        let pending = state.pending.take();
        #[cfg(unix)]
        let checkpoint_at = state.pending_checkpoint_at.take();
        if state.failed || outcomes != [AccountAdjustmentOutcome::Applied] || pending.is_none() {
            state.failed = true;
            anyhow::bail!("mixed wallet acknowledgement failed; reset required");
        }
        let pending = pending.context("missing pending mixed ledger")?;
        if let Err(e) = self.mirror_pending(&state.committed, &pending, true) {
            state.failed = true;
            return Err(e.context("mixed wallet applied but order mirror failed; reset required"));
        }
        let changed = state.committed.projection.revision() != pending.projection.revision();
        state.committed = pending;

        if changed
            && let Some(portfolio) = self.portfolio.borrow().as_ref()
            && let Err(e) =
                portfolio.sync_mixed_positions(self.account, &state.committed.projection)
        {
            state.failed = true;
            return Err(e.context("mixed position sync failed after wallet acknowledgement"));
        }
        // The native wallet and mirror have already acknowledged the change.
        // On persistence failure stop the replay; never roll back only one owner.
        #[cfg(unix)]
        {
            // Release the immutable RefCell guard before checkpoint_financial
            // acquires its mutable guard. Also preserve the disabled fast path.
            let enabled = self.recovery.borrow().is_some();
            let result = if enabled {
                checkpoint_at
                    .context("missing mixed acknowledgement clock")
                    .and_then(|at| {
                        self.checkpoint_financial(&state.committed, at)?;
                        self.checkpoint_complete_core(&state, at)
                    })
            } else {
                Ok(())
            };

            if let Err(e) = result {
                state.failed = true;
                return Err(e.context("mixed wallet applied but checkpoint failed; replay stopped"));
            }
        }
        Ok(())
    }

    fn log_diagnostics(&self) -> anyhow::Result<()> {
        let state = self.state.borrow();
        anyhow::ensure!(
            !state.failed
                && state.pending.is_none()
                && state.opened
                && state.next_sample == self.samples.len()
                && self.next_boundary(&state.committed).is_none()
                && state.committed.projection.next_bond_deadline().is_none()
                && state.committed.projection.next_premium_deadline().is_none()
                && state
                    .committed
                    .projection
                    .next_corporate_deadline()
                    .is_none(),
            "incomplete mixed replay"
        );
        Ok(())
    }

    fn reset(&self) -> anyhow::Result<()> {
        #[cfg(unix)]
        anyhow::ensure!(
            self.recovery
                .borrow()
                .as_ref()
                .is_none_or(|(_, head)| head.is_none()),
            "checkpointed mixed replay requires a fresh module and directory"
        );
        self.portfolio.borrow_mut().take();
        *self.state.borrow_mut() = State::new(self.initial.clone());
        self.published.set(0);
        self.publishing.set(false);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        data::order::BookOrder,
        enums::{BookAction, OrderSide},
        financial::{
            CouponAccrual, Entitlement, FuturesClearingMark, MarginRates, MoneyTerms,
            PositionTreatment, QuoteConvention, RightKind, Side, VariationFormula,
        },
        types::{Price, Quantity},
    };
    use nautilus_portfolio::futures::{FuturesFxMark, FuturesMark};

    use super::*;

    #[rstest::rstest]
    fn mixed_release_requires_current_and_exact_transformed_limit() {
        use nautilus_core::UUID4;
        use nautilus_model::{enums::TriggerType, events::OrderReleased, orders::OrderTestBuilder};

        let order = OrderTestBuilder::new(OrderType::StopLimit)
            .instrument_id(InstrumentId::from("SRH7.MOEX"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(2))
            .time_in_force(TimeInForce::Day)
            .trigger_price(Price::from("100.00"))
            .price(Price::from("100.25"))
            .emulation_trigger(TriggerType::BidAsk)
            .ts_init(10.into())
            .build();
        let at = UnixNanos::from(15);
        let mut command = SubmitOrder::from_order(
            &order,
            order.trader_id(),
            None,
            None,
            UUID4::new(),
            10.into(),
        );
        let limit = &mut command.order_init;
        limit.event_id = UUID4::new();
        limit.order_type = OrderType::Limit;
        limit.emulation_trigger = None;
        limit.trigger_type = None;
        limit.trigger_price = None;
        limit.trigger_instrument_id = Some(order.instrument_id());
        limit.ts_init = at;
        limit.ts_event = at;
        let release = OrderReleased::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            Price::from("100.00"),
            UUID4::new(),
            at,
            at,
            None,
        );
        let cached = OrderAny::from_events(vec![
            order.last_event().clone(),
            OrderEventAny::Initialized(limit.clone()),
            OrderEventAny::Released(release),
        ])
        .unwrap();
        verify_released_limit(&cached, &command, at).unwrap();
        assert!(verify_released_limit(&order, &command, at).is_err());
        assert!(verify_released_limit(&cached, &command, 16.into()).is_err());
        command.order_init.price = Some(Price::from("101.00"));
        assert!(verify_released_limit(&cached, &command, at).is_err());
    }

    fn position_portfolio(account: AccountId, now: u64) -> Portfolio {
        use nautilus_common::clock::VirtualClock;

        let clock = VirtualClock::new();
        clock.set_time(now.into());
        let portfolio = Portfolio::new(
            Rc::new(RefCell::new(clock)),
            Rc::new(RefCell::new(Cache::new(None, None))),
            None,
        );
        portfolio.register_mixed_snapshot_account(account).unwrap();
        portfolio
    }

    #[rstest::rstest]
    fn mixed_day_orders_require_a_published_nonoverlapping_session() {
        let instrument = InstrumentId::from("STOCK.MOEX");
        let currency = Currency::RUB();
        let session = |open: u64, close: u64, published: u64| MixedReplayAction::DaySession {
            instrument,
            opens_at: open.into(),
            closes_at: close.into(),
            available_at: published.into(),
            source_sha256: "a".repeat(64),
        };
        let build = |second: MixedReplayAction| {
            DatedMixedModule::new(MixedReplayConfig {
                venue: instrument.venue,
                dataset: "day".into(),
                opening: ExactMoney {
                    currency,
                    amount_nanos: 100_000_000_000,
                },
                terms: vec![DatedTerms {
                    id: "stock".into(),
                    instrument,
                    effective_from: 1.into(),
                    effective_to: None,
                    available_at: 1.into(),
                    source_sha256: "b".repeat(64),
                    supersedes: None,
                    money: MoneyTerms {
                        currency,
                        lot_size: Decimal::ONE,
                        quantity_increment: Decimal::ONE,
                        price_increment: Decimal::ONE,
                        quotation: QuoteConvention::CurrencyPerUnit,
                        margin: MarginRates::default(),
                    },
                }],
                actions: vec![
                    session(2, 5, 1),
                    second,
                    MixedReplayAction::MarketDelta(OrderBookDelta::new(
                        instrument,
                        BookAction::Add,
                        BookOrder::new(OrderSide::Sell, Price::from("5"), Quantity::from(1), 1),
                        0,
                        1,
                        3.into(),
                        3.into(),
                    )),
                ],
                clearing: vec![],
                samples: vec![MixedSample {
                    at: 10.into(),
                    marks: vec![],
                }],
                max_mark_age_ns: 0,
            })
        };
        assert!(build(session(4, 8, 1)).is_err());
        assert!(build(session(6, 8, 7)).is_err());
        assert!(build(session(6, 11, 1)).is_err());
        assert!(build(session(6, 6, 1)).is_err());
        let module = build(session(6, 9, 6)).unwrap();
        let expiry = |at: u64| module.runtime_expiry(instrument, TimeInForce::Day, None, at.into());
        assert!(expiry(1).is_err());
        assert_eq!(expiry(2).unwrap(), UnixNanos::from(5));
        assert!(expiry(5).is_err());
        assert_eq!(expiry(6).unwrap(), UnixNanos::from(9));
        assert!(expiry(9).is_err());
        assert!(
            module
                .runtime_expiry(instrument, TimeInForce::Day, Some(4.into()), 2.into())
                .is_err()
        );
        assert!(
            module
                .runtime_expiry(
                    InstrumentId::from("OTHER.MOEX"),
                    TimeInForce::Day,
                    None,
                    2.into()
                )
                .is_err()
        );
    }

    #[rstest::rstest]
    fn mixed_dividend_uses_settled_cutoff_and_survives_sale() {
        use super::super::dated_dividend::SettlementWindow;
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let stock = InstrumentId::from("STOCK.MOEX");
        let scope = FinancialScope {
            dataset: "mixed-dividend".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "stock".into(),
            instrument: stock,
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
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        };
        let fill = |id: &str, position_id: &str, at: u64, seq: u64, delta: i64| {
            MixedReplayAction::Financial(FinancialEvent {
                scope: scope.clone(),
                event_id: id.into(),
                source_sha256: "b".repeat(64),
                effective_at: at.into(),
                available_at: at.into(),
                sequence: seq,
                expected_revision: seq - 1,
                action: FinancialAction::Fill {
                    position_id: position_id.into(),
                    instrument: stock,
                    terms_id: "stock".into(),
                    treatment: PositionTreatment::Spot,
                    trade_id: id.into(),
                    delta: Decimal::from(delta),
                    price: Decimal::from(100),
                    accrued_per_bond: None,
                    commission: money(0),
                },
            })
        };
        let dividend = DatedDividend {
            claim_id: "div".into(),
            instrument: stock,
            terms_id: "stock".into(),
            source_sha256: "a".repeat(64),
            available_at: 1_u64.into(),
            history_start: 1_u64.into(),
            record_at: 5_u64.into(),
            ex_at: 4_u64.into(),
            payment_at: 8_u64.into(),
            amount_per_unit: Decimal::from(10),
            calendar_id: "explicit-calendar".into(),
            windows: vec![
                SettlementWindow {
                    from: 1_u64.into(),
                    until: 3_u64.into(),
                    settled_at: 3_u64.into(),
                },
                SettlementWindow {
                    from: 3_u64.into(),
                    until: 4_u64.into(),
                    settled_at: 6_u64.into(),
                },
            ],
        };
        let config = MixedReplayConfig {
            venue,
            dataset: scope.dataset.clone(),
            opening: money(1000),
            terms: vec![terms],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                fill("early", "early", 2, 1, 2),
                fill("late", "late", 3, 2, 1),
                MixedReplayAction::Dividend(dividend.clone()),
                fill("sell", "early", 6, 4, -2),
            ],
        };
        let mut duplicate = config.clone();
        duplicate
            .actions
            .push(MixedReplayAction::Dividend(dividend));
        assert!(DatedMixedModule::new(duplicate).is_err());
        let module = DatedMixedModule::new(config).unwrap();
        let first = module.stage(&module.initial, 2_u64.into()).unwrap();
        let bought = module.stage(&first, 3_u64.into()).unwrap();
        let detached = module.stage(&bought, 5_u64.into()).unwrap();
        let claim = detached.projection.claim("div").unwrap();
        assert_eq!(claim.quantity(), Decimal::from(2));
        assert_eq!(claim.outstanding(), Some(money(20).amount_nanos));
        assert_eq!(
            detached.projection.balance(currency),
            Some(money(700).amount_nanos)
        );
        let sold = module.stage(&detached, 6_u64.into()).unwrap();
        assert_eq!(
            sold.projection.position("early").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(
            sold.projection.claim("div").unwrap().outstanding(),
            Some(money(20).amount_nanos)
        );
        let paid = module.stage(&sold, 8_u64.into()).unwrap();
        assert_eq!(paid.projection.revision(), 5);
        assert_eq!(
            paid.projection.balance(currency),
            Some(money(920).amount_nanos)
        );
        assert!(paid.projection.claim("div").unwrap().settled());
        let replayed = module.stage(&sold, 8_u64.into()).unwrap();
        assert_eq!(
            paid.projection.committed_events(),
            replayed.projection.committed_events()
        );
    }

    #[rstest::rstest]
    fn mixed_foreign_dividend_values_claim_and_pays_net_withholding() {
        use nautilus_portfolio::futures::{FuturesFxMark, FuturesMark};

        use super::super::dated_dividend::SettlementWindow;
        let venue = Venue::from("MOEX");
        let rub: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let stock = InstrumentId::from("USDSTOCK.MOEX");
        let scope = FinancialScope {
            dataset: "mixed-foreign-dividend".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let money = |currency, v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "stock".into(),
            instrument: stock,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: usd,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        };
        let fill = |id: &str, at: u64, seq: u64, delta: i64| {
            MixedReplayAction::Financial(FinancialEvent {
                scope: scope.clone(),
                event_id: id.into(),
                source_sha256: "b".repeat(64),
                effective_at: at.into(),
                available_at: at.into(),
                sequence: seq,
                expected_revision: seq - 1,
                action: FinancialAction::Fill {
                    position_id: "stock".into(),
                    instrument: stock,
                    terms_id: "stock".into(),
                    treatment: PositionTreatment::Spot,
                    trade_id: id.into(),
                    delta: Decimal::from(delta),
                    price: Decimal::from(2),
                    accrued_per_bond: None,
                    commission: money(usd, 0),
                },
            })
        };
        let dividend = DatedDividend {
            claim_id: "div".into(),
            instrument: stock,
            terms_id: "stock".into(),
            source_sha256: "a".repeat(64),
            available_at: 1_u64.into(),
            history_start: 1_u64.into(),
            record_at: 5_u64.into(),
            ex_at: 4_u64.into(),
            payment_at: 8_u64.into(),
            amount_per_unit: Decimal::ONE,
            calendar_id: "calendar".into(),
            windows: vec![SettlementWindow {
                from: 2_u64.into(),
                until: 4_u64.into(),
                settled_at: 4_u64.into(),
            }],
        };
        let config = |tax| MixedReplayConfig {
            venue,
            dataset: scope.dataset.clone(),
            opening: money(rub, 1000),
            terms: vec![terms.clone()],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::FxConversion(MixedFxConversion {
                    id: "buy-usd".into(),
                    at: 2_u64.into(),
                    available_at: 2_u64.into(),
                    source_sha256: "c".repeat(64),
                    foreign: money(usd, 10),
                    rub_per_unit: Decimal::from(90),
                    commission: money(rub, 0),
                }),
                fill("buy", 3, 2, 2),
                MixedReplayAction::DividendWithTax {
                    dividend: dividend.clone(),
                    withholding: MixedDividendWithholding {
                        tax,
                        source_sha256: "d".repeat(64),
                        available_at: 8_u64.into(),
                    },
                },
                fill("sell", 6, 4, -2),
            ],
        };
        assert!(DatedMixedModule::new(config(money(rub, 1))).is_err());
        let marks = |at: u64, open: bool| {
            let time = UnixNanos::from(at);
            let mut marks = vec![MixedMark::Fx(FuturesFxMark {
                currency: usd,
                source_sha256: "e".repeat(64),
                observed_at: time,
                available_at: time,
                rub_per_unit: Decimal::from(90),
            })];

            if open {
                marks.push(MixedMark::Other(FuturesMark {
                    instrument: stock,
                    terms_id: "stock".into(),
                    source_sha256: "e".repeat(64),
                    observed_at: time,
                    available_at: time,
                    price: Decimal::from(2),
                    formula: VariationFormula::PriceDifferenceCurrentPointValue,
                }));
            }
            marks
        };
        let module = DatedMixedModule::new(config(money(usd, 1))).unwrap();
        let converted = module.stage(&module.initial, 2_u64.into()).unwrap();
        let bought = module.stage(&converted, 3_u64.into()).unwrap();
        let detached = module.stage(&bought, 5_u64.into()).unwrap();
        let value = value_account(
            &detached.projection,
            &detached.orders,
            &module.book,
            module.account,
            rub,
            &marks(5, true),
            5_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(
            value.detached_rights_value_nanos,
            money(rub, 180).amount_nanos
        );
        assert_eq!(value.equity_nanos, money(rub, 1180).amount_nanos);
        let sold = module.stage(&detached, 6_u64.into()).unwrap();
        let paid = module.stage(&sold, 8_u64.into()).unwrap();
        assert_eq!(
            paid.projection.balance(usd),
            Some(money(usd, 11).amount_nanos)
        );
        assert_eq!(
            paid.projection.balance(rub),
            Some(money(rub, 100).amount_nanos)
        );
        let value = value_account(
            &paid.projection,
            &paid.orders,
            &module.book,
            module.account,
            rub,
            &marks(8, false),
            8_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(value.detached_rights_value_nanos, 0);
        assert_eq!(value.realized_nanos, money(rub, 90).amount_nanos);
        assert_eq!(value.equity_nanos, money(rub, 1090).amount_nanos);
        assert_eq!(paid.projection.revision(), 5);
        let invalid = DatedMixedModule::new(config(money(usd, 3))).unwrap();
        let converted = invalid.stage(&invalid.initial, 2_u64.into()).unwrap();
        let bought = invalid.stage(&converted, 3_u64.into()).unwrap();
        let detached = invalid.stage(&bought, 5_u64.into()).unwrap();
        let sold = invalid.stage(&detached, 6_u64.into()).unwrap();
        assert!(invalid.stage(&sold, 8_u64.into()).is_err());
        assert_eq!(
            sold.projection.balance(usd),
            Some(money(usd, 10).amount_nanos)
        );
        assert!(!sold.projection.claim("div").unwrap().settled());
    }

    #[rstest::rstest]
    fn mixed_security_exchange_preserves_basis_and_successor_dividend_title() {
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let source = InstrumentId::from("OLD.MOEX");
        let target = InstrumentId::from("NEW.MOEX");
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let scope = FinancialScope {
            dataset: "mixed-exchange".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let term = |id: &str, instrument| DatedTerms {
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
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        };
        let fill = FinancialEvent {
            scope: scope.clone(),
            event_id: "buy".into(),
            source_sha256: "b".repeat(64),
            effective_at: 2_u64.into(),
            available_at: 2_u64.into(),
            sequence: 1,
            expected_revision: 0,
            action: FinancialAction::Fill {
                position_id: "old".into(),
                instrument: source,
                terms_id: "old-terms".into(),
                treatment: PositionTreatment::Spot,
                trade_id: "trade".into(),
                delta: Decimal::from(2),
                price: Decimal::from(100),
                accrued_per_bond: None,
                commission: money(1),
            },
        };
        let exchange = MixedSecurityExchange {
            source_position_id: "old".into(),
            target_position_id: "new".into(),
            source,
            target,
            source_terms_id: "old-terms".into(),
            target_terms_id: "new-terms".into(),
            source_quantity: Decimal::from(2),
            target_quantity: Decimal::from(3),
            numerator: 3,
            denominator: 2,
            compensation: None,
            deferred_payment: None,
            at: 5_u64.into(),
            available_at: 5_u64.into(),
            source_sha256: "c".repeat(64),
        };
        let dividend = |instrument, id: &str, terms: &str| DatedDividend {
            claim_id: id.into(),
            instrument,
            terms_id: terms.into(),
            source_sha256: "a".repeat(64),
            available_at: 6_u64.into(),
            history_start: 1_u64.into(),
            record_at: 7_u64.into(),
            ex_at: 7_u64.into(),
            payment_at: 8_u64.into(),
            amount_per_unit: Decimal::from(10),
            calendar_id: "exchange-calendar".into(),
            windows: vec![super::super::dated_dividend::SettlementWindow {
                from: 1_u64.into(),
                until: 3_u64.into(),
                settled_at: 3_u64.into(),
            }],
        };
        let config = MixedReplayConfig {
            venue,
            dataset: scope.dataset,
            opening: money(1000),
            terms: vec![term("old-terms", source), term("new-terms", target)],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::Financial(fill),
                MixedReplayAction::SecurityExchange(exchange),
                MixedReplayAction::Dividend(dividend(source, "old-div", "old-terms")),
                MixedReplayAction::Dividend(dividend(target, "new-div", "new-terms")),
            ],
        };
        let module = DatedMixedModule::new(config.clone()).unwrap();
        let bought = module.stage(&module.initial, 2_u64.into()).unwrap();
        let exchanged = module.stage(&bought, 5_u64.into()).unwrap();
        let old = exchanged.projection.position("old").unwrap();
        let new = exchanged.projection.position("new").unwrap();
        assert_eq!(old.quantity(), Decimal::ZERO);
        assert_eq!(old.clean_basis(), 0);
        assert_eq!(old.realized(currency), money(-1).amount_nanos);
        assert_eq!(new.quantity(), Decimal::from(3));
        assert_eq!(new.clean_basis(), money(200).amount_nanos);
        assert_eq!(new.opened_at(), old.opened_at());
        assert_eq!(new.realized(currency), 0);
        assert!(new.financial_origin().is_some());
        assert_eq!(
            exchanged.projection.balance(currency),
            Some(money(799).amount_nanos)
        );
        let detached = module.stage(&exchanged, 7_u64.into()).unwrap();
        assert_eq!(
            detached.projection.claim("old-div").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(
            detached.projection.claim("new-div").unwrap().quantity(),
            Decimal::from(3)
        );
        let paid = module.stage(&detached, 8_u64.into()).unwrap();
        assert_eq!(
            paid.projection.balance(currency),
            Some(money(829).amount_nanos)
        );
        let repeated = module.stage(&bought, 5_u64.into()).unwrap();
        assert_eq!(
            exchanged.projection.committed_events(),
            repeated.projection.committed_events()
        );

        let mut mixed = config.clone();
        if let MixedReplayAction::SecurityExchange(exchange) = &mut mixed.actions[1] {
            exchange.compensation = Some((money(80), money(50)));
        }
        let module = DatedMixedModule::new(mixed.clone()).unwrap();
        let bought = module.stage(&module.initial, 2_u64.into()).unwrap();
        let exchanged = module.stage(&bought, 5_u64.into()).unwrap();
        assert_eq!(
            exchanged.projection.balance(currency),
            Some(money(879).amount_nanos)
        );
        assert_eq!(
            exchanged
                .projection
                .position("old")
                .unwrap()
                .realized(currency),
            money(29).amount_nanos
        );
        assert_eq!(
            exchanged.projection.position("new").unwrap().clean_basis(),
            money(150).amount_nanos
        );
        assert_eq!(
            exchanged.projection.position("new").unwrap().quantity(),
            Decimal::from(3)
        );
        let detached = module.stage(&exchanged, 7_u64.into()).unwrap();
        let paid = module.stage(&detached, 8_u64.into()).unwrap();
        assert_eq!(
            paid.projection.balance(currency),
            Some(money(909).amount_nanos)
        );
        let repeated = module.stage(&bought, 5_u64.into()).unwrap();
        assert_eq!(
            exchanged.projection.committed_events(),
            repeated.projection.committed_events()
        );
        // The receivable is economically owned at exchange, but cannot fund
        // new orders until the exact separately sourced payment boundary.
        let mut deferred = mixed.clone();
        if let MixedReplayAction::SecurityExchange(exchange) = &mut deferred.actions[1] {
            exchange.deferred_payment = Some(MixedCorporatePayment {
                at: 9_u64.into(),
                source_sha256: "d".repeat(64),
                manual_resolution: false,
            });
        }
        let module = DatedMixedModule::new(deferred).unwrap();
        let bought = module.stage(&module.initial, 2_u64.into()).unwrap();
        let exchanged = module.stage(&bought, 5_u64.into()).unwrap();
        assert_eq!(
            exchanged.projection.balance(currency),
            Some(money(799).amount_nanos)
        );
        assert_eq!(
            exchanged.projection.next_corporate_deadline(),
            Some(9_u64.into())
        );
        assert_eq!(exchanged.projection.corporate_receivables().count(), 1);
        assert_eq!(
            exchanged
                .projection
                .corporate_receivables()
                .next()
                .unwrap()
                .1,
            money(80)
        );
        let mark = |at: u64| {
            MixedMark::Other(FuturesMark {
                instrument: target,
                terms_id: "new-terms".into(),
                source_sha256: "e".repeat(64),
                observed_at: at.into(),
                available_at: at.into(),
                price: Decimal::from(50),
                formula: VariationFormula::PriceDifferenceCurrentPointValue,
            })
        };
        let value = |ledger: &Ledger, at: u64| {
            value_account(
                &ledger.projection,
                &ledger.orders,
                &module.book,
                module.account,
                currency,
                &[mark(at)],
                at.into(),
                0,
            )
            .unwrap()
        };
        let before = value(&exchanged, 5);
        assert_eq!(before.corporate_receivables_nanos, money(80).amount_nanos);
        assert_eq!(before.collateral.cash, money(799));
        assert_eq!(before.equity_nanos, money(1029).amount_nanos);
        let detached = module.stage(&exchanged, 7_u64.into()).unwrap();
        let dividends = module.stage(&detached, 8_u64.into()).unwrap();
        let before = value(&dividends, 8);
        let paid = module.stage(&dividends, 9_u64.into()).unwrap();
        let after = value(&paid, 9);
        assert_eq!(after.collateral.cash, money(909));
        assert_eq!(after.corporate_receivables_nanos, 0);
        assert_eq!(before.equity_nanos, after.equity_nanos);
        assert_eq!(before.realized_nanos, after.realized_nanos);
        assert_eq!(paid.projection.next_corporate_deadline(), None);
        let repeated = module.stage(&dividends, 9_u64.into()).unwrap();
        assert_eq!(
            paid.projection.committed_events(),
            repeated.projection.committed_events()
        );

        if let MixedReplayAction::SecurityExchange(exchange) = &mut mixed.actions[1] {
            exchange.compensation = Some((money(80), money(201)));
        }
        let module = DatedMixedModule::new(mixed).unwrap();
        let bought = module.stage(&module.initial, 2_u64.into()).unwrap();
        assert!(module.stage(&bought, 5_u64.into()).is_err());
        assert_eq!(
            bought.projection.balance(currency),
            Some(money(799).amount_nanos)
        );
        assert_eq!(
            bought.projection.position("old").unwrap().clean_basis(),
            money(200).amount_nanos
        );
        assert!(bought.projection.position("new").is_none());

        let mut invalid = config;
        if let MixedReplayAction::SecurityExchange(exchange) = &mut invalid.actions[1] {
            exchange.source_quantity = Decimal::from(4);
            exchange.target_quantity = Decimal::from(6);
        }
        let module = DatedMixedModule::new(invalid).unwrap();
        let bought = module.stage(&module.initial, 2_u64.into()).unwrap();
        assert!(module.stage(&bought, 5_u64.into()).is_err());
        assert_eq!(
            bought.projection.position("old").unwrap().quantity(),
            Decimal::from(2)
        );
        assert!(bought.projection.position("new").is_none());
    }

    #[rstest::rstest]
    fn mixed_stock_split_preserves_basis_cancels_orders_and_resets_depth() {
        use nautilus_portfolio::futures::FuturesMark;
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let stock = InstrumentId::from("STOCK.MOEX");
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let term = |id: &str, from: u64, previous: Option<&str>, source: &str| DatedTerms {
            id: id.into(),
            instrument: stock,
            effective_from: from.into(),
            effective_to: None,
            available_at: from.into(),
            source_sha256: source.repeat(64),
            supersedes: previous.map(str::to_owned),
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        };
        let order = |id: &str, side, at: u64, limit: i64| CashOrderIntent {
            id: id.into(),
            position_id: "long".into(),
            instrument: stock,
            terms_id: "before".into(),
            source_sha256: "a".repeat(64),
            treatment: PositionTreatment::Spot,
            side,
            quantity: Decimal::from(2),
            limit: Decimal::from(limit),
            fee_bound: money(0),
            at: at.into(),
            expires_at: 9_u64.into(),
        };
        let split = |previous: &str, terms: &str, numerator, denominator, at: u64, source: &str| {
            MixedReplayAction::StockSplit(MixedStockSplit {
                instrument: stock,
                previous_terms_id: previous.into(),
                terms_id: terms.into(),
                numerator,
                denominator,
                cash_in_lieu: BTreeMap::new(),
                deferred_payment: None,
                at: at.into(),
                available_at: at.into(),
                source_sha256: source.repeat(64),
            })
        };
        let config = |denominator| MixedReplayConfig {
            venue,
            dataset: "mixed-split".into(),
            opening: money(1000),
            clearing: vec![],
            terms: vec![
                term("before", 1, None, "a"),
                term("split", 5, Some("before"), "b"),
                term("reverse", 7, Some("split"), "c"),
            ],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                    instrument: stock,
                    at: 2_u64.into(),
                    fee_per_unit: money(0),
                    source_sha256: "d".repeat(64),
                    max_age_ns: 100,
                }),
                MixedReplayAction::ReserveCash(order("buy", Side::Buy, 2, 100)),
                MixedReplayAction::MarketDelta(OrderBookDelta::new(
                    stock,
                    BookAction::Add,
                    BookOrder::new(OrderSide::Sell, Price::from("100"), Quantity::from(3), 1),
                    0,
                    1,
                    3_u64.into(),
                    3_u64.into(),
                )),
                MixedReplayAction::ReserveCash(order("sell", Side::Sell, 4, 120)),
                split("before", "split", 2, 1, 5, "b"),
                split("split", "reverse", 1, denominator, 7, "c"),
            ],
        };
        let mut streamed = config(2);
        streamed.actions.retain_mut(|action| match action {
            MixedReplayAction::EnableAutoMatch(policy) => {
                *action = MixedReplayAction::EnableCatalogMatch(policy.clone());
                true
            }
            MixedReplayAction::StockSplit(_) => true,
            _ => false,
        });
        let streamed = DatedMixedModule::build(streamed, true).unwrap();
        let delta = |price: &str, event: u64, observed: u64| {
            OrderBookDelta::new(
                stock,
                BookAction::Add,
                BookOrder::new(OrderSide::Sell, Price::from(price), Quantity::from(1), 1),
                0,
                1,
                event.into(),
                observed.into(),
            )
        };
        {
            let committed = streamed.stage(&streamed.initial, 2_u64.into()).unwrap();
            let mut state = streamed.state.borrow_mut();
            state.opened = true;
            state.committed = committed;
        }
        streamed
            .apply_catalog_depth(stock, &[delta("100", 3, 3)], 3_u64.into())
            .unwrap();
        let before = streamed
            .stage(&streamed.state.borrow().committed, 3_u64.into())
            .unwrap();
        streamed.state.borrow_mut().committed = before;
        assert!(
            streamed
                .apply_catalog_depth(stock, &[delta("100", 4, 5)], 5_u64.into())
                .is_err()
        );
        streamed
            .apply_catalog_depth(stock, &[delta("50", 5, 5)], 5_u64.into())
            .unwrap();
        let refreshed = streamed
            .stage(&streamed.state.borrow().committed, 5_u64.into())
            .unwrap();
        assert_eq!(
            refreshed.depth[&stock].book().best_ask_price(),
            Some(Price::from("50"))
        );

        let module = DatedMixedModule::new(config(2)).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let bought = module.stage(&reserved, 3_u64.into()).unwrap();
        let pending = module.stage(&bought, 4_u64.into()).unwrap();
        assert!(pending.orders.cash_order("sell").is_some());
        assert_eq!(
            pending.depth[&stock].book().best_ask_price(),
            Some(Price::from("100"))
        );
        let after = module.stage(&pending, 5_u64.into()).unwrap();
        let position = after.projection.position("long").unwrap();
        assert_eq!(position.quantity(), Decimal::from(4));
        assert_eq!(position.clean_basis(), money(200).amount_nanos);
        assert_eq!(position.original_basis(), money(200).amount_nanos);
        assert_eq!(position.realized(currency), 0);
        assert_eq!(
            after.projection.balance(currency),
            Some(money(800).amount_nanos)
        );
        assert!(after.orders.cash_order("sell").is_none());
        assert!(after.depth[&stock].book().best_ask_price().is_none());
        let mark = MixedMark::Other(FuturesMark {
            instrument: stock,
            terms_id: "split".into(),
            source_sha256: "e".repeat(64),
            observed_at: 5_u64.into(),
            available_at: 5_u64.into(),
            price: Decimal::from(50),
            formula: VariationFormula::PriceDifferenceCurrentPointValue,
        });
        let value = value_account(
            &after.projection,
            &after.orders,
            &module.book,
            module.account,
            currency,
            &[mark],
            5_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(value.equity_nanos, money(1000).amount_nanos);
        let reversed = module.stage(&after, 7_u64.into()).unwrap();
        assert_eq!(
            reversed.projection.position("long").unwrap().quantity(),
            Decimal::from(2)
        );
        assert_eq!(
            reversed.projection.position("long").unwrap().clean_basis(),
            money(200).amount_nanos
        );
        assert_eq!(
            reversed.projection.balance(currency),
            Some(money(800).amount_nanos)
        );
        let replayed = module.stage(&after, 7_u64.into()).unwrap();
        assert_eq!(
            reversed.projection.committed_events(),
            replayed.projection.committed_events()
        );
        let invalid = DatedMixedModule::new(config(3)).unwrap();
        let reserved = invalid.stage(&invalid.initial, 2_u64.into()).unwrap();
        let bought = invalid.stage(&reserved, 3_u64.into()).unwrap();
        let pending = invalid.stage(&bought, 4_u64.into()).unwrap();
        let after = invalid.stage(&pending, 5_u64.into()).unwrap();
        assert!(invalid.stage(&after, 7_u64.into()).is_err());
        assert_eq!(
            after.projection.position("long").unwrap().quantity(),
            Decimal::from(4)
        );
        assert_eq!(
            after.projection.balance(currency),
            Some(money(800).amount_nanos)
        );

        let mut compensated = config(3);
        for action in &mut compensated.actions {
            if let MixedReplayAction::StockSplit(split) = action
                && split.at == UnixNanos::from(7_u64)
            {
                split.cash_in_lieu.insert("long".into(), money(60));
            }
        }
        let module = DatedMixedModule::new(compensated.clone()).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let bought = module.stage(&reserved, 3_u64.into()).unwrap();
        let pending = module.stage(&bought, 4_u64.into()).unwrap();
        let after = module.stage(&pending, 5_u64.into()).unwrap();
        let paid = module.stage(&after, 7_u64.into()).unwrap();
        let position = paid.projection.position("long").unwrap();
        assert_eq!(position.quantity(), Decimal::ONE);
        assert_eq!(position.clean_basis(), money(150).amount_nanos);
        assert_eq!(position.original_basis(), money(200).amount_nanos);
        assert_eq!(position.realized(currency), money(10).amount_nanos);
        assert_eq!(
            paid.projection.balance(currency),
            Some(money(860).amount_nanos)
        );
        let replayed = module.stage(&after, 7_u64.into()).unwrap();
        assert_eq!(
            paid.projection.committed_events(),
            replayed.projection.committed_events()
        );

        // Cash-in-lieu can be contractually due after title consolidation.
        // Neither the fractional security nor its cash may be sold twice.
        let mut deferred = compensated.clone();
        for action in &mut deferred.actions {
            if let MixedReplayAction::StockSplit(split) = action
                && split.at == UnixNanos::from(7_u64)
            {
                split.deferred_payment = Some(MixedCorporatePayment {
                    at: 11_u64.into(),
                    source_sha256: "f".repeat(64),
                    manual_resolution: false,
                });
            }
        }
        let module = DatedMixedModule::new(deferred.clone()).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let bought = module.stage(&reserved, 3_u64.into()).unwrap();
        let pending = module.stage(&bought, 4_u64.into()).unwrap();
        let split = module.stage(&pending, 5_u64.into()).unwrap();
        let consolidated = module.stage(&split, 7_u64.into()).unwrap();
        assert_eq!(
            consolidated.projection.balance(currency),
            Some(money(800).amount_nanos)
        );
        assert_eq!(
            consolidated.projection.position("long").unwrap().quantity(),
            Decimal::ONE
        );
        assert_eq!(
            consolidated
                .projection
                .position("long")
                .unwrap()
                .clean_basis(),
            money(150).amount_nanos
        );
        assert_eq!(
            consolidated
                .projection
                .position("long")
                .unwrap()
                .realized(currency),
            money(10).amount_nanos
        );
        assert_eq!(
            consolidated.projection.next_corporate_deadline(),
            Some(11_u64.into())
        );
        assert_eq!(
            consolidated
                .projection
                .corporate_receivables()
                .next()
                .unwrap()
                .1,
            money(60)
        );
        let value = |ledger: &Ledger, at: u64| {
            value_account(
                &ledger.projection,
                &ledger.orders,
                &module.book,
                module.account,
                currency,
                &[MixedMark::Other(FuturesMark {
                    instrument: stock,
                    terms_id: "reverse".into(),
                    source_sha256: "e".repeat(64),
                    observed_at: at.into(),
                    available_at: at.into(),
                    price: Decimal::from(150),
                    formula: VariationFormula::PriceDifferenceCurrentPointValue,
                })],
                at.into(),
                0,
            )
            .unwrap()
        };
        let before = value(&consolidated, 7);
        assert_eq!(before.equity_nanos, money(1010).amount_nanos);
        assert_eq!(before.collateral.cash, money(800));
        assert_eq!(before.corporate_receivables_nanos, money(60).amount_nanos);
        let mut rejected = consolidated.projection.clone();
        let (id, _, due) = rejected.corporate_receivables().next().unwrap();
        let wrong = FinancialEvent {
            scope: rejected.scope().clone(),
            event_id: "wrong-payment".into(),
            source_sha256: "f".repeat(64),
            effective_at: due,
            available_at: due,
            sequence: rejected.last_sequence().unwrap() + 1,
            expected_revision: rejected.revision(),
            action: FinancialAction::PayCorporateCompensation {
                exchange_event_id: id.to_owned(),
                paid: money(61),
            },
        };
        assert!(rejected.apply(&module.book, wrong).is_err());
        assert_eq!(rejected.revision(), consolidated.projection.revision());
        assert_eq!(rejected.balance(currency), Some(money(800).amount_nanos));
        let paid = module.stage(&consolidated, 11_u64.into()).unwrap();
        let after = value(&paid, 11);
        assert_eq!(after.equity_nanos, before.equity_nanos);
        assert_eq!(after.realized_nanos, before.realized_nanos);
        assert_eq!(after.collateral.cash, money(860));
        assert_eq!(after.corporate_receivables_nanos, 0);
        assert!(paid.projection.next_corporate_deadline().is_none());
        let replayed = module.stage(&consolidated, 11_u64.into()).unwrap();
        assert_eq!(
            paid.projection.committed_events(),
            replayed.projection.committed_events()
        );

        for action in &mut deferred.actions {
            if let MixedReplayAction::StockSplit(split) = action
                && let Some(payment) = split.deferred_payment.as_mut()
            {
                payment.at = split.at;
            }
        }
        assert!(DatedMixedModule::new(deferred).is_err());

        // Dividend entitlement follows normalized successor units, including
        // consolidation with cash-in-lieu. Pending orders are not title.
        let dividend = DatedDividend {
            claim_id: "post-split-div".into(),
            instrument: stock,
            terms_id: "reverse".into(),
            source_sha256: "c".repeat(64),
            available_at: 7_u64.into(),
            history_start: 1_u64.into(),
            record_at: 8_u64.into(),
            ex_at: 8_u64.into(),
            payment_at: 10_u64.into(),
            amount_per_unit: Decimal::from(10),
            calendar_id: "split-title-calendar".into(),
            windows: vec![super::super::dated_dividend::SettlementWindow {
                from: 2_u64.into(),
                until: 4_u64.into(),
                settled_at: 4_u64.into(),
            }],
        };

        for (mut replay, expected_qty, expected_cash) in [
            (config(2), Decimal::from(2), 820_i128),
            (compensated.clone(), Decimal::ONE, 870_i128),
        ] {
            replay
                .actions
                .push(MixedReplayAction::Dividend(dividend.clone()));
            let module = DatedMixedModule::new(replay).unwrap();
            let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
            let bought = module.stage(&reserved, 3_u64.into()).unwrap();
            let pending = module.stage(&bought, 4_u64.into()).unwrap();
            let split = module.stage(&pending, 5_u64.into()).unwrap();
            let consolidated = module.stage(&split, 7_u64.into()).unwrap();
            let detached = module.stage(&consolidated, 8_u64.into()).unwrap();
            let claim = detached.projection.claim("post-split-div").unwrap();
            assert_eq!(claim.quantity(), expected_qty);
            assert_eq!(
                claim.outstanding(),
                Some(money(if expected_qty == Decimal::ONE { 10 } else { 20 }).amount_nanos)
            );
            let expired = module.stage(&detached, 9_u64.into()).unwrap();
            let paid = module.stage(&expired, 10_u64.into()).unwrap();
            assert_eq!(
                paid.projection.balance(currency),
                Some(money(expected_cash).amount_nanos)
            );
            assert!(paid.projection.claim("post-split-div").unwrap().settled());
            let repeated = module.stage(&expired, 10_u64.into()).unwrap();
            assert_eq!(
                paid.projection.committed_events(),
                repeated.projection.committed_events()
            );
        }

        // If a pre-split trade has not settled by the transformation, the
        // publication is insufficient to establish the successor title.
        let mut replay = config(2);
        let mut unsettled = dividend;
        unsettled.windows[0].settled_at = 6_u64.into();
        replay.actions.push(MixedReplayAction::Dividend(unsettled));
        let module = DatedMixedModule::new(replay).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let bought = module.stage(&reserved, 3_u64.into()).unwrap();
        let pending = module.stage(&bought, 4_u64.into()).unwrap();
        let split = module.stage(&pending, 5_u64.into()).unwrap();
        let consolidated = module.stage(&split, 7_u64.into()).unwrap();
        assert!(module.stage(&consolidated, 8_u64.into()).is_err());
        assert!(consolidated.projection.claim("post-split-div").is_none());

        // Extra compensation for nonexistent title is an atomic error.
        for action in &mut compensated.actions {
            if let MixedReplayAction::StockSplit(split) = action
                && split.at == UnixNanos::from(7_u64)
            {
                split.cash_in_lieu.insert("unknown".into(), money(1));
            }
        }
        let module = DatedMixedModule::new(compensated).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let bought = module.stage(&reserved, 3_u64.into()).unwrap();
        let pending = module.stage(&bought, 4_u64.into()).unwrap();
        let after = module.stage(&pending, 5_u64.into()).unwrap();
        assert!(module.stage(&after, 7_u64.into()).is_err());
        assert_eq!(
            after.projection.position("long").unwrap().quantity(),
            Decimal::from(4)
        );
        assert_eq!(
            after.projection.balance(currency),
            Some(money(800).amount_nanos)
        );
    }

    #[rstest::rstest]
    fn mixed_stock_and_deferred_option_orders_share_cash_and_consume_depth() {
        use nautilus_model::financial::{DeferredOptionFill, PremiumFunding};
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let stock = InstrumentId::from("STOCK.MOEX");
        let option = InstrumentId::from("OPT.MOEX");
        let scope = FinancialScope {
            dataset: "mixed-cash-depth".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = |id: &str, instrument| DatedTerms {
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
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        };
        let order = |id: &str, instrument, treatment, quantity: i64, limit: i64, fee, at: u64| {
            CashOrderIntent {
                id: id.into(),
                position_id: id.into(),
                instrument,
                terms_id: id.into(),
                source_sha256: "a".repeat(64),
                treatment,
                side: Side::Buy,
                quantity: Decimal::from(quantity),
                limit: Decimal::from(limit),
                fee_bound: money(fee),
                at: at.into(),
                expires_at: 9_u64.into(),
            }
        };
        let stock_order = order("stock", stock, PositionTreatment::Spot, 2, 100, 2, 2);
        let option_order = order(
            "option",
            option,
            PositionTreatment::PremiumOption,
            1,
            50,
            1,
            5,
        );
        let delta = |instrument, price: &str, at: u64| {
            OrderBookDelta::new(
                instrument,
                BookAction::Add,
                BookOrder::new(OrderSide::Sell, Price::from(price), Quantity::from(1), 1),
                0,
                1,
                at.into(),
                at.into(),
            )
        };
        let event = |id: &str, seq: u64, at: u64, action| FinancialEvent {
            scope: scope.clone(),
            event_id: id.into(),
            source_sha256: "b".repeat(64),
            effective_at: at.into(),
            available_at: at.into(),
            sequence: seq,
            expected_revision: seq - 1,
            action,
        };
        let stock_fill = event(
            "stock-fill",
            1,
            4,
            FinancialAction::Fill {
                position_id: "stock".into(),
                instrument: stock,
                terms_id: "stock".into(),
                treatment: PositionTreatment::Spot,
                trade_id: "stock-trade".into(),
                delta: Decimal::ONE,
                price: Decimal::from(90),
                accrued_per_bond: None,
                commission: money(1),
            },
        );
        let option_fill = event(
            "option-fill",
            2,
            6,
            FinancialAction::DeferredOptionFill(DeferredOptionFill {
                claim_id: "premium".into(),
                position_id: "option".into(),
                instrument: option,
                terms_id: "option".into(),
                trade_id: "option-trade".into(),
                delta: Decimal::ONE,
                price: Decimal::from(45),
                commission: money(1),
                payment_at: 8_u64.into(),
                funding: PremiumFunding::FullCash,
            }),
        );
        let pay = event(
            "premium-pay",
            3,
            8,
            FinancialAction::PayPremium {
                claim_id: "premium".into(),
                instrument: option,
            },
        );
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue,
            dataset: scope.dataset.clone(),
            opening: money(250),
            terms: vec![terms("stock", stock), terms("option", option)],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::ReserveCash(stock_order),
                MixedReplayAction::MarketDelta(delta(stock, "90", 3)),
                MixedReplayAction::MatchCash {
                    order_id: "stock".into(),
                    event: stock_fill,
                    max_age_ns: 1,
                },
                MixedReplayAction::ReserveCash(option_order.clone()),
                MixedReplayAction::MarketDelta(delta(option, "45", 5)),
                MixedReplayAction::MatchCash {
                    order_id: "option".into(),
                    event: option_fill,
                    max_age_ns: 1,
                },
                MixedReplayAction::Financial(pay),
            ],
        })
        .unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        assert_eq!(
            reserved
                .orders
                .collateral(&reserved.projection, &module.book, 2_u64.into())
                .unwrap()
                .cash_order_reserve,
            money(202)
        );
        let mut denied = reserved.orders.clone();
        let mut early = option_order;
        early.at = 2_u64.into();
        assert!(
            denied
                .reserve_cash(&reserved.projection, &module.book, early, 2_u64.into())
                .is_err()
        );
        let visible = module.stage(&reserved, 3_u64.into()).unwrap();
        let partial = module.stage(&visible, 4_u64.into()).unwrap();
        assert_eq!(
            partial.projection.balance(currency),
            Some(money(159).amount_nanos)
        );
        assert_eq!(
            partial.orders.cash_order("stock").unwrap().quantity,
            Decimal::ONE
        );
        assert_eq!(
            partial.orders.cash_order("stock").unwrap().fee_bound,
            money(1)
        );
        assert!(partial.depth[&stock].book().best_ask_price().is_none());
        let both = module.stage(&partial, 5_u64.into()).unwrap();
        let filled = module.stage(&both, 6_u64.into()).unwrap();
        let collateral = filled
            .orders
            .collateral(&filled.projection, &module.book, 6_u64.into())
            .unwrap();
        assert_eq!(collateral.cash, money(158));
        assert_eq!(collateral.cash_order_reserve, money(101));
        assert_eq!(collateral.premium_reserve, money(45));
        assert_eq!(collateral.available().unwrap(), money(12));
        assert!(filled.depth[&option].book().best_ask_price().is_none());
        let paid = module.stage(&filled, 8_u64.into()).unwrap();
        assert_eq!(
            paid.projection.balance(currency),
            Some(money(113).amount_nanos)
        );
        let expired = module.stage(&paid, 9_u64.into()).unwrap();
        assert_eq!(
            expired
                .orders
                .collateral(&expired.projection, &module.book, 9_u64.into())
                .unwrap()
                .available()
                .unwrap(),
            money(113)
        );
    }

    #[rstest::rstest]
    fn mixed_foreign_spot_settlement_uses_local_wallet_and_fx_equity() {
        use nautilus_portfolio::futures::{FuturesFxMark, FuturesMark};
        let venue = Venue::from("MOEX");
        let rub: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let stock = InstrumentId::from("USDSTOCK.MOEX");
        let money = |currency, v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let scope = FinancialScope {
            dataset: "mixed-foreign-stock".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let terms = DatedTerms {
            id: "stock".into(),
            instrument: stock,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: usd,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        };
        let fill = |id: &str, at: u64, seq: u64, quantity: i64, price: i64| {
            MixedReplayAction::Financial(FinancialEvent {
                scope: scope.clone(),
                event_id: id.into(),
                source_sha256: "b".repeat(64),
                effective_at: at.into(),
                available_at: at.into(),
                sequence: seq,
                expected_revision: seq - 1,
                action: FinancialAction::Fill {
                    position_id: "stock".into(),
                    instrument: stock,
                    terms_id: "stock".into(),
                    treatment: PositionTreatment::Spot,
                    trade_id: format!("trade-{id}"),
                    delta: Decimal::from(quantity),
                    price: Decimal::from(price),
                    accrued_per_bond: None,
                    commission: money(usd, 1),
                },
            })
        };
        let config = |last| MixedReplayConfig {
            venue,
            dataset: scope.dataset.clone(),
            opening: money(rub, 1000),
            terms: vec![terms.clone()],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::FxConversion(MixedFxConversion {
                    id: "buy-usd".into(),
                    at: 2_u64.into(),
                    available_at: 2_u64.into(),
                    source_sha256: "c".repeat(64),
                    foreign: money(usd, 10),
                    rub_per_unit: Decimal::from(90),
                    commission: money(rub, 0),
                }),
                fill("buy", 3, 2, 2, 4),
                last,
            ],
        };
        let module = DatedMixedModule::new(config(fill("sell", 4, 3, -2, 5))).unwrap();
        let converted = module.stage(&module.initial, 2_u64.into()).unwrap();
        let bought = module.stage(&converted, 3_u64.into()).unwrap();
        assert_eq!(
            bought.projection.balance(usd),
            Some(money(usd, 1).amount_nanos)
        );
        assert_eq!(
            bought.projection.balance(rub),
            Some(money(rub, 100).amount_nanos)
        );
        let fx = |at: u64| {
            MixedMark::Fx(FuturesFxMark {
                currency: usd,
                source_sha256: "d".repeat(64),
                observed_at: at.into(),
                available_at: at.into(),
                rub_per_unit: Decimal::from(100),
            })
        };
        let mark = MixedMark::Other(FuturesMark {
            instrument: stock,
            terms_id: "stock".into(),
            source_sha256: "d".repeat(64),
            observed_at: 3_u64.into(),
            available_at: 3_u64.into(),
            price: Decimal::from(5),
            formula: VariationFormula::PriceDifferenceCurrentPointValue,
        });
        let value = value_account(
            &bought.projection,
            &bought.orders,
            &module.book,
            module.account,
            rub,
            &[fx(3), mark],
            3_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(value.spot_value_nanos, money(rub, 1000).amount_nanos);
        assert_eq!(value.foreign_cash_value_nanos, money(rub, 100).amount_nanos);
        assert_eq!(value.equity_nanos, money(rub, 1200).amount_nanos);
        assert_eq!(value.fx_cash_pnl_nanos, money(rub, 100).amount_nanos);
        assert_eq!(
            value.realized_nanos + value.unrealized_nanos + value.fx_cash_pnl_nanos,
            value.equity_nanos - money(rub, 1000).amount_nanos
        );
        assert_eq!(value.collateral.available().unwrap(), money(rub, 100));
        let sold = module.stage(&bought, 4_u64.into()).unwrap();
        assert_eq!(
            sold.projection.balance(usd),
            Some(money(usd, 10).amount_nanos)
        );
        assert_eq!(
            sold.projection.position("stock").unwrap().quantity(),
            Decimal::ZERO
        );
        let closed = value_account(
            &sold.projection,
            &sold.orders,
            &module.book,
            module.account,
            rub,
            &[fx(4)],
            4_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(closed.fx_cash_pnl_nanos, money(rub, 100).amount_nanos);
        assert_eq!(closed.realized_nanos, 0);
        assert_eq!(closed.equity_nanos, money(rub, 1100).amount_nanos);
        let invalid = DatedMixedModule::new(config(fill("overspend", 4, 3, 1, 4))).unwrap();
        let converted = invalid.stage(&invalid.initial, 2_u64.into()).unwrap();
        let bought = invalid.stage(&converted, 3_u64.into()).unwrap();
        assert!(invalid.stage(&bought, 4_u64.into()).is_err());
        assert_eq!(
            bought.projection.balance(usd),
            Some(money(usd, 1).amount_nanos)
        );
        assert_eq!(bought.projection.revision(), 2);
    }

    #[rstest::rstest]
    fn automatic_fee_units_never_truncate_fractional_quantity() {
        assert_eq!(whole_native_units(Decimal::new(200, 2)).unwrap(), 2);
        assert!(whole_native_units(Decimal::new(19, 1)).is_err());
        assert!(whole_native_units(Decimal::new(1, 1)).is_err());
        assert!(whole_native_units(Decimal::ZERO).is_err());
        assert!(whole_native_units(-Decimal::ONE).is_err());
    }

    #[rstest::rstest]
    fn mixed_fx_liquidation_uses_bid_capacity_and_reduces_fx_credit() {
        let venue = Venue::from("MOEX");
        let rub: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let future = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |currency, v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
            instrument: future,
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
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(120)),
                    maintenance_sell: Some(Decimal::from(140)),
                },
            },
        };
        let scope = FinancialScope {
            dataset: "mixed-fx-liquidation".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let fill = FinancialEvent {
            scope: scope.clone(),
            event_id: "fill".into(),
            source_sha256: "b".repeat(64),
            effective_at: 4_u64.into(),
            available_at: 4_u64.into(),
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::Fill {
                position_id: "future".into(),
                instrument: future,
                terms_id: "future".into(),
                treatment: PositionTreatment::Futures(formula),
                trade_id: "trade".into(),
                delta: Decimal::from(2),
                price: Decimal::from(100),
                accrued_per_bond: None,
                commission: money(rub, 2),
            },
        };
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue,
            dataset: scope.dataset,
            opening: money(rub, 500),
            terms: vec![terms],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::EnableMarginControl(MixedMarginPolicy {
                    at: 2_u64.into(),
                    liquidate: true,
                }),
                MixedReplayAction::FxConversion(MixedFxConversion {
                    id: "buy".into(),
                    at: 2_u64.into(),
                    available_at: 2_u64.into(),
                    source_sha256: "a".repeat(64),
                    foreign: money(usd, 4),
                    rub_per_unit: Decimal::from(100),
                    commission: money(rub, 0),
                }),
                MixedReplayAction::FxMarginMark(FxMarginMark {
                    currency: usd,
                    source_sha256: "b".repeat(64),
                    observed_at: 2_u64.into(),
                    available_at: 2_u64.into(),
                    valid_until: 9_u64.into(),
                    rub_per_unit: Decimal::from(100),
                    accepted_fraction: Decimal::new(8, 1),
                }),
                MixedReplayAction::Reserve(FuturesOrderIntent {
                    id: "order".into(),
                    position_id: "future".into(),
                    instrument: future,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    formula,
                    side: Side::Buy,
                    quantity: Decimal::from(2),
                    limit: Decimal::from(100),
                    fee_bound: money(rub, 2),
                    at: 3_u64.into(),
                    expires_at: 8_u64.into(),
                }),
                MixedReplayAction::Execute {
                    order_id: "order".into(),
                    event: fill,
                    partial: false,
                },
                MixedReplayAction::FxLiquidationBid(MixedFxLiquidationBid {
                    id: "bid".into(),
                    observed_at: 5_u64.into(),
                    available_at: 5_u64.into(),
                    source_sha256: "c".repeat(64),
                    lot: money(usd, 1),
                    capacity_lots: 2,
                    rub_per_unit: Decimal::from(100),
                    commission_per_lot: money(rub, 1),
                }),
            ],
            clearing: vec![FuturesClearingSession {
                id: "loss".into(),
                at: 5_u64.into(),
                marks: vec![FuturesClearingMark {
                    perpetual: None,
                    instrument: future,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    available_at: 5_u64.into(),
                    price: Decimal::from(90),
                    formula,
                }],
            }],
        })
        .unwrap();
        let funded = module.stage(&module.initial, 2_u64.into()).unwrap();
        let reserved = module.stage(&funded, 3_u64.into()).unwrap();
        let opened = module.stage(&reserved, 4_u64.into()).unwrap();
        let rescued = module.stage(&opened, 5_u64.into()).unwrap();
        let collateral = rescued
            .orders
            .collateral(&rescued.projection, &module.book, 5_u64.into())
            .unwrap();
        assert_eq!(
            rescued.projection.balance(usd),
            Some(money(usd, 2).amount_nanos)
        );
        assert_eq!(collateral.cash, money(rub, 96));
        assert_eq!(collateral.fx_margin_credit, money(rub, 160));
        assert_eq!(collateral.maintenance_required().unwrap(), money(rub, 80));
        assert_eq!(
            collateral.cash_status(),
            FuturesCashMarginStatus::InitialDeficit
        );
        assert_eq!(
            rescued.projection.position("future").unwrap().quantity(),
            Decimal::from(2)
        );
        assert_eq!(rescued.margin_calls[0].fx_liquidation_fills, 1);
        assert_eq!(
            rescued.margin_calls[0].fx_liquidation_net_nanos,
            money(rub, 198).amount_nanos
        );
        let expired = module.stage(&rescued, 9_u64.into()).unwrap();
        assert_eq!(
            expired.projection.balance(usd),
            Some(money(usd, 2).amount_nanos)
        );
        assert_eq!(expired.margin_calls.last().unwrap().fx_liquidation_fills, 0);
    }

    #[rstest::rstest]
    fn mixed_fx_margin_credit_covers_only_derivative_margin_and_expires() {
        let venue = Venue::from("MOEX");
        let rub: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let future = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |currency, v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
            instrument: future,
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
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(120)),
                    maintenance_sell: Some(Decimal::from(140)),
                },
            },
        };
        let config = MixedReplayConfig {
            venue,
            dataset: "mixed-fx-margin".into(),
            opening: money(rub, 500),
            terms: vec![terms],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::EnableMarginControl(MixedMarginPolicy {
                    at: 2_u64.into(),
                    liquidate: false,
                }),
                MixedReplayAction::FxConversion(MixedFxConversion {
                    id: "buy".into(),
                    at: 2_u64.into(),
                    available_at: 2_u64.into(),
                    source_sha256: "a".repeat(64),
                    foreign: money(usd, 4),
                    rub_per_unit: Decimal::from(100),
                    commission: money(rub, 0),
                }),
                MixedReplayAction::FxMarginMark(FxMarginMark {
                    currency: usd,
                    source_sha256: "b".repeat(64),
                    observed_at: 2_u64.into(),
                    available_at: 2_u64.into(),
                    valid_until: 5_u64.into(),
                    rub_per_unit: Decimal::from(100),
                    accepted_fraction: Decimal::new(8, 1),
                }),
                MixedReplayAction::Reserve(FuturesOrderIntent {
                    id: "future".into(),
                    position_id: "future".into(),
                    instrument: future,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    formula,
                    side: Side::Buy,
                    quantity: Decimal::from(2),
                    limit: Decimal::from(100),
                    fee_bound: money(rub, 2),
                    at: 3_u64.into(),
                    expires_at: 9_u64.into(),
                }),
            ],
        };
        let module = DatedMixedModule::new(config.clone()).unwrap();
        let funded = module.stage(&module.initial, 2_u64.into()).unwrap();
        let reserved = module.stage(&funded, 3_u64.into()).unwrap();
        let collateral = reserved
            .orders
            .collateral(&reserved.projection, &module.book, 3_u64.into())
            .unwrap();
        assert_eq!(collateral.cash, money(rub, 100));
        assert_eq!(collateral.fx_margin_credit, money(rub, 320));
        assert_eq!(collateral.eligible_order_margin, money(rub, 300));
        assert_eq!(collateral.required, money(rub, 2));
        assert_eq!(collateral.available().unwrap(), money(rub, 98));
        assert_eq!(module.next_boundary(&reserved), Some(5_u64.into()));
        let stale = module.stage(&reserved, 5_u64.into()).unwrap();
        assert!(stale.orders.order("future").is_none());
        assert_eq!(
            stale.projection.balance(usd),
            Some(money(usd, 4).amount_nanos)
        );
        assert_eq!(
            stale.margin_calls[0].before_required_nanos,
            money(rub, 302).amount_nanos
        );
        assert_eq!(stale.margin_calls[0].after_required_nanos, 0);

        // The FX haircut covers margin, but cannot fund a cash withdrawal
        // out of the remaining two rubles reserved for the order fee.
        for extra in [0_i128, 1] {
            let mut scheduled = config.clone();
            scheduled
                .actions
                .push(MixedReplayAction::CashAdjustment(DatedCashAdjustment {
                    event_id: "withdraw".into(),
                    source_sha256: "c".repeat(64),
                    effective_at: 4_u64.into(),
                    available_at: 1_u64.into(),
                    reason: CashReason::Transfer,
                    amount: ExactMoney {
                        currency: rub,
                        amount_nanos: -98_000_000_000 - extra,
                    },
                }));
            let replay = DatedMixedModule::new(scheduled).unwrap();
            let result = replay.stage(&reserved, 4_u64.into());
            if extra == 0 {
                let ledger = result.unwrap();
                assert_eq!(ledger.projection.balance(rub), Some(2_000_000_000));
                assert_eq!(
                    ledger
                        .projection
                        .net_transfers_at(rub, 4_u64.into())
                        .unwrap(),
                    Some(-98_000_000_000)
                );
                assert!(ledger.orders.order("future").is_some());
            } else {
                assert!(result.is_err());
                assert_eq!(reserved.projection.balance(rub), Some(100_000_000_000));
                assert_eq!(
                    reserved
                        .projection
                        .net_transfers_at(rub, 4_u64.into())
                        .unwrap(),
                    None
                );
            }
        }
    }

    #[rstest::rstest]
    fn mixed_fx_conversion_is_atomic_and_does_not_invent_external_cash() {
        let venue = Venue::from("MOEX");
        let rub: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let money = |currency, v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let fx = |id: &str, at: u64, quantity: i128, rate: i64, fee: i128| {
            MixedReplayAction::FxConversion(MixedFxConversion {
                id: id.into(),
                at: at.into(),
                available_at: at.into(),
                source_sha256: "a".repeat(64),
                foreign: money(usd, quantity),
                rub_per_unit: Decimal::from(rate),
                commission: money(rub, fee),
            })
        };
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue,
            dataset: "mixed-fx".into(),
            opening: money(rub, 1000),
            terms: vec![],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                fx("buy", 2, 5, 90, 2),
                fx("sell", 3, -2, 100, 1),
                fx("oversell", 4, -4, 100, 0),
            ],
        })
        .unwrap();
        let bought = module.stage(&module.initial, 2_u64.into()).unwrap();
        assert_eq!(
            bought.projection.balance(rub),
            Some(money(rub, 548).amount_nanos)
        );
        assert_eq!(
            bought.projection.balance(usd),
            Some(money(usd, 5).amount_nanos)
        );
        let sold = module.stage(&bought, 3_u64.into()).unwrap();
        assert_eq!(
            sold.projection.balance(rub),
            Some(money(rub, 747).amount_nanos)
        );
        assert_eq!(
            sold.projection.balance(usd),
            Some(money(usd, 3).amount_nanos)
        );
        assert_eq!(sold.projection.revision(), 2);
        assert!(module.stage(&sold, 4_u64.into()).is_err());
        assert_eq!(
            sold.projection.balance(rub),
            Some(money(rub, 747).amount_nanos)
        );
        assert_eq!(
            sold.projection.balance(usd),
            Some(money(usd, 3).amount_nanos)
        );
        let sample = value_account(
            &sold.projection,
            &sold.orders,
            &module.book,
            module.account,
            rub,
            &[MixedMark::Fx(FuturesFxMark {
                currency: usd,
                source_sha256: "b".repeat(64),
                observed_at: 3_u64.into(),
                available_at: 3_u64.into(),
                rub_per_unit: Decimal::from(100),
            })],
            3_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(sample.equity_nanos, money(rub, 1047).amount_nanos);
        assert_eq!(sample.fx_cash_pnl_nanos, money(rub, 47).amount_nanos);
        assert_eq!(
            sample.realized_nanos + sample.unrealized_nanos + sample.fx_cash_pnl_nanos,
            sample.equity_nanos - money(rub, 1000).amount_nanos
        );
        assert_eq!(sample.collateral.available().unwrap(), money(rub, 747));
    }

    #[rstest::rstest]
    fn mixed_currency_delivery_and_fx_valuation_do_not_create_rub_collateral() {
        use nautilus_model::financial::{
            DeliveryConvention, DeliveryTarget, PhysicalDelivery, SettlementMode, TerminalContract,
        };
        use nautilus_portfolio::futures::FuturesFxMark;
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let instrument = InstrumentId::from("FXFUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let scope = FinancialScope {
            dataset: "mixed-fx-delivery".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let terms = DatedTerms {
            id: "future".into(),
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
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(120)),
                    maintenance_sell: Some(Decimal::from(140)),
                },
            },
        };
        let order = FuturesOrderIntent {
            id: "order".into(),
            position_id: "future".into(),
            instrument,
            terms_id: "future".into(),
            source_sha256: "a".repeat(64),
            formula,
            side: Side::Buy,
            quantity: Decimal::ONE,
            limit: Decimal::from(100),
            fee_bound: money(0),
            at: 2_u64.into(),
            expires_at: 4_u64.into(),
        };
        let fill = FinancialEvent {
            scope: scope.clone(),
            event_id: "fill".into(),
            source_sha256: "b".repeat(64),
            effective_at: 3_u64.into(),
            available_at: 3_u64.into(),
            sequence: 1,
            expected_revision: 0,
            action: FinancialAction::Fill {
                position_id: "future".into(),
                instrument,
                terms_id: "future".into(),
                treatment: PositionTreatment::Futures(formula),
                trade_id: "trade".into(),
                delta: Decimal::ONE,
                price: Decimal::from(100),
                accrued_per_bond: None,
                commission: money(0),
            },
        };
        let delivery = MixedDerivativeSettlement {
            at: 5_u64.into(),
            available_at: 5_u64.into(),
            source_sha256: "a".repeat(64),
            instruction: TerminalSettlement {
                position_id: "future".into(),
                instrument,
                terms_id: "future".into(),
                authorization_id: "currency-delivery".into(),
                settlement_at: 5_u64.into(),
                mode: SettlementMode::Currency(usd),
                settlement_fee_per_contract: Decimal::ONE,
                contract: TerminalContract::Future {
                    expiry: 5_u64.into(),
                    settlement_price: Decimal::from(120),
                },
                delivery: Some(PhysicalDelivery {
                    target: DeliveryTarget::Currency { currency: usd },
                    convention: DeliveryConvention::StrikeBasis,
                    units_per_contract: Decimal::from(2),
                    basis_price: Decimal::from(90),
                    underlying_point_value: Decimal::ONE,
                }),
            },
        };
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue,
            dataset: scope.dataset,
            opening: money(1000),
            terms: vec![terms],
            actions: vec![
                MixedReplayAction::Reserve(order),
                MixedReplayAction::Execute {
                    order_id: "order".into(),
                    event: fill,
                    partial: false,
                },
                MixedReplayAction::SettleDerivative(delivery),
            ],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
        })
        .unwrap();
        assert_eq!(
            module.starting_balances().unwrap(),
            vec![Money::from("1000 RUB"), Money::zero(usd)]
        );
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let opened = module.stage(&reserved, 3_u64.into()).unwrap();
        let delivered = module.stage(&opened, 5_u64.into()).unwrap();
        assert_eq!(
            delivered.projection.balance(currency),
            Some(money(1019).amount_nanos)
        );
        assert_eq!(delivered.projection.balance(usd), Some(2_000_000_000));
        let fx = |at: u64, rate: i64| {
            MixedMark::Fx(FuturesFxMark {
                currency: usd,
                source_sha256: "c".repeat(64),
                observed_at: at.into(),
                available_at: at.into(),
                rub_per_unit: Decimal::from(rate),
            })
        };
        let value = |marks: &[MixedMark], at: u64| {
            value_account(
                &delivered.projection,
                &delivered.orders,
                &module.book,
                module.account,
                currency,
                marks,
                at.into(),
                0,
            )
        };
        assert!(value(&[], 5).is_err());
        assert!(value(&[fx(4, 90)], 5).is_err());
        let first = value(&[fx(5, 90)], 5).unwrap();
        let second = value(&[fx(6, 100)], 6).unwrap();
        assert_eq!(first.foreign_cash_value_nanos, money(180).amount_nanos);
        assert_eq!(first.equity_nanos, money(1199).amount_nanos);
        assert_eq!(second.equity_nanos, money(1219).amount_nanos);
        assert_eq!(first.fx_cash_pnl_nanos, 0);
        assert_eq!(second.fx_cash_pnl_nanos, money(20).amount_nanos);
        for snapshot in [&first, &second] {
            assert_eq!(
                snapshot.realized_nanos + snapshot.unrealized_nanos + snapshot.fx_cash_pnl_nanos,
                snapshot.equity_nanos - money(1000).amount_nanos
            );
        }
        assert_eq!(second.collateral.available().unwrap(), money(1019));
    }

    #[rstest::rstest]
    fn mixed_bond_principal_amortizes_basis_and_retires_redeemed_title() {
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("BOND.MOEX");
        let scope = FinancialScope {
            dataset: "mixed-principal".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let term =
            |id: &str, from: u64, nominal: i64, previous: Option<&str>, source: &str| DatedTerms {
                id: id.into(),
                instrument,
                effective_from: from.into(),
                effective_to: None,
                available_at: from.into(),
                source_sha256: source.repeat(64),
                supersedes: previous.map(str::to_owned),
                money: MoneyTerms {
                    currency,
                    lot_size: Decimal::ONE,
                    quantity_increment: Decimal::ONE,
                    price_increment: Decimal::ONE,
                    quotation: QuoteConvention::CleanPercent {
                        nominal: Decimal::from(nominal),
                        nominal_currency: currency,
                        nominal_fx: None,
                    },
                    margin: MarginRates::default(),
                },
            };
        let fill = FinancialEvent {
            scope: scope.clone(),
            event_id: "settled".into(),
            source_sha256: "d".repeat(64),
            effective_at: 4_u64.into(),
            available_at: 4_u64.into(),
            sequence: 1,
            expected_revision: 0,
            action: FinancialAction::SettledBondFill {
                position_id: "bond".into(),
                trade_id: "trade".into(),
                quote: MixedBondSettlementEvidence {
                    instrument,
                    terms_id: "before".into(),
                    trade_at: 3_u64.into(),
                    settlement_at: 4_u64.into(),
                    available_at: 3_u64.into(),
                    accrual_source_sha256: "d".repeat(64),
                    accrued_per_bond: Decimal::ZERO,
                }
                .quote(Decimal::from(90)),
                delta: Decimal::from(2),
                commission: money(1),
            },
        };
        let principal = |id: &str, previous: &str, at: u64, source: &str, paid: i128| {
            MixedReplayAction::BondPrincipal(ScheduledBondPrincipal {
                action_id: id.into(),
                instrument,
                previous_terms_id: previous.into(),
                terms_id: id.into(),
                effective_at: at.into(),
                available_at: at.into(),
                source_sha256: source.repeat(64),
                payments: vec![("bond".into(), money(paid))],
            })
        };
        let config = MixedReplayConfig {
            venue,
            dataset: scope.dataset.clone(),
            opening: money(500),
            terms: vec![
                term("before", 1, 100, None, "a"),
                term("amortized", 6, 60, Some("before"), "b"),
                term("redeemed", 8, 0, Some("amortized"), "c"),
            ],
            actions: vec![
                MixedReplayAction::Financial(fill),
                principal("amortized", "before", 6, "b", 80),
                principal("redeemed", "amortized", 8, "c", 120),
            ],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
        };
        let second = AccountId::from("MOEX-002");
        let MixedReplayAction::Financial(mut other_fill) = config.actions[0].clone() else {
            unreachable!()
        };
        other_fill.scope.account = second.to_string();
        let mut other = FinancialProjection::new(
            other_fill.scope.clone(),
            CashAuthority::Calculated,
            vec![config.opening],
        )
        .unwrap();
        other
            .apply(&TermsBook::new(config.terms.clone()).unwrap(), other_fill)
            .unwrap();
        let module = DatedMixedModule::new(config.clone()).unwrap();
        let bought = module.stage(&module.initial, 4_u64.into()).unwrap();
        assert_eq!(
            bought.projection.balance(currency),
            Some(money(319).amount_nanos)
        );
        let amortized = module.stage(&bought, 6_u64.into()).unwrap();
        let position = amortized.projection.position("bond").unwrap();
        assert_eq!(position.quantity(), Decimal::from(2));
        assert_eq!(position.clean_basis(), money(108).amount_nanos);
        assert_eq!(position.realized(currency), money(7).amount_nanos);
        assert_eq!(
            amortized.projection.balance(currency),
            Some(money(399).amount_nanos)
        );
        let redeemed = module.stage(&amortized, 8_u64.into()).unwrap();
        let position = redeemed.projection.position("bond").unwrap();
        assert_eq!(position.quantity(), Decimal::ZERO);
        assert_eq!(position.clean_basis(), 0);
        assert_eq!(position.realized(currency), money(19).amount_nanos);
        assert_eq!(
            redeemed.projection.balance(currency),
            Some(money(519).amount_nanos)
        );
        let portfolio = position_portfolio(module.account, 8);
        portfolio
            .sync_mixed_positions(module.account, &amortized.projection)
            .unwrap();
        assert_eq!(portfolio.net_position(&instrument), Decimal::from(2));
        portfolio
            .sync_mixed_positions(module.account, &redeemed.projection)
            .unwrap();
        assert!(portfolio.is_net_flat(&instrument));
        assert!(
            portfolio
                .sync_mixed_positions(module.account, &amortized.projection)
                .is_err()
        );
        assert!(portfolio.is_completely_net_flat());
        let combined = position_portfolio(module.account, 8);
        combined.register_bond_position_account(second).unwrap();
        combined.sync_mixed_positions(second, &other).unwrap();
        combined
            .sync_mixed_positions(module.account, &amortized.projection)
            .unwrap();
        assert_eq!(combined.net_position(&instrument), Decimal::from(4));
        combined
            .sync_mixed_positions(module.account, &redeemed.projection)
            .unwrap();
        assert_eq!(
            combined.available_bond_quantity(&instrument, &module.account),
            Some(Decimal::ZERO)
        );
        assert_eq!(
            combined.available_bond_quantity(&instrument, &second),
            Some(Decimal::from(2))
        );
        assert_eq!(combined.net_position(&instrument), Decimal::from(2));
        assert_eq!(
            combined
                .net_position_for_account(&instrument, Some(&second))
                .unwrap(),
            Decimal::from(2)
        );
        assert!(
            combined
                .is_completely_net_flat_for_account(Some(&module.account))
                .unwrap()
        );
        assert!(!combined.is_completely_net_flat_for_account(None).unwrap());
        assert!(redeemed.expired.contains(&instrument));
        let repeated = module.stage(&amortized, 8_u64.into()).unwrap();
        assert_eq!(
            redeemed.projection.committed_events(),
            repeated.projection.committed_events()
        );

        // A foreign principal releases historical cost proportionally. The
        // payment inventory supplies actual RUB cash independently of FX.
        let mut foreign = config.clone();

        for (terms, (end, nominal, rate)) in
            foreign
                .terms
                .iter_mut()
                .zip([(6_u64, 100, 100), (8, 60, 110), (9, 0, 120)])
        {
            terms.effective_to = Some(end.into());
            terms.money.quotation = QuoteConvention::CleanPercent {
                nominal: Decimal::new(nominal, 2),
                nominal_currency: Currency::USD(),
                nominal_fx: Some(Decimal::from(rate)),
            };
        }
        let foreign = DatedMixedModule::new(foreign).unwrap();
        let bought_fx = foreign.stage(&foreign.initial, 4_u64.into()).unwrap();
        let partial_fx = foreign.stage(&bought_fx, 6_u64.into()).unwrap();
        let redeemed_fx = foreign.stage(&partial_fx, 8_u64.into()).unwrap();
        assert_eq!(
            partial_fx
                .projection
                .position("bond")
                .unwrap()
                .clean_basis(),
            money(108).amount_nanos
        );
        assert_eq!(
            redeemed_fx.projection.balance(currency),
            Some(money(519).amount_nanos)
        );
        assert!(redeemed_fx.expired.contains(&instrument));

        // Both nominal transitions may precede cash settlement. No payable
        // amount is available as trading collateral before its due boundary.
        let mut deferred = config.clone();
        for action in &mut deferred.actions {
            if let MixedReplayAction::BondPrincipal(principal) = action {
                let payment = MixedCorporatePayment {
                    at: if principal.effective_at == UnixNanos::from(6_u64) {
                        9_u64.into()
                    } else {
                        10_u64.into()
                    },
                    source_sha256: "f".repeat(64),
                    manual_resolution: false,
                };
                *action = MixedReplayAction::DeferredBondPrincipal {
                    principal: principal.clone(),
                    payment,
                };
            }
        }
        let module = DatedMixedModule::new(deferred.clone()).unwrap();
        let bought = module.stage(&module.initial, 4_u64.into()).unwrap();
        let amortized = module.stage(&bought, 6_u64.into()).unwrap();
        assert_eq!(
            amortized.projection.balance(currency),
            Some(money(319).amount_nanos)
        );
        assert_eq!(
            amortized.projection.position("bond").unwrap().clean_basis(),
            money(108).amount_nanos
        );
        assert_eq!(amortized.projection.corporate_receivables().count(), 1);
        let redeemed = module.stage(&amortized, 8_u64.into()).unwrap();
        assert!(redeemed.expired.contains(&instrument));
        assert_eq!(
            redeemed.projection.position("bond").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(
            redeemed.projection.balance(currency),
            Some(money(319).amount_nanos)
        );
        assert_eq!(redeemed.projection.corporate_receivables().count(), 2);
        let value = |ledger: &Ledger, at: u64| {
            value_account(
                &ledger.projection,
                &ledger.orders,
                &module.book,
                module.account,
                currency,
                &[],
                at.into(),
                0,
            )
            .unwrap()
        };
        let before = value(&redeemed, 8);
        assert_eq!(before.equity_nanos, money(519).amount_nanos);
        assert_eq!(before.collateral.cash, money(319));
        assert_eq!(before.corporate_receivables_nanos, money(200).amount_nanos);
        let partial = module.stage(&redeemed, 9_u64.into()).unwrap();
        let interim = value(&partial, 9);
        assert_eq!(interim.equity_nanos, before.equity_nanos);
        assert_eq!(interim.collateral.cash, money(399));
        assert_eq!(interim.corporate_receivables_nanos, money(120).amount_nanos);
        let paid = module.stage(&partial, 10_u64.into()).unwrap();
        let after = value(&paid, 10);
        assert_eq!(after.equity_nanos, before.equity_nanos);
        assert_eq!(after.collateral.cash, money(519));
        assert_eq!(after.corporate_receivables_nanos, 0);
        assert_eq!(after.realized_nanos, before.realized_nanos);
        assert!(paid.projection.next_corporate_deadline().is_none());
        let repeated = module.stage(&partial, 10_u64.into()).unwrap();
        assert_eq!(
            paid.projection.committed_events(),
            repeated.projection.committed_events()
        );
        // Independently observed installment, extension and ultimate default:
        // the first obligation pays 30 of 80, extends 50, then pays 20 and
        // writes off 30. The second principal obligation settles in full.
        let mut distressed = deferred.clone();
        if let MixedReplayAction::DeferredBondPrincipal { payment, .. } = &mut distressed.actions[1]
        {
            payment.manual_resolution = true;
        }
        let origin = MixedCorporateOrigin::Principal {
            action_id: "amortized".into(),
            position_id: "bond".into(),
            at: 6_u64.into(),
        };
        let resolution = |at: u64, paid: i128, loss: i128, next: Option<u64>| {
            MixedReplayAction::CorporateResolution(MixedCorporateResolution {
                origin: origin.clone(),
                at: at.into(),
                source_sha256: "e".repeat(64),
                paid: money(paid),
                written_off: money(loss),
                next_payment_at: next.map(UnixNanos::from),
            })
        };
        distressed.actions.push(resolution(9, 30, 0, Some(11)));
        distressed.actions.push(resolution(11, 0, 0, Some(12)));
        distressed.actions.push(resolution(12, 20, 30, None));
        let module = DatedMixedModule::new(distressed.clone()).unwrap();
        let bought = module.stage(&module.initial, 4_u64.into()).unwrap();
        let amortized = module.stage(&bought, 6_u64.into()).unwrap();
        let redeemed = module.stage(&amortized, 8_u64.into()).unwrap();
        let partial = module.stage(&redeemed, 9_u64.into()).unwrap();
        assert_eq!(
            partial.projection.balance(currency),
            Some(money(349).amount_nanos)
        );
        let paid = module.stage(&partial, 10_u64.into()).unwrap();
        let extended = module.stage(&paid, 11_u64.into()).unwrap();
        assert_eq!(
            extended.projection.balance(currency),
            Some(money(469).amount_nanos)
        );
        assert_eq!(
            extended.projection.next_corporate_deadline(),
            Some(12_u64.into())
        );
        let before = value_account(
            &extended.projection,
            &extended.orders,
            &module.book,
            module.account,
            currency,
            &[],
            11_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(before.equity_nanos, money(519).amount_nanos);
        let final_state = module.stage(&extended, 12_u64.into()).unwrap();
        let after = value_account(
            &final_state.projection,
            &final_state.orders,
            &module.book,
            module.account,
            currency,
            &[],
            12_u64.into(),
            0,
        )
        .unwrap();
        assert_eq!(after.collateral.cash, money(489));
        assert_eq!(after.equity_nanos, money(489).amount_nanos);
        assert_eq!(after.corporate_losses_nanos, money(30).amount_nanos);
        assert_eq!(after.realized_nanos, money(-11).amount_nanos);
        assert_eq!(after.corporate_receivables_nanos, 0);
        let repeated = module.stage(&extended, 12_u64.into()).unwrap();
        assert_eq!(
            final_state.projection.committed_events(),
            repeated.projection.committed_events()
        );

        if let Some(MixedReplayAction::CorporateResolution(last)) = distressed.actions.last_mut() {
            last.written_off = money(31);
        }
        let module = DatedMixedModule::new(distressed).unwrap();
        let bought = module.stage(&module.initial, 4_u64.into()).unwrap();
        let amortized = module.stage(&bought, 6_u64.into()).unwrap();
        let redeemed = module.stage(&amortized, 8_u64.into()).unwrap();
        let partial = module.stage(&redeemed, 9_u64.into()).unwrap();
        let paid = module.stage(&partial, 10_u64.into()).unwrap();
        let extended = module.stage(&paid, 11_u64.into()).unwrap();
        assert!(module.stage(&extended, 12_u64.into()).is_err());
        assert_eq!(
            extended.projection.balance(currency),
            Some(money(469).amount_nanos)
        );
        assert_eq!(
            extended
                .projection
                .corporate_receivables()
                .next()
                .unwrap()
                .1,
            money(50)
        );

        if let MixedReplayAction::DeferredBondPrincipal { principal, payment } =
            &mut deferred.actions[1]
        {
            payment.at = principal.effective_at;
        }
        assert!(DatedMixedModule::new(deferred).is_err());

        // An accepted offer buys only the selected quantity; other securities
        // retain their original terms and can later receive principal.
        let mut tender = config.clone();
        let offer = MixedBondBuyback {
            offer_id: "issuer-offer".into(),
            instrument,
            terms_id: "before".into(),
            position_id: "bond".into(),
            published_at: 2_u64.into(),
            accepted_at: 4_u64.into(),
            acceptance_deadline: 4_u64.into(),
            acceptance_source_sha256: "e".repeat(64),
            settlement_at: 5_u64.into(),
            available_at: 5_u64.into(),
            source_sha256: "f".repeat(64),
            quantity: Decimal::ONE,
            paid: money(95),
            commission: money(1),
        };
        tender
            .actions
            .push(MixedReplayAction::BondBuyback(offer.clone()));
        if let MixedReplayAction::BondPrincipal(principal) = &mut tender.actions[1] {
            principal.payments[0].1 = money(40);
        }

        if let MixedReplayAction::BondPrincipal(principal) = &mut tender.actions[2] {
            principal.payments[0].1 = money(60);
        }
        let mut invalid = tender.clone();
        invalid
            .actions
            .push(MixedReplayAction::BondBuyback(offer.clone()));
        assert!(DatedMixedModule::new(invalid).is_err());
        let mut late = tender.clone();
        if let Some(MixedReplayAction::BondBuyback(offer)) = late.actions.last_mut() {
            offer.accepted_at = 5_u64.into();
        }
        assert!(DatedMixedModule::new(late).is_err());
        let module = DatedMixedModule::new(tender.clone()).unwrap();
        let bought = module.stage(&module.initial, 4_u64.into()).unwrap();
        assert_eq!(
            bought.projection.reserved_buyback_title("bond"),
            Decimal::ONE
        );
        assert_eq!(
            bought.projection.balance(currency),
            Some(money(319).amount_nanos)
        );
        let accepted = module.stage(&bought, 5_u64.into()).unwrap();
        assert_eq!(
            accepted.projection.reserved_buyback_title("bond"),
            Decimal::ZERO
        );
        let position = accepted.projection.position("bond").unwrap();
        assert_eq!(position.quantity(), Decimal::ONE);
        assert_eq!(position.clean_basis(), money(90).amount_nanos);
        assert_eq!(position.realized(currency), money(3).amount_nanos);
        assert_eq!(
            accepted.projection.balance(currency),
            Some(money(413).amount_nanos)
        );
        assert!(!accepted.expired.contains(&instrument));
        let amortized = module.stage(&accepted, 6_u64.into()).unwrap();
        let redeemed = module.stage(&amortized, 8_u64.into()).unwrap();
        assert_eq!(
            redeemed.projection.balance(currency),
            Some(money(513).amount_nanos)
        );
        assert_eq!(
            redeemed.projection.position("bond").unwrap().quantity(),
            Decimal::ZERO
        );
        let replayed = module.stage(&bought, 5_u64.into()).unwrap();
        assert_eq!(
            accepted.projection.committed_events(),
            replayed.projection.committed_events()
        );

        if let Some(MixedReplayAction::BondBuyback(offer)) = tender.actions.last_mut() {
            offer.quantity = Decimal::from(3);
        }
        let module = DatedMixedModule::new(tender).unwrap();
        assert!(module.stage(&module.initial, 4_u64.into()).is_err());
        assert_eq!(
            module.initial.projection.balance(currency),
            Some(money(500).amount_nanos)
        );
        assert!(module.initial.projection.position("bond").is_none());

        // An accepted tender locks one of two bonds. A market sale can use
        // only the other bond, with settlement strictly before the tender.
        let mut residual = config.clone();
        residual.actions.truncate(1);
        residual
            .actions
            .push(MixedReplayAction::BondBuyback(MixedBondBuyback {
                settlement_at: 10_u64.into(),
                available_at: 10_u64.into(),
                ..offer
            }));
        let sale = |qty: i64, settlement: u64| FinancialEvent {
            scope: scope.clone(),
            event_id: "free-sale".into(),
            source_sha256: "d".repeat(64),
            effective_at: 6_u64.into(),
            available_at: 6_u64.into(),
            sequence: 3,
            expected_revision: 2,
            action: FinancialAction::ReserveBondFill {
                position_id: "bond".into(),
                trade_id: "free-sale-trade".into(),
                quote: MixedBondSettlementEvidence {
                    instrument,
                    terms_id: "before".into(),
                    trade_at: 6_u64.into(),
                    settlement_at: settlement.into(),
                    available_at: 6_u64.into(),
                    accrual_source_sha256: "d".repeat(64),
                    accrued_per_bond: Decimal::ZERO,
                }
                .quote(Decimal::from(90)),
                delta: -Decimal::from(qty),
                commission: money(1),
            },
        };
        residual.terms.truncate(1);
        let mut crossed = residual.clone();
        crossed
            .actions
            .push(MixedReplayAction::Financial(sale(1, 10)));
        let module = DatedMixedModule::new(crossed).unwrap();
        let accepted = module.stage(&module.initial, 4_u64.into()).unwrap();
        assert_eq!(
            accepted.projection.untendered_bond_title("bond").unwrap(),
            Decimal::ONE
        );
        assert!(module.stage(&accepted, 6_u64.into()).is_err());
        let mut oversold = residual.clone();
        oversold
            .actions
            .push(MixedReplayAction::Financial(sale(2, 8)));
        let module = DatedMixedModule::new(oversold).unwrap();
        let accepted = module.stage(&module.initial, 4_u64.into()).unwrap();
        assert!(module.stage(&accepted, 6_u64.into()).is_err());
        assert_eq!(
            accepted.projection.balance(currency),
            Some(money(319).amount_nanos)
        );
        let reserve = sale(1, 8);
        let FinancialAction::ReserveBondFill {
            position_id,
            trade_id,
            quote,
            delta,
            commission,
        } = &reserve.action
        else {
            unreachable!()
        };
        residual
            .actions
            .push(MixedReplayAction::Financial(FinancialEvent {
                scope: scope.clone(),
                event_id: "free-sale-settlement".into(),
                source_sha256: "d".repeat(64),
                effective_at: 8_u64.into(),
                available_at: 8_u64.into(),
                sequence: 4,
                expected_revision: 3,
                action: FinancialAction::SettledBondFill {
                    position_id: position_id.clone(),
                    trade_id: trade_id.clone(),
                    quote: quote.clone(),
                    delta: *delta,
                    commission: *commission,
                },
            }));
        residual.actions.push(MixedReplayAction::Financial(reserve));
        let module = DatedMixedModule::new(residual).unwrap();
        let accepted = module.stage(&module.initial, 4_u64.into()).unwrap();
        let reserved = module.stage(&accepted, 6_u64.into()).unwrap();
        assert_eq!(
            reserved.projection.balance(currency),
            Some(money(319).amount_nanos)
        );
        assert_eq!(
            reserved.projection.reserved_buyback_title("bond"),
            Decimal::ONE
        );
        assert_eq!(
            accepted.projection.available_bond_title("bond").unwrap(),
            Decimal::ONE
        );
        assert_eq!(
            reserved.projection.available_bond_title("bond").unwrap(),
            Decimal::ZERO
        );
        // The issuer and the unsettled sale have claimed all title. No depth is needed.
        let depth = BondReplayDepth::new(instrument);
        assert!(
            preview_cash_futures_liquidation(
                depth.book(),
                &reserved.projection,
                &module.book,
                "bond",
                6_u64.into(),
                1
            )
            .unwrap()
            .is_none()
        );
        let sold = module.stage(&reserved, 8_u64.into()).unwrap();
        assert_eq!(
            sold.projection.balance(currency),
            Some(money(408).amount_nanos)
        );
        assert_eq!(
            sold.projection.position("bond").unwrap().quantity(),
            Decimal::ONE
        );
        assert_eq!(
            sold.projection.untendered_bond_title("bond").unwrap(),
            Decimal::ZERO
        );
        let settled = module.stage(&sold, 10_u64.into()).unwrap();
        assert_eq!(
            settled.projection.balance(currency),
            Some(money(502).amount_nanos)
        );
        assert_eq!(
            settled.projection.position("bond").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(
            settled.projection.reserved_buyback_title("bond"),
            Decimal::ZERO
        );

        // Coupon title is derived from the settled fill, not from caller-
        // asserted inventory. Payment survives final principal redemption.
        let mut with_coupon = config.clone();
        with_coupon
            .terms
            .push(term("ex", 5, 100, Some("before"), "e"));
        with_coupon
            .terms
            .iter_mut()
            .find(|t| t.id == "amortized")
            .unwrap()
            .supersedes = Some("ex".into());

        if let MixedReplayAction::Financial(event) = &mut with_coupon.actions[0]
            && let FinancialAction::SettledBondFill { quote, .. } = &mut event.action
        {
            quote.accrued_per_bond = Decimal::from(5);
        }

        if let MixedReplayAction::BondPrincipal(principal) = &mut with_coupon.actions[1] {
            principal.previous_terms_id = "ex".into();
        }
        let coupon = super::super::dated_bond_settlement::ScheduledBondCoupon {
            source_sha256: "e".repeat(64),
            available_at: 5_u64.into(),
            entitlement: Entitlement {
                claim_id: "coupon".into(),
                instrument,
                kind: RightKind::Coupon,
                terms_id: "ex".into(),
                attached_terms_id: Some("before".into()),
                accrual: Some(CouponAccrual {
                    date: "2026-12-09".parse().unwrap(),
                    attached_per_unit: Decimal::from(10),
                    ex_per_unit: Decimal::ZERO,
                }),
                record_at: 5_u64.into(),
                ex_at: 5_u64.into(),
                payment_at: 9_u64.into(),
                title_complete_through: 5_u64.into(),
                calendar_id: "bond-calendar".into(),
                titles: vec![],
                amount_per_unit: Some(Decimal::from(10)),
                unavailable_reason: None,
                funding: vec![],
            },
        };
        with_coupon
            .actions
            .push(MixedReplayAction::BondCoupon(coupon.clone()));
        let mut duplicate = with_coupon.clone();
        duplicate
            .actions
            .push(MixedReplayAction::BondCoupon(coupon));
        assert!(DatedMixedModule::new(duplicate).is_err());
        let module = DatedMixedModule::new(with_coupon).unwrap();
        let bought = module.stage(&module.initial, 4_u64.into()).unwrap();
        assert_eq!(
            bought.projection.balance(currency),
            Some(money(309).amount_nanos)
        );
        let detached = module.stage(&bought, 5_u64.into()).unwrap();
        let claim = detached.projection.claim("coupon").unwrap();
        assert_eq!(claim.quantity(), Decimal::from(2));
        assert_eq!(claim.original_basis(), money(10).amount_nanos);
        assert_eq!(claim.outstanding(), Some(money(20).amount_nanos));
        assert_eq!(
            detached
                .projection
                .position("bond")
                .unwrap()
                .accrued_basis(),
            0
        );
        assert_eq!(
            detached.projection.balance(currency),
            Some(money(309).amount_nanos)
        );
        let amortized = module.stage(&detached, 6_u64.into()).unwrap();
        let redeemed = module.stage(&amortized, 8_u64.into()).unwrap();
        assert_eq!(
            redeemed.projection.balance(currency),
            Some(money(509).amount_nanos)
        );
        assert_eq!(
            redeemed.projection.position("bond").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(
            redeemed.projection.claim("coupon").unwrap().outstanding(),
            Some(money(20).amount_nanos)
        );
        let paid = module.stage(&redeemed, 9_u64.into()).unwrap();
        assert_eq!(
            paid.projection.balance(currency),
            Some(money(529).amount_nanos)
        );
        assert_eq!(
            paid.projection.claim("coupon").unwrap().realized(),
            money(10).amount_nanos
        );
        assert!(paid.projection.claim("coupon").unwrap().settled());
        let repeated = module.stage(&redeemed, 9_u64.into()).unwrap();
        assert_eq!(
            paid.projection.committed_events(),
            repeated.projection.committed_events()
        );

        let mut incomplete = config;
        if let MixedReplayAction::BondPrincipal(principal) = &mut incomplete.actions[1] {
            principal.payments.clear();
        }
        let module = DatedMixedModule::new(incomplete).unwrap();
        let bought = module.stage(&module.initial, 4_u64.into()).unwrap();
        assert!(module.stage(&bought, 6_u64.into()).is_err());
        assert_eq!(
            bought.projection.position("bond").unwrap().clean_basis(),
            money(180).amount_nanos
        );
        assert_eq!(
            bought.projection.balance(currency),
            Some(money(319).amount_nanos)
        );
    }

    #[rstest::rstest]
    fn mixed_bond_liquidation_does_not_credit_cash_before_published_settlement(
        #[values(false, true)] window: bool,
    ) {
        use nautilus_model::{identifiers::Symbol, instruments::Bond};
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let bond_id = InstrumentId::from("BOND.MOEX");
        let future = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let scope = FinancialScope {
            dataset: "mixed-bond-liquidation".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let term = |id: &str, instrument, quotation, margin| DatedTerms {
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
        let terms = vec![
            term(
                "bond",
                bond_id,
                QuoteConvention::CleanPercent {
                    nominal: Decimal::from(100),
                    nominal_currency: currency,
                    nominal_fx: None,
                },
                MarginRates::default(),
            ),
            term(
                "future",
                future,
                QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(120)),
                    maintenance_sell: Some(Decimal::from(140)),
                },
            ),
        ];
        let book = TermsBook::new(terms.clone()).unwrap();
        let bond = Bond::new(
            bond_id,
            Symbol::from("BOND"),
            1_u64.into(),
            100_u64.into(),
            1_u64.into(),
            1_u64.into(),
            0,
            &book,
        )
        .unwrap();
        let evidence = |at: u64, settlement: u64| MixedBondSettlementEvidence {
            instrument: bond_id,
            terms_id: "bond".into(),
            trade_at: at.into(),
            settlement_at: settlement.into(),
            available_at: at.into(),
            accrual_source_sha256: "c".repeat(64),
            accrued_per_bond: Decimal::from(5),
        };
        let reserve = FinancialEvent {
            scope: scope.clone(),
            event_id: "buy-bond".into(),
            source_sha256: "d".repeat(64),
            effective_at: 2_u64.into(),
            available_at: 2_u64.into(),
            sequence: 1,
            expected_revision: 0,
            action: FinancialAction::ReserveBondOrder {
                order_id: "bond-order".into(),
                position_id: "bond".into(),
                bond,
                limit: evidence(2, 4).quote(Decimal::from(100)),
                delta: Decimal::ONE,
                fee_bound: money(1),
                expires_at: Some(4_u64.into()),
            },
        };
        let delta = |instrument, side, price: &str, quantity: u32, at: u64, seq: u64| {
            MixedReplayAction::MarketDelta(OrderBookDelta::new(
                instrument,
                BookAction::Add,
                BookOrder::new(side, Price::from(price), Quantity::from(quantity), seq),
                0,
                seq,
                at.into(),
                at.into(),
            ))
        };
        let mut actions = vec![MixedReplayAction::EnableMarginControl(MixedMarginPolicy {
            at: 2_u64.into(),
            liquidate: true,
        })];

        for instrument in [bond_id, future] {
            actions.push(MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                instrument,
                at: 2_u64.into(),
                fee_per_unit: money(1),
                source_sha256: "b".repeat(64),
                max_age_ns: 1,
            }));
        }
        actions.extend([
            MixedReplayAction::Financial(reserve),
            MixedReplayAction::BondSettlementEvidence(evidence(3, 4)),
            delta(bond_id, OrderSide::Sell, "90", 1, 3, 1),
            MixedReplayAction::Reserve(FuturesOrderIntent {
                id: "future-order".into(),
                position_id: "future".into(),
                instrument: future,
                terms_id: "future".into(),
                source_sha256: "a".repeat(64),
                formula,
                side: Side::Buy,
                quantity: Decimal::from(2),
                limit: Decimal::from(100),
                fee_bound: money(2),
                at: 4_u64.into(),
                expires_at: 9_u64.into(),
            }),
            delta(future, OrderSide::Sell, "100", 2, 5, 1),
            if window {
                MixedReplayAction::BondSettlementWindow {
                    evidence: evidence(5, 8),
                    end_exclusive: 8_u64.into(),
                }
            } else {
                MixedReplayAction::BondSettlementEvidence(evidence(6, 8))
            },
            delta(bond_id, OrderSide::Buy, "100", 1, 6, 2),
        ]);
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue,
            dataset: scope.dataset,
            opening: money(500),
            terms,
            actions,
            samples: vec![],
            max_mark_age_ns: 0,
            clearing: vec![FuturesClearingSession {
                id: "loss".into(),
                at: 6_u64.into(),
                marks: vec![FuturesClearingMark {
                    perpetual: None,
                    instrument: future,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    available_at: 6_u64.into(),
                    price: Decimal::from(90),
                    formula,
                }],
            }],
        })
        .unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let bought = module.stage(&reserved, 3_u64.into()).unwrap();
        let settled = module.stage(&bought, 4_u64.into()).unwrap();
        let opened = module.stage(&settled, 5_u64.into()).unwrap();
        assert_eq!(
            opened.projection.balance(currency),
            Some(money(402).amount_nanos)
        );
        let sold = module.stage(&opened, 6_u64.into()).unwrap();
        assert_eq!(
            sold.projection.balance(currency),
            Some(money(202).amount_nanos)
        );
        assert_eq!(
            sold.projection.position("bond").unwrap().quantity(),
            Decimal::ONE
        );
        assert_eq!(
            sold.projection.reserved_bond_cash(currency).unwrap(),
            money(1).amount_nanos
        );
        let sale = sold.projection.pending_bond_fills().next().unwrap();
        assert_eq!(sale.quote.trade_at.as_u64(), 6);
        assert_eq!(sale.quote.available_at.as_u64(), if window { 5 } else { 6 });
        assert_eq!(sold.margin_calls[0].deferred_bond_sales, 1);
        assert_eq!(
            sold.margin_calls[0].pending_bond_sale_net_nanos,
            money(104).amount_nanos
        );
        assert_eq!(
            sold.orders
                .collateral(&sold.projection, &module.book, 6_u64.into())
                .unwrap()
                .cash_status(),
            FuturesCashMarginStatus::MaintenanceDeficit
        );
        assert_eq!(module.next_boundary(&sold), Some(8_u64.into()));
        let recovered = module.stage(&sold, 8_u64.into()).unwrap();
        let portfolio = position_portfolio(module.account, 6);
        portfolio
            .sync_mixed_positions(module.account, &opened.projection)
            .unwrap();
        assert_eq!(portfolio.net_position(&bond_id), Decimal::ONE);
        assert!(
            portfolio
                .sync_mixed_positions(module.account, &recovered.projection)
                .is_err()
        );
        assert_eq!(portfolio.net_position(&bond_id), Decimal::ONE);
        portfolio
            .sync_mixed_positions(module.account, &sold.projection)
            .unwrap();
        assert!(portfolio.is_net_flat(&bond_id));
        assert_eq!(
            recovered.projection.balance(currency),
            Some(money(306).amount_nanos)
        );
        assert_eq!(
            recovered.projection.position("bond").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(
            recovered.projection.reserved_bond_cash(currency).unwrap(),
            0
        );
        assert_eq!(
            recovered
                .orders
                .collateral(&recovered.projection, &module.book, 8_u64.into())
                .unwrap()
                .cash_status(),
            FuturesCashMarginStatus::Funded
        );
    }

    #[rstest::rstest]
    fn mixed_automatic_bonds_require_visible_aci_and_settle_generated_trades(
        #[values(false, true)] window: bool,
    ) {
        use nautilus_model::{identifiers::Symbol, instruments::Bond};
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("BOND.MOEX");
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let scope = FinancialScope {
            dataset: "mixed-bond-auto".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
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
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(100),
                    nominal_currency: currency,
                    nominal_fx: None,
                },
                margin: MarginRates::default(),
            },
        };
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let bond = Bond::new(
            instrument,
            Symbol::from("BOND"),
            1_u64.into(),
            100_u64.into(),
            1_u64.into(),
            1_u64.into(),
            0,
            &book,
        )
        .unwrap();
        let evidence = |at: u64| MixedBondSettlementEvidence {
            instrument,
            terms_id: "bond".into(),
            trade_at: at.into(),
            settlement_at: 8_u64.into(),
            available_at: at.into(),
            accrual_source_sha256: "c".repeat(64),
            accrued_per_bond: Decimal::from(5),
        };
        let reserve = FinancialEvent {
            scope: scope.clone(),
            event_id: "reserve".into(),
            source_sha256: "d".repeat(64),
            effective_at: 2_u64.into(),
            available_at: 2_u64.into(),
            sequence: 1,
            expected_revision: 0,
            action: FinancialAction::ReserveBondOrder {
                order_id: "bond-order".into(),
                position_id: "bond-position".into(),
                bond,
                limit: evidence(2).quote(Decimal::from(100)),
                delta: Decimal::from(2),
                fee_bound: money(2),
                expires_at: Some(8_u64.into()),
            },
        };
        let delta = |seq: u64, price: &str, at: u64| {
            OrderBookDelta::new(
                instrument,
                BookAction::Add,
                BookOrder::new(OrderSide::Sell, Price::from(price), Quantity::from(1), seq),
                0,
                seq,
                at.into(),
                at.into(),
            )
        };
        let mut config = MixedReplayConfig {
            venue,
            dataset: scope.dataset,
            opening: money(500),
            terms: vec![terms],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                    instrument,
                    at: 2_u64.into(),
                    fee_per_unit: money(1),
                    source_sha256: "b".repeat(64),
                    max_age_ns: 1,
                }),
                MixedReplayAction::Financial(reserve),
                MixedReplayAction::MarketDelta(delta(1, "90", 3)),
                MixedReplayAction::BondSettlementEvidence(evidence(4)),
                MixedReplayAction::MarketDelta(delta(2, "95", 5)),
                MixedReplayAction::BondSettlementEvidence(evidence(5)),
            ],
        };

        if window {
            let publication = |end: u64| MixedReplayAction::BondSettlementWindow {
                evidence: evidence(4),
                end_exclusive: end.into(),
            };
            config
                .actions
                .retain(|a| !matches!(a, MixedReplayAction::BondSettlementEvidence(_)));

            for end in [3, 4, 9] {
                let mut invalid = config.clone();
                invalid.actions.push(publication(end));
                assert!(DatedMixedModule::new(invalid).is_err());
            }
            let mut late = config.clone();
            late.actions.push(MixedReplayAction::BondSettlementWindow {
                evidence: MixedBondSettlementEvidence {
                    available_at: 5_u64.into(),
                    ..evidence(4)
                },
                end_exclusive: 6_u64.into(),
            });
            assert!(DatedMixedModule::new(late).is_err());
            let mut expired = config.clone();
            expired.actions.push(publication(5));
            let closed = DatedMixedModule::new(expired).unwrap();
            let mut ledger = closed.initial.clone();
            for at in 2_u64..=5 {
                ledger = closed.stage(&ledger, at.into()).unwrap();
            }
            assert_eq!(
                ledger
                    .projection
                    .reserved_bond_order("bond-order")
                    .unwrap()
                    .delta,
                Decimal::ONE
            );
            config.actions.push(publication(6));

            for conflict in [
                MixedReplayAction::BondSettlementEvidence(evidence(5)),
                MixedReplayAction::BondSettlementWindow {
                    evidence: evidence(5),
                    end_exclusive: 7_u64.into(),
                },
            ] {
                let mut invalid = config.clone();
                invalid.actions.insert(0, conflict);
                assert!(DatedMixedModule::new(invalid).is_err());
            }
            let mut adjacent = config.clone();
            adjacent
                .actions
                .push(MixedReplayAction::BondSettlementEvidence(evidence(6)));
            DatedMixedModule::new(adjacent).unwrap();
        }
        let module = DatedMixedModule::new(config).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        assert_eq!(
            reserved
                .projection
                .reserved_bond_order_cash(currency)
                .unwrap(),
            money(212).amount_nanos
        );
        let no_aci = module.stage(&reserved, 3_u64.into()).unwrap();
        assert_eq!(no_aci.projection.revision(), 1);
        assert!(no_aci.depth[&instrument].book().best_ask_price().is_some());
        let partial = module.stage(&no_aci, 4_u64.into()).unwrap();
        assert_eq!(
            partial.projection.reserved_bond_cash(currency).unwrap(),
            money(96).amount_nanos
        );
        assert_eq!(
            partial
                .projection
                .reserved_bond_order("bond-order")
                .unwrap()
                .delta,
            Decimal::ONE
        );
        let filled = module.stage(&partial, 5_u64.into()).unwrap();
        let mut clocks = filled
            .projection
            .pending_bond_fills()
            .map(|fill| {
                (
                    fill.quote.trade_at.as_u64(),
                    fill.quote.available_at.as_u64(),
                )
            })
            .collect::<Vec<_>>();
        clocks.sort_unstable();
        assert_eq!(clocks, [(4, 4), (5, if window { 4 } else { 5 })]);
        assert!(
            filled
                .projection
                .reserved_bond_order("bond-order")
                .is_none()
        );
        assert_eq!(
            filled.projection.reserved_bond_cash(currency).unwrap(),
            money(197).amount_nanos
        );
        assert_eq!(
            filled.projection.balance(currency),
            Some(money(500).amount_nanos)
        );
        assert_eq!(module.next_boundary(&filled), Some(8_u64.into()));
        let settled = module.stage(&filled, 8_u64.into()).unwrap();
        assert_eq!(
            settled.projection.balance(currency),
            Some(money(303).amount_nanos)
        );
        assert_eq!(
            settled
                .projection
                .position("bond-position")
                .unwrap()
                .quantity(),
            Decimal::from(2)
        );
        assert_eq!(settled.projection.reserved_bond_cash(currency).unwrap(), 0);
        assert_eq!(settled.projection.revision(), 5);
        let portfolio = position_portfolio(module.account, 8);

        for (ledger, expected) in [(&no_aci, 0), (&partial, 1), (&filled, 2), (&settled, 2)] {
            portfolio
                .sync_mixed_positions(module.account, &ledger.projection)
                .unwrap();
            assert_eq!(portfolio.net_position(&instrument), Decimal::from(expected));
            assert_eq!(portfolio.is_completely_net_flat(), expected == 0);
        }
        assert!(
            portfolio
                .sync_mixed_positions(module.account, &settled.projection)
                .is_err()
        );
        assert_eq!(portfolio.net_position(&instrument), Decimal::from(2));
        assert!(module.next_boundary(&settled).is_none());
    }

    #[rstest::rstest]
    fn mixed_cash_option_assignment_and_physical_call_delivery_are_atomic() {
        use nautilus_model::financial::{
            DeliveryConvention, DeliveryTarget, ExerciseAction, ExerciseStyle, OptionKind,
            PhysicalDelivery, SettlementMode, TerminalContract,
        };
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let option = InstrumentId::from("OPT.MOEX");
        let stock = InstrumentId::from("STOCK.MOEX");
        let scope = FinancialScope {
            dataset: "mixed-terminal".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = |id: &str, instrument| DatedTerms {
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
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates {
                    initial_sell: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(80)),
                    initial_buy: None,
                    maintenance_buy: None,
                },
            },
        };
        let config = |physical: bool, opening: i128| {
            let quantity = if physical {
                Decimal::ONE
            } else {
                -Decimal::ONE
            };
            let fill = FinancialEvent {
                scope: scope.clone(),
                event_id: "open".into(),
                source_sha256: "b".repeat(64),
                effective_at: 2_u64.into(),
                available_at: 2_u64.into(),
                sequence: 1,
                expected_revision: 0,
                action: FinancialAction::Fill {
                    position_id: "option".into(),
                    instrument: option,
                    terms_id: "option".into(),
                    treatment: PositionTreatment::PremiumOption,
                    trade_id: "open-trade".into(),
                    delta: quantity,
                    price: Decimal::from(20),
                    accrued_per_bond: None,
                    commission: money(0),
                },
            };
            let delivery = physical.then(|| PhysicalDelivery {
                target: DeliveryTarget::Position {
                    position_id: "delivered-stock".into(),
                    instrument: stock,
                    terms_id: "stock".into(),
                    treatment: PositionTreatment::Spot,
                    expiry: None,
                },
                convention: DeliveryConvention::StrikeBasis,
                units_per_contract: Decimal::ONE,
                basis_price: Decimal::from(100),
                underlying_point_value: Decimal::ONE,
            });
            let settlement = MixedDerivativeSettlement {
                at: 5_u64.into(),
                available_at: 5_u64.into(),
                source_sha256: "a".repeat(64),
                instruction: TerminalSettlement {
                    position_id: "option".into(),
                    instrument: option,
                    terms_id: "option".into(),
                    authorization_id: "exercise".into(),
                    settlement_at: 5_u64.into(),
                    mode: if physical {
                        SettlementMode::Security(stock)
                    } else {
                        SettlementMode::Cash
                    },
                    settlement_fee_per_contract: Decimal::ONE,
                    contract: TerminalContract::Option {
                        kind: OptionKind::Call,
                        style: ExerciseStyle::European,
                        action: if physical {
                            ExerciseAction::Exercise
                        } else {
                            ExerciseAction::Assignment
                        },
                        decision_at: 5_u64.into(),
                        cutoff: 5_u64.into(),
                        strike: Decimal::from(100),
                        settlement_price: Decimal::from(130),
                        units_per_contract: Decimal::ONE,
                        underlying_point_value: Decimal::ONE,
                        exercise_fee_per_contract: Decimal::ZERO,
                    },
                    delivery,
                },
            };
            MixedReplayConfig {
                venue,
                dataset: scope.dataset.clone(),
                opening: money(opening),
                terms: vec![terms("option", option), terms("stock", stock)],
                clearing: vec![],
                samples: vec![],
                max_mark_age_ns: 0,
                actions: vec![
                    MixedReplayAction::Financial(fill),
                    MixedReplayAction::SettleDerivative(settlement),
                ],
            }
        };
        let physical = DatedMixedModule::new(config(true, 200)).unwrap();
        let opened = physical.stage(&physical.initial, 2_u64.into()).unwrap();
        let delivered = physical.stage(&opened, 5_u64.into()).unwrap();
        assert_eq!(
            delivered.projection.position("option").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(
            delivered
                .projection
                .position("delivered-stock")
                .unwrap()
                .quantity(),
            Decimal::ONE
        );
        assert_eq!(
            delivered.projection.balance(currency),
            Some(money(79).amount_nanos)
        );
        let unfunded = DatedMixedModule::new(config(true, 100)).unwrap();
        let opened = unfunded.stage(&unfunded.initial, 2_u64.into()).unwrap();
        assert!(unfunded.stage(&opened, 5_u64.into()).is_err());
        assert_eq!(opened.projection.revision(), 1);
        assert!(opened.projection.position("delivered-stock").is_none());
        let cash = DatedMixedModule::new(config(false, 200)).unwrap();
        let short = cash.stage(&cash.initial, 2_u64.into()).unwrap();
        let assigned = cash.stage(&short, 5_u64.into()).unwrap();
        assert_eq!(
            assigned.projection.balance(currency),
            Some(money(189).amount_nanos)
        );
        assert_eq!(
            assigned.projection.position("option").unwrap().quantity(),
            Decimal::ZERO
        );
    }

    #[rstest::rstest]
    fn mixed_margin_call_sells_stock_when_futures_depth_is_unavailable() {
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let future = InstrumentId::from("FUT.MOEX");
        let stock = InstrumentId::from("STOCK.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let term = |id: &str, instrument, quotation, margin| DatedTerms {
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
        let future_terms = term(
            "future",
            future,
            QuoteConvention::Points {
                tick_value: Decimal::from(10),
            },
            MarginRates {
                initial_buy: Some(Decimal::from(150)),
                initial_sell: Some(Decimal::from(180)),
                maintenance_buy: Some(Decimal::from(120)),
                maintenance_sell: Some(Decimal::from(140)),
            },
        );
        let stock_terms = term(
            "stock",
            stock,
            QuoteConvention::CurrencyPerUnit,
            MarginRates::default(),
        );
        let delta = |instrument, side, price: &str, at: u64, seq: u64| {
            MixedReplayAction::MarketDelta(OrderBookDelta::new(
                instrument,
                BookAction::Add,
                BookOrder::new(side, Price::from(price), Quantity::from(2), seq),
                0,
                seq,
                at.into(),
                at.into(),
            ))
        };
        let mut actions = vec![MixedReplayAction::EnableMarginControl(MixedMarginPolicy {
            at: 2_u64.into(),
            liquidate: true,
        })];

        for instrument in [future, stock] {
            actions.push(MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                instrument,
                at: 2_u64.into(),
                fee_per_unit: money(1),
                source_sha256: "b".repeat(64),
                max_age_ns: 1,
            }));
        }
        actions.extend([
            MixedReplayAction::Reserve(FuturesOrderIntent {
                id: "future-order".into(),
                position_id: "future".into(),
                instrument: future,
                terms_id: "future".into(),
                source_sha256: "a".repeat(64),
                formula,
                side: Side::Buy,
                quantity: Decimal::from(2),
                limit: Decimal::from(100),
                fee_bound: money(2),
                at: 2_u64.into(),
                expires_at: 9_u64.into(),
            }),
            MixedReplayAction::ReserveCash(CashOrderIntent {
                id: "stock-order".into(),
                position_id: "stock".into(),
                instrument: stock,
                terms_id: "stock".into(),
                source_sha256: "a".repeat(64),
                treatment: PositionTreatment::Spot,
                side: Side::Buy,
                quantity: Decimal::from(2),
                limit: Decimal::from(50),
                fee_bound: money(2),
                at: 2_u64.into(),
                expires_at: 9_u64.into(),
            }),
            delta(future, OrderSide::Sell, "100", 3, 1),
            delta(stock, OrderSide::Sell, "50", 3, 1),
            delta(stock, OrderSide::Buy, "160", 5, 2),
        ]);
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue,
            dataset: "mixed-stock-liquidation".into(),
            opening: money(500),
            terms: vec![future_terms, stock_terms],
            actions,
            samples: vec![],
            max_mark_age_ns: 0,
            clearing: vec![FuturesClearingSession {
                id: "loss".into(),
                at: 5_u64.into(),
                marks: vec![FuturesClearingMark {
                    perpetual: None,
                    instrument: future,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    available_at: 5_u64.into(),
                    price: Decimal::from(80),
                    formula,
                }],
            }],
        })
        .unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let opened = module.stage(&reserved, 3_u64.into()).unwrap();
        assert_eq!(
            opened.projection.balance(currency),
            Some(money(396).amount_nanos)
        );
        let rescued = module.stage(&opened, 5_u64.into()).unwrap();
        assert_eq!(
            rescued.projection.balance(currency),
            Some(money(314).amount_nanos)
        );
        assert_eq!(
            rescued.projection.position("stock").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(
            rescued.projection.position("future").unwrap().quantity(),
            Decimal::from(2)
        );
        assert!(rescued.depth[&stock].book().best_bid_price().is_none());
        assert_eq!(
            rescued.margin_calls[0].before_cash_nanos,
            money(-4).amount_nanos
        );
        assert_eq!(rescued.margin_calls[0].liquidation_fills, 1);
        assert_eq!(
            rescued
                .orders
                .collateral(&rescued.projection, &module.book, 5_u64.into())
                .unwrap()
                .cash_status(),
            FuturesCashMarginStatus::Funded
        );
    }

    #[rstest::rstest]
    fn mixed_foreign_stock_liquidation_requires_eligible_local_proceeds() {
        let venue = Venue::from("MOEX");
        let rub: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let future = InstrumentId::from("FUT.MOEX");
        let stock = InstrumentId::from("USDSTOCK.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |currency, v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let term = |id: &str, instrument, currency, quotation, margin| DatedTerms {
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
        let future_terms = term(
            "future",
            future,
            rub,
            QuoteConvention::Points {
                tick_value: Decimal::from(10),
            },
            MarginRates {
                initial_buy: Some(Decimal::from(150)),
                initial_sell: Some(Decimal::from(180)),
                maintenance_buy: Some(Decimal::from(120)),
                maintenance_sell: Some(Decimal::from(140)),
            },
        );
        let stock_terms = term(
            "stock",
            stock,
            usd,
            QuoteConvention::CurrencyPerUnit,
            MarginRates::default(),
        );
        let delta = |instrument, side, price: &str, at: u64, seq: u64| {
            MixedReplayAction::MarketDelta(OrderBookDelta::new(
                instrument,
                BookAction::Add,
                BookOrder::new(side, Price::from(price), Quantity::from(2), seq),
                0,
                seq,
                at.into(),
                at.into(),
            ))
        };
        let config = |accepted_fraction, paired: bool| MixedReplayConfig {
            venue,
            dataset: "foreign-stock-liquidation".into(),
            opening: money(rub, 1000),
            terms: vec![future_terms.clone(), stock_terms.clone()],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: {
                let mut actions = vec![
                    MixedReplayAction::EnableMarginControl(MixedMarginPolicy {
                        at: 2_u64.into(),
                        liquidate: true,
                    }),
                    MixedReplayAction::FxConversion(MixedFxConversion {
                        id: "buy-usd".into(),
                        at: 2_u64.into(),
                        available_at: 2_u64.into(),
                        source_sha256: "c".repeat(64),
                        foreign: money(usd, 4),
                        rub_per_unit: Decimal::from(100),
                        commission: money(rub, 0),
                    }),
                    MixedReplayAction::FxMarginMark(FxMarginMark {
                        currency: usd,
                        source_sha256: "c".repeat(64),
                        observed_at: 2_u64.into(),
                        available_at: 2_u64.into(),
                        valid_until: 9_u64.into(),
                        rub_per_unit: Decimal::from(100),
                        accepted_fraction,
                    }),
                    MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                        instrument: future,
                        at: 2_u64.into(),
                        fee_per_unit: money(rub, 1),
                        source_sha256: "b".repeat(64),
                        max_age_ns: 1,
                    }),
                    MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                        instrument: stock,
                        at: 2_u64.into(),
                        fee_per_unit: money(usd, 1),
                        source_sha256: "b".repeat(64),
                        max_age_ns: 1,
                    }),
                    MixedReplayAction::Reserve(FuturesOrderIntent {
                        id: "future-order".into(),
                        position_id: "future".into(),
                        instrument: future,
                        terms_id: "future".into(),
                        source_sha256: "a".repeat(64),
                        formula,
                        side: Side::Buy,
                        quantity: Decimal::from(2),
                        limit: Decimal::from(100),
                        fee_bound: money(rub, 2),
                        at: 2_u64.into(),
                        expires_at: 8_u64.into(),
                    }),
                    MixedReplayAction::ReserveCash(CashOrderIntent {
                        id: "stock-order".into(),
                        position_id: "stock".into(),
                        instrument: stock,
                        terms_id: "stock".into(),
                        source_sha256: "a".repeat(64),
                        treatment: PositionTreatment::Spot,
                        side: Side::Buy,
                        quantity: Decimal::from(2),
                        limit: Decimal::ONE,
                        fee_bound: money(usd, 2),
                        at: 2_u64.into(),
                        expires_at: 8_u64.into(),
                    }),
                    delta(future, OrderSide::Sell, "100", 3, 1),
                    delta(stock, OrderSide::Sell, "1", 3, 1),
                    delta(stock, OrderSide::Buy, "3", 5, 2),
                ];

                if paired {
                    actions.push(MixedReplayAction::FxLiquidationBid(MixedFxLiquidationBid {
                        id: "paired-bid".into(),
                        observed_at: 5_u64.into(),
                        available_at: 5_u64.into(),
                        source_sha256: "d".repeat(64),
                        lot: money(usd, 1),
                        capacity_lots: 4,
                        rub_per_unit: Decimal::from(100),
                        commission_per_lot: money(rub, 1),
                    }));
                }
                actions
            },
            clearing: vec![FuturesClearingSession {
                id: "loss".into(),
                at: 5_u64.into(),
                marks: vec![FuturesClearingMark {
                    perpetual: None,
                    instrument: future,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    available_at: 5_u64.into(),
                    price: Decimal::from(if paired { 69 } else { 80 }),
                    formula,
                }],
            }],
        };

        for fraction in [Decimal::ZERO, Decimal::new(5, 1)] {
            let module = DatedMixedModule::new(config(fraction, false)).unwrap();
            let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
            let opened = module.stage(&reserved, 3_u64.into()).unwrap();
            assert_eq!(opened.projection.balance(usd), Some(0));
            let result = module.stage(&opened, 5_u64.into()).unwrap();
            let collateral = result
                .orders
                .collateral(&result.projection, &module.book, 5_u64.into())
                .unwrap();
            assert_eq!(collateral.cash, money(rub, 198));
            assert_eq!(
                result.projection.position("future").unwrap().quantity(),
                Decimal::from(2)
            );

            if fraction.is_zero() {
                assert_eq!(result.projection.balance(usd), Some(0));
                assert_eq!(
                    result.projection.position("stock").unwrap().quantity(),
                    Decimal::from(2)
                );
                assert_eq!(
                    result.depth[&stock].book().best_bid_price(),
                    Some(Price::from("3"))
                );
                assert_eq!(result.margin_calls[0].liquidation_fills, 0);
                assert_eq!(
                    collateral.cash_status(),
                    FuturesCashMarginStatus::MaintenanceDeficit
                );
            } else {
                assert_eq!(
                    result.projection.balance(usd),
                    Some(money(usd, 4).amount_nanos)
                );
                assert_eq!(
                    result.projection.position("stock").unwrap().quantity(),
                    Decimal::ZERO
                );
                assert!(result.depth[&stock].book().best_bid_price().is_none());
                assert_eq!(result.margin_calls[0].liquidation_fills, 1);
                assert_eq!(collateral.fx_margin_credit, money(rub, 200));
                assert_eq!(collateral.cash_status(), FuturesCashMarginStatus::Funded);
            }
        }
        let module = DatedMixedModule::new(config(Decimal::ZERO, true)).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let opened = module.stage(&reserved, 3_u64.into()).unwrap();
        let result = module.stage(&opened, 5_u64.into()).unwrap();
        assert_eq!(result.projection.balance(usd), Some(0));
        assert_eq!(
            result.projection.balance(rub),
            Some(money(rub, 374).amount_nanos)
        );
        assert_eq!(
            result.projection.position("stock").unwrap().quantity(),
            Decimal::ZERO
        );
        assert!(result.depth[&stock].book().best_bid_price().is_none());
        assert_eq!(
            result.margin_calls[0].before_cash_nanos,
            money(rub, -22).amount_nanos
        );
        assert_eq!(result.margin_calls[0].liquidation_fills, 1);
        assert_eq!(result.margin_calls[0].fx_liquidation_fills, 1);
        assert_eq!(
            result.margin_calls[0].fx_liquidation_net_nanos,
            money(rub, 396).amount_nanos
        );
        assert_eq!(
            result
                .orders
                .collateral(&result.projection, &module.book, 5_u64.into())
                .unwrap()
                .cash_status(),
            FuturesCashMarginStatus::Funded
        );

        // One FX quote has only three lots; two successive equity price
        // levels consume two and one respectively, never four.
        let mut sliced = config(Decimal::ZERO, true);
        for action in &mut sliced.actions {
            match action {
                MixedReplayAction::FxLiquidationBid(bid) => bid.capacity_lots = 3,
                MixedReplayAction::MarketDelta(delta)
                    if delta.instrument_id == stock && delta.ts_init == UnixNanos::from(5_u64) =>
                {
                    *delta = OrderBookDelta::new(
                        stock,
                        BookAction::Add,
                        BookOrder::new(OrderSide::Buy, Price::from("3"), Quantity::from(1), 2),
                        0,
                        2,
                        5_u64.into(),
                        5_u64.into(),
                    );
                }
                _ => {}
            }
        }
        sliced
            .actions
            .push(MixedReplayAction::MarketDelta(OrderBookDelta::new(
                stock,
                BookAction::Add,
                BookOrder::new(OrderSide::Buy, Price::from("2"), Quantity::from(1), 3),
                0,
                3,
                5_u64.into(),
                5_u64.into(),
            )));
        let module = DatedMixedModule::new(sliced).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let opened = module.stage(&reserved, 3_u64.into()).unwrap();
        let result = module.stage(&opened, 5_u64.into()).unwrap();
        assert_eq!(result.projection.balance(usd), Some(0));
        assert_eq!(
            result.projection.balance(rub),
            Some(money(rub, 275).amount_nanos)
        );
        assert_eq!(
            result.projection.position("stock").unwrap().quantity(),
            Decimal::ZERO
        );
        assert!(result.depth[&stock].book().best_bid_price().is_none());
        assert_eq!(result.margin_calls[0].liquidation_fills, 2);
        assert_eq!(result.margin_calls[0].fx_liquidation_fills, 2);
        assert_eq!(
            result.margin_calls[0].fx_liquidation_net_nanos,
            money(rub, 297).amount_nanos
        );
        assert_eq!(
            result
                .orders
                .collateral(&result.projection, &module.book, 5_u64.into())
                .unwrap()
                .cash_status(),
            FuturesCashMarginStatus::InitialDeficit
        );
        let replayed = module.stage(&opened, 5_u64.into()).unwrap();
        assert_eq!(
            result.projection.committed_events(),
            replayed.projection.committed_events()
        );

        // With no executable conversion and no accepted FX collateral,
        // a negative RUB wallet cannot be repaired by a standalone sale.
        let mut unavailable = config(Decimal::ZERO, true);
        unavailable
            .actions
            .retain(|action| !matches!(action, MixedReplayAction::FxLiquidationBid(_)));
        let module = DatedMixedModule::new(unavailable).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let opened = module.stage(&reserved, 3_u64.into()).unwrap();
        let result = module.stage(&opened, 5_u64.into()).unwrap();
        assert_eq!(
            result.projection.balance(rub),
            Some(money(rub, -22).amount_nanos)
        );
        assert_eq!(result.projection.balance(usd), Some(0));
        assert_eq!(
            result.projection.position("stock").unwrap().quantity(),
            Decimal::from(2)
        );
        assert_eq!(
            result.depth[&stock].book().best_bid_price(),
            Some(Price::from("3"))
        );
        assert_eq!(result.margin_calls[0].liquidation_fills, 0);
        assert_eq!(result.margin_calls[0].fx_liquidation_fills, 0);
    }

    #[rstest::rstest]
    fn mixed_margin_call_cancels_orders_and_reduces_futures_using_visible_depth() {
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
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
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(120)),
                    maintenance_sell: Some(Decimal::from(140)),
                },
            },
        };
        let order = |id: &str, quantity: i64, limit: i64, at: u64| FuturesOrderIntent {
            id: id.into(),
            position_id: id.into(),
            instrument,
            terms_id: "future".into(),
            source_sha256: "a".repeat(64),
            formula,
            side: Side::Buy,
            quantity: Decimal::from(quantity),
            limit: Decimal::from(limit),
            fee_bound: money(i128::from(quantity)),
            at: at.into(),
            expires_at: 9_u64.into(),
        };
        let delta = |side, price: &str, at: u64, seq: u64| {
            OrderBookDelta::new(
                instrument,
                BookAction::Add,
                BookOrder::new(side, Price::from(price), Quantity::from(2), seq),
                0,
                seq,
                at.into(),
                at.into(),
            )
        };
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue,
            dataset: "mixed-margin".into(),
            opening: money(500),
            terms: vec![terms],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::EnableMarginControl(MixedMarginPolicy {
                    at: 2_u64.into(),
                    liquidate: true,
                }),
                MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                    instrument,
                    at: 2_u64.into(),
                    fee_per_unit: money(1),
                    source_sha256: "b".repeat(64),
                    max_age_ns: 1,
                }),
                MixedReplayAction::Reserve(order("long", 2, 100, 2)),
                MixedReplayAction::MarketDelta(delta(OrderSide::Sell, "100", 3, 1)),
                MixedReplayAction::Reserve(order("pending", 1, 50, 4)),
                MixedReplayAction::MarketDelta(delta(OrderSide::Buy, "80", 5, 2)),
            ],
            clearing: vec![FuturesClearingSession {
                id: "loss".into(),
                at: 5_u64.into(),
                marks: vec![FuturesClearingMark {
                    perpetual: None,
                    instrument,
                    terms_id: "future".into(),
                    source_sha256: "a".repeat(64),
                    available_at: 5_u64.into(),
                    price: Decimal::from(80),
                    formula,
                }],
            }],
        })
        .unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        let opened = module.stage(&reserved, 3_u64.into()).unwrap();
        let pending = module.stage(&opened, 4_u64.into()).unwrap();
        let liquidated = module.stage(&pending, 5_u64.into()).unwrap();
        assert_eq!(
            liquidated.projection.balance(currency),
            Some(money(96).amount_nanos)
        );
        assert_eq!(
            liquidated.projection.position("long").unwrap().quantity(),
            Decimal::ZERO
        );
        assert!(liquidated.orders.order("pending").is_none());
        assert!(
            liquidated.depth[&instrument]
                .book()
                .best_bid_price()
                .is_none()
        );
        assert_eq!(liquidated.margin_calls.len(), 1);
        let call = &liquidated.margin_calls[0];
        assert_eq!(call.before_cash_nanos, money(98).amount_nanos);
        assert_eq!(call.canceled_orders, 1);
        assert_eq!(call.liquidation_fills, 1);
        assert_eq!(call.after_required_nanos, 0);
    }

    #[rstest::rstest]
    fn mixed_contract_wide_expiry_settles_all_cycles_and_retires_instrument() {
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("OPT.MOEX");
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let scope = FinancialScope {
            dataset: "mixed-expiry".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let terms = DatedTerms {
            id: "option".into(),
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
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates {
                    initial_sell: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(80)),
                    initial_buy: None,
                    maintenance_buy: None,
                },
            },
        };
        let fill = |id: &str, seq: u64, at: u64, delta: i64| {
            MixedReplayAction::Financial(FinancialEvent {
                scope: scope.clone(),
                event_id: format!("event-{id}"),
                source_sha256: "b".repeat(64),
                effective_at: at.into(),
                available_at: at.into(),
                sequence: seq,
                expected_revision: seq - 1,
                action: FinancialAction::Fill {
                    position_id: id.into(),
                    instrument,
                    terms_id: "option".into(),
                    treatment: PositionTreatment::PremiumOption,
                    trade_id: format!("trade-{id}"),
                    delta: Decimal::from(delta),
                    price: Decimal::from(20),
                    accrued_per_bond: None,
                    commission: money(0),
                },
            })
        };
        let expiry = MixedCashExpiry {
            instrument,
            terms_id: "option".into(),
            authorization_id: "fixing".into(),
            at: 5_u64.into(),
            available_at: 5_u64.into(),
            source_sha256: "a".repeat(64),
            settlement_fee_per_contract: Decimal::ONE,
            contract: MixedCashExpiryContract::EuropeanOption {
                treatment: PositionTreatment::PremiumOption,
                kind: OptionKind::Call,
                strike: Decimal::from(100),
                settlement_price: Decimal::from(130),
                units_per_contract: Decimal::ONE,
                underlying_point_value: Decimal::ONE,
                exercise_fee_per_contract: Decimal::ZERO,
            },
        };
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue,
            dataset: scope.dataset.clone(),
            opening: money(500),
            terms: vec![terms],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                fill("long", 1, 2, 2),
                fill("short", 2, 3, -1),
                MixedReplayAction::CashExpiry(expiry),
                fill("late", 5, 6, 1),
            ],
        })
        .unwrap();
        let long = module.stage(&module.initial, 2_u64.into()).unwrap();
        let both = module.stage(&long, 3_u64.into()).unwrap();
        let expired = module.stage(&both, 5_u64.into()).unwrap();
        assert_eq!(expired.projection.revision(), 4);
        assert_eq!(
            expired.projection.balance(currency),
            Some(money(507).amount_nanos)
        );
        assert_eq!(
            expired.projection.position("long").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(
            expired.projection.position("short").unwrap().quantity(),
            Decimal::ZERO
        );
        assert!(expired.expired.contains(&instrument));
        assert_eq!(
            expired
                .orders
                .collateral(&expired.projection, &module.book, 5_u64.into())
                .unwrap()
                .required,
            money(0)
        );
        assert!(module.stage(&expired, 6_u64.into()).is_err());
    }

    #[rstest::rstest]
    fn mixed_margined_option_l3_short_and_clearing_rebase_without_premium_cash() {
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("MOPT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "option".into(),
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
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(100)),
                    initial_sell: Some(Decimal::from(150)),
                    maintenance_buy: Some(Decimal::from(80)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        };
        let order = CashOrderIntent {
            id: "short".into(),
            position_id: "short-position".into(),
            instrument,
            terms_id: "option".into(),
            source_sha256: "a".repeat(64),
            treatment: PositionTreatment::MarginedOption(formula),
            side: Side::Sell,
            quantity: Decimal::from(2),
            limit: Decimal::from(20),
            fee_bound: money(2),
            at: 2_u64.into(),
            expires_at: 9_u64.into(),
        };
        let delta = OrderBookDelta::new(
            instrument,
            BookAction::Add,
            BookOrder::new(OrderSide::Buy, Price::from("20"), Quantity::from(2), 1),
            0,
            1,
            3_u64.into(),
            3_u64.into(),
        );
        let mark = |at: u64, price: i64| FuturesClearingSession {
            id: format!("clear-{at}"),
            at: at.into(),
            marks: vec![FuturesClearingMark {
                perpetual: None,
                instrument,
                terms_id: "option".into(),
                source_sha256: "a".repeat(64),
                available_at: at.into(),
                price: Decimal::from(price),
                formula,
            }],
        };
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue,
            dataset: "mixed-margined-option".into(),
            opening: money(500),
            terms: vec![terms],
            actions: vec![
                MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                    instrument,
                    at: 2_u64.into(),
                    fee_per_unit: money(1),
                    source_sha256: "b".repeat(64),
                    max_age_ns: 1,
                }),
                MixedReplayAction::ReserveCash(order),
                MixedReplayAction::MarketDelta(delta),
            ],
            clearing: vec![mark(4, 25), mark(5, 23)],
            samples: vec![],
            max_mark_age_ns: 0,
        })
        .unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        assert_eq!(
            reserved
                .orders
                .collateral(&reserved.projection, &module.book, 2_u64.into())
                .unwrap()
                .cash_order_reserve,
            money(302)
        );
        let filled = module.stage(&reserved, 3_u64.into()).unwrap();
        assert_eq!(
            filled.projection.balance(currency),
            Some(money(498).amount_nanos)
        );
        assert_eq!(
            filled
                .projection
                .position("short-position")
                .unwrap()
                .quantity(),
            Decimal::from(-2)
        );
        let cleared = module.stage(&filled, 4_u64.into()).unwrap();
        assert_eq!(
            cleared.projection.balance(currency),
            Some(money(398).amount_nanos)
        );
        let recovered = module.stage(&cleared, 5_u64.into()).unwrap();
        assert_eq!(
            recovered.projection.balance(currency),
            Some(money(438).amount_nanos)
        );
        let margin = |stage: &Ledger, at: u64| {
            stage
                .projection
                .posted_variation_margin(currency, at.into())
                .unwrap()
        };
        assert_eq!(margin(&filled, 3).amount_nanos(Some(instrument)), None);
        assert_eq!(
            margin(&cleared, 4).amount_nanos(Some(instrument)),
            Some(money(-100).amount_nanos)
        );
        assert_eq!(
            margin(&recovered, 5).amount_nanos(None),
            Some(money(-60).amount_nanos)
        );
        let collateral = recovered
            .orders
            .collateral(&recovered.projection, &module.book, 5_u64.into())
            .unwrap();
        assert_eq!(collateral.position_initial, money(300));
        assert_eq!(collateral.position_maintenance, money(240));
        assert_eq!(collateral.available().unwrap(), money(138));
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    fn mixed_automatic_matching_generates_partial_fills_from_visible_depth(
        #[case] sample_close: bool,
    ) {
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("STOCK.MOEX");
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "stock".into(),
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
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        };
        let order = CashOrderIntent {
            id: "order".into(),
            position_id: "long".into(),
            instrument,
            terms_id: "stock".into(),
            source_sha256: "a".repeat(64),
            treatment: PositionTreatment::Spot,
            side: Side::Buy,
            quantity: Decimal::from(2),
            limit: Decimal::from(100),
            fee_bound: money(2),
            at: 2_u64.into(),
            expires_at: 8_u64.into(),
        };
        let delta = |seq: u64, price: &str, at: u64| {
            OrderBookDelta::new(
                instrument,
                BookAction::Add,
                BookOrder::new(OrderSide::Sell, Price::from(price), Quantity::from(1), seq),
                0,
                seq,
                at.into(),
                at.into(),
            )
        };
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue,
            dataset: "mixed-auto".into(),
            opening: money(300),
            terms: vec![terms],
            clearing: vec![],
            samples: if sample_close {
                vec![MixedSample {
                    at: 5_u64.into(),
                    marks: vec![MixedMark::Other(FuturesMark {
                        instrument,
                        terms_id: "stock".into(),
                        source_sha256: "a".repeat(64),
                        observed_at: 5_u64.into(),
                        available_at: 5_u64.into(),
                        price: Decimal::from(95),
                        formula: VariationFormula::PriceDifferenceCurrentPointValue,
                    })],
                }]
            } else {
                vec![]
            },
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                    instrument,
                    at: 2_u64.into(),
                    fee_per_unit: money(1),
                    source_sha256: "b".repeat(64),
                    max_age_ns: 1,
                }),
                MixedReplayAction::ReserveCash(order),
                MixedReplayAction::MarketDelta(delta(1, "90", 3)),
                MixedReplayAction::MarketDelta(delta(2, "101", 4)),
                MixedReplayAction::MarketDelta(delta(3, "95", 5)),
            ],
        })
        .unwrap();
        let mut reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        assert_eq!(reserved.projection.revision(), 0);
        module
            .wallet_update(&module.initial, &mut reserved, 2_u64.into())
            .unwrap();
        assert_eq!(
            reserved.max_committed_collateral_nanos,
            Some(money(202).amount_nanos)
        );
        assert_eq!(
            module
                .state
                .borrow()
                .committed
                .max_committed_collateral_nanos,
            Some(0)
        );
        let mut partial = module.stage(&reserved, 3_u64.into()).unwrap();
        module
            .wallet_update(&reserved, &mut partial, 3_u64.into())
            .unwrap();
        assert_eq!(
            partial.projection.balance(currency),
            Some(money(209).amount_nanos)
        );
        assert_eq!(
            partial.orders.cash_order("order").unwrap().quantity,
            Decimal::ONE
        );
        {
            let mut state = module.state.borrow_mut();
            state.opened = true;
            state.samples.push(
                value_account(
                    &module.initial.projection,
                    &module.initial.orders,
                    &module.book,
                    module.account,
                    currency,
                    &[],
                    1_u64.into(),
                    0,
                )
                .unwrap(),
            );
            state.committed = partial.clone();
        }
        let at = UnixNanos::from(3_u64);
        let (bytes, digest) = module.capture_core_checkpoint(at).unwrap();
        module
            .verify_core_checkpoint(&bytes, &digest, 1, at)
            .unwrap();
        #[cfg(unix)]
        {
            let directory = tempfile::tempdir().unwrap();
            *module.recovery.borrow_mut() = Some((directory.path().to_path_buf(), None));
            module
                .checkpoint_complete_core(&module.state.borrow(), at)
                .unwrap();
            assert!(
                directory
                    .path()
                    .join(format!("{digest}.mixed-core"))
                    .is_file()
            );
            *module.recovery.borrow_mut() = None;
            assert_eq!(
                module
                    .persist_core_checkpoint(directory.path(), at)
                    .unwrap(),
                digest
            );
            assert_eq!(
                module
                    .persist_core_checkpoint(directory.path(), at)
                    .unwrap(),
                digest
            );
            let restored =
                DatedMixedModule::read_core_checkpoint(directory.path(), &digest).unwrap();
            assert_eq!(restored, bytes);
            module
                .verify_core_checkpoint(&restored, &digest, 1, at)
                .unwrap();
            let (head, latest) = module
                .load_latest_core_checkpoint(directory.path(), 1)
                .unwrap();
            assert_eq!(head.generation, 1);
            assert_eq!(head.digest, digest);
            assert_eq!(latest, bytes);
            assert!(
                module
                    .load_latest_core_checkpoint(directory.path(), 2)
                    .is_err()
            );
            assert!(
                module
                    .commit_core_head(directory.path(), &bytes, &digest, 1, at, None)
                    .is_err()
            );
            assert_eq!(
                module
                    .commit_core_head(directory.path(), &bytes, &digest, 1, at, Some(&head))
                    .unwrap(),
                head
            );
            assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 3);
            let next = module
                .resume_latest_core_step(directory.path(), 1)
                .unwrap()
                .unwrap();
            assert_eq!(
                (next.generation, next.revision, next.at),
                (2, 1, 4_u64.into())
            );
            let final_head = module
                .resume_latest_core_step(directory.path(), 2)
                .unwrap()
                .unwrap();
            assert_eq!(
                (final_head.generation, final_head.revision, final_head.at),
                (3, 2, 5_u64.into())
            );
            let (latest_head, latest_bytes) = module
                .load_latest_core_checkpoint(directory.path(), 3)
                .unwrap();
            assert_eq!(latest_head, final_head);
            let (resumed, _, _, _) = module
                .decode_core_checkpoint(&latest_bytes, &latest_head.digest, 2, 5_u64.into())
                .unwrap();
            assert_eq!(
                resumed.projection.balance(currency),
                Some(money(113).amount_nanos)
            );
            assert!(module.resume_latest_core_step(directory.path(), 4).is_err());
            assert!(
                module
                    .resume_latest_core_step(directory.path(), 3)
                    .unwrap()
                    .is_none()
            );
            let (done, report) = module.resume_latest_core(directory.path(), 3, 10).unwrap();
            assert_eq!(done, final_head);
            assert!(report.complete);
            assert_eq!(
                report.max_committed_collateral_nanos,
                Some(money(202).amount_nanos)
            );
            assert_eq!(report.revision, 2);
            assert!(module.resume_latest_core(directory.path(), 3, 0).is_err());
            assert!(
                DatedMixedModule::read_core_checkpoint(directory.path(), "../invalid").is_err()
            );
            let target = directory.path().join(format!("{digest}.mixed-core"));
            std::fs::write(&target, b"damaged").unwrap();
            assert!(DatedMixedModule::read_core_checkpoint(directory.path(), &digest).is_err());
            assert!(
                module
                    .persist_core_checkpoint(directory.path(), at)
                    .is_err()
            );
            assert_eq!(std::fs::read(target).unwrap(), b"damaged");
        }
        assert_eq!(
            module.capture_core_checkpoint(at).unwrap(),
            (bytes.clone(), digest.clone())
        );
        assert!(
            module
                .verify_core_checkpoint(&bytes, &digest, 0, at)
                .is_err()
        );
        assert!(
            module
                .verify_core_checkpoint(&bytes, &digest, 1, 4_u64.into())
                .is_err()
        );
        assert!(
            module
                .verify_core_checkpoint(&bytes[..bytes.len() - 1], &digest, 1, at)
                .is_err()
        );
        let mut malformed: MixedCoreCheckpoint = serde_json::from_slice(&bytes).unwrap();
        assert!(malformed.auto_match.contains_key(&instrument));
        let mut legacy: MixedCoreCheckpoint = serde_json::from_slice(&bytes).unwrap();
        legacy.max_committed_collateral_nanos = None;
        let old_bytes = serde_json::to_vec(&legacy).unwrap();
        let old_digest = blake3::hash(&old_bytes).to_hex().to_string();
        let (old, ..) = module
            .decode_core_checkpoint(&old_bytes, &old_digest, 1, at)
            .unwrap();
        assert_eq!(old.max_committed_collateral_nanos, None);
        legacy.max_committed_collateral_nanos = Some(0);
        let invalid = serde_json::to_vec(&legacy).unwrap();
        let invalid_digest = blake3::hash(&invalid).to_hex().to_string();
        assert!(
            module
                .verify_core_checkpoint(&invalid, &invalid_digest, 1, at)
                .is_err()
        );
        let mut bad_report: MixedCoreCheckpoint = serde_json::from_slice(&bytes).unwrap();
        bad_report.published = bad_report.notifications.len() + 1;
        let bad_report = serde_json::to_vec(&bad_report).unwrap();
        let report_digest = blake3::hash(&bad_report).to_hex().to_string();
        assert!(
            module
                .verify_core_checkpoint(&bad_report, &report_digest, 1, at)
                .is_err()
        );
        let mut missing_policy: MixedCoreCheckpoint = serde_json::from_slice(&bytes).unwrap();
        missing_policy.auto_match.clear();
        let missing_policy = serde_json::to_vec(&missing_policy).unwrap();
        let policy_digest = blake3::hash(&missing_policy).to_hex().to_string();
        assert!(
            module
                .verify_core_checkpoint(&missing_policy, &policy_digest, 1, at)
                .is_err()
        );
        malformed.next_action = 0;
        let malformed = serde_json::to_vec(&malformed).unwrap();
        let malformed_digest = blake3::hash(&malformed).to_hex().to_string();
        assert!(
            module
                .verify_core_checkpoint(&malformed, &malformed_digest, 1, at)
                .is_err()
        );
        assert_eq!(module.state.borrow().committed.projection.revision(), 1);
        let (recovered, recovered_samples, next_sample, published) = module
            .decode_core_checkpoint(&bytes, &digest, 1, at)
            .unwrap();
        assert_eq!(recovered_samples.len(), 1);
        assert_eq!((next_sample, published), (0, 0));
        assert_eq!(
            recovered.orders.cash_order("order"),
            partial.orders.cash_order("order")
        );
        assert!(
            module
                .advance_core_checkpoint(&bytes, &digest, 1, at, 5_u64.into())
                .is_err()
        );
        let (next_bytes, next_digest) = module
            .advance_core_checkpoint(&bytes, &digest, 1, at, 4_u64.into())
            .unwrap();
        let (final_bytes, final_digest) = module
            .advance_core_checkpoint(&next_bytes, &next_digest, 1, 4_u64.into(), 5_u64.into())
            .unwrap();
        let (public_resumed, _, _, _) = module
            .decode_core_checkpoint(&final_bytes, &final_digest, 2, 5_u64.into())
            .unwrap();
        assert_eq!(
            public_resumed.projection.balance(currency),
            Some(money(113).amount_nanos)
        );

        if sample_close {
            let mut changed: MixedCoreCheckpoint = serde_json::from_slice(&final_bytes).unwrap();
            let last = changed.samples.last_mut().unwrap();
            last.instrument_values
                .as_mut()
                .unwrap()
                .get_mut(&instrument)
                .unwrap()
                .signed_notional_nanos += 1;
            let bytes = serde_json::to_vec(&changed).unwrap();
            let digest = blake3::hash(&bytes).to_hex().to_string();
            let error = module
                .verify_core_checkpoint(&bytes, &digest, 2, 5_u64.into())
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("restored mixed valuation differs from ledger")
            );
            changed.samples.last_mut().unwrap().instrument_values = None;
            let bytes = serde_json::to_vec(&changed).unwrap();
            let digest = blake3::hash(&bytes).to_hex().to_string();
            module
                .verify_core_checkpoint(&bytes, &digest, 2, 5_u64.into())
                .unwrap();
        }
        assert_eq!(module.state.borrow().committed.projection.revision(), 1);
        let resumed = module.stage(&recovered, 4_u64.into()).unwrap();
        let resumed = module.stage(&resumed, 5_u64.into()).unwrap();
        let outside_limit = module.stage(&partial, 4_u64.into()).unwrap();
        assert_eq!(outside_limit.projection.revision(), 1);
        let filled = module.stage(&outside_limit, 5_u64.into()).unwrap();
        assert_eq!(filled.projection.revision(), 2);
        assert_eq!(
            filled.projection.balance(currency),
            Some(money(113).amount_nanos)
        );
        assert!(filled.orders.cash_order("order").is_none());
        assert_eq!(
            filled.projection.position("long").unwrap().quantity(),
            Decimal::from(2)
        );
        let replayed = module.stage(&outside_limit, 5_u64.into()).unwrap();
        assert_eq!(
            replayed.projection.committed_events(),
            filled.projection.committed_events()
        );
        assert_eq!(
            resumed.projection.committed_events(),
            filled.projection.committed_events()
        );
        assert_eq!(
            resumed.projection.balance(currency),
            filled.projection.balance(currency)
        );
        assert_eq!(
            resumed.orders.cash_order("order"),
            filled.orders.cash_order("order")
        );
    }

    #[rstest::rstest]
    fn mixed_strategy_accepts_foreign_stock_with_matching_dated_currency() {
        use nautilus_model::{
            identifiers::{StrategyId, Symbol},
            instruments::Equity,
        };
        let venue = Venue::from("MOEX");
        let rub: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let instrument = InstrumentId::from("USDSTOCK.MOEX");
        let definition = InstrumentAny::Equity(
            Equity::builder()
                .instrument_id(instrument)
                .raw_symbol(Symbol::from("USDSTOCK"))
                .currency(usd)
                .price_precision(0)
                .price_increment(Price::from("1"))
                .ts_event(1_u64.into())
                .ts_init(1_u64.into())
                .build()
                .unwrap(),
        );
        let config = |terms_currency, fee_currency| MixedStrategyReplayConfig {
            schema: "nautilus-mixed-strategy-replay/v1".into(),
            strategy_id: StrategyId::from("TEST-001"),
            client_id: None,
            instruments: vec![MixedStrategyInstrument {
                instrument,
                treatment: MixedStrategyInstrumentTreatment::Stock,
            }],
            historical: HistoricalMixedReplayConfig {
                schema: "nautilus-historical-mixed-replay/v1".into(),
                venue,
                dataset: "foreign-strategy".into(),
                opening_cash_nanos: "1000000000000".into(),
                terms: vec![DatedTerms {
                    id: "stock".into(),
                    instrument,
                    effective_from: 1_u64.into(),
                    effective_to: None,
                    available_at: 1_u64.into(),
                    source_sha256: "a".repeat(64),
                    supersedes: None,
                    money: MoneyTerms {
                        currency: terms_currency,
                        lot_size: Decimal::ONE,
                        quantity_increment: Decimal::ONE,
                        price_increment: Decimal::ONE,
                        quotation: QuoteConvention::CurrencyPerUnit,
                        margin: MarginRates::default(),
                    },
                }],
                actions: vec![
                    MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                        instrument,
                        at: 2_u64.into(),
                        fee_per_unit: ExactMoney {
                            currency: fee_currency,
                            amount_nanos: 1_000_000_000,
                        },
                        source_sha256: "b".repeat(64),
                        max_age_ns: 1,
                    }),
                    MixedReplayAction::MarketDelta(OrderBookDelta::new(
                        instrument,
                        BookAction::Add,
                        BookOrder::new(OrderSide::Sell, Price::from("4"), Quantity::from(1), 1),
                        0,
                        1,
                        3_u64.into(),
                        3_u64.into(),
                    )),
                ],
                clearing: vec![],
                samples: vec![],
                max_mark_age_ns: 0,
            },
        };
        let definitions = [definition];
        assert!(config(usd, rub).build(&definitions).is_err());
        assert!(config(rub, usd).build(&definitions).is_err());
        let (historical, evidence) = config(usd, usd).build(&definitions).unwrap();
        assert_eq!(evidence.policies[&instrument].1.fee_per_unit.currency, usd);
        let module = DatedMixedModule::new(historical).unwrap();
        assert_eq!(module.initial.projection.balance(usd), Some(0));

        // Reuse the same terms with external depth. An invalid second row
        // must not advance sequence or trigger matching on the first row.
        let mut streamed = config(usd, usd);
        let MixedReplayAction::MarketDelta(delta) = streamed.historical.actions.pop().unwrap()
        else {
            unreachable!()
        };
        let MixedReplayAction::EnableAutoMatch(policy) = streamed.historical.actions.pop().unwrap()
        else {
            unreachable!()
        };
        streamed
            .historical
            .actions
            .push(MixedReplayAction::EnableCatalogMatch(policy));
        let (history, _) = streamed.build(&definitions).unwrap();
        assert!(DatedMixedModule::new(history.clone()).is_err());
        let module = DatedMixedModule::build(history, true).unwrap();
        {
            let committed = module.stage(&module.initial, 2_u64.into()).unwrap();
            let mut state = module.state.borrow_mut();
            state.opened = true;
            state.committed = committed;
        }
        let at = delta.ts_init;
        let error = module
            .apply_catalog_depth(instrument, &[delta, delta], at)
            .unwrap_err();
        assert!(error.to_string().contains("chronology"));
        {
            let state = module.state.borrow();
            assert!(state.committed.pending_matches.is_empty());
            assert!(
                state.committed.depth[&instrument]
                    .last_available()
                    .is_none()
            );
        }
        module
            .apply_catalog_depth(instrument, &[delta], at)
            .unwrap();
        let next = module.stage(&module.state.borrow().committed, at).unwrap();
        assert_eq!(next.depth[&instrument].last_available(), Some(at));
    }

    #[rstest::rstest]
    fn mixed_foreign_automatic_matching_reserves_and_charges_local_wallet() {
        let venue = Venue::from("MOEX");
        let rub: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let instrument = InstrumentId::from("USDSTOCK.MOEX");
        let money = |currency, v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "stock".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: usd,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        };
        let order = CashOrderIntent {
            id: "order".into(),
            position_id: "long".into(),
            instrument,
            terms_id: "stock".into(),
            source_sha256: "a".repeat(64),
            treatment: PositionTreatment::Spot,
            side: Side::Buy,
            quantity: Decimal::from(2),
            limit: Decimal::from(4),
            fee_bound: money(usd, 2),
            at: 3_u64.into(),
            expires_at: 8_u64.into(),
        };
        let delta = |seq: u64, price: &str, at: u64| {
            OrderBookDelta::new(
                instrument,
                BookAction::Add,
                BookOrder::new(OrderSide::Sell, Price::from(price), Quantity::from(1), seq),
                0,
                seq,
                at.into(),
                at.into(),
            )
        };
        let config = |fee_currency| MixedReplayConfig {
            venue,
            dataset: "mixed-foreign-auto".into(),
            opening: money(rub, 1000),
            terms: vec![terms.clone()],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::FxConversion(MixedFxConversion {
                    id: "buy-usd".into(),
                    at: 2_u64.into(),
                    available_at: 2_u64.into(),
                    source_sha256: "c".repeat(64),
                    foreign: money(usd, 10),
                    rub_per_unit: Decimal::from(90),
                    commission: money(rub, 0),
                }),
                MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy {
                    instrument,
                    at: 3_u64.into(),
                    fee_per_unit: money(fee_currency, 1),
                    source_sha256: "b".repeat(64),
                    max_age_ns: 1,
                }),
                MixedReplayAction::ReserveCash(order.clone()),
                MixedReplayAction::MarketDelta(delta(1, "3", 4)),
                MixedReplayAction::MarketDelta(delta(2, "5", 5)),
                MixedReplayAction::MarketDelta(delta(3, "4", 6)),
            ],
        };
        assert!(DatedMixedModule::new(config(rub)).is_err());
        let module = DatedMixedModule::new(config(usd)).unwrap();
        let converted = module.stage(&module.initial, 2_u64.into()).unwrap();
        let mut reserved = module.stage(&converted, 3_u64.into()).unwrap();
        let update = module
            .wallet_update(&converted, &mut reserved, 3_u64.into())
            .unwrap();
        assert!(update.before_foreign_locked.is_empty());
        assert_eq!(update.foreign_locked, vec![native(money(usd, 10)).unwrap()]);
        assert_eq!(
            reserved.projection.balance(usd),
            Some(money(usd, 10).amount_nanos)
        );
        let mut partial = module.stage(&reserved, 4_u64.into()).unwrap();
        let update = module
            .wallet_update(&reserved, &mut partial, 4_u64.into())
            .unwrap();
        assert_eq!(
            update.before_foreign_locked,
            vec![native(money(usd, 10)).unwrap()]
        );
        assert_eq!(update.foreign_locked, vec![native(money(usd, 5)).unwrap()]);
        assert_eq!(
            partial.projection.balance(usd),
            Some(money(usd, 6).amount_nanos)
        );
        assert_eq!(
            partial.orders.cash_order("order").unwrap().quantity,
            Decimal::ONE
        );
        let outside_limit = module.stage(&partial, 5_u64.into()).unwrap();
        assert_eq!(outside_limit.projection.revision(), 2);
        let mut filled = module.stage(&outside_limit, 6_u64.into()).unwrap();
        let update = module
            .wallet_update(&outside_limit, &mut filled, 6_u64.into())
            .unwrap();
        assert_eq!(
            update.before_foreign_locked,
            vec![native(money(usd, 5)).unwrap()]
        );
        assert!(update.foreign_locked.is_empty());
        assert_eq!(filled.projection.revision(), 3);
        assert_eq!(
            filled.projection.balance(usd),
            Some(money(usd, 1).amount_nanos)
        );
        assert_eq!(
            filled.projection.balance(rub),
            Some(money(rub, 100).amount_nanos)
        );
        assert!(filled.orders.cash_order("order").is_none());
        assert_eq!(
            filled.projection.position("long").unwrap().quantity(),
            Decimal::from(2)
        );
        let replayed = module.stage(&outside_limit, 6_u64.into()).unwrap();
        assert_eq!(
            replayed.projection.committed_events(),
            filled.projection.committed_events()
        );
    }

    #[rstest::rstest]
    fn mixed_l3_matching_rejects_mismatched_evidence_without_consuming_depth() {
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let scope = FinancialScope {
            dataset: "mixed-depth".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let terms = DatedTerms {
            id: "future".into(),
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
        };
        let order = FuturesOrderIntent {
            id: "order".into(),
            position_id: "long".into(),
            instrument,
            terms_id: "future".into(),
            source_sha256: "a".repeat(64),
            formula,
            side: Side::Buy,
            quantity: Decimal::from(2),
            limit: Decimal::from(101),
            fee_bound: money(2),
            at: 2_u64.into(),
            expires_at: 8_u64.into(),
        };
        let delta = OrderBookDelta::new(
            instrument,
            BookAction::Add,
            BookOrder::new(OrderSide::Sell, Price::from("100"), Quantity::from(1), 1),
            0,
            1,
            3_u64.into(),
            3_u64.into(),
        );
        let event = |price: i64| FinancialEvent {
            scope: scope.clone(),
            event_id: "match".into(),
            source_sha256: "b".repeat(64),
            effective_at: 4_u64.into(),
            available_at: 4_u64.into(),
            sequence: 1,
            expected_revision: 0,
            action: FinancialAction::Fill {
                position_id: "long".into(),
                instrument,
                terms_id: "future".into(),
                treatment: PositionTreatment::Futures(formula),
                trade_id: "trade".into(),
                delta: Decimal::ONE,
                price: Decimal::from(price),
                accrued_per_bond: None,
                commission: money(1),
            },
        };
        let config = |price| MixedReplayConfig {
            venue,
            dataset: scope.dataset.clone(),
            opening: money(1000),
            terms: vec![terms.clone()],
            clearing: vec![],
            samples: vec![],
            max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::Reserve(order.clone()),
                MixedReplayAction::MarketDelta(delta),
                MixedReplayAction::MatchFutures {
                    order_id: "order".into(),
                    event: event(price),
                    partial: true,
                    max_age_ns: 1,
                },
            ],
        };
        let bad = DatedMixedModule::new(config(101)).unwrap();
        let good = DatedMixedModule::new(config(100)).unwrap();
        let reserved = bad.stage(&bad.initial, 2_u64.into()).unwrap();
        let visible = bad.stage(&reserved, 3_u64.into()).unwrap();
        assert!(bad.stage(&visible, 4_u64.into()).is_err());
        assert_eq!(visible.projection.revision(), 0);
        assert_eq!(
            visible.orders.order("order").unwrap().quantity,
            Decimal::from(2)
        );
        let filled = good.stage(&visible, 4_u64.into()).unwrap();
        assert_eq!(filled.projection.revision(), 1);
        assert_eq!(filled.orders.order("order").unwrap().quantity, Decimal::ONE);
        assert_eq!(
            filled.projection.balance(currency),
            Some(money(999).amount_nanos)
        );
        assert!(filled.depth[&instrument].book().best_ask_price().is_none());
        assert!(visible.depth[&instrument].book().best_ask_price().is_some());
    }
}

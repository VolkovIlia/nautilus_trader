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

//! Scheduled confirmed futures fills and clearing on a dedicated simulated
//! margin wallet. The financial projection owns all position basis and VM;
//! no generic execution event or native Position is generated.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, HashSet},
    fmt::Debug,
    rc::Rc,
};

use anyhow::Context;
use nautilus_common::{
    cache::Cache,
    messages::execution::{CancelOrder, SubmitOrder, futures::FuturesCommandLane},
};
use nautilus_core::UnixNanos;
use nautilus_execution::matching_engine::bond::{
    BondReplayDepth, FuturesFillPreview, preview_cash_futures_liquidation,
    preview_reserved_futures_limit, preview_reserved_futures_slice,
};
use nautilus_model::{
    accounts::{Account, AccountAny},
    data::{Data, InstrumentStatus, OrderBookDelta, OrderBookDeltas},
    enums::OrderStatus,
    financial::{
        CashAuthority, CashReason, DatedTerms, DeferredOptionFill, DeliveryConvention,
        DeliveryTarget, ExactMoney, ExerciseAction, FinancialAction, FinancialEvent,
        FinancialProjection, FinancialScope, FuturesCashMarginStatus, FuturesClearingResult,
        FuturesClearingSchedule, FuturesClearingSession, FuturesCollateral, FuturesOrderIntent,
        FuturesOrderReservations, OptionKind, PhysicalDelivery, PositionTreatment,
        PostedOptionCash, PostedVariationMargin, PremiumFunding, QuantityUnit, QuoteConvention,
        SettlementMode, Side, TerminalContract, TerminalSettlement, TermsBook, VariationFormula,
    },
    identifiers::{AccountId, ClientId, InstrumentId, StrategyId, Venue},
    instruments::FuturesContract,
    orderbook::OrderBook,
    orders::Order,
    types::{Currency, Money},
};
use nautilus_portfolio::{
    Portfolio,
    futures::{FuturesAccountSnapshot, FuturesFxMark, FuturesMark},
};
use nautilus_risk::engine::RiskEngine;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{
    AccountAdjustmentOutcome, ExchangeContext, IsolatedFuturesWalletUpdate, SimulationModule,
    SimulationModuleResult,
    dated_cash::DatedCashAdjustment,
    futures_order_notifications::{FuturesOrderNotification, Transition, notification},
};

/// Explicit historical execution, not a synthetic strategy fill.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduledFuturesFill {
    pub id: String,
    pub source_sha256: String,
    pub at: UnixNanos,
    pub available_at: UnixNanos,
    pub position_id: String,
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub formula: VariationFormula,
    pub delta: Decimal,
    pub price: Decimal,
    pub commission: ExactMoney,
}

/// Explicit, preloaded order lifecycle for a deterministic historical replay.
/// Historical reservations use the financial admission checks, not the live
/// `RiskEngine` dispatch or submission-rate budget.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ScheduledFuturesOrderAction {
    Reserve(FuturesOrderIntent),
    Cancel { id: String, at: UnixNanos },
}

impl ScheduledFuturesOrderAction {
    fn at(&self) -> UnixNanos {
        match self {
            Self::Reserve(order) => order.at,
            Self::Cancel { at, .. } => *at,
        }
    }
}

/// Explicit fee and source provenance for a simulated execution. The caller
/// must supply point-in-time fee evidence, not infer future actual trade fees.
#[derive(Clone, Debug)]
pub struct FuturesReplayFillEvidence {
    pub trade_id: String,
    pub source_sha256: String,
    pub available_at: UnixNanos,
    pub commission: ExactMoney,
}

/// Optional automatic matching policy. No synthetic fee, broker fill, or
/// trade identity is manufactured when evidence is unavailable.
pub trait FuturesReplayEvidence: Debug {
    /// Returns published execution evidence for the proposed fill.
    ///
    /// # Errors
    /// Returns an error if execution evidence cannot be read or verified.
    fn execution(
        &self,
        order: &FuturesOrderIntent,
        preview: &FuturesFillPreview,
        at: UnixNanos,
    ) -> anyhow::Result<Option<FuturesReplayFillEvidence>>;

    /// Evidence for a forced reduction is separate from strategy order fills.
    /// The default never invents an execution or fee.
    ///
    /// # Errors
    /// Returns an error if liquidation evidence cannot be read or verified.
    fn liquidation(
        &self,
        _position_id: &str,
        _preview: &FuturesFillPreview,
        _at: UnixNanos,
    ) -> anyhow::Result<Option<FuturesReplayFillEvidence>> {
        Ok(None)
    }
}

#[derive(Clone, Debug)]
struct MarketMatching {
    instrument: InstrumentId,
    max_age_ns: u64,
    partial: bool,
    liquidate: bool,
    evidence: Rc<dyn FuturesReplayEvidence>,
}

#[derive(Debug)]
struct FuturesEquitySampling {
    marks: BTreeMap<InstrumentId, Vec<FuturesMark>>,
    fx_marks: BTreeMap<String, Vec<FuturesFxMark>>,
    max_age_ns: u64,
    schedule: RefCell<FuturesSampleSchedule>,
}

#[derive(Debug, Default)]
struct FuturesSampleSchedule {
    start: Option<UnixNanos>,
    deadlines: Vec<UnixNanos>,
    next: usize,
    opened: bool,
    drawdown: Option<FuturesSampledDrawdown>,
}

impl FuturesEquitySampling {
    fn prepare(&self, start: UnixNanos, end: UnixNanos) -> anyhow::Result<()> {
        const DAY: u64 = 86_400_000_000_000;
        anyhow::ensure!(
            !start.is_zero() && start < end,
            "futures sampling requires explicit nonempty run window"
        );
        let mut deadlines = Vec::new();
        let mut next = (start.as_u64() - start.as_u64() % DAY).checked_add(DAY);
        while let Some(at) = next.filter(|at| *at < end.as_u64()) {
            anyhow::ensure!(deadlines.len() < 9_999, "futures sampling budget exceeded");
            deadlines.push(UnixNanos::from(at));
            next = at.checked_add(DAY);
        }
        deadlines.push(end);
        *self.schedule.borrow_mut() = FuturesSampleSchedule {
            start: Some(start),
            deadlines,
            next: 0,
            opened: false,
            drawdown: None,
        };
        Ok(())
    }

    fn fx_marks_at(
        &self,
        projection: &FinancialProjection,
        at: UnixNanos,
    ) -> anyhow::Result<Vec<FuturesFxMark>> {
        let mut cash: Vec<_> = projection
            .cash_balances()
            .filter(|cash| cash.currency.code.as_str() != "RUB" && cash.amount_nanos != 0)
            .collect();
        cash.sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));
        cash.into_iter()
            .map(|cash| {
                let series = self
                    .fx_marks
                    .get(cash.currency.code.as_str())
                    .context("missing FX mark series")?;
                let visible = series.partition_point(|mark| mark.available_at <= at);
                let mark = visible
                    .checked_sub(1)
                    .and_then(|i| series.get(i))
                    .context("no visible FX mark")?;
                anyhow::ensure!(
                    at.as_u64() - mark.observed_at.as_u64() <= self.max_age_ns,
                    "stale FX mark"
                );
                Ok(mark.clone())
            })
            .collect()
    }

    fn marks_at(
        &self,
        projection: &FinancialProjection,
        at: UnixNanos,
    ) -> anyhow::Result<Vec<FuturesMark>> {
        let instruments: BTreeSet<_> = projection
            .positions()
            .filter(|(_, position)| !position.quantity().is_zero())
            .map(|(_, position)| position.instrument())
            .collect();
        instruments
            .into_iter()
            .map(|instrument| {
                let series = self
                    .marks
                    .get(&instrument)
                    .context("missing futures mark series")?;
                // Availability is monotonic by construction: only visible records
                // can be selected, even when observation and publication differ.
                let visible = series.partition_point(|mark| mark.available_at <= at);
                let mark = visible
                    .checked_sub(1)
                    .and_then(|i| series.get(i))
                    .context("no visible futures valuation mark")?;
                anyhow::ensure!(
                    at.as_u64() - mark.observed_at.as_u64() <= self.max_age_ns,
                    "stale futures sampling mark"
                );
                Ok(mark.clone())
            })
            .collect()
    }
}

/// A committed cash maintenance/initial breach at an explicit clearing
/// boundary. This is not a continuous mark-to-market risk signal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FuturesMarginCall {
    pub at: UnixNanos,
    pub financial_revision: u64,
    pub status: FuturesCashMarginStatus,
    pub collateral_before_cancel: FuturesCollateral,
    pub collateral_after_cancel: FuturesCollateral,
    pub canceled_orders: Vec<String>,
}

/// Outcome of an automatic liquidation attempt, not a broker default claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FuturesLiquidationStop {
    MaintenanceRestored,
    AwaitingMarketUpdate,
    InsufficientExecutableDepth,
    MissingExecutionEvidence,
    NoOpenPositions,
}

/// Signed residual exposure; opposite cycles must not cancel in the report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FuturesLiquidationResidual {
    pub position_id: String,
    pub instrument: InstrumentId,
    pub quantity: Decimal,
    pub blocked_by: Option<FuturesLiquidationStop>,
}

/// Latest acknowledged attempt (or separately retained default attempt).
/// Cash collateral is not a continuous mark-to-market equity measure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FuturesLiquidationReport {
    pub at: UnixNanos,
    pub revision: u64,
    pub collateral_before: FuturesCollateral,
    pub collateral_after: FuturesCollateral,
    pub executed_slices: usize,
    pub stop: FuturesLiquidationStop,
    pub residual: Vec<FuturesLiquidationResidual>,
}

/// Absolute drawdown over observed equity net of transfers, in currency nanos.
/// No intraday extrema or unobserved values are inferred.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FuturesSampledDrawdown {
    pub samples: usize,
    pub peak_equity_nanos: i128,
    pub max_drawdown_nanos: i128,
    pub last_at: UnixNanos,
}

impl FuturesSampledDrawdown {
    fn push(previous: Option<&Self>, at: UnixNanos, equity: i128) -> anyhow::Result<Self> {
        if let Some(previous) = previous {
            anyhow::ensure!(
                at > previous.last_at,
                "non-increasing futures equity sample clock"
            );
            let peak = previous.peak_equity_nanos.max(equity);
            Ok(Self {
                samples: previous
                    .samples
                    .checked_add(1)
                    .context("equity sample count overflow")?,
                peak_equity_nanos: peak,
                max_drawdown_nanos: previous.max_drawdown_nanos.max(
                    peak.checked_sub(equity)
                        .context("equity drawdown overflow")?,
                ),
                last_at: at,
            })
        } else {
            Ok(Self {
                samples: 1,
                peak_equity_nanos: equity,
                max_drawdown_nanos: 0,
                last_at: at,
            })
        }
    }
}

/// Read-only economic report, independent of the generic native wallet stats.
/// A default is an unacknowledged terminal financial journal, not a successful
/// run. Missing marks leave equity unavailable rather than equating it to cash.
#[derive(Clone, Debug)]
pub struct FuturesRunReport {
    pub account: AccountId,
    pub at: UnixNanos,
    pub revision: u64,
    pub acknowledged_revision: u64,
    pub cash_default: bool,
    pub failed: bool,
    pub collateral: FuturesCollateral,
    pub cash_debt_nanos: i128,
    pub margin_calls: Vec<FuturesMarginCall>,
    pub residual: Vec<FuturesLiquidationResidual>,
    pub delivered_positions: Vec<FuturesDeliveredPosition>,
    pub foreign_cash: Vec<ExactMoney>,
    pub open_options: Vec<OpenOptionPosition>,
    pub pending_premiums: Vec<PendingOptionPremium>,
    pub liquidation_report: Option<FuturesLiquidationReport>,
    pub valuation: Option<FuturesAccountSnapshot>,
    pub valuation_error: Option<String>,
    /// Net deposits and withdrawals reflected in the reported wallet.
    pub net_transfers_nanos: i128,
    pub sampled_drawdown: Option<FuturesSampledDrawdown>,
}

#[derive(Clone, Debug)]
pub struct PendingOptionPremium {
    pub claim_id: String,
    pub instrument: InstrumentId,
    pub amount: ExactMoney,
    pub reserved_cash: ExactMoney,
    pub payment_at: UnixNanos,
}

/// An open option cycle is not a futures liquidation residual.
#[derive(Clone, Debug)]
pub struct OpenOptionPosition {
    pub position_id: String,
    pub instrument: InstrumentId,
    pub treatment: PositionTreatment,
    pub quantity: Decimal,
    pub cutoff: UnixNanos,
}

/// Securities received by physical settlement, retained even without marks.
#[derive(Clone, Debug)]
pub struct FuturesDeliveredPosition {
    pub position_id: String,
    pub instrument: InstrumentId,
    pub quantity: Decimal,
    pub basis_nanos: i128,
    pub financial_origin: String,
}

/// Terminal negative-cash outcome. The staged projection contains the
/// actual loss and residual positions, but was not acknowledged by the
/// nonnegative native wallet. It must not be reported as a successful run.
#[derive(Clone, Debug)]
pub struct FuturesCashDefault {
    pub at: UnixNanos,
    pub acknowledged_revision: u64,
    pub collateral: FuturesCollateral,
    pub projection: FinancialProjection,
    pub margin_calls: Vec<FuturesMarginCall>,
    pub liquidation_report: Option<FuturesLiquidationReport>,
    reservations: FuturesOrderReservations,
}

#[derive(Clone, Debug)]
struct ReplayState {
    sessions: super::replay_sessions::ReplaySessions,
    projection: FinancialProjection,
    clearing: FuturesClearingSchedule,
    next_cash: usize,
    next_fill: usize,
    next_option_fill: usize,
    next_option_settlement: usize,
    next_option_cutoff: usize,
    next_expiry_settlement: usize,
    next_order_action: usize,
    reservations: FuturesOrderReservations,
    last_clearing: Option<FuturesClearingResult>,
    native_margin: Option<(Money, Money)>,
    depth: Option<BondReplayDepth>,
    last_market_match: Option<UnixNanos>,
    notifications: Vec<FuturesOrderNotification>,
    margin_calls: Vec<FuturesMarginCall>,
    liquidation_report: Option<FuturesLiquidationReport>,
}

#[derive(Debug)]
struct State {
    committed: ReplayState,
    pending: Option<ReplayState>,
    failed: bool,
    cash_default: Option<FuturesCashDefault>,
}

/// Replays explicit futures executions and clearing sessions at native engine
/// deadlines. A single net cash adjustment is acknowledged before the
/// financial projection advances. Gross collateral is mirrored in `MarginAccount`;
/// generic native trading must not share this account.
#[derive(Debug)]
pub struct DatedFuturesClearingModule {
    venue: Venue,
    account: AccountId,
    opening: ExactMoney,
    book: TermsBook,
    cash_adjustments: Vec<DatedCashAdjustment>,
    fills: Vec<ScheduledFuturesFill>,
    option_fills: Vec<ScheduledOptionFill>,
    option_settlements: Vec<ScheduledOptionSettlement>,
    option_cutoffs: Vec<(UnixNanos, String)>,
    premium_payment_sources: BTreeMap<String, String>,
    expiry_settlements: Vec<ScheduledFuturesExpiry>,
    order_actions: Vec<ScheduledFuturesOrderAction>,
    fill_orders: BTreeMap<String, String>,
    liquidation_fills: BTreeSet<String>,
    deadlines: Vec<UnixNanos>,
    matching: Option<MarketMatching>,
    equity_sampling: Option<FuturesEquitySampling>,
    cancel_on_margin_call: bool,
    runtime_contract: RefCell<Option<FuturesContract>>,
    runtime_cache: RefCell<Option<Rc<RefCell<Cache>>>>,
    runtime_open: Cell<bool>,
    published_notifications: Cell<usize>,
    publishing_notifications: Cell<bool>,
    initial: ReplayState,
    state: RefCell<State>,
}

/// Versioned, data-only configuration for historical futures executions.
/// Source records must be authenticated by the caller before configuration.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalFuturesReplayConfig {
    pub schema: String,
    pub venue: Venue,
    pub dataset: String,
    pub opening_cash_nanos: String,
    pub terms: Vec<DatedTerms>,
    pub fills: Vec<ScheduledFuturesFill>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cash_adjustments: Vec<DatedCashAdjustment>,
    #[serde(default)]
    pub option_fills: Vec<ScheduledOptionFill>,
    #[serde(default)]
    pub option_settlements: Vec<ScheduledOptionSettlement>,
    pub sessions: Vec<FuturesClearingSession>,
    #[serde(default)]
    pub expiry_settlements: Vec<ScheduledFuturesExpiry>,
    #[serde(default)]
    pub order_actions: Vec<ScheduledFuturesOrderAction>,
    #[serde(default)]
    pub fill_orders: BTreeMap<String, String>,
    #[serde(default)]
    pub liquidation_fills: BTreeSet<String>,
    #[serde(default)]
    pub cancel_on_margin_call: bool,
    pub equity_sampling: Option<HistoricalFuturesSamplingConfig>,
}

/// A confirmed option trade, with explicit premium or margined economics.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduledOptionFill {
    pub id: String,
    pub instrument: InstrumentId,
    pub position_id: String,
    pub terms_id: String,
    pub source_sha256: String,
    pub at: UnixNanos,
    pub cutoff: UnixNanos,
    pub treatment: PositionTreatment,
    pub delta: Decimal,
    pub price: Decimal,
    pub commission: ExactMoney,
    #[serde(default)]
    pub deferred_premium: Option<ScheduledDeferredPremium>,
}

/// Explicit scheduled payment evidence for a premium-style trade.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduledDeferredPremium {
    pub claim_id: String,
    pub payment_at: UnixNanos,
    pub source_sha256: String,
}

/// Confirmed exercise, assignment or lapse. No inferred exercise decisions.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduledOptionSettlement {
    pub at: UnixNanos,
    pub available_at: UnixNanos,
    pub source_sha256: String,
    pub instruction: TerminalSettlement,
}

/// Explicit terminal settlement at the exchange's contract expiry boundary.
/// The digest must match the applicable authenticated dated terms publication.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduledFuturesExpiry {
    pub id: String,
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub source_sha256: String,
    pub at: UnixNanos,
    pub available_at: UnixNanos,
    pub price: Decimal,
    pub formula: VariationFormula,
    pub fee_per_contract: Decimal,
    #[serde(default)]
    pub delivery: Option<PhysicalDelivery>,
}

/// A sourced constant per-contract commission and variation convention for
/// a bounded historical simulation interval. Not an actual broker execution.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FuturesStrategyFeePolicy {
    pub source_sha256: String,
    pub available_at: UnixNanos,
    pub effective_from: UnixNanos,
    pub effective_to: UnixNanos,
    pub commission_per_contract: ExactMoney,
    pub formula: VariationFormula,
}

impl FuturesStrategyFeePolicy {
    pub(crate) fn validate(&self, currency: Currency) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.available_at.is_zero()
                && !self.effective_from.is_zero()
                && self.effective_from < self.effective_to
                && self.commission_per_contract.currency == currency
                && self.commission_per_contract.amount_nanos >= 0
                && self.source_sha256.len() == 64
                && self
                    .source_sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid sourced futures strategy fee policy"
        );
        native_money(self.commission_per_contract)?;
        Ok(())
    }

    fn visible(&self, at: UnixNanos) -> bool {
        self.available_at <= at && self.effective_from <= at && at < self.effective_to
    }

    fn fee(&self, quantity: Decimal) -> anyhow::Result<ExactMoney> {
        anyhow::ensure!(
            quantity > Decimal::ZERO && quantity.fract().is_zero(),
            "strategy fee requires positive whole contracts"
        );
        let count = quantity.normalize().to_string().parse::<i128>()?;
        let amount_nanos = self
            .commission_per_contract
            .amount_nanos
            .checked_mul(count)
            .context("futures strategy commission overflow")?;
        Ok(ExactMoney {
            currency: self.commission_per_contract.currency,
            amount_nanos,
        })
    }

    pub(crate) fn submission(
        &self,
        command: &SubmitOrder,
        at: UnixNanos,
    ) -> anyhow::Result<(VariationFormula, ExactMoney)> {
        let expiry = command
            .order_init
            .expire_time
            .context("missing futures expiration")?;
        anyhow::ensure!(
            self.visible(at) && expiry <= self.effective_to,
            "futures fee policy not visible or does not cover order lifetime"
        );
        Ok((
            self.formula,
            self.fee(command.order_init.quantity.as_decimal())?,
        ))
    }

    fn simulated_fill(
        &self,
        kind: &str,
        id: &str,
        preview: &FuturesFillPreview,
        at: UnixNanos,
    ) -> anyhow::Result<Option<FuturesReplayFillEvidence>> {
        if !self.visible(at) {
            return Ok(None);
        }
        // Stateless deterministic simulation identity; reset does not depend
        // on a counter or fabricate a historical exchange trade identifier.
        let key = serde_json::to_vec(&(
            kind,
            id,
            preview.instrument.to_string(),
            at.as_u64(),
            preview.source_sequence,
            preview.price.as_decimal().normalize().to_string(),
            preview.quantity.as_decimal().normalize().to_string(),
        ))?;
        // Native TradeId is limited to 36 ASCII bytes. Retain 128 hash bits.
        let digest = blake3::hash(&key).to_hex();
        let trade_id = format!("sim-{}", &digest.as_str()[..32]);
        Ok(Some(FuturesReplayFillEvidence {
            trade_id,
            source_sha256: self.source_sha256.clone(),
            available_at: self.available_at,
            commission: self.fee(preview.quantity.as_decimal())?,
        }))
    }
}

impl FuturesReplayEvidence for FuturesStrategyFeePolicy {
    fn execution(
        &self,
        order: &FuturesOrderIntent,
        preview: &FuturesFillPreview,
        at: UnixNanos,
    ) -> anyhow::Result<Option<FuturesReplayFillEvidence>> {
        anyhow::ensure!(
            order.formula == self.formula,
            "futures strategy formula changed"
        );
        self.simulated_fill("order", &order.id, preview, at)
    }

    fn liquidation(
        &self,
        position_id: &str,
        preview: &FuturesFillPreview,
        at: UnixNanos,
    ) -> anyhow::Result<Option<FuturesReplayFillEvidence>> {
        self.simulated_fill("liquidation", position_id, preview, at)
    }
}

/// Data-only configuration for one routed strategy and one native L3 contract.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FuturesStrategyReplayConfig {
    pub schema: String,
    pub historical: HistoricalFuturesReplayConfig,
    pub strategy_id: StrategyId,
    pub client_id: Option<ClientId>,
    pub max_depth_age_ns: u64,
    pub fee_policy: FuturesStrategyFeePolicy,
    #[serde(default)]
    pub partial: bool,
    #[serde(default)]
    pub liquidate: bool,
}

impl FuturesStrategyReplayConfig {
    pub(crate) fn build(
        self,
        contract: &FuturesContract,
    ) -> anyhow::Result<(
        DatedFuturesClearingModule,
        Money,
        Rc<FuturesStrategyFeePolicy>,
    )> {
        anyhow::ensure!(
            self.schema == "nautilus-futures-strategy-replay/v1"
                && self.historical.venue == contract.id.venue
                && self.historical.fills.is_empty()
                && self.historical.order_actions.is_empty()
                && self.historical.option_fills.is_empty()
                && self.historical.option_settlements.is_empty()
                && self.historical.fill_orders.is_empty()
                && self.historical.liquidation_fills.is_empty()
                && self
                    .historical
                    .expiry_settlements
                    .iter()
                    .all(|e| e.delivery.is_none())
                && self
                    .historical
                    .terms
                    .iter()
                    .all(|t| t.instrument == contract.id)
                && self
                    .historical
                    .sessions
                    .iter()
                    .flat_map(|s| &s.marks)
                    .all(|m| m.instrument == contract.id && m.formula == self.fee_policy.formula)
                && self
                    .historical
                    .equity_sampling
                    .as_ref()
                    .is_none_or(|s| s.marks.iter().all(
                        |m| m.instrument == contract.id && m.formula == self.fee_policy.formula
                    )),
            "invalid isolated futures strategy replay configuration"
        );
        self.fee_policy.validate(contract.currency)?;
        let policy = Rc::new(self.fee_policy);
        let (module, balance) = self.historical.build()?;
        let mut module =
            module.with_market_matching(contract.id, self.max_depth_age_ns, policy.clone())?;
        if self.partial {
            module = module.with_partial_market_matching()?;
        }

        if self.liquidate {
            module = module.with_market_liquidation()?;
        }
        module.validate_market_contract(contract)?;
        Ok((module, balance, policy))
    }
}

/// Independent valuation evidence, not inferred from execution prices.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalFuturesSamplingConfig {
    pub marks: Vec<HistoricalFuturesMark>,
    #[serde(default)]
    pub fx_marks: Vec<FuturesFxMark>,
    pub max_age_ns: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalFuturesMark {
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub source_sha256: String,
    pub observed_at: UnixNanos,
    pub available_at: UnixNanos,
    pub price: Decimal,
    pub formula: VariationFormula,
}

impl HistoricalFuturesReplayConfig {
    /// Build a fresh, isolated native replay before changing engine state.
    ///
    /// # Errors
    /// Returns an error if it encounters unsupported schema, foreign terms and invalid replay
    /// evidence.
    pub(crate) fn build(self) -> anyhow::Result<(DatedFuturesClearingModule, Money)> {
        anyhow::ensure!(
            self.schema == "nautilus-historical-futures-replay/v1",
            "unsupported historical futures replay schema"
        );
        let currency = "RUB".parse()?;
        let amount_nanos = self
            .opening_cash_nanos
            .parse::<i128>()
            .context("invalid opening_cash_nanos integer string")?;
        anyhow::ensure!(self.terms.len() <= 100_000 && self.sessions.len() <= 10_000
            && self.terms.iter().all(|terms| {
                let physical_delivery = self.expiry_settlements.iter().any(|e| matches!(
                    e.delivery.as_ref().map(|d| &d.target),
                    Some(DeliveryTarget::Position { instrument, .. }) if *instrument == terms.instrument));
                let premium_option = self.option_fills.iter().any(|f|
                    f.instrument == terms.instrument && f.treatment == PositionTreatment::PremiumOption);
                let spot_option_delivery = self.option_settlements.iter().any(|s| matches!(
                    s.instruction.delivery.as_ref().map(|d| &d.target),
                    Some(DeliveryTarget::Position { instrument, treatment: PositionTreatment::Spot, .. })
                        if *instrument == terms.instrument));
                terms.instrument.venue == self.venue && terms.money.currency == currency
                    && (matches!(terms.money.quotation, QuoteConvention::Points { .. })
                        || (matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit)
                            && (physical_delivery || premium_option || spot_option_delivery)))
            }),
            "invalid historical futures term inventory");
        let opening = ExactMoney {
            currency,
            amount_nanos,
        };
        let balance = native_money(opening)?;
        let account = AccountId::from(format!("{}-001", self.venue).as_str());
        let mut module = DatedFuturesClearingModule::new(
            self.venue,
            account,
            self.dataset,
            opening,
            self.terms,
            self.fills,
            self.sessions,
        )?;

        if !self.order_actions.is_empty()
            || !self.fill_orders.is_empty()
            || !self.liquidation_fills.is_empty()
        {
            module = module.with_order_schedule_and_liquidations(
                self.order_actions,
                self.fill_orders,
                self.liquidation_fills,
            )?;
        }

        if !self.expiry_settlements.is_empty() {
            module = module.with_expiry_settlements(self.expiry_settlements)?;
        }

        if !self.option_fills.is_empty() || !self.option_settlements.is_empty() {
            module = module.with_option_schedule(self.option_fills, self.option_settlements)?;
        }

        if self.cancel_on_margin_call {
            module = module.with_margin_call_cancellation();
        }

        if let Some(sampling) = self.equity_sampling {
            let marks = sampling
                .marks
                .into_iter()
                .map(|mark| FuturesMark {
                    instrument: mark.instrument,
                    terms_id: mark.terms_id,
                    source_sha256: mark.source_sha256,
                    observed_at: mark.observed_at,
                    available_at: mark.available_at,
                    price: mark.price,
                    formula: mark.formula,
                })
                .collect();
            module = module.with_equity_sampling_and_fx(
                marks,
                sampling.fx_marks,
                sampling.max_age_ns,
            )?;
        }

        if !self.cash_adjustments.is_empty() {
            module = module.with_cash_adjustments(self.cash_adjustments)?;
        }
        Ok((module, balance))
    }
}

fn native_money(value: ExactMoney) -> anyhow::Result<Money> {
    let decimal = Decimal::try_from_i128_with_scale(value.amount_nanos, 9)?;
    let money = Money::from_decimal_exact(decimal, value.currency)?;
    anyhow::ensure!(
        money.as_decimal() == decimal,
        "inexact native futures wallet amount"
    );
    Ok(money)
}

impl DatedFuturesClearingModule {
    fn foreign_wallets(&self, projection: &FinancialProjection) -> anyhow::Result<Vec<Money>> {
        let mut balances: Vec<_> = projection
            .cash_balances()
            .filter(|cash| cash.currency != self.opening.currency)
            .collect();
        balances.sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));
        balances.into_iter().map(native_money).collect()
    }

    pub(crate) fn starting_balances(&self) -> anyhow::Result<Vec<Money>> {
        let mut balances = vec![native_money(self.opening)?];
        balances.extend(self.foreign_wallets(&self.initial.projection)?);
        Ok(balances)
    }

    /// Schedule explicit RUB movements before orders at their effective time.
    /// Source order is retained for simultaneous movements.
    ///
    /// # Errors
    /// Returns an error if a movement is invalid, repeated or outside the schedule budget.
    pub fn with_cash_adjustments(
        mut self,
        mut events: Vec<DatedCashAdjustment>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.cash_adjustments.is_empty() && !events.is_empty() && events.len() <= 10_000,
            "invalid futures cash schedule"
        );
        let mut ids = HashSet::new();

        for event in &events {
            event.validate()?;
            anyhow::ensure!(
                ids.insert(event.event_id.as_str()),
                "duplicate futures cash event"
            );
        }
        events.sort_by_key(|event| event.effective_at);
        self.deadlines
            .extend(events.iter().map(|event| event.effective_at));
        self.deadlines.sort_unstable();
        self.deadlines.dedup();
        self.cash_adjustments = events;
        Ok(self)
    }

    /// Build a deterministic replay from explicit historical fills and marks.
    /// At a shared timestamp, fills precede clearing in supplied fill order.
    /// # Errors
    /// Returns an error if it encounters invalid scope, clocks, duplicate trade IDs or foreign
    /// instruments.
    pub fn new(
        venue: Venue,
        account: AccountId,
        dataset: String,
        opening: ExactMoney,
        terms: Vec<DatedTerms>,
        mut fills: Vec<ScheduledFuturesFill>,
        sessions: Vec<FuturesClearingSession>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            opening.currency.code.as_str() == "RUB" && opening.amount_nanos >= 0,
            "nonnegative RUB opening cash required"
        );
        native_money(opening)?;
        anyhow::ensure!(
            fills.len() <= 10_000,
            "futures fill inventory limit exceeded"
        );
        let scope = FinancialScope {
            dataset,
            account: account.to_string(),
            environment: "backtest".into(),
        };
        let book = TermsBook::new(terms)?;
        let mut deadlines = BTreeSet::new();
        let mut ids = HashSet::new();
        // Stable sort preserves explicit source ordering for simultaneous fills.
        fills.sort_by_key(|fill| fill.at);
        for fill in &fills {
            anyhow::ensure!(
                !fill.id.is_empty()
                    && fill.id.len() <= 480
                    && ids.insert(fill.id.as_str())
                    && !fill.at.is_zero()
                    && fill.available_at == fill.at
                    && fill.instrument.venue == venue
                    && !fill.delta.is_zero()
                    && fill.commission.currency == opening.currency,
                "invalid scheduled futures fill"
            );
            let terms = book.resolve(fill.instrument, fill.at, fill.available_at)?;
            anyhow::ensure!(
                terms.id == fill.terms_id
                    && terms.money.currency == opening.currency
                    && matches!(terms.money.quotation, QuoteConvention::Points { .. }),
                "invalid scheduled futures fill terms"
            );
            deadlines.insert(fill.at);
        }

        for session in &sessions {
            anyhow::ensure!(
                session
                    .marks
                    .iter()
                    .all(|mark| mark.instrument.venue == venue),
                "clearing mark outside venue"
            );
            deadlines.insert(session.at);
        }
        let clearing = FuturesClearingSchedule::new(scope.clone(), opening.currency, sessions)?;
        let reservations = FuturesOrderReservations::new(scope.clone(), opening.currency)?;
        let projection = FinancialProjection::new(scope, CashAuthority::Calculated, vec![opening])?;
        let initial = ReplayState {
            sessions: super::replay_sessions::ReplaySessions::default(),
            projection,
            clearing,
            next_cash: 0,
            next_fill: 0,
            next_option_fill: 0,
            next_option_settlement: 0,
            next_option_cutoff: 0,
            next_expiry_settlement: 0,
            next_order_action: 0,
            reservations,
            last_clearing: None,
            native_margin: None,
            depth: None,
            last_market_match: None,
            notifications: Vec::new(),
            margin_calls: Vec::new(),
            liquidation_report: None,
        };
        Ok(Self {
            venue,
            account,
            opening,
            book,
            fills,
            cash_adjustments: Vec::new(),
            option_fills: Vec::new(),
            option_settlements: Vec::new(),
            option_cutoffs: Vec::new(),
            premium_payment_sources: BTreeMap::new(),
            expiry_settlements: Vec::new(),
            order_actions: Vec::new(),
            fill_orders: BTreeMap::new(),
            liquidation_fills: BTreeSet::new(),
            deadlines: deadlines.into_iter().collect(),
            matching: None,
            equity_sampling: None,
            cancel_on_margin_call: false,
            runtime_contract: RefCell::new(None),
            runtime_cache: RefCell::new(None),
            runtime_open: Cell::new(false),
            published_notifications: Cell::new(0),
            publishing_notifications: Cell::new(false),
            state: RefCell::new(State {
                committed: initial.clone(),
                pending: None,
                failed: false,
                cash_default: None,
            }),
            initial,
        })
    }

    /// Opt in to a preloaded reservation lifecycle. Every confirmed fill must
    /// be linked to one unique reserved order. Expiry precedes actions, actions
    /// precede fills, and clearing follows fills at a common timestamp.
    /// # Errors
    /// Returns an error if it encounters inconsistent order/fill links, clocks, and venue
    /// ownership.
    pub fn with_order_schedule(
        self,
        actions: Vec<ScheduledFuturesOrderAction>,
        fill_orders: BTreeMap<String, String>,
    ) -> anyhow::Result<Self> {
        self.with_order_schedule_and_liquidations(actions, fill_orders, BTreeSet::new())
    }

    /// Replay explicitly sourced forced reductions alongside reserved fills.
    /// Liquidation IDs must refer to preconfirmed fills, never inferred market
    /// executions. Risk admission verifies a cash maintenance breach, no open
    /// reservations and a strict reduction of the existing position.
    ///
    /// # Errors
    /// Returns an error if it encounters missing, unknown or overlapping fill links and invalid
    /// schedules.
    pub fn with_order_schedule_and_liquidations(
        mut self,
        mut actions: Vec<ScheduledFuturesOrderAction>,
        fill_orders: BTreeMap<String, String>,
        liquidation_fills: BTreeSet<String>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.order_actions.is_empty()
                && self.fill_orders.is_empty()
                && self.liquidation_fills.is_empty()
                && self.matching.is_none()
                && self.option_fills.is_empty()
                && !actions.is_empty()
                && actions.len() <= 10_000
                && self.state.borrow().committed.projection.revision() == 0
                && self.state.borrow().committed.next_order_action == 0,
            "invalid or repeated futures order schedule"
        );
        anyhow::ensure!(
            fill_orders.len().checked_add(liquidation_fills.len()) == Some(self.fills.len())
                && self
                    .fills
                    .iter()
                    .all(|fill| fill_orders.contains_key(&fill.id)
                        != liquidation_fills.contains(&fill.id)),
            "every futures fill must reference exactly one reservation or sourced liquidation"
        );
        let mut ids = HashSet::new();
        let mut deadlines: BTreeSet<_> = self.deadlines.iter().copied().collect();

        for action in &actions {
            anyhow::ensure!(!action.at().is_zero(), "invalid futures order deadline");
            deadlines.insert(action.at());
            if let ScheduledFuturesOrderAction::Reserve(order) = action {
                anyhow::ensure!(
                    order.instrument.venue == self.venue
                        && order.at < order.expires_at
                        && self
                            .expiry_settlements
                            .iter()
                            .all(|expiry| expiry.instrument != order.instrument
                                || (order.expires_at <= expiry.at
                                    && order.formula == expiry.formula))
                        && ids.insert(order.id.clone()),
                    "invalid or duplicate scheduled futures order"
                );
                deadlines.insert(order.expires_at);
            }
        }
        let mut linked = HashSet::new();
        anyhow::ensure!(
            fill_orders
                .values()
                .all(|id| ids.contains(id) && linked.insert(id)),
            "missing or multiply linked futures reservation"
        );
        actions.sort_by_key(ScheduledFuturesOrderAction::at);
        self.order_actions = actions;
        self.fill_orders = fill_orders;
        self.liquidation_fills = liquidation_fills;
        self.deadlines = deadlines.into_iter().collect();
        Ok(self)
    }

    /// Schedule explicit cash or supported security settlement of remaining positions in each
    /// expiring contract. No synthetic closing trade or book liquidity is used.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent terms, source clocks, duplicate contracts,
    /// or any confirmed fill or scheduled reservation beyond the contract expiry.
    pub fn with_expiry_settlements(
        mut self,
        mut settlements: Vec<ScheduledFuturesExpiry>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.expiry_settlements.is_empty()
                && settlements.len() <= 10_000
                && self.state.borrow().committed.projection.revision() == 0,
            "invalid or repeated futures expiry schedule"
        );
        let mut instruments = HashSet::new();
        let mut ids = HashSet::new();
        let mut deadlines: BTreeSet<_> = self.deadlines.iter().copied().collect();

        for expiry in &settlements {
            let terms = self
                .book
                .resolve(expiry.instrument, expiry.at, expiry.available_at)?;
            anyhow::ensure!(
                expiry.instrument.venue == self.venue
                    && !expiry.at.is_zero()
                    && !expiry.available_at.is_zero()
                    && expiry.available_at <= expiry.at
                    && !expiry.id.is_empty()
                    && expiry.id.len() <= 256
                    && ids.insert(expiry.id.clone())
                    && instruments.insert(expiry.instrument)
                    && terms.id == expiry.terms_id
                    && terms.source_sha256 == expiry.source_sha256
                    && self
                        .book
                        .resolve(expiry.instrument, expiry.at, expiry.at)?
                        .id
                        == terms.id
                    && terms.money.currency == self.opening.currency
                    && matches!(terms.money.quotation, QuoteConvention::Points { .. })
                    && expiry.fee_per_contract >= Decimal::ZERO
                    && self
                        .option_fills
                        .iter()
                        .all(|f| f.instrument != expiry.instrument)
                    && self.fills.iter().all(|f| f.instrument != expiry.instrument
                        || (f.at < expiry.at && f.formula == expiry.formula))
                    && self.order_actions.iter().all(|action| match action {
                        ScheduledFuturesOrderAction::Reserve(order) =>
                            order.instrument != expiry.instrument
                                || (order.expires_at <= expiry.at
                                    && order.formula == expiry.formula),
                        ScheduledFuturesOrderAction::Cancel { .. } => true,
                    }),
                "invalid sourced futures expiry"
            );
            terms
                .money
                .consideration(expiry.price, Decimal::ONE, QuantityUnit::Native)?;

            if let Some(delivery) = &expiry.delivery {
                if let DeliveryTarget::Currency { currency } = &delivery.target {
                    anyhow::ensure!(
                        *currency != self.opening.currency
                            && delivery.convention == DeliveryConvention::StrikeBasis
                            && delivery.units_per_contract > Decimal::ZERO
                            && delivery.basis_price > Decimal::ZERO
                            && delivery.underlying_point_value == Decimal::ONE,
                        "invalid futures currency delivery terms"
                    );
                    deadlines.insert(expiry.at);
                    continue;
                }
                let DeliveryTarget::Position {
                    position_id,
                    instrument,
                    terms_id,
                    treatment: PositionTreatment::Spot,
                    expiry: None,
                } = &delivery.target
                else {
                    anyhow::bail!("unsupported futures delivery target");
                };
                let underlying = self
                    .book
                    .resolve(*instrument, expiry.at, expiry.available_at)?;
                anyhow::ensure!(
                    *instrument != expiry.instrument
                        && instrument.venue == self.venue
                        && !position_id.is_empty()
                        && position_id.len() <= 256
                        && delivery.convention == DeliveryConvention::StrikeBasis
                        && delivery.units_per_contract > Decimal::ZERO
                        && delivery.basis_price > Decimal::ZERO
                        && delivery.underlying_point_value == Decimal::ONE
                        && &underlying.id == terms_id
                        && self.book.resolve(*instrument, expiry.at, expiry.at)?.id
                            == underlying.id
                        && underlying.money.currency == self.opening.currency
                        && matches!(underlying.money.quotation, QuoteConvention::CurrencyPerUnit)
                        && self.fills.iter().all(|f| f.instrument != *instrument)
                        && self
                            .option_fills
                            .iter()
                            .all(|f| f.instrument != *instrument && &f.position_id != position_id)
                        && self.order_actions.iter().all(|action| match action {
                            ScheduledFuturesOrderAction::Reserve(order) =>
                                order.instrument != *instrument,
                            ScheduledFuturesOrderAction::Cancel { .. } => true,
                        }),
                    "invalid futures security delivery terms"
                );
                underlying.money.consideration(
                    delivery.basis_price,
                    delivery.units_per_contract,
                    QuantityUnit::Native,
                )?;
            }
            deadlines.insert(expiry.at);
        }
        // Declare every currency wallet at revision zero. No foreign opening
        // capital is inferred; ownership can arise only through actual delivery.
        let mut opening: Vec<_> = self.initial.projection.cash_balances().collect();

        for expiry in &settlements {
            if let Some(PhysicalDelivery {
                target: DeliveryTarget::Currency { currency },
                ..
            }) = &expiry.delivery
                && !opening.iter().any(|cash| cash.currency == *currency)
            {
                opening.push(ExactMoney {
                    currency: *currency,
                    amount_nanos: 0,
                });
            }
        }
        let projection = FinancialProjection::new(
            self.initial.projection.scope().clone(),
            CashAuthority::Calculated,
            opening,
        )?;
        self.initial.projection = projection.clone();
        self.state.get_mut().committed.projection = projection;
        settlements.sort_by_key(|expiry| (expiry.at, expiry.instrument));
        self.expiry_settlements = settlements;
        self.deadlines = deadlines.into_iter().collect();
        Ok(self)
    }

    /// Historical options use explicit position cycles and confirmed terminal settlement.
    /// The cutoff is a hard boundary even when no terminal record is supplied.
    ///
    /// # Errors
    /// Returns an error if the operation encounters duplicate or invalid option schedule evidence.
    pub fn with_option_schedule(
        mut self,
        mut fills: Vec<ScheduledOptionFill>,
        mut settlements: Vec<ScheduledOptionSettlement>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.option_fills.is_empty()
                && self.option_settlements.is_empty()
                && self.matching.is_none()
                && self.order_actions.is_empty()
                && self.state.borrow().committed.projection.revision() == 0
                && !fills.is_empty()
                && fills.len() <= 10_000
                && settlements.len() <= 10_000,
            "invalid or repeated historical option schedule"
        );
        let mut cycles = BTreeMap::new();
        let mut contracts = BTreeMap::new();
        let mut trades = HashSet::new();
        let mut deadlines: BTreeSet<_> = self.deadlines.iter().copied().collect();

        for f in &fills {
            let terms = self.book.resolve(f.instrument, f.at, f.at)?;
            anyhow::ensure!(
                f.instrument.venue == self.venue
                    && !f.at.is_zero()
                    && f.at < f.cutoff
                    && !f.id.is_empty()
                    && f.id.len() <= 480
                    && !f.position_id.is_empty()
                    && f.position_id.len() <= 512
                    && trades.insert((f.instrument, f.id.clone()))
                    && !f.delta.is_zero()
                    && f.price >= Decimal::ZERO
                    && f.commission.currency == self.opening.currency
                    && f.commission.amount_nanos >= 0
                    && terms.id == f.terms_id
                    && terms.money.currency == self.opening.currency
                    && f.source_sha256.len() == 64
                    && f.source_sha256
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    && (match f.treatment {
                        PositionTreatment::PremiumOption => matches!(
                            terms.money.quotation,
                            QuoteConvention::Points { .. } | QuoteConvention::CurrencyPerUnit
                        ),
                        PositionTreatment::MarginedOption(_) =>
                            matches!(terms.money.quotation, QuoteConvention::Points { .. }),
                        _ => false,
                    })
                    && self
                        .fills
                        .iter()
                        .all(|other| other.instrument != f.instrument
                            && other.position_id != f.position_id)
                    && self
                        .expiry_settlements
                        .iter()
                        .all(|expiry| expiry.instrument != f.instrument
                            && !matches!(expiry.delivery.as_ref().map(|d| &d.target),
                        Some(DeliveryTarget::Position { instrument, position_id, .. })
                        if *instrument == f.instrument || position_id == &f.position_id)),
                "invalid historical option fill"
            );
            terms
                .money
                .consideration(f.price, f.delta, QuantityUnit::Native)?;

            if let Some(premium) = &f.deferred_premium {
                anyhow::ensure!(
                    f.treatment == PositionTreatment::PremiumOption
                        && premium.payment_at > f.at
                        && !premium.claim_id.is_empty()
                        && premium.claim_id.len() <= 512
                        && premium.claim_id.trim() == premium.claim_id
                        && premium.source_sha256.len() == 64
                        && premium
                            .source_sha256
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                        && self
                            .premium_payment_sources
                            .insert(premium.claim_id.clone(), premium.source_sha256.clone())
                            .is_none(),
                    "invalid or duplicate deferred option premium"
                );
                deadlines.insert(premium.payment_at);
            }
            let identity = (f.instrument, f.treatment, f.cutoff);
            anyhow::ensure!(
                *cycles.entry(f.position_id.clone()).or_insert(identity) == identity
                    && *contracts
                        .entry(f.instrument)
                        .or_insert((f.treatment, f.cutoff))
                        == (f.treatment, f.cutoff),
                "inconsistent option cycle or contract identity"
            );
            deadlines.insert(f.at);
            deadlines.insert(f.cutoff);
        }
        let mut terminal_cycles = HashSet::new();
        let mut delivered_futures_cycles = HashSet::new();

        for s in &settlements {
            let i = &s.instruction;
            let &(instrument, _, cutoff) = cycles
                .get(&i.position_id)
                .context("unknown option settlement cycle")?;
            let TerminalContract::Option {
                cutoff: declared,
                decision_at,
                action,
                strike,
                settlement_price,
                units_per_contract,
                underlying_point_value,
                ..
            } = i.contract
            else {
                anyhow::bail!("option schedule requires option terminal instruction");
            };
            let terms = self.book.resolve(i.instrument, s.at, s.available_at)?;
            anyhow::ensure!(
                !s.at.is_zero()
                    && !s.available_at.is_zero()
                    && s.available_at <= s.at
                    && s.at <= cutoff
                    && decision_at <= s.at
                    && declared == cutoff
                    && i.settlement_at == s.at
                    && i.instrument == instrument
                    && terms.id == i.terms_id
                    && terms.source_sha256 == s.source_sha256
                    && self.book.resolve(i.instrument, s.at, s.at)?.id == terms.id
                    && terminal_cycles.insert(i.position_id.clone())
                    && fills
                        .iter()
                        .all(|f| f.position_id != i.position_id || f.at < s.at),
                "invalid or duplicate historical option settlement"
            );

            match (&i.mode, &i.delivery) {
                (SettlementMode::Cash, None) => {}
                (SettlementMode::Security(target), Some(delivery))
                    if action != ExerciseAction::Lapse =>
                {
                    let DeliveryTarget::Position {
                        position_id,
                        instrument,
                        terms_id,
                        treatment,
                        expiry,
                    } = &delivery.target
                    else {
                        anyhow::bail!("option delivery requires a position target");
                    };
                    let underlying = self.book.resolve(*instrument, s.at, s.available_at)?;
                    anyhow::ensure!(
                        target == instrument
                            && *instrument != i.instrument
                            && instrument.venue == self.venue
                            && !position_id.is_empty()
                            && position_id.len() <= 512
                            && !cycles.contains_key(position_id)
                            && !contracts.contains_key(instrument)
                            && &underlying.id == terms_id
                            && underlying.money.currency == self.opening.currency
                            && self.book.resolve(*instrument, s.at, s.at)?.id == underlying.id
                            && delivery.units_per_contract == units_per_contract
                            && delivery.underlying_point_value == underlying_point_value
                            && units_per_contract > Decimal::ZERO
                            && underlying_point_value > Decimal::ZERO,
                        "invalid option delivery identity or economics"
                    );

                    match treatment {
                        PositionTreatment::Spot => {
                            anyhow::ensure!(
                                expiry.is_none()
                                    && delivery.convention == DeliveryConvention::StrikeBasis
                                    && delivery.basis_price == strike
                                    && strike >= Decimal::ZERO
                                    && underlying_point_value == Decimal::ONE
                                    && matches!(
                                        underlying.money.quotation,
                                        QuoteConvention::CurrencyPerUnit
                                    )
                                    && self.fills.iter().all(|f| f.instrument != *instrument
                                        && &f.position_id != position_id),
                                "invalid option security delivery"
                            );
                        }
                        PositionTreatment::Futures(formula) => {
                            let expiry_at =
                                expiry.context("delivered futures expiry is required")?;
                            anyhow::ensure!(
                                expiry_at > s.at
                                    && matches!(
                                        underlying.money.quotation,
                                        QuoteConvention::Points { .. }
                                    )
                                    && self
                                        .expiry_settlements
                                        .iter()
                                        .any(|e| e.instrument == *instrument
                                            && e.at == expiry_at
                                            && e.formula == *formula)
                                    && delivered_futures_cycles.insert(position_id.clone())
                                    && self.fills.iter().all(|f| &f.position_id != position_id
                                        || (f.instrument == *instrument
                                            && f.formula == *formula
                                            && f.at > s.at))
                                    && match delivery.convention {
                                        DeliveryConvention::StrikeBasis =>
                                            delivery.basis_price == strike,
                                        DeliveryConvention::FuturesBasis =>
                                            delivery.basis_price == settlement_price,
                                    },
                                "invalid or unscheduled delivered futures cycle"
                            );
                        }
                        _ => anyhow::bail!("unsupported option delivery treatment"),
                    }
                    underlying.money.consideration(
                        delivery.basis_price,
                        units_per_contract,
                        QuantityUnit::Native,
                    )?;
                }
                _ => anyhow::bail!("unsupported option settlement mode or missing delivery"),
            }
            deadlines.insert(s.at);
        }
        self.option_cutoffs = cycles
            .into_iter()
            .map(|(id, (_, _, cutoff))| (cutoff, id))
            .collect();
        self.option_cutoffs.sort_unstable();
        fills.sort_by_key(|f| f.at);
        settlements.sort_by_key(|s| s.at);
        self.option_fills = fills;
        self.option_settlements = settlements;
        self.deadlines = deadlines.into_iter().collect();
        Ok(self)
    }

    /// Enable single-instrument L3 matching for scheduled intents instead of
    /// replaying pre-confirmed fills. Register the corresponding contract with
    /// `BacktestEngine::register_futures_market_replay` before adding data.
    ///
    /// # Errors
    /// Returns an error if it encounters mixed confirmed fills and simulated executions.
    pub fn with_market_matching(
        mut self,
        instrument: InstrumentId,
        max_age_ns: u64,
        evidence: Rc<dyn FuturesReplayEvidence>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            instrument.venue == self.venue
                && self.matching.is_none()
                && self.fills.is_empty()
                && self.option_fills.is_empty()
                && self.fill_orders.is_empty()
                && self.order_actions.iter().all(|action| match action {
                    ScheduledFuturesOrderAction::Reserve(order) => order.instrument == instrument,
                    ScheduledFuturesOrderAction::Cancel { .. } => true,
                }),
            "market matching requires isolated single-instrument intents without confirmed fills"
        );
        self.matching = Some(MarketMatching {
            instrument,
            max_age_ns,
            partial: false,
            liquidate: false,
            evidence,
        });
        self.initial.depth = Some(BondReplayDepth::new(instrument));
        self.state.get_mut().committed = self.initial.clone();
        Ok(self)
    }

    /// Enable partial and multi-level taker fills for whole-contract lots.
    /// The default remains full execution on one level. Each slice requires
    /// distinct point-in-time fee/trade evidence.
    ///
    /// # Errors
    /// Returns an error if the operation encounters replay configurations incompatible with partial
    /// market matching.
    pub fn with_partial_market_matching(mut self) -> anyhow::Result<Self> {
        self.matching
            .as_mut()
            .context("enable market matching first")?
            .partial = true;
        Ok(self)
    }

    /// Opt in to cash maintenance liquidation on visible L3 updates.
    /// Every best-level slice requires independently supplied execution evidence;
    /// funded/initial-only deficits never trigger this policy.
    ///
    /// # Errors
    /// Returns an error if the market replay configuration is not isolated.
    pub fn with_market_liquidation(mut self) -> anyhow::Result<Self> {
        self.matching
            .as_mut()
            .context("enable market matching first")?
            .liquidate = true;
        self.cancel_on_margin_call = true;
        Ok(self)
    }

    pub(crate) fn validate_market_contract(
        &self,
        contract: &FuturesContract,
    ) -> anyhow::Result<()> {
        let config = self
            .matching
            .as_ref()
            .context("futures market matching is disabled")?;
        anyhow::ensure!(
            contract.id == config.instrument
                && contract.currency == self.opening.currency
                && contract.ts_event <= contract.ts_init
                && contract.activation_ns < contract.expiration_ns,
            "invalid native futures replay contract"
        );
        anyhow::ensure!(
            !config.partial || contract.lot_size.as_decimal() == Decimal::ONE,
            "partial futures matching currently requires one-contract lots"
        );
        anyhow::ensure!(
            self.expiry_settlements
                .iter()
                .all(|expiry| expiry.instrument == contract.id
                    && expiry.at == contract.expiration_ns),
            "expiry settlement differs from native contract"
        );

        for action in &self.order_actions {
            if let ScheduledFuturesOrderAction::Reserve(order) = action {
                let terms = self.book.resolve(contract.id, order.at, order.at)?;
                anyhow::ensure!(
                    contract.ts_init <= order.at
                        && contract.activation_ns <= order.at
                        && order.expires_at <= contract.expiration_ns
                        && terms.money.currency == contract.currency
                        && terms.money.price_increment == contract.price_increment.as_decimal()
                        && terms.money.quantity_increment == contract.size_increment.as_decimal()
                        && terms.money.lot_size == contract.lot_size.as_decimal(),
                    "native futures contract differs from dated order terms"
                );
            }
        }
        Ok(())
    }

    pub(crate) fn attach_runtime_contract(&self, contract: FuturesContract) -> anyhow::Result<()> {
        self.validate_market_contract(&contract)?;
        anyhow::ensure!(
            self.order_actions.is_empty()
                && self.fills.is_empty()
                && self.runtime_contract.borrow().is_none(),
            "runtime futures commands require exclusive unscheduled lane"
        );
        *self.runtime_contract.borrow_mut() = Some(contract);
        Ok(())
    }

    pub(crate) fn attach_runtime_cache(&self, cache: Rc<RefCell<Cache>>) -> anyhow::Result<()> {
        let contract = self.runtime_contract.borrow();
        let contract = contract
            .as_ref()
            .context("missing futures runtime contract")?;
        anyhow::ensure!(
            self.runtime_cache.borrow().is_none()
                && !self.runtime_open.get()
                && cache
                    .borrow()
                    .is_isolated_futures_account(&self.account, contract.id),
            "invalid futures order mirror registration"
        );
        *self.runtime_cache.borrow_mut() = Some(cache);
        Ok(())
    }

    fn mirror_pending(
        &self,
        prior: &ReplayState,
        next: &ReplayState,
        apply: bool,
    ) -> anyhow::Result<()> {
        let cache = self.runtime_cache.borrow();
        let Some(cache) = cache.as_ref() else {
            return Ok(());
        };
        let instrument = self
            .matching
            .as_ref()
            .context("missing futures matching configuration")?
            .instrument;
        let events: Vec<_> = next
            .notifications
            .get(prior.notifications.len()..)
            .context("futures event cursor regressed")?
            .iter()
            .map(|n| n.event.clone())
            .collect();

        if events.is_empty() {
            return Ok(());
        }

        if apply {
            let mut cache = cache
                .try_borrow_mut()
                .context("futures mirror cache is borrowed")?;
            cache.apply_futures_order_observations(self.account, instrument, &events)?;
            super::dated_position::publish(&mut cache, &events)
        } else {
            cache
                .try_borrow()
                .context("futures mirror cache is borrowed")?
                .validate_futures_order_observations(self.account, instrument, &events)
        }
    }

    // Only the explicit runtime lane guarantees typed native identity keys.
    // Observations are staged together with the financial and depth state.
    fn observe(
        &self,
        state: &mut ReplayState,
        order: &FuturesOrderIntent,
        at: UnixNanos,
        transition: Transition<'_>,
    ) -> anyhow::Result<()> {
        if self.runtime_contract.borrow().is_none() {
            return Ok(());
        }
        anyhow::ensure!(
            state.notifications.len() < 100_000,
            "futures observation capacity exceeded"
        );
        let sequence = u64::try_from(state.notifications.len())?
            .checked_add(1)
            .context("futures observation sequence overflow")?;
        let event = notification(
            state.projection.scope(),
            self.account,
            order,
            sequence,
            state.projection.revision(),
            at,
            transition,
        )?;
        state.notifications.push(event);
        Ok(())
    }

    /// Return committed native order observations after a separate event cursor.
    /// No generic execution or position accounting is performed.
    ///
    /// # Errors
    /// Returns an error if the operation encounters a cursor outside the retained notification
    /// history.
    pub fn order_notifications_since(
        &self,
        after: u64,
    ) -> anyhow::Result<Vec<FuturesOrderNotification>> {
        let state = self.state.borrow();
        let cursor = usize::try_from(after)?;
        anyhow::ensure!(
            cursor <= state.committed.notifications.len(),
            "futures notification cursor ahead of state"
        );
        Ok(state.committed.notifications[cursor..].to_vec())
    }

    pub(crate) const fn account_id(&self) -> AccountId {
        self.account
    }

    /// Publish only acknowledged, cache-mirrored observations, in sequence.
    /// Call outside exchange/risk borrows. Reentrant callbacks can append
    /// observations; the outer publisher drains them in order.
    pub(crate) fn publish_committed_notifications(&self) -> anyhow::Result<()> {
        struct PublishingGuard<'a>(&'a Cell<bool>);
        impl Drop for PublishingGuard<'_> {
            fn drop(&mut self) {
                self.0.set(false);
            }
        }

        if self.runtime_cache.borrow().is_none() || self.publishing_notifications.get() {
            return Ok(());
        }
        self.publishing_notifications.set(true);
        let _guard = PublishingGuard(&self.publishing_notifications);

        loop {
            let notification = {
                let state = self.state.borrow();
                anyhow::ensure!(!state.failed, "failed futures observation owner");
                state
                    .committed
                    .notifications
                    .get(self.published_notifications.get())
                    .cloned()
            };
            let Some(notification) = notification else {
                break;
            };
            self.published_notifications
                .set(self.published_notifications.get() + 1);
            let event = &notification.event;
            let topic =
                nautilus_common::msgbus::switchboard::get_event_order_topic(event.strategy_id());
            nautilus_common::msgbus::publish_order_event(topic, event);
        }
        Ok(())
    }

    fn check_runtime_clock(&self, state: &ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        anyhow::ensure!(self.runtime_open.get(), "runtime futures lane is not open");
        anyhow::ensure!(
            self.next_boundary(state).is_none_or(|due| at < due),
            "process due futures clearing or expiry before runtime command"
        );
        anyhow::ensure!(
            state.last_market_match.is_none_or(|last| last < at),
            "runtime command cannot change a finalized market timestamp"
        );
        Ok(())
    }

    fn stage_wallet(
        &self,
        state: &mut State,
        mut next: ReplayState,
        at: UnixNanos,
    ) -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        let currency = self.opening.currency;
        let before = state
            .committed
            .projection
            .balance(currency)
            .context("missing projected futures wallet")?;
        let after = next
            .projection
            .balance(currency)
            .context("missing staged futures wallet")?;

        if after < 0 {
            // A native AccountBalance cannot represent a negative total.
            // Retain the full attempted financial journal separately and stop
            // before emitting an inconsistent or fictitiously funded wallet.
            let collateral = next
                .reservations
                .collateral(&next.projection, &self.book, at)?;
            state.cash_default = Some(FuturesCashDefault {
                at,
                acknowledged_revision: state.committed.projection.revision(),
                collateral,
                projection: next.projection,
                margin_calls: next.margin_calls,
                liquidation_report: next.liquidation_report,
                reservations: next.reservations,
            });
            state.failed = true;
            self.runtime_open.set(false);
            anyhow::bail!(
                "futures cash default at {at}: {after} nanos; native wallet unchanged; reset required"
            );
        }
        let (initial, maintenance) = self.requirements(&next, at)?;
        let update = IsolatedFuturesWalletUpdate {
            account: self.account,
            before_total: native_money(ExactMoney {
                currency,
                amount_nanos: before,
            })?,
            before_foreign: self.foreign_wallets(&state.committed.projection)?,
            foreign: self.foreign_wallets(&next.projection)?,
            before_foreign_locked: Vec::new(),
            foreign_locked: Vec::new(),
            before_margin: state.committed.native_margin,
            total: native_money(ExactMoney {
                currency,
                amount_nanos: after,
            })?,
            initial,
            maintenance,
        };
        next.native_margin = if initial.is_zero() && maintenance.is_zero() {
            None
        } else {
            Some((initial, maintenance))
        };
        self.mirror_pending(&state.committed, &next, false)?;
        state.pending = Some(next);
        Ok(update)
    }

    pub(crate) fn stage_runtime_submit(
        &self,
        risk: &mut RiskEngine,
        lane: &FuturesCommandLane,
        command: &SubmitOrder,
        formula: VariationFormula,
        fee_bound: ExactMoney,
        at: UnixNanos,
    ) -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        let mut state = self
            .state
            .try_borrow_mut()
            .context("futures state is borrowed")?;
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "futures acknowledgement unresolved"
        );
        state
            .committed
            .sessions
            .check_submission(command.instrument_id)?;
        self.check_runtime_clock(&state.committed, at)?;
        let contract = self.runtime_contract.borrow();
        let contract = contract
            .as_ref()
            .context("runtime futures lane not registered")?;

        let resolved = if let Some(cache) = self.runtime_cache.borrow().as_ref() {
            let cache = cache.borrow();
            let cached = cache
                .order_owned(&command.client_order_id)
                .context("missing futures native order mirror")?;
            anyhow::ensure!(
                cached.init_event() == &command.order_init
                    && cached.status() == OrderStatus::Initialized
                    && cache.position_id(&command.client_order_id).copied() == command.position_id,
                "futures native order mirror differs from submit command"
            );

            super::dated_position::resolve_single(&cache, command)?
        } else {
            None
        };
        let command = resolved.as_ref().unwrap_or(command);
        let order = lane.submit_intent(command, &self.book, formula, fee_bound, at)?;
        let terms = self.book.resolve(contract.id, at, at)?;
        anyhow::ensure!(
            self.expiry_settlements
                .iter()
                .all(|expiry| expiry.instrument != order.instrument
                    || (order.expires_at <= expiry.at && order.formula == expiry.formula)),
            "order contradicts configured futures expiry"
        );
        anyhow::ensure!(
            order.instrument == contract.id
                && contract.ts_init <= at
                && contract.activation_ns <= at
                && order.expires_at <= contract.expiration_ns
                && terms.money.currency == contract.currency
                && terms.money.price_increment == contract.price_increment.as_decimal()
                && terms.money.quantity_increment == contract.size_increment.as_decimal()
                && terms.money.lot_size == contract.lot_size.as_decimal(),
            "runtime order differs from native futures contract"
        );
        let mut next = state.committed.clone();
        risk.admit_futures_reservation(
            self.account,
            &next.projection,
            &self.book,
            &mut next.reservations,
            order.clone(),
        )?;
        self.observe(
            &mut next,
            &order,
            at,
            Transition::Accepted(command.command_id),
        )?;
        self.stage_wallet(&mut state, next, at)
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
            .context("futures state is borrowed")?;
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "futures acknowledgement unresolved"
        );
        let contract = self.runtime_contract.borrow();
        let contract = contract
            .as_ref()
            .context("runtime futures lane not registered")?;
        anyhow::ensure!(
            command.instrument_id == contract.id,
            "foreign futures cancellation"
        );
        let id = lane.cancel_key(command, at)?;
        if let Some(venue_order) = command.venue_order_id {
            let cache = self.runtime_cache.borrow();
            let cache = cache
                .as_ref()
                .context("venue order ID requires native futures mirror")?
                .borrow();
            let order = cache
                .order_owned(&command.client_order_id)
                .context("missing futures order mirror")?;
            anyhow::ensure!(
                order.venue_order_id() == Some(venue_order),
                "futures cancellation venue ID mismatch"
            );
        }
        let mut next = state.committed.clone();
        // A cancellation can acknowledge same-time cash with the wallet release.
        // Validate withdrawals against the reserve before releasing it.
        self.apply_cash_adjustments(&mut next, at)?;
        self.check_runtime_clock(&next, at)?;
        let order = next
            .reservations
            .order(&id)
            .context("unknown futures reservation")?
            .clone();
        next.reservations.cancel(&id, at)?;
        self.observe(
            &mut next,
            &order,
            at,
            Transition::CancelConfirmed(command.command_id),
        )?;
        self.stage_wallet(&mut state, next, at)
    }

    pub(crate) fn apply_market_delta(
        &self,
        delta: &OrderBookDelta,
        now: UnixNanos,
    ) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "futures acknowledgement unresolved"
        );
        let depth = state
            .committed
            .depth
            .as_mut()
            .context("missing futures market replay")?;
        depth.apply_delta(delta, now)
    }

    pub(crate) fn apply_market_deltas(
        &self,
        deltas: &OrderBookDeltas,
        now: UnixNanos,
    ) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "futures acknowledgement unresolved"
        );
        let depth = state
            .committed
            .depth
            .as_mut()
            .context("missing futures market replay")?;
        let mut staged = depth.clone();
        for delta in &deltas.deltas {
            staged.apply_delta(delta, now)?;
        }
        *depth = staged;
        Ok(())
    }

    /// Snapshot of the executable simulated book, not the authoritative feed.
    #[must_use]
    pub fn executable_book(&self) -> Option<OrderBook> {
        self.state
            .borrow()
            .committed
            .depth
            .as_ref()
            .map(|depth| depth.book().clone())
    }

    pub(crate) fn observe_status(&self, status: &InstrumentStatus) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        anyhow::ensure!(
            !state.failed
                && state.pending.is_none()
                && self
                    .matching
                    .as_ref()
                    .is_some_and(|config| config.instrument == status.instrument_id),
            "invalid futures status update"
        );
        state.committed.sessions.observe(status)
    }

    fn market_due(state: &ReplayState, at: UnixNanos) -> bool {
        state
            .depth
            .as_ref()
            .is_some_and(|depth| depth.last_available() == Some(at))
            && state.last_market_match != Some(at)
    }

    fn cash_maintenance_breach(&self, state: &ReplayState, at: UnixNanos) -> anyhow::Result<bool> {
        let status = state
            .reservations
            .collateral(&state.projection, &self.book, at)?
            .cash_status();
        Ok(matches!(
            status,
            FuturesCashMarginStatus::MaintenanceDeficit | FuturesCashMarginStatus::NegativeCash
        ))
    }

    fn record_liquidation_report(
        &self,
        state: &mut ReplayState,
        at: UnixNanos,
        before: &FuturesCollateral,
        slices: usize,
        blocked: &BTreeMap<String, FuturesLiquidationStop>,
        waiting: bool,
    ) -> anyhow::Result<()> {
        let after = state
            .reservations
            .collateral(&state.projection, &self.book, at)?;
        let mut residual: Vec<_> = state
            .projection
            .positions()
            .filter(|(_, position)| {
                !position.quantity().is_zero()
                    && matches!(position.treatment(), PositionTreatment::Futures(_))
            })
            .map(|(id, position)| FuturesLiquidationResidual {
                position_id: id.to_owned(),
                instrument: position.instrument(),
                quantity: position.quantity(),
                blocked_by: blocked.get(id).copied(),
            })
            .collect();
        residual.sort_by(|a, b| a.position_id.cmp(&b.position_id));
        let stop = if !matches!(
            after.cash_status(),
            FuturesCashMarginStatus::MaintenanceDeficit | FuturesCashMarginStatus::NegativeCash
        ) {
            FuturesLiquidationStop::MaintenanceRestored
        } else if residual.is_empty() {
            FuturesLiquidationStop::NoOpenPositions
        } else if waiting
            || blocked
                .values()
                .any(|reason| *reason == FuturesLiquidationStop::AwaitingMarketUpdate)
        {
            FuturesLiquidationStop::AwaitingMarketUpdate
        } else if blocked
            .values()
            .any(|reason| *reason == FuturesLiquidationStop::MissingExecutionEvidence)
        {
            FuturesLiquidationStop::MissingExecutionEvidence
        } else {
            FuturesLiquidationStop::InsufficientExecutableDepth
        };
        state.liquidation_report = Some(FuturesLiquidationReport {
            at,
            revision: state.projection.revision(),
            collateral_before: *before,
            collateral_after: after,
            executed_slices: slices,
            stop,
            residual,
        });
        Ok(())
    }

    fn liquidate_market(
        &self,
        state: &mut ReplayState,
        config: &MarketMatching,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        let before = state
            .reservations
            .collateral(&state.projection, &self.book, at)?;
        let orders: Vec<_> = state.reservations.orders().cloned().collect();
        for order in orders {
            state.reservations.cancel(&order.id, at)?;
            self.observe(state, &order, at, Transition::Canceled)?;
        }
        let positions: BTreeSet<_> = state
            .projection
            .positions()
            .filter(|(_, position)| {
                !position.quantity().is_zero()
                    && matches!(position.treatment(), PositionTreatment::Futures(_))
            })
            .map(|(id, _)| id.to_owned())
            .collect();
        let mut slices = 0_usize;
        let mut blocked = BTreeMap::new();

        for id in positions {
            while self.cash_maintenance_breach(state, at)? {
                let position = state
                    .projection
                    .position(&id)
                    .context("missing liquidation position")?;

                if position.quantity().is_zero() {
                    break;
                }
                anyhow::ensure!(
                    position.instrument() == config.instrument,
                    "foreign liquidation position"
                );
                let PositionTreatment::Futures(formula) = position.treatment() else {
                    anyhow::bail!("non-futures liquidation position");
                };
                let terms = self.book.resolve(config.instrument, at, at)?;
                let depth = state
                    .depth
                    .as_mut()
                    .context("missing futures executable depth")?;

                if !state.sessions.can_match(
                    config.instrument,
                    depth.book().ts_last,
                    depth.last_available(),
                ) {
                    blocked.insert(id.clone(), FuturesLiquidationStop::AwaitingMarketUpdate);
                    break;
                }
                let Some(preview) = preview_cash_futures_liquidation(
                    depth.book(),
                    &state.projection,
                    &self.book,
                    &id,
                    at,
                    config.max_age_ns,
                )?
                else {
                    blocked.insert(
                        id.clone(),
                        FuturesLiquidationStop::InsufficientExecutableDepth,
                    );
                    break;
                };
                let Some(evidence) = config.evidence.liquidation(&id, &preview, at)? else {
                    blocked.insert(id.clone(), FuturesLiquidationStop::MissingExecutionEvidence);
                    break;
                };
                anyhow::ensure!(slices < 4096, "futures liquidation slice budget exceeded");
                slices += 1;
                anyhow::ensure!(
                    !evidence.available_at.is_zero()
                        && evidence.available_at <= at
                        && !evidence.trade_id.is_empty()
                        && evidence.trade_id.len() <= 480,
                    "invalid or future liquidation evidence"
                );
                let quantity = preview.quantity.as_decimal();
                let delta = if position.quantity().is_sign_negative() {
                    quantity
                } else {
                    -quantity
                };
                let event = FinancialEvent {
                    scope: state.projection.scope().clone(),
                    event_id: format!("futures-liquidation:{}", evidence.trade_id),
                    source_sha256: evidence.source_sha256,
                    effective_at: at,
                    available_at: at,
                    sequence: state
                        .projection
                        .last_sequence()
                        .unwrap_or(0)
                        .checked_add(1)
                        .context("futures liquidation sequence overflow")?,
                    expected_revision: state.projection.revision(),
                    action: FinancialAction::Fill {
                        position_id: id.clone(),
                        instrument: config.instrument,
                        terms_id: terms.id.clone(),
                        treatment: PositionTreatment::Futures(formula),
                        trade_id: evidence.trade_id,
                        delta,
                        price: preview.price.as_decimal(),
                        accrued_per_bond: None,
                        commission: evidence.commission,
                    },
                };
                anyhow::ensure!(
                    depth
                        .execute_futures_liquidation(
                            &mut state.reservations,
                            &mut state.projection,
                            &self.book,
                            event,
                            at,
                            config.max_age_ns
                        )?
                        .is_some(),
                    "futures liquidation depth changed during staged match"
                );
            }
        }
        self.record_liquidation_report(state, at, &before, slices, &blocked, false)
    }

    fn match_market(&self, state: &mut ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        if !Self::market_due(state, at) {
            return Ok(());
        }
        let config = self
            .matching
            .as_ref()
            .context("missing futures matching config")?;

        if config.liquidate && self.cash_maintenance_breach(state, at)? {
            self.liquidate_market(state, config, at)?;
            state.last_market_match = Some(at);
            return Ok(());
        }
        let depth = state
            .depth
            .as_ref()
            .context("missing futures executable depth")?;

        if !state.sessions.can_match(
            config.instrument,
            depth.book().ts_last,
            depth.last_available(),
        ) {
            state.last_market_match = Some(at);
            return Ok(());
        }
        let mut orders: Vec<_> = state.reservations.orders().cloned().collect();
        // Sides consume disjoint books. More aggressive price then admission
        // time and admission order within each side; no passive queue fills.
        orders.sort_by(|a, b| {
            let buy = a.side == Side::Buy;
            (b.side == Side::Buy)
                .cmp(&buy)
                .then_with(|| {
                    if buy {
                        b.limit.cmp(&a.limit)
                    } else {
                        a.limit.cmp(&b.limit)
                    }
                })
                .then_with(|| a.at.cmp(&b.at))
                .then_with(|| {
                    state
                        .reservations
                        .admission_rank(&a.id)
                        .cmp(&state.reservations.admission_rank(&b.id))
                })
        });
        let mut slices = 0_usize;

        for original in orders {
            while let Some(order) = state.reservations.order(&original.id).cloned() {
                anyhow::ensure!(
                    order.instrument == config.instrument,
                    "foreign futures reservation"
                );
                let depth = state
                    .depth
                    .as_mut()
                    .context("missing futures executable depth")?;
                let preview = if config.partial {
                    preview_reserved_futures_slice(depth.book(), &order, at, config.max_age_ns)?
                } else {
                    preview_reserved_futures_limit(depth.book(), &order, at, config.max_age_ns)?
                };
                let Some(preview) = preview else {
                    break;
                };
                let Some(evidence) = config.evidence.execution(&order, &preview, at)? else {
                    break;
                };
                anyhow::ensure!(slices < 4096, "futures matching slice budget exceeded");
                slices += 1;
                anyhow::ensure!(
                    !evidence.available_at.is_zero()
                        && evidence.available_at <= at
                        && !evidence.trade_id.is_empty()
                        && evidence.trade_id.len() <= 480,
                    "invalid or future futures execution evidence"
                );
                let sequence = state
                    .projection
                    .last_sequence()
                    .unwrap_or(0)
                    .checked_add(1)
                    .context("futures match sequence overflow")?;
                let event = FinancialEvent {
                    scope: state.projection.scope().clone(),
                    event_id: format!("futures-match:{}", evidence.trade_id),
                    source_sha256: evidence.source_sha256,
                    effective_at: at,
                    available_at: at,
                    sequence,
                    expected_revision: state.projection.revision(),
                    action: FinancialAction::Fill {
                        position_id: order.position_id.clone(),
                        instrument: order.instrument,
                        terms_id: order.terms_id.clone(),
                        treatment: PositionTreatment::Futures(order.formula),
                        trade_id: evidence.trade_id.clone(),
                        delta: if order.side == Side::Buy {
                            preview.quantity.as_decimal()
                        } else {
                            -preview.quantity.as_decimal()
                        },
                        price: preview.price.as_decimal(),
                        accrued_per_bond: None,
                        commission: evidence.commission,
                    },
                };
                let matched = if config.partial {
                    depth.execute_futures_slice(
                        &mut state.reservations,
                        &mut state.projection,
                        &self.book,
                        &order.id,
                        event,
                        at,
                        config.max_age_ns,
                    )?
                } else {
                    depth.execute_futures(
                        &mut state.reservations,
                        &mut state.projection,
                        &self.book,
                        &order.id,
                        event,
                        at,
                        config.max_age_ns,
                    )?
                };
                anyhow::ensure!(
                    matched.is_some(),
                    "futures executable depth changed during staged match"
                );
                self.observe(
                    state,
                    &order,
                    at,
                    Transition::Filled {
                        trade: &evidence.trade_id,
                        price: preview.price,
                        quantity: preview.quantity,
                        commission: evidence.commission,
                    },
                )?;

                if !config.partial {
                    break;
                }
            }
        }
        state.last_market_match = Some(at);
        Ok(())
    }

    pub(crate) const fn has_equity_sampling(&self) -> bool {
        self.equity_sampling.is_some()
    }

    /// Enable native economic equity sampling using independently sourced marks.
    /// Opening and final samples are mandatory; UTC day boundaries are sampled
    /// between them, including when there are no market events at the boundary.
    ///
    /// # Errors
    /// Returns an error if the operation encounters invalid valuation marks or an incompatible
    /// equity sampling configuration.
    pub fn with_equity_sampling(
        self,
        marks: Vec<FuturesMark>,
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        self.with_equity_sampling_and_fx(marks, vec![], max_age_ns)
    }

    /// # Errors
    /// Returns an error if the operation encounters mismatched valuation marks, currencies, or
    /// sampling clocks.
    pub fn with_equity_sampling_and_fx(
        mut self,
        marks: Vec<FuturesMark>,
        fx_marks: Vec<FuturesFxMark>,
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.equity_sampling.is_none()
                && marks.len() <= 1_000_000
                && fx_marks.len() <= 1_000_000,
            "invalid futures sampling configuration"
        );
        let mut index: BTreeMap<InstrumentId, Vec<FuturesMark>> = BTreeMap::new();

        for mark in marks {
            anyhow::ensure!(
                mark.instrument.venue == self.venue
                    && !mark.observed_at.is_zero()
                    && mark.observed_at <= mark.available_at
                    && mark.source_sha256.len() == 64
                    && mark
                        .source_sha256
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                "invalid futures sampling mark"
            );
            let terms = self
                .book
                .resolve(mark.instrument, mark.observed_at, mark.available_at)?;
            anyhow::ensure!(
                terms.id == mark.terms_id
                    && terms.money.currency == self.opening.currency
                    && matches!(
                        terms.money.quotation,
                        QuoteConvention::Points { .. } | QuoteConvention::CurrencyPerUnit
                    ),
                "futures sampling mark terms mismatch"
            );
            index.entry(mark.instrument).or_default().push(mark);
        }

        for series in index.values_mut() {
            series.sort_unstable_by_key(|mark| mark.observed_at);
            anyhow::ensure!(
                series
                    .windows(2)
                    .all(|pair| pair[0].observed_at < pair[1].observed_at
                        && pair[0].available_at <= pair[1].available_at),
                "ambiguous futures mark series"
            );
        }
        let mut fx_index: BTreeMap<String, Vec<FuturesFxMark>> = BTreeMap::new();

        for mark in fx_marks {
            anyhow::ensure!(
                mark.currency != self.opening.currency
                    && mark.rub_per_unit > Decimal::ZERO
                    && self.initial.projection.balance(mark.currency).is_some()
                    && !mark.observed_at.is_zero()
                    && mark.observed_at <= mark.available_at
                    && mark.source_sha256.len() == 64
                    && mark
                        .source_sha256
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                "invalid FX sampling mark"
            );
            fx_index
                .entry(mark.currency.code.as_str().to_owned())
                .or_default()
                .push(mark);
        }

        for series in fx_index.values_mut() {
            series.sort_unstable_by_key(|mark| mark.observed_at);
            anyhow::ensure!(
                series
                    .windows(2)
                    .all(|pair| pair[0].observed_at < pair[1].observed_at
                        && pair[0].available_at <= pair[1].available_at),
                "ambiguous FX mark series"
            );
        }
        self.equity_sampling = Some(FuturesEquitySampling {
            marks: index,
            fx_marks: fx_index,
            max_age_ns,
            schedule: RefCell::new(FuturesSampleSchedule::default()),
        });
        Ok(self)
    }

    /// Reconcile the current committed projection with the native margin wallet.
    ///
    /// # Errors
    /// Returns an error if the operation encounters a missing account, invalid marks, or
    /// inconsistent valuation state.
    pub fn record_portfolio_snapshot(
        &self,
        portfolio: &Portfolio,
        marks: &[FuturesMark],
        max_age_ns: u64,
    ) -> anyhow::Result<FuturesAccountSnapshot> {
        let (projection, reservations) = {
            let state = self.state.borrow();
            anyhow::ensure!(
                !state.failed && state.pending.is_none(),
                "futures acknowledgement unresolved"
            );
            (
                state.committed.projection.clone(),
                state.committed.reservations.clone(),
            )
        };
        let fx_marks = match &self.equity_sampling {
            Some(sampling) => {
                sampling.fx_marks_at(&projection, portfolio.clock().borrow().timestamp_ns())?
            }
            None => Vec::new(),
        };
        portfolio.record_futures_snapshot_with_fx(
            self.account,
            &projection,
            &reservations,
            &self.book,
            marks,
            &fx_marks,
            max_age_ns,
        )
    }

    /// Opt in to canceling all active reservations on a clearing cash
    /// shortfall. No deposit, credit or synthetic liquidation is inferred.
    #[must_use]
    pub fn with_margin_call_cancellation(mut self) -> Self {
        self.cancel_on_margin_call = true;
        self
    }

    /// Committed clearing margin calls; reset clears the history.
    pub fn margin_calls(&self) -> Vec<FuturesMarginCall> {
        self.state.borrow().committed.margin_calls.clone()
    }

    fn assess_clearing_margin(&self, state: &mut ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        let before = state
            .reservations
            .collateral(&state.projection, &self.book, at)?;
        let status = before.cash_status();
        if status == FuturesCashMarginStatus::Funded {
            return Ok(());
        }
        let mut canceled_orders = Vec::new();
        if self.cancel_on_margin_call {
            let orders: Vec<_> = state.reservations.orders().cloned().collect();
            for order in orders {
                state.reservations.cancel(&order.id, at)?;
                self.observe(state, &order, at, Transition::Canceled)?;
                canceled_orders.push(order.id);
            }
        }
        let after = state
            .reservations
            .collateral(&state.projection, &self.book, at)?;
        anyhow::ensure!(
            state.margin_calls.len() < 10_000,
            "futures margin call history capacity exceeded"
        );
        state.margin_calls.push(FuturesMarginCall {
            at,
            financial_revision: state.projection.revision(),
            status,
            collateral_before_cancel: before,
            collateral_after_cancel: after,
            canceled_orders,
        });
        Ok(())
    }

    /// Evaluate the last financial state at an explicit report clock, or the
    /// terminal default clock. No native wallet reconciliation is attempted
    /// for the unacknowledged default journal.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid report clocks and arithmetic/collateral
    /// failures.
    pub fn run_report(&self, at: UnixNanos) -> anyhow::Result<FuturesRunReport> {
        let state = self.state.borrow();
        anyhow::ensure!(
            state.pending.is_none(),
            "futures acknowledgement unresolved"
        );
        let (projection, reservations, at, liquidation_report) =
            if let Some(default) = &state.cash_default {
                (
                    &default.projection,
                    &default.reservations,
                    default.at,
                    default.liquidation_report.clone(),
                )
            } else {
                (
                    &state.committed.projection,
                    &state.committed.reservations,
                    at,
                    state.committed.liquidation_report.clone(),
                )
            };
        let collateral = reservations.collateral(projection, &self.book, at)?;
        let cash_debt_nanos = collateral
            .cash
            .amount_nanos
            .min(0)
            .checked_neg()
            .context("cash debt overflow")?;
        let mut residual: Vec<_> = projection
            .positions()
            .filter(|(_, position)| {
                !position.quantity().is_zero()
                    && matches!(position.treatment(), PositionTreatment::Futures(_))
            })
            .map(|(id, position)| FuturesLiquidationResidual {
                position_id: id.to_owned(),
                instrument: position.instrument(),
                quantity: position.quantity(),
                blocked_by: None,
            })
            .collect();
        residual.sort_by(|a, b| a.position_id.cmp(&b.position_id));
        let mut delivered_positions = Vec::new();
        for (id, position) in projection
            .positions()
            .filter(|(_, p)| p.treatment() == PositionTreatment::Spot && !p.quantity().is_zero())
        {
            delivered_positions.push(FuturesDeliveredPosition {
                position_id: id.to_owned(),
                instrument: position.instrument(),
                quantity: position.quantity(),
                basis_nanos: position.clean_basis(),
                financial_origin: position
                    .financial_origin()
                    .context("missing delivery provenance")?
                    .to_owned(),
            });
        }
        delivered_positions.sort_by(|a, b| a.position_id.cmp(&b.position_id));
        let mut open_options = Vec::new();

        for (cutoff, id) in &self.option_cutoffs {
            if let Some(p) = projection.position(id).filter(|p| !p.quantity().is_zero()) {
                open_options.push(OpenOptionPosition {
                    position_id: id.clone(),
                    instrument: p.instrument(),
                    treatment: p.treatment(),
                    quantity: p.quantity(),
                    cutoff: *cutoff,
                });
            }
        }
        open_options.sort_by(|a, b| a.position_id.cmp(&b.position_id));
        let mut pending_premiums: Vec<_> = projection
            .pending_premiums()
            .map(|(id, p)| PendingOptionPremium {
                claim_id: id.to_owned(),
                instrument: p.instrument,
                amount: p.amount,
                reserved_cash: p.reserved_cash,
                payment_at: p.payment_at,
            })
            .collect();
        pending_premiums.sort_unstable_by(|a, b| a.claim_id.cmp(&b.claim_id));
        let mut foreign_cash: Vec<_> = projection
            .cash_balances()
            .filter(|cash| cash.currency != self.opening.currency)
            .collect();
        foreign_cash
            .sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));
        let valuation_result = (|| {
            let (marks, fx_marks, max_age) = if residual.is_empty()
                && delivered_positions.is_empty()
                && open_options.is_empty()
                && foreign_cash.iter().all(|cash| cash.amount_nanos == 0)
            {
                (Vec::new(), Vec::new(), 0)
            } else {
                let sampling = self
                    .equity_sampling
                    .as_ref()
                    .context("no independent futures valuation marks configured")?;
                (
                    sampling.marks_at(projection, at)?,
                    sampling.fx_marks_at(projection, at)?,
                    sampling.max_age_ns,
                )
            };
            nautilus_portfolio::futures::value_account_with_fx(
                projection,
                reservations,
                &self.book,
                self.account,
                self.opening.currency,
                &marks,
                &fx_marks,
                at,
                max_age,
            )
        })();
        let (valuation, valuation_error) = match valuation_result {
            Ok(value) => (Some(value), None),
            Err(e) => (None, Some(format!("{e:#}"))),
        };
        let mut sampled_drawdown = self
            .equity_sampling
            .as_ref()
            .and_then(|sampling| sampling.schedule.borrow().drawdown.clone());
        // Include an independently valued default endpoint, if there was an
        // opening sample. Do not silently substitute cash for missing equity.
        if let (Some(previous), Some(value)) = (&sampled_drawdown, &valuation)
            && state.cash_default.is_some()
            && at > previous.last_at
        {
            sampled_drawdown = Some(FuturesSampledDrawdown::push(
                Some(previous),
                at,
                value
                    .equity_nanos
                    .checked_sub(
                        projection
                            .net_transfers_at(self.opening.currency, at)?
                            .unwrap_or_default(),
                    )
                    .context("futures default equity adjustment overflow")?,
            )?);
        }
        Ok(FuturesRunReport {
            account: self.account,
            at,
            revision: projection.revision(),
            acknowledged_revision: state.committed.projection.revision(),
            cash_default: state.cash_default.is_some(),
            failed: state.failed,
            collateral,
            cash_debt_nanos,
            margin_calls: state.cash_default.as_ref().map_or_else(
                || state.committed.margin_calls.clone(),
                |default| default.margin_calls.clone(),
            ),
            residual,
            delivered_positions,
            foreign_cash,
            open_options,
            pending_premiums,
            liquidation_report,
            valuation,
            valuation_error,
            net_transfers_nanos: projection
                .net_transfers_at(self.opening.currency, at)?
                .unwrap_or_default(),
            sampled_drawdown,
        })
    }

    /// Latest acknowledged automatic liquidation outcome. A terminal failed
    /// attempt, if any, is instead available through `cash_default()`.
    #[must_use]
    pub fn liquidation_report(&self) -> Option<FuturesLiquidationReport> {
        self.state.borrow().committed.liquidation_report.clone()
    }

    /// Terminal negative-cash evidence, distinct from the last acknowledged
    /// projection and native wallet. Reset clears this record.
    #[must_use]
    pub fn cash_default(&self) -> Option<FuturesCashDefault> {
        self.state.borrow().cash_default.clone()
    }

    /// Last acknowledged projection, including settled clearing basis.
    #[must_use]
    pub fn projection(&self) -> FinancialProjection {
        self.state.borrow().committed.projection.clone()
    }

    /// Last acknowledged session report, including both gross requirements.
    #[must_use]
    pub fn last_clearing(&self) -> Option<FuturesClearingResult> {
        self.state.borrow().committed.last_clearing.clone()
    }

    #[must_use]
    pub fn applied_count(&self) -> usize {
        self.state.borrow().committed.clearing.applied_count()
    }

    // Recompute gross requirements after every fill and clearing, so closing
    // positions releases locks even between clearing sessions.
    fn requirements(&self, state: &ReplayState, at: UnixNanos) -> anyhow::Result<(Money, Money)> {
        let collateral = state
            .reservations
            .collateral(&state.projection, &self.book, at)?;
        // Native account locks max(initial, maintenance); adding the reserve
        // to both alternatives preserves exactly the conservative gross lock.
        let reserved = collateral.cash_reserves()?;
        Ok((
            native_money(collateral.position_initial.checked_add(reserved)?)?,
            native_money(collateral.position_maintenance.checked_add(reserved)?)?,
        ))
    }

    fn next_boundary(&self, state: &ReplayState) -> Option<UnixNanos> {
        self.fills
            .get(state.next_fill)
            .map(|fill| fill.at)
            .into_iter()
            .chain(
                self.cash_adjustments
                    .get(state.next_cash)
                    .map(|event| event.effective_at),
            )
            .chain(state.clearing.next_deadline())
            .chain(state.projection.next_premium_deadline())
            .chain(
                self.option_fills
                    .get(state.next_option_fill)
                    .map(|fill| fill.at),
            )
            .chain(
                self.option_settlements
                    .get(state.next_option_settlement)
                    .map(|s| s.at),
            )
            .chain(
                self.option_cutoffs
                    .get(state.next_option_cutoff)
                    .map(|(at, _)| *at),
            )
            .chain(
                self.expiry_settlements
                    .get(state.next_expiry_settlement)
                    .map(|expiry| expiry.at),
            )
            .chain(
                self.order_actions
                    .get(state.next_order_action)
                    .map(ScheduledFuturesOrderAction::at),
            )
            .chain(state.reservations.next_expiry())
            .min()
    }

    fn apply_option_fills(&self, state: &mut ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        while let Some(fill) = self
            .option_fills
            .get(state.next_option_fill)
            .filter(|f| f.at == at)
        {
            let prior = state
                .projection
                .position(&fill.position_id)
                .map_or(Decimal::ZERO, |p| p.quantity());
            let next_quantity = prior
                .checked_add(fill.delta)
                .context("option quantity overflow")?;
            let identity =
                serde_json::to_vec(&(state.projection.scope(), fill.instrument, &fill.id))?;
            let event = FinancialEvent {
                scope: state.projection.scope().clone(),
                event_id: format!("option-fill:{}", blake3::hash(&identity).to_hex()),
                source_sha256: fill.source_sha256.clone(),
                effective_at: at,
                available_at: at,
                sequence: state
                    .projection
                    .last_sequence()
                    .unwrap_or(0)
                    .checked_add(1)
                    .context("option fill sequence overflow")?,
                expected_revision: state.projection.revision(),
                action: if let Some(premium) = &fill.deferred_premium {
                    FinancialAction::DeferredOptionFill(DeferredOptionFill {
                        claim_id: premium.claim_id.clone(),
                        position_id: fill.position_id.clone(),
                        instrument: fill.instrument,
                        terms_id: fill.terms_id.clone(),
                        trade_id: fill.id.clone(),
                        delta: fill.delta,
                        price: fill.price,
                        commission: fill.commission,
                        payment_at: premium.payment_at,
                        funding: PremiumFunding::FullCash,
                    })
                } else {
                    FinancialAction::Fill {
                        position_id: fill.position_id.clone(),
                        instrument: fill.instrument,
                        terms_id: fill.terms_id.clone(),
                        treatment: fill.treatment,
                        trade_id: fill.id.clone(),
                        delta: fill.delta,
                        price: fill.price,
                        accrued_per_bond: None,
                        commission: fill.commission,
                    }
                },
            };
            state.projection.apply(&self.book, event)?;

            if next_quantity.abs() > prior.abs() || fill.deferred_premium.is_some() {
                let collateral =
                    state
                        .reservations
                        .collateral(&state.projection, &self.book, at)?;
                anyhow::ensure!(
                    collateral.cash_status() == FuturesCashMarginStatus::Funded,
                    "insufficient cash or option margin for exposure increase"
                );
            }
            state.next_option_fill += 1;
        }
        Ok(())
    }

    // Payments are booked before new orders, fills or terminal exercise at
    // the same clock. A later payment remains due even after the option closes.
    fn pay_due_premiums(&self, state: &mut ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        let mut due: Vec<_> = state
            .projection
            .pending_premiums()
            .filter(|(_, p)| p.payment_at == at)
            .map(|(id, p)| (id.to_owned(), p.instrument))
            .collect();
        due.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (claim_id, instrument) in due {
            let source = self
                .premium_payment_sources
                .get(&claim_id)
                .context("missing premium payment evidence")?;
            let key = serde_json::to_vec(&(state.projection.scope(), &claim_id, at))?;
            let event = FinancialEvent {
                scope: state.projection.scope().clone(),
                event_id: format!("option-premium-payment:{}", blake3::hash(&key).to_hex()),
                source_sha256: source.clone(),
                effective_at: at,
                available_at: at,
                sequence: state
                    .projection
                    .last_sequence()
                    .unwrap_or(0)
                    .checked_add(1)
                    .context("option premium payment sequence overflow")?,
                expected_revision: state.projection.revision(),
                action: FinancialAction::PayPremium {
                    claim_id,
                    instrument,
                },
            };
            state.projection.apply(&self.book, event)?;
        }
        Ok(())
    }

    fn settle_options(&self, state: &mut ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        while let Some(s) = self
            .option_settlements
            .get(state.next_option_settlement)
            .filter(|s| s.at == at)
        {
            let i = &s.instruction;
            if let Some(delivery) = &i.delivery {
                let DeliveryTarget::Position {
                    position_id,
                    instrument,
                    treatment,
                    ..
                } = &delivery.target
                else {
                    anyhow::bail!("unsupported option delivery target");
                };
                let position = state
                    .projection
                    .position(&i.position_id)
                    .context("missing option delivery cycle")?;
                let TerminalContract::Option { kind, .. } = i.contract else {
                    anyhow::bail!("invalid option terminal instruction");
                };
                let quantity = position
                    .quantity()
                    .checked_mul(delivery.units_per_contract)
                    .context("option delivery quantity overflow")?;
                let quantity = if kind == OptionKind::Call {
                    quantity
                } else {
                    -quantity
                };
                let prior = state.projection.position(position_id);

                match treatment {
                    PositionTreatment::Spot => {
                        anyhow::ensure!(
                            prior.is_none_or(|p| p.instrument() == *instrument
                                && p.treatment() == PositionTreatment::Spot
                                && p.financial_origin().is_some()),
                            "option delivery conflicts with retained security position"
                        );
                        let available = prior.map_or(Decimal::ZERO, |p| p.quantity());
                        anyhow::ensure!(
                            available
                                .checked_add(quantity)
                                .is_some_and(|q| q >= Decimal::ZERO),
                            "insufficient owned securities for option delivery"
                        );
                    }
                    PositionTreatment::Futures(_) => {
                        anyhow::ensure!(
                            prior.is_none(),
                            "option delivery requires fresh futures cycle"
                        );
                    }
                    _ => anyhow::bail!("unsupported option delivery treatment"),
                }
            }
            let key = serde_json::to_vec(&(
                state.projection.scope(),
                &i.authorization_id,
                &i.position_id,
            ))?;
            let event = FinancialEvent {
                scope: state.projection.scope().clone(),
                event_id: format!("option-terminal:{}", blake3::hash(&key).to_hex()),
                source_sha256: s.source_sha256.clone(),
                effective_at: at,
                available_at: at,
                sequence: state
                    .projection
                    .last_sequence()
                    .unwrap_or(0)
                    .checked_add(1)
                    .context("option terminal sequence overflow")?,
                expected_revision: state.projection.revision(),
                action: FinancialAction::SettleDerivative(i.clone()),
            };
            state.projection.apply(&self.book, event)?;
            anyhow::ensure!(
                state
                    .projection
                    .is_futures_delivery_book(self.opening.currency),
                "option settlement created unsupported asset or liability"
            );
            state.next_option_settlement += 1;
        }

        while let Some((_, id)) = self
            .option_cutoffs
            .get(state.next_option_cutoff)
            .filter(|(due, _)| *due == at)
        {
            anyhow::ensure!(
                state
                    .projection
                    .position(id)
                    .is_none_or(|p| p.quantity().is_zero()),
                "open option reached cutoff without confirmed exercise, assignment or lapse"
            );
            state.next_option_cutoff += 1;
        }
        Ok(())
    }

    fn settle_expiries(&self, state: &mut ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        while let Some(expiry) = self
            .expiry_settlements
            .get(state.next_expiry_settlement)
            .filter(|expiry| expiry.at == at)
        {
            anyhow::ensure!(
                !state
                    .reservations
                    .orders()
                    .any(|order| order.instrument == expiry.instrument),
                "active futures reservations at terminal settlement"
            );
            // Positive deliveries precede deliveries out of owned inventory at
            // this contract boundary. The whole boundary is staged atomically.
            let mut positions: Vec<_> = state
                .projection
                .positions()
                .filter(|(_, position)| {
                    position.instrument() == expiry.instrument && !position.quantity().is_zero()
                })
                .map(|(id, p)| (p.quantity().is_sign_negative(), id.to_owned()))
                .collect();
            positions.sort_unstable();
            for (_, id) in positions {
                let position = state
                    .projection
                    .position(&id)
                    .context("missing expiry position")?;
                anyhow::ensure!(
                    position.treatment() == PositionTreatment::Futures(expiry.formula),
                    "expiry formula differs from retained position"
                );
                let mode = if let Some(delivery) = &expiry.delivery {
                    if let DeliveryTarget::Currency { currency } = &delivery.target {
                        let amount = position
                            .quantity()
                            .checked_mul(delivery.units_per_contract)
                            .context("currency delivery quantity overflow")?;
                        let available = state
                            .projection
                            .balance(*currency)
                            .context("missing initialized foreign wallet")?;
                        let units = Decimal::try_from_i128_with_scale(available, 9)?;
                        anyhow::ensure!(
                            units
                                .checked_add(amount)
                                .is_some_and(|q| q >= Decimal::ZERO),
                            "insufficient owned currency for physical delivery"
                        );
                        SettlementMode::Currency(*currency)
                    } else {
                        let DeliveryTarget::Position {
                            position_id,
                            instrument,
                            ..
                        } = &delivery.target
                        else {
                            anyhow::bail!("unsupported futures delivery");
                        };
                        let prior = state.projection.position(position_id);
                        anyhow::ensure!(
                            prior.is_none_or(|p| p.instrument() == *instrument
                                && p.treatment() == PositionTreatment::Spot
                                && p.financial_origin().is_some()),
                            "delivery target conflicts with retained position"
                        );
                        let quantity = position
                            .quantity()
                            .checked_mul(delivery.units_per_contract)
                            .context("delivery quantity overflow")?;
                        let available = prior.map_or(Decimal::ZERO, |p| p.quantity());
                        anyhow::ensure!(
                            available
                                .checked_add(quantity)
                                .is_some_and(|q| q >= Decimal::ZERO),
                            "insufficient owned securities for physical delivery"
                        );
                        SettlementMode::Security(*instrument)
                    }
                } else {
                    SettlementMode::Cash
                };
                let key = serde_json::to_vec(&(state.projection.scope(), &expiry.id, &id))?;
                let event = FinancialEvent {
                    scope: state.projection.scope().clone(),
                    event_id: format!("futures-expiry:{}", blake3::hash(&key).to_hex()),
                    source_sha256: expiry.source_sha256.clone(),
                    effective_at: at,
                    available_at: at,
                    sequence: state
                        .projection
                        .last_sequence()
                        .unwrap_or(0)
                        .checked_add(1)
                        .context("futures expiry sequence overflow")?,
                    expected_revision: state.projection.revision(),
                    action: FinancialAction::SettleDerivative(TerminalSettlement {
                        position_id: id,
                        instrument: expiry.instrument,
                        terms_id: expiry.terms_id.clone(),
                        authorization_id: expiry.id.clone(),
                        settlement_at: at,
                        mode,
                        settlement_fee_per_contract: expiry.fee_per_contract,
                        contract: TerminalContract::Future {
                            expiry: at,
                            settlement_price: expiry.price,
                        },
                        delivery: expiry.delivery.clone(),
                    }),
                };
                state.projection.apply(&self.book, event)?;
            }
            state.next_expiry_settlement += 1;
        }
        Ok(())
    }

    fn apply_cash_adjustments(&self, next: &mut ReplayState, at: UnixNanos) -> anyhow::Result<()> {
        while let Some(cash) = self
            .cash_adjustments
            .get(next.next_cash)
            .filter(|cash| cash.effective_at == at)
        {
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
                    .context("futures cash sequence overflow")?,
                expected_revision: before,
                action: FinancialAction::ExternalCash {
                    money: cash.amount,
                    reason: cash.reason,
                },
            };
            let receipt = next.projection.apply(&self.book, event)?;
            anyhow::ensure!(
                receipt.revision > before && receipt.cash_applied,
                "unacknowledged futures cash event"
            );

            if cash.amount.amount_nanos < 0 {
                let collateral = next
                    .reservations
                    .collateral(&next.projection, &self.book, at)?;
                anyhow::ensure!(
                    collateral.available()?.amount_nanos >= 0,
                    "cash movement exceeds free futures collateral"
                );
            }
            next.next_cash += 1;
        }
        Ok(())
    }

    fn stage(&self, state: &ReplayState, at: UnixNanos) -> anyhow::Result<ReplayState> {
        let mut next = state.clone();
        let before_payment = next.projection.revision();
        self.pay_due_premiums(&mut next, at)?;
        if next.projection.revision() != before_payment
            && next
                .projection
                .balance(self.opening.currency)
                .context("missing premium payment wallet")?
                < 0
        {
            // Preserve the mandatory cash-default journal before a new order
            // or fill can fail admission and discard the payment. Expire
            // same-clock orders so the collateral report is computable.
            let expired: Vec<_> = next
                .reservations
                .orders()
                .filter(|order| order.expires_at <= at)
                .cloned()
                .collect();
            next.reservations.expire(at)?;
            for order in expired {
                self.observe(&mut next, &order, at, Transition::Expired)?;
            }
            return Ok(next);
        }

        if !self.order_actions.is_empty() || self.matching.is_some() {
            let expired: Vec<_> = next
                .reservations
                .orders()
                .filter(|order| order.expires_at <= at)
                .cloned()
                .collect();
            next.reservations.expire(at)?;
            for order in expired {
                self.observe(&mut next, &order, at, Transition::Expired)?;
            }
        }
        self.apply_cash_adjustments(&mut next, at)?;

        if !self.order_actions.is_empty() || self.matching.is_some() {
            while let Some(action) = self
                .order_actions
                .get(next.next_order_action)
                .filter(|action| action.at() == at)
            {
                match action {
                    ScheduledFuturesOrderAction::Reserve(order) => {
                        next.sessions.check_submission(order.instrument)?;
                        next.reservations.reserve(
                            &next.projection,
                            &self.book,
                            order.clone(),
                            at,
                        )?;
                    }
                    ScheduledFuturesOrderAction::Cancel { id, .. } => {
                        next.reservations.cancel(id, at)?;
                    }
                }
                next.next_order_action += 1;
            }
        }

        while let Some(fill) = self.fills.get(next.next_fill).filter(|fill| fill.at == at) {
            let sequence = next
                .projection
                .last_sequence()
                .unwrap_or(0)
                .checked_add(1)
                .context("futures replay sequence overflow")?;
            let event = FinancialEvent {
                scope: next.projection.scope().clone(),
                event_id: format!("futures-fill:{}", fill.id),
                source_sha256: fill.source_sha256.clone(),
                effective_at: at,
                available_at: at,
                sequence,
                expected_revision: next.projection.revision(),
                action: FinancialAction::Fill {
                    position_id: fill.position_id.clone(),
                    instrument: fill.instrument,
                    terms_id: fill.terms_id.clone(),
                    treatment: PositionTreatment::Futures(fill.formula),
                    trade_id: fill.id.clone(),
                    delta: fill.delta,
                    price: fill.price,
                    accrued_per_bond: None,
                    commission: fill.commission,
                },
            };

            if self.liquidation_fills.contains(&fill.id) {
                // Confirmed historical execution already supplies the fill evidence;
                // the risk owner must still admit the forced reduction atomically.
                next.reservations.execute_cash_liquidation(
                    &mut next.projection,
                    &self.book,
                    event,
                    at,
                )?;
            } else if self.order_actions.is_empty() {
                next.projection.apply(&self.book, event)?;
            } else {
                let order_id = self
                    .fill_orders
                    .get(&fill.id)
                    .context("missing futures reservation link")?;
                next.reservations
                    .execute(&mut next.projection, &self.book, order_id, event, at)?;
            }
            next.next_fill += 1;
        }
        self.apply_option_fills(&mut next, at)?;
        if next.clearing.next_deadline() == Some(at) {
            next.last_clearing = Some(next.clearing.advance_with_reservations(
                &mut next.projection,
                &next.reservations,
                &self.book,
                at,
            )?);
            self.assess_clearing_margin(&mut next, at)?;
            if self
                .matching
                .as_ref()
                .is_some_and(|config| config.liquidate)
                && self.cash_maintenance_breach(&next, at)?
                && !Self::market_due(&next, at)
            {
                let before = next
                    .reservations
                    .collateral(&next.projection, &self.book, at)?;
                self.record_liquidation_report(&mut next, at, &before, 0, &BTreeMap::new(), true)?;
            }
        }
        self.settle_expiries(&mut next, at)?;
        let prior_option_settlement = next.next_option_settlement;
        self.settle_options(&mut next, at)?;
        if next.next_option_settlement != prior_option_settlement {
            // Confirmed exercises must not disappear because their resulting
            // futures margin is deficient. Retain the call and actual position.
            self.assess_clearing_margin(&mut next, at)?;
        }
        self.match_market(&mut next, at)?;
        Ok(next)
    }
}

impl SimulationModule for DatedFuturesClearingModule {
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

    fn futures_run_report(&self, at: UnixNanos) -> anyhow::Result<Option<FuturesRunReport>> {
        self.run_report(at).map(Some)
    }

    fn scheduled_deadlines(&self) -> Vec<UnixNanos> {
        let mut deadlines = self.deadlines.clone();
        if let Some(sampling) = &self.equity_sampling {
            deadlines.extend_from_slice(&sampling.schedule.borrow().deadlines);
            deadlines.sort_unstable();
            deadlines.dedup();
        }
        deadlines
    }

    fn prepare_portfolio(
        &self,
        portfolio: &Portfolio,
        start: UnixNanos,
        end: UnixNanos,
        streaming: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.cash_adjustments
                .iter()
                .all(|cash| cash.effective_at > start && cash.effective_at <= end),
            "futures cash movement outside replay window"
        );
        let Some(sampling) = &self.equity_sampling else {
            return Ok(());
        };
        anyhow::ensure!(
            (!streaming || self.runtime_contract.borrow().is_some())
                && self.state.borrow().committed.projection.revision() == 0,
            "futures sampling requires a fresh run and a routed strategy for streaming"
        );
        sampling.prepare(start, end)?;
        portfolio.register_futures_snapshot_account(self.account)
    }

    fn open_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        if let Some(sampling) = &self.equity_sampling {
            {
                let schedule = sampling.schedule.borrow();
                anyhow::ensure!(
                    schedule.start == Some(at) && !schedule.opened,
                    "invalid futures opening sample"
                );
            }
            anyhow::ensure!(
                portfolio.clock().borrow().timestamp_ns() == at,
                "futures portfolio clock mismatch"
            );
            let exact = self.record_portfolio_snapshot(portfolio, &[], sampling.max_age_ns)?;
            let mut schedule = sampling.schedule.borrow_mut();
            schedule.drawdown = Some(FuturesSampledDrawdown::push(None, at, exact.equity_nanos)?);
            schedule.opened = true;
        }
        self.runtime_open
            .set(self.runtime_contract.borrow().is_some());
        Ok(())
    }

    fn sample_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        let Some(sampling) = &self.equity_sampling else {
            let next = self.state.borrow().committed.next_cash;
            for cash in self.cash_adjustments[..next]
                .iter()
                .rev()
                .take_while(|cash| cash.effective_at == at)
            {
                if cash.reason == CashReason::Transfer {
                    portfolio.record_calculated_transfer(
                        self.account,
                        &cash.event_id,
                        at,
                        native_money(cash.amount)?,
                    )?;
                }
            }
            return Ok(());
        };
        {
            let schedule = sampling.schedule.borrow();
            anyhow::ensure!(schedule.opened, "missing opening futures valuation");
            let Some(due) = schedule.deadlines.get(schedule.next).copied() else {
                return Ok(());
            };
            anyhow::ensure!(at <= due, "missed futures valuation deadline");
            if at < due {
                return Ok(());
            }
        }
        anyhow::ensure!(
            portfolio.clock().borrow().timestamp_ns() == at,
            "futures portfolio clock mismatch"
        );
        let marks = sampling.marks_at(&self.state.borrow().committed.projection, at)?;
        let exact = self.record_portfolio_snapshot(portfolio, &marks, sampling.max_age_ns)?;
        let mut schedule = sampling.schedule.borrow_mut();
        schedule.drawdown = Some(FuturesSampledDrawdown::push(
            schedule.drawdown.as_ref(),
            at,
            exact
                .equity_nanos
                .checked_sub(
                    self.state
                        .borrow()
                        .committed
                        .projection
                        .net_transfers_at(self.opening.currency, at)?
                        .unwrap_or_default(),
                )
                .context("futures equity adjustment overflow")?,
        )?);
        schedule.next += 1;
        Ok(())
    }

    fn next_dynamic_deadline(&self) -> Option<UnixNanos> {
        if self.runtime_contract.borrow().is_some() {
            self.state.borrow().committed.reservations.next_expiry()
        } else {
            None
        }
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
            !state.failed && state.pending.is_none(),
            "futures acknowledgement unresolved"
        );
        anyhow::ensure!(
            ctx.venue == self.venue
                && ctx.instruments.is_empty()
                && ctx.matching_engines.is_empty()
                && if self.runtime_cache.borrow().is_some() {
                    self.matching.as_ref().is_some_and(|config| {
                        ctx.cache
                            .is_isolated_futures_account(&self.account, config.instrument)
                    })
                } else {
                    ctx.cache
                        .orders(None, None, None, Some(&self.account), None)
                        .is_empty()
                        && ctx
                            .cache
                            .positions(None, None, None, Some(&self.account), None)
                            .is_empty()
                },
            "futures replay requires dedicated venue without generic execution"
        );
        let account = ctx
            .cache
            .account_for_venue(&self.venue)
            .context("missing native futures wallet")?;
        let AccountAny::Margin(margin) = &*account else {
            anyhow::bail!("futures replay requires margin account");
        };
        let prior_margin = state.committed.native_margin;
        let foreign = self.foreign_wallets(&state.committed.projection)?;
        anyhow::ensure!(
            margin.id() == self.account
                && margin.margins.is_empty()
                && margin.account_margins.len() == usize::from(prior_margin.is_some())
                && margin.balances().len() == 1 + foreign.len(),
            "native futures account identity or collateral mismatch"
        );

        for expected in foreign {
            let actual = margin
                .balance(Some(expected.currency))
                .context("missing native foreign wallet")?;
            anyhow::ensure!(
                actual.total == expected && actual.free == expected && actual.locked.is_zero(),
                "native futures foreign wallet drift"
            );
        }
        let currency = self.opening.currency;
        let before = state
            .committed
            .projection
            .balance(currency)
            .context("missing projected futures wallet")?;
        let expected = native_money(ExactMoney {
            currency,
            amount_nanos: before,
        })?;
        let balance = margin
            .balance(Some(currency))
            .context("missing native RUB balance")?;
        let required = prior_margin.map_or(Money::zero(currency), |(initial, maintenance)| {
            initial.max(maintenance)
        });
        anyhow::ensure!(
            margin
                .account_margin(&currency)
                .map(|m| (m.initial, m.maintenance))
                == prior_margin
                && balance.total == expected
                && balance.locked == required.min(expected)
                && balance.free.checked_add(balance.locked) == Some(expected),
            "native futures wallet drift"
        );
        let due = self.next_boundary(&state.committed);
        anyhow::ensure!(
            due.is_none_or(|due| at <= due),
            "missed futures replay deadline"
        );

        if due != Some(at) && !Self::market_due(&state.committed, at) {
            return Ok(SimulationModuleResult::NotReady);
        }
        let next = self.stage(&state.committed, at)?;
        Ok(SimulationModuleResult::IsolatedFuturesWallet(
            self.stage_wallet(&mut state, next, at)?,
        ))
    }

    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        let Some(next) = state.pending.take() else {
            state.failed = true;
            anyhow::bail!("unexpected futures acknowledgement");
        };

        if state.failed || outcomes != [AccountAdjustmentOutcome::Applied] {
            state.failed = true;
            anyhow::bail!("native futures cash adjustment failed; reset required");
        }

        if let Err(e) = self.mirror_pending(&state.committed, &next, true) {
            state.failed = true;
            return Err(e.context("futures wallet applied but order mirror failed; reset required"));
        }
        state.committed = next;
        Ok(())
    }

    fn log_diagnostics(&self) -> anyhow::Result<()> {
        self.runtime_open.set(false);
        let state = self.state.borrow();
        anyhow::ensure!(
            state.cash_default.is_none(),
            "futures cash default; run did not complete successfully"
        );
        anyhow::ensure!(
            !state.failed && state.pending.is_none(),
            "unresolved futures acknowledgement"
        );
        Ok(())
    }

    fn reset(&self) -> anyhow::Result<()> {
        self.runtime_open.set(false);
        self.published_notifications.set(0);
        self.publishing_notifications.set(false);

        if let Some(sampling) = &self.equity_sampling {
            *sampling.schedule.borrow_mut() = FuturesSampleSchedule::default();
        }
        *self.state.borrow_mut() = State {
            committed: self.initial.clone(),
            pending: None,
            failed: false,
            cash_default: None,
        };
        Ok(())
    }
}

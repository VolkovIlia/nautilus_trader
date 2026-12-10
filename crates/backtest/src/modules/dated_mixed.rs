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


//! Dedicated historical mixed financial ledger driven by the engine clock.
//! The existing absolute margin-wallet acknowledgement protocol is reused;
//! no generic native orders or positions are fabricated.

use std::{cell::{Cell, RefCell}, collections::{BTreeMap, BTreeSet}, rc::Rc};
use nautilus_common::cache::Cache;
use nautilus_model::{events::OrderEventAny, instruments::{Instrument, InstrumentAny}, orders::Order};
use super::futures_order_notifications::{FuturesOrderNotification, Transition, notification};
use nautilus_common::messages::execution::{SubmitOrder, CancelOrder,
    futures::FuturesCommandLane, bond::{BondCommandLane, BondCommandClock}};
use nautilus_risk::engine::RiskEngine;
use anyhow::{Context, ensure};
use nautilus_core::UnixNanos;
use nautilus_model::{
    accounts::{Account, AccountAny}, data::{Data, OrderBookDelta},
    financial::{CashAuthority, CashOrderIntent, CashReason, DatedTerms, ExactMoney, FinancialAction,
        FinancialEvent, FinancialProjection, FinancialScope, FuturesClearingSchedule,
        FuturesClearingSession, FuturesOrderIntent, FuturesOrderReservations, PositionTreatment,
        PublishedBondQuote, QuantityUnit, QuoteConvention, Side, TermsBook, VariationFormula},
    identifiers::{AccountId, InstrumentId, Venue}, types::{Currency, Money},
};
use nautilus_portfolio::{Portfolio, mixed::{MixedAccountSnapshot, MixedMark, value_account}};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use nautilus_execution::matching_engine::bond::{BondReplayDepth, preview_reserved_futures_slice};
use serde::{Deserialize, Serialize};
use super::{AccountAdjustmentOutcome, ExchangeContext, IsolatedFuturesWalletUpdate,
    SimulationModule, SimulationModuleResult};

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
    fn quote(&self, clean_percent: Decimal) -> PublishedBondQuote {
        PublishedBondQuote { instrument: self.instrument, terms_id: self.terms_id.clone(),
            trade_at: self.trade_at, settlement_at: self.settlement_at, available_at: self.available_at,
            accrual_source_sha256: self.accrual_source_sha256.clone(),
            clean_percent, accrued_per_bond: self.accrued_per_bond }
    }
}

/// Explicit economic treatment for a native strategy command.
#[derive(Clone, Debug)]
pub enum MixedRuntimeTreatment {
    Futures(VariationFormula),
    Cash(PositionTreatment),
    Bond { bond: nautilus_model::instruments::Bond, limit: PublishedBondQuote, source_sha256: String },
}

/// Historical actions and explicit opt-in simulated matching.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum MixedReplayAction {
    Financial(FinancialEvent),
    Reserve(FuturesOrderIntent),
    Execute { order_id: String, event: FinancialEvent, partial: bool },
    Cancel { order_id: String, at: UnixNanos },
    /// Historical L3 update with independent exchange and availability clocks.
    MarketDelta(OrderBookDelta),
    EnableAutoMatch(MixedAutoMatchPolicy),
    BondSettlementEvidence(MixedBondSettlementEvidence),
    ReserveCash(CashOrderIntent),
    MatchCash { order_id: String, event: FinancialEvent, max_age_ns: u64 },
    /// Confirmed execution must agree with the executable best level and size.
    MatchFutures { order_id: String, event: FinancialEvent, partial: bool, max_age_ns: u64 },
    /// Confirmed bond execution with dated settlement quote and actual fees.
    MatchBond { event: FinancialEvent, max_age_ns: u64 },
}
impl MixedReplayAction {
    fn at(&self) -> UnixNanos {
        match self {
            Self::Financial(e) | Self::Execute { event: e, .. }
            | Self::MatchFutures { event: e, .. } | Self::MatchBond { event: e, .. }
            | Self::MatchCash { event: e, .. } => e.effective_at,
            Self::MarketDelta(delta) => delta.ts_init,
            Self::EnableAutoMatch(policy) => policy.at,
            Self::BondSettlementEvidence(evidence) => evidence.trade_at,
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
    /// Rejects unsupported versions or invalid opening capital strings.
    pub fn into_config(self) -> anyhow::Result<MixedReplayConfig> {
        ensure!(self.schema == "nautilus-historical-mixed-replay/v1",
            "unsupported historical mixed replay schema");
        let amount_nanos = self.opening_cash_nanos.parse::<i128>()
            .context("invalid mixed opening_cash_nanos integer string")?;
        ensure!(amount_nanos > 0 && amount_nanos.to_string() == self.opening_cash_nanos,
            "opening_cash_nanos must be a canonical positive integer string");
        Ok(MixedReplayConfig {
            venue: self.venue, dataset: self.dataset,
            opening: ExactMoney { currency: "RUB".parse()?, amount_nanos },
            terms: self.terms, actions: self.actions, clearing: self.clearing,
            samples: self.samples, max_mark_age_ns: self.max_mark_age_ns,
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
    pub strategy_id: nautilus_model::identifiers::StrategyId,
    pub client_id: Option<nautilus_model::identifiers::ClientId>,
    pub instruments: Vec<MixedStrategyInstrument>,
}

#[derive(Debug)]
pub(crate) struct MixedStrategyEvidence {
    policies: BTreeMap<InstrumentId, (MixedStrategyInstrumentTreatment, MixedAutoMatchPolicy)>,
    bonds: BTreeMap<InstrumentId, nautilus_model::instruments::Bond>,
    settlements: BTreeMap<(InstrumentId, UnixNanos), MixedBondSettlementEvidence>,
}

impl MixedStrategyReplayConfig {
    pub(crate) fn build(self, definitions: &[InstrumentAny])
        -> anyhow::Result<(MixedReplayConfig, MixedStrategyEvidence)> {
        use nautilus_model::enums::InstrumentClass;
        ensure!(self.schema == "nautilus-mixed-strategy-replay/v1"
            && !definitions.is_empty() && definitions.len() <= 4096
            && definitions.len() == self.instruments.len(),
            "invalid mixed strategy replay schema or instrument inventory");
        let config = self.historical.into_config()?;
        let mut fees = BTreeMap::new();
        let mut settlements = BTreeMap::new();
        let mut markets = BTreeSet::new();
        for action in &config.actions {
            match action {
                MixedReplayAction::MarketDelta(delta) => { markets.insert(delta.instrument_id); }
                MixedReplayAction::EnableAutoMatch(policy) => {
                    ensure!(fees.insert(policy.instrument, policy.clone()).is_none(),
                        "duplicate mixed strategy fee policy");
                }
                MixedReplayAction::BondSettlementEvidence(evidence) => {
                    ensure!(settlements.insert((evidence.instrument, evidence.trade_at), evidence.clone()).is_none(),
                        "duplicate mixed strategy bond publication");
                }
                _ => anyhow::bail!("mixed strategy replay cannot contain scheduled order or fill actions"),
            }
        }
        let rules: BTreeMap<_, _> = self.instruments.iter()
            .map(|rule| (rule.instrument, rule.treatment)).collect();
        let ids: BTreeSet<_> = definitions.iter().map(Instrument::id).collect();
        ensure!(ids.len() == definitions.len() && rules.len() == ids.len()
            && markets == ids && fees.len() == ids.len(),
            "mixed strategy instruments must match depth, definitions and fee policies");
        let mut policies = BTreeMap::new();
        let mut bonds = BTreeMap::new();
        for definition in definitions {
            let id = definition.id();
            let treatment = *rules.get(&id).context("missing mixed strategy treatment")?;
            let fee = fees.remove(&id).context("missing mixed strategy fee policy")?;
            ensure!(id.venue == config.venue && definition.settlement_currency() == config.opening.currency,
                "mixed strategy definition venue or settlement currency mismatch");
            let expected = match treatment {
                MixedStrategyInstrumentTreatment::Stock => InstrumentClass::Spot,
                MixedStrategyInstrumentTreatment::PremiumOption | MixedStrategyInstrumentTreatment::MarginedOption(_) =>
                    InstrumentClass::Option,
                MixedStrategyInstrumentTreatment::Futures(_) => InstrumentClass::Future,
                MixedStrategyInstrumentTreatment::Bond => InstrumentClass::Bond,
            };
            ensure!(definition.instrument_class() == expected, "mixed strategy treatment differs from native definition");
            use nautilus_model::enums::OptionPremiumStyle;
            match treatment {
                MixedStrategyInstrumentTreatment::PremiumOption => ensure!(
                    definition.premium_style() == Some(OptionPremiumStyle::Upfront),
                    "premium option requires explicit upfront premium style"),
                MixedStrategyInstrumentTreatment::MarginedOption(_) => ensure!(
                    definition.premium_style() == Some(OptionPremiumStyle::FuturesStyle),
                    "margined option requires explicit futures-style premium"),
                _ => {}
            }
            if let InstrumentAny::Bond(bond) = definition {
                ensure!(settlements.keys().any(|(instrument, _)| *instrument == id),
                    "mixed strategy bond requires published settlement evidence");
                bonds.insert(id, bond.clone());
            }
            ensure!(config.terms.iter().filter(|terms| terms.instrument == id).all(|terms| {
                let quotation = terms.money.quotation;
                match treatment {
                    MixedStrategyInstrumentTreatment::Stock => matches!(quotation, QuoteConvention::CurrencyPerUnit),
                    MixedStrategyInstrumentTreatment::PremiumOption =>
                        matches!(quotation, QuoteConvention::CurrencyPerUnit | QuoteConvention::Points { .. }),
                    MixedStrategyInstrumentTreatment::Futures(_) | MixedStrategyInstrumentTreatment::MarginedOption(_) =>
                        matches!(quotation, QuoteConvention::Points { .. }),
                    MixedStrategyInstrumentTreatment::Bond => matches!(quotation, QuoteConvention::CleanPercent { .. }),
                }
            }), "mixed strategy quotation differs from configured treatment");
            policies.insert(id, (treatment, fee));
        }
        ensure!(settlements.keys().all(|(id, _)| bonds.contains_key(id)),
            "bond settlement evidence supplied for non-bond strategy instrument");
        for mark in config.clearing.iter().flat_map(|session| &session.marks) {
            ensure!(matches!(rules.get(&mark.instrument),
                Some(MixedStrategyInstrumentTreatment::Futures(formula) | MixedStrategyInstrumentTreatment::MarginedOption(formula))
                    if *formula == mark.formula),
                "clearing mark differs from mixed strategy variation formula");
        }
        Ok((config, MixedStrategyEvidence { policies, bonds, settlements }))
    }
}

impl MixedStrategyEvidence {
    pub(crate) fn submission(&self, command: &SubmitOrder, at: UnixNanos)
        -> anyhow::Result<(MixedRuntimeTreatment, ExactMoney)> {
        let (treatment, policy) = self.policies.get(&command.instrument_id)
            .context("unregistered mixed strategy instrument")?;
        ensure!(policy.at <= at, "mixed strategy fee policy not yet visible");
        let quantity = command.order_init.quantity.as_decimal();
        ensure!(quantity > Decimal::ZERO && quantity.fract().is_zero(),
            "mixed strategy requires positive whole native units");
        let units = quantity.to_i128().context("mixed strategy order quantity overflow")?;
        let fee = ExactMoney { currency: policy.fee_per_unit.currency,
            amount_nanos: policy.fee_per_unit.amount_nanos.checked_mul(units)
                .context("mixed strategy fee ceiling overflow")? };
        let treatment = match treatment {
            MixedStrategyInstrumentTreatment::Stock => MixedRuntimeTreatment::Cash(PositionTreatment::Spot),
            MixedStrategyInstrumentTreatment::PremiumOption => MixedRuntimeTreatment::Cash(PositionTreatment::PremiumOption),
            MixedStrategyInstrumentTreatment::MarginedOption(formula) =>
                MixedRuntimeTreatment::Cash(PositionTreatment::MarginedOption(*formula)),
            MixedStrategyInstrumentTreatment::Futures(formula) => MixedRuntimeTreatment::Futures(*formula),
            MixedStrategyInstrumentTreatment::Bond => {
                let evidence = self.settlements.get(&(command.instrument_id, at))
                    .context("missing point-in-time bond settlement publication")?;
                ensure!(evidence.available_at <= at, "future bond settlement publication");
                let price = command.order_init.price.context("missing bond clean limit")?.as_decimal();
                MixedRuntimeTreatment::Bond {
                    bond: self.bonds.get(&command.instrument_id).context("missing bond definition")?.clone(),
                    limit: evidence.quote(price), source_sha256: policy.source_sha256.clone(),
                }
            }
        };
        Ok((treatment, fee))
    }
}

/// Exact dedicated history; native generic position statistics are not used.
#[derive(Clone, Debug)]
pub struct MixedRunReport {
    pub account: AccountId,
    pub revision: u64,
    pub samples: Vec<MixedAccountSnapshot>,
    pub failed: bool,
    pub cash_default_nanos: Option<i128>,
    pub complete: bool,
}

impl MixedRunReport {
    /// Completed, flow-free performance. Partial/default reports keep their
    /// observations but do not claim a successful full-run statistic.
    ///
    /// # Errors
    /// Rejects inconsistent sample scope, revisions or equity observations.
    pub fn performance(&self) -> anyhow::Result<Option<nautilus_portfolio::mixed_performance::MixedPerformance>> {
        use nautilus_portfolio::mixed_performance::{EquityObservation, analyze};
        if !self.complete || self.failed || self.cash_default_nanos.is_some() {
            return Ok(None);
        }
        let first = self.samples.first().context("missing mixed opening sample")?;
        ensure!(first.revision == 0
            && self.samples.last().is_some_and(|sample| sample.revision == self.revision)
            && self.samples.iter().all(|sample| sample.account == self.account && sample.currency == first.currency)
            && self.samples.windows(2).all(|pair| pair[0].revision <= pair[1].revision),
            "mixed performance sample scope or revision mismatch");
        let observations: Vec<_> = self.samples.iter().map(|sample| EquityObservation {
            at: sample.at, equity_nanos: sample.equity_nanos,
        }).collect();
        analyze(&observations).map(Some)
    }
}

#[derive(Clone, Debug)]
struct Ledger {
    projection: FinancialProjection,
    orders: FuturesOrderReservations,
    clearing: FuturesClearingSchedule,
    next_action: usize,
    native_margin: Option<(Money, Money)>,
    depth: BTreeMap<InstrumentId, BondReplayDepth>,
    auto_match: BTreeMap<InstrumentId, MixedAutoMatchPolicy>,
    bond_evidence: BTreeMap<InstrumentId, MixedBondSettlementEvidence>,
    runtime_orders: BTreeMap<String, FuturesOrderIntent>,
    notifications: Vec<FuturesOrderNotification>,
}
#[derive(Debug)]
struct State {
    committed: Ledger,
    pending: Option<Ledger>,
    samples: Vec<MixedAccountSnapshot>,
    failed: bool,
    cash_default_nanos: Option<i128>,
    next_sample: usize,
    opened: bool,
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
    initial: Ledger,
    state: RefCell<State>,
    runtime_cache: RefCell<Option<(Rc<RefCell<Cache>>, Vec<InstrumentId>)>>,
    published: Cell<usize>,
    publishing: Cell<bool>,
}
fn native(value: ExactMoney) -> anyhow::Result<Money> {
    let decimal = Decimal::try_from_i128_with_scale(value.amount_nanos, 9)?;
    let money = Money::from_decimal_exact(decimal, value.currency)?;
    ensure!(money.as_decimal() == decimal, "inexact mixed wallet amount");
    Ok(money)
}
impl State {
    fn new(initial: Ledger) -> Self {
        Self { committed: initial, pending: None, samples: Vec::new(), failed: false,
            cash_default_nanos: None, next_sample: 0, opened: false }
    }
}
impl DatedMixedModule {
    /// Build a bounded replay, preserving input order at equal timestamps.
    ///
    /// # Errors
    /// Rejects invalid clocks, currency, scope, opening funds or terms.
    pub fn new(mut config: MixedReplayConfig) -> anyhow::Result<Self> {
        ensure!(config.opening.currency.code.as_str() == "RUB" && config.opening.amount_nanos > 0,
            "mixed replay requires positive RUB opening capital");
        native(config.opening)?;
        ensure!(config.actions.len() <= 100_000 && config.samples.len() <= 10_000
            && config.terms.len() <= 100_000 && config.clearing.len() <= 10_000
            && config.samples.iter().all(|sample| sample.marks.len() <= 4096),
            "mixed replay capacity exceeded");
        ensure!(config.terms.iter().all(|terms| terms.instrument.venue == config.venue
            && terms.money.currency == config.opening.currency),
            "mixed replay terms must belong to the configured RUB venue");
        config.actions.sort_by_key(MixedReplayAction::at);
        config.samples.sort_by_key(|sample| sample.at);
        ensure!(config.samples.windows(2).all(|pair| pair[0].at < pair[1].at),
            "duplicate mixed sample clock");
        let account = AccountId::from(format!("{}-001", config.venue).as_str());
        let scope = FinancialScope { dataset: config.dataset, environment: "backtest".into(),
            account: account.to_string() };
        let mut deadlines = BTreeSet::new();
        let market_instruments: BTreeSet<_> = config.actions.iter().filter_map(|action| {
            if let MixedReplayAction::MarketDelta(delta) = action { Some(delta.instrument_id) } else { None }
        }).collect();
        ensure!(market_instruments.len() <= 4096 && market_instruments.iter().all(|id|
            id.venue == config.venue && config.terms.iter().any(|terms| terms.instrument == *id)),
            "mixed market instrument lacks local dated terms");
        let mut automatic = BTreeSet::new();
        let mut bond_publications = BTreeSet::new();
        for action in &config.actions {
            deadlines.insert(action.at());
            if let MixedReplayAction::EnableAutoMatch(policy) = action {
                ensure!(market_instruments.contains(&policy.instrument)
                    && automatic.insert(policy.instrument)
                    && policy.fee_per_unit.currency == config.opening.currency
                    && policy.fee_per_unit.amount_nanos >= 0
                    && policy.source_sha256.len() == 64 && policy.source_sha256.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                    "invalid or duplicate mixed automatic matching policy");
            }
            if let MixedReplayAction::BondSettlementEvidence(evidence) = action {
                ensure!(market_instruments.contains(&evidence.instrument)
                    && bond_publications.insert((evidence.instrument, evidence.trade_at))
                    && !evidence.available_at.is_zero() && evidence.available_at <= evidence.trade_at
                    && evidence.trade_at < evidence.settlement_at
                    && evidence.accrued_per_bond >= Decimal::ZERO
                    && evidence.accrual_source_sha256.len() == 64
                    && evidence.accrual_source_sha256.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                    "invalid or duplicate mixed bond settlement publication");
            }
            if let MixedReplayAction::Reserve(order) = action {
                deadlines.insert(order.expires_at);
            }
            if let MixedReplayAction::ReserveCash(order) = action {
                ensure!(order.instrument.venue == config.venue && order.at < order.expires_at,
                    "invalid mixed cash order venue or expiry");
                deadlines.insert(order.expires_at);
            }
            if let MixedReplayAction::Financial(event) | MixedReplayAction::Execute { event, .. }
                | MixedReplayAction::MatchFutures { event, .. } | MixedReplayAction::MatchBond { event, .. }
                | MixedReplayAction::MatchCash { event, .. } = action {
                ensure!(event.scope == scope && event.effective_at == event.available_at,
                    "mixed event scope or availability mismatch");
                ensure!(!matches!(&event.action, FinancialAction::ExternalCash {
                    reason: CashReason::Transfer, .. }), "mixed replay returns require no external transfers");
            }
            if let MixedReplayAction::Reserve(order) = action {
                ensure!(order.instrument.venue == config.venue && order.at < order.expires_at,
                    "invalid mixed order venue or expiry");
            }
        }
        deadlines.extend(config.clearing.iter().map(|session| session.at));
        deadlines.extend(config.samples.iter().map(|sample| sample.at));
        ensure!(deadlines.len() <= 10_000 && deadlines.iter().all(|at| !at.is_zero()),
            "invalid mixed deadline inventory");
        let book = TermsBook::new(config.terms)?;
        for action in &config.actions {
            if let MixedReplayAction::BondSettlementEvidence(evidence) = action {
                let terms = book.resolve(evidence.instrument, evidence.settlement_at, evidence.available_at)?;
                ensure!(terms.id == evidence.terms_id
                    && matches!(terms.money.quotation, QuoteConvention::CleanPercent { .. }),
                    "mixed bond settlement publication differs from visible terms");
            }
        }
        let initial = Ledger {
            projection: FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![config.opening])?,
            orders: FuturesOrderReservations::new_mixed_cash(scope.clone(), config.opening.currency)?,
            clearing: FuturesClearingSchedule::new(scope, config.opening.currency, config.clearing)?,
            next_action: 0, native_margin: None,
            depth: market_instruments.iter().map(|id| (*id, BondReplayDepth::new(*id))).collect(),
            auto_match: BTreeMap::new(), bond_evidence: BTreeMap::new(),
            runtime_orders: BTreeMap::new(), notifications: Vec::new(),
        };
        Ok(Self { venue: config.venue, account, opening: config.opening, book,
            actions: config.actions, samples: config.samples, max_mark_age_ns: config.max_mark_age_ns,
            deadlines: deadlines.into_iter().collect(), market_instruments,
            state: RefCell::new(State::new(initial.clone())), initial,
            runtime_cache: RefCell::new(None), published: Cell::new(0), publishing: Cell::new(false) })
    }

    /// Opening native wallet balances.
    ///
    /// # Errors
    /// Rejects amounts outside native money precision.
    pub fn starting_balances(&self) -> anyhow::Result<Vec<Money>> { Ok(vec![native(self.opening)?]) }

    pub(crate) const fn account_id(&self) -> AccountId { self.account }

    pub(crate) fn attach_runtime_cache(&self, cache: Rc<RefCell<Cache>>, definitions: Vec<InstrumentAny>)
        -> anyhow::Result<Vec<InstrumentId>> {
        ensure!(self.runtime_cache.borrow().is_none() && !self.state.borrow().opened
            && self.actions.iter().all(|action| matches!(action,
                MixedReplayAction::MarketDelta(_) | MixedReplayAction::EnableAutoMatch(_)
                | MixedReplayAction::BondSettlementEvidence(_))),
            "native mixed mirrors require an exclusive runtime-only replay");
        let ids: BTreeSet<_> = definitions.iter().map(Instrument::id).collect();
        ensure!(!ids.is_empty() && ids.len() == definitions.len() && ids == self.market_instruments,
            "mixed runtime definitions must cover exactly the replay instruments");
        for definition in &definitions {
            use nautilus_model::enums::InstrumentClass;
            ensure!(matches!(definition.instrument_class(), InstrumentClass::Spot | InstrumentClass::Bond
                | InstrumentClass::Future | InstrumentClass::Option)
                && definition.settlement_currency() == self.opening.currency,
                "unsupported mixed runtime native definition");
            if let InstrumentAny::Bond(bond) = definition { bond.validate_definition(&self.book)?; }
        }
        let ids: Vec<_> = ids.into_iter().collect();
        {
            let mut native = cache.try_borrow_mut()?;
            for definition in &definitions {
                ensure!(native.instrument(&definition.id()).is_none_or(|prior| prior.same_definition(definition)),
                    "mixed runtime definition conflicts with cache");
            }
            for definition in definitions { native.add_instrument(definition)?; }
            ensure!(native.is_isolated_mixed_account(&self.account, &ids), "mixed runtime cache not isolated");
        }
        *self.runtime_cache.borrow_mut() = Some((cache, ids.clone()));
        Ok(ids)
    }

    fn observe(&self, ledger: &mut Ledger, id: &str, at: UnixNanos, transition: Transition<'_>)
        -> anyhow::Result<()> {
        let Some(order) = ledger.runtime_orders.get(id) else { return Ok(()); };
        ensure!(ledger.notifications.len() < 100_000, "mixed observation capacity exceeded");
        let sequence = u64::try_from(ledger.notifications.len())?.checked_add(1)
            .context("mixed observation sequence overflow")?;
        let event = notification(ledger.projection.scope(), self.account, order,
            sequence, ledger.projection.revision(), at, transition)?;
        ledger.notifications.push(event);
        Ok(())
    }

    fn mirror_pending(&self, prior: &Ledger, next: &Ledger, apply: bool) -> anyhow::Result<()> {
        let mirror = self.runtime_cache.borrow();
        let Some((cache, ids)) = mirror.as_ref() else { return Ok(()); };
        let events: Vec<OrderEventAny> = next.notifications.get(prior.notifications.len()..)
            .context("mixed notification cursor regressed")?.iter().map(|n| n.event.clone()).collect();
        if events.is_empty() { return Ok(()); }
        if apply {
            cache.try_borrow_mut()?.apply_mixed_order_observations(self.account, ids, &events)
        } else {
            cache.try_borrow()?.validate_mixed_order_observations(self.account, ids, &events)
        }
    }

    fn check_runtime(&self, state: &State, instrument: InstrumentId, at: UnixNanos) -> anyhow::Result<()> {
        ensure!(state.opened && !state.failed && state.pending.is_none()
            && self.market_instruments.contains(&instrument)
            && state.committed.auto_match.contains_key(&instrument)
            && self.next_boundary(&state.committed).is_none_or(|due| at <= due)
            // A timer callback may submit at the timestamp of a visible market
            // publication. Mandatory clearing, expiry and settlement still
            // have priority; only nonfinancial input can remain due.
            && state.committed.clearing.next_deadline().is_none_or(|due| at < due)
            && state.committed.orders.next_expiry().is_none_or(|due| at < due)
            && state.committed.projection.next_bond_deadline().is_none_or(|due| at < due)
            && state.committed.projection.next_premium_deadline().is_none_or(|due| at < due)
            && self.actions[state.committed.next_action..].iter().take_while(|action| action.at() == at)
                .all(|action| matches!(action, MixedReplayAction::MarketDelta(_)
                    | MixedReplayAction::BondSettlementEvidence(_)))
            && self.samples.last().is_some_and(|sample| at < sample.at)
            && state.samples.last().is_some_and(|sample| sample.at <= at),
            "mixed runtime command outside active automatic matching window");
        Ok(())
    }

    fn bond_lane(&self, lane: &FuturesCommandLane, ledger: &Ledger) -> BondCommandLane {
        BondCommandLane { scope: ledger.projection.scope().clone(), trader_id: lane.trader_id,
            strategy_id: lane.strategy_id, client_id: lane.client_id }
    }

    fn command_clock(ledger: &Ledger, at: UnixNanos, source_sha256: String) -> anyhow::Result<BondCommandClock> {
        Ok(BondCommandClock { at, sequence: ledger.projection.last_sequence().unwrap_or(0)
            .checked_add(1).context("mixed runtime sequence overflow")?,
            expected_revision: ledger.projection.revision(), source_sha256 })
    }

    pub(crate) fn stage_runtime_submit(&self, risk: &mut RiskEngine, lane: &FuturesCommandLane,
        command: &SubmitOrder, treatment: MixedRuntimeTreatment, fee_bound: ExactMoney, at: UnixNanos)
        -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        let mut state = self.state.try_borrow_mut().context("mixed state is borrowed")?;
        self.check_runtime(&state, command.instrument_id, at)?;
        let end = self.samples.last().context("missing mixed final sample")?.at;
        ensure!(command.order_init.expire_time.is_some_and(|expiry| expiry <= end),
            "mixed runtime order expiry exceeds replay end");
        let mirror = self.runtime_cache.borrow();
        if let Some((cache, ids)) = mirror.as_ref() {
            let cache = cache.try_borrow()?;
            let cached = cache.order_owned(&command.client_order_id).context("missing mixed native order")?;
            use nautilus_model::enums::InstrumentClass;
            let definition = cache.instrument(&command.instrument_id).context("missing mixed instrument definition")?;
            let compatible = match &treatment {
                MixedRuntimeTreatment::Futures(_) => definition.instrument_class() == InstrumentClass::Future,
                MixedRuntimeTreatment::Cash(PositionTreatment::Spot) => definition.instrument_class() == InstrumentClass::Spot,
                MixedRuntimeTreatment::Cash(PositionTreatment::PremiumOption) =>
                    definition.instrument_class() == InstrumentClass::Option
                        && definition.premium_style() == Some(nautilus_model::enums::OptionPremiumStyle::Upfront),
                MixedRuntimeTreatment::Cash(PositionTreatment::MarginedOption(_)) =>
                    definition.instrument_class() == InstrumentClass::Option
                        && definition.premium_style() == Some(nautilus_model::enums::OptionPremiumStyle::FuturesStyle),
                MixedRuntimeTreatment::Bond { bond, .. } => definition.same_definition(&InstrumentAny::Bond(bond.clone())),
                _ => false,
            };
            let terms = self.book.resolve(command.instrument_id, at, at)?;
            ensure!(compatible && definition.ts_init() <= at
                && definition.activation_ns().is_none_or(|start| start <= at)
                && definition.expiration_ns().is_none_or(|end| command.order_init.expire_time.is_some_and(|expiry| expiry <= end))
                && terms.money.currency == definition.settlement_currency()
                && terms.money.price_increment == definition.price_increment().as_decimal()
                && terms.money.quantity_increment == definition.size_increment().as_decimal(),
                "mixed runtime treatment or native definition mismatch");
            ensure!(ids.contains(&command.instrument_id)
                && cached.init_event() == &command.order_init
                && cached.status() == nautilus_model::enums::OrderStatus::Initialized
                && cache.position_id(&command.client_order_id).copied() == command.position_id,
                "mixed native order differs from command");
        }
        let prior = state.committed.orders.collateral(&state.committed.projection, &self.book, at)?;
        let mut next = state.committed.clone();
        let (notional, observed) = match treatment {
            MixedRuntimeTreatment::Futures(formula) => {
                let order = lane.submit_intent(command, &self.book, formula, fee_bound, at)?;
                let terms = self.book.resolve(order.instrument, at, at)?;
                let notional = terms.money.consideration(order.limit, order.quantity, QuantityUnit::Native)?;
                next.orders.reserve(&next.projection, &self.book, order.clone(), at)?;
                (notional, order)
            }
            MixedRuntimeTreatment::Cash(treatment) => {
                let order = lane.submit_cash_intent(command, &self.book, treatment, fee_bound, at)?;
                let terms = self.book.resolve(order.instrument, at, at)?;
                let notional = terms.money.consideration(order.limit, order.quantity, QuantityUnit::Native)?;
                next.orders.reserve_cash(&next.projection, &self.book, order.clone(), at)?;
                (notional, FuturesOrderIntent { id: order.id, position_id: order.position_id,
                    instrument: order.instrument, terms_id: order.terms_id, source_sha256: order.source_sha256,
                    formula: VariationFormula::PriceDifferenceCurrentPointValue, side: order.side,
                    quantity: order.quantity, limit: order.limit, fee_bound: order.fee_bound,
                    at: order.at, expires_at: order.expires_at })
            }
            MixedRuntimeTreatment::Bond { bond, limit, source_sha256 } => {
                ensure!(limit.settlement_at <= end, "mixed runtime bond settlement exceeds replay end");
                let clock = Self::command_clock(&next, at, source_sha256)?;
                let event = self.bond_lane(lane, &next).submit_event(command, &bond, &self.book,
                    limit.clone(), fee_bound, &clock)?;
                let notional = limit.consideration(&self.book, command.order_init.quantity.as_decimal(),
                    QuantityUnit::Native)?.dirty()?;
                let FinancialAction::ReserveBondOrder { order_id, position_id, delta, expires_at, .. } = &event.action
                    else { anyhow::bail!("unexpected mixed bond reservation"); };
                let observed = FuturesOrderIntent { id: order_id.clone(), position_id: position_id.clone(),
                    instrument: limit.instrument, terms_id: limit.terms_id.clone(),
                    source_sha256: clock.source_sha256.clone(),
                    formula: VariationFormula::PriceDifferenceCurrentPointValue,
                    side: if *delta > Decimal::ZERO { Side::Buy } else { Side::Sell },
                    quantity: delta.abs(), limit: limit.clean_percent, fee_bound,
                    at, expires_at: expires_at.context("missing native bond expiration")? };
                next.orders.apply_mixed_event(&mut next.projection, &self.book, event, at)?;
                (notional, observed)
            }
        };
        if mirror.is_some() {
            let id = observed.id.clone();
            ensure!(next.runtime_orders.insert(id.clone(), observed).is_none(), "duplicate mixed native reservation");
            self.observe(&mut next, &id, at, Transition::Accepted)?;
        }
        let allowed = mirror.as_ref().map(|(_, ids)| ids.as_slice());
        let update = self.wallet_update(&state.committed, &mut next, at)?;
        risk.admit_mixed_runtime_order(self.account, command.instrument_id, at, prior, notional, allowed)?;
        state.pending = Some(next);
        Ok(update)
    }

    pub(crate) fn stage_runtime_cancel(&self, lane: &FuturesCommandLane, command: &CancelOrder,
        at: UnixNanos) -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        let mut state = self.state.try_borrow_mut().context("mixed state is borrowed")?;
        self.check_runtime(&state, command.instrument_id, at)?;
        let mirror = self.runtime_cache.borrow();
        if let Some((cache, ids)) = mirror.as_ref() {
            let cache = cache.try_borrow()?;
            let order = cache.order_owned(&command.client_order_id).context("missing mixed native cancel order")?;
            ensure!(ids.contains(&command.instrument_id)
                && command.venue_order_id.is_none_or(|id| order.venue_order_id() == Some(id)),
                "mixed native cancel identity mismatch");
        } else {
            ensure!(command.venue_order_id.is_none(), "explicit mixed runtime has no native venue order mirror");
        }
        let id = lane.cancel_key(command, at)?;
        let mut next = state.committed.clone();
        if let Some(order) = next.projection.reserved_bond_order(&id) {
            let clock = Self::command_clock(&next, at, order.source_sha256.clone())?;
            let mut local = command.clone();
            local.venue_order_id = None;
            let event = self.bond_lane(lane, &next).cancel_event(&local, &clock)?;
            next.orders.apply_mixed_event(&mut next.projection, &self.book, event, at)?;
        } else {
            next.orders.cancel(&id, at)?;
        }
        self.observe(&mut next, &id, at, Transition::Canceled)?;
        next.runtime_orders.remove(&id);
        let update = self.wallet_update(&state.committed, &mut next, at)?;
        state.pending = Some(next);
        Ok(update)
    }

    fn wallet_update(&self, prior: &Ledger, next: &mut Ledger, at: UnixNanos)
        -> anyhow::Result<IsolatedFuturesWalletUpdate> {
        let cash = self.cash(next)?;
        ensure!(cash.amount_nanos >= 0, "negative mixed native wallet");
        let collateral = next.orders.collateral(&next.projection, &self.book, at)?;
        let reserves = collateral.cash_reserves()?;
        let initial = native(collateral.position_initial.checked_add(reserves)?)?;
        let maintenance = native(collateral.position_maintenance.checked_add(reserves)?)?;
        next.native_margin = (!(initial.is_zero() && maintenance.is_zero())).then_some((initial, maintenance));
        self.mirror_pending(prior, next, false)?;
        Ok(IsolatedFuturesWalletUpdate { account: self.account, before_total: native(self.cash(prior)?)?,
            before_foreign: Vec::new(), foreign: Vec::new(), before_margin: prior.native_margin,
            total: native(cash)?, initial, maintenance })
    }

    fn cash(&self, ledger: &Ledger) -> anyhow::Result<ExactMoney> {
        Ok(ExactMoney { currency: self.opening.currency,
            amount_nanos: ledger.projection.balance(self.opening.currency).context("missing mixed wallet")? })
    }
    fn next_boundary(&self, ledger: &Ledger) -> Option<UnixNanos> {
        self.actions.get(ledger.next_action).map(MixedReplayAction::at).into_iter()
            .chain(ledger.clearing.next_deadline()).chain(ledger.orders.next_expiry())
            .chain(ledger.projection.next_bond_deadline())
            .chain(ledger.projection.next_premium_deadline()).min()
    }
    // Generate simulated executions from the actual best executable level,
    // with an explicit fee policy. No synthetic passive queue fills.
    fn match_automatic(&self, ledger: &mut Ledger, instrument: InstrumentId, at: UnixNanos) -> anyhow::Result<()> {
        let Some(policy) = ledger.auto_match.get(&instrument).cloned() else { return Ok(()); };
        let depth = ledger.depth.get(&instrument).context("missing automatic matching book")?;
        if depth.book().update_count == 0 || depth.book().ts_last.is_zero()
            || at.as_u64().saturating_sub(depth.book().ts_last.as_u64()) > policy.max_age_ns {
            return Ok(());
        }
        // Cancellable locks can exceed cash after clearing. Do not generate
        // new exposures on a distressed account until coverage is restored.
        if ledger.orders.collateral(&ledger.projection, &self.book, at)?.available()?.amount_nanos < 0 {
            return Ok(());
        }
        if matches!(self.book.resolve(instrument, at, at)?.money.quotation, QuoteConvention::CleanPercent { .. }) {
            return self.match_automatic_bonds(ledger, instrument, at, &policy);
        }
        let mut candidates: Vec<_> = ledger.orders.orders().filter(|o| o.instrument == instrument)
            .map(|o| (o.id.clone(), o.side, o.limit, o.at, false))
            .chain(ledger.orders.cash_orders().filter(|o| o.instrument == instrument)
                .map(|o| (o.id.clone(), o.side, o.limit, o.at, true))).collect();
        candidates.sort_by(|a, b| {
            (b.1 == Side::Buy).cmp(&(a.1 == Side::Buy))
                .then_with(|| if a.1 == Side::Buy { b.2.cmp(&a.2) } else { a.2.cmp(&b.2) })
                .then_with(|| a.3.cmp(&b.3)).then_with(|| a.0.cmp(&b.0))
        });
        let mut slices = 0_usize;
        for (id, _, _, _, cash) in candidates {
            loop {
                let depth = ledger.depth.get_mut(&instrument).context("missing automatic matching book")?;
                let (preview, position_id, terms_id, treatment, quantity, fee_bound, side) = if cash {
                    let Some(order) = ledger.orders.cash_order(&id) else { break; };
                    let Some(preview) = depth.preview_cash_slice(order, at, policy.max_age_ns)? else { break; };
                    (preview, order.position_id.clone(), order.terms_id.clone(), order.treatment,
                        order.quantity, order.fee_bound, order.side)
                } else {
                    let Some(order) = ledger.orders.order(&id) else { break; };
                    let Some(preview) = preview_reserved_futures_slice(depth.book(), order, at, policy.max_age_ns)?
                        else { break; };
                    (preview, order.position_id.clone(), order.terms_id.clone(), PositionTreatment::Futures(order.formula),
                        order.quantity, order.fee_bound, order.side)
                };
                ensure!(slices < 4096, "automatic matching slice budget exceeded");
                slices += 1;
                let units = preview.quantity.as_decimal().to_i128().context("automatic fill quantity overflow")?;
                let fee = policy.fee_per_unit.amount_nanos.checked_mul(units).context("automatic fee overflow")?;
                ensure!(units > 0 && fee <= fee_bound.amount_nanos, "automatic fee exceeds remaining order ceiling");
                let sequence = ledger.projection.last_sequence().unwrap_or(0).checked_add(1)
                    .context("automatic financial sequence overflow")?;
                let identity = serde_json::to_vec(&(ledger.projection.scope(), instrument, &id, at, sequence,
                    preview.source_sequence))?;
                let digest = blake3::hash(&identity).to_hex();
                let trade_id = format!("sim-{}", &digest.as_str()[..32]);
                let event = FinancialEvent {
                    scope: ledger.projection.scope().clone(), event_id: trade_id.clone(),
                    source_sha256: policy.source_sha256.clone(), effective_at: at, available_at: at,
                    sequence, expected_revision: ledger.projection.revision(),
                    action: FinancialAction::Fill { position_id, instrument, terms_id, treatment, trade_id: trade_id.clone(),
                        delta: if side == Side::Buy { preview.quantity.as_decimal() } else { -preview.quantity.as_decimal() },
                        price: preview.price.as_decimal(), accrued_per_bond: None,
                        commission: ExactMoney { currency: fee_bound.currency, amount_nanos: fee } },
                };
                let matched = if cash {
                    depth.execute_cash_slice(&mut ledger.orders, &mut ledger.projection, &self.book,
                        &id, event, at, policy.max_age_ns)?
                } else if preview.quantity.as_decimal() < quantity {
                    depth.execute_futures_slice(&mut ledger.orders, &mut ledger.projection, &self.book,
                        &id, event, at, policy.max_age_ns)?
                } else {
                    depth.execute_futures(&mut ledger.orders, &mut ledger.projection, &self.book,
                        &id, event, at, policy.max_age_ns)?
                };
                ensure!(matched.is_some(), "automatic executable depth changed during matching");
                self.observe(ledger, &id, at, Transition::Filled { trade: &trade_id,
                    price: preview.price, quantity: preview.quantity,
                    commission: ExactMoney { currency: fee_bound.currency, amount_nanos: fee } })?;
                if ledger.orders.order(&id).is_none() && ledger.orders.cash_order(&id).is_none() {
                    ledger.runtime_orders.remove(&id);
                }
            }
        }
        Ok(())
    }

    fn match_automatic_bonds(&self, ledger: &mut Ledger, instrument: InstrumentId,
        at: UnixNanos, policy: &MixedAutoMatchPolicy) -> anyhow::Result<()> {
        let Some(evidence) = ledger.bond_evidence.get(&instrument).filter(|e| e.trade_at == at).cloned()
            else { return Ok(()); };
        let mut candidates: Vec<_> = ledger.projection.reserved_bond_orders()
            .filter(|(_, o)| o.limit.instrument == instrument)
            .map(|(id, o)| (id.to_owned(), o.delta > Decimal::ZERO, o.limit.clean_percent,
                o.reservation_sequence)).collect();
        candidates.sort_by(|a, b| b.1.cmp(&a.1)
            .then_with(|| if a.1 { b.2.cmp(&a.2) } else { a.2.cmp(&b.2) })
            .then_with(|| a.3.cmp(&b.3)).then_with(|| a.0.cmp(&b.0)));
        let mut slices = 0_usize;
        for (id, _, _, _) in candidates {
            while let Some(order) = ledger.projection.reserved_bond_order(&id).cloned() {
                if order.expires_at.is_some_and(|end| at >= end)
                    || evidence.settlement_at != order.limit.settlement_at
                    || evidence.terms_id != order.limit.terms_id {
                    break;
                }
                let depth = ledger.depth.get_mut(&instrument).context("missing automatic bond book")?;
                let Some(preview) = depth.preview_bond_slice(&order, at, policy.max_age_ns)? else { break; };
                ensure!(slices < 4096, "automatic bond slice budget exceeded");
                slices += 1;
                let qty = preview.quantity.as_decimal();
                let units = qty.to_i128().context("automatic bond quantity overflow")?;
                let fee = policy.fee_per_unit.amount_nanos.checked_mul(units).context("automatic bond fee overflow")?;
                ensure!(units > 0 && fee <= order.fee_bound.amount_nanos,
                    "automatic bond fee exceeds remaining order ceiling");
                let commission = ExactMoney { currency: order.fee_bound.currency, amount_nanos: fee };
                let sequence = ledger.projection.last_sequence().unwrap_or(0).checked_add(1)
                    .context("automatic bond sequence overflow")?;
                let identity = serde_json::to_vec(&(ledger.projection.scope(), instrument, &id, at,
                    sequence, preview.source_sequence))?;
                let digest = blake3::hash(&identity).to_hex();
                let trade_id = format!("sim-{}", &digest.as_str()[..32]);
                let quote = evidence.quote(preview.price.as_decimal());
                let action = if qty < order.delta.abs() {
                    FinancialAction::PartiallyExecuteReservedBondOrder { order_id: id.clone(),
                        trade_id: trade_id.clone(), quote, quantity: qty, commission }
                } else {
                    FinancialAction::ExecuteReservedBondOrder { order_id: id.clone(),
                        trade_id: trade_id.clone(), quote, commission }
                };
                let event = FinancialEvent { scope: ledger.projection.scope().clone(), event_id: trade_id.clone(),
                    source_sha256: policy.source_sha256.clone(), effective_at: at, available_at: at,
                    sequence, expected_revision: ledger.projection.revision(), action };
                ensure!(depth.execute(&mut ledger.projection, &self.book, event, at, policy.max_age_ns)?.is_some(),
                    "automatic bond executable depth changed during matching");
                ensure!(ledger.orders.collateral(&ledger.projection, &self.book, at)?.available()?.amount_nanos >= 0,
                    "insufficient shared collateral after automatic bond match");
                self.observe(ledger, &id, at, Transition::Filled { trade: &trade_id,
                    price: preview.price, quantity: preview.quantity, commission })?;
                if ledger.projection.reserved_bond_order(&id).is_none() { ledger.runtime_orders.remove(&id); }
            }
        }
        Ok(())
    }

    // Only opted-in automatic bond orders/fills may use the generated clock
    // transitions. Explicit replay retains its original evidence boundary.
    fn advance_automatic_bonds(&self, ledger: &mut Ledger, at: UnixNanos) -> anyhow::Result<()> {
        if ledger.projection.next_bond_deadline() != Some(at) { return Ok(()); }
        let automatic = |instrument: InstrumentId| ledger.auto_match.contains_key(&instrument);
        ensure!(ledger.projection.reserved_bond_orders().filter(|(_, o)| o.expires_at == Some(at))
                .all(|(_, o)| automatic(o.limit.instrument))
            && ledger.projection.pending_bond_fills().filter(|f| f.quote.settlement_at == at)
                .all(|f| automatic(f.quote.instrument)),
            "missing explicit due bond expiry or settlement");
        let mut expired: Vec<_> = ledger.projection.reserved_bond_orders()
            .filter(|(_, o)| o.expires_at == Some(at)).map(|(id, _)| id.to_owned()).collect();
        expired.sort_unstable();
        ledger.projection.advance_bond_deadline(&self.book, at)?;
        for id in expired {
            self.observe(ledger, &id, at, Transition::Expired)?;
            ledger.runtime_orders.remove(&id);
        }
        let _ = ledger.orders.collateral(&ledger.projection, &self.book, at)?;
        Ok(())
    }

    fn stage(&self, ledger: &Ledger, at: UnixNanos) -> anyhow::Result<Ledger> {
        let mut next = ledger.clone();
        let mut touched = BTreeSet::new();
        for id in next.orders.expire(at)? {
            self.observe(&mut next, &id, at, Transition::Expired)?;
            next.runtime_orders.remove(&id);
        }
        while let Some(action) = self.actions.get(next.next_action).filter(|action| action.at() == at) {
            match action {
                MixedReplayAction::Financial(event) => {
                    // For a depth-backed instrument, confirmed executions must
                    // consume the same simulated book as all other fills.
                    let instrument = match &event.action {
                        FinancialAction::Fill { instrument, .. } => Some(*instrument),
                        FinancialAction::DeferredOptionFill(fill) => Some(fill.instrument),
                        FinancialAction::ExecuteReservedBondOrder { quote, .. }
                        | FinancialAction::PartiallyExecuteReservedBondOrder { quote, .. }
                        | FinancialAction::ReserveBondFill { quote, .. } => Some(quote.instrument),
                        FinancialAction::SettledBondFill { quote, trade_id, .. }
                            if next.projection.pending_bond(quote.instrument, trade_id).is_none() => Some(quote.instrument),
                        _ => None,
                    };
                    ensure!(instrument.is_none_or(|id| !self.market_instruments.contains(&id)),
                        "depth-backed execution must use the market matching path");
                    let before = next.projection.revision();
                    let receipt = next.orders.apply_mixed_event(&mut next.projection, &self.book, event.clone(), at)?;
                    ensure!(receipt.revision > before, "duplicate scheduled financial event");
                    if let FinancialAction::ReserveBondOrder { limit, .. } = &event.action {
                        touched.insert(limit.instrument);
                    }
                }
                MixedReplayAction::Reserve(order) => {
                    next.orders.reserve(&next.projection, &self.book, order.clone(), at)?;
                    touched.insert(order.instrument);
                }
                MixedReplayAction::Execute { order_id, event, partial } => {
                    let order = next.orders.order(order_id).context("missing mixed futures reservation")?;
                    ensure!(!self.market_instruments.contains(&order.instrument),
                        "depth-backed futures execution requires MatchFutures");
                    if *partial {
                        next.orders.execute_partial(&mut next.projection, &self.book, order_id, event.clone(), at)?;
                    } else {
                        next.orders.execute(&mut next.projection, &self.book, order_id, event.clone(), at)?;
                    }
                }
                MixedReplayAction::Cancel { order_id, .. } => { next.orders.cancel(order_id, at)?; }
                MixedReplayAction::MarketDelta(delta) => {
                    next.depth.get_mut(&delta.instrument_id).context("unregistered mixed L3 instrument")?
                        .apply_delta(delta, at)?;
                    touched.insert(delta.instrument_id);
                }
                MixedReplayAction::EnableAutoMatch(policy) => {
                    ensure!(next.auto_match.insert(policy.instrument, policy.clone()).is_none(),
                        "automatic matching already enabled");
                    touched.insert(policy.instrument);
                }
                MixedReplayAction::BondSettlementEvidence(evidence) => {
                    ensure!(next.bond_evidence.get(&evidence.instrument)
                        .is_none_or(|prior| prior.trade_at < evidence.trade_at),
                        "out-of-order mixed bond settlement evidence");
                    next.bond_evidence.insert(evidence.instrument, evidence.clone());
                    touched.insert(evidence.instrument);
                }
                MixedReplayAction::MatchFutures { order_id, event, partial, max_age_ns } => {
                    let instrument = next.orders.order(order_id).context("missing mixed futures reservation")?.instrument;
                    ensure!(!next.auto_match.contains_key(&instrument), "explicit and automatic futures matching cannot mix");
                    let depth = next.depth.get_mut(&instrument).context("missing mixed futures L3 book")?;
                    let result = if *partial {
                        depth.execute_futures_slice(&mut next.orders, &mut next.projection, &self.book,
                            order_id, event.clone(), at, *max_age_ns)?
                    } else {
                        depth.execute_futures(&mut next.orders, &mut next.projection, &self.book,
                            order_id, event.clone(), at, *max_age_ns)?
                    };
                    ensure!(result.is_some(), "confirmed futures execution lacks executable depth");
                }
                MixedReplayAction::ReserveCash(order) => {
                    ensure!(next.depth.contains_key(&order.instrument), "missing cash order L3 book");
                    next.orders.reserve_cash(&next.projection, &self.book, order.clone(), at)?;
                    touched.insert(order.instrument);
                }
                MixedReplayAction::MatchCash { order_id, event, max_age_ns } => {
                    let instrument = next.orders.cash_order(order_id).context("missing mixed cash reservation")?.instrument;
                    ensure!(!next.auto_match.contains_key(&instrument), "explicit and automatic cash matching cannot mix");
                    let depth = next.depth.get_mut(&instrument).context("missing mixed cash L3 book")?;
                    let matched = depth.execute_cash_slice(&mut next.orders, &mut next.projection,
                        &self.book, order_id, event.clone(), at, *max_age_ns)?;
                    ensure!(matched.is_some(), "confirmed cash execution lacks executable depth");
                }
                MixedReplayAction::MatchBond { event, max_age_ns } => {
                    let instrument = match &event.action {
                        FinancialAction::ExecuteReservedBondOrder { quote, .. }
                        | FinancialAction::PartiallyExecuteReservedBondOrder { quote, .. } => quote.instrument,
                        _ => anyhow::bail!("mixed bond matching requires reserved execution evidence"),
                    };
                    ensure!(!next.auto_match.contains_key(&instrument), "explicit and automatic bond matching cannot mix");
                    let depth = next.depth.get_mut(&instrument).context("missing mixed bond L3 book")?;
                    let matched = depth.execute(&mut next.projection, &self.book, event.clone(), at, *max_age_ns)?;
                    ensure!(matched.is_some(), "confirmed bond execution lacks executable depth");
                    // The entire ledger and all books are staged together,
                    // so failed cross-asset collateral checks undo consumption.
                    let collateral = next.orders.collateral(&next.projection, &self.book, at)?;
                    ensure!(collateral.available()?.amount_nanos >= 0,
                        "insufficient shared collateral after bond match");
                }
            }
            next.next_action += 1;
        }
        self.advance_automatic_bonds(&mut next, at)?;
        if next.clearing.next_deadline() == Some(at) {
            next.clearing.advance_with_reservations(&mut next.projection, &next.orders, &self.book, at)?;
        }
        for instrument in touched {
            self.match_automatic(&mut next, instrument, at)?;
        }
        ensure!(next.projection.next_bond_deadline().is_none_or(|due| at < due)
            && next.projection.next_premium_deadline().is_none_or(|due| at < due),
            "missing explicit due bond or premium settlement");
        Ok(next)
    }
}
impl SimulationModule for DatedMixedModule {
    fn mixed_order_instruments(&self) -> Option<Vec<InstrumentId>> {
        self.runtime_cache.borrow().as_ref().map(|(_, ids)| ids.clone())
    }

    fn publish_mixed_notifications(&self) -> anyhow::Result<()> {
        if self.runtime_cache.borrow().is_none() || self.publishing.replace(true) { return Ok(()); }
        struct Guard<'a>(&'a Cell<bool>);
        impl Drop for Guard<'_> { fn drop(&mut self) { self.0.set(false); } }
        let _guard = Guard(&self.publishing);
        loop {
            let notification = {
                let state = self.state.borrow();
                ensure!(!state.failed, "failed mixed order owner");
                state.committed.notifications.get(self.published.get()).cloned()
            };
            let Some(notification) = notification else { break; };
            self.published.set(self.published.get() + 1);
            let event = &notification.event;
            let topic = nautilus_common::msgbus::switchboard::get_event_order_topic(event.strategy_id());
            nautilus_common::msgbus::publish_order_event(topic, event);
        }
        Ok(())
    }

    fn mixed_run_report(&self) -> Option<MixedRunReport> {
        let state = self.state.borrow();
        Some(MixedRunReport { account: self.account, revision: state.committed.projection.revision(),
            samples: state.samples.clone(), failed: state.failed, cash_default_nanos: state.cash_default_nanos,
            complete: state.opened && !state.failed && state.pending.is_none()
                && state.next_sample == self.samples.len()
                && self.next_boundary(&state.committed).is_none() })
    }

    fn scheduled_deadlines(&self) -> Vec<UnixNanos> { self.deadlines.clone() }

    fn next_dynamic_deadline(&self) -> Option<UnixNanos> {
        let state = self.state.borrow();
        state.committed.projection.next_bond_deadline().into_iter()
            .chain(state.committed.projection.next_premium_deadline())
            .chain(state.committed.orders.next_expiry())
            .min()
    }

    fn prepare_portfolio(&self, _: &Portfolio, start: UnixNanos, end: UnixNanos, streaming: bool) -> anyhow::Result<()> {
        ensure!(!streaming && !self.state.borrow().opened
            && self.deadlines.iter().all(|at| start < *at && *at <= end)
            && self.samples.last().is_some_and(|sample| sample.at == end),
            "mixed replay requires opening, explicit final marks and bounded nonstreaming schedule");
        Ok(())
    }

    fn open_portfolio(&self, _: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        ensure!(!state.opened && state.committed.projection.revision() == 0, "invalid mixed opening");
        let sample = value_account(&state.committed.projection, &state.committed.orders,
            &self.book, self.account, self.opening.currency, &[], at, self.max_mark_age_ns)?;
        state.samples.push(sample);
        state.opened = true;
        Ok(())
    }

    fn sample_portfolio(&self, _: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        ensure!(state.opened && !state.failed && state.pending.is_none(), "mixed sample before acknowledgement");
        let Some(sample) = self.samples.get(state.next_sample) else { return Ok(()); };
        ensure!(at <= sample.at, "missed mixed sample deadline");
        if at != sample.at { return Ok(()); }
        let value = value_account(&state.committed.projection, &state.committed.orders,
            &self.book, self.account, self.opening.currency, &sample.marks, at, self.max_mark_age_ns)?;
        state.samples.push(value);
        state.next_sample += 1;
        Ok(())
    }

    fn pre_process(&self, _: &Data) -> anyhow::Result<()> { Ok(()) }

    fn process(&self, at: UnixNanos, ctx: &ExchangeContext) -> anyhow::Result<SimulationModuleResult> {
        let mut state = self.state.borrow_mut();
        ensure!(!state.failed && state.pending.is_none() && ctx.venue == self.venue
            && ctx.instruments.is_empty() && ctx.matching_engines.is_empty()
            && if let Some(ids) = self.mixed_order_instruments() {
                ctx.cache.is_isolated_mixed_account(&self.account, &ids)
            } else {
                ctx.cache.orders(None, None, None, Some(&self.account), None).is_empty()
                    && ctx.cache.positions(None, None, None, Some(&self.account), None).is_empty()
            },
            "mixed replay requires exclusive native account ownership");
        let account = ctx.cache.account_for_venue(&self.venue).context("missing mixed native wallet")?;
        let AccountAny::Margin(margin) = &*account else { anyhow::bail!("mixed replay requires margin account"); };
        let currency: Currency = self.opening.currency;
        let before = native(self.cash(&state.committed)?)?;
        let balance = margin.balance(Some(currency)).context("missing native RUB balance")?;
        let expected = state.committed.native_margin;
        let lock = expected.map_or(Money::zero(currency), |(i, m)| i.max(m)).min(before);
        ensure!(margin.id() == self.account && margin.margins.is_empty() && margin.balances().len() == 1
            && margin.account_margins.len() == usize::from(expected.is_some())
            && margin.account_margin(&currency).map(|m| (m.initial, m.maintenance)) == expected
            && balance.total == before && balance.locked == lock
            && balance.free.checked_add(balance.locked) == Some(before), "mixed wallet drift");
        let due = self.next_boundary(&state.committed);
        ensure!(due.is_none_or(|due| at <= due), "missed mixed replay deadline");
        if due != Some(at) { return Ok(SimulationModuleResult::NotReady); }
        let mut next = self.stage(&state.committed, at)?;
        let cash = self.cash(&next)?;
        if cash.amount_nanos < 0 {
            state.failed = true;
            state.cash_default_nanos = Some(cash.amount_nanos);
            anyhow::bail!("mixed cash default; native wallet unchanged");
        }
        let update = self.wallet_update(&state.committed, &mut next, at)?;
        state.pending = Some(next);
        Ok(SimulationModuleResult::IsolatedFuturesWallet(update))
    }

    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        let pending = state.pending.take();
        if state.failed || outcomes != [AccountAdjustmentOutcome::Applied] || pending.is_none() {
            state.failed = true;
            anyhow::bail!("mixed wallet acknowledgement failed; reset required");
        }
        let pending = pending.context("missing pending mixed ledger")?;
        if let Err(error) = self.mirror_pending(&state.committed, &pending, true) {
            state.failed = true;
            return Err(error.context("mixed wallet applied but order mirror failed; reset required"));
        }
        state.committed = pending;
        Ok(())
    }

    fn log_diagnostics(&self) -> anyhow::Result<()> {
        let state = self.state.borrow();
        ensure!(!state.failed && state.pending.is_none() && state.opened
            && state.next_sample == self.samples.len() && self.next_boundary(&state.committed).is_none()
            && state.committed.projection.next_bond_deadline().is_none()
            && state.committed.projection.next_premium_deadline().is_none(),
            "incomplete mixed replay");
        Ok(())
    }

    fn reset(&self) -> anyhow::Result<()> {
        *self.state.borrow_mut() = State::new(self.initial.clone());
        self.published.set(0);
        self.publishing.set(false);
        Ok(())
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        data::order::BookOrder,
        enums::{BookAction, OrderSide},
        financial::{MarginRates, MoneyTerms, PositionTreatment, QuoteConvention, Side, VariationFormula},
        types::{Price, Quantity},
    };

    #[test]
    fn mixed_stock_and_deferred_option_orders_share_cash_and_consume_depth() {
        use nautilus_model::financial::{DeferredOptionFill, PremiumFunding};
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let stock = InstrumentId::from("STOCK.MOEX");
        let option = InstrumentId::from("OPT.MOEX");
        let scope = FinancialScope { dataset: "mixed-cash-depth".into(), environment: "backtest".into(),
            account: "MOEX-001".into() };
        let money = |v: i128| ExactMoney { currency, amount_nanos: v * 1_000_000_000 };
        let terms = |id: &str, instrument| DatedTerms { id: id.into(), instrument,
            effective_from: 1_u64.into(), effective_to: None, available_at: 1_u64.into(),
            source_sha256: "a".repeat(64), supersedes: None, money: MoneyTerms {
                currency, lot_size: Decimal::ONE, quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE, quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            } };
        let order = |id: &str, instrument, treatment, quantity: i64, limit: i64, fee, at: u64| CashOrderIntent {
            id: id.into(), position_id: id.into(), instrument, terms_id: id.into(),
            source_sha256: "a".repeat(64), treatment, side: Side::Buy,
            quantity: Decimal::from(quantity), limit: Decimal::from(limit), fee_bound: money(fee),
            at: at.into(), expires_at: 9_u64.into(),
        };
        let stock_order = order("stock", stock, PositionTreatment::Spot, 2, 100, 2, 2);
        let option_order = order("option", option, PositionTreatment::PremiumOption, 1, 50, 1, 5);
        let delta = |instrument, price: &str, at: u64| OrderBookDelta::new(instrument, BookAction::Add,
            BookOrder::new(OrderSide::Sell, Price::from(price), Quantity::from(1), 1),
            0, 1, at.into(), at.into());
        let event = |id: &str, seq: u64, at: u64, action| FinancialEvent {
            scope: scope.clone(), event_id: id.into(), source_sha256: "b".repeat(64),
            effective_at: at.into(), available_at: at.into(), sequence: seq, expected_revision: seq - 1, action,
        };
        let stock_fill = event("stock-fill", 1, 4, FinancialAction::Fill {
            position_id: "stock".into(), instrument: stock, terms_id: "stock".into(),
            treatment: PositionTreatment::Spot, trade_id: "stock-trade".into(), delta: Decimal::ONE,
            price: Decimal::from(90), accrued_per_bond: None, commission: money(1),
        });
        let option_fill = event("option-fill", 2, 6, FinancialAction::DeferredOptionFill(DeferredOptionFill {
            claim_id: "premium".into(), position_id: "option".into(), instrument: option, terms_id: "option".into(),
            trade_id: "option-trade".into(), delta: Decimal::ONE, price: Decimal::from(45),
            commission: money(1), payment_at: 8_u64.into(), funding: PremiumFunding::FullCash,
        }));
        let pay = event("premium-pay", 3, 8, FinancialAction::PayPremium {
            claim_id: "premium".into(), instrument: option,
        });
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue, dataset: scope.dataset.clone(), opening: money(250),
            terms: vec![terms("stock", stock), terms("option", option)], clearing: vec![], samples: vec![],
            max_mark_age_ns: 0, actions: vec![
                MixedReplayAction::ReserveCash(stock_order),
                MixedReplayAction::MarketDelta(delta(stock, "90", 3)),
                MixedReplayAction::MatchCash { order_id: "stock".into(), event: stock_fill, max_age_ns: 1 },
                MixedReplayAction::ReserveCash(option_order.clone()),
                MixedReplayAction::MarketDelta(delta(option, "45", 5)),
                MixedReplayAction::MatchCash { order_id: "option".into(), event: option_fill, max_age_ns: 1 },
                MixedReplayAction::Financial(pay),
            ],
        }).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        assert_eq!(reserved.orders.collateral(&reserved.projection, &module.book, 2_u64.into()).unwrap().cash_order_reserve, money(202));
        let mut denied = reserved.orders.clone();
        let mut early = option_order;
        early.at = 2_u64.into();
        assert!(denied.reserve_cash(&reserved.projection, &module.book, early, 2_u64.into()).is_err());
        let visible = module.stage(&reserved, 3_u64.into()).unwrap();
        let partial = module.stage(&visible, 4_u64.into()).unwrap();
        assert_eq!(partial.projection.balance(currency), Some(money(159).amount_nanos));
        assert_eq!(partial.orders.cash_order("stock").unwrap().quantity, Decimal::ONE);
        assert_eq!(partial.orders.cash_order("stock").unwrap().fee_bound, money(1));
        assert!(partial.depth[&stock].book().best_ask_price().is_none());
        let both = module.stage(&partial, 5_u64.into()).unwrap();
        let filled = module.stage(&both, 6_u64.into()).unwrap();
        let collateral = filled.orders.collateral(&filled.projection, &module.book, 6_u64.into()).unwrap();
        assert_eq!(collateral.cash, money(158));
        assert_eq!(collateral.cash_order_reserve, money(101));
        assert_eq!(collateral.premium_reserve, money(45));
        assert_eq!(collateral.available().unwrap(), money(12));
        assert!(filled.depth[&option].book().best_ask_price().is_none());
        let paid = module.stage(&filled, 8_u64.into()).unwrap();
        assert_eq!(paid.projection.balance(currency), Some(money(113).amount_nanos));
        let expired = module.stage(&paid, 9_u64.into()).unwrap();
        assert_eq!(expired.orders.collateral(&expired.projection, &module.book, 9_u64.into()).unwrap().available().unwrap(), money(113));
    }

    #[test]
    fn mixed_automatic_bonds_require_visible_aci_and_settle_generated_trades() {
        use nautilus_model::{identifiers::Symbol, instruments::Bond};
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("BOND.MOEX");
        let money = |v: i128| ExactMoney { currency, amount_nanos: v * 1_000_000_000 };
        let scope = FinancialScope { dataset: "mixed-bond-auto".into(), environment: "backtest".into(),
            account: "MOEX-001".into() };
        let terms = DatedTerms { id: "bond".into(), instrument, effective_from: 1_u64.into(),
            effective_to: None, available_at: 1_u64.into(), source_sha256: "a".repeat(64), supersedes: None,
            money: MoneyTerms { currency, lot_size: Decimal::ONE, quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE, quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(100), nominal_currency: currency, nominal_fx: None },
                margin: MarginRates::default() } };
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let bond = Bond::new(instrument, Symbol::from("BOND"), 1_u64.into(), 100_u64.into(),
            1_u64.into(), 1_u64.into(), 0, &book).unwrap();
        let evidence = |at: u64| MixedBondSettlementEvidence { instrument, terms_id: "bond".into(),
            trade_at: at.into(), settlement_at: 8_u64.into(), available_at: at.into(),
            accrual_source_sha256: "c".repeat(64), accrued_per_bond: Decimal::from(5) };
        let reserve = FinancialEvent { scope: scope.clone(), event_id: "reserve".into(),
            source_sha256: "d".repeat(64), effective_at: 2_u64.into(), available_at: 2_u64.into(),
            sequence: 1, expected_revision: 0, action: FinancialAction::ReserveBondOrder {
                order_id: "bond-order".into(), position_id: "bond-position".into(), bond,
                limit: evidence(2).quote(Decimal::from(100)), delta: Decimal::from(2),
                fee_bound: money(2), expires_at: Some(8_u64.into()),
            } };
        let delta = |seq: u64, price: &str, at: u64| OrderBookDelta::new(instrument, BookAction::Add,
            BookOrder::new(OrderSide::Sell, Price::from(price), Quantity::from(1), seq),
            0, seq, at.into(), at.into());
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue, dataset: scope.dataset.clone(), opening: money(500), terms: vec![terms],
            clearing: vec![], samples: vec![], max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy { instrument, at: 2_u64.into(),
                    fee_per_unit: money(1), source_sha256: "b".repeat(64), max_age_ns: 1 }),
                MixedReplayAction::Financial(reserve),
                MixedReplayAction::MarketDelta(delta(1, "90", 3)),
                MixedReplayAction::BondSettlementEvidence(evidence(4)),
                MixedReplayAction::MarketDelta(delta(2, "95", 5)),
                MixedReplayAction::BondSettlementEvidence(evidence(5)),
            ],
        }).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        assert_eq!(reserved.projection.reserved_bond_order_cash(currency).unwrap(), money(212).amount_nanos);
        let no_aci = module.stage(&reserved, 3_u64.into()).unwrap();
        assert_eq!(no_aci.projection.revision(), 1);
        assert!(no_aci.depth[&instrument].book().best_ask_price().is_some());
        let partial = module.stage(&no_aci, 4_u64.into()).unwrap();
        assert_eq!(partial.projection.reserved_bond_cash(currency).unwrap(), money(96).amount_nanos);
        assert_eq!(partial.projection.reserved_bond_order("bond-order").unwrap().delta, Decimal::ONE);
        let filled = module.stage(&partial, 5_u64.into()).unwrap();
        assert!(filled.projection.reserved_bond_order("bond-order").is_none());
        assert_eq!(filled.projection.reserved_bond_cash(currency).unwrap(), money(197).amount_nanos);
        assert_eq!(filled.projection.balance(currency), Some(money(500).amount_nanos));
        assert_eq!(module.next_boundary(&filled), Some(8_u64.into()));
        let settled = module.stage(&filled, 8_u64.into()).unwrap();
        assert_eq!(settled.projection.balance(currency), Some(money(303).amount_nanos));
        assert_eq!(settled.projection.position("bond-position").unwrap().quantity(), Decimal::from(2));
        assert_eq!(settled.projection.reserved_bond_cash(currency).unwrap(), 0);
        assert_eq!(settled.projection.revision(), 5);
        assert!(module.next_boundary(&settled).is_none());
    }

    #[test]
    fn mixed_margined_option_l3_short_and_clearing_rebase_without_premium_cash() {
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("MOPT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let money = |v: i128| ExactMoney { currency, amount_nanos: v * 1_000_000_000 };
        let terms = DatedTerms { id: "option".into(), instrument, effective_from: 1_u64.into(),
            effective_to: None, available_at: 1_u64.into(), source_sha256: "a".repeat(64), supersedes: None,
            money: MoneyTerms { currency, lot_size: Decimal::ONE, quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE, quotation: QuoteConvention::Points { tick_value: Decimal::from(10) },
                margin: MarginRates { initial_buy: Some(Decimal::from(100)), initial_sell: Some(Decimal::from(150)),
                    maintenance_buy: Some(Decimal::from(80)), maintenance_sell: Some(Decimal::from(120)) } } };
        let order = CashOrderIntent { id: "short".into(), position_id: "short-position".into(), instrument,
            terms_id: "option".into(), source_sha256: "a".repeat(64),
            treatment: PositionTreatment::MarginedOption(formula), side: Side::Sell,
            quantity: Decimal::from(2), limit: Decimal::from(20), fee_bound: money(2),
            at: 2_u64.into(), expires_at: 9_u64.into() };
        let delta = OrderBookDelta::new(instrument, BookAction::Add,
            BookOrder::new(OrderSide::Buy, Price::from("20"), Quantity::from(2), 1),
            0, 1, 3_u64.into(), 3_u64.into());
        let mark = |at: u64, price: i64| nautilus_model::financial::FuturesClearingSession {
            id: format!("clear-{at}"), at: at.into(),
            marks: vec![nautilus_model::financial::FuturesClearingMark {
                instrument, terms_id: "option".into(), source_sha256: "a".repeat(64),
                available_at: at.into(), price: Decimal::from(price), formula,
            }],
        };
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue, dataset: "mixed-margined-option".into(), opening: money(500), terms: vec![terms],
            actions: vec![
                MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy { instrument, at: 2_u64.into(),
                    fee_per_unit: money(1), source_sha256: "b".repeat(64), max_age_ns: 1 }),
                MixedReplayAction::ReserveCash(order), MixedReplayAction::MarketDelta(delta),
            ], clearing: vec![mark(4, 25), mark(5, 23)], samples: vec![], max_mark_age_ns: 0,
        }).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        assert_eq!(reserved.orders.collateral(&reserved.projection, &module.book, 2_u64.into()).unwrap()
            .cash_order_reserve, money(302));
        let filled = module.stage(&reserved, 3_u64.into()).unwrap();
        assert_eq!(filled.projection.balance(currency), Some(money(498).amount_nanos));
        assert_eq!(filled.projection.position("short-position").unwrap().quantity(), Decimal::from(-2));
        let cleared = module.stage(&filled, 4_u64.into()).unwrap();
        assert_eq!(cleared.projection.balance(currency), Some(money(398).amount_nanos));
        let recovered = module.stage(&cleared, 5_u64.into()).unwrap();
        assert_eq!(recovered.projection.balance(currency), Some(money(438).amount_nanos));
        let collateral = recovered.orders.collateral(&recovered.projection, &module.book, 5_u64.into()).unwrap();
        assert_eq!(collateral.position_initial, money(300));
        assert_eq!(collateral.position_maintenance, money(240));
        assert_eq!(collateral.available().unwrap(), money(138));
    }

    #[test]
    fn mixed_automatic_matching_generates_partial_fills_from_visible_depth() {
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("STOCK.MOEX");
        let money = |v: i128| ExactMoney { currency, amount_nanos: v * 1_000_000_000 };
        let terms = DatedTerms { id: "stock".into(), instrument, effective_from: 1_u64.into(),
            effective_to: None, available_at: 1_u64.into(), source_sha256: "a".repeat(64), supersedes: None,
            money: MoneyTerms { currency, lot_size: Decimal::ONE, quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE, quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default() } };
        let order = CashOrderIntent { id: "order".into(), position_id: "long".into(), instrument,
            terms_id: "stock".into(), source_sha256: "a".repeat(64), treatment: PositionTreatment::Spot,
            side: Side::Buy, quantity: Decimal::from(2), limit: Decimal::from(100),
            fee_bound: money(2), at: 2_u64.into(), expires_at: 8_u64.into() };
        let delta = |seq: u64, price: &str, at: u64| OrderBookDelta::new(instrument, BookAction::Add,
            BookOrder::new(OrderSide::Sell, Price::from(price), Quantity::from(1), seq),
            0, seq, at.into(), at.into());
        let module = DatedMixedModule::new(MixedReplayConfig {
            venue, dataset: "mixed-auto".into(), opening: money(300), terms: vec![terms],
            clearing: vec![], samples: vec![], max_mark_age_ns: 0,
            actions: vec![
                MixedReplayAction::EnableAutoMatch(MixedAutoMatchPolicy { instrument, at: 2_u64.into(),
                    fee_per_unit: money(1), source_sha256: "b".repeat(64), max_age_ns: 1 }),
                MixedReplayAction::ReserveCash(order),
                MixedReplayAction::MarketDelta(delta(1, "90", 3)),
                MixedReplayAction::MarketDelta(delta(2, "101", 4)),
                MixedReplayAction::MarketDelta(delta(3, "95", 5)),
            ],
        }).unwrap();
        let reserved = module.stage(&module.initial, 2_u64.into()).unwrap();
        assert_eq!(reserved.projection.revision(), 0);
        let partial = module.stage(&reserved, 3_u64.into()).unwrap();
        assert_eq!(partial.projection.balance(currency), Some(money(209).amount_nanos));
        assert_eq!(partial.orders.cash_order("order").unwrap().quantity, Decimal::ONE);
        let outside_limit = module.stage(&partial, 4_u64.into()).unwrap();
        assert_eq!(outside_limit.projection.revision(), 1);
        let filled = module.stage(&outside_limit, 5_u64.into()).unwrap();
        assert_eq!(filled.projection.revision(), 2);
        assert_eq!(filled.projection.balance(currency), Some(money(113).amount_nanos));
        assert!(filled.orders.cash_order("order").is_none());
        assert_eq!(filled.projection.position("long").unwrap().quantity(), Decimal::from(2));
        let replayed = module.stage(&outside_limit, 5_u64.into()).unwrap();
        assert_eq!(replayed.projection.committed_events(), filled.projection.committed_events());
    }

    #[test]
    fn mixed_l3_matching_rejects_mismatched_evidence_without_consuming_depth() {
        let venue = Venue::from("MOEX");
        let currency: Currency = "RUB".parse().unwrap();
        let instrument = InstrumentId::from("FUT.MOEX");
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let scope = FinancialScope { dataset: "mixed-depth".into(), environment: "backtest".into(),
            account: "MOEX-001".into() };
        let money = |v: i128| ExactMoney { currency, amount_nanos: v * 1_000_000_000 };
        let terms = DatedTerms { id: "future".into(), instrument, effective_from: 1_u64.into(),
            effective_to: None, available_at: 1_u64.into(), source_sha256: "a".repeat(64), supersedes: None,
            money: MoneyTerms { currency, lot_size: Decimal::ONE, quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE, quotation: QuoteConvention::Points { tick_value: Decimal::TEN },
                margin: MarginRates { initial_buy: Some(Decimal::from(150)), initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)), maintenance_sell: Some(Decimal::from(120)) } } };
        let order = FuturesOrderIntent { id: "order".into(), position_id: "long".into(),
            instrument, terms_id: "future".into(), source_sha256: "a".repeat(64), formula,
            side: Side::Buy, quantity: Decimal::from(2), limit: Decimal::from(101), fee_bound: money(2),
            at: 2_u64.into(), expires_at: 8_u64.into() };
        let delta = OrderBookDelta::new(instrument, BookAction::Add,
            BookOrder::new(OrderSide::Sell, Price::from("100"), Quantity::from(1), 1),
            0, 1, 3_u64.into(), 3_u64.into());
        let event = |price: i64| FinancialEvent { scope: scope.clone(), event_id: "match".into(),
            source_sha256: "b".repeat(64), effective_at: 4_u64.into(), available_at: 4_u64.into(),
            sequence: 1, expected_revision: 0,
            action: FinancialAction::Fill { position_id: "long".into(), instrument, terms_id: "future".into(),
                treatment: PositionTreatment::Futures(formula), trade_id: "trade".into(),
                delta: Decimal::ONE, price: Decimal::from(price), accrued_per_bond: None, commission: money(1) } };
        let config = |price| MixedReplayConfig { venue, dataset: scope.dataset.clone(), opening: money(1000),
            terms: vec![terms.clone()], clearing: vec![], samples: vec![], max_mark_age_ns: 0,
            actions: vec![MixedReplayAction::Reserve(order.clone()), MixedReplayAction::MarketDelta(delta),
                MixedReplayAction::MatchFutures { order_id: "order".into(), event: event(price),
                    partial: true, max_age_ns: 1 }] };
        let bad = DatedMixedModule::new(config(101)).unwrap();
        let good = DatedMixedModule::new(config(100)).unwrap();
        let reserved = bad.stage(&bad.initial, 2_u64.into()).unwrap();
        let visible = bad.stage(&reserved, 3_u64.into()).unwrap();
        assert!(bad.stage(&visible, 4_u64.into()).is_err());
        assert_eq!(visible.projection.revision(), 0);
        assert_eq!(visible.orders.order("order").unwrap().quantity, Decimal::from(2));
        let filled = good.stage(&visible, 4_u64.into()).unwrap();
        assert_eq!(filled.projection.revision(), 1);
        assert_eq!(filled.orders.order("order").unwrap().quantity, Decimal::ONE);
        assert_eq!(filled.projection.balance(currency), Some(money(999).amount_nanos));
        assert!(filled.depth[&instrument].book().best_ask_price().is_none());
        assert!(visible.depth[&instrument].book().best_ask_price().is_some());
    }
}

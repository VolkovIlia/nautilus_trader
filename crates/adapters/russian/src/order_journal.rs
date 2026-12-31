//! Single-writer, append-only broker execution intent journal.
//! The broker RPC is never attempted until its immutable intent has been fsynced.
//! An incomplete tail is an explicit recovery error, not automatically discarded.
//! The journal is local trusted storage; this is not a distributed transaction.

use std::{
    collections::{HashMap, HashSet},
    fmt::Debug,
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::Path,
    sync::{Arc, Mutex, RwLock, Weak},
};

use anyhow::Context;
use nautilus_common::{
    cache::Cache,
    clients::{ClientConnectionIssue, UndispatchedOrderList},
    messages::execution::{
        GenerateFillReports, GenerateOrderStatusReport, GenerateOrderStatusReports, SubmitOrder,
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_live::execution::reports::retain_order_status_reports;
use nautilus_model::{
    enums::{OrderSide, OrderStatus},
    events::{OrderEventAny, OrderSubmitted},
    financial::TermsBook,
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, PositionId, StrategyId,
        TraderId, VenueOrderId,
    },
    orders::{Order, OrderAny},
    reports::{ExecutionFeeCorrectionDraft, ExecutionFillFact, FillReport, OrderStatusReport},
    types::{AccountBalance, Currency, Price, Quantity},
};
use serde::{Deserialize, Serialize};

use crate::{
    common::segment,
    financial_stream::{FinancialObservation, FinancialPayload},
    history_recovery::{
        BondCouponPosting, CashTransferPosting, ContractCashUpdate, DividendPosting,
        HistoricalSpotExecution, HistoricalSpotOrder, IncomeCut, OpeningOrderEvidence,
        ReconciledSpotHistory, opening_request_key,
    },
    market::MarketMapping,
    orders::{
        BrokerFillStage, BrokerOrderObservation, DerivativeRelease, ListingDetails,
        OrderInstruction, PreparedOrder,
    },
    private_stream::{PrivateOrderState, PrivateTrade, PrivateTradeBatch, execution_time_matches},
    production_risk::DerivativeAdmission,
    provider::{InstrumentFamily, TBankInstrumentUniverse, VerifiedInstrument},
    reports::{MatchedCosts, SandboxSettlementEvidence},
};

/// Terminal orders from verified broker history, excluding local submissions.
/// A limit order missing both terms appears in both lists and never in reports.
#[derive(Debug, Default)]
pub struct OpeningOrderCoverage {
    pub reports: Vec<OrderStatusReport>,
    pub missing_time_in_force: Vec<VenueOrderId>,
    pub missing_limit_price: Vec<VenueOrderId>,
}

impl OpeningOrderCoverage {
    /// Whether all orders in the selected scope have complete native reports.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.missing_time_in_force.is_empty() && self.missing_limit_price.is_empty()
    }

    pub(crate) fn record(&mut self, venue: VenueOrderId, evidence: OpeningOrderEvidence) {
        match evidence {
            OpeningOrderEvidence::Complete(report) => self.reports.push(*report),
            OpeningOrderEvidence::Incomplete {
                missing_time_in_force,
                missing_limit_price,
            } => {
                if missing_time_in_force {
                    self.missing_time_in_force.push(venue);
                }

                if missing_limit_price {
                    self.missing_limit_price.push(venue);
                }
            }
        }
    }

    pub(crate) fn sort(&mut self) {
        self.reports
            .sort_unstable_by_key(|row| (row.ts_accepted, row.instrument_id, row.venue_order_id));
        self.missing_time_in_force.sort_unstable();
        self.missing_limit_price.sort_unstable();
    }

    pub(crate) fn into_reports(self) -> anyhow::Result<Vec<OrderStatusReport>> {
        anyhow::ensure!(
            self.missing_time_in_force.is_empty(),
            "opening order time in force unavailable or inconsistent"
        );
        anyhow::ensure!(
            self.missing_limit_price.is_empty(),
            "opening limit unavailable"
        );
        Ok(self.reports)
    }
}

const VERSION: u32 = 2;
const MAX_BYTES: u64 = 128 * 1024 * 1024;
const MAX_LINE: usize = 2 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SettlementRow {
    request_id: UUID4,
    evidence: Box<SandboxSettlementEvidence>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ContractProgress {
    pub observation: BrokerOrderObservation,
    costs: Option<MatchedCosts>,
    unfilled: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Record {
    Header {
        version: u32,
        environment: String,
        account: String,
    },
    ExtendProductionScope {
        instruments: Vec<InstrumentId>,
    },
    // Earlier queues recorded routing and instruction only.
    QueuedIoc(QueueReceipt),
    QueuedDelivery(QueueReceipt),
    QueuedLimit(QueueReceipt),
    DirectAdmission(QueueReceipt),
    InterruptedContract {
        id: ClientOrderId,
        command: UUID4,
        init: UUID4,
    },
    ListAdmission {
        command: UUID4,
        members: Vec<QueueReceipt>,
    },
    Submit(PreparedOrder),
    DerivativeSubmit {
        order: PreparedOrder,
        admission: Box<DerivativeAdmission>,
    },
    ProductionPeerSubmit(PreparedOrder),
    DerivativeReplace {
        target: UUID4,
        order: PreparedOrder,
        admission: Box<DerivativeAdmission>,
        reduction: Option<(OrderListId, UUID4)>,
    },
    Replace {
        target: UUID4,
        order: PreparedOrder,
    },
    ReduceCashListMember {
        target: UUID4,
        order: PreparedOrder,
        list: OrderListId,
        init: UUID4,
    },
    ReduceBracketEntry {
        target: UUID4,
        order: PreparedOrder,
        list: OrderListId,
        init: UUID4,
    },
    ReduceClassListMember {
        target: UUID4,
        order: PreparedOrder,
        list: OrderListId,
        init: UUID4,
    },
    ReplaceWithPartialPeers {
        target: UUID4,
        order: PreparedOrder,
    },
    ConfirmReplace {
        request_id: UUID4,
    },
    AbandonReplace {
        request_id: UUID4,
    },
    Observe(BrokerOrderObservation),
    SandboxBondCancellation {
        observation: Box<BrokerOrderObservation>,
        operation: Box<serde_json::Value>,
    },
    ProductionContractGroup {
        history: Box<ReconciledSpotHistory>,
        active: Vec<BrokerOrderObservation>,
        progress: Vec<ContractProgress>,
    },
    PartialProductionContract {
        observation: BrokerOrderObservation,
        listed: Box<BrokerOrderObservation>,
        history: Box<ReconciledSpotHistory>,
    },
    SettledProductionContract {
        observation: BrokerOrderObservation,
        matched: Box<MatchedCosts>,
        history: Box<ReconciledSpotHistory>,
    },
    UnfilledProductionContract {
        observation: BrokerOrderObservation,
        evidence: serde_json::Value,
    },
    SandboxIocExecution {
        observation: BrokerOrderObservation,
        executed_nanos: i128,
    },
    PrivateTrades(PrivateTradeBatch),
    PrivateState(PrivateOrderState),
    PrivateFinancial(FinancialObservation),
    RestSpotBaseline(Box<crate::history_recovery::ReconciledSpotHistory>),
    RestSpotCouponCredit(Box<crate::history_recovery::ReconciledSpotHistory>),
    ContractCash(ContractCashUpdate),
    RestSpotCoupons {
        account: String,
        as_of: UnixNanos,
        postings: Vec<BondCouponPosting>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        dividends: Vec<DividendPosting>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        transfers: Option<Vec<CashTransferPosting>>,
    },
    Costs {
        request_id: UUID4,
        matched: MatchedCosts,
    },
    SandboxSettlement(SettlementRow),
    SandboxSettlements(Vec<SettlementRow>),
    SandboxReconciliation {
        working: Vec<BrokerOrderObservation>,
        settlements: Vec<SettlementRow>,
    },
    // Additive v2 record: old readers fail closed on this unknown variant.
    ExecutionConflict(ExecutionConflictEvidence),
    RecheckedImmediateCancellation(Box<[BrokerOrderObservation; 2]>),
    RecheckedSparseAcknowledgement {
        observations: Box<[BrokerOrderObservation; 2]>,
        matched: MatchedCosts,
    },
    RecheckedMarketAcknowledgement {
        observations: Box<[BrokerOrderObservation; 2]>,
        matched: MatchedCosts,
    },
    // Preserve the v2 wire name for previously verified IOC recoveries.
    #[serde(rename = "RecheckedIocCosts")]
    RecheckedLimitCosts {
        observations: Box<[BrokerOrderObservation; 2]>,
        matched: MatchedCosts,
    },
    RecheckedProductionAcknowledgement {
        observations: Box<[BrokerOrderObservation; 2]>,
        matched: MatchedCosts,
    },
    VerifiedFeeCorrection(Box<crate::corrections::FeeCorrectionEvidence>),
    Cancel {
        request_id: UUID4,
        target: UUID4,
        at: UnixNanos,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        progress: Option<Box<BrokerOrderObservation>>,
    },
    CancelAck {
        request_id: UUID4,
        at: UnixNanos,
    },
}

/// First independently retained contradiction of the original execution
/// history. The candidate is evidence for manual reconciliation, not a
/// correction instruction or authorization to mutate accounting.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ExecutionConflictEvidence {
    Observation(BrokerOrderObservation),
    Costs {
        request_id: UUID4,
        matched: MatchedCosts,
    },
    PrivateTrades(PrivateTradeBatch),
    PrivateState(PrivateOrderState),
}

/// Immutable inputs for explicit reconciliation. This is diagnostic evidence,
/// not an authorization to replace fills, fees, balances or positions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionConflictReview {
    pub account: String,
    pub request_id: UUID4,
    pub original_order: PreparedOrder,
    pub retained_observation: BrokerOrderObservation,
    pub retained_stages: Vec<BrokerFillStage>,
    pub retained_costs: Option<MatchedCosts>,
    pub retained_private_trades: Vec<PrivateTrade>,
    pub retained_private_state: Option<PrivateOrderState>,
    pub contradiction: ExecutionConflictEvidence,
}

/// Local execution quarantine evidence without account, order or trade identifiers.
/// A verified proposal does not clear the conflict or authorize trading.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionConflictSummary {
    pub instrument_id: InstrumentId,
    pub source: &'static str,
    pub retained_stages: usize,
    pub fee_verified_at: Option<UnixNanos>,
    pub fee_changes: usize,
}

impl ExecutionConflictReview {
    fn verify_recheck_times(
        &self,
        observations: &[BrokerOrderObservation; 2],
    ) -> anyhow::Result<()> {
        let ExecutionConflictEvidence::PrivateState(state) = &self.contradiction else {
            anyhow::bail!("missing delayed private update");
        };
        let [first, second] = observations;
        anyhow::ensure!(
            first.observed_at > state.received_at.max(self.retained_observation.observed_at)
                && second.observed_at > first.observed_at,
            "cost verification needs two fresh broker observations"
        );
        Ok(())
    }
}

#[derive(Default)]
struct ContractHoldings {
    units: HashMap<InstrumentId, i64>,
    purchases: HashMap<InstrumentId, Vec<UUID4>>,
}

impl ContractHoldings {
    fn apply(
        &mut self,
        instrument: InstrumentId,
        id: UUID4,
        side: OrderSide,
        filled: i64,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(filled > 0, "expected positive contract execution");
        let prior = self.units.get(&instrument).copied().unwrap_or_default();
        let remaining = match side {
            OrderSide::Buy => prior.checked_add(filled),
            OrderSide::Sell => prior.checked_sub(filled),
        }
        .filter(|remaining| *remaining >= 0)
        .context("invalid settled contract holding")?;

        if remaining == 0 {
            self.units.remove(&instrument);
            self.purchases.remove(&instrument);
        } else {
            self.units.insert(instrument, remaining);
            if side == OrderSide::Buy {
                self.purchases.entry(instrument).or_default().push(id);
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Entry {
    // Rebuilt on replay. A netting position may pass through flat, so
    // neither side nor cumulative debit identifies submission order.
    sequence: usize,
    order: PreparedOrder,
    admission: Option<Box<DerivativeAdmission>>,
    latest: Option<BrokerOrderObservation>,
    // Rebuilt from the journal. Repeated polls must not move terminal
    // orders into a more recent reconciliation window.
    terminal_at: Option<UnixNanos>,
    // Keep the original working placement separate from a later cancellation posting.
    working_date: Option<UnixNanos>,
    cancellation_date: Option<UnixNanos>,
    ioc_total: Option<i128>,
    stages: HashMap<String, BrokerFillStage>,
    costs: Option<MatchedCosts>,
    settlement: Option<Box<SandboxSettlementEvidence>>,
    contract_execution: Option<Box<HistoricalSpotExecution>>,
}

impl Entry {
    fn is_cash_spot(&self) -> bool {
        match self.order.family() {
            Some(InstrumentFamily::Share | InstrumentFamily::Fund) => true,
            Some(InstrumentFamily::Bond) => self.order.production_bond_nominal().is_some(),
            Some(InstrumentFamily::Currency) => self.order.is_production_delivery(),
            _ => false,
        }
    }

    fn verify_ioc_payment(&self, total: Option<i128>, payment: i128) -> anyhow::Result<()> {
        if let Some(total) = total {
            let expected = match self.order.side() {
                OrderSide::Buy => total.checked_neg(),
                OrderSide::Sell => Some(total),
            };
            anyhow::ensure!(
                expected == Some(payment),
                "derivative IOC total disagrees with operation"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct PrivateOrderTrades {
    keys: Vec<(String, String)>,
    units: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RetainedTrade {
    venue_order_id: String,
    side: OrderSide,
    fact: PrivateTrade,
}

impl RetainedTrade {
    fn check_order(&self, uid: &str, order: &PreparedOrder) -> anyhow::Result<()> {
        anyhow::ensure!(
            uid == order.uid()
                && self.side == order.side()
                && crate::orders::broker_timestamp_since_intent(
                    self.fact.execution_at,
                    order.prepared_at()
                ),
            "retained private trade identity conflicts with order"
        );
        Ok(())
    }
}

// Operation timestamps may be truncated to milliseconds. Align only a
// comparison copy of the broker probe, never the evidence written to disk.
pub(crate) fn align_cancel_probe(
    probe: &mut BrokerOrderObservation,
    ledger: &BrokerOrderObservation,
) {
    let trades: HashMap<_, _> = ledger
        .stages
        .iter()
        .enumerate()
        .map(|(index, stage)| (stage.trade_id.as_str(), (index, stage.execution_at)))
        .collect();

    for stage in &mut probe.stages {
        if let Some(&(_, at)) = trades.get(stage.trade_id.as_str())
            && crate::orders::operation_trade_time_matches(at, stage.execution_at, true)
        {
            stage.execution_at = at;
        }
    }
    probe
        .stages
        .sort_by_key(|s| trades.get(s.trade_id.as_str()).map(|&(index, _)| index));
}

#[derive(Debug)]
struct CancelEntry {
    target: UUID4,
    // A dispatch probe constrains subsequent reconciliation. It cannot
    // publish a fill or release collateral without the operation ledger.
    progress: Option<Box<BrokerOrderObservation>>,
    at: UnixNanos,
    acknowledged_at: Option<UnixNanos>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FinancialSource {
    Private(UUID4, UUID4),
    // Pin REST-backed work to its acknowledged private order stream.
    Rest(UUID4),
}

impl FinancialSource {
    pub(crate) fn verify_membership(self, journal: &OrderJournal) -> anyhow::Result<()> {
        match self {
            Self::Private(positions, portfolio) => {
                journal.verify_financial_membership(positions, portfolio)
            }
            Self::Rest(_) => {
                journal.require_consistent_executions()?;
                anyhow::ensure!(
                    journal.rest_spot_baseline.is_some(),
                    "sandbox REST baseline missing"
                );
                Ok(())
            }
        }
    }

    // REST callers additionally reconcile consecutive fresh wallet and inventory reads
    pub(crate) fn verify_inventory(
        self,
        journal: &OrderJournal,
        rest: &crate::accounts::AccountObservation,
        recovery: bool,
    ) -> anyhow::Result<()> {
        match self {
            Self::Private(positions, portfolio) if recovery => {
                journal.verify_financial_recovery_inventory(positions, portfolio, rest)
            }
            Self::Private(positions, portfolio) => {
                journal.verify_financial_inventory(positions, portfolio, rest)
            }
            Self::Rest(_) => {
                anyhow::ensure!(
                    rest.account == journal.account(),
                    "financial REST scope mismatch"
                );
                self.verify_membership(journal)
            }
        }
    }
}

// A local receipt is not a broker intent. The command can reach the
// broker only through a matching subsequent Submit record.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueueReceipt {
    pub client: ClientId,
    pub trader: TraderId,
    pub strategy: StrategyId,
    pub instrument: InstrumentId,
    pub id: ClientOrderId,
    pub init: UUID4,
    command: UUID4,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<OrderInstruction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    direct: Option<DirectOrder>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trigger: Option<Box<DerivativeRelease>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    list: Option<OrderListId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lot_size: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    listing: Option<Box<AdmissionListing>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    option_multiplier: Option<rust_decimal::Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reduction: Option<Box<ContractReduction>>,
}

// A netting identifier can refer to a later position after a full close.
// Retain the ordered request IDs of the purchases that actually filled.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ContractReduction {
    purchases: Vec<UUID4>,
    ts_init: UnixNanos,
    ts_event: UnixNanos,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmissionListing {
    mapping: MarketMapping,
    details: ListingDetails,
    terms_id: String,
}

impl AdmissionListing {
    fn capture(item: &VerifiedInstrument) -> Self {
        Self {
            mapping: item.manifest.mapping.clone(),
            details: ListingDetails::capture(item),
            terms_id: item.terms_id.clone(),
        }
    }

    fn matches(&self, order: &PreparedOrder) -> bool {
        order.uid() == self.mapping.uid
            && order.terms_id() == self.terms_id
            && order.price_precision() == self.mapping.price_precision
            && order.size_precision() == self.mapping.size_precision
            && order
                .native_units(1)
                .is_ok_and(|units| units == i64::from(self.mapping.lot_size))
            && order.listing.as_deref() == Some(&self.details)
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectOrder {
    family: InstrumentFamily,
    instruction: OrderInstruction,
    side: OrderSide,
    quantity: Quantity,
    price: Option<Price>,
    position: Option<PositionId>,
    reduce_only: bool,
}

impl QueueReceipt {
    fn new(client: ClientId, cmd: &SubmitOrder) -> Self {
        Self {
            client,
            trader: cmd.trader_id,
            strategy: cmd.strategy_id,
            instrument: cmd.instrument_id,
            id: cmd.client_order_id,
            init: cmd.order_init.event_id,
            command: cmd.command_id,
            delivery: None,
            direct: None,
            trigger: None,
            list: cmd.order_init.order_list_id,
            lot_size: None,
            listing: None,
            option_multiplier: None,
            reduction: None,
        }
    }

    pub(crate) fn release_id(&self) -> Option<UUID4> {
        self.trigger
            .as_ref()
            .map(|trigger| trigger.release.event_id)
    }

    fn check_release(&self, trigger: &DerivativeRelease) -> anyhow::Result<()> {
        trigger.verify_route()?;
        let terms = self.direct.context("missing derivative release terms")?;
        let original = &trigger.original;
        let limit = &trigger.limit;
        let release = &trigger.release;
        anyhow::ensure!(
            matches!(
                terms.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            ) && self.list.is_none()
                && self.listing.is_some()
                && self.lot_size.is_none()
                && self.delivery.is_none()
                && self.init == limit.event_id
                && release.client_order_id == self.id
                && release.instrument_id == self.instrument
                && release.trader_id == self.trader
                && release.strategy_id == self.strategy
                && [original, limit].iter().all(|init| {
                    init.order_side == terms.side
                        && init.reduce_only == terms.reduce_only
                        && init.order_list_id.is_none()
                        && init.contingency_type.is_none()
                        && init.parent_order_id.is_none()
                        && init.linked_order_ids.as_ref().is_none_or(Vec::is_empty)
                        && init.exec_algorithm_id.is_none()
                        && !init.quote_quantity
                        && !init.post_only
                })
                && (limit.order_type, limit.time_in_force) == terms.instruction.native_type()
                && original.time_in_force == limit.time_in_force
                && limit.price == terms.price
                && limit.quantity == terms.quantity,
            "invalid derivative release receipt"
        );
        Ok(())
    }

    fn check_direct(&self) -> anyhow::Result<()> {
        let direct = self.direct.context("missing original order terms")?;
        anyhow::ensure!(
            self.delivery.is_none()
                && (!direct.reduce_only || direct.position.is_some())
                && direct.quantity.is_positive()
                && (direct.instruction == OrderInstruction::Market) == direct.price.is_none(),
            "invalid direct order receipt"
        );
        Ok(())
    }

    fn check_contract_receipt(&self) -> anyhow::Result<()> {
        self.check_direct()?;
        let direct = self.direct.context("missing contract receipt")?;
        anyhow::ensure!(
            self.list.is_none()
                && self.lot_size.is_none()
                && self.listing.is_some()
                && !self.strategy.is_external()
                && if let Some(origin) = &self.reduction {
                    direct.reduce_only
                        && direct.instruction == OrderInstruction::LimitIoc
                        && direct.side == OrderSide::Sell
                        && direct.position
                            == Some(nautilus_common::cache::netting_position_id(
                                self.instrument,
                                self.strategy,
                            ))
                        && !origin.purchases.is_empty()
                } else {
                    !direct.reduce_only
                        && direct.position.is_none()
                        && direct.side == OrderSide::Buy
                        && matches!(
                            direct.instruction,
                            OrderInstruction::LimitDay | OrderInstruction::LimitIoc
                        )
                }
                && match direct.family {
                    InstrumentFamily::Future => self.option_multiplier.is_none(),
                    InstrumentFamily::Option => self
                        .option_multiplier
                        .is_some_and(|size| size.is_sign_positive() && !size.is_zero()),
                    _ => false,
                },
            "invalid standalone contract receipt"
        );

        if let Some(trigger) = &self.trigger {
            use nautilus_model::enums::OrderType;
            anyhow::ensure!(
                self.reduction.is_some() == trigger.original.reduce_only
                    && trigger.limit.trigger_instrument_id == Some(self.instrument)
                    && matches!(
                        trigger.original.order_type,
                        OrderType::StopLimit
                            | OrderType::LimitIfTouched
                            | OrderType::TrailingStopLimit
                    ),
                "unsupported production contract trigger"
            );
        }
        Ok(())
    }

    fn check_queued_limit(&self, production: bool) -> anyhow::Result<()> {
        let terms = self.direct.context("missing queued limit terms")?;
        let lot = self.lot_size.context("missing queued lot size")?;
        let supported = match terms.family {
            InstrumentFamily::Future | InstrumentFamily::Option => {
                !production
                    && (terms.instruction == OrderInstruction::LimitIoc
                        || terms.instruction == OrderInstruction::LimitDay
                            && terms.side == OrderSide::Buy)
            }
            InstrumentFamily::Currency => {
                terms.instruction.is_immediate_limit()
                    || !production && terms.instruction == OrderInstruction::LimitDay
            }
            _ => false,
        };
        anyhow::ensure!(
            supported
                && self.delivery.is_none()
                && self.list.is_none()
                && match terms.position {
                    None => !terms.reduce_only,
                    Some(target) => {
                        !production
                            && matches!(
                                terms.family,
                                InstrumentFamily::Future | InstrumentFamily::Option
                            )
                            && !self.strategy.is_external()
                            && target
                                == nautilus_common::cache::netting_position_id(
                                    self.instrument,
                                    self.strategy,
                                )
                            && if terms.reduce_only {
                                terms.instruction == OrderInstruction::LimitIoc
                                    && (terms.family == InstrumentFamily::Future
                                        || terms.side == OrderSide::Sell)
                            } else {
                                terms.family == InstrumentFamily::Future
                                    || terms.side == OrderSide::Buy
                            }
                    }
                }
                && matches!(terms.side, OrderSide::Buy | OrderSide::Sell)
                && terms.price.is_some_and(
                    |price| price.is_positive() || terms.family == InstrumentFamily::Future
                )
                && lot > 0
                && terms.quantity.is_positive()
                && (terms.quantity.as_decimal() % rust_decimal::Decimal::from(lot)).is_zero(),
            "invalid queued limit terms"
        );
        Ok(())
    }

    fn instruction(&self) -> OrderInstruction {
        self.direct
            .map(|direct| direct.instruction)
            .or(self.delivery)
            .unwrap_or(OrderInstruction::LimitIoc)
    }

    pub(crate) fn verify_native(
        &self,
        cache: &Cache,
        client: ClientId,
        trader: TraderId,
        instruments: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<()> {
        let order = cache.try_order_owned(&self.id)?;
        let lifecycle = if let Some(trigger) = &self.trigger {
            let history = match (order.status(), order.events_ref()) {
                (OrderStatus::Released, events) => events,
                (OrderStatus::Denied, [events @ .., OrderEventAny::Denied(denial)])
                    if denial.causation_id == Some(trigger.release.event_id) =>
                {
                    events
                }
                _ => anyhow::bail!("unexpected derivative release outcome"),
            };
            matches!(history, [
                OrderEventAny::Initialized(original), ..,
                OrderEventAny::Initialized(limit), OrderEventAny::Released(release),
            ] if original == &trigger.original && limit == &trigger.limit && release == &trigger.release)
        } else {
            matches!(
                (order.status(), order.events_ref().len()),
                (OrderStatus::Initialized, 1) | (OrderStatus::Denied, 2)
            )
        };
        anyhow::ensure!(
            lifecycle
                && order.account_id().is_none()
                && order.venue_order_id().is_none()
                && order.filled_qty().is_zero(),
            "undispatched receipt conflicts with native order lifecycle"
        );

        if self.list.is_some() {
            crate::order_list::check_list_instruction(order.init_event())?;
        }
        anyhow::ensure!(
            self.client == client
                && self.trader == trader
                && cache.client_id(&self.id) == Some(&client)
                && order.init_id() == self.init
                && self.reduction.as_ref().is_none_or(|origin| {
                    let init = self
                        .trigger
                        .as_ref()
                        .map_or(order.init_event(), |trigger| &trigger.limit);
                    init.ts_init == origin.ts_init && init.ts_event == origin.ts_event
                })
                && order.order_list_id() == self.list
                && (self.lot_size.is_none() || !order.is_post_only() && !order.is_quote_quantity())
                && order.trader_id() == self.trader
                && order.strategy_id() == self.strategy
                && order.instrument_id() == self.instrument
                && (order.order_type(), order.time_in_force()) == self.instruction().native_type()
                && order.is_reduce_only() == self.direct.is_some_and(|direct| direct.reduce_only)
                && cache.position_id(&self.id).copied()
                    == self.direct.and_then(|direct| direct.position)
                && self
                    .direct
                    .is_none_or(|direct| order.order_side() == direct.side
                        && order.quantity() == direct.quantity
                        && order.price() == direct.price),
            "queued order differs from original native order"
        );

        if order.status() != OrderStatus::Denied {
            let item = instruments
                .iter()
                .find(|item| item.manifest.mapping.instrument == self.instrument)
                .context("queued order outside current inventory")?;
            let family = item.manifest.family;
            anyhow::ensure!(
                self.listing
                    .as_deref()
                    .is_none_or(|listing| *listing == AdmissionListing::capture(item)),
                "admitted listing changed before recovery"
            );
            anyhow::ensure!(
                self.option_multiplier.is_none_or(|size| {
                    family == InstrumentFamily::Option
                        && item.manifest.expected_underlying_units == Some(size)
                }) && self
                    .lot_size
                    .is_none_or(|lot| lot == item.manifest.mapping.lot_size),
                "queued lot size or option multiplier differs from current inventory"
            );
            anyhow::ensure!(
                if let Some(direct) = self.direct {
                    family == direct.family
                } else if self.delivery.is_some() {
                    family == InstrumentFamily::Currency
                } else {
                    matches!(family, InstrumentFamily::Future | InstrumentFamily::Option)
                },
                "queued order changed instrument family"
            );
        }
        Ok(())
    }

    fn verify_submission(&self, order: &PreparedOrder, production: bool) -> anyhow::Result<()> {
        let delivery = self.delivery.is_some()
            || self
                .direct
                .is_some_and(|direct| direct.family == InstrumentFamily::Currency);
        let event = if let Some(trigger) = &self.trigger {
            anyhow::ensure!(
                order.derivative_release.as_deref() == Some(trigger),
                "derivative release changed after admission"
            );
            order.release_submission()
        } else if let Some(list) = self.list {
            order
                .list_submission()
                .filter(|(id, _)| *id == list)
                .map(|(_, event)| event)
        } else {
            order.direct_submission()
        };
        anyhow::ensure!(
            order.request_id() == self.command
                && order.instrument() == self.instrument
                && order.is_production_delivery() == (production && delivery)
                && order.instruction() == self.instruction()
                && order.family().is_none_or(|family| {
                    self.direct.is_some()
                        || if delivery {
                            family == InstrumentFamily::Currency
                        } else {
                            matches!(family, InstrumentFamily::Future | InstrumentFamily::Option)
                        }
                })
                && event.is_some_and(|event| event.causation_id
                    == Some(self.release_id().unwrap_or(self.init))
                    && event.trader_id == self.trader
                    && event.strategy_id == self.strategy),
            "submission conflicts with queued order"
        );

        if let Some(direct) = self.direct {
            let reduction = if direct.reduce_only {
                Some((
                    self.strategy,
                    direct.position.context("missing reduction target")?,
                ))
            } else {
                None
            };
            anyhow::ensure!(
                order.side() == direct.side
                    && self
                        .listing
                        .as_deref()
                        .is_none_or(|listing| listing.matches(order)
                            && order.family() == Some(direct.family))
                    && order.family().is_none_or(|family| family == direct.family)
                    && self.lot_size.is_none_or(|lot| {
                        order.has_futures_tick() == (direct.family == InstrumentFamily::Future)
                            && order
                                .native_units(1)
                                .is_ok_and(|units| units == i64::from(lot))
                    })
                    && order.reduction == reduction
                    && order.native_price() == direct.price.map(|price| price.as_decimal())
                    && direct.quantity.as_decimal() == order.native_units(order.lots())?.into(),
                "submission changed admitted order terms"
            );
        }
        Ok(())
    }
}

// Keep the full admission until every member has an intent. After the
// first intent, the retained head also proves the undelivered suffix.
struct AdmittedList {
    head: InstrumentId,
    mixed: bool,
    ids: Vec<ClientOrderId>,
    dispatched: usize,
}

// The broker task can own the client across network awaits. Serialize only
// the append and fsync here, preserving one file lock and one size budget.
struct JournalWriter {
    file: File,
    production: bool,
    bytes: u64,
    poisoned: bool,
    queue_fenced: bool,
    lists: HashMap<OrderListId, AdmittedList>,
    queued: HashMap<ClientOrderId, QueueReceipt>,
    opening_requests: HashMap<String, VenueOrderId>,
    submitted: HashSet<ClientOrderId>,
    requests: HashSet<UUID4>,
    // Keep the original receipt for repeatable native denial after a second crash.
    interrupted: HashSet<UUID4>,
    recovering_contract: Option<UUID4>,
    queued_commands: HashSet<UUID4>,
    queued_inits: HashSet<UUID4>,
}

impl JournalWriter {
    fn check_opening_identity(&self, client: ClientOrderId, command: UUID4) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.opening_requests.contains_key(command.as_str())
                && !self
                    .opening_requests
                    .contains_key(opening_request_key(client.as_str()).as_ref()),
            "local order conflicts with opening request identity"
        );
        Ok(())
    }

    fn check_receipt(&self, row: &QueueReceipt) -> anyhow::Result<()> {
        if let Some(trigger) = &row.trigger {
            row.check_release(trigger)?;
            self.check_identity(row.id, row.command, trigger.original.event_id)?;
            self.check_identity(row.id, row.command, trigger.release.event_id)?;
        }
        let closing = self.production
            && row.direct.is_some_and(|terms| {
                terms.reduce_only
                    && matches!(
                        terms.family,
                        InstrumentFamily::Future | InstrumentFamily::Option
                    )
            });
        anyhow::ensure!(
            closing == row.reduction.is_some(),
            "contract reduction evidence differs from receipt"
        );
        anyhow::ensure!(
            !self.production
                || self.queued.values().all(|other| {
                    (other.reduction.is_none() && other.trigger.is_none())
                        || self.interrupted.contains(&other.command)
                }),
            "outstanding contract reduction or trigger requires reconciliation"
        );

        if let Some(listing) = &row.listing {
            listing.mapping.validate()?;
            listing.details.validate()?;
            anyhow::ensure!(
                row.direct.is_some()
                    && row.instrument == listing.mapping.instrument
                    && !listing.terms_id.is_empty()
                    && row
                        .lot_size
                        .is_none_or(|lot| lot == listing.mapping.lot_size),
                "invalid admission listing"
            );
        }
        self.check_identity(row.id, row.command, row.init)
    }

    fn check_identity(&self, id: ClientOrderId, command: UUID4, init: UUID4) -> anyhow::Result<()> {
        self.check_opening_identity(id, command)?;
        anyhow::ensure!(
            !self.queue_fenced,
            "execution conflict requires reconciliation"
        );
        anyhow::ensure!(
            !self.submitted.contains(&id)
                && !self.queued.contains_key(&id)
                && command != init
                && !self.requests.contains(&command)
                && !self.queued_commands.contains(&command)
                && !self.queued_inits.contains(&init),
            "duplicate queued order identity"
        );
        Ok(())
    }

    fn check_list(&self, command: UUID4, members: &[QueueReceipt]) -> anyhow::Result<()> {
        let first = members.first().context("empty list admission")?;
        let list = first.list.context("missing admitted list identity")?;
        let terms = first.direct.context("missing admitted list terms")?;
        self.check_unreserved(command)?;
        anyhow::ensure!(
            !self.lists.contains_key(&list) && !self.requests.contains(&command),
            "duplicate list admission"
        );
        let mixed = members.iter().any(|row| row.instrument != first.instrument);
        let mut instruments = HashSet::new();
        let mut uids = HashSet::new();
        let mut positions = HashSet::new();
        let mut ids = HashSet::new();
        let mut events = HashSet::from([command]);

        for row in members {
            self.check_receipt(row)?;
            let direct = row.direct.context("missing list member terms")?;
            if mixed {
                let listing = row.listing.as_ref().context("missing mixed listing")?;
                anyhow::ensure!(
                    matches!(
                        direct.family,
                        InstrumentFamily::Share | InstrumentFamily::Fund
                    ) && row.instrument.venue == first.instrument.venue
                        && instruments.insert(row.instrument)
                        && uids.insert(&listing.mapping.uid)
                        && positions.insert(listing.details.position_uid()),
                    "invalid mixed equity list"
                );
            } else {
                anyhow::ensure!(
                    row.listing == first.listing
                        && direct.family == terms.family
                        && direct.side == terms.side,
                    "inconsistent admitted list member"
                );
            }
            anyhow::ensure!(
                row.list == Some(list)
                    && row.client == first.client
                    && row.trader == first.trader
                    && row.strategy == first.strategy
                    && row.delivery.is_none()
                    && row.lot_size.is_none()
                    && direct.instruction == OrderInstruction::LimitDay
                    && direct.position.is_none()
                    && !direct.reduce_only
                    && direct.quantity.is_positive()
                    && direct.price.is_some()
                    && ids.insert(row.id)
                    && events.insert(row.init)
                    && events.insert(row.command),
                "inconsistent admitted list member"
            );
        }
        Ok(())
    }

    fn check(&self, record: &Record) -> anyhow::Result<()> {
        match record {
            Record::RestSpotBaseline(history) if !self.queued.is_empty() => {
                // A worker can record a local receipt before the first account cut.
                let opening: HashSet<_> = history
                    .orders
                    .values()
                    .map(|order| opening_request_key(&order.request_id))
                    .collect();
                anyhow::ensure!(
                    self.queued
                        .keys()
                        .all(|id| !opening.contains(opening_request_key(id.as_str()).as_ref()))
                        && self
                            .queued_commands
                            .iter()
                            .all(|id| !opening.contains(id.as_str())),
                    "opening request conflicts with queued order"
                );
            }
            Record::ListAdmission { command, members } => self.check_list(*command, members)?,
            Record::QueuedLimit(row) => {
                row.check_queued_limit(self.production)?;
                self.check_receipt(row)?;
            }
            Record::QueuedIoc(row) | Record::QueuedDelivery(row) | Record::DirectAdmission(row) => {
                anyhow::ensure!(
                    row.list.is_none() && row.lot_size.is_none(),
                    "unexpected standalone receipt metadata"
                );

                anyhow::ensure!(
                    row.trigger.is_none() || matches!(record, Record::DirectAdmission(_)),
                    "unexpected derivative release receipt"
                );

                if row.reduction.is_some() || self.production && row.trigger.is_some() {
                    anyhow::ensure!(
                        matches!(record, Record::DirectAdmission(_))
                            && self.queued.len() == self.interrupted.len()
                            && self.recovering_contract.is_none(),
                        "invalid or overlapping production contract receipt"
                    );
                    row.check_contract_receipt()?;
                }
                self.check_receipt(row)?;
            }
            Record::InterruptedContract { id, command, init } => {
                let row = self
                    .queued
                    .get(id)
                    .context("missing interrupted contract receipt")?;
                row.check_contract_receipt()?;
                anyhow::ensure!(
                    self.production
                        && row.command == *command
                        && row.init == *init
                        && self.queued.len() == self.interrupted.len() + 1
                        && !self.interrupted.contains(command),
                    "conflicting interrupted contract identity"
                );
            }
            Record::Submit(order)
            | Record::DerivativeSubmit { order, .. }
            | Record::ProductionPeerSubmit(order) => {
                self.check_opening_identity(order.client_order_id(), order.request_id())?;
                anyhow::ensure!(
                    !self.interrupted.contains(&order.request_id())
                        && self.recovering_contract != Some(order.request_id()),
                    "interrupted contract cannot be dispatched"
                );

                for (id, _, command) in &order.list_tail {
                    self.check_opening_identity(*id, *command)?;
                }

                if self.production
                    && let Record::DerivativeSubmit { .. } = record
                {
                    let row = self
                        .queued
                        .get(&order.client_order_id())
                        .context("missing production derivative receipt")?;
                    anyhow::ensure!(
                        self.queued.len() == self.interrupted.len() + 1
                            && row.listing.is_some()
                            && row.list.is_none()
                            && if order.reduction.is_some() {
                                row.reduction.is_some()
                            } else {
                                row.reduction.is_none()
                                    && row.direct.is_some_and(|terms| {
                                        !terms.reduce_only && terms.position.is_none()
                                    })
                            },
                        "production derivative requires one standalone receipt"
                    );
                }

                if let Some(row) = self.queued.get(&order.client_order_id()) {
                    row.verify_submission(order, self.production)?;
                    if let Some(list) = row.list {
                        let group = self.lists.get(&list).context("missing list admission")?;
                        anyhow::ensure!(
                            group.ids.get(group.dispatched) == Some(&row.id),
                            "out-of-order list dispatch"
                        );

                        if group.dispatched == 0 {
                            anyhow::ensure!(
                                group.ids.len() == order.list_tail.len() + 1
                                    && group.ids.iter().skip(1).zip(&order.list_tail).all(
                                        |(id, retained)| {
                                            self.queued.get(id).is_some_and(|member| {
                                                *retained
                                                    == (member.id, member.init, member.command)
                                            })
                                        }
                                    ),
                                "list submission differs from admitted tail"
                            );
                        } else {
                            anyhow::ensure!(
                                order.list_tail.is_empty(),
                                "unexpected nested list tail"
                            );
                        }
                    }
                } else {
                    anyhow::ensure!(
                        order
                            .list_submission()
                            .is_none_or(|(id, _)| !self.lists.contains_key(&id)),
                        "order outside admitted list"
                    );
                    self.check_unreserved(order.request_id())?;
                }
            }
            Record::Cancel { request_id, .. } => self.check_unreserved(*request_id)?,
            Record::Replace { order, .. }
            | Record::DerivativeReplace { order, .. }
            | Record::ReduceCashListMember { order, .. }
            | Record::ReduceBracketEntry { order, .. }
            | Record::ReduceClassListMember { order, .. }
            | Record::ReplaceWithPartialPeers { order, .. } => {
                self.check_unreserved(order.request_id())?;
            }
            _ => {}
        }
        Ok(())
    }

    fn check_unreserved(&self, id: UUID4) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.queued_commands.contains(&id) && !self.opening_requests.contains_key(id.as_str()),
            "command reserved by queued or opening order"
        );
        Ok(())
    }

    fn track_receipt(&mut self, row: &QueueReceipt) {
        self.queued.insert(row.id, row.clone());
        self.queued_commands.insert(row.command);
        self.queued_inits.insert(row.init);
        if let Some(trigger) = &row.trigger {
            self.queued_inits.insert(trigger.original.event_id);
            self.queued_inits.insert(trigger.release.event_id);
        }
    }

    fn track(&mut self, record: &Record) {
        match record {
            Record::RestSpotBaseline(history) => {
                self.opening_requests = history
                    .orders
                    .values()
                    .map(|order| {
                        (
                            opening_request_key(&order.request_id).into_owned(),
                            order.venue_order_id,
                        )
                    })
                    .collect();
            }
            Record::ExecutionConflict(_) => self.queue_fenced = true,
            Record::QueuedLimit(row)
            | Record::QueuedIoc(row)
            | Record::QueuedDelivery(row)
            | Record::DirectAdmission(row) => {
                self.track_receipt(row);
            }
            Record::ListAdmission { command, members } => {
                self.queued_commands.insert(*command);
                let list = members[0].list.expect("validated list admission");
                self.lists.insert(
                    list,
                    AdmittedList {
                        head: members[0].instrument,
                        mixed: members
                            .iter()
                            .any(|row| row.instrument != members[0].instrument),
                        ids: members.iter().map(|row| row.id).collect(),
                        dispatched: 0,
                    },
                );

                for member in members {
                    self.track_receipt(member);
                }
            }
            Record::InterruptedContract { command, .. } => {
                self.interrupted.insert(*command);
                self.recovering_contract = None;
            }
            Record::Submit(order)
            | Record::DerivativeSubmit { order, .. }
            | Record::ProductionPeerSubmit(order) => {
                if let Some(list) = self
                    .queued
                    .remove(&order.client_order_id())
                    .and_then(|row| row.list)
                {
                    let group = self.lists.get_mut(&list).expect("validated list dispatch");
                    group.dispatched += 1;
                }
                self.submitted.insert(order.client_order_id());
                self.requests.insert(order.request_id());
            }
            Record::Cancel { request_id, .. } => {
                self.requests.insert(*request_id);
            }
            Record::Replace { order, .. }
            | Record::DerivativeReplace { order, .. }
            | Record::ReduceCashListMember { order, .. }
            | Record::ReduceBracketEntry { order, .. }
            | Record::ReduceClassListMember { order, .. }
            | Record::ReplaceWithPartialPeers { order, .. } => {
                self.requests.insert(order.request_id());
            }
            _ => {}
        }
    }

    fn append(&mut self, record: &Record) -> anyhow::Result<u64> {
        anyhow::ensure!(!self.poisoned, "journal requires manual recovery");
        self.check(record)?;
        let mut bytes = serde_json::to_vec(record)?;
        anyhow::ensure!(
            bytes.len() <= MAX_LINE,
            "journal record exceeds size budget"
        );
        bytes.push(b'\n');
        let next = self
            .bytes
            .checked_add(u64::try_from(bytes.len())?)
            .context("journal size overflow")?;
        anyhow::ensure!(next <= MAX_BYTES, "journal storage budget exhausted");

        if let Err(e) = self
            .file
            .write_all(&bytes)
            .and_then(|()| self.file.sync_all())
        {
            self.poisoned = true;
            return Err(e).context("journal durability failure; no further RPC admission");
        }
        self.bytes = next;
        self.track(record);
        Ok(next)
    }
}

// A lifecycle read can hold the broker owner across several network
// requests. Admission needs only the shared, fenced journal writer.
// The worker still acquires the owner and reconciles before dispatch.
#[derive(Debug)]
pub(crate) struct AdmissionWriter(Weak<Mutex<JournalWriter>>);

impl AdmissionWriter {
    fn append(&self, record: &Record) -> anyhow::Result<()> {
        let writer = self.0.upgrade().context("order journal closed")?;
        writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?
            .append(record)?;
        Ok(())
    }

    // The full independent list must be durable before its worker starts.
    pub(crate) fn retain_list_admission(
        &self,
        cache: &Cache,
        client: ClientId,
        commands: &[SubmitOrder],
        item: &VerifiedInstrument,
    ) -> anyhow::Result<()> {
        self.retain_list_with_inventory(cache, client, commands, std::slice::from_ref(item))
    }

    fn retain_list_with_inventory(
        &self,
        cache: &Cache,
        client: ClientId,
        commands: &[SubmitOrder],
        items: &[VerifiedInstrument],
    ) -> anyhow::Result<()> {
        let command = commands
            .first()
            .and_then(|cmd| cmd.causation_id)
            .context("missing parent list command")?;
        let list = commands
            .first()
            .and_then(|cmd| cmd.order_init.order_list_id)
            .context("missing list identity")?;
        let stored = cache.try_order_list(&list)?;
        anyhow::ensure!(
            stored.instrument_id == commands[0].instrument_id
                && stored
                    .client_order_ids
                    .iter()
                    .copied()
                    .eq(commands.iter().map(|cmd| cmd.client_order_id)),
            "admission differs from cached list"
        );
        let mut members = Vec::with_capacity(commands.len());

        for cmd in commands {
            anyhow::ensure!(
                cmd.causation_id == Some(command),
                "mixed list command identities"
            );
            crate::order_list::check_leg(cache, client, cmd)?;
            let item = items
                .iter()
                .find(|item| item.manifest.mapping.instrument == cmd.instrument_id)
                .context("list member outside verified inventory")?;
            let mut receipt = QueueReceipt::new(client, cmd);
            receipt.listing = Some(Box::new(AdmissionListing::capture(item)));
            receipt.direct = Some(DirectOrder {
                family: item.manifest.family,
                instruction: OrderInstruction::LimitDay,
                side: cmd.order_init.order_side,
                quantity: cmd.order_init.quantity,
                price: cmd.order_init.price,
                position: None,
                reduce_only: false,
            });
            members.push(receipt);
        }
        let record = Record::ListAdmission { command, members };
        self.append(&record)?;
        Ok(())
    }

    pub(crate) fn retain_admission(
        &self,
        cache: &Cache,
        client: ClientId,
        cmd: &SubmitOrder,
        item: &VerifiedInstrument,
    ) -> anyhow::Result<()> {
        let receipt = Self::direct_receipt(cache, client, cmd, item)?;
        self.append(&Record::DirectAdmission(receipt))
    }

    pub(crate) fn retain_release(
        &self,
        cache: &Cache,
        client: ClientId,
        cmd: &SubmitOrder,
        item: &VerifiedInstrument,
    ) -> anyhow::Result<()> {
        let receipt = Self::release_receipt(cache, client, cmd, item)?;
        self.append(&Record::DirectAdmission(receipt))
    }

    fn release_receipt(
        cache: &Cache,
        client: ClientId,
        cmd: &SubmitOrder,
        item: &VerifiedInstrument,
    ) -> anyhow::Result<QueueReceipt> {
        let order = cache.try_order_owned(&cmd.client_order_id)?;
        crate::orders::validate_local_release(cmd, &order)?;
        anyhow::ensure!(
            cache.client_id(&cmd.client_order_id) == Some(&client)
                && cmd.client_id.is_none_or(|id| id == client)
                && cache.position_id(&cmd.client_order_id).copied() == cmd.position_id
                && order.account_id().is_none(),
            "derivative release route changed"
        );
        let mut receipt = Self::order_receipt(cache, client, cmd, item, &order)?;
        receipt.trigger = Some(DerivativeRelease::capture(&order)?);
        Ok(receipt)
    }

    fn direct_receipt(
        cache: &Cache,
        client: ClientId,
        cmd: &SubmitOrder,
        item: &VerifiedInstrument,
    ) -> anyhow::Result<QueueReceipt> {
        let receipt = QueueReceipt::new(client, cmd);
        let order = cache.try_order_owned(&receipt.id)?;
        anyhow::ensure!(
            order.status() == OrderStatus::Initialized
                && order.init_id() == receipt.init
                && order.exec_algorithm_id().is_none()
                && order.order_list_id().is_none()
                && cache.client_id(&receipt.id) == Some(&client),
            "expected original standalone order"
        );

        Self::order_receipt(cache, client, cmd, item, &order)
    }

    fn order_receipt(
        cache: &Cache,
        client: ClientId,
        cmd: &SubmitOrder,
        item: &VerifiedInstrument,
        order: &OrderAny,
    ) -> anyhow::Result<QueueReceipt> {
        let mut receipt = QueueReceipt::new(client, cmd);
        if item.manifest.family == InstrumentFamily::Option {
            receipt.option_multiplier = item.manifest.expected_underlying_units;
        }
        receipt.listing = Some(Box::new(AdmissionListing::capture(item)));
        receipt.direct = Some(DirectOrder {
            family: item.manifest.family,
            instruction: OrderInstruction::from_native(order.order_type(), order.time_in_force())?,
            side: order.order_side(),
            quantity: order.quantity(),
            price: order.price(),
            position: cache.position_id(&receipt.id).copied(),
            reduce_only: order.is_reduce_only(),
        });
        receipt.check_direct()?;
        Ok(receipt)
    }
}

#[derive(Debug)]
pub(crate) struct QueueWriter {
    writer: Weak<Mutex<JournalWriter>>,
    kind: QueueKind,
    listings: HashMap<InstrumentId, (InstrumentFamily, AdmissionListing)>,
}

#[derive(Debug)]
pub(crate) enum QueueKind {
    DerivativeIoc,
    DerivativeDay,
    DerivativeDayAndIoc,
    SandboxDelivery,
    ProductionDelivery(crate::execution_client::DeliveryPolicy),
}

impl QueueWriter {
    pub(crate) fn retain(&self, client: ClientId, cmd: &SubmitOrder) -> anyhow::Result<()> {
        let instruction =
            OrderInstruction::from_native(cmd.order_init.order_type, cmd.order_init.time_in_force)?;
        let &(family, ref listing) = self
            .listings
            .get(&cmd.instrument_id)
            .context("order outside queue inventory")?;
        let init = &cmd.order_init;
        anyhow::ensure!(
            cmd.client_id.is_none_or(|id| id == client)
                && cmd.client_order_id == init.client_order_id
                && cmd.instrument_id == init.instrument_id
                && cmd.strategy_id == init.strategy_id
                && cmd.trader_id == init.trader_id
                && !init.post_only
                && !init.quote_quantity,
            "queued command differs from native initialization"
        );
        let permitted = match self.kind {
            QueueKind::DerivativeIoc
            | QueueKind::DerivativeDay
            | QueueKind::DerivativeDayAndIoc => {
                matches!(family, InstrumentFamily::Future | InstrumentFamily::Option)
                    && match instruction {
                        OrderInstruction::LimitIoc => {
                            !matches!(self.kind, QueueKind::DerivativeDay)
                        }
                        OrderInstruction::LimitDay => {
                            !matches!(self.kind, QueueKind::DerivativeIoc)
                                && init.order_side == OrderSide::Buy
                        }
                        _ => false,
                    }
            }
            QueueKind::SandboxDelivery => family == InstrumentFamily::Currency,
            QueueKind::ProductionDelivery(policy) => {
                family == InstrumentFamily::Currency && policy.permits(instruction)
            }
        };
        anyhow::ensure!(permitted, "order outside queue policy");
        let mut receipt = QueueReceipt::new(client, cmd);
        receipt.lot_size = Some(listing.mapping.lot_size);
        receipt.listing = Some(Box::new(listing.clone()));
        receipt.direct = Some(DirectOrder {
            family,
            instruction,
            side: init.order_side,
            quantity: init.quantity,
            price: init.price,
            position: cmd.position_id,
            reduce_only: init.reduce_only,
        });
        let record = Record::QueuedLimit(receipt);
        let writer = self.writer.upgrade().context("order journal closed")?;
        writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?
            .append(&record)?;
        Ok(())
    }
}

/// Native path that produced the initial broker request.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SubmissionSource {
    /// The journal has no native submission event for this order.
    Unknown,
    Direct,
    OrderEmulator,
    OrderList,
    BracketEntry,
}

/// One original submission and its current journal routing. A retained
/// event can precede both publication to the engine and the broker RPC.
#[derive(Clone, Debug)]
pub struct OrderSubmission {
    pub client_order_id: ClientOrderId,
    pub instrument_id: InstrumentId,
    pub initial_request_id: UUID4,
    /// Last confirmed revision, or the initial request before any confirmed change.
    pub request_id: UUID4,
    /// A prepared replacement whose broker outcome is still unknown.
    pub pending_replacement_id: Option<UUID4>,
    pub source: SubmissionSource,
    pub order_list_id: Option<OrderListId>,
    pub submitted: Option<OrderSubmitted>,
}

impl OrderSubmission {
    /// The original `OrderReleased` event ID only for a local emulator release.
    #[must_use]
    pub fn release_id(&self) -> Option<UUID4> {
        if self.source == SubmissionSource::OrderEmulator {
            self.submitted?.causation_id
        } else {
            None
        }
    }
}

/// Durable intents for one explicit broker scope, locked for the owner's lifetime.
/// The file must reside in an existing, trusted, private local directory.
pub struct OrderJournal {
    local_contracts: LocalContracts,
    writer: Arc<Mutex<JournalWriter>>,
    account: String,
    production_instrument: Option<InstrumentId>,
    production_scope: HashSet<InstrumentId>,
    order_progress: u64,
    poisoned: bool,
    execution_conflict: Option<ExecutionConflictEvidence>,
    verified_fee_correction: Option<crate::corrections::FeeCorrectionEvidence>,
    opening_observed_at: Option<UnixNanos>,
    rest_spot_baseline: Option<Box<crate::history_recovery::ReconciledSpotHistory>>,
    retained_coupons: Option<(UnixNanos, Vec<BondCouponPosting>)>,
    retained_dividends: Vec<DividendPosting>,
    retained_transfers: Option<Vec<CashTransferPosting>>,
    // Rebuilt from the opening, order observations and Operations on replay.
    // Order aliases alone do not prevent a trade appearing on two orders.
    trade_venues: HashMap<InstrumentId, HashMap<String, String>>,
    instruments_by_uid: HashMap<String, InstrumentId>,
    settlement_operations: HashSet<String>,
    entries: HashMap<UUID4, Entry>,
    clients: HashMap<ClientOrderId, UUID4>,
    replacements: HashMap<UUID4, UUID4>,
    unconfirmed_replacement: Option<UUID4>,
    abandoned_replacements: HashSet<UUID4>,
    opening_venues: HashMap<String, InstrumentId>,
    aliases: HashMap<String, UUID4>,
    cancellations: HashMap<UUID4, CancelEntry>,
    cancelled_targets: HashMap<UUID4, UUID4>,
    private_sessions: HashMap<UUID4, (String, u64, UnixNanos)>,
    private_trades: HashMap<(String, String), RetainedTrade>,
    private_order_trades: HashMap<String, PrivateOrderTrades>,
    private_states: HashMap<String, PrivateOrderState>,
    private_request_aliases: HashMap<String, String>,
    financial_latest: HashMap<UUID4, FinancialObservation>,
    financial_initial: HashSet<UUID4>,
    financial_inventory: HashMap<UUID4, crate::financial_inventory::PositionInventory>,
}

// The lifecycle timer and execution client outlive individual broker calls.
// Share only durable contract routing, without retaining the file or taking
// the async broker lock during an execution engine capability check.
#[derive(Clone, Debug, Default)]
pub(crate) struct LocalContracts(Arc<RwLock<HashMap<InstrumentId, bool>>>);

impl LocalContracts {
    fn record(&self, order: &PreparedOrder) {
        let day = order.instruction() == crate::orders::OrderInstruction::LimitDay;
        let mut contracts = self.0.write().expect("contract routing lock poisoned");
        *contracts.entry(order.instrument()).or_default() |= day;
    }

    pub(crate) fn active(&self) -> bool {
        self.0
            .read()
            .map_or(true, |contracts| !contracts.is_empty())
    }

    pub(crate) fn has_day(&self, instrument: InstrumentId) -> bool {
        self.0
            .read()
            .is_ok_and(|contracts| contracts.get(&instrument) == Some(&true))
    }
}

impl Debug for OrderJournal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(OrderJournal))
            .field("intents", &self.entries.len())
            .field("poisoned", &self.poisoned)
            .field("execution_conflict", &self.execution_conflict.is_some())
            .finish_non_exhaustive()
    }
}

fn open_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
}

#[derive(Clone, Copy)]
enum FactScope<'a> {
    Final,
    Verified(&'a [VerifiedInstrument], bool, Option<&'a TermsBook>),
    Local(&'a TBankInstrumentUniverse),
}

impl OrderJournal {
    fn empty(file: File, account: &str, production_instrument: Option<InstrumentId>) -> Self {
        Self {
            local_contracts: LocalContracts::default(),
            writer: Arc::new(Mutex::new(JournalWriter {
                file,
                production: production_instrument.is_some(),
                bytes: 0,
                poisoned: false,
                queue_fenced: false,
                lists: HashMap::new(),
                queued: HashMap::new(),
                opening_requests: HashMap::new(),
                submitted: HashSet::new(),
                requests: HashSet::new(),
                interrupted: HashSet::new(),
                recovering_contract: None,
                queued_commands: HashSet::new(),
                queued_inits: HashSet::new(),
            })),
            account: account.to_owned(),
            production_instrument,
            production_scope: production_instrument.into_iter().collect(),
            order_progress: 0,
            poisoned: false,
            execution_conflict: None,
            verified_fee_correction: None,
            opening_observed_at: None,
            rest_spot_baseline: None,
            retained_coupons: None,
            retained_dividends: Vec::new(),
            retained_transfers: None,
            trade_venues: HashMap::new(),
            instruments_by_uid: HashMap::new(),
            settlement_operations: HashSet::new(),
            entries: HashMap::new(),
            clients: HashMap::new(),
            replacements: HashMap::new(),
            unconfirmed_replacement: None,
            abandoned_replacements: HashSet::new(),
            opening_venues: HashMap::new(),
            aliases: HashMap::new(),
            cancellations: HashMap::new(),
            cancelled_targets: HashMap::new(),
            private_sessions: HashMap::new(),
            private_trades: HashMap::new(),
            private_order_trades: HashMap::new(),
            private_states: HashMap::new(),
            private_request_aliases: HashMap::new(),
            financial_latest: HashMap::new(),
            financial_initial: HashSet::new(),
            financial_inventory: HashMap::new(),
        }
    }

    /// Create a new sandbox journal; never truncate or replace an existing one.
    ///
    /// # Errors
    /// Returns an error if it encounters an existing file, lock conflict or durability failure.
    pub fn create(path: &Path, account: &str) -> anyhow::Result<Self> {
        Self::create_scoped(path, account, None)
    }

    pub(crate) fn create_scoped(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
    ) -> anyhow::Result<Self> {
        segment(account)?;
        let file = open_options().create_new(true).open(path)?;
        file.try_lock().context("journal already owned")?;
        let journal = Self::empty(file, account, production_instrument);
        journal.append(&Record::Header {
            version: VERSION,
            environment: Self::scope(production_instrument),
            account: account.into(),
        })?;
        #[cfg(unix)]
        {
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            File::open(parent)?
                .sync_all()
                .context("journal directory durability failure")?;
        }
        Ok(journal)
    }

    /// Replay an existing journal, checking all identities before enabling access.
    ///
    /// # Errors
    /// Returns an error if it encounters malformed/truncated records, incorrect scope,
    /// conflicting history or lock conflicts.
    pub fn reopen(path: &Path, account: &str) -> anyhow::Result<Self> {
        Self::reopen_scoped(path, account, None)
    }

    pub(crate) fn reopen_scoped(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
    ) -> anyhow::Result<Self> {
        Self::load_scoped(path, account, production_instrument, &open_options())
    }

    // Offline queries use exactly the writer's validation and lock, but
    // require only read access and never create or append to the file.
    pub(crate) fn read_scoped(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
    ) -> anyhow::Result<Self> {
        Self::load_scoped(
            path,
            account,
            production_instrument,
            OpenOptions::new().read(true),
        )
    }

    fn load_scoped(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
        options: &OpenOptions,
    ) -> anyhow::Result<Self> {
        segment(account)?;
        let file = options.open(path)?;
        file.try_lock().context("journal already owned")?;
        let size = file.metadata()?.len();
        anyhow::ensure!(size > 0 && size <= MAX_BYTES, "invalid journal size");
        let reader = BufReader::new(file.try_clone()?);
        let mut journal = Self::empty(file, account, production_instrument);
        let scope = Self::scope(production_instrument);
        let mut first = true;
        let mut total = 0_u64;

        for line in reader.split(b'\n') {
            let line = line?;
            anyhow::ensure!(
                !line.is_empty() && line.len() <= MAX_LINE,
                "invalid journal line"
            );
            total = total
                .checked_add(u64::try_from(line.len())? + 1)
                .context("journal length overflow")?;
            anyhow::ensure!(total <= size, "truncated journal tail");
            let record: Record = serde_json::from_slice(&line)?;
            // Reject changed encodings and unknown/duplicate fields instead of accepting
            // a different input representation during recovery.
            anyhow::ensure!(
                serde_json::to_vec(&record)? == line,
                "noncanonical journal record"
            );

            if first {
                anyhow::ensure!(
                    matches!(&record, Record::Header { version, environment, account: a }
                    if *version == VERSION && environment == &scope && a == account),
                    "journal scope/version mismatch"
                );
                first = false;
            } else {
                journal.validate(&record)?;
                {
                    let mut writer = journal
                        .writer
                        .lock()
                        .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
                    writer.check(&record)?;
                    writer.track(&record);
                }
                journal.install(record);
            }
        }
        anyhow::ensure!(!first && total == size, "incomplete journal");
        journal
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?
            .bytes = size;
        Ok(journal)
    }

    fn scope(production_instrument: Option<InstrumentId>) -> String {
        production_instrument.map_or_else(
            || "sandbox".into(),
            |instrument| format!("production:{instrument}"),
        )
    }

    pub(crate) const fn production_instrument(&self) -> Option<InstrumentId> {
        self.production_instrument
    }

    pub(crate) const fn production_scope(&self) -> &HashSet<InstrumentId> {
        &self.production_scope
    }

    pub(crate) fn extend_production_scope(
        &mut self,
        configured: &HashSet<InstrumentId>,
    ) -> anyhow::Result<()> {
        let mut instruments: Vec<_> = configured
            .difference(&self.production_scope)
            .copied()
            .collect();

        if instruments.is_empty() {
            return Ok(());
        }
        instruments.sort_unstable();
        self.commit(Record::ExtendProductionScope { instruments })
    }

    #[must_use]
    pub fn account(&self) -> &str {
        &self.account
    }

    pub(crate) fn rest_spot_baseline(
        &self,
    ) -> Option<&crate::history_recovery::ReconciledSpotHistory> {
        self.rest_spot_baseline.as_deref()
    }

    // Early production journals retained the opening balance and trades but
    // no posting identities. Never replace a subsequently confirmed income cut.
    pub(crate) fn legacy_spot_opening(&self) -> Option<&ReconciledSpotHistory> {
        let baseline = self.rest_spot_baseline()?;
        (self.production_instrument.is_some()
            && self.retained_coupons.is_none()
            && baseline.income().len() == 0
            && baseline.contract_postings.is_none()
            && !baseline.executions.is_empty()
            && baseline.executions.iter().all(|row| row.opening.is_none()))
        .then_some(baseline)
    }

    // External reports use the broker request as ClientOrderId. A new external
    // order must not acquire the identity of a retained strategy order, even
    // when the broker omits terms and only the fill report would be returned.
    pub(crate) fn verify_external_clients(
        &self,
        history: &ReconciledSpotHistory,
    ) -> anyhow::Result<()> {
        self.verify_external_requests(
            history
                .orders
                .values()
                .map(|order| (order.venue_order_id, order.request_id.as_str())),
        )
    }

    // Validate the completed observation under one lock, never across broker reads.
    pub(crate) fn verify_external_requests<'a>(
        &self,
        requests: impl IntoIterator<Item = (VenueOrderId, &'a str)>,
    ) -> anyhow::Result<()> {
        let writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        anyhow::ensure!(!writer.poisoned, "journal requires manual recovery");
        let clients: HashSet<_> = self
            .clients
            .keys()
            .chain(writer.queued.keys())
            .map(|id| opening_request_key(id.as_str()))
            .collect();
        let mut observed = HashSet::new();

        for (venue, request) in requests {
            let key = opening_request_key(request);
            anyhow::ensure!(
                writer
                    .opening_requests
                    .get(key.as_ref())
                    .is_none_or(|owner| *owner == venue),
                "historical request belongs to another exchange order"
            );

            if self.request_for_venue(venue.as_str()).is_none() {
                anyhow::ensure!(
                    !clients.contains(key.as_ref()),
                    "external request conflicts with retained client order ID"
                );

                if let Ok(command) = request.parse::<UUID4>() {
                    anyhow::ensure!(
                        !writer.requests.contains(&command)
                            && !writer.queued_commands.contains(&command),
                        "external request conflicts with retained command"
                    );
                }
            }
            anyhow::ensure!(observed.insert(key), "duplicate observed request identity");
        }
        Ok(())
    }

    pub(crate) fn preserve_opening_time(&self, facts: &mut [ExecutionFillFact]) {
        if let Some(at) = self.opening_observed_at {
            for fact in facts {
                fact.ts_init = at;
            }
        }
    }

    fn confirmed_income(&self) -> Option<IncomeCut<'_>> {
        let baseline = self.rest_spot_baseline.as_ref()?;
        Some(match &self.retained_coupons {
            Some((at, coupons)) => IncomeCut {
                at: *at,
                coupons,
                dividends: &self.retained_dividends,
                transfers: self.retained_transfers.as_deref(),
            },
            None => baseline.income(),
        })
    }

    pub(crate) fn verify_spot_income(&self, history: &ReconciledSpotHistory) -> anyhow::Result<()> {
        anyhow::ensure!(
            history.bond_principal.is_empty(),
            "principal returns require a reported snapshot"
        );
        let Some(prior) = self.confirmed_income() else {
            return Ok(());
        };

        if prior.len() == 0 && history.income().len() == 0 {
            return Ok(());
        }
        anyhow::ensure!(history.account == self.account, "income account changed");
        prior.verify_extension(history.income(), 0)?;
        Ok(())
    }

    pub(crate) fn retain_spot_income(
        &mut self,
        history: &ReconciledSpotHistory,
    ) -> anyhow::Result<()> {
        self.verify_spot_income(history)?;
        if self.entries.is_empty() {
            return self.retain_rest_spot_baseline(history.clone());
        }
        let prior = self.confirmed_income().context("missing income baseline")?;
        if history.income().len() == prior.len() {
            return Ok(());
        }
        // Keep the original record tag and field order for canonical journal replay.
        self.commit(Record::RestSpotCoupons {
            account: history.account.clone(),
            as_of: history.as_of,
            postings: history.bond_coupons.clone(),
            dividends: history.dividends.clone(),
            transfers: history.transfers.clone(),
        })
    }

    pub(crate) fn retain_rest_spot_baseline(
        &mut self,
        history: crate::history_recovery::ReconciledSpotHistory,
    ) -> anyhow::Result<()> {
        self.verify_private_ownership()?;
        anyhow::ensure!(
            self.entries.is_empty(),
            "baseline requires a journal without native orders"
        );

        if let Some(prior) = &self.rest_spot_baseline {
            if prior.contract_postings.is_some() {
                if let Some(update) = prior.contract_cash_update(&history)? {
                    self.commit(Record::ContractCash(update))?;
                }
                return Ok(());
            }

            if history.income().len() > prior.income().len() {
                let mut history = history;
                if prior.executions != history.executions {
                    // New broker fields cannot be backdated to a legacy opening.
                    prior.verify_income_extension(&history)?;
                    history.executions.clone_from(&prior.executions);
                }
                return self.commit(Record::RestSpotCouponCredit(Box::new(history)));
            }
            prior.verify_replay(&history)?;
            anyhow::ensure!(
                prior.orders == history.orders,
                ClientConnectionIssue::OpeningOrderIdentityChanged
            );
            return Ok(());
        }
        self.commit(Record::RestSpotBaseline(Box::new(history)))
    }

    /// The original contradictory candidate survives journal replay. Reading
    /// it never adopts the candidate as a broker correction.
    #[must_use]
    pub fn execution_conflict(&self) -> Option<&ExecutionConflictEvidence> {
        self.execution_conflict.as_ref()
    }

    /// Collect the original journal evidence and the quarantined candidate
    /// without clearing the quarantine or publishing financial events.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent or missing original journal evidence.
    pub fn execution_conflict_review(&self) -> anyhow::Result<Option<ExecutionConflictReview>> {
        anyhow::ensure!(!self.unavailable(), "journal requires manual recovery");
        let Some(evidence) = &self.execution_conflict else {
            return Ok(None);
        };
        let request_id = match evidence {
            ExecutionConflictEvidence::Observation(obs) => obs.request_id,
            ExecutionConflictEvidence::Costs { request_id, .. } => *request_id,
            ExecutionConflictEvidence::PrivateTrades(batch) => self
                .request_for_venue(&batch.venue_order_id)
                .context("missing original private trade order alias")?,
            ExecutionConflictEvidence::PrivateState(state) => self
                .request_for_venue(&state.venue_order_id)
                .context("missing original private state order alias")?,
        };
        let entry = self
            .entries
            .get(&request_id)
            .context("missing original order intent")?;
        let observation = entry
            .latest
            .as_ref()
            .context("missing original broker observation")?;
        Ok(Some(ExecutionConflictReview {
            account: self.account.clone(),
            request_id,
            original_order: entry.order.clone(),
            retained_observation: observation.clone(),
            retained_stages: self
                .stages(request_id)
                .context("missing original stage inventory")?,
            retained_costs: entry.costs.clone(),
            retained_private_trades: self.private_trades_for(request_id)?,
            retained_private_state: self
                .private_states
                .get(&observation.venue_order_id)
                .cloned(),
            contradiction: evidence.clone(),
        }))
    }

    /// Inspect a stopped journal under one exclusive read lock. Absence of a
    /// conflict does not establish that broker reconciliation is complete.
    ///
    /// # Errors
    /// Returns an error if the journal is unavailable, its scope differs or the evidence is invalid.
    pub fn read_execution_conflict(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
    ) -> anyhow::Result<Option<ExecutionConflictSummary>> {
        let journal = Self::read_scoped(path, account, production_instrument)?;
        let Some(review) = journal.execution_conflict_review()? else {
            return Ok(None);
        };
        let correction = journal.verified_fee_correction()?;
        Ok(Some(ExecutionConflictSummary {
            instrument_id: review.original_order.instrument(),
            source: match review.contradiction {
                ExecutionConflictEvidence::Observation(_) => "observation",
                ExecutionConflictEvidence::Costs { .. } => "costs",
                ExecutionConflictEvidence::PrivateTrades(_) => "private_trades",
                ExecutionConflictEvidence::PrivateState(_) => "private_state",
            },
            retained_stages: review.retained_stages.len(),
            fee_verified_at: correction.as_ref().map(|plan| plan.verified_at()),
            fee_changes: correction.as_ref().map_or(0, |plan| plan.changes().len()),
        }))
    }

    /// Rebuild the retained sandbox commission proposal without contacting the broker.
    /// The caller supplies the registered client ID. This read validates historical
    /// evidence only and cannot establish current broker agreement.
    ///
    /// # Errors
    /// Returns an error if the sandbox journal is unavailable, the evidence is invalid
    /// or the original trade fees cannot be represented exactly.
    pub fn read_sandbox_fee_correction(
        path: &Path,
        account: &str,
        client_id: ClientId,
    ) -> anyhow::Result<Option<ExecutionFeeCorrectionDraft>> {
        Self::read_scoped(path, account, None)?
            .verified_fee_correction()?
            .map(|proof| proof.native_draft(client_id))
            .transpose()
    }

    /// Recover the already verified correction without changing its identity.
    /// The account stays quarantined even when this proof is present.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent or corrupted correction evidence.
    pub fn verified_fee_correction(
        &self,
    ) -> anyhow::Result<Option<crate::corrections::VerifiedFeeCorrection>> {
        anyhow::ensure!(!self.unavailable(), "journal requires manual recovery");
        let Some(evidence) = &self.verified_fee_correction else {
            return Ok(None);
        };
        let review = self
            .execution_conflict_review()?
            .context("missing original execution conflict")?;
        Ok(Some(evidence.verify(review)?))
    }

    pub(crate) fn retain_verified_fee_correction(
        &mut self,
        verified: &crate::corrections::VerifiedFeeCorrection,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!self.unavailable(), "journal requires manual recovery");
        let evidence = verified.journal_evidence();

        if let Some(prior) = &self.verified_fee_correction {
            anyhow::ensure!(
                prior == &evidence,
                "verified correction already retained; original identity required"
            );
            return Ok(());
        }
        self.commit(Record::VerifiedFeeCorrection(Box::new(evidence)))
    }

    // A live reprice must own the single outstanding admission. A new
    // observer preview must instead pass check_preview_identity.
    pub(crate) fn day_group(&self) -> Option<&crate::production_risk::DayGroup> {
        self.entries
            .values()
            .find(|row| row.sequence == 0)?
            .admission
            .as_deref()?
            .day_group
            .as_deref()
    }

    pub(crate) fn verify_day_group(
        &self,
        trader: TraderId,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        max_orders: u32,
        reductions: bool,
    ) -> anyhow::Result<()> {
        let group = self
            .day_group()
            .context("missing original DAY purchase policy")?;
        anyhow::ensure!(
            group.max_orders == max_orders
                && &group.risk == risk
                && group.reductions == reductions
                && self.purchase_count() <= max_orders as usize
                && self.production_scope.len() == risk.profile.limits.len()
                && self
                    .production_scope
                    .iter()
                    .all(|id| risk.profile.limits.contains_key(id)),
            "DAY purchase policy or scope changed"
        );

        let mut exiting = false;

        for request in self.production_contract_requests()? {
            let entry = &self.entries[&request];
            let order = &entry.order;
            exiting |= order.side() == OrderSide::Sell;
            anyhow::ensure!(
                (if exiting {
                    reductions
                        && order.side() == OrderSide::Sell
                        && order.is_derivative_ioc()
                        && order.reduction.is_some()
                } else {
                    order.side() == OrderSide::Buy
                        && order.instruction() == OrderInstruction::LimitDay
                }) && order
                    .direct_submission()
                    .is_some_and(|event| event.trader_id == trader),
                "DAY group owner or instruction changed"
            );
            entry
                .admission
                .as_deref()
                .context("missing DAY admission")?
                .verify_profile(order, risk)?;
        }
        Ok(())
    }

    pub(crate) fn check_contract_command(
        &self,
        client: ClientId,
        cmd: &SubmitOrder,
        item: &VerifiedInstrument,
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;
        self.verify_private_recovery_inventory()?;
        let closing = cmd.order_init.reduce_only;
        let instruction = if closing {
            crate::provider::DerivativeBatch::reduction(cmd, std::slice::from_ref(item))?
                .instruction()
        } else {
            PreparedOrder::check_command(
                cmd,
                item.manifest.mapping.instrument,
                crate::class_recovery::clock(),
            )?
        };
        let group = self.day_group();
        let opening = self
            .rest_spot_baseline()
            .context("missing contract opening")?;
        anyhow::ensure!(
            (if let Some(group) = group {
                self.production_scope.contains(&cmd.instrument_id)
                    && if closing {
                        group.reductions && instruction == OrderInstruction::LimitIoc
                    } else {
                        instruction == OrderInstruction::LimitDay
                    }
            } else {
                self.production_instrument == Some(cmd.instrument_id)
                    && self.production_scope.len() == 1
            }) && (!closing || !self.entries.is_empty())
                && opening.positions.is_empty()
                && opening.contract_postings.is_some()
                && opening.transfers.is_some()
                && !self.has_pending_list_members()?,
            "expected flat production contract opening"
        );

        if group.is_some() && !closing {
            self.working_day_orders(cmd)?;
        } else if !closing && !self.entries.is_empty() {
            self.check_flat_purchase(cmd)?;
        }
        let writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        let row = writer
            .queued
            .get(&cmd.client_order_id)
            .context("missing native contract receipt")?;
        row.check_contract_receipt()?;
        if let Some(trigger) = &row.trigger {
            let mut limit = trigger.limit.clone();
            limit.trigger_instrument_id = None;
            anyhow::ensure!(
                self.entries.is_empty() != closing
                    && cmd.ts_init == trigger.release.ts_init
                    && cmd.order_init == limit,
                "contract command differs from released limit"
            );
        }
        let terms = row.direct.context("missing contract terms")?;
        anyhow::ensure!(
            row.reduction.is_some() == closing
                && row.reduction.as_ref().is_none_or(|origin| {
                    origin.ts_init == cmd.order_init.ts_init
                        && origin.ts_event == cmd.order_init.ts_event
                })
                && terms.position == cmd.position_id
                && terms.reduce_only == closing
                && writer.recovering_contract.is_none()
                && !writer.interrupted.contains(&cmd.command_id)
                && writer.queued.len() == writer.interrupted.len() + 1
                && row.command == cmd.command_id
                && row.init == cmd.order_init.event_id
                && row.client == client
                && cmd.client_id.is_none_or(|id| id == client)
                && row.trader == cmd.trader_id
                && row.strategy == cmd.strategy_id
                && row.instrument == cmd.instrument_id
                && row.listing.as_deref() == Some(&AdmissionListing::capture(item))
                && row.option_multiplier
                    == item
                        .manifest
                        .expected_underlying_units
                        .filter(|_| item.manifest.family == InstrumentFamily::Option)
                && terms.family == item.manifest.family
                && terms.instruction == instruction
                && terms.side == cmd.order_init.order_side
                && terms.quantity == cmd.order_init.quantity
                && terms.price == cmd.order_init.price,
            "contract command differs from pending native admission"
        );
        Ok(())
    }

    pub(crate) fn check_preview_identity(
        &self,
        cmd: &SubmitOrder,
        list_id: Option<OrderListId>,
    ) -> anyhow::Result<()> {
        let writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        anyhow::ensure!(
            list_id.is_none_or(|id| !writer.lists.contains_key(&id)),
            "duplicate derivative preview list"
        );
        writer.check_identity(cmd.client_order_id, cmd.command_id, cmd.order_init.event_id)
    }

    /// Reject new economic admissions while contradictory execution evidence
    /// is unresolved. There is deliberately no in-place clear operation.
    pub(crate) fn require_consistent_executions(&self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.unavailable(), "journal requires manual recovery");
        anyhow::ensure!(
            self.execution_conflict.is_none(),
            "retained execution conflict requires explicit reconciliation"
        );
        Ok(())
    }

    /// Broker mutations are journaled before dispatch. A failed append
    /// leaves the durable outcome uncertain until the journal is reopened.
    pub(crate) fn proves_not_dispatched(&self, id: UUID4) -> bool {
        !self.poisoned
            && !self.entries.contains_key(&id)
            && !self.cancellations.contains_key(&id)
            && self.writer.lock().is_ok_and(|writer| {
                !writer.poisoned && !writer.opening_requests.contains_key(id.as_str())
            })
    }

    #[must_use]
    pub fn order(&self, id: UUID4) -> Option<&PreparedOrder> {
        self.entries.get(&id).map(|e| &e.order)
    }

    #[must_use]
    pub fn latest(&self, id: UUID4) -> Option<&BrokerOrderObservation> {
        self.entries.get(&id).and_then(|e| e.latest.as_ref())
    }

    // Include superseded requests. The client index only names the final replacement.
    pub(crate) fn terminal_observations(
        &self,
    ) -> impl Iterator<Item = (&PreparedOrder, &BrokerOrderObservation, UnixNanos)> {
        self.entries
            .values()
            .filter_map(|entry| Some((&entry.order, entry.latest.as_ref()?, entry.terminal_at?)))
    }

    fn report_account(&self) -> anyhow::Result<AccountId> {
        let environment = if self.production_instrument.is_some() {
            crate::tbank::Environment::Production
        } else {
            crate::tbank::Environment::Sandbox
        };
        environment.account_id(&self.account)
    }

    pub(crate) fn confirmed_transfers(&self) -> Option<&[CashTransferPosting]> {
        self.confirmed_income()?.transfers
    }

    /// Reads verified external transfers from an offline production journal.
    ///
    /// # Errors
    /// Returns an error if the journal is locked, invalid or lacks verified transfer history.
    pub fn read_cash_transfers(
        path: &Path,
        account: &str,
        production_instrument: InstrumentId,
    ) -> anyhow::Result<Vec<CashTransferPosting>> {
        let journal = Self::read_scoped(path, account, Some(production_instrument))?;
        journal.require_consistent_executions()?;
        Ok(journal
            .confirmed_transfers()
            .context("missing verified transfer history")?
            .to_vec())
    }

    /// Reads posted variation margin in operation ID order from a production observer journal.
    ///
    /// # Errors
    /// Returns an error if the journal is locked, invalid or lacks a verified contract opening.
    pub fn read_variation_margin(
        path: &Path,
        account: &str,
        production_instrument: InstrumentId,
    ) -> anyhow::Result<Vec<crate::history_recovery::VariationMarginPosting>> {
        let journal = Self::read_scoped(path, account, Some(production_instrument))?;
        journal.require_consistent_executions()?;
        journal
            .rest_spot_baseline()
            .context("missing contract opening")?
            .variation_margin_postings()
    }

    /// Reads confirmed bond coupon credits from an offline production journal.
    /// The original production header instrument identifies the account journal.
    ///
    /// # Errors
    /// Returns an error if the journal is locked, invalid, outside the requested
    /// scope or has no confirmed opening history.
    pub fn read_bond_coupons(
        path: &Path,
        account: &str,
        production_instrument: InstrumentId,
    ) -> anyhow::Result<Vec<BondCouponPosting>> {
        let journal = Self::read_scoped(path, account, Some(production_instrument))?;
        journal.require_consistent_executions()?;
        let income = journal
            .confirmed_income()
            .context("missing income baseline")?;
        Ok(income.coupons.to_vec())
    }

    /// Reads confirmed dividend credits and tax debits from an offline production journal.
    /// The original production header instrument identifies the account journal.
    ///
    /// # Errors
    /// Returns an error if the journal is locked, invalid, outside the requested
    /// scope or has no confirmed opening history.
    pub fn read_dividend_postings(
        path: &Path,
        account: &str,
        production_instrument: InstrumentId,
    ) -> anyhow::Result<Vec<DividendPosting>> {
        let journal = Self::read_scoped(path, account, Some(production_instrument))?;
        journal.require_consistent_executions()?;
        let income = journal
            .confirmed_income()
            .context("missing income baseline")?;
        Ok(income.dividends.to_vec())
    }

    /// Read one row per local order, including requests without a broker reply.
    /// Rows follow current request ID order. A queued command without an
    /// admitted submission and an external opening order have no row.
    ///
    /// # Errors
    /// Returns an error if the journal is locked, the scope differs or replay fails.
    pub fn read_order_submissions(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<OrderSubmission>> {
        Self::read_scoped(path, account, production_instrument)?.order_submissions()
    }

    /// Return the original event and current request for each local order.
    ///
    /// # Errors
    /// Returns an error if a retained request cannot be traced to its submission.
    pub fn order_submissions(&self) -> anyhow::Result<Vec<OrderSubmission>> {
        self.requests()
            .into_iter()
            .map(|id| self.order_submission(id))
            .collect()
    }

    fn order_submission(&self, request_id: UUID4) -> anyhow::Result<OrderSubmission> {
        let initial = self.submission_intent(request_id)?;
        let (source, order_list_id, submitted) = if let Some(event) = initial.release_submission() {
            (SubmissionSource::OrderEmulator, None, Some(event))
        } else if let Some(event) = initial.direct_submission() {
            (SubmissionSource::Direct, None, Some(event))
        } else if let Some((list, event)) = initial.list_submission() {
            (SubmissionSource::OrderList, Some(list), Some(event))
        } else if let Some(entry) = &initial.bracket_submission {
            (
                SubmissionSource::BracketEntry,
                Some(entry.list),
                Some(entry.event),
            )
        } else {
            (SubmissionSource::Unknown, None, None)
        };
        Ok(OrderSubmission {
            client_order_id: initial.client_order_id(),
            instrument_id: initial.instrument(),
            initial_request_id: initial.request_id(),
            request_id,
            pending_replacement_id: self
                .unconfirmed_replacement
                .filter(|pending| self.replacement_target(*pending) == Some(request_id)),
            source,
            order_list_id,
            submitted,
        })
    }

    /// Read validated derivative admission decisions as a JSON array in request ID order.
    /// Includes pending submissions. Older or unprofiled orders have no decision record.
    /// A decision is not evidence that the broker received or executed the order.
    ///
    /// # Errors
    /// Returns an error if the journal is locked, the scope differs or replay fails.
    pub fn read_derivative_admissions_json(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
    ) -> anyhow::Result<String> {
        #[derive(Serialize)]
        struct Decision<'a> {
            client_order_id: ClientOrderId,
            instrument_id: InstrumentId,
            side: OrderSide,
            initial_request_id: UUID4,
            source: SubmissionSource,
            release_id: Option<UUID4>,
            admission: &'a DerivativeAdmission,
        }

        let journal = Self::read_scoped(path, account, production_instrument)?;
        // A chain of revisions shares a single native submission.
        let origins: HashMap<_, _> = journal
            .order_submissions()?
            .into_iter()
            .map(|row| {
                (
                    row.client_order_id,
                    (row.initial_request_id, row.source, row.release_id()),
                )
            })
            .collect();
        let mut rows = Vec::new();

        for entry in journal.entries.values() {
            if let Some(admission) = entry.admission.as_deref() {
                let &(initial_request_id, source, release_id) = origins
                    .get(&entry.order.client_order_id())
                    .context("missing derivative submission")?;
                rows.push(Decision {
                    initial_request_id,
                    source,
                    release_id,
                    client_order_id: entry.order.client_order_id(),
                    instrument_id: entry.order.instrument(),
                    side: entry.order.side(),
                    admission,
                });
            }
        }
        rows.sort_unstable_by_key(|row| row.admission.request.to_string());
        Ok(serde_json::to_string(&rows)?)
    }

    /// Read native order reports from an offline journal without opening a broker connection.
    /// Use the original header instrument for production, or `None` for sandbox.
    ///
    /// # Errors
    /// Returns an error if another owner holds the journal, the account or header scope
    /// differs, or the retained orders cannot answer the query.
    pub fn read_order_status_reports(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        Self::read_scoped(path, account, production_instrument)?.retained_order_status_reports(cmd)
    }

    /// Return the most recent durable observation per native order without a broker RPC.
    /// Terminal windows use the first local observation of closure. Open orders
    /// are retained regardless of lookback. Superseded venue aliases are omitted.
    ///
    /// # Errors
    /// Returns an error if journal state is unresolved, broker evidence is missing,
    /// or time bounds are invalid.
    pub fn retained_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        crate::reports::validate_order_query(cmd)?;
        self.verify_private_ownership()?;
        anyhow::ensure!(
            self.unconfirmed_replacement.is_none(),
            "unresolved replacement"
        );
        let account = self.report_account()?;
        let mut reports = Vec::new();

        for id in self.requests() {
            let entry = self.entries.get(&id).context("missing journal intent")?;

            if cmd
                .instrument_id
                .is_some_and(|instrument| entry.order.instrument() != instrument)
            {
                continue;
            }
            let obs = entry
                .latest
                .as_ref()
                .context("missing broker order observation")?;

            if cmd.open_only && obs.status.is_terminal() {
                continue;
            }
            self.verify_private_progress(&entry.order, obs)?;
            let mut report = crate::reports::order_report(account, &entry.order, obs)?;

            if obs.status.is_terminal() {
                let at = entry
                    .terminal_at
                    .context("missing terminal observation time")?;
                anyhow::ensure!(
                    report.ts_accepted <= at && at <= obs.observed_at,
                    "invalid terminal observation interval"
                );
                report.ts_last = at;
            }
            reports.push(report);
        }
        retain_order_status_reports(&mut reports, cmd);
        Ok(reports)
    }

    /// Reopen the original journal and return local and verified opening order statuses.
    ///
    /// # Errors
    /// Returns an error if the journal is locked or the selected orders lack verified terms.
    pub fn read_order_status_reports_with_opening(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
        cmd: &GenerateOrderStatusReports,
        instruments: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        Self::read_scoped(path, account, production_instrument)?
            .retained_order_status_reports_with_opening(cmd, instruments)
    }

    /// Include terminal opening orders at their first observation time without a broker RPC.
    ///
    /// # Errors
    /// Returns an error if the query, listing, journal or selected order evidence is incomplete.
    pub fn retained_order_status_reports_with_opening(
        &self,
        cmd: &GenerateOrderStatusReports,
        instruments: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.report_inventory(instruments, cmd.instrument_id)?;
        let mut reports = self.retained_order_status_reports(cmd)?;
        if cmd.open_only {
            return Ok(reports);
        }
        let coverage = self.retained_opening_order_coverage(cmd, instruments)?;
        reports.extend(coverage.into_reports()?);
        reports
            .sort_unstable_by_key(|row| (row.ts_accepted, row.instrument_id, row.venue_order_id));
        Ok(reports)
    }

    /// Reopen the scoped journal and inspect terminal opening orders without broker I/O.
    ///
    /// # Errors
    /// Returns an error if journal ownership, inventory, query or evidence is invalid.
    pub fn read_opening_order_coverage(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
        cmd: &GenerateOrderStatusReports,
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<OpeningOrderCoverage> {
        Self::read_scoped(path, account, production_instrument)?
            .retained_opening_order_coverage(cmd, instruments)
    }

    /// Inspect opening orders at their first durable observation. Only missing
    /// limit terms can be separated from the complete native reports.
    ///
    /// # Errors
    /// Returns an error if the query is unsupported or evidence is legacy or conflicting.
    pub fn retained_opening_order_coverage(
        &self,
        cmd: &GenerateOrderStatusReports,
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<OpeningOrderCoverage> {
        let mut coverage = OpeningOrderCoverage::default();
        let (at, selected) = self.opening_order_scope(cmd)?;
        let ids = crate::execution_client::reconciliation_ids(
            instruments.iter().map(|item| &item.manifest),
        )?;
        anyhow::ensure!(
            cmd.instrument_id.is_none_or(|id| ids.contains(&id)),
            "opening order outside inventory"
        );
        let account = self.report_account()?;
        let history = self
            .rest_spot_baseline()
            .context("missing opening history")?;

        for execution in &history.executions {
            if !selected.contains(execution.operation_id.as_str()) {
                continue;
            }
            let item = instruments
                .iter()
                .find(|item| item.manifest.mapping.instrument == execution.instrument_id)
                .context("missing opening listing")?;
            let terms = execution
                .opening
                .as_ref()
                .context("opening order terms unavailable in legacy journal")?;
            let order = history
                .orders
                .get(&execution.operation_id)
                .context("missing opening order")?;

            coverage.record(
                order.venue_order_id,
                terms.report_evidence(account, execution, order, item, at)?,
            );
        }
        coverage.sort();
        Ok(coverage)
    }

    /// Reads locally reconciled fills without a broker connection.
    /// Use the original production header instrument or `None` for sandbox.
    ///
    /// # Errors
    /// Returns an error if journal ownership or scope conflicts, execution
    /// evidence is incomplete or final fees are missing for the requested trades.
    pub fn read_fill_reports(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
        cmd: &GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        Self::read_scoped(path, account, production_instrument)?.retained_fill_reports(cmd)
    }

    /// Reopen a sandbox or production journal and include the verified opening executions.
    /// Use the original production instrument anchor, or `None` for sandbox.
    ///
    /// # Errors
    /// Returns an error if journal ownership or scope conflicts, the opening history
    /// is missing, or a requested execution lacks verified evidence.
    pub fn read_fill_reports_with_opening(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
        cmd: &GenerateFillReports,
        instruments: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<Vec<FillReport>> {
        Self::read_scoped(path, account, production_instrument)?
            .retained_fill_reports_with_opening(cmd, instruments)
    }

    /// Returns fills for local orders with inclusive trade-time bounds.
    /// This does not refresh the account or include pre-journal history.
    ///
    /// # Errors
    /// Returns an error if the query is invalid, an identity is unresolved,
    /// stages are incomplete or final commission authority is missing.
    pub fn retained_fill_reports(
        &self,
        cmd: &GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        self.execution_facts_for_scope(cmd, FactScope::Final)?
            .into_iter()
            .map(ExecutionFillFact::into_final_report)
            .collect()
    }

    /// Include executions from the verified opening cash history alongside local fills.
    /// The original verified instruments supply price and quantity precision.
    ///
    /// # Errors
    /// Returns an error if opening history is missing, order identity is ambiguous,
    /// execution evidence is incomplete or a query filter is invalid.
    pub fn retained_fill_reports_with_opening(
        &self,
        cmd: &GenerateFillReports,
        instruments: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<Vec<FillReport>> {
        self.execution_facts_for_scope(cmd, FactScope::Verified(instruments, true, None))?
            .into_iter()
            .map(ExecutionFillFact::into_final_report)
            .collect()
    }

    pub(crate) fn opening_order_scope(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<(UnixNanos, HashSet<&str>)> {
        crate::reports::validate_order_query(cmd)?;
        anyhow::ensure!(!cmd.open_only, "opening orders are terminal");
        self.verify_private_recovery_inventory()?;
        anyhow::ensure!(
            self.unconfirmed_replacement.is_none(),
            "unresolved replacement"
        );
        let history = self
            .rest_spot_baseline()
            .context("verified opening history missing")?;
        let observed = self
            .opening_observed_at
            .context("missing opening observation time")?;
        let mut selected = HashSet::new();

        if cmd.start.is_some_and(|start| start > observed)
            || cmd.end.is_some_and(|end| end < observed)
        {
            return Ok((observed, selected));
        }

        for execution in &history.executions {
            if cmd
                .instrument_id
                .is_some_and(|id| id != execution.instrument_id)
            {
                continue;
            }
            let order = history
                .orders
                .get(&execution.operation_id)
                .context("missing opening order")?;
            let client = ClientOrderId::new_checked(&order.request_id)?;
            anyhow::ensure!(
                self.request_for_client(client).is_none()
                    && self
                        .request_for_venue(order.venue_order_id.as_str())
                        .is_none()
                    && order.placed_at <= observed
                    && selected.insert(execution.operation_id.as_str()),
                "ambiguous or conflicting opening order identity"
            );
        }
        Ok((observed, selected))
    }

    pub(crate) fn opening_order(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<(&HistoricalSpotExecution, &HistoricalSpotOrder)>> {
        let client = cmd.client_order_id;
        let venue = cmd.venue_order_id;
        anyhow::ensure!(
            cmd.params.is_none() && (client.is_some() || venue.is_some()),
            "explicit opening order identity required"
        );
        let Some(history) = self.rest_spot_baseline() else {
            return Ok(None);
        };
        let Some((id, order)) = history.orders.iter().find(|(_, order)| {
            venue == Some(order.venue_order_id)
                || client.is_some_and(|id| id.as_str() == order.request_id)
        }) else {
            return Ok(None);
        };
        self.verify_private_recovery_inventory()?;
        anyhow::ensure!(
            self.unconfirmed_replacement.is_none()
                && venue.is_none_or(|id| id == order.venue_order_id)
                && client.is_none_or(|id| id.as_str() == order.request_id)
                && client.is_none_or(|id| self.request_for_client(id).is_none()),
            "ambiguous or conflicting opening order identity"
        );
        let execution = history
            .executions
            .iter()
            .find(|row| row.operation_id == *id)
            .context("missing opening execution")?;
        anyhow::ensure!(
            cmd.instrument_id
                .is_none_or(|id| id == execution.instrument_id),
            "opening order instrument mismatch"
        );
        Ok(Some((execution, order)))
    }

    // Only the opening history has order evidence but no local request.
    // Unknown venue IDs must not turn into successful empty queries.
    pub(crate) fn opening_fill_query(&self, cmd: &GenerateFillReports) -> anyhow::Result<bool> {
        let Some(venue) = cmd.venue_order_id else {
            return Ok(false);
        };
        let Some(instrument) = self.opening_venues.get(venue.as_str()) else {
            return Ok(false);
        };
        anyhow::ensure!(
            cmd.instrument_id.is_none_or(|id| id == *instrument),
            "fill instrument mismatch"
        );
        Ok(true)
    }

    pub(crate) fn retain_working_spot_operation(
        &mut self,
        id: UUID4,
        verified: &crate::provider::VerifiedInstrument,
        operation: serde_json::Value,
        debit: Option<&serde_json::Value>,
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;
        anyhow::ensure!(
            self.production_instrument.is_none() && !self.has_complete_execution_prefix(id)?,
            "sparse sandbox observation required"
        );
        let order = self.order(id).context("unknown working order")?;
        let mut obs = self
            .latest(id)
            .context("missing working observation")?
            .clone();
        let retained = self.stages(id).context("missing working stages")?;
        let stages = crate::reports::working_spot_stages(order, &obs, verified, operation, debit)?;
        crate::reports::verify_execution_prefix_extension(&retained, &stages)?;
        let private = self.private_trades_for(id)?;
        if !private.is_empty() {
            crate::reports::verify_private_spot(order, &stages, &private, verified)?;
        }
        obs.stages = stages;
        crate::reports::execution_fill_facts(
            self.report_account()?,
            order,
            &obs,
            &obs.stages,
            verified,
            None,
        )?;
        self.observe(obs)
    }

    pub(crate) fn verify_private_spot_stages(
        &self,
        request: UUID4,
        stages: &[BrokerFillStage],
        verified: &crate::provider::VerifiedInstrument,
        matched: Option<&MatchedCosts>,
    ) -> anyhow::Result<()> {
        let mut private = self.private_trades_for(request)?;
        if private.is_empty() {
            return Ok(());
        }
        let entry = self.entries.get(&request).context("unknown spot request")?;

        if self.production_instrument.is_some()
            && entry.is_cash_spot()
            && let Some(costs) = matched
        {
            anyhow::ensure!(
                entry.order.matches_listing(verified),
                "spot listing mismatch"
            );

            if entry.order.is_production_delivery() {
                entry.order.verify_production_delivery(verified)?;
            }
            let obs = entry
                .latest
                .as_ref()
                .context("missing terminal spot observation")?;
            Self::verify_cost_coverage(entry, obs, costs)?;
            return self.verify_production_stream(&entry.order, obs, stages);
        }
        // Compare using the Operations identity only for the proven sandbox
        // alias. The journal keeps the original private ID and timestamp.
        if self.production_instrument.is_none()
            && let ([trade], [stage], Some(costs), Some(observation)) = (
                private.as_mut_slice(),
                stages,
                matched,
                entry.latest.as_ref(),
            )
            && self.matches_operation_trade_alias(entry, observation, costs, trade)
            && costs.costs.first().is_some_and(|cost| stage == &cost.stage)
        {
            trade.trade_id.clone_from(&stage.trade_id);
        }
        crate::reports::verify_private_spot(&entry.order, stages, &private, verified)
    }

    pub(crate) fn spot_execution_facts(
        &self,
        account: AccountId,
        request_id: UUID4,
        verified: &crate::provider::VerifiedInstrument,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        let order = self.order(request_id).context("unknown retained order")?;
        let observation = self
            .latest(request_id)
            .context("missing retained observation")?;
        let stages = self.complete_execution_prefix(request_id)?;
        self.verify_private_spot_stages(
            request_id,
            &stages,
            verified,
            self.matched_costs(request_id),
        )?;
        crate::reports::execution_fill_facts(
            account,
            order,
            observation,
            &stages,
            verified,
            self.matched_costs(request_id),
        )
    }

    /// Read confirmed executions from a closed journal, retaining commission authority.
    /// Use the original production header instrument or `None` for sandbox.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent ownership, incomplete execution stages,
    /// unsupported unsettled instruments or missing requested opening history.
    pub fn read_execution_facts(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
        cmd: &GenerateFillReports,
        instruments: &[crate::provider::VerifiedInstrument],
        include_opening: bool,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        Self::read_scoped(path, account, production_instrument)?
            .execution_facts_for_scope(cmd, FactScope::Verified(instruments, include_opening, None))
    }

    pub(crate) fn settled_delivery_facts(
        &self,
        orders: &HashMap<String, HistoricalSpotOrder>,
        instruments: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        anyhow::ensure!(
            self.production_instrument.is_none(),
            "expected sandbox journal"
        );
        self.require_consistent_executions()?;
        let account = self.report_account()?;
        let mut facts = Vec::new();

        for id in self.requests() {
            let entry = &self.entries[&id];
            let obs = entry
                .latest
                .as_ref()
                .context("missing delivery observation")?;
            anyhow::ensure!(
                obs.status.is_terminal()
                    && instruments
                        .iter()
                        .any(|item| entry.order.matches_listing(item)),
                "working or out-of-scope delivery order"
            );

            if obs.lots_executed == 0 {
                continue;
            }
            let evidence = entry
                .settlement
                .as_ref()
                .context("missing delivery settlement")?;
            let operation = evidence
                .operation_ids()
                .next()
                .context("missing delivery operation")?;
            let order = orders
                .get(operation)
                .context("missing settled delivery order")?;
            anyhow::ensure!(
                order.request_id == id.to_string()
                    && order.order_type == entry.order.instruction().native_type().0
                    && order.venue_order_id.as_str() == obs.venue_order_id
                    && obs.order_date.is_none_or(|at| at == order.placed_at),
                "delivery order identity changed"
            );
            let settlement =
                evidence.settlement(account, &entry.order, &self.settlement_observation(id)?)?;
            facts.extend(settlement.fills.iter().map(crate::class_recovery::fact));
        }
        Ok(facts)
    }

    pub(crate) fn class_execution_facts(
        &self,
        id: UUID4,
        verified: &crate::provider::VerifiedInstrument,
        book: &TermsBook,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        let order = self.order(id).context("unknown class execution")?;
        let obs = self.latest(id).context("missing class observation")?;
        let stages = self.complete_execution_prefix(id)?;
        let terms = book.resolve(order.instrument(), order.prepared_at(), order.prepared_at())?;
        anyhow::ensure!(
            self.production_instrument.is_none() && self.private_trades_for(id)?.is_empty(),
            "unexpected class execution source"
        );
        crate::reports::sandbox_class_facts(
            self.report_account()?,
            order,
            obs,
            &stages,
            verified,
            terms,
        )
    }

    /// Read sandbox executions including complete class stages awaiting settlement.
    ///
    /// # Errors
    /// Returns an error if journal evidence, inventory or dated terms do not match.
    pub fn read_sandbox_execution_facts(
        path: &Path,
        account: &str,
        cmd: &GenerateFillReports,
        instruments: &[crate::provider::VerifiedInstrument],
        include_opening: bool,
        terms: &TermsBook,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        Self::read_scoped(path, account, None)?.execution_facts_for_scope(
            cmd,
            FactScope::Verified(instruments, include_opening, Some(terms)),
        )
    }

    // Check every local order before applying a time or instrument filter.
    // A selected subset cannot prove that the configured journal is the
    // original one, even when all selected trades have settled.
    pub(crate) fn report_inventory<'a>(
        &self,
        instruments: &'a [VerifiedInstrument],
        instrument: Option<InstrumentId>,
    ) -> anyhow::Result<HashMap<InstrumentId, &'a VerifiedInstrument>> {
        crate::execution_client::reconciliation_ids(instruments.iter().map(|item| &item.manifest))?;
        let inventory: HashMap<_, _> = instruments
            .iter()
            .map(|item| (item.manifest.mapping.instrument, item))
            .collect();

        anyhow::ensure!(
            instrument.is_none_or(|id| inventory.contains_key(&id))
                && self
                    .production_instrument
                    .is_none_or(|id| inventory.contains_key(&id)),
            "report outside configured instrument scope"
        );

        for id in self.clients.values() {
            let order = &self.entries[id].order;
            let verified = inventory
                .get(&order.instrument())
                .context("local order outside verified inventory")?;
            anyhow::ensure!(
                order.matches_listing(verified),
                "local execution instrument UID or family mismatch"
            );
        }
        Ok(inventory)
    }

    /// Read local executions using the original dated catalog without broker access.
    /// Pending commissions remain unknown. Opening history is excluded.
    ///
    /// # Errors
    /// Returns an error if evidence is incomplete or a listing is missing or inconsistent.
    pub fn read_local_execution_facts(
        path: &Path,
        account: &str,
        production_instrument: Option<InstrumentId>,
        cmd: &GenerateFillReports,
        provider: &TBankInstrumentUniverse,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        Self::read_scoped(path, account, production_instrument)?
            .execution_facts_for_scope(cmd, FactScope::Local(provider))
    }

    fn execution_facts_for_scope(
        &self,
        cmd: &GenerateFillReports,
        scope: FactScope<'_>,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        use crate::tbank::Environment;

        crate::reports::validate_fill_window(cmd)?;
        self.verify_private_recovery_inventory()?;
        anyhow::ensure!(
            self.unconfirmed_replacement.is_none(),
            "unresolved replacement"
        );
        let account = self.report_account()?;
        let mut facts = Vec::new();

        let mut local_terms = HashMap::new();
        let (instruments, include_opening, terms) = match scope {
            FactScope::Final => (None, false, None),
            FactScope::Verified(items, opening, book) => (Some(items), opening, book),
            FactScope::Local(provider) => {
                let environment = if let Some(anchor) = self.production_instrument {
                    provider.position_uid(anchor)?;
                    Environment::Production
                } else {
                    Environment::Sandbox
                };

                if let Some(id) = cmd.instrument_id {
                    provider.position_uid(id)?;
                }

                for (id, entry) in &self.entries {
                    local_terms.insert(
                        *id,
                        provider.retained_order_terms(&entry.order, environment)?,
                    );
                }
                (None, false, None)
            }
        };
        let inventory = if let Some(instruments) = instruments {
            self.report_inventory(instruments, cmd.instrument_id)?
        } else {
            HashMap::new()
        };

        let opening = include_opening
            .then(|| {
                self.rest_spot_baseline()
                    .context("verified opening history missing")
            })
            .transpose()?;

        if let Some(instruments) = instruments {
            crate::reports::validate_fill_query(cmd, instruments)?;
        }

        if let Some(history) = opening {
            let instruments = instruments.context("missing opening instruments")?;
            facts = history.opening_execution_facts(account, instruments)?;
            self.preserve_opening_time(&mut facts);

            if self.opening_fill_query(cmd)? {
                return crate::reports::selected_execution_facts(cmd, account, facts);
            }
        }
        let requests = if let Some(venue) = cmd.venue_order_id {
            let request = self
                .request_for_venue(venue.as_str())
                .context("unknown venue order")?;
            let order = self.order(request).context("missing journal intent")?;
            anyhow::ensure!(
                cmd.instrument_id.is_none_or(|id| order.instrument() == id),
                "fill instrument mismatch"
            );
            vec![request]
        } else {
            self.requests()
        };

        for id in requests {
            let entry = self.entries.get(&id).context("missing journal intent")?;
            let order = &entry.order;

            if cmd
                .instrument_id
                .is_some_and(|instrument| order.instrument() != instrument)
            {
                continue;
            }
            let obs = entry
                .latest
                .as_ref()
                .context("missing broker order observation")?;

            if obs.lots_executed == 0 {
                continue;
            }
            let fills = if let Some(evidence) = &entry.settlement {
                evidence
                    .settlement(account, order, &self.settlement_observation(id)?)?
                    .fills
            } else if let Some(costs) = &entry.costs {
                crate::reports::fill_reports(account, order, obs, costs)?
            } else if self.is_production_contract(id)
                && obs.status == crate::orders::BrokerOrderStatus::Partial
                && (local_terms.contains_key(&id) || inventory.contains_key(&order.instrument()))
            {
                if let Some(item) = inventory.get(&order.instrument()) {
                    anyhow::ensure!(
                        order.matches_listing(item) && order.terms_id() == item.terms_id,
                        "partial contract listing changed"
                    );
                }
                facts.extend(self.partial_contract_facts(id)?);
                continue;
            } else if let Some(terms) = local_terms.get(&id) {
                let family = order.family().context("missing retained family")?;
                let spot = matches!(family, InstrumentFamily::Share | InstrumentFamily::Fund)
                    || family == InstrumentFamily::Bond
                        && order.production_bond_nominal().is_some();
                let private = self.private_trades_for(id)?;
                anyhow::ensure!(
                    (spot || self.production_instrument.is_none() && private.is_empty())
                        && (order.instruction() != OrderInstruction::LimitFok
                            || obs.lots_executed == order.lots()),
                    "invalid pending execution source or quantity"
                );
                let stages = self.complete_execution_prefix(id)?;
                if !private.is_empty() {
                    crate::reports::verify_private_stage_coverage(order, &stages, &private)?;
                }
                facts.extend(crate::reports::pending_stage_facts(
                    account, order, obs, &stages, family, terms,
                )?);
                continue;
            } else if let Some(verified) = inventory.get(&order.instrument()) {
                if let Some(book) = terms
                    && matches!(
                        verified.manifest.family,
                        crate::provider::InstrumentFamily::Bond
                            | crate::provider::InstrumentFamily::Currency
                            | crate::provider::InstrumentFamily::Option
                            | crate::provider::InstrumentFamily::Future
                    )
                {
                    facts.extend(self.class_execution_facts(id, verified, book)?);
                } else {
                    facts.extend(self.spot_execution_facts(account, id, verified)?);
                }
                continue;
            } else {
                // A window can exclude known executions. Sparse detail cannot
                // prove that an omitted trade is outside the requested window.
                let stages = self.complete_execution_prefix(id)?;
                anyhow::ensure!(
                    stages
                        .iter()
                        .all(|stage| cmd.start.is_some_and(|at| stage.execution_at < at)
                            || cmd.end.is_some_and(|at| stage.execution_at > at)),
                    "final commission authority required"
                );
                continue;
            };
            facts.extend(fills.iter().map(crate::class_recovery::fact));
        }
        crate::reports::selected_execution_facts(cmd, account, facts)
    }

    // Compare the entire broker cut before appending any new proof. A failed
    // comparison must leave every previously unconfirmed execution untouched.
    pub(crate) fn retain_sandbox_settlements(
        &mut self,
        settlements: Vec<(UUID4, SandboxSettlementEvidence)>,
    ) -> anyhow::Result<()> {
        let mut fresh = self.fresh_settlements(settlements, &[])?;
        match fresh.len() {
            0 => Ok(()),
            1 => self.commit(Record::SandboxSettlement(fresh.remove(0))),
            _ => self.commit(Record::SandboxSettlements(fresh)),
        }
    }

    pub(crate) fn retain_sandbox_reconciliation(
        &mut self,
        prefixes: Vec<(UUID4, Vec<BrokerFillStage>)>,
        settlements: Vec<(UUID4, SandboxSettlementEvidence)>,
    ) -> anyhow::Result<()> {
        let mut working = Vec::with_capacity(prefixes.len());
        let mut changed = false;

        for (request, stages) in prefixes {
            let entry = self
                .entries
                .get(&request)
                .context("missing working order")?;
            let mut observed = entry.latest.clone().context("missing working status")?;
            changed |= entry.stages.len() != stages.len();
            observed.stages = stages;
            working.push(observed);
        }
        let settlements = self.fresh_settlements(settlements, &working)?;
        changed |= !settlements.is_empty();
        let record = Record::SandboxReconciliation {
            working,
            settlements,
        };

        if changed {
            self.commit(record)
        } else {
            // An unchanged count can still conceal a substituted execution.
            self.validate(&record)
        }
    }

    fn fresh_settlements(
        &self,
        settlements: Vec<(UUID4, SandboxSettlementEvidence)>,
        working: &[BrokerOrderObservation],
    ) -> anyhow::Result<Vec<SettlementRow>> {
        self.require_consistent_executions()?;
        let mut seen = HashSet::new();
        let mut fresh = Vec::new();

        for obs in working {
            anyhow::ensure!(seen.insert(obs.request_id), "duplicate working request");
        }

        for (request_id, evidence) in settlements {
            anyhow::ensure!(seen.insert(request_id), "duplicate settlement request");
            let entry = self
                .entries
                .get(&request_id)
                .context("unknown settlement request")?;

            if let Some(prior) = &entry.settlement {
                prior.agrees_with(
                    &evidence,
                    self.report_account()?,
                    &entry.order,
                    &self.settlement_observation(request_id)?,
                ).inspect_err(|_| {
                    log::error!("T-Bank sandbox settlement disagrees with retained evidence, refusing reconciliation");
                })?;
            } else {
                fresh.push(SettlementRow {
                    request_id,
                    evidence: Box::new(evidence),
                });
            }
        }
        anyhow::ensure!(
            self.clients.values().all(|id| {
                self.entries[id]
                    .latest
                    .as_ref()
                    .is_some_and(|obs| (obs.lots_executed > 0) == seen.contains(id))
            }),
            "incomplete sandbox settlement inventory"
        );

        Ok(fresh)
    }

    pub(crate) fn read_terminal_sandbox(path: &Path, account: &str) -> anyhow::Result<Self> {
        let journal = Self::read_scoped(path, account, None)?;
        journal.verify_private_inventory()?;
        anyhow::ensure!(
            journal.unconfirmed_replacement.is_none() && journal.pending().is_empty(),
            "settled fill query requires terminal sandbox orders"
        );
        Ok(journal)
    }

    // Consume a read-only snapshot. New evidence is validated as a complete
    // batch and installed only in memory, never appended to the journal.
    pub(crate) fn replay_settlements(
        mut self,
        settlements: Vec<(UUID4, SandboxSettlementEvidence)>,
    ) -> anyhow::Result<Vec<FillReport>> {
        let fresh = self.fresh_settlements(settlements, &[])?;
        self.validate_settlements(&fresh)?;

        for row in fresh {
            self.install_settlement(row);
        }
        let account = self.report_account()?;
        let mut fills = Vec::new();

        for id in self.requests() {
            let entry = &self.entries[&id];
            if let Some(proof) = &entry.settlement {
                fills.extend(
                    proof
                        .settlement(account, &entry.order, &self.settlement_observation(id)?)?
                        .fills,
                );
            }
        }
        fills.sort_unstable_by_key(|row| (row.ts_event, row.instrument_id, row.trade_id));
        Ok(fills)
    }

    fn check_trade_venue(
        &self,
        instrument: InstrumentId,
        trade: &str,
        venue: &str,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.trade_venues
                .get(&instrument)
                .and_then(|owners| owners.get(trade))
                .is_none_or(|owner| owner == venue),
            "trade already belongs to another venue order on {instrument}"
        );
        Ok(())
    }

    fn check_order_trade(
        &self,
        order: &PreparedOrder,
        trade: &str,
        venue: &str,
    ) -> anyhow::Result<Option<&PrivateTrade>> {
        self.check_trade_venue(order.instrument(), trade, venue)?;
        let Some(owner) = self
            .private_trades
            .get(&(order.uid().to_owned(), trade.to_owned()))
        else {
            return Ok(None);
        };
        anyhow::ensure!(
            owner.venue_order_id == venue && owner.side == order.side(),
            "trade conflicts with private execution ownership"
        );
        Ok(Some(&owner.fact))
    }

    fn private_trades_at(&self, venue: &str) -> impl Iterator<Item = (&str, &RetainedTrade)> {
        self.private_order_trades
            .get(venue)
            .into_iter()
            .flat_map(|index| &index.keys)
            .map(|key| (key.0.as_str(), &self.private_trades[key]))
    }

    fn install_private_trade(
        &mut self,
        uid: &str,
        venue: &str,
        side: OrderSide,
        fact: PrivateTrade,
    ) {
        let key = (uid.to_owned(), fact.trade_id.clone());
        self.private_trades.entry(key).or_insert_with_key(|key| {
            let index = self
                .private_order_trades
                .entry(venue.to_owned())
                .or_default();
            index.units = index
                .units
                .checked_add(fact.quantity)
                .expect("validated private trade total");
            index.keys.push(key.clone());
            RetainedTrade {
                venue_order_id: venue.to_owned(),
                side,
                fact,
            }
        });
    }

    fn private_unit_limit(
        order: &PreparedOrder,
        observation: &BrokerOrderObservation,
    ) -> anyhow::Result<i64> {
        // A live status can lag the trade stream. A terminal response cannot
        // discard executions already reported, even when it omits stages.
        let lots = if observation.status.is_terminal() {
            observation.lots_executed
        } else {
            observation.lots_requested
        };
        order.native_units(lots)
    }

    // REST may legitimately lag either private stream. Keep its observation
    // for reconciliation, but never treat it as current execution evidence.
    pub(crate) fn verify_private_progress(
        &self,
        order: &PreparedOrder,
        obs: &BrokerOrderObservation,
    ) -> anyhow::Result<()> {
        let venue = &obs.venue_order_id;

        if !obs.status.is_terminal()
            && let Some(state) = self.private_state(venue)
        {
            anyhow::ensure!(
                !state.status.is_terminal() && state.executed <= obs.lots_executed,
                "order observation lags private order state"
            );
        }

        if let Some(trades) = self.private_order_trades.get(venue) {
            let executed = order.native_units(obs.lots_executed)?;
            anyhow::ensure!(
                trades.units <= executed,
                "order observation lags private trades"
            );

            // Sparse responses may omit earlier stages. Count the union of
            // retained trade IDs, including private fills ahead of REST.
            let entry = self
                .entries
                .get(&obs.request_id)
                .context("missing working order")?;

            // Only a verified sandbox allocation can bind different IDs.
            if self.production_instrument.is_none()
                && entry.stages.len() == 1
                && let [key] = trades.keys.as_slice()
                && let Some(costs) = &entry.costs
                && self.matches_operation_trade_alias(
                    entry,
                    obs,
                    costs,
                    &self.private_trades[key].fact,
                )
            {
                return Ok(());
            }
            let mut units = trades.units;

            for stage in entry.stages.values() {
                if self
                    .check_order_trade(order, &stage.trade_id, venue)?
                    .is_none()
                {
                    units = units
                        .checked_add(order.native_units(stage.lots)?)
                        .context("combined execution quantity overflow")?;
                }
            }
            anyhow::ensure!(
                units <= executed,
                "distinct trades exceed observed execution"
            );
        }
        Ok(())
    }

    fn private_trades_exceed_limit(
        &self,
        uid: &str,
        venue: &str,
        side: OrderSide,
        trades: &[PrivateTrade],
        state: Option<&PrivateOrderState>,
    ) -> anyhow::Result<bool> {
        if let Some((prior_uid, prior)) = self.private_trades_at(venue).next() {
            anyhow::ensure!(
                prior_uid == uid && prior.side == side,
                "private trade venue identity changed"
            );
        }
        let entry = self
            .request_for_venue(venue)
            .map(|id| self.entries.get(&id).context("missing private trade order"))
            .transpose()?;
        let mut units = self
            .private_order_trades
            .get(venue)
            .map_or(0, |index| index.units);

        // Both wire decoders reject duplicate IDs within a single message.
        // Count only new IDs across streams, sessions and replay.
        for trade in trades {
            if let Some(instrument) = self.instruments_by_uid.get(uid) {
                self.check_trade_venue(*instrument, &trade.trade_id, venue)?;
            }

            // Even a delayed packet which cannot establish a correction must
            // agree with a stage already retained for this order.
            if let Some(entry) = entry
                && let Some(stage) = entry.stages.get(&trade.trade_id)
            {
                anyhow::ensure!(
                    trade.matches_stage(&entry.order, stage)?,
                    "private trade differs from retained execution stage"
                );
            }

            if let Some(old) = self
                .private_trades
                .get(&(uid.to_owned(), trade.trade_id.clone()))
            {
                anyhow::ensure!(
                    old.venue_order_id == venue
                        && old.side == side
                        && old.fact.matches_execution(trade),
                    "conflicting genuine trade identity"
                );
            } else {
                units = units
                    .checked_add(trade.quantity)
                    .context("private trade quantity overflow")?;
            }
        }

        let mut limit = i64::MAX;

        if let Some(entry) = entry {
            let latest = entry
                .latest
                .as_ref()
                .context("missing private order alias")?;
            limit = Self::private_unit_limit(&entry.order, latest)?;
        }

        if let Some(state) = state.or_else(|| self.private_states.get(venue)) {
            anyhow::ensure!(
                state.instrument_uid == uid && state.side == side,
                "private trades conflict with order state identity"
            );
            let lots = if state.status.is_terminal() {
                state.executed
            } else {
                state.requested - state.cancelled
            };
            let capacity = lots
                .checked_mul(i64::from(state.lot_size))
                .context("private order size overflow")?;
            limit = limit.min(capacity);
        }
        Ok(units > limit)
    }

    fn validate_settlements(
        &self,
        rows: &[SettlementRow],
    ) -> anyhow::Result<HashSet<(InstrumentId, String)>> {
        self.require_consistent_executions()?;
        let account = self.report_account()?;
        let mut requests = HashSet::new();
        let mut trades = HashSet::new();
        let mut operations = HashSet::new();

        if let Some((first, rest)) = rows.split_first() {
            anyhow::ensure!(
                rest.iter()
                    .all(|row| first.evidence.shares_scope(&row.evidence)),
                "invalid sandbox settlement scope"
            );
        }

        for row in rows {
            let entry = self
                .entries
                .get(&row.request_id)
                .context("unknown settlement request")?;
            anyhow::ensure!(
                self.production_instrument.is_none()
                    && self.clients.get(&entry.order.client_order_id()) == Some(&row.request_id)
                    && requests.insert(row.request_id)
                    && entry.settlement.is_none()
                    && entry.costs.is_none(),
                "invalid sandbox settlement scope"
            );
            let settlement = row.evidence.settlement(
                account,
                &entry.order,
                &self.settlement_observation(row.request_id)?,
            )?;
            entry.verify_ioc_payment(entry.ioc_total, settlement.reported_payment.amount_nanos)?;

            let venue = &entry
                .latest
                .as_ref()
                .context("missing settlement order")?
                .venue_order_id;

            for trade in row.evidence.validated_trade_ids() {
                self.check_order_trade(&entry.order, trade, venue)?;
                anyhow::ensure!(
                    trades.insert((entry.order.instrument(), trade.to_owned())),
                    "duplicate settlement trade identity"
                );
            }

            for operation in row.evidence.operation_ids() {
                anyhow::ensure!(
                    !self.settlement_operations.contains(operation) && operations.insert(operation),
                    "duplicate settlement operation identity"
                );
            }
        }
        Ok(trades)
    }

    fn validate_sandbox_reconciliation(
        &self,
        working: &[BrokerOrderObservation],
        settlements: &[SettlementRow],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.production_instrument.is_none()
                && self.unconfirmed_replacement.is_none()
                && !working.is_empty(),
            "invalid sandbox reconciliation scope"
        );
        let mut trades = self.validate_settlements(settlements)?;
        let mut requests = HashSet::new();

        for obs in working {
            let id = obs.request_id;
            let entry = self.entries.get(&id).context("unknown working request")?;
            let prior = entry.latest.as_ref().context("missing working status")?;
            anyhow::ensure!(
                requests.insert(id)
                    && self.clients.get(&entry.order.client_order_id()) == Some(&id)
                    && entry.settlement.is_none()
                    && entry.costs.is_none()
                    && obs.status == crate::orders::BrokerOrderStatus::Partial
                    && obs.observed_at == prior.observed_at
                    && crate::class_recovery::same_working_order(prior, obs)
                    && entry.order.instruction() == OrderInstruction::LimitDay
                    && matches!(
                        entry.order.family(),
                        Some(
                            InstrumentFamily::Future
                                | InstrumentFamily::Option
                                | InstrumentFamily::Bond
                                | InstrumentFamily::Currency
                        )
                    ),
                "invalid working sandbox execution"
            );
            self.validate_observation(obs, None)?;
            crate::reports::verify_execution_prefix(&entry.order, obs, &obs.stages)?;
            crate::reports::verify_execution_prefix_extension(
                &self.stages(id).context("missing working stages")?,
                &obs.stages,
            )?;

            for stage in &obs.stages {
                anyhow::ensure!(
                    trades.insert((entry.order.instrument(), stage.trade_id.clone())),
                    "duplicate sandbox execution across orders"
                );
            }
        }
        requests.extend(settlements.iter().map(|row| row.request_id));
        anyhow::ensure!(
            self.clients.values().all(|id| {
                let entry = &self.entries[id];
                entry.latest.as_ref().is_some_and(|obs| {
                    (obs.lots_executed > 0 && entry.settlement.is_none()) == requests.contains(id)
                })
            }),
            "incomplete sandbox reconciliation"
        );
        Ok(())
    }

    fn install_settlement(&mut self, row: SettlementRow) {
        let entry = &self.entries[&row.request_id];
        let venue = &entry
            .latest
            .as_ref()
            .expect("validated settlement order")
            .venue_order_id;
        self.trade_venues
            .entry(entry.order.instrument())
            .or_default()
            .extend(
                row.evidence
                    .validated_trade_ids()
                    .map(|trade| (trade.to_owned(), venue.clone())),
            );
        self.settlement_operations
            .extend(row.evidence.operation_ids().map(str::to_owned));
        self.entries
            .get_mut(&row.request_id)
            .expect("validated settlement")
            .settlement = Some(row.evidence);
    }

    // A terminal broker response may omit trades already seen on a partial fill.
    // Preserve every stage for comparison with the operation, which can supply
    // missing trades but must agree with the entire retained history.
    pub(crate) fn settlement_observation(
        &self,
        id: UUID4,
    ) -> anyhow::Result<BrokerOrderObservation> {
        self.require_consistent_executions()?;
        let mut observation = self
            .latest(id)
            .context("missing settlement observation")?
            .clone();
        anyhow::ensure!(
            observation.status.is_terminal() && observation.lots_executed > 0,
            "terminal execution required for settlement"
        );
        observation.stages = self.stages(id).context("missing settlement stages")?;
        Ok(observation)
    }

    /// All retained actual stages, including those absent from a later unary response.
    #[must_use]
    pub fn stages(&self, id: UUID4) -> Option<Vec<BrokerFillStage>> {
        self.entries.get(&id).map(|e| {
            let mut rows: Vec<_> = e.stages.values().cloned().collect();
            rows.sort_unstable_by(|a, b| {
                (a.execution_at, &a.trade_id).cmp(&(b.execution_at, &b.trade_id))
            });
            rows
        })
    }

    pub(crate) fn has_complete_execution_prefix(&self, id: UUID4) -> anyhow::Result<bool> {
        let observation = self.latest(id).context("missing retained observation")?;
        let stages = self
            .stages(id)
            .context("missing execution stage inventory")?;
        let quantity = stages.iter().try_fold(0_i64, |sum, stage| {
            sum.checked_add(stage.lots)
                .context("execution prefix quantity overflow")
        })?;
        anyhow::ensure!(
            quantity <= observation.lots_executed,
            "retained trades exceed observed execution"
        );
        Ok(quantity == observation.lots_executed)
    }

    /// Return complete cumulative execution facts even for a still-active
    /// order. Sparse unary observations are merged by the durable journal;
    /// missing trade detail is an error, not an invented fill.
    pub fn complete_execution_prefix(&self, id: UUID4) -> anyhow::Result<Vec<BrokerFillStage>> {
        self.require_consistent_executions()?;
        let entry = self
            .entries
            .get(&id)
            .context("unknown execution prefix request")?;
        let observation = entry
            .latest
            .as_ref()
            .context("missing execution prefix observation")?;
        self.verify_private_progress(&entry.order, observation)?;
        let stages = self
            .stages(id)
            .context("missing execution stage inventory")?;
        crate::reports::verify_execution_prefix(&entry.order, observation, &stages)?;
        Ok(stages)
    }

    /// Return immutable matched actual costs for an explicitly retained request.
    #[must_use]
    pub fn matched_costs(&self, request_id: UUID4) -> Option<&MatchedCosts> {
        self.entries
            .get(&request_id)
            .and_then(|entry| entry.costs.as_ref())
    }

    /// Persist matched costs before dispatch; identical re-observations are
    /// idempotent. A change requires an explicit fee-correction path.
    pub(crate) fn retain_costs(
        &mut self,
        request_id: UUID4,
        matched: MatchedCosts,
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;

        if let Some(prior) = self
            .entries
            .get(&request_id)
            .and_then(|entry| entry.costs.as_ref())
        {
            if prior == &matched {
                return Ok(());
            }
            return self.quarantine_execution_conflict(ExecutionConflictEvidence::Costs {
                request_id,
                matched,
            });
        }
        self.commit(Record::Costs {
            request_id,
            matched,
        })
    }

    // Only a valid, chronological observation of the same original broker
    // order can establish a correction candidate. A stale response or a
    // foreign alias is rejected normally, not classified as a correction.
    fn contradicts_execution(&self, obs: &BrokerOrderObservation) -> anyhow::Result<bool> {
        let entry = self
            .entries
            .get(&obs.request_id)
            .context("unknown order observation")?;
        obs.validate_retained(&entry.order)?;
        let Some(prior) = &entry.latest else {
            return Ok(false);
        };

        if obs.venue_order_id != prior.venue_order_id || obs.observed_at < prior.observed_at {
            return Ok(false);
        }

        if obs.status.is_terminal()
            && let Some(index) = self.private_order_trades.get(&obs.venue_order_id)
            && index.units > Self::private_unit_limit(&entry.order, obs)?
        {
            return Ok(true);
        }
        Ok(obs.lots_executed < prior.lots_executed
            || (prior.status.is_terminal()
                && (obs.status != prior.status || obs.lots_executed != prior.lots_executed))
            || (entry.costs.is_some() && obs.actual_commission != prior.actual_commission)
            || obs.stages.iter().any(|stage| {
                entry
                    .stages
                    .get(&stage.trade_id)
                    .is_some_and(|previous| previous != stage)
            }))
    }

    fn private_observation_is_new(
        &self,
        session: UUID4,
        stream: &str,
        ordinal: u64,
        received: UnixNanos,
    ) -> bool {
        self.private_sessions.get(&session).is_none_or(
            |(prior_stream, prior_ordinal, prior_received)| {
                prior_stream == stream && ordinal > *prior_ordinal && received >= *prior_received
            },
        )
    }

    // Only contradictions within a verified retained order are quarantined.
    // Unknown aliases, stale packets, and unrelated identities do not gain
    // authority by being recorded as a correction candidate.
    fn contradicts_private_trades(
        &self,
        batch: &PrivateTradeBatch,
        exact_time: bool,
    ) -> anyhow::Result<bool> {
        batch.validate()?;
        anyhow::ensure!(
            batch.account == self.account,
            "private trade journal scope mismatch"
        );

        if !self.private_observation_is_new(
            batch.session,
            &batch.stream_id,
            batch.ordinal,
            batch.received_at,
        ) {
            return Ok(false);
        }
        let Some(request) = self.request_for_venue(&batch.venue_order_id) else {
            return Ok(false);
        };
        let entry = self
            .entries
            .get(&request)
            .context("missing aliased order")?;
        anyhow::ensure!(
            entry.order.uid() == batch.instrument_uid
                && entry.order.side() == batch.side
                && batch
                    .trades
                    .iter()
                    .all(|trade| crate::orders::broker_timestamp_in_window(
                        trade.execution_at,
                        entry.order.prepared_at(),
                        batch.received_at
                    )),
            "private trade order identity mismatch"
        );

        if entry
            .latest
            .as_ref()
            .is_some_and(|prior| batch.received_at < prior.observed_at)
        {
            return Ok(false);
        }

        for trade in &batch.trades {
            if let Some(old) = self
                .private_trades
                .get(&(batch.instrument_uid.clone(), trade.trade_id.clone()))
                && old.venue_order_id == batch.venue_order_id
                && old.side == batch.side
                && (!old.fact.matches_execution(trade)
                    || (exact_time && old.fact.execution_at != trade.execution_at))
            {
                return Ok(true);
            }

            if let Some(stage) = entry.stages.get(&trade.trade_id)
                && (!trade.matches_stage(&entry.order, stage)?
                    || (exact_time && trade.execution_at != stage.execution_at))
            {
                return Ok(true);
            }
        }
        self.private_trades_exceed_limit(
            &batch.instrument_uid,
            &batch.venue_order_id,
            batch.side,
            &batch.trades,
            None,
        )
    }

    // A crossing sandbox limit can get the same sparse REST fill as a
    // market order. Only accept the single allocation proved by Operations,
    // with an exact fill clock, fee and venue identity. Never apply this to
    // production, partial fills or multi-stage executions.
    fn has_sandbox_limit_allocation(
        &self,
        entry: &Entry,
        observation: &BrokerOrderObservation,
        matched: &MatchedCosts,
    ) -> bool {
        use crate::orders::{BrokerOrderStatus, OrderInstruction, PriceUnit};

        let [cost] = matched.costs.as_slice() else {
            return false;
        };
        self.production_instrument.is_none()
            && (entry.order.instruction() == OrderInstruction::LimitDay
                || entry.order.is_cash_immediate_limit())
            && entry.order.price_unit() == PriceUnit::Currency
            && observation.status == BrokerOrderStatus::Filled
            && observation.lots_executed == entry.order.lots()
            && observation.order_date == Some(cost.stage.execution_at)
            && observation.actual_commission == Some(cost.commission)
            && cost.stage.lots == entry.order.lots()
            && cost.stage.trade_id == observation.venue_order_id
            && matched.operation_id == observation.venue_order_id
            && entry.stages.len() == 1
            && entry.stages.get(&cost.stage.trade_id) == Some(&cost.stage)
    }

    fn is_confirmed_operation_stream_observation(&self, state: &PrivateOrderState) -> bool {
        use crate::orders::{BrokerOrderStatus, OrderInstruction};

        let Some(request) = self.request_for_venue(&state.venue_order_id) else {
            return false;
        };
        let Some(entry) = self.entries.get(&request) else {
            return false;
        };
        let Some(latest) = &entry.latest else {
            return false;
        };
        let Some(costs) = &entry.costs else {
            return false;
        };
        let [cost] = costs.costs.as_slice() else {
            return false;
        };

        if entry.order.instruction() != OrderInstruction::Market
            && !(self.has_sandbox_limit_allocation(entry, latest, costs)
                && !state.provisional
                && (state.status != BrokerOrderStatus::New || state.completion_at.is_none())
                && state.created_at.is_some_and(|at| {
                    at >= entry.order.prepared_at()
                        && (state.status == BrokerOrderStatus::Filled
                            || at <= cost.stage.execution_at)
                }))
        {
            return false;
        }

        if state.request_id.as_deref() != Some(request.as_str())
            || state.account != self.account
            || state.matches_order(&entry.order).is_err()
            || state.validate_journal_candidate().is_err()
            || latest.status != BrokerOrderStatus::Filled
            || latest.lots_executed != entry.order.lots()
            || cost.stage.lots != entry.order.lots()
        {
            return false;
        }

        match (state.status, state.trades.as_slice()) {
            // A pre-execution acknowledgement can arrive after the REST fill.
            (BrokerOrderStatus::New, []) => {
                state.executed == 0
                    && state
                        .created_at
                        .is_some_and(|at| at <= cost.stage.execution_at)
            }
            // The sandbox Operations API can identify its single trade by the
            // order ID and truncate its timestamp to microseconds. Preserve an
            // equivalent stream fact without issuing a second fill under an alias.
            (BrokerOrderStatus::Filled, [trade]) => {
                self.matches_operation_trade_alias(entry, latest, costs, trade)
            }
            _ => false,
        }
    }

    fn matches_operation_trade_alias(
        &self,
        entry: &Entry,
        observation: &BrokerOrderObservation,
        matched: &MatchedCosts,
        trade: &PrivateTrade,
    ) -> bool {
        use crate::orders::{BrokerOrderStatus, OrderInstruction};

        let [cost] = matched.costs.as_slice() else {
            return false;
        };
        let lots = entry.order.lots();
        (entry.order.instruction() == OrderInstruction::Market
            || self.has_sandbox_limit_allocation(entry, observation, matched))
            && observation.status == BrokerOrderStatus::Filled
            && observation.lots_executed == lots
            && cost.stage.lots == lots
            && observation.stages.iter().all(|stage| stage == &cost.stage)
            && cost.stage.trade_id == observation.venue_order_id
            && matched.operation_id == observation.venue_order_id
            && trade.trade_id != cost.stage.trade_id
            && entry
                .order
                .native_units(lots)
                .is_ok_and(|units| trade.quantity == units)
            && trade.quote_nanos == cost.stage.price.amount_nanos
            && execution_time_matches(trade.execution_at, cost.stage.execution_at)
    }

    // A queued NEW can arrive after a terminal REST response but before
    // Operations supplies the single missing sandbox execution.
    pub(crate) fn sparse_sandbox_acknowledgement_review(
        &self,
    ) -> anyhow::Result<Option<ExecutionConflictReview>> {
        use crate::orders::BrokerOrderStatus;
        let Some(ExecutionConflictEvidence::PrivateState(state)) = &self.execution_conflict else {
            return Ok(None);
        };

        if self.production_instrument.is_some()
            || state.status != BrokerOrderStatus::New
            || state.provisional
            || state.completion_at.is_some()
            || state.executed != 0
            || state.cancelled != 0
            || state.left != state.requested
            || !state.trades.is_empty()
            || state.account != self.account
            || self.unconfirmed_replacement().is_some()
        {
            return Ok(None);
        }
        let Some(request) = self.request_for_venue(&state.venue_order_id) else {
            return Ok(None);
        };
        let Some(entry) = self.entries.get(&request) else {
            return Ok(None);
        };
        let Some(obs) = &entry.latest else {
            return Ok(None);
        };
        let order = &entry.order;
        if !entry.is_cash_spot()
            || !order.is_cash_immediate_limit()
            || order.direct_submission().is_none()
            || state.request_id.as_deref() != Some(request.as_str())
            || state.matches_order(order).is_err()
            || state.validate_journal_candidate().is_err()
            || obs.status != BrokerOrderStatus::Filled
            || obs.lots_executed != order.lots()
            || obs.venue_order_id != state.venue_order_id
            || state.received_at < obs.observed_at
            || !state
                .created_at
                .zip(obs.order_date)
                .is_some_and(|(created, filled)| {
                    created >= order.prepared_at() && created <= filled && filled <= obs.observed_at
                })
            || !obs
                .actual_commission
                .is_some_and(|fee| fee.amount_nanos > 0 && fee.currency == Currency::RUB())
            || !entry.stages.is_empty()
            || entry.costs.is_some()
            || self.private_states.contains_key(&state.venue_order_id)
        {
            return Ok(None);
        }
        Ok(self
            .execution_conflict_review()?
            .filter(|review| review.retained_private_trades.is_empty()))
    }

    pub(crate) fn retain_rechecked_sparse_acknowledgement(
        &mut self,
        observations: [BrokerOrderObservation; 2],
        matched: MatchedCosts,
    ) -> anyhow::Result<()> {
        self.commit(Record::RecheckedSparseAcknowledgement {
            observations: Box::new(observations),
            matched,
        })
    }

    pub(crate) fn delayed_sandbox_acknowledgement_review(
        &self,
    ) -> anyhow::Result<Option<ExecutionConflictReview>> {
        if let Some(ExecutionConflictEvidence::PrivateState(state)) =
            self.execution_conflict.as_ref()
            && self.production_instrument.is_none()
            && (self.is_confirmed_operation_stream_observation(state)
                || self.is_confirmed_limit_prefix(state))
        {
            return self.execution_conflict_review();
        }
        Ok(None)
    }

    pub(crate) fn retain_rechecked_sandbox_acknowledgement(
        &mut self,
        observations: [BrokerOrderObservation; 2],
        matched: MatchedCosts,
    ) -> anyhow::Result<()> {
        self.commit(Record::RecheckedMarketAcknowledgement {
            observations: Box::new(observations),
            matched,
        })
    }

    // NEW can already be queued while the submitter holds the journal
    // through GetOrderState. Receipt order cannot override the complete fill.
    fn is_delayed_production_acknowledgement(&self, state: &PrivateOrderState) -> bool {
        use crate::orders::{BrokerOrderStatus, OrderInstruction};
        let Some(request) = self.request_for_venue(&state.venue_order_id) else {
            return false;
        };
        let Some(entry) = self.entries.get(&request) else {
            return false;
        };
        let Some(observation) = &entry.latest else {
            return false;
        };
        self.production_scope.contains(&entry.order.instrument())
            && (entry.order.instruction() == OrderInstruction::LimitDay
                || entry.order.is_cash_immediate_limit())
            && state.account == self.account
            && !state.provisional
            && state.request_id.as_deref() == Some(request.as_str())
            && state.matches_order(&entry.order).is_ok()
            && state.validate().is_ok()
            && state.status == BrokerOrderStatus::New
            && state.executed == 0
            && state.left == state.requested
            && state.cancelled == 0
            && state.completion_at.is_none()
            && state.trades.is_empty()
            && state.received_at >= entry.order.prepared_at()
            && state.created_at.is_some()
            && state.created_at == observation.order_date
            && observation.status == BrokerOrderStatus::Filled
            && self
                .has_complete_execution_prefix(request)
                .is_ok_and(|complete| complete)
            && entry
                .stages
                .values()
                .all(|stage| Some(stage.execution_at) >= state.created_at)
    }

    // A queued NEW may precede the REST cancellation of an immediate
    // order. Preserve stream chronology without reopening the order.
    fn is_cancelled_immediate_acknowledgement(&self, state: &PrivateOrderState) -> bool {
        use crate::orders::BrokerOrderStatus;

        let Some(request) = self.request_for_venue(&state.venue_order_id) else {
            return false;
        };
        let Some(order) = self.order(request) else {
            return false;
        };
        let Some(observation) = self.latest(request) else {
            return false;
        };
        order.is_cash_immediate_limit()
            && observation.status == BrokerOrderStatus::Cancelled
            && observation.lots_executed == 0
            && state.status == BrokerOrderStatus::New
            && !state.provisional
            && state.request_id.as_deref() == Some(request.as_str())
            && state.completion_at.is_none()
            && state.trades.is_empty()
            && state
                .created_at
                .zip(observation.order_date)
                .is_some_and(|(created, date)| order.prepared_at() <= created && created <= date)
            && state.validate().is_ok()
            && state.matches_order(order).is_ok()
    }

    pub(crate) fn immediate_cancellation_review(
        &self,
    ) -> anyhow::Result<Option<ExecutionConflictReview>> {
        if let Some(ExecutionConflictEvidence::PrivateState(state)) =
            self.execution_conflict.as_ref()
            && self.is_cancelled_immediate_acknowledgement(state)
        {
            return self.execution_conflict_review();
        }
        Ok(None)
    }

    pub(crate) fn retain_rechecked_immediate_cancellation(
        &mut self,
        observations: [BrokerOrderObservation; 2],
    ) -> anyhow::Result<()> {
        self.commit(Record::RecheckedImmediateCancellation(Box::new(
            observations,
        )))
    }

    // A limit may fill or lose its remaining quantity before stream delivery.
    // Accept only an earlier lifecycle step proved by the exact terminal
    // stages and their posted costs. Never infer trades from cumulative lots.
    fn is_confirmed_limit_prefix(&self, state: &PrivateOrderState) -> bool {
        self.request_for_venue(&state.venue_order_id)
            .is_some_and(|request| self.matched_costs(request).is_some())
            && self.matches_limit_prefix(state)
    }

    // Without final costs this match only identifies a candidate for
    // independent broker verification. It must not bypass quarantine.
    pub(crate) fn pending_limit_cost_review(
        &self,
    ) -> anyhow::Result<Option<ExecutionConflictReview>> {
        let Some(ExecutionConflictEvidence::PrivateState(state)) = self.execution_conflict.as_ref()
        else {
            return Ok(None);
        };

        if !self.matches_limit_prefix(state) {
            return Ok(None);
        }
        let review = self
            .execution_conflict_review()?
            .context("missing limit conflict")?;

        if review.retained_costs.is_some() {
            return Ok(None);
        }
        crate::reports::verify_execution_prefix(
            &review.original_order,
            &review.retained_observation,
            &review.retained_stages,
        )?;
        let entry = self
            .entries
            .get(&review.request_id)
            .context("missing pending limit")?;

        for trade in &review.retained_private_trades {
            let stage = entry
                .stages
                .get(&trade.trade_id)
                .context("unmatched private limit trade")?;
            anyhow::ensure!(
                trade.matches_stage(&entry.order, stage)?,
                "private limit trade differs from retained execution"
            );
        }
        Ok(Some(review))
    }

    pub(crate) fn retain_rechecked_limit_costs(
        &mut self,
        observations: [BrokerOrderObservation; 2],
        matched: MatchedCosts,
    ) -> anyhow::Result<()> {
        self.commit(Record::RecheckedLimitCosts {
            observations: Box::new(observations),
            matched,
        })
    }

    fn matches_limit_prefix(&self, state: &PrivateOrderState) -> bool {
        use crate::orders::{BrokerOrderStatus, OrderInstruction};

        if !matches!(
            state.status,
            BrokerOrderStatus::New | BrokerOrderStatus::Partial
        ) || state.provisional
            || state.completion_at.is_some()
            || state.cancelled != 0
        {
            return false;
        }
        let Some(request) = self.request_for_venue(&state.venue_order_id) else {
            return false;
        };
        let Some(entry) = self.entries.get(&request) else {
            return false;
        };
        let Some(obs) = entry.latest.as_ref() else {
            return false;
        };

        // Single sandbox fills can use an Operations alias and a different
        // order date. Keep those on the separate allocation verification path.
        let eligible = match obs.status {
            BrokerOrderStatus::Cancelled => {
                obs.lots_executed > 0 && entry.order.instruction() != OrderInstruction::LimitFok
            }
            BrokerOrderStatus::Filled => entry.stages.len() > 1,
            _ => false,
        };

        if !eligible
            || !entry.order.is_cash_limit_submission()
            || state.request_id.as_deref() != Some(request.as_str())
            || state.created_at.is_none()
            || state.created_at != obs.order_date
            || state.validate().is_err()
            || state.matches_order(&entry.order).is_err()
            || entry
                .stages
                .values()
                .any(|stage| Some(stage.execution_at) < obs.order_date)
        {
            return false;
        }

        if state.status == BrokerOrderStatus::New {
            return state.trades.is_empty();
        }
        let mut lots = 0_i64;
        let mut seen = HashSet::with_capacity(state.trades.len());
        let mut last = UnixNanos::default();

        for trade in &state.trades {
            let Some(stage) = entry.stages.get(&trade.trade_id) else {
                return false;
            };
            let Some(total) = lots.checked_add(stage.lots) else {
                return false;
            };

            if !trade.matches_stage(&entry.order, stage).unwrap_or(false)
                || self
                    .private_trades
                    .get(&(state.instrument_uid.clone(), trade.trade_id.clone()))
                    .is_some_and(|old| {
                        old.venue_order_id != state.venue_order_id
                            || old.side != state.side
                            || !old.fact.matches_execution(trade)
                    })
            {
                return false;
            }
            seen.insert(&stage.trade_id);
            last = last.max(stage.execution_at);
            lots = total;
        }
        // Broker arrays need not be sorted. A cumulative message cannot
        // skip a strictly earlier trade, even when the totals happen to fit.
        lots == state.executed
            && lots <= obs.lots_executed
            && entry
                .stages
                .values()
                .all(|stage| stage.execution_at >= last || seen.contains(&stage.trade_id))
    }

    fn is_obsolete_private_state(&self, state: &PrivateOrderState) -> bool {
        (self.is_cancelled_immediate_acknowledgement(state)
            && self
                .request_for_venue(&state.venue_order_id)
                .and_then(|id| self.latest(id))
                .is_some_and(|observation| state.received_at <= observation.observed_at))
            || self.is_confirmed_limit_prefix(state)
            || self.is_confirmed_operation_stream_observation(state)
            || self.is_delayed_production_acknowledgement(state)
    }

    pub(crate) fn delayed_production_acknowledgement_review(
        &self,
    ) -> anyhow::Result<Option<ExecutionConflictReview>> {
        if let Some(ExecutionConflictEvidence::PrivateState(state)) =
            self.execution_conflict.as_ref()
            && self.production_instrument.is_some()
            && (self.is_delayed_production_acknowledgement(state)
                || self.is_confirmed_limit_prefix(state))
        {
            return self.execution_conflict_review();
        }
        Ok(None)
    }

    pub(crate) fn retain_rechecked_production_acknowledgement(
        &mut self,
        observations: [BrokerOrderObservation; 2],
        matched: MatchedCosts,
    ) -> anyhow::Result<()> {
        self.commit(Record::RecheckedProductionAcknowledgement {
            observations: Box::new(observations),
            matched,
        })
    }

    // A sandbox cancellation may arrive before the cancellation worker's
    // status read. The unary clock can identify a candidate for another read,
    // but only the terminal observation below can authorize a different clock.
    pub(crate) fn private_cancel_recheck(&self, state: &PrivateOrderState) -> Option<UUID4> {
        if self.production_instrument.is_some()
            || state.status != crate::orders::BrokerOrderStatus::Cancelled
            || state.account != self.account
        {
            return None;
        }
        let prior = self.private_state(&state.venue_order_id)?;
        if state.creation_matches(prior, None) {
            return None;
        }
        let request = self.request_for_venue(&state.venue_order_id)?;
        let observation = self.latest(request)?;
        if !self.has_cancel_intent(request)
            || observation.status.is_terminal()
            || observation.venue_order_id != state.venue_order_id
            || observation.lots_executed > state.executed
            || state.received_at < observation.observed_at
        {
            return None;
        }
        state.validate().ok()?;
        state.matches_order(self.order(request)?).ok()?;
        state.follows(prior, observation.order_date).ok()?;
        Some(request)
    }

    fn confirmed_private_cancellation_date(&self, state: &PrivateOrderState) -> Option<UnixNanos> {
        let request = self.request_for_venue(&state.venue_order_id)?;
        let observation = self.latest(request)?;
        // The sandbox cancellation notification may use the unary creation
        // clock. Permit the second clock only when the exact terminal order
        // and cumulative executions are already authenticated over REST.
        (state.status == crate::orders::BrokerOrderStatus::Cancelled
            && observation.status == state.status
            && observation.lots_executed == state.executed)
            .then_some(observation.order_date)
            .flatten()
    }

    fn contradicts_private_state(
        &self,
        state: &PrivateOrderState,
        exact_time: bool,
    ) -> anyhow::Result<bool> {
        state.validate()?;
        anyhow::ensure!(
            state.account == self.account,
            "private state account mismatch"
        );

        if !self.private_observation_is_new(
            state.session,
            &state.stream_id,
            state.ordinal,
            state.received_at,
        ) {
            return Ok(false);
        }

        if state.provisional {
            return Ok(false);
        }
        let Some(request) = self.request_for_venue(&state.venue_order_id) else {
            return Ok(false);
        };
        let entry = self
            .entries
            .get(&request)
            .context("missing aliased order")?;
        state.matches_order(&entry.order)?;
        let prior = entry
            .latest
            .as_ref()
            .context("missing original broker observation")?;

        if state.received_at < prior.observed_at {
            return Ok(false);
        }

        if let Some(previous) = self.private_states.get(&state.venue_order_id) {
            if state.received_at < previous.received_at
                || !state
                    .creation_matches(previous, self.confirmed_private_cancellation_date(state))
                || state.order_type != previous.order_type
                || state.time_in_force != previous.time_in_force
            {
                return Ok(false);
            }

            if state.executed < previous.executed
                || (previous.status.is_terminal()
                    && (state.status != previous.status || state.executed != previous.executed))
            {
                return Ok(true);
            }
        }

        if state.executed < prior.lots_executed
            || (prior.status.is_terminal()
                && (state.status != prior.status || state.executed != prior.lots_executed))
        {
            return Ok(true);
        }

        for trade in &state.trades {
            if let Some(old) = self
                .private_trades
                .get(&(state.instrument_uid.clone(), trade.trade_id.clone()))
                && old.venue_order_id == state.venue_order_id
                && old.side == state.side
                && (!old.fact.matches_execution(trade)
                    || (exact_time && old.fact.execution_at != trade.execution_at))
            {
                return Ok(true);
            }

            if let Some(stage) = entry.stages.get(&trade.trade_id)
                && (!trade.matches_stage(&entry.order, stage)?
                    || (exact_time && trade.execution_at != stage.execution_at))
            {
                return Ok(true);
            }
        }
        self.private_trades_exceed_limit(
            &state.instrument_uid,
            &state.venue_order_id,
            state.side,
            &state.trades,
            Some(state),
        )
    }

    fn validate_execution_conflict(
        &self,
        evidence: &ExecutionConflictEvidence,
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;

        match evidence {
            ExecutionConflictEvidence::Observation(obs) => {
                anyhow::ensure!(
                    self.contradicts_execution(obs)?,
                    "quarantined observation does not contradict retained executions"
                );
            }
            ExecutionConflictEvidence::Costs {
                request_id,
                matched,
            } => {
                let prior = self
                    .matched_costs(*request_id)
                    .context("missing original cost evidence")?;
                anyhow::ensure!(
                    prior != matched
                        && !matched.operation_id.is_empty()
                        && !matched.costs.is_empty(),
                    "invalid quarantined cost contradiction"
                );
            }
            ExecutionConflictEvidence::PrivateTrades(batch) => {
                // Preserve conflicts retained under the original exact-clock comparison.
                anyhow::ensure!(
                    self.contradicts_private_trades(batch, true)?,
                    "invalid quarantined private trade contradiction"
                );
            }
            ExecutionConflictEvidence::PrivateState(state) => {
                anyhow::ensure!(
                    self.contradicts_private_state(state, true)?,
                    "invalid quarantined private state contradiction"
                );
            }
        }
        Ok(())
    }

    fn quarantine_execution_conflict(
        &mut self,
        evidence: ExecutionConflictEvidence,
    ) -> anyhow::Result<()> {
        // If even recording the contradiction fails (including capacity
        // exhaustion), fence this owner rather than continuing admission.
        if let Err(e) = self.commit(Record::ExecutionConflict(evidence)) {
            self.poisoned = true;
            if let Ok(mut writer) = self.writer.lock() {
                writer.poisoned = true;
            }
            return Err(e).context("unable to retain execution conflict; manual recovery required");
        }
        anyhow::bail!("retained execution conflict requires explicit reconciliation")
    }

    /// Current request for each native order, in deterministic order.
    #[must_use]
    pub fn requests(&self) -> Vec<UUID4> {
        let mut ids: Vec<_> = self.clients.values().copied().collect();
        ids.sort_unstable_by_key(|id| id.to_string());
        ids
    }

    // Replacement preparation is durably recorded under the command ID
    // before any RPC. Even abandoned attempts remain in the journal.
    pub(crate) fn modify_undispatched(
        &self,
        id: ClientOrderId,
        venue: VenueOrderId,
        command_id: UUID4,
    ) -> bool {
        self.proves_not_dispatched(command_id)
            && self.unconfirmed_replacement().is_none()
            && self
                .request_for_client(id)
                .is_some_and(|request| self.request_for_venue(venue.as_str()) == Some(request))
    }

    // A replay of the same cancellation may recover the target, but a
    // command retained for a different mutation must invalidate the batch.
    pub(crate) fn validate_cancel_identity(
        &self,
        command: UUID4,
        target: UUID4,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.unavailable() && self.unconfirmed_replacement.is_none(),
            "cancellation requires journal recovery"
        );
        anyhow::ensure!(
            !self.entries.contains_key(&command)
                && self
                    .writer
                    .lock()
                    .is_ok_and(|writer| writer.check_unreserved(command).is_ok())
                && self
                    .cancellations
                    .get(&command)
                    .is_none_or(|cancel| cancel.target == target),
            "cancellation command conflicts with a retained request"
        );
        Ok(())
    }

    pub(crate) fn has_cancel_intent(&self, target: UUID4) -> bool {
        self.cancel_intent_at(target).is_some()
    }

    // The owner's journal can advance while a command waits for the lock.
    // A confirmed terminal contract only needs publication to the native cache.
    pub(crate) fn cancel_reconciliation_only(&self, target: UUID4) -> bool {
        self.has_cancel_intent(target)
            || (self.is_production_contract(target)
                && self
                    .latest(target)
                    .is_some_and(|obs| obs.status.is_terminal()))
    }

    pub(crate) fn cancel_intent_at(&self, target: UUID4) -> Option<UnixNanos> {
        self.cancelled_targets
            .get(&target)
            .map(|id| self.cancellations[id].at)
    }

    // Cancel-all can generate a per-order UUID different from the native
    // pending marker. Check the target as well as the command identity.
    pub(crate) fn cancel_undispatched(
        &self,
        id: ClientOrderId,
        venue: VenueOrderId,
        command_id: UUID4,
    ) -> bool {
        self.modify_undispatched(id, venue, command_id)
            && self.request_for_client(id).is_some_and(|target| {
                !self.has_cancel_intent(target)
                    && self.latest(target).is_some_and(|obs| {
                        !obs.status.is_terminal() && obs.venue_order_id == venue.as_str()
                    })
            })
    }

    pub(crate) fn unconfirmed_replacement(&self) -> Option<UUID4> {
        self.unconfirmed_replacement
    }

    pub(crate) fn replacement_target(&self, request_id: UUID4) -> Option<UUID4> {
        self.replacements.get(&request_id).copied()
    }

    // A replacement has a new request ID, but only the original submit
    // owns the initialization event. Links point to earlier admitted IDs.
    pub(crate) fn submission_intent(&self, mut request: UUID4) -> anyhow::Result<&PreparedOrder> {
        while let Some(previous) = self.replacement_target(request) {
            request = previous;
        }
        self.order(request).context("missing initial order intent")
    }

    pub(crate) fn admit_replace(
        &mut self,
        target: UUID4,
        order: PreparedOrder,
    ) -> anyhow::Result<()> {
        self.commit(Record::Replace { target, order })
    }

    // A generic replacement cannot change list quantity. Bind a reduction
    // to both the original list member and the current broker predecessor.
    pub(crate) fn admit_cash_list_reduction(
        &mut self,
        target: UUID4,
        order: PreparedOrder,
        list: OrderListId,
        init: UUID4,
    ) -> anyhow::Result<()> {
        self.commit(Record::ReduceCashListMember {
            target,
            order,
            list,
            init,
        })
    }

    pub(crate) fn admit_bracket_reduction(
        &mut self,
        target: UUID4,
        order: PreparedOrder,
        list: OrderListId,
        init: UUID4,
    ) -> anyhow::Result<()> {
        self.commit(Record::ReduceBracketEntry {
            target,
            order,
            list,
            init,
        })
    }

    pub(crate) fn admit_class_list_reduction(
        &mut self,
        target: UUID4,
        order: PreparedOrder,
        list: OrderListId,
        init: UUID4,
    ) -> anyhow::Result<()> {
        self.commit(Record::ReduceClassListMember {
            target,
            order,
            list,
            init,
        })
    }

    pub(crate) fn requires_derivative_admission(&self, mut target: UUID4) -> bool {
        loop {
            if self
                .entries
                .get(&target)
                .is_some_and(|entry| entry.admission.is_some())
            {
                return true;
            }
            let Some(previous) = self.replacement_target(target) else {
                return false;
            };
            target = previous;
        }
    }

    // Check new writes only. Historical journals can contain unprofiled
    // requests and must remain readable for reconciliation and cancellation.
    pub(crate) fn has_profiled_working_orders(&self) -> bool {
        self.pending()
            .into_iter()
            .any(|id| self.requires_derivative_admission(id))
    }

    // A legacy list ID alone cannot establish ownership in a shared account.
    pub(crate) fn derivative_day_owner(
        &self,
        order: &PreparedOrder,
    ) -> anyhow::Result<Option<StrategyId>> {
        let mut order = order;
        // Revisions have no new OrderSubmitted. Follow only revisions with
        // their own verified admission back to the original native event.
        while let Some(previous) = self.replacement_target(order.request_id()) {
            if self.entries[&order.request_id()].admission.is_none() {
                return Ok(None);
            }
            order = self
                .order(previous)
                .context("missing derivative predecessor")?;
        }

        if let Some(event) = order.direct_submission() {
            return Ok(Some(event.strategy_id));
        }
        let Some((list, event)) = order.list_submission() else {
            return Ok(None);
        };
        let writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        let admitted = order.instruction() == OrderInstruction::LimitDay
            && order.side() == OrderSide::Buy
            && order.short_strategy.is_none()
            && self
                .entries
                .get(&order.request_id())
                .is_some_and(|entry| entry.admission.is_some())
            && writer.lists.get(&list).is_some_and(|group| {
                group.ids[..group.dispatched].contains(&order.client_order_id())
            });
        Ok(admitted.then_some(event.strategy_id))
    }

    // ListAdmission records the original native quantities. The first Submit
    // stores only identities, and later submissions have no list_tail at all.
    fn check_derivative_list(
        &self,
        order: &PreparedOrder,
        admission: Option<&DerivativeAdmission>,
    ) -> anyhow::Result<Option<Vec<Quantity>>> {
        use crate::orders::BrokerOrderStatus;

        let Some((list, _)) = order.list_submission() else {
            return Ok(None);
        };
        let writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        let Some(group) = writer.lists.get(&list) else {
            return Ok(None);
        };
        let mut pending = group.ids.iter().skip(group.dispatched);
        anyhow::ensure!(
            pending.next() == Some(&order.client_order_id()),
            "out-of-order derivative list dispatch"
        );
        // A terminal predecessor is absent from pending(), so look it up by
        // list position. The original submit owns the policy, not a revision.
        if let Some(index) = group.dispatched.checked_sub(1) {
            let previous = self
                .request_for_client(group.ids[index])
                .context("missing prior derivative list member")?;
            let initial = self.submission_intent(previous)?;
            let prior = self.entries[&initial.request_id()].admission.as_deref();
            if prior.is_some() || admission.is_some() {
                let allowed = prior.zip(admission).is_some_and(|(prior, current)| {
                    self.latest(previous).is_some_and(|obs| {
                        matches!(
                            obs.status,
                            BrokerOrderStatus::New
                                | BrokerOrderStatus::Partial
                                | BrokerOrderStatus::Filled
                        ) && !self.has_cancel_intent(previous)
                            && current.continues_profile(prior, obs.observed_at)
                    })
                });
                anyhow::ensure!(
                    allowed,
                    anyhow::anyhow!(crate::production_risk::AdmissionDenied::Risk)
                        .context("derivative list predecessor or risk profile changed")
                );
            }
        }

        if admission.is_none() {
            return Ok(None);
        }
        let mut tail = Vec::with_capacity(pending.len());

        for id in pending {
            let member = writer
                .queued
                .get(id)
                .and_then(|row| row.direct)
                .context("missing derivative list member terms")?;
            tail.push(member.quantity);
        }
        Ok(Some(tail))
    }

    // Only the predecessor is released. Include every unfilled peer lot
    // when checking the original projection during journal replay.
    fn verify_derivative_exposure(
        &self,
        target: Option<UUID4>,
        order: &PreparedOrder,
        pending: &[UUID4],
        admission: &DerivativeAdmission,
    ) -> anyhow::Result<()> {
        let mut units = order.native_units(order.lots())?;
        let mut latest = order.prepared_at();
        let tail = if target.is_none() {
            self.check_derivative_list(order, Some(admission))?
        } else {
            None
        };

        for &id in pending {
            anyhow::ensure!(
                order.release_submission().is_none()
                    && self.submission_intent(id)?.release_submission().is_none(),
                "released derivative requires exclusive admission"
            );
            let observed = self
                .latest(id)
                .context("missing working derivative observation")?;
            latest = latest.max(observed.observed_at);

            if Some(id) == target {
                continue;
            }
            let peer = self.order(id).context("missing working derivative peer")?;
            admission.verify_working_owner(self.submission_intent(id)?)?;
            anyhow::ensure!(
                peer.instruction() == crate::orders::OrderInstruction::LimitDay
                    && order.instruction() == crate::orders::OrderInstruction::LimitDay,
                "working derivatives require DAY limits"
            );
            // Multi-contract DAY budgets project each contract separately.
            if peer.instrument() != order.instrument() {
                anyhow::ensure!(
                    matches!(
                        peer.family(),
                        Some(InstrumentFamily::Future | InstrumentFamily::Option)
                    ) && peer.side() == OrderSide::Buy
                        && order.side() == OrderSide::Buy
                        && self.derivative_day_owner(peer)?.is_some()
                        && (order.direct_submission().is_some()
                            || tail.is_some()
                            || target.is_some()),
                    "incompatible working derivative contract"
                );
                continue;
            }
            let leaves = peer
                .lots()
                .checked_sub(observed.lots_executed)
                .context("invalid derivative peer quantity")?;
            anyhow::ensure!(
                leaves > 0
                    && peer.instrument() == order.instrument()
                    && peer.terms_id() == order.terms_id()
                    && peer.side() == order.side()
                    && peer.short_strategy == order.short_strategy,
                "incompatible working derivative peer"
            );
            units = units
                .checked_add(peer.native_units(leaves)?)
                .context("working derivative quantity overflow")?;
        }
        admission.verify_working_exposure(order, units, latest, tail.as_deref())
    }

    pub(crate) fn admit_derivative_replace(
        &mut self,
        target: UUID4,
        order: PreparedOrder,
        reduction: Option<(OrderListId, UUID4)>,
        admission: DerivativeAdmission,
    ) -> anyhow::Result<()> {
        self.commit(Record::DerivativeReplace {
            target,
            order,
            reduction,
            admission: Box::new(admission),
        })
    }

    pub(crate) fn admit_class_replace(
        &mut self,
        target: UUID4,
        order: PreparedOrder,
    ) -> anyhow::Result<()> {
        if self
            .pending()
            .iter()
            .any(|id| self.latest(*id).is_some_and(|obs| obs.lots_executed > 0))
        {
            return self.commit(Record::ReplaceWithPartialPeers { target, order });
        }
        self.admit_replace(target, order)
    }

    pub(crate) fn confirm_replace(&mut self, request_id: UUID4) -> anyhow::Result<()> {
        self.commit(Record::ConfirmReplace { request_id })
    }

    pub(crate) fn abandon_replace(&mut self, request_id: UUID4) -> anyhow::Result<()> {
        self.commit(Record::AbandonReplace { request_id })
    }

    /// Find a retained request by client order ID.
    #[must_use]
    pub fn request_for_client(&self, id: ClientOrderId) -> Option<UUID4> {
        self.clients.get(&id).copied()
    }

    // A native status probe can queue behind a replacement. Only follow
    // venue IDs on the confirmed predecessor chain for this client order.
    pub(crate) fn current_query_request(
        &self,
        client: ClientOrderId,
        venue: Option<VenueOrderId>,
    ) -> anyhow::Result<UUID4> {
        anyhow::ensure!(
            self.unconfirmed_replacement.is_none(),
            "unresolved replacement"
        );
        let current = self
            .request_for_client(client)
            .context("unknown query client order")?;

        if let Some(venue) = venue {
            let target = self
                .request_for_venue(venue.as_str())
                .context("unknown query venue")?;
            let mut cursor = current;
            while cursor != target {
                cursor = self
                    .replacement_target(cursor)
                    .context("query venue outside replacement chain")?;
            }
        }
        Ok(current)
    }

    /// Find a retained request by observed venue alias.
    #[must_use]
    pub fn request_for_venue(&self, id: &str) -> Option<UUID4> {
        self.aliases.get(id).copied()
    }

    /// Retain a validated private observation before any downstream use.
    /// Unknown venue order aliases remain unresolved evidence.
    pub fn observe_private(&mut self, batch: PrivateTradeBatch) -> anyhow::Result<()> {
        self.require_consistent_executions()?;

        if self.contradicts_private_trades(&batch, false)? {
            return self
                .quarantine_execution_conflict(ExecutionConflictEvidence::PrivateTrades(batch));
        }
        self.commit(Record::PrivateTrades(batch))
    }

    /// Retain private cumulative state without granting an alias or trading readiness.
    pub fn observe_private_state(&mut self, state: PrivateOrderState) -> anyhow::Result<()> {
        self.require_consistent_executions()?;

        if !self.is_obsolete_private_state(&state)
            && self.contradicts_private_state(&state, false)?
        {
            return self
                .quarantine_execution_conflict(ExecutionConflictEvidence::PrivateState(state));
        }
        self.commit(Record::PrivateState(state))
    }

    /// Latest retained private state for a venue order, including unresolved orders.
    #[must_use]
    pub fn private_state(&self, venue: &str) -> Option<&PrivateOrderState> {
        self.private_states.get(venue)
    }

    /// Return genuine private trade facts matching the retained order identity.
    /// No currency conversion or commission is inferred.
    pub fn private_trades_for(&self, id: UUID4) -> anyhow::Result<Vec<PrivateTrade>> {
        let entry = self.entries.get(&id).context("unknown original request")?;
        let obs = entry
            .latest
            .as_ref()
            .context("missing broker order alias")?;
        let mut result = Vec::new();

        for (uid, trade) in self.private_trades_at(&obs.venue_order_id) {
            trade.check_order(uid, &entry.order)?;
            result.push(trade.fact.clone());
        }
        result.sort_unstable_by(|a, b| {
            (a.execution_at, &a.trade_id).cmp(&(b.execution_at, &b.trade_id))
        });
        Ok(result)
    }

    /// Persist a scoped normalized private financial observation.
    pub(crate) fn observe_financial(
        &mut self,
        observation: FinancialObservation,
    ) -> anyhow::Result<()> {
        self.commit(Record::PrivateFinancial(observation))
    }

    /// Require first data from both current sessions, not merely ACKs. This
    /// does not prove that all wallet and holding updates are reflected in REST.
    pub(crate) fn verify_financial_membership(
        &self,
        positions: UUID4,
        portfolio: UUID4,
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;
        anyhow::ensure!(
            positions != portfolio
                && self.financial_initial.contains(&positions)
                && self
                    .financial_latest
                    .get(&portfolio)
                    .is_some_and(|o| matches!(&o.payload, FinancialPayload::Portfolio { .. })),
            "current private financial inventory unavailable"
        );
        Ok(())
    }

    /// Compare materialized private rows against a fresh, independently checked
    /// REST cut. The caller is responsible for stream liveness and pending reads.
    pub(crate) fn verify_financial_inventory(
        &self,
        positions: UUID4,
        portfolio: UUID4,
        rest: &crate::accounts::AccountObservation,
    ) -> anyhow::Result<()> {
        self.verify_financial_membership(positions, portfolio)?;
        anyhow::ensure!(
            rest.account == self.account,
            "financial REST scope mismatch"
        );
        let inventory = self
            .financial_inventory
            .get(&positions)
            .context("private inventory missing")?;
        let latest = self
            .financial_latest
            .get(&portfolio)
            .context("private portfolio missing")?;
        inventory.verify(rest, &latest.payload)
    }

    /// Compare broker financial observations during recovery, including
    /// order-blocked components. This does not authorize new submissions.
    pub(crate) fn verify_financial_recovery_inventory(
        &self,
        positions: UUID4,
        portfolio: UUID4,
        rest: &crate::accounts::AccountObservation,
    ) -> anyhow::Result<()> {
        self.verify_financial_membership(positions, portfolio)?;
        anyhow::ensure!(
            rest.account == self.account,
            "financial REST recovery scope mismatch"
        );
        let inventory = self
            .financial_inventory
            .get(&positions)
            .context("private inventory missing")?;
        let latest = self
            .financial_latest
            .get(&portfolio)
            .context("private portfolio missing")?;
        inventory.verify_recovery(rest, &latest.payload)
    }

    /// Reject unresolved external private orders and trades before new admission.
    /// Observation alone never authorizes automatic adoption of an external order.
    pub(crate) fn verify_private_inventory(&self) -> anyhow::Result<()> {
        self.verify_private_inventory_inner(false, None)
    }

    /// Check refreshed retained orders, including active partial executions.
    /// This does not grant order admission or settle unknown commissions.
    pub(crate) fn verify_private_recovery_inventory(&self) -> anyhow::Result<()> {
        self.verify_private_inventory_inner(true, None)
    }

    // Only the active DAY reader may supply broker evidence for a lost
    // acknowledgement or an active partial fill. This evidence is read-only.
    pub(crate) fn verify_active_derivative_inventory(
        &self,
        recovered: &HashMap<UUID4, BrokerOrderObservation>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.unconfirmed_replacement.is_none(),
            "unresolved replacement"
        );

        for (id, obs) in recovered {
            let order = self.order(*id).context("unknown active request")?;
            anyhow::ensure!(
                obs.request_id == *id
                    && (self.latest(*id).is_none() || obs.lots_executed > 0)
                    && obs.order_date.is_some()
                    && !obs.status.is_terminal()
                    && order.listing.is_some()
                    && order.instruction() == OrderInstruction::LimitDay
                    && matches!(
                        order.family(),
                        Some(InstrumentFamily::Future | InstrumentFamily::Option)
                    ),
                "invalid recovered derivative acknowledgement"
            );
            self.validate_listed_order(obs)?;
            self.verify_contract_stream(order, obs)?;
        }
        self.verify_private_inventory_inner(true, Some(recovered))
    }

    fn verify_contract_stream(
        &self,
        order: &PreparedOrder,
        obs: &BrokerOrderObservation,
    ) -> anyhow::Result<()> {
        self.verify_production_stream(order, obs, &obs.stages)
    }

    // Only an independently repeated active snapshot, a verified contract
    // ledger or complete spot executions with matched costs qualify here.
    // A stream beginning mid-order may cover a subset of that history.
    fn verify_production_stream(
        &self,
        order: &PreparedOrder,
        obs: &BrokerOrderObservation,
        stages: &[BrokerFillStage],
    ) -> anyhow::Result<()> {
        crate::reports::verify_execution_prefix(order, obs, stages)?;
        crate::reports::verify_execution_prefix_extension(
            &self
                .stages(obs.request_id)
                .context("missing retained production stages")?,
            stages,
        )?;

        if let Some(state) = self.private_state(&obs.venue_order_id) {
            state.matches_order(order)?;
            anyhow::ensure!(
                state.executed <= obs.lots_executed
                    && state.created_at.is_none_or(|at| Some(at) == obs.order_date)
                    && (!state.status.is_terminal()
                        || (state.status == obs.status && state.executed == obs.lots_executed)),
                "private production state differs from broker recovery"
            );
        }

        if self.private_order_trades.contains_key(&obs.venue_order_id) {
            let stages: HashMap<_, _> = stages
                .iter()
                .map(|stage| (&stage.trade_id, stage))
                .collect();

            for (uid, trade) in self.private_trades_at(&obs.venue_order_id) {
                trade.check_order(uid, order)?;
                let stage = stages
                    .get(&trade.fact.trade_id)
                    .context("recovered production omits a private execution")?;
                anyhow::ensure!(
                    trade.fact.matches_stage(order, stage)?,
                    "private production trade differs from broker recovery"
                );
            }
        }
        Ok(())
    }

    // Before reporting a complete account snapshot, resolve every private
    // venue order. Working executions may still be awaiting settlement.
    pub(crate) fn verify_private_ownership(&self) -> anyhow::Result<()> {
        self.verify_private_bindings(&HashSet::new())
    }

    fn verify_private_bindings(&self, temporary: &HashSet<&str>) -> anyhow::Result<()> {
        self.require_consistent_executions()?;
        let bound = |venue: &str| self.aliases.contains_key(venue) || temporary.contains(venue);
        anyhow::ensure!(
            self.private_states.keys().all(|venue| bound(venue)),
            "unresolved private order inventory"
        );
        anyhow::ensure!(
            self.private_trades
                .values()
                .all(|trade| bound(&trade.venue_order_id)),
            "unresolved private trade inventory"
        );
        Ok(())
    }

    fn verify_private_inventory_inner(
        &self,
        allow_partial: bool,
        recovered: Option<&HashMap<UUID4, BrokerOrderObservation>>,
    ) -> anyhow::Result<()> {
        let mut temporary = HashSet::new();

        for obs in recovered.into_iter().flat_map(|orders| orders.values()) {
            anyhow::ensure!(
                temporary.insert(obs.venue_order_id.as_str()),
                "duplicate recovered venue order"
            );
        }
        self.verify_private_bindings(&temporary)?;

        for (id, entry) in &self.entries {
            if self.abandoned_replacements.contains(id) {
                continue;
            }
            // The active reader verified these orders against a complete,
            // independently repeated broker snapshot and private evidence.
            if recovered.is_some_and(|orders| orders.contains_key(id)) {
                continue;
            }
            let obs = entry
                .latest
                .as_ref()
                .context("unknown retained order outcome")?;

            if entry.contract_execution.is_some() && (allow_partial || obs.status.is_terminal()) {
                anyhow::ensure!(
                    self.is_production_contract(*id)
                        && obs.lots_executed > 0
                        && obs.status.is_terminal() == entry.costs.is_some(),
                    "invalid retained contract ledger"
                );
                self.verify_contract_stream(&entry.order, obs)?;
                continue;
            }

            if self.production_instrument.is_some()
                && entry.is_cash_spot()
                && let Some(costs) = &entry.costs
                && self.private_order_trades.contains_key(&obs.venue_order_id)
            {
                Self::verify_cost_coverage(entry, obs, costs)?;
                let stages = self.stages(*id).context("missing retained spot stages")?;
                self.verify_production_stream(&entry.order, obs, &stages)?;
                continue;
            }

            if let Some(state) = self.private_states.get(&obs.venue_order_id) {
                state.matches_order(&entry.order)?;
                anyhow::ensure!(
                    !state.status.is_terminal()
                        || (state.status == obs.status && state.executed == obs.lots_executed),
                    "private terminal status conflicts with recovered order"
                );
            }
            let trades = self.private_trades_for(*id)?;
            if allow_partial && !obs.status.is_terminal() {
                let stages = self.complete_execution_prefix(*id)?;

                if !trades.is_empty() {
                    crate::reports::verify_private_stage_coverage(&entry.order, &stages, &trades)?;
                }
                continue;
            }

            if !trades.is_empty() {
                let costs = entry
                    .costs
                    .as_ref()
                    .context("private trades lack matched costs")?;

                if let [trade] = trades.as_slice()
                    && self.matches_operation_trade_alias(entry, obs, costs, trade)
                {
                    continue;
                }
                anyhow::ensure!(
                    trades.len() == costs.costs.len(),
                    "incomplete retained private trade coverage"
                );
                let mut by_id: HashMap<_, _> = costs
                    .costs
                    .iter()
                    .map(|cost| (&cost.stage.trade_id, &cost.stage))
                    .collect();

                for trade in &trades {
                    let stage = by_id
                        .remove(&trade.trade_id)
                        .context("unmatched private trade")?;
                    anyhow::ensure!(
                        trade.matches_stage(&entry.order, stage)?,
                        "private trade differs from retained actual cost stage"
                    );
                }
            }
        }
        Ok(())
    }

    /// Original submissions with no valid terminal observation, including unknown outcomes.
    #[must_use]
    pub fn pending(&self) -> Vec<UUID4> {
        let mut result: Vec<_> = self
            .entries
            .iter()
            .filter_map(|(id, e)| {
                (!self.abandoned_replacements.contains(id)
                    && e.latest.as_ref().is_none_or(|o| !o.status.is_terminal()))
                .then_some(*id)
            })
            .collect();
        result.sort_unstable_by_key(|id| id.to_string());
        result
    }

    /// Recheck the whole group even during journal replay. The pending
    /// replacement is recorded only after the original inventory passes.
    pub(crate) fn verify_working_limits(&self, pending: &[UUID4]) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.unconfirmed_replacement.is_none(),
            "concurrent cash admission unavailable"
        );
        let mut instruments = HashMap::new();
        let mut uids = HashSet::new();

        for &id in pending {
            let intent = self.order(id).context("missing working order intent")?;
            let initial = self.submission_intent(id)?;
            let obs = self.latest(id).context("unknown working order outcome")?;
            self.verify_private_progress(intent, obs)?;
            anyhow::ensure!(
                obs.status == crate::orders::BrokerOrderStatus::New
                    && obs.lots_executed == 0
                    && obs
                        .actual_commission
                        .is_none_or(|fee| fee.amount_nanos == 0)
                    && self
                        .private_state(&obs.venue_order_id)
                        .is_none_or(|state| state.status == obs.status && state.executed == 0)
                    && !self.has_cancel_intent(id)
                    && intent.instruction() == crate::orders::OrderInstruction::LimitDay
                    && initial.release_submission().is_none()
                    && initial.bracket_submission.is_none(),
                "working orders must be independent unfilled DAY limits"
            );

            if let Some(peer) = instruments.insert(intent.instrument(), intent) {
                self.verify_cash_peer(peer, intent)?;
            } else {
                anyhow::ensure!(
                    uids.insert(intent.uid()),
                    "working orders alias one broker UID"
                );
            }
        }
        Ok(())
    }

    // Per-order broker and client IDs remain authoritative even when a
    // cash account holds several limits on the same security.
    pub(crate) fn verify_cash_peer(
        &self,
        peer: &PreparedOrder,
        next: &PreparedOrder,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.rest_spot_baseline.is_some()
                && peer.production_bond_nominal().is_none()
                && next.production_bond_nominal().is_none()
                && peer.instrument() == next.instrument()
                && peer.uid() == next.uid()
                && peer.side() == next.side()
                && peer.short_strategy == next.short_strategy
                && peer.native_units(1)? == next.native_units(1)?
                && peer.request_id() != next.request_id()
                && peer.client_order_id() != next.client_order_id()
                && [peer, next].iter().all(|order| order.instruction()
                    == crate::orders::OrderInstruction::LimitDay
                    && order.reduction.is_none()
                    && order.release_submission().is_none()
                    && order.bracket_submission.is_none()
                    && (self.replacement_target(order.request_id()).is_none()
                        || self
                            .submission_intent(order.request_id())
                            .is_ok_and(|initial| initial.bracket_submission.is_none()
                                && initial.release_submission().is_none()))),
            "incompatible working cash orders on the same instrument"
        );
        Ok(())
    }

    // Different contracts share the wallet, never the projected unit count.
    // The target must still be unfilled. A partial peer keeps its full
    // execution prefix and reserves the remaining quantity.
    pub(crate) fn verify_derivative_replacement_group(
        &self,
        target: UUID4,
        revised: &PreparedOrder,
    ) -> anyhow::Result<()> {
        let pending = self.pending();
        let original = self
            .order(target)
            .context("missing derivative replacement target")?;
        let strategy = self
            .derivative_day_owner(original)?
            .context("missing derivative replacement owner")?;
        anyhow::ensure!(
            self.production_instrument.is_none()
                && self.rest_spot_baseline.is_some()
                && pending.contains(&target)
                && pending.len() < crate::automatic_recovery::MAX_PENDING_ORDERS
                && revised.side() == OrderSide::Buy
                && revised.short_strategy.is_none()
                && revised.lots() <= original.lots()
                && revised.terms_id() == original.terms_id(),
            "invalid shared derivative replacement"
        );
        revised.validate_replacement(original)?;
        self.verify_working_limits(&[target])?;

        for id in pending {
            self.verify_class_peer(id)?;
            let peer = self.order(id).context("missing working derivative peer")?;
            anyhow::ensure!(
                matches!(
                    peer.family(),
                    Some(InstrumentFamily::Future | InstrumentFamily::Option)
                ) && peer.side() == OrderSide::Buy
                    && peer.short_strategy.is_none()
                    && self.derivative_day_owner(peer)? == Some(strategy)
                    && (peer.instrument() == revised.instrument()) == (peer.uid() == revised.uid()),
                "incompatible derivative replacement peer"
            );

            if id == target {
                continue;
            }

            if peer.instrument() == revised.instrument() {
                self.verify_cash_peer(peer, revised)?;
                anyhow::ensure!(
                    peer.terms_id() == revised.terms_id(),
                    "derivative peer terms changed"
                );
            }
            self.verify_class_peer_observation(id)?;
        }
        Ok(())
    }

    fn verify_class_peer_observation(&self, id: UUID4) -> anyhow::Result<()> {
        let observation = self.latest(id).context("missing class peer status")?;

        if observation.status == crate::orders::BrokerOrderStatus::Partial {
            anyhow::ensure!(
                self.private_state(&observation.venue_order_id).is_none(),
                "unexpected private class peer state"
            );
            self.complete_execution_prefix(id)?;
        } else {
            self.verify_working_limits(&[id])?;
        }
        Ok(())
    }

    pub(crate) fn verify_class_replacement(
        &self,
        target: UUID4,
        revised: &PreparedOrder,
    ) -> anyhow::Result<()> {
        let pending = self.pending();
        anyhow::ensure!(
            self.rest_spot_baseline.is_some()
                && pending.len() > 1
                && pending.len() < crate::automatic_recovery::MAX_PENDING_ORDERS
                && pending.contains(&target)
                && revised.production_bond_nominal().is_none(),
            "invalid sandbox class replacement group"
        );
        let original = self
            .order(target)
            .context("missing class replacement target")?;
        revised.validate_replacement(original)?;

        self.verify_working_limits(&[target])?;
        self.verify_class_peer(target)?;

        for id in pending {
            if id == target {
                continue;
            }
            self.verify_class_peer(id)?;
            let peer = self.order(id).context("missing class replacement peer")?;
            self.verify_cash_peer(peer, revised)?;
            self.verify_class_peer_observation(id)?;
            anyhow::ensure!(
                peer.terms_id() == revised.terms_id(),
                "incompatible class replacement peer"
            );
        }
        Ok(())
    }

    pub(crate) fn is_profiled_contract_release(&self, order: &PreparedOrder) -> bool {
        // The admission verifies the release shape and netting target on
        // both append and replay. A bare submission is never sufficient.
        order.is_derivative_release() && self.requires_derivative_admission(order.request_id())
    }

    // A released purchase can reserve the account in isolation. It never
    // authorizes another order, a list continuation or a replacement.
    pub(crate) fn verify_class_reservation(&self, id: UUID4) -> anyhow::Result<()> {
        let intent = self.order(id).context("missing class peer")?;
        anyhow::ensure!(
            self.production_instrument.is_none()
                && self.unconfirmed_replacement.is_none()
                && !self.has_cancel_intent(id)
                && intent.instruction() == crate::orders::OrderInstruction::LimitDay
                && (intent.release_submission().is_none()
                    || self.pending() == [id] && self.is_profiled_contract_release(intent))
                && intent.reduction.is_none(),
            "invalid sandbox DAY reservation"
        );
        Ok(())
    }

    pub(crate) fn verify_class_peer(&self, id: UUID4) -> anyhow::Result<()> {
        self.verify_class_reservation(id)?;
        anyhow::ensure!(
            self.submission_intent(id)?.release_submission().is_none(),
            "class peer is not an independent sandbox DAY limit"
        );
        Ok(())
    }

    pub(crate) fn active_execution_venues(&self) -> anyhow::Result<HashSet<VenueOrderId>> {
        self.pending()
            .into_iter()
            .map(|request| {
                let observation = self
                    .latest(request)
                    .context("unknown retained order outcome")?;
                Ok(VenueOrderId::new_checked(&observation.venue_order_id)?)
            })
            .collect()
    }

    fn verify_cost_coverage(
        entry: &Entry,
        observation: &BrokerOrderObservation,
        matched: &MatchedCosts,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            observation.status.is_terminal()
                && observation.lots_executed > 0
                && !matched.operation_id.is_empty(),
            "terminal cost evidence required"
        );
        anyhow::ensure!(
            matched.bond_cash.is_some() == entry.order.production_bond_nominal().is_some(),
            "retained cost evidence has an invalid bond cash scope"
        );

        if entry.order.is_production_delivery() {
            matched.verify_delivery_costs(observation)?;
        }

        if let Some(bond) = matched.bond_cash {
            bond.dirty()?;
            let clean = matched.costs.iter().try_fold(0_i128, |sum, cost| {
                let amount = cost
                    .stage
                    .price
                    .amount_nanos
                    .checked_mul(i128::from(entry.order.native_units(cost.stage.lots)?))
                    .context("retained bond clean amount overflow")?;
                sum.checked_add(amount)
                    .context("retained bond clean amount overflow")
            })?;
            anyhow::ensure!(
                clean == bond.clean_nanos,
                "bond cash disagrees with retained stages"
            );
        }
        let actual = observation
            .actual_commission
            .context("actual commission unavailable")?;
        anyhow::ensure!(
            matched.costs.len() == entry.stages.len(),
            "incomplete cost stage coverage"
        );
        let mut seen = HashSet::new();
        let mut sum = 0_i128;
        let mut lots = 0_i64;

        for cost in &matched.costs {
            anyhow::ensure!(
                seen.insert(&cost.stage.trade_id)
                    && entry.stages.get(&cost.stage.trade_id) == Some(&cost.stage)
                    && cost.commission.currency == actual.currency,
                "cost stage identity mismatch"
            );
            sum = sum
                .checked_add(cost.commission.amount_nanos)
                .context("cost overflow")?;
            lots = lots.checked_add(cost.stage.lots).context("lot overflow")?;
        }
        anyhow::ensure!(
            sum == actual.amount_nanos && lots == observation.lots_executed,
            "cost totals mismatch"
        );
        Ok(())
    }

    // A quarantined account can still cancel a known working order. Check
    // the same execution evidence without advancing the disputed history.
    pub(crate) fn validate_cancel_observation(
        &self,
        obs: &BrokerOrderObservation,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.unavailable() && self.unconfirmed_replacement.is_none(),
            "cancellation requires journal recovery"
        );
        let prior = self
            .latest(obs.request_id)
            .context("missing retained cancel target")?;
        anyhow::ensure!(
            !prior.status.is_terminal() && obs.observed_at > prior.observed_at,
            "cancel requires a fresh observation of a working order"
        );
        self.validate_observation(obs, None)
    }

    // A list can be the first sighting of an accepted request. Validate
    // against durable evidence without installing the list as an acknowledgement.
    pub(crate) fn validate_listed_order(&self, obs: &BrokerOrderObservation) -> anyhow::Result<()> {
        self.validate_observation(obs, None)
    }

    pub(crate) fn local_contracts(&self) -> LocalContracts {
        self.local_contracts.clone()
    }

    pub(crate) fn is_production_contract(&self, id: UUID4) -> bool {
        self.production_instrument.is_some()
            && matches!(
                self.order(id).and_then(PreparedOrder::family),
                Some(InstrumentFamily::Future | InstrumentFamily::Option)
            )
    }

    // A restart may resume one purchase followed by any number of settled
    // reductions. Only a DAY entry can carry cancellation authority.
    pub(crate) fn verify_long_only_history(
        &self,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        trader: TraderId,
        item: &VerifiedInstrument,
    ) -> anyhow::Result<bool> {
        self.verify_cycle_history(risk, trader, item, 1)
    }

    pub(crate) fn has_protective_exit(&self) -> bool {
        self.entries.values().any(|entry| {
            entry
                .admission
                .as_deref()
                .is_some_and(|proof| proof.protective_exit)
        })
    }

    pub(crate) fn verify_trigger_history(
        &self,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        trader: TraderId,
        item: &VerifiedInstrument,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(
            self.has_protective_exit(),
            "missing original protective exit authority"
        );
        self.verify_entry_history(risk, trader, item, 1, true)
    }

    pub(crate) fn purchase_count(&self) -> usize {
        self.entries
            .values()
            .filter(|entry| entry.order.side() == OrderSide::Buy)
            .count()
    }

    pub(crate) fn verify_cycle_history(
        &self,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        trader: TraderId,
        item: &VerifiedInstrument,
        max_entries: u32,
    ) -> anyhow::Result<bool> {
        self.verify_entry_history(risk, trader, item, max_entries, false)
    }

    fn verify_entry_history(
        &self,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        trader: TraderId,
        item: &VerifiedInstrument,
        max_entries: u32,
        paired: bool,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(
            self.day_group().is_none(),
            "DAY purchase group cannot become a cycle"
        );
        anyhow::ensure!(
            self.purchase_count() <= max_entries as usize,
            "contract entry limit exceeded"
        );
        let requests = self.production_contract_requests()?;
        let mut day = false;

        for (index, request) in requests.into_iter().enumerate() {
            let entry = &self.entries[&request];
            let order = &entry.order;
            let event = order
                .contract_submission()
                .filter(|_| {
                    if paired {
                        order.release_submission().is_some()
                    } else {
                        order.side() == OrderSide::Sell || order.release_submission().is_none()
                    }
                })
                .context("missing native submission")?;
            anyhow::ensure!(
                self.production_instrument == Some(order.instrument())
                    && event.trader_id == trader
                    && order.matches_listing(item)
                    && if order.side() == OrderSide::Buy {
                        (index == 0)
                            == entry
                                .admission
                                .as_deref()
                                .is_some_and(|proof| proof.reopening().is_none())
                    } else {
                        order.side() == OrderSide::Sell
                            && order.reduction.is_some()
                            && order.is_derivative_ioc()
                    },
                "unexpected long-only contract history"
            );
            entry
                .admission
                .as_deref()
                .context("missing contract admission")?
                .verify_profile(order, risk)?;
            day |= order.instruction() == OrderInstruction::LimitDay;
        }
        Ok(day)
    }

    pub(crate) fn verify_contract_cancellation(
        &self,
        target: UUID4,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;
        anyhow::ensure!(
            self.is_production_contract(target),
            "expected a local production contract"
        );
        let entry = &self.entries[&target];
        entry
            .admission
            .as_deref()
            .context("missing contract cancellation authority")?
            .verify_cancellation(&entry.order, risk, at)
    }

    // Only the execution factory can recover an admission that never reached
    // DerivativeSubmit. An offline preview must not consume this evidence.
    pub(crate) fn prepare_contract_recovery(
        &self,
        client: ClientId,
        trader: TraderId,
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<()> {
        let receipts = self.undispatched_queue()?;
        if receipts.is_empty() {
            return Ok(());
        }
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        let mut pending = None;

        for row in receipts {
            row.check_contract_receipt()?;
            let item = instruments
                .iter()
                .find(|item| item.manifest.mapping.instrument == row.instrument)
                .context("missing interrupted contract listing")?;
            anyhow::ensure!(
                row.client == client
                    && row.trader == trader
                    && self.production_scope.contains(&row.instrument)
                    && self
                        .rest_spot_baseline()
                        .is_some_and(|opening| opening.contract_postings.is_some())
                    && row
                        .direct
                        .is_some_and(|terms| terms.family == item.manifest.family)
                    && row.listing.as_deref() == Some(&AdmissionListing::capture(item))
                    && row.option_multiplier
                        == item
                            .manifest
                            .expected_underlying_units
                            .filter(|_| item.manifest.family == InstrumentFamily::Option),
                "interrupted contract owner or listing changed"
            );

            if !writer.interrupted.contains(&row.command) {
                anyhow::ensure!(
                    pending.replace(row.command).is_none(),
                    "multiple interrupted contract admissions"
                );
            }
        }
        writer.recovering_contract = pending;
        Ok(())
    }

    pub(crate) fn contract_queue_resolved(&self, allow_recovery: bool) -> anyhow::Result<bool> {
        let writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        Ok(writer.queued.values().all(|row| {
            writer.interrupted.contains(&row.command)
                || allow_recovery && writer.recovering_contract == Some(row.command)
        }))
    }

    // A definite pre-dispatch failure has the same durable outcome as a
    // restart before dispatch. The writer also rejects already submitted IDs.
    pub(crate) fn deny_contract_purchase(&mut self, cmd: &SubmitOrder) -> anyhow::Result<()> {
        self.commit(Record::InterruptedContract {
            id: cmd.client_order_id,
            command: cmd.command_id,
            init: cmd.order_init.event_id,
        })
    }

    pub(crate) fn fence_interrupted_contract(&self) -> anyhow::Result<()> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;

        if let Some(command) = writer.recovering_contract {
            let row = writer
                .queued
                .values()
                .find(|row| row.command == command)
                .context("lost interrupted contract receipt")?;
            let record = Record::InterruptedContract {
                id: row.id,
                command,
                init: row.init,
            };
            writer.append(&record)?;
        }
        Ok(())
    }

    pub(crate) fn production_contract_requests(&self) -> anyhow::Result<Vec<UUID4>> {
        anyhow::ensure!(
            self.contract_queue_resolved(true)?,
            "unresolved production contract receipt"
        );
        self.ordered_contracts()
    }

    pub(crate) fn ordered_contracts(&self) -> anyhow::Result<Vec<UUID4>> {
        self.require_consistent_executions()?;
        let mut ids = self.requests();
        anyhow::ensure!(!ids.is_empty(), "expected one retained production contract");
        anyhow::ensure!(
            ids.iter()
                .all(|id| self.is_production_contract(*id) && self.entries[id].admission.is_some())
                && !self.has_pending_list_members()?,
            "unresolved or mixed production contract scope"
        );
        ids.sort_unstable_by_key(|id| self.entries[id].sequence);
        Ok(ids)
    }

    pub(crate) fn production_contract_request(&self) -> anyhow::Result<UUID4> {
        let [id] = self.production_contract_requests()?[..] else {
            anyhow::bail!("expected one retained production contract");
        };
        Ok(id)
    }

    pub(crate) fn verify_contract_charge(
        &self,
        id: UUID4,
        previous: Option<UUID4>,
        total: i128,
        fee: i128,
    ) -> anyhow::Result<()> {
        let entry = self.entries.get(&id).context("missing working contract")?;
        let prior = previous
            .map(|request| {
                let peer = self
                    .entries
                    .get(&request)
                    .context("missing preceding contract")?;
                anyhow::ensure!(
                    peer.sequence.checked_add(1) == Some(entry.sequence),
                    "working reserve predecessor changed"
                );
                peer.admission
                    .as_deref()
                    .context("missing preceding contract admission")
            })
            .transpose()?;
        anyhow::ensure!(
            prior.is_some() || entry.sequence == 0,
            "missing reserve predecessor"
        );
        entry
            .admission
            .as_deref()
            .context("missing working contract admission")?
            .verify_working_charge(total, fee, prior)
    }

    // A canceled or rejected order releases only its own incremental
    // charge. Keep it in the sequence when deriving the next charge.
    pub(crate) fn verify_day_wallet(
        &self,
        requests: &[UUID4],
        balance: AccountBalance,
    ) -> anyhow::Result<()> {
        use crate::orders::BrokerOrderStatus;

        anyhow::ensure!(
            requests == self.ordered_contracts()?,
            "incomplete DAY reserve inventory"
        );
        let start = requests
            .iter()
            .rposition(|id| {
                self.entries[id]
                    .admission
                    .as_deref()
                    .is_some_and(|proof| proof.reopening().is_some())
            })
            .unwrap_or(0);
        let mut previous = None;
        let mut released = rust_decimal::Decimal::ZERO;

        for id in &requests[start..] {
            let entry = &self.entries[id];
            let state = entry
                .latest
                .as_ref()
                .context("missing working DAY status")?;
            let proof = entry
                .admission
                .as_deref()
                .context("missing DAY admission")?;
            anyhow::ensure!(
                entry.order.side() == OrderSide::Buy && state.lots_executed == 0,
                "DAY reserve requires unfilled purchases"
            );
            let charge = proof.day_reserve(previous)?;

            match state.status {
                BrokerOrderStatus::New => {}
                BrokerOrderStatus::Cancelled | BrokerOrderStatus::Rejected => {
                    released = released
                        .checked_add(charge)
                        .context("DAY release overflow")?;
                }
                _ => anyhow::bail!("unexpected unfilled DAY status"),
            }
            previous = Some(proof);
        }
        previous
            .context("missing working DAY purchase")?
            .verify_day_wallet(balance, released)
    }

    pub(crate) fn verify_working_contract_charge(
        &self,
        total: i128,
        fee: i128,
    ) -> anyhow::Result<()> {
        self.verify_contract_charge(self.production_contract_request()?, None, total, fee)
    }

    fn verify_production_reduction(
        &self,
        order: &PreparedOrder,
        admission: &DerivativeAdmission,
    ) -> anyhow::Result<()> {
        let row = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?
            .queued
            .get(&order.client_order_id())
            .cloned()
            .context("missing sale receipt")?;
        row.check_contract_receipt()?;
        let origin = row
            .reduction
            .as_ref()
            .context("missing purchase references")?;
        let requests = self.ordered_contracts()?;
        let held =
            self.purchase_holdings(&requests, row.trader, row.strategy, order.prepared_at())?;
        anyhow::ensure!(
            origin.ts_event <= order.prepared_at()
                && origin.ts_init <= order.prepared_at()
                && requests
                    .iter()
                    .all(|id| self.entries[id].order.prepared_at() < order.prepared_at()),
            "contract sale predates its position"
        );

        for id in &origin.purchases {
            let purchase = self
                .entries
                .get(id)
                .and_then(|entry| entry.admission.as_deref())
                .context("missing original contract purchase admission")?;
            admission.verify_reduction_source(purchase)?;
        }

        let units = held
            .units
            .get(&order.instrument())
            .context("no settled contracts to sell")?;
        admission.verify_production_reduction(order, *units, row.option_multiplier)
    }

    fn verify_production_purchase(
        &self,
        order: &PreparedOrder,
        admission: &DerivativeAdmission,
    ) -> anyhow::Result<()> {
        let opening = self
            .rest_spot_baseline()
            .context("missing production derivative opening")?;
        anyhow::ensure!(
            self.production_scope.contains(&order.instrument())
                && (!self.entries.is_empty()
                    || self.production_instrument == Some(order.instrument()))
                && order.side() == OrderSide::Buy,
            "purchase outside production contract scope"
        );

        if order.release_submission().is_some() {
            anyhow::ensure!(
                self.entries.is_empty()
                    && self.production_scope.len() == 1
                    && admission.day_group.is_none()
                    && admission.reopening().is_none()
                    && order.contract_submission().is_some(),
                "unexpected production contract release"
            );
        }

        if let Some(group) = &admission.day_group {
            crate::production_risk::DayGroup::check_limit(group.max_orders)?;
            anyhow::ensure!(
                self.entries.is_empty()
                    && self.production_scope.len() == 1
                    && order.instruction() == OrderInstruction::LimitDay
                    && admission.reopening().is_none()
                    && group.risk.profile.limits.contains_key(&order.instrument()),
                "invalid first DAY admission"
            );
            admission.verify_profile(order, &group.risk)?;
        }

        if let Some(group) = self.day_group() {
            anyhow::ensure!(
                self.entries.len() < group.max_orders as usize && admission.reopening().is_none(),
                "DAY purchase limit reached"
            );
            admission.verify_profile(order, &group.risk)?;
        }
        let multiplier = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?
            .queued
            .get(&order.client_order_id())
            .and_then(|receipt| receipt.option_multiplier);

        if let Some((prior, history)) = admission.reopening() {
            anyhow::ensure!(
                !self.has_protective_exit(),
                "conditional purchase cannot be repeated"
            );
            let event = order
                .direct_submission()
                .context("missing reopening submission")?;
            anyhow::ensure!(
                prior == self.ordered_contracts()?,
                "reopening request sequence changed"
            );
            let held =
                self.purchase_holdings(prior, event.trader_id, event.strategy_id, history.as_of)?;
            anyhow::ensure!(
                !prior.is_empty()
                    && held.units.is_empty()
                    && self.production_instrument == Some(order.instrument())
                    && prior.iter().all(|id| {
                        let entry = &self.entries[id];
                        entry.order.prepared_at() < order.prepared_at()
                            && entry.order.instrument() == order.instrument()
                            && entry.order.uid() == order.uid()
                            && entry.order.family() == order.family()
                            && entry.admission.as_deref().is_some_and(|peer| {
                                admission.continues_profile(peer, history.as_of)
                            })
                    }),
                "reopening differs from settled contract history"
            );
            self.verify_settled_contracts(history, &held.units)?;
            return admission.verify_production_opening(order, history, None, multiplier);
        }

        if self.entries.is_empty() {
            return admission.verify_production_opening(order, opening, None, multiplier);
        }

        self.verify_day_purchase(order, admission, multiplier)
    }

    fn verify_day_purchase(
        &self,
        order: &PreparedOrder,
        admission: &DerivativeAdmission,
        multiplier: Option<rust_decimal::Decimal>,
    ) -> anyhow::Result<()> {
        let opening = self
            .rest_spot_baseline()
            .context("missing working DAY opening")?;
        // A NEW observation can outlive a cancel intent or a private
        // execution. Neither is authority for another purchase.
        let requests = self.ordered_contracts()?;
        self.verify_working_limits(&requests)?;
        let mut previous = None;

        for id in requests {
            let entry = &self.entries[&id];
            let peer = entry
                .admission
                .as_deref()
                .context("missing working contract admission")?;
            admission.verify_day_peer(peer, order.instrument())?;
            anyhow::ensure!(
                entry.order.direct_submission().map(|event| event.trader_id)
                    == order.direct_submission().map(|event| event.trader_id),
                "expected DAY purchases for one trader"
            );

            if entry.order.instrument() == order.instrument() {
                self.verify_cash_peer(&entry.order, order)?;
                anyhow::ensure!(
                    entry.order.family() == order.family(),
                    "working contract family changed"
                );
            }
            previous = Some(peer);
        }
        admission.verify_production_opening(order, opening, previous, multiplier)
    }

    fn contract_settlement(
        &self,
        history: &ReconciledSpotHistory,
    ) -> anyhow::Result<(BrokerOrderObservation, MatchedCosts)> {
        let (obs, matched) = self.contract_progress(history, None)?;
        Ok((obs, matched.context("missing terminal contract costs")?))
    }

    pub(crate) fn verify_partial_contract(
        &self,
        history: &ReconciledSpotHistory,
        listed: &BrokerOrderObservation,
    ) -> anyhow::Result<()> {
        self.contract_progress(history, Some(listed))?;
        Ok(())
    }

    fn contract_progress(
        &self,
        history: &ReconciledSpotHistory,
        working: Option<&BrokerOrderObservation>,
    ) -> anyhow::Result<(BrokerOrderObservation, Option<MatchedCosts>)> {
        let id = self.production_contract_request()?;
        let later = self.contract_extension(history)?;
        anyhow::ensure!(later.len() == 1, "expected one local contract execution");
        let (obs, matched) = self.contract_trade(history, &later, id, None, working)?;
        anyhow::ensure!(
            self.private_states
                .keys()
                .all(|venue| venue == &obs.venue_order_id)
                && self
                    .private_trades
                    .values()
                    .all(|trade| trade.venue_order_id == obs.venue_order_id),
            "foreign private contract executions"
        );
        Ok((obs, matched))
    }

    // A standalone preview may price a fresh opening only after the journal
    // and the subsequent broker cut both confirm a flat account.
    pub(crate) fn verify_day_preview(
        &self,
        order: &PreparedOrder,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        funding: crate::production_risk::DerivativeFunding,
        end: UnixNanos,
        multiplier: Option<rust_decimal::Decimal>,
    ) -> anyhow::Result<DerivativeAdmission> {
        let proof = DerivativeAdmission::new(risk, order, funding, end)?;
        self.verify_derivative_exposure(None, order, &self.pending(), &proof)?;
        self.verify_day_purchase(order, &proof, multiplier)?;
        Ok(proof)
    }

    pub(crate) fn price_working_day(
        &self,
        requests: &[UUID4],
        risk: &crate::production_risk::ProductionDerivativeRisk,
        quote: &crate::provider::DerivativeOrderPreview,
        balance: AccountBalance,
    ) -> anyhow::Result<crate::production_risk::DerivativeFunding> {
        if let Some(group) = self.day_group() {
            anyhow::ensure!(
                &group.risk == risk && requests.len() < group.max_orders as usize,
                "DAY limit reached or risk policy changed"
            );
        }
        self.verify_day_wallet(requests, balance)?;
        self.verify_working_limits(requests)?;
        let mut prior = None;
        let mut units = 0_i64;

        for id in requests {
            let entry = &self.entries[id];
            let proof = entry
                .admission
                .as_deref()
                .context("missing working DAY admission")?;
            proof.verify_profile(&entry.order, risk)?;
            if entry.order.instrument() == quote.instrument_id {
                units = units
                    .checked_add(entry.order.native_units(entry.order.lots())?)
                    .context("working DAY lots overflow")?;
            }
            prior = Some(proof);
        }
        anyhow::ensure!(
            quote.position_units == units
                && quote.account_id
                    == crate::tbank::Environment::Production.account_id(self.account())?,
            "working DAY position or account changed"
        );
        prior
            .context("missing working DAY predecessor")?
            .extend_day_reserve(risk, quote, balance)
    }

    pub(crate) fn working_day_preview(
        &self,
        cmd: &SubmitOrder,
    ) -> anyhow::Result<(Vec<UUID4>, HashMap<InstrumentId, i64>)> {
        self.check_preview_identity(cmd, None)?;
        anyhow::ensure!(
            self.contract_queue_resolved(false)?,
            "unresolved DAY command"
        );
        self.working_day_orders(cmd)
    }

    pub(crate) fn working_day_orders(
        &self,
        cmd: &SubmitOrder,
    ) -> anyhow::Result<(Vec<UUID4>, HashMap<InstrumentId, i64>)> {
        anyhow::ensure!(
            self.production_scope().contains(&cmd.instrument_id)
                && cmd.order_init.order_side == OrderSide::Buy
                && cmd.ts_init >= cmd.order_init.ts_init
                && cmd.ts_init >= cmd.order_init.ts_event
                && PreparedOrder::check_command(
                    cmd,
                    cmd.instrument_id,
                    crate::class_recovery::clock()
                )? == OrderInstruction::LimitDay,
            "expected one standalone DAY purchase in the production scope"
        );
        self.working_day_inventory(cmd, self.ordered_contracts()?)
    }

    pub(crate) fn sandbox_day_preview(
        &self,
        cmd: &SubmitOrder,
        risk: &crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<(Vec<UUID4>, HashMap<InstrumentId, i64>)> {
        self.check_preview_identity(cmd, None)?;
        let requests = self.pending();
        anyhow::ensure!(
            self.production_instrument.is_none()
                && self.contract_queue_resolved(false)?
                && !self.has_pending_list_members()?
                && cmd.order_init.order_side == OrderSide::Buy
                && PreparedOrder::check_command(
                    cmd,
                    cmd.instrument_id,
                    crate::class_recovery::clock()
                )? == OrderInstruction::LimitDay,
            "expected one sandbox DAY purchase"
        );

        for &id in &requests {
            self.verify_class_peer(id)?;
            let entry = &self.entries[&id];
            entry
                .admission
                .as_deref()
                .context("missing sandbox DAY admission")?
                .verify_profile(&entry.order, risk)?;
        }
        self.working_day_inventory(cmd, requests)
    }

    fn working_day_inventory(
        &self,
        cmd: &SubmitOrder,
        requests: Vec<UUID4>,
    ) -> anyhow::Result<(Vec<UUID4>, HashMap<InstrumentId, i64>)> {
        self.verify_working_limits(&requests)?;
        let mut working = HashMap::new();
        let at = cmd.order_init.ts_init.min(cmd.order_init.ts_event);

        for id in &requests {
            let entry = &self.entries[id];
            let order = &entry.order;
            let event = order
                .direct_submission()
                .context("missing working DAY submission")?;
            let saved = entry
                .latest
                .as_ref()
                .context("missing working DAY observation")?;
            anyhow::ensure!(
                event.trader_id == cmd.trader_id
                    && event.strategy_id == cmd.strategy_id
                    && order.side() == OrderSide::Buy
                    && saved.observed_at <= at
                    && entry
                        .admission
                        .as_deref()
                        .is_some_and(|proof| proof.reopening().is_none()),
                "expected unchanged unfilled DAY purchases for the same owner"
            );
            let units = working.entry(order.instrument()).or_insert(0_i64);
            *units = units
                .checked_add(order.native_units(order.lots())?)
                .context("working DAY quantity overflow")?;
        }
        Ok((requests, working))
    }

    pub(crate) fn check_flat_contract_preview(&self, cmd: &SubmitOrder) -> anyhow::Result<()> {
        self.check_preview_identity(cmd, None)?;
        anyhow::ensure!(
            self.contract_queue_resolved(false)?,
            "unresolved contract admission"
        );
        self.check_flat_purchase(cmd)
    }

    fn check_flat_purchase(&self, cmd: &SubmitOrder) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.has_protective_exit(),
            "conditional purchase cannot be repeated"
        );
        anyhow::ensure!(
            self.production_instrument == Some(cmd.instrument_id)
                && cmd.order_init.order_side == OrderSide::Buy
                && cmd.ts_init >= cmd.order_init.ts_init
                && cmd.ts_init >= cmd.order_init.ts_event
                && matches!(
                    PreparedOrder::check_command(
                        cmd,
                        cmd.instrument_id,
                        crate::class_recovery::clock()
                    )?,
                    OrderInstruction::LimitIoc | OrderInstruction::LimitDay
                ),
            "expected one standalone contract opening preview"
        );
        let at = cmd.order_init.ts_init.min(cmd.order_init.ts_event);
        let held = self.purchase_holdings(
            &self.ordered_contracts()?,
            cmd.trader_id,
            cmd.strategy_id,
            at,
        )?;
        anyhow::ensure!(held.units.is_empty(), "local contracts have not closed");
        Ok(())
    }

    // A canceled remainder never contributes to the quantity available to sell.
    // Reject the whole batch before pricing if any purchase is still unsettled.
    pub(crate) fn settled_contract_units(
        &self,
        batch: &crate::provider::DerivativeBatch<'_>,
        admitted: Option<(ClientId, &VerifiedInstrument)>,
    ) -> anyhow::Result<HashMap<InstrumentId, i64>> {
        let commands = batch.reduction_commands()?;
        if let Some((client, item)) = admitted {
            let [cmd] = commands else {
                anyhow::bail!("expected a standalone contract sale");
            };
            self.check_contract_command(client, cmd, item)?;
        } else {
            anyhow::ensure!(self.contract_queue_resolved(false)?, "unresolved reduction");
        }
        let first = &commands[0].order_init;
        let at = commands
            .iter()
            .map(|cmd| cmd.order_init.ts_init.min(cmd.order_init.ts_event))
            .min()
            .context("missing reduction time")?;
        let held = self.purchase_holdings(
            &self.ordered_contracts()?,
            first.trader_id,
            first.strategy_id,
            at,
        )?;

        for cmd in commands {
            let init = &cmd.order_init;
            let units = held
                .units
                .get(&init.instrument_id)
                .context("no local contract holding")?;
            anyhow::ensure!(
                init.quantity.as_decimal() <= (*units).into(),
                "sale exceeds settled contract holding"
            );
        }
        Ok(held.units)
    }

    fn purchase_holdings(
        &self,
        requests: &[UUID4],
        trader: TraderId,
        strategy: StrategyId,
        at: UnixNanos,
    ) -> anyhow::Result<ContractHoldings> {
        self.verify_private_recovery_inventory()?;
        anyhow::ensure!(self.pending().is_empty(), "unresolved contract purchase");
        let mut held = ContractHoldings::default();

        for &id in requests {
            let entry = &self.entries[&id];
            let source = entry
                .order
                .contract_submission()
                .filter(|_| {
                    entry.order.side() == OrderSide::Sell
                        || entry.order.release_submission().is_none()
                        || entry
                            .admission
                            .as_deref()
                            .is_some_and(|proof| proof.protective_exit)
                })
                .context("missing contract owner")?;
            let state = entry.latest.as_ref().context("missing purchase state")?;
            anyhow::ensure!(
                state.status.is_terminal()
                    && trader == source.trader_id
                    && strategy == source.strategy_id
                    && at >= state.observed_at,
                "unsettled, foreign or later contract purchase"
            );

            if state.lots_executed > 0 {
                anyhow::ensure!(
                    entry.costs.is_some() && entry.contract_execution.is_some(),
                    "missing settled contract costs"
                );
                held.apply(
                    entry.order.instrument(),
                    id,
                    entry.order.side(),
                    entry.order.native_units(state.lots_executed)?,
                )?;
            }
        }
        Ok(held)
    }

    fn reduction_sources(&self, row: &QueueReceipt, at: UnixNanos) -> anyhow::Result<Vec<UUID4>> {
        let requests = self.production_contract_requests()?;
        anyhow::ensure!(
            !self.has_protective_exit() || row.trigger.is_some(),
            "direct exit after conditional purchase"
        );
        // The netting ID can survive a round trip. A release must never
        // move a protective order onto a later position.
        let at = row.trigger.as_ref().map_or(at, |trigger| {
            at.min(trigger.original.ts_init)
                .min(trigger.original.ts_event)
        });
        let held = self.purchase_holdings(&requests, row.trader, row.strategy, at)?;
        let units = held
            .units
            .get(&row.instrument)
            .context("no settled contract to reduce")?;
        let listing = row
            .listing
            .as_deref()
            .context("missing reduction listing")?;
        let direct = row.direct.context("missing reduction terms")?;
        let lot = rust_decimal::Decimal::from(listing.mapping.lot_size);
        anyhow::ensure!(
            lot > rust_decimal::Decimal::ZERO
                && direct.quantity.as_decimal() % lot == rust_decimal::Decimal::ZERO
                && direct.quantity.as_decimal() <= (*units).into(),
            "invalid reduction lot or quantity"
        );
        let sources = held
            .purchases
            .get(&row.instrument)
            .context("missing opening purchases")?;

        for id in sources {
            let entry = &self.entries[id];
            anyhow::ensure!(
                listing.matches(&entry.order) && entry.order.family() == Some(direct.family),
                "reduction contract differs from settled purchase"
            );
        }
        Ok(sources.clone())
    }

    pub(crate) fn verify_settled_contracts(
        &self,
        history: &ReconciledSpotHistory,
        held: &HashMap<InstrumentId, i64>,
    ) -> anyhow::Result<Vec<UUID4>> {
        history.verify_contract_payments()?;
        let mut later = self.contract_extension(history)?;
        let mut previous = None;

        let requests = self.ordered_contracts()?;
        for &id in &requests {
            let entry = &self.entries[&id];
            let state = entry.latest.as_ref().context("missing purchase state")?;
            if state.lots_executed > 0 {
                let (mut current, costs) =
                    self.contract_trade(history, &later, id, previous, None)?;
                anyhow::ensure!(
                    current.observed_at >= state.observed_at,
                    "stale purchase evidence"
                );
                current.observed_at = state.observed_at;
                anyhow::ensure!(
                    &current == state
                        && costs.is_some()
                        && later.remove(&VenueOrderId::from(current.venue_order_id.as_str())),
                    "settled purchase changed"
                );
            }
            previous = entry.admission.as_deref();
        }
        anyhow::ensure!(
            later.is_empty()
                && history.positions.len() == held.len()
                && held
                    .iter()
                    .all(|(id, units)| history.positions.get(id) == Some(&(*units).into())),
            "contract inventory differs from settled purchases"
        );
        Ok(requests)
    }

    fn contract_extension(
        &self,
        history: &ReconciledSpotHistory,
    ) -> anyhow::Result<HashSet<VenueOrderId>> {
        let opening = self
            .rest_spot_baseline()
            .context("missing contract opening")?;
        self.verify_spot_income(history)?;
        history.validate_opening_orders()?;
        history.verify_opening_income()?;
        opening.observer_new_orders(history)
    }

    fn contract_trade(
        &self,
        history: &ReconciledSpotHistory,
        later: &HashSet<VenueOrderId>,
        id: UUID4,
        previous: Option<&DerivativeAdmission>,
        working: Option<&BrokerOrderObservation>,
    ) -> anyhow::Result<(BrokerOrderObservation, Option<MatchedCosts>)> {
        let entry = &self.entries[&id];
        let (obs, matched) = history.local_contract_execution(
            later,
            &entry.order,
            entry
                .admission
                .as_deref()
                .context("missing derivative admission")?,
            previous,
            working,
        )?;

        if let Some(listed) = working {
            listed.validate_retained(&entry.order)?;
        }

        if let Some(prior) = &entry.latest {
            // With unchanged volume the broker can cancel the remainder,
            // but cannot replace the posted premium or fee operation.
            if prior.status == crate::orders::BrokerOrderStatus::Partial
                && prior.lots_executed == obs.lots_executed
            {
                let retained = entry
                    .contract_execution
                    .as_deref()
                    .context("missing partial contract ledger")?;
                anyhow::ensure!(
                    history
                        .executions
                        .iter()
                        .any(|row| retained.matches_opening(row, false)),
                    "partial contract execution evidence changed"
                );
            }
        }
        self.validate_observation(&obs, None)?;
        self.verify_contract_stream(&entry.order, &obs)?;

        if entry.costs.is_some() {
            anyhow::ensure!(
                entry.costs == matched
                    && entry
                        .contract_execution
                        .as_deref()
                        .is_some_and(|prior| history.executions.contains(prior)),
                "settled contract evidence changed"
            );
        }
        crate::reports::order_report(self.report_account()?, &entry.order, &obs)?;
        Ok((obs, matched))
    }

    // Replay the whole operation ledger once. Every post-opening execution
    // must resolve to one retained request, including previously settled rows.
    pub(crate) fn contract_group_progress(
        &self,
        history: &ReconciledSpotHistory,
        active: &[BrokerOrderObservation],
        mut unfilled: HashMap<UUID4, (serde_json::Value, UnixNanos)>,
    ) -> anyhow::Result<Vec<ContractProgress>> {
        let requests = self.production_contract_requests()?;
        let later = self.contract_extension(history)?;
        let mut listed: HashMap<_, _> = active.iter().map(|row| (row.request_id, row)).collect();
        anyhow::ensure!(
            requests.len() > 1 && listed.len() == active.len(),
            "invalid contract group inventory"
        );
        let mut progress = Vec::with_capacity(requests.len());
        let mut previous = None;
        let mut venues = HashSet::new();
        let mut trades = 0;

        for id in requests {
            let entry = &self.entries[&id];
            let working = listed.remove(&id);
            if let Some(row) = working {
                row.validate_retained(&entry.order)?;
            }
            let (mut obs, costs, evidence) = if let Some((mut raw, at)) = unfilled.remove(&id) {
                Self::retain_contract_fields(&mut raw)?;
                let state =
                    BrokerOrderObservation::decode_unfilled_contract(&entry.order, &raw, at)?;
                self.validate_observation(&state, None)?;
                self.verify_contract_stream(&entry.order, &state)?;
                anyhow::ensure!(
                    if state.status.is_terminal() {
                        working.is_none()
                    } else {
                        working.is_some_and(|row| {
                            crate::class_recovery::same_working_order(&state, row)
                        })
                    },
                    "unfilled contract disagrees with active inventory"
                );
                (state, None, Some(raw))
            } else {
                let (state, costs) = self.contract_trade(history, &later, id, previous, working)?;
                let account = self.report_account()?;
                if let Some(costs) = &costs {
                    crate::reports::fill_reports(account, &entry.order, &state, costs)?;
                } else {
                    crate::reports::partial_contract_facts(account, &entry.order, &state)?;
                }
                trades += 1;
                (state, costs, None)
            };
            anyhow::ensure!(
                venues.insert(obs.venue_order_id.clone()),
                "duplicate contract venue"
            );

            if let Some(prior) = &entry.latest {
                let at = obs.observed_at;
                obs.observed_at = prior.observed_at;
                if &obs != prior {
                    obs.observed_at = at;
                }
            }
            progress.push(ContractProgress {
                observation: obs,
                costs,
                unfilled: evidence,
            });
            previous = entry.admission.as_deref();
        }
        anyhow::ensure!(
            listed.is_empty()
                && unfilled.is_empty()
                && trades == later.len()
                && self
                    .private_states
                    .keys()
                    .all(|venue| venues.contains(venue))
                && self
                    .private_trades
                    .values()
                    .all(|trade| venues.contains(&trade.venue_order_id)),
            "unowned contract execution or order"
        );
        Ok(progress)
    }

    pub(crate) fn retain_contract_group(
        &mut self,
        history: ReconciledSpotHistory,
        active: Vec<BrokerOrderObservation>,
        progress: Vec<ContractProgress>,
    ) -> anyhow::Result<()> {
        let changed = progress
            .iter()
            .any(|row| self.latest(row.observation.request_id) != Some(&row.observation));
        let record = Record::ProductionContractGroup {
            history: Box::new(history),
            active,
            progress,
        };

        if changed {
            self.commit(record)
        } else {
            self.validate(&record)
        }
    }

    pub(crate) fn contract_group_facts(&self, id: UUID4) -> anyhow::Result<Vec<ExecutionFillFact>> {
        let entry = self.entries.get(&id).context("unknown group order")?;
        let obs = entry.latest.as_ref().context("missing group state")?;
        if obs.lots_executed == 0 {
            return Ok(Vec::new());
        }

        if let Some(costs) = &entry.costs {
            return Ok(crate::reports::fill_reports(
                self.report_account()?,
                &entry.order,
                obs,
                costs,
            )?
            .iter()
            .map(crate::class_recovery::fact)
            .collect());
        }
        self.partial_contract_facts(id)
    }

    pub(crate) fn retain_partial_contract(
        &mut self,
        history: ReconciledSpotHistory,
        listed: &BrokerOrderObservation,
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        let (observation, _) = self.contract_progress(&history, Some(listed))?;
        let id = observation.request_id;
        self.commit(Record::PartialProductionContract {
            observation,
            listed: Box::new(listed.clone()),
            history: Box::new(history),
        })?;
        self.partial_contract_facts(id)
    }

    fn partial_contract_facts(&self, id: UUID4) -> anyhow::Result<Vec<ExecutionFillFact>> {
        anyhow::ensure!(
            self.production_contract_requests()?.contains(&id),
            "unexpected contract request"
        );
        let entry = &self.entries[&id];
        let obs = entry
            .latest
            .as_ref()
            .context("missing contract observation")?;
        crate::reports::partial_contract_facts(self.report_account()?, &entry.order, obs)
    }

    pub(crate) fn retain_contract_execution(
        &mut self,
        history: ReconciledSpotHistory,
    ) -> anyhow::Result<Vec<FillReport>> {
        let (mut observation, matched) = self.contract_settlement(&history)?;
        let entry = &self.entries[&observation.request_id];
        if entry.costs.is_some() {
            let prior = entry
                .contract_execution
                .as_deref()
                .context("missing settled contract execution")?;
            observation.observed_at = entry
                .terminal_at
                .context("missing first terminal timestamp")?;
            anyhow::ensure!(
                history.executions.contains(prior)
                    && entry.latest.as_ref() == Some(&observation)
                    && entry.costs.as_ref() == Some(&matched),
                "settled contract evidence changed"
            );
            return crate::reports::fill_reports(
                self.report_account()?,
                &entry.order,
                &observation,
                &matched,
            );
        }
        let fills = crate::reports::fill_reports(
            self.report_account()?,
            &entry.order,
            &observation,
            &matched,
        )?;
        self.commit(Record::SettledProductionContract {
            observation,
            matched: Box::new(matched),
            history: Box::new(history),
        })?;
        Ok(fills)
    }

    // An order without trades is absent from the operations ledger. A
    // fresh price requires separate confirmation of its terminal outcome.
    pub(crate) fn verify_unfilled_contract(
        &self,
        id: UUID4,
        mut evidence: serde_json::Value,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        let prior = self.latest(id).context("missing contract outcome")?;
        anyhow::ensure!(
            self.is_production_contract(id)
                && prior.status.is_terminal()
                && prior.lots_executed == 0
                && prior.observed_at <= at,
            "expected a terminal unfilled contract and fresh evidence"
        );
        Self::retain_contract_fields(&mut evidence)?;
        let order = self.order(id).context("missing contract request")?;
        let mut current = BrokerOrderObservation::decode_unfilled_contract(order, &evidence, at)?;
        current.observed_at = prior.observed_at;
        anyhow::ensure!(&current == prior, "unfilled contract outcome changed");
        Ok(())
    }

    pub(crate) fn observe_unfilled_contract(
        &mut self,
        id: UUID4,
        mut evidence: serde_json::Value,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        Self::retain_contract_fields(&mut evidence)?;
        let order = self.order(id).context("unknown contract request")?;
        let observation = BrokerOrderObservation::decode_unfilled_contract(order, &evidence, at)?;
        self.require_consistent_executions()?;

        if self.contradicts_execution(&observation)? {
            return self.quarantine_execution_conflict(ExecutionConflictEvidence::Observation(
                observation,
            ));
        }
        self.commit(Record::UnfilledProductionContract {
            observation,
            evidence,
        })
    }

    fn retain_contract_fields(evidence: &mut serde_json::Value) -> anyhow::Result<()> {
        // Keep only the fields needed to repeat the broker checks on restart.
        evidence
            .as_object_mut()
            .context("missing contract state")?
            .retain(|key, _| {
                matches!(
                    key.as_str(),
                    "orderRequestId"
                        | "orderId"
                        | "instrumentUid"
                        | "accountId"
                        | "direction"
                        | "orderType"
                        | "timeInForce"
                        | "orderDate"
                        | "lotsRequested"
                        | "lotsExecuted"
                        | "executionReportStatus"
                        | "priceType"
                        | "initialSecurityPrice"
                        | "stages"
                        | "executedOrderPrice"
                        | "executedCommission"
                        | "serviceCommission"
                )
            });
        Ok(())
    }

    pub(crate) fn cancellation_date(&self, id: UUID4) -> Option<UnixNanos> {
        self.entries.get(&id)?.cancellation_date
    }

    fn validate_bond_cancellation(
        &self,
        obs: &BrokerOrderObservation,
        operation: &serde_json::Value,
    ) -> anyhow::Result<()> {
        use crate::orders::{BrokerOrderStatus, PriceUnit};

        self.require_consistent_executions()?;
        let id = obs.request_id;
        let entry = self.entries.get(&id).context("unknown cancellation")?;
        let prior = entry
            .latest
            .as_ref()
            .context("missing prior cancellation")?;
        let intent = self
            .cancel_intent_at(id)
            .context("missing local cancellation")?;
        let terminal = entry.terminal_at.context("missing terminal receipt")?;
        let placed = entry.working_date.context("missing working placement")?;
        let posted = obs.order_date.context("missing cancellation posting")?;
        let order = &entry.order;
        anyhow::ensure!(
            self.production_instrument.is_none()
                && order.instruction() == OrderInstruction::LimitDay
                && order.price_unit() == PriceUnit::Points
                && !order.has_futures_tick()
                && order
                    .family()
                    .is_none_or(|family| family == InstrumentFamily::Bond)
                && prior.status == BrokerOrderStatus::Cancelled
                && prior.order_date == Some(placed)
                && placed < intent
                && intent <= terminal
                && intent <= posted
                && posted <= prior.observed_at
                && posted.as_u64().abs_diff(terminal.as_u64())
                    <= crate::orders::MAX_BROKER_CLOCK_LAG_NS
                && entry.cancellation_date.is_none_or(|date| date == posted)
                && obs.lots_executed == 0
                && obs.stages.is_empty()
                && entry.stages.is_empty()
                && entry.costs.is_none()
                && obs
                    .actual_commission
                    .is_some_and(|fee| fee.amount_nanos == 0 && fee.currency == Currency::RUB())
                && obs.observed_at >= prior.observed_at,
            ClientConnectionIssue::BrokerOrderDateChanged
        );
        let mut placement = obs.clone();
        placement.order_date = Some(placed);
        placement.observed_at = prior.observed_at;
        anyhow::ensure!(
            &placement == prior
                && crate::accounts::spot::cancellation_date_matches(
                    order,
                    obs,
                    std::slice::from_ref(operation)
                )?
                && (operation["commission"]
                    == serde_json::json!({"currency":"","units":"0","nano":0})
                    || crate::live_instruments::money(&operation["commission"], Currency::RUB())?
                        .is_zero())
                && operation.get("tradesInfo").is_none()
                && operation["childOperations"]
                    .as_array()
                    .is_some_and(Vec::is_empty),
            "sandbox cancellation evidence differs from retained order"
        );
        self.verify_private_progress(order, obs)?;
        placement.observed_at = obs.observed_at;
        self.validate_observation(&placement, None)
    }

    pub(crate) fn retain_bond_cancellation(
        &mut self,
        observation: BrokerOrderObservation,
        operation: serde_json::Value,
    ) -> anyhow::Result<BrokerOrderObservation> {
        let id = observation.request_id;
        if self.cancellation_date(id).is_some() {
            self.validate_bond_cancellation(&observation, &operation)?;
            let prior = self
                .entries
                .get_mut(&id)
                .and_then(|entry| entry.latest.as_mut())
                .context("missing confirmed cancellation")?;
            prior.observed_at = observation.observed_at;
            return Ok(prior.clone());
        }
        self.commit(Record::SandboxBondCancellation {
            observation: Box::new(observation),
            operation: Box::new(operation),
        })?;
        self.latest(id)
            .cloned()
            .context("missing confirmed cancellation")
    }

    fn validate_observation(
        &self,
        obs: &BrokerOrderObservation,
        total: Option<i128>,
    ) -> anyhow::Result<()> {
        let entry = self
            .entries
            .get(&obs.request_id)
            .context("unknown order observation")?;
        anyhow::ensure!(
            !self.abandoned_replacements.contains(&obs.request_id),
            "abandoned replace appeared at broker"
        );
        obs.validate_retained(&entry.order)?;

        if let Some(cancel) = self.cancelled_targets.get(&obs.request_id)
            && let Some(progress) = &self.cancellations[cancel].progress
        {
            let mut probe = progress.clone();
            align_cancel_probe(&mut probe, obs);
            obs.follows(&probe)?;
            crate::reports::verify_execution_prefix_extension(&probe.stages, &obs.stages)?;
            anyhow::ensure!(
                obs.order_date == probe.order_date
                    && (obs.lots_executed > probe.lots_executed
                        || probe.actual_commission.is_none()
                        || obs.actual_commission == probe.actual_commission),
                "contract placement or commission differs from cancellation evidence"
            );
        }
        anyhow::ensure!(
            !self.opening_venues.contains_key(&obs.venue_order_id),
            "venue order already belongs to opening history"
        );

        if let Some(amount) = total {
            anyhow::ensure!(
                self.production_instrument.is_none()
                    && entry.order.instruction() == OrderInstruction::LimitIoc
                    && (entry.order.family().is_none() || entry.order.is_derivative_ioc())
                    && obs.status.is_terminal()
                    && obs.lots_executed > 0
                    && entry.ioc_total.is_none_or(|prior| prior == amount),
                "invalid or changed sandbox derivative IOC execution"
            );
        }

        if let Some(amount) = total.or(entry.ioc_total) {
            entry.order.verify_ioc_execution(obs, amount)?;
        }

        if let Some(evidence) = &entry.settlement {
            // A later poll may add stages to an originally sparse response.
            let settlement = evidence.settlement(self.report_account()?, &entry.order, obs)?;
            entry.verify_ioc_payment(
                total.or(entry.ioc_total),
                settlement.reported_payment.amount_nanos,
            )?;
        }

        if entry.costs.is_some() {
            let prior = entry
                .latest
                .as_ref()
                .context("missing prior cost observation")?;
            anyhow::ensure!(
                obs.actual_commission == prior.actual_commission,
                "retained commission changed; explicit correction required"
            );
        }
        anyhow::ensure!(
            self.private_request_aliases
                .get(obs.request_id.as_str())
                .is_none_or(|venue| venue == &obs.venue_order_id),
            "unary alias conflicts with retained private request"
        );

        if let Some(state) = self.private_states.get(&obs.venue_order_id) {
            state.matches_order(&entry.order)?;
            anyhow::ensure!(
                !obs.status.is_terminal() || obs.lots_executed >= state.executed,
                "terminal order omits privately confirmed executions"
            );
            anyhow::ensure!(
                !state.status.is_terminal()
                    || (obs.status == state.status && obs.lots_executed == state.executed),
                "unary observation conflicts with terminal private state"
            );
        }
        anyhow::ensure!(
            self.aliases
                .get(&obs.venue_order_id)
                .is_none_or(|id| *id == obs.request_id),
            "venue order alias already belongs to another request"
        );

        if let Some(prior) = &entry.latest {
            obs.follows(prior)?;
        } else {
            // A private trade can precede the first response binding this alias.
            for (uid, trade) in self.private_trades_at(&obs.venue_order_id) {
                trade.check_order(uid, &entry.order)?;
            }
        }

        if let Some(index) = self.private_order_trades.get(&obs.venue_order_id) {
            anyhow::ensure!(
                index.units <= Self::private_unit_limit(&entry.order, obs)?,
                "broker order omits privately confirmed trades"
            );
        }

        // Contradictions with a known trade are quarantined separately.
        // Never commit a new invalid stage, even in an incomplete prefix.
        entry.order.verify_derivative_execution(obs, &obs.stages)?;

        for stage in &obs.stages {
            if let Some(trade) =
                self.check_order_trade(&entry.order, &stage.trade_id, &obs.venue_order_id)?
            {
                anyhow::ensure!(
                    trade.matches_stage(&entry.order, stage)?,
                    "execution stage differs from retained private trade"
                );
            }

            if let Some(prior) = entry.stages.get(&stage.trade_id) {
                anyhow::ensure!(prior == stage, "retained trade stage changed");
            }
        }
        let mut total = 0_i64;
        for stage in entry.stages.values() {
            total = total
                .checked_add(stage.lots)
                .context("stage lot overflow")?;
        }

        for stage in &obs.stages {
            if !entry.stages.contains_key(&stage.trade_id) {
                total = total
                    .checked_add(stage.lots)
                    .context("stage lot overflow")?;
            }
        }
        anyhow::ensure!(
            total <= obs.lots_executed,
            "retained stage total exceeds cumulative lots"
        );
        Ok(())
    }

    fn validate(&self, record: &Record) -> anyhow::Result<()> {
        match record {
            Record::Header { .. } => anyhow::bail!("unexpected second journal header"),
            Record::QueuedLimit(_) | Record::ListAdmission { .. } => {
                self.require_consistent_executions()?;

                if let Record::ListAdmission { members, .. } = record
                    && self.production_instrument.is_some()
                    && members
                        .iter()
                        .any(|row| row.instrument != members[0].instrument)
                {
                    anyhow::ensure!(
                        members
                            .iter()
                            .all(|row| self.production_scope.contains(&row.instrument)),
                        "mixed list outside retained production scope"
                    );
                }
            }
            Record::InterruptedContract { id, .. } => {
                self.require_consistent_executions()?;
                let writer = self
                    .writer
                    .lock()
                    .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
                let row = writer
                    .queued
                    .get(id)
                    .context("unknown interrupted contract")?;
                anyhow::ensure!(
                    self.production_scope.contains(&row.instrument)
                        && self
                            .rest_spot_baseline()
                            .is_some_and(|opening| opening.contract_postings.is_some()),
                    "interrupted contract outside production opening"
                );
            }
            Record::DirectAdmission(receipt) => {
                self.require_consistent_executions()?;
                receipt.check_direct()?;
                if self.production_instrument.is_some() && receipt.trigger.is_some() {
                    receipt.check_contract_receipt()?;
                    anyhow::ensure!(
                        self.entries.is_empty() != receipt.reduction.is_some()
                            && self.production_scope.len() == 1
                            && self.production_instrument == Some(receipt.instrument),
                        "unexpected production contract trigger"
                    );
                }

                if let Some(origin) = &receipt.reduction {
                    receipt.check_contract_receipt()?;
                    anyhow::ensure!(
                        origin.purchases
                            == self
                                .reduction_sources(receipt, origin.ts_init.min(origin.ts_event))?,
                        "reduction purchase identities changed"
                    );
                }
            }
            Record::QueuedDelivery(receipt) => {
                self.require_consistent_executions()?;
                anyhow::ensure!(receipt.direct.is_none(), "ambiguous delivery receipt");
                let instruction = receipt.delivery.context("missing delivery instruction")?;
                anyhow::ensure!(
                    instruction.is_immediate_limit()
                        || self.production_instrument.is_none()
                            && instruction == crate::orders::OrderInstruction::LimitDay,
                    "invalid queued delivery instruction"
                );
            }
            Record::QueuedIoc(receipt) => {
                self.require_consistent_executions()?;
                anyhow::ensure!(
                    self.production_instrument.is_none()
                        && receipt.delivery.is_none()
                        && receipt.direct.is_none(),
                    "invalid sandbox derivative receipt"
                );
            }
            Record::ExtendProductionScope { instruments } => {
                self.require_consistent_executions()?;
                anyhow::ensure!(
                    self.production_instrument.is_some()
                        && self.rest_spot_baseline.is_some()
                        && self.pending().is_empty()
                        && self.unconfirmed_replacement.is_none(),
                    "production scope extension requires a reconciled journal with no active orders"
                );
                anyhow::ensure!(
                    !instruments.is_empty()
                        && instruments.windows(2).all(|pair| pair[0] < pair[1])
                        && instruments
                            .iter()
                            .all(|id| !self.production_scope.contains(id)),
                    "invalid production instrument scope extension"
                );
            }
            Record::RestSpotCoupons {
                account,
                as_of,
                postings,
                dividends,
                transfers,
            } => {
                self.require_consistent_executions()?;
                let prior = self.confirmed_income().context("missing income baseline")?;
                let next = IncomeCut {
                    at: *as_of,
                    coupons: postings,
                    dividends,
                    transfers: transfers.as_deref(),
                };
                anyhow::ensure!(
                    !self.entries.is_empty()
                        && account == &self.account
                        && next.len() > prior.len(),
                    "invalid retained income history"
                );
                prior.verify_extension(next, 0)?;
            }
            Record::ContractCash(update) => {
                self.require_consistent_executions()?;
                anyhow::ensure!(
                    self.production_instrument.is_some()
                        && self.entries.is_empty()
                        && self.production_scope.len() == 1,
                    "contract cash requires a production observer"
                );
                update.verify(
                    self.rest_spot_baseline()
                        .context("missing contract opening")?,
                )?;
            }
            Record::RestSpotCouponCredit(history) => {
                self.require_consistent_executions()?;
                let prior = self
                    .rest_spot_baseline
                    .as_ref()
                    .context("missing opening history")?;
                anyhow::ensure!(
                    self.entries.is_empty(),
                    "income baseline after local orders"
                );
                prior.verify_income_extension(history)?;
            }
            Record::RestSpotBaseline(history) => {
                self.require_consistent_executions()?;
                anyhow::ensure!(
                    self.rest_spot_baseline.is_none()
                        && self.entries.is_empty()
                        && history.bond_principal.is_empty()
                        && history.account == self.account
                        && history.opened_at < history.as_of,
                    "invalid broker history baseline"
                );

                if history.contract_postings.is_some() {
                    anyhow::ensure!(
                        self.production_instrument.is_some() && self.production_scope.len() == 1,
                        "invalid contract journal scope"
                    );
                }
                history.validate_opening_orders()?;
                history.verify_opening_income()?;
            }
            Record::Submit(order)
            | Record::DerivativeSubmit { order, .. }
            | Record::ProductionPeerSubmit(order) => {
                self.require_consistent_executions()?;
                order.validate()?;

                if let Record::DerivativeSubmit { admission, .. } = record {
                    anyhow::ensure!(
                        (self.production_instrument.is_some() || admission.reopening().is_none())
                            && (admission.day_group.is_none()
                                || self.production_instrument.is_some()
                                    && order.reduction.is_none()),
                        "invalid contract group or reopening"
                    );
                    admission.verify(order, None)?;
                    self.verify_derivative_exposure(None, order, &self.pending(), admission)?;
                } else if matches!(
                    order.family(),
                    Some(InstrumentFamily::Future | InstrumentFamily::Option)
                ) {
                    self.check_derivative_list(order, None)?;
                }
                anyhow::ensure!(order.account() == self.account, "order account mismatch");
                anyhow::ensure!(
                    self.instruments_by_uid
                        .get(order.uid())
                        .is_none_or(|id| *id == order.instrument()),
                    "broker UID already bound to another journal instrument"
                );
                anyhow::ensure!(
                    !order.has_reprice_book(),
                    "unexpected replacement book on submission"
                );
                let mut shared = false;

                if let Some(event) = order
                    .direct_submission()
                    .or_else(|| order.release_submission())
                    .or_else(|| order.list_submission().map(|(_, event)| event))
                    .or_else(|| order.bracket_submission.as_ref().map(|entry| entry.event))
                {
                    let environment = if self.production_instrument.is_some() {
                        crate::tbank::Environment::Production
                    } else {
                        crate::tbank::Environment::Sandbox
                    };
                    anyhow::ensure!(
                        event.account_id == environment.account_id(&self.account)?,
                        "submission account differs from journal environment"
                    );
                }

                if self.production_instrument.is_some()
                    && let Record::DerivativeSubmit { admission, .. } = record
                {
                    if order.reduction.is_some() {
                        if let Some(group) = self.day_group() {
                            anyhow::ensure!(
                                group.reductions
                                    && order.direct_submission().is_some()
                                    && self.production_scope.contains(&order.instrument()),
                                "DAY group sale disabled"
                            );
                            admission.verify_profile(order, &group.risk)?;
                        }
                        self.verify_production_reduction(order, admission)?;
                    } else {
                        self.verify_production_purchase(order, admission)?;
                    }
                } else if self.production_instrument.is_some() {
                    anyhow::ensure!(
                        self.rest_spot_baseline.is_some()
                            && self.entries.values().all(|entry| entry.admission.is_none())
                            && self.production_scope.contains(&order.instrument())
                            && !matches!(
                                order.family(),
                                Some(InstrumentFamily::Option | InstrumentFamily::Future)
                            )
                            && (order.instruction() == crate::orders::OrderInstruction::LimitDay
                                || order.is_cash_immediate_limit() && self.pending().is_empty()),
                        "production order falls outside the verified journal scope"
                    );
                    let pending = self.pending();

                    if !pending.is_empty() {
                        self.verify_working_limits(&pending)?;
                        anyhow::ensure!(
                            order.release_submission().is_none(),
                            "production release conflicts with working order"
                        );

                        for id in pending {
                            let peer = self.order(id).context("missing working order")?;
                            if peer.instrument() == order.instrument() || peer.uid() == order.uid()
                            {
                                self.verify_cash_peer(peer, order)?;
                                shared = true;
                            }
                        }
                    }
                }
                anyhow::ensure!(
                    shared == matches!(record, Record::ProductionPeerSubmit(_)),
                    "production order conflicts with working order"
                );
                anyhow::ensure!(
                    !self.entries.contains_key(&order.request_id())
                        && !self.cancellations.contains_key(&order.request_id()),
                    "request identity already retained; recover instead of resending"
                );
                anyhow::ensure!(
                    self.unconfirmed_replacement.is_none(),
                    "replacement outcome unresolved"
                );
                anyhow::ensure!(
                    !self.clients.contains_key(&order.client_order_id()),
                    "client order already has an intent"
                );
            }
            Record::Replace { target, order }
            | Record::DerivativeReplace { target, order, .. }
            | Record::ReduceCashListMember { target, order, .. }
            | Record::ReduceBracketEntry { target, order, .. }
            | Record::ReduceClassListMember { target, order, .. }
            | Record::ReplaceWithPartialPeers { target, order } => {
                self.require_consistent_executions()?;

                if self.production_instrument.is_some() {
                    anyhow::ensure!(
                        self.rest_spot_baseline.is_some()
                            && !matches!(
                                order.family(),
                                Some(InstrumentFamily::Future | InstrumentFamily::Option)
                            )
                            && self.production_scope.contains(&order.instrument()),
                        "production replacement falls outside the verified journal scope"
                    );
                }
                anyhow::ensure!(
                    self.unconfirmed_replacement.is_none(),
                    "cannot replace while another replacement is unresolved"
                );
                let original = self
                    .entries
                    .get(target)
                    .context("unknown replacement target")?;
                order.validate_replacement(&original.order)?;
                let pending = self.pending();
                let initial = self.submission_intent(*target)?;

                if let Record::DerivativeReplace { admission, .. } = record {
                    anyhow::ensure!(
                        self.production_instrument.is_none(),
                        "expected sandbox derivative replacement"
                    );
                    admission.verify(order, Some((*target, initial)))?;
                    self.verify_derivative_exposure(Some(*target), order, &pending, admission)?;
                }

                if order.has_reprice_book() {
                    order.verify_reprice_account(self.report_account()?)?;
                    order.verify_reprice_inventory(&pending)?;
                    let release = initial.release_submission();
                    anyhow::ensure!(
                        order.reprice_release_id() == release.and_then(|event| event.causation_id),
                        "replacement book differs from original release"
                    );
                    anyhow::ensure!(
                        matches!(
                            record,
                            Record::Replace { .. }
                                | Record::ReduceCashListMember { .. }
                                | Record::ReduceBracketEntry { .. }
                        ) && (order.lots() == original.order.lots()
                            || initial.family() == order.family())
                            && pending.len() < crate::automatic_recovery::MAX_PENDING_ORDERS
                            && (initial.direct_submission().is_some()
                                || initial.list_submission().is_some()
                                || initial.bracket_submission.is_some()
                                    && order.has_bound_reprice_book()
                                || release.is_some()
                                    && pending == [*target]
                                    && order.has_bound_reprice_book())
                            && initial.terms_id() == order.terms_id(),
                        "passive replacement requires an eligible cash order"
                    );
                }

                if let Record::ReduceCashListMember { list, init, .. }
                | Record::ReduceClassListMember { list, init, .. }
                | Record::DerivativeReplace {
                    reduction: Some((list, init)),
                    ..
                } = record
                {
                    let (expected, submitted) = initial
                        .list_submission()
                        .context("missing list submission for reduction")?;
                    anyhow::ensure!(
                        *list == expected
                            && submitted.causation_id == Some(*init)
                            && initial.production_bond_nominal().is_none()
                            && order.lots() < original.order.lots(),
                        "invalid list quantity reduction"
                    );

                    if matches!(
                        record,
                        Record::ReduceClassListMember { .. } | Record::DerivativeReplace { .. }
                    ) {
                        self.verify_class_peer(*target)?;
                    } else {
                        anyhow::ensure!(
                            initial.price_unit() == crate::orders::PriceUnit::Currency
                                && initial.short_strategy.is_none(),
                            "invalid cash list reduction scope"
                        );
                    }
                } else if initial.list_submission().is_some() {
                    anyhow::ensure!(
                        order.lots() == original.order.lots(),
                        "replacement changes retained list size"
                    );
                }

                if initial.list_submission().is_some() {
                    anyhow::ensure!(
                        (self.production_instrument.is_none()
                            || self.production_scope.contains(&initial.instrument())
                                && initial.production_bond_nominal().is_none())
                            && order.terms_id() == initial.terms_id(),
                        "replacement changes retained list scope or terms"
                    );
                }

                if let Record::ReduceBracketEntry { list, init, .. } = record {
                    let entry = initial
                        .bracket_submission
                        .as_ref()
                        .context("missing original bracket entry")?;
                    anyhow::ensure!(
                        entry.list == *list
                            && entry.event.causation_id == Some(*init)
                            && order.lots() < original.order.lots(),
                        "invalid bracket entry reduction"
                    );
                } else if initial.bracket_submission.is_some() {
                    anyhow::ensure!(
                        order.lots() == original.order.lots(),
                        "replacement changes retained bracket size"
                    );
                }

                if initial.bracket_submission.is_some() {
                    anyhow::ensure!(
                        pending == [*target] && self.production_instrument.is_none(),
                        "bracket replacement requires an exclusive sandbox entry"
                    );
                    // A successor carries no new submission. Recheck the original
                    // exit levels on every later amendment and on journal replay.
                    if initial.request_id() != *target {
                        order.validate_replacement_scope(initial)?;
                    }
                }

                if matches!(record, Record::DerivativeReplace { .. })
                    && pending
                        .iter()
                        .any(|id| self.entries[id].order.instrument() != order.instrument())
                {
                    self.verify_derivative_replacement_group(*target, order)?;
                } else if matches!(record, Record::ReplaceWithPartialPeers { .. })
                    || (pending.len() > 1
                        && matches!(
                            record,
                            Record::ReduceClassListMember { .. } | Record::DerivativeReplace { .. }
                        ))
                {
                    self.verify_class_replacement(*target, order)?;
                } else if pending.len() > 1 {
                    self.verify_working_limits(&pending)?;
                }
                anyhow::ensure!(
                    self.clients.get(&order.client_order_id()) == Some(target)
                        && pending.contains(target)
                        && !self.entries.contains_key(&order.request_id())
                        && !self.cancellations.contains_key(&order.request_id())
                        && !self.has_cancel_intent(*target),
                    "replacement is outside the current owned order scope"
                );
                let observed = original
                    .latest
                    .as_ref()
                    .context("missing original order observation")?;
                self.verify_private_progress(&original.order, observed)?;
                anyhow::ensure!(
                    observed.status == crate::orders::BrokerOrderStatus::New
                        && observed.lots_executed == 0,
                    "replacement requires an unfilled active order"
                );
            }
            Record::ConfirmReplace { request_id } => {
                self.require_consistent_executions()?;
                anyhow::ensure!(
                    self.unconfirmed_replacement == Some(*request_id),
                    "unknown replacement intent"
                );
                let target = self
                    .replacement_target(*request_id)
                    .context("missing replacement target")?;
                let prior = self
                    .latest(target)
                    .context("missing original observation")?;
                let next = self
                    .latest(*request_id)
                    .context("missing replacement observation")?;
                anyhow::ensure!(
                    prior.status == crate::orders::BrokerOrderStatus::Cancelled
                        && prior.lots_executed == 0
                        && next.status != crate::orders::BrokerOrderStatus::Rejected
                        && next.venue_order_id != prior.venue_order_id,
                    "broker has not confirmed replacement of the unfilled original"
                );
            }
            Record::AbandonReplace { request_id } => {
                self.require_consistent_executions()?;
                anyhow::ensure!(
                    self.production_instrument.is_none(),
                    "production order absence does not establish a replacement outcome"
                );
                anyhow::ensure!(
                    self.unconfirmed_replacement == Some(*request_id)
                        && self.latest(*request_id).is_none()
                        && !self
                            .private_request_aliases
                            .contains_key(request_id.as_str()),
                    "replacement has broker evidence or is no longer pending"
                );
                let target = self
                    .replacement_target(*request_id)
                    .context("missing replacement target")?;
                let prior = self
                    .latest(target)
                    .context("missing original observation")?;
                anyhow::ensure!(
                    prior.status == crate::orders::BrokerOrderStatus::Cancelled
                        && prior.lots_executed == 0,
                    "cannot abandon replacement while original is unresolved"
                );
            }
            Record::ProductionContractGroup {
                history,
                active,
                progress,
            } => {
                let mut unfilled = HashMap::new();
                for row in progress {
                    if let Some(raw) = &row.unfilled {
                        unfilled.insert(
                            row.observation.request_id,
                            (raw.clone(), row.observation.observed_at),
                        );
                    }
                }
                let expected = self.contract_group_progress(history, active, unfilled)?;
                anyhow::ensure!(&expected == progress, "inconsistent contract group receipt");
            }
            Record::PartialProductionContract {
                observation,
                listed,
                history,
            } => {
                let (obs, matched) = self.contract_progress(history, Some(listed))?;
                anyhow::ensure!(
                    obs == *observation && matched.is_none(),
                    "invalid partial contract evidence"
                );
                crate::reports::partial_contract_facts(
                    self.report_account()?,
                    &self.entries[&obs.request_id].order,
                    &obs,
                )?;
            }
            Record::SettledProductionContract {
                observation,
                matched,
                history,
            } => {
                let (obs, costs) = self.contract_settlement(history)?;
                let entry = &self.entries[&obs.request_id];
                anyhow::ensure!(
                    entry.costs.is_none()
                        && entry.terminal_at.is_none()
                        && obs == *observation
                        && costs == **matched,
                    "invalid or duplicate contract settlement"
                );
                crate::reports::fill_reports(self.report_account()?, &entry.order, &obs, &costs)?;
            }
            Record::UnfilledProductionContract {
                observation,
                evidence,
            } => {
                self.require_consistent_executions()?;
                let id = observation.request_id;
                let order = self.order(id).context("unknown contract request")?;
                anyhow::ensure!(
                    self.is_production_contract(id)
                        && BrokerOrderObservation::decode_unfilled_contract(
                            order,
                            evidence,
                            observation.observed_at
                        )? == *observation,
                    "production contract observation differs from broker evidence"
                );
                self.validate_observation(observation, None)?;
            }
            Record::SandboxBondCancellation {
                observation,
                operation,
            } => {
                self.validate_bond_cancellation(observation, operation)?;
            }
            Record::Observe(obs) => {
                self.require_consistent_executions()?;
                anyhow::ensure!(
                    !self.is_production_contract(obs.request_id),
                    "production contract requires broker state evidence"
                );
                self.validate_observation(obs, None)?;
            }
            Record::SandboxIocExecution {
                observation,
                executed_nanos,
            } => {
                self.require_consistent_executions()?;
                self.validate_observation(observation, Some(*executed_nanos))?;
            }
            Record::ExecutionConflict(evidence) => {
                self.validate_execution_conflict(evidence)?;
            }
            Record::RecheckedImmediateCancellation(observations) => {
                let review = self
                    .immediate_cancellation_review()?
                    .context("missing immediate cancellation conflict")?;
                let ExecutionConflictEvidence::PrivateState(state) = review.contradiction else {
                    anyhow::bail!("missing delayed acknowledgement");
                };
                let mut previous = state.received_at;

                for observation in observations.as_ref() {
                    let mut expected = review.retained_observation.clone();
                    expected.observed_at = observation.observed_at;
                    anyhow::ensure!(
                        observation == &expected
                            && observation.observed_at > previous
                            && review.retained_costs.is_none()
                            && review.retained_stages.is_empty()
                            && review.retained_private_trades.is_empty()
                            && review.retained_private_state.is_none(),
                        "immediate cancellation changed or has conflicting execution evidence"
                    );
                    previous = observation.observed_at;
                }
            }
            Record::RecheckedSparseAcknowledgement {
                observations,
                matched,
            } => {
                let review = self
                    .sparse_sandbox_acknowledgement_review()?
                    .context("missing sparse sandbox acknowledgement")?;
                review.verify_recheck_times(observations)?;
                let mut expected = review.retained_observation;
                for obs in observations {
                    expected.observed_at = obs.observed_at;
                    anyhow::ensure!(*obs == expected, "sparse sandbox execution changed");
                }
                let [cost] = matched.costs.as_slice() else {
                    anyhow::bail!("expected a single sandbox trade");
                };
                let order = &review.original_order;
                order.verify_stage_quote(&cost.stage)?;
                anyhow::ensure!(
                    matched.bond_cash.is_none()
                        && matched.operation_id == expected.venue_order_id
                        && cost.stage.trade_id == expected.venue_order_id
                        && Some(cost.stage.execution_at) == expected.order_date
                        && Some(cost.commission) == expected.actual_commission
                        && order.native_price().is_some(),
                    "sandbox trade or fee differs from terminal order"
                );
                expected.stages.push(cost.stage.clone());
                crate::reports::verify_execution_prefix(order, &expected, &expected.stages)?;
                self.validate_observation(&expected, None)?;
            }
            Record::RecheckedMarketAcknowledgement {
                observations,
                matched,
            } => {
                let review = self
                    .delayed_sandbox_acknowledgement_review()?
                    .context("missing delayed sandbox acknowledgement to recheck")?;
                review.verify_recheck_times(observations)?;
                let [first, second] = observations.as_ref();
                for observation in [first, second] {
                    observation.validate_retained(&review.original_order)?;
                    observation.follows(&review.retained_observation)?;
                    if review.original_order.instruction()
                        != crate::orders::OrderInstruction::Market
                        && !observation.stages.is_empty()
                    {
                        // REST may omit stages or reorder them. A nonempty
                        // response must identify the entire retained fill.
                        anyhow::ensure!(
                            observation.stages.len() == review.retained_stages.len(),
                            "sandbox limit execution changed during recheck"
                        );
                        crate::reports::verify_execution_prefix_extension(
                            &review.retained_stages,
                            &observation.stages,
                        )?;
                    }
                    anyhow::ensure!(
                        observation.order_date == review.retained_observation.order_date
                            && observation.actual_commission
                                == review.retained_observation.actual_commission,
                        "terminal sandbox order date or costs changed"
                    );
                }
                second.follows(first)?;
                anyhow::ensure!(
                    review.retained_costs.as_ref() == Some(matched),
                    "independent sandbox cost evidence differs from retained execution"
                );
            }
            Record::RecheckedLimitCosts {
                observations,
                matched,
            }
            | Record::RecheckedProductionAcknowledgement {
                observations,
                matched,
            } => {
                let review = if matches!(record, Record::RecheckedLimitCosts { .. }) {
                    self.pending_limit_cost_review()?
                        .context("missing pending limit cost evidence")?
                } else {
                    self.delayed_production_acknowledgement_review()?
                        .context("missing delayed production acknowledgement to recheck")?
                };
                let original = &review.retained_observation;
                let entry = self
                    .entries
                    .get(&review.request_id)
                    .context("missing order during cost verification")?;
                review.verify_recheck_times(observations)?;
                let [first, second] = observations.as_ref();
                for observation in [first, second] {
                    observation.validate_retained(&review.original_order)?;
                    observation.follows(original)?;
                    // Sandbox REST can omit trades. Both Operations reads
                    // must still cover every retained stage.
                    anyhow::ensure!(
                        observation.order_date == original.order_date
                            && (self.production_instrument.is_none()
                                || (observation.stages_complete()
                                    && observation.stages.len() == entry.stages.len()))
                            && observation
                                .stages
                                .iter()
                                .all(|stage| entry.stages.get(&stage.trade_id) == Some(stage)),
                        "independent execution differs from retained execution"
                    );
                    Self::verify_cost_coverage(entry, observation, matched)?;
                }
                anyhow::ensure!(
                    original.actual_commission.is_none_or(|prior| first
                        .actual_commission
                        .is_some_and(|verified| prior.currency == verified.currency
                            && (prior.amount_nanos == 0 || prior == verified))),
                    "nonzero original commission differs from independent verification"
                );
                anyhow::ensure!(
                    matched.operation_id == original.venue_order_id,
                    "verified fee refers to another order"
                );

                if let Some(costs) = &review.retained_costs {
                    anyhow::ensure!(
                        costs == matched,
                        "independent production cost differs from retained costs"
                    );
                }
            }
            Record::VerifiedFeeCorrection(evidence) => {
                anyhow::ensure!(
                    self.verified_fee_correction.is_none(),
                    "duplicate verified fee correction record"
                );
                let review = self
                    .execution_conflict_review()?
                    .context("missing original execution conflict")?;
                evidence.verify(review)?;
            }
            Record::SandboxReconciliation {
                working,
                settlements,
            } => {
                self.validate_sandbox_reconciliation(working, settlements)?;
            }
            Record::SandboxSettlement(row) => {
                self.validate_settlements(std::slice::from_ref(row))?;
            }
            Record::SandboxSettlements(rows) => {
                anyhow::ensure!(rows.len() >= 2, "invalid settlement batch size");
                self.validate_settlements(rows)?;
                let outstanding = self
                    .clients
                    .values()
                    .filter(|id| {
                        let entry = &self.entries[*id];
                        entry.settlement.is_none()
                            && entry
                                .latest
                                .as_ref()
                                .is_some_and(|obs| obs.lots_executed > 0)
                    })
                    .count();
                anyhow::ensure!(rows.len() == outstanding, "incomplete settlement batch");
            }
            Record::Costs {
                request_id,
                matched,
            } => {
                self.require_consistent_executions()?;
                let entry = self
                    .entries
                    .get(request_id)
                    .context("unknown cost request")?;
                let obs = entry.latest.as_ref().context("missing cost observation")?;
                anyhow::ensure!(
                    entry.costs.is_none() && entry.settlement.is_none(),
                    "cost evidence already retained"
                );
                Self::verify_cost_coverage(entry, obs, matched)?;
            }
            Record::PrivateFinancial(observation) => {
                observation.validate()?;
                anyhow::ensure!(
                    observation.account == self.account,
                    "financial observation account mismatch"
                );

                if let Some(prior) = self.financial_latest.get(&observation.session) {
                    anyhow::ensure!(
                        prior.stream_id == observation.stream_id
                            && prior.ordinal < observation.ordinal
                            && prior.received_at <= observation.received_at,
                        "financial stream chronology mismatch"
                    );
                    anyhow::ensure!(
                        matches!(&prior.payload, FinancialPayload::Portfolio { .. })
                            == matches!(&observation.payload, FinancialPayload::Portfolio { .. }),
                        "financial stream family changed"
                    );

                    if let (
                        FinancialPayload::Update {
                            effective_at: old, ..
                        },
                        FinancialPayload::Update {
                            effective_at: new, ..
                        },
                    ) = (&prior.payload, &observation.payload)
                    {
                        anyhow::ensure!(new >= old, "financial operation clock regressed");
                    }
                }

                if matches!(&observation.payload, FinancialPayload::Initial { .. }) {
                    crate::financial_inventory::PositionInventory::initial(&observation.payload)?;
                    anyhow::ensure!(
                        !self.financial_latest.contains_key(&observation.session),
                        "unexpected repeated initial positions snapshot"
                    );
                }

                if let FinancialPayload::Update {
                    wallets, holdings, ..
                } = &observation.payload
                {
                    let inventory = self
                        .financial_inventory
                        .get(&observation.session)
                        .context("positions update precedes initial inventory")?;
                    inventory.updated(wallets, holdings)?;
                }
            }
            Record::PrivateState(state) => {
                self.require_consistent_executions()?;
                anyhow::ensure!(
                    state.account == self.account,
                    "private state account mismatch"
                );

                if let Some((stream, ordinal, received)) = self.private_sessions.get(&state.session)
                {
                    anyhow::ensure!(
                        stream == &state.stream_id
                            && state.ordinal > *ordinal
                            && state.received_at >= *received,
                        "private state session chronology mismatch"
                    );
                }

                if self.is_obsolete_private_state(state) {
                    return Ok(());
                }

                state.validate()?;
                if state.provisional {
                    let request = state
                        .request_id
                        .as_deref()
                        .context("missing provisional request")?;
                    let (owner, entry) = self
                        .entries
                        .iter()
                        .find(|(id, _)| id.as_str() == request)
                        .context("unresolved provisional private request")?;
                    state.matches_order(&entry.order)?;
                    anyhow::ensure!(
                        self.aliases
                            .get(&state.venue_order_id)
                            .is_none_or(|id| id == owner),
                        "provisional private notification conflicts with an owned venue identity"
                    );
                    return Ok(());
                }

                if let Some(prior) = self.private_states.get(&state.venue_order_id) {
                    state.follows(prior, self.confirmed_private_cancellation_date(state))?;
                }

                if let Some(request) = &state.request_id {
                    anyhow::ensure!(
                        self.private_request_aliases
                            .get(request)
                            .is_none_or(|venue| venue == &state.venue_order_id),
                        "private request has conflicting venue identities"
                    );
                }
                let by_request = state.request_id.as_ref().and_then(|s| {
                    self.entries
                        .iter()
                        .find(|(id, _)| id.as_str() == s)
                        .map(|(id, _)| *id)
                });
                let by_venue = self.aliases.get(&state.venue_order_id).copied();
                anyhow::ensure!(
                    by_request.is_none() || by_venue.is_none() || by_request == by_venue,
                    "private state alias conflict"
                );

                if let Some(request) = by_request.or(by_venue) {
                    let entry = self.entries.get(&request).context("missing order intent")?;
                    state.matches_order(&entry.order)?;
                    if let Some(prior) = &entry.latest {
                        anyhow::ensure!(
                            prior.venue_order_id == state.venue_order_id,
                            "private state venue alias mismatch"
                        );

                        anyhow::ensure!(
                            !state.status.is_terminal() || state.executed >= prior.lots_executed,
                            "terminal private state omits broker executions"
                        );

                        if prior.status.is_terminal() {
                            anyhow::ensure!(
                                state.status == prior.status
                                    && state.executed == prior.lots_executed,
                                "private state conflicts with terminal unary observation"
                            );
                        }
                    }
                }

                anyhow::ensure!(
                    !self.private_trades_exceed_limit(
                        &state.instrument_uid,
                        &state.venue_order_id,
                        state.side,
                        &state.trades,
                        Some(state)
                    )?,
                    "private trades exceed order quantity"
                );
            }
            Record::PrivateTrades(batch) => {
                self.require_consistent_executions()?;
                batch.validate()?;
                anyhow::ensure!(
                    batch.account == self.account,
                    "private trade journal scope mismatch"
                );

                if let Some((stream, ordinal, received)) = self.private_sessions.get(&batch.session)
                {
                    anyhow::ensure!(
                        stream == &batch.stream_id
                            && batch.ordinal > *ordinal
                            && batch.received_at >= *received,
                        "private observation identity or chronology conflict"
                    );
                }
                // External and not-yet-identified orders are retained, not adopted.
                if let Some(request) = self.aliases.get(&batch.venue_order_id) {
                    let entry = self.entries.get(request).context("missing aliased order")?;
                    anyhow::ensure!(
                        entry.order.uid() == batch.instrument_uid
                            && entry.order.side() == batch.side,
                        "private trade order identity mismatch"
                    );
                    anyhow::ensure!(
                        batch
                            .trades
                            .iter()
                            .all(|t| crate::orders::broker_timestamp_in_window(
                                t.execution_at,
                                entry.order.prepared_at(),
                                batch.received_at
                            )),
                        "private trade predates intent"
                    );
                }

                anyhow::ensure!(
                    !self.private_trades_exceed_limit(
                        &batch.instrument_uid,
                        &batch.venue_order_id,
                        batch.side,
                        &batch.trades,
                        None
                    )?,
                    "private trades exceed order quantity"
                );
            }
            Record::Cancel {
                request_id,
                target,
                at,
                progress,
            } => {
                anyhow::ensure!(
                    self.unconfirmed_replacement.is_none(),
                    "replacement outcome unresolved"
                );
                let entry = self
                    .entries
                    .get(target)
                    .context("unknown cancellation target")?;
                anyhow::ensure!(
                    *at >= entry.order.prepared_at(),
                    "cancel predates submission"
                );

                if let Some(current) = progress {
                    let prior = entry.latest.as_ref().context("missing working contract")?;
                    anyhow::ensure!(
                        self.is_production_contract(*target)
                            && current.request_id == *target
                            && current.observed_at <= *at
                            && current.order_date.is_some()
                            && current.order_date == prior.order_date
                            && current.lots_executed > prior.lots_executed,
                        "invalid contract execution at cancellation"
                    );
                    let mut probe = current.clone();
                    align_cancel_probe(&mut probe, prior);
                    self.validate_cancel_observation(&probe)?;
                    crate::reports::verify_execution_prefix_extension(
                        &prior.stages,
                        &probe.stages,
                    )?;
                    crate::reports::partial_contract_facts(
                        self.report_account()?,
                        &entry.order,
                        current,
                    )?;
                }
                anyhow::ensure!(
                    entry
                        .latest
                        .as_ref()
                        .is_some_and(|o| !o.status.is_terminal() && *at >= o.observed_at),
                    "cancel requires observed active order; recover unknown state first"
                );
                anyhow::ensure!(
                    !self.entries.contains_key(request_id)
                        && !self.cancellations.contains_key(request_id)
                        && !self.has_cancel_intent(*target),
                    "cancel already retained; reconcile instead of retrying"
                );
            }
            Record::CancelAck { request_id, at } => {
                let cancel = self
                    .cancellations
                    .get(request_id)
                    .context("unknown cancel intent")?;
                anyhow::ensure!(
                    cancel.acknowledged_at.is_none() && *at >= cancel.at,
                    "invalid cancel acknowledgement"
                );
                anyhow::ensure!(
                    self.entries.contains_key(&cancel.target),
                    "cancel target absent"
                );
            }
        }
        Ok(())
    }

    // A verified delayed packet advances the private stream even when
    // it does not change the order. Rebuild the same cursor on restart.
    fn finish_private_recheck(&mut self) {
        if let Some(ExecutionConflictEvidence::PrivateState(state)) = self.execution_conflict.take()
        {
            self.private_sessions.insert(
                state.session,
                (state.stream_id, state.ordinal, state.received_at),
            );

            // Only a validated, durable recheck can lift the admission fence.
            // A poisoned writer stays unavailable even after reconciliation.
            if let Ok(mut writer) = self.writer.lock() {
                writer.queue_fenced = false;
            }
        }
    }

    fn install_contract_execution(
        &mut self,
        observation: BrokerOrderObservation,
        history: ReconciledSpotHistory,
    ) {
        let id = observation.request_id;
        let execution = history
            .executions
            .into_iter()
            .find(|row| row.operation_id == observation.venue_order_id)
            .expect("validated contract execution");
        self.install_observation(observation, None);
        self.entries
            .get_mut(&id)
            .expect("validated contract order")
            .contract_execution = Some(Box::new(execution));
    }

    fn install_observation(&mut self, mut obs: BrokerOrderObservation, total: Option<i128>) {
        self.aliases
            .insert(obs.venue_order_id.clone(), obs.request_id);
        let entry = self
            .entries
            .get_mut(&obs.request_id)
            .expect("validated observation");

        if let Some(amount) = total {
            entry.ioc_total = Some(amount);
        }

        for stage in &obs.stages {
            self.trade_venues
                .entry(entry.order.instrument())
                .or_default()
                .entry(stage.trade_id.clone())
                .or_insert_with(|| obs.venue_order_id.clone());
            entry.stages.insert(stage.trade_id.clone(), stage.clone());
        }

        if obs.status.is_terminal() {
            entry.terminal_at.get_or_insert(obs.observed_at);
        } else if let Some(date) = obs.order_date {
            entry.working_date = Some(date);
        }
        // The date belongs to the validated request and venue alias.
        // Keep sparse wire records intact on disk and restore the same
        // accepted time during replay. Fees remain observation-specific.
        if obs.order_date.is_none() {
            obs.order_date = entry.latest.as_ref().and_then(|prior| prior.order_date);
        }
        entry.latest = Some(obs);
    }

    fn install_submission(
        &mut self,
        order: PreparedOrder,
        admission: Option<Box<DerivativeAdmission>>,
    ) {
        self.instruments_by_uid
            .insert(order.uid().to_owned(), order.instrument());
        self.clients
            .insert(order.client_order_id(), order.request_id());
        self.entries.insert(
            order.request_id(),
            Entry {
                sequence: self.entries.len(),
                order,
                admission,
                latest: None,
                terminal_at: None,
                working_date: None,
                cancellation_date: None,
                ioc_total: None,
                stages: HashMap::new(),
                costs: None,
                settlement: None,
                contract_execution: None,
            },
        );
    }

    fn install_replacement(
        &mut self,
        target: UUID4,
        order: PreparedOrder,
        admission: Option<Box<DerivativeAdmission>>,
    ) {
        let request = order.request_id();
        self.replacements.insert(request, target);
        self.unconfirmed_replacement = Some(request);
        self.entries.insert(
            request,
            Entry {
                sequence: self.entries.len(),
                order,
                admission,
                latest: None,
                terminal_at: None,
                working_date: None,
                cancellation_date: None,
                ioc_total: None,
                stages: HashMap::new(),
                costs: None,
                settlement: None,
                contract_execution: None,
            },
        );
    }

    fn install(&mut self, record: Record) {
        match record {
            Record::Header { .. }
            | Record::QueuedLimit(_)
            | Record::QueuedIoc(_)
            | Record::QueuedDelivery(_)
            | Record::DirectAdmission(_)
            | Record::InterruptedContract { .. }
            | Record::ListAdmission { .. } => {}
            Record::ExtendProductionScope { instruments } => {
                self.production_scope.extend(instruments);
            }
            Record::RestSpotCoupons {
                as_of,
                postings,
                dividends,
                transfers,
                ..
            } => {
                self.retained_coupons = Some((as_of, postings));
                self.retained_dividends = dividends;
                self.retained_transfers = transfers;
            }
            Record::ContractCash(update) => {
                update.install(
                    self.rest_spot_baseline
                        .as_mut()
                        .expect("verified contract opening"),
                );
            }
            Record::RestSpotBaseline(history) | Record::RestSpotCouponCredit(history) => {
                // Income postings can advance the account cut without moving
                // the first durable observation of its historical orders.
                self.opening_observed_at.get_or_insert(history.as_of);
                self.opening_venues = history
                    .executions
                    .iter()
                    .map(|execution| {
                        let order = &history.orders[&execution.operation_id];
                        (order.venue_order_id.to_string(), execution.instrument_id)
                    })
                    .collect();

                for execution in &history.executions {
                    let venue = history.orders[&execution.operation_id].venue_order_id;
                    self.trade_venues
                        .entry(execution.instrument_id)
                        .or_default()
                        .extend(
                            execution
                                .trades
                                .iter()
                                .map(|trade| (trade.id.to_string(), venue.to_string())),
                        );
                }
                self.rest_spot_baseline = Some(history);
            }
            Record::Submit(order) | Record::ProductionPeerSubmit(order) => {
                self.install_submission(order, None);
            }
            Record::DerivativeSubmit { order, admission } => {
                if self.production_instrument.is_some() {
                    if let Some(group) = &admission.day_group {
                        self.production_scope
                            .extend(group.risk.profile.limits.keys().copied());
                    }
                    self.local_contracts.record(&order);
                }
                self.install_submission(order, Some(admission));
            }
            Record::DerivativeReplace {
                target,
                order,
                admission,
                ..
            } => {
                self.install_replacement(target, order, Some(admission));
            }
            Record::Replace { target, order }
            | Record::ReduceCashListMember { target, order, .. }
            | Record::ReduceBracketEntry { target, order, .. }
            | Record::ReduceClassListMember { target, order, .. }
            | Record::ReplaceWithPartialPeers { target, order } => {
                self.install_replacement(target, order, None);
            }
            Record::ConfirmReplace { request_id } => {
                let entry = self
                    .entries
                    .get(&request_id)
                    .expect("validated replacement");
                self.clients
                    .insert(entry.order.client_order_id(), request_id);
                self.unconfirmed_replacement = None;
            }
            Record::AbandonReplace { request_id } => {
                self.abandoned_replacements.insert(request_id);
                self.unconfirmed_replacement = None;
            }
            Record::SandboxIocExecution {
                observation,
                executed_nanos,
            } => self.install_observation(observation, Some(executed_nanos)),
            Record::SettledProductionContract {
                observation,
                matched,
                history,
            } => {
                let id = observation.request_id;
                self.install_contract_execution(observation, *history);
                self.entries
                    .get_mut(&id)
                    .expect("validated contract order")
                    .costs = Some(*matched);
            }
            Record::ProductionContractGroup {
                history, progress, ..
            } => {
                let mut executions: HashMap<_, _> = history
                    .executions
                    .into_iter()
                    .map(|row| (row.operation_id.clone(), row))
                    .collect();

                for row in progress {
                    let obs = row.observation;
                    let id = obs.request_id;
                    let execution = executions.remove(&obs.venue_order_id);
                    self.install_observation(obs, None);
                    let entry = self.entries.get_mut(&id).expect("validated contract group");
                    entry.contract_execution = execution.map(Box::new);
                    entry.costs = row.costs;
                }
            }
            Record::PartialProductionContract {
                observation,
                history,
                ..
            } => {
                self.install_contract_execution(observation, *history);
            }
            Record::SandboxBondCancellation { observation, .. } => {
                let entry = self
                    .entries
                    .get_mut(&observation.request_id)
                    .expect("validated cancellation");
                entry.cancellation_date = observation.order_date;
                entry
                    .latest
                    .as_mut()
                    .expect("retained cancellation")
                    .observed_at = observation.observed_at;
            }
            Record::Observe(obs)
            | Record::UnfilledProductionContract {
                observation: obs, ..
            } => self.install_observation(obs, None),
            Record::SandboxReconciliation {
                working,
                settlements,
            } => {
                for obs in working {
                    self.install_observation(obs, None);
                }

                for row in settlements {
                    self.install_settlement(row);
                }
            }
            Record::SandboxSettlement(row) => self.install_settlement(row),
            Record::SandboxSettlements(rows) => {
                for row in rows {
                    self.install_settlement(row);
                }
            }
            Record::Costs {
                request_id,
                matched,
            } => {
                self.entries
                    .get_mut(&request_id)
                    .expect("validated costs")
                    .costs = Some(matched);
            }
            Record::ExecutionConflict(evidence) => {
                self.execution_conflict = Some(evidence);
            }
            Record::RecheckedImmediateCancellation(observations) => {
                let [_, latest] = *observations;
                let entry = self
                    .entries
                    .get_mut(&latest.request_id)
                    .expect("validated cancelled order");
                entry.latest = Some(latest);
                self.finish_private_recheck();
            }
            Record::RecheckedSparseAcknowledgement {
                observations,
                matched,
            } => {
                let [_, mut latest] = *observations;
                let request = latest.request_id;
                latest.stages.push(matched.costs[0].stage.clone());
                self.install_observation(latest, None);
                self.entries
                    .get_mut(&request)
                    .expect("validated sparse order")
                    .costs = Some(matched);
                self.finish_private_recheck();
            }
            Record::RecheckedMarketAcknowledgement { .. } => self.finish_private_recheck(),
            Record::RecheckedLimitCosts {
                observations,
                matched,
            }
            | Record::RecheckedProductionAcknowledgement {
                observations,
                matched,
            } => {
                let [_, latest] = *observations;
                let entry = self
                    .entries
                    .get_mut(&latest.request_id)
                    .expect("validated cost verification order");

                if latest.status.is_terminal() {
                    entry.terminal_at.get_or_insert(latest.observed_at);
                }
                entry.latest = Some(latest);
                entry.costs = Some(matched);
                self.finish_private_recheck();
            }
            Record::VerifiedFeeCorrection(evidence) => {
                self.verified_fee_correction = Some(*evidence);
            }
            Record::PrivateFinancial(observation) => {
                if matches!(&observation.payload, FinancialPayload::Initial { .. }) {
                    self.financial_initial.insert(observation.session);
                    self.financial_inventory.insert(
                        observation.session,
                        crate::financial_inventory::PositionInventory::initial(
                            &observation.payload,
                        )
                        .expect("validated initial inventory"),
                    );
                } else if let FinancialPayload::Update {
                    wallets, holdings, ..
                } = &observation.payload
                {
                    let inventory = self
                        .financial_inventory
                        .get_mut(&observation.session)
                        .expect("validated positions session");
                    *inventory = inventory
                        .updated(wallets, holdings)
                        .expect("validated inventory update");
                }
                self.financial_latest
                    .insert(observation.session, observation);
            }
            Record::PrivateState(mut state) => {
                self.private_sessions.insert(
                    state.session,
                    (state.stream_id.clone(), state.ordinal, state.received_at),
                );

                if state.provisional || self.is_obsolete_private_state(&state) {
                    return;
                }

                for fact in &state.trades {
                    self.install_private_trade(
                        &state.instrument_uid,
                        &state.venue_order_id,
                        state.side,
                        fact.clone(),
                    );
                }

                if let Some(request) = &state.request_id {
                    self.private_request_aliases
                        .insert(request.clone(), state.venue_order_id.clone());
                }
                state.created_at = self
                    .private_states
                    .get(&state.venue_order_id)
                    .and_then(|prior| prior.created_at)
                    .or(state.created_at);
                self.private_states
                    .insert(state.venue_order_id.clone(), state);
            }
            Record::PrivateTrades(batch) => {
                self.private_sessions.insert(
                    batch.session,
                    (batch.stream_id, batch.ordinal, batch.received_at),
                );

                for fact in batch.trades {
                    self.install_private_trade(
                        &batch.instrument_uid,
                        &batch.venue_order_id,
                        batch.side,
                        fact,
                    );
                }
            }
            Record::Cancel {
                request_id,
                target,
                at,
                progress,
            } => {
                self.cancelled_targets.insert(target, request_id);
                self.cancellations.insert(
                    request_id,
                    CancelEntry {
                        target,
                        progress,
                        at,
                        acknowledged_at: None,
                    },
                );
            }
            Record::CancelAck { request_id, at } => {
                self.cancellations
                    .get_mut(&request_id)
                    .expect("validated cancel")
                    .acknowledged_at = Some(at);
            }
        }
    }

    fn append(&self, record: &Record) -> anyhow::Result<u64> {
        anyhow::ensure!(!self.unavailable(), "journal requires manual recovery");
        self.writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?
            .append(record)
    }

    fn unavailable(&self) -> bool {
        self.poisoned || self.writer.lock().map_or(true, |writer| writer.poisoned)
    }

    pub(crate) fn admission_writer(&self) -> AdmissionWriter {
        AdmissionWriter(Arc::downgrade(&self.writer))
    }

    pub(crate) fn retain_cash_list(
        &self,
        cache: &Cache,
        client: ClientId,
        commands: &[SubmitOrder],
        items: &[VerifiedInstrument],
        policy: Option<&crate::production_risk::ProductionAdmissionRisk>,
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;

        if self.production_instrument.is_some() {
            let risk = policy.context("missing production mixed list policy")?;
            anyhow::ensure!(
                risk.allow_order_lists
                    && risk.allow_mixed_cash_lists
                    && risk.exposure.is_some()
                    && risk.profile.broker_account == self.account
                    && commands.iter().all(|cmd| {
                        cmd.strategy_id == risk.profile.strategy_id
                            && risk.profile.limits.contains_key(&cmd.instrument_id)
                            && self.production_scope.contains(&cmd.instrument_id)
                    }),
                "mixed list outside production policy"
            );
        }
        self.admission_writer()
            .retain_list_with_inventory(cache, client, commands, items)
    }

    pub(crate) fn retain_list_admission(
        &self,
        cache: &Cache,
        client: ClientId,
        commands: &[SubmitOrder],
        item: &VerifiedInstrument,
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;
        self.admission_writer()
            .retain_list_admission(cache, client, commands, item)
    }

    pub(crate) fn retain_admission(
        &self,
        cache: &Cache,
        client: ClientId,
        cmd: &SubmitOrder,
        item: &VerifiedInstrument,
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;
        let mut receipt = if self.production_instrument.is_some()
            && cmd.order_init.reduce_only
            && matches!(
                item.manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            )
            && cache.try_order(&cmd.client_order_id)?.status() == OrderStatus::Released
        {
            AdmissionWriter::release_receipt(cache, client, cmd, item)?
        } else {
            AdmissionWriter::direct_receipt(cache, client, cmd, item)?
        };

        if self.production_instrument.is_some()
            && cmd.order_init.reduce_only
            && matches!(
                item.manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            )
        {
            let mut wire = cmd.clone();
            if let Some(trigger) = &receipt.trigger {
                wire.order_init.trigger_instrument_id = None;
                wire.ts_init = trigger.release.ts_init;
            } else {
                crate::order_list::check_unsubmitted(cache, client, cmd)?;
            }
            anyhow::ensure!(
                cmd.client_id.is_none_or(|id| id == client),
                "invalid contract reduction client"
            );
            let init = &cmd.order_init;
            crate::provider::DerivativeBatch::reduction(&wire, std::slice::from_ref(item))?;
            let purchases = self.reduction_sources(&receipt, init.ts_init.min(init.ts_event))?;
            receipt.reduction = Some(Box::new(ContractReduction {
                purchases,
                ts_init: init.ts_init,
                ts_event: init.ts_event,
            }));
        }
        self.admission_writer()
            .append(&Record::DirectAdmission(receipt))
    }

    pub(crate) fn queue_writer(
        &self,
        kind: QueueKind,
        instruments: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<QueueWriter> {
        self.require_consistent_executions()?;
        anyhow::ensure!(
            self.production_instrument.is_some()
                == matches!(kind, QueueKind::ProductionDelivery(_)),
            "queue environment differs from order journal"
        );
        let mut listings = HashMap::new();

        for item in instruments {
            let mapping = &item.manifest.mapping;
            anyhow::ensure!(
                listings
                    .insert(
                        mapping.instrument,
                        (item.manifest.family, AdmissionListing::capture(item))
                    )
                    .is_none(),
                "duplicate queue instrument"
            );
        }
        Ok(QueueWriter {
            listings,
            writer: Arc::downgrade(&self.writer),
            kind,
        })
    }

    // LiveNode restores acceptances and executions before it finalizes local
    // denials. Verify the entire cut before exposing any of it to the engine.
    pub(crate) fn verify_recovery_batch(
        &self,
        cache: &Cache,
        client: ClientId,
        trader: TraderId,
        instruments: &[VerifiedInstrument],
        reports: &[OrderStatusReport],
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;
        anyhow::ensure!(
            self.unconfirmed_replacement.is_none() && reports.len() == self.clients.len(),
            "incomplete retained order inventory"
        );
        let account = self.report_account()?;
        let mut seen = HashSet::with_capacity(reports.len());

        for report in reports {
            let id = report
                .client_order_id
                .context("missing retained client order ID")?;
            let request = self
                .request_for_client(id)
                .context("unknown retained client order ID")?;
            let order = self.order(request).context("missing retained order")?;
            let observation = self
                .latest(request)
                .context("missing retained observation")?;
            let mut expected = crate::reports::order_report(account, order, observation)?;
            expected.report_id = report.report_id;
            anyhow::ensure!(
                seen.insert(id) && &expected == report,
                "duplicate or inconsistent retained order report"
            );
        }

        for receipt in self.undispatched_queue()? {
            receipt.verify_native(cache, client, trader, instruments)?;
        }

        if self.has_pending_list_members()? {
            self.undispatched_lists(cache, client, trader, instruments)?;
        }
        Ok(())
    }

    pub(crate) fn undispatched_queue(&self) -> anyhow::Result<Vec<QueueReceipt>> {
        self.require_consistent_executions()?;
        let writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        let mut pending = Vec::new();

        for receipt in writer.queued.values() {
            anyhow::ensure!(
                !self.entries.contains_key(&receipt.command)
                    && !self.cancellations.contains_key(&receipt.command)
                    && !self.clients.contains_key(&receipt.id),
                "ambiguous queued order dispatch"
            );

            if receipt.list.is_none() {
                pending.push(receipt.clone());
            }
        }
        pending.sort_by_key(|row| row.id);
        Ok(pending)
    }

    pub(crate) fn confirms_mixed_list_member(
        &self,
        head: &OrderAny,
        member: &OrderAny,
    ) -> anyhow::Result<bool> {
        let list = head
            .order_list_id()
            .context("missing native list identity")?;
        let writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        let Some(group) = writer.lists.get(&list) else {
            return Ok(false);
        };
        let id = member.client_order_id();
        Ok(group.mixed
            && group.ids.first() == Some(&head.client_order_id())
            && group.head == head.instrument_id()
            && group.ids[group.dispatched..].contains(&id)
            && writer.queued.get(&id).is_some_and(|row| {
                row.list == Some(list)
                    && row.instrument == member.instrument_id()
                    && row.init == member.init_id()
                    && row
                        .direct
                        .is_some_and(|direct| direct.side == member.order_side())
            }))
    }

    pub(crate) fn dispatched_mixed_member(
        &self,
        list: OrderListId,
        head: ClientOrderId,
        member: ClientOrderId,
    ) -> anyhow::Result<bool> {
        let writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        Ok(writer.lists.get(&list).is_some_and(|group| {
            group.mixed
                && group.ids.first() == Some(&head)
                && group.ids[..group.dispatched].contains(&member)
        }))
    }

    pub(crate) fn has_pending_list_members(&self) -> anyhow::Result<bool> {
        let writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        Ok(writer
            .lists
            .values()
            .any(|group| group.dispatched < group.ids.len()))
    }

    pub(crate) fn undispatched_lists(
        &self,
        cache: &Cache,
        client: ClientId,
        trader: TraderId,
        instruments: &[crate::provider::VerifiedInstrument],
    ) -> anyhow::Result<Vec<UndispatchedOrderList>> {
        self.require_consistent_executions()?;
        let writer = self
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("journal writer unavailable"))?;
        let mut pending = Vec::new();

        for (&id, group) in &writer.lists {
            if group.dispatched == group.ids.len() {
                continue;
            }
            // Persistent caches may restore individual orders without the list.
            // If present, the list must still include the dispatched prefix in order.
            let (sent, waiting) = group.ids.split_at(group.dispatched);
            let first = writer
                .queued
                .get(&waiting[0])
                .context("missing admitted list member")?;

            if let Some(stored) = cache.order_list(&id) {
                anyhow::ensure!(
                    stored.client_order_ids == group.ids
                        && stored.instrument_id == group.head
                        && stored.strategy_id == first.strategy,
                    "cached list differs from retained admission"
                );
            }

            for &key in sent {
                let request = self
                    .request_for_client(key)
                    .context("missing dispatched list member")?;
                let original = self.submission_intent(request)?;
                let order = cache.try_order_owned(&key)?;
                let event = original
                    .retained_event(&order)?
                    .context("missing retained list event")?;
                anyhow::ensure!(
                    cache.client_id(&key) == Some(&client)
                        && order.order_list_id() == Some(id)
                        && event.trader_id == trader,
                    "dispatched list member changed ownership"
                );
            }
            let mut members = Vec::with_capacity(waiting.len());

            for key in waiting {
                let row = writer
                    .queued
                    .get(key)
                    .context("missing admitted list member")?;
                row.verify_native(cache, client, trader, instruments)?;
                members.push((row.id, row.init));
            }

            // After the first dispatch its broker report drives tail recovery.
            if group.dispatched == 0 {
                pending.push(UndispatchedOrderList { id, members });
            }
        }
        // The engine also checks wholly local lists. Include interrupted
        // lists here even when the cache restored only initialization events.
        for order in cache.orders(None, None, None, None, None) {
            if let Some(id) = order.order_list_id()
                && let Some(group) = writer.lists.get(&id)
                && group.dispatched < group.ids.len()
                && cache.client_id(&order.client_order_id()) == Some(&client)
            {
                anyhow::ensure!(
                    group.ids.contains(&order.client_order_id()),
                    "native order outside admitted list"
                );
            }
        }
        pending.sort_by_key(|list| list.id);
        Ok(pending)
    }

    // Process-local watermark for the recovery timer. Reopening a journal
    // verifies history at startup and must not signal every prior transition.
    pub(crate) const fn order_progress(&self) -> u64 {
        self.order_progress
    }

    fn commit(&mut self, record: Record) -> anyhow::Result<()> {
        self.validate(&record)?;
        // Every live status query rechecks the broker. Keep the original
        // receipt timestamp and avoid appending identical confirmations.
        if let Record::UnfilledProductionContract { observation, .. }
        | Record::PartialProductionContract { observation, .. } = &record
            && let Some(prior) = self.latest(observation.request_id)
        {
            let mut original = observation.clone();
            original.observed_at = prior.observed_at;
            if original == *prior {
                return Ok(());
            }
        }

        // A full sandbox refresh polls terminal orders on every preview
        // and restart. Keep the receipt time in memory when the entire
        // observation except for that time is already durable.
        let refresh = match &record {
            Record::SandboxIocExecution {
                observation,
                executed_nanos,
            } => self
                .entries
                .get_mut(&observation.request_id)
                .filter(|entry| {
                    entry.settlement.is_some() && entry.ioc_total == Some(*executed_nanos)
                })
                .map(|entry| (entry, observation)),
            Record::Observe(obs)
                if self.production_instrument.is_none()
                    && obs.status == crate::orders::BrokerOrderStatus::Cancelled
                    && obs.lots_executed == 0 =>
            {
                self.entries
                    .get_mut(&obs.request_id)
                    .filter(|entry| {
                        entry.order.instruction() == OrderInstruction::LimitDay
                            && matches!(
                                entry.order.family(),
                                Some(InstrumentFamily::Future | InstrumentFamily::Option)
                            )
                    })
                    .map(|entry| (entry, obs))
            }
            _ => None,
        };

        if let Some((entry, observation)) = refresh
            && let Some(prior) = entry.latest.as_mut()
        {
            let mut refreshed = prior.clone();
            refreshed.observed_at = observation.observed_at;
            if refreshed == *observation {
                prior.observed_at = observation.observed_at;
                return Ok(());
            }
        }
        let bytes = self.append(&record)?;
        let changed = match &record {
            Record::ProductionContractGroup { .. } => true,
            Record::Observe(obs)
            | Record::PartialProductionContract {
                observation: obs, ..
            }
            | Record::SettledProductionContract {
                observation: obs, ..
            }
            | Record::UnfilledProductionContract {
                observation: obs, ..
            }
            | Record::SandboxIocExecution {
                observation: obs, ..
            } => self.latest(obs.request_id).is_none_or(|prior| {
                prior.status != obs.status
                    || prior.lots_executed != obs.lots_executed
                    || prior.actual_commission != obs.actual_commission
            }),
            Record::ConfirmReplace { .. }
            | Record::Costs { .. }
            | Record::RecheckedSparseAcknowledgement { .. }
            | Record::RecheckedLimitCosts { .. } => true,
            Record::PrivateState(state) => {
                !state.provisional
                    && !self.is_obsolete_private_state(state)
                    && self
                        .private_state(&state.venue_order_id)
                        .is_none_or(|prior| {
                            prior.status != state.status || prior.executed != state.executed
                        })
            }
            _ => false,
        };
        let trades = self.private_trades.len();
        self.install(record);

        if changed || self.private_trades.len() != trades {
            self.order_progress = bytes;
        }
        Ok(())
    }

    /// Durably reserve an immutable submission identity before any network I/O.
    ///
    /// # Errors
    /// Returns an error if it encounters duplicate identity/account conflicts or a storage
    /// failure.
    pub fn admit_submit(&mut self, order: PreparedOrder) -> anyhow::Result<()> {
        if matches!(
            order.family(),
            Some(InstrumentFamily::Future | InstrumentFamily::Option)
        ) && self.has_profiled_working_orders()
        {
            anyhow::bail!(crate::production_risk::AdmissionDenied::Risk);
        }
        self.commit(Record::Submit(order))
    }

    pub(crate) fn admit_derivative(
        &mut self,
        order: PreparedOrder,
        admission: DerivativeAdmission,
    ) -> anyhow::Result<()> {
        self.commit(Record::DerivativeSubmit {
            order,
            admission: Box::new(admission),
        })
    }

    // Retain explicit admission separately so replay cannot silently reinterpret
    // an ordinary production submission as permission to share a security.
    pub(crate) fn admit_production_peer(&mut self, order: PreparedOrder) -> anyhow::Result<()> {
        self.commit(Record::ProductionPeerSubmit(order))
    }

    /// Retain a validated cumulative observation without generating trade events.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent observations and storage failures.
    pub fn observe(&mut self, observation: BrokerOrderObservation) -> anyhow::Result<()> {
        self.observe_with_ioc_total(observation, None)
    }

    pub(crate) fn observe_with_ioc_total(
        &mut self,
        observation: BrokerOrderObservation,
        total: Option<i128>,
    ) -> anyhow::Result<()> {
        self.require_consistent_executions()?;

        if self.contradicts_execution(&observation)? {
            return self.quarantine_execution_conflict(ExecutionConflictEvidence::Observation(
                observation,
            ));
        }
        self.commit(match total {
            Some(executed_nanos) => Record::SandboxIocExecution {
                observation,
                executed_nanos,
            },
            None => Record::Observe(observation),
        })
    }

    pub(crate) fn admit_cancel(
        &mut self,
        request_id: UUID4,
        target: UUID4,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        self.admit_cancel_with_progress(request_id, target, at, None)
    }

    pub(crate) fn admit_cancel_with_progress(
        &mut self,
        request_id: UUID4,
        target: UUID4,
        at: UnixNanos,
        progress: Option<Box<BrokerOrderObservation>>,
    ) -> anyhow::Result<()> {
        self.commit(Record::Cancel {
            request_id,
            target,
            at,
            progress,
        })
    }

    pub(crate) fn acknowledge_cancel(
        &mut self,
        request_id: UUID4,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        self.commit(Record::CancelAck { request_id, at })
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{enums::TimeInForce, financial::DatedTerms, orders::OrderAny};

    use super::*;
    use crate::orders::tests::prepared;

    fn opening_history(request_id: &str) -> ReconciledSpotHistory {
        use nautilus_model::enums::OrderType;

        use crate::history_recovery::HistoricalSpotTrade;
        let instrument = prepared().instrument();
        ReconciledSpotHistory {
            account: "account".to_owned(),
            opened_at: 1.into(),
            as_of: 10.into(),
            cash_nanos: 100_000_000_000,
            positions: HashMap::from([(instrument, 10.into())]),
            executions: vec![HistoricalSpotExecution {
                opening: None,
                contract: None,
                operation_id: "external".into(),
                instrument_id: instrument,
                side: OrderSide::Buy,
                commission_nanos: 0,
                bond_cash: None,
                trades: vec![HistoricalSpotTrade {
                    id: "opening-trade".into(),
                    at: 5.into(),
                    units: 10,
                    price_nanos: 100_000_000_000,
                }],
            }],
            orders: HashMap::from([(
                "external".into(),
                HistoricalSpotOrder {
                    venue_order_id: VenueOrderId::from("external-venue"),
                    request_id: request_id.to_owned(),
                    order_type: OrderType::Limit,
                    placed_at: 3.into(),
                },
            )]),
            contract_postings: None,
            bond_principal: vec![],
            bond_coupons: vec![],
            dividends: vec![],
            transfers: None,
        }
    }

    #[rstest::rstest]
    fn opening_history_rejects_unresolved_private_inventory(
        #[values(false, true)] production: bool,
        #[values(false, true)] trade: bool,
    ) {
        use crate::orders::BrokerOrderStatus;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opening.jsonl");
        let order = prepared();
        let scope = production.then_some(order.instrument());
        let mut journal = OrderJournal::create_scoped(&path, "account", scope).unwrap();
        let history = opening_history("opening-request");

        if trade {
            journal
                .observe_private(PrivateTradeBatch {
                    session: UUID4::new(),
                    ordinal: 1,
                    stream_id: "trades".into(),
                    account: "account".into(),
                    venue_order_id: "unknown".into(),
                    instrument_uid: order.uid().into(),
                    side: OrderSide::Buy,
                    created_at: 7.into(),
                    received_at: 8.into(),
                    trades: vec![PrivateTrade {
                        trade_id: "unknown-trade".into(),
                        quantity: 10,
                        quote_nanos: 100_000_000_000,
                        execution_at: 7.into(),
                    }],
                })
                .unwrap();
        } else {
            journal
                .observe_private_state(PrivateOrderState {
                    session: UUID4::new(),
                    ordinal: 1,
                    stream_id: "orders".into(),
                    account: "account".into(),
                    venue_order_id: "unknown".into(),
                    request_id: None,
                    instrument_uid: order.uid().into(),
                    side: OrderSide::Buy,
                    status: BrokerOrderStatus::New,
                    order_type: 1,
                    time_in_force: 1,
                    lot_size: 10,
                    requested: 1,
                    executed: 0,
                    left: 1,
                    cancelled: 0,
                    created_at: Some(7.into()),
                    completion_at: None,
                    received_at: 8.into(),
                    trades: vec![],
                    provisional: false,
                })
                .unwrap();
        }
        drop(journal);

        let before = std::fs::read(&path).unwrap();

        for _ in 0..2 {
            let mut journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
            let error = journal
                .retain_rest_spot_baseline(history.clone())
                .unwrap_err();
            assert!(error.to_string().contains("unresolved private"));
            assert!(journal.rest_spot_baseline().is_none());
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
    }

    #[rstest::rstest]
    fn production_derivative_intent_requires_receipt_and_funded_opening(
        #[values(InstrumentFamily::Future, InstrumentFamily::Option)] family: InstrumentFamily,
        #[values(TimeInForce::Day, TimeInForce::Ioc)] tif: TimeInForce,
    ) {
        verify_contract_submission(family, tif, 10, None, false, false);
    }

    #[rstest::rstest]
    fn production_derivative_trigger_purchase_replays_original_order(
        #[values(5, 10)] lot_size: u32,
        #[values(InstrumentFamily::Future, InstrumentFamily::Option)] family: InstrumentFamily,
        #[values(TimeInForce::Day, TimeInForce::Ioc)] tif: TimeInForce,
    ) {
        verify_contract_submission(family, tif, lot_size, None, true, false);
    }

    #[rstest::rstest]
    fn production_derivative_settlement_replays_local_fills(
        #[values(InstrumentFamily::Future, InstrumentFamily::Option)] family: InstrumentFamily,
        #[values(TimeInForce::Day, TimeInForce::Ioc)] tif: TimeInForce,
    ) {
        verify_contract_submission(family, tif, 5, None, false, false);
    }

    #[rstest::rstest]
    fn production_derivative_group_tracks_only_current_cycle_purchases() {
        let instrument = InstrumentId::from("FUT.MOEX");
        let other = InstrumentId::from("OPT.MOEX");
        let mut held = ContractHoldings::default();
        let [first, addition, peer, next] = std::array::from_fn(|_| UUID4::new());
        held.apply(instrument, first, OrderSide::Buy, 2).unwrap();
        held.apply(other, peer, OrderSide::Buy, 3).unwrap();
        held.apply(instrument, addition, OrderSide::Buy, 1).unwrap();
        held.apply(instrument, UUID4::new(), OrderSide::Sell, 1)
            .unwrap();
        assert_eq!(held.purchases[&instrument], [first, addition]);
        assert!(
            held.apply(instrument, UUID4::new(), OrderSide::Sell, 3)
                .is_err()
        );
        assert_eq!(held.units[&instrument], 2);
        held.apply(instrument, UUID4::new(), OrderSide::Sell, 2)
            .unwrap();
        assert!(!held.purchases.contains_key(&instrument));
        assert!(!held.units.contains_key(&instrument));
        held.apply(instrument, next, OrderSide::Buy, 1).unwrap();
        assert_eq!(held.purchases[&instrument], [next]);
        assert_eq!(held.units[&instrument], 1);
        assert_eq!(held.purchases[&other], [peer]);
        assert_eq!(held.units[&other], 3);
    }

    #[rstest::rstest]
    fn production_derivative_group_binds_day_policy_across_restart(
        #[values(false, true)] option_first: bool,
        #[values(5, 10)] lot_size: u32,
        #[values(false, true)] reductions: bool,
    ) {
        verify_contract_group_purchases(option_first, lot_size, None, Some(reductions));
    }

    #[rstest::rstest]
    fn production_derivative_group_replays_day_purchases(
        #[values(false, true)] option_first: bool,
    ) {
        verify_contract_group_purchases(option_first, 10, None, None);
    }

    #[rstest::rstest]
    fn production_derivative_group_recovers_executions(#[values(false, true)] option_first: bool) {
        verify_contract_group_purchases(option_first, 5, None, None);
    }

    #[cfg(feature = "production-node")]
    #[rstest::rstest]
    #[ignore = "requires an empty, isolated PostgreSQL database named nautilus_moex_test"]
    fn production_derivative_group_postgres_restart() {
        verify_contract_group_purchases(
            false,
            5,
            Some(crate::class_execution::postgres::restart),
            None,
        );
    }

    #[cfg(feature = "production-node")]
    #[rstest::rstest]
    #[ignore = "requires an empty, isolated PostgreSQL database named nautilus_moex_test"]
    fn production_derivative_day_policy_postgres_restart() {
        verify_contract_group_purchases(
            true,
            5,
            Some(crate::class_execution::postgres::restart),
            Some(false),
        );
    }

    #[cfg(feature = "production-node")]
    #[rstest::rstest]
    #[ignore = "requires an empty, isolated PostgreSQL database named nautilus_moex_test"]
    fn production_derivative_day_long_postgres_restart() {
        verify_contract_group_purchases(
            false,
            5,
            Some(crate::class_execution::postgres::restart),
            Some(true),
        );
    }

    fn verify_contract_group_purchases(
        option_first: bool,
        lot_size: u32,
        snapshot: Option<crate::history_recovery::tests::GroupSnapshot>,
        day_policy: Option<bool>,
    ) {
        use nautilus_model::{
            enums::OrderType,
            financial::QuoteConvention,
            orders::OrderTestBuilder,
            types::{Currency, Money},
        };
        use rust_decimal::Decimal;
        use serde_json::json;

        use crate::{
            orders::tests::fixture,
            production_risk::{ProductionDerivativeRisk, tests::setup},
            provider::DerivativeOrderPreview,
            tbank::Environment,
        };

        let (mut profile, _, at) = setup();
        let mut listings = Vec::new();
        let mut versions = Vec::new();

        for index in 0..2 {
            let (mut item, mut terms) = fixture();
            if index == 1 {
                terms.instrument = InstrumentId::from("SECOND.MOEX");
                terms.id = "second".into();
                item.terms_id = terms.id.clone();
                item.manifest.mapping.instrument = terms.instrument;
                item.manifest.mapping.uid = "second-uid".into();
                item.manifest.position_uid = "second-pos".into();
                item.manifest.ticker = "SECOND".into();
                let limit = profile.limits.values().next().unwrap().clone();
                profile.limits.insert(terms.instrument, limit);
            }
            item.observed_at = at;
            item.manifest.mapping.lot_size = lot_size;
            terms.money.lot_size = Decimal::from(lot_size);
            item.source = json!({"instrument":{"lastTradeDate":"1970-01-02T00:00:00Z"}});
            item.manifest.expected_activation = Some(1.into());
            item.manifest.expected_expiry = Some((at.as_u64() + 1_000).into());
            if option_first == (index == 0) {
                item.manifest.family = InstrumentFamily::Option;
                item.manifest.expected_underlying_units = Some(Decimal::TWO);
            } else {
                item.manifest.family = InstrumentFamily::Future;
                terms.money.quotation = QuoteConvention::Points {
                    tick_value: Decimal::ONE,
                };
            }
            listings.push(item);
            versions.push(terms);
        }
        let client = ClientId::from("TBANK");
        let account = Environment::Production.account_id("account").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("group.jsonl");
        let anchor = Some(versions[0].instrument);
        let mut journal = OrderJournal::create_scoped(&path, "account", anchor).unwrap();
        let mut history = opening_history("unused");
        history.executions.clear();
        history.orders.clear();
        history.positions.clear();
        history.contract_postings = Some(std::collections::BTreeMap::new());
        history.transfers = Some(vec![CashTransferPosting {
            operation_id: "deposit".into(),
            at: 5.into(),
            amount_nanos: history.cash_nanos,
        }]);
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        if day_policy.is_none() {
            journal
                .extend_production_scope(&versions.iter().map(|terms| terms.instrument).collect())
                .unwrap();
        }
        let configured = crate::class_recovery::ClassScope {
            verified: listings[0].clone(),
            book: std::sync::Arc::new(TermsBook::new(versions.clone()).unwrap()),
            listings: listings.clone().into(),
            max_short_lots: None,
            asset_wallet: None,
            max_age_ns: 1_000,
            max_pages: 1,
        };
        let mut cache = Cache::default();
        profile.opening_equity_rub_nanos = history.cash_nanos;
        profile.max_daily_loss_rub_nanos = 1_000_000_000;
        let mut risk = ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 75_030_000_000,
            min_free_rub_nanos: 24_970_000_000,
        };
        let routing = journal.local_contracts();
        assert!(!routing.active());
        let mut priced = Vec::new();
        let mut quotes = Vec::new();
        let rub =
            |cents| Money::from_decimal_exact(Decimal::new(cents, 2), Currency::RUB()).unwrap();
        let mut rows = Vec::new();

        for (index, listing) in [0, 1, 0].into_iter().enumerate() {
            let item = &listings[listing];
            let terms = &versions[listing];
            let now = UnixNanos::from(at.as_u64() + u64::try_from(index).unwrap() * 10);
            let native = OrderTestBuilder::new(OrderType::Limit)
                .client_order_id(ClientOrderId::from(format!("ORDER-{index}").as_str()))
                .instrument_id(terms.instrument)
                .side(OrderSide::Buy)
                .time_in_force(TimeInForce::Day)
                .quantity(Quantity::from(10))
                .price(Price::from("1.25"))
                .ts_init(now)
                .build();
            let cmd = SubmitOrder::from_order(
                &native,
                native.trader_id(),
                Some(client),
                None,
                UUID4::new(),
                now,
            );
            risk.profile.strategy_id = cmd.strategy_id;
            let mut order =
                PreparedOrder::from_command("account", &cmd, item, terms, now, 100).unwrap();
            let _ = order.initial_submission_event(&cmd, account, None, now);
            cache.add_order(native, None, Some(client), false).unwrap();
            let n = i64::try_from(index + 1).unwrap();
            priced.push(order.clone());
            quotes.push(DerivativeOrderPreview {
                account_id: account,
                instrument_id: order.instrument(),
                side: OrderSide::Buy,
                lots: order.lots(),
                max_lots: 2 * order.lots(),
                position_units: if index == 2 { 10 } else { 0 },
                projected_units: if index == 2 { 20 } else { 10 },
                required_cash: rub(2501),
                remaining_cash: rub(10_000 - 2501 * n),
                commission: rub(1),
                exchange_limit_orders: true,
                observed_at: now,
            });
            let calculate = |quotes: &[DerivativeOrderPreview]| {
                risk.opening_funding(
                    &history,
                    &listings,
                    &priced,
                    quotes,
                    history.cash_nanos,
                    rub(10_000),
                )
            };
            let reserves = risk
                .opening_reserves(
                    &history,
                    &listings,
                    &priced,
                    &quotes,
                    history.cash_nanos,
                    rub(10_000),
                )
                .unwrap();
            let verify =
                |orders: &[PreparedOrder], quotes: &[DerivativeOrderPreview], reserves: &[_]| {
                    risk.verify_day_reserves(&history, &listings, orders, quotes, reserves, now)
                };
            verify(&priced, &quotes, &reserves).unwrap();

            if index == 2 {
                let mut changed = reserves.clone();
                changed[0].fees_nanos += 1;
                assert!(verify(&priced, &quotes, &changed).is_err());
                let mut changed = reserves.clone();
                changed[2].projected = 10;
                assert!(verify(&priced, &quotes, &changed).is_err());
                let mut shifted = quotes.clone();
                shifted[0].commission = rub(2);
                shifted[1].commission = rub(0);
                assert!(verify(&priced, &shifted, &reserves).is_err());
                let mut duplicate = priced.clone();
                duplicate[2] = duplicate[0].clone();
                assert!(verify(&duplicate, &quotes, &reserves).is_err());
                assert!(verify(&priced, &quotes, &reserves[..2]).is_err());
            }
            assert_eq!(reserves.len(), index + 1);
            for (offset, reserve) in reserves.iter().enumerate() {
                let count = i64::try_from(offset + 1).unwrap();
                assert_eq!(reserve.held, 0);
                assert_eq!(reserve.projected, if offset == 2 { 20 } else { 10 });
                assert_eq!(reserve.debit, Decimal::new(2501 * count, 2));
                assert_eq!(reserve.remaining, Decimal::new(10_000 - 2501 * count, 2));
                assert_eq!(reserve.fees_nanos, i128::from(count) * 10_000_000);
            }
            let funding = calculate(&quotes).unwrap();
            if index > 0 {
                let saved = std::fs::read(&path).unwrap();
                let (requests, units) = journal.working_day_preview(&cmd).unwrap();
                let quote = &quotes[index];
                assert_eq!(
                    units.get(&order.instrument()).copied().unwrap_or_default(),
                    quote.position_units
                );
                let locked = 2501 * (n - 1);
                let wallet =
                    AccountBalance::new_checked(rub(10_000), rub(locked), rub(10_000 - locked))
                        .unwrap();
                let price = |quote: &DerivativeOrderPreview| {
                    journal.price_working_day(&requests, &risk, quote, wallet)
                };
                let current = price(quote).unwrap();
                assert_eq!(current.debit, funding.debit);
                assert_eq!(current.remaining, funding.remaining);
                assert_eq!(current.projected, funding.projected);
                assert_eq!(current.fees_nanos, funding.fees_nanos);
                journal
                    .verify_day_preview(
                        &order,
                        &risk,
                        current,
                        now,
                        item.manifest.expected_underlying_units,
                    )
                    .unwrap();
                let mut changed = *quote;
                changed.remaining_cash = rub(10_001 - 2501 * n);
                assert!(price(&changed).is_err());
                let mut changed = *quote;
                changed.position_units += 1;
                assert!(price(&changed).is_err());
                let mut changed = *quote;
                changed.commission = changed.required_cash;
                assert!(price(&changed).is_err());
                if order.family() == Some(InstrumentFamily::Option) {
                    let mut changed = *quote;
                    changed.commission = rub(2);
                    let inconsistent = price(&changed).unwrap();
                    assert!(
                        journal
                            .verify_day_preview(
                                &order,
                                &risk,
                                inconsistent,
                                now,
                                item.manifest.expected_underlying_units
                            )
                            .is_err()
                    );
                }

                if index == 2 {
                    let mut changed = *quote;
                    changed.required_cash = rub(2502);
                    changed.remaining_cash = rub(2496);
                    assert!(price(&changed).is_err());
                }
                let mut changed = risk.clone();
                changed.max_batch_debit_rub_nanos += 1;
                assert!(
                    journal
                        .price_working_day(&requests, &changed, quote, wallet)
                        .is_err()
                );
                let mut changed = cmd.clone();
                changed.order_init.time_in_force = TimeInForce::Ioc;
                assert!(journal.working_day_preview(&changed).is_err());
                let mut changed = cmd.clone();
                changed.trader_id = TraderId::from("OTHER-001");
                changed.order_init.trader_id = changed.trader_id;
                assert!(journal.working_day_preview(&changed).is_err());
                assert_eq!(std::fs::read(&path).unwrap(), saved);
            }
            let policy_proof = if let Some(reductions) = day_policy {
                use crate::execution::{SandboxOrderClient, SubmissionRisk};
                let copy = dir.path().join("policy.jsonl");
                std::fs::copy(&path, &copy).unwrap();
                let mut owner = SandboxOrderClient::reopen_production(
                    &copy,
                    "account",
                    "fixture".into(),
                    1,
                    versions[0].instrument,
                    None,
                )
                .unwrap();

                if index > 0 {
                    assert!(
                        owner
                            .enable_day_group(
                                risk.clone(),
                                cmd.trader_id,
                                &configured,
                                3,
                                !reductions
                            )
                            .is_err()
                    );
                    assert!(
                        owner
                            .enable_day_group(
                                risk.clone(),
                                cmd.trader_id,
                                &configured,
                                4,
                                reductions
                            )
                            .is_err()
                    );
                    let mut changed = risk.clone();
                    changed
                        .profile
                        .limits
                        .get_mut(&versions[1].instrument)
                        .unwrap()
                        .max_position_units += 10;
                    assert!(
                        owner
                            .enable_day_group(changed, cmd.trader_id, &configured, 3, reductions)
                            .is_err()
                    );
                    assert!(
                        owner
                            .enable_day_group(
                                risk.clone(),
                                TraderId::from("OTHER-001"),
                                &configured,
                                3,
                                reductions,
                            )
                            .is_err()
                    );
                }
                owner
                    .enable_day_group(risk.clone(), cmd.trader_id, &configured, 3, reductions)
                    .unwrap();
                assert_eq!(owner.allows_day_addition(), index > 0);
                assert!(!owner.allows_contract_reopening());

                if index > 0 {
                    let locked = 2501 * (n - 1);
                    let balance =
                        AccountBalance::new_checked(rub(10_000), rub(locked), rub(10_000 - locked))
                            .unwrap();
                    crate::class_execution::tests::check_working_day_readiness(
                        &owner,
                        &configured,
                        &cache,
                        &cmd,
                        balance,
                    );
                }
                let selected = configured.select(cmd.instrument_id).unwrap();
                assert_eq!(
                    selected.instruments()[0].manifest.mapping.instrument,
                    cmd.instrument_id
                );
                assert_ne!(
                    selected.instruments()[1].manifest.mapping.instrument,
                    cmd.instrument_id
                );
                assert_eq!(configured.instrument(), versions[0].instrument);
                let local = owner.journal();
                assert!(local.check_contract_command(client, &cmd, item).is_err());
                local.retain_admission(&cache, client, &cmd, item).unwrap();
                local.check_contract_command(client, &cmd, item).unwrap();
                let mut altered = cmd.clone();
                altered.order_init.price = Some(Price::from("1.26"));
                assert!(
                    local
                        .check_contract_command(client, &altered, item)
                        .is_err()
                );
                assert!(local.production_contract_requests().is_err());
                let evidence = if index == 0 {
                    SubmissionRisk::opening_purchase(
                        &risk,
                        &history,
                        item,
                        &order,
                        &quotes[index],
                        history.cash_nanos,
                        rub(10_000),
                    )
                    .unwrap()
                } else {
                    let (requests, _) = local.working_day_orders(&cmd).unwrap();
                    let locked = 2501 * (n - 1);
                    let wallet =
                        AccountBalance::new_checked(rub(10_000), rub(locked), rub(10_000 - locked))
                            .unwrap();
                    let priced = local
                        .price_working_day(&requests, &risk, &quotes[index], wallet)
                        .unwrap();
                    let proof = local
                        .verify_day_preview(
                            &order,
                            &risk,
                            priced,
                            now,
                            item.manifest.expected_underlying_units,
                        )
                        .unwrap();
                    let mut closed = quotes[index];
                    closed.exchange_limit_orders = false;
                    assert!(
                        SubmissionRisk::working_purchase(&order, &closed, proof.clone()).is_err()
                    );
                    SubmissionRisk::working_purchase(&order, &quotes[index], proof).unwrap()
                };
                let SubmissionRisk::PricedContract(priced) = evidence else {
                    panic!("expected priced DAY contract");
                };
                Some(
                    owner
                        .recheck_priced_contract(*priced, &order, Some((now, 100)), now, 100)
                        .unwrap(),
                )
            } else {
                None
            };
            journal
                .retain_admission(&cache, client, &cmd, item)
                .unwrap();
            assert!(journal.working_day_preview(&cmd).is_err());

            assert_eq!(funding.held, 0);
            assert_eq!(funding.projected, if index == 2 { 20 } else { 10 });
            assert_eq!(funding.debit, Decimal::new(2501 * n, 2));
            assert_eq!(funding.remaining, Decimal::new(10_000 - 2501 * n, 2));
            assert_eq!(funding.queue_debit, Decimal::ZERO);
            assert_eq!(funding.adjusted_equity_nanos, history.cash_nanos);
            assert_eq!(funding.fees_nanos, i128::from(n) * 10_000_000);

            if index == 2 {
                assert!(calculate(&quotes[..2]).is_err());
                // Existing inventory contributes to equity but does not fund purchases
                // or consume additional lots from the broker's quoted capacity.
                let mut held = history.clone();
                held.positions.insert(order.instrument(), Decimal::TEN);
                let mut additional = quotes.clone();
                for i in [0, 2] {
                    additional[i].position_units += 10;
                    additional[i].projected_units += 10;
                }
                let equity = history.cash_nanos + 5_000_000_000;
                assert!(
                    risk.opening_funding(
                        &held,
                        &listings,
                        &priced,
                        &additional,
                        equity,
                        rub(10_000)
                    )
                    .is_err()
                );
                let mut expanded = risk.clone();
                expanded
                    .profile
                    .limits
                    .get_mut(&order.instrument())
                    .unwrap()
                    .max_position_units = 30;
                let purchases = |free| {
                    expanded.opening_funding(&held, &listings, &priced, &additional, equity, free)
                };
                let increased = purchases(rub(10_000)).unwrap();
                assert_eq!((increased.held, increased.projected), (10, 30));
                assert_eq!(increased.debit, funding.debit);
                assert!(purchases(rub(10_500)).is_err());

                for case in 0..8 {
                    let mut changed = quotes.clone();
                    match case {
                        0 => changed[0].remaining_cash = rub(7498),
                        1 => changed[2].position_units = 0,
                        2 => changed[0].max_lots = order.lots(),
                        3 => {
                            changed[1].account_id =
                                Environment::Production.account_id("other").unwrap();
                        }
                        4 => changed[usize::from(!option_first)].commission = rub(2),
                        5 => changed[1].side = OrderSide::Sell,
                        6 => changed[0].lots += 1,
                        _ => changed.swap(0, 1),
                    }
                    assert!(calculate(&changed).is_err(), "quote change {case}");
                }
            }
            let proof = |risk: &ProductionDerivativeRisk, funding| {
                DerivativeAdmission::new(risk, &order, funding, now).unwrap()
            };

            if index > 0 {
                let before = std::fs::read(&path).unwrap();
                // A cancellation acknowledgement is not a terminal order
                // observation. Reopen the journal between intent and admission.
                for target in journal.pending() {
                    let copy = dir.path().join("pending-cancel.jsonl");
                    std::fs::copy(&path, &copy).unwrap();
                    let cancel = UUID4::new();
                    let mut peer = OrderJournal::reopen_scoped(&copy, "account", anchor).unwrap();
                    peer.admit_cancel(cancel, target, now).unwrap();

                    for acknowledged in [false, true] {
                        if acknowledged {
                            peer.acknowledge_cancel(cancel, now).unwrap();
                        }
                        drop(peer);
                        peer = OrderJournal::reopen_scoped(&copy, "account", anchor).unwrap();
                        let retained = std::fs::read(&copy).unwrap();
                        let err = peer
                            .admit_derivative(order.clone(), proof(&risk, funding.clone()))
                            .unwrap_err();
                        assert!(
                            err.to_string()
                                .contains("working orders must be independent unfilled DAY limits")
                        );
                        assert_eq!(std::fs::read(&copy).unwrap(), retained);
                    }
                }
                let mut other = risk.clone();
                other.max_batch_debit_rub_nanos += 1;
                assert!(
                    journal
                        .admit_derivative(order.clone(), proof(&other, funding.clone()))
                        .is_err()
                );
                let mut stale = funding.clone();
                stale.debit -= Decimal::new(2501, 2);
                stale.remaining += Decimal::new(2501, 2);
                assert!(
                    journal
                        .admit_derivative(order.clone(), proof(&risk, stale))
                        .is_err()
                );
                let mut wrong = funding.clone();
                wrong.fees_nanos -= 10_000_001;
                assert!(
                    journal
                        .admit_derivative(order.clone(), proof(&risk, wrong))
                        .is_err()
                );

                if index == 2 {
                    let mut wrong = funding.clone();
                    wrong.projected = 10;
                    assert!(
                        journal
                            .admit_derivative(order.clone(), proof(&risk, wrong))
                            .is_err()
                    );
                }
                assert_eq!(std::fs::read(&path).unwrap(), before);
            }
            journal
                .admit_derivative(
                    order.clone(),
                    policy_proof.unwrap_or_else(|| proof(&risk, funding)),
                )
                .unwrap();
            assert!(routing.active());
            assert!(routing.has_day(versions[0].instrument));
            assert_eq!(routing.has_day(versions[1].instrument), index > 0);
            let id = cmd.command_id;
            let zero = json!({"units":"0","nano":0,"currency":"rub"});
            let row = json!({
                "orderId":format!("venue-{index}"),"orderRequestId":id.to_string(),"instrumentUid":order.uid(),
                "direction":"ORDER_DIRECTION_BUY","orderType":"ORDER_TYPE_LIMIT",
                "timeInForce":"TIME_IN_FORCE_DAY","orderDate":now.to_datetime_utc().to_string(),
                "lotsRequested":order.lots().to_string(),"lotsExecuted":"0","executionReportStatus":"EXECUTION_REPORT_STATUS_NEW",
                "initialSecurityPrice":{"units":"1","nano":250_000_000,"currency":if order.has_futures_tick() {"pt."} else {"rub"}},
                "executedOrderPrice":zero,"executedCommission":zero,"serviceCommission":zero,"stages":[]
            });
            journal
                .observe_unfilled_contract(id, row.clone(), (now.as_u64() + 1).into())
                .unwrap();
            let ids = journal.production_contract_requests().unwrap();
            let balance = |total, locked| {
                AccountBalance::new_checked(rub(total), rub(locked), rub(total - locked)).unwrap()
            };
            journal
                .verify_day_wallet(&ids, balance(10_000, 2501 * n))
                .unwrap();
            assert!(
                journal
                    .verify_day_wallet(&ids, balance(10_001, 2501 * n))
                    .is_err()
            );
            assert!(
                journal
                    .verify_day_wallet(&ids, balance(10_000, 2501 * n - 1))
                    .is_err()
            );
            assert!(
                journal
                    .verify_day_wallet(&ids[..index], balance(10_000, 2501 * n))
                    .is_err()
            );

            if let Some(reductions) = day_policy {
                let copy = dir.path().join("resumed.jsonl");
                std::fs::copy(&path, &copy).unwrap();
                let mut resumed = crate::execution::SandboxOrderClient::reopen_production(
                    &copy,
                    "account",
                    "fixture".into(),
                    1,
                    versions[0].instrument,
                    None,
                )
                .unwrap();
                resumed
                    .enable_day_group(risk.clone(), cmd.trader_id, &configured, 3, reductions)
                    .unwrap();
                assert_eq!(resumed.allows_day_addition(), index < 2);
                assert_eq!(resumed.journal().production_scope().len(), 2);
            }
            rows.push((id, row));
        }
        let scope = crate::class_recovery::ClassScope {
            verified: listings[0].clone(),
            book: std::sync::Arc::new(TermsBook::new(versions).unwrap()),
            listings: listings.into(),
            max_short_lots: None,
            asset_wallet: None,
            max_age_ns: 1_000,
            max_pages: 1,
        };

        crate::execution::tests::check_contract_cancellation(&path, &scope, &risk, &rows, None);

        if lot_size == 5 {
            drop(journal);
            crate::history_recovery::tests::verify_group_execution(
                &path, &scope, &cache, &rows, snapshot, &risk,
            );
            return;
        }
        history.as_of = (at.as_u64() + 90).into();

        for index in [None, Some(1), Some(0), Some(2)] {
            if let Some(i) = index {
                let (id, mut row) = rows[i].clone();
                row["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
                journal
                    .observe_unfilled_contract(id, row, (at.as_u64() + 80).into())
                    .unwrap();
            }
            drop(journal);
            journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
            assert!(journal.production_contract_request().is_err());
            assert_eq!(
                journal.production_contract_requests().unwrap(),
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>()
            );
            let ids = journal.production_contract_requests().unwrap();
            let locked = i64::try_from(journal.pending().len()).unwrap() * 2501;
            let wallet = |locked| {
                AccountBalance::new_checked(rub(10_000), rub(locked), rub(10_000 - locked)).unwrap()
            };
            journal.verify_day_wallet(&ids, wallet(locked)).unwrap();
            assert!(journal.verify_day_wallet(&ids, wallet(locked + 1)).is_err());

            if index.is_some() {
                assert!(journal.verify_day_wallet(&ids, wallet(7503)).is_err());
            }
            // The combined cost of two legs is not a valid quote for the
            // last order, even if it matches the difference from an older reserve.
            assert!(
                journal
                    .verify_contract_charge(ids[2], Some(ids[0]), 50_020_000_000, 20_000_000)
                    .is_err()
            );
            assert!(
                journal
                    .verify_contract_charge(ids[2], None, 75_030_000_000, 30_000_000)
                    .is_err()
            );
            let mut prior = None;

            for (id, _) in &rows {
                journal
                    .verify_contract_charge(*id, prior, 25_010_000_000, 10_000_000)
                    .unwrap();
                assert!(
                    journal
                        .verify_contract_charge(*id, prior, 25_010_000_001, 10_000_000)
                        .is_err()
                );
                assert!(
                    journal
                        .verify_contract_charge(*id, prior, 25_010_000_000, 10_000_001)
                        .is_err()
                );
                prior = Some(*id);
            }
            crate::class_recovery::check_local_contract_replay(
                &path,
                &scope,
                &journal,
                &history,
                &[],
                &cache,
            );
        }
    }

    #[cfg(feature = "production-node")]
    #[rstest::rstest]
    #[case::future_partial(InstrumentFamily::Future, TimeInForce::Day, 1)]
    #[case::future_full(InstrumentFamily::Future, TimeInForce::Ioc, 2)]
    #[case::option_partial(InstrumentFamily::Option, TimeInForce::Ioc, 1)]
    #[case::option_full(InstrumentFamily::Option, TimeInForce::Day, 2)]
    #[ignore = "each case requires an empty, isolated PostgreSQL database named nautilus_moex_test"]
    fn production_derivative_sale_postgres_restart(
        #[case] family: InstrumentFamily,
        #[case] tif: TimeInForce,
        #[case] filled: i64,
    ) {
        verify_contract_submission(
            family,
            tif,
            5,
            Some((
                filled,
                false,
                crate::class_execution::postgres::restart_long_only,
            )),
            false,
            false,
        );
    }

    #[cfg(feature = "production-node")]
    #[rstest::rstest]
    #[case::future(InstrumentFamily::Future, TimeInForce::Day)]
    #[case::option(InstrumentFamily::Option, TimeInForce::Ioc)]
    #[ignore = "each case requires an empty, isolated PostgreSQL database named nautilus_moex_test"]
    fn production_derivative_trigger_postgres_restart(
        #[case] family: InstrumentFamily,
        #[case] tif: TimeInForce,
    ) {
        verify_contract_submission(
            family,
            tif,
            5,
            Some((
                2,
                false,
                crate::class_execution::postgres::restart_long_only,
            )),
            true,
            false,
        );
    }

    #[cfg(feature = "production-node")]
    #[rstest::rstest]
    #[case::future(InstrumentFamily::Future, TimeInForce::Day, 1)]
    #[case::option(InstrumentFamily::Option, TimeInForce::Ioc, 2)]
    #[ignore = "each case requires an empty, isolated PostgreSQL database named nautilus_moex_test"]
    fn production_derivative_exit_postgres_restart(
        #[case] family: InstrumentFamily,
        #[case] tif: TimeInForce,
        #[case] filled: i64,
    ) {
        verify_contract_submission(
            family,
            tif,
            5,
            Some((
                filled,
                true,
                crate::class_execution::postgres::restart_long_only,
            )),
            false,
            false,
        );
    }

    #[rstest::rstest]
    fn production_derivative_paired_triggers(
        #[values(InstrumentFamily::Future, InstrumentFamily::Option)] family: InstrumentFamily,
        #[values(TimeInForce::Day, TimeInForce::Ioc)] tif: TimeInForce,
    ) {
        verify_contract_submission(family, tif, 5, None, true, true);
    }

    #[cfg(feature = "production-node")]
    #[rstest::rstest]
    #[case::future(InstrumentFamily::Future, TimeInForce::Day, 1)]
    #[case::option(InstrumentFamily::Option, TimeInForce::Ioc, 2)]
    #[ignore = "each case requires an empty, isolated PostgreSQL database named nautilus_moex_test"]
    fn production_derivative_paired_postgres_restart(
        #[case] family: InstrumentFamily,
        #[case] tif: TimeInForce,
        #[case] filled: i64,
    ) {
        verify_contract_submission(
            family,
            tif,
            5,
            Some((
                filled,
                true,
                crate::class_execution::postgres::restart_long_only,
            )),
            true,
            true,
        );
    }

    fn verify_contract_submission(
        family: InstrumentFamily,
        tif: TimeInForce,
        lot_size: u32,
        snapshot: Option<crate::history_recovery::tests::LongSnapshot>,
        triggered: bool,
        paired: bool,
    ) {
        use nautilus_model::{
            enums::OrderType,
            financial::QuoteConvention,
            orders::OrderTestBuilder,
            types::{Currency, Money},
        };
        use rust_decimal::Decimal;

        use crate::{
            orders::tests::fixture,
            production_risk::{DerivativeFunding, ProductionDerivativeRisk, tests::setup},
            provider::DerivativeOrderPreview,
            tbank::Environment,
        };

        let (mut item, mut terms) = fixture();
        let (mut profile, _, at) = setup();
        item.observed_at = at;
        item.manifest.mapping.lot_size = lot_size;
        terms.money.lot_size = Decimal::from(lot_size);
        item.manifest.family = family;
        if family == InstrumentFamily::Future {
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::ONE,
            };
        } else {
            item.manifest.expected_underlying_units = Some(Decimal::from(2));
        }
        let client = ClientId::from("TBANK");
        let account = Environment::Production.account_id("account").unwrap();
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(OrderSide::Buy)
            .time_in_force(tif)
            .quantity(Quantity::from(10))
            .price(Price::from("1.25"))
            .ts_init(at)
            .build();
        let cmd = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            at,
        );
        let mut order =
            PreparedOrder::from_command("account", &cmd, &item, &terms, at, 100).unwrap();
        let native = if triggered {
            let released = crate::execution::tests::released_purchase(&native, at);
            order.derivative_release =
                Some(crate::orders::DerivativeRelease::capture(&released).unwrap());
            released
        } else {
            native
        };
        let cause = order
            .derivative_release
            .as_ref()
            .map(|t| t.release.event_id);
        let event = order.initial_submission_event(&cmd, account, cause, at);
        let mut cache = Cache::default();
        cache
            .add_order(native.clone(), None, Some(client), false)
            .unwrap();
        profile.strategy_id = cmd.strategy_id;
        profile.opening_equity_rub_nanos = 100_000_000_000;
        profile.max_daily_loss_rub_nanos = 1_000_000_000;
        let risk = ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 30_000_000_000,
            min_free_rub_nanos: 50_000_000_000,
        };
        let funding = DerivativeFunding {
            held: 0,
            projected: 10,
            debit: Decimal::new(2501, 2),
            queue_debit: Decimal::ZERO,
            remaining: Decimal::new(7499, 2),
            adjusted_equity_nanos: 100_000_000_000,
            fees_nanos: 10_000_000,
        };
        let proof = |funding: DerivativeFunding, checked| {
            let mut proof = DerivativeAdmission::new(&risk, &order, funding, checked).unwrap();
            proof.protective_exit = paired;
            proof
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("contracts.jsonl");
        let anchor = Some(terms.instrument);
        let mut journal = OrderJournal::create_scoped(&path, "account", anchor).unwrap();
        assert!(
            journal
                .admit_derivative(order.clone(), proof(funding.clone(), at))
                .is_err()
        );

        let mut history = opening_history("unused");
        history.executions.clear();
        history.orders.clear();
        history.positions.clear();
        history.contract_postings = Some(std::collections::BTreeMap::new());
        history.transfers = Some(vec![CashTransferPosting {
            operation_id: "deposit".into(),
            at: 5.into(),
            amount_nanos: history.cash_nanos,
        }]);
        journal.retain_rest_spot_baseline(history).unwrap();
        assert!(
            journal
                .admit_derivative(order.clone(), proof(funding.clone(), at))
                .is_err()
        );

        if triggered {
            let mut released = cmd.clone();
            released.order_init = crate::orders::DerivativeRelease::capture(&native)
                .unwrap()
                .limit;
            journal
                .admission_writer()
                .retain_release(&cache, client, &released, &item)
                .unwrap();
        } else {
            journal
                .retain_admission(&cache, client, &cmd, &item)
                .unwrap();
        }
        drop(journal);
        verify_pending_purchase(&path, &cmd, &item, client);
        verify_interrupted_contract(
            &path,
            &item,
            &terms,
            &native,
            &order,
            proof(funding.clone(), at),
        );
        let before = std::fs::read(&path).unwrap();
        let mut journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        assert!(journal.admit_submit(order.clone()).is_err());
        let expired = UnixNanos::from(at.as_u64() + 101);
        assert!(
            journal
                .admit_derivative(order.clone(), proof(funding.clone(), expired))
                .is_err()
        );

        for change in ["cash", "equity", "exposure", "queue", "debit", "precision"] {
            let mut wrong = funding.clone();

            match change {
                "precision" => {
                    wrong.remaining -= Decimal::new(1, 10);
                    wrong.debit += Decimal::new(1, 10);
                }
                "cash" => wrong.remaining += Decimal::new(1, 9),
                "equity" => wrong.adjusted_equity_nanos += 1,
                "exposure" => {
                    wrong.held = 10;
                    wrong.projected = 20;
                }
                "queue" => wrong.queue_debit = Decimal::ONE,
                "debit" => {
                    wrong.debit = if family == InstrumentFamily::Future {
                        Decimal::new(1, 2)
                    } else {
                        Decimal::new(1251, 2)
                    };
                    wrong.remaining = Decimal::from(100) - wrong.debit;
                }
                _ => unreachable!(),
            }
            assert!(
                journal
                    .admit_derivative(order.clone(), proof(wrong, at))
                    .is_err(),
                "{change}"
            );
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert!(journal.requests().is_empty());
        let routing = journal.local_contracts();
        assert!(!routing.active());
        let rub =
            |cents| Money::from_decimal_exact(Decimal::new(cents, 2), Currency::RUB()).unwrap();
        let quote = DerivativeOrderPreview {
            account_id: account,
            instrument_id: order.instrument(),
            side: OrderSide::Buy,
            lots: order.lots(),
            max_lots: order.lots(),
            position_units: 0,
            projected_units: 10,
            required_cash: rub(2501),
            remaining_cash: rub(7499),
            commission: rub(1),
            exchange_limit_orders: true,
            observed_at: at,
        };
        let calculate = |equity| {
            risk.opening_funding(
                journal.rest_spot_baseline().unwrap(),
                std::slice::from_ref(&item),
                std::slice::from_ref(&order),
                &[quote],
                equity,
                rub(10_000),
            )
        };
        assert!(calculate(100_000_000_001).is_err());
        let priced = calculate(100_000_000_000).unwrap();
        assert_eq!(priced.debit, funding.debit);
        assert_eq!(priced.remaining, funding.remaining);
        assert_eq!(priced.fees_nanos, funding.fees_nanos);
        journal
            .admit_derivative(order.clone(), proof(priced, at))
            .unwrap();
        assert!(routing.active());
        assert_eq!(routing.has_day(order.instrument()), tif == TimeInForce::Day);
        drop(journal);
        let mut journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        assert_eq!(journal.pending(), vec![cmd.command_id]);
        assert!(journal.local_contracts().active());
        assert_eq!(
            journal.local_contracts().has_day(order.instrument()),
            tif == TimeInForce::Day
        );
        assert!(journal.undispatched_queue().unwrap().is_empty());
        let retained = journal.order(cmd.command_id).unwrap();
        if triggered {
            crate::recovery::verify_retained_release(retained, &native, event).unwrap();
        } else {
            assert_eq!(retained.retained_event(&native).unwrap(), Some(event));
        }
        assert_eq!(
            retained.request_body().unwrap(),
            order.request_body().unwrap()
        );
        assert!(
            journal
                .admit_derivative(order.clone(), proof(funding, at))
                .is_err()
        );
        drop(journal);
        assert!(OrderJournal::reopen(&path, "account").is_err());
        assert_eq!(
            OrderJournal::read_order_submissions(&path, "account", anchor).unwrap()[0].submitted,
            Some(event)
        );
        let original = std::fs::read_to_string(&path).unwrap();
        verify_contract_factory(
            &path,
            item.clone(),
            terms.clone(),
            native.trader_id(),
            &risk,
            triggered,
        );

        if lot_size == 10 {
            let mut verified = item.clone();
            verified.manifest.expected_activation = Some(1.into());
            verified.manifest.expected_expiry = Some((at.as_u64() + 1_000).into());
            let class = crate::class_recovery::ClassScope {
                verified,
                book: std::sync::Arc::new(TermsBook::new(vec![terms.clone()]).unwrap()),
                listings: std::sync::Arc::default(),
                max_short_lots: None,
                asset_wallet: None,
                max_age_ns: 1_000,
                max_pages: 1,
            };
            let replay = |journal: &OrderJournal| {
                let mut history = journal.rest_spot_baseline().unwrap().clone();
                history.as_of = (at.as_u64() + 20).into();
                crate::class_recovery::check_local_contract_replay(
                    &path,
                    &class,
                    journal,
                    &history,
                    &[],
                    &cache,
                );
            };
            verify_unfilled_contract_recovery(&path, &order, tif, &class.book, replay);
            replay(&OrderJournal::reopen_scoped(&path, "account", anchor).unwrap());
        } else {
            crate::history_recovery::tests::verify_local_contract_settlement(
                &path,
                &item,
                &TermsBook::new(vec![terms.clone()]).unwrap(),
                &order,
                &risk,
                &cache,
                snapshot,
            );
        }
        verify_contract_factory(&path, item, terms, native.trader_id(), &risk, triggered);
        let without_receipt = original
            .lines()
            .filter(|row| !row.contains("DirectAdmission"))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&path, without_receipt + "\n").unwrap();
        assert!(OrderJournal::reopen_scoped(&path, "account", anchor).is_err());
    }

    fn verify_pending_purchase(
        path: &Path,
        original: &SubmitOrder,
        item: &VerifiedInstrument,
        client: ClientId,
    ) {
        let before = std::fs::read(path).unwrap();
        let journal =
            OrderJournal::reopen_scoped(path, "account", Some(original.instrument_id)).unwrap();
        journal
            .check_contract_command(client, original, item)
            .unwrap();
        let other = ClientId::from("OTHER");
        assert!(
            journal
                .check_contract_command(other, original, item)
                .is_err()
        );
        let mut changed = item.clone();
        changed.terms_id.push_str("-changed");
        assert!(
            journal
                .check_contract_command(client, original, &changed)
                .is_err()
        );

        for case in [
            "id", "init", "route", "side", "price", "quantity", "tif", "strategy", "reduce",
        ] {
            let mut cmd = original.clone();
            match case {
                "id" => cmd.command_id = UUID4::new(),
                "init" => cmd.order_init.event_id = UUID4::new(),
                "route" => cmd.client_id = Some(other),
                "side" => cmd.order_init.order_side = OrderSide::Sell,
                "price" => cmd.order_init.price = Some(Price::from("1.26")),
                "quantity" => cmd.order_init.quantity = Quantity::from(20),
                "tif" => {
                    cmd.order_init.time_in_force =
                        if cmd.order_init.time_in_force == TimeInForce::Day {
                            TimeInForce::Ioc
                        } else {
                            TimeInForce::Day
                        }
                }
                "strategy" => {
                    cmd.strategy_id = StrategyId::from("OTHER-001");
                    cmd.order_init.strategy_id = cmd.strategy_id;
                }
                "reduce" => cmd.order_init.reduce_only = true,
                _ => unreachable!(),
            }
            assert!(
                journal.check_contract_command(client, &cmd, item).is_err(),
                "{case}"
            );
        }
        assert_eq!(std::fs::read(path).unwrap(), before);
    }

    fn verify_interrupted_contract(
        source: &Path,
        item: &VerifiedInstrument,
        terms: &DatedTerms,
        native: &OrderAny,
        order: &PreparedOrder,
        proof: DerivativeAdmission,
    ) {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_common::{
            cache::CacheView, clock::VirtualClock, factories::ExecutionClientFactory,
        };
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::events::OrderEventAny;

        use crate::execution_client::{
            TBankProductionExecutionConfig, TBankProductionExecutionFactory,
            TBankReconciliationConfig,
        };

        let path = source.with_file_name("interrupted.jsonl");
        std::fs::copy(source, &path).unwrap();
        let before = std::fs::read(&path).unwrap();
        let client = ClientId::from("TBANK");
        let id = native.client_order_id();
        let config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "fixture".into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![item.clone()],
            },
            instrument: terms.instrument,
            terms: vec![terms.clone()],
            max_age_ns: 30_000_000_000,
            additional_instruments: vec![],
        };
        let cache = Rc::new(RefCell::new(Cache::default()));
        let mut clock = VirtualClock::new();
        clock.advance_time(native.ts_last(), true);
        let clock = Rc::new(RefCell::new(clock));
        let create = |name| {
            TBankProductionExecutionFactory.create(
                native.trader_id(),
                name,
                &config,
                CacheView::new(cache.clone()),
                clock.clone(),
            )
        };
        assert!(create("OTHER").is_err());
        let adapter = create("TBANK").unwrap();
        assert!(adapter.retained_undispatched_orders().is_err());
        drop(adapter);
        assert_eq!(std::fs::read(&path).unwrap(), before);
        cache
            .borrow_mut()
            .add_order(native.clone(), None, Some(client), false)
            .unwrap();
        let cause = order
            .derivative_release
            .as_ref()
            .map_or(native.init_id(), |t| t.release.event_id);
        let mut fenced = Vec::new();

        for attempt in 0..3 {
            let adapter = create("TBANK").unwrap();
            assert_eq!(
                adapter.retained_undispatched_orders().unwrap(),
                vec![(id, cause)]
            );

            if attempt == 0 {
                // Simulate process loss after the journal fence, before the cache write.
                drop(adapter);
                fenced = std::fs::read(&path).unwrap();
                assert!(fenced.starts_with(&before) && fenced.len() > before.len());
                continue;
            }
            let mut engine = ExecutionEngine::new(clock.clone(), cache.clone(), None);
            engine.register_client(adapter).unwrap();
            engine.recover_retained_order_terminal(client, &[]).unwrap();
            let recovered = cache.borrow().try_order_owned(&id).unwrap();
            assert_eq!(recovered.status(), OrderStatus::Denied);
            let [prior @ .., OrderEventAny::Denied(denied)] = recovered.events_ref() else {
                panic!("expected exactly one native denial");
            };
            assert_eq!(prior, native.events_ref());
            assert_eq!(denied.causation_id, Some(cause));
            assert_eq!(std::fs::read(&path).unwrap(), fenced);
        }
        let open = || OrderJournal::reopen_scoped(&path, "account", Some(terms.instrument));
        let mut journal = open().unwrap();
        assert!(journal.requests().is_empty());
        assert!(!journal.local_contracts().active());
        assert!(journal.contract_queue_resolved(false).unwrap());
        let command = SubmitOrder::from_order(
            native,
            native.trader_id(),
            Some(client),
            None,
            order.request_id(),
            native.ts_last(),
        );
        assert!(
            journal
                .check_contract_command(client, &command, item)
                .is_err()
        );
        assert!(journal.admit_derivative(order.clone(), proof).is_err());
        drop(journal);
        assert_eq!(std::fs::read(&path).unwrap(), fenced);
        std::fs::write(&path, [&fenced[..], &fenced[before.len()..]].concat()).unwrap();
        assert!(open().is_err());
        let wrong = String::from_utf8(fenced[before.len()..].to_vec())
            .unwrap()
            .replace(&native.init_id().to_string(), &UUID4::new().to_string());
        std::fs::write(&path, [before.as_slice(), wrong.as_bytes()].concat()).unwrap();
        assert!(open().is_err());
        std::fs::write(&path, &fenced).unwrap();
    }

    fn verify_contract_factory(
        path: &Path,
        item: VerifiedInstrument,
        terms: DatedTerms,
        trader: TraderId,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        triggered: bool,
    ) {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_common::{
            cache::CacheView, clock::VirtualClock, factories::ExecutionClientFactory,
        };

        use crate::execution_client::{
            TBankProductionExecutionConfig, TBankProductionExecutionFactory,
            TBankReconciliationConfig,
        };

        let mut config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "fixture".into(),
                journal_path: path.into(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![item],
            },
            instrument: terms.instrument,
            terms: vec![terms],
            max_age_ns: 30_000_000_000,
            additional_instruments: vec![],
        };
        let create = |config: &TBankProductionExecutionConfig| {
            TBankProductionExecutionFactory.create(
                trader,
                "TBANK",
                config,
                CacheView::new(Rc::new(RefCell::new(Cache::default()))),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
        };
        let before = std::fs::read(path).unwrap();
        let client = create(&config).unwrap();
        assert!(client.requires_durable_execution_facts());
        assert!(!client.settles_contract_expirations());
        assert!(create(&config).is_err());
        drop(client);
        let policy = if triggered {
            config
                .clone()
                .with_derivative_trigger_purchase(risk.clone())
        } else {
            config.clone().with_derivative_purchase(risk.clone())
        }
        .unwrap();
        let resumed = TBankProductionExecutionFactory
            .create(
                trader,
                "TBANK",
                policy.as_ref(),
                CacheView::new(Rc::new(RefCell::new(Cache::default()))),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .unwrap();
        assert!(!resumed.requires_netting_reduction_target());
        assert!(resumed.requires_durable_execution_facts());
        drop(resumed);
        let resume = |profile| {
            let policy = config.clone().with_derivative_long_only(profile).unwrap();
            TBankProductionExecutionFactory.create(
                trader,
                "TBANK",
                policy.as_ref(),
                CacheView::new(Rc::new(RefCell::new(Cache::default()))),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
        };

        let conditional = config
            .clone()
            .with_derivative_trigger_long_only(risk.clone())
            .unwrap();
        let paired = OrderJournal::reopen_scoped(path, "account", Some(config.instrument))
            .unwrap()
            .has_protective_exit();
        let result = TBankProductionExecutionFactory.create(
            trader,
            "TBANK",
            conditional.as_ref(),
            CacheView::new(Rc::new(RefCell::new(Cache::default()))),
            Rc::new(RefCell::new(VirtualClock::new())),
        );
        assert_eq!(result.is_ok(), paired);
        drop(result);

        if triggered {
            assert!(resume(risk.clone()).is_err());
            assert_eq!(std::fs::read(path).unwrap(), before);
            return;
        }
        let resumed = resume(risk.clone()).unwrap();
        assert!(resumed.requires_netting_reduction_target());
        drop(resumed);
        assert!(
            config
                .clone()
                .with_derivative_cycles(risk.clone(), 1)
                .is_err()
        );
        let cycles = config
            .clone()
            .with_derivative_cycles(risk.clone(), 2)
            .unwrap();
        let bounded = TBankProductionExecutionFactory
            .create(
                trader,
                "TBANK",
                cycles.as_ref(),
                CacheView::new(Rc::new(RefCell::new(Cache::default()))),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .unwrap();
        assert!(bounded.requires_netting_reduction_target());
        assert!(bounded.requires_durable_execution_facts());
        drop(bounded);
        let mut altered = risk.clone();
        altered.min_free_rub_nanos += 1;
        assert!(resume(altered).is_err());
        config.reconciliation.instruments[0].manifest.position_uid = "foreign".into();
        assert!(create(&config).is_err());
        assert_eq!(std::fs::read(path).unwrap(), before);
    }

    fn verify_unfilled_contract_recovery(
        path: &Path,
        order: &PreparedOrder,
        tif: TimeInForce,
        book: &TermsBook,
        replay: impl Fn(&OrderJournal),
    ) {
        use nautilus_model::enums::OrderStatus;
        use serde_json::json;

        use crate::execution::SandboxOrderClient;

        let id = order.request_id();
        let anchor = Some(order.instrument());
        let at = UnixNanos::from(order.prepared_at().as_u64() + 10);
        let query = GenerateOrderStatusReports::new(
            UUID4::new(),
            at,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let reopen = || {
            SandboxOrderClient::reopen_production(
                path,
                "account",
                "fixture".into(),
                1,
                order.instrument(),
                None,
            )
            .unwrap()
        };
        let zero = json!({"units":"0","nano":0,"currency":"rub"});
        let mut row = json!({
            "orderId":"venue", "orderRequestId":id.to_string(), "instrumentUid":order.uid(),
            "direction":"ORDER_DIRECTION_BUY", "orderType":"ORDER_TYPE_LIMIT",
            "timeInForce":order.request_body().unwrap()["timeInForce"],
            "orderDate":"1970-01-01T21:00:00Z", "lotsRequested":"1", "lotsExecuted":"0",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_CANCELLED",
            "initialSecurityPrice":{"units":"1","nano":250_000_000,"currency":if order.has_futures_tick() {"pt."} else {"rub"}},
            "executedOrderPrice":zero, "executedCommission":zero, "serviceCommission":zero,
            "stages":[], "message":"ignored broker text",
        });
        let initial = std::fs::read(path).unwrap();
        let mut journal = OrderJournal::reopen_scoped(path, "account", anchor).unwrap();
        let bare = BrokerOrderObservation::decode(order, row.clone(), at).unwrap();
        assert!(journal.observe(bare).is_err());
        drop(journal);
        let mut owner = reopen();

        for (field, value) in [
            ("accountId", json!("another")),
            ("priceType", json!("invalid")),
            ("timeInForce", json!("TIME_IN_FORCE_FILL_OR_KILL")),
            ("instrumentUid", json!("wrong")),
            ("orderDate", json!(null)),
            ("stages", json!(null)),
            (
                "executedOrderPrice",
                json!({"units":"1","nano":0,"currency":"rub"}),
            ),
            (
                "serviceCommission",
                json!({"units":"0","nano":1,"currency":"rub"}),
            ),
            ("executedCommission", json!(null)),
            (
                "initialSecurityPrice",
                json!({"units":"1","nano":250_000_000,"currency":"usd"}),
            ),
        ] {
            let mut bad = row.clone();
            bad[field] = value;
            assert!(owner.record_order_state(id, bad, at).is_err(), "{field}");
        }
        let mut bad = row.clone();
        bad["initialSecurityPrice"]["nano"] = json!(250_000_001);
        assert!(owner.record_order_state(id, bad, at).is_err());
        let mut fill = row.clone();
        fill["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_FILL");
        fill["lotsExecuted"] = json!("1");
        assert!(owner.record_order_state(id, fill, at).is_err());
        assert_eq!(std::fs::read(path).unwrap(), initial);
        let mut new = row.clone();
        new["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_NEW");
        if tif == TimeInForce::Day {
            let observed = owner.record_order_state(id, new.clone(), at).unwrap();
            let decode = |rows| {
                crate::reconciliation::decode_derivative_orders(
                    &json!({"orders":rows}),
                    owner.journal(),
                    book,
                    at,
                )
            };
            assert_eq!(decode(vec![new.clone()]).unwrap(), vec![observed]);
            assert!(decode(vec![new.clone(), new.clone()]).is_err());
            for (field, value) in [
                ("accountId", json!("foreign")),
                ("orderRequestId", json!(UUID4::new().to_string())),
                ("orderId", json!("foreign")),
                (
                    "initialSecurityPrice",
                    json!({"units":"1","currency":"rub","nano":1}),
                ),
            ] {
                let mut changed = new.clone();
                changed[field] = value;
                assert!(decode(vec![changed]).is_err(), "{field}");
            }
            let accepted = std::fs::read(path).unwrap();
            owner
                .record_order_state(id, new, UnixNanos::from(at.as_u64() + 1))
                .unwrap();
            assert_eq!(std::fs::read(path).unwrap(), accepted);
            drop(owner);
            owner = reopen();
            let reports = owner
                .journal()
                .retained_order_status_reports(&query)
                .unwrap();
            assert_eq!(reports[0].order_status, OrderStatus::Accepted);
            assert_eq!(owner.journal().pending(), vec![id]);
            assert!(
                owner
                    .journal()
                    .verify_unfilled_contract(id, row.clone(), at)
                    .is_err()
            );
            replay(owner.journal());
        } else {
            assert!(owner.record_order_state(id, new, at).is_err());
            row["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_REJECTED");
        }
        let terminal = owner.record_order_state(id, row.clone(), at).unwrap();
        drop(owner);
        let before = std::fs::read(path).unwrap();
        let mut owner = reopen();
        let later = UnixNanos::from(at.as_u64() + 1);
        let confirm = |evidence, time| owner.journal().verify_unfilled_contract(id, evidence, time);
        confirm(row.clone(), later).unwrap();
        assert!(confirm(row.clone(), UnixNanos::from(at.as_u64() - 1)).is_err());
        for (key, value) in [
            ("orderId", json!("other")),
            ("lotsExecuted", json!("1")),
            (
                "executedCommission",
                json!({"units":"0","nano":1,"currency":"rub"}),
            ),
            (
                "executionReportStatus",
                if tif == TimeInForce::Day {
                    json!("EXECUTION_REPORT_STATUS_REJECTED")
                } else {
                    json!("EXECUTION_REPORT_STATUS_CANCELLED")
                },
            ),
        ] {
            let mut changed = row.clone();
            changed[key] = value;
            assert!(confirm(changed, later).is_err(), "{key}");
        }
        assert_eq!(std::fs::read(path).unwrap(), before);
        assert_eq!(
            owner.record_order_state(id, row.clone(), later).unwrap(),
            terminal
        );
        row["initialSecurityPrice"]["nano"] = json!(250_000_001);
        assert!(owner.record_order_state(id, row, later).is_err());
        assert_eq!(std::fs::read(path).unwrap(), before);
        drop(owner);
        assert!(reopen().journal().pending().is_empty());
        let reports =
            OrderJournal::read_order_status_reports(path, "account", anchor, &query).unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].time_in_force, tif);
        assert_eq!(
            reports[0].order_status,
            if tif == TimeInForce::Day {
                OrderStatus::Canceled
            } else {
                OrderStatus::Rejected
            }
        );
        let data = std::fs::read_to_string(path).unwrap();
        assert!(!data.contains("ignored broker text"));
        let changed = data.replace(r#""nano":250000000"#, r#""nano":250000001"#);
        assert_ne!(changed, data);
        let broken = path.with_file_name("broken-unfilled.jsonl");
        std::fs::write(&broken, changed).unwrap();
        assert!(OrderJournal::reopen_scoped(&broken, "account", anchor).is_err());
    }

    #[rstest::rstest]
    fn opening_requests_are_reserved_before_dispatch_and_after_restart(
        #[values(false, true)] production: bool,
        #[values("client", "request", "uppercase", "compact")] collision: &str,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opening.jsonl");
        let order = prepared();
        let command = order.request_id();
        let anchor = production.then_some(order.instrument());
        let request = match collision {
            "client" => order.client_order_id().to_string(),
            "request" => command.to_string(),
            "uppercase" => command.to_string().to_ascii_uppercase(),
            "compact" => command.to_string().replace('-', ""),
            _ => unreachable!(),
        };
        let mut journal = OrderJournal::create_scoped(&path, "account", anchor).unwrap();
        journal
            .retain_rest_spot_baseline(opening_history(&request))
            .unwrap();
        let original = std::fs::read(&path).unwrap();

        for _ in 0..2 {
            let e = journal.admit_submit(order.clone()).unwrap_err();
            assert!(e.to_string().contains("opening request identity"));
            assert!(journal.requests().is_empty());
            assert_eq!(
                journal.proves_not_dispatched(command),
                collision == "client"
            );
            assert_eq!(std::fs::read(&path).unwrap(), original);
            drop(journal);
            journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        }

        let query = GenerateOrderStatusReport::new(
            UUID4::new(),
            20.into(),
            Some(order.instrument()),
            Some(ClientOrderId::from(request.as_str())),
            Some(VenueOrderId::from("external-venue")),
            None,
            None,
            None,
        );
        assert_eq!(
            journal.opening_order(&query).unwrap().unwrap().1.request_id,
            request
        );
    }

    #[rstest::rstest]
    fn opening_request_cannot_be_reused_for_a_mutation(#[values(false, true)] production: bool) {
        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cancel.jsonl");
        let order = prepared();
        let id = order.client_order_id();
        let target = order.request_id();
        let command = UUID4::new();
        let anchor = production.then_some(order.instrument());
        let mut journal = OrderJournal::create_scoped(&path, "account", anchor).unwrap();
        journal
            .retain_rest_spot_baseline(opening_history(command.as_str()))
            .unwrap();
        journal.admit_submit(order).unwrap();
        let venue = VenueOrderId::from("local-venue");
        journal
            .observe(BrokerOrderObservation {
                request_id: target,
                venue_order_id: venue.to_string(),
                status: BrokerOrderStatus::New,
                lots_requested: 2,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 15.into(),
                order_date: Some(11.into()),
            })
            .unwrap();
        drop(journal);
        let mut journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        assert!(!journal.modify_undispatched(id, venue, command));
        assert!(!journal.cancel_undispatched(id, venue, command));
        assert!(journal.validate_cancel_identity(command, target).is_err());
        assert!(journal.admit_cancel(command, target, 16.into()).is_err());
        let fresh = UUID4::new();
        assert!(journal.cancel_undispatched(id, venue, fresh));
        journal.admit_cancel(fresh, target, 16.into()).unwrap();
        journal.validate_cancel_identity(fresh, target).unwrap();
    }

    #[rstest::rstest]
    fn recovery_batch_requires_one_current_report_per_cash_request(
        #[values(InstrumentFamily::Share, InstrumentFamily::Fund)] family: InstrumentFamily,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        let (mut item, terms) = crate::orders::tests::fixture();
        item.manifest.family = family;
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let mut reports = Vec::new();

        for name in ["first", "second"] {
            let order = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from(name),
                &item,
                &terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                20.into(),
                Some(100.into()),
                11.into(),
                5,
            )
            .unwrap();
            let observation = BrokerOrderObservation {
                request_id: order.request_id(),
                venue_order_id: format!("venue-{name}"),
                status: crate::orders::BrokerOrderStatus::Cancelled,
                lots_requested: order.lots(),
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 15.into(),
                order_date: Some(12.into()),
            };
            reports.push(
                crate::reports::order_report(
                    journal.report_account().unwrap(),
                    &order,
                    &observation,
                )
                .unwrap(),
            );
            journal.admit_submit(order).unwrap();
            journal.observe(observation).unwrap();
        }
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        let cache = Cache::default();
        let verify = |cut: &[OrderStatusReport]| {
            journal.verify_recovery_batch(
                &cache,
                ClientId::from("TBANK"),
                TraderId::from("TESTER-001"),
                std::slice::from_ref(&item),
                cut,
            )
        };
        reports.reverse();
        verify(&reports).unwrap();
        assert!(verify(&reports[..1]).is_err());
        assert!(verify(&[reports[0].clone(), reports[0].clone()]).is_err());
        reports[1].venue_order_id = reports[0].venue_order_id;
        assert!(verify(&reports).is_err());
    }

    #[rstest::rstest]
    fn production_observer_rejects_receipts_without_broker_intents(
        #[values(false, true)] list: bool,
    ) {
        use crate::class_recovery::ClassScope;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("observer.jsonl");
        let client = ClientId::from("TBANK");
        let instrument = prepared().instrument();
        let anchor = Some(instrument);
        let mut journal = OrderJournal::create_scoped(&path, "account", anchor).unwrap();
        ClassScope::check_observer_journal(&journal, instrument).unwrap();
        let (cache, pair) = crate::order_list::tests::cash_pair(client, instrument);
        let legs = crate::order_list::list_commands(
            &cache,
            crate::tbank::Environment::Sandbox,
            client,
            pair.trader_id,
            instrument,
            &pair,
        )
        .unwrap();

        if list {
            journal
                .retain_list_admission(&cache, client, &legs, &crate::orders::tests::fixture().0)
                .unwrap();
        } else {
            let mut receipt = QueueReceipt::new(client, &legs[0]);
            receipt.list = None;
            receipt.delivery = Some(OrderInstruction::LimitIoc);
            let record = Record::QueuedDelivery(receipt);
            journal.validate(&record).unwrap();
            journal.append(&record).unwrap();
        }
        let bytes = std::fs::read(&path).unwrap();

        for _ in 0..2 {
            assert!(journal.requests().is_empty());
            assert!(ClassScope::check_observer_journal(&journal, instrument).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            drop(journal);
            journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        }
    }

    #[rstest::rstest]
    fn opening_request_conflicts_with_queue_in_either_append_order(
        #[values(false, true)] opening_first: bool,
        #[values("client", "command", "parent")] collision: &str,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let client = ClientId::from("TBANK");
        let instrument = prepared().instrument();
        let (cache, list) = crate::order_list::tests::cash_pair(client, instrument);
        let legs = crate::order_list::list_commands(
            &cache,
            crate::tbank::Environment::Sandbox,
            client,
            list.trader_id,
            instrument,
            &list,
        )
        .unwrap();
        let external = match collision {
            "client" => legs[1].client_order_id.to_string(),
            "command" => legs[1].command_id.to_string(),
            "parent" => list.command_id.to_string(),
            _ => unreachable!(),
        };
        let history = opening_history(&external);
        let retain = |journal: &OrderJournal| {
            journal.retain_list_admission(&cache, client, &legs, &crate::orders::tests::fixture().0)
        };

        if opening_first {
            journal.retain_rest_spot_baseline(history).unwrap();
            assert!(retain(&journal).is_err());
        } else {
            retain(&journal).unwrap();
            assert!(journal.retain_rest_spot_baseline(history).is_err());
        }
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        assert_eq!(journal.has_pending_list_members().unwrap(), !opening_first);
        assert_eq!(journal.rest_spot_baseline().is_some(), opening_first);
        assert!(journal.requests().is_empty());

        if !opening_first {
            let history = opening_history(&external);
            assert!(journal.verify_external_clients(&history).is_err());
            journal
                .verify_external_clients(&opening_history("unrelated"))
                .unwrap();
        }
    }

    #[rstest::rstest]
    fn external_request_ownership_survives_restart(
        #[values(false, true)] production: bool,
        #[values("4", "5", "7")] version: &str,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opening.jsonl");
        let anchor = production.then_some(prepared().instrument());
        let mut journal = OrderJournal::create_scoped(&path, "account", anchor).unwrap();
        let key = format!("01234567-89ab-{version}def-8123-456789abcdef");
        let alias = key.to_uppercase().replace('-', "");
        let history = opening_history(&key);
        let owner = history.orders["external"].venue_order_id;
        let other = VenueOrderId::from("other-venue");
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        let bytes = std::fs::read(&path).unwrap();

        for _ in 0..2 {
            journal.verify_external_clients(&history).unwrap();
            journal
                .verify_external_requests([(owner, alias.as_str())])
                .unwrap();
            let mut swapped = history.clone();
            swapped.orders.get_mut("external").unwrap().request_id = alias.clone();
            // The normalization is for collision detection only.
            assert!(history.verify_legacy_order_identities(&swapped).is_err());
            swapped.orders.get_mut("external").unwrap().venue_order_id = other;
            assert!(journal.verify_external_clients(&swapped).is_err());
            assert!(
                journal
                    .verify_external_requests([(owner, "new"), (other, &alias)])
                    .is_err()
            );
            journal
                .verify_external_requests([(owner, "NEW"), (other, "new")])
                .unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            drop(journal);
            journal = OrderJournal::reopen_scoped(&path, "account", anchor).unwrap();
        }
    }

    #[rstest::rstest]
    fn external_requests_cannot_reuse_local_commands_or_each_other(
        #[values("4", "5", "7")] version: &str,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("requests.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let order = prepared();
        let command = order.request_id().to_string().to_uppercase();
        journal.admit_submit(order).unwrap();
        let a = VenueOrderId::from("external-a");
        let b = VenueOrderId::from("external-b");
        assert!(
            journal
                .verify_external_requests([(a, command.as_str())])
                .is_err()
        );
        let key = format!("12345678-9abc-{version}def-8123-456789abcdef");
        let alias = key.replace('-', "");
        assert!(
            journal
                .verify_external_requests([(a, key.as_str()), (b, &alias)])
                .is_err()
        );
        journal
            .verify_external_requests([(a, key.as_str()), (b, "different")])
            .unwrap();
    }

    #[rstest::rstest]
    fn opening_request_aliases_cannot_claim_two_venue_orders() {
        let command = UUID4::new();
        let mut history = opening_history(command.as_str());
        let mut second = history.executions[0].clone();
        second.operation_id = "second".into();
        second.trades[0].id = "second-trade".into();
        history.executions.push(second);
        let mut order = history.orders["external"].clone();
        order.venue_order_id = VenueOrderId::from("second-venue");
        order.request_id = command.to_string().replace('-', "");
        history.orders.insert("second".into(), order);
        assert!(history.validate_opening_orders().is_err());
        history.orders.get_mut("second").unwrap().request_id = UUID4::new().to_string();
        history.validate_opening_orders().unwrap();
    }

    #[rstest::rstest]
    fn modification_recovery_requires_an_unused_command_and_healthy_journal() {
        use crate::orders::BrokerOrderStatus;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let order = prepared();
        let id = order.client_order_id();
        let target = order.request_id();
        let venue = VenueOrderId::from("venue");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order).unwrap();
        journal
            .observe(BrokerOrderObservation {
                request_id: target,
                venue_order_id: venue.to_string(),
                status: BrokerOrderStatus::New,
                lots_requested: 2,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 15_u64.into(),
                order_date: Some(11_u64.into()),
            })
            .unwrap();
        let command = UUID4::new();
        assert!(journal.cancel_undispatched(id, venue, command));
        assert!(!journal.cancel_undispatched(id, venue, target));
        assert!(!journal.cancel_undispatched(id, VenueOrderId::from("other"), command));
        assert!(journal.modify_undispatched(id, venue, command));
        journal
            .admit_cancel(command, target, 16_u64.into())
            .unwrap();
        assert!(!journal.modify_undispatched(id, venue, command));
        drop(journal);
        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        assert!(!journal.modify_undispatched(id, venue, command));
        let unused = UUID4::new();
        assert!(!journal.cancel_undispatched(id, venue, command));
        assert!(!journal.cancel_undispatched(id, venue, unused));
        assert!(journal.modify_undispatched(id, venue, unused));
        journal.poisoned = true;
        assert!(!journal.modify_undispatched(id, venue, unused));
    }

    #[rstest::rstest]
    fn production_journal_rejects_sandbox_and_out_of_scope_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("production.jsonl");
        let order = prepared();
        let symbol = order.instrument();
        let mut journal = OrderJournal::create_scoped(&path, "account", Some(symbol)).unwrap();
        assert!(journal.admit_submit(order).is_err());
        drop(journal);
        assert!(OrderJournal::reopen(&path, "account").is_err());
        assert!(
            OrderJournal::reopen_scoped(&path, "account", Some("OTHER.MOEX".parse().unwrap()))
                .is_err()
        );
        assert!(OrderJournal::reopen_scoped(&path, "account", Some(symbol)).is_ok());
    }

    fn limit_order(
        side: OrderSide,
        tif: i32,
        price: &str,
        production: bool,
        quantity: i64,
    ) -> PreparedOrder {
        use nautilus_common::messages::execution::SubmitOrder;
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            identifiers::ClientId,
            orders::{Order, builder::OrderTestBuilder},
            types::{Price, Quantity},
        };

        let (instrument, terms) = crate::orders::tests::fixture();
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(side)
            .quantity(Quantity::from(quantity))
            .price(Price::from(price))
            .time_in_force(match tif {
                1 => TimeInForce::Day,
                2 => TimeInForce::Ioc,
                3 => TimeInForce::Fok,
                _ => panic!("expected limit"),
            })
            .build();
        let cmd = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            Some(ClientId::from("TBANK")),
            None,
            UUID4::new(),
            10.into(),
        );
        let mut order =
            PreparedOrder::from_command("account", &cmd, &instrument, &terms, 12.into(), 5)
                .unwrap();
        let account = crate::recovery::tests::working_account(production);
        order.initial_submission_event(&cmd, account, None, 12.into());
        order
    }

    #[rstest::rstest]
    fn opening_terms_require_matching_terminal_journal_evidence(
        #[values(false, true)] production: bool,
        #[values(1, 2, 3)] tif: i32,
    ) {
        use nautilus_model::{enums::OrderType, financial::ExactMoney};
        use serde_json::json;

        use crate::{
            history_recovery::{replay, tests::spot_fixture},
            orders::BrokerOrderStatus,
            reports::AllocatedTradeCost,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opening-limit.jsonl");
        let intent = limit_order(OrderSide::Buy, tif, "101.00", production, 10);
        let scope = production.then_some(intent.instrument());
        let request = intent.request_id();
        let account = crate::recovery::tests::working_account(production);
        let (issue, _) = crate::orders::tests::fixture();
        let cash = |amount_nanos| ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos,
        };
        let (start, end, _, mut inventory, mut rows) = spot_fixture();
        inventory.holdings[0].instrument = issue.manifest.mapping.instrument;
        inventory.holdings[0]
            .uid
            .clone_from(&issue.manifest.mapping.uid);
        inventory.holdings[0]
            .position_uid
            .clone_from(&issue.manifest.position_uid);
        rows[1]["instrumentUid"] = json!(issue.manifest.mapping.uid);
        rows[1]["positionUid"] = json!(issue.manifest.position_uid);
        let mut history = replay(
            "account",
            start,
            end,
            rows,
            &inventory,
            std::slice::from_ref(&issue),
        )
        .unwrap();
        let mut external_history = history.clone();
        let execution = &mut history.executions[0];
        let filled_at = execution.trades[0].at;
        let placed_at = UnixNanos::from(filled_at.as_u64() - 1);
        let stage = BrokerFillStage {
            trade_id: "trade".into(),
            lots: 1,
            price: cash(10_000_000_000),
            execution_at: filled_at,
        };
        let observed = BrokerOrderObservation {
            request_id: request,
            venue_order_id: "buy".into(),
            status: BrokerOrderStatus::Filled,
            lots_requested: 1,
            lots_executed: 1,
            actual_commission: Some(cash(3_000_000_000)),
            stages: vec![stage.clone()],
            observed_at: end,
            order_date: Some(placed_at),
        };
        let mut writer = crate::recovery::tests::working_journal(&path, production);
        writer.admit_submit(intent).unwrap();
        writer.observe(observed).unwrap();
        writer
            .retain_costs(
                request,
                MatchedCosts {
                    bond_cash: None,
                    operation_id: "buy".into(),
                    costs: vec![AllocatedTradeCost {
                        stage,
                        commission: cash(3_000_000_000),
                    }],
                },
            )
            .unwrap();
        drop(writer);
        let journal = OrderJournal::read_scoped(&path, "account", scope).unwrap();
        let order = HistoricalSpotOrder {
            venue_order_id: VenueOrderId::from("buy"),
            request_id: request.to_string(),
            order_type: OrderType::Limit,
            placed_at,
        };
        let mut state = json!({"lotsRequested":"1","lotsExecuted":"1",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL"});
        execution.confirm_opening(&order, &issue, &state).unwrap();
        let read = |row: &HistoricalSpotExecution, placed: &HistoricalSpotOrder| {
            row.opening
                .as_ref()
                .unwrap()
                .report_with_journal(account, row, placed, &issue, end, &journal)
        };
        let OpeningOrderEvidence::Complete(report) = read(execution, &order).unwrap() else {
            panic!("retained terms missing");
        };
        assert_eq!(
            report.price.unwrap().as_decimal(),
            rust_decimal::Decimal::from(101)
        );
        assert_eq!(
            report.time_in_force,
            journal
                .order(request)
                .unwrap()
                .instruction()
                .native_type()
                .1
        );
        assert_eq!(report.client_order_id.unwrap().as_str(), request.as_str());
        assert!(matches!(
            execution
                .opening
                .as_ref()
                .unwrap()
                .report_evidence(account, execution, &order, &issue, end)
                .unwrap(),
            OpeningOrderEvidence::Incomplete {
                missing_time_in_force: true,
                missing_limit_price: true
            }
        ));
        let mut external = order.clone();
        external.venue_order_id = VenueOrderId::from("external");
        external.request_id = journal
            .order(request)
            .unwrap()
            .client_order_id()
            .to_string();
        external_history.orders.insert("external".into(), external);
        assert!(journal.verify_external_clients(&external_history).is_err());
        external_history
            .orders
            .get_mut("external")
            .unwrap()
            .request_id = "independent".into();
        journal.verify_external_clients(&external_history).unwrap();

        let mut wrong = order.clone();
        wrong.request_id = UUID4::new().to_string();
        assert!(read(execution, &wrong).is_err());
        let mut changed = execution.clone();
        changed.trades[0].price_nanos += 1;
        assert!(read(&changed, &order).is_err());
        let mut changed = execution.clone();
        changed.commission_nanos += 1;
        assert!(read(&changed, &order).is_err());
        state["initialSecurityPrice"] = json!({"currency":"rub","units":"102"});
        execution.confirm_opening(&order, &issue, &state).unwrap();
        assert!(read(execution, &order).is_err());
        state["initialSecurityPrice"] = serde_json::Value::Null;
        state["timeInForce"] = json!(if tif == 1 {
            "TIME_IN_FORCE_FILL_AND_KILL"
        } else {
            "TIME_IN_FORCE_DAY"
        });
        execution.confirm_opening(&order, &issue, &state).unwrap();
        assert!(read(execution, &order).is_err());
    }

    #[rstest::rstest]
    fn rechecked_limit_preserves_trade_identity_and_stream_progress(
        #[values(false, true)] production: bool,
        #[values(1, 2, 3)] tif: i32,
    ) {
        use nautilus_model::financial::ExactMoney;

        use crate::{orders::BrokerOrderStatus, reports::AllocatedTradeCost};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("limit.jsonl");
        let order = limit_order(OrderSide::Buy, tif, "101.00", production, 20);
        let scope = production.then_some(order.instrument());
        let request = order.request_id();
        let cash = |amount_nanos| ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos,
        };
        let stages: Vec<_> = [14_u64, 15]
            .into_iter()
            .map(|at| BrokerFillStage {
                trade_id: format!("trade-{at}"),
                lots: 1,
                price: cash(100_000_000_000),
                execution_at: at.into(),
            })
            .collect();
        let filled = BrokerOrderObservation {
            request_id: request,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Filled,
            lots_requested: 2,
            lots_executed: 2,
            actual_commission: Some(cash(10_000_000)),
            stages: stages.clone(),
            observed_at: 16.into(),
            order_date: Some(13.into()),
        };
        let matched = MatchedCosts {
            bond_cash: None,
            operation_id: "venue".into(),
            costs: stages
                .iter()
                .map(|stage| AllocatedTradeCost {
                    stage: stage.clone(),
                    commission: cash(5_000_000),
                })
                .collect(),
        };
        let partial = PrivateOrderState {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "orders".into(),
            account: "account".into(),
            venue_order_id: "venue".into(),
            request_id: Some(request.to_string()),
            instrument_uid: order.uid().into(),
            side: OrderSide::Buy,
            status: BrokerOrderStatus::Partial,
            order_type: 1,
            time_in_force: tif,
            lot_size: 10,
            requested: 2,
            executed: 1,
            left: 1,
            cancelled: 0,
            created_at: filled.order_date,
            completion_at: None,
            received_at: 18.into(),
            trades: vec![PrivateTrade {
                trade_id: stages[0].trade_id.clone(),
                quantity: 10,
                quote_nanos: stages[0].price.amount_nanos,
                execution_at: stages[0].execution_at,
            }],
            provisional: false,
        };
        let mut journal = crate::recovery::tests::working_journal(&path, production);
        journal.admit_submit(order).unwrap();
        journal.observe(filled.clone()).unwrap();
        journal.retain_costs(request, matched.clone()).unwrap();
        // Recreate a conflict written before multi-stage prefixes were recognized.
        journal
            .commit(Record::ExecutionConflict(
                ExecutionConflictEvidence::PrivateState(partial.clone()),
            ))
            .unwrap();
        drop(journal);

        let mut journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        let writer = Arc::clone(&journal.writer);
        assert!(writer.lock().unwrap().queue_fenced);
        let mut recheck = |pair| {
            if production {
                journal.retain_rechecked_production_acknowledgement(pair, matched.clone())
            } else {
                journal.retain_rechecked_sandbox_acknowledgement(pair, matched.clone())
            }
        };
        let first = BrokerOrderObservation {
            observed_at: 19.into(),
            ..filled
        };
        let mut second = BrokerOrderObservation {
            observed_at: 20.into(),
            ..first.clone()
        };
        second.stages.reverse();
        let mut wrong = second.clone();
        wrong.stages[0].trade_id = "foreign".to_owned();
        assert!(recheck([first.clone(), wrong]).is_err());
        let mut missing = second.clone();
        missing.stages.pop();
        assert!(recheck([first.clone(), missing]).is_err());
        let mut stale = first.clone();
        stale.observed_at = partial.received_at;
        assert!(recheck([stale, first.clone()]).is_err());
        assert!(recheck([first.clone(), first.clone()]).is_err());
        assert!(writer.lock().unwrap().queue_fenced);
        recheck([first, second]).unwrap();
        assert!(!writer.lock().unwrap().queue_fenced);
        drop(writer);
        drop(journal);

        let mut journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        assert!(!journal.writer.lock().unwrap().queue_fenced);
        journal.require_consistent_executions().unwrap();
        assert_eq!(journal.matched_costs(request), Some(&matched));
        assert_eq!(journal.stages(request).unwrap(), stages);
        assert!(journal.observe_private_state(partial.clone()).is_err());
        journal
            .observe_private_state(PrivateOrderState {
                ordinal: 2,
                ..partial
            })
            .unwrap();
        assert!(journal.private_state("venue").is_none());
    }

    #[rstest::rstest]
    #[case::market(false, 1)]
    #[case::day_limit(true, 1)]
    #[case::ioc(true, 2)]
    #[case::fok(true, 3)]
    fn delayed_sandbox_acknowledgement_keeps_confirmed_fill_and_fee(
        #[case] limit: bool,
        #[case] tif: i32,
    ) {
        use nautilus_model::{enums::OrderSide, financial::ExactMoney};
        use rust_decimal::Decimal;

        use crate::{
            orders::{BrokerOrderStatus, OrderInstruction, tests::fixture},
            reports::AllocatedTradeCost,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("market.jsonl");
        let (instrument, terms) = fixture();
        let order = if tif > 1 {
            limit_order(OrderSide::Buy, tif, "101.00", false, 10)
        } else {
            PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("market"),
                &instrument,
                &terms,
                OrderSide::Buy,
                if limit {
                    OrderInstruction::LimitDay
                } else {
                    OrderInstruction::Market
                },
                Decimal::from(10),
                limit.then_some(Decimal::from(101)),
                12_u64.into(),
                5,
            )
            .unwrap()
        };
        let request = order.request_id();
        let cash = |amount_nanos| ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos,
        };
        let fee = cash(5_000_000);
        let stage = BrokerFillStage {
            trade_id: "venue".into(),
            lots: 1,
            price: cash(100_000_000_000),
            execution_at: 14_u64.into(),
        };
        let filled = BrokerOrderObservation {
            request_id: request,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Filled,
            lots_requested: 1,
            lots_executed: 1,
            actual_commission: Some(fee),
            stages: vec![stage.clone()],
            observed_at: 15_u64.into(),
            order_date: Some(if limit { 14_u64 } else { 13_u64 }.into()),
        };
        let matched = MatchedCosts {
            bond_cash: None,
            operation_id: "venue".into(),
            costs: vec![AllocatedTradeCost {
                stage,
                commission: fee,
            }],
        };
        let ack = PrivateOrderState {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "orders".into(),
            account: "account".into(),
            venue_order_id: filled.venue_order_id.clone(),
            request_id: Some(request.to_string()),
            instrument_uid: order.uid().into(),
            side: OrderSide::Buy,
            status: BrokerOrderStatus::New,
            order_type: if limit { 1 } else { 2 },
            time_in_force: tif,
            lot_size: 10,
            requested: 1,
            executed: 0,
            left: 1,
            cancelled: 0,
            created_at: Some(13_u64.into()),
            completion_at: None,
            received_at: 16_u64.into(),
            trades: vec![],
            provisional: false,
        };

        if tif > 1 {
            let sparse_path = dir.path().join("sparse.jsonl");
            let mut journal = OrderJournal::create(&sparse_path, "account").unwrap();
            journal.admit_submit(order.clone()).unwrap();
            let mut sparse = filled.clone();
            sparse.stages.clear();
            journal.observe(sparse.clone()).unwrap();
            assert!(journal.observe_private_state(ack.clone()).is_err());
            assert!(
                journal
                    .sparse_sandbox_acknowledgement_review()
                    .unwrap()
                    .is_some()
            );
            let observations = [18_u64, 19].map(|at| BrokerOrderObservation {
                observed_at: at.into(),
                ..sparse.clone()
            });

            for change in 0..6 {
                let mut bad = matched.clone();
                let mut reads = observations.clone();

                match change {
                    0 => bad.costs[0].commission.amount_nanos += 1,
                    1 => bad.costs[0].stage.execution_at = 13.into(),
                    2 => bad.costs[0].stage.trade_id = "other".into(),
                    3 => bad.costs[0].stage.price = cash(102_000_000_000),
                    4 => bad.costs[0].stage.price = cash(100_000_000_001),
                    _ => reads[1].actual_commission = None,
                }
                assert!(
                    journal
                        .retain_rechecked_sparse_acknowledgement(reads, bad)
                        .is_err()
                );
                assert!(journal.require_consistent_executions().is_err());
                assert!(journal.stages(request).unwrap().is_empty());
            }
            journal
                .retain_rechecked_sparse_acknowledgement(observations, matched.clone())
                .unwrap();
            drop(journal);
            let reopened = OrderJournal::reopen(&sparse_path, "account").unwrap();
            reopened.require_consistent_executions().unwrap();
            assert_eq!(reopened.matched_costs(request), Some(&matched));
            assert_eq!(reopened.stages(request).unwrap(), filled.stages);
        }
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order).unwrap();
        journal.observe(filled.clone()).unwrap();
        journal.retain_costs(request, matched.clone()).unwrap();

        if limit {
            for at in [11_u64, 15] {
                let mut impossible = ack.clone();
                impossible.created_at = Some(at.into());
                assert!(!journal.is_confirmed_operation_stream_observation(&impossible));
            }
            let mut completed = ack.clone();
            completed.completion_at = Some(14.into());
            assert!(!journal.is_confirmed_operation_stream_observation(&completed));
            let mut other = completed;
            other.completion_at = None;
            other.request_id = Some(UUID4::new().to_string());
            assert!(!journal.is_confirmed_operation_stream_observation(&other));
        }
        journal.observe_private_state(ack.clone()).unwrap();
        assert!(journal.private_state("venue").is_none());
        assert_eq!(journal.latest(request), Some(&filled));
        let trade = PrivateTrade {
            trade_id: "exchange-trade".into(),
            quantity: 10,
            quote_nanos: 100_000_000_000,
            execution_at: 14_u64.into(),
        };
        let confirmation = PrivateOrderState {
            ordinal: 2,
            status: BrokerOrderStatus::Filled,
            executed: 1,
            left: 0,
            trades: vec![trade.clone()],
            ..ack.clone()
        };
        assert!(journal.is_confirmed_operation_stream_observation(&confirmation));
        let mut wrong_tif = confirmation.clone();
        wrong_tif.time_in_force = if tif == 2 { 3 } else { 2 };
        assert!(!journal.is_confirmed_operation_stream_observation(&wrong_tif));
        let mut wrong_price = confirmation.clone();
        wrong_price.trades[0].quote_nanos += 1;
        assert!(!journal.is_confirmed_operation_stream_observation(&wrong_price));

        if limit {
            let mut late_creation = confirmation;
            late_creation.created_at = Some(15.into());
            assert!(late_creation.validate().is_err());
            assert!(late_creation.validate_journal_candidate().is_ok());
            let mut invalid = late_creation.clone();
            invalid.trades[0].quote_nanos += 1;
            assert!(journal.observe_private_state(invalid).is_err());
            journal.observe_private_state(late_creation).unwrap();
        } else {
            journal.observe_private_state(confirmation).unwrap();
        }
        journal
            .observe_private(PrivateTradeBatch {
                session: UUID4::new(),
                stream_id: "trades".into(),
                ordinal: 1,
                account: "account".into(),
                venue_order_id: "venue".into(),
                instrument_uid: "uid".into(),
                side: OrderSide::Buy,
                created_at: 14_u64.into(),
                received_at: 16_u64.into(),
                trades: vec![trade],
            })
            .unwrap();
        assert!(journal.verify_private_inventory().is_ok());

        // Recreate a journal frame written by an older reader before this
        // specific out-of-order acknowledgement was recognized.
        let prior_reader = PrivateOrderState { ordinal: 3, ..ack };
        assert!(
            journal
                .quarantine_execution_conflict(ExecutionConflictEvidence::PrivateState(
                    prior_reader
                ),)
                .is_err()
        );
        drop(journal);

        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        assert!(
            journal
                .delayed_sandbox_acknowledgement_review()
                .unwrap()
                .is_some()
        );
        let next = BrokerOrderObservation {
            observed_at: 18_u64.into(),
            ..filled.clone()
        };
        let repeated = BrokerOrderObservation {
            observed_at: 19_u64.into(),
            ..next.clone()
        };

        if limit {
            let mut changed = repeated.clone();
            changed.stages[0].trade_id = "unrelated".to_owned();
            assert!(
                journal
                    .retain_rechecked_sandbox_acknowledgement(
                        [next.clone(), changed],
                        matched.clone()
                    )
                    .is_err()
            );
            assert!(journal.require_consistent_executions().is_err());
        }
        let mut wrong = matched.clone();
        wrong.costs[0].commission.amount_nanos += 1;
        assert!(
            journal
                .retain_rechecked_sandbox_acknowledgement([next.clone(), repeated.clone()], wrong)
                .is_err()
        );
        journal
            .retain_rechecked_sandbox_acknowledgement([next, repeated], matched.clone())
            .unwrap();
        drop(journal);

        let journal = OrderJournal::reopen(&path, "account").unwrap();
        assert!(journal.require_consistent_executions().is_ok());
        assert_eq!(journal.latest(request), Some(&filled));
        assert_eq!(journal.matched_costs(request), Some(&matched));
        let facts = journal
            .spot_execution_facts(journal.report_account().unwrap(), request, &instrument)
            .unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].trade_id.as_str(), "venue");
        assert_eq!(
            journal.private_trades_for(request).unwrap()[0].trade_id,
            "exchange-trade"
        );
        let stages = journal.complete_execution_prefix(request).unwrap();
        assert!(
            journal
                .verify_private_spot_stages(request, &stages, &instrument, None)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn production_scope_extends_an_existing_journal_without_replacing_its_history() {
        use nautilus_model::enums::OrderSide;
        use rust_decimal::Decimal;

        use crate::orders::{BrokerOrderStatus, OrderInstruction, tests::fixture};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("expand.jsonl");
        let original = prepared();
        let first = original.instrument();
        let (mut verified, mut terms) = fixture();
        let fund: InstrumentId = "FUND.MOEX".parse().unwrap();
        verified.manifest.mapping.instrument = fund;
        verified.manifest.mapping.uid = "fund-uid".into();
        verified.manifest.family = crate::provider::InstrumentFamily::Fund;
        terms.instrument = fund;
        let additional = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("additional"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(10),
            Some(Decimal::from(100)),
            15_u64.into(),
            5,
        )
        .unwrap();
        let scope = HashSet::from([first, fund]);
        let mut journal = OrderJournal::create_scoped(&path, "account", Some(first)).unwrap();
        assert!(journal.extend_production_scope(&scope).is_err());
        journal
            .retain_rest_spot_baseline(crate::history_recovery::ReconciledSpotHistory {
                contract_postings: None,
                bond_principal: vec![],
                bond_coupons: vec![],
                dividends: vec![],
                transfers: None,
                account: "account".into(),
                opened_at: 1_u64.into(),
                as_of: 10_u64.into(),
                cash_nanos: 100_000_000_000,
                positions: HashMap::new(),
                executions: vec![],
                orders: HashMap::new(),
            })
            .unwrap();
        assert!(journal.admit_submit(additional.clone()).is_err());
        journal.admit_submit(original.clone()).unwrap();
        assert!(journal.extend_production_scope(&scope).is_err());
        journal
            .observe(BrokerOrderObservation {
                request_id: original.request_id(),
                venue_order_id: "original-venue".into(),
                status: BrokerOrderStatus::Cancelled,
                lots_requested: original.lots(),
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 13_u64.into(),
                order_date: Some(12_u64.into()),
            })
            .unwrap();
        drop(journal);
        let original_bytes = std::fs::read(&path).unwrap();
        let mut journal = OrderJournal::reopen_scoped(&path, "account", Some(first)).unwrap();
        journal.extend_production_scope(&scope).unwrap();
        assert_eq!(journal.production_scope(), &scope);
        let extended = std::fs::read(&path).unwrap();
        assert!(extended.starts_with(&original_bytes));
        drop(journal);

        let mut journal = OrderJournal::reopen_scoped(&path, "account", Some(first)).unwrap();
        journal.extend_production_scope(&scope).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), extended);
        journal.admit_submit(additional.clone()).unwrap();
        assert_eq!(
            journal.request_for_client(original.client_order_id()),
            Some(original.request_id())
        );
        assert_eq!(journal.pending(), vec![additional.request_id()]);
        assert!(OrderJournal::reopen_scoped(&path, "account", Some(fund)).is_err());
        drop(journal);
        assert!(OrderJournal::reopen_scoped(&path, "account", Some(fund)).is_err());
    }

    #[rstest::rstest]
    fn delayed_production_acknowledgement_reconciles_exact_sale_and_posted_fee(
        #[values(1, 2, 3)] tif: i32,
    ) {
        use nautilus_model::{enums::OrderSide, financial::ExactMoney};
        use rust_decimal::Decimal;

        use crate::{
            orders::{BrokerOrderStatus, OrderInstruction, tests::fixture},
            reports::AllocatedTradeCost,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("production-ack.jsonl");
        let (instrument, terms) = fixture();
        let order = if tif > 1 {
            limit_order(OrderSide::Sell, tif, "100.25", true, 10)
        } else {
            PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("production-sale"),
                &instrument,
                &terms,
                OrderSide::Sell,
                OrderInstruction::LimitDay,
                Decimal::from(10),
                Some("100.25".parse().unwrap()),
                12_u64.into(),
                5,
            )
            .unwrap()
        };
        let request = order.request_id();
        let scope = Some(order.instrument());
        let cash = |amount_nanos| ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos,
        };
        let stage = BrokerFillStage {
            trade_id: "trade".into(),
            lots: 1,
            price: cash(100_250_000_000),
            execution_at: 13_u64.into(),
        };
        let filled = BrokerOrderObservation {
            request_id: request,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Filled,
            lots_requested: 1,
            lots_executed: 1,
            actual_commission: Some(cash(0)),
            stages: vec![stage.clone()],
            observed_at: 15_u64.into(),
            order_date: Some(13_u64.into()),
        };
        let ack = PrivateOrderState {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "orders".into(),
            account: "account".into(),
            venue_order_id: "venue".into(),
            request_id: Some(request.to_string()),
            instrument_uid: order.uid().into(),
            side: OrderSide::Sell,
            status: BrokerOrderStatus::New,
            order_type: 1,
            time_in_force: tif,
            lot_size: 10,
            requested: 1,
            executed: 0,
            left: 1,
            cancelled: 0,
            created_at: filled.order_date,
            completion_at: None,
            received_at: 16_u64.into(),
            trades: vec![],
            provisional: false,
        };
        let mut journal = OrderJournal::create_scoped(&path, "account", scope).unwrap();
        journal
            .retain_rest_spot_baseline(crate::history_recovery::ReconciledSpotHistory {
                contract_postings: None,
                bond_principal: vec![],
                bond_coupons: vec![],
                dividends: vec![],
                transfers: None,
                account: "account".into(),
                opened_at: 1_u64.into(),
                as_of: 11_u64.into(),
                cash_nanos: 100_000_000_000,
                positions: HashMap::from([(order.instrument(), Decimal::from(10))]),
                executions: vec![],
                orders: HashMap::new(),
            })
            .unwrap();
        journal.admit_submit(order).unwrap();
        journal.observe(filled.clone()).unwrap();
        let queued = PrivateOrderState {
            session: UUID4::new(),
            received_at: 14_u64.into(),
            ..ack.clone()
        };
        let mut wrong_tif = queued.clone();
        wrong_tif.time_in_force = if tif == 2 { 3 } else { 2 };
        assert!(journal.observe_private_state(wrong_tif).is_err());
        journal.observe_private_state(queued).unwrap();
        assert!(journal.private_state("venue").is_none());
        journal.observe_private_state(ack.clone()).unwrap();
        assert_eq!(journal.latest(request), Some(&filled));
        assert!(journal.private_state("venue").is_none());
        let wrong_date = PrivateOrderState {
            created_at: Some(12_u64.into()),
            ..ack.clone()
        };
        assert!(!journal.is_delayed_production_acknowledgement(&wrong_date));
        assert!(
            journal
                .quarantine_execution_conflict(ExecutionConflictEvidence::PrivateState(
                    PrivateOrderState { ordinal: 2, ..ack }
                ),)
                .is_err()
        );
        drop(journal);

        let mut journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        assert!(
            journal
                .delayed_production_acknowledgement_review()
                .unwrap()
                .is_some()
        );
        let fee = cash(160_000_000);
        let first = BrokerOrderObservation {
            observed_at: 18_u64.into(),
            actual_commission: Some(fee),
            ..filled
        };
        let second = BrokerOrderObservation {
            observed_at: 19_u64.into(),
            ..first.clone()
        };
        let matched = MatchedCosts {
            bond_cash: None,
            operation_id: "venue".into(),
            costs: vec![AllocatedTradeCost {
                stage,
                commission: fee,
            }],
        };
        let mut wrong_stage = second.clone();
        wrong_stage.stages[0].price.amount_nanos += 1;
        assert!(
            journal
                .retain_rechecked_production_acknowledgement(
                    [first.clone(), wrong_stage],
                    matched.clone()
                )
                .is_err()
        );
        assert!(
            journal
                .retain_rechecked_production_acknowledgement(
                    [first.clone(), second.clone()],
                    MatchedCosts {
                        operation_id: "other".into(),
                        ..matched.clone()
                    }
                )
                .is_err()
        );
        journal
            .retain_rechecked_production_acknowledgement([first, second.clone()], matched.clone())
            .unwrap();
        drop(journal);
        let journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        assert!(journal.require_consistent_executions().is_ok());
        assert_eq!(journal.latest(request), Some(&second));
        assert_eq!(journal.matched_costs(request), Some(&matched));
    }

    #[rstest::rstest]
    #[case::sandbox(false)]
    #[case::production(true)]
    fn replacement_identity_survives_lost_reply_and_reopen(#[case] production: bool) {
        use nautilus_model::enums::OrderSide;
        use rust_decimal::Decimal;

        use crate::orders::{BrokerOrderStatus, OrderInstruction, tests::fixture};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replace.jsonl");
        let original = prepared();
        let (instrument, terms) = fixture();
        let replacement = PreparedOrder::prepare(
            original.account(),
            UUID4::new(),
            original.client_order_id(),
            &instrument,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::from(100)),
            15_u64.into(),
            5,
        )
        .unwrap();
        let a = original.request_id();
        let b = replacement.request_id();
        let original_new = BrokerOrderObservation {
            request_id: a,
            venue_order_id: "original".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 2,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 13_u64.into(),
            order_date: Some(12_u64.into()),
        };
        let scope = production.then(|| original.instrument());
        let mut journal = OrderJournal::create_scoped(&path, "account", scope).unwrap();
        if production {
            journal
                .retain_rest_spot_baseline(crate::history_recovery::ReconciledSpotHistory {
                    contract_postings: None,
                    bond_principal: vec![],
                    bond_coupons: vec![],
                    dividends: vec![],
                    transfers: None,
                    account: "account".into(),
                    opened_at: 1_u64.into(),
                    as_of: 10_u64.into(),
                    cash_nanos: 100_000_000_000,
                    positions: HashMap::new(),
                    executions: vec![],
                    orders: HashMap::new(),
                })
                .unwrap();
        }
        journal.admit_submit(original.clone()).unwrap();
        journal.observe(original_new.clone()).unwrap();
        let private = PrivateOrderState {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "orders".into(),
            account: original.account().into(),
            venue_order_id: original_new.venue_order_id.clone(),
            request_id: Some(a.to_string()),
            instrument_uid: original.uid().into(),
            side: OrderSide::Buy,
            status: BrokerOrderStatus::New,
            order_type: 1,
            time_in_force: 1,
            lot_size: 10,
            requested: 2,
            executed: 0,
            left: 2,
            cancelled: 0,
            created_at: Some(13_u64.into()),
            completion_at: None,
            received_at: 14_u64.into(),
            trades: vec![],
            provisional: false,
        };
        journal.observe_private_state(private.clone()).unwrap();
        let wire = replacement
            .replace_body(&original, &original_new.venue_order_id)
            .unwrap();
        assert_eq!(wire["idempotencyKey"], b.to_string());
        assert_eq!(wire["orderId"], original_new.venue_order_id);
        assert_eq!(wire["orderIdType"], "ORDER_ID_TYPE_EXCHANGE");
        assert_eq!(wire["confirmMarginTrade"], false);
        journal.admit_replace(a, replacement.clone()).unwrap();
        assert!(journal.admit_replace(a, replacement).is_err());
        assert!(journal.confirm_replace(b).is_err());
        drop(journal);

        let mut journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        assert_eq!(journal.unconfirmed_replacement(), Some(b));
        assert_eq!(
            journal.request_for_client(original.client_order_id()),
            Some(a)
        );
        assert_eq!(journal.requests(), vec![a]);
        assert_eq!(journal.pending().len(), 2);
        let query = GenerateOrderStatusReports::new(
            UUID4::new(),
            30.into(),
            false,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert!(journal.retained_order_status_reports(&query).is_err());

        if production {
            assert!(
                journal
                    .abandon_replace(b)
                    .unwrap_err()
                    .to_string()
                    .contains("absence")
            );
        }
        let mut original_cancelled = original_new.clone();
        original_cancelled.status = BrokerOrderStatus::Cancelled;
        original_cancelled.observed_at = 17_u64.into();
        let new = BrokerOrderObservation {
            request_id: b,
            venue_order_id: "replacement".into(),
            order_date: Some(16_u64.into()),
            observed_at: 17_u64.into(),
            ..original_new
        };
        journal.observe(new).unwrap();
        assert!(journal.confirm_replace(b).is_err());
        let mut private_cancel = PrivateOrderState {
            ordinal: 2,
            status: BrokerOrderStatus::Cancelled,
            left: 0,
            cancelled: 2,
            created_at: original_cancelled.order_date,
            completion_at: Some(17_u64.into()),
            received_at: 18_u64.into(),
            ..private
        };
        assert!(
            journal
                .observe_private_state(private_cancel.clone())
                .is_err()
        );
        journal.observe(original_cancelled).unwrap();
        private_cancel.created_at = Some(11_u64.into());
        assert!(
            journal
                .observe_private_state(private_cancel.clone())
                .is_err()
        );
        private_cancel.created_at = Some(12_u64.into());
        journal.observe_private_state(private_cancel).unwrap();
        journal.confirm_replace(b).unwrap();
        drop(journal);

        let journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        assert_eq!(journal.unconfirmed_replacement(), None);
        assert_eq!(journal.requests(), vec![b]);
        assert_eq!(journal.pending(), vec![b]);
        assert_eq!(
            journal.request_for_client(original.client_order_id()),
            Some(b)
        );
        assert_eq!(journal.request_for_venue("original"), Some(a));
        assert_eq!(journal.request_for_venue("replacement"), Some(b));
        assert_eq!(journal.submission_intent(b).unwrap(), &original);
        let reports = journal.retained_order_status_reports(&query).unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].client_order_id, Some(original.client_order_id()));
        assert_eq!(reports[0].venue_order_id, VenueOrderId::from("replacement"));
        assert!(journal.verify_private_inventory().is_ok());
    }

    #[rstest::rstest]
    fn financial_membership_survives_replay_and_rejects_missing_initial() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("financial.jsonl");
        let positions = UUID4::new();
        let portfolio = UUID4::new();
        let mut journal = OrderJournal::create(&path, "a").unwrap();
        let initial = FinancialObservation {
            session: positions,
            ordinal: 2,
            stream_id: "p".into(),
            account: "a".into(),
            received_at: 10_u64.into(),
            payload: FinancialPayload::Initial {
                money: vec![],
                blocked: vec![],
                holdings: vec![],
                loading: false,
            },
        };
        let update = FinancialObservation {
            ordinal: 3,
            payload: FinancialPayload::Update {
                wallets: vec![],
                holdings: vec![],
                effective_at: 9_u64.into(),
            },
            ..initial.clone()
        };
        assert!(journal.observe_financial(update.clone()).is_err());
        journal.observe_financial(initial.clone()).unwrap();
        assert!(journal.observe_financial(initial).is_err());
        journal.observe_financial(update).unwrap();
        let value = FinancialObservation {
            session: portfolio,
            ordinal: 2,
            stream_id: "f".into(),
            account: "a".into(),
            received_at: 11_u64.into(),
            payload: FinancialPayload::Portfolio {
                rows: vec![],
                total: None,
                virtual_count: 0,
            },
        };
        journal.observe_financial(value).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, "a").unwrap();
        assert!(
            journal
                .verify_financial_membership(positions, portfolio)
                .is_ok()
        );
        assert!(
            journal
                .verify_financial_membership(UUID4::new(), portfolio)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case::sandbox(false)]
    #[case::production(true)]
    fn terminal_windows_survive_later_reads_and_restart(#[case] production: bool) {
        use nautilus_model::enums::OrderStatus;

        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("query.jsonl");
        let order = prepared();
        let anchor = production.then_some(order.instrument());
        let mut journal = OrderJournal::create_scoped(&path, order.account(), anchor).unwrap();

        if production {
            journal
                .retain_rest_spot_baseline(crate::history_recovery::ReconciledSpotHistory {
                    contract_postings: None,
                    bond_principal: vec![],
                    bond_coupons: vec![],
                    dividends: vec![],
                    transfers: None,
                    account: "account".into(),
                    opened_at: 1_u64.into(),
                    as_of: 10_u64.into(),
                    cash_nanos: 100_000_000_000,
                    positions: HashMap::new(),
                    executions: vec![],
                    orders: HashMap::new(),
                })
                .unwrap();
        }
        let mut cmd = GenerateOrderStatusReports::new(
            UUID4::new(),
            30.into(),
            false,
            Some(order.instrument()),
            Some(15.into()),
            Some(15.into()),
            None,
            None,
            None,
        );
        assert!(
            journal
                .retained_order_status_reports(&cmd)
                .unwrap()
                .is_empty()
        );
        journal.admit_submit(order.clone()).unwrap();
        assert!(journal.retained_order_status_reports(&cmd).is_err());
        let mut obs = BrokerOrderObservation {
            request_id: order.request_id(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::New,
            lots_requested: order.lots(),
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 12.into(),
            order_date: Some(11.into()),
        };
        journal.observe(obs.clone()).unwrap();
        // Open orders remain visible even outside the terminal time filter.
        assert_eq!(
            journal.retained_order_status_reports(&cmd).unwrap().len(),
            1
        );
        obs.status = BrokerOrderStatus::Cancelled;
        obs.observed_at = 15.into();
        journal.observe(obs.clone()).unwrap();
        obs.observed_at = 23.into();
        journal.observe(obs).unwrap();
        assert!(
            OrderJournal::read_order_status_reports(&path, order.account(), anchor, &cmd).is_err()
        );
        drop(journal);

        let rows =
            OrderJournal::read_order_status_reports(&path, order.account(), anchor, &cmd).unwrap();
        let journal = OrderJournal::reopen_scoped(&path, order.account(), anchor).unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.ts_last, UnixNanos::from(15_u64));
        assert_eq!(row.ts_init, UnixNanos::from(23_u64));
        assert_eq!(row.order_status, OrderStatus::Canceled);
        assert_eq!(row.client_order_id, Some(order.client_order_id()));
        cmd.start = Some(16.into());
        assert!(journal.retained_order_status_reports(&cmd).is_err());
        cmd.end = None;
        assert!(
            journal
                .retained_order_status_reports(&cmd)
                .unwrap()
                .is_empty()
        );
        cmd.start = None;
        cmd.open_only = true;
        assert!(
            journal
                .retained_order_status_reports(&cmd)
                .unwrap()
                .is_empty()
        );
        cmd.open_only = false;
        cmd.instrument_id = Some(InstrumentId::from("OTHER.MOEX"));
        assert!(
            journal
                .retained_order_status_reports(&cmd)
                .unwrap()
                .is_empty()
        );
    }

    #[rstest::rstest]
    fn private_trade_total_bounds_terminal_orders_across_restart(
        #[values(false, true)] trades_first: bool,
        #[values(false, true)] private_status: bool,
        #[values(false, true)] known_venue: bool,
    ) {
        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("terminal.jsonl");
        let order = limit_order(OrderSide::Buy, 1, "100.25", false, 30);
        let id = order.request_id();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        let mut status = BrokerOrderObservation {
            request_id: id,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 3,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 13.into(),
            order_date: Some(12.into()),
        };

        if known_venue {
            journal.observe(status.clone()).unwrap();
        }
        let fact = |trade: &str| PrivateTrade {
            trade_id: trade.into(),
            quantity: 10,
            quote_nanos: 100_250_000_000,
            execution_at: 14.into(),
        };
        let batch = |ids: &[&str]| PrivateTradeBatch {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "trades".into(),
            account: order.account().into(),
            venue_order_id: "venue".into(),
            instrument_uid: order.uid().into(),
            side: order.side(),
            created_at: 15.into(),
            received_at: 19.into(),
            trades: ids.iter().map(|name| fact(name)).collect(),
        };
        status.status = BrokerOrderStatus::Cancelled;
        status.lots_executed = 1;
        status.observed_at = 18.into();
        let cancel = |journal: &mut OrderJournal| {
            if private_status {
                journal.observe_private_state(PrivateOrderState {
                    session: UUID4::new(),
                    ordinal: 1,
                    stream_id: "orders".into(),
                    account: order.account().into(),
                    venue_order_id: "venue".into(),
                    request_id: Some(id.to_string()),
                    instrument_uid: order.uid().into(),
                    side: order.side(),
                    status: BrokerOrderStatus::Cancelled,
                    order_type: 1,
                    time_in_force: 1,
                    lot_size: 10,
                    requested: 3,
                    executed: 1,
                    left: 0,
                    cancelled: 2,
                    created_at: Some(12.into()),
                    completion_at: Some(16.into()),
                    received_at: 18.into(),
                    trades: vec![fact("a")],
                    provisional: false,
                })
            } else {
                journal.observe(status.clone())
            }
        };
        journal.observe_private(batch(&["a"])).unwrap();
        if trades_first {
            journal.observe_private(batch(&["b", "a"])).unwrap();
        } else {
            cancel(&mut journal).unwrap();
            journal.observe_private(batch(&["a"])).unwrap();
        }
        drop(journal);
        let mut journal = OrderJournal::reopen(&path, order.account()).unwrap();
        let original = std::fs::read(&path).unwrap();

        if trades_first {
            assert!(journal.validate_listed_order(&status).is_err());
            assert!(cancel(&mut journal).is_err());
        } else {
            assert!(journal.observe_private(batch(&["a", "b"])).is_err());
        }
        let quarantine = known_venue || (!trades_first && !private_status);
        assert_eq!(journal.execution_conflict().is_some(), quarantine);
        if !quarantine {
            assert_eq!(std::fs::read(&path).unwrap(), original);
        }
        let review = journal.execution_conflict_review().unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, order.account()).unwrap();
        assert_eq!(journal.execution_conflict_review().unwrap(), review);
        assert_eq!(journal.require_consistent_executions().is_err(), quarantine);
        if quarantine {
            let review = review.unwrap();
            assert_eq!(
                review.retained_private_trades.len(),
                if trades_first { 2 } else { 1 }
            );
        }
    }

    #[rstest::rstest]
    fn private_trade_alias_requires_verified_sandbox_allocation(
        #[values(false, true)] production: bool,
    ) {
        use nautilus_model::financial::ExactMoney;

        use crate::{orders::BrokerOrderStatus, reports::AllocatedTradeCost};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alias.jsonl");
        let order = prepared();
        let id = order.request_id();
        let mut journal = crate::recovery::tests::working_journal(&path, production);
        journal.admit_submit(order.clone()).unwrap();
        let cash = |amount_nanos| ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos,
        };
        let stage = BrokerFillStage {
            trade_id: "venue".into(),
            lots: 2,
            price: cash(100_250_000_000),
            execution_at: 13.into(),
        };
        let commission = cash(10_000_000);
        journal
            .observe(BrokerOrderObservation {
                request_id: id,
                venue_order_id: "venue".into(),
                status: BrokerOrderStatus::Filled,
                lots_requested: 2,
                lots_executed: 2,
                actual_commission: Some(commission),
                stages: vec![stage.clone()],
                observed_at: 14.into(),
                order_date: Some(stage.execution_at),
            })
            .unwrap();
        journal
            .observe_private(PrivateTradeBatch {
                session: UUID4::new(),
                ordinal: 1,
                stream_id: "trades".into(),
                account: order.account().into(),
                venue_order_id: "venue".into(),
                instrument_uid: order.uid().into(),
                side: order.side(),
                created_at: 15.into(),
                received_at: 16.into(),
                trades: vec![PrivateTrade {
                    trade_id: "private".into(),
                    quantity: 20,
                    quote_nanos: stage.price.amount_nanos,
                    execution_at: stage.execution_at,
                }],
            })
            .unwrap();
        let query = GenerateOrderStatusReports::new(
            UUID4::new(),
            30.into(),
            false,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert!(journal.retained_order_status_reports(&query).is_err());
        assert!(journal.complete_execution_prefix(id).is_err());
        journal
            .retain_costs(
                id,
                MatchedCosts {
                    bond_cash: None,
                    operation_id: "venue".into(),
                    costs: vec![AllocatedTradeCost { stage, commission }],
                },
            )
            .unwrap();
        drop(journal);

        let journal = OrderJournal::reopen_scoped(
            &path,
            order.account(),
            production.then_some(order.instrument()),
        )
        .unwrap();

        if production {
            assert!(journal.retained_order_status_reports(&query).is_err());
            assert!(journal.complete_execution_prefix(id).is_err());
        } else {
            assert_eq!(
                journal.retained_order_status_reports(&query).unwrap().len(),
                1
            );
            assert_eq!(journal.complete_execution_prefix(id).unwrap().len(), 1);
        }
    }

    #[rstest::rstest]
    fn private_cancellation_fences_only_the_lagging_venue_order(
        #[values(false, true)] production: bool,
    ) {
        use crate::{
            orders::BrokerOrderStatus,
            recovery::tests::{working_journal, working_pair},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = working_journal(&path, production);
        let pair = working_pair(&mut journal, true);
        let id = pair.snapshots[0].0;
        let peer = pair.snapshots[1].0;
        let mut obs = journal.latest(id).unwrap().clone();
        let first = PrivateOrderState {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "orders".into(),
            account: "account".into(),
            venue_order_id: obs.venue_order_id.clone(),
            request_id: Some(id.to_string()),
            instrument_uid: journal.order(id).unwrap().uid().into(),
            side: OrderSide::Buy,
            status: BrokerOrderStatus::Cancelled,
            order_type: 1,
            time_in_force: 1,
            lot_size: 10,
            requested: 2,
            executed: 0,
            left: 0,
            cancelled: 2,
            created_at: obs.order_date,
            completion_at: Some(14.into()),
            received_at: 14.into(),
            trades: vec![],
            provisional: false,
        };
        journal.observe_private_state(first).unwrap();
        let mut query = GenerateOrderStatusReports::new(
            UUID4::new(),
            30.into(),
            true,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        assert!(journal.retained_order_status_reports(&query).is_err());
        assert!(journal.complete_execution_prefix(id).is_err());
        journal.verify_working_limits(&[peer]).unwrap();
        query.instrument_id = Some(journal.order(peer).unwrap().instrument());
        assert_eq!(
            journal.retained_order_status_reports(&query).unwrap().len(),
            1
        );
        obs.status = BrokerOrderStatus::Cancelled;
        obs.observed_at = 15.into();
        journal.observe(obs).unwrap();
        query.instrument_id = None;
        assert_eq!(
            journal.retained_order_status_reports(&query).unwrap().len(),
            1
        );
        assert_eq!(journal.pending(), vec![peer]);
    }

    #[rstest::rstest]
    fn private_trade_fences_lagging_working_limit(
        #[values(false, true)] production: bool,
        #[values(false, true)] trade_first: bool,
    ) {
        use nautilus_model::{financial::ExactMoney, types::Quantity};
        use rust_decimal::Decimal;

        use crate::orders::{BrokerOrderStatus, OrderInstruction, tests::fixture};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("working.jsonl");
        let order = prepared();
        let id = order.request_id();
        let scope = production.then_some(order.instrument());
        let mut journal = crate::recovery::tests::working_journal(&path, production);
        journal.admit_submit(order.clone()).unwrap();
        let mut obs = BrokerOrderObservation {
            request_id: id,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 2,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 13.into(),
            order_date: Some(12.into()),
        };
        let query = GenerateOrderStatusReports::new(
            UUID4::new(),
            30.into(),
            true,
            None,
            None,
            None,
            None,
            None,
            None,
        );

        if !trade_first {
            journal.observe(obs.clone()).unwrap();
            journal.verify_working_limits(&[id]).unwrap();
            assert_eq!(
                journal.retained_order_status_reports(&query).unwrap().len(),
                1
            );
        }
        journal
            .observe_private(PrivateTradeBatch {
                session: UUID4::new(),
                ordinal: 1,
                stream_id: "trades".into(),
                account: order.account().into(),
                venue_order_id: obs.venue_order_id.clone(),
                instrument_uid: order.uid().into(),
                side: order.side(),
                created_at: 14.into(),
                received_at: 15.into(),
                trades: vec![PrivateTrade {
                    trade_id: "first".into(),
                    quantity: 10,
                    quote_nanos: 100_250_000_000,
                    execution_at: 14.into(),
                }],
            })
            .unwrap();

        if trade_first {
            obs.observed_at = 16.into();
            journal.observe(obs.clone()).unwrap();
        }
        let (instrument, terms) = fixture();
        let revised = PreparedOrder::prepare(
            order.account(),
            UUID4::new(),
            order.client_order_id(),
            &instrument,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::from(100)),
            15.into(),
            5,
        )
        .unwrap();

        for _ in 0..2 {
            assert!(journal.verify_working_limits(&[id]).is_err());
            assert!(journal.retained_order_status_reports(&query).is_err());
            assert!(journal.complete_execution_prefix(id).is_err());
            assert!(journal.admit_replace(id, revised.clone()).is_err());
            assert_eq!(journal.pending(), vec![id]);
            drop(journal);
            journal = OrderJournal::reopen_scoped(&path, order.account(), scope).unwrap();
        }
        obs.status = BrokerOrderStatus::Partial;
        obs.lots_executed = 1;
        obs.stages.push(BrokerFillStage {
            trade_id: "first".into(),
            lots: 1,
            price: ExactMoney {
                currency: "RUB".parse().unwrap(),
                amount_nanos: 100_250_000_000,
            },
            execution_at: 14.into(),
        });
        obs.observed_at = 17.into();
        journal.observe(obs).unwrap();
        assert_eq!(journal.complete_execution_prefix(id).unwrap().len(), 1);
        let reports = journal.retained_order_status_reports(&query).unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].filled_qty, Quantity::from(10));
    }

    #[rstest::rstest]
    fn private_trade_total_allows_lag_and_rejects_overflow_without_partial_append() {
        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lag.jsonl");
        let order = prepared();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        let fact = |id: &str, quantity| PrivateTrade {
            trade_id: id.into(),
            quantity,
            quote_nanos: 100_250_000_000,
            execution_at: 12.into(),
        };
        let batch = |trades| PrivateTradeBatch {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "trades".into(),
            account: order.account().into(),
            venue_order_id: "venue".into(),
            instrument_uid: order.uid().into(),
            side: order.side(),
            created_at: 13.into(),
            received_at: 14.into(),
            trades,
        };
        journal.observe_private(batch(vec![fact("a", 10)])).unwrap();
        let original = std::fs::read(&path).unwrap();
        assert!(
            journal
                .observe_private(batch(vec![fact("b", 10), fact("overflow", i64::MAX)]))
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), original);
        let mut response = BrokerOrderObservation {
            request_id: order.request_id(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 2,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 15.into(),
            order_date: Some(11.into()),
        };
        journal.observe(response.clone()).unwrap();
        journal
            .observe_private(batch(vec![fact("b", 10), fact("a", 10)]))
            .unwrap();
        response.status = BrokerOrderStatus::Filled;
        response.lots_executed = 2;
        response.observed_at = 16.into();
        journal.observe(response).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, order.account()).unwrap();
        assert_eq!(
            journal.private_trades_for(order.request_id()).unwrap(),
            vec![fact("a", 10), fact("b", 10)]
        );
    }

    #[rstest::rstest]
    fn private_and_unary_stages_must_agree_across_restart(
        #[values(false, true)] private_first: bool,
        #[values(false, true)] order_stream: bool,
        #[values("quantity", "price", "time", "uid", "side")] mismatch: &str,
    ) {
        use nautilus_model::financial::ExactMoney;

        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stage.jsonl");
        let order = limit_order(OrderSide::Buy, 1, "100.25", false, 30);
        let id = order.request_id();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        let observation = BrokerOrderObservation {
            request_id: id,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: 3,
            lots_executed: 1,
            actual_commission: None,
            stages: vec![BrokerFillStage {
                trade_id: "trade".into(),
                lots: 1,
                price: ExactMoney {
                    currency: "RUB".parse().unwrap(),
                    amount_nanos: 100_250_000_000,
                },
                execution_at: 99_517.into(),
            }],
            observed_at: 120_000.into(),
            order_date: Some(12.into()),
        };
        let mut trade = PrivateTrade {
            trade_id: "trade".into(),
            quantity: 10,
            quote_nanos: 100_250_000_000,
            execution_at: 100_000.into(),
        };
        let mut uid = order.uid();
        let mut side = order.side();

        match mismatch {
            "quantity" => trade.quantity = 20,
            "price" => trade.quote_nanos -= 1,
            "time" => trade.execution_at = 100_001.into(),
            "uid" => uid = "other-uid",
            "side" => side = OrderSide::Sell,
            _ => unreachable!(),
        }
        let private = |journal: &mut OrderJournal| {
            if order_stream {
                let executed = trade.quantity / 10;
                journal.observe_private_state(PrivateOrderState {
                    session: UUID4::new(),
                    ordinal: 1,
                    stream_id: "stream".into(),
                    account: order.account().into(),
                    venue_order_id: "venue".into(),
                    request_id: None,
                    instrument_uid: uid.into(),
                    side,
                    status: BrokerOrderStatus::Partial,
                    order_type: 1,
                    time_in_force: 1,
                    lot_size: 10,
                    requested: 3,
                    executed,
                    left: 3 - executed,
                    cancelled: 0,
                    created_at: Some(12.into()),
                    completion_at: None,
                    received_at: 110_000.into(),
                    trades: vec![trade.clone()],
                    provisional: false,
                })
            } else {
                journal.observe_private(PrivateTradeBatch {
                    session: UUID4::new(),
                    ordinal: 1,
                    stream_id: "stream".into(),
                    account: order.account().into(),
                    venue_order_id: "venue".into(),
                    instrument_uid: uid.into(),
                    side,
                    created_at: 105_000.into(),
                    received_at: 110_000.into(),
                    trades: vec![trade.clone()],
                })
            }
        };

        if private_first {
            private(&mut journal).unwrap();
        } else {
            journal.observe(observation.clone()).unwrap();
        }
        drop(journal);
        let mut journal = OrderJournal::reopen(&path, order.account()).unwrap();
        let original = std::fs::read(&path).unwrap();

        if private_first {
            assert!(journal.validate_listed_order(&observation).is_err());
            assert!(journal.observe(observation).is_err());
            assert!(journal.latest(id).is_none());
        } else {
            assert!(private(&mut journal).is_err());
            assert!(journal.private_trades_for(id).unwrap().is_empty());
        }
        assert_eq!(std::fs::read(&path).unwrap(), original);
        assert!(journal.execution_conflict().is_none());
    }

    #[rstest::rstest]
    fn private_trade_before_sparse_alias_accepts_a_later_rounded_stage() {
        use nautilus_model::financial::ExactMoney;

        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sparse.jsonl");
        let order = prepared();
        let id = order.request_id();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        let fact = PrivateTrade {
            trade_id: "one".into(),
            quantity: 10,
            quote_nanos: 100_250_000_000,
            execution_at: 99_517.into(),
        };
        let batch = PrivateTradeBatch {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "stream".into(),
            account: order.account().into(),
            venue_order_id: "venue".into(),
            instrument_uid: order.uid().into(),
            side: order.side(),
            created_at: 105_000.into(),
            received_at: 110_000.into(),
            trades: vec![fact.clone()],
        };
        journal.observe_private(batch.clone()).unwrap();
        journal
            .observe_private(PrivateTradeBatch {
                ordinal: 2,
                ..batch
            })
            .unwrap();
        let mut observation = BrokerOrderObservation {
            request_id: id,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: 2,
            lots_executed: 1,
            actual_commission: None,
            stages: vec![],
            observed_at: 120_000.into(),
            order_date: Some(11.into()),
        };
        journal.observe(observation.clone()).unwrap();
        drop(journal);
        let mut journal = OrderJournal::reopen(&path, order.account()).unwrap();
        observation.observed_at = 130_000.into();
        observation.stages.push(BrokerFillStage {
            trade_id: fact.trade_id.clone(),
            lots: 1,
            price: ExactMoney {
                currency: "RUB".parse().unwrap(),
                amount_nanos: fact.quote_nanos - 1,
            },
            execution_at: 100_000.into(),
        });
        assert!(journal.observe(observation.clone()).is_err());
        assert!(journal.stages(id).unwrap().is_empty());
        observation.stages[0].price.amount_nanos = fact.quote_nanos;
        journal.observe(observation).unwrap();
        assert_eq!(journal.private_trades_for(id).unwrap(), vec![fact]);
        journal.verify_private_recovery_inventory().unwrap();
    }

    #[rstest::rstest]
    fn trade_ownership_survives_partial_fills_and_restart(
        #[values(false, true)] private_first: bool,
        #[values(false, true)] distinct_instrument: bool,
    ) {
        use nautilus_model::financial::ExactMoney;
        use rust_decimal::Decimal;

        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("owners.jsonl");
        let first = prepared();
        let (mut verified, mut terms) = crate::orders::tests::fixture();
        if distinct_instrument {
            terms.instrument = InstrumentId::from("SECOND.MOEX");
            verified.manifest.mapping.instrument = terms.instrument;
            verified.manifest.mapping.uid = "second-uid".into();
            verified.manifest.ticker = "SECOND".into();
            verified.manifest.position_uid = "second-position".into();
        }
        let second = PreparedOrder::prepare(
            first.account(),
            UUID4::new(),
            ClientOrderId::from("second"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(10025, 2)),
            11.into(),
            5,
        )
        .unwrap();
        let mut journal = OrderJournal::create(&path, first.account()).unwrap();
        journal
            .retain_rest_spot_baseline(opening_history("external-request"))
            .unwrap();
        journal.admit_submit(first.clone()).unwrap();
        journal.admit_submit(second.clone()).unwrap();
        let observation =
            |order: &PreparedOrder, venue: &str, trade: &str| BrokerOrderObservation {
                request_id: order.request_id(),
                venue_order_id: venue.into(),
                status: BrokerOrderStatus::Partial,
                lots_requested: 2,
                lots_executed: 1,
                actual_commission: None,
                stages: vec![BrokerFillStage {
                    trade_id: trade.into(),
                    lots: 1,
                    price: ExactMoney {
                        currency: "RUB".parse().unwrap(),
                        amount_nanos: 100_250_000_000,
                    },
                    execution_at: 12.into(),
                }],
                observed_at: 13.into(),
                order_date: Some(11.into()),
            };
        let batch = |order: &PreparedOrder, venue: &str| PrivateTradeBatch {
            session: UUID4::new(),
            ordinal: 2,
            stream_id: "stream".into(),
            account: order.account().into(),
            venue_order_id: venue.into(),
            instrument_uid: order.uid().into(),
            side: order.side(),
            created_at: 13.into(),
            received_at: 14.into(),
            trades: vec![PrivateTrade {
                trade_id: "shared".into(),
                quantity: 10,
                quote_nanos: 100_250_000_000,
                execution_at: 12.into(),
            }],
        };
        assert!(
            journal
                .observe(observation(&first, "one", "opening-trade"))
                .is_err()
        );

        if private_first {
            journal.observe_private(batch(&first, "one")).unwrap();
        } else {
            journal
                .observe(observation(&first, "one", "shared"))
                .unwrap();
        }
        drop(journal);
        let mut journal = OrderJournal::reopen(&path, first.account()).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let other = observation(&second, "two", "shared");
        assert_eq!(
            journal.validate_listed_order(&other).is_ok(),
            distinct_instrument
        );
        assert_eq!(journal.observe(other).is_ok(), distinct_instrument);
        assert_eq!(
            journal.observe_private(batch(&second, "two")).is_ok(),
            distinct_instrument
        );

        if !distinct_instrument {
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            assert!(journal.latest(second.request_id()).is_none());
            journal
                .observe(observation(&second, "two", "separate"))
                .unwrap();
        }
        journal
            .observe(observation(&first, "one", "shared"))
            .unwrap();
        journal.observe_private(batch(&first, "one")).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, first.account()).unwrap();
        for order in [&first, &second] {
            assert_eq!(
                journal
                    .complete_execution_prefix(order.request_id())
                    .unwrap()
                    .len(),
                1
            );
        }
    }

    #[rstest::rstest]
    #[case(true)]
    #[case(false)]
    fn sandbox_bond_cancellation_keeps_placement_across_restart(#[case] dated_working: bool) {
        use nautilus_model::financial::ExactMoney;
        use serde_json::json;

        use crate::orders::BrokerOrderStatus;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cancel.jsonl");
        let (issue, terms) = crate::orders::tests::bond_fixture();
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("BOND"),
            &issue,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            1.into(),
            Some(90.into()),
            12.into(),
            5,
        )
        .unwrap();
        let id = order.request_id();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        let mut obs = BrokerOrderObservation {
            request_id: id,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 1,
            lots_executed: 0,
            actual_commission: Some(ExactMoney {
                currency: Currency::RUB(),
                amount_nanos: 0,
            }),
            stages: vec![],
            observed_at: 14.into(),
            order_date: Some(13.into()),
        };

        let mut active = obs.clone();
        if !dated_working {
            active.order_date = None;
        }
        journal.observe(active).unwrap();
        journal.admit_cancel(UUID4::new(), id, 15.into()).unwrap();
        obs.status = BrokerOrderStatus::Cancelled;
        obs.observed_at = 18.into();
        journal.observe(obs.clone()).unwrap();
        let before = std::fs::read(&path).unwrap();
        let operation = json!({
            "id":"venue", "brokerAccountId":order.account(), "instrumentUid":order.uid(),
            "state":"OPERATION_STATE_CANCELED", "type":"OPERATION_TYPE_BUY",
            "quantity":"1", "quantityDone":0, "quantityRest":"1",
            "date":"1970-01-01T00:00:00.000000016Z", "childOperations":[],
            "commission":{"currency":"","units":"0","nano":0},
        });
        obs.order_date = Some(16.into());
        obs.observed_at = 20.into();
        assert!(journal.observe(obs.clone()).is_err());

        for (field, value) in [
            ("quantityDone", json!(1)),
            ("brokerAccountId", json!("other")),
            ("commission", json!({"currency":"rub","nano":1})),
            ("date", json!("1970-01-01T00:00:00.000000017Z")),
            ("tradesInfo", json!({"trades":[]})),
            ("childOperations", json!([{}])),
        ] {
            let mut bad = operation.clone();
            bad[field] = value;
            assert!(journal.retain_bond_cancellation(obs.clone(), bad).is_err());
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);

        for date in [14_u64, 19] {
            let mut disputed = obs.clone();
            disputed.order_date = Some(date.into());
            let mut changed = operation.clone();
            changed["date"] = json!(format!("1970-01-01T00:00:00.{date:09}Z"));
            assert!(journal.retain_bond_cancellation(disputed, changed).is_err());
        }
        let result = journal.retain_bond_cancellation(obs.clone(), operation.clone());

        if !dated_working {
            assert!(result.is_err());
            assert_eq!(std::fs::read(&path).unwrap(), before);
            return;
        }
        assert_eq!(result.unwrap().order_date, Some(13.into()));
        drop(journal);

        let after = std::fs::read(&path).unwrap();
        assert!(after.starts_with(&before) && after.len() > before.len());
        let mut journal = OrderJournal::reopen(&path, order.account()).unwrap();
        assert_eq!(journal.cancellation_date(id), Some(16.into()));
        assert_eq!(journal.latest(id).unwrap().order_date, Some(13.into()));
        obs.observed_at = 22.into();
        journal
            .retain_bond_cancellation(obs.clone(), operation.clone())
            .unwrap();
        let mut shifted = operation;
        shifted["date"] = json!("1970-01-01T00:00:00.000000017Z");
        obs.order_date = Some(17.into());
        assert!(journal.retain_bond_cancellation(obs, shifted).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), after);
    }

    #[rstest::rstest]
    fn changed_broker_order_date_after_sparse_restart_is_redacted_and_rejected() {
        use crate::orders::BrokerOrderStatus;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dated.jsonl");
        let order = prepared();
        let id = order.request_id();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        let original = BrokerOrderObservation {
            request_id: id,
            venue_order_id: "private-venue-id".into(),
            status: BrokerOrderStatus::Cancelled,
            lots_requested: order.lots(),
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 13.into(),
            order_date: Some(11.into()),
        };
        journal.observe(original.clone()).unwrap();
        journal
            .observe(BrokerOrderObservation {
                order_date: None,
                observed_at: 14.into(),
                ..original.clone()
            })
            .unwrap();
        drop(journal);

        let mut journal = OrderJournal::reopen(&path, order.account()).unwrap();
        let before = std::fs::read(&path).unwrap();
        let error = journal
            .observe(BrokerOrderObservation {
                order_date: Some(12.into()),
                observed_at: 15.into(),
                ..original.clone()
            })
            .unwrap_err()
            .context("private broker response");
        assert_eq!(
            ClientConnectionIssue::describe_failure(ClientId::from("TBANK"), &error),
            "TBANK (broker order date changed)"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(journal.latest(id).unwrap().order_date, original.order_date);
        journal
            .observe(BrokerOrderObservation {
                observed_at: 16.into(),
                ..original
            })
            .unwrap();
    }

    #[rstest::rstest]
    fn cumulative_execution_prefix_survives_sparse_observations_and_restart() {
        use nautilus_model::financial::ExactMoney;

        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("partial.jsonl");
        let order = prepared();
        let id = order.request_id();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        assert!(journal.complete_execution_prefix(id).is_err());
        let price = ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos: 100_250_000_000,
        };
        let a = BrokerFillStage {
            trade_id: "a".into(),
            lots: 1,
            price,
            execution_at: 12_u64.into(),
        };
        let partial = BrokerOrderObservation {
            request_id: id,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: 2,
            lots_executed: 1,
            actual_commission: None,
            stages: vec![a.clone()],
            observed_at: 13_u64.into(),
            order_date: Some(11_u64.into()),
        };
        journal.observe(partial.clone()).unwrap();
        assert_eq!(
            journal.complete_execution_prefix(id).unwrap(),
            vec![a.clone()]
        );
        journal
            .observe(BrokerOrderObservation {
                stages: vec![],
                observed_at: 14_u64.into(),
                ..partial.clone()
            })
            .unwrap();
        drop(journal);
        let mut journal = OrderJournal::reopen(&path, order.account()).unwrap();
        assert_eq!(
            journal.complete_execution_prefix(id).unwrap(),
            vec![a.clone()]
        );
        let b = BrokerFillStage {
            trade_id: "b".into(),
            lots: 1,
            price,
            execution_at: 15_u64.into(),
        };
        journal
            .observe(BrokerOrderObservation {
                status: BrokerOrderStatus::Filled,
                lots_executed: 2,
                stages: vec![b.clone()],
                observed_at: 16_u64.into(),
                ..partial
            })
            .unwrap();
        assert_eq!(journal.complete_execution_prefix(id).unwrap(), vec![a, b]);
        assert!(journal.matched_costs(id).is_none());
    }

    #[rstest::rstest]
    #[case::share(InstrumentFamily::Share)]
    #[case::fund(InstrumentFamily::Fund)]
    fn offline_catalog_execution_facts_check_identity_before_filters(
        #[case] family: InstrumentFamily,
    ) {
        use nautilus_model::{financial::ExactMoney, reports::FillCommission, types::Currency};

        use crate::orders::BrokerOrderStatus;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fills.jsonl");
        let order = crate::orders::tests::prepared_for(family);
        let id = order.request_id();
        let account = order.account();
        let mut journal = OrderJournal::create(&path, account).unwrap();
        let cash = |amount_nanos| ExactMoney {
            currency: Currency::RUB(),
            amount_nanos,
        };
        let stage = BrokerFillStage {
            trade_id: "one".into(),
            lots: 1,
            price: cash(100_250_000_000),
            execution_at: 12.into(),
        };
        let partial = BrokerOrderObservation {
            request_id: id,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: 2,
            lots_executed: 1,
            actual_commission: None,
            stages: vec![stage],
            observed_at: 13.into(),
            order_date: Some(11.into()),
        };
        journal.admit_submit(order.clone()).unwrap();
        journal.observe(partial).unwrap();
        let mut cmd = GenerateFillReports::new(
            UUID4::new(),
            30.into(),
            None,
            None,
            Some(13.into()),
            None,
            None,
            None,
            None,
        );
        drop(journal);
        let (verified, terms) = crate::orders::tests::fixture();
        let read = |manifest, terms, cmd: &GenerateFillReports| {
            let provider = TBankInstrumentUniverse::new(
                vec![manifest],
                Arc::new(TermsBook::new(vec![terms]).unwrap()),
            )
            .unwrap();
            OrderJournal::read_local_execution_facts(&path, account, None, cmd, &provider)
        };
        let mut manifest = verified.manifest;
        manifest.family = family;
        assert!(
            read(manifest.clone(), terms.clone(), &cmd)
                .unwrap()
                .is_empty()
        );
        let mut other = manifest.clone();
        other.position_uid = "other".into();
        assert!(read(other, terms.clone(), &cmd).is_err());
        let mut changed = terms.clone();
        changed.id = "different".into();
        assert!(read(manifest.clone(), changed, &cmd).is_err());
        cmd.start = Some(12.into());
        let facts = read(manifest, terms, &cmd).unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].commission, FillCommission::Unknown);
    }

    #[rstest::rstest]
    fn offline_fill_reports_require_final_fees_only_inside_the_window() {
        use nautilus_model::{financial::ExactMoney, reports::FillCommission, types::Currency};

        use crate::{
            execution_client::TBankReconciliationConfig, orders::BrokerOrderStatus,
            reports::AllocatedTradeCost,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fills.jsonl");
        let order = prepared();
        let id = order.request_id();
        let account = order.account();
        let mut journal = OrderJournal::create(&path, account).unwrap();
        let cash = |amount_nanos| ExactMoney {
            currency: Currency::RUB(),
            amount_nanos,
        };
        let stage = BrokerFillStage {
            trade_id: "one".into(),
            lots: 1,
            price: cash(100_250_000_000),
            execution_at: 12.into(),
        };
        let partial = BrokerOrderObservation {
            request_id: id,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: 2,
            lots_executed: 1,
            actual_commission: None,
            stages: vec![stage.clone()],
            observed_at: 13.into(),
            order_date: Some(11.into()),
        };
        journal.admit_submit(order.clone()).unwrap();
        journal.observe(partial.clone()).unwrap();
        let mut cmd = GenerateFillReports::new(
            UUID4::new(),
            30.into(),
            None,
            None,
            Some(13.into()),
            None,
            None,
            None,
            None,
        );
        let (verified, _) = crate::orders::tests::fixture();
        let instruments = [verified];
        let query = |cmd: &GenerateFillReports| {
            OrderJournal::read_execution_facts(&path, account, None, cmd, &instruments, false)
        };
        assert!(journal.retained_fill_reports(&cmd).unwrap().is_empty());
        drop(journal);
        assert!(query(&cmd).unwrap().is_empty());
        cmd.start = Some(12.into());
        let facts = query(&cmd).unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].commission, FillCommission::Unknown);
        assert!(facts[0].clone().into_final_report().is_err());
        let mut other = instruments.clone();
        other[0].manifest.mapping.uid = "other".into();
        assert!(
            OrderJournal::read_execution_facts(&path, account, None, &cmd, &other, false).is_err()
        );
        let mut journal = OrderJournal::reopen(&path, account).unwrap();
        assert!(journal.retained_fill_reports(&cmd).is_err());
        journal
            .observe(BrokerOrderObservation {
                status: BrokerOrderStatus::Cancelled,
                actual_commission: Some(cash(10_000_000)),
                stages: vec![],
                observed_at: 14.into(),
                ..partial
            })
            .unwrap();
        assert!(journal.retained_fill_reports(&cmd).is_err());
        journal
            .retain_costs(
                id,
                MatchedCosts {
                    bond_cash: None,
                    operation_id: "venue".into(),
                    costs: vec![AllocatedTradeCost {
                        stage,
                        commission: cash(10_000_000),
                    }],
                },
            )
            .unwrap();
        drop(journal);
        let settled = query(&cmd).unwrap();
        assert_eq!(settled.len(), 1);
        assert!(facts[0].same_execution(&settled[0]));
        assert_eq!(
            settled[0]
                .clone()
                .into_final_report()
                .unwrap()
                .commission
                .as_decimal(),
            rust_decimal::Decimal::new(1, 2)
        );
        let rows = OrderJournal::read_fill_reports(&path, account, None, &cmd).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].trade_id.as_str(), "one");
        assert_eq!(
            rows[0].last_qty.as_decimal(),
            rust_decimal::Decimal::from(10)
        );
        assert_eq!(
            rows[0].commission.as_decimal(),
            rust_decimal::Decimal::new(1, 2)
        );
        let mut config = TBankReconciliationConfig {
            broker_account: account.to_owned(),
            token: "test-token".to_owned().into(),
            journal_path: path.clone(),
            timeout_secs: 1,
            max_operation_pages: 1,
            instruments: instruments.to_vec(),
        };
        let mut statuses = GenerateOrderStatusReports::new(
            UUID4::new(),
            30.into(),
            false,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let original = std::fs::read(&path).unwrap();
        assert_eq!(
            config
                .retained_order_status_reports(None, &statuses, false)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            config
                .retained_fill_reports(None, &cmd, false)
                .unwrap()
                .len(),
            1
        );
        statuses.open_only = true;
        cmd.start = Some(29.into());
        assert!(
            config
                .retained_order_status_reports(None, &statuses, false)
                .unwrap()
                .is_empty()
        );
        assert!(
            config
                .retained_fill_reports(None, &cmd, false)
                .unwrap()
                .is_empty()
        );

        for inventory in [
            Vec::new(),
            other.to_vec(),
            vec![instruments[0].clone(), instruments[0].clone()],
        ] {
            config.instruments = inventory;
            assert!(
                OrderJournal::read_order_status_reports_with_opening(
                    &path,
                    account,
                    None,
                    &statuses,
                    &config.instruments,
                )
                .is_err()
            );
            assert!(
                config
                    .retained_order_status_reports(None, &statuses, false)
                    .is_err()
            );
            assert!(config.retained_fill_reports(None, &cmd, false).is_err());
        }
        assert_eq!(std::fs::read(&path).unwrap(), original);
        assert!(OrderJournal::read_fill_reports(&path, "other", None, &cmd).is_err());
        assert!(
            OrderJournal::read_fill_reports(&path, account, Some(order.instrument()), &cmd)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn retained_actual_costs_are_idempotent_and_immutable_after_restart() {
        use nautilus_model::financial::ExactMoney;

        use crate::{orders::BrokerOrderStatus, reports::AllocatedTradeCost};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("costs.jsonl");
        let order = prepared();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        let money = |n| ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos: n,
        };
        let stage = BrokerFillStage {
            trade_id: "trade".into(),
            lots: 2,
            price: money(100_250_000_000),
            execution_at: 12_u64.into(),
        };
        let obs = BrokerOrderObservation {
            request_id: order.request_id(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Filled,
            lots_requested: 2,
            lots_executed: 2,
            actual_commission: Some(money(7)),
            stages: vec![stage.clone()],
            observed_at: 13_u64.into(),
            order_date: Some(11_u64.into()),
        };
        journal.observe(obs.clone()).unwrap();
        let matched = MatchedCosts {
            bond_cash: None,
            operation_id: "operation".into(),
            costs: vec![AllocatedTradeCost {
                stage,
                commission: money(7),
            }],
        };
        let filled = journal.order_progress();
        journal
            .retain_costs(order.request_id(), matched.clone())
            .unwrap();
        let settled = journal.order_progress();
        assert!(settled > filled);
        journal
            .retain_costs(order.request_id(), matched.clone())
            .unwrap();
        assert_eq!(journal.order_progress(), settled);
        drop(journal);
        let mut journal = OrderJournal::reopen(&path, order.account()).unwrap();
        journal
            .retain_costs(order.request_id(), matched.clone())
            .unwrap();
        let mut changed = matched.clone();
        changed.costs[0].commission = money(8);
        let evidence = ExecutionConflictEvidence::Costs {
            request_id: order.request_id(),
            matched: changed.clone(),
        };
        assert!(journal.retain_costs(order.request_id(), changed).is_err());
        assert_eq!(journal.execution_conflict(), Some(&evidence));
        assert_eq!(journal.matched_costs(order.request_id()), Some(&matched));
        assert_eq!(journal.latest(order.request_id()), Some(&obs));
        drop(journal);

        let mut journal = OrderJournal::reopen(&path, order.account()).unwrap();
        assert_eq!(journal.execution_conflict(), Some(&evidence));
        assert_eq!(journal.matched_costs(order.request_id()), Some(&matched));
        assert_eq!(journal.latest(order.request_id()), Some(&obs));
        assert!(
            journal
                .complete_execution_prefix(order.request_id())
                .is_err()
        );
        assert!(journal.verify_private_inventory().is_err());
        assert!(
            journal
                .admit_submit(order)
                .unwrap_err()
                .to_string()
                .contains("retained execution conflict")
        );
        let changed = BrokerOrderObservation {
            actual_commission: Some(money(8)),
            observed_at: 14_u64.into(),
            ..obs
        };
        assert!(journal.observe(changed).is_err());
    }

    #[rstest::rstest]
    fn contradictory_execution_observation_is_quarantined_across_restart() {
        use nautilus_model::financial::ExactMoney;

        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("execution-conflict.jsonl");
        let order = prepared();
        let id = order.request_id();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        let price = ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos: 100_250_000_000,
        };
        let stage = BrokerFillStage {
            trade_id: "trade".into(),
            lots: 1,
            price,
            execution_at: 12_u64.into(),
        };
        let prior = BrokerOrderObservation {
            request_id: id,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: 2,
            lots_executed: 1,
            actual_commission: None,
            stages: vec![stage],
            observed_at: 15_u64.into(),
            order_date: Some(11_u64.into()),
        };
        journal.observe(prior.clone()).unwrap();
        let regressed = BrokerOrderObservation {
            status: BrokerOrderStatus::New,
            lots_executed: 0,
            stages: vec![],
            observed_at: 14_u64.into(),
            ..prior.clone()
        };
        assert!(journal.observe(regressed.clone()).is_err());
        assert!(journal.execution_conflict().is_none());

        // The same decrease in a newer, correctly scoped broker observation
        // is contradictory economic evidence, not an authorized fill void.
        let candidate = BrokerOrderObservation {
            observed_at: 16_u64.into(),
            ..regressed
        };
        assert!(journal.observe(candidate.clone()).is_err());
        let evidence = ExecutionConflictEvidence::Observation(candidate);
        assert_eq!(journal.execution_conflict(), Some(&evidence));
        assert_eq!(journal.latest(id), Some(&prior));
        drop(journal);
        let mut journal = OrderJournal::reopen(&path, order.account()).unwrap();
        assert_eq!(journal.execution_conflict(), Some(&evidence));
        assert_eq!(journal.latest(id), Some(&prior));
        assert!(journal.require_consistent_executions().is_err());
        assert!(journal.complete_execution_prefix(id).is_err());
        assert!(journal.observe(prior).is_err());
        // Cancellation remains a separate, risk-reducing request. Quarantine
        // cannot itself fabricate the terminal status or acknowledge it.
        journal
            .admit_cancel(UUID4::new(), id, 17_u64.into())
            .unwrap();
    }

    #[rstest::rstest]
    fn private_cancel_recheck_requires_local_intent_and_exact_creation_clock(
        #[values(false, true)] production: bool,
    ) {
        use crate::{
            orders::BrokerOrderStatus,
            recovery::tests::{working_journal, working_pair},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = working_journal(&path, production);
        let pair = working_pair(&mut journal, true);
        let id = pair.snapshots[0].0;
        let mut obs = journal.latest(id).unwrap().clone();
        let first = PrivateOrderState {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "orders".into(),
            account: "account".into(),
            venue_order_id: obs.venue_order_id.clone(),
            request_id: Some(id.to_string()),
            instrument_uid: journal.order(id).unwrap().uid().into(),
            side: OrderSide::Buy,
            status: BrokerOrderStatus::New,
            order_type: 1,
            time_in_force: 1,
            lot_size: 10,
            requested: 2,
            executed: 0,
            left: 2,
            cancelled: 0,
            created_at: Some(13.into()),
            completion_at: None,
            received_at: 14.into(),
            trades: vec![],
            provisional: false,
        };
        journal.observe_private_state(first.clone()).unwrap();
        let cancel = PrivateOrderState {
            status: BrokerOrderStatus::Cancelled,
            ordinal: 2,
            created_at: obs.order_date,
            completion_at: Some(16.into()),
            received_at: 17.into(),
            left: 0,
            cancelled: 2,
            ..first.clone()
        };
        assert_eq!(journal.private_cancel_recheck(&cancel), None);
        journal.admit_cancel(UUID4::new(), id, 15.into()).unwrap();
        assert_eq!(
            journal.private_cancel_recheck(&cancel),
            (!production).then_some(id)
        );

        for wrong in [
            PrivateOrderState {
                created_at: first.created_at,
                ..cancel.clone()
            },
            PrivateOrderState {
                created_at: Some(11.into()),
                ..cancel.clone()
            },
            PrivateOrderState {
                request_id: None,
                ..cancel.clone()
            },
            PrivateOrderState {
                request_id: Some(UUID4::new().to_string()),
                ..cancel.clone()
            },
            PrivateOrderState {
                account: "other".into(),
                ..cancel.clone()
            },
        ] {
            assert!(journal.private_cancel_recheck(&wrong).is_none());
        }
        assert!(journal.observe_private_state(cancel.clone()).is_err());
        assert_eq!(journal.private_state(&obs.venue_order_id), Some(&first));
        obs.status = BrokerOrderStatus::Cancelled;
        obs.observed_at = 18.into();
        journal.observe(obs.clone()).unwrap();
        assert!(journal.private_cancel_recheck(&cancel).is_none());
        journal.observe_private_state(cancel).unwrap();
        drop(journal);

        let journal = OrderJournal::reopen_scoped(
            &path,
            "account",
            production.then_some(pair.instruments[0].manifest.mapping.instrument),
        )
        .unwrap();
        let retained = journal.private_state(&obs.venue_order_id).unwrap();
        assert_eq!(retained.created_at, first.created_at);
        assert_eq!(retained.status, BrokerOrderStatus::Cancelled);
    }

    #[rstest::rstest]
    fn private_order_state_checks_identity_and_terminal_conflicts_after_replay() {
        use nautilus_model::enums::OrderSide;

        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("states.jsonl");
        let order = prepared();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        let state = PrivateOrderState {
            session: UUID4::new(),
            ordinal: 2,
            stream_id: "orders".into(),
            account: order.account().into(),
            venue_order_id: "venue".into(),
            request_id: Some(order.request_id().to_string()),
            instrument_uid: order.uid().into(),
            side: OrderSide::Buy,
            status: BrokerOrderStatus::New,
            order_type: 1,
            time_in_force: 1,
            lot_size: 10,
            requested: 2,
            executed: 0,
            left: 2,
            cancelled: 0,
            created_at: Some(12_u64.into()),
            completion_at: None,
            received_at: 13_u64.into(),
            trades: vec![],
            provisional: false,
        };
        let mut provisional = state.clone();
        provisional.ordinal = 1;
        provisional.venue_order_id = "transient".into();
        provisional.provisional = true;
        journal.observe_private_state(provisional).unwrap();
        assert_eq!(journal.order_progress(), 0);
        assert!(journal.private_state("transient").is_none());
        journal.observe_private_state(state.clone()).unwrap();
        let working = journal.order_progress();
        assert_ne!(working, 0);
        assert!(journal.request_for_venue("venue").is_none());
        let mut conflict = state.clone();
        conflict.ordinal = 3;
        conflict.venue_order_id = "another".into();
        assert!(journal.observe_private_state(conflict).is_err());
        let mut filled = state;
        filled.ordinal = 3;
        filled.status = BrokerOrderStatus::Filled;
        filled.executed = 2;
        filled.left = 0;
        filled.completion_at = Some(14_u64.into());
        filled.received_at = 15_u64.into();
        filled.trades = vec![PrivateTrade {
            trade_id: "actual".into(),
            quantity: 20,
            quote_nanos: 100_250_000_000,
            execution_at: 14_u64.into(),
        }];
        journal.observe_private_state(filled.clone()).unwrap();
        assert!(journal.order_progress() > working);
        drop(journal);
        let mut journal = OrderJournal::reopen(&path, order.account()).unwrap();
        assert_eq!(journal.order_progress(), 0);
        assert_eq!(journal.private_state("venue"), Some(&filled));
        let mut obs = BrokerOrderObservation {
            request_id: order.request_id(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Cancelled,
            lots_requested: 2,
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 16_u64.into(),
            order_date: Some(12_u64.into()),
        };
        assert!(journal.observe(obs.clone()).is_err());
        obs.status = BrokerOrderStatus::Filled;
        obs.lots_executed = 2;
        journal.observe(obs).unwrap();
        assert_eq!(
            journal.private_trades_for(order.request_id()).unwrap(),
            filled.trades
        );
    }

    #[rstest::rstest]
    fn private_trades_survive_restart_and_conflicting_ids_are_refused() {
        use nautilus_model::enums::OrderSide;

        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("private.jsonl");
        let order = prepared();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        let fact = PrivateTrade {
            trade_id: "trade-1".into(),
            quantity: 10,
            quote_nanos: 100_250_000_000,
            execution_at: 12_u64.into(),
        };
        let batch = PrivateTradeBatch {
            session: UUID4::new(),
            ordinal: 2,
            stream_id: "stream".into(),
            account: order.account().into(),
            venue_order_id: "venue".into(),
            instrument_uid: order.uid().into(),
            side: OrderSide::Buy,
            created_at: 13_u64.into(),
            received_at: 14_u64.into(),
            trades: vec![fact.clone()],
        };
        // Private evidence may arrive before the unary response binds the alias.
        journal.observe_private(batch.clone()).unwrap();
        assert_ne!(journal.order_progress(), 0);
        assert!(journal.private_trades_for(order.request_id()).is_err());
        journal
            .observe(BrokerOrderObservation {
                request_id: order.request_id(),
                venue_order_id: "venue".into(),
                status: BrokerOrderStatus::Partial,
                lots_requested: 2,
                lots_executed: 1,
                actual_commission: None,
                stages: vec![],
                observed_at: 15_u64.into(),
                order_date: Some(11_u64.into()),
            })
            .unwrap();
        assert_eq!(
            journal.private_trades_for(order.request_id()).unwrap(),
            vec![fact.clone()]
        );
        assert!(journal.observe_private(batch.clone()).is_err());
        let mut replay = batch;
        replay.ordinal = 3;
        let progress = journal.order_progress();
        journal.observe_private(replay.clone()).unwrap();
        assert_eq!(journal.order_progress(), progress);
        replay.ordinal = 4;
        replay.trades[0].quantity = 20;
        replay.received_at = 16_u64.into();
        let evidence = ExecutionConflictEvidence::PrivateTrades(replay.clone());
        assert!(journal.observe_private(replay).is_err());
        assert_eq!(journal.execution_conflict(), Some(&evidence));
        let before = journal.execution_conflict_review().unwrap().unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, order.account()).unwrap();
        assert_eq!(
            journal.private_trades_for(order.request_id()).unwrap(),
            vec![fact]
        );
        assert_eq!(journal.execution_conflict(), Some(&evidence));
        assert_eq!(journal.execution_conflict_review().unwrap(), Some(before));
        assert!(journal.require_consistent_executions().is_err());
    }

    #[rstest::rstest]
    fn sandbox_private_clocks_preserve_one_trade_across_restart() {
        use nautilus_model::enums::OrderSide;

        use crate::orders::BrokerOrderStatus;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("private-clocks.jsonl");
        let order = prepared();
        let request = order.request_id();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        journal
            .observe(BrokerOrderObservation {
                request_id: request,
                venue_order_id: "venue".into(),
                status: BrokerOrderStatus::Partial,
                lots_requested: 2,
                lots_executed: 1,
                actual_commission: None,
                stages: vec![],
                observed_at: 20_u64.into(),
                order_date: Some(11_u64.into()),
            })
            .unwrap();
        let fine = PrivateTrade {
            trade_id: "trade-1".into(),
            quantity: 10,
            quote_nanos: 100_250_000_000,
            execution_at: 99_517_u64.into(),
        };
        let mut batch = PrivateTradeBatch {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "trades".into(),
            account: order.account().into(),
            venue_order_id: "venue".into(),
            instrument_uid: order.uid().into(),
            side: OrderSide::Buy,
            created_at: 100_000_u64.into(),
            received_at: 110_000_u64.into(),
            trades: vec![fine.clone()],
        };
        journal.observe_private(batch.clone()).unwrap();
        batch.ordinal = 2;
        batch.trades[0].execution_at = 100_000_u64.into();

        let legacy_path = dir.path().join("legacy-conflict.jsonl");
        std::fs::copy(&path, &legacy_path).unwrap();
        let mut legacy = OrderJournal::reopen(&legacy_path, order.account()).unwrap();
        let evidence = ExecutionConflictEvidence::PrivateTrades(batch.clone());
        legacy
            .commit(Record::ExecutionConflict(evidence.clone()))
            .unwrap();
        drop(legacy);
        let legacy = OrderJournal::reopen(&legacy_path, order.account()).unwrap();
        assert_eq!(legacy.execution_conflict(), Some(&evidence));

        journal.observe_private(batch.clone()).unwrap();
        drop(journal);

        let mut journal = OrderJournal::reopen(&path, order.account()).unwrap();
        assert_eq!(journal.private_trades_for(request).unwrap(), vec![fine]);
        assert!(journal.execution_conflict().is_none());
        batch.ordinal = 3;
        batch.trades[0].quote_nanos += 1;
        assert!(journal.observe_private(batch).is_err());
        assert!(journal.execution_conflict().is_some());
    }

    #[rstest::rstest]
    fn private_cumulative_regression_is_quarantined_without_replacing_evidence() {
        use nautilus_model::{enums::OrderSide, financial::ExactMoney};

        use crate::orders::BrokerOrderStatus;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("private-regression.jsonl");
        let order = prepared();
        let id = order.request_id();
        let mut journal = OrderJournal::create(&path, order.account()).unwrap();
        journal.admit_submit(order.clone()).unwrap();
        let price = ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos: 100_250_000_000,
        };
        let stage = BrokerFillStage {
            trade_id: "trade".into(),
            lots: 1,
            price,
            execution_at: 13_u64.into(),
        };
        let original = BrokerOrderObservation {
            request_id: id,
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: 2,
            lots_executed: 1,
            actual_commission: None,
            stages: vec![stage],
            observed_at: 15_u64.into(),
            order_date: Some(12_u64.into()),
        };
        journal.observe(original.clone()).unwrap();
        let state = PrivateOrderState {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "orders".into(),
            account: order.account().into(),
            venue_order_id: "venue".into(),
            request_id: Some(id.to_string()),
            instrument_uid: order.uid().into(),
            side: OrderSide::Buy,
            status: BrokerOrderStatus::Partial,
            order_type: 1,
            time_in_force: 1,
            lot_size: 10,
            requested: 2,
            executed: 1,
            left: 1,
            cancelled: 0,
            created_at: Some(12_u64.into()),
            completion_at: None,
            received_at: 16_u64.into(),
            trades: vec![PrivateTrade {
                trade_id: "trade".into(),
                quantity: 10,
                quote_nanos: 100_250_000_000,
                execution_at: 13_u64.into(),
            }],
            provisional: false,
        };
        journal.observe_private_state(state.clone()).unwrap();
        let mut candidate = state.clone();
        candidate.ordinal = 2;
        candidate.received_at = 17_u64.into();
        candidate.status = BrokerOrderStatus::New;
        candidate.executed = 0;
        candidate.left = 2;
        candidate.trades.clear();
        assert!(journal.observe_private_state(candidate.clone()).is_err());
        let evidence = ExecutionConflictEvidence::PrivateState(candidate);
        assert_eq!(journal.execution_conflict(), Some(&evidence));
        let review = journal.execution_conflict_review().unwrap().unwrap();
        assert_eq!(review.retained_observation, original);
        assert_eq!(review.retained_private_state, Some(state));
        assert_eq!(review.contradiction, evidence);
        drop(journal);
        let journal = OrderJournal::reopen(&path, order.account()).unwrap();
        assert_eq!(journal.execution_conflict_review().unwrap(), Some(review));
        assert!(journal.require_consistent_executions().is_err());
    }

    #[rstest::rstest]
    fn submission_identity_is_durable_and_scope_locked() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let order = prepared();
        let mut j = OrderJournal::create(&path, order.account()).unwrap();
        assert!(OrderJournal::reopen(&path, order.account()).is_err());
        j.admit_submit(order.clone()).unwrap();
        assert!(j.admit_submit(order.clone()).is_err());
        assert_eq!(j.pending(), vec![order.request_id()]);
        assert!(OrderJournal::read_order_submissions(&path, order.account(), None).is_err());
        drop(j);
        let rows = OrderJournal::read_order_submissions(&path, order.account(), None).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].source, SubmissionSource::Unknown);
        assert_eq!(rows[0].submitted, None);
        assert_eq!(rows[0].release_id(), None);
        assert_eq!(rows[0].request_id, order.request_id());
        assert_eq!(rows[0].initial_request_id, order.request_id());
        assert_eq!(rows[0].pending_replacement_id, None);
        let mut j = OrderJournal::reopen(&path, order.account()).unwrap();
        assert_eq!(j.order(order.request_id()), Some(&order));
        assert!(j.admit_submit(order.clone()).is_err());
        drop(j);
        assert!(OrderJournal::reopen(&path, "different").is_err());
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"{").unwrap();
        file.sync_all().unwrap();
        assert!(OrderJournal::reopen(&path, order.account()).is_err());
    }
}

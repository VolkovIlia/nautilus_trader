//! Source-matched order and fill reports for the native execution engine.
//! The adapter does not publish these reports automatically. A fill report is
//! only constructed after complete, matched terminal spot cost authority.

use std::{
    collections::{HashMap, HashSet},
    fmt::Display,
};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_common::messages::execution::{
    GenerateFillReports, GenerateOrderStatusReports, GeneratePositionStatusReports,
};
use nautilus_core::{UnixNanos, datetime::try_datetime_to_unix_nanos};
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderStatus, PositionSide},
    financial::{DatedTerms, ExactMoney, QuantityUnit, QuoteConvention},
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    reports::{ExecutionFillFact, FillReport, OrderStatusReport, PositionStatusReport},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    orders::{
        BrokerFillStage, BrokerOrderObservation, BrokerOrderStatus, OrderInstruction, PreparedOrder,
    },
    provider::{InstrumentFamily, VerifiedInstrument},
    tbank::{Quotation, integer},
};

pub(crate) fn validate_order_query(cmd: &GenerateOrderStatusReports) -> anyhow::Result<()> {
    if cmd.open_only {
        return validate_open_order_query(cmd);
    }
    anyhow::ensure!(
        cmd.params.is_none()
            && cmd
                .start
                .is_none_or(|start| start <= cmd.end.unwrap_or(cmd.ts_init))
            && cmd.end.is_none_or(|end| end <= cmd.ts_init),
        "invalid retained order query"
    );
    Ok(())
}

pub(crate) fn validate_open_order_query(cmd: &GenerateOrderStatusReports) -> anyhow::Result<()> {
    // LiveNode supplies a lookback for its open-order check. A current broker
    // snapshot includes resting orders even if accepted before that lookback.
    anyhow::ensure!(
        cmd.params.is_none()
            && cmd.open_only
            && cmd.end.is_none()
            && cmd.start.is_none_or(|start| start <= cmd.ts_init),
        "only current open-order snapshots are available"
    );
    Ok(())
}

pub(crate) fn validate_fill_query(
    cmd: &GenerateFillReports,
    instruments: &[VerifiedInstrument],
) -> anyhow::Result<()> {
    validate_fill_window(cmd)?;
    anyhow::ensure!(
        !instruments.is_empty()
            && cmd
                .instrument_id
                .is_none_or(|id| instruments
                    .iter()
                    .any(|item| item.manifest.mapping.instrument == id)),
        "fill request outside configured instrument scope"
    );
    Ok(())
}

pub(crate) fn validate_fill_window(cmd: &GenerateFillReports) -> anyhow::Result<()> {
    anyhow::ensure!(
        cmd.params.is_none()
            && cmd
                .start
                .zip(cmd.end)
                .is_none_or(|(start, end)| start <= end),
        "invalid T-Bank fill query parameters or window"
    );
    Ok(())
}

// Resolve the venue order before dropping opening trades or applying time
// bounds. A working order may have no trades, and a partial fill may have many.
pub(crate) fn validate_class_fill_identity(
    cmd: &GenerateFillReports,
    orders: &[OrderStatusReport],
    opening: &[ExecutionFillFact],
    facts: &[ExecutionFillFact],
) -> anyhow::Result<()> {
    let Some(venue) = cmd.venue_order_id else {
        return Ok(());
    };
    let mut listings = orders
        .iter()
        .filter(|order| order.venue_order_id == venue)
        .map(|order| order.instrument_id)
        .chain(
            opening
                .iter()
                .filter(|fact| fact.venue_order_id == venue)
                .map(|fact| fact.instrument_id),
        );
    let instrument = listings.next().context("unknown class venue order")?;
    anyhow::ensure!(
        cmd.instrument_id.is_none_or(|id| id == instrument)
            && listings.all(|id| id == instrument)
            && facts
                .iter()
                .all(|fact| fact.venue_order_id != venue || fact.instrument_id == instrument),
        "fill instrument mismatch"
    );
    Ok(())
}

pub(crate) fn selected_fills(
    cmd: &GenerateFillReports,
    account: AccountId,
    facts: Vec<ExecutionFillFact>,
) -> anyhow::Result<Vec<FillReport>> {
    selected_execution_facts(cmd, account, facts)?
        .into_iter()
        .map(ExecutionFillFact::into_final_report)
        .collect()
}

pub(crate) fn selected_execution_facts(
    cmd: &GenerateFillReports,
    account: AccountId,
    facts: Vec<ExecutionFillFact>,
) -> anyhow::Result<Vec<ExecutionFillFact>> {
    let mut seen = HashSet::new();
    let mut reports = Vec::new();

    for fact in facts {
        anyhow::ensure!(
            fact.account_id == account && seen.insert((fact.instrument_id, fact.trade_id)),
            "foreign account or duplicate execution in T-Bank fill query"
        );

        if cmd.instrument_id.is_none_or(|id| id == fact.instrument_id)
            && cmd
                .venue_order_id
                .is_none_or(|id| id == fact.venue_order_id)
            && cmd.start.is_none_or(|at| fact.ts_event >= at)
            && cmd.end.is_none_or(|at| fact.ts_event <= at)
        {
            reports.push(fact);
        }
    }
    reports.sort_unstable_by_key(|row| (row.ts_event, row.instrument_id, row.trade_id));
    Ok(reports)
}

pub(crate) fn validate_position_query(
    cmd: &GeneratePositionStatusReports,
    instruments: &[VerifiedInstrument],
) -> anyhow::Result<()> {
    anyhow::ensure!(
        cmd.start.is_none() && cmd.end.is_none() && cmd.params.is_none(),
        "only current T-Bank position snapshots are available"
    );
    anyhow::ensure!(
        !instruments.is_empty()
            && cmd
                .instrument_id
                .is_none_or(|id| instruments
                    .iter()
                    .any(|item| item.manifest.mapping.instrument == id)),
        "position request outside configured instrument scope"
    );
    Ok(())
}

// Native net positions are signed units. Neither a lot conversion nor an
// acquisition price can be inferred from a current account observation.
pub(crate) fn position_report(
    account: AccountId,
    instrument: InstrumentId,
    precision: u8,
    units: Decimal,
    at: UnixNanos,
) -> anyhow::Result<PositionStatusReport> {
    let side = if units.is_zero() {
        PositionSide::Flat
    } else if units.is_sign_negative() {
        PositionSide::Short
    } else {
        PositionSide::Long
    };
    let quantity = Quantity::from_decimal_dp(units.abs(), precision)?;
    anyhow::ensure!(
        quantity.as_decimal() == units.abs(),
        "inexact broker position quantity"
    );
    Ok(PositionStatusReport::new(
        account, instrument, side, quantity, at, at, None, None, None,
    ))
}

fn quantity(order: &PreparedOrder, lots: i64) -> anyhow::Result<Quantity> {
    let value = Decimal::from(order.native_units(lots)?);
    let qty = Quantity::from_decimal_dp(value, order.size_precision())?;
    anyhow::ensure!(qty.as_decimal() == value, "inexact native quantity");
    Ok(qty)
}

fn price(value: Decimal, precision: u8) -> anyhow::Result<Price> {
    let p = Price::from_decimal_dp(value, precision)?;
    anyhow::ensure!(p.as_decimal() == value, "inexact native price");
    Ok(p)
}

/// Construct a native order report from the immutable request and a broker observation.
/// The broker order date is required. Last time is the observation receipt, not an
/// invented execution time. A report alone must never generate inferred fills.
pub fn order_report(
    account: AccountId,
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
) -> anyhow::Result<OrderStatusReport> {
    obs.validate_retained(order)?;
    let accepted = obs
        .order_date
        .context("broker order date unavailable; query state")?;
    let (kind, tif) = order.instruction().native_type();
    let status = match obs.status {
        BrokerOrderStatus::New => OrderStatus::Accepted,
        BrokerOrderStatus::Partial => OrderStatus::PartiallyFilled,
        BrokerOrderStatus::Filled => OrderStatus::Filled,
        BrokerOrderStatus::Cancelled => OrderStatus::Canceled,
        BrokerOrderStatus::Rejected => OrderStatus::Rejected,
    };
    let mut report = OrderStatusReport::new(
        account,
        order.instrument(),
        Some(order.client_order_id()),
        VenueOrderId::new_checked(&obs.venue_order_id)?,
        Some(order.side()),
        kind,
        tif,
        status,
        quantity(order, obs.lots_requested)?,
        quantity(order, obs.lots_executed)?,
        accepted,
        obs.observed_at,
        obs.observed_at,
        None,
    );
    report.reduce_only = order.reduction.is_some();
    report.price = order
        .native_price()
        .map(|p| price(p, order.price_precision()))
        .transpose()?;
    Ok(report)
}

#[derive(Deserialize)]
struct WireMoney {
    currency: String,
    #[serde(flatten)]
    value: Quotation,
}
impl WireMoney {
    fn exact(&self) -> anyhow::Result<ExactMoney> {
        let d = self.value.decimal()?;
        anyhow::ensure!(d.scale() == 9, "invalid wire precision");
        Ok(ExactMoney {
            currency: self.currency.to_ascii_uppercase().parse::<Currency>()?,
            amount_nanos: d.mantissa(),
        })
    }
}
#[derive(Deserialize)]
struct Trade {
    num: String,
    date: Timestamp,
    quantity: Value,
    price: WireMoney,
}
#[derive(Deserialize)]
struct Trades {
    #[serde(default)]
    trades: Vec<Trade>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Operation {
    id: String,
    broker_account_id: String,
    instrument_uid: String,
    position_uid: String,
    #[serde(rename = "type")]
    operation_type: String,
    state: String,
    quantity: Value,
    quantity_done: Value,
    quantity_rest: Option<Value>,
    commission: Option<WireMoney>,
    payment: Option<WireMoney>,
    accrued_int: Option<WireMoney>,
    trades_info: Trades,
}

/// One verified sandbox execution with its principal and actual fee kept separate.
#[derive(Clone, Debug, Serialize)]
pub struct SandboxExecution {
    pub fill: FillReport,
    /// Signed amount reported by the operations API. Futures report notional here.
    pub reported_payment: ExactMoney,
    /// Signed principal movement attributable to the execution, when it is a cash trade.
    pub cash_principal: Option<ExactMoney>,
    /// Accrued interest included in the dirty payment of a bond execution.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accrued_interest: Option<ExactMoney>,
}

/// One sandbox operation, with aggregate payment and interest kept separate
/// from the native fills. Split fills carry quantity-allocated commission.
#[derive(Clone, Debug, Serialize)]
pub struct SandboxSettlement {
    pub fills: Vec<FillReport>,
    pub reported_payment: ExactMoney,
    pub cash_principal: Option<ExactMoney>,
    pub accrued_interest: Option<ExactMoney>,
}

fn sandbox_trade_price(
    trade: &Trade,
    family: InstrumentFamily,
    terms: &DatedTerms,
) -> anyhow::Result<Decimal> {
    sandbox_native_price(
        trade.price.value.decimal()?,
        &trade.price.currency,
        family,
        terms,
    )
}

fn sandbox_native_price(
    wire_price: Decimal,
    currency: &str,
    family: InstrumentFamily,
    terms: &DatedTerms,
) -> anyhow::Result<Decimal> {
    let cash_currency = terms.money.currency.code.as_str();
    let native_price = match (family, terms.money.quotation) {
        (
            InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Option,
            QuoteConvention::CurrencyPerUnit,
        ) => {
            anyhow::ensure!(
                currency.eq_ignore_ascii_case(cash_currency),
                "trade price currency mismatch"
            );
            wire_price
        }
        (
            InstrumentFamily::Currency,
            QuoteConvention::CurrencyPerQuoteNominal { quote_nominal },
        ) => {
            anyhow::ensure!(
                currency.eq_ignore_ascii_case(cash_currency),
                "FX price currency mismatch"
            );
            wire_price
                .checked_mul(quote_nominal)
                .context("FX quote overflow")?
        }
        (
            InstrumentFamily::Bond,
            QuoteConvention::CleanPercent {
                nominal,
                nominal_currency,
                nominal_fx: None,
            },
        ) => {
            anyhow::ensure!(
                terms.money.currency == nominal_currency
                    && currency.eq_ignore_ascii_case(cash_currency),
                "unsupported bond settlement denomination"
            );
            wire_price
                .checked_mul(Decimal::from(100))
                .and_then(|price| price.checked_div(nominal))
                .context("bond quote conversion failed")?
        }
        (InstrumentFamily::Future, QuoteConvention::Points { .. }) => {
            anyhow::ensure!(
                currency.eq_ignore_ascii_case("pt."),
                "missing futures point quotation"
            );
            wire_price
        }
        _ => anyhow::bail!("unsupported sandbox execution quote convention"),
    };
    Ok(native_price)
}

/// Match a complete, single-lot execution using an independently queried order,
/// executed operation and its fee debit. The actual Operation Trade ID supplies
/// the fill identity when sandbox `GetOrderState` omits stages.
///
/// # Errors
/// Returns an error if it encounters scope, identity, quantity, fee, timestamp or settlement
/// conflicts.
pub fn sandbox_execution(
    account: AccountId,
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    verified: &VerifiedInstrument,
    terms: &DatedTerms,
    operation: Value,
    fee_debit: Option<&Value>,
) -> anyhow::Result<SandboxExecution> {
    anyhow::ensure!(
        observation.status == BrokerOrderStatus::Filled && observation.lots_executed == 1,
        "single-lot sandbox execution required"
    );
    let settlement = sandbox_settlement(
        account,
        order,
        observation,
        verified,
        terms,
        operation,
        fee_debit,
    )?;
    let [fill] = settlement
        .fills
        .try_into()
        .map_err(|_| anyhow::anyhow!("single sandbox trade required"))?;
    Ok(SandboxExecution {
        fill,
        reported_payment: settlement.reported_payment,
        cash_principal: settlement.cash_principal,
        accrued_interest: settlement.accrued_interest,
    })
}

/// Verify terminal sandbox fills and the aggregate operation against retained
/// order terms, actual trades and the independent broker fee debit.
///
/// # Errors
/// Returns an error if identities, quantities, terms, prices, stages or totals differ.
pub fn sandbox_settlement(
    account: AccountId,
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    verified: &VerifiedInstrument,
    terms: &DatedTerms,
    operation: Value,
    fee_debit: Option<&Value>,
) -> anyhow::Result<SandboxSettlement> {
    anyhow::ensure!(
        order.matches_listing(verified),
        "sandbox settlement listing changed"
    );
    check_listing_and_debit(verified, &operation, fee_debit)?;
    SandboxSettlementEvidence::new(verified, terms, operation, fee_debit)?.settlement(
        account,
        order,
        observation,
    )
}

pub(crate) fn check_listing_and_debit(
    verified: &VerifiedInstrument,
    operation: &Value,
    debit: Option<&Value>,
) -> anyhow::Result<()> {
    for row in std::iter::once(operation).chain(debit) {
        crate::accounts::ListingEvidence::deserialize(row)?.check(verified)?;
    }
    Ok(())
}

// Retain the broker inputs, not generated report IDs. The live and offline
// paths recheck the same operation, fee debit and dated price conversion.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SandboxSettlementEvidence {
    family: InstrumentFamily,
    position_uid: String,
    terms: DatedTerms,
    operation: Value,
    fee_debit: Option<Value>,
}

impl SandboxSettlementEvidence {
    pub(crate) fn new(
        verified: &VerifiedInstrument,
        terms: &DatedTerms,
        operation: Value,
        fee_debit: Option<&Value>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            terms.instrument == verified.manifest.mapping.instrument
                && operation["instrumentUid"] == verified.manifest.mapping.uid
                && verified.terms_id == terms.id
                && terms.money.lot_size == Decimal::from(verified.manifest.mapping.lot_size)
                && terms.money.price_increment == verified.min_price_increment,
            "sandbox settlement requires a verified terminal execution"
        );
        Ok(Self {
            family: verified.manifest.family,
            position_uid: verified.manifest.position_uid.clone(),
            terms: terms.clone(),
            operation,
            fee_debit: fee_debit.cloned(),
        })
    }

    pub(crate) fn shares_scope(&self, other: &Self) -> bool {
        use InstrumentFamily::{Currency, Future, Option};

        let instrument = self.terms.instrument;
        let peer = other.terms.instrument;
        if instrument == peer {
            return self.family == other.family;
        }
        instrument.venue == peer.venue
            && matches!(
                (self.family, other.family),
                (Currency, Currency) | (Future | Option, Future | Option)
            )
    }

    // Called only after settlement() has decoded and validated every trade.
    pub(crate) fn validated_trade_ids(&self) -> impl Iterator<Item = &str> {
        self.operation["tradesInfo"]["trades"]
            .as_array()
            .expect("validated settlement trades")
            .iter()
            .map(|trade| trade["num"].as_str().expect("validated trade ID"))
    }

    pub(crate) fn operation_ids(&self) -> impl Iterator<Item = &str> {
        std::iter::once(&self.operation)
            .chain(self.fee_debit.as_ref())
            .filter_map(|row| row["id"].as_str())
    }

    pub(crate) fn agrees_with(
        &self,
        later: &Self,
        account: AccountId,
        order: &PreparedOrder,
        observation: &BrokerOrderObservation,
    ) -> anyhow::Result<()> {
        let old = self.settlement(account, order, observation)?;
        let new = later.settlement(account, order, observation)?;
        anyhow::ensure!(
            self.family == later.family
                && self.position_uid == later.position_uid
                && self.terms == later.terms
                && self.fee_debit.as_ref().map(|row| &row["id"])
                    == later.fee_debit.as_ref().map(|row| &row["id"])
                && old.reported_payment == new.reported_payment
                && old.accrued_interest == new.accrued_interest
                && old
                    .fills
                    .iter()
                    .map(crate::class_recovery::fact)
                    .eq(new.fills.iter().map(crate::class_recovery::fact)),
            "sandbox settlement changed after reconciliation"
        );
        Ok(())
    }

    // An order status can omit trades. Only a fully reconciled operation
    // can supply them, and it must include every previously observed stage.
    pub(crate) fn working_execution(
        &self,
        account: AccountId,
        order: &PreparedOrder,
        observation: &BrokerOrderObservation,
        verified: &VerifiedInstrument,
        retained: &[BrokerFillStage],
    ) -> anyhow::Result<(SandboxSettlement, Vec<BrokerFillStage>)> {
        let op: Operation = Operation::deserialize(&self.operation)?;
        let lot = order.native_units(1)?;
        anyhow::ensure!(lot > 0, "invalid working lot");
        let mut stages = Vec::with_capacity(op.trades_info.trades.len());

        for trade in &op.trades_info.trades {
            let units = integer(&trade.quantity)?;
            anyhow::ensure!(units > 0 && units % lot == 0, "nonintegral operation lot");
            let price = if self.family == InstrumentFamily::Future {
                let points = sandbox_trade_price(trade, self.family, &self.terms)?;
                self.terms
                    .money
                    .consideration(points, Decimal::ONE, QuantityUnit::Native)?
            } else {
                trade.price.exact()?
            };
            stages.push(BrokerFillStage {
                trade_id: trade.num.clone(),
                lots: units / lot,
                price,
                execution_at: try_datetime_to_unix_nanos(trade.date)?,
            });
        }
        verify_execution_prefix_extension(retained, &stages)?;
        let facts =
            sandbox_class_facts(account, order, observation, &stages, verified, &self.terms)?;
        let flow = self.working_cash_flow(account, order, observation, &facts)?;
        Ok((flow, stages))
    }

    // An executed operation can cover the current prefix of a working order.
    // Its debit is authoritative for cash reconciliation only. The allocation
    // across trades may change when the remaining lots execute.
    pub(crate) fn working_cash_flow(
        &self,
        account: AccountId,
        order: &PreparedOrder,
        observation: &BrokerOrderObservation,
        facts: &[ExecutionFillFact],
    ) -> anyhow::Result<SandboxSettlement> {
        observation.validate_retained(order)?;
        anyhow::ensure!(
            account.as_str().strip_prefix("TBANK_SANDBOX-") == Some(order.account())
                && observation.status == BrokerOrderStatus::Partial
                && order.instruction() == OrderInstruction::LimitDay
                && matches!(
                    self.family,
                    InstrumentFamily::Bond
                        | InstrumentFamily::Currency
                        | InstrumentFamily::Option
                        | InstrumentFamily::Future
                ),
            "invalid working sandbox cash flow"
        );
        let flow = match_sandbox_operation(account, order, observation, self)?;
        anyhow::ensure!(
            flow.fills.len() == facts.len()
                && flow
                    .fills
                    .iter()
                    .zip(facts)
                    .all(|(fill, observed)| observed
                        .same_execution(&crate::class_recovery::fact(fill))),
            "working class operation differs from retained execution prefix"
        );
        Ok(flow)
    }

    pub(crate) fn settlement(
        &self,
        account: AccountId,
        order: &PreparedOrder,
        observation: &BrokerOrderObservation,
    ) -> anyhow::Result<SandboxSettlement> {
        observation.validate_retained(order)?;
        anyhow::ensure!(
            account.as_str().strip_prefix("TBANK_SANDBOX-") == Some(order.account())
                && observation.status.is_terminal()
                && observation.lots_executed > 0,
            "sandbox settlement requires a verified terminal execution",
        );
        match_sandbox_operation(account, order, observation, self)
    }
}

fn match_sandbox_operation(
    account: AccountId,
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    evidence: &SandboxSettlementEvidence,
) -> anyhow::Result<SandboxSettlement> {
    let terms = &evidence.terms;

    // Recheck the retained contract even on offline journal replay. The
    // operation and the accompanying reference can agree with each other
    // while identifying a different issue from the original submission.
    let at = order.prepared_at();
    anyhow::ensure!(
        order
            .family()
            .is_none_or(|family| family == evidence.family)
            && order.matches_contract(&evidence.position_uid, terms.money.price_increment)
            && order.terms_id() == terms.id
            && terms.instrument == order.instrument()
            && terms.money.lot_size == Decimal::from(order.native_units(1)?)
            && terms.available_at <= at
            && terms.effective_from <= at
            && terms.effective_to.is_none_or(|end| at < end),
        "sandbox settlement differs from submitted contract"
    );

    order.verify_derivative_execution(observation, &observation.stages)?;

    if let Some(id) = evidence.fee_debit.as_ref().and_then(|row| row.get("id")) {
        anyhow::ensure!(
            id.as_str().is_some_and(|id| !id.is_empty()
                && id.trim() == id
                && id != observation.venue_order_id),
            "invalid sandbox fee operation identity"
        );
    }

    if order.has_futures_tick() {
        anyhow::ensure!(
            evidence.family == InstrumentFamily::Future,
            "futures request family mismatch"
        );
        order.verify_futures_tick(terms)?;
    }
    let op: Operation = Operation::deserialize(&evidence.operation)?;
    let side = order.side();
    let units = order.native_units(observation.lots_executed)?;
    anyhow::ensure!(
        op.id == observation.venue_order_id
            && op.broker_account_id == order.account()
            && op.instrument_uid == order.uid()
            && op.position_uid == evidence.position_uid
            && op.state == "OPERATION_STATE_EXECUTED"
            && op.operation_type
                == match side {
                    OrderSide::Buy => "OPERATION_TYPE_BUY",
                    OrderSide::Sell => "OPERATION_TYPE_SELL",
                }
            && integer(&op.quantity_done)? == units
            && integer(&op.quantity)? == order.native_units(observation.lots_requested)?
            && op
                .quantity_rest
                .as_ref()
                .map(integer)
                .transpose()?
                .unwrap_or_default()
                == order.native_units(observation.lots_requested - observation.lots_executed)?,
        "sandbox execution operation scope or quantity mismatch",
    );
    let fee = observation
        .actual_commission
        .context("order commission missing")?;
    let reported_fee = op
        .commission
        .context("operation commission missing")?
        .exact()?;
    anyhow::ensure!(
        fee.currency == terms.money.currency
            && fee.amount_nanos >= 0
            && fee.currency == reported_fee.currency
            && fee.amount_nanos == -reported_fee.amount_nanos,
        "order commission disagrees with executed operation",
    );

    verify_fee_debit_scope(
        order,
        &op.id,
        &op.position_uid,
        fee,
        evidence.fee_debit.as_ref(),
    )?;

    let payment = op
        .payment
        .context("sandbox execution payment missing")?
        .exact()?;
    anyhow::ensure!(
        payment.currency == terms.money.currency,
        "sandbox payment currency mismatch"
    );
    let mut gross = 0_i128;
    let mut trades = op.trades_info.trades;
    trades.sort_unstable_by(|a, b| (a.date, &a.num).cmp(&(b.date, &b.num)));
    let mut seen = HashSet::new();
    let mut total = 0_i64;
    let mut verified_trades = Vec::with_capacity(trades.len());
    let lot = order.native_units(1)?;
    let mut weights = Vec::with_capacity(trades.len());
    let stages: HashMap<_, _> = observation
        .stages
        .iter()
        .map(|stage| (stage.trade_id.as_str(), stage))
        .collect();
    let mut matched = 0;

    for trade in &trades {
        let at = try_datetime_to_unix_nanos(trade.date)?;
        let size = integer(&trade.quantity)?;
        anyhow::ensure!(
            lot > 0
                && size > 0
                && size % lot == 0
                && seen.insert(&trade.num)
                && crate::orders::broker_timestamp_in_window(
                    at,
                    order.prepared_at(),
                    observation.observed_at
                ),
            "invalid sandbox trade identity, chronology or lot quantity"
        );
        let lots = size / lot;
        total = total
            .checked_add(size)
            .context("sandbox trade quantity overflow")?;
        let native_price = sandbox_trade_price(trade, evidence.family, terms)?;
        anyhow::ensure!(
            (evidence.family == InstrumentFamily::Future || native_price > Decimal::ZERO)
                && order.native_price().is_none_or(|limit| match side {
                    OrderSide::Buy => native_price <= limit,
                    OrderSide::Sell => native_price >= limit,
                }),
            "sandbox trade outside order limit"
        );
        let amount =
            terms
                .money
                .consideration(native_price, Decimal::from(size), QuantityUnit::Native)?;

        if evidence.family == InstrumentFamily::Bond {
            anyhow::ensure!(
                trade
                    .price
                    .exact()?
                    .amount_nanos
                    .checked_mul(i128::from(size))
                    == Some(amount.amount_nanos),
                "bond clean consideration disagrees with broker trade"
            );
        }
        gross = gross
            .checked_add(amount.amount_nanos)
            .context("sandbox consideration overflow")?;

        if let Some(stage) = stages.get(trade.num.as_str()) {
            anyhow::ensure!(
                stage.lots == lots
                    && stage.execution_at == at
                    && if evidence.family == InstrumentFamily::Future {
                        order.verify_futures_tick(terms)?;
                        order.native_stage_quote(stage.price)? == native_price
                    } else {
                        stage.price == trade.price.exact()?
                    },
                "order stage contradicts executed operation"
            );
            matched += 1;
        }
        weights.push((trade.num.as_str(), lots));
        verified_trades.push((
            TradeId::new_checked(&trade.num)?,
            quantity(order, lots)?,
            price(native_price, order.price_precision())?,
            at,
        ));
    }
    anyhow::ensure!(
        total == units && matched == stages.len(),
        "incomplete sandbox execution coverage"
    );
    // The operation has one debit. Allocate it exactly once using the same
    // deterministic largest-remainder policy as the spot reconciliation path.
    let fees = allocate_execution_commission(fee.amount_nanos, &weights)?;

    let mut fills = Vec::with_capacity(verified_trades.len());

    for ((trade_id, size, price, at), nanos) in verified_trades.into_iter().zip(fees) {
        fills.push(FillReport::new(
            account,
            order.instrument(),
            VenueOrderId::new_checked(&observation.venue_order_id)?,
            trade_id,
            side,
            size,
            price,
            Money::from_decimal_exact(Decimal::try_from_i128_with_scale(nanos, 9)?, fee.currency)?,
            LiquiditySide::NoLiquiditySide,
            Some(order.client_order_id()),
            None,
            at,
            observation.observed_at,
            None,
        ));
    }
    let accrued_interest = if evidence.family == InstrumentFamily::Bond {
        let accrued = op
            .accrued_int
            .context("bond has no reported accrued interest")?
            .exact()?;
        anyhow::ensure!(
            accrued.currency == payment.currency && accrued.amount_nanos >= 0,
            "invalid reported bond accrued interest"
        );
        gross = gross
            .checked_add(accrued.amount_nanos)
            .context("dirty bond total overflow")?;
        Some(accrued)
    } else {
        None
    };
    let expected = if side == OrderSide::Buy {
        gross.checked_neg().context("payment overflow")?
    } else {
        gross
    };
    anyhow::ensure!(
        payment.amount_nanos == expected,
        "sandbox payment disagrees with verified instrument terms"
    );

    Ok(SandboxSettlement {
        fills,
        reported_payment: payment,
        cash_principal: (evidence.family != InstrumentFamily::Future).then_some(payment),
        accrued_interest,
    })
}

/// Matched actual terminal cost authority; separate from the native report,
/// since an aggregate allocated fee is not an individually broker-reported fee.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AllocatedTradeCost {
    pub stage: BrokerFillStage,
    pub commission: ExactMoney,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchedCosts {
    pub operation_id: String,
    pub costs: Vec<AllocatedTradeCost>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) bond_cash: Option<BondTradeCash>,
}

impl MatchedCosts {
    pub(crate) fn verify_delivery_costs(&self, obs: &BrokerOrderObservation) -> anyhow::Result<()> {
        let fee = obs
            .actual_commission
            .context("missing delivery commission")?;
        anyhow::ensure!(
            self.operation_id == obs.venue_order_id
                && self.bond_cash.is_none()
                && fee.currency == Currency::RUB()
                && fee.amount_nanos >= 0,
            "delivery commission scope mismatch"
        );
        let weights: Vec<_> = self
            .costs
            .iter()
            .map(|cost| (cost.stage.trade_id.as_str(), cost.stage.lots))
            .collect();
        let expected = allocate_execution_commission(fee.amount_nanos, &weights)?;
        anyhow::ensure!(
            self.costs.iter().zip(expected).all(|(cost, nanos)| {
                cost.commission.currency == fee.currency && cost.commission.amount_nanos == nanos
            }),
            "delivery commission allocation differs from confirmed trades"
        );
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct BondTradeCash {
    pub clean_nanos: i128,
    pub accrued_nanos: i128,
}

impl BondTradeCash {
    pub(crate) fn dirty(self) -> anyhow::Result<i128> {
        anyhow::ensure!(
            self.clean_nanos > 0 && self.accrued_nanos >= 0,
            "invalid bond cash components"
        );
        self.clean_nanos
            .checked_add(self.accrued_nanos)
            .context("dirty bond cash overflow")
    }
}

fn allocate(total: i128, stages: &[BrokerFillStage]) -> anyhow::Result<Vec<i128>> {
    let weights: Vec<_> = stages
        .iter()
        .map(|stage| (stage.trade_id.as_str(), stage.lots))
        .collect();
    allocate_execution_commission(total, &weights)
}

pub(crate) fn allocate_execution_commission(
    total: i128,
    stages: &[(&str, i64)],
) -> anyhow::Result<Vec<i128>> {
    anyhow::ensure!(!stages.is_empty(), "no actual execution stages");
    let weight = stages.iter().try_fold(0_u128, |a, (_, units)| {
        a.checked_add(u128::try_from(*units)?)
            .context("execution weight overflow")
    })?;
    anyhow::ensure!(weight > 0, "zero allocation weight");
    let magnitude = total.unsigned_abs();
    let mut result = Vec::with_capacity(stages.len());
    let mut ranking = Vec::with_capacity(stages.len());
    let mut allocated = 0_u128;

    for (i, (_, units)) in stages.iter().enumerate() {
        let numerator = magnitude
            .checked_mul(u128::try_from(*units)?)
            .context("allocation overflow")?;
        let floor = numerator / weight;
        allocated = allocated
            .checked_add(floor)
            .context("allocation overflow")?;
        result.push(floor);
        ranking.push((i, numerator % weight));
    }
    ranking.sort_unstable_by(|(a, ar), (b, br)| {
        br.cmp(ar).then_with(|| stages[*a].0.cmp(stages[*b].0))
    });
    let residual = usize::try_from(
        magnitude
            .checked_sub(allocated)
            .context("allocation exceeds total")?,
    )?;
    anyhow::ensure!(residual <= ranking.len(), "invalid allocation remainder");
    for (i, _) in ranking.into_iter().take(residual) {
        result[i] += 1;
    }
    result
        .into_iter()
        .map(|n| {
            let n = i128::try_from(n)?;
            Ok(if total < 0 { -n } else { n })
        })
        .collect()
}

pub(crate) fn verify_fee_debit_scope(
    order: &PreparedOrder,
    operation_id: &str,
    position_uid: &str,
    fee: ExactMoney,
    debit: Option<&Value>,
) -> anyhow::Result<()> {
    if let Some(debit) = debit {
        anyhow::ensure!(
            debit.get("parentOperationId").and_then(Value::as_str) == Some(operation_id)
                && debit.get("brokerAccountId").and_then(Value::as_str) == Some(order.account())
                && debit
                    .get("instrumentUid")
                    .is_none_or(|uid| uid == order.uid())
                && debit
                    .get("positionUid")
                    .is_none_or(|uid| uid == "" || uid == position_uid)
                && debit.get("type").and_then(Value::as_str) == Some("OPERATION_TYPE_BROKER_FEE")
                && debit.get("state").and_then(Value::as_str) == Some("OPERATION_STATE_EXECUTED"),
            "broker fee debit scope mismatch",
        );
        verify_sandbox_fee_debit(debit, fee)?;
    } else {
        anyhow::ensure!(fee.amount_nanos == 0, "broker fee debit missing");
    }
    Ok(())
}

pub(crate) fn working_spot_stages(
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    verified: &VerifiedInstrument,
    operation: Value,
    debit: Option<&Value>,
) -> anyhow::Result<Vec<BrokerFillStage>> {
    observation.validate_retained(order)?;
    check_listing_and_debit(verified, &operation, debit)?;
    let op: Operation = serde_json::from_value(operation)?;
    anyhow::ensure!(
        observation.status == BrokerOrderStatus::Partial
            && order.instruction() != OrderInstruction::LimitFok
            && order.terms_id() == verified.terms_id
            && order.price_precision() == verified.manifest.mapping.price_precision
            && order.size_precision() == verified.manifest.mapping.size_precision
            && i64::from(verified.manifest.mapping.lot_size) == order.native_units(1)?
            && integer(&op.quantity)? == order.native_units(observation.lots_requested)?,
        "working spot order scope or quantity mismatch"
    );
    let stages = spot_operation_trades(order, observation, &op)?;
    let reported = op
        .commission
        .as_ref()
        .context("missing operation commission")?
        .exact()?;
    let (id, _, fee) =
        verify_spot_operation(order, observation, &stages, verified, op, false, false)?;
    anyhow::ensure!(
        fee.currency == Currency::RUB()
            && fee.amount_nanos >= 0
            && reported.amount_nanos == -fee.amount_nanos,
        "invalid working spot commission"
    );
    verify_fee_debit_scope(order, &id, &verified.manifest.position_uid, fee, debit)?;
    Ok(stages)
}

// A production operation can truncate execution times to milliseconds.
// Preserve an existing order stage verbatim. For a missing stage, require
// the private trade clock and corroborate every field against Operations.
pub(crate) fn production_spot_stages(
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    verified: &VerifiedInstrument,
    retained: &[BrokerFillStage],
    private: &[crate::private_stream::PrivateTrade],
    operation: &Value,
    dated: Option<&Value>,
) -> anyhow::Result<Vec<BrokerFillStage>> {
    observation.validate_retained(order)?;
    let placed_at = observation
        .order_date
        .context("missing production order date")?;
    let op = Operation::deserialize(operation)?;
    anyhow::ensure!(
        observation.lots_executed > 0
            && order.instruction() == OrderInstruction::LimitDay
            && order.terms_id() == verified.terms_id
            && order.matches_listing(verified)
            && order.native_units(order.lots())? == integer(&op.quantity)?
            && !private.is_empty()
            && match verified.manifest.family {
                InstrumentFamily::Bond =>
                    order.production_bond_nominal()
                        == Some(verified.production_bond_history_nominal()?),
                InstrumentFamily::Share | InstrumentFamily::Fund => true,
                _ => false,
            },
        "missing production spot order or trade authority"
    );
    let mut stages = spot_operation_trades(order, observation, &op)?;
    let clocks: HashMap<_, _> = private
        .iter()
        .map(|trade| (trade.trade_id.as_str(), trade.execution_at))
        .collect();
    let earlier: HashMap<_, _> = retained
        .iter()
        .map(|stage| (stage.trade_id.as_str(), stage.execution_at))
        .collect();

    for stage in &mut stages {
        let id = stage.trade_id.as_str();
        stage.execution_at = *earlier
            .get(id)
            .or_else(|| clocks.get(id))
            .context("missing production trade timestamp")?;
        anyhow::ensure!(
            stage.execution_at >= placed_at,
            "private trade precedes production order"
        );
    }
    stages
        .sort_unstable_by(|a, b| (a.execution_at, &a.trade_id).cmp(&(b.execution_at, &b.trade_id)));
    verify_execution_prefix_extension(retained, &stages)?;
    verify_private_spot(order, &stages, private, verified)?;

    if let Some(raw) = dated {
        let confirmed = confirmed_fund_stages(order, observation, verified, raw)?;
        verify_execution_prefix_extension(&stages, &confirmed)?;
    }
    verify_spot_operation(
        order,
        observation,
        &stages,
        verified,
        op,
        true,
        dated.is_some(),
    )?;
    Ok(stages)
}

pub(crate) fn sandbox_operation_stages(
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    verified: &VerifiedInstrument,
    operation: Value,
) -> anyhow::Result<Vec<BrokerFillStage>> {
    let operation_data = serde_json::from_value(operation.clone())?;
    let stages = spot_operation_trades(order, observation, &operation_data)?;
    match_terminal_costs(order, observation, &stages, verified, operation)?;
    Ok(stages)
}

fn spot_operation_trades(
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    operation_data: &Operation,
) -> anyhow::Result<Vec<BrokerFillStage>> {
    anyhow::ensure!(
        operation_data.id == observation.venue_order_id,
        "broker operation refers to another venue order"
    );
    let mut stages = Vec::new();
    let lot_size = order.native_units(1)?;

    for trade in &operation_data.trades_info.trades {
        let units = integer(&trade.quantity)?;
        let quote = trade.price.exact()?;
        anyhow::ensure!(
            units > 0
                && units % lot_size == 0
                && quote.currency.code.as_str() == "RUB"
                && quote.amount_nanos > 0,
            "invalid spot operation trade quantity, price or currency"
        );
        stages.push(BrokerFillStage {
            trade_id: trade.num.clone(),
            lots: units / lot_size,
            price: quote,
            execution_at: try_datetime_to_unix_nanos(trade.date)?,
        });
    }
    Ok(stages)
}

#[derive(Debug)]
pub(crate) struct FeeDebitMismatch;

impl Display for FeeDebitMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("sandbox fee debit disagrees with executed commission")
    }
}

impl std::error::Error for FeeDebitMismatch {}

fn verify_sandbox_fee_debit(row: &Value, expected: ExactMoney) -> anyhow::Result<()> {
    let debit: WireMoney = serde_json::from_value(
        row.get("payment")
            .context("sandbox fee debit payment missing")?
            .clone(),
    )?;
    let debit = debit.exact()?;
    anyhow::ensure!(
        expected.amount_nanos >= 0
            && debit.currency == expected.currency
            && debit.amount_nanos <= 0,
        "sandbox fee debit disagrees with executed commission"
    );
    anyhow::ensure!(
        debit.amount_nanos == -expected.amount_nanos,
        FeeDebitMismatch
    );
    Ok(())
}

/// Match one complete executed spot operation to retained broker stages. Quantity
/// in an operation is native units, while `OrderState` stages are documented lots.
/// Any sandbox dialect mismatch is refused, never guessed. Aggregate costs must
/// agree exactly with actual `executed_commission` from order state.
pub fn match_terminal_costs(
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
    verified: &VerifiedInstrument,
    operation: Value,
) -> anyhow::Result<MatchedCosts> {
    match_terminal_costs_at_precision(order, obs, stages, verified, operation, false, false)
}

pub(crate) fn confirmed_fund_stages(
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    verified: &VerifiedInstrument,
    raw: &Value,
) -> anyhow::Result<Vec<BrokerFillStage>> {
    anyhow::ensure!(
        verified.manifest.family == InstrumentFamily::Fund
            && order.matches_listing(verified)
            && observation.status.is_terminal()
            && observation.lots_executed > 0
            && observation.order_date.is_some()
            && raw.get("accountId").is_none_or(|id| id == order.account()),
        "invalid dated fund order scope"
    );
    crate::accounts::ListingEvidence::deserialize(raw)?.check(verified)?;
    verify_production_fund_commission_waiver(raw)?;

    if order.is_cash_immediate_limit() {
        order.verify_immediate_limit(raw, crate::tbank::Environment::Production)?;
    }
    let confirmed = BrokerOrderObservation::decode(
        order,
        raw.clone(),
        nautilus_core::time::get_atomic_clock_realtime().get_time_ns(),
    )?;
    confirmed.follows(observation)?;
    anyhow::ensure!(
        confirmed.order_date == observation.order_date
            && confirmed.actual_commission == observation.actual_commission,
        "fund execution changed during commission verification"
    );
    verify_execution_prefix(order, observation, &confirmed.stages)?;
    Ok(confirmed.stages)
}

pub(crate) fn verify_production_fund_commission_waiver(order_state: &Value) -> anyhow::Result<()> {
    for field in [
        "initialCommission",
        "executedCommission",
        "serviceCommission",
    ] {
        let money: WireMoney = serde_json::from_value(
            order_state
                .get(field)
                .with_context(|| format!("broker did not report {field}"))?
                .clone(),
        )?;
        let exact = money.exact()?;
        anyhow::ensure!(
            exact.currency == Currency::RUB() && exact.amount_nanos == 0,
            "broker did not confirm a zero fund commission"
        );
    }
    Ok(())
}

pub(crate) fn match_terminal_costs_at_precision(
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
    verified: &VerifiedInstrument,
    operation: Value,
    production: bool,
    waived_fund_commission: bool,
) -> anyhow::Result<MatchedCosts> {
    obs.validate_retained(order)?;
    anyhow::ensure!(
        obs.status.is_terminal() && obs.lots_executed > 0,
        "terminal filled prefix required"
    );
    crate::accounts::ListingEvidence::deserialize(&operation)?.check(verified)?;
    let (operation_id, bond_cash, actual) = verify_spot_operation(
        order,
        obs,
        stages,
        verified,
        serde_json::from_value(operation)?,
        production,
        waived_fund_commission,
    )?;
    let allocations = allocate(actual.amount_nanos, stages)?;
    Ok(MatchedCosts {
        operation_id,
        bond_cash,
        costs: stages
            .iter()
            .cloned()
            .zip(allocations)
            .map(|(stage, amount_nanos)| AllocatedTradeCost {
                stage,
                commission: ExactMoney {
                    currency: actual.currency,
                    amount_nanos,
                },
            })
            .collect(),
    })
}

fn verify_spot_operation(
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
    verified: &VerifiedInstrument,
    op: Operation,
    production: bool,
    waived_fund_commission: bool,
) -> anyhow::Result<(String, Option<BondTradeCash>, ExactMoney)> {
    let (id, bond_cash, actual, reported) = spot_operation_evidence(
        order,
        obs,
        stages,
        verified,
        op,
        production,
        waived_fund_commission,
    )?;
    anyhow::ensure!(
        reported.currency == actual.currency
            && (reported.amount_nanos == actual.amount_nanos
                || (actual.amount_nanos >= 0 && reported.amount_nanos == -actual.amount_nanos)),
        "actual aggregate commission mismatch"
    );
    Ok((id, bond_cash, actual))
}

/// Read-only comparison of a sandbox order with its independently posted fee.
/// A matching amount does not clear a journal conflict or authorize settlement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxCommissionAudit {
    pub client_order_id: ClientOrderId,
    pub venue_order_id: VenueOrderId,
    pub instrument_id: InstrumentId,
    pub order_fee_rub_nanos: i128,
    pub posted_fee_rub_nanos: i128,
    pub journal_has_conflict: bool,
    /// Trades from the executed operation. Only retained and independently
    /// confirmed allocations carry a final fee.
    pub execution_facts: Vec<ExecutionFillFact>,
}

pub(crate) fn audit_sandbox_commission(
    order: &PreparedOrder,
    observation: &BrokerOrderObservation,
    verified: &VerifiedInstrument,
    operation: Value,
    debit: Option<&Value>,
    journal_has_conflict: bool,
    matched: Option<&MatchedCosts>,
) -> anyhow::Result<(SandboxCommissionAudit, Vec<BrokerFillStage>)> {
    observation.validate_retained(order)?;
    anyhow::ensure!(
        observation.status.is_terminal()
            && observation.lots_executed > 0
            && matches!(
                verified.manifest.family,
                InstrumentFamily::Share | InstrumentFamily::Fund
            ),
        "commission audit requires a terminal sandbox share or fund execution"
    );
    check_listing_and_debit(verified, &operation, debit)?;
    let op = serde_json::from_value(operation)?;
    let mut stages = spot_operation_trades(order, observation, &op)?;
    stages
        .sort_unstable_by(|a, b| (a.execution_at, &a.trade_id).cmp(&(b.execution_at, &b.trade_id)));
    let (id, _, actual, reported) =
        spot_operation_evidence(order, observation, &stages, verified, op, false, false)?;
    anyhow::ensure!(
        reported.currency == Currency::RUB() && reported.amount_nanos <= 0,
        "sandbox operation must report a RUB debit"
    );
    let posted = ExactMoney {
        currency: reported.currency,
        amount_nanos: reported
            .amount_nanos
            .checked_neg()
            .context("fee overflow")?,
    };
    verify_fee_debit_scope(order, &id, &verified.manifest.position_uid, posted, debit)?;
    anyhow::ensure!(
        matched.is_none_or(|costs| costs.operation_id == id),
        "retained sandbox costs refer to a different operation"
    );
    Ok((
        SandboxCommissionAudit {
            client_order_id: order.client_order_id(),
            venue_order_id: VenueOrderId::new_checked(&observation.venue_order_id)?,
            instrument_id: order.instrument(),
            order_fee_rub_nanos: actual.amount_nanos,
            posted_fee_rub_nanos: posted.amount_nanos,
            journal_has_conflict,
            execution_facts: execution_fill_facts(
                crate::tbank::Environment::Sandbox.account_id(order.account())?,
                order,
                observation,
                &stages,
                verified,
                matched.filter(|_| actual == posted),
            )?,
        },
        stages,
    ))
}

// Both paths verify the full trade economics. Only the diagnostic path
// may return two different amounts, without constructing matched costs.
fn spot_operation_evidence(
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
    verified: &VerifiedInstrument,
    op: Operation,
    production: bool,
    waived_fund_commission: bool,
) -> anyhow::Result<(String, Option<BondTradeCash>, ExactMoney, ExactMoney)> {
    let bond = production
        && order.production_bond_nominal().is_some()
        && verified.manifest.family == InstrumentFamily::Bond;
    let delivery = order.is_production_delivery();
    if delivery {
        order.verify_production_delivery(verified)?;
        anyhow::ensure!(
            production
                && order.direct_submission().is_some()
                && (obs.lots_executed == order.lots()
                    || order.instruction() == OrderInstruction::LimitIoc
                        && obs.status == BrokerOrderStatus::Cancelled)
                && op.id == obs.venue_order_id,
            "unverified production delivery execution"
        );
    }
    anyhow::ensure!(
        (matches!(
            verified.manifest.family,
            InstrumentFamily::Share | InstrumentFamily::Fund
        ) || bond
            || delivery)
            && order.matches_listing(verified),
        "spot instrument authority required"
    );
    anyhow::ensure!(
        !op.id.is_empty()
            && (!bond || op.id == obs.venue_order_id)
            && op.broker_account_id == order.account()
            && op.instrument_uid == order.uid()
            && op.position_uid == verified.manifest.position_uid
            && op.state == "OPERATION_STATE_EXECUTED"
            && op.operation_type
                == match order.side() {
                    OrderSide::Buy => "OPERATION_TYPE_BUY",
                    OrderSide::Sell => "OPERATION_TYPE_SELL",
                },
        "operation identity or state mismatch"
    );
    let done = integer(&op.quantity_done)?;
    let rest = op
        .quantity_rest
        .as_ref()
        .map(integer)
        .transpose()?
        .unwrap_or(0);
    anyhow::ensure!(
        rest >= 0
            && (!delivery
                || rest == 0
                || done.checked_add(rest) == Some(order.native_units(order.lots())?))
            && done == order.native_units(obs.lots_executed)?
            && done.checked_add(rest) == Some(integer(&op.quantity)?),
        "operation cumulative quantity mismatch"
    );
    verify_execution_prefix(order, obs, stages)?;
    let mut indexed = HashMap::new();
    let mut gross = 0_i128;

    for stage in stages {
        let price = order.native_stage_quote(stage.price)?;
        anyhow::ensure!(
            stage.price.currency == Currency::RUB()
                && verified.min_price_increment > Decimal::ZERO
                && price.checked_rem(verified.min_price_increment) == Some(Decimal::ZERO)
                && order.native_price().is_none_or(|limit| match order.side() {
                    OrderSide::Buy => price <= limit,
                    OrderSide::Sell => price >= limit,
                }),
            "spot trade violates currency, price grid or limit"
        );
        let amount = stage
            .price
            .amount_nanos
            .checked_mul(i128::from(order.native_units(stage.lots)?))
            .context("spot trade consideration overflow")?;
        gross = gross
            .checked_add(amount)
            .context("spot consideration overflow")?;
        indexed.insert(stage.trade_id.as_str(), stage);
    }
    let mut matched = HashSet::new();

    for row in op.trades_info.trades {
        let stage = indexed
            .get(row.num.as_str())
            .context("operation trade not retained")?;
        anyhow::ensure!(
            matched.insert(row.num.clone())
                && integer(&row.quantity)? == order.native_units(stage.lots)?
                && row.price.exact()? == stage.price
                && crate::orders::operation_trade_time_matches(
                    try_datetime_to_unix_nanos(row.date)?,
                    stage.execution_at,
                    production
                ),
            "operation trade identity, quantity, price or timestamp mismatch"
        );
    }
    anyhow::ensure!(
        matched.len() == indexed.len(),
        "operation trades incomplete"
    );
    let bond_cash = if bond {
        let accrued = op
            .accrued_int
            .context("bond operation omitted accrued interest")?
            .exact()?;
        anyhow::ensure!(
            accrued.currency == Currency::RUB(),
            "non-RUB bond accrued interest"
        );
        Some(BondTradeCash {
            clean_nanos: gross,
            accrued_nanos: accrued.amount_nanos,
        })
    } else {
        None
    };
    let consideration = match bond_cash {
        Some(cash) => cash.dirty()?,
        None => gross,
    };
    let payment = op
        .payment
        .context("spot operation omitted payment")?
        .exact()?;
    anyhow::ensure!(
        payment.currency == Currency::RUB()
            && payment.amount_nanos
                == if order.side() == OrderSide::Buy {
                    -consideration
                } else {
                    consideration
                },
        "spot payment disagrees with executed trades and accrued interest"
    );
    let actual = obs
        .actual_commission
        .context("actual aggregate commission unavailable")?;
    anyhow::ensure!(
        actual.currency == Currency::RUB() && actual.amount_nanos >= 0,
        "invalid spot commission"
    );
    let reported = match op.commission {
        Some(commission) => commission.exact()?,
        None if production
            && waived_fund_commission
            && verified.manifest.family == InstrumentFamily::Fund
            && actual.currency == Currency::RUB()
            && actual.amount_nanos == 0 =>
        {
            actual
        }
        None => anyhow::bail!("operation commission missing"),
    };
    Ok((op.id, bond_cash, actual, reported))
}

/// Verify a cumulative execution prefix independently of fee finality.
/// Partial orders can expose genuine trade facts before their aggregate
/// commission becomes final. This does not authorize a native `FillReport`.
///
/// # Errors
/// Returns an error if it encounters invalid identity, duplicate trades, future stages and
/// incomplete cumulative quantities.
pub fn verify_execution_prefix(
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
) -> anyhow::Result<()> {
    obs.validate_retained(order)?;
    // A sparse response can omit retained trades, but every reported stage
    // must match an execution in the complete cumulative prefix.
    verify_execution_prefix_extension(&obs.stages, stages)?;
    order.verify_derivative_execution(obs, stages)?;
    let mut lots = 0_i64;

    for stage in stages {
        anyhow::ensure!(
            !stage.trade_id.is_empty()
                && crate::orders::broker_timestamp_in_window(
                    stage.execution_at,
                    order.prepared_at(),
                    obs.observed_at
                )
                && if order.has_futures_tick() {
                    order.native_stage_quote(stage.price).is_ok()
                } else {
                    stage.price.amount_nanos > 0
                },
            "invalid cumulative execution stage"
        );
        lots = lots
            .checked_add(stage.lots)
            .context("execution prefix quantity overflow")?;
    }
    anyhow::ensure!(
        lots == obs.lots_executed,
        "cumulative execution prefix incomplete"
    );
    Ok(())
}

/// Compare successive cumulative execution prefixes without assuming that
/// provider stage ordering is stable. Previously observed trade facts must
/// never disappear or change. Aggregate fee changes are deliberately not
/// interpreted as per-trade commission corrections.
///
/// # Errors
/// Returns an error if it encounters duplicate IDs, regressing quantities and altered execution
/// facts.
pub fn verify_execution_prefix_extension(
    previous: &[BrokerFillStage],
    current: &[BrokerFillStage],
) -> anyhow::Result<()> {
    let mut indexed = HashMap::new();

    for stage in current {
        anyhow::ensure!(
            stage.lots > 0 && indexed.insert(stage.trade_id.as_str(), stage).is_none(),
            "invalid or duplicate current trade"
        );
    }
    let mut seen = HashSet::new();

    for stage in previous {
        anyhow::ensure!(
            seen.insert(stage.trade_id.as_str())
                && indexed
                    .get(stage.trade_id.as_str())
                    .is_some_and(|actual| *actual == stage),
            "previously retained trade disappeared or changed"
        );
    }
    Ok(())
}

/// Cross-check retained private facts against actual unary stages for spot
/// orders. Private quantities are security units, not lots. This never
/// interprets a bond percentage or a derivative point quotation as money.
///
/// # Errors
/// Returns an error if it encounters missing or extra trades, inconsistent quantity, quote or
/// timestamp.
pub fn verify_private_spot(
    order: &PreparedOrder,
    stages: &[BrokerFillStage],
    private: &[crate::private_stream::PrivateTrade],
    verified: &VerifiedInstrument,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        (matches!(
            verified.manifest.family,
            InstrumentFamily::Share | InstrumentFamily::Fund
        ) || verified.manifest.family == InstrumentFamily::Bond
            && order.production_bond_nominal().is_some())
            && order.matches_listing(verified),
        "private spot comparison requires verified spot identity"
    );
    verify_private_stage_coverage(order, stages, private)
}

pub(crate) fn verify_private_stage_coverage(
    order: &PreparedOrder,
    stages: &[BrokerFillStage],
    private: &[crate::private_stream::PrivateTrade],
) -> anyhow::Result<()> {
    anyhow::ensure!(
        private.len() == stages.len() && !private.is_empty(),
        "private execution coverage incomplete"
    );
    let mut by_id = HashMap::new();

    for stage in stages {
        anyhow::ensure!(
            by_id.insert(stage.trade_id.as_str(), stage).is_none(),
            "duplicate unary trade"
        );
    }

    for trade in private {
        let stage = by_id
            .remove(trade.trade_id.as_str())
            .context("private trade missing from unary stages")?;
        anyhow::ensure!(
            trade.matches_stage(order, stage)?,
            "private and unary execution facts disagree"
        );
    }
    anyhow::ensure!(
        by_id.is_empty(),
        "unary execution missing from private facts"
    );
    Ok(())
}

/// Construct commission-aware native facts from a complete retained spot prefix.
/// Unmatched aggregate fees are not per-trade authority. Until terminal costs
/// are matched, each individual commission is explicitly Unknown.
///
/// # Errors
/// Returns an error if it encounters unverified instrument identity, incomplete stages or fee
/// conflicts.
pub fn execution_fill_facts(
    account: AccountId,
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
    verified: &VerifiedInstrument,
    matched: Option<&MatchedCosts>,
) -> anyhow::Result<Vec<ExecutionFillFact>> {
    verify_execution_prefix(order, obs, stages)?;
    let delivery = order.is_production_delivery();
    if delivery {
        order.verify_production_delivery(verified)?;
        anyhow::ensure!(
            matched.is_some()
                && order
                    .direct_submission()
                    .is_some_and(|event| event.account_id == account),
            "missing production delivery execution evidence"
        );
    }
    anyhow::ensure!(
        (matches!(
            verified.manifest.family,
            InstrumentFamily::Share | InstrumentFamily::Fund
        ) || delivery
            || verified.manifest.family == InstrumentFamily::Bond
                && order.production_bond_nominal().is_some())
            && order.matches_listing(verified),
        "spot execution identity mismatch"
    );
    let mut final_fees = HashMap::new();
    if let Some(costs) = matched {
        let indexed: HashMap<_, _> = stages
            .iter()
            .map(|stage| (stage.trade_id.as_str(), stage))
            .collect();
        anyhow::ensure!(
            costs.costs.len() == indexed.len()
                && costs.costs.iter().all(|cost| indexed
                    .get(cost.stage.trade_id.as_str())
                    .is_some_and(|stage| *stage == &cost.stage)),
            "matched costs do not cover retained execution facts"
        );

        for report in fill_reports(account, order, obs, costs)? {
            anyhow::ensure!(
                final_fees
                    .insert(report.trade_id, report.commission)
                    .is_none(),
                "duplicate final commission"
            );
        }
    }
    stage_facts(account, order, obs, stages, &final_fees, |stage| {
        order.native_stage_quote(stage.price)
    })
}

/// Confirmed class trades can precede both the terminal operation and its fee debit.
/// Futures stages retain exact point economics and never imply a cash transfer.
pub(crate) fn sandbox_class_facts(
    account: AccountId,
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
    verified: &VerifiedInstrument,
    terms: &DatedTerms,
) -> anyhow::Result<Vec<ExecutionFillFact>> {
    let mapping = &verified.manifest.mapping;
    let family = verified.manifest.family;
    verify_execution_prefix(order, obs, stages)?;
    terms.money.validate()?;
    anyhow::ensure!(
        account.as_str().strip_prefix("TBANK_SANDBOX-") == Some(order.account())
            && matches!(
                family,
                InstrumentFamily::Currency
                    | InstrumentFamily::Bond
                    | InstrumentFamily::Option
                    | InstrumentFamily::Future
            )
            && order.matches_listing(verified)
            && i64::from(mapping.lot_size) == order.native_units(1)?
            && terms.instrument == mapping.instrument
            && terms.id == order.terms_id()
            && terms.id == verified.terms_id
            && terms.money.price_increment == verified.min_price_increment
            && terms.money.lot_size == Decimal::from(mapping.lot_size)
            && (order.instruction() != OrderInstruction::LimitFok
                || obs.lots_executed == order.lots()),
        "invalid sandbox class execution scope"
    );

    pending_stage_facts(account, order, obs, stages, family, terms)
}

pub(crate) fn partial_contract_facts(
    account: AccountId,
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
) -> anyhow::Result<Vec<ExecutionFillFact>> {
    anyhow::ensure!(
        obs.status == BrokerOrderStatus::Partial
            && order.instruction() == OrderInstruction::LimitDay
            && order
                .contract_submission()
                .is_some_and(|event| event.account_id == account)
            && matches!(
                order.family(),
                Some(InstrumentFamily::Future | InstrumentFamily::Option)
            ),
        "unexpected partial contract source"
    );
    verify_execution_prefix(order, obs, &obs.stages)?;
    stage_facts(account, order, obs, &obs.stages, &HashMap::new(), |stage| {
        order.native_stage_quote(stage.price)
    })
}

pub(crate) fn pending_stage_facts(
    account: AccountId,
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
    family: InstrumentFamily,
    terms: &DatedTerms,
) -> anyhow::Result<Vec<ExecutionFillFact>> {
    if family == InstrumentFamily::Future {
        order.verify_futures_tick(terms)?;
    } else {
        anyhow::ensure!(!order.has_futures_tick(), "unexpected futures tick");
    }
    stage_facts(account, order, obs, stages, &HashMap::new(), |stage| {
        let native = if family == InstrumentFamily::Future {
            order.native_stage_quote(stage.price)?
        } else {
            let wire = Decimal::try_from_i128_with_scale(stage.price.amount_nanos, 9)?;
            sandbox_native_price(wire, stage.price.currency.code.as_str(), family, terms)?
        };
        let within_limit = match order.native_price() {
            Some(limit) => match order.side() {
                OrderSide::Buy => native <= limit,
                OrderSide::Sell => native >= limit,
            },
            None => {
                order.instruction() == OrderInstruction::Market
                    && matches!(family, InstrumentFamily::Share | InstrumentFamily::Fund)
            }
        };
        anyhow::ensure!(
            native.checked_rem(terms.money.price_increment) == Some(Decimal::ZERO) && within_limit,
            "class trade outside price grid or order limit"
        );

        if family == InstrumentFamily::Bond {
            let clean = terms
                .money
                .consideration(native, Decimal::ONE, QuantityUnit::Native)?;
            anyhow::ensure!(clean == stage.price, "inexact bond stage quotation");
        }
        Ok(native)
    })
}

fn stage_facts(
    account: AccountId,
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
    stages: &[BrokerFillStage],
    final_fees: &HashMap<TradeId, Money>,
    quote: impl Fn(&BrokerFillStage) -> anyhow::Result<Decimal>,
) -> anyhow::Result<Vec<ExecutionFillFact>> {
    use nautilus_model::reports::FillCommission;

    let mut facts = Vec::with_capacity(stages.len());
    for stage in stages {
        let trade_id = TradeId::new_checked(&stage.trade_id)?;
        let px = quote(stage)?;
        let commission = final_fees
            .get(&trade_id)
            .copied()
            .map_or(FillCommission::Unknown, FillCommission::Final);
        let fact = ExecutionFillFact {
            account_id: account,
            instrument_id: order.instrument(),
            venue_order_id: VenueOrderId::new_checked(&obs.venue_order_id)?,
            trade_id,
            order_side: order.side(),
            last_qty: quantity(order, stage.lots)?,
            last_px: price(px, order.price_precision())?,
            commission,
            liquidity_side: LiquiditySide::NoLiquiditySide,
            client_order_id: Some(order.client_order_id()),
            venue_position_id: None,
            ts_event: stage.execution_at,
            ts_init: obs.observed_at,
        };
        fact.validate()?;
        facts.push(fact);
    }
    facts.sort_unstable_by(|a, b| {
        (a.ts_event, a.trade_id.as_str()).cmp(&(b.ts_event, b.trade_id.as_str()))
    });
    Ok(facts)
}

/// Convert matched spot trade facts into native `FillReports` without silently
/// rounding the allocated fees or assigning a guessed maker/taker side.
pub fn fill_reports(
    account: AccountId,
    order: &PreparedOrder,
    obs: &BrokerOrderObservation,
    matched: &MatchedCosts,
) -> anyhow::Result<Vec<FillReport>> {
    obs.validate_retained(order)?;
    anyhow::ensure!(
        obs.status.is_terminal() && !matched.operation_id.is_empty(),
        "terminal cost proof required"
    );

    if order.is_production_delivery() {
        matched.verify_delivery_costs(obs)?;
    }
    let actual = obs.actual_commission.context("actual fee unavailable")?;
    let mut seen = HashSet::new();
    let mut lots = 0_i64;
    let mut fee = 0_i128;
    let mut reports = Vec::new();

    for cost in &matched.costs {
        let stage = &cost.stage;
        anyhow::ensure!(
            stage.lots > 0
                && seen.insert(stage.trade_id.as_str())
                && crate::orders::broker_timestamp_in_window(
                    stage.execution_at,
                    order.prepared_at(),
                    obs.observed_at
                )
                && cost.commission.currency == actual.currency,
            "invalid matched cost"
        );
        lots = lots.checked_add(stage.lots).context("lot overflow")?;
        fee = fee
            .checked_add(cost.commission.amount_nanos)
            .context("fee overflow")?;
        let px = order.native_stage_quote(stage.price)?;
        let fee_decimal = Decimal::try_from_i128_with_scale(cost.commission.amount_nanos, 9)?;
        reports.push(FillReport::new(
            account,
            order.instrument(),
            VenueOrderId::new_checked(&obs.venue_order_id)?,
            TradeId::new_checked(&stage.trade_id)?,
            order.side(),
            quantity(order, stage.lots)?,
            price(px, order.price_precision())?,
            Money::from_decimal_exact(fee_decimal, actual.currency)?,
            LiquiditySide::NoLiquiditySide,
            Some(order.client_order_id()),
            None,
            stage.execution_at,
            obs.observed_at,
            None,
        ));
    }
    anyhow::ensure!(
        lots == obs.lots_executed && fee == actual.amount_nanos,
        "matched totals disagree"
    );
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[rstest::rstest]
    fn live_open_order_lookback_requires_an_interval_including_now() {
        let now = UnixNanos::from(20_u64);
        let mut cmd = GenerateOrderStatusReports::new(
            nautilus_core::UUID4::new(),
            now,
            true,
            None,
            Some(15_u64.into()),
            None,
            None,
            None,
            None,
        );
        validate_open_order_query(&cmd).unwrap();
        cmd.end = Some(19_u64.into());
        assert!(validate_open_order_query(&cmd).is_err());
        cmd.end = None;
        cmd.start = Some(21_u64.into());
        assert!(validate_open_order_query(&cmd).is_err());
        cmd.start = None;
        cmd.open_only = false;
        assert!(validate_open_order_query(&cmd).is_err());
    }

    #[rstest::rstest]
    fn short_position_preserves_signed_units_and_rejects_rounding() {
        let account = AccountId::from("TBANK_SANDBOX-a");
        let id = InstrumentId::from("SBER.MOEX");
        let at = UnixNanos::from(10_u64);
        let report = position_report(account, id, 0, Decimal::from(-30), at).unwrap();
        assert_eq!(report.position_side, PositionSide::Short);
        assert_eq!(report.signed_decimal_qty, Decimal::from(-30));
        assert_eq!(report.quantity.as_decimal(), Decimal::from(30));
        assert!(position_report(account, id, 0, Decimal::new(1, 1), at).is_err());
    }

    #[rstest::rstest]
    fn class_fill_identity_precedes_time_and_opening_filters() {
        use nautilus_core::UUID4;
        use nautilus_model::enums::{OrderType, TimeInForce};

        let account = AccountId::from("TBANK_SANDBOX-a");
        let instrument = InstrumentId::from("SRH7-SPBFUT.MOEX");
        let other = InstrumentId::from("SRM7-SPBFUT.MOEX");
        let venue = VenueOrderId::from("working");
        let at = UnixNanos::from(20_u64);
        let mut cmd = GenerateFillReports::new(
            UUID4::new(),
            at,
            Some(instrument),
            Some(venue),
            None,
            Some(1.into()),
            None,
            None,
            None,
        );
        let orders = [OrderStatusReport::new(
            account,
            instrument,
            None,
            venue,
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Day,
            OrderStatus::Accepted,
            Quantity::from(2),
            Quantity::from(0),
            at,
            at,
            at,
            None,
        )];
        let execution = |id, trade: &str| {
            crate::class_recovery::fact(&FillReport::new(
                account,
                id,
                venue,
                TradeId::from(trade),
                OrderSide::Buy,
                Quantity::from(1),
                Price::from("100"),
                Money::from("1 RUB"),
                LiquiditySide::NoLiquiditySide,
                None,
                None,
                at,
                at,
                None,
            ))
        };
        let opening = [execution(instrument, "one"), execution(instrument, "two")];
        let foreign = [execution(other, "three")];
        assert!(validate_class_fill_identity(&cmd, &[], &[], &[]).is_err());
        validate_class_fill_identity(&cmd, &orders, &[], &[]).unwrap();
        validate_class_fill_identity(&cmd, &[], &opening, &[]).unwrap();
        cmd.instrument_id = Some(other);
        assert!(validate_class_fill_identity(&cmd, &orders, &[], &[]).is_err());
        assert!(validate_class_fill_identity(&cmd, &[], &opening, &[]).is_err());
        cmd.instrument_id = None;
        assert!(validate_class_fill_identity(&cmd, &orders, &foreign, &[]).is_err());
        assert!(validate_class_fill_identity(&cmd, &orders, &[], &foreign).is_err());
        cmd.venue_order_id = None;
        validate_class_fill_identity(&cmd, &[], &[], &[]).unwrap();
    }

    #[rstest::rstest]
    fn fill_query_requires_final_fees_for_selected_executions_only() {
        use nautilus_core::UUID4;
        use nautilus_model::reports::FillCommission;

        let account = AccountId::from("TBANK_SANDBOX-a");
        let id = InstrumentId::from("SBER.MOEX");
        let at = UnixNanos::from(10_u64);
        let venue = VenueOrderId::from("broker-order");
        let mut cmd = GenerateFillReports::new(
            UUID4::new(),
            at,
            Some(id),
            Some(venue),
            Some(at),
            Some(at),
            None,
            None,
            None,
        );
        let fact = ExecutionFillFact {
            account_id: account,
            instrument_id: id,
            venue_order_id: venue,
            trade_id: TradeId::from("b"),
            order_side: OrderSide::Buy,
            last_qty: Quantity::from(20),
            last_px: Price::from("100.01"),
            commission: FillCommission::Final(
                Money::from_decimal_exact(Decimal::new(25, 2), Currency::RUB()).unwrap(),
            ),
            liquidity_side: LiquiditySide::NoLiquiditySide,
            client_order_id: None,
            venue_position_id: None,
            ts_event: at,
            ts_init: at,
        };
        let mut pending = fact.clone();
        pending.trade_id = TradeId::from("a");
        pending.ts_event = 9_u64.into();
        pending.commission = FillCommission::Unknown;
        let rows = selected_fills(&cmd, account, vec![fact.clone(), pending.clone()]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].commission.as_decimal(), Decimal::new(25, 2));
        assert!(selected_fills(&cmd, account, vec![fact.clone(), fact.clone()]).is_err());
        cmd.start = None;
        assert!(selected_fills(&cmd, account, vec![fact.clone(), pending.clone()]).is_err());
        pending.venue_order_id = VenueOrderId::from("other");
        assert_eq!(
            selected_fills(&cmd, account, vec![fact.clone(), pending.clone()])
                .unwrap()
                .len(),
            1
        );
        pending.account_id = AccountId::from("TBANK_SANDBOX-b");
        assert!(selected_fills(&cmd, account, vec![fact, pending]).is_err());
    }

    #[rstest::rstest]
    fn cumulative_partial_prefix_is_monotonic_and_order_independent() {
        let money = ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos: 100_000_000_000,
        };
        let a = BrokerFillStage {
            trade_id: "a".into(),
            lots: 1,
            price: money,
            execution_at: 11_u64.into(),
        };
        let b = BrokerFillStage {
            trade_id: "b".into(),
            lots: 2,
            price: money,
            execution_at: 12_u64.into(),
        };
        assert!(
            verify_execution_prefix_extension(std::slice::from_ref(&a), &[b.clone(), a.clone()])
                .is_ok()
        );
        assert!(
            verify_execution_prefix_extension(std::slice::from_ref(&a), std::slice::from_ref(&b))
                .is_err()
        );
        let mut changed = a.clone();
        changed.lots = 2;
        assert!(
            verify_execution_prefix_extension(std::slice::from_ref(&a), &[changed, b]).is_err()
        );
        assert!(verify_execution_prefix_extension(&[], &[a.clone(), a]).is_err());
    }

    #[rstest::rstest]
    fn sparse_working_spot_operation_survives_restart_without_finalizing_fees() {
        use nautilus_model::reports::FillCommission;
        use serde_json::json;

        use crate::order_journal::OrderJournal;

        let order = crate::orders::tests::prepared();
        let id = order.request_id();
        let (verified, _) = crate::orders::tests::fixture();
        let obs = BrokerOrderObservation::decode(
            &order,
            json!({
                "orderId":"venue", "orderRequestId":id.to_string(), "instrumentUid":"uid",
                "executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
                "lotsRequested":"2","lotsExecuted":"1","direction":"ORDER_DIRECTION_BUY",
                "orderType":"ORDER_TYPE_LIMIT","stages":[],
                "executedCommission":{"currency":"rub","units":"1"}
            }),
            20_u64.into(),
        )
        .unwrap();
        let op = json!({
            "id":"venue","brokerAccountId":"account","instrumentUid":"uid","positionUid":"pos",
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BUY",
            "quantity":"20","quantityDone":"10","quantityRest":"10",
            "commission":{"currency":"rub","units":"-1"},
            "payment":{"currency":"rub","units":"-1000"},
            "tradesInfo":{"trades":[{
                "num":"trade","date":"1970-01-01T00:00:00.000000012Z",
                "quantity":"10","price":{"currency":"rub","units":"100"}
            }]}
        });
        let debit = json!({
            "parentOperationId":"venue","brokerAccountId":"account",
            "type":"OPERATION_TYPE_BROKER_FEE","state":"OPERATION_STATE_EXECUTED",
            "payment":{"currency":"rub","units":"-1"}
        });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order.clone()).unwrap();
        journal.observe(obs.clone()).unwrap();
        let before = std::fs::read(&path).unwrap();
        let mut foreign = debit.clone();
        foreign["parentOperationId"] = json!("other");
        assert!(
            journal
                .retain_working_spot_operation(id, &verified, op.clone(), None)
                .is_err()
        );
        assert!(
            journal
                .retain_working_spot_operation(id, &verified, op.clone(), Some(&foreign))
                .is_err()
        );

        for field in ["ticker", "classCode", "figi", "instrumentType"] {
            let mut other = debit.clone();
            other[field] = json!("foreign");
            assert!(
                journal
                    .retain_working_spot_operation(id, &verified, op.clone(), Some(&other))
                    .is_err()
            );
            let mut other = op.clone();
            other[field] = json!("foreign");
            assert!(
                journal
                    .retain_working_spot_operation(id, &verified, other, Some(&debit))
                    .is_err()
            );
        }
        let mut wrong_position = debit.clone();
        wrong_position["positionUid"] = json!("foreign");
        assert!(
            journal
                .retain_working_spot_operation(id, &verified, op.clone(), Some(&wrong_position))
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);

        let mut pending = debit.clone();
        pending["state"] = json!("OPERATION_STATE_PROGRESS");
        assert!(
            journal
                .retain_working_spot_operation(id, &verified, op.clone(), Some(&pending))
                .is_err()
        );

        for (price, payment, rest, total) in [
            (101, -1010, 10, 20),
            (100, -1000, 20, 30),
            (100, -999, 10, 20),
        ] {
            let mut invalid = op.clone();
            invalid["tradesInfo"]["trades"][0]["price"]["units"] = json!(price.to_string());
            invalid["payment"]["units"] = json!(payment.to_string());
            invalid["quantityRest"] = json!(rest.to_string());
            invalid["quantity"] = json!(total.to_string());
            assert!(
                journal
                    .retain_working_spot_operation(id, &verified, invalid, Some(&debit))
                    .is_err()
            );
        }
        let mut wrong_grid = verified.clone();
        wrong_grid.min_price_increment = Decimal::new(3, 2);
        assert!(
            journal
                .retain_working_spot_operation(id, &wrong_grid, op.clone(), Some(&debit))
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);

        journal
            .observe_private(crate::private_stream::PrivateTradeBatch {
                session: nautilus_core::UUID4::new(),
                ordinal: 2,
                stream_id: "stream".into(),
                account: order.account().into(),
                venue_order_id: "venue".into(),
                instrument_uid: order.uid().into(),
                side: OrderSide::Buy,
                created_at: 13_u64.into(),
                received_at: 14_u64.into(),
                trades: vec![crate::private_stream::PrivateTrade {
                    trade_id: "trade".into(),
                    quantity: 10,
                    quote_nanos: 100_000_000_000,
                    execution_at: 12_u64.into(),
                }],
            })
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        let mut conflict = op.clone();
        conflict["tradesInfo"]["trades"][0]["num"] = json!("foreign");
        assert!(
            journal
                .retain_working_spot_operation(id, &verified, conflict, Some(&debit))
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        journal
            .retain_working_spot_operation(id, &verified, op.clone(), Some(&debit))
            .unwrap();
        drop(journal);

        let journal = OrderJournal::reopen(&path, "account").unwrap();
        let stages = journal.complete_execution_prefix(id).unwrap();
        assert!(match_terminal_costs(&order, &obs, &stages, &verified, op).is_err());
        assert!(journal.matched_costs(id).is_none());
        let facts = journal
            .spot_execution_facts(AccountId::from("TBANK_SANDBOX-account"), id, &verified)
            .unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].last_qty.as_decimal(), Decimal::TEN);
        assert_eq!(facts[0].commission, FillCommission::Unknown);
    }

    #[rstest::rstest]
    fn sandbox_commission_audit_preserves_conflicting_nanos_without_matching_costs() {
        use serde_json::json;

        let order = crate::orders::tests::prepared();
        let (verified, _) = crate::orders::tests::fixture();
        let observation = BrokerOrderObservation::decode(
            &order,
            json!({
                "orderId":"venue", "orderRequestId":order.request_id().to_string(),
                "instrumentUid":"uid", "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
                "lotsRequested":"2", "lotsExecuted":"2", "direction":"ORDER_DIRECTION_BUY",
                "orderType":"ORDER_TYPE_LIMIT", "stages":[],
                "executedCommission":{"currency":"rub","units":"0","nano":7_830_500}
            }),
            20.into(),
        )
        .unwrap();
        let operation = json!({
            "id":"venue", "brokerAccountId":"account", "instrumentUid":"uid",
            "positionUid":"pos", "state":"OPERATION_STATE_EXECUTED", "type":"OPERATION_TYPE_BUY",
            "quantity":"20", "quantityDone":"20",
            "commission":{"currency":"rub","units":"0","nano":-7_831_000},
            "payment":{"currency":"rub","units":"-2000"},
            "tradesInfo":{"trades":[{
                "num":"trade", "date":"1970-01-01T00:00:00.000000012Z",
                "quantity":"20", "price":{"currency":"rub","units":"100"}
            }]}
        });
        let debit = json!({
            "id":"fee", "brokerAccountId":"account","parentOperationId":"venue",
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BROKER_FEE",
            "payment":operation["commission"]
        });
        let check = |op, fee: Option<&Value>| {
            audit_sandbox_commission(&order, &observation, &verified, op, fee, true, None)
        };
        let (audit, stages) = check(operation.clone(), Some(&debit)).unwrap();
        assert_eq!(audit.order_fee_rub_nanos, 7_830_500);
        assert_eq!(audit.posted_fee_rub_nanos, 7_831_000);
        assert!(audit.journal_has_conflict);
        assert_eq!(audit.execution_facts.len(), 1);
        let fact = &audit.execution_facts[0];
        assert_eq!(fact.trade_id.as_str(), "trade");
        assert_eq!(fact.last_qty.as_decimal(), Decimal::from(20));
        assert_eq!(fact.last_px.as_decimal(), Decimal::from(100));
        assert_eq!(fact.ts_event, UnixNanos::from(12));
        assert!(fact.clone().into_final_report().is_err());
        assert!(
            match_terminal_costs(&order, &observation, &stages, &verified, operation.clone())
                .is_err()
        );
        assert!(check(operation.clone(), None).is_err());
        for field in ["ticker", "classCode", "figi", "instrumentType"] {
            let mut other = debit.clone();
            other[field] = json!("foreign");
            assert!(check(operation.clone(), Some(&other)).is_err());
        }
        let mut wrong = debit.clone();
        wrong["payment"]["nano"] = json!(-7_830_500);
        assert!(check(operation.clone(), Some(&wrong)).is_err());
        let mut foreign = debit.clone();
        foreign["parentOperationId"] = json!("foreign");
        assert!(check(operation.clone(), Some(&foreign)).is_err());
        let mut altered = operation;
        altered["payment"]["units"] = json!("-1999");
        assert!(check(altered, Some(&debit)).is_err());
    }

    #[rstest::rstest]
    fn sandbox_operation_recovers_sparse_order_stages_and_matches_fee_debit() {
        use serde_json::json;

        let order = crate::orders::tests::prepared();
        let (verified, _) = crate::orders::tests::fixture();
        let observation = BrokerOrderObservation::decode(
            &order,
            json!({
                "orderId": "venue", "orderRequestId": order.request_id().to_string(),
                "instrumentUid": "uid", "executionReportStatus": "EXECUTION_REPORT_STATUS_FILL",
                "lotsRequested": "2", "lotsExecuted": "2", "direction": "ORDER_DIRECTION_BUY",
                "orderType": "ORDER_TYPE_LIMIT", "stages": [],
                "executedCommission": {"currency": "rub", "units": "1"}
            }),
            20_u64.into(),
        )
        .unwrap();
        let operation = json!({
            "id": "venue", "brokerAccountId": "account", "instrumentUid": "uid",
            "positionUid": "pos", "state": "OPERATION_STATE_EXECUTED", "type": "OPERATION_TYPE_BUY",
            "quantity": "20", "quantityDone": "20",
            "commission": {"currency": "rub", "units": "-1"},
            "payment": {"currency": "rub", "units": "-2000"},
            "tradesInfo": {"trades": [{
                "num": "confirmed-trade", "date": "1970-01-01T00:00:00.000000012Z",
                "quantity": "20", "price": {"currency": "rub", "units": "100"}
            }]}
        });
        let stages =
            sandbox_operation_stages(&order, &observation, &verified, operation.clone()).unwrap();
        assert_eq!(stages.len(), 1);
        assert_eq!(stages[0].trade_id, "confirmed-trade");
        assert_eq!(stages[0].lots, 2);

        for field in ["ticker", "classCode", "figi", "instrumentType"] {
            let mut other = operation.clone();
            other[field] = json!("foreign");
            assert!(sandbox_operation_stages(&order, &observation, &verified, other).is_err());
        }
        let mut foreign = operation;
        foreign["id"] = json!("foreign");
        assert!(sandbox_operation_stages(&order, &observation, &verified, foreign).is_err());
        let fee = observation.actual_commission.unwrap();
        assert!(
            verify_sandbox_fee_debit(&json!({"payment":{"currency":"rub","units":"-1"}}), fee)
                .is_ok()
        );
        assert!(
            verify_sandbox_fee_debit(&json!({"payment":{"currency":"rub","units":"-2"}}), fee)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case(OrderSide::Buy, InstrumentFamily::Share, false)]
    #[case(OrderSide::Sell, InstrumentFamily::Share, true)]
    #[case(OrderSide::Buy, InstrumentFamily::Fund, true)]
    #[case(OrderSide::Sell, InstrumentFamily::Fund, false)]
    fn terminal_spot_payment_matches_each_execution(
        #[case] side: OrderSide,
        #[case] family: InstrumentFamily,
        #[case] production: bool,
    ) {
        use serde_json::json;

        let (mut verified, terms) = crate::orders::tests::fixture();
        verified.manifest.family = family;
        let buy = side == OrderSide::Buy;
        let order = PreparedOrder::prepare(
            "account",
            nautilus_core::UUID4::new(),
            ClientOrderId::from("client"),
            &verified,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(if buy { 10025 } else { 10000 }, 2)),
            11.into(),
            5,
        )
        .unwrap();
        let at = "1970-01-01T00:00:00.000000012Z";
        let money =
            |units: i64, nano: i64| json!({"currency":"rub","units":units.to_string(),"nano":nano});
        let sign = if buy { -1 } else { 1 };
        let direction = if buy {
            "ORDER_DIRECTION_BUY"
        } else {
            "ORDER_DIRECTION_SELL"
        };
        let kind = if buy {
            "OPERATION_TYPE_BUY"
        } else {
            "OPERATION_TYPE_SELL"
        };
        let state = json!({
            "orderId":"venue","orderRequestId":order.request_id().to_string(),
            "instrumentUid":"uid","executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
            "lotsRequested":"2","lotsExecuted":"2","direction":direction,
            "orderType":"ORDER_TYPE_LIMIT","executedCommission":money(1,0),
            "stages":[
                {"tradeId":"one","executionTime":at,"quantity":"1","price":money(100,0)},
                {"tradeId":"two","executionTime":at,"quantity":"1","price":money(100,250_000_000)}
            ]
        });
        let observation = BrokerOrderObservation::decode(&order, state, 20.into()).unwrap();
        let operation = json!({
            "id":"venue","brokerAccountId":"account","instrumentUid":"uid","positionUid":"pos",
            "type":kind,"state":"OPERATION_STATE_EXECUTED","commission":money(-1,0),
            "quantity":"20","quantityDone":"20","payment":money(sign*2002,sign*500_000_000),
            "tradesInfo":{"trades":[
                {"num":"two","date":at,"quantity":"10","price":money(100,250_000_000)},
                {"num":"one","date":at,"quantity":"10","price":money(100,0)}
            ]}
        });
        let check = |obs: &BrokerOrderObservation, op| {
            match_terminal_costs_at_precision(
                &order,
                obs,
                &obs.stages,
                &verified,
                op,
                production,
                false,
            )
        };
        let costs = check(&observation, operation.clone()).unwrap();
        assert_eq!(costs.costs.len(), 2);

        for payment in [
            Value::Null,
            money(sign * 2002, sign * 500_000_001),
            money(-sign * 2002, -sign * 500_000_000),
            money(sign * 2002 - 1, sign * 500_000_000),
            json!({"currency":"usd","units":(sign*2002).to_string(),"nano":sign*500_000_000}),
        ] {
            let mut bad = operation.clone();
            bad["payment"] = payment;
            assert!(check(&observation, bad).is_err());
        }
        let mut wrong = observation.stages.clone();
        wrong[0].trade_id = "different".into();
        let mut changed = operation.clone();
        changed["tradesInfo"]["trades"][1]["num"] = json!("different");
        assert!(
            match_terminal_costs_at_precision(
                &order,
                &observation,
                &wrong,
                &verified,
                changed,
                production,
                false
            )
            .is_err()
        );

        // Preserve the aggregate payment while moving both prices off grid
        // or crossing the submitted limit on just one of the trades.
        for delta in [1_000_000, -10_000_000] {
            let mut obs = observation.clone();
            let mut bad = operation.clone();
            obs.stages[0].price.amount_nanos += i128::from(delta);
            obs.stages[1].price.amount_nanos -= i128::from(delta);
            bad["tradesInfo"]["trades"][1]["price"] = if delta < 0 {
                money(99, 1_000_000_000 + delta)
            } else {
                money(100, delta)
            };
            bad["tradesInfo"]["trades"][0]["price"] = money(100, 250_000_000 - delta);
            assert!(check(&obs, bad).is_err());
        }
    }

    #[rstest::rstest]
    fn production_fund_zero_commission_needs_independent_order_evidence() {
        use serde_json::json;

        let order = crate::orders::tests::prepared_for(InstrumentFamily::Fund);
        let (mut verified, _) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Fund;
        let zero = json!({"currency": "rub", "units": "0", "nano": 0});
        let state = json!({
            "orderId": "venue", "orderRequestId": order.request_id().to_string(),
            "instrumentUid": "uid", "executionReportStatus": "EXECUTION_REPORT_STATUS_FILL",
            "lotsRequested": "2", "lotsExecuted": "2", "direction": "ORDER_DIRECTION_BUY",
            "orderType": "ORDER_TYPE_LIMIT", "initialCommission": zero,
            "executedCommission": zero, "serviceCommission": zero,
            "stages": [{"tradeId": "trade", "quantity": "2", "price": {"currency": "rub", "units": "100"},
                "executionTime": "1970-01-01T00:00:00.000000012Z"}],
        });
        let obs = BrokerOrderObservation::decode(&order, state.clone(), 20_u64.into()).unwrap();
        let operation = json!({
            "id": "venue", "brokerAccountId": "account", "instrumentUid": "uid",
            "positionUid": "pos", "state": "OPERATION_STATE_EXECUTED", "type": "OPERATION_TYPE_BUY",
            "quantity": "20", "quantityDone": "20",
            "payment": {"currency": "rub", "units": "-2000"},
            "tradesInfo": {"trades": [{
                "num": "trade", "date": "1970-01-01T00:00:00.000000012Z",
                "quantity": "20", "price": {"currency": "rub", "units": "100"}
            }]}
        });
        verify_production_fund_commission_waiver(&state).unwrap();
        let mut pending = state.clone();
        pending["initialCommission"]["nano"] = json!(160_000_000);
        assert!(verify_production_fund_commission_waiver(&pending).is_err());
        pending.as_object_mut().unwrap().remove("serviceCommission");
        pending["initialCommission"] = zero;
        assert!(verify_production_fund_commission_waiver(&pending).is_err());
        assert!(
            match_terminal_costs_at_precision(
                &order,
                &obs,
                &obs.stages,
                &verified,
                operation.clone(),
                true,
                false,
            )
            .is_err()
        );
        let costs = match_terminal_costs_at_precision(
            &order,
            &obs,
            &obs.stages,
            &verified,
            operation.clone(),
            true,
            true,
        )
        .unwrap();
        assert_eq!(costs.costs[0].commission.amount_nanos, 0);
        verified.manifest.family = InstrumentFamily::Share;
        assert!(
            match_terminal_costs_at_precision(
                &order,
                &obs,
                &obs.stages,
                &verified,
                operation.clone(),
                true,
                true,
            )
            .is_err()
        );
        let share = crate::orders::tests::prepared();
        let mut share_state = state;
        share_state["orderRequestId"] = json!(share.request_id().to_string());
        let share_obs = BrokerOrderObservation::decode(&share, share_state, 20_u64.into()).unwrap();
        assert!(
            match_terminal_costs_at_precision(
                &share,
                &share_obs,
                &share_obs.stages,
                &verified,
                operation,
                true,
                true,
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    fn largest_remainder_conserves_signed_actual_fees() {
        let money = ExactMoney {
            currency: "RUB".parse().unwrap(),
            amount_nanos: 100_000_000_000,
        };
        let stages = vec![
            BrokerFillStage {
                trade_id: "b".into(),
                lots: 1,
                price: money,
                execution_at: 11_u64.into(),
            },
            BrokerFillStage {
                trade_id: "a".into(),
                lots: 1,
                price: money,
                execution_at: 11_u64.into(),
            },
            BrokerFillStage {
                trade_id: "c".into(),
                lots: 1,
                price: money,
                execution_at: 11_u64.into(),
            },
        ];
        assert_eq!(allocate(5, &stages).unwrap(), vec![2, 2, 1]);
        assert_eq!(allocate(-5, &stages).unwrap(), vec![-2, -2, -1]);
    }
}

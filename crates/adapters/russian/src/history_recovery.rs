//! Reconstruct inventory from broker executions and cash movements.

mod cash_audit;
mod clearing;
mod opening;
mod principal;
mod settlement;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::{Debug, Display},
};

use anyhow::Context;
pub use cash_audit::SandboxCashAudit;
pub(crate) use clearing::ContractCashUpdate;
pub use clearing::{OptionExpirationPosting, VariationMarginPosting};
use jiff::Timestamp;
use nautilus_common::{cache::external_netting_position_id, clients::ClientConnectionIssue};
use nautilus_core::{Params, UUID4, UnixNanos, datetime::try_datetime_to_unix_nanos};
use nautilus_model::{
    data::InstrumentClose,
    enums::{InstrumentCloseType, LiquiditySide, OrderSide, OrderStatus, OrderType, TimeInForce},
    events::{AccountState, OrderFilled},
    financial::{
        QuantityUnit, QuoteConvention, ReportedBondIncome, ReportedCashTransfers,
        ReportedDividendIncome, TermsBook,
    },
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, StrategyId, TradeId, TraderId, Venue, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    position::Position,
    reports::{ExecutionFillFact, FillCommission, FillReport, OrderStatusReport},
    types::{Currency, Money as NativeMoney, Price, Quantity},
};
pub(crate) use opening::OpeningOrderEvidence;
use opening::OpeningTerms;
pub use principal::{BOND_PRINCIPAL_INFO, BondPrincipalPosting};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use settlement::ContractSettlement;
use sha2::{Digest, Sha256};

use crate::{
    accounts::AccountObservation,
    broker_report::{BrokerReportCoverage, ReportedBondQuotes},
    provider::{InstrumentFamily, VerifiedInstrument},
    reports::BondTradeCash,
    tbank::{Environment, Quotation, integer},
};

/// A broker-reported spot execution. Costs are retained at operation scope.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalSpotTrade {
    pub id: TradeId,
    pub at: UnixNanos,
    pub units: i64,
    pub price_nanos: i128,
}

/// An executed operation and its actual aggregate commission in RUB nanounits.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalSpotExecution {
    pub operation_id: String,
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub commission_nanos: i128,
    pub trades: Vec<HistoricalSpotTrade>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) bond_cash: Option<BondTradeCash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) contract: Option<Box<ContractSettlement>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) opening: Option<Box<OpeningTerms>>,
}

struct ContractGrid {
    tick: Decimal,
    lot: Decimal,
    future: bool,
}

struct OpeningPrecision {
    size: u8,
    price: u8,
    contract: Option<ContractGrid>,
}

impl OpeningPrecision {
    fn verified(item: &VerifiedInstrument) -> Self {
        let mapping = &item.manifest.mapping;
        Self {
            size: mapping.size_precision,
            price: mapping.price_precision,
            contract: matches!(
                item.manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            )
            .then_some(ContractGrid {
                tick: item.min_price_increment,
                lot: Decimal::from(mapping.lot_size),
                future: item.manifest.family == InstrumentFamily::Future,
            }),
        }
    }
}

impl HistoricalSpotExecution {
    fn opening_precision(&self, item: &VerifiedInstrument) -> anyhow::Result<OpeningPrecision> {
        anyhow::ensure!(
            match item.manifest.family {
                InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Currency =>
                    self.bond_cash.is_none(),
                InstrumentFamily::Bond => self.bond_cash.is_some(),
                _ => false,
            },
            "invalid opening instrument family"
        );
        Ok(OpeningPrecision::verified(item))
    }

    pub(crate) fn order_query(
        &self,
        account: &str,
        environment: Environment,
    ) -> anyhow::Result<Value> {
        let mut query = serde_json::json!({
            "accountId": account,
            "orderId": self.operation_id,
            "orderIdType": "ORDER_ID_TYPE_EXCHANGE",
        });

        if environment == Environment::Production {
            let trade = self
                .trades
                .first()
                .context("missing historical trade timestamp")?;
            query["orderDate"] = serde_json::json!(trade.at.to_datetime_utc().to_string());

            if self.bond_cash.is_some() {
                query["priceType"] = serde_json::json!("PRICE_TYPE_CURRENCY");
            }
        }
        Ok(query)
    }
}

/// `AccountState` info key for executed RUB bond coupons in operation ID order.
pub const BOND_COUPON_INFO: &str = "tbank.bond_coupons.v1";

/// A confirmed RUB coupon credit, separate from accrued interest paid on a trade.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BondCouponPosting {
    pub operation_id: String,
    pub instrument_id: InstrumentId,
    pub at: UnixNanos,
    /// Positive payment in billionths of a ruble.
    pub amount_nanos: i128,
}

/// `AccountState` info key for the complete confirmed RUB dividend and tax history.
pub const DIVIDEND_INFO: &str = "tbank.dividends.v1";

/// A confirmed RUB dividend credit or dividend tax debit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DividendPosting {
    pub operation_id: String,
    /// Absent for account-level postings without a security identity.
    pub instrument_id: Option<InstrumentId>,
    pub at: UnixNanos,
    /// Positive for income and negative for tax, in billionths of a ruble.
    pub amount_nanos: i128,
}

/// A confirmed external RUB deposit or withdrawal. Amounts are signed nanorubles.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CashTransferPosting {
    pub operation_id: String,
    pub at: UnixNanos,
    pub amount_nanos: i128,
}

#[derive(Clone, Copy)]
pub(crate) struct IncomeCut<'a> {
    pub at: UnixNanos,
    pub coupons: &'a [BondCouponPosting],
    pub dividends: &'a [DividendPosting],
    pub transfers: Option<&'a [CashTransferPosting]>,
}

impl IncomeCut<'_> {
    pub(crate) fn len(self) -> usize {
        // A verified empty transfer history is distinct from a legacy journal.
        self.coupons.len() + self.dividends.len() + self.transfers.map_or(0, |rows| rows.len() + 1)
    }

    pub(crate) fn verify_extension(self, next: IncomeCut<'_>, cash: i128) -> anyhow::Result<i128> {
        let mut cash = verify_coupon_postings(self.coupons, self.at, next.coupons, next.at, cash)?;
        let mut prior: HashMap<_, _> = self
            .dividends
            .iter()
            .map(|row| (row.operation_id.as_str(), row))
            .collect();
        let mut seen: HashSet<_> = next
            .coupons
            .iter()
            .map(|row| row.operation_id.as_str())
            .collect();

        anyhow::ensure!(
            next.dividends
                .windows(2)
                .all(|pair| pair[0].operation_id < pair[1].operation_id),
            "unordered or duplicate dividend history"
        );

        for row in next.dividends {
            anyhow::ensure!(
                !row.operation_id.is_empty()
                    && seen.insert(&row.operation_id)
                    && row.at <= next.at
                    && row.amount_nanos != 0,
                "invalid or duplicate dividend posting"
            );

            if let Some(old) = prior.remove(row.operation_id.as_str()) {
                anyhow::ensure!(old == row, "confirmed dividend or tax changed");
            } else {
                anyhow::ensure!(row.at >= self.at, "backdated dividend or tax");
                cash = cash
                    .checked_add(row.amount_nanos)
                    .context("dividend cash overflow")?;
            }
        }
        anyhow::ensure!(
            prior.is_empty(),
            "broker omitted a confirmed dividend or tax"
        );
        let Some(rows) = next.transfers else {
            anyhow::ensure!(
                self.transfers.is_none(),
                "missing confirmed transfer history"
            );
            return Ok(cash);
        };
        let mut previous: HashMap<_, _> = self
            .transfers
            .unwrap_or_default()
            .iter()
            .map(|row| (row.operation_id.as_str(), row))
            .collect();
        anyhow::ensure!(
            rows.windows(2)
                .all(|pair| pair[0].operation_id < pair[1].operation_id),
            "unordered or duplicate transfer history"
        );

        for row in rows {
            anyhow::ensure!(
                !row.operation_id.trim().is_empty()
                    && seen.insert(&row.operation_id)
                    && row.at <= next.at
                    && !row.at.is_zero()
                    && row.amount_nanos != 0,
                "invalid or duplicate transfer posting"
            );

            // Legacy journals include earlier transfers in opening cash but
            // lack their IDs. The full replay must still reconcile the balance.
            let included_in_opening = self.transfers.is_none() && row.at <= self.at;
            if let Some(old) = previous.remove(row.operation_id.as_str()) {
                anyhow::ensure!(old == row, "confirmed transfer changed");
            } else if !included_in_opening {
                anyhow::ensure!(row.at >= self.at, "backdated transfer");
                cash = cash
                    .checked_add(row.amount_nanos)
                    .context("transfer cash overflow")?;
            }
        }
        anyhow::ensure!(previous.is_empty(), "broker omitted a confirmed transfer");
        Ok(cash)
    }
}

// Opening history owns the original wallet. Subsequent receipts must remain
// immutable even when the journal has advanced beyond that opening cut.
fn verify_coupon_postings(
    prior: &[BondCouponPosting],
    since: UnixNanos,
    next: &[BondCouponPosting],
    as_of: UnixNanos,
    mut cash: i128,
) -> anyhow::Result<i128> {
    anyhow::ensure!(since <= as_of, "coupon history moved backwards");
    anyhow::ensure!(
        next.windows(2)
            .all(|pair| pair[0].operation_id < pair[1].operation_id),
        "unordered or duplicate coupon history"
    );
    let mut baseline_coupons: HashMap<_, _> = prior
        .iter()
        .map(|posting| (posting.operation_id.as_str(), posting))
        .collect();

    for posting in next {
        anyhow::ensure!(
            !posting.operation_id.trim().is_empty()
                && posting.at <= as_of
                && posting.amount_nanos > 0,
            "invalid coupon credit"
        );

        if let Some(prior) = baseline_coupons.remove(posting.operation_id.as_str()) {
            anyhow::ensure!(prior == posting, "confirmed coupon changed");
        } else {
            anyhow::ensure!(posting.at >= since, "invalid new broker coupon");
            cash = cash
                .checked_add(posting.amount_nanos)
                .context("coupon cash overflow")?;
        }
    }
    anyhow::ensure!(
        baseline_coupons.is_empty(),
        "broker history omitted a confirmed coupon"
    );

    Ok(cash)
}

// Opening reports expose the original request string as a client order ID.
// Broker-generated requests can use UUIDs other than v4. Canonicalize only
// for collision checks. Evidence and local command types stay unchanged.
pub(crate) fn opening_request_key(id: &str) -> std::borrow::Cow<'_, str> {
    if let Ok(uuid) = uuid::Uuid::try_parse(id)
        && uuid.get_variant() == uuid::Variant::RFC4122
        && uuid
            .hyphenated()
            .encode_lower(&mut uuid::Uuid::encode_buffer())
            != id
    {
        return std::borrow::Cow::Owned(uuid.to_string());
    }
    std::borrow::Cow::Borrowed(id)
}

/// A stopped journal and the broker disagree on client request IDs for older orders.
/// Only exchange IDs are available for explicit investigation. Formatting the error
/// never prints account, request or exchange identifiers.
pub struct LegacyRequestConflict {
    pub(crate) venues: Vec<VenueOrderId>,
    pub(crate) total: usize,
}

impl LegacyRequestConflict {
    /// Exchange IDs of affected orders in deterministic order.
    #[must_use]
    pub fn venue_order_ids(&self) -> &[VenueOrderId] {
        &self.venues
    }

    /// Total number of retained orders compared.
    #[must_use]
    pub fn orders_checked(&self) -> usize {
        self.total
    }
}

impl Display for LegacyRequestConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "broker request IDs changed for {} of {} legacy orders",
            self.venues.len(),
            self.total
        )
    }
}

impl Debug for LegacyRequestConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }
}

impl std::error::Error for LegacyRequestConflict {}

/// Independently queried broker order identity and order terms.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalSpotOrder {
    pub venue_order_id: VenueOrderId,
    pub request_id: String,
    pub order_type: OrderType,
    pub placed_at: UnixNanos,
}

/// Reconstructed and independently reconciled inventory at a broker observation cut.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconciledSpotHistory {
    pub account: String,
    pub opened_at: UnixNanos,
    pub as_of: UnixNanos,
    pub cash_nanos: i128,
    #[serde(serialize_with = "serialize_sorted_map")]
    pub positions: HashMap<InstrumentId, Decimal>,
    pub executions: Vec<HistoricalSpotExecution>,
    #[serde(serialize_with = "serialize_sorted_map")]
    pub orders: HashMap<String, HistoricalSpotOrder>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) bond_coupons: Vec<BondCouponPosting>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) bond_principal: Vec<BondPrincipalPosting>,
    // A contract ledger is distinct from a spot ledger even before the first clearing.
    // The operation ID keys preserve corrections which leave net cash unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) contract_postings: Option<BTreeMap<String, Value>>,
    /// Confirmed dividend and tax postings ordered by broker operation ID.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dividends: Vec<DividendPosting>,
    /// Complete external cash history. Absent for legacy and sandbox journals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfers: Option<Vec<CashTransferPosting>>,
}

pub(crate) fn serialize_sorted_map<K: Ord + Serialize, V: Serialize, S: serde::Serializer>(
    map: &HashMap<K, V>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    map.iter().collect::<BTreeMap<_, _>>().serialize(serializer)
}

impl ReconciledSpotHistory {
    // Reconstruct the original cut from each independent full broker read.
    // Only the read-only reported snapshot may use this evidence. Never
    // promote it to a new journal baseline or relax live income checks.
    pub(crate) fn verify_legacy_spot_cut(
        &self,
        account: &str,
        opened_at: UnixNanos,
        operations: &[Value],
        instruments: &[VerifiedInstrument],
        quotes: ReportedBondQuotes<'_>,
    ) -> anyhow::Result<()> {
        let mut prior = spot_ledger(
            account,
            opened_at,
            self.as_of,
            operations_through(operations, self.as_of)?,
            instruments,
            ReplayScope::Reported(quotes),
        )?;
        // Compare a temporary projection only. The caller verifies the
        // original timestamps against the independently fetched order stages.
        for (saved, observed) in self.executions.iter().zip(&mut prior.executions) {
            for (original, trade) in saved.trades.iter().zip(&mut observed.trades) {
                anyhow::ensure!(
                    crate::orders::operation_trade_time_matches(trade.at, original.at, true),
                    "legacy trade time disagrees with reported operation"
                );
                trade.at = original.at;
            }
        }
        anyhow::ensure!(
            self.income().len() == 0
                && self.account == prior.account
                && self.opened_at == prior.opened_at
                && self.cash_nanos == prior.cash_nanos
                && self.positions == prior.positions
                && self.same_executions(&prior)
                && prior.bond_coupons.is_empty()
                && prior.bond_principal.is_empty()
                && prior.contract_postings.is_none(),
            "reported history does not reproduce the legacy spot opening"
        );
        prior.verify_opening_income()
    }

    pub(crate) fn verify_opening_income(&self) -> anyhow::Result<()> {
        let income = IncomeCut {
            at: self.opened_at,
            coupons: &[],
            dividends: &[],
            transfers: self.transfers.as_ref().map(|_| &[][..]),
        }
        .verify_extension(self.income(), 0)?;
        if self.contract_postings.is_some() {
            self.verify_contract_ledger(income)?;
        }
        Ok(())
    }

    pub(crate) fn income(&self) -> IncomeCut<'_> {
        IncomeCut {
            at: self.as_of,
            coupons: &self.bond_coupons,
            dividends: &self.dividends,
            transfers: self.transfers.as_deref(),
        }
    }

    pub(crate) fn attach_cash_postings(&self, event: &mut AccountState) -> anyhow::Result<()> {
        if self.bond_coupons.is_empty()
            && self.bond_principal.is_empty()
            && self.dividends.is_empty()
            && self.transfers.is_none()
        {
            return Ok(());
        }
        anyhow::ensure!(
            self.account == event.account_id.get_issuers_id()
                && event.is_reported
                && event.base_currency == Some(Currency::RUB())
                && event.ts_event >= self.as_of
                && matches!(event.balances.as_slice(), [wallet] if wallet.currency == Currency::RUB()
                    && wallet.total.as_decimal() == Decimal::try_from_i128_with_scale(self.cash_nanos, 9)?),
            "cash posting account, balance or observation mismatch"
        );
        let mut info = event.info.as_ref().map_or_default(Params::to_shared_map);

        if let Some(transfers) = &self.transfers {
            let net = transfers.iter().try_fold(0_i128, |net, row| {
                net.checked_add(row.amount_nanos)
                    .context("external capital overflow")
            })?;
            let value = ReportedCashTransfers::encode(event, net)?;
            info.insert(ReportedCashTransfers::KEY.to_owned(), value.into());
        }

        if !self.bond_principal.is_empty() {
            let payments = self
                .bond_principal
                .iter()
                .map(|row| {
                    serde_json::json!({
                        "operation_id":row.operation_id,
                        "instrument_id":row.instrument_id,
                        "ts_event":row.at,
                        "units":row.units,
                        "amount_nanos":row.amount_nanos.to_string(),
                        "nominal_before":row.nominal_before.to_string(),
                        "nominal_after":row.nominal_after.to_string(),
                    })
                })
                .collect();
            info.insert(
                BOND_PRINCIPAL_INFO.to_owned(),
                Value::Array(payments).into(),
            );
        }

        if !self.bond_coupons.is_empty() {
            let coupons = self
                .bond_coupons
                .iter()
                .map(|row| {
                    serde_json::json!({
                        "operation_id": row.operation_id,
                        "instrument_id": row.instrument_id,
                        "ts_event": row.at,
                        "amount_nanos": row.amount_nanos.to_string(),
                    })
                })
                .collect();
            info.insert(BOND_COUPON_INFO.to_owned(), Value::Array(coupons).into());

            // A coupon may be the only confirmed operation for an issue. Exclude
            // every traded issue, even a closed position or a fill awaiting fees.
            // Its reconciled bond basis already owns all income for that issue.
            let traded: HashSet<_> = self
                .executions
                .iter()
                .map(|row| row.instrument_id)
                .collect();
            let mut credits = self
                .bond_coupons
                .iter()
                .filter(|row| !traded.contains(&row.instrument_id))
                .map(|row| (row.instrument_id, row.amount_nanos))
                .peekable();

            if credits.peek().is_some() {
                let mut statement = event.clone();
                statement.info = Some(Params::from_shared(info.clone()));
                let value = ReportedBondIncome::encode(&statement, Venue::from("MOEX"), credits)?;
                info.insert(ReportedBondIncome::KEY.to_owned(), value.into());
            }
        }

        if self.dividends.is_empty() {
            event.info = Some(Params::from_shared(info));
            return Ok(());
        }
        let rows: Vec<_> = self
            .dividends
            .iter()
            .map(|row| {
                serde_json::json!({
                    "operation_id": row.operation_id,
                    "instrument_id": row.instrument_id,
                    "ts_event": row.at,
                    "amount_nanos": row.amount_nanos.to_string(),
                    "type": if row.amount_nanos > 0 { "dividend" } else { "dividend_tax" },
                })
            })
            .collect();
        let mut statement = event.clone();
        statement.info = Some(Params::from_shared(info.clone()));
        let income = ReportedDividendIncome::encode(
            &statement,
            Venue::from("MOEX"),
            self.dividends
                .iter()
                .map(|row| (row.instrument_id, row.amount_nanos)),
        )?;
        info.insert(ReportedDividendIncome::KEY.to_owned(), income.into());
        info.insert(DIVIDEND_INFO.to_owned(), Value::Array(rows).into());
        event.info = Some(Params::from_shared(info));
        Ok(())
    }

    pub(crate) fn bond_income(&self, instrument: InstrumentId) -> anyhow::Result<i128> {
        self.bond_coupons
            .iter()
            .filter(|row| row.instrument_id == instrument)
            .try_fold(0_i128, |sum, row| {
                sum.checked_add(row.amount_nanos)
                    .context("bond coupon total overflow")
            })
    }

    pub(crate) fn verify_replay(&self, next: &Self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.account == next.account
                && self.opened_at == next.opened_at
                && self.as_of <= next.as_of
                && self.cash_nanos == next.cash_nanos
                && self.positions == next.positions
                && self.same_executions(next)
                && self.contract_postings == next.contract_postings
                && self.bond_principal == next.bond_principal
                && self.bond_coupons == next.bond_coupons
                && self.dividends == next.dividends
                && self.transfers == next.transfers,
            "sandbox execution history changed between reconciliation cuts"
        );
        Ok(())
    }

    pub(crate) fn verify_income_extension(&self, next: &Self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.same_executions(next)
                && self.orders == next.orders
                && self.positions == next.positions
                && self.income().len() < next.income().len(),
            "income posting changed opening trades or positions"
        );
        self.verify_retained_extension(next, &[], &HashSet::new())
    }

    pub(crate) fn verify_retained_extension(
        &self,
        next: &Self,
        facts: &[ExecutionFillFact],
        active_orders: &HashSet<VenueOrderId>,
    ) -> anyhow::Result<()> {
        self.verify_extension_prices(next, facts, active_orders, &[])
    }

    pub(crate) fn verify_delivery_extension(
        &self,
        next: &Self,
        facts: &[ExecutionFillFact],
        instruments: &[VerifiedInstrument],
        environment: Environment,
    ) -> anyhow::Result<()> {
        let account = environment.account_id(&self.account)?;
        anyhow::ensure!(
            self.transfers.is_some() == (environment == Environment::Production)
                && self.transfers == next.transfers
                && facts.iter().all(|fact| account == fact.account_id)
                && self.dividends == next.dividends
                && self.bond_principal == next.bond_principal
                && self.bond_coupons == next.bond_coupons
                && !instruments.is_empty()
                && instruments
                    .iter()
                    .all(|item| item.manifest.family == InstrumentFamily::Currency),
            "delivery funding or scope changed"
        );
        self.verify_extension_prices(next, facts, &HashSet::new(), instruments)
    }

    fn verify_extension_prices(
        &self,
        next: &Self,
        facts: &[ExecutionFillFact],
        active_orders: &HashSet<VenueOrderId>,
        delivery: &[VerifiedInstrument],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.account == next.account
                && self.opened_at == next.opened_at
                && self.as_of <= next.as_of
                && self.bond_principal == next.bond_principal
                && self.contract_postings.is_none()
                && next.contract_postings.is_none(),
            "sandbox opening history scope changed"
        );
        next.validate_opening_orders()?;
        let mut baseline: HashMap<_, _> = self
            .executions
            .iter()
            .map(|execution| (execution.operation_id.as_str(), execution))
            .collect();
        let mut retained: HashMap<_, _> = facts
            .iter()
            .map(|fact| ((fact.instrument_id, fact.trade_id), fact))
            .collect();
        anyhow::ensure!(
            retained.len() == facts.len(),
            "duplicate retained trade identity"
        );
        let mut cash = self
            .income()
            .verify_extension(next.income(), self.cash_nanos)?;

        for execution in &next.executions {
            if let Some(prior) = baseline.remove(execution.operation_id.as_str()) {
                anyhow::ensure!(
                    prior.matches_opening(execution, true),
                    "confirmed opening execution changed"
                );
                anyhow::ensure!(
                    self.orders.get(&execution.operation_id)
                        == next.orders.get(&execution.operation_id),
                    ClientConnectionIssue::OpeningOrderIdentityChanged
                );
                continue;
            }

            let order = next
                .orders
                .get(&execution.operation_id)
                .context("missing retained historical order")?;
            let nominal = if delivery.is_empty() {
                Decimal::ONE
            } else {
                let item = delivery
                    .iter()
                    .find(|item| item.manifest.mapping.instrument == execution.instrument_id)
                    .context("unknown delivery execution")?;
                let asset = crate::accounts::delivery_asset(item)?;
                crate::live_instruments::money(&item.source["instrument"]["nominal"], asset)?
            };
            let mut fees = Decimal::ZERO;
            let mut has_unallocated_fee = false;

            for trade in &execution.trades {
                let fact = retained
                    .remove(&(execution.instrument_id, trade.id))
                    .context("new broker execution is not in the native journal")?;
                let notional = trade
                    .price_nanos
                    .checked_mul(i128::from(trade.units))
                    .context("retained trade notional overflow")?;

                if execution.bond_cash.is_none() {
                    cash = match execution.side {
                        OrderSide::Buy => cash.checked_sub(notional),
                        OrderSide::Sell => cash.checked_add(notional),
                    }
                    .context("retained cash overflow")?;
                }
                let price = Decimal::try_from_i128_with_scale(trade.price_nanos, 9)?
                    .checked_mul(nominal)
                    .context("delivery trade quote overflow")?;
                anyhow::ensure!(
                    trade.at >= self.as_of
                        && fact.account_id.as_str().split_once('-').is_some_and(
                            |(issuer, account)| matches!(
                                issuer,
                                "TBANK_SANDBOX" | "TBANK_PRODUCTION"
                            ) && account == self.account
                        )
                        && fact.instrument_id == execution.instrument_id
                        && fact.venue_order_id == order.venue_order_id
                        && fact.order_side == execution.side
                        && fact.last_qty.as_decimal() == Decimal::from(trade.units)
                        && fact.last_px.as_decimal() == price
                        && crate::orders::operation_trade_time_matches(
                            trade.at,
                            fact.ts_event,
                            fact.account_id.as_str().starts_with("TBANK_PRODUCTION-")
                        ),
                    "retained execution disagrees with broker history"
                );

                match fact.commission {
                    FillCommission::Final(fee) => {
                        anyhow::ensure!(
                            fee.currency.code.as_str() == "RUB"
                                && fee.as_decimal() >= Decimal::ZERO,
                            "invalid retained commission"
                        );
                        fees = fees
                            .checked_add(fee.as_decimal())
                            .context("retained fee total overflow")?;
                    }
                    FillCommission::Unknown if active_orders.contains(&order.venue_order_id) => {
                        // The operation and independent debit establish the aggregate cash movement.
                        // A per-trade commission remains unknown until terminal cost reconciliation.
                        has_unallocated_fee = true;
                    }
                    _ => anyhow::bail!("retained execution has no confirmed final fee"),
                }
            }

            if let Some(bond) = execution.bond_cash {
                let dirty = bond.dirty()?;
                cash = match execution.side {
                    OrderSide::Buy => cash.checked_sub(dirty),
                    OrderSide::Sell => cash.checked_add(dirty),
                }
                .context("retained bond cash overflow")?;
            }
            let reported = Decimal::try_from_i128_with_scale(execution.commission_nanos, 9)?;
            anyhow::ensure!(
                fees == reported || has_unallocated_fee && fees < reported,
                "retained fees disagree with broker operation"
            );
            cash = cash
                .checked_sub(execution.commission_nanos)
                .context("retained cash after commission overflow")?;
        }
        anyhow::ensure!(
            cash == next.cash_nanos,
            "cash changed outside confirmed retained trades"
        );
        anyhow::ensure!(
            baseline.is_empty() && retained.is_empty(),
            "broker history omitted confirmed trades"
        );
        Ok(())
    }

    // Opening position replay and bulk fill queries must use identical source
    // IDs, native units, prices and allocations of broker-reported commissions.
    pub(crate) fn validate_opening_orders(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.orders.len() == self.executions.len(),
            "historical order evidence incomplete"
        );

        if let Some(rows) = &self.transfers {
            anyhow::ensure!(
                rows.iter()
                    .all(|row| row.at >= self.opened_at
                        && !self.orders.contains_key(&row.operation_id)),
                "transfer predates account opening or conflicts with an order"
            );
        }
        self.validate_contract_operations()?;
        let mut venues = HashSet::new();
        let mut requests = HashSet::new();
        let mut trades = HashSet::new();

        for execution in &self.executions {
            let order = self
                .orders
                .get(&execution.operation_id)
                .context("missing historical order")?;

            if let Some(terms) = &execution.opening {
                terms.validate(execution, order)?;
            }
            anyhow::ensure!(
                venues.insert(order.venue_order_id)
                    && ClientOrderId::new_checked(&order.request_id).is_ok()
                    && requests.insert(opening_request_key(&order.request_id)),
                "duplicate or invalid historical order identity"
            );
            anyhow::ensure!(
                !execution.trades.is_empty()
                    && execution.trades.iter().all(|trade| {
                        // The typed projection checks the listing for each mixed ledger trade.
                        trades.insert((execution.instrument_id, trade.id))
                            && trade.units > 0
                            && (trade.price_nanos > 0
                                || self.contract_postings.is_some()
                                    && execution.bond_cash.is_none())
                            && (self.opened_at..=self.as_of).contains(&trade.at)
                    }),
                "duplicate or invalid historical trade"
            );
        }
        Ok(())
    }

    fn opening_facts(
        &self,
        account_id: AccountId,
        precision: impl Fn(&HistoricalSpotExecution) -> anyhow::Result<OpeningPrecision>,
    ) -> anyhow::Result<Vec<(ExecutionFillFact, OrderType)>> {
        self.opening_facts_with_reports(account_id, None, precision)
    }

    fn opening_facts_with_reports(
        &self,
        account_id: AccountId,
        coverage: Option<&BrokerReportCoverage>,
        precision: impl Fn(&HistoricalSpotExecution) -> anyhow::Result<OpeningPrecision>,
    ) -> anyhow::Result<Vec<(ExecutionFillFact, OrderType)>> {
        anyhow::ensure!(
            account_id.get_issuers_id() == self.account,
            "opening account mismatch"
        );
        self.validate_opening_orders()?;
        let mut ordered = Vec::new();

        for execution in &self.executions {
            let order = self
                .orders
                .get(&execution.operation_id)
                .context("missing historical order")?;

            if let Some(coverage) = coverage {
                let mut total = 0_i128;

                for trade in &execution.trades {
                    let fee = *coverage
                        .trade_commissions_rub_nanos
                        .get(&(execution.instrument_id, trade.id))
                        .context("missing reported trade commission")?;
                    anyhow::ensure!(fee >= 0, "negative reported trade commission");
                    total = total
                        .checked_add(fee)
                        .context("reported commission overflow")?;
                    ordered.push((trade, execution, order, Some(fee)));
                }
                anyhow::ensure!(
                    total == execution.commission_nanos,
                    "reported commission differs from order"
                );
                continue;
            }

            if execution
                .opening
                .as_ref()
                .is_some_and(|terms| terms.is_partial())
            {
                ordered.extend(
                    execution
                        .trades
                        .iter()
                        .map(|trade| (trade, execution, order, None)),
                );
                continue;
            }
            let weights: Vec<_> = execution
                .trades
                .iter()
                .map(|trade| (trade.id.as_str(), trade.units))
                .collect();
            let fees = crate::reports::allocate_execution_commission(
                execution.commission_nanos,
                &weights,
            )?;
            ordered.extend(
                execution
                    .trades
                    .iter()
                    .zip(fees)
                    .map(|(trade, fee)| (trade, execution, order, Some(fee))),
            );
        }
        ordered.sort_unstable_by_key(|(trade, execution, _, _)| {
            (trade.at, execution.instrument_id, trade.id)
        });

        if coverage.is_some() {
            anyhow::ensure!(
                ordered.windows(2).all(|pair| {
                    let (left, first, ..) = pair[0];
                    let (right, second, ..) = pair[1];
                    left.at != right.at
                        || first.instrument_id != second.instrument_id
                        || first.side == second.side
                }),
                "ambiguous simultaneous reported executions"
            );
        }
        let mut facts = Vec::with_capacity(ordered.len());

        for (trade, execution, order, fee_nanos) in ordered {
            let grid = precision(execution)?;
            let units = Decimal::from(trade.units);
            let qty = Quantity::from_decimal_dp(units, grid.size)?;
            let exact = Decimal::try_from_i128_with_scale(trade.price_nanos, 9)?;
            let price = Price::from_decimal_dp(exact, grid.price)?;
            if let Some(contract) = &grid.contract {
                anyhow::ensure!(
                    contract.lot > Decimal::ZERO
                        && contract.lot.fract().is_zero()
                        && units.checked_rem(contract.lot) == Some(Decimal::ZERO),
                    "invalid opening contract lot"
                );
                anyhow::ensure!(
                    contract.tick > Decimal::ZERO
                        && exact.checked_rem(contract.tick) == Some(Decimal::ZERO),
                    "invalid opening contract tick"
                );
            }
            anyhow::ensure!(
                exact > Decimal::ZERO || grid.contract.is_some_and(|contract| contract.future),
                "invalid opening trade price for instrument"
            );
            anyhow::ensure!(
                qty.as_decimal() == units && price.as_decimal() == exact,
                "inexact historical fill"
            );
            let commission = if let Some(nanos) = fee_nanos {
                FillCommission::Final(NativeMoney::from_decimal_exact(
                    Decimal::try_from_i128_with_scale(nanos, 9)?,
                    Currency::RUB(),
                )?)
            } else {
                FillCommission::Unknown
            };
            let fact = ExecutionFillFact {
                account_id,
                instrument_id: execution.instrument_id,
                venue_order_id: order.venue_order_id,
                trade_id: trade.id,
                order_side: execution.side,
                last_qty: qty,
                last_px: price,
                commission,
                liquidity_side: LiquiditySide::NoLiquiditySide,
                client_order_id: Some(ClientOrderId::new_checked(&order.request_id)?),
                venue_position_id: None,
                ts_event: trade.at,
                ts_init: self.as_of,
            };
            fact.validate()?;
            facts.push((fact, order.order_type));
        }

        self.verify_contract_payments()?;
        Ok(facts)
    }

    pub(crate) fn delivery_fill_reports(
        mut self,
        account: AccountId,
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<Vec<FillReport>> {
        self.delivery_facts(account, instruments)?
            .into_iter()
            .map(|(fact, _)| fact.into_final_report())
            .collect()
    }

    pub(crate) fn delivery_net_positions(
        mut self,
        account: AccountId,
        trader: TraderId,
        verified: &[VerifiedInstrument],
        instruments: &HashMap<InstrumentId, InstrumentAny>,
    ) -> anyhow::Result<Vec<Position>> {
        let facts = self.delivery_facts(account, verified)?;
        self.materialize_positions(account, trader, instruments, facts)
    }

    pub(crate) fn delivery_positions(
        self,
        account: AccountId,
        trader: TraderId,
        verified: &[VerifiedInstrument],
        instruments: &HashMap<InstrumentId, InstrumentAny>,
    ) -> anyhow::Result<Vec<Position>> {
        let positions = self.delivery_net_positions(account, trader, verified, instruments)?;
        Self::position_cycles(positions)
    }

    fn position_cycles(positions: Vec<Position>) -> anyhow::Result<Vec<Position>> {
        let mut cycles = Vec::new();
        for position in positions {
            cycles.extend(position.replay_closed_cycles()?);
            // Redemption has no closing fill. Retain the authoritative close
            // and its execution history on the final cycle for account replay.
            if position.is_settled() {
                cycles.push(position);
            } else {
                cycles.push(position.clone_for_snapshot());
            }
        }
        Ok(cycles)
    }

    // Operation and order amounts are per native unit. Convert delivery
    // prices to exchange quotes only after verifying the original cash ledger.
    fn delivery_facts(
        &mut self,
        account: AccountId,
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<Vec<(ExecutionFillFact, OrderType)>> {
        crate::execution_client::reconciliation_ids(instruments.iter().map(|item| &item.manifest))?;
        self.validate_opening_orders()?;
        let mut assets = HashSet::new();
        let mut definitions = HashMap::new();

        for item in instruments {
            let mapping = &item.manifest.mapping;
            definitions.insert(mapping.instrument, item);
            if item.manifest.family != InstrumentFamily::Currency {
                continue;
            }
            let asset = crate::accounts::delivery_asset(item)?;
            anyhow::ensure!(assets.insert(asset), "ambiguous delivery wallet");
            let nominal =
                crate::live_instruments::money(&item.source["instrument"]["nominal"], asset)?;
            let nominal = i128::try_from(nominal).context("invalid delivery quote nominal")?;

            for execution in self
                .executions
                .iter_mut()
                .filter(|row| row.instrument_id == mapping.instrument)
            {
                // Limit evidence is per native unit. It was checked before
                // converting this disposable copy to exchange quotes.
                execution.opening = None;
                for trade in &mut execution.trades {
                    trade.price_nanos = trade
                        .price_nanos
                        .checked_mul(nominal)
                        .context("delivery quote overflow")?;
                    let price = Decimal::try_from_i128_with_scale(trade.price_nanos, 9)?;
                    anyhow::ensure!(
                        mapping.lot_size > 0
                            && trade.units % i64::from(mapping.lot_size) == 0
                            && item.min_price_increment > Decimal::ZERO
                            && price.checked_rem(item.min_price_increment) == Some(Decimal::ZERO),
                        "historical delivery trade outside quote or lot grid"
                    );
                }
            }
        }
        self.opening_facts(account, |execution| {
            let item = definitions
                .get(&execution.instrument_id)
                .context("missing historical instrument precision")?;
            execution.opening_precision(item)
        })
    }

    pub(crate) fn opening_execution_facts(
        &self,
        account: AccountId,
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<Vec<ExecutionFillFact>> {
        if self.contract_postings.is_some() {
            anyhow::ensure!(
                Environment::Production.account_id(&self.account)? == account
                    && self.transfers.is_some()
                    && instruments.iter().all(|item| matches!(
                        item.manifest.family,
                        InstrumentFamily::Future
                            | InstrumentFamily::Option
                            | InstrumentFamily::Share
                            | InstrumentFamily::Fund
                            | InstrumentFamily::Bond
                    ))
                    && instruments.iter().any(|item| {
                        matches!(
                            item.manifest.family,
                            InstrumentFamily::Future | InstrumentFamily::Option
                        ) && (self.executions.is_empty()
                            || self.executions.iter().any(|execution| {
                                item.manifest.mapping.instrument == execution.instrument_id
                            }))
                    }),
                "invalid contract opening inventory"
            );

            if self.executions.is_empty() {
                self.verify_transfer_opening()?;
                return Ok(Vec::new());
            }
            let facts = self.opening_facts(account, |execution| {
                let item = instruments
                    .iter()
                    .find(|item| item.manifest.mapping.instrument == execution.instrument_id)
                    .context("missing historical derivative")?;

                if !matches!(
                    item.manifest.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                ) {
                    return execution.opening_precision(item);
                }
                anyhow::ensure!(
                    execution.bond_cash.is_none(),
                    "bond cash on derivative fill"
                );
                Ok(OpeningPrecision::verified(item))
            })?;
            self.verify_contract_listings(instruments)?;
            self.verify_opening_income()?;
            let mut last = HashMap::new();
            let mut quantities = HashMap::<_, Decimal>::new();

            for (fact, _) in &facts {
                let prior = last.insert(fact.instrument_id, (fact.ts_event, fact.order_side));
                anyhow::ensure!(
                    prior.is_none_or(|(at, side)| at != fact.ts_event || side == fact.order_side),
                    "ambiguous simultaneous contract executions"
                );
                let quantity = quantities.entry(fact.instrument_id).or_default();
                let units = fact.last_qty.as_decimal();
                *quantity = match fact.order_side {
                    OrderSide::Buy => quantity.checked_add(units),
                    OrderSide::Sell => quantity.checked_sub(units),
                }
                .context("contract opening quantity overflow")?;
                anyhow::ensure!(
                    !quantity.is_sign_negative()
                        || instruments
                            .iter()
                            .any(
                                |item| item.manifest.mapping.instrument == fact.instrument_id
                                    && item.manifest.family == InstrumentFamily::Future
                            ),
                    "unsupported short option opening"
                );
            }
            quantities.retain(|_, units| !units.is_zero());
            anyhow::ensure!(
                quantities == self.positions,
                "contract opening quantities disagree"
            );
            return Ok(facts.into_iter().map(|(fact, _)| fact).collect());
        }

        if instruments
            .iter()
            .any(|item| item.manifest.family == InstrumentFamily::Currency)
        {
            return Ok(self
                .clone()
                .delivery_facts(account, instruments)?
                .into_iter()
                .map(|(fact, _)| fact)
                .collect());
        }
        let facts = self.opening_facts(account, |execution| {
            let item = instruments
                .iter()
                .find(|item| item.manifest.mapping.instrument == execution.instrument_id)
                .context("missing verified historical instrument")?;
            execution.opening_precision(item)
        })?;
        Ok(facts.into_iter().map(|(fact, _)| fact).collect())
    }

    /// Materialize account-scoped Nautilus positions using confirmed fills.
    ///
    /// Position objects include the original broker trade IDs, event times,
    /// order identity and actual commission. They are staged in memory.
    ///
    /// # Errors
    /// Returns an error if any required evidence is missing, including complete order evidence,
    /// native RUB instrument definitions, and exact representations of all prices, quantities and
    /// commissions.
    pub fn native_positions(
        &self,
        trader_id: TraderId,
        instruments: &HashMap<InstrumentId, InstrumentAny>,
    ) -> anyhow::Result<Vec<Position>> {
        let account_id = AccountId::new_checked(format!("TBANK_SANDBOX-{}", self.account))?;
        self.native_positions_for_account(account_id, trader_id, instruments)
    }

    pub(crate) fn native_positions_for_account(
        &self,
        account_id: AccountId,
        trader_id: TraderId,
        instruments: &HashMap<InstrumentId, InstrumentAny>,
    ) -> anyhow::Result<Vec<Position>> {
        let facts = self.native_opening_facts(account_id, instruments, None)?;
        self.materialize_positions(account_id, trader_id, instruments, facts)
    }

    pub(crate) fn spot_execution_snapshot(
        &self,
        account_id: AccountId,
        trader_id: TraderId,
        instruments: &HashMap<InstrumentId, InstrumentAny>,
        coverage: Option<&BrokerReportCoverage>,
    ) -> anyhow::Result<(Vec<FillReport>, Vec<Position>)> {
        let (facts, positions) =
            self.spot_recovery_facts(account_id, trader_id, instruments, coverage)?;
        let fills = facts
            .into_iter()
            .map(ExecutionFillFact::into_final_report)
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok((fills, Self::position_cycles(positions)?))
    }

    pub(crate) fn spot_recovery_facts(
        &self,
        account_id: AccountId,
        trader_id: TraderId,
        instruments: &HashMap<InstrumentId, InstrumentAny>,
        coverage: Option<&BrokerReportCoverage>,
    ) -> anyhow::Result<(Vec<ExecutionFillFact>, Vec<Position>)> {
        anyhow::ensure!(self.contract_postings.is_none(), "expected spot history");

        if let Some(coverage) = coverage {
            coverage.require_complete()?;
            anyhow::ensure!(
                Environment::Production.account_id(&self.account)? == account_id,
                "reported execution account mismatch"
            );
        }
        let facts = self.native_opening_facts(account_id, instruments, coverage)?;
        let opening = facts.iter().map(|(fact, _)| fact.clone()).collect();
        let positions = self.materialize_positions(account_id, trader_id, instruments, facts)?;
        Ok((opening, positions))
    }

    fn native_opening_facts(
        &self,
        account_id: AccountId,
        instruments: &HashMap<InstrumentId, InstrumentAny>,
        coverage: Option<&BrokerReportCoverage>,
    ) -> anyhow::Result<Vec<(ExecutionFillFact, OrderType)>> {
        anyhow::ensure!(
            self.contract_postings.is_none()
                || Environment::Production.account_id(&self.account)? == account_id,
            "contract opening account environment mismatch"
        );
        let facts = self.opening_facts_with_reports(account_id, coverage, |execution| {
            let id = execution.instrument_id;
            let instrument = instruments
                .get(&id)
                .context("native historical instrument missing")?;
            let currency = instrument.quote_currency();
            anyhow::ensure!(
                instrument.id() == id
                    && match instrument {
                        InstrumentAny::FuturesContract(_) | InstrumentAny::OptionContract(_) =>
                            self.contract_postings.is_some() && execution.bond_cash.is_none(),
                        InstrumentAny::Equity(_) => execution.bond_cash.is_none(),
                        InstrumentAny::Bond(_) => execution.bond_cash.is_some(),
                        _ => false,
                    }
                    && currency.code.as_str() == "RUB",
                "invalid native historical instrument definition"
            );
            Ok(OpeningPrecision {
                size: instrument.size_precision(),
                price: instrument.price_precision(),
                contract: if matches!(
                    instrument,
                    InstrumentAny::FuturesContract(_) | InstrumentAny::OptionContract(_)
                ) {
                    Some(ContractGrid {
                        tick: instrument.price_increment().as_decimal(),
                        lot: instrument
                            .lot_size()
                            .context("missing opening contract lot")?
                            .as_decimal(),
                        future: matches!(instrument, InstrumentAny::FuturesContract(_)),
                    })
                } else {
                    None
                },
            })
        })?;

        for execution in &self.executions {
            if let Some(contract) = &execution.contract {
                contract.verify_native(&instruments[&execution.instrument_id])?;
            }
        }
        Ok(facts)
    }

    fn materialize_positions(
        &self,
        account_id: AccountId,
        trader_id: TraderId,
        instruments: &HashMap<InstrumentId, InstrumentAny>,
        facts: Vec<(ExecutionFillFact, OrderType)>,
    ) -> anyhow::Result<Vec<Position>> {
        let strategy_id = StrategyId::from("EXTERNAL");
        let mut positions = HashMap::<InstrumentId, Position>::new();

        for (fact, order_type) in facts {
            let id = fact.instrument_id;
            let instrument = instruments
                .get(&id)
                .context("native historical instrument missing")?;
            let units = fact.last_qty.as_decimal();
            let FillCommission::Final(fee) = fact.commission else {
                anyhow::bail!("missing opening commission");
            };
            let mut digest = Sha256::new();
            for component in [
                account_id.as_str(),
                fact.venue_order_id.as_str(),
                fact.trade_id.as_str(),
            ] {
                digest.update(u64::try_from(component.len())?.to_be_bytes());
                digest.update(component.as_bytes());
            }
            let event_id = UUID4::from_bytes(digest.finalize()[..16].try_into()?);
            let fill = OrderFilled::new(
                trader_id,
                strategy_id,
                id,
                fact.client_order_id
                    .context("missing opening client order ID")?,
                fact.venue_order_id,
                account_id,
                fact.trade_id,
                fact.order_side,
                order_type,
                fact.last_qty,
                fact.last_px,
                fee.currency,
                LiquiditySide::NoLiquiditySide,
                event_id,
                fact.ts_event,
                fact.ts_event,
                true,
                Some(external_netting_position_id(id, account_id)),
                Some(fee),
                None,
                None,
            );

            let futures = self.contract_postings.is_some()
                && matches!(instrument, InstrumentAny::FuturesContract(_));

            if let Some(position) = positions.get_mut(&id) {
                anyhow::ensure!(
                    futures || fact.order_side == OrderSide::Buy || position.signed_qty >= units,
                    "historical position would become short"
                );
                position.try_apply(&fill)?;
            } else {
                anyhow::ensure!(
                    futures || fact.order_side == OrderSide::Buy,
                    "historical sell has no opening position"
                );
                let position = if matches!(instrument, InstrumentAny::Bond(_)) {
                    Position::from_reported_bond_fill(instrument, fill)?
                } else {
                    Position::new_checked(instrument, fill)?
                };
                positions.insert(id, position);
            }
        }

        for credit in self
            .bond_principal
            .iter()
            .filter(|row| row.nominal_after.is_zero())
        {
            let position = positions
                .get_mut(&credit.instrument_id)
                .context("missing redeemed bond position")?;
            anyhow::ensure!(
                matches!(
                    instruments.get(&credit.instrument_id),
                    Some(InstrumentAny::Bond(_))
                ) && position.signed_qty == Decimal::from(credit.units)
                    && credit.amount_nanos > 0
                    && credit.nominal_before.checked_mul(position.signed_qty)
                        == Some(Decimal::try_from_i128_with_scale(credit.amount_nanos, 9)?),
                "bond redemption disagrees with native position"
            );
            position.apply_instrument_close(InstrumentClose::new(
                credit.instrument_id,
                Price::from("100"),
                InstrumentCloseType::ContractExpired,
                credit.at,
                credit.at,
            ))?;
        }
        let retained: HashMap<_, _> = positions
            .values()
            .filter(|position| !position.signed_qty.is_zero())
            .map(|position| (position.instrument_id, position.signed_qty))
            .collect();
        anyhow::ensure!(
            retained == self.positions,
            "native position replay disagrees with broker history"
        );
        let mut result: Vec<_> = positions.into_values().collect();
        result.sort_unstable_by_key(|position| position.instrument_id);
        Ok(result)
    }
}

#[derive(Deserialize)]
struct Money {
    currency: String,
    #[serde(flatten)]
    value: Quotation,
}

impl Money {
    fn rub_nanos(&self, allow_unspecified_zero: bool) -> anyhow::Result<i128> {
        let amount = self.value.decimal()?.mantissa();
        anyhow::ensure!(
            self.currency.eq_ignore_ascii_case("rub")
                || (allow_unspecified_zero && self.currency.is_empty() && amount == 0),
            "unsupported history currency"
        );
        Ok(amount)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Operation {
    id: String,
    broker_account_id: String,
    date: Timestamp,
    #[serde(rename = "type")]
    kind: String,
    state: String,
    payment: Money,
    commission: Option<Money>,
    accrued_int: Option<Money>,
    instrument_uid: Option<String>,
    position_uid: Option<String>,
    parent_operation_id: Option<String>,
    quantity: Option<Value>,
    quantity_done: Option<Value>,
    quantity_rest: Option<Value>,
    trades_info: Option<Trades>,
}

#[derive(Deserialize)]
struct Trades {
    trades: Vec<Trade>,
}

#[derive(Deserialize)]
struct Trade {
    num: String,
    date: Timestamp,
    quantity: Value,
    price: Money,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderState {
    order_id: String,
    order_request_id: String,
    order_type: String,
    order_date: Timestamp,
    instrument_uid: String,
    direction: String,
    execution_report_status: String,
    lots_executed: Value,
    lots_requested: Value,
    executed_order_price: Money,
    executed_commission: Money,
    stages: Option<Vec<OrderStage>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderStage {
    trade_id: TradeId,
    quantity: Value,
    price: Money,
    execution_time: Timestamp,
}

impl OrderState {
    fn checked_totals(
        &self,
        execution: &HistoricalSpotExecution,
        notional: i128,
    ) -> anyhow::Result<(i64, i64)> {
        let lots = integer(&self.lots_executed)?;
        let requested = integer(&self.lots_requested)?;
        let price = self.executed_order_price.rub_nanos(false)?;
        let amount_matches = if let Some(bond) = execution.bond_cash {
            price == bond.clean_nanos || price == bond.dirty()?
        } else {
            price == notional
        };
        anyhow::ensure!(
            lots > 0
                && requested >= lots
                && (self.execution_report_status != "EXECUTION_REPORT_STATUS_FILL"
                    || lots == requested)
                && (self.execution_report_status != "EXECUTION_REPORT_STATUS_PARTIALLYFILL"
                    || lots < requested)
                && amount_matches
                && self.executed_commission.rub_nanos(true)? == execution.commission_nanos,
            "historical operation disagrees with broker order totals"
        );
        Ok((lots, requested))
    }
}

pub(crate) fn verify_order(
    execution: &HistoricalSpotExecution,
    verified: &VerifiedInstrument,
    raw: Value,
    production: bool,
    retained_active: bool,
) -> anyhow::Result<HistoricalSpotOrder> {
    verify_order_totals(
        execution,
        verified,
        raw,
        production,
        retained_active,
        None,
        None,
    )
}

pub(crate) fn verify_reported_order(
    execution: &HistoricalSpotExecution,
    verified: &VerifiedInstrument,
    raw: Value,
    quotes: ReportedBondQuotes<'_>,
) -> anyhow::Result<HistoricalSpotOrder> {
    verify_order_totals(execution, verified, raw, true, false, None, Some(quotes))
}

fn verify_order_totals(
    execution: &HistoricalSpotExecution,
    verified: &VerifiedInstrument,
    raw: Value,
    production: bool,
    retained_active: bool,
    contracts: Option<&TermsBook>,
    quotes: Option<ReportedBondQuotes<'_>>,
) -> anyhow::Result<HistoricalSpotOrder> {
    if production
        && verified.manifest.family == InstrumentFamily::Fund
        && execution.commission_nanos == 0
    {
        crate::reports::verify_production_fund_commission_waiver(&raw)?;
    }
    let contract_fok = contracts.is_some() && raw["timeInForce"] == "TIME_IN_FORCE_FILL_OR_KILL";
    anyhow::ensure!(
        execution.instrument_id == verified.manifest.mapping.instrument,
        "historical order and execution refer to different listings"
    );
    crate::accounts::ListingEvidence::deserialize(&raw)?.check(verified)?;
    let order: OrderState = serde_json::from_value(raw)?;
    let direction = match execution.side {
        OrderSide::Buy => "ORDER_DIRECTION_BUY",
        OrderSide::Sell => "ORDER_DIRECTION_SELL",
    };
    anyhow::ensure!(
        order.order_id == execution.operation_id
            && !order.order_request_id.is_empty()
            && order.instrument_uid == verified.manifest.mapping.uid
            && order.direction == direction
            && (matches!(
                order.execution_report_status.as_str(),
                "EXECUTION_REPORT_STATUS_FILL" | "EXECUTION_REPORT_STATUS_CANCELLED"
            ) || retained_active
                && order.execution_report_status == "EXECUTION_REPORT_STATUS_PARTIALLYFILL"),
        "historical order identity or authenticated state mismatch"
    );
    let placed_at = try_datetime_to_unix_nanos(order.order_date)?;
    let mut executed_units = 0_i64;
    let mut notional = 0_i128;

    for trade in &execution.trades {
        anyhow::ensure!(
            trade.at >= placed_at
                || crate::orders::operation_trade_time_matches(trade.at, placed_at, production),
            "historical trade precedes order"
        );
        executed_units = executed_units
            .checked_add(trade.units)
            .context("order unit overflow")?;
        let amount = if let Some(book) = contracts {
            contract_amount(
                verified,
                book,
                trade.at,
                trade.price_nanos,
                trade.units,
                production,
            )?
        } else {
            i128::from(trade.units)
                .checked_mul(trade.price_nanos)
                .context("order notional overflow")?
        };
        notional = notional
            .checked_add(amount)
            .context("order notional overflow")?;
    }
    let (lots, requested) = order.checked_totals(execution, notional)?;
    anyhow::ensure!(
        (!contract_fok || lots == requested)
            && (contracts.is_none()
                || order.execution_report_status != "EXECUTION_REPORT_STATUS_CANCELLED"
                || lots < requested)
            && lots.checked_mul(i64::from(verified.manifest.mapping.lot_size))
                == Some(executed_units),
        "historical operation disagrees with broker order totals"
    );

    if production
        || contracts.is_some() && order.stages.as_ref().is_some_and(|rows| !rows.is_empty())
    {
        let stages = order
            .stages
            .context("production historical order stages missing")?;
        anyhow::ensure!(
            stages.len() == execution.trades.len(),
            "historical order stages are incomplete"
        );
        let mut matched = HashSet::new();

        for stage in stages {
            let trade = execution
                .trades
                .iter()
                .find(|trade| trade.id == stage.trade_id)
                .context("unexpected historical order stage")?;
            let stage_price = if verified.manifest.family == InstrumentFamily::Future {
                anyhow::ensure!(
                    stage.price.currency.eq_ignore_ascii_case("pt."),
                    "missing futures stage points"
                );
                stage.price.value.decimal()?.mantissa()
            } else if execution.bond_cash.is_some() {
                if stage.price.currency.eq_ignore_ascii_case("pt.") {
                    stage.price.value.decimal()?.mantissa()
                } else if verified.requires_reported_bond_quote() {
                    let amount = stage
                        .price
                        .rub_nanos(false)?
                        .checked_mul(i128::from(trade.units))
                        .context("reported order stage amount overflow")?;
                    quotes
                        .context("missing reported order stage reports")?
                        .reported_quote(verified, trade.id, trade.units, amount)?
                } else {
                    clean_bond_quote(
                        stage.price.rub_nanos(false)?,
                        verified.production_bond_history_nominal()?,
                    )?
                }
            } else {
                stage.price.rub_nanos(false)?
            };
            anyhow::ensure!(
                matched.insert(stage.trade_id)
                    && integer(&stage.quantity)?
                        .checked_mul(i64::from(verified.manifest.mapping.lot_size))
                        == Some(trade.units)
                    && stage_price == trade.price_nanos
                    && crate::orders::operation_trade_time_matches(
                        trade.at,
                        try_datetime_to_unix_nanos(stage.execution_time)?,
                        production
                    ),
                "historical order stage disagrees with broker operation"
            );
        }
    }
    let order_type = match order.order_type.as_str() {
        "ORDER_TYPE_MARKET" => OrderType::Market,
        "ORDER_TYPE_LIMIT" => OrderType::Limit,
        _ => anyhow::bail!("unsupported historical order type"),
    };
    Ok(HistoricalSpotOrder {
        venue_order_id: VenueOrderId::new_checked(order.order_id)?,
        request_id: order.order_request_id,
        order_type,
        placed_at,
    })
}

pub(crate) fn opening_order_report(
    account: AccountId,
    execution: &HistoricalSpotExecution,
    order: &HistoricalSpotOrder,
    verified: &VerifiedInstrument,
    state: &Value,
    requested_units: i64,
    observed_at: UnixNanos,
) -> anyhow::Result<OrderStatusReport> {
    let mut terms = OpeningTerms::new(verified, requested_units);
    terms.confirm(execution, order, verified, state)?;
    terms.report(account, execution, order, verified, observed_at)
}

pub(crate) fn replay(
    account: &str,
    opened_at: UnixNanos,
    as_of: UnixNanos,
    operations: Vec<Value>,
    inventory: &AccountObservation,
    instruments: &[VerifiedInstrument],
) -> anyhow::Result<ReconciledSpotHistory> {
    replay_spot_history(
        account,
        opened_at,
        as_of,
        operations,
        inventory,
        instruments,
        ReplayScope::Spot,
    )
}

/// Reconciled production cash and signed native units immediately before a Moscow day.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProductionCashOpening {
    pub day_start_secs: u64,
    pub cash_rub_nanos: i128,
    pub holdings: HashMap<InstrumentId, i64>,
}

impl ProductionCashOpening {
    /// A cash balance alone establishes equity only without carried securities.
    #[must_use]
    pub fn equity_rub_nanos(&self) -> Option<i128> {
        self.holdings.is_empty().then_some(self.cash_rub_nanos)
    }
}

// The caller must reconcile the full history against this same inventory before
// publishing the prefix. Replay also checks that fees and trades stay together.
pub(crate) fn cash_opening(
    opened_at: UnixNanos,
    cut: UnixNanos,
    operations: &[Value],
    inventory: &AccountObservation,
    instruments: &[VerifiedInstrument],
) -> anyhow::Result<ProductionCashOpening> {
    cash_opening_with_quotes(opened_at, cut, operations, inventory, instruments, None)
}

fn operations_through(operations: &[Value], through: UnixNanos) -> anyhow::Result<Vec<Value>> {
    let mut prefix = Vec::new();

    for raw in operations {
        let operation = Operation::deserialize(raw)?;
        let prior = try_datetime_to_unix_nanos(operation.date)? <= through;

        if let Some(rows) = operation.trades_info {
            for trade in rows.trades {
                anyhow::ensure!(
                    (try_datetime_to_unix_nanos(trade.date)? <= through) == prior,
                    "historical trade and operation straddle the history cutoff"
                );
            }
        }

        if prior {
            prefix.push(raw.clone());
        }
    }
    Ok(prefix)
}

pub(crate) fn cash_opening_with_quotes(
    opened_at: UnixNanos,
    cut: UnixNanos,
    operations: &[Value],
    inventory: &AccountObservation,
    instruments: &[VerifiedInstrument],
    quotes: Option<ReportedBondQuotes<'_>>,
) -> anyhow::Result<ProductionCashOpening> {
    let seconds = cut.as_u64() / 1_000_000_000;
    let day_start_secs = seconds
        .checked_sub((seconds + 3 * 3600) % 86_400)
        .context("Moscow day before Unix epoch")?;
    let midnight = UnixNanos::from(day_start_secs * 1_000_000_000);
    anyhow::ensure!(
        opened_at < midnight,
        "account did not exist before Moscow midnight"
    );

    for window in [inventory.positions_window, inventory.portfolio_window] {
        anyhow::ensure!(
            cut <= window.started_at
                && window.started_at <= window.received_at
                && window.received_at.as_u64() / 1_000_000_000 < day_start_secs + 86_400,
            "cash history observation crosses Moscow midnight"
        );
    }
    let through = UnixNanos::from(midnight.as_u64() - 1);
    let prefix = operations_through(operations, through)?;
    let opening = spot_ledger(
        &inventory.account,
        opened_at,
        through,
        prefix,
        instruments,
        quotes.map_or(ReplayScope::Production, ReplayScope::Reported),
    )?;
    let holdings = opening
        .positions
        .into_iter()
        .map(|(id, units)| {
            let units = i64::try_from(units).context("invalid opening units")?;
            Ok((id, units))
        })
        .collect::<anyhow::Result<_>>()?;
    Ok(ProductionCashOpening {
        day_start_secs,
        cash_rub_nanos: opening.cash_nanos,
        holdings,
    })
}

pub(crate) fn replay_production(
    account: &str,
    opened_at: UnixNanos,
    as_of: UnixNanos,
    operations: Vec<Value>,
    inventory: &AccountObservation,
    instruments: &[VerifiedInstrument],
) -> anyhow::Result<ReconciledSpotHistory> {
    replay_spot_history(
        account,
        opened_at,
        as_of,
        operations,
        inventory,
        instruments,
        ReplayScope::Production,
    )
}

pub(crate) fn replay_reported_production(
    opened_at: UnixNanos,
    as_of: UnixNanos,
    operations: Vec<Value>,
    inventory: &AccountObservation,
    instruments: &[VerifiedInstrument],
    quotes: ReportedBondQuotes<'_>,
) -> anyhow::Result<ReconciledSpotHistory> {
    replay_spot_history(
        &inventory.account,
        opened_at,
        as_of,
        operations,
        inventory,
        instruments,
        ReplayScope::Reported(quotes),
    )
}

#[derive(Clone, Copy)]
enum ReplayScope<'a> {
    Derivatives(&'a TermsBook, Environment),
    Spot,
    Production,
    Reported(ReportedBondQuotes<'a>),
    Delivery(AccountId, Environment),
}

pub(crate) fn replay_delivery(
    id: AccountId,
    environment: Environment,
    opened_at: UnixNanos,
    as_of: UnixNanos,
    operations: Vec<Value>,
    inventory: &AccountObservation,
    instruments: &[VerifiedInstrument],
) -> anyhow::Result<ReconciledSpotHistory> {
    replay_spot_history(
        id.get_issuers_id(),
        opened_at,
        as_of,
        operations,
        inventory,
        instruments,
        ReplayScope::Delivery(id, environment),
    )
}

fn contract_amount(
    item: &VerifiedInstrument,
    book: &TermsBook,
    at: UnixNanos,
    price: i128,
    units: i64,
    production: bool,
) -> anyhow::Result<i128> {
    let manifest = &item.manifest;
    anyhow::ensure!(
        price > 0 || manifest.family == InstrumentFamily::Future,
        "invalid option premium"
    );
    let mapping = &manifest.mapping;
    let terms = book.resolve(mapping.instrument, at, at)?;
    let last = crate::lifecycle::timestamp(&item.source["instrument"]["lastTradeDate"])?;
    anyhow::ensure!(at <= last, "execution after final trading session");
    anyhow::ensure!(
        terms.id == item.terms_id
            && terms.money.currency == Currency::RUB()
            && terms.money.lot_size == Decimal::from(mapping.lot_size)
            && terms.money.price_increment == item.min_price_increment
            && mapping.lot_size > 0
            && units % i64::from(mapping.lot_size) == 0
            && manifest
                .expected_activation
                .is_some_and(|start| start <= at)
            && manifest.expected_expiry.is_some_and(|end| at <= end)
            && matches!(
                (manifest.family, terms.money.quotation),
                (InstrumentFamily::Future, QuoteConvention::Points { .. })
                    | (InstrumentFamily::Option, QuoteConvention::CurrencyPerUnit)
            ),
        "unverified historical contract terms or lot"
    );
    let money = if production && manifest.family == InstrumentFamily::Option {
        crate::provider::premium_terms(manifest, terms.money)?
    } else {
        terms.money
    };
    Ok(money
        .consideration(
            Decimal::try_from_i128_with_scale(price, 9)?,
            Decimal::from(units),
            QuantityUnit::Native,
        )?
        .amount_nanos)
}

pub(crate) struct ContractHistory<'a> {
    pub environment: Environment,
    pub account: AccountId,
    pub opened: UnixNanos,
    pub instruments: &'a [VerifiedInstrument],
    pub book: &'a TermsBook,
}

impl ContractHistory<'_> {
    // Standalone fill queries have no retained positions to settle. Reconcile
    // the final wallet and custody separately from the original executions.
    pub(crate) fn replay_fill_history(
        &self,
        at: UnixNanos,
        operations: &BTreeMap<String, Value>,
    ) -> anyhow::Result<ReconciledSpotHistory> {
        let (expirations, other): (Vec<_>, Vec<_>) = operations
            .iter()
            .partition(|(_, row)| row["type"] == "OPERATION_TYPE_OPTION_EXPIRATION");
        let mut history =
            self.replay(at, other.into_iter().map(|(_, row)| row.clone()).collect())?;

        for (operation, row) in expirations {
            let item = self
                .instruments
                .iter()
                .find(|item| {
                    item.manifest.family == InstrumentFamily::Option
                        && row["instrumentUid"] == item.manifest.mapping.uid
                })
                .context("unverified option expiration")?;
            let manifest = &item.manifest;
            let id = manifest.mapping.instrument;
            anyhow::ensure!(
                !operation.trim().is_empty()
                    && row["id"] == *operation
                    && row["positionUid"] == manifest.position_uid
                    && row
                        .get("ticker")
                        .is_none_or(|v| v == "" || *v == manifest.ticker)
                    && row
                        .get("classCode")
                        .is_none_or(|v| v == "" || *v == manifest.class_code)
                    && row
                        .get("commission")
                        .map(|v| Money::deserialize(v)?.rub_nanos(true))
                        .transpose()?
                        .unwrap_or_default()
                        == 0
                    && row
                        .get("instrumentType")
                        .is_none_or(|kind| kind == "option")
                    && row.get("tradesInfo").is_none()
                    && row
                        .get("childOperations")
                        .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty)),
                "ambiguous historical option expiration"
            );
            let last = history
                .executions
                .iter()
                .filter(|execution| execution.instrument_id == id)
                .flat_map(|execution| execution.trades.iter().map(|trade| trade.at))
                .max();
            let posting =
                crate::lifecycle::posting(item, row, &history.account, self.opened, at, last)?;
            let delivery = posting.delivery.context("missing option delivery")?;
            anyhow::ensure!(
                history.positions.remove(&id) == Some(delivery.signed_qty),
                "expiration does not match the outstanding long option"
            );
            history.cash_nanos = history
                .cash_nanos
                .checked_add(posting.amount_nanos)
                .context("option payment overflow")?;
            history
                .contract_postings
                .as_mut()
                .context("missing contract ledger")?
                .insert(operation.to_owned(), posting.evidence);
        }
        Ok(history)
    }

    pub(crate) fn replay(
        &self,
        at: UnixNanos,
        rows: Vec<Value>,
    ) -> anyhow::Result<ReconciledSpotHistory> {
        let production = self.environment == Environment::Production;
        anyhow::ensure!(
            self.environment.account_id(self.account.get_issuers_id())? == self.account
                && self.instruments.iter().any(|v| matches!(
                    v.manifest.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                ))
                && self.instruments.iter().all(|v| match v.manifest.family {
                    InstrumentFamily::Future | InstrumentFamily::Option => true,
                    InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond =>
                        production,
                    _ => false,
                }),
            "invalid contract history scope"
        );
        spot_ledger(
            self.account.get_issuers_id(),
            self.opened,
            at,
            rows,
            self.instruments,
            ReplayScope::Derivatives(self.book, self.environment),
        )
    }

    pub(crate) fn listing(
        &self,
        execution: &HistoricalSpotExecution,
    ) -> anyhow::Result<&VerifiedInstrument> {
        self.instruments
            .iter()
            .find(|item| item.manifest.mapping.instrument == execution.instrument_id)
            .context("missing historical derivative")
    }

    pub(crate) fn verify(
        &self,
        execution: &HistoricalSpotExecution,
        row: &Value,
        raw: Value,
    ) -> anyhow::Result<HistoricalSpotOrder> {
        self.verify_contract_order(execution, row, raw, false)
    }

    pub(crate) fn verify_partial(
        &self,
        execution: &mut HistoricalSpotExecution,
        row: &Value,
        raw: &Value,
        local: &crate::orders::PreparedOrder,
    ) -> anyhow::Result<HistoricalSpotOrder> {
        let item = self.listing(execution)?;
        anyhow::ensure!(
            self.environment == Environment::Production
                && raw["executionReportStatus"] == "EXECUTION_REPORT_STATUS_PARTIALLYFILL"
                && raw["timeInForce"] == "TIME_IN_FORCE_DAY"
                && raw["orderRequestId"] == local.request_id().as_str()
                && raw.get("accountId").is_none_or(|id| id == local.account())
                && raw
                    .get("priceType")
                    .is_none_or(|kind| kind == &local.query_body()["priceType"])
                && local.account() == self.account.get_issuers_id()
                && local.instruction() == crate::orders::OrderInstruction::LimitDay
                && local.matches_listing(item)
                && execution.contract.is_some(),
            "partial contract state differs from local DAY purchase"
        );
        let at = local.prepared_at();
        local.verify_class_limit(raw, self.book.resolve(local.instrument(), at, at)?)?;
        let broker = self.verify_contract_order(execution, row, raw.clone(), true)?;
        let mut terms = execution
            .opening
            .clone()
            .context("missing contract terms")?;
        terms.confirm_state(execution, &broker, item, raw, true, None)?;
        execution.opening = Some(terms);
        Ok(broker)
    }

    fn verify_contract_order(
        &self,
        execution: &HistoricalSpotExecution,
        row: &Value,
        raw: Value,
        partial: bool,
    ) -> anyhow::Result<HistoricalSpotOrder> {
        let item = self.listing(execution)?;

        let contract = matches!(
            item.manifest.family,
            InstrumentFamily::Future | InstrumentFamily::Option
        );
        anyhow::ensure!(
            row["id"] == execution.operation_id
                && integer(&raw["lotsRequested"])?
                    .checked_mul(i64::from(item.manifest.mapping.lot_size))
                    == Some(integer(&row["quantity"])?),
            "historical requested quantity mismatch"
        );
        let placed = verify_order_totals(
            execution,
            item,
            raw,
            self.environment == Environment::Production,
            partial,
            contract.then_some(self.book),
            None,
        )?;
        anyhow::ensure!(
            placed.placed_at >= self.opened,
            "order predates account opening"
        );
        Ok(placed)
    }

    pub(crate) fn order_report(
        &self,
        execution: &HistoricalSpotExecution,
        order: &HistoricalSpotOrder,
        row: &Value,
        state: &Value,
        observed_at: UnixNanos,
    ) -> anyhow::Result<OrderStatusReport> {
        let item = self.listing(execution)?;
        let units = integer(&row["quantity"])?;
        opening_order_report(
            self.account,
            execution,
            order,
            item,
            state,
            units,
            observed_at,
        )
    }

    pub(crate) fn reports(
        &self,
        history: &ReconciledSpotHistory,
    ) -> anyhow::Result<Vec<FillReport>> {
        let facts = history.opening_facts(self.account, |execution| {
            Ok(OpeningPrecision::verified(self.listing(execution)?))
        })?;
        history.verify_contract_listings(self.instruments)?;
        facts
            .into_iter()
            .map(|(fact, _)| fact.into_final_report())
            .collect()
    }
}

pub(crate) fn clean_bond_quote(cash_nanos: i128, nominal: Decimal) -> anyhow::Result<i128> {
    let mut quote = Decimal::try_from_i128_with_scale(cash_nanos, 9)?
        .checked_mul(Decimal::from(100))
        .and_then(|value| value.checked_div(nominal))
        .context("historical bond quote conversion failed")?;
    let exact = quote;
    quote.rescale(9);
    anyhow::ensure!(
        quote == exact && quote.scale() == 9,
        "inexact historical bond quote"
    );
    Ok(quote.mantissa())
}

fn replay_spot_history(
    account: &str,
    opened_at: UnixNanos,
    as_of: UnixNanos,
    operations: Vec<Value>,
    inventory: &AccountObservation,
    instruments: &[VerifiedInstrument],
    scope: ReplayScope<'_>,
) -> anyhow::Result<ReconciledSpotHistory> {
    anyhow::ensure!(
        inventory.account == account,
        "history inventory account mismatch"
    );
    let history = spot_ledger(account, opened_at, as_of, operations, instruments, scope)?;
    if let ReplayScope::Delivery(id, _) = scope {
        let (balances, reports) = inventory.delivery_snapshot(id, instruments)?;
        let observed: HashMap<_, _> = reports
            .into_iter()
            .filter(|row| !row.signed_decimal_qty.is_zero())
            .map(|row| (row.instrument_id, row.signed_decimal_qty))
            .collect();
        anyhow::ensure!(
            history.positions == observed
                && balances[0].total.as_decimal()
                    == Decimal::try_from_i128_with_scale(history.cash_nanos, 9)?,
            "delivery history differs from custody or settlement cash"
        );
    } else {
        inventory.verify_positions(&history.positions)?;
        inventory.recovery_cash_balance(history.cash_nanos)?;
    }
    Ok(history)
}

// A class account may have changed since the first broker cut. Rebuild the
// prefix independently of local orders, then verify the combined wallet
// against the current inventory in ClassScope::reconcile.
pub(crate) fn verify_delivery_prefix(
    baseline: &ReconciledSpotHistory,
    account: AccountId,
    operations: Vec<Value>,
    instruments: &[VerifiedInstrument],
) -> anyhow::Result<()> {
    anyhow::ensure!(
        !instruments.is_empty()
            && instruments
                .iter()
                .all(|item| item.manifest.family == InstrumentFamily::Currency),
        "expected delivery listing"
    );
    let replayed = spot_ledger(
        account.get_issuers_id(),
        baseline.opened_at,
        baseline.as_of,
        operations,
        instruments,
        ReplayScope::Delivery(account, Environment::Sandbox),
    )?;
    baseline.verify_replay(&replayed)
}

fn spot_ledger(
    account: &str,
    opened_at: UnixNanos,
    as_of: UnixNanos,
    operations: Vec<Value>,
    instruments: &[VerifiedInstrument],
    scope: ReplayScope<'_>,
) -> anyhow::Result<ReconciledSpotHistory> {
    let production = matches!(
        scope,
        ReplayScope::Production
            | ReplayScope::Reported(_)
            | ReplayScope::Delivery(_, Environment::Production)
            | ReplayScope::Derivatives(_, Environment::Production)
    );
    let delivery = matches!(scope, ReplayScope::Delivery(..));
    let contracts = match scope {
        ReplayScope::Derivatives(book, _) => Some(book),
        _ => None,
    };
    let securities = instruments.iter().any(|item| {
        matches!(
            item.manifest.family,
            InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
        )
    });
    let mut traded_contract = false;
    let mut margin = Vec::new();
    let mut operation_ids = HashSet::new();
    let mut trade_ids = HashSet::new();
    let mut fees = HashMap::new();
    let by_id: HashMap<_, _> = instruments
        .iter()
        .map(|v| (v.manifest.mapping.instrument, v))
        .collect();
    anyhow::ensure!(
        by_id.len() == instruments.len(),
        "duplicate history instrument ID"
    );
    let instrument_count = instruments.len();
    let instruments: HashMap<_, _> = instruments
        .iter()
        .map(|v| (v.manifest.mapping.uid.as_str(), v))
        .collect();
    anyhow::ensure!(
        instruments.len() == instrument_count,
        "duplicate history instrument UID"
    );
    let mut executions = Vec::new();
    let mut bond_coupons = Vec::new();
    let mut bond_principal = Vec::new();
    let mut dividends = Vec::new();
    let mut transfers = Vec::new();
    let mut cash_nanos = 0_i128;
    let mut positions = HashMap::<_, Decimal>::new();

    for raw in operations {
        let operation = Operation::deserialize(&raw)?;
        let at = try_datetime_to_unix_nanos(operation.date)?;
        anyhow::ensure!(
            !operation.id.is_empty()
                && operation_ids.insert(operation.id.clone())
                && operation.broker_account_id == account
                && operation.state == "OPERATION_STATE_EXECUTED"
                && (opened_at..=as_of).contains(&at),
            "invalid spot history operation identity or time"
        );
        let payment = operation.payment.rub_nanos(false)?;
        let trade = matches!(
            operation.kind.as_str(),
            "OPERATION_TYPE_BUY" | "OPERATION_TYPE_SELL"
        );
        // Settle each trade after resolving its instrument family below.
        if !trade {
            cash_nanos = cash_nanos
                .checked_add(payment)
                .context("history cash overflow")?;
        }
        let side = match operation.kind.as_str() {
            "OPERATION_TYPE_ACCRUING_VARMARGIN" | "OPERATION_TYPE_WRITING_OFF_VARMARGIN"
                if contracts.is_some() =>
            {
                margin.push(raw);
                continue;
            }
            "OPERATION_TYPE_INPUT" | "OPERATION_TYPE_OUTPUT" if production => {
                let deposit = operation.kind == "OPERATION_TYPE_INPUT";
                anyhow::ensure!(
                    !operation.id.trim().is_empty()
                        && !at.is_zero()
                        && if deposit { payment > 0 } else { payment < 0 },
                    "invalid production cash transfer"
                );
                transfers.push(CashTransferPosting {
                    operation_id: operation.id,
                    at,
                    amount_nanos: payment,
                });
                continue;
            }
            "OPERATION_TYPE_INPUT" => {
                anyhow::ensure!(payment > 0, "invalid cash deposit");
                continue;
            }
            "OPERATION_TYPE_DIVIDEND" | "OPERATION_TYPE_DIVIDEND_TAX"
                if production && (contracts.is_none() || securities) =>
            {
                let credit = operation.kind == "OPERATION_TYPE_DIVIDEND";
                anyhow::ensure!(
                    if credit { payment > 0 } else { payment < 0 },
                    "invalid dividend payment sign"
                );
                let issue = crate::accounts::income_instrument(&raw, &instruments)?;
                if let Some(issue) = issue {
                    anyhow::ensure!(
                        matches!(
                            issue.manifest.family,
                            InstrumentFamily::Share | InstrumentFamily::Fund
                        ),
                        "invalid dividend instrument or position"
                    );
                }
                dividends.push(DividendPosting {
                    operation_id: operation.id,
                    instrument_id: issue.map(|v| v.manifest.mapping.instrument),
                    at,
                    amount_nanos: payment,
                });
                continue;
            }
            "OPERATION_TYPE_BOND_REPAYMENT" | "OPERATION_TYPE_BOND_REPAYMENT_FULL" => {
                let ReplayScope::Reported(quotes) = scope else {
                    anyhow::bail!("principal repayment requires reported bond history");
                };
                let issue = crate::accounts::income_instrument(&raw, &instruments)?
                    .context("principal repayment requires a verified bond")?;
                bond_principal.push(BondPrincipalPosting::from_operation(
                    operation, issue, at, payment, quotes,
                )?);
                continue;
            }
            "OPERATION_TYPE_COUPON" if production => {
                let bond = crate::accounts::income_instrument(&raw, &instruments)?
                    .context("coupon requires a verified bond")?;
                anyhow::ensure!(
                    bond.manifest.family == InstrumentFamily::Bond && payment > 0,
                    "invalid broker coupon payment"
                );
                bond_coupons.push(BondCouponPosting {
                    operation_id: operation.id,
                    instrument_id: bond.manifest.mapping.instrument,
                    at,
                    amount_nanos: payment,
                });
                continue;
            }
            "OPERATION_TYPE_BROKER_FEE" => {
                let parent = operation
                    .parent_operation_id
                    .filter(|id| !id.is_empty())
                    .context("fee parent missing")?;
                let debit = (
                    payment,
                    crate::accounts::ListingEvidence::deserialize(&raw)?,
                    operation.id,
                );
                anyhow::ensure!(
                    payment < 0 && fees.insert(parent, debit).is_none(),
                    "invalid or duplicate history fee"
                );
                continue;
            }
            "OPERATION_TYPE_BUY" => OrderSide::Buy,
            "OPERATION_TYPE_SELL" => OrderSide::Sell,
            _ => anyhow::bail!("unsupported spot history operation type"),
        };
        let verified = instruments
            .get(operation.instrument_uid.as_deref().unwrap_or_default())
            .context("unverified historical trade instrument")?;
        crate::accounts::ListingEvidence::deserialize(&raw)?.check(verified)?;
        let contract = contracts.filter(|_| {
            matches!(
                verified.manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            )
        });
        traded_contract |= contract.is_some();
        let bond = verified.manifest.family == InstrumentFamily::Bond
            && (production || matches!(scope, ReplayScope::Spot));
        let reported = match scope {
            ReplayScope::Reported(quotes) if bond && verified.requires_reported_bond_quote() => {
                Some(quotes)
            }
            _ => None,
        };
        let bond_nominal = if bond && reported.is_none() {
            Some(verified.production_bond_history_nominal()?)
        } else {
            None
        };
        anyhow::ensure!(
            matches!(
                verified.manifest.family,
                InstrumentFamily::Share | InstrumentFamily::Fund
            ) || bond
                || delivery && verified.manifest.family == InstrumentFamily::Currency
                || contract.is_some(),
            "unsupported historical cash instrument"
        );
        anyhow::ensure!(
            operation.position_uid.as_deref() == Some(verified.manifest.position_uid.as_str()),
            "historical spot identity mismatch"
        );
        let mut trades = Vec::new();
        let mut units = 0_i64;
        let mut gross = 0_i128;

        for row in operation
            .trades_info
            .context("operation trades missing")?
            .trades
        {
            let id = TradeId::new_checked(row.num)?;
            let at = try_datetime_to_unix_nanos(row.date)?;
            let qty = integer(&row.quantity)?;
            let price = if verified.manifest.family == InstrumentFamily::Future {
                anyhow::ensure!(
                    row.price.currency.eq_ignore_ascii_case("pt."),
                    "missing futures point price"
                );
                row.price.value.decimal()?.mantissa()
            } else {
                row.price.rub_nanos(false)?
            };
            anyhow::ensure!(
                trade_ids.insert((verified.manifest.mapping.instrument, id))
                    && qty > 0
                    && (price > 0 || verified.manifest.family == InstrumentFamily::Future)
                    && (opened_at..=as_of).contains(&at),
                "invalid or duplicate historical trade"
            );
            units = units
                .checked_add(qty)
                .context("historical quantity overflow")?;
            let amount = if let Some(book) = contract {
                contract_amount(verified, book, at, price, qty, production)?
            } else {
                i128::from(qty)
                    .checked_mul(price)
                    .context("historical notional overflow")?
            };
            gross = gross
                .checked_add(amount)
                .context("historical notional overflow")?;
            trades.push(HistoricalSpotTrade {
                id,
                at,
                units: qty,
                price_nanos: if let Some(quotes) = reported {
                    verified.require_bond_window(at, at)?;
                    quotes.reported_quote(verified, id, qty, amount)?
                } else if let Some(nominal) = bond_nominal {
                    clean_bond_quote(price, nominal)?
                } else {
                    price
                },
            });
        }
        let done = integer(
            operation
                .quantity_done
                .as_ref()
                .context("filled quantity missing")?,
        )?;
        let requested = integer(
            operation
                .quantity
                .as_ref()
                .context("operation quantity missing")?,
        )?;
        let rest = operation
            .quantity_rest
            .as_ref()
            .map(integer)
            .transpose()?
            .unwrap_or_default();
        let sell = side == OrderSide::Sell;
        let bond_cash = if bond {
            Some(BondTradeCash {
                clean_nanos: gross,
                accrued_nanos: operation
                    .accrued_int
                    .context("historical bond accrued interest is missing")?
                    .rub_nanos(false)?,
            })
        } else {
            None
        };
        let consideration = match bond_cash {
            Some(cash) => cash.dirty()?,
            None => gross,
        };
        anyhow::ensure!(
            units > 0
                && units == done
                && rest >= 0
                && units.checked_add(rest) == Some(requested)
                && payment == if sell { consideration } else { -consideration },
            "historical trade totals disagree with broker operation"
        );

        // Futures notional verifies the order but never enters the cash wallet.
        if verified.manifest.family != InstrumentFamily::Future {
            cash_nanos = cash_nanos
                .checked_add(payment)
                .context("trade settlement overflow")?;
        }
        let aggregate_fee = match operation.commission {
            Some(commission) => commission.rub_nanos(true)?,
            // Replay verifies the cash ledger and matching debits. Production
            // then independently verifies the three explicit zero order fees.
            None if production && verified.manifest.family == InstrumentFamily::Fund => 0,
            None => anyhow::bail!("operation commission missing"),
        };
        anyhow::ensure!(aggregate_fee <= 0, "invalid historical commission sign");
        let instrument_id = verified.manifest.mapping.instrument;
        let position = positions.entry(instrument_id).or_default();
        *position = position
            .checked_add(Decimal::from(if sell { -units } else { units }))
            .context("historical position overflow")?;
        trades.sort_unstable_by_key(|trade| (trade.at, trade.id));
        executions.push(HistoricalSpotExecution {
            opening: Some(Box::new(OpeningTerms::new(verified, requested))),
            contract: if let Some(book) = contract.filter(|_| production) {
                Some(Box::new(ContractSettlement::capture(
                    verified,
                    book,
                    trades[0].at,
                    requested,
                    payment,
                )?))
            } else {
                None
            },
            operation_id: operation.id,
            instrument_id,
            side,
            commission_nanos: -aggregate_fee,
            trades,
            bond_cash,
        });
    }

    for execution in &mut executions {
        let payment = if let Some((payment, listing, fee_id)) = fees.remove(&execution.operation_id)
        {
            listing.check(by_id[&execution.instrument_id])?;
            if let Some(contract) = &mut execution.contract {
                contract.fee_id = Some(fee_id);
            }
            payment
        } else {
            0
        };
        anyhow::ensure!(
            payment == -execution.commission_nanos,
            "history fee disagrees with broker debit"
        );
    }
    anyhow::ensure!(fees.is_empty(), "historical fee has no matching execution");

    let mut postings = BTreeMap::new();

    for row in margin {
        let uid = row["instrumentUid"]
            .as_str()
            .context("missing margin identity")?;
        let future = instruments
            .values()
            .find(|item| {
                item.manifest.family == InstrumentFamily::Future
                    && (uid.is_empty() || item.manifest.mapping.uid == uid)
            })
            .context("unverified margin instrument")?;
        let first = executions
            .iter()
            .filter(|execution| {
                let item = &by_id[&execution.instrument_id].manifest;
                item.family == InstrumentFamily::Future
                    && (uid.is_empty() || item.mapping.uid == uid)
            })
            .flat_map(|execution| execution.trades.iter().map(|trade| trade.at))
            .min();
        let posting = crate::lifecycle::posting(future, &row, account, opened_at, as_of, first)?;
        let id = row["id"].as_str().context("missing margin operation ID")?;
        postings.insert(id.to_owned(), posting.evidence);
    }
    principal::reconcile(&mut bond_principal, &executions, &mut positions)?;
    positions.retain(|_, units| !units.is_zero());

    executions.sort_unstable_by(|a, b| a.operation_id.cmp(&b.operation_id));
    transfers.sort_unstable_by(|a, b| a.operation_id.cmp(&b.operation_id));
    dividends.sort_unstable_by(|a, b| a.operation_id.cmp(&b.operation_id));
    bond_coupons.sort_unstable_by(|a, b| a.operation_id.cmp(&b.operation_id));
    let contract_ledger = traded_contract
        || contracts.is_some() && (!securities || (production && executions.is_empty()));
    Ok(ReconciledSpotHistory {
        account: account.to_owned(),
        opened_at,
        as_of,
        cash_nanos,
        positions,
        executions,
        orders: HashMap::new(),
        bond_coupons,
        bond_principal,
        contract_postings: contract_ledger.then_some(postings),
        dividends,
        transfers: production.then_some(transfers),
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use nautilus_common::{
        cache::Cache,
        messages::execution::{GenerateOrderStatusReport, GenerateOrderStatusReports},
    };
    use nautilus_model::{
        financial::ExactMoney, identifiers::Symbol, instruments::Equity, orders::OrderAny,
        reports::ExecutionMassStatus, types::Currency,
    };
    use serde_json::json;

    use super::*;

    pub(crate) type GroupSnapshot = fn(
        &std::path::Path,
        &crate::class_recovery::ClassScope,
        &Cache,
        AccountState,
        ExecutionMassStatus,
    );

    fn check_interrupted_reduction(
        path: &std::path::Path,
        class: &crate::class_recovery::ClassScope,
        order: &OrderAny,
        terminal: bool,
    ) {
        use nautilus_common::{cache::netting_position_id, messages::execution::SubmitOrder};
        use nautilus_model::{
            identifiers::{ClientId, PositionId},
            orders::Order,
        };

        use crate::order_journal::OrderJournal;

        let dir = tempfile::tempdir().unwrap();
        let copy = dir.path().join("exit.jsonl");
        std::fs::copy(path, &copy).unwrap();
        let open =
            || OrderJournal::reopen_scoped(&copy, "account", Some(class.instrument())).unwrap();
        let journal = open();
        let original = std::fs::read(&copy).unwrap();
        let client = ClientId::from("TBANK");
        let target = netting_position_id(order.instrument_id(), order.strategy_id());
        let item = class.listing(order.instrument_id()).unwrap();
        let prepare = |target| {
            let cmd = SubmitOrder::from_order(
                order,
                order.trader_id(),
                Some(client),
                Some(target),
                UUID4::new(),
                order.ts_last(),
            );
            let mut cache = Cache::default();
            cache
                .add_order(order.clone(), Some(target), Some(client), false)
                .unwrap();
            (cache, cmd)
        };
        let (other, wrong) = prepare(PositionId::from("FOREIGN"));
        assert!(
            journal
                .retain_admission(&other, client, &wrong, item)
                .is_err()
        );
        assert_eq!(std::fs::read(&copy).unwrap(), original);
        let (cache, cmd) = prepare(target);
        let attempt = journal.retain_admission(&cache, client, &cmd, item);
        if !terminal {
            assert!(attempt.is_err());
            assert_eq!(std::fs::read(&copy).unwrap(), original);
            return;
        }
        attempt.unwrap();
        drop(journal);
        let pending = std::fs::read(&copy).unwrap();
        let journal = open();
        assert!(journal.production_contract_requests().is_err());
        assert!(
            journal
                .prepare_contract_recovery(
                    ClientId::from("OTHER"),
                    order.trader_id(),
                    class.instruments()
                )
                .is_err()
        );
        journal
            .prepare_contract_recovery(client, order.trader_id(), class.instruments())
            .unwrap();
        let requests = journal.production_contract_requests().unwrap();
        assert!(!requests.contains(&cmd.command_id));
        let receipts = journal.undispatched_queue().unwrap();
        assert_eq!(receipts.len(), 1);
        receipts[0]
            .verify_native(&cache, client, order.trader_id(), class.instruments())
            .unwrap();
        assert!(
            receipts[0]
                .verify_native(&other, client, order.trader_id(), class.instruments())
                .is_err()
        );
        assert!(
            journal
                .retain_admission(&cache, client, &cmd, item)
                .is_err()
        );
        assert_eq!(std::fs::read(&copy).unwrap(), pending);
        journal.fence_interrupted_contract().unwrap();
        drop(journal);
        let denied = std::fs::read(&copy).unwrap();
        assert!(denied.len() > pending.len());
        let journal = open();
        journal
            .prepare_contract_recovery(client, order.trader_id(), class.instruments())
            .unwrap();
        journal.fence_interrupted_contract().unwrap();
        assert!(journal.contract_queue_resolved(false).unwrap());
        assert!(
            journal
                .retain_admission(&cache, client, &cmd, item)
                .is_err()
        );
        assert_eq!(journal.production_contract_requests().unwrap(), requests);
        assert_eq!(std::fs::read(&copy).unwrap(), denied);
        drop(journal);

        // A syntactically valid reference to a different purchase must fail replay.
        let mut changed = String::from_utf8(pending).unwrap();
        let offset = changed.rfind("\"purchases\":[\"").unwrap() + "\"purchases\":[\"".len();
        changed.replace_range(offset..offset + 36, UUID4::new().as_str());
        std::fs::write(&copy, changed).unwrap();
        assert!(OrderJournal::reopen_scoped(&copy, "account", Some(class.instrument())).is_err());
    }

    struct GroupLedger<'a> {
        snapshot: Option<GroupSnapshot>,
        cache: &'a Cache,
        operations: &'a [Value],
        wires: &'a HashMap<String, (UUID4, Value, Value)>,
    }

    fn sale_evidence(
        sale: &crate::orders::PreparedOrder,
        filled: i64,
        purchase: &Value,
        charge: &Value,
        buy: &Value,
    ) -> (Value, Value, Value, i128, i128) {
        let at = sale.prepared_at();
        let money = |n: i128| json!({"currency":"rub","units":(n/1_000_000_000).to_string(),"nano":n%1_000_000_000});
        let stamp = |n| {
            UnixNanos::from(at.as_u64() + n)
                .to_datetime_utc()
                .to_string()
        };
        let future = sale.has_futures_tick();

        let mut execution = purchase.clone();
        let mut commission = charge.clone();
        let mut state = buy.clone();
        let gross = 1_260_000_000_i128 * i128::from(filled) * 5 * if future { 100 } else { 2 };
        let fee = i128::from(filled) * 10_000_000;
        let requested = sale.native_units(sale.lots()).unwrap();
        execution["quantity"] = json!(requested.to_string());
        state["lotsRequested"] = json!(sale.lots().to_string());
        execution["id"] = json!("sale");
        execution["date"] = json!(stamp(4));
        execution["type"] = json!("OPERATION_TYPE_SELL");
        execution["quantityDone"] = json!((filled * 5).to_string());
        execution["quantityRest"] = json!((requested - filled * 5).to_string());
        execution["payment"] = money(gross);
        execution["commission"] = money(-fee);
        commission["id"] = json!("sale-fee");
        commission["parentOperationId"] = json!("sale");
        commission["payment"] = money(-fee);
        commission["date"] = json!(stamp(5));
        let mut stages = Vec::new();
        let mut trades = Vec::new();

        for n in 1..=filled {
            let trade = format!("sale-{n}");
            let time = stamp(u64::try_from(n).unwrap());
            let price =
                json!({"units":"1","nano":260_000_000,"currency":if future {"pt."} else {"rub"}});
            trades.push(json!({"num":trade,"date":time,"quantity":"5","price":price}));
            stages.push(json!({"tradeId":trade,"executionTime":time,"quantity":"1","price":price}));
        }
        execution["tradesInfo"]["trades"] = json!(trades);

        state["orderId"] = json!("sale");
        state["orderRequestId"] = json!(sale.request_id().to_string());
        state["orderDate"] = json!(stamp(0));
        state["direction"] = json!("ORDER_DIRECTION_SELL");
        state["stages"] = json!(stages);
        state["timeInForce"] = sale.request_body().unwrap()["timeInForce"].clone();
        state["lotsExecuted"] = json!(filled.to_string());
        state["executedOrderPrice"] = money(gross);
        state["executedCommission"] = money(fee);
        state["executionReportStatus"] = json!(if filled == sale.lots() {
            "EXECUTION_REPORT_STATUS_FILL"
        } else {
            "EXECUTION_REPORT_STATUS_CANCELLED"
        });
        (execution, commission, state, gross, fee)
    }

    fn check_group_sale(
        source: &std::path::Path,
        class: &crate::class_recovery::ClassScope,
        history: &ReconciledSpotHistory,
        group: &crate::production_risk::DayGroup,
        order: &OrderAny,
        ledger: &GroupLedger<'_>,
    ) {
        use nautilus_common::{cache::netting_position_id, messages::execution::SubmitOrder};
        use nautilus_model::{
            identifiers::ClientId,
            orders::Order,
            types::{AccountBalance, Money},
        };

        use crate::{
            execution::{SandboxOrderClient, SubmissionRisk},
            order_journal::OrderJournal,
            provider::{DerivativeBatch, DerivativeOrderPreview},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("group-sale.jsonl");
        std::fs::copy(source, &path).unwrap();
        let resume = || {
            let mut owner = SandboxOrderClient::reopen_production(
                &path,
                "account",
                "fixture".into(),
                1,
                class.instrument(),
                None,
            )
            .unwrap();
            owner
                .enable_day_group(
                    group.risk.clone(),
                    order.trader_id(),
                    class,
                    group.max_orders,
                    group.reductions,
                )
                .unwrap();
            assert!(!owner.allows_day_addition());
            assert!(!owner.allows_contract_reopening());
            owner
        };
        let owner = resume();
        assert_eq!(owner.allows_day_reduction(), group.reductions);
        assert!(
            owner
                .journal()
                .verify_working_limits(&owner.journal().requests())
                .is_err()
        );
        let id = order.instrument_id();
        let item = class.listing(id).unwrap();
        let client = ClientId::from("TBANK");
        let account = Environment::Production.account_id("account").unwrap();
        let target = netting_position_id(id, order.strategy_id());
        let cmd = SubmitOrder::from_order(
            order,
            order.trader_id(),
            Some(client),
            Some(target),
            UUID4::new(),
            history.as_of,
        );
        let mut cache = Cache::default();
        cache
            .add_order(order.clone(), Some(target), Some(client), false)
            .unwrap();
        let journal = owner.journal();
        journal
            .retain_admission(&cache, client, &cmd, item)
            .unwrap();
        let batch = DerivativeBatch::reduction(&cmd, class.instruments()).unwrap();
        let check = journal.settled_contract_units(&batch, Some((client, item)));
        if !group.reductions {
            assert!(check.is_err());
            return;
        }
        let held = check.unwrap();
        journal.verify_settled_contracts(history, &held).unwrap();
        let at = UnixNanos::from(history.as_of.as_u64() + 1);
        let mut sale = batch
            .prepare(
                0,
                "account",
                item,
                class.book.resolve(id, at, at).unwrap(),
                held[&id],
                (at, 1_000),
            )
            .unwrap();
        sale.reduction = Some((order.strategy_id(), target));
        sale.initial_submission_event(&cmd, account, None, at);
        let rub = |nanos| {
            Money::from_decimal_exact(
                Decimal::try_from_i128_with_scale(nanos, 9).unwrap(),
                Currency::RUB(),
            )
            .unwrap()
        };
        let free = history.cash_nanos - 10_000_000_000;
        let wallet =
            AccountBalance::new_checked(rub(history.cash_nanos), rub(10_000_000_000), rub(free))
                .unwrap();
        let quote = DerivativeOrderPreview {
            account_id: account,
            instrument_id: id,
            side: OrderSide::Sell,
            lots: sale.lots(),
            max_lots: sale.lots(),
            position_units: held[&id],
            projected_units: 0,
            required_cash: rub(10_000_000),
            commission: rub(10_000_000),
            remaining_cash: rub(free - 10_000_000),
            exchange_limit_orders: true,
            observed_at: at,
        };
        let SubmissionRisk::PricedContract(priced) = SubmissionRisk::contract_reduction(
            &group.risk,
            history,
            item,
            &sale,
            &quote,
            100_000_000_000,
            wallet,
        )
        .unwrap() else {
            panic!("expected priced group sale");
        };
        let proof = owner
            .recheck_priced_contract(*priced, &sale, Some((cmd.ts_init, 1_000)), at, 1_000)
            .unwrap();
        drop(owner);
        let mut journal =
            OrderJournal::reopen_scoped(&path, "account", Some(class.instrument())).unwrap();
        journal.admit_derivative(sale.clone(), proof).unwrap();
        drop(journal);
        let resumed = resume();
        assert!(!resumed.allows_day_reduction());
        assert_eq!(resumed.journal().purchase_count(), 3);
        assert_eq!(
            resumed
                .journal()
                .production_contract_requests()
                .unwrap()
                .last(),
            Some(&cmd.command_id)
        );
        let prior = resumed.journal().production_contract_requests().unwrap();
        for request in &prior[..3] {
            let buy = resumed.journal().order(*request).unwrap().client_order_id();
            cache
                .add_order(
                    ledger.cache.try_order_owned(&buy).unwrap(),
                    None,
                    Some(client),
                    false,
                )
                .unwrap();
        }
        drop(resumed);
        let scope = ContractHistory {
            environment: Environment::Production,
            account,
            opened: 1.into(),
            instruments: class.instruments(),
            book: &class.book,
        };
        let (_, buy, op) = ledger
            .wires
            .values()
            .find(|(_, _, op)| op["instrumentUid"] == sale.uid())
            .unwrap();
        let pending = std::fs::read(&path).unwrap();
        for filled in [1, sale.lots()] {
            std::fs::write(&path, &pending).unwrap();
            let (execution, charge, state, gross, fee) =
                sale_evidence(&sale, filled, op, &ledger.operations[2], buy);
            let mut operations = ledger.operations.to_vec();
            operations.extend([execution.clone(), charge]);
            let mut after = scope.replay((at.as_u64() + 10).into(), operations).unwrap();
            for row in &mut after.executions {
                let (op, wire) = if row.operation_id == "sale" {
                    (&execution, &state)
                } else {
                    let (_, wire, op) = &ledger.wires[&row.operation_id];
                    (op, wire)
                };
                let broker = scope.verify(row, op, wire.clone()).unwrap();
                row.confirm_opening(&broker, scope.listing(row).unwrap(), wire)
                    .unwrap();
                after.orders.insert(row.operation_id.clone(), broker);
            }
            assert_eq!(
                after.cash_nanos,
                history.cash_nanos - fee + if sale.has_futures_tick() { 0 } else { gross }
            );
            let mut expected = held.clone();
            let remaining = held[&id] - sale.native_units(filled).unwrap();
            if remaining == 0 {
                expected.remove(&id);
            } else {
                expected.insert(id, remaining);
            }
            let mut journal =
                OrderJournal::reopen_scoped(&path, "account", Some(class.instrument())).unwrap();
            let progress = journal
                .contract_group_progress(&after, &[], HashMap::new())
                .unwrap();
            journal
                .retain_contract_group(after.clone(), vec![], progress)
                .unwrap();
            drop(journal);
            let restored = resume();
            assert!(restored.allows_day_reduction());
            let journal = restored.journal();
            assert_eq!(
                journal.verify_settled_contracts(&after, &expected).unwrap(),
                prior
            );
            assert!(journal.verify_settled_contracts(&after, &held).is_err());
            let durable = std::fs::read(&path).unwrap();
            let (_, state, status) = crate::class_recovery::contract_replay_snapshot(
                &path,
                class,
                journal,
                &after,
                &[],
                &cache,
            );

            for instrument in held.keys() {
                assert_eq!(
                    status.position_reports()[instrument][0].signed_decimal_qty,
                    Decimal::from(expected.get(instrument).copied().unwrap_or_default())
                );
            }

            if filled == sale.lots()
                && id != class.instrument()
                && let Some(record) = ledger.snapshot
            {
                record(&path, class, &cache, state, status);
            }
            assert_eq!(std::fs::read(&path).unwrap(), durable);
        }
    }

    fn check_contract_reductions(
        path: &std::path::Path,
        journal: &crate::order_journal::OrderJournal,
        class: &crate::class_recovery::ClassScope,
        history: &ReconciledSpotHistory,
        terminal: bool,
        ledger: Option<&GroupLedger<'_>>,
    ) {
        use nautilus_model::{
            enums::{OrderSide, OrderType, TimeInForce},
            identifiers::{ClientOrderId, StrategyId, TraderId},
            orders::OrderTestBuilder,
            types::{Price, Quantity},
        };

        use crate::{orders::OrderInstruction, provider::DerivativeBatch};
        let first = journal.production_contract_requests().unwrap()[0];
        let source = journal.order(first).unwrap().direct_submission().unwrap();
        let mut exits = Vec::new();
        for (index, (&instrument, units)) in history.positions.iter().enumerate() {
            let order = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(instrument)
                .trader_id(source.trader_id)
                .strategy_id(source.strategy_id)
                .client_order_id(ClientOrderId::from(format!("EXIT-{index}").as_str()))
                .side(OrderSide::Sell)
                .price(Price::from("1.25"))
                .quantity(Quantity::from(units.to_string().as_str()))
                .time_in_force(TimeInForce::Ioc)
                .reduce_only(true)
                .ts_init(history.as_of)
                .build();

            if terminal && let Some(group) = journal.day_group() {
                check_group_sale(path, class, history, group, &order, ledger.unwrap());
            }
            exits.push(order.init_event().clone());
            check_interrupted_reduction(path, class, &order, terminal);
        }
        let check = |orders: &[_]| -> anyhow::Result<_> {
            let (_, batch) = DerivativeBatch::native_limits(
                OrderInstruction::LimitIoc,
                orders,
                class.instruments(),
            )?;
            batch.check_journal(journal)?;
            journal.settled_contract_units(&batch, None)
        };

        if !terminal {
            assert!(check(&exits).is_err());
            return;
        }
        let held = check(&exits).unwrap();
        journal.verify_settled_contracts(history, &held).unwrap();
        let mut partial = exits[..1].to_vec();
        let lot = journal.order(first).unwrap().native_units(1).unwrap();
        partial[0].instrument_id = source.instrument_id;
        partial[0].quantity = Quantity::from(lot);
        assert_eq!(check(&partial).unwrap(), held);
        partial[0].quantity = Quantity::from(held[&source.instrument_id] + lot);
        assert!(check(&partial).is_err());
        let mut changed = history.clone();
        changed.orders.values_mut().next().unwrap().request_id = UUID4::new().to_string();
        assert!(journal.verify_settled_contracts(&changed, &held).is_err());
        let mut changed = history.clone();
        changed.positions.clear();
        assert!(journal.verify_settled_contracts(&changed, &held).is_err());
        let mut changed = history.clone();
        changed.executions[0].contract.as_mut().unwrap().fee_id = Some("different".into());
        assert!(journal.verify_settled_contracts(&changed, &held).is_err());

        for case in 0..7 {
            let mut invalid = exits.clone();
            let last = invalid.last_mut().unwrap();
            match case {
                0 => last.reduce_only = false,
                1 => last.quantity = Quantity::from(held[&last.instrument_id] + 1),
                2 => last.trader_id = TraderId::from("OTHER-001"),
                3 => last.strategy_id = StrategyId::from("OTHER-001"),
                4 => last.client_order_id = source.client_order_id,
                5 => last.ts_event = 1.into(),
                _ => last.order_side = OrderSide::Buy,
            }
            assert!(
                check(&invalid).is_err(),
                "accepted invalid reduction {case}"
            );
        }
    }

    // A reconnect can expose only the last execution of a multi-trade
    // order. Require the complete broker ledger to account for both fills.
    fn check_late_contract_stream(
        pending: &[u8],
        anchor: InstrumentId,
        expected: &crate::orders::BrokerOrderObservation,
        settle: impl Fn(&mut crate::order_journal::OrderJournal) -> anyhow::Result<()>,
    ) {
        use crate::{
            order_journal::OrderJournal,
            private_stream::{PrivateTrade, PrivateTradeBatch},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("late-stream.jsonl");
        let open = || OrderJournal::reopen_scoped(&path, "account", Some(anchor)).unwrap();
        let id = expected.request_id;
        assert_eq!(expected.stages.len(), 2);
        let stage = &expected.stages[1];

        for scenario in ["foreign", "price", "second"] {
            std::fs::write(&path, pending).unwrap();
            let mut journal = open();
            let order = journal.order(id).unwrap();
            let batch = PrivateTradeBatch {
                session: UUID4::new(),
                ordinal: 1,
                stream_id: "trades".into(),
                account: order.account().into(),
                venue_order_id: expected.venue_order_id.clone(),
                instrument_uid: order.uid().into(),
                side: order.side(),
                created_at: stage.execution_at,
                received_at: expected.observed_at,
                trades: vec![PrivateTrade {
                    trade_id: if scenario == "foreign" {
                        "foreign".into()
                    } else {
                        stage.trade_id.clone()
                    },
                    quantity: order.native_units(stage.lots).unwrap(),
                    quote_nanos: stage.price.amount_nanos + i128::from(scenario == "price"),
                    execution_at: stage.execution_at,
                }],
            };
            journal.observe_private(batch).unwrap();
            drop(journal);

            let mut journal = open();
            let prior = std::fs::read(&path).unwrap();

            if scenario != "second" {
                assert!(settle(&mut journal).is_err());
                assert_eq!(std::fs::read(&path).unwrap(), prior);
                continue;
            }
            settle(&mut journal).unwrap();
            drop(journal);

            let journal = open();
            journal.verify_private_recovery_inventory().unwrap();
            assert_eq!(journal.private_trades_for(id).unwrap().len(), 1);
            let facts = journal.contract_group_facts(id).unwrap();
            assert_eq!(facts.len(), 2);
            assert_eq!(facts[0].trade_id.as_str(), expected.stages[0].trade_id);
            assert_eq!(facts[1].trade_id.as_str(), stage.trade_id);
        }
    }

    pub(crate) fn verify_group_execution(
        path: &std::path::Path,
        class: &crate::class_recovery::ClassScope,
        cache: &Cache,
        rows: &[(UUID4, Value)],
        snapshot: Option<GroupSnapshot>,
        risk: &crate::production_risk::ProductionDerivativeRisk,
    ) {
        use nautilus_common::messages::execution::GenerateFillReports;

        use crate::{order_journal::OrderJournal, orders::BrokerOrderObservation};
        let scope = ContractHistory {
            environment: Environment::Production,
            account: Environment::Production.account_id("account").unwrap(),
            opened: 1.into(),
            instruments: class.instruments(),
            book: &class.book,
        };
        let open =
            || OrderJournal::reopen_scoped(path, "account", Some(class.instrument())).unwrap();
        let money = |nanos: i128| json!({"currency":"rub","units":(nanos/1_000_000_000).to_string(),"nano":nanos%1_000_000_000});
        let mut restored = None;

        for terminal in [false, true] {
            let mut journal = open();
            let at = journal.order(rows[0].0).unwrap().prepared_at().as_u64();
            let stamp = |n| UnixNanos::from(at + n).to_datetime_utc().to_string();
            let (_, _, _, _, template) = spot_fixture();
            let mut deposit = template[0].clone();
            deposit["date"] = json!("1970-01-01T00:00:00.000000005Z");
            deposit["payment"] = money(100_000_000_000);
            let mut operations = vec![deposit];
            let mut wires = HashMap::new();

            for (i, (id, base)) in rows.iter().enumerate() {
                let order = journal.order(*id).unwrap();
                let item = class.listing(order.instrument()).unwrap();
                let mut wire = base.clone();
                let mut op = template[1].clone();
                let mut fee = template[2].clone();
                let venue = format!("venue-{i}");
                let offset = 30 + u64::try_from(i).unwrap();
                let complete = i == 2 || terminal && i == 1;
                let lots = if complete { 2 } else { 1 };
                let commission = 10_000_001 + i128::try_from(i).unwrap();
                let payment = if complete {
                    12_050_000_000_i128
                } else {
                    6_000_000_000
                } * if order.has_futures_tick() { 100 } else { 2 };
                op["id"] = json!(venue);
                op["date"] = json!(stamp(offset + 20));
                op["quantityDone"] = json!((lots * 5).to_string());
                op["quantityRest"] = json!((10 - lots * 5).to_string());
                op["instrumentUid"] = json!(order.uid());
                op["positionUid"] = json!(item.manifest.position_uid);
                op["payment"] = money(-payment);
                op["commission"] = money(-commission);
                fee["id"] = json!(format!("fee-{i}"));
                fee["parentOperationId"] = json!(venue);
                fee["date"] = json!(stamp(offset + 30));
                fee["payment"] = money(-commission);
                wire["lotsExecuted"] = json!(lots.to_string());
                wire["executedCommission"] = money(commission);
                wire["executedOrderPrice"] = money(payment);
                wire["executionReportStatus"] = json!(if complete {
                    "EXECUTION_REPORT_STATUS_FILL"
                } else if terminal {
                    "EXECUTION_REPORT_STATUS_CANCELLED"
                } else {
                    "EXECUTION_REPORT_STATUS_PARTIALLYFILL"
                });
                let mut trades = Vec::new();
                let mut stages = Vec::new();

                for n in 0..lots {
                    let trade = format!("trade-{i}-{n}");
                    let time = stamp(offset + 10 * n);
                    let price = json!({"units":"1","nano":200_000_000+n*10_000_000,"currency":if order.has_futures_tick(){"pt."}else{"rub"}});
                    trades.push(json!({"num":trade,"date":time,"quantity":"5","price":price}));
                    stages.push(
                        json!({"tradeId":trade,"executionTime":time,"quantity":"1","price":price}),
                    );
                }
                op["tradesInfo"]["trades"] = json!(trades);
                wire["stages"] = json!(stages);
                wires.insert(venue, (*id, wire, op.clone()));
                operations.extend([op, fee]);
            }
            let mut mixed = if terminal {
                None
            } else {
                Some(
                    scope
                        .replay((at + 90).into(), operations[..5].to_vec())
                        .unwrap(),
                )
            };
            let mut history = scope
                .replay(
                    (at + if terminal { 200 } else { 100 }).into(),
                    operations.clone(),
                )
                .unwrap();
            let mut active = Vec::new();

            for execution in &mut history.executions {
                let (id, wire, op) = &wires[&execution.operation_id];
                let order = journal.order(*id).unwrap();
                let broker =
                    if wire["executionReportStatus"] == "EXECUTION_REPORT_STATUS_PARTIALLYFILL" {
                        let terms = class
                            .book
                            .resolve(order.instrument(), order.prepared_at(), order.prepared_at())
                            .unwrap();
                        active.push(
                            BrokerOrderObservation::decode_listed_derivative(
                                order,
                                wire.clone(),
                                terms,
                                history.as_of,
                            )
                            .unwrap(),
                        );
                        scope.verify_partial(execution, op, wire, order).unwrap()
                    } else {
                        let broker = scope.verify(execution, op, wire.clone()).unwrap();
                        execution
                            .confirm_opening(&broker, scope.listing(execution).unwrap(), wire)
                            .unwrap();
                        broker
                    };
                history
                    .orders
                    .insert(execution.operation_id.clone(), broker);
            }
            active.reverse();
            let branch = path.with_file_name("racing-cancels.jsonl");
            if !terminal {
                std::fs::copy(path, &branch).unwrap();

                for index in 0..2 {
                    let (id, raw, _) = &wires[&format!("venue-{index}")];
                    crate::execution::tests::check_racing_contract_cancel(
                        &branch,
                        class,
                        risk,
                        *id,
                        raw.clone(),
                        (at + 70 + index).into(),
                    );
                }
            }

            let reopen = || {
                OrderJournal::reopen_scoped(&branch, "account", Some(class.instrument())).unwrap()
            };
            let mut racing = reopen();
            let confirmed = racing
                .contract_group_progress(&history, &active, HashMap::new())
                .unwrap();
            racing
                .retain_contract_group(history.clone(), active.clone(), confirmed)
                .unwrap();
            drop(racing);
            let restored_group = reopen();
            for (index, (id, _)) in rows[..2].iter().enumerate() {
                assert!(restored_group.has_cancel_intent(*id));
                let count = if terminal && index == 1 { 2 } else { 1 };
                assert_eq!(
                    restored_group.contract_group_facts(*id).unwrap().len(),
                    count
                );
            }
            drop(restored_group);
            let before = std::fs::read(path).unwrap();
            let progress = journal
                .contract_group_progress(&history, &active, HashMap::new())
                .unwrap();

            let complete = progress
                .iter()
                .find(|row| row.observation.stages.len() == 2)
                .unwrap();
            check_late_contract_stream(
                &before,
                class.instrument(),
                &complete.observation,
                |branch| {
                    let rows = branch.contract_group_progress(&history, &active, HashMap::new())?;
                    branch.retain_contract_group(history.clone(), active.clone(), rows)
                },
            );

            if let Some(ref mut mixed) = mixed {
                for execution in &mut mixed.executions {
                    let venue = &execution.operation_id;
                    *execution = history
                        .executions
                        .iter()
                        .find(|row| row.operation_id == *venue)
                        .unwrap()
                        .clone();
                    mixed.orders.insert(
                        execution.operation_id.clone(),
                        history.orders[&execution.operation_id].clone(),
                    );
                }
                let (id, raw) = &rows[2];
                let mut listed = active.clone();
                listed.push(journal.latest(*id).unwrap().clone());
                let evidence = HashMap::from([(*id, (raw.clone(), mixed.as_of))]);
                let staged = journal
                    .contract_group_progress(mixed, &listed, evidence.clone())
                    .unwrap();
                assert!(
                    journal
                        .contract_group_progress(&history, &listed, evidence)
                        .is_err()
                );
                let branch = path.with_file_name("mixed-orders.jsonl");
                std::fs::write(&branch, &before).unwrap();
                let mut branch_journal =
                    OrderJournal::reopen_scoped(&branch, "account", Some(class.instrument()))
                        .unwrap();
                branch_journal
                    .retain_contract_group(mixed.clone(), listed, staged)
                    .unwrap();
                drop(branch_journal);
                let recovered =
                    OrderJournal::reopen_scoped(&branch, "account", Some(class.instrument()))
                        .unwrap();
                assert_eq!(recovered.pending().len(), 3);
                assert!(recovered.contract_group_facts(*id).unwrap().is_empty());
                for (prior, _) in &rows[..2] {
                    assert_eq!(recovered.contract_group_facts(*prior).unwrap().len(), 1);
                }
            }
            let mut missing = progress.clone();
            missing.pop();
            assert!(
                journal
                    .retain_contract_group(history.clone(), active.clone(), missing)
                    .is_err()
            );
            let mut changed = history.clone();
            changed.cash_nanos += 1;
            assert!(
                journal
                    .retain_contract_group(changed, active.clone(), progress.clone())
                    .is_err()
            );
            let mut changed = history.clone();
            changed.orders.get_mut("venue-1").unwrap().request_id = rows[0].0.to_string();
            assert!(
                journal
                    .retain_contract_group(changed, active.clone(), progress.clone())
                    .is_err()
            );

            if !terminal {
                let mut bad = active.clone();
                bad[0].stages[0].trade_id = "foreign".into();
                assert!(
                    journal
                        .contract_group_progress(&history, &bad, HashMap::new())
                        .is_err()
                );
                assert!(
                    journal
                        .contract_group_progress(&history, &active[1..], HashMap::new())
                        .is_err()
                );
            }
            assert_eq!(std::fs::read(path).unwrap(), before);
            journal
                .retain_contract_group(history.clone(), active.clone(), progress)
                .unwrap();
            drop(journal);
            let durable = std::fs::read(path).unwrap();
            let query = GenerateFillReports::new(
                UUID4::new(),
                history.as_of,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            );
            let facts = OrderJournal::read_execution_facts(
                path,
                "account",
                Some(class.instrument()),
                &query,
                class.instruments(),
                false,
            )
            .unwrap();
            assert_eq!(facts.len(), if terminal { 5 } else { 4 });
            assert_eq!(
                facts
                    .iter()
                    .filter(|row| row.commission == FillCommission::Unknown)
                    .count(),
                if terminal { 0 } else { 2 }
            );
            let mut journal = open();
            let mut later = history.clone();
            later.as_of = (history.as_of.as_u64() + 1).into();
            let repeat = journal
                .contract_group_progress(&later, &active, HashMap::new())
                .unwrap();
            journal
                .retain_contract_group(later, active, repeat)
                .unwrap();
            assert_eq!(std::fs::read(path).unwrap(), durable);
            assert_eq!(journal.pending().len(), if terminal { 0 } else { 2 });
            let replay = |prior| {
                crate::class_recovery::contract_replay_snapshot(
                    path,
                    class,
                    &journal,
                    &history,
                    &[],
                    prior,
                )
            };
            let (retained, state, status) = replay(cache);

            if !terminal {
                let partial: Vec<_> = (0..2)
                    .map(|i| {
                        let (id, raw, _) = &wires[&format!("venue-{i}")];
                        (*id, raw.clone())
                    })
                    .collect();
                crate::execution::tests::check_contract_cancellation(
                    path,
                    class,
                    risk,
                    &partial,
                    Some(&retained),
                );
            }

            if let Some(record) = snapshot {
                record(path, class, cache, state, status);
            }

            check_contract_reductions(
                path,
                &journal,
                class,
                &history,
                terminal,
                Some(&GroupLedger {
                    snapshot,
                    cache,
                    operations: &operations,
                    wires: &wires,
                }),
            );

            if let Some(prior) = &restored {
                replay(prior);
            }
            restored = Some(retained);
        }
    }

    pub(crate) type LongSnapshot = (
        i64,
        bool,
        fn(
            &std::path::Path,
            &crate::class_recovery::ClassScope,
            &Cache,
            AccountState,
            ExecutionMassStatus,
            &crate::production_risk::ProductionDerivativeRisk,
        ),
    );

    fn verify_contract_exit(
        source: &std::path::Path,
        class: &crate::class_recovery::ClassScope,
        opening: &ReconciledSpotHistory,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        original: &Cache,
        (rows, buy, triggered): (&[Value], &Value, bool),
        snapshot: Option<LongSnapshot>,
    ) {
        use nautilus_common::{cache::netting_position_id, messages::execution::SubmitOrder};
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            identifiers::{ClientId, ClientOrderId, StrategyId, TraderId},
            orders::{Order, OrderTestBuilder},
            types::{AccountBalance, Money, Price, Quantity},
        };

        use crate::{
            execution::SubmissionRisk,
            execution_client::ContractTriggers,
            order_journal::OrderJournal,
            provider::{DerivativeBatch, DerivativeOrderPreview},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sale.jsonl");
        std::fs::copy(source, &path).unwrap();
        let item = &class.verified;
        let instrument = class.instrument();
        let open = || OrderJournal::reopen_scoped(&path, "account", Some(instrument)).unwrap();
        let mut owner = crate::execution::SandboxOrderClient::reopen_production(
            &path,
            "account",
            "fixture".into(),
            1,
            instrument,
            None,
        )
        .unwrap();
        let purchase = owner.journal().production_contract_request().unwrap();
        let entry = owner.journal().order(purchase).unwrap();
        let entry_id = entry.client_order_id();
        let native = original.try_order_owned(&entry_id).unwrap();
        let paired = owner.journal().has_protective_exit();
        let triggers = if paired {
            assert!(triggered);
            ContractTriggers::Both
        } else if triggered {
            ContractTriggers::Exit
        } else {
            ContractTriggers::None
        };
        owner.contract_triggers = triggers;
        owner
            .enable_contract_long_only(risk.clone(), native.trader_id(), class)
            .unwrap();
        let journal = owner.journal();
        let target = netting_position_id(instrument, native.strategy_id());
        let client = ClientId::from("TBANK");
        let account = Environment::Production.account_id("account").unwrap();
        let at = UnixNanos::from(opening.as_of.as_u64() + 1);
        let exit = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(native.trader_id())
            .strategy_id(native.strategy_id())
            .instrument_id(instrument)
            .client_order_id(ClientOrderId::from("EXIT"))
            .side(OrderSide::Sell)
            .price(Price::from("1.25"))
            .quantity(Quantity::from(10))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .ts_init(at)
            .build();
        let cmd = SubmitOrder::from_order(
            &exit,
            exit.trader_id(),
            Some(client),
            Some(target),
            UUID4::new(),
            at,
        );
        let mut cache = Cache::default();
        cache.add_order(native, None, Some(client), false).unwrap();
        let mut receipt = cmd.clone();
        let mut trigger = None;
        let exit = if triggered {
            let released = crate::execution::tests::released_contract(&exit, opening.as_of, at);
            let captured = crate::orders::DerivativeRelease::capture(&released).unwrap();
            receipt.order_init = captured.limit.clone();
            receipt.ts_init = opening.as_of;
            trigger = Some(captured);
            let mut stale = Cache::default();
            let early = crate::execution::tests::released_contract(&exit, 1.into(), at);
            stale
                .add_order(early, Some(target), Some(client), false)
                .unwrap();
            assert!(
                journal
                    .retain_admission(&stale, client, &receipt, item)
                    .is_err()
            );
            released
        } else {
            exit
        };
        cache
            .add_order(exit, Some(target), Some(client), false)
            .unwrap();
        journal
            .retain_admission(&cache, client, &receipt, item)
            .unwrap();
        let batch = DerivativeBatch::reduction(&cmd, class.instruments()).unwrap();
        let held = journal
            .settled_contract_units(&batch, Some((client, item)))
            .unwrap();
        assert_eq!(held[&instrument], 10);
        journal.verify_settled_contracts(opening, &held).unwrap();
        assert!(journal.settled_contract_units(&batch, None).is_err());
        assert_eq!(
            batch.standalone_command().unwrap().position_id,
            Some(target)
        );

        for case in 0..10 {
            let mut other = cmd.clone();
            match case {
                0 => other.position_id = None,
                1 => other.order_init.reduce_only = false,
                2 => other.command_id = UUID4::new(),
                3 => other.order_init.event_id = UUID4::new(),
                4 => other.order_init.ts_init = 1.into(),
                5 => other.order_init.ts_event = 1.into(),
                6 => other.order_init.quantity = Quantity::from(5),
                7 => other.order_init.price = Some(Price::from("1.50")),
                8 => other.order_init.time_in_force = TimeInForce::Day,
                _ => other.client_id = Some(ClientId::from("OTHER")),
            }
            assert!(
                journal
                    .check_contract_command(client, &other, item)
                    .is_err(),
                "accepted changed sale {case}"
            );
        }
        let mut sale = batch
            .prepare(
                0,
                "account",
                item,
                class.book.resolve(instrument, at, at).unwrap(),
                10,
                (at, 1_000),
            )
            .unwrap();
        sale.reduction = Some((cmd.strategy_id, target));
        let cause = trigger.as_ref().map(|t| t.release.event_id);
        sale.derivative_release = trigger;
        sale.initial_submission_event(&cmd, account, cause, at);
        let rub = |nanos| {
            Money::from_decimal_exact(
                Decimal::try_from_i128_with_scale(nanos, 9).unwrap(),
                Currency::RUB(),
            )
            .unwrap()
        };
        let guarantee = if sale.has_futures_tick() {
            10_000_000_000
        } else {
            0
        };
        let free = opening.cash_nanos - guarantee;
        let wallet =
            AccountBalance::new_checked(rub(opening.cash_nanos), rub(guarantee), rub(free))
                .unwrap();
        let quote = DerivativeOrderPreview {
            account_id: account,
            instrument_id: instrument,
            side: OrderSide::Sell,
            lots: 2,
            max_lots: 2,
            position_units: 10,
            projected_units: 0,
            required_cash: Money::from("0.02 RUB"),
            commission: Money::from("0.02 RUB"),
            remaining_cash: rub(free - 20_000_000),
            exchange_limit_orders: true,
            observed_at: at,
        };
        let proof = |quote: &DerivativeOrderPreview, history: &ReconciledSpotHistory| {
            SubmissionRisk::contract_reduction(
                risk,
                history,
                item,
                &sale,
                quote,
                100_000_000_000,
                wallet,
            )
        };
        let mut changed = opening.clone();
        changed.cash_nanos += 1;
        assert!(proof(&quote, &changed).is_err());
        let mut changed = opening.clone();
        changed.positions.insert(instrument, Decimal::from(5));
        assert!(proof(&quote, &changed).is_err());
        let mut wrong = quote;
        wrong.remaining_cash = Money::from("60 RUB");
        assert!(proof(&wrong, opening).is_err());
        let priced = || {
            let SubmissionRisk::PricedContract(priced) = proof(&quote, opening).unwrap() else {
                panic!("expected priced contract");
            };
            priced
        };
        let later = UnixNanos::from(at.as_u64() + 1);
        let mut changed = risk.clone();
        changed.min_free_rub_nanos += 1;
        assert!(priced().recheck(&changed, &sale, later, 1_000).is_err());
        let mut changed = sale.clone();
        changed.initial_submission_event(&cmd, account, None, at);
        assert!(priced().recheck(risk, &changed, later, 1_000).is_err());
        let stale = UnixNanos::from(at.as_u64() + 1_001);
        assert!(priced().recheck(risk, &sale, stale, 1_000).is_err());
        let command = Some((cmd.ts_init, 1_000));
        assert!(
            owner
                .recheck_priced_contract(*priced(), &sale, None, later, 1_000)
                .is_err()
        );
        owner.contract_reductions = false;
        assert!(
            owner
                .recheck_priced_contract(*priced(), &sale, command, later, 1_000)
                .is_err()
        );
        owner.contract_reductions = true;
        owner.contract_triggers = if triggered {
            ContractTriggers::None
        } else {
            ContractTriggers::Exit
        };
        assert!(
            owner
                .recheck_priced_contract(*priced(), &sale, command, later, 1_000)
                .is_err()
        );
        owner.contract_triggers = triggers;
        let admission = owner
            .recheck_priced_contract(*priced(), &sale, command, later, 1_000)
            .unwrap();
        drop(owner);
        let mut journal = open();
        let before = std::fs::read(&path).unwrap();
        let mut altered = risk.clone();
        altered.max_batch_debit_rub_nanos += 1;
        let SubmissionRisk::PricedContract(changed) = SubmissionRisk::contract_reduction(
            &altered,
            opening,
            item,
            &sale,
            &quote,
            100_000_000_000,
            wallet,
        )
        .unwrap() else {
            panic!("expected priced sale");
        };
        let approved = changed.recheck(&altered, &sale, later, 1_000).unwrap();
        assert!(journal.admit_derivative(sale.clone(), approved).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        journal
            .admit_derivative(sale.clone(), admission.clone())
            .unwrap();
        drop(journal);
        let pending = std::fs::read(&path).unwrap();
        let text = std::str::from_utf8(&pending).unwrap();
        let mut corrupted = text.to_owned();
        let limit = risk.min_free_rub_nanos;
        let field = format!(r#""min_free_rub_nanos":{limit}"#);
        let offset = text.rfind(&field).unwrap();
        assert!(offset >= before.len());
        corrupted.replace_range(
            offset..offset + field.len(),
            &format!(r#""min_free_rub_nanos":{}"#, limit + 1),
        );
        let broken = dir.path().join("changed-sale-policy.jsonl");
        std::fs::write(&broken, corrupted).unwrap();
        assert!(
            OrderJournal::read_order_submissions(&broken, "account", Some(instrument)).is_err()
        );

        let scope = ContractHistory {
            environment: Environment::Production,
            account,
            opened: 1.into(),
            instruments: class.instruments(),
            book: &class.book,
        };
        let money = |n: i128| json!({"currency":"rub","units":(n/1_000_000_000).to_string(),"nano":n%1_000_000_000});
        let stamp = |n| {
            UnixNanos::from(at.as_u64() + n)
                .to_datetime_utc()
                .to_string()
        };
        let future = sale.has_futures_tick();

        for filled in [1_i64, 2] {
            std::fs::write(&path, &pending).unwrap();
            let mut journal = open();
            assert_eq!(
                journal.production_contract_requests().unwrap(),
                vec![purchase, cmd.command_id]
            );
            assert!(
                journal
                    .admit_derivative(sale.clone(), admission.clone())
                    .is_err()
            );
            let mut operations = rows.to_vec();
            let (execution, commission, state, gross, fee) =
                sale_evidence(&sale, filled, &rows[1], &rows[2], buy);
            operations.extend([execution.clone(), commission]);
            let mut history = scope
                .replay((at.as_u64() + 10).into(), operations.clone())
                .unwrap();

            for row in &mut history.executions {
                let (op, wire) = if row.operation_id == "sale" {
                    (&execution, &state)
                } else {
                    (&rows[1], buy)
                };
                let broker = scope.verify(row, op, wire.clone()).unwrap();
                row.confirm_opening(&broker, item, wire).unwrap();
                history.orders.insert(row.operation_id.clone(), broker);
            }
            assert_eq!(
                history.cash_nanos,
                opening.cash_nanos - fee + if future { 0 } else { gross }
            );
            assert_eq!(
                history
                    .positions
                    .get(&instrument)
                    .copied()
                    .unwrap_or_default(),
                Decimal::from(10 - filled * 5)
            );
            let mut changed = history.clone();
            changed.cash_nanos += 1;
            assert!(
                journal
                    .contract_group_progress(&changed, &[], HashMap::new())
                    .is_err()
            );
            let mut changed = history.clone();
            changed.positions.insert(instrument, Decimal::TEN);
            assert!(
                journal
                    .contract_group_progress(&changed, &[], HashMap::new())
                    .is_err()
            );
            let progress = journal
                .contract_group_progress(&history, &[], HashMap::new())
                .unwrap();
            journal
                .retain_contract_group(history.clone(), vec![], progress)
                .unwrap();
            drop(journal);
            let restored = open();
            assert!(restored.pending().is_empty());
            assert_eq!(
                restored.latest(cmd.command_id).unwrap().lots_executed,
                filled
            );
            let mut next = cmd.order_init.clone();
            next.client_order_id = ClientOrderId::from("REMAINDER");
            next.event_id = UUID4::new();
            next.ts_init = history.as_of;
            next.ts_event = history.as_of;
            next.quantity = Quantity::from(5);
            let (_, batch) = crate::provider::DerivativeBatch::native_limits(
                crate::orders::OrderInstruction::LimitIoc,
                &[next],
                class.instruments(),
            )
            .unwrap();
            let mut reentry = None;
            let mut fresh = batch.standalone_command().unwrap().order_init.clone();
            fresh.client_order_id = ClientOrderId::from("REOPEN");
            fresh.event_id = UUID4::new();
            fresh.order_side = OrderSide::Buy;
            fresh.reduce_only = false;
            for tif in [TimeInForce::Day, TimeInForce::Ioc] {
                fresh.time_in_force = tif;
                let instruction = if tif == TimeInForce::Day {
                    crate::orders::OrderInstruction::LimitDay
                } else {
                    crate::orders::OrderInstruction::LimitIoc
                };
                let (_, plan) = DerivativeBatch::native_limits(
                    instruction,
                    std::slice::from_ref(&fresh),
                    class.instruments(),
                )
                .unwrap();
                let candidate = plan.standalone_command().unwrap();
                let check = |command: &SubmitOrder| restored.check_flat_contract_preview(command);
                if filled == 1 || paired {
                    assert!(check(candidate).is_err());
                } else {
                    check(candidate).unwrap();
                    restored
                        .verify_settled_contracts(&history, &HashMap::new())
                        .unwrap();
                    let now = history.as_of;
                    // Native previews allocate a command at wall-clock time. Price the
                    // same initialization on the historical broker clock.
                    let mut historical = candidate.clone();
                    historical.ts_init = now;
                    let plan = DerivativeBatch::purchase(&historical, class.instruments()).unwrap();
                    let candidate = plan.standalone_command().unwrap();
                    check(candidate).unwrap();
                    let terms = class.book.resolve(instrument, now, now).unwrap();
                    let mut order = plan
                        .prepare(0, "account", item, terms, 0, (now, 1_000))
                        .unwrap();
                    order.initial_submission_event(candidate, account, None, now);
                    let debit = if future {
                        10_010_000_000
                    } else {
                        12_510_000_000
                    };
                    let cash = history.cash_nanos;
                    let estimate = DerivativeOrderPreview {
                        account_id: account,
                        instrument_id: instrument,
                        side: OrderSide::Buy,
                        lots: 1,
                        max_lots: 1,
                        position_units: 0,
                        projected_units: 5,
                        required_cash: rub(debit),
                        commission: rub(10_000_000),
                        remaining_cash: rub(cash - debit),
                        exchange_limit_orders: true,
                        observed_at: now,
                    };

                    if tif == TimeInForce::Ioc {
                        plan.verify_ioc_wallet(
                            "account",
                            &history.positions,
                            class.instruments(),
                            std::slice::from_ref(&order),
                            std::slice::from_ref(&estimate),
                            rub(cash),
                        )
                        .unwrap();
                    }
                    let price = |quote, equity, free| {
                        SubmissionRisk::opening_purchase(
                            risk,
                            &history,
                            item,
                            &order,
                            quote,
                            equity,
                            rub(free),
                        )
                    };
                    // Replay the next native intent in a separate journal so the
                    // settled sale remains independently recoverable.
                    let branch = dir.path().join("reopening.jsonl");
                    std::fs::copy(&path, &branch).unwrap();
                    let reopen = || {
                        OrderJournal::reopen_scoped(&branch, "account", Some(instrument)).unwrap()
                    };
                    let resume = |entries| {
                        let mut owner = crate::execution::SandboxOrderClient::reopen_production(
                            &branch,
                            "account",
                            "fixture".into(),
                            1,
                            instrument,
                            None,
                        )
                        .unwrap();
                        owner
                            .enable_contract_cycles(
                                risk.clone(),
                                candidate.trader_id,
                                class,
                                entries,
                            )
                            .unwrap();
                        owner
                    };
                    let prior = vec![purchase, cmd.command_id];
                    let priced = || {
                        let mut priced = price(&estimate, cash, cash).unwrap();
                        priced
                            .bind_reopening(prior.clone(), history.clone())
                            .unwrap();
                        let SubmissionRisk::PricedContract(priced) = priced else {
                            panic!("expected priced reopening");
                        };
                        *priced
                    };
                    let timing = Some((candidate.ts_init, 1_000));
                    let single = resume(1);
                    assert!(!single.allows_contract_reopening());
                    assert!(
                        single
                            .recheck_priced_contract(priced(), &order, timing, now, 1_000)
                            .is_err()
                    );
                    drop(single);
                    let bounded = resume(2);
                    assert!(bounded.allows_contract_reopening());
                    bounded
                        .journal()
                        .check_flat_contract_preview(candidate)
                        .unwrap();
                    let mut fresh_cache = Cache::default();
                    let new_order = OrderAny::try_from(candidate.order_init.clone()).unwrap();
                    fresh_cache
                        .add_order(new_order, None, Some(client), false)
                        .unwrap();
                    bounded
                        .journal()
                        .retain_admission(&fresh_cache, client, candidate, item)
                        .unwrap();
                    bounded
                        .journal()
                        .check_contract_command(client, candidate, item)
                        .unwrap();
                    let admitted = bounded
                        .recheck_priced_contract(priced(), &order, timing, now, 1_000)
                        .unwrap();
                    drop(bounded);
                    let mut journal = reopen();
                    let proof = |ids, snapshot| {
                        let mut priced = price(&estimate, cash, cash).unwrap();
                        priced.bind_reopening(ids, snapshot).unwrap();
                        let SubmissionRisk::PricedContract(priced) = priced else {
                            panic!("expected priced reopening");
                        };
                        priced.recheck(risk, &order, now, 1_000).unwrap()
                    };
                    let bytes = std::fs::read(&branch).unwrap();
                    let mut stale_cut = history.clone();
                    stale_cut.cash_nanos += 1;

                    for changed in [
                        proof(vec![cmd.command_id, purchase], history.clone()),
                        proof(vec![purchase], history.clone()),
                        proof(prior.clone(), stale_cut),
                    ] {
                        assert!(journal.admit_derivative(order.clone(), changed).is_err());
                        assert_eq!(std::fs::read(&branch).unwrap(), bytes);
                    }
                    journal.admit_derivative(order.clone(), admitted).unwrap();
                    drop(journal);
                    let resumed = resume(2);
                    assert!(!resumed.allows_contract_reopening());
                    assert!(
                        resumed
                            .recheck_priced_contract(priced(), &order, timing, now, 1_000)
                            .is_err()
                    );
                    drop(resumed);
                    let replay = reopen();
                    assert_eq!(
                        replay.production_contract_requests().unwrap(),
                        vec![purchase, cmd.command_id, candidate.command_id]
                    );
                    assert!(
                        replay
                            .verify_long_only_history(risk, candidate.trader_id, item)
                            .is_err()
                    );

                    if tif == TimeInForce::Day {
                        assert!(
                            replay
                                .verify_contract_charge(
                                    candidate.command_id,
                                    Some(purchase),
                                    debit,
                                    10_000_000
                                )
                                .is_err()
                        );
                        replay
                            .verify_contract_charge(
                                candidate.command_id,
                                Some(cmd.command_id),
                                debit,
                                10_000_000,
                            )
                            .unwrap();
                        assert!(
                            replay
                                .verify_contract_charge(
                                    candidate.command_id,
                                    Some(cmd.command_id),
                                    debit - 1,
                                    10_000_000
                                )
                                .is_err()
                        );
                    }
                    drop(replay);
                    let mut replay = reopen();
                    let mut ledger = operations.clone();
                    let mut op = rows[1].clone();
                    let mut fee_op = rows[2].clone();
                    let mut confirmed = buy.clone();
                    let price_value = json!({"units":"1","nano":200_000_000,"currency":if future {"pt."} else {"rub"}});
                    let payment = 6_000_000_000_i128 * if future { 100 } else { 2 };
                    op["id"] = json!("next");
                    op["quantity"] = json!("5");
                    op["date"] = json!(stamp(12));
                    op["quantityDone"] = json!("5");
                    op["quantityRest"] = json!("0");
                    op["payment"] = money(-payment);
                    op["commission"] = money(-10_000_000);
                    op["tradesInfo"]["trades"] = json!([{"num":"reentry","date":stamp(11),"quantity":"5","price":price_value}]);
                    fee_op["id"] = json!("next-fee");
                    fee_op["parentOperationId"] = json!("next");
                    fee_op["payment"] = money(-10_000_000);
                    fee_op["date"] = json!(stamp(13));
                    ledger.extend([op.clone(), fee_op]);
                    confirmed["orderId"] = json!("next");
                    confirmed["orderRequestId"] = json!(candidate.command_id.to_string());
                    confirmed["orderDate"] = json!(stamp(10));
                    confirmed["timeInForce"] = order.request_body().unwrap()["timeInForce"].clone();
                    confirmed["lotsRequested"] = json!("1");
                    confirmed["lotsExecuted"] = json!("1");
                    confirmed["executedOrderPrice"] = money(payment);
                    confirmed["executedCommission"] = money(10_000_000);
                    confirmed["stages"] = json!([{"tradeId":"reentry","executionTime":stamp(11),"quantity":"1","price":price_value}]);
                    let mut next = scope.replay((at.as_u64() + 20).into(), ledger).unwrap();
                    for row in &mut next.executions {
                        let (op, wire) = match row.operation_id.as_str() {
                            "next" => (&op, &confirmed),
                            "sale" => (&execution, &state),
                            _ => (&rows[1], buy),
                        };
                        let broker = scope.verify(row, op, wire.clone()).unwrap();
                        row.confirm_opening(&broker, item, wire).unwrap();
                        next.orders.insert(row.operation_id.clone(), broker);
                    }
                    assert_eq!(
                        next.cash_nanos,
                        cash - 10_000_000 - if future { 0 } else { payment }
                    );
                    assert_eq!(next.positions[&instrument], Decimal::from(5));
                    let progress = replay
                        .contract_group_progress(&next, &[], HashMap::new())
                        .unwrap();
                    replay
                        .retain_contract_group(next.clone(), vec![], progress)
                        .unwrap();
                    drop(replay);
                    let replay = reopen();

                    for original in [entry_id, cmd.client_order_id] {
                        fresh_cache
                            .add_order(
                                cache.try_order_owned(&original).unwrap(),
                                cache.position_id(&original).copied(),
                                Some(client),
                                false,
                            )
                            .unwrap();
                    }
                    let (retained, next_state, next_status) =
                        crate::class_recovery::contract_replay_snapshot(
                            &branch,
                            class,
                            &replay,
                            &next,
                            &[],
                            &fresh_cache,
                        );
                    let reopened = retained.position(&target).unwrap();
                    assert_eq!(reopened.opening_order_id, candidate.client_order_id);
                    assert_eq!(reopened.events.len(), 1);
                    assert_eq!(reopened.signed_qty, Decimal::from(5));
                    let cycles = reopened.replay_closed_cycles().unwrap();
                    assert_eq!(cycles.len(), 1);
                    assert_eq!(cycles[0].events.len(), 4);
                    assert_eq!(cycles[0].opening_order_id, entry_id);

                    drop(reopened);
                    crate::class_execution::tests::check_long_only_exit(
                        &branch,
                        class,
                        risk,
                        retained,
                        next.as_of,
                        Some(candidate.command_id),
                        false,
                    );

                    if snapshot.is_some() && (tif == TimeInForce::Day) == future {
                        let copy = dir.path().join("settled-reentry.jsonl");
                        std::fs::copy(&branch, &copy).unwrap();
                        reentry = Some((copy, fresh_cache, next_state, next_status));
                    }

                    assert!(price(&estimate, cash, opening.cash_nanos).is_err());
                    assert!(price(&estimate, cash + 1, cash).is_err());
                    let mut stale = estimate;
                    stale.remaining_cash = rub(opening.cash_nanos - debit);
                    assert!(price(&stale, cash, cash).is_err());

                    for case in 0..5 {
                        let mut wrong = candidate.clone();
                        match case {
                            0 => wrong.order_init.ts_event = 1.into(),
                            1 => wrong.order_init.event_id = cmd.order_init.event_id,
                            2 => wrong.position_id = Some(target),
                            3 => {
                                wrong.trader_id = TraderId::from("OTHER-001");
                                wrong.order_init.trader_id = wrong.trader_id;
                            }
                            _ => {
                                wrong.strategy_id = StrategyId::from("OTHER-001");
                                wrong.order_init.strategy_id = wrong.strategy_id;
                            }
                        }
                        assert!(check(&wrong).is_err(), "accepted invalid reopening {case}");
                    }
                }
            }

            let held = restored.settled_contract_units(&batch, None);
            if filled == 1 {
                let held = held.unwrap();
                assert_eq!(held[&instrument], 5);
                restored.verify_settled_contracts(&history, &held).unwrap();
            } else {
                assert!(held.is_err());
            }
            let (retained, state, status) = crate::class_recovery::contract_replay_snapshot(
                &path,
                class,
                &restored,
                &history,
                &[],
                &cache,
            );

            if let Some((selected, _, restart)) = snapshot
                && selected == filled
            {
                restart(&path, class, &cache, state, status, risk);
                if filled == 2 && !paired {
                    let (path, orders, state, status) = reentry.unwrap();
                    restart(&path, class, &orders, state, status, risk);
                }
            }

            if filled == 1 {
                crate::class_execution::tests::check_long_only_exit(
                    &path,
                    class,
                    risk,
                    retained,
                    history.as_of,
                    None,
                    triggered,
                );
            }
        }
    }

    pub(crate) fn verify_local_contract_settlement(
        path: &std::path::Path,
        item: &VerifiedInstrument,
        book: &TermsBook,
        order: &crate::orders::PreparedOrder,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        cache: &Cache,
        snapshot: Option<LongSnapshot>,
    ) {
        use nautilus_common::messages::execution::GenerateFillReports;

        use crate::order_journal::OrderJournal;

        let at = order.prepared_at();
        let id = order.request_id();
        let anchor = Some(order.instrument());
        let original = std::fs::read(path).unwrap();
        let open = || OrderJournal::reopen_scoped(path, "account", anchor).unwrap();

        let mut listing = item.clone();
        listing.manifest.expected_activation = Some(1.into());
        listing.manifest.expected_expiry = Some((at.as_u64() + 1_000).into());
        listing.source = json!({"instrument":{"lastTradeDate":"1970-01-02T00:00:00Z"}});
        let item = &listing;
        let scope = ContractHistory {
            environment: Environment::Production,
            account: Environment::Production.account_id("account").unwrap(),
            opened: 1.into(),
            instruments: std::slice::from_ref(item),
            book,
        };

        let mut partial_cache = None;
        let mut partial_journal = None;

        for filled in [1_i64, 2] {
            std::fs::write(path, &original).unwrap();
            let mut journal = open();
            let future = order.has_futures_tick();
            let gross = if filled == 1 {
                6_000_000_000_i128
            } else {
                12_050_000_000
            };
            let payment = gross * if future { 100 } else { 2 };
            let money = |nanos: i128| json!({"currency":"rub","units":(nanos / 1_000_000_000).to_string(),"nano":nanos % 1_000_000_000});
            let fee = 10_000_001;
            let unit = if future { "pt." } else { "rub" };
            let (_, _, _, _, mut rows) = spot_fixture();
            rows[0]["date"] = json!("1970-01-01T00:00:00.000000005Z");
            rows[0]["payment"] = money(100_000_000_000);
            rows[1]["date"] = json!("1970-01-01T21:00:00.000000003Z");
            rows[1]["quantityDone"] = json!((filled * 5).to_string());
            rows[1]["quantityRest"] = json!((10 - filled * 5).to_string());
            rows[1]["instrumentUid"] = json!(item.manifest.mapping.uid);
            rows[1]["positionUid"] = json!(item.manifest.position_uid);
            rows[1]["payment"] = money(-payment);
            rows[1]["commission"] = money(-fee);
            rows[2]["date"] = json!("1970-01-01T21:00:00.000000004Z");
            rows[2]["payment"] = money(-fee);
            let mut trades = Vec::new();
            let mut stages = Vec::new();

            for n in 0..filled {
                let trade = if n == 0 { "first" } else { "second" };
                let time = if n == 0 {
                    "1970-01-01T21:00:00.000000001Z"
                } else {
                    "1970-01-01T21:00:00.000000002Z"
                };
                let price =
                    json!({"units":"1","nano":200_000_000 + n * 10_000_000,"currency":unit});
                trades.push(json!({"num":trade,"date":time,"quantity":"5","price":price}));
                stages.push(
                    json!({"tradeId":trade,"executionTime":time,"quantity":"1","price":price}),
                );
            }
            rows[1]["tradesInfo"]["trades"] = json!(trades);
            let mut history = scope
                .replay((at.as_u64() + 100).into(), rows.clone())
                .unwrap();
            let wire = json!({
                "orderId":"buy", "orderRequestId":id.to_string(), "instrumentUid":item.manifest.mapping.uid,
                "orderDate":"1970-01-01T21:00:00Z","orderType":"ORDER_TYPE_LIMIT",
                "direction":"ORDER_DIRECTION_BUY","stages":stages,
                "executedOrderPrice":money(payment),"executedCommission":money(fee),
                "lotsRequested":"2", "lotsExecuted":filled.to_string(),
                "timeInForce":order.request_body().unwrap()["timeInForce"],
                "executionReportStatus":if filled == 2 {"EXECUTION_REPORT_STATUS_FILL"} else {"EXECUTION_REPORT_STATUS_CANCELLED"},
                "initialSecurityPrice":{"units":"1","nano":250_000_000,"currency":unit},
            });
            let execution = &mut history.executions[0];
            let broker = scope.verify(execution, &rows[1], wire.clone()).unwrap();
            execution.confirm_opening(&broker, item, &wire).unwrap();
            history
                .orders
                .insert(execution.operation_id.clone(), broker.clone());
            assert_eq!(
                history.cash_nanos,
                100_000_000_000 - fee - if future { 0 } else { payment }
            );

            let class = crate::class_recovery::ClassScope {
                verified: item.clone(),
                book: std::sync::Arc::new(TermsBook::new(book.ordered_versions()).unwrap()),
                listings: std::sync::Arc::default(),
                max_short_lots: None,
                asset_wallet: None,
                max_age_ns: 1_000,
                max_pages: 1,
            };

            if order.instruction() == crate::orders::OrderInstruction::LimitDay {
                let mut new = wire.clone();
                new["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_NEW");
                new["lotsExecuted"] = json!("0");
                new["executedCommission"] = money(0);
                new["executedOrderPrice"] = money(0);
                new["stages"] = json!([]);
                journal.observe_unfilled_contract(id, new, at).unwrap();
                drop(journal);
                journal = open();
            }

            if filled == 1 && order.instruction() == crate::orders::OrderInstruction::LimitDay {
                let mut active = wire.clone();
                active["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
                let mut current = scope
                    .replay((at.as_u64() + 50).into(), rows.clone())
                    .unwrap();
                let execution = &mut current.executions[0];
                assert!(scope.verify(execution, &rows[1], active.clone()).is_err());
                for (field, value) in [
                    ("accountId", json!("foreign")),
                    ("orderRequestId", json!("unknown")),
                    ("priceType", json!("PRICE_TYPE_UNSPECIFIED")),
                    ("timeInForce", json!("TIME_IN_FORCE_FILL_AND_KILL")),
                    ("stages", json!([])),
                    ("executedCommission", money(fee + 1)),
                    ("executedOrderPrice", money(payment + 1)),
                ] {
                    let mut bad = active.clone();
                    bad[field] = value;
                    assert!(
                        scope
                            .verify_partial(execution, &rows[1], &bad, order)
                            .is_err(),
                        "{field}"
                    );
                }
                let confirmed = scope
                    .verify_partial(execution, &rows[1], &active, order)
                    .unwrap();
                current
                    .orders
                    .insert(execution.operation_id.clone(), confirmed);
                let terms = book.resolve(order.instrument(), at, at).unwrap();
                let listed = crate::orders::BrokerOrderObservation::decode_listed_derivative(
                    order,
                    active,
                    terms,
                    current.as_of,
                )
                .unwrap();
                let mut wrong = listed.clone();
                wrong.stages[0].trade_id = "other".into();
                assert!(
                    journal
                        .retain_partial_contract(current.clone(), &wrong)
                        .is_err()
                );
                assert!(journal.retain_contract_execution(current.clone()).is_err());
                let facts = journal
                    .retain_partial_contract(current.clone(), &listed)
                    .unwrap();
                assert_eq!(facts.len(), 1);
                assert_eq!(facts[0].commission, FillCommission::Unknown);
                assert_eq!(facts[0].last_qty.as_decimal(), Decimal::from(5));
                assert_eq!(facts[0].last_px.as_decimal(), Decimal::new(12, 1));
                drop(journal);
                let bytes = std::fs::read(path).unwrap();
                let query = GenerateFillReports::new(
                    UUID4::new(),
                    at,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                );
                assert!(OrderJournal::read_fill_reports(path, "account", anchor, &query).is_err());
                assert_eq!(
                    OrderJournal::read_execution_facts(
                        path,
                        "account",
                        anchor,
                        &query,
                        scope.instruments,
                        false
                    )
                    .unwrap(),
                    facts
                );
                journal = open();
                current.as_of = (at.as_u64() + 51).into();
                assert_eq!(
                    journal
                        .retain_partial_contract(current.clone(), &listed)
                        .unwrap(),
                    facts
                );
                assert_eq!(std::fs::read(path).unwrap(), bytes);
                let mut changed = current.clone();
                changed.executions[0].contract.as_mut().unwrap().fee_id = Some("changed".into());
                assert!(journal.retain_partial_contract(changed, &listed).is_err());
                let mut changed = history.clone();
                changed.executions[0].contract.as_mut().unwrap().fee_id = Some("changed".into());
                assert!(journal.retain_contract_execution(changed).is_err());
                assert_eq!(std::fs::read(path).unwrap(), bytes);
                partial_journal = Some(bytes);
                partial_cache = Some(crate::class_recovery::check_local_contract_replay(
                    path,
                    &class,
                    &journal,
                    &current,
                    &[],
                    cache,
                ));
            }

            if filled == 2
                && let Some(prefix) = &partial_journal
            {
                let prior_path = path.with_file_name("progress.jsonl");
                std::fs::write(&prior_path, prefix).unwrap();
                let mut prior =
                    OrderJournal::reopen_scoped(&prior_path, "account", anchor).unwrap();
                let fills = prior.retain_contract_execution(history.clone()).unwrap();
                assert_eq!(fills.len(), 2);
                drop(prior);
                let prior = OrderJournal::reopen_scoped(&prior_path, "account", anchor).unwrap();
                assert!(prior.pending().is_empty());
                crate::class_recovery::check_local_contract_replay(
                    &prior_path,
                    &class,
                    &prior,
                    &history,
                    &fills,
                    partial_cache.as_ref().unwrap(),
                );
            }
            let pending = std::fs::read(path).unwrap();

            for field in [
                "request",
                "fee",
                "cash",
                "position",
                "price",
                "instruction",
                "date",
                "quantity",
            ] {
                let mut bad = history.clone();
                let row = &mut bad.executions[0];
                match field {
                    "request" => bad.orders.get_mut("buy").unwrap().request_id = "other".into(),
                    "fee" => row.commission_nanos += 1,
                    "cash" => bad.cash_nanos -= 1,
                    "position" => bad.positions.clear(),
                    "date" => {
                        bad.orders.get_mut("buy").unwrap().placed_at = (at.as_u64() - 1).into();
                    }
                    "quantity" => row.trades[0].units += 1,
                    "price" | "instruction" => {
                        let mut changed = wire.clone();
                        if field == "price" {
                            changed["initialSecurityPrice"]["nano"] = json!(260_000_000);
                        } else {
                            changed["timeInForce"] = json!("TIME_IN_FORCE_UNSPECIFIED");
                        }
                        row.confirm_opening(&broker, item, &changed).unwrap();
                    }
                    _ => unreachable!(),
                }
                assert!(journal.retain_contract_execution(bad).is_err(), "{field}");
            }
            assert_eq!(std::fs::read(path).unwrap(), pending);
            let fills = journal.retain_contract_execution(history.clone()).unwrap();

            if filled == 2 {
                check_late_contract_stream(
                    &pending,
                    order.instrument(),
                    journal.latest(id).unwrap(),
                    |branch| {
                        branch
                            .retain_contract_execution(history.clone())
                            .map(|_| ())
                    },
                );
            }
            assert_eq!(fills.len(), usize::try_from(filled).unwrap());
            assert!(
                fills
                    .iter()
                    .all(|fill| fill.client_order_id == Some(order.client_order_id())
                        && fill.venue_order_id == broker.venue_order_id
                        && fill.last_qty.as_decimal() == Decimal::from(5))
            );
            assert_eq!(fills[0].last_px.as_decimal(), Decimal::new(12, 1));
            assert_eq!(
                fills
                    .iter()
                    .map(|fill| fill.commission.as_decimal())
                    .sum::<Decimal>(),
                Decimal::from_i128_with_scale(fee, 9)
            );
            drop(journal);
            let data = std::fs::read(path).unwrap();
            let mut journal = open();
            assert!(journal.pending().is_empty());

            if order.release_submission().is_some() {
                let event = order.contract_submission().unwrap();
                assert!(
                    journal
                        .verify_long_only_history(risk, event.trader_id, item)
                        .is_err()
                );
                assert!(
                    journal
                        .verify_cycle_history(risk, event.trader_id, item, 2)
                        .is_err()
                );
            } else {
                check_contract_reductions(path, &journal, &class, &history, true, None);
            }
            let latest = journal.latest(id).unwrap();
            assert_eq!(latest.lots_executed, filled);
            assert_eq!(
                latest.status,
                if filled == 2 {
                    crate::orders::BrokerOrderStatus::Filled
                } else {
                    crate::orders::BrokerOrderStatus::Cancelled
                }
            );
            let (retained, state, status) = crate::class_recovery::contract_replay_snapshot(
                path, &class, &journal, &history, &fills, cache,
            );

            if order.release_submission().is_none() {
                if filled == 2 {
                    if let Some((_, _, restart)) = snapshot {
                        restart(path, &class, cache, state, status, risk);
                    }
                    verify_contract_exit(
                        path,
                        &class,
                        &history,
                        risk,
                        cache,
                        (&rows, &wire, false),
                        snapshot.filter(|(_, triggered, _)| !triggered),
                    );
                    verify_contract_exit(
                        path,
                        &class,
                        &history,
                        risk,
                        cache,
                        (&rows, &wire, true),
                        snapshot.filter(|(_, triggered, _)| *triggered),
                    );
                }

                crate::class_execution::tests::check_long_only_exit(
                    path,
                    &class,
                    risk,
                    retained,
                    history.as_of,
                    None,
                    false,
                );
            } else {
                if journal.has_protective_exit() && filled == 2 {
                    if let Some((_, _, restart)) = snapshot {
                        restart(path, &class, cache, state, status, risk);
                    }
                    verify_contract_exit(
                        path,
                        &class,
                        &history,
                        risk,
                        cache,
                        (&rows, &wire, true),
                        snapshot,
                    );
                } else if let Some((expected, _, restart)) = snapshot
                    && filled == expected
                    && !journal.has_protective_exit()
                {
                    restart(path, &class, cache, state, status, risk);
                }
                let cached = retained.try_order_owned(&order.client_order_id()).unwrap();
                crate::recovery::verify_retained_release(
                    order,
                    &cached,
                    order.release_submission().unwrap(),
                )
                .unwrap();
            }

            if let Some(prior) = &partial_cache {
                crate::class_recovery::check_local_contract_replay(
                    path, &class, &journal, &history, &fills, prior,
                );
            }
            history.as_of = (history.as_of.as_u64() + 1).into();
            let repeated = journal.retain_contract_execution(history.clone()).unwrap();
            assert_eq!(repeated[0].ts_init, fills[0].ts_init);
            history.executions[0].contract.as_mut().unwrap().fee_id = Some("changed".into());
            assert!(journal.retain_contract_execution(history).is_err());
            drop(journal);
            let query = GenerateFillReports::new(
                UUID4::new(),
                at,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            );
            let restored =
                OrderJournal::read_fill_reports(path, "account", anchor, &query).unwrap();
            assert_eq!(restored.len(), fills.len());
            assert_eq!(restored[0].commission, fills[0].commission);
            assert_eq!(std::fs::read(path).unwrap(), data);
            let text = std::str::from_utf8(&data).unwrap();
            let changed = text.replace(r#""fee_id":"fee""#, r#""fee_id":"deposit""#);
            assert_ne!(changed, text);
            let broken = path.with_file_name("changed-settlement.jsonl");
            std::fs::write(&broken, changed).unwrap();
            assert!(OrderJournal::read_fill_reports(&broken, "account", anchor, &query).is_err());
        }
    }

    #[rstest::rstest]
    #[case::fixed(false)]
    #[case::floating(true)]
    fn production_bond_replays_dirty_settlement_and_executed_coupon_separately(
        #[case] floating: bool,
    ) {
        use nautilus_model::{
            financial::ExactMoney,
            reports::{ExecutionFillFact, FillCommission},
            types::Currency,
        };
        use serde_json::json;

        use crate::accounts::{Holding, ObservationWindow};

        let (mut verified, _) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Bond;
        verified.manifest.mapping.lot_size = 1;
        verified.manifest.mapping.price_precision = 3;
        let instrument = verified.manifest.mapping.instrument;
        let money =
            |units: &str, nano: i32| json!({"currency": "rub", "units": units, "nano": nano});
        verified.source = json!({"instrument": {
            "nominal": money("1000", 0), "initialNominal": money("1000", 0),
            "floatingCouponFlag": false, "amortizationFlag": false, "perpetualFlag": false
        }});

        if floating {
            verified.source["instrument"]["floatingCouponFlag"] = json!(true);
            verified.source["instrument"]["indexedNominalFlag"] = json!(false);
            verified.source["instrument"]["aciValue"] = money("27", 0);
        }
        let date =
            |text: &str| try_datetime_to_unix_nanos(text.parse::<Timestamp>().unwrap()).unwrap();
        let open = date("2026-12-10T00:00:00Z");
        let trade_at = "2026-12-11T12:00:00Z";
        let posted_at = "2026-12-14T09:00:00Z";
        let end = date("2026-12-14T10:00:00Z");
        let window = ObservationWindow {
            started_at: end,
            received_at: end,
        };
        let inventory = AccountObservation {
            account: "account".into(),
            positions_window: window,
            portfolio_window: window,
            holdings: vec![Holding {
                instrument,
                uid: "uid".into(),
                position_uid: "pos".into(),
                terms_id: "terms".into(),
                unblocked: 1,
                blocked: 0,
                quantity: 1,
            }],
            money: vec![ExactMoney {
                currency: Currency::RUB(),
                amount_nanos: 532_030_000_000,
            }],
            blocked_money: vec![],
            currency_rows: vec![],
            portfolio_rub: None,
            reported_cash_exposure_rub_nanos: None,
            bond_exposure_adjustment: Some(0),
            reported_daily_yield_rub_nanos: None,
            reported_portfolio_value: None,
            reported_averages: std::collections::HashMap::new(),
            bond_marks: std::collections::HashMap::new(),
            futures_margin: None,
        };
        let operations = vec![
            json!({"id":"deposit","brokerAccountId":"account","date":"2026-12-10T01:00:00Z",
                "type":"OPERATION_TYPE_INPUT","state":"OPERATION_STATE_EXECUTED","payment":money("1000", 0)}),
            json!({"id":"order","brokerAccountId":"account","date":trade_at,
                "type":"OPERATION_TYPE_BUY","state":"OPERATION_STATE_EXECUTED","payment":money("-501", -870_000_000),
                "commission":money("-1", -500_000_000),"accruedInt":money("2", 330_000_000),
                "instrumentUid":"uid","positionUid":"pos","quantity":"1","quantityDone":"1",
                "tradesInfo":{"trades":[{"num":"trade","date":trade_at,"quantity":"1",
                    "price":money("499", 540_000_000)}]}}),
            json!({"id":"fee","brokerAccountId":"account","date":trade_at,
                "type":"OPERATION_TYPE_BROKER_FEE","state":"OPERATION_STATE_EXECUTED",
                "parentOperationId":"order","payment":money("-1", -500_000_000)}),
            json!({"id":"coupon","brokerAccountId":"account","date":posted_at,
                "type":"OPERATION_TYPE_COUPON","state":"OPERATION_STATE_EXECUTED",
                "instrumentUid":"uid","positionUid":"pos","payment":money("35", 400_000_000)}),
        ];
        let mut indexed = verified.clone();
        indexed.source["instrument"]["indexedNominalFlag"] = json!(true);
        let err = replay_production(
            "account",
            open,
            end,
            operations.clone(),
            &inventory,
            &[indexed],
        )
        .unwrap_err();
        assert!(err.to_string().contains("coupon or indexation"));

        let mut history = replay_production(
            "account",
            open,
            end,
            operations.clone(),
            &inventory,
            std::slice::from_ref(&verified),
        )
        .unwrap();
        let trade = &history.executions[0].trades[0];
        assert_eq!(trade.price_nanos, 49_954_000_000);
        assert_eq!(
            history.executions[0].bond_cash.unwrap().dirty().unwrap(),
            501_870_000_000
        );
        assert_eq!(history.bond_coupons[0].amount_nanos, 35_400_000_000);
        let state = json!({
            "orderId":"order","orderRequestId":"request","orderType":"ORDER_TYPE_LIMIT",
            "instrumentUid":"uid","direction":"ORDER_DIRECTION_BUY","orderDate":trade_at,
            "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL","lotsExecuted":"1","lotsRequested":"1",
            "executedOrderPrice":money("501", 870_000_000),"executedCommission":money("1", 500_000_000),
            "stages":[{"tradeId":"trade","quantity":"1","price":money("499", 540_000_000),"executionTime":trade_at}]
        });
        let order = verify_order(&history.executions[0], &verified, state, true, false).unwrap();
        let at = trade.at;
        let fact = ExecutionFillFact {
            account_id: AccountId::from("TBANK_PRODUCTION-account"),
            instrument_id: instrument,
            venue_order_id: order.venue_order_id,
            trade_id: trade.id,
            order_side: OrderSide::Buy,
            last_qty: Quantity::from(1),
            last_px: Price::from("49.954"),
            commission: FillCommission::Final("1.50 RUB".parse().unwrap()),
            liquidity_side: LiquiditySide::NoLiquiditySide,
            client_order_id: None,
            venue_position_id: None,
            ts_event: at,
            ts_init: at,
        };
        history.orders.insert("order".into(), order);
        let baseline = ReconciledSpotHistory {
            account: "account".into(),
            opened_at: open,
            as_of: date("2026-12-11T11:00:00Z"),
            cash_nanos: 1_000_000_000_000,
            positions: HashMap::new(),
            executions: vec![],
            orders: HashMap::new(),
            contract_postings: None,
            bond_principal: vec![],
            bond_coupons: vec![],
            dividends: vec![],
            transfers: None,
        };
        baseline
            .verify_retained_extension(&history, &[fact], &HashSet::new())
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("coupon.jsonl");
        let mut journal = crate::order_journal::OrderJournal::create(&path, "account").unwrap();
        let mut before = history.clone();
        let credit = before.bond_coupons.pop().unwrap();
        before.as_of = credit.at;
        before.cash_nanos -= credit.amount_nanos;
        journal.retain_rest_spot_baseline(before.clone()).unwrap();
        let mut conflict = history.clone();
        conflict.cash_nanos += 1;
        assert!(journal.retain_rest_spot_baseline(conflict).is_err());
        let mut duplicate = history.clone();
        duplicate.cash_nanos += credit.amount_nanos;
        duplicate.bond_coupons.push(credit);
        assert!(journal.retain_rest_spot_baseline(duplicate).is_err());
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        drop(journal);
        let mut journal = crate::order_journal::OrderJournal::reopen(&path, "account").unwrap();
        before.as_of = history.as_of;
        assert!(journal.retain_rest_spot_baseline(before).is_err());
        journal.retain_rest_spot_baseline(history.clone()).unwrap();

        // A confirmed credit after local trading must not disappear or change
        // attribution on restart, even if the cash total remains unchanged.
        journal
            .admit_submit(crate::orders::tests::prepared())
            .unwrap();
        let mut later = history.clone();
        let mut posting = later.bond_coupons[0].clone();
        posting.operation_id = "next-coupon".into();
        posting.at = end;
        later.cash_nanos += posting.amount_nanos;
        later.bond_coupons.push(posting);
        later.as_of = UnixNanos::from(end.as_u64() + 1);
        journal.retain_spot_income(&later).unwrap();
        drop(journal);
        let len = path.metadata().unwrap().len();
        let mut journal = crate::order_journal::OrderJournal::reopen(&path, "account").unwrap();
        journal.retain_spot_income(&later).unwrap();
        assert_eq!(path.metadata().unwrap().len(), len);
        let mut omitted = history.clone();
        omitted.as_of = later.as_of;
        assert!(journal.verify_spot_income(&omitted).is_err());
        let mut revised = later.clone();
        revised.bond_coupons[1].instrument_id = InstrumentId::from("OTHER.MOEX");
        assert!(journal.retain_spot_income(&revised).is_err());
        assert_eq!(
            journal.rest_spot_baseline().unwrap().cash_nanos,
            history.cash_nanos
        );
        journal.verify_spot_income(&later).unwrap();

        let mut wrong = operations;
        wrong[1]["accruedInt"] = money("2", 340_000_000);
        assert!(replay_production("account", open, end, wrong, &inventory, &[verified]).is_err());
    }
    use crate::{
        accounts::{Holding, ObservationWindow},
        provider::InstrumentManifest,
    };

    #[rstest::rstest]
    fn legacy_request_observation_binds_placement_and_executions() {
        let at = try_datetime_to_unix_nanos("2026-01-03T10:00:00Z".parse().unwrap()).unwrap();
        let saved = HistoricalSpotOrder {
            venue_order_id: VenueOrderId::from("opening"),
            request_id: "old".into(),
            order_type: OrderType::Market,
            placed_at: at,
        };
        let execution = HistoricalSpotExecution {
            opening: None,
            contract: None,
            bond_cash: None,
            operation_id: "opening".into(),
            instrument_id: InstrumentId::from("TEST.MOEX"),
            side: OrderSide::Buy,
            commission_nanos: 0,
            trades: vec![HistoricalSpotTrade {
                id: TradeId::from("first"),
                at,
                units: 10,
                price_nanos: 10_000_000_000,
            }],
        };
        let money = |units| json!({"currency": "rub", "units": units});
        let state = json!({
            "orderId":"opening","orderRequestId":"new","orderType":"ORDER_TYPE_MARKET",
            "orderDate":"2026-01-03T10:00:00Z","instrumentUid":"uid",
            "direction":"ORDER_DIRECTION_BUY","executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
            "lotsExecuted":"1","lotsRequested":"1","executedOrderPrice":money(100),
            "executedCommission":money(0),
            "stages":[{"tradeId":"first","executionTime":"2026-01-03T10:00:00Z","price":money(10),"quantity":"1"}],
        });
        assert_eq!(saved.observed_request(&execution, &state).unwrap(), "new");

        let mut named = execution.clone();
        named.instrument_id = InstrumentId::from("TEST-TQBR.MOEX");
        let mut listing = state.clone();
        listing["ticker"] = json!("TEST");
        listing["classCode"] = json!("TQBR");
        assert_eq!(saved.observed_request(&named, &listing).unwrap(), "new");

        for field in ["ticker", "classCode"] {
            let mut changed = listing.clone();
            changed[field] = json!("OTHER");
            assert!(saved.observed_request(&named, &changed).is_err());
        }

        for (field, value) in [
            ("orderId", json!("other")),
            ("orderRequestId", json!("")),
            ("instrumentUid", json!("")),
            ("lotsRequested", json!("2")),
            ("lotsExecuted", json!("0")),
            ("executedOrderPrice", money(101)),
            ("executedCommission", money(1)),
            ("orderType", json!("ORDER_TYPE_LIMIT")),
            ("direction", json!("ORDER_DIRECTION_SELL")),
            ("orderDate", json!("2026-01-03T09:00:00Z")),
            (
                "executionReportStatus",
                json!("EXECUTION_REPORT_STATUS_NEW"),
            ),
            ("stages", json!([])),
        ] {
            let mut changed = state.clone();
            changed[field] = value;
            assert!(
                saved.observed_request(&execution, &changed).is_err(),
                "{field}"
            );
        }

        for (field, value) in [
            ("tradeId", json!("other")),
            ("price", money(11)),
            ("price", json!({"currency":"pt.", "units":"10"})),
            ("quantity", json!("0")),
            ("quantity", json!("2")),
            ("executionTime", json!("2026-01-03T11:00:00Z")),
        ] {
            let mut changed = state.clone();
            changed["stages"][0][field] = value;
            assert!(
                saved.observed_request(&execution, &changed).is_err(),
                "{field}"
            );
        }

        let mut split = execution.clone();
        let mut second = split.trades[0].clone();
        second.id = TradeId::from("second");
        second.units = 20;
        split.trades.push(second);
        let mut response = state.clone();
        response["lotsRequested"] = json!("4");
        response["lotsExecuted"] = json!("3");
        response["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        response["executedOrderPrice"] = money(300);
        let mut stage = response["stages"][0].clone();
        stage["tradeId"] = json!("second");
        stage["quantity"] = json!("2");
        response["stages"].as_array_mut().unwrap().insert(0, stage);
        assert!(saved.observed_request(&split, &response).is_ok());
        response["stages"][0]["quantity"] = json!("1");
        response["stages"][1]["quantity"] = json!("2");
        assert!(saved.observed_request(&split, &response).is_err());

        let mut bond = execution;
        bond.trades[0].price_nanos = 95_000_000_000;
        bond.bond_cash = Some(BondTradeCash {
            clean_nanos: 100_000_000_000,
            accrued_nanos: 1_000_000_000,
        });
        let mut quoted = state;
        quoted["executedOrderPrice"] = money(101);
        assert!(saved.observed_request(&bond, &quoted).is_ok());
        quoted["stages"][0]["price"] = money(11);
        assert!(saved.observed_request(&bond, &quoted).is_err());
        quoted["stages"][0]["price"] = json!({"currency":"pt.","units":"95"});
        assert!(saved.observed_request(&bond, &quoted).is_ok());
        quoted["stages"][0]["price"]["nano"] = json!(1);
        assert!(saved.observed_request(&bond, &quoted).is_err());
    }

    #[rstest::rstest]
    fn opening_order_requires_verified_terminal_quantities_and_explicit_limit_terms() {
        let (instrument, _) = crate::orders::tests::fixture();
        let at = try_datetime_to_unix_nanos("2026-01-03T10:00:00Z".parse().unwrap()).unwrap();
        let execution = HistoricalSpotExecution {
            opening: None,
            contract: None,
            bond_cash: None,
            operation_id: "opening".into(),
            instrument_id: instrument.manifest.mapping.instrument,
            side: OrderSide::Buy,
            commission_nanos: 3_000_000_000,
            trades: vec![HistoricalSpotTrade {
                id: TradeId::from("first"),
                at,
                units: 10,
                price_nanos: 10_000_000_000,
            }],
        };
        let money = |units| json!({"currency": "rub", "units": units});
        let mut state = json!({
            "orderId":"opening","orderRequestId":"request","orderType":"ORDER_TYPE_MARKET",
            "orderDate":"2026-01-03T10:00:00Z","instrumentUid":instrument.manifest.mapping.uid,
            "direction":"ORDER_DIRECTION_BUY","executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
            "lotsExecuted":"1","lotsRequested":"1","executedOrderPrice":money(100),
            "executedCommission":money(3)
        });
        let account = AccountId::from("TBANK_SANDBOX-account");
        let read = |state: &Value, requested| {
            let order = verify_order(&execution, &instrument, state.clone(), false, false)?;
            opening_order_report(
                account,
                &execution,
                &order,
                &instrument,
                state,
                requested,
                at,
            )
        };
        let full = read(&state, 10).unwrap();
        assert_eq!(full.order_status, OrderStatus::Filled);
        assert_eq!(full.time_in_force, TimeInForce::Day);
        assert!(full.price.is_none());
        assert_eq!(full.quantity, full.filled_qty);
        assert_eq!(full.filled_qty.as_decimal(), Decimal::TEN);
        assert!(read(&state, 20).is_err());
        state["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        assert!(read(&state, 10).is_err());
        state["lotsRequested"] = json!("2");
        let canceled = read(&state, 20).unwrap();
        assert_eq!(canceled.order_status, OrderStatus::Canceled);
        assert_eq!(canceled.quantity.as_decimal(), Decimal::from(20));
        assert_eq!(canceled.filled_qty.as_decimal(), Decimal::TEN);
        state["orderType"] = json!("ORDER_TYPE_LIMIT");
        state["initialSecurityPrice"] = money(11);
        assert!(read(&state, 20).is_err());
        state["timeInForce"] = json!(false);
        assert!(
            read(&state, 20)
                .unwrap_err()
                .to_string()
                .contains("invalid opening time in force type")
        );
        state["timeInForce"] = json!("TIME_IN_FORCE_FILL_OR_KILL");
        assert!(read(&state, 20).is_err());
        state["timeInForce"] = json!("TIME_IN_FORCE_FILL_AND_KILL");
        let limit = read(&state, 20).unwrap();
        assert_eq!(limit.time_in_force, TimeInForce::Ioc);
        assert_eq!(limit.price.unwrap().as_decimal(), Decimal::from(11));
        state["initialSecurityPrice"] = money(9);
        assert!(read(&state, 20).is_err());
        state["initialSecurityPrice"] = money(11);
        state["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
        assert!(read(&state, 20).is_err());
    }

    #[rstest::rstest]
    fn active_production_partial_fill_reconciles_posted_cash_without_inventing_trade_fees() {
        use nautilus_model::reports::{ExecutionFillFact, FillCommission};

        let (instrument, _) = crate::orders::tests::fixture();
        let instrument_id = instrument.manifest.mapping.instrument;
        let trade_id = TradeId::from("partial-trade");
        let venue = VenueOrderId::from("partial-order");
        let at = try_datetime_to_unix_nanos("2026-01-03T10:00:00Z".parse().unwrap()).unwrap();
        let execution = HistoricalSpotExecution {
            opening: None,
            contract: None,
            bond_cash: None,
            operation_id: venue.to_string(),
            instrument_id,
            side: OrderSide::Buy,
            commission_nanos: 3_000_000_000,
            trades: vec![HistoricalSpotTrade {
                id: trade_id,
                at,
                units: 10,
                price_nanos: 10_000_000_000,
            }],
        };
        let money = |units| json!({"currency": "rub", "units": units});
        let raw = json!({
            "orderId": venue, "orderRequestId": "request", "orderType": "ORDER_TYPE_LIMIT",
            "orderDate": "2026-01-03T10:00:00Z", "instrumentUid": instrument.manifest.mapping.uid,
            "direction": "ORDER_DIRECTION_BUY", "executionReportStatus": "EXECUTION_REPORT_STATUS_PARTIALLYFILL",
            "lotsExecuted": "1", "lotsRequested": "2", "executedOrderPrice": money(100),
            "executedCommission": money(3), "stages": [{"tradeId": trade_id,
                "price": money(10), "quantity": "1", "executionTime": "2026-01-03T10:00:00Z"}],
        });
        assert!(verify_order(&execution, &instrument, raw.clone(), true, false).is_err());
        assert!(verify_order(&execution, &instrument, raw.clone(), false, false).is_err());
        assert!(verify_order(&execution, &instrument, raw.clone(), false, true).is_ok());
        let confirmed = verify_order(&execution, &instrument, raw, true, true).unwrap();
        let baseline = ReconciledSpotHistory {
            contract_postings: None,
            bond_principal: vec![],
            bond_coupons: vec![],
            dividends: vec![],
            transfers: None,
            account: "account".into(),
            opened_at: 1_u64.into(),
            as_of: 2_u64.into(),
            cash_nanos: 1_000_000_000_000,
            positions: HashMap::new(),
            executions: vec![],
            orders: HashMap::new(),
        };
        let history = ReconciledSpotHistory {
            as_of: at,
            cash_nanos: 897_000_000_000,
            positions: HashMap::from([(instrument_id, Decimal::from(10))]),
            orders: HashMap::from([(execution.operation_id.clone(), confirmed)]),
            executions: vec![execution],
            ..baseline.clone()
        };
        let fact = ExecutionFillFact {
            account_id: AccountId::from("TBANK_PRODUCTION-account"),
            instrument_id,
            venue_order_id: venue,
            trade_id,
            order_side: OrderSide::Buy,
            last_qty: Quantity::from(10_u64),
            last_px: Price::from("10.00"),
            commission: FillCommission::Unknown,
            liquidity_side: LiquiditySide::NoLiquiditySide,
            client_order_id: Some(ClientOrderId::from("request")),
            venue_position_id: None,
            ts_event: at,
            ts_init: at,
        };
        let facts = [fact];
        let active = HashSet::from([venue]);
        assert!(
            baseline
                .verify_retained_extension(&history, &facts, &active)
                .is_ok()
        );
        assert!(
            baseline
                .verify_retained_extension(&history, &facts, &HashSet::new())
                .is_err()
        );
        let mut wrong_cash = history;
        wrong_cash.cash_nanos += 1;
        assert!(
            baseline
                .verify_retained_extension(&wrong_cash, &facts, &active)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case(OrderSide::Buy)]
    #[case(OrderSide::Sell)]
    fn contract_opening_preserves_clearing_identity_and_signed_native_positions(
        #[case] side: OrderSide,
    ) {
        use nautilus_model::{enums::AssetClass, instruments::FuturesContract};

        use crate::order_journal::OrderJournal;

        let (start, end, mut item, _, mut rows) = spot_fixture();
        let id = item.manifest.mapping.instrument;
        let (_, mut terms) = crate::orders::tests::bond_fixture();
        terms.instrument = id;
        terms.money.lot_size = Decimal::TEN;
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::new(25, 2),
        };
        item.manifest.family = InstrumentFamily::Future;
        item.manifest.expected_activation = Some(start);
        item.manifest.expected_expiry = Some(end);
        item.source = json!({"instrument":{"lastTradeDate":"2026-01-02T15:00:00Z"}});
        let book = TermsBook::new(vec![terms]).unwrap();
        let scope = ContractHistory {
            environment: Environment::Production,
            account: Environment::Production.account_id("account").unwrap(),
            opened: start,
            instruments: std::slice::from_ref(&item),
            book: &book,
        };
        let buy = side == OrderSide::Buy;
        rows[1]["type"] = json!(if buy {
            "OPERATION_TYPE_BUY"
        } else {
            "OPERATION_TYPE_SELL"
        });
        rows[1]["payment"]["units"] = json!(if buy { "-2500" } else { "2500" });
        rows[1]["tradesInfo"]["trades"][0]["price"]["currency"] = json!("pt.");
        rows.push(json!({
            "id":"clearing","brokerAccountId":"account","instrumentUid":"share",
            "state":"OPERATION_STATE_EXECUTED","date":"2026-01-02T12:00:00Z",
            "type":"OPERATION_TYPE_WRITING_OFF_VARMARGIN","payment":{"currency":"rub","units":"-8"}
        }));
        let mut history = scope.replay(end, rows.clone()).unwrap();
        let order = scope.verify(&history.executions[0], &rows[1], json!({
            "orderId":"buy","orderRequestId":"request","instrumentUid":"share",
            "orderDate":"2026-01-02T09:59:59Z","orderType":"ORDER_TYPE_LIMIT",
            "direction":if buy {"ORDER_DIRECTION_BUY"} else {"ORDER_DIRECTION_SELL"},
            "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
            "lotsRequested":"1","lotsExecuted":"1",
            "executedOrderPrice":{"currency":"rub","units":"2500"},
            "executedCommission":{"currency":"rub","units":"3"},
            "stages":[{"tradeId":"trade","quantity":"1","executionTime":"2026-01-02T10:00:00Z",
            "price":{"currency":"pt.","units":"10"}}]
        })).unwrap();
        history.orders.insert("buy".into(), order);
        assert_eq!(history.cash_nanos, 989_000_000_000);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("contracts.journal");
        let mut journal = OrderJournal::create_scoped(&path, "account", Some(id)).unwrap();
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen_scoped(&path, "account", Some(id)).unwrap();
        let retained = journal.rest_spot_baseline().unwrap();
        retained.verify_replay(&history).unwrap();
        assert_eq!(
            retained.contract_postings.as_ref().unwrap()["clearing"]["amount_nanos"],
            "-8000000000"
        );
        let facts = retained
            .opening_execution_facts(scope.account, scope.instruments)
            .unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].order_side, side);
        let future = FuturesContract::builder()
            .instrument_id(id)
            .raw_symbol(id.symbol)
            .asset_class(AssetClass::Index)
            .underlying("TEST".into())
            .activation_ns(start)
            .expiration_ns(end)
            .currency(Currency::RUB())
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .multiplier(Quantity::from(25))
            .lot_size(Quantity::from(10))
            .ts_event(start)
            .ts_init(start)
            .build()
            .unwrap();
        let native = HashMap::from([(id, InstrumentAny::FuturesContract(future))]);
        let trader = TraderId::from("TEST-001");
        let positions = retained
            .native_positions_for_account(scope.account, trader, &native)
            .unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(
            positions[0].signed_qty,
            if buy { Decimal::TEN } else { -Decimal::TEN }
        );
        assert!(positions[0].strategy_id.is_external());
        assert_eq!(positions[0].replay_events.len(), 1);
        assert!(retained.native_positions(trader, &native).is_err());
        check_contract_cash_restart(&scope, &history, rows.clone());
        rows[3]["id"] = json!("revised");
        let changed = scope.replay(end, rows).unwrap();
        assert_eq!(changed.cash_nanos, retained.cash_nanos);
        assert!(retained.verify_replay(&changed).is_err());
    }

    fn check_contract_cash_restart(
        scope: &ContractHistory<'_>,
        history: &ReconciledSpotHistory,
        mut rows: Vec<Value>,
    ) {
        use crate::order_journal::OrderJournal;

        let id = history.executions[0].instrument_id;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.journal");
        let mut journal = OrderJournal::create_scoped(&path, "account", Some(id)).unwrap();
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        let initial = std::fs::read(&path).unwrap();
        let later = try_datetime_to_unix_nanos("2026-01-03T02:00:00Z".parse().unwrap()).unwrap();
        let mut credit = rows[3].clone();
        credit["id"] = json!("credit");
        credit["date"] = json!("2026-01-03T01:00:00Z");
        credit["type"] = json!("OPERATION_TYPE_ACCRUING_VARMARGIN");
        credit["payment"] = json!({"currency":"rub","units":"8","nano":1});
        let mut debit = rows[3].clone();
        debit["id"] = json!("debit");
        debit["date"] = credit["date"].clone();
        debit["payment"]["nano"] = json!(-1);
        rows.extend([credit, debit]);
        let mut offset = scope.replay(later, rows).unwrap();
        offset.orders.clone_from(&history.orders);
        assert_eq!(offset.cash_nanos, history.cash_nanos);
        for change in 0..7 {
            let mut invalid = offset.clone();
            let postings = invalid.contract_postings.as_mut().unwrap();

            match change {
                0 => {
                    postings.remove("clearing");
                }
                1 => postings.get_mut("clearing").unwrap()["amount_nanos"] = json!("-1"),
                2 => postings.get_mut("credit").unwrap()["ts_event"] = json!(history.opened_at),
                3 => invalid.cash_nanos += 1,
                4 => invalid.executions[0].commission_nanos += 1,
                5 => invalid.orders.get_mut("buy").unwrap().request_id.push('2'),
                _ => {
                    let row = postings.remove("credit").unwrap();
                    postings.insert("deposit".into(), row);
                }
            }
            assert!(journal.retain_rest_spot_baseline(invalid).is_err());
        }
        assert_eq!(std::fs::read(&path).unwrap(), initial);
        journal.retain_rest_spot_baseline(offset.clone()).unwrap();
        let mut funded = offset;
        funded.as_of = UnixNanos::from(later.as_u64() + 10);
        funded.cash_nanos += 1;
        funded
            .transfers
            .as_mut()
            .unwrap()
            .push(CashTransferPosting {
                operation_id: "topup".into(),
                at: UnixNanos::from(later.as_u64() + 1),
                amount_nanos: 1,
            });
        let mut conflict = funded.clone();
        conflict
            .transfers
            .as_mut()
            .unwrap()
            .last_mut()
            .unwrap()
            .operation_id = history.contract_fee_ids().next().unwrap().clone();
        assert!(journal.retain_rest_spot_baseline(conflict).is_err());
        journal.retain_rest_spot_baseline(funded.clone()).unwrap();
        drop(journal);
        let postings = OrderJournal::read_variation_margin(&path, "account", id).unwrap();
        assert_eq!(postings.len(), 3);
        assert_eq!(postings[1].amount_nanos, 8_000_000_001);
        assert_eq!(postings[2].amount_nanos, -8_000_000_001);
        assert_eq!(
            OrderJournal::read_cash_transfers(&path, "account", id)
                .unwrap()
                .len(),
            2
        );
        let bytes = std::fs::read(&path).unwrap();
        let mut journal = OrderJournal::reopen_scoped(&path, "account", Some(id)).unwrap();
        let restored = journal.rest_spot_baseline().unwrap();
        restored.verify_replay(&funded).unwrap();
        let mut facts = restored
            .opening_execution_facts(scope.account, scope.instruments)
            .unwrap();
        journal.preserve_opening_time(&mut facts);
        assert_eq!(facts[0].ts_init, history.as_of);
        funded.as_of = UnixNanos::from(later.as_u64() + 100);
        journal.retain_rest_spot_baseline(funded).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }

    #[rstest::rstest]
    #[case(-10)]
    #[case(0)]
    fn signed_futures_opening_requires_point_evidence_and_matching_listing(#[case] points: i64) {
        let (start, end, mut item, _, mut rows) = spot_fixture();
        let (_, mut terms) = crate::orders::tests::bond_fixture();
        terms.instrument = item.manifest.mapping.instrument;
        terms.money.lot_size = Decimal::TEN;
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::new(25, 2),
        };
        item.manifest.family = InstrumentFamily::Future;
        item.manifest.expected_activation = Some(start);
        item.manifest.expected_expiry = Some(end);
        item.source = json!({"instrument":{"lastTradeDate":"2026-01-02T15:00:00Z"}});
        let book = TermsBook::new(vec![terms]).unwrap();
        let scope = ContractHistory {
            environment: Environment::Production,
            account: Environment::Production.account_id("account").unwrap(),
            opened: start,
            instruments: std::slice::from_ref(&item),
            book: &book,
        };
        let price = json!({"currency":"pt.", "units":points.to_string()});
        let amount = points * 250;
        rows[1]["payment"]["units"] = json!((-amount).to_string());
        rows[1]["tradesInfo"]["trades"][0]["price"] = price.clone();
        let mut history = scope.replay(end, rows.clone()).unwrap();
        assert_eq!(history.cash_nanos, 997_000_000_000);
        let execution = &history.executions[0];
        let mut state = json!({
            "orderId":"buy","orderRequestId":"request","instrumentUid":"share",
            "orderDate":"2026-01-02T09:59:59Z","orderType":"ORDER_TYPE_LIMIT",
            "direction":"ORDER_DIRECTION_BUY","executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
            "lotsRequested":"1","lotsExecuted":"1","timeInForce":"TIME_IN_FORCE_FILL_OR_KILL",
            "initialSecurityPrice":price,
            "executedOrderPrice":{"currency":"rub","units":amount.to_string()},
            "executedCommission":{"currency":"rub","units":"3"},
            "stages":[{"tradeId":"trade","quantity":"1","executionTime":"2026-01-02T10:00:00Z","price":price}]
        });
        let order = scope.verify(execution, &rows[1], state.clone()).unwrap();
        let read = |state: &Value| scope.order_report(execution, &order, &rows[1], state, end);
        let expected = Decimal::from(points);
        assert_eq!(read(&state).unwrap().price.unwrap().as_decimal(), expected);
        state["initialSecurityPrice"]["units"] = json!((points - 1).to_string());
        assert!(read(&state).is_err());
        state["stages"][0]["price"]["currency"] = json!("rub");
        assert!(scope.verify(execution, &rows[1], state).is_err());
        history.orders.insert("buy".into(), order);
        let restored: ReconciledSpotHistory =
            serde_json::from_slice(&serde_json::to_vec(&history).unwrap()).unwrap();
        assert_eq!(
            scope.reports(&restored).unwrap()[0].last_px.as_decimal(),
            expected
        );
        let facts =
            |items: &[VerifiedInstrument]| restored.opening_execution_facts(scope.account, items);
        assert_eq!(
            facts(scope.instruments).unwrap()[0].last_px.as_decimal(),
            expected
        );
        let mut other = item.clone();
        other.manifest.family = InstrumentFamily::Option;
        assert!(facts(std::slice::from_ref(&other)).is_err());
        other.manifest.family = InstrumentFamily::Share;
        let mut second = item.clone();
        second.manifest.mapping.instrument = InstrumentId::from("SECOND.MOEX");
        let mixed = ContractHistory {
            instruments: &[other, second],
            ..scope
        };
        assert!(
            mixed
                .reports(&restored)
                .unwrap_err()
                .to_string()
                .contains("invalid opening trade price")
        );
        rows[1]["tradesInfo"]["trades"][0]["price"]["currency"] = json!("rub");
        assert!(scope.replay(end, rows).is_err());
    }

    #[rstest::rstest]
    #[case(Environment::Production, 500, 497)]
    #[case(Environment::Sandbox, 100, 897)]
    fn option_fill_history_reconciles_exact_expiration_without_a_sale(
        #[case] environment: Environment,
        #[case] premium: i64,
        #[case] cash: i128,
    ) {
        let (start, end, mut item, _, mut rows) = spot_fixture();
        let (_, mut terms) = crate::orders::tests::bond_fixture();
        terms.instrument = item.manifest.mapping.instrument;
        terms.money.lot_size = Decimal::TEN;
        terms.money.quotation = QuoteConvention::CurrencyPerUnit;
        item.manifest.family = InstrumentFamily::Option;
        item.manifest.expected_activation = Some(start);
        item.manifest.expected_expiry = Some(end);
        item.source = json!({"instrument":{"lastTradeDate":"2026-01-02T15:00:00Z"}});
        item.manifest.expected_underlying_units = Some(Decimal::from(5));
        let book = TermsBook::new(vec![terms]).unwrap();
        let scope = ContractHistory {
            environment,
            account: environment.account_id("account").unwrap(),
            opened: start,
            instruments: std::slice::from_ref(&item),
            book: &book,
        };
        rows[1]["payment"]["units"] = json!((-premium).to_string());
        let mut operations: BTreeMap<_, _> = rows
            .into_iter()
            .map(|row| (row["id"].as_str().unwrap().to_owned(), row))
            .collect();
        let expiration = json!({
            "id":"a","brokerAccountId":"account","type":"OPERATION_TYPE_OPTION_EXPIRATION",
            "instrumentUid":"share","positionUid":"position","instrumentType":"option",
            "state":"OPERATION_STATE_EXECUTED","date":"2026-01-02T16:00:00Z",
            "quantity":"10","quantityDone":"10","quantityRest":"0",
            "payment":{"currency":"rub","units":"125","nano":0}
        });
        operations.insert("a".to_owned(), expiration.clone());
        let history = scope.replay_fill_history(end, &operations).unwrap();
        assert_eq!(history.cash_nanos, (cash + 125) * 1_000_000_000);
        assert!(history.positions.is_empty());
        assert_eq!(history.executions.len(), 1);
        assert_eq!(history.executions[0].side, OrderSide::Buy);
        assert!(
            scope
                .replay(end, operations.values().cloned().collect())
                .is_err()
        );
        let mut zero = expiration.clone();
        zero["payment"]["units"] = json!("0");
        operations.insert("a".to_owned(), zero);
        assert_eq!(
            scope
                .replay_fill_history(end, &operations)
                .unwrap()
                .cash_nanos,
            cash * 1_000_000_000
        );

        for (field, value) in [
            ("positionUid", json!("foreign")),
            ("brokerAccountId", json!("foreign")),
            ("instrumentUid", json!("foreign")),
            ("date", json!("2026-01-02T14:00:00Z")),
            ("commission", json!({"currency":"rub","units":"-1"})),
            ("payment", json!({"currency":"rub","units":"-1"})),
            ("tradesInfo", json!({"trades":[]})),
            ("quantityRest", json!("1")),
        ] {
            let mut bad = expiration.clone();
            bad[field] = value;
            operations.insert("a".to_owned(), bad);
            assert!(
                scope.replay_fill_history(end, &operations).is_err(),
                "{field}"
            );
        }
        let mut partial = expiration.clone();
        partial["quantity"] = json!("9");
        partial["quantityDone"] = json!("9");
        operations.insert("a".to_owned(), partial);
        assert!(scope.replay_fill_history(end, &operations).is_err());
        operations.insert("a".to_owned(), expiration.clone());
        let mut duplicate = expiration;
        duplicate["id"] = json!("b");
        operations.insert("b".to_owned(), duplicate);
        assert!(scope.replay_fill_history(end, &operations).is_err());
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, "pt.", 2500, 987)]
    #[case(InstrumentFamily::Option, "rub", 500, 487)]
    fn production_contract_history_requires_stages_and_settles_only_premiums(
        #[case] family: InstrumentFamily,
        #[case] currency: &str,
        #[case] gross: i64,
        #[case] cash: i128,
    ) {
        let (start, end, mut item, _, mut rows) = spot_fixture();
        let (_, mut terms) = crate::orders::tests::bond_fixture();
        terms.instrument = item.manifest.mapping.instrument;
        terms.money.lot_size = Decimal::TEN;
        terms.money.quotation = if family == InstrumentFamily::Future {
            QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            }
        } else {
            QuoteConvention::CurrencyPerUnit
        };
        item.manifest.family = family;
        item.manifest.expected_activation = Some(start);
        item.manifest.expected_expiry = Some(end);
        item.source = json!({"instrument":{"lastTradeDate":"2026-01-02T15:00:00Z"}});
        item.manifest.expected_underlying_units = Some(Decimal::from(5));
        let book = TermsBook::new(vec![terms]).unwrap();
        let scope = ContractHistory {
            environment: Environment::Production,
            account: Environment::Production.account_id("account").unwrap(),
            opened: start,
            instruments: std::slice::from_ref(&item),
            book: &book,
        };
        let mut withdrawal = rows[0].clone();
        withdrawal["id"] = json!("withdrawal");
        withdrawal["type"] = json!("OPERATION_TYPE_OUTPUT");
        withdrawal["payment"]["units"] = json!("-10");
        rows.push(withdrawal);
        rows[1]["payment"]["units"] = json!((-gross).to_string());
        rows[1]["tradesInfo"]["trades"][0]["price"]["currency"] = json!(currency);
        let mut history = scope.replay(end, rows.clone()).unwrap();
        assert_eq!(history.cash_nanos, cash * 1_000_000_000);
        let execution = &history.executions[0];
        let query = execution.order_query("account", scope.environment).unwrap();
        assert_eq!(query["orderId"], "buy");
        assert!(query["orderDate"].is_string());
        let mut order = json!({
            "orderId":"buy","orderRequestId":"request","instrumentUid":"share",
            "orderDate":"2026-01-02T09:59:59Z","orderType":"ORDER_TYPE_LIMIT",
            "direction":"ORDER_DIRECTION_BUY","executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
            "lotsRequested":"1","lotsExecuted":"1",
            "executedOrderPrice":{"currency":"rub","units":gross.to_string()},
            "executedCommission":{"currency":"rub","units":"3"}
        });
        assert!(scope.verify(execution, &rows[1], order.clone()).is_err());
        order["stages"] = json!([]);
        assert!(scope.verify(execution, &rows[1], order.clone()).is_err());
        order["stages"] = json!([{"tradeId":"trade","quantity":"1","executionTime":"2026-01-02T10:00:00Z",
            "price":{"currency":currency,"units":"10"}}]);
        let placed = scope.verify(execution, &rows[1], order.clone()).unwrap();
        check_derivative_order_report(
            &scope,
            execution,
            rows[1].clone(),
            order.clone(),
            end,
            currency,
        );
        history.orders.insert("buy".into(), placed);
        let fills = scope.reports(&history).unwrap();
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].account_id, scope.account);
        assert_eq!(fills[0].last_px.as_decimal(), Decimal::TEN);
        assert_eq!(fills[0].last_qty.as_decimal(), Decimal::TEN);
        assert_eq!(fills[0].commission.as_decimal(), Decimal::from(3));
        check_observer_fill_extension(&scope, &history, &rows, order.clone());
        check_mixed_contract_history(&scope, end, rows.clone(), &history, order.clone());
        check_contract_fill_grid(&scope, &history);
        check_settlement_restart(&scope, &history, &rows);
        check_opening_status_restart(&scope, &rows, order.clone(), end, currency);
        if family == InstrumentFamily::Option {
            check_native_option_grid(&item, scope.account, &history);
        }
        order["stages"][0]["tradeId"] = json!("other");
        assert!(scope.verify(execution, &rows[1], order).is_err());
        let mut bad = rows.clone();
        bad[1]["payment"]["units"] = json!("-100");
        assert!(scope.replay(end, bad).is_err());
        let mut late = rows.clone();
        late[1]["tradesInfo"]["trades"][0]["date"] = json!("2026-01-02T15:00:00.000000001Z");
        assert!(
            scope
                .replay(end, late)
                .unwrap_err()
                .to_string()
                .contains("final trading session")
        );
        rows[3]["type"] = json!("OPERATION_TYPE_DIVIDEND_TAX");
        assert!(scope.replay(end, rows).is_err());
    }

    fn check_mixed_order_coverage(
        scope: &ContractHistory<'_>,
        baseline: &ReconciledSpotHistory,
        history: &ReconciledSpotHistory,
        mut opening_state: Value,
        later_state: &Value,
    ) {
        let mut current = history.clone();
        let item = &scope.instruments[0];
        let currency = opening_state["stages"][0]["price"]["currency"].clone();
        opening_state["initialSecurityPrice"] = json!({"currency":currency,"units":"11"});
        opening_state["timeInForce"] = json!("TIME_IN_FORCE_DAY");

        for execution in &mut current.executions {
            let state = if execution.operation_id == "buy" {
                &opening_state
            } else {
                later_state
            };
            execution
                .confirm_opening(&current.orders[&execution.operation_id], item, state)
                .unwrap();
        }
        let mut cmd = GenerateOrderStatusReports::new(
            UUID4::new(),
            current.as_of,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let ids = HashSet::from(["buy"]);
        let read = |current: &ReconciledSpotHistory, cmd: &GenerateOrderStatusReports| {
            baseline.observed_order_coverage(
                current,
                scope.instruments,
                scope.account,
                (cmd, None),
                Some((baseline.as_of, &ids)),
            )
        };
        let coverage = read(&current, &cmd).unwrap();
        let later = VenueOrderId::from("additional");
        assert_eq!(coverage.missing_limit_price, [later]);
        assert_eq!(coverage.missing_time_in_force, [later]);
        assert_eq!(coverage.reports.len(), 1);
        let report = &coverage.reports[0];
        assert_eq!(report.client_order_id, Some(ClientOrderId::from("request")));
        assert_eq!(report.ts_last, baseline.as_of);
        assert_eq!(report.ts_init, current.as_of);
        assert!(coverage.into_reports().is_err());

        cmd.end = Some(baseline.as_of);
        let opening = read(&current, &cmd).unwrap();
        assert!(opening.is_complete());
        assert_eq!(opening.reports.len(), 1);
        current.orders.get_mut("additional").unwrap().placed_at = baseline.as_of;
        assert!(read(&current, &cmd).is_err());
    }

    fn check_observer_fill_extension(
        scope: &ContractHistory<'_>,
        history: &ReconciledSpotHistory,
        rows: &[Value],
        mut order: Value,
    ) {
        use crate::order_journal::OrderJournal;

        let mut prior = history.clone();
        prior.as_of = try_datetime_to_unix_nanos("2026-01-02T10:30:00Z".parse().unwrap()).unwrap();
        let id = prior.executions[0].instrument_id;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("observer.journal");
        let mut journal = OrderJournal::create_scoped(&path, "account", Some(id)).unwrap();
        journal.retain_rest_spot_baseline(prior.clone()).unwrap();
        let original = std::fs::read(&path).unwrap();
        let baseline = journal.rest_spot_baseline().unwrap();
        let old = history
            .opening_execution_facts(scope.account, scope.instruments)
            .unwrap();
        let funded_at =
            try_datetime_to_unix_nanos("2026-01-02T09:30:00Z".parse().unwrap()).unwrap();
        let funded = scope
            .replay(funded_at, vec![rows[0].clone(), rows[3].clone()])
            .unwrap();
        funded.verify_transfer_opening().unwrap();
        let first = funded
            .observer_fill_facts(history, old.clone(), false)
            .unwrap();
        assert_eq!(first.len(), 1);
        assert!(first[0].client_order_id.is_none());
        assert_eq!(first[0].ts_init, history.as_of);
        assert_eq!(first[0].venue_order_id, old[0].venue_order_id);
        assert!(
            baseline
                .observer_fill_facts(history, old, false)
                .unwrap()
                .is_empty()
        );

        // The second operation sorts ahead of the opening operation by ID.
        let mut operations = rows.to_vec();
        let mut buy = rows[1].clone();
        let mut fee = rows[2].clone();
        let at = "2026-01-02T11:00:00Z";
        buy["id"] = json!("additional");
        buy["date"] = json!(at);
        buy["tradesInfo"]["trades"][0]["num"] = json!("later");
        buy["tradesInfo"]["trades"][0]["date"] = json!(at);
        fee["id"] = json!("later-fee");
        fee["date"] = json!(at);
        fee["parentOperationId"] = json!("additional");
        operations.extend([buy.clone(), fee]);
        let opening_state = order.clone();
        order["orderId"] = json!("additional");
        order["orderRequestId"] = json!("later-request");
        order["orderDate"] = json!("2026-01-02T10:59:59Z");
        order["stages"][0]["tradeId"] = json!("later");
        order["stages"][0]["executionTime"] = json!(at);
        let mut next = scope.replay(history.as_of, operations).unwrap();
        let placed = scope
            .verify(&next.executions[0], &buy, order.clone())
            .unwrap();
        next.orders.clone_from(&history.orders);
        next.orders.insert("additional".into(), placed);
        check_mixed_order_coverage(scope, baseline, &next, opening_state, &order);
        let mut facts = next
            .opening_execution_facts(scope.account, scope.instruments)
            .unwrap();
        journal.preserve_opening_time(&mut facts);
        let delta = baseline
            .observer_fill_facts(&next, facts.clone(), false)
            .unwrap();
        assert_eq!(delta.len(), 1);
        assert_eq!(delta[0].venue_order_id, VenueOrderId::from("additional"));
        assert_eq!(delta[0].trade_id, TradeId::from("later"));
        assert_eq!(delta[0].ts_init, next.as_of);
        assert!(delta[0].client_order_id.is_none());
        let report = delta[0].clone().into_final_report().unwrap();
        assert_eq!(report.commission.as_decimal(), Decimal::from(3));
        assert_eq!(report.last_qty.as_decimal(), Decimal::TEN);
        let all = baseline
            .observer_fill_facts(&next, facts.clone(), true)
            .unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].ts_init, prior.as_of);
        assert_eq!(all[0].client_order_id, Some(ClientOrderId::from("request")));
        assert_eq!(all[1], delta[0]);
        assert!(baseline.verify_observer_refresh(&next).is_err());
        let mut bad = next.clone();
        bad.orders.get_mut("buy").unwrap().request_id = "other".into();
        assert!(
            baseline
                .observer_fill_facts(&bad, facts.clone(), false)
                .is_err()
        );
        let mut bad = next.clone();
        bad.orders.get_mut("additional").unwrap().placed_at = baseline.as_of;
        assert!(
            baseline
                .observer_fill_facts(&bad, facts.clone(), false)
                .is_err()
        );
        let mut bad = next.clone();
        bad.executions[1].commission_nanos += 1;
        assert!(baseline.observer_fill_facts(&bad, facts, false).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    fn check_missing_opening_terms(
        scope: &ContractHistory<'_>,
        state: &Value,
        rows: &[Value],
        end: UnixNanos,
        capture: impl Fn(&Value) -> ReconciledSpotHistory,
    ) {
        use crate::order_journal::OrderJournal;

        let id = scope.instruments[0].manifest.mapping.instrument;

        let funded_at =
            try_datetime_to_unix_nanos("2026-01-02T09:30:00Z".parse().unwrap()).unwrap();
        let funded = scope
            .replay(funded_at, vec![rows[0].clone(), rows[3].clone()])
            .unwrap();
        funded.verify_transfer_opening().unwrap();

        for (missing_tif, missing_price) in
            [(true, false), (false, true), (true, true), (false, false)]
        {
            let mut partial = state.clone();
            if missing_tif {
                partial["timeInForce"] = json!("TIME_IN_FORCE_UNSPECIFIED");
            }

            if missing_price {
                partial
                    .as_object_mut()
                    .unwrap()
                    .remove("initialSecurityPrice");
            }
            let history = capture(&partial);
            let venue = history.orders["buy"].venue_order_id;
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("opening.journal");
            let mut journal = OrderJournal::create_scoped(&path, "account", Some(id)).unwrap();
            journal.retain_rest_spot_baseline(history.clone()).unwrap();
            drop(journal);
            let original = std::fs::read(&path).unwrap();
            let mut query = GenerateOrderStatusReports::new(
                UUID4::new(),
                end,
                false,
                Some(id),
                Some(end),
                Some(end),
                None,
                None,
                None,
            );
            let read = |cmd: &GenerateOrderStatusReports, items: &[VerifiedInstrument]| {
                OrderJournal::read_opening_order_coverage(&path, "account", Some(id), cmd, items)
            };
            let coverage = read(&query, scope.instruments).unwrap();
            let complete = !missing_tif && !missing_price;
            assert_eq!(coverage.is_complete(), complete);
            assert_eq!(coverage.reports.len(), usize::from(complete));
            assert_eq!(
                coverage.missing_time_in_force,
                vec![venue; usize::from(missing_tif)]
            );
            assert_eq!(
                coverage.missing_limit_price,
                vec![venue; usize::from(missing_price)]
            );
            assert_eq!(
                OrderJournal::read_order_status_reports_with_opening(
                    &path,
                    "account",
                    Some(id),
                    &query,
                    scope.instruments
                )
                .is_ok(),
                complete
            );
            let opening = HashSet::from(["buy"]);
            let observe =
                |prior: &ReconciledSpotHistory, cmd: &GenerateOrderStatusReports, include: bool| {
                    prior.observed_order_coverage(
                        &history,
                        scope.instruments,
                        scope.account,
                        (cmd, None),
                        include.then_some((end, &opening)),
                    )
                };

            for (prior, include) in [(&history, true), (&funded, false)] {
                let fresh = observe(prior, &query, include).unwrap();
                assert_eq!(fresh.missing_time_in_force, coverage.missing_time_in_force);
                assert_eq!(fresh.missing_limit_price, coverage.missing_limit_price);
                assert_eq!(fresh.reports.len(), coverage.reports.len());
                if complete {
                    let report = &fresh.reports[0];
                    assert_eq!(report.client_order_id.is_some(), include);
                    assert_eq!(report.venue_order_id, venue);
                    assert_eq!(report.ts_last, end);
                    assert_eq!(report.time_in_force, TimeInForce::Ioc);
                    assert_eq!(report.order_status, OrderStatus::Canceled);
                }
                assert_eq!(fresh.into_reports().is_ok(), complete);
            }
            assert!(observe(&funded, &query, true).is_err());
            assert_eq!(
                funded
                    .subsequent_order_reports(
                        &history,
                        scope.instruments,
                        scope.account,
                        &query,
                        None
                    )
                    .is_ok(),
                complete
            );
            let mut wrong = scope.instruments[0].clone();
            wrong.manifest.mapping.uid.push('2');
            assert!(read(&query, &[wrong]).is_err());

            if !missing_price {
                let mut off_tick = scope.instruments[0].clone();
                off_tick.min_price_increment = Decimal::from(3);
                assert!(read(&query, &[off_tick]).is_err());
            }
            query.start = None;
            query.end = Some((end.as_u64() - 1).into());
            let later = observe(&funded, &query, false).unwrap();
            assert!(later.is_complete() && later.reports.is_empty());
            let excluded = read(&query, scope.instruments).unwrap();
            assert!(excluded.is_complete() && excluded.reports.is_empty());
            assert_eq!(std::fs::read(&path).unwrap(), original);
        }
    }

    fn check_observer_partial_order(
        scope: &ContractHistory<'_>,
        history: &ReconciledSpotHistory,
        rows: &[Value],
        query: &GenerateOrderStatusReports,
    ) {
        let end = history.as_of;
        let funded_at =
            try_datetime_to_unix_nanos("2026-01-02T09:30:00Z".parse().unwrap()).unwrap();
        let funded = scope
            .replay(funded_at, vec![rows[0].clone(), rows[3].clone()])
            .unwrap();
        funded.verify_transfer_opening().unwrap();
        let later = funded
            .subsequent_order_reports(history, scope.instruments, scope.account, query, None)
            .unwrap();
        assert_eq!(later.len(), 1);
        assert!(later[0].client_order_id.is_none());
        assert_eq!(later[0].venue_order_id, VenueOrderId::from("buy"));
        assert_eq!(later[0].quantity.as_decimal(), Decimal::from(20));
        assert_eq!(later[0].filled_qty.as_decimal(), Decimal::TEN);
        assert_eq!(later[0].order_status, OrderStatus::Canceled);
        assert_eq!(later[0].time_in_force, TimeInForce::Ioc);
        let facts = history
            .opening_execution_facts(scope.account, scope.instruments)
            .unwrap();
        let fills = funded.observer_fill_facts(history, facts, false).unwrap();
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].venue_order_id, later[0].venue_order_id);
        assert_eq!(fills[0].client_order_id, later[0].client_order_id);
        assert_eq!(fills[0].last_qty, later[0].filled_qty);
        assert!(
            history
                .subsequent_order_reports(history, scope.instruments, scope.account, query, None)
                .unwrap()
                .is_empty()
        );
        let mut canceled = later[0].clone();
        let verify = |row: &OrderStatusReport| {
            history.verify_observer_cancellations(std::slice::from_ref(row))
        };
        canceled.client_order_id = Some(ClientOrderId::from("other"));
        canceled.venue_order_id = VenueOrderId::from("other");
        assert!(verify(&canceled).is_err());
        canceled.filled_qty = Quantity::zero(0);
        verify(&canceled).unwrap();
        canceled.venue_order_id = later[0].venue_order_id;
        assert!(verify(&canceled).is_err());
        canceled.venue_order_id = VenueOrderId::from("other");
        let request = &history.orders.values().next().unwrap().request_id;
        canceled.client_order_id = Some(ClientOrderId::from(request.as_str()));
        assert!(verify(&canceled).is_err());
        canceled.client_order_id = None;
        assert!(verify(&canceled).is_err());

        let venue = later[0].venue_order_id;
        let select = |current: &ReconciledSpotHistory, cmd: &GenerateOrderStatusReports, target| {
            funded.subsequent_order_reports(
                current,
                scope.instruments,
                scope.account,
                cmd,
                Some(target),
            )
        };
        let single = select(history, query, venue).unwrap();
        assert_eq!(single.len(), 1);
        assert_eq!(single[0].venue_order_id, venue);
        assert_eq!(single[0].ts_last, end);
        assert_eq!(single[0].ts_init, end);
        let by_request = |current: &ReconciledSpotHistory, key: &str, venue, instrument| {
            let cmd = GenerateOrderStatusReport::new(
                UUID4::new(),
                end,
                instrument,
                Some(ClientOrderId::from(key)),
                venue,
                None,
                None,
                None,
            );
            funded.subsequent_order_by_request(current, scope.instruments, scope.account, &cmd)
        };
        let instrument = Some(later[0].instrument_id);
        for target in [None, Some(venue)] {
            let mut found = by_request(history, request, target, instrument).unwrap();
            assert!(found.client_order_id.is_none());
            found.report_id = single[0].report_id;
            assert_eq!(found, single[0]);
        }
        assert!(by_request(history, "unknown", Some(venue), instrument).is_err());
        assert!(by_request(history, request, Some(VenueOrderId::from("other")), None).is_err());
        assert!(
            by_request(
                history,
                request,
                None,
                Some(InstrumentId::from("OTHER.MOEX"))
            )
            .is_err()
        );
        let mut duplicate = history.clone();
        duplicate
            .orders
            .insert("duplicate".into(), history.orders["buy"].clone());
        assert!(by_request(&duplicate, request, None, None).is_err());
        let mut missing = history.clone();
        missing.executions[0].opening = None;
        assert!(select(&missing, query, venue).is_err());
        assert!(by_request(&missing, request, None, None).is_err());
        assert!(
            select(&missing, query, VenueOrderId::from("unknown"))
                .unwrap()
                .is_empty()
        );
        let mut earlier = query.clone();
        earlier.start = None;
        earlier.end = Some(funded_at);
        assert!(select(&missing, &earlier, venue).unwrap().is_empty());
        let mut foreign = history.clone();
        foreign.account = "other".into();
        assert!(select(&foreign, &earlier, venue).is_err());
    }

    fn check_opening_status_restart(
        scope: &ContractHistory<'_>,
        rows: &[Value],
        mut state: Value,
        end: UnixNanos,
        currency: &str,
    ) {
        use crate::order_journal::OrderJournal;

        let mut rows = rows.to_vec();
        rows[1]["quantity"] = json!("20");
        rows[1]["quantityRest"] = json!("10");
        state["lotsRequested"] = json!("2");
        state["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        state["timeInForce"] = json!("TIME_IN_FORCE_FILL_AND_KILL");
        state["initialSecurityPrice"] = json!({"currency":currency,"units":"11"});
        let capture = |state: &Value| {
            let mut history = scope.replay(end, rows.clone()).unwrap();
            let execution = &mut history.executions[0];
            let order = scope.verify(execution, &rows[1], state.clone()).unwrap();
            execution
                .confirm_opening(&order, &scope.instruments[0], state)
                .unwrap();
            history.orders.insert("buy".into(), order);
            history
        };
        let history = capture(&state);
        check_missing_opening_terms(scope, &state, &rows, end, capture);
        let mut inconsistent = history.clone();
        inconsistent.executions[0]
            .opening
            .as_mut()
            .unwrap()
            .requested_units += 10;
        assert!(inconsistent.verify_contract_payments().is_err());
        history
            .verify_replay(&scope.replay(end, rows.clone()).unwrap())
            .unwrap();
        let id = history.executions[0].instrument_id;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("statuses.journal");
        let mut journal = OrderJournal::create_scoped(&path, "account", Some(id)).unwrap();
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        drop(journal);
        let original = std::fs::read(&path).unwrap();
        let mut query = GenerateOrderStatusReports::new(
            UUID4::new(),
            end,
            false,
            Some(id),
            Some(end),
            Some(end),
            None,
            None,
            None,
        );
        check_observer_partial_order(scope, &history, &rows, &query);
        let read = |cmd: &GenerateOrderStatusReports, items: &[VerifiedInstrument]| {
            OrderJournal::read_order_status_reports_with_opening(
                &path,
                "account",
                Some(id),
                cmd,
                items,
            )
        };
        let reports = read(&query, scope.instruments).unwrap();
        assert_eq!(reports.len(), 1);
        let report = &reports[0];
        assert_eq!(report.order_status, OrderStatus::Canceled);
        assert_eq!(report.time_in_force, TimeInForce::Ioc);
        assert_eq!(report.quantity.as_decimal(), Decimal::from(20));
        assert_eq!(report.filled_qty.as_decimal(), Decimal::TEN);
        assert_eq!(report.price.unwrap().as_decimal(), Decimal::from(11));
        assert_eq!(report.ts_last, end);
        assert_eq!(report.ts_init, end);
        let mut wrong = scope.instruments[0].clone();
        wrong.manifest.mapping.uid.push('2');
        assert!(read(&query, &[wrong]).is_err());
        query.open_only = true;
        assert!(read(&query, scope.instruments).is_err());
        query.end = None;
        assert!(read(&query, scope.instruments).unwrap().is_empty());
        query.open_only = false;
        query.start = None;
        query.end = Some((end.as_u64() - 1).into());
        assert!(read(&query, scope.instruments).unwrap().is_empty());

        let mut journal = OrderJournal::reopen_scoped(&path, "account", Some(id)).unwrap();

        for (field, value) in [
            (
                "initialSecurityPrice",
                json!({"currency":currency,"units":"12"}),
            ),
            ("timeInForce", json!("TIME_IN_FORCE_DAY")),
            ("timeInForce", Value::Null),
        ] {
            let mut changed = state.clone();
            changed[field] = value;
            let revised = capture(&changed);
            assert!(history.verify_replay(&revised).is_err());
            assert!(journal.retain_rest_spot_baseline(revised).is_err());
        }
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    fn check_settlement_restart(
        scope: &ContractHistory<'_>,
        history: &ReconciledSpotHistory,
        rows: &[Value],
    ) {
        use crate::order_journal::OrderJournal;

        let id = history.executions[0].instrument_id;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settlement.journal");
        let mut journal = OrderJournal::create_scoped(&path, "account", Some(id)).unwrap();
        let mut serialized = serde_json::to_value(history).unwrap();
        serialized["executions"][0]["contract"]["payment_nanos"] = json!(1);
        let invalid = serde_json::from_value(serialized).unwrap();
        assert!(journal.retain_rest_spot_baseline(invalid).is_err());
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
        drop(journal);
        let initial = std::fs::read(&path).unwrap();
        let mut journal = OrderJournal::reopen_scoped(&path, "account", Some(id)).unwrap();
        let retained = journal.rest_spot_baseline().unwrap().clone();
        assert_eq!(retained.executions, history.executions);

        if scope.instruments[0].manifest.family == InstrumentFamily::Future {
            let at = retained.executions[0].trades[0].at;
            let mut terms = scope.book.resolve(id, at, at).unwrap().clone();
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(26, 2),
            };
            let book = TermsBook::new(vec![terms]).unwrap();
            let revised = ContractHistory {
                book: &book,
                ..*scope
            };
            let mut changed = rows.to_vec();
            changed[1]["payment"]["units"] = json!("-2600");
            let fresh = revised.replay(history.as_of, changed).unwrap();
            assert_eq!(fresh.cash_nanos, retained.cash_nanos);
            assert!(retained.verify_replay(&fresh).is_err());
        }
        let mut changed_fee = rows.to_vec();
        changed_fee[2]["id"] = json!("revised-fee");
        let mut changed_qty = rows.to_vec();
        changed_qty[1]["quantity"] = json!("20");
        changed_qty[1]["quantityRest"] = json!("10");
        for revised in [changed_fee, changed_qty] {
            let mut fresh = scope.replay(history.as_of, revised).unwrap();
            fresh.orders.clone_from(&history.orders);
            assert_eq!(fresh.cash_nanos, retained.cash_nanos);
            assert!(retained.verify_replay(&fresh).is_err());
            assert!(journal.retain_rest_spot_baseline(fresh).is_err());
        }
        let mut changed = scope.instruments[0].clone();
        changed.manifest.position_uid.push('2');
        assert!(
            history
                .opening_execution_facts(scope.account, &[changed])
                .is_err()
        );
        let mut legacy = history.clone();
        legacy.executions[0].contract = None;
        legacy.executions[0].opening = None;
        assert!(journal.retain_rest_spot_baseline(legacy.clone()).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), initial);
        drop(journal);

        let path = dir.path().join("legacy.journal");
        let mut journal = OrderJournal::create_scoped(&path, "account", Some(id)).unwrap();
        journal.retain_rest_spot_baseline(legacy).unwrap();
        drop(journal);
        let mut journal = OrderJournal::reopen_scoped(&path, "account", Some(id)).unwrap();
        journal.retain_rest_spot_baseline(history.clone()).unwrap();
    }

    fn check_native_option_grid(
        item: &VerifiedInstrument,
        account: AccountId,
        history: &ReconciledSpotHistory,
    ) {
        use nautilus_model::{
            enums::{AssetClass, ExerciseStyle, OptionKind, OptionPremiumStyle, SettlementType},
            instruments::OptionContract,
        };

        let id = item.manifest.mapping.instrument;
        let option = OptionContract::builder()
            .instrument_id(id)
            .raw_symbol(id.symbol)
            .asset_class(AssetClass::Equity)
            .underlying("TEST".into())
            .option_kind(OptionKind::Call)
            .strike_price(Price::from("100"))
            .strike_currency(Currency::RUB())
            .quote_currency(Currency::RUB())
            .settlement_currency(Currency::RUB())
            .premium_style(OptionPremiumStyle::Upfront)
            .exercise_style(ExerciseStyle::European)
            .settlement_type(SettlementType::Cash)
            .activation_ns(item.manifest.expected_activation.unwrap())
            .expiration_ns(item.manifest.expected_expiry.unwrap())
            .price_precision(2)
            .price_increment(Price::from("0.05"))
            .multiplier(Quantity::from(5))
            .lot_size(Quantity::from(10))
            .ts_event(history.as_of)
            .ts_init(history.as_of)
            .build()
            .unwrap();
        let mut wrong = option.clone();
        wrong.multiplier = Quantity::from(6);
        let mismatch = HashMap::from([(id, InstrumentAny::OptionContract(wrong))]);
        assert!(
            history
                .native_positions_for_account(account, TraderId::from("TEST-001"), &mismatch)
                .is_err()
        );
        let native = HashMap::from([(id, InstrumentAny::OptionContract(option))]);
        let replay = |ledger: &ReconciledSpotHistory| {
            ledger.native_positions_for_account(account, TraderId::from("TEST-001"), &native)
        };
        let positions = replay(history).unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].signed_qty, Decimal::TEN);
        let mut changed = history.clone();
        changed.executions[0].trades[0].price_nanos += 10_000_000;
        assert!(
            replay(&changed)
                .unwrap_err()
                .to_string()
                .contains("invalid opening contract tick")
        );
        let mut changed = history.clone();
        changed.executions[0].trades[0].units = 9;
        changed.positions.insert(id, Decimal::from(9));
        assert!(
            replay(&changed)
                .unwrap_err()
                .to_string()
                .contains("invalid opening contract lot")
        );
    }

    fn check_contract_fill_grid(scope: &ContractHistory<'_>, history: &ReconciledSpotHistory) {
        let mut item = scope.instruments[0].clone();
        item.min_price_increment = Decimal::new(5, 2);
        let scoped = ContractHistory {
            instruments: std::slice::from_ref(&item),
            ..*scope
        };
        let check = |ledger: &ReconciledSpotHistory, expected: &str| {
            let error = scoped.reports(ledger).unwrap_err();
            assert!(error.to_string().contains(expected));
            let error = ledger
                .opening_execution_facts(scoped.account, scoped.instruments)
                .unwrap_err();
            assert!(error.to_string().contains(expected));
        };
        assert_eq!(scoped.reports(history).unwrap().len(), 1);
        let mut changed = history.clone();
        changed.executions[0].trades[0].price_nanos += 10_000_000;
        check(&changed, "invalid opening contract tick");
        let mut changed = history.clone();
        let mut split = changed.executions[0].trades[0].clone();
        split.units = 1;
        split.id = TradeId::from("other");
        changed.executions[0].trades[0].units -= 1;
        changed.executions[0].trades.push(split);
        check(&changed, "invalid opening contract lot");
    }

    fn check_derivative_order_report(
        scope: &ContractHistory<'_>,
        execution: &HistoricalSpotExecution,
        mut row: Value,
        mut state: Value,
        observed: UnixNanos,
        currency: &str,
    ) {
        let read = |row: &Value, state: &Value| {
            let order = scope.verify(execution, row, state.clone())?;
            scope.order_report(execution, &order, row, state, observed)
        };
        assert!(read(&row, &state).is_err());
        state["timeInForce"] = json!("TIME_IN_FORCE_FILL_OR_KILL");
        state["initialSecurityPrice"] = json!({"currency":currency,"units":"11"});
        let filled = read(&row, &state).unwrap();
        assert_eq!(filled.order_status, OrderStatus::Filled);
        assert_eq!(filled.time_in_force, TimeInForce::Fok);
        assert_eq!(filled.price.unwrap().as_decimal(), Decimal::from(11));
        assert_eq!(filled.filled_qty.as_decimal(), Decimal::TEN);
        assert_eq!(filled.filled_qty, filled.quantity);
        assert_eq!(filled.ts_init, observed);
        assert_eq!(filled.ts_last, observed);
        assert_eq!(filled.account_id, scope.account);
        assert_eq!(filled.venue_order_id.as_str(), "buy");
        assert_eq!(filled.client_order_id.unwrap().as_str(), "request");
        state["initialSecurityPrice"]["currency"] =
            json!(if currency == "rub" { "pt." } else { "rub" });
        assert!(read(&row, &state).is_err());
        state["initialSecurityPrice"] = json!({"currency":currency,"units":"11","nano":1});
        assert!(read(&row, &state).is_err());
        state["initialSecurityPrice"] = json!({"currency":currency,"units":"9"});
        assert!(read(&row, &state).is_err());
        state["initialSecurityPrice"]["units"] = json!("10");
        state["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        assert!(scope.verify(execution, &row, state.clone()).is_err());
        state["lotsRequested"] = json!("2");
        assert!(read(&row, &state).is_err());
        row["quantity"] = json!("20");
        row["quantityRest"] = json!("10");
        assert!(scope.verify(execution, &row, state.clone()).is_err());
        assert!(read(&row, &state).is_err());
        state["timeInForce"] = json!("TIME_IN_FORCE_FILL_AND_KILL");
        let partial = read(&row, &state).unwrap();
        assert_eq!(partial.order_status, OrderStatus::Canceled);
        assert_eq!(partial.time_in_force, TimeInForce::Ioc);
        assert_eq!(partial.quantity.as_decimal(), Decimal::from(20));
        assert_eq!(partial.filled_qty.as_decimal(), Decimal::TEN);
    }

    fn check_contract_ledger_rejects_changes(
        history: &ReconciledSpotHistory,
        scope: &ContractHistory<'_>,
    ) {
        use crate::order_journal::OrderJournal;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mixed.journal");
        let id = history.executions[0].instrument_id;
        let mut journal = OrderJournal::create_scoped(&path, "account", Some(id)).unwrap();
        let original = std::fs::read(&path).unwrap();
        let mut reject = |changed: ReconciledSpotHistory| {
            assert!(
                changed
                    .opening_execution_facts(scope.account, scope.instruments)
                    .is_err()
            );
            assert!(journal.retain_rest_spot_baseline(changed).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), original);
        };
        let mut changed = history.clone();
        changed.cash_nanos += 1;
        reject(changed);
        let mut changed = history.clone();
        changed.positions.remove(&id);
        reject(changed);
        let mut changed = history.clone();
        changed.executions[0].commission_nanos += 1;
        reject(changed);
        let mut changed = history.clone();
        changed.executions[1].trades[0].price_nanos += 1;
        reject(changed);

        // A matched pair leaves the wallet unchanged. Both operations still
        // need a preceding future, including for account-wide postings.
        let mut clearing = history.clone();
        let postings = clearing.contract_postings.as_mut().unwrap();

        for (kind, amount) in [
            ("OPERATION_TYPE_ACCRUING_VARMARGIN", "1"),
            ("OPERATION_TYPE_WRITING_OFF_VARMARGIN", "-1"),
        ] {
            postings.insert(
                kind.into(),
                json!({
                    "type":kind, "amount_nanos":amount, "closed_quantity":null,
                    "instrument_id":history.executions[1].instrument_id, "ts_event":history.as_of
                }),
            );
        }
        reject(clearing.clone());

        for row in clearing.contract_postings.as_mut().unwrap().values_mut() {
            row["instrument_id"] = Value::Null;
        }

        if scope.instruments[0].manifest.family == InstrumentFamily::Option {
            reject(clearing);
            journal.retain_rest_spot_baseline(history.clone()).unwrap();
        } else {
            journal.retain_rest_spot_baseline(clearing).unwrap();
        }
    }

    fn check_mixed_contract_history(
        scope: &ContractHistory<'_>,
        end: UnixNanos,
        mut rows: Vec<Value>,
        history: &ReconciledSpotHistory,
        mut order: Value,
    ) {
        let (_, _, mut share, _, mut trades) = spot_fixture();
        let id = InstrumentId::from("SECOND.MOEX");
        share.manifest.mapping.instrument = id;
        share.manifest.mapping.uid = "second".into();
        share.manifest.position_uid = "second-position".into();
        let (mut issue, _) = crate::orders::tests::bond_fixture();
        let bond = InstrumentId::from("BOND.MOEX");
        issue.manifest.mapping.instrument = bond;
        issue.manifest.mapping.uid = "bond".into();
        issue.manifest.position_uid = "bond-position".into();
        let items = [scope.instruments[0].clone(), share, issue];
        let mixed = ContractHistory {
            instruments: &items,
            ..*scope
        };
        trades[1]["id"] = json!("stock");
        trades[1]["instrumentUid"] = json!("second");
        trades[1]["positionUid"] = json!("second-position");
        trades[2]["id"] = json!("stock-fee");
        trades[2]["parentOperationId"] = json!("stock");
        let unmixed = mixed.replay(end, trades.clone()).unwrap();
        assert_eq!(unmixed.cash_nanos, 897_000_000_000);
        assert!(unmixed.contract_postings.is_none());
        rows.extend(trades[1..].iter().cloned());
        let mut opening = mixed.replay(end, rows.clone()).unwrap();
        assert_eq!(opening.cash_nanos, history.cash_nanos - 103_000_000_000);
        assert_eq!(opening.positions[&id], Decimal::TEN);
        assert!(opening.contract_postings.is_some());
        order["orderId"] = json!("stock");
        order["orderRequestId"] = json!("stock-req");
        order["instrumentUid"] = json!("second");
        order["executedOrderPrice"]["units"] = json!("100");
        order["stages"][0]["price"]["currency"] = json!("rub");
        let placed = mixed
            .verify(&opening.executions[1], &rows[4], order)
            .unwrap();
        opening.orders.clone_from(&history.orders);
        opening.orders.insert("stock".into(), placed);
        check_contract_ledger_rejects_changes(&opening, &mixed);
        let facts = opening
            .opening_execution_facts(scope.account, &items)
            .unwrap();
        assert_eq!(facts.len(), 2);
        assert!(scope.replay(end, rows.clone()).is_err());
        let later = try_datetime_to_unix_nanos("2026-01-03T02:00:00Z".parse().unwrap()).unwrap();
        let mut credited = rows.clone();
        credited.push(json!({
            "id":"coupon","brokerAccountId":"account","instrumentUid":"bond",
            "positionUid":"bond-position","date":"2026-01-03T01:00:00Z",
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_COUPON",
            "payment":{"currency":"rub","units":"5"}
        }));
        let mut confirmed = mixed.replay(later, credited).unwrap();
        confirmed.orders.clone_from(&opening.orders);
        let update = opening.contract_cash_update(&confirmed).unwrap().unwrap();
        update.install(&mut opening);
        opening.verify_replay(&confirmed).unwrap();
        assert_eq!(opening.bond_income(bond).unwrap(), 5_000_000_000);
        confirmed.bond_coupons[0].amount_nanos += 1;
        confirmed.cash_nanos += 1;
        assert!(opening.contract_cash_update(&confirmed).is_err());
        let sandbox = ContractHistory {
            environment: Environment::Sandbox,
            account: Environment::Sandbox.account_id("account").unwrap(),
            ..mixed
        };
        assert!(sandbox.replay(end, rows).is_err());
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, "pt.", 2500, 997)]
    #[case(InstrumentFamily::Option, "rub", 100, 897)]
    fn derivative_history_checks_contract_amounts_and_preserves_quotes(
        #[case] family: InstrumentFamily,
        #[case] currency: &str,
        #[case] gross: i64,
        #[case] cash: i128,
    ) {
        let (start, end, mut item, _, mut rows) = spot_fixture();
        let (_, mut terms) = crate::orders::tests::bond_fixture();
        terms.instrument = item.manifest.mapping.instrument;
        terms.money.lot_size = Decimal::from(10);
        terms.money.quotation = if family == InstrumentFamily::Future {
            QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            }
        } else {
            QuoteConvention::CurrencyPerUnit
        };
        item.manifest.family = family;
        item.manifest.expected_activation = Some(start);
        item.manifest.expected_expiry = Some(end);
        item.source = json!({"instrument":{"lastTradeDate":"2026-01-02T15:00:00Z"}});
        let book = TermsBook::new(vec![terms]).unwrap();
        let scope = ContractHistory {
            environment: Environment::Sandbox,
            account: AccountId::from("TBANK_SANDBOX-account"),
            opened: start,
            instruments: std::slice::from_ref(&item),
            book: &book,
        };
        rows[1]["payment"]["units"] = json!((-gross).to_string());
        rows[1]["tradesInfo"]["trades"][0]["price"]["currency"] = json!(currency);
        let mut history = scope.replay(end, rows.clone()).unwrap();
        assert_eq!(history.cash_nanos, cash * 1_000_000_000);
        assert!(scope.reports(&history).is_err());
        let execution = &history.executions[0];
        let mut raw = json!({
            "orderId":"buy", "orderRequestId":"request", "instrumentUid":"share",
            "orderDate":"2026-01-02T09:59:59Z", "orderType":"ORDER_TYPE_LIMIT",
            "direction":"ORDER_DIRECTION_BUY", "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
            "lotsRequested":"1", "lotsExecuted":"1", "stages":[],
            "executedOrderPrice":{"currency":"rub","units":gross.to_string()},
            "executedCommission":{"currency":"rub","units":"3"}
        });
        let order = scope.verify(execution, &rows[1], raw.clone()).unwrap();
        history.orders.insert("buy".into(), order);
        let fills = scope.reports(&history).unwrap();
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].last_px.as_decimal(), Decimal::TEN);
        assert_eq!(fills[0].last_qty.as_decimal(), Decimal::TEN);
        assert_eq!(fills[0].commission.as_decimal(), Decimal::from(3));
        raw["stages"] = json!([{"tradeId":"trade","quantity":"1","executionTime":"2026-01-02T10:00:00Z",
            "price":{"currency":currency,"units":"11"}}]);
        assert!(scope.verify(execution, &rows[1], raw.clone()).is_err());
        raw["stages"] = json!([]);
        raw["executedOrderPrice"]["units"] = json!("99");
        assert!(scope.verify(execution, &rows[1], raw).is_err());
        assert!(scope.replay(end, rows[..2].to_vec()).is_err());
        let mut wrong = rows.clone();
        wrong[1]["payment"]["units"] = json!("-99");
        assert!(scope.replay(end, wrong).is_err());
        let mut wrong = rows.clone();
        wrong[1]["tradesInfo"]["trades"][0]["price"]["currency"] = json!("usd");
        assert!(scope.replay(end, wrong).is_err());

        let mut margin = rows[0].clone();
        margin["id"] = json!("margin");
        margin["type"] = json!("OPERATION_TYPE_WRITING_OFF_VARMARGIN");
        margin["payment"]["units"] = json!("-8");
        margin["instrumentUid"] = json!("share");
        rows.push(margin);
        assert!(scope.replay(end, rows.clone()).is_err());
        rows[3]["date"] = json!("2026-01-02T12:00:00Z");
        let later = scope.replay(end, rows);
        if family == InstrumentFamily::Future {
            let later = later.unwrap();
            assert_eq!(later.cash_nanos, (cash - 8) * 1_000_000_000);
            assert!(history.verify_replay(&later).is_err());
        } else {
            assert!(later.is_err());
        }
    }

    #[rstest::rstest]
    fn mixed_derivative_funding_requires_complete_transfer_evidence() {
        let (start, end, share, _, rows) = spot_fixture();
        let (mut contract, terms) = crate::orders::tests::fixture();
        contract.manifest.family = InstrumentFamily::Future;
        let listings = [contract, share];
        let scope = ContractHistory {
            environment: Environment::Production,
            account: Environment::Production.account_id("account").unwrap(),
            opened: start,
            instruments: &listings,
            book: &TermsBook::new(vec![terms]).unwrap(),
        };
        let history = scope.replay(end, vec![rows[0].clone()]).unwrap();
        history.verify_transfer_opening().unwrap();
        assert!(
            history
                .opening_execution_facts(scope.account, &listings)
                .unwrap()
                .is_empty()
        );
        assert!(
            history
                .opening_execution_facts(scope.account, &listings[1..])
                .is_err()
        );
        assert!(
            scope
                .replay(end, vec![])
                .unwrap()
                .verify_transfer_opening()
                .is_err()
        );
        let mut invalid = history.clone();
        invalid.transfers = None;
        assert!(invalid.verify_transfer_opening().is_err());
        let mut invalid = history.clone();
        invalid.cash_nanos += 1;
        assert!(invalid.verify_transfer_opening().is_err());
        let mut invalid = history.clone();
        invalid
            .positions
            .insert(listings[0].manifest.mapping.instrument, Decimal::ONE);
        assert!(invalid.verify_transfer_opening().is_err());
        let mut invalid = history.clone();
        invalid
            .contract_postings
            .as_mut()
            .unwrap()
            .insert("clearing".into(), json!({}));
        assert!(invalid.variation_margin_postings().is_err());
        let mut invalid = history;
        invalid.transfers.as_mut().unwrap()[0].at = UnixNanos::default();
        assert!(invalid.verify_transfer_opening().is_err());
    }

    pub(crate) fn spot_fixture() -> (
        UnixNanos,
        UnixNanos,
        VerifiedInstrument,
        AccountObservation,
        Vec<Value>,
    ) {
        let start = try_datetime_to_unix_nanos("2026-01-01T00:00:00Z".parse().unwrap()).unwrap();
        let end = try_datetime_to_unix_nanos("2026-01-03T00:00:00Z".parse().unwrap()).unwrap();
        let window = ObservationWindow {
            started_at: end,
            received_at: end,
        };
        let instrument = InstrumentId::from("SBER.MOEX");
        let verified = VerifiedInstrument {
            manifest: serde_json::from_value::<InstrumentManifest>(json!({
                "mapping": {
                    "instrument": "SBER.MOEX", "uid": "share",
                    "lot_size": 10, "price_precision": 2, "size_precision": 0
                },
                "family": "share", "position_uid": "position", "ticker": "SBER",
                "class_code": "TQBR", "exchange": "MOEX"
            }))
            .unwrap(),
            terms_id: "terms".into(),
            min_price_increment: Decimal::new(1, 2),
            observed_at: end,
            api_trade_available: true,
            buy_available: true,
            sell_available: true,
            source: Value::Null,
        };
        let inventory = AccountObservation {
            account: "account".into(),
            positions_window: window,
            portfolio_window: window,
            holdings: vec![Holding {
                instrument,
                uid: "share".into(),
                position_uid: "position".into(),
                terms_id: "terms".into(),
                unblocked: 10,
                blocked: 0,
                quantity: 10,
            }],
            money: vec![ExactMoney {
                currency: "RUB".parse::<Currency>().unwrap(),
                amount_nanos: 897_000_000_000,
            }],
            blocked_money: vec![],
            currency_rows: vec![],
            portfolio_rub: None,
            reported_cash_exposure_rub_nanos: None,
            bond_exposure_adjustment: Some(0),
            reported_daily_yield_rub_nanos: None,
            reported_portfolio_value: None,
            reported_averages: std::collections::HashMap::new(),
            bond_marks: std::collections::HashMap::new(),
            futures_margin: None,
        };
        let operations = vec![
            json!({
                "id": "deposit", "brokerAccountId": "account", "date": "2026-01-02T00:00:00Z",
                "type": "OPERATION_TYPE_INPUT", "state": "OPERATION_STATE_EXECUTED",
                "payment": {"currency": "rub", "units": "1000"}
            }),
            json!({
                "id": "buy", "brokerAccountId": "account", "date": "2026-01-02T10:00:00Z",
                "type": "OPERATION_TYPE_BUY", "state": "OPERATION_STATE_EXECUTED",
                "instrumentUid": "share", "positionUid": "position",
                "quantity": "10", "quantityDone": "10",
                "payment": {"currency": "rub", "units": "-100"},
                "commission": {"currency": "rub", "units": "-3"},
                "tradesInfo": {"trades": [{
                    "num": "trade", "date": "2026-01-02T10:00:00Z", "quantity": "10",
                    "price": {"currency": "rub", "units": "10"}
                }]}
            }),
            json!({
                "id": "fee", "brokerAccountId": "account", "date": "2026-01-02T10:00:01Z",
                "type": "OPERATION_TYPE_BROKER_FEE", "state": "OPERATION_STATE_EXECUTED",
                "parentOperationId": "buy", "payment": {"currency": "rub", "units": "-3"}
            }),
        ];
        (start, end, verified, inventory, operations)
    }

    #[rstest::rstest]
    fn production_indexed_listing_preserves_cash_history_and_opening_without_fills() {
        let (start, end, share, inventory, rows) = spot_fixture();
        let (mut indexed, _) = crate::orders::tests::bond_fixture();
        indexed.manifest.mapping.instrument = InstrumentId::from("SU52004RMFS7-TQOB.MOEX");
        indexed.source["instrument"]["indexedNominalFlag"] = json!(true);
        indexed.source["instrument"]["nominal"]["units"] = json!("1527");
        let expected = replay_production(
            "account",
            start,
            end,
            rows.clone(),
            &inventory,
            std::slice::from_ref(&share),
        )
        .unwrap();
        let instruments = [share, indexed];
        let opening = cash_opening(start, end, &rows, &inventory, &instruments).unwrap();
        assert_eq!(opening.cash_rub_nanos, expected.cash_nanos);
        assert_eq!(opening.holdings.len(), 1);
        let actual = replay_production(
            "account",
            start,
            end,
            rows.clone(),
            &inventory,
            &instruments,
        )
        .unwrap();
        expected.verify_replay(&actual).unwrap();
        let mut inconsistent = inventory;
        let mut holding = inconsistent.holdings[0].clone();
        let manifest = &instruments[1].manifest;
        holding.instrument = manifest.mapping.instrument;
        holding.uid.clone_from(&manifest.mapping.uid);
        holding.position_uid.clone_from(&manifest.position_uid);
        inconsistent.holdings.push(holding);
        assert!(
            replay_production("account", start, end, rows, &inconsistent, &instruments).is_err()
        );
    }

    #[rstest::rstest]
    fn sandbox_bond_reconciles_dirty_cash_and_preserves_clean_quote() {
        let (start, end, mut verified, mut inventory, mut rows) = spot_fixture();
        let money = |units: &str, nano: i32| json!({"currency":"rub","units":units,"nano":nano});
        verified.manifest.family = InstrumentFamily::Bond;
        verified.manifest.mapping.lot_size = 1;
        verified.manifest.mapping.price_precision = 3;
        verified.min_price_increment = Decimal::new(1, 3);
        verified.source = json!({"instrument": {
            "nominal": money("1000", 0), "initialNominal": money("1000", 0),
            "floatingCouponFlag": false, "amortizationFlag": false, "perpetualFlag": false,
            "indexedNominalFlag": false
        }});
        inventory.holdings[0].quantity = 1;
        inventory.holdings[0].unblocked = 1;
        inventory.money[0].amount_nanos = 497_920_445_000;
        rows[1]["quantity"] = json!("1");
        rows[1]["quantityDone"] = json!("1");
        rows[1]["payment"] = money("-501", -830_000_000);
        rows[1]["commission"] = money("0", -249_555_000);
        rows[1]["accruedInt"] = money("2", 720_000_000);
        rows[1]["tradesInfo"]["trades"][0]["quantity"] = json!("1");
        rows[1]["tradesInfo"]["trades"][0]["price"] = money("499", 110_000_000);
        rows[2]["payment"] = rows[1]["commission"].clone();
        let read = |rows, instrument: &VerifiedInstrument| {
            replay(
                "account",
                start,
                end,
                rows,
                &inventory,
                std::slice::from_ref(instrument),
            )
        };
        let history = read(rows.clone(), &verified).unwrap();
        let execution = &history.executions[0];
        assert_eq!(execution.trades[0].price_nanos, 49_911_000_000);
        assert_eq!(
            execution.bond_cash.unwrap().dirty().unwrap(),
            501_830_000_000
        );
        let mut wrong = rows.clone();
        wrong[1]["accruedInt"] = money("2", 720_000_001);
        assert!(read(wrong, &verified).is_err());
        let mut missing = rows.clone();
        missing[1].as_object_mut().unwrap().remove("accruedInt");
        assert!(read(missing, &verified).is_err());
        verified.source["instrument"]["initialNominal"] = money("1100", 0);
        assert!(read(rows, &verified).is_err());
    }

    #[rstest::rstest]
    fn production_cash_opening_excludes_midnight_and_preserves_carried_units() {
        let (start, end, verified, inventory, mut rows) = spot_fixture();
        let instruments = [verified];
        let read =
            |rows: &[Value]| cash_opening(start, end, rows, &inventory, &instruments).unwrap();
        let opening = read(&rows);
        assert_eq!(opening.day_start_secs, end.as_u64() / 1_000_000_000 - 10800);
        assert_eq!(opening.cash_rub_nanos, 897_000_000_000);
        assert_eq!(
            opening.holdings,
            HashMap::from([(InstrumentId::from("SBER.MOEX"), 10)])
        );
        assert_eq!(opening.equity_rub_nanos(), None);
        let midnight = json!("2026-01-02T21:00:00Z");
        rows[1]["date"] = midnight.clone();
        rows[1]["tradesInfo"]["trades"][0]["date"] = midnight.clone();
        rows[2]["date"] = midnight.clone();
        rows[0]["date"] = json!("2026-01-02T20:59:59.999999999Z");
        let flat = read(&rows);
        assert!(flat.holdings.is_empty());
        assert_eq!(flat.equity_rub_nanos(), Some(1_000_000_000_000));
        rows[0]["date"] = midnight;
        rows.reverse();
        assert_eq!(read(&rows).equity_rub_nanos(), Some(0));
    }

    #[rstest::rstest]
    fn production_cash_opening_rejects_split_evidence_and_incomplete_day() {
        let (start, end, verified, mut inventory, rows) = spot_fixture();
        let instruments = [verified];
        let midnight = json!("2026-01-02T21:00:00Z");

        for index in [1, 2] {
            let mut split = rows.clone();
            split[index]["date"] = midnight.clone();
            assert!(cash_opening(start, end, &split, &inventory, &instruments).is_err());
        }
        let mut split = rows.clone();
        split[1]["tradesInfo"]["trades"][0]["date"] = midnight;
        assert!(cash_opening(start, end, &split, &inventory, &instruments).is_err());
        assert!(cash_opening(end, end, &rows, &inventory, &instruments).is_err());
        inventory.portfolio_window.received_at = (end.as_u64() + 21 * 3600 * 1_000_000_000).into();
        assert!(cash_opening(start, end, &rows, &inventory, &instruments).is_err());
    }

    #[rstest::rstest]
    #[case("cny", 1000, 1, 100_000_000, 10)]
    #[case("kzt", 10000, 100, 10_000_000, 100)]
    #[case("xau", 1, 1, 0, 10000)]
    fn delivery_history_verifies_mixed_custody_and_native_quotes(
        #[case] code: &str,
        #[case] lot: u32,
        #[case] nominal: u32,
        #[case] nano: i64,
        #[case] quote_kopecks: i64,
    ) {
        use crate::accounts::ReportedCurrency;

        let (start, end, stock, mut inventory, mut rows) = spot_fixture();
        let id = AccountId::from("TBANK_SANDBOX-account");
        let mut asset = stock.clone();
        asset.manifest.mapping.instrument = "ASSET-CETS.MOEX".parse().unwrap();
        asset.manifest.mapping.uid = "asset".into();
        asset.manifest.mapping.lot_size = lot;
        asset.manifest.position_uid = "asset-position".into();
        asset.manifest.family = InstrumentFamily::Currency;
        asset.source = json!({"instrument":{"currency":"rub","nominal":{"currency":code,"units":nominal.to_string()}}});
        let instruments = [stock, asset];
        inventory.money[0].amount_nanos = 794_000_000_000;
        inventory.money.push(ExactMoney {
            currency: code.to_ascii_uppercase().parse().unwrap(),
            amount_nanos: i128::from(lot) * 1_000_000_000,
        });
        inventory.portfolio_rub = Some(("rub".into(), 0));
        inventory.currency_rows = vec![
            ReportedCurrency {
                uid: "rub".into(),
                position_uid: "rub-position".into(),
                quantity: Decimal::from(794),
            },
            ReportedCurrency {
                uid: "asset".into(),
                position_uid: "asset-position".into(),
                quantity: Decimal::from(lot),
            },
        ];
        let mut buy = rows[1].clone();
        buy["id"] = json!("delivery");
        buy["instrumentUid"] = json!("asset");
        buy["positionUid"] = json!("asset-position");
        buy["quantity"] = json!(lot.to_string());
        buy["quantityDone"] = json!(lot.to_string());
        let trade = &mut buy["tradesInfo"]["trades"][0];
        trade["quantity"] = json!(lot.to_string());
        trade["price"] =
            json!({"currency":"rub","units":if nano == 0 {"100"} else {"0"},"nano":nano});
        let mut fee = rows[2].clone();
        fee["id"] = json!("asset-fee");
        fee["parentOperationId"] = json!("delivery");
        rows.extend([buy, fee]);
        let read = |rows, inventory| {
            replay_delivery(
                id,
                Environment::Sandbox,
                start,
                end,
                rows,
                inventory,
                &instruments,
            )
        };
        let mut history = read(rows.clone(), &inventory).unwrap();
        assert_eq!(history.positions.len(), 2);
        assert!(
            history
                .clone()
                .delivery_fill_reports(id, &instruments)
                .is_err()
        );
        assert!(
            replay(
                "account",
                start,
                end,
                rows.clone(),
                &inventory,
                &instruments
            )
            .is_err()
        );

        for execution in &history.executions {
            let item = instruments
                .iter()
                .find(|i| i.manifest.mapping.instrument == execution.instrument_id)
                .unwrap();
            let state = json!({
                "orderId":execution.operation_id,"orderRequestId":format!("request-{}",execution.operation_id),
                "orderType":"ORDER_TYPE_LIMIT","orderDate":"2026-01-02T10:00:00Z",
                "instrumentUid":item.manifest.mapping.uid,"direction":"ORDER_DIRECTION_BUY",
                "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL","lotsExecuted":"1","lotsRequested":"1",
                "executedOrderPrice":{"currency":"rub","units":"100"},"executedCommission":{"currency":"rub","units":"3"}
            });
            let order = verify_order(execution, item, state.clone(), false, false).unwrap();
            let mut changed = state;
            changed["executedCommission"]["nano"] = json!(1);
            assert!(verify_order(execution, item, changed, false, false).is_err());
            history.orders.insert(execution.operation_id.clone(), order);
        }
        let fills = history
            .clone()
            .delivery_fill_reports(id, &instruments)
            .unwrap();
        assert_eq!(fills.len(), 2);
        let report = fills
            .iter()
            .find(|f| f.instrument_id == instruments[1].manifest.mapping.instrument)
            .unwrap();
        assert_eq!(report.last_qty.as_decimal(), Decimal::from(lot));
        assert_eq!(report.last_px.as_decimal(), Decimal::new(quote_kopecks, 2));
        assert_eq!(report.commission.as_decimal(), Decimal::from(3));
        assert_eq!(
            report.client_order_id,
            Some(ClientOrderId::from("request-delivery"))
        );
        let row = json!({
            "uid":"asset", "positionUid":"asset-position", "ticker":"ASSET",
            "classCode":"CETS", "realExchange":"REAL_EXCHANGE_MOEX", "exchange":"FX",
            "currency":"rub", "lot":lot, "isoCurrencyName":code,
            "nominal":{"currency":code,"units":nominal.to_string()},
            "minPriceIncrement":{"nano":10_000_000}
        });
        let universe = crate::provider::TBankInstrumentUniverse::from_listings(
            &[(InstrumentFamily::Currency, row.clone())],
            end,
        )
        .unwrap();
        let asset = universe
            .load_reference(report.instrument_id, json!({"instrument":row}), end)
            .unwrap();
        let equity = Equity::builder()
            .instrument_id(instruments[0].manifest.mapping.instrument)
            .raw_symbol(Symbol::from("SBER"))
            .currency(Currency::RUB())
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .ts_event(end)
            .ts_init(end)
            .build()
            .unwrap();
        let native = HashMap::from([
            (equity.id(), InstrumentAny::Equity(equity)),
            (asset.id(), asset),
        ]);
        let trader = TraderId::from("TEST-001");
        let positions = history
            .clone()
            .delivery_positions(id, trader, &instruments, &native)
            .unwrap();
        assert_eq!(positions.len(), 2);
        let position = positions
            .iter()
            .find(|p| p.instrument_id == report.instrument_id)
            .unwrap();
        assert_eq!(position.trader_id, trader);
        assert_eq!(position.strategy_id, StrategyId::from("EXTERNAL"));
        assert_eq!(position.account_id, id);
        assert_eq!(position.signed_qty, Decimal::from(lot));
        assert_eq!(
            position.notional_value(report.last_px).as_decimal(),
            Decimal::from(100)
        );
        assert_eq!(position.commissions(), vec![report.commission]);
        assert!(
            history
                .native_positions_for_account(id, trader, &native)
                .is_err()
        );
        let mut baseline = history.clone();
        baseline
            .executions
            .retain(|row| row.instrument_id == report.instrument_id);
        baseline.orders.retain(|id, _| id == "delivery");
        baseline
            .positions
            .retain(|id, _| *id == report.instrument_id);
        baseline.cash_nanos = 897_000_000_000;
        let prefix = vec![rows[0].clone(), rows[3].clone(), rows[4].clone()];
        let production = Environment::Production.account_id("account").unwrap();
        let mut wallets = inventory.clone();
        wallets.holdings.clear();
        wallets.money[0].amount_nanos = baseline.cash_nanos;
        wallets.currency_rows[0].quantity = Decimal::from(897);
        let mut live = replay_delivery(
            production,
            Environment::Production,
            start,
            end,
            prefix.clone(),
            &wallets,
            &instruments[1..],
        )
        .unwrap();
        let price = &prefix[1]["tradesInfo"]["trades"][0]["price"];
        let mut state = json!({
            "orderId":"delivery","orderRequestId":"request-delivery",
            "orderType":"ORDER_TYPE_LIMIT","orderDate":"2026-01-02T10:00:00Z",
            "instrumentUid":"asset","direction":"ORDER_DIRECTION_BUY",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL","lotsExecuted":"1","lotsRequested":"1",
            "executedOrderPrice":{"currency":"rub","units":"100"},"executedCommission":{"currency":"rub","units":"3"},
            "timeInForce":"TIME_IN_FORCE_DAY","initialSecurityPrice":price,
            "stages":[{"tradeId":"trade","quantity":"1","executionTime":"2026-01-02T10:00:00Z","price":price}]
        });
        let execution = &live.executions[0];
        let order = verify_order(execution, &instruments[1], state.clone(), true, false).unwrap();
        let status = opening_order_report(
            production,
            execution,
            &order,
            &instruments[1],
            &state,
            i64::from(lot),
            end,
        )
        .unwrap();
        assert_eq!(status.price, Some(report.last_px));
        assert_eq!(status.account_id, production);
        state["stages"][0]["quantity"] = json!("2");
        assert!(verify_order(execution, &instruments[1], state, true, false).is_err());
        live.orders.insert("delivery".into(), order);
        let live_facts = live
            .opening_execution_facts(production, &instruments[1..])
            .unwrap();
        assert_eq!(live_facts[0].last_px, report.last_px);
        assert_eq!(live_facts[0].account_id, production);
        let mut opening = live.clone();
        opening.orders.clear();
        opening.positions.clear();
        opening.executions.clear();
        opening.as_of = start;
        opening.cash_nanos = 1_000_000_000_000;
        let scope = &instruments[1..];
        opening
            .verify_delivery_extension(&live, &live_facts, scope, Environment::Production)
            .unwrap();
        assert!(
            opening
                .verify_delivery_extension(&live, &[], scope, Environment::Production)
                .is_err()
        );
        let mut revised = live.clone();
        revised.transfers = None;
        assert!(
            opening
                .verify_delivery_extension(&revised, &live_facts, scope, Environment::Production)
                .is_err()
        );
        let mut sandbox = opening.clone();
        sandbox.transfers = None;
        let mut settled = live_facts.clone();
        for fact in &mut settled {
            fact.account_id = id;
        }
        sandbox
            .verify_delivery_extension(&revised, &settled, scope, Environment::Sandbox)
            .unwrap();
        assert!(
            sandbox
                .verify_delivery_extension(&revised, &live_facts, scope, Environment::Sandbox)
                .is_err()
        );
        assert!(
            sandbox
                .verify_delivery_extension(&live, &settled, scope, Environment::Sandbox)
                .is_err()
        );
        let mut wrong = live_facts;
        wrong[0].last_px = "999.99".parse().unwrap();
        assert!(
            opening
                .verify_delivery_extension(&live, &wrong, scope, Environment::Production)
                .is_err()
        );
        verify_delivery_prefix(&baseline, id, prefix.clone(), &instruments[1..]).unwrap();
        assert!(verify_delivery_prefix(&baseline, id, rows.clone(), &instruments[1..]).is_err());
        let mut changed = prefix.clone();
        changed[1]["tradesInfo"]["trades"][0]["num"] = json!("other");
        assert!(verify_delivery_prefix(&baseline, id, changed, &instruments[1..]).is_err());
        let mut missing = prefix.clone();
        missing.pop();
        assert!(verify_delivery_prefix(&baseline, id, missing, &instruments[1..]).is_err());
        let facts = baseline
            .opening_execution_facts(id, &instruments[1..])
            .unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].last_px, report.last_px);
        assert_eq!(facts[0].last_qty, report.last_qty);
        let grouped = history.opening_execution_facts(id, &instruments).unwrap();
        assert_eq!(grouped.len(), 2);
        let selected = grouped
            .iter()
            .find(|fact| fact.instrument_id == report.instrument_id)
            .unwrap();
        assert_eq!(selected.last_px, report.last_px);
        assert_eq!(selected.last_qty, report.last_qty);
        let mut peer = instruments[1].clone();
        peer.manifest.mapping.instrument = "OTHER-CETS.MOEX".parse().unwrap();
        peer.manifest.mapping.uid = "other".into();
        peer.manifest.position_uid = "other-position".into();
        let mut basket = [peer, instruments[1].clone()];
        assert!(baseline.opening_execution_facts(id, &basket).is_err());
        basket[0].source["instrument"]["nominal"] =
            json!({"currency":if code == "xau" {"cny"} else {"xau"}, "units":"1"});
        let restored = baseline.opening_execution_facts(id, &basket).unwrap();
        assert_eq!(restored, facts);
        basket.reverse();
        assert_eq!(
            baseline.opening_execution_facts(id, &basket).unwrap(),
            facts
        );
        let mut unsupported = instruments.clone();
        unsupported[0].manifest.family = InstrumentFamily::Future;
        assert!(history.opening_execution_facts(id, &unsupported).is_err());

        let mut wrong_cash = baseline;
        wrong_cash.cash_nanos += 1;
        assert!(verify_delivery_prefix(&wrong_cash, id, prefix, &instruments[1..]).is_err());

        let mut reopened = history.clone();
        let initial = history
            .executions
            .iter()
            .find(|row| row.instrument_id == report.instrument_id)
            .unwrap();

        for (name, side, offset) in [
            ("exit", OrderSide::Sell, 1_u64),
            ("reopen", OrderSide::Buy, 2),
        ] {
            let mut execution = initial.clone();
            execution.operation_id = name.into();
            execution.side = side;
            execution.trades[0].id = TradeId::from(name);
            execution.trades[0].at = UnixNanos::from(report.ts_event.as_u64() + offset);
            let mut order = history.orders["delivery"].clone();
            order.request_id = format!("request-{name}");
            order.venue_order_id = VenueOrderId::from(name);
            reopened.orders.insert(name.into(), order);
            reopened.executions.push(execution);
        }
        let cycles: Vec<_> = reopened
            .delivery_positions(id, trader, &instruments, &native)
            .unwrap()
            .into_iter()
            .filter(|p| p.instrument_id == report.instrument_id)
            .collect();
        assert_eq!(cycles.len(), 2);
        assert_eq!(cycles[0].id, cycles[1].id);
        assert!(cycles[0].is_closed());
        assert_eq!(
            cycles[0].realized_pnl.unwrap().as_decimal(),
            Decimal::from(-6)
        );
        assert_eq!(cycles[1].signed_qty, Decimal::from(lot));
        assert_eq!(cycles[1].commissions(), vec![report.commission]);
        assert_eq!(
            cycles[1].opening_order_id,
            ClientOrderId::from("request-reopen")
        );
        let mut wrong = history.clone();
        wrong.positions.clear();
        assert!(
            wrong
                .delivery_positions(id, trader, &instruments, &native)
                .is_err()
        );

        let mut invalid = instruments.clone();
        invalid[1].min_price_increment = Decimal::from(3);
        assert!(history.delivery_fill_reports(id, &invalid).is_err());
        let mut changed = inventory.clone();
        changed.money[0].amount_nanos += 1;
        changed.currency_rows[0].quantity += Decimal::new(1, 9);
        assert!(read(rows.clone(), &changed).is_err());
        let mut changed = inventory.clone();
        changed.money[1].amount_nanos += 1_000_000_000;
        changed.currency_rows[1].quantity += Decimal::ONE;
        assert!(read(rows.clone(), &changed).is_err());
        rows[4]["parentOperationId"] = json!("buy");
        assert!(read(rows, &inventory).is_err());
    }

    #[rstest::rstest]
    fn production_dividend_replay_checks_board_even_when_cash_matches() {
        let (start, end, verified, mut inventory, mut rows) = spot_fixture();
        inventory.money[0].amount_nanos += 1_000_000_000;
        rows.push(json!({
            "id":"credit","brokerAccountId":"account","date":"2026-01-02T11:00:00Z",
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_DIVIDEND",
            "positionUid":"position","ticker":"SBER","classCode":"TQBR",
            "payment":{"currency":"rub","units":"1"}
        }));
        let replay = |ops| {
            replay_production(
                "account",
                start,
                end,
                ops,
                &inventory,
                std::slice::from_ref(&verified),
            )
        };
        let history = replay(rows.clone()).unwrap();
        assert_eq!(
            history.dividends[0].instrument_id,
            Some(verified.manifest.mapping.instrument)
        );
        rows.last_mut().unwrap()["classCode"] = json!("TQTF");
        assert!(replay(rows.clone()).is_err());
        let credit = rows.last_mut().unwrap();
        credit["classCode"] = json!("TQBR");
        credit["positionUid"] = Value::Null;
        assert!(replay(rows).is_err());
    }

    #[cfg(feature = "python")]
    #[rstest::rstest]
    fn production_cash_history_audit_exposes_typed_balance_positions_and_income() {
        use pyo3::prelude::*;

        use crate::{
            accounts::AccountAccess,
            production_cash::{ProductionCashAudit, ProductionCashHistoryAudit},
            python::PyTBankCashHistoryAudit,
        };

        let (start, end, verified, mut inventory, mut rows) = spot_fixture();
        inventory.money[0].amount_nanos += 8_000_000_001;
        rows.extend([
            json!({"id":"gross","brokerAccountId":"account","date":"2026-01-02T11:00:00Z",
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_DIVIDEND",
                "instrumentUid":"share","payment":{"currency":"rub","units":"10","nano":1}}),
            json!({"id":"tax","brokerAccountId":"account","date":"2026-01-02T11:30:00Z",
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_DIVIDEND_TAX",
                "payment":{"currency":"rub","units":"-2"}}),
        ]);
        let instrument = verified.manifest.mapping.instrument;
        let operations = rows.len();
        let history =
            replay_production("account", start, end, rows, &inventory, &[verified]).unwrap();
        let balance = inventory.recovery_cash_balance(history.cash_nanos).unwrap();
        let audit = ProductionCashHistoryAudit {
            window: crate::accounts::ObservationWindow {
                started_at: start,
                received_at: end,
            },
            executions: history.executions.clone(),
            account: ProductionCashAudit {
                access: AccountAccess {
                    account: inventory.account.clone(),
                    full_access: false,
                    opened_at: Some(start),
                    window: inventory.positions_window,
                },
                balance,
                inventory,
            },
            operations,
            spot_executions: history.executions.len(),
            trades: history.executions[0].trades.len(),
            bond_coupon_postings: history.bond_coupons.len(),
            bond_coupons: history.bond_coupons,
            bond_principal: history.bond_principal,
            dividends: history.dividends,
            transfers: history.transfers.unwrap(),
        };
        Python::initialize();
        Python::attach(|py| {
            let native = Py::new(py, PyTBankCashHistoryAudit::from(audit)).unwrap();
            let report = native.bind(py);
            assert_eq!(
                report
                    .getattr("window_ns")
                    .unwrap()
                    .extract::<(u64, u64)>()
                    .unwrap(),
                (start.as_u64(), end.as_u64())
            );
            let json = report
                .call_method0("executions_json")
                .unwrap()
                .extract::<String>()
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Vec<HistoricalSpotExecution>>(&json).unwrap(),
                history.executions
            );
            assert_eq!(
                report
                    .getattr("account_id")
                    .unwrap()
                    .extract::<AccountId>()
                    .unwrap(),
                AccountId::from("TBANK_PRODUCTION-account")
            );
            assert_eq!(
                report
                    .getattr("portfolio_received_at_ns")
                    .unwrap()
                    .extract::<u64>()
                    .unwrap(),
                end.as_u64()
            );
            assert_eq!(
                report
                    .getattr("operations")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                5
            );
            assert_eq!(
                report
                    .getattr("holdings")
                    .unwrap()
                    .get_item(instrument)
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                10
            );
            assert_eq!(
                report
                    .getattr("balance")
                    .unwrap()
                    .getattr("total")
                    .unwrap()
                    .extract::<NativeMoney>()
                    .unwrap(),
                NativeMoney::from_str_exact("905.000000001 RUB").unwrap()
            );
            let transfer = report.getattr("transfers").unwrap().get_item(0).unwrap();
            assert_eq!(
                transfer
                    .getattr("operation_id")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "deposit"
            );
            assert_eq!(
                transfer
                    .getattr("amount_nanos")
                    .unwrap()
                    .extract::<i128>()
                    .unwrap(),
                1_000_000_000_000
            );
            assert_eq!(report.getattr("bond_coupons").unwrap().len().unwrap(), 0);
            let rows = report.getattr("dividends").unwrap();
            assert_eq!(
                rows.get_item(0)
                    .unwrap()
                    .getattr("amount_nanos")
                    .unwrap()
                    .extract::<i128>()
                    .unwrap(),
                10_000_000_001
            );
            assert!(
                rows.get_item(1)
                    .unwrap()
                    .getattr("instrument_id")
                    .unwrap()
                    .is_none()
            );
            assert!(report.setattr("operations", 0).is_err());
        });
    }

    #[rstest::rstest]
    fn production_transfers_exclude_external_capital_after_replay_and_purge() {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_common::{cache::Cache, clock::VirtualClock};
        use nautilus_model::{
            accounts::{AccountAny, CashAccount},
            enums::AccountType,
        };
        use nautilus_portfolio::Portfolio;

        let (start, end, verified, mut inventory, mut rows) = spot_fixture();
        inventory.holdings.clear();
        inventory.money[0].amount_nanos = 1_000_000_000_000;
        rows.truncate(1);
        let account = AccountId::from("TBANK_PRODUCTION-account");
        let currency = Currency::RUB();
        let instruments = [verified];
        let statement = |at, rows, inventory: &AccountObservation| {
            let history =
                replay_production("account", start, at, rows, inventory, &instruments).unwrap();
            let balance = inventory.recovery_cash_balance(history.cash_nanos).unwrap();
            let mut event = AccountState::new(
                account,
                AccountType::Cash,
                vec![balance],
                vec![],
                true,
                UUID4::new(),
                at,
                at,
                Some(currency),
            );
            history.attach_cash_postings(&mut event).unwrap();
            serde_json::from_slice::<AccountState>(&serde_json::to_vec(&event).unwrap()).unwrap()
        };
        let open = try_datetime_to_unix_nanos("2026-01-02T01:00:00Z".parse().unwrap()).unwrap();
        let opening = statement(open, rows.clone(), &inventory);
        let mut cache = Cache::new(None, None);
        cache
            .add_account(AccountAny::Cash(CashAccount::new(opening, false, false)))
            .unwrap();
        let cache = Rc::new(RefCell::new(cache));
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().set_time(end);
        let mut portfolio = Portfolio::new(clock, Rc::clone(&cache), None);
        rows.extend([
            json!({"id":"in","brokerAccountId":"account","date":"2026-01-02T11:00:00Z",
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_INPUT",
                "payment":{"currency":"rub","units":"200"}}),
            json!({"id":"out","brokerAccountId":"account","date":"2026-01-02T11:05:00Z",
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_OUTPUT",
                "payment":{"currency":"rub","units":"-50"}}),
            json!({"id":"div","brokerAccountId":"account","date":"2026-01-02T11:30:00Z",
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_DIVIDEND",
                "payment":{"currency":"rub","units":"10","nano":1}}),
        ]);
        inventory.money[0].amount_nanos = 1_160_000_000_001;
        let mut event = statement(end, rows, &inventory);

        for _ in 0..3 {
            portfolio.update_account(&event);
            event.event_id = UUID4::new();
        }

        for purge in [false, true] {
            if purge {
                cache
                    .borrow_mut()
                    .purge_account_events(end, 0, false)
                    .unwrap();
            }
            assert_eq!(
                portfolio.build_snapshot(&account).unwrap().total_equity,
                vec![NativeMoney::from_str_exact("1160.000000001 RUB").unwrap()]
            );

            for analyzer in [portfolio.analyzer(), portfolio.try_analyzer().unwrap()] {
                assert!(
                    (analyzer.total_pnl(Some(&currency), None).unwrap() - 10.000000001).abs()
                        < 1e-12
                );
                assert!(analyzer.positions.is_empty());
            }
        }
    }

    #[rstest::rstest]
    fn production_dividends_reach_flat_portfolio_without_crediting_cash_twice() {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_common::{cache::Cache, clock::VirtualClock};
        use nautilus_model::{
            accounts::{AccountAny, CashAccount},
            enums::AccountType,
        };
        use nautilus_portfolio::Portfolio;

        let (start, end, verified, mut inventory, mut rows) = spot_fixture();
        inventory.holdings.clear();
        inventory.money[0].amount_nanos = 1_008_000_000_001;
        rows.truncate(1);
        rows.extend([
            json!({"id":"gross","brokerAccountId":"account","date":"2026-01-02T11:00:00Z",
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_DIVIDEND",
                "instrumentUid":"share","payment":{"currency":"rub","units":"10","nano":1}}),
            json!({"id":"tax","brokerAccountId":"account","date":"2026-01-02T11:30:00Z",
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_DIVIDEND_TAX",
                "payment":{"currency":"rub","units":"-2"}}),
        ]);
        let instrument = verified.manifest.mapping.instrument;
        let history =
            replay_production("account", start, end, rows, &inventory, &[verified]).unwrap();
        let account = AccountId::from("TBANK_PRODUCTION-account");
        let currency = Currency::RUB();
        let balance = inventory.recovery_cash_balance(history.cash_nanos).unwrap();
        let mut event = AccountState::new(
            account,
            AccountType::Cash,
            vec![balance],
            vec![],
            true,
            UUID4::new(),
            end,
            end,
            Some(currency),
        );
        history.attach_cash_postings(&mut event).unwrap();
        let mut cache = Cache::new(None, None);
        cache
            .add_account(AccountAny::Cash(CashAccount::new(
                event.clone(),
                false,
                false,
            )))
            .unwrap();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().set_time(end);
        let mut portfolio = Portfolio::new(clock, Rc::new(RefCell::new(cache)), None);
        let net = NativeMoney::from_str_exact("8.000000001 RUB").unwrap();
        let gross = NativeMoney::from_str_exact("10.000000001 RUB").unwrap();
        for _ in 0..2 {
            let snapshot = portfolio.build_snapshot(&account).unwrap();
            assert_eq!(snapshot.total_equity, vec![balance.total]);
            assert_eq!(
                snapshot.realized_pnls,
                vec![net],
                "flat account lost dividend income"
            );
            assert_eq!(
                portfolio
                    .realized_pnls(&instrument.venue, Some(&account), None)
                    .unwrap()[&currency],
                net
            );
            assert_eq!(
                portfolio.realized_pnl_for_account(&instrument, Some(&account), None),
                Some(gross)
            );
            assert_eq!(portfolio.realized_pnl(&instrument), Some(gross));
            assert_eq!(portfolio.total_pnl(&instrument), Some(gross));
            assert_eq!(
                portfolio.total_pnls(&instrument.venue, None, None).unwrap()[&currency],
                net
            );
            assert!(
                portfolio
                    .realized_pnl_for_account(&instrument, Some(&account), Some(Currency::USD()))
                    .is_none()
            );
            assert!(
                portfolio
                    .realized_pnls(&Venue::from("OTHER"), None, None)
                    .unwrap()
                    .is_empty()
            );
            event.event_id = UUID4::new();
            portfolio.update_account(&event);
        }
    }

    #[rstest::rstest]
    fn production_transfers_reconcile_exact_signed_amounts_and_reject_revisions() {
        let (start, end, verified, mut inventory, mut rows) = spot_fixture();
        inventory.money[0].amount_nanos -= 1;
        rows.push(json!({
            "id": "withdraw", "brokerAccountId": "account", "date": "2026-01-02T11:00:00Z",
            "type": "OPERATION_TYPE_OUTPUT", "state": "OPERATION_STATE_EXECUTED",
            "payment": {"currency": "rub", "units": "0", "nano": -1}
        }));
        let instruments = [verified];
        let read = |rows| replay_production("account", start, end, rows, &inventory, &instruments);
        let history = read(rows.clone()).unwrap();
        let postings = history.transfers.as_deref().unwrap();
        assert_eq!(postings.len(), 2);
        assert_eq!(postings[0].amount_nanos, 1_000_000_000_000);
        assert_eq!(postings[1].amount_nanos, -1);
        assert_eq!(history.cash_nanos, 896_999_999_999);
        history
            .verify_replay(&read(rows.iter().rev().cloned().collect()).unwrap())
            .unwrap();
        let mut changed = rows.clone();
        changed[0]["id"] = json!("different");
        let revised = read(changed).unwrap();
        assert!(history.verify_replay(&revised).is_err());
        assert!(
            history
                .income()
                .verify_extension(revised.income(), 0)
                .is_err()
        );
        let mut invalid = rows.clone();
        invalid[3]["type"] = json!("OPERATION_TYPE_INPUT");
        assert!(
            read(invalid)
                .unwrap_err()
                .to_string()
                .contains("invalid production cash transfer")
        );
        let mut invalid = rows.clone();
        invalid[0]["type"] = json!("OPERATION_TYPE_OUTPUT");
        assert!(
            read(invalid)
                .unwrap_err()
                .to_string()
                .contains("invalid production cash transfer")
        );
        assert!(replay("account", start, end, rows, &inventory, &instruments).is_err());
    }

    #[rstest::rstest]
    #[case::before_submit(false)]
    #[case::after_submit(true)]
    fn production_transfers_upgrade_legacy_history_once_and_survive_restart(
        #[case] submitted: bool,
    ) {
        use crate::order_journal::OrderJournal;

        let order = crate::orders::tests::prepared();
        let instrument = order.instrument();
        let scope = Some(instrument);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("transfers.jsonl");
        let mut journal = OrderJournal::create_scoped(&path, "account", scope).unwrap();
        let baseline = ReconciledSpotHistory {
            account: "account".into(),
            opened_at: 1.into(),
            as_of: 10.into(),
            cash_nanos: 100,
            positions: HashMap::new(),
            executions: vec![],
            orders: HashMap::new(),
            contract_postings: None,
            bond_principal: vec![],
            bond_coupons: vec![],
            dividends: vec![],
            transfers: None,
        };
        journal.retain_rest_spot_baseline(baseline.clone()).unwrap();
        assert!(
            !std::fs::read_to_string(&path)
                .unwrap()
                .contains("transfers")
        );

        if submitted {
            journal.admit_submit(order).unwrap();
        }
        let mut next = baseline.clone();
        next.as_of = 12.into();
        next.cash_nanos = 90;
        next.transfers = Some(vec![
            CashTransferPosting {
                operation_id: "a".into(),
                at: 5.into(),
                amount_nanos: 100,
            },
            CashTransferPosting {
                operation_id: "b".into(),
                at: 11.into(),
                amount_nanos: -10,
            },
        ]);
        baseline
            .verify_retained_extension(&next, &[], &HashSet::new())
            .unwrap();
        journal.retain_spot_income(&next).unwrap();
        drop(journal);
        let bytes = std::fs::read(&path).unwrap();
        let transfers = OrderJournal::read_cash_transfers(&path, "account", instrument).unwrap();
        assert_eq!(Some(transfers.as_slice()), next.transfers.as_deref());
        let mut journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        journal.retain_spot_income(&next).unwrap();
        let mut revised = next.clone();
        revised.transfers.as_mut().unwrap()[0].amount_nanos += 1;
        revised.transfers.as_mut().unwrap()[1].amount_nanos -= 1;
        assert!(journal.retain_spot_income(&revised).is_err());
        let mut backdated = next.clone();
        backdated
            .transfers
            .as_mut()
            .unwrap()
            .push(CashTransferPosting {
                operation_id: "c".into(),
                at: 9.into(),
                amount_nanos: 1,
            });
        assert!(journal.retain_spot_income(&backdated).is_err());
        let mut omitted = next;
        omitted.transfers = None;
        assert!(journal.retain_spot_income(&omitted).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }

    #[rstest::rstest]
    fn production_dividends_reject_same_net_revisions() {
        use nautilus_model::enums::AccountType;

        let (start, end, verified, mut inventory, mut rows) = spot_fixture();
        inventory.money[0].amount_nanos += 8_000_000_000;
        rows.extend([
            json!({"id":"gross","brokerAccountId":"account","date":"2026-01-02T11:00:00Z",
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_DIVIDEND",
                "instrumentUid":"share","positionUid":"position","payment":{"currency":"rub","units":"10"}}),
            json!({"id":"tax","brokerAccountId":"account","date":"2026-01-02T11:30:00Z",
                "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_DIVIDEND_TAX",
                "payment":{"currency":"rub","units":"-2"}}),
        ]);
        let instruments = [verified];
        let read = |rows| replay_production("account", start, end, rows, &inventory, &instruments);
        let history = read(rows.clone()).unwrap();
        assert_eq!(history.cash_nanos, 905_000_000_000);
        history
            .verify_replay(&read(rows.iter().rev().cloned().collect()).unwrap())
            .unwrap();
        let mut event = AccountState::new(
            AccountId::from("TBANK_PRODUCTION-account"),
            AccountType::Cash,
            vec![inventory.recovery_cash_balance(history.cash_nanos).unwrap()],
            vec![],
            true,
            UUID4::new(),
            end,
            end,
            Some(Currency::RUB()),
        )
        .with_info(Some(Params::new(
            [("tbank_cash_history_verified".to_owned(), json!(true))].into(),
        )));
        history.attach_cash_postings(&mut event).unwrap();
        let event: AccountState =
            serde_json::from_slice(&serde_json::to_vec(&event).unwrap()).unwrap();
        let info = event.info.as_ref().unwrap();
        assert_eq!(info.get_bool("tbank_cash_history_verified"), Some(true));
        let postings = info.get("tbank.dividends.v1").unwrap();
        assert_eq!(postings[0]["instrument_id"], "SBER.MOEX");
        assert_eq!(postings[0]["amount_nanos"], "10000000000");
        assert_eq!(postings[1]["type"], "dividend_tax");
        assert!(postings[1]["instrument_id"].is_null());
        #[cfg(feature = "python")]
        {
            use pyo3::prelude::*;
            Python::initialize();
            Python::attach(|py| {
                let native = Py::new(py, event).unwrap();
                let info = native.bind(py).getattr("info").unwrap();
                let tax = info
                    .get_item("tbank.dividends.v1")
                    .unwrap()
                    .get_item(1)
                    .unwrap();
                assert_eq!(
                    tax.get_item("amount_nanos")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "-2000000000"
                );
                assert!(tax.get_item("instrument_id").unwrap().is_none());
            });
        }
        let mut changed = rows.clone();
        changed[3]["payment"]["units"] = json!("11");
        changed[4]["payment"]["units"] = json!("-3");
        assert!(
            history.verify_replay(&read(changed).unwrap()).is_err(),
            "same net cash concealed revised dividend and tax"
        );

        for (index, key, value) in [
            (3, "id", "replacement"),
            (3, "date", "2026-01-02T11:01:00Z"),
            (4, "instrumentUid", "share"),
        ] {
            let mut changed = rows.clone();
            changed[index][key] = json!(value);
            assert!(history.verify_replay(&read(changed).unwrap()).is_err());
        }
        let mut position_only = rows.clone();
        position_only[3]["instrumentUid"] = json!("");
        history
            .verify_replay(&read(position_only.clone()).unwrap())
            .unwrap();
        let mut same_position = instruments[0].clone();
        same_position.manifest.mapping.uid = "other".into();
        same_position.manifest.mapping.instrument = InstrumentId::from("OTHER.MOEX");
        assert!(
            replay_production(
                "account",
                start,
                end,
                position_only,
                &inventory,
                &[instruments[0].clone(), same_position],
            )
            .is_err()
        );
        assert!(
            replay(
                "account",
                start,
                end,
                rows.clone(),
                &inventory,
                &instruments
            )
            .is_err()
        );
        rows[3]["positionUid"] = json!("foreign");
        assert!(read(rows).is_err());
    }

    #[rstest::rstest]
    #[case::opening(false)]
    #[case::after_submit(true)]
    fn production_dividends_survive_journal_restart(#[case] submitted: bool) {
        use crate::order_journal::OrderJournal;

        let (start, end, _, _, _) = spot_fixture();
        let order = crate::orders::tests::prepared();
        let instrument = order.instrument();
        let scope = Some(instrument);
        let baseline = ReconciledSpotHistory {
            account: "account".into(),
            opened_at: start,
            as_of: UnixNanos::from(end.as_u64() - 1),
            cash_nanos: 100_000_000_000,
            positions: HashMap::new(),
            executions: vec![],
            orders: HashMap::new(),
            contract_postings: None,
            bond_principal: vec![],
            bond_coupons: vec![],
            dividends: vec![],
            transfers: None,
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("income.jsonl");
        let mut journal = OrderJournal::create_scoped(&path, "account", scope).unwrap();
        journal.retain_rest_spot_baseline(baseline.clone()).unwrap();
        let original = std::fs::read_to_string(&path).unwrap();
        assert!(!original.contains("dividends"));

        if submitted {
            journal.admit_submit(order).unwrap();
        }
        let mut later = baseline.clone();
        later.as_of = end;
        later.cash_nanos += 8_000_000_000;
        later.dividends = vec![
            DividendPosting {
                operation_id: "credit".into(),
                instrument_id: scope,
                at: end,
                amount_nanos: 10_000_000_000,
            },
            DividendPosting {
                operation_id: "tax".into(),
                instrument_id: None,
                at: end,
                amount_nanos: -2_000_000_000,
            },
        ];
        baseline
            .verify_retained_extension(&later, &[], &HashSet::new())
            .unwrap();
        let mut invalid = later.clone();
        invalid.cash_nanos += 1;
        assert!(
            baseline
                .verify_retained_extension(&invalid, &[], &HashSet::new())
                .is_err()
        );
        let mut backdated = later.clone();
        backdated.dividends[0].at = start;
        assert!(journal.retain_spot_income(&backdated).is_err());
        journal.retain_spot_income(&later).unwrap();
        drop(journal);
        let before = std::fs::read(&path).unwrap();
        let mut journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        journal.retain_spot_income(&later).unwrap();
        assert!(OrderJournal::read_dividend_postings(&path, "account", instrument).is_err());
        drop(journal);
        assert_eq!(
            OrderJournal::read_dividend_postings(&path, "account", instrument).unwrap(),
            later.dividends
        );
        let mut journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        let mut revised = later.clone();
        revised.dividends[0].amount_nanos += 1;
        revised.dividends[1].amount_nanos -= 1;
        assert!(journal.retain_spot_income(&revised).is_err());
        let mut missing = later.clone();
        missing.dividends.pop();
        assert!(journal.retain_spot_income(&missing).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[rstest::rstest]
    fn one_account_can_recover_the_same_trade_number_on_a_share_and_a_fund() {
        let (start, end, share, mut inventory, mut operations) = spot_fixture();
        let mut fund = share.clone();
        fund.manifest.mapping.instrument = InstrumentId::from("FUND.MOEX");
        fund.manifest.mapping.uid = "fund".into();
        fund.manifest.position_uid = "fund-position".into();
        fund.manifest.family = InstrumentFamily::Fund;
        fund.manifest.ticker = "FUND".into();
        let mut holding = inventory.holdings[0].clone();
        holding.instrument = fund.manifest.mapping.instrument;
        holding.uid = fund.manifest.mapping.uid.clone();
        holding.position_uid = fund.manifest.position_uid.clone();
        inventory.holdings.push(holding);
        inventory.money[0].amount_nanos = 794_000_000_000;
        let mut buy = operations[1].clone();
        buy["id"] = json!("buy-fund");
        buy["instrumentUid"] = json!("fund");
        buy["positionUid"] = json!("fund-position");
        let mut fee = operations[2].clone();
        fee["id"] = json!("fee-fund");
        fee["parentOperationId"] = json!("buy-fund");
        operations.extend([buy, fee]);
        let instruments = [share, fund];
        let unscoped = replay(
            "account",
            start,
            end,
            operations.clone(),
            &inventory,
            &instruments,
        )
        .unwrap();

        // Both commissions have the same amount. The parent must still match
        // every instrument and position identity supplied with its debit.
        operations[2]["instrumentUid"] = json!("share");
        operations[2]["positionUid"] = json!("position");
        operations[4]["instrumentUid"] = json!("fund");
        operations[4]["positionUid"] = json!("fund-position");
        for (field, wrong) in [
            ("instrumentUid", "share"),
            ("positionUid", "position"),
            ("parentOperationId", "buy"),
        ] {
            let mut rows = operations.clone();
            rows[4][field] = json!(wrong);
            if field == "parentOperationId" {
                rows[2][field] = json!("buy-fund");
            }
            rows.reverse();
            assert!(
                replay("account", start, end, rows, &inventory, &instruments).is_err(),
                "accepted a fee with a conflicting {field}"
            );
        }
        let mut history =
            replay("account", start, end, operations, &inventory, &instruments).unwrap();

        assert!(history.verify_replay(&unscoped).is_ok());

        for execution in &history.executions {
            let venue = &execution.operation_id;
            history.orders.insert(
                venue.clone(),
                HistoricalSpotOrder {
                    venue_order_id: VenueOrderId::from(venue.as_str()),
                    request_id: format!("request-{venue}"),
                    order_type: OrderType::Limit,
                    placed_at: execution.trades[0].at,
                },
            );
        }
        let mut facts = history
            .opening_execution_facts(AccountId::from("TBANK_SANDBOX-account"), &instruments)
            .unwrap();
        assert_eq!(facts.len(), 2);
        assert_eq!(facts[0].trade_id, facts[1].trade_id);
        assert_ne!(facts[0].instrument_id, facts[1].instrument_id);
        let baseline = ReconciledSpotHistory {
            account: "account".into(),
            opened_at: start,
            as_of: start,
            cash_nanos: 1_000_000_000_000,
            positions: HashMap::new(),
            executions: vec![],
            orders: HashMap::new(),
            contract_postings: None,
            bond_principal: vec![],
            bond_coupons: vec![],
            dividends: vec![],
            transfers: None,
        };
        facts.reverse();
        for fact in &mut facts {
            fact.commission = FillCommission::Unknown;
        }
        let active = facts.iter().map(|fact| fact.venue_order_id).collect();
        baseline
            .verify_retained_extension(&history, &facts, &active)
            .unwrap();
        assert!(
            baseline
                .verify_retained_extension(&history, &facts[..1], &active)
                .is_err()
        );
        assert!(
            baseline
                .verify_retained_extension(&history, &facts, &HashSet::new())
                .is_err()
        );
        facts[1].instrument_id = facts[0].instrument_id;
        assert!(
            baseline
                .verify_retained_extension(&history, &facts, &active)
                .is_err()
        );
        history.executions[1].instrument_id = history.executions[0].instrument_id;
        assert!(history.validate_opening_orders().is_err());
    }

    #[rstest::rstest]
    #[case("instrumentUid", "share")]
    #[case("positionUid", "position")]
    #[case("ticker", "SBER")]
    #[case("classCode", "TQBR")]
    #[case("instrumentType", "share")]
    #[case("figi", "FIGI")]
    fn recovery_checks_trade_fee_and_order_against_listing(
        #[case] field: &str,
        #[case] expected: &str,
    ) {
        let (start, end, mut item, inventory, mut rows) = spot_fixture();
        item.source = json!({"instrument": {"figi": "FIGI"}});
        let recover = |rows| {
            replay_production(
                "account",
                start,
                end,
                rows,
                &inventory,
                std::slice::from_ref(&item),
            )
        };
        rows[1][field] = json!(expected);
        rows[2][field] = json!(expected);
        rows.reverse();
        let history = recover(rows.clone()).unwrap();

        for index in [0, 1] {
            let mut changed = rows.clone();
            changed[index][field] = json!("foreign");
            assert!(recover(changed).is_err());
        }
        let mut order = json!({
            "orderId": "buy", "orderRequestId": "request", "orderType": "ORDER_TYPE_MARKET",
            "instrumentUid": "share", "direction": "ORDER_DIRECTION_BUY",
            "executionReportStatus": "EXECUTION_REPORT_STATUS_FILL", "lotsExecuted": "1",
            "lotsRequested": "1", "orderDate": "2026-01-02T10:00:00Z",
            "executedOrderPrice": {"currency": "rub", "units": "100"},
            "executedCommission": {"currency": "rub", "units": "3"},
            "stages": [{"tradeId": "trade", "quantity": "1",
                "executionTime": "2026-01-02T10:00:00Z",
                "price": {"currency": "rub", "units": "10"}}]
        });
        let execution = &history.executions[0];
        order[field] = json!(expected);
        verify_order(execution, &item, order.clone(), true, false).unwrap();
        let mut other = execution.clone();
        other.instrument_id = InstrumentId::from("OTHER.MOEX");
        assert!(verify_order(&other, &item, order.clone(), true, false).is_err());
        order[field] = json!("foreign");
        assert!(verify_order(execution, &item, order, true, false).is_err());
    }

    #[rstest::rstest]
    fn spot_execution_snapshot_requires_confirmed_orders_and_matching_custody() {
        let (start, end, verified, inventory, operations) = spot_fixture();
        let instrument = verified.manifest.mapping.instrument;
        let mut history = replay(
            "account",
            start,
            end,
            operations,
            &inventory,
            std::slice::from_ref(&verified),
        )
        .unwrap();
        let equity = Equity::builder()
            .instrument_id(instrument)
            .raw_symbol(Symbol::from("SBER"))
            .currency(Currency::RUB())
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .ts_event(end)
            .ts_init(end)
            .build()
            .unwrap();
        let definitions = HashMap::from([(instrument, InstrumentAny::Equity(equity))]);
        let id = AccountId::from("TBANK_SANDBOX-account");
        let trader = TraderId::from("TEST-001");
        let snapshot = |ledger: &ReconciledSpotHistory| {
            ledger.spot_execution_snapshot(id, trader, &definitions, None)
        };
        assert!(snapshot(&history).is_err());
        let state = json!({
            "orderId": "buy", "orderRequestId": "request", "orderType": "ORDER_TYPE_MARKET",
            "instrumentUid": "share", "direction": "ORDER_DIRECTION_BUY",
            "executionReportStatus": "EXECUTION_REPORT_STATUS_FILL", "lotsExecuted": "1",
            "lotsRequested": "1", "orderDate": "2026-01-02T10:00:00Z",
            "executedOrderPrice": {"currency": "rub", "units": "100"},
            "executedCommission": {"currency": "rub", "units": "3"}
        });
        let execution = &mut history.executions[0];
        let order = verify_order(execution, &verified, state.clone(), false, false).unwrap();
        execution
            .confirm_opening(&order, &verified, &state)
            .unwrap();
        history.orders.insert("buy".into(), order);
        let (fills, positions) = snapshot(&history).unwrap();
        assert_eq!(fills.len(), 1);
        assert_eq!(positions.len(), 1);
        assert_eq!(fills[0].account_id, id);
        assert_eq!(fills[0].trade_id, TradeId::from("trade"));
        assert_eq!(fills[0].last_qty.as_decimal(), Decimal::from(10));
        assert_eq!(fills[0].last_px, Price::from("10.00"));
        assert_eq!(fills[0].commission.as_decimal(), Decimal::from(3));
        assert_eq!(positions[0].commissions(), vec![fills[0].commission]);
        assert_eq!(positions[0].signed_qty, fills[0].last_qty.as_decimal());
        assert_eq!(snapshot(&history).unwrap().0[0].trade_id, fills[0].trade_id);
        history.positions.clear();
        assert!(snapshot(&history).is_err());
    }

    #[rstest::rstest]
    fn replay_checks_exact_trade_payment_and_fee_debit() {
        let (start, end, verified, inventory, mut operations) = spot_fixture();
        let instrument = verified.manifest.mapping.instrument;
        let instruments = [verified];
        let mut result = replay(
            "account",
            start,
            end,
            operations.clone(),
            &inventory,
            &instruments,
        )
        .unwrap();
        assert_eq!(result.positions[&instrument], Decimal::from(10));
        assert_eq!(result.cash_nanos, 897_000_000_000);
        assert_eq!(result.executions[0].commission_nanos, 3_000_000_000);
        let mut next = replay(
            "account",
            start,
            end,
            operations.iter().rev().cloned().collect(),
            &inventory,
            &instruments,
        )
        .unwrap();
        assert!(result.verify_replay(&next).is_ok());
        // Equal cash and holdings cannot establish that the same trades occurred
        next.executions[0].trades[0].id = TradeId::from("different-trade");
        assert!(result.verify_replay(&next).is_err());
        let order = json!({
            "orderId": "buy", "orderRequestId": "request", "orderType": "ORDER_TYPE_MARKET",
            "instrumentUid": "share", "direction": "ORDER_DIRECTION_BUY",
            "executionReportStatus": "EXECUTION_REPORT_STATUS_FILL", "lotsExecuted": "1",
            "lotsRequested": "1", "orderDate": "2026-01-02T10:00:00Z",
            "executedOrderPrice": {"currency": "rub", "units": "100"},
            "executedCommission": {"currency": "rub", "units": "3"}
        });
        let confirmed = verify_order(
            &result.executions[0],
            &instruments[0],
            order.clone(),
            false,
            false,
        )
        .unwrap();
        result.orders.insert("buy".into(), confirmed);
        assert!(
            result
                .verify_retained_extension(&result, &[], &HashSet::new())
                .is_ok()
        );
        let mut changed_history = result.clone();
        changed_history.executions[0].trades[0].id = TradeId::from("changed-trade");
        assert!(
            result
                .verify_retained_extension(&changed_history, &[], &HashSet::new())
                .is_err()
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = crate::order_journal::OrderJournal::create(&path, "account").unwrap();
        journal.retain_rest_spot_baseline(result.clone()).unwrap();
        drop(journal);
        let len = path.metadata().unwrap().len();
        let mut journal = crate::order_journal::OrderJournal::reopen(&path, "account").unwrap();
        journal.retain_rest_spot_baseline(result.clone()).unwrap();
        assert_eq!(path.metadata().unwrap().len(), len);
        let mut changed_request = result.clone();
        changed_request.orders.get_mut("buy").unwrap().request_id = "private-request".into();

        for error in [
            result
                .verify_retained_extension(&changed_request, &[], &HashSet::new())
                .unwrap_err(),
            journal
                .retain_rest_spot_baseline(changed_request)
                .unwrap_err(),
        ] {
            assert_eq!(
                error.downcast_ref::<ClientConnectionIssue>(),
                Some(&ClientConnectionIssue::OpeningOrderIdentityChanged)
            );
        }
        assert_eq!(path.metadata().unwrap().len(), len);
        let mut conflict = result.clone();
        conflict.executions[0].trades[0].id = TradeId::from("different-trade");
        assert!(journal.retain_rest_spot_baseline(conflict).is_err());
        let equity = Equity::builder()
            .instrument_id(instrument)
            .raw_symbol(Symbol::from("SBER"))
            .currency(Currency::from("RUB"))
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .ts_event(end)
            .ts_init(end)
            .build()
            .unwrap();
        let native_instruments = HashMap::from([(instrument, InstrumentAny::Equity(equity))]);
        let trader = TraderId::from("TEST-001");
        let positions = result
            .native_positions(trader, &native_instruments)
            .unwrap();
        assert_eq!(positions[0].signed_qty, Decimal::from(10));
        assert_eq!(positions[0].commissions()[0].as_decimal(), Decimal::from(3));
        assert_eq!(
            positions[0],
            result
                .native_positions(trader, &native_instruments)
                .unwrap()[0]
        );

        let mut wrong_order = order;
        wrong_order["executedCommission"]["units"] = json!("2");
        assert!(
            verify_order(
                &result.executions[0],
                &instruments[0],
                wrong_order,
                false,
                false
            )
            .is_err()
        );
        operations[2]["parentOperationId"] = json!("foreign-buy");
        assert!(replay("account", start, end, operations, &inventory, &instruments).is_err());
    }
}

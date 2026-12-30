//! Operator-supplied cash admission and derivative preview limits.

mod archive;
mod derivatives;

use std::{borrow::Cow, collections::HashMap, fmt::Display};

use anyhow::Context;
pub use archive::{CashAdmissionLimits, CashTradingLimits};
pub use derivatives::ProductionDerivativeRisk;
pub(crate) use derivatives::{
    DayGroup, DerivativeAdmission, DerivativeFunding, verify_option_charge,
};
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::OrderSide,
    identifiers::{InstrumentId, StrategyId},
    types::Currency,
};
use serde::{Deserialize, Serialize};

use crate::{accounts::AccountObservation, orders::PreparedOrder};

#[derive(Debug)]
pub(crate) enum AdmissionDenied {
    Stale,
    Risk,
}

impl Display for AdmissionDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stale => f.write_str("stale prepared order"),
            Self::Risk => f.write_str("production cash risk denied before journal admission"),
        }
    }
}

// A later occurrence must never silently replace an operator's tighter limit.
// Compare decoded IDs so escaped JSON keys cannot bypass the check.
fn deserialize_limits<'de, D, V>(deserializer: D) -> Result<HashMap<InstrumentId, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    V: Deserialize<'de>,
{
    struct Limits<V>(std::marker::PhantomData<V>);

    impl<'de, V: Deserialize<'de>> serde::de::Visitor<'de> for Limits<V> {
        type Value = HashMap<InstrumentId, V>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("one risk limit per instrument")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut limits = HashMap::new();

            while let Some((id, limit)) = map.next_entry()? {
                if limits.insert(id, limit).is_some() {
                    return Err(serde::de::Error::custom("duplicate instrument risk limit"));
                }
            }
            Ok(limits)
        }
    }

    deserializer.deserialize_map(Limits(std::marker::PhantomData))
}

/// Long-only limits in native security units, including any existing holdings.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CashPositionLimits {
    pub max_order_units: i64,
    pub max_position_units: i64,
}

/// Explicit operator limits for one account, strategy and Moscow day.
/// The opening valuation comes exclusively from paired cash audits.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProductionCashDayLimits {
    pub broker_account: String,
    pub strategy_id: StrategyId,
    pub day_start_secs: u64,
    pub max_daily_loss_rub_nanos: i128,
    #[serde(
        serialize_with = "crate::history_recovery::serialize_sorted_map",
        deserialize_with = "deserialize_limits"
    )]
    pub limits: HashMap<InstrumentId, CashPositionLimits>,
}

/// Operator-owned, single Moscow day limits. Opening equity precedes transfers at midnight.
/// The cash route disables margin consent independently of this profile.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProductionCashRisk {
    pub broker_account: String,
    pub strategy_id: StrategyId,
    /// UTC Unix seconds at Moscow midnight for the authorized day.
    pub day_start_secs: u64,
    pub opening_equity_rub_nanos: i128,
    pub max_daily_loss_rub_nanos: i128,
    #[serde(
        serialize_with = "crate::history_recovery::serialize_sorted_map",
        deserialize_with = "deserialize_limits"
    )]
    pub limits: HashMap<InstrumentId, CashPositionLimits>,
}

/// Daily equity at the audited portfolio cut. All amounts are billionths of a ruble.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DailyCashEquity {
    pub reported_rub_nanos: i128,
    pub net_transfers_rub_nanos: i128,
    pub adjusted_rub_nanos: i128,
    pub after_fees_rub_nanos: i128,
    pub floor_rub_nanos: i128,
}

impl DailyCashEquity {
    /// Equality with the floor already blocks admission.
    #[must_use]
    pub fn above_floor(&self) -> bool {
        self.after_fees_rub_nanos > self.floor_rub_nanos
    }
}

impl crate::production_cash::ProductionCashHistoryAudit {
    /// Bind one day's operator limits to the audited valuation across Moscow midnight.
    /// The resulting profile can be retained unchanged for intraday restarts.
    /// This does not install a profile or authorize any order.
    ///
    /// # Errors
    /// Returns an error if observations conflict, the account or day differs,
    /// limits are invalid or a transfer occurs at or after the opening boundary.
    pub fn prepare_cash_risk(
        &self,
        previous: &Self,
        opening: &crate::history_recovery::ProductionCashOpening,
        limits: ProductionCashDayLimits,
        max_span_ns: u64,
    ) -> anyhow::Result<ProductionCashRisk> {
        anyhow::ensure!(
            limits.broker_account == self.account.access.account
                && limits.day_start_secs == opening.day_start_secs,
            "cash limits differ from opening account or day"
        );
        let value = self.opening_equity_rub_nanos(previous, opening, max_span_ns)?;
        let profile = ProductionCashRisk {
            broker_account: limits.broker_account,
            day_start_secs: limits.day_start_secs,
            strategy_id: limits.strategy_id,
            opening_equity_rub_nanos: value,
            max_daily_loss_rub_nanos: limits.max_daily_loss_rub_nanos,
            limits: limits.limits,
        };
        let equity = self.daily_equity(&profile, 0)?;
        anyhow::ensure!(
            equity.adjusted_rub_nanos == value
                && self
                    .transfers
                    .iter()
                    .all(|transfer| transfer.at.as_u64() / 1_000_000_000 < opening.day_start_secs),
            "cash transfer at or after audited opening"
        );
        Ok(profile)
    }

    /// Apply a cash profile to this historical cut without granting trading permission.
    /// Include all outstanding and proposed fees in the estimate.
    ///
    /// # Errors
    /// Returns an error if the profile, account, observation day, transfers,
    /// currency or estimated fees are inconsistent.
    pub fn daily_equity(
        &self,
        profile: &ProductionCashRisk,
        fees_rub_nanos: i128,
    ) -> anyhow::Result<DailyCashEquity> {
        let snapshot = &self.account.inventory;
        anyhow::ensure!(
            profile.valid_scope(&self.account.access.account)
                && profile
                    .limits
                    .values()
                    .all(|row| row.max_position_units > 0 && row.max_order_units > 0),
            "invalid daily cash profile"
        );

        for window in [
            self.window,
            snapshot.positions_window,
            snapshot.portfolio_window,
        ] {
            profile.check_day(window.started_at)?;
            profile.check_day(window.received_at)?;
            anyhow::ensure!(
                window.started_at <= window.received_at,
                "invalid audit observation window"
            );
        }
        let adjusted = profile.performance_snapshot(snapshot, Some(&self.transfers))?;
        profile.equity_at_cut(snapshot, &adjusted, fees_rub_nanos)
    }
}

/// Additional buy-side limits in billionths of a ruble.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CashExposureLimits {
    /// Maximum estimated debit, including accrued interest and commission.
    pub max_purchase_rub_nanos: i128,
    /// Maximum marked holdings including accrued interest plus dirty consideration of all proposed buys.
    pub max_gross_exposure_rub_nanos: i128,
}

impl CashExposureLimits {
    /// # Errors
    ///
    /// Returns an error if either limit is nonpositive.
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.max_purchase_rub_nanos > 0 && self.max_gross_exposure_rub_nanos > 0,
            "nonpositive production cash exposure limit"
        );
        Ok(())
    }

    pub(crate) fn check_purchases<'a>(
        &self,
        snapshot: &AccountObservation,
        purchases: impl IntoIterator<Item = &'a PurchaseCost>,
    ) -> anyhow::Result<()> {
        let mut gross = snapshot
            .reported_cash_exposure_rub_nanos
            .filter(|amount| *amount >= 0)
            .and_then(|amount| amount.checked_add(snapshot.bond_exposure_adjustment?))
            .context("missing reconciled production securities valuation")?;

        for cost in purchases {
            gross = gross
                .checked_add(
                    cost.debit
                        .checked_sub(cost.fee)
                        .context("purchase fee overflow")?,
                )
                .context("gross exposure overflow")?;
            anyhow::ensure!(
                cost.debit <= self.max_purchase_rub_nanos
                    && gross <= self.max_gross_exposure_rub_nanos,
                "production purchase or gross exposure limit exceeded"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ProductionAdmissionRisk {
    pub max_order_value_rub_nanos: Option<i128>,
    pub allow_order_lists: bool,
    pub allow_mixed_cash_lists: bool,
    pub allow_immediate_limits: bool,
    pub profile: ProductionCashRisk,
    pub exposure: Option<CashExposureLimits>,
    pub max_working_orders: usize,
    pub max_working_orders_per_instrument: usize,
}

/// Validate an explicit production order count before opening the broker connection.
///
/// # Errors
///
/// Returns an error if the requested capacity exceeds recovery capacity or
/// multiple working orders lack portfolio-wide limits.
pub fn validate_working_capacity(
    max_working_orders: usize,
    exposure: Option<CashExposureLimits>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..crate::automatic_recovery::MAX_PENDING_ORDERS).contains(&max_working_orders),
        "invalid production working order limit"
    );
    anyhow::ensure!(
        max_working_orders == 1 || exposure.is_some(),
        "multiple production orders require exposure limits"
    );

    if let Some(limits) = exposure {
        limits.validate()?;
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct PurchaseBudget {
    pub proposed: PurchaseCost,
    pub peers: Vec<PurchaseCost>,
    pub sale_fees: HashMap<nautilus_core::UUID4, i128>,
}

/// Bind the verified broker estimate to exactly one prepared request.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PurchaseCost {
    pub request: nautilus_core::UUID4,
    debit: i128,
    fee: i128,
}

impl PurchaseCost {
    pub(crate) fn new(
        order: &PreparedOrder,
        estimate: &crate::production_cash::ProductionOrderPreview,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            estimate.lots == order.lots()
                && estimate.funding == crate::risk::OrderFunding::OwnFunds
                && estimate.commission.currency == Currency::RUB()
                && estimate.estimated_cash_movement.currency == Currency::RUB(),
            "invalid production purchase estimate"
        );
        let fee = crate::execution::money_nanos(estimate.commission)?;
        let debit = crate::execution::money_nanos(estimate.required_buy_cash(order)?)?;
        anyhow::ensure!(fee >= 0 && debit > fee, "invalid production purchase debit");
        Ok(Self {
            request: order.request_id(),
            debit,
            fee,
        })
    }
}

pub(crate) fn check_cash_order_value(
    order: &PreparedOrder,
    bond: Option<&crate::provider::VerifiedInstrument>,
    cap: Option<i128>,
) -> anyhow::Result<()> {
    let Some(cap) = cap else {
        return Ok(());
    };
    let units = order.native_units(order.lots())?;
    let value = order.cash_limit_value_with_reference(bond, units)?;
    anyhow::ensure!(
        units > 0 && value > 0 && value <= cap,
        "production cash order limit value exceeds cap"
    );
    Ok(())
}

impl ProductionAdmissionRisk {
    pub(crate) fn check_order_value(
        &self,
        order: &PreparedOrder,
        bond: Option<&crate::provider::VerifiedInstrument>,
    ) -> anyhow::Result<()> {
        check_cash_order_value(order, bond, self.max_order_value_rub_nanos)
    }

    pub(crate) fn validate_repricing(
        window: u64,
        max_age_ns: u64,
        exposure: Option<CashExposureLimits>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=max_age_ns).contains(&window),
            "production repricing requires a positive book age within max_age_ns"
        );
        exposure
            .context("production repricing requires exposure limits")?
            .validate()
    }

    pub(crate) fn validate_list_policy(&self) -> anyhow::Result<()> {
        if self.allow_mixed_cash_lists {
            anyhow::ensure!(
                self.allow_order_lists && self.exposure.is_some() && self.max_working_orders >= 2,
                "mixed lists require exposure limits and at least two account slots"
            );
            return Ok(());
        }
        Self::validate_lists(
            self.allow_order_lists,
            self.max_working_orders_per_instrument,
        )
    }

    pub(crate) fn validate_lists(enabled: bool, per_instrument: usize) -> anyhow::Result<()> {
        anyhow::ensure!(
            !enabled || per_instrument >= 2,
            "production order lists require at least two working orders per instrument"
        );
        Ok(())
    }

    pub(crate) fn validate_capacity(
        total: usize,
        per_instrument: usize,
        exposure: Option<CashExposureLimits>,
    ) -> anyhow::Result<()> {
        validate_working_capacity(total, exposure)?;
        anyhow::ensure!(
            (1..=total).contains(&per_instrument),
            "invalid production working order limit per instrument"
        );
        Ok(())
    }

    pub(crate) fn check_cost(
        &self,
        order: &PreparedOrder,
        snapshot: &AccountObservation,
        budget: Option<&PurchaseBudget>,
    ) -> anyhow::Result<()> {
        if order.side() == OrderSide::Sell {
            return Ok(());
        }
        let budget = budget.context("missing production purchase estimate")?;
        let estimate = &budget.proposed;
        anyhow::ensure!(
            estimate.request == order.request_id(),
            "production purchase estimate belongs to another request"
        );
        let mut fee = estimate.fee;
        let mut debit = estimate.debit;

        for peer in &budget.peers {
            fee = fee
                .checked_add(peer.fee)
                .context("working commission overflow")?;
            debit = debit
                .checked_add(peer.debit)
                .context("working debit overflow")?;
        }

        // Outstanding sales consume commission without releasing any proceeds.
        for &commission in budget.sale_fees.values() {
            anyhow::ensure!(commission >= 0, "negative working sale commission");
            fee = fee
                .checked_add(commission)
                .context("working commission overflow")?;
            debit = debit
                .checked_add(commission)
                .context("working debit overflow")?;
        }

        if !budget.peers.is_empty() || !budget.sale_fees.is_empty() {
            let cash = snapshot
                .money
                .iter()
                .chain(&snapshot.blocked_money)
                .try_fold(0_i128, |sum, money| {
                    anyhow::ensure!(
                        money.currency == Currency::RUB() && money.amount_nanos >= 0,
                        "invalid working order wallet"
                    );
                    sum.checked_add(money.amount_nanos)
                        .context("working wallet overflow")
                })?;
            anyhow::ensure!(debit <= cash, "working purchases exceed total cash");
        }
        self.profile.check_equity(snapshot, fee)?;

        if let Some(limits) = self.exposure {
            limits.check_purchases(snapshot, std::iter::once(estimate).chain(&budget.peers))?;
        }
        Ok(())
    }
}

impl ProductionCashRisk {
    // A profile may be prepared in advance. Check the actual clock at admission.
    fn valid_day_start(&self) -> bool {
        self.day_start_secs % 86_400 == 21 * 3600
            && self.day_start_secs.checked_mul(1_000_000_000).is_some()
    }

    pub(crate) fn valid_scope(&self, account: &str) -> bool {
        self.broker_account == account
            && !self.strategy_id.is_external()
            && self.valid_day_start()
            && self.max_daily_loss_rub_nanos > 0
            && self.opening_equity_rub_nanos > self.max_daily_loss_rub_nanos
            && !self.limits.is_empty()
    }

    // Keep spendable cash, marks and the original broker observation unchanged.
    // Only the daily drawdown calculation excludes external capital movements.
    pub(crate) fn performance_snapshot<'a>(
        &self,
        snapshot: &'a AccountObservation,
        transfers: Option<&[crate::history_recovery::CashTransferPosting]>,
    ) -> anyhow::Result<Cow<'a, AccountObservation>> {
        let transfers = transfers.context("missing verified production transfer history")?;
        anyhow::ensure!(
            snapshot.account == self.broker_account,
            "transfer account mismatch"
        );
        let mut net = 0_i128;

        for transfer in transfers {
            if transfer.at.as_u64() / 1_000_000_000 < self.day_start_secs {
                continue;
            }
            anyhow::ensure!(
                transfer.at <= snapshot.portfolio_window.started_at,
                "transfer is newer than production equity observation"
            );
            net = net
                .checked_add(transfer.amount_nanos)
                .context("daily transfer overflow")?;
        }
        let mut adjusted = Cow::Borrowed(snapshot);
        if net != 0 {
            let equity = adjusted
                .to_mut()
                .reported_portfolio_value
                .as_mut()
                .context("missing production equity")?;
            equity.amount_nanos = equity
                .amount_nanos
                .checked_sub(net)
                .context("transfer-adjusted equity overflow")?;
        }
        Ok(adjusted)
    }

    pub(crate) fn check_equity(
        &self,
        snapshot: &AccountObservation,
        fee: i128,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.equity_at_cut(snapshot, snapshot, fee)?.above_floor(),
            "production daily equity floor reached or invalid"
        );
        Ok(())
    }

    fn equity_at_cut(
        &self,
        snapshot: &AccountObservation,
        adjusted: &AccountObservation,
        fee: i128,
    ) -> anyhow::Result<DailyCashEquity> {
        let equity = adjusted
            .reported_portfolio_value
            .as_ref()
            .context("missing production equity")?;
        anyhow::ensure!(
            equity.currency == Currency::RUB()
                && fee >= 0
                && self.max_daily_loss_rub_nanos > 0
                && self.opening_equity_rub_nanos > self.max_daily_loss_rub_nanos,
            "production daily equity floor reached or invalid"
        );
        let reported = snapshot
            .reported_portfolio_value
            .as_ref()
            .context("missing production equity")?;
        Ok(DailyCashEquity {
            reported_rub_nanos: reported.amount_nanos,
            net_transfers_rub_nanos: reported
                .amount_nanos
                .checked_sub(equity.amount_nanos)
                .context("daily transfer overflow")?,
            adjusted_rub_nanos: equity.amount_nanos,
            after_fees_rub_nanos: equity
                .amount_nanos
                .checked_sub(fee)
                .context("daily fee overflow")?,
            floor_rub_nanos: self.opening_equity_rub_nanos - self.max_daily_loss_rub_nanos,
        })
    }

    pub(crate) fn check_day(&self, at: UnixNanos) -> anyhow::Result<()> {
        let start = self.day_start_secs;
        anyhow::ensure!(
            self.valid_day_start()
                && (at.as_u64() / 1_000_000_000)
                    .checked_sub(start)
                    .is_some_and(|elapsed| elapsed < 86_400),
            "production cash profile outside authorized Moscow day"
        );
        Ok(())
    }

    pub(crate) fn check(
        &self,
        strategy: StrategyId,
        order: &PreparedOrder,
        snapshot: &AccountObservation,
        now: UnixNanos,
        max_age_ns: u64,
        working_units: i64,
    ) -> anyhow::Result<()> {
        self.check_day(now)?;
        anyhow::ensure!(
            self.strategy_id == strategy
                && self.valid_scope(order.account())
                && snapshot.account == self.broker_account,
            "production risk profile routing mismatch"
        );

        for window in [snapshot.positions_window, snapshot.portfolio_window] {
            self.check_day(window.started_at)?;
            anyhow::ensure!(
                window.started_at <= window.received_at
                    && window.received_at <= now
                    && now.as_u64() - window.started_at.as_u64() <= max_age_ns,
                "invalid production risk observation window"
            );
        }
        let limits = self
            .limits
            .get(&order.instrument())
            .context("instrument outside production risk profile")?;
        let units = order.native_units(order.lots())?;
        anyhow::ensure!(
            units > 0 && units <= limits.max_order_units && limits.max_position_units > 0,
            "production order size exceeds profile"
        );
        anyhow::ensure!(working_units >= 0, "negative working position");
        let units = units
            .checked_add(working_units)
            .context("working position overflow")?;
        let held = if order.is_production_delivery() {
            anyhow::ensure!(
                snapshot.holdings.is_empty(),
                "securities in delivery account"
            );
            let mut rows = snapshot
                .currency_rows
                .iter()
                .filter(|row| row.uid == order.uid());
            let quantity = rows
                .next()
                .map_or(rust_decimal::Decimal::ZERO, |row| row.quantity);
            anyhow::ensure!(
                quantity.is_integer()
                    && quantity >= rust_decimal::Decimal::ZERO
                    && rows.next().is_none(),
                "invalid production delivery quantity"
            );
            i64::try_from(quantity).context("delivery quantity overflow")?
        } else {
            order.spot_holding(snapshot)?.map_or(0, |row| row.quantity)
        };

        match order.side() {
            OrderSide::Sell => anyhow::ensure!(units <= held, "short sale outside cash profile"),
            OrderSide::Buy => {
                anyhow::ensure!(
                    held.checked_add(units)
                        .is_some_and(|total| total <= limits.max_position_units),
                    "production position limit exceeded"
                );
                self.check_equity(snapshot, 0)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use nautilus_core::UUID4;
    use nautilus_model::{financial::ExactMoney, identifiers::ClientOrderId};
    use rust_decimal::Decimal;

    use super::*;
    use crate::{
        accounts::{Holding, ObservationWindow},
        execution::SandboxOrderClient,
        order_journal::OrderJournal,
        orders::{
            OrderInstruction,
            tests::{fixture, prepared},
        },
    };

    pub(crate) fn setup() -> (ProductionCashRisk, AccountObservation, UnixNanos) {
        let order = prepared();
        let strategy = StrategyId::from("CASH-001");
        let start = 21 * 3600;
        let now = UnixNanos::from(start * 1_000_000_000_u64);
        let profile = ProductionCashRisk {
            broker_account: order.account().to_owned(),
            strategy_id: strategy,
            day_start_secs: start,
            opening_equity_rub_nanos: 1000,
            max_daily_loss_rub_nanos: 100,
            limits: HashMap::from([(
                order.instrument(),
                CashPositionLimits {
                    max_order_units: 20,
                    max_position_units: 20,
                },
            )]),
        };
        let window = ObservationWindow {
            started_at: now,
            received_at: now,
        };
        let snapshot = AccountObservation {
            account: order.account().to_owned(),
            positions_window: window,
            portfolio_window: window,
            holdings: vec![],
            money: vec![],
            blocked_money: vec![],
            currency_rows: vec![],
            portfolio_rub: None,
            reported_cash_exposure_rub_nanos: None,
            bond_exposure_adjustment: Some(0),
            reported_daily_yield_rub_nanos: None,
            reported_portfolio_value: Some(ExactMoney {
                currency: Currency::RUB(),
                amount_nanos: 901,
            }),
            reported_averages: std::collections::HashMap::new(),
            bond_marks: std::collections::HashMap::new(),
            futures_margin: None,
        };
        (profile, snapshot, now)
    }

    pub(crate) fn daily_audit() -> (
        ProductionCashRisk,
        crate::production_cash::ProductionCashHistoryAudit,
    ) {
        use crate::{
            accounts::AccountAccess,
            history_recovery::CashTransferPosting,
            production_cash::{ProductionCashAudit, ProductionCashHistoryAudit},
        };
        let (profile, mut inventory, now) = setup();
        inventory.money.push(ExactMoney {
            currency: Currency::RUB(),
            amount_nanos: 0,
        });
        let audit = ProductionCashHistoryAudit {
            window: inventory.positions_window,
            executions: vec![],
            account: ProductionCashAudit {
                access: AccountAccess {
                    account: inventory.account.clone(),
                    full_access: false,
                    opened_at: Some(now),
                    window: inventory.positions_window,
                },
                balance: inventory.recovery_cash_balance(0).unwrap(),
                inventory,
            },
            operations: 2,
            spot_executions: 0,
            trades: 0,
            bond_coupon_postings: 0,
            bond_principal: vec![],
            bond_coupons: vec![],
            dividends: vec![],
            transfers: vec![
                CashTransferPosting {
                    operation_id: "in".into(),
                    at: now,
                    amount_nanos: 2,
                },
                CashTransferPosting {
                    operation_id: "out".into(),
                    at: now,
                    amount_nanos: -3,
                },
            ],
        };
        (profile, audit)
    }

    pub(crate) fn boundary_audit(
        offset: i64,
        carried: bool,
    ) -> crate::production_cash::ProductionCashHistoryAudit {
        let (_, mut audit) = daily_audit();
        let at = (75_600_000_000_000_u64.checked_add_signed(offset).unwrap()).into();
        audit.account.access.opened_at = Some(1.into());
        audit.operations = 0;
        audit.transfers.clear();
        let inventory = &mut audit.account.inventory;
        inventory.positions_window = ObservationWindow {
            started_at: at,
            received_at: at,
        };
        inventory.portfolio_window = inventory.positions_window;
        audit.window = inventory.positions_window;
        inventory.reported_cash_exposure_rub_nanos = Some(0);
        inventory
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos = 0;

        if carried {
            inventory.reported_cash_exposure_rub_nanos = Some(901);
            inventory
                .reported_portfolio_value
                .as_mut()
                .unwrap()
                .amount_nanos = 901;
            inventory.holdings.push(Holding {
                instrument: InstrumentId::from("TEST.MOEX"),
                uid: "uid".into(),
                position_uid: "position".into(),
                terms_id: "terms".into(),
                unblocked: 1,
                blocked: 0,
                quantity: 1,
            });
        }
        audit
    }

    #[rstest::rstest]
    fn daily_reference_tracks_changing_marks_without_authorizing_an_opening() {
        let mut previous = boundary_audit(1, true);
        let mut current = boundary_audit(2, true);
        previous.account.inventory.reported_daily_yield_rub_nanos = Some(-9);
        let inventory = &mut current.account.inventory;
        inventory.reported_daily_yield_rub_nanos = Some(2);
        inventory.reported_cash_exposure_rub_nanos = Some(912);
        inventory
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos = 912;
        assert_eq!(
            current.daily_reference_rub_nanos(&previous, 10).unwrap(),
            910
        );
        assert!(current.stable_equity_rub_nanos(&previous, 10).is_err());
        let (_, opening) = opening_limits();
        assert!(
            current
                .opening_equity_rub_nanos(&previous, &opening, 10)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case("midnight")]
    #[case("overlap")]
    #[case("operations")]
    #[case("yield")]
    #[case("missing")]
    #[case("overflow")]
    #[case("exposure")]
    fn daily_reference_rejects_inconsistent_observations(#[case] fault: &str) {
        let mut previous = boundary_audit(if fault == "midnight" { -1 } else { 1 }, true);
        let mut current = boundary_audit(if fault == "overlap" { 1 } else { 2 }, true);
        previous.account.inventory.reported_daily_yield_rub_nanos = Some(-9);
        let inventory = &mut current.account.inventory;
        inventory.reported_daily_yield_rub_nanos = Some(-9);

        match fault {
            "midnight" | "overlap" => {}
            "operations" => current.operations += 1,
            "yield" => inventory.reported_daily_yield_rub_nanos = Some(-8),
            "missing" => inventory.reported_daily_yield_rub_nanos = None,
            "overflow" => inventory.reported_daily_yield_rub_nanos = Some(i128::MIN),
            "exposure" => inventory.reported_cash_exposure_rub_nanos = Some(902),
            _ => unreachable!(),
        }
        assert!(current.daily_reference_rub_nanos(&previous, 10).is_err());
    }

    pub(crate) fn opening_limits() -> (
        ProductionCashDayLimits,
        crate::history_recovery::ProductionCashOpening,
    ) {
        let (profile, _, _) = setup();
        let limits = ProductionCashDayLimits {
            broker_account: profile.broker_account,
            strategy_id: profile.strategy_id,
            day_start_secs: profile.day_start_secs,
            max_daily_loss_rub_nanos: profile.max_daily_loss_rub_nanos,
            limits: profile.limits,
        };
        let opening = crate::history_recovery::ProductionCashOpening {
            day_start_secs: limits.day_start_secs,
            cash_rub_nanos: 0,
            holdings: HashMap::from([(InstrumentId::from("TEST.MOEX"), 1)]),
        };
        (limits, opening)
    }

    #[rstest::rstest]
    fn trading_archive_restores_all_caps_and_rejects_profile_only_fallback() {
        use crate::execution_client::{
            TBankProductionExecutionConfig, TBankProductionExecutionFactory,
            TBankReconciliationConfig,
        };

        let (day, opening) = opening_limits();
        let orders = CashAdmissionLimits {
            exposure: CashExposureLimits {
                max_purchase_rub_nanos: 900_000_000_001,
                max_gross_exposure_rub_nanos: 3_000_000_000_002,
            },
            max_order_value_rub_nanos: 1_000_000_000_003,
            max_working_orders: 3,
            max_working_orders_per_instrument: 2,
        };
        let limits = CashTradingLimits { day, orders };
        let (item, terms) = fixture();
        let instrument = terms.instrument;
        let directory = tempfile::tempdir().unwrap();
        let config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: limits.day.broker_account.clone(),
                token: "test-token".to_owned().into(),
                journal_path: directory.path().join("unused"),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![item],
            },
            instrument,
            terms: vec![terms],
            additional_instruments: vec![],
            max_age_ns: 10,
        };
        let prior = boundary_audit(-1, true);
        let current = boundary_audit(0, true);
        let later = boundary_audit(42, true);
        let (digest, bytes) = current
            .cash_trading_archive(&prior, &opening, limits.clone(), 1)
            .unwrap();
        let restored = config
            .clone()
            .with_restored_cash_risk(&later, &opening, &limits, &bytes, &digest)
            .unwrap();
        let row = TBankProductionExecutionFactory::cash_order_limits(restored.as_ref(), instrument)
            .unwrap()
            .unwrap();
        assert_eq!(
            row.max_order_value_rub_nanos,
            Some(orders.max_order_value_rub_nanos)
        );
        assert_eq!(
            row.max_purchase_rub_nanos,
            Some(orders.exposure.max_purchase_rub_nanos)
        );
        assert_eq!(
            row.max_gross_exposure_rub_nanos,
            Some(orders.exposure.max_gross_exposure_rub_nanos)
        );
        assert_eq!(row.max_working_orders, 3);
        assert_eq!(row.max_working_orders_per_instrument, 2);
        assert!(!row.allow_order_lists);
        assert!(
            later
                .restore_cash_risk(&opening, &limits.day, &bytes, &digest)
                .is_err()
        );
        let equity = |fees| later.archived_cash_equity(&opening, &limits, &bytes, &digest, fees);
        assert!(equity(99).unwrap().above_floor());
        assert!(!equity(100).unwrap().above_floor());
        assert!(equity(-1).is_err());
        let (old_digest, old_bytes) = current
            .cash_risk_archive(&prior, &opening, limits.day.clone(), 1)
            .unwrap();
        assert!(
            later
                .restore_trading_profile(&opening, &limits, &old_bytes, &old_digest)
                .is_err()
        );
        let mut foreign = config.clone();
        foreign.reconciliation.broker_account = "other".into();
        assert!(
            foreign
                .with_restored_cash_risk(&later, &opening, &limits, &bytes, &digest)
                .is_err()
        );
        #[cfg(feature = "python")]
        crate::python::check_trading_archive(config, &limits, &row);
        assert!(directory.path().read_dir().unwrap().next().is_none());
    }

    #[rstest::rstest]
    #[case("purchase")]
    #[case("gross")]
    #[case("value")]
    #[case("working")]
    #[case("per_instrument")]
    fn trading_archive_rejects_changed_or_invalid_caps(#[case] field: &str) {
        let (day, opening) = opening_limits();
        let mut limits = CashTradingLimits {
            day,
            orders: CashAdmissionLimits {
                exposure: CashExposureLimits {
                    max_purchase_rub_nanos: 20,
                    max_gross_exposure_rub_nanos: 30,
                },
                max_order_value_rub_nanos: 10,
                max_working_orders: 3,
                max_working_orders_per_instrument: 1,
            },
        };
        let prior = boundary_audit(-1, true);
        let current = boundary_audit(0, true);
        let later = boundary_audit(42, true);
        let save = |limits| current.cash_trading_archive(&prior, &opening, limits, 1);
        let (digest, bytes) = save(limits.clone()).unwrap();
        for change in [1, 0] {
            let orders = &mut limits.orders;
            match field {
                "purchase" => orders.exposure.max_purchase_rub_nanos = 21 * change,
                "gross" => orders.exposure.max_gross_exposure_rub_nanos = 31 * change,
                "value" => orders.max_order_value_rub_nanos = 11 * change,
                "working" => orders.max_working_orders = if change == 1 { 4 } else { 0 },
                "per_instrument" => {
                    orders.max_working_orders_per_instrument = if change == 1 { 2 } else { 0 }
                }
                _ => unreachable!(),
            }
            assert!(
                later
                    .restore_trading_profile(&opening, &limits, &bytes, &digest)
                    .is_err()
            );
        }
        assert!(save(limits).is_err());
    }

    #[rstest::rstest]
    fn cash_archive_restores_the_original_floor_after_marks_move() {
        let (limits, opening) = opening_limits();
        let prior = boundary_audit(-1, true);
        let current = boundary_audit(0, true);
        let (digest, bytes) = current
            .cash_risk_archive(&prior, &opening, limits.clone(), 1)
            .unwrap();
        let mut later = boundary_audit(42, true);
        later
            .account
            .inventory
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos = 805;
        later.account.inventory.reported_cash_exposure_rub_nanos = Some(805);
        let restored = later
            .restore_cash_risk(&opening, &limits, &bytes, &digest)
            .unwrap();
        assert_eq!(restored.opening_equity_rub_nanos, 901);
        assert!(later.daily_equity(&restored, 3).unwrap().above_floor());
        assert!(!later.daily_equity(&restored, 4).unwrap().above_floor());
    }

    #[rstest::rstest]
    #[case("digest")]
    #[case("truncated")]
    #[case("account")]
    #[case("strategy")]
    #[case("day")]
    #[case("allowance")]
    #[case("units")]
    #[case("holding")]
    #[case("cash")]
    #[case("history")]
    #[case("overlap")]
    fn cash_archive_rejects_conflicting_evidence(#[case] fault: &str) {
        let (mut limits, mut opening) = opening_limits();
        let prior = boundary_audit(-1, true);
        let current = boundary_audit(0, true);
        let (mut digest, mut bytes) = current
            .cash_risk_archive(&prior, &opening, limits.clone(), 1)
            .unwrap();
        let mut later = boundary_audit(42, true);

        match fault {
            "digest" => digest.clear(),
            "truncated" => bytes.truncate(10),
            "account" => limits.broker_account.push('2'),
            "strategy" => limits.strategy_id = StrategyId::from("OTHER-001"),
            "day" => opening.day_start_secs += 86400,
            "allowance" => limits.max_daily_loss_rub_nanos += 1,
            "units" => limits.limits.values_mut().next().unwrap().max_order_units += 1,
            "holding" => opening.holdings.clear(),
            "cash" => opening.cash_rub_nanos += 1,
            "history" => later
                .transfers
                .push(crate::history_recovery::CashTransferPosting {
                    operation_id: "late".into(),
                    amount_nanos: 1,
                    at: 2.into(),
                }),
            "overlap" => later = current,
            _ => unreachable!(),
        }
        assert!(
            later
                .restore_cash_risk(&opening, &limits, &bytes, &digest)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn cash_opening_profile_survives_restart_without_resetting_the_daily_floor() {
        let (limits, opening) = opening_limits();
        let prior = boundary_audit(-1, true);
        let current = boundary_audit(0, true);
        let profile = current
            .prepare_cash_risk(&prior, &opening, limits.clone(), 1)
            .unwrap();
        assert_eq!(profile.opening_equity_rub_nanos, 901);
        assert_eq!(profile.limits, limits.limits);
        assert_eq!(profile.strategy_id, limits.strategy_id);
        let encoded = serde_json::to_string(&profile).unwrap();
        let restored: ProductionCashRisk = serde_json::from_str(&encoded).unwrap();
        assert_eq!(profile, restored);
        let mut later = boundary_audit(42, true);
        later
            .account
            .inventory
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos = 805;
        let equity = later.daily_equity(&restored, 4).unwrap();
        assert_eq!(equity.floor_rub_nanos, 801);
        assert!(!equity.above_floor());
        assert!(later.daily_equity(&restored, 3).unwrap().above_floor());
        assert!(
            later
                .prepare_cash_risk(&current, &opening, limits, 100)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case("account")]
    #[case("day")]
    #[case("external")]
    #[case("loss")]
    #[case("units")]
    #[case("empty")]
    #[case("valuation")]
    #[case("opening")]
    #[case("transfer")]
    fn cash_opening_profile_rejects_conflicting_evidence(#[case] change: &str) {
        let (mut limits, mut opening) = opening_limits();
        let mut prior = boundary_audit(-1, true);
        let mut current = boundary_audit(0, true);

        match change {
            "account" => limits.broker_account = "other".into(),
            "day" => limits.day_start_secs += 86_400,
            "external" => limits.strategy_id = StrategyId::external(),
            "loss" => limits.max_daily_loss_rub_nanos = 901,
            "units" => limits.limits.values_mut().next().unwrap().max_order_units = 0,
            "empty" => limits.limits.clear(),
            "valuation" => current.account.inventory.reported_portfolio_value = None,
            "opening" => opening.holdings.clear(),
            "transfer" => {
                current.transfers = daily_audit().1.transfers;
                current.transfers[1].amount_nanos = -current.transfers[0].amount_nanos;
                prior.transfers.clone_from(&current.transfers);
            }
            _ => unreachable!(),
        }
        assert!(
            current
                .prepare_cash_risk(&prior, &opening, limits, 1)
                .is_err()
        );
    }

    #[cfg(feature = "python")]
    #[rstest::rstest]
    fn python_cash_archive_round_trip_requires_independent_digest() {
        use pyo3::{prelude::*, types::PyDict};

        use crate::python::{PyTBankCashHistoryAudit, PyTBankCashOpening};

        let (limits, opening) = opening_limits();
        let json = serde_json::to_string(&limits).unwrap();
        Python::initialize();
        Python::attach(|py| {
            let audit = |offset| {
                Py::new(
                    py,
                    PyTBankCashHistoryAudit::from(boundary_audit(offset, true)),
                )
                .unwrap()
            };
            let previous = audit(-1);
            let current = audit(0);
            let later = audit(12);
            let start = Py::new(py, PyTBankCashOpening::from(opening)).unwrap();
            let kwargs = PyDict::new(py);
            kwargs.set_item("max_span_ns", 1).unwrap();
            #[cfg(unix)]
            let directory = tempfile::tempdir().unwrap();
            #[cfg(unix)]
            kwargs.set_item("directory", directory.path()).unwrap();
            let (digest, bytes) = current
                .bind(py)
                .call_method(
                    "cash_risk_archive",
                    (&previous, &start, &json),
                    Some(&kwargs),
                )
                .unwrap()
                .extract::<(String, Vec<u8>)>()
                .unwrap();
            #[cfg(unix)]
            assert_eq!(
                crate::tbank::read_archive(directory.path(), &digest).unwrap(),
                bytes
            );
            let restore = |key: &str| {
                later.bind(py).call_method1(
                    "restore_cash_risk_json",
                    (&start, &json, pyo3::types::PyBytes::new(py, &bytes), key),
                )
            };
            assert!(restore("wrong").is_err());
            let encoded = restore(&digest).unwrap().extract::<String>().unwrap();
            let profile: ProductionCashRisk = serde_json::from_str(&encoded).unwrap();
            assert_eq!(profile.opening_equity_rub_nanos, 901);
            assert_eq!(profile.limits, limits.limits);
        });
    }

    #[cfg(feature = "python")]
    #[rstest::rstest]
    fn python_cash_opening_profile_round_trips_into_daily_equity() {
        use pyo3::{prelude::*, types::PyDict};

        use crate::python::{PyTBankCashHistoryAudit, PyTBankCashOpening};

        let (limits, opening) = opening_limits();
        let json = serde_json::to_string(&limits).unwrap();
        let prior = boundary_audit(-1, true);
        let current = boundary_audit(0, true);
        let expected = current
            .prepare_cash_risk(&prior, &opening, limits, 1)
            .unwrap();
        Python::initialize();
        Python::attach(|py| {
            let previous = Py::new(py, PyTBankCashHistoryAudit::from(prior)).unwrap();
            let audit = Py::new(py, PyTBankCashHistoryAudit::from(current)).unwrap();
            let start = Py::new(py, PyTBankCashOpening::from(opening)).unwrap();
            let kwargs = PyDict::new(py);
            kwargs.set_item("max_span_ns", 1).unwrap();
            let prepare = |input: &str| {
                audit.bind(py).call_method(
                    "prepare_cash_risk_json",
                    (&previous, &start, input),
                    Some(&kwargs),
                )
            };
            let encoded = prepare(&json).unwrap().extract::<String>().unwrap();
            assert_eq!(
                serde_json::from_str::<ProductionCashRisk>(&encoded).unwrap(),
                expected
            );
            assert!(prepare(&encoded).is_err());
            assert!(prepare("{}").is_err());
            let equity = audit
                .bind(py)
                .call_method1("daily_equity", (&encoded, 100))
                .unwrap();
            assert!(
                !equity
                    .getattr("above_floor")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
        });
    }

    #[rstest::rstest]
    fn cash_opening_bounds_the_whole_history_read() {
        let mut previous = boundary_audit(-3, false);
        let mut current = boundary_audit(3, false);
        let opening = crate::history_recovery::ProductionCashOpening {
            day_start_secs: 75_600,
            cash_rub_nanos: 0,
            holdings: HashMap::new(),
        };
        let midnight = opening.day_start_secs * 1_000_000_000;
        previous.window.started_at = (midnight - 5).into();
        current.window.received_at = (midnight + 5).into();
        assert_eq!(
            current
                .opening_equity_rub_nanos(&previous, &opening, 10)
                .unwrap(),
            0
        );
        assert!(current.stable_equity_rub_nanos(&previous, 9).is_err());
        previous.window.received_at = midnight.into();
        assert!(
            current
                .opening_equity_rub_nanos(&previous, &opening, 10)
                .is_err()
        );
        previous.window.received_at = (midnight - 2).into();
        current.window.started_at = (midnight - 1).into();
        assert!(
            current
                .opening_equity_rub_nanos(&previous, &opening, 10)
                .is_err()
        );
        current.window.started_at = previous.window.received_at;
        assert!(current.stable_equity_rub_nanos(&previous, 10).is_err());
        current.window.started_at = (midnight + 4).into();
        assert!(current.stable_equity_rub_nanos(&previous, 10).is_err());
        let (profile, mut report) = daily_audit();
        report.window.started_at = (midnight - 1).into();
        assert!(report.daily_equity(&profile, 0).is_err());
    }

    #[rstest::rstest]
    fn cash_opening_detects_revised_fills_with_unchanged_counts(
        #[values("id", "commission", "price", "units", "trade")] field: &str,
    ) {
        use nautilus_model::identifiers::TradeId;

        use crate::history_recovery::{HistoricalSpotExecution, HistoricalSpotTrade};

        let mut previous = boundary_audit(-1, true);
        let mut current = boundary_audit(0, true);

        for report in [&mut previous, &mut current] {
            report.operations = 1;
            report.spot_executions = 1;
            report.trades = 1;
            report.executions.push(HistoricalSpotExecution {
                operation_id: "purchase".into(),
                instrument_id: InstrumentId::from("TEST.MOEX"),
                side: OrderSide::Buy,
                commission_nanos: 1,
                trades: vec![HistoricalSpotTrade {
                    id: TradeId::from("trade"),
                    at: 100.into(),
                    units: 1,
                    price_nanos: 900,
                }],
                bond_cash: None,
                contract: None,
                opening: None,
            });
        }
        assert_eq!(current.stable_equity_rub_nanos(&previous, 1).unwrap(), 901);
        let execution = &mut current.executions[0];

        match field {
            "id" => execution.operation_id.push('x'),
            "commission" => execution.commission_nanos += 1,
            "price" => execution.trades[0].price_nanos += 1,
            "units" => execution.trades[0].units += 1,
            "trade" => execution.trades[0].id = TradeId::from("other"),
            _ => unreachable!(),
        }
        assert!(current.stable_equity_rub_nanos(&previous, 1).is_err());
    }

    #[rstest::rstest]
    fn cash_opening_requires_exact_matching_values_across_midnight(
        #[values(false, true)] carried: bool,
    ) {
        use crate::history_recovery::ProductionCashOpening;

        let prior = boundary_audit(-1, carried);
        let current = boundary_audit(0, carried);
        let opening = ProductionCashOpening {
            day_start_secs: 75_600,
            cash_rub_nanos: 0,
            holdings: if carried {
                HashMap::from([(InstrumentId::from("TEST.MOEX"), 1)])
            } else {
                HashMap::new()
            },
        };
        let expected = if carried { 901 } else { 0 };
        assert_eq!(
            current
                .opening_equity_rub_nanos(&prior, &opening, 1)
                .unwrap(),
            expected
        );
        let later = boundary_audit(1, carried);
        assert_eq!(
            later.stable_equity_rub_nanos(&current, 1).unwrap(),
            expected
        );
        assert!(
            later
                .opening_equity_rub_nanos(&current, &opening, 1)
                .is_err()
        );
        assert!(later.opening_equity_rub_nanos(&prior, &opening, 1).is_err());
        assert!(prior.stable_equity_rub_nanos(&current, 1).is_err());
        assert!(current.stable_equity_rub_nanos(&current, 1).is_err());
        assert!(
            current
                .stable_equity_rub_nanos(&prior, 120_000_000_001)
                .is_err()
        );
        let mut wrong = opening;
        wrong.cash_rub_nanos = 1;
        assert!(current.opening_equity_rub_nanos(&prior, &wrong, 1).is_err());
        wrong.cash_rub_nanos = 0;
        wrong.holdings.insert(InstrumentId::from("TEST.MOEX"), 2);
        assert!(current.opening_equity_rub_nanos(&prior, &wrong, 1).is_err());
    }

    #[rstest::rstest]
    fn cash_opening_rejects_revised_activity_and_marks(
        #[values(
            "amount", "activity", "account", "exposure", "position", "income", "missing", "terms"
        )]
        fault: &str,
    ) {
        let previous = boundary_audit(-1, true);
        let mut current = boundary_audit(0, true);
        let inventory = &mut current.account.inventory;

        match fault {
            "amount" => {
                inventory
                    .reported_portfolio_value
                    .as_mut()
                    .unwrap()
                    .amount_nanos += 1;
                inventory.reported_cash_exposure_rub_nanos = Some(902);
            }
            "activity" => current.operations += 1,
            "account" => current.account.access.account.push('x'),
            "exposure" => inventory.reported_cash_exposure_rub_nanos = None,
            "position" => inventory.holdings[0].quantity += 1,
            "income" => current.transfers = daily_audit().1.transfers,
            "missing" => inventory.reported_portfolio_value = None,
            "terms" => inventory.holdings[0].terms_id.push('x'),
            _ => unreachable!(),
        }
        assert!(current.stable_equity_rub_nanos(&previous, 1).is_err());
    }

    #[rstest::rstest]
    fn daily_equity_matches_admission_at_the_exact_floor(#[values(0, 1, 2, 3)] fee: i128) {
        let (profile, audit) = daily_audit();
        let result = audit.daily_equity(&profile, fee).unwrap();
        assert_eq!(result.reported_rub_nanos, 901);
        assert_eq!(result.net_transfers_rub_nanos, -1);
        assert_eq!(result.adjusted_rub_nanos, 902);
        assert_eq!(result.floor_rub_nanos, 900);
        assert_eq!(result.after_fees_rub_nanos, 902 - fee);
        assert_eq!(result.above_floor(), fee < 2);
        let adjusted = profile
            .performance_snapshot(&audit.account.inventory, Some(&audit.transfers))
            .unwrap();
        assert_eq!(
            profile.check_equity(&adjusted, fee).is_ok(),
            result.above_floor()
        );
    }

    #[rstest::rstest]
    fn daily_equity_rejects_wrong_scope_day_and_invalid_amounts() {
        let (profile, mut audit) = daily_audit();
        assert!(audit.daily_equity(&profile, -1).is_err());
        assert!(profile.check_equity(&audit.account.inventory, -1).is_err());
        let mut wrong = profile.clone();
        wrong.day_start_secs += 86400;
        assert!(audit.daily_equity(&wrong, 0).is_err());
        wrong = profile.clone();
        wrong.broker_account.push('x');
        assert!(audit.daily_equity(&wrong, 0).is_err());
        let end = audit.account.inventory.portfolio_window.received_at;
        audit.account.inventory.portfolio_window.received_at =
            (end.as_u64() + 86_400_000_000_000).into();
        assert!(audit.daily_equity(&profile, 0).is_err());
        audit.account.inventory.portfolio_window.received_at = end;
        audit
            .account
            .inventory
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .currency = Currency::USD();
        assert!(audit.daily_equity(&profile, 0).is_err());
        audit.account.inventory.reported_portfolio_value = None;
        assert!(audit.daily_equity(&profile, 0).is_err());
    }

    #[cfg(feature = "python")]
    #[rstest::rstest]
    fn python_daily_equity_uses_native_cash_profile() {
        use pyo3::prelude::*;

        let (profile, audit) = daily_audit();
        let json = serde_json::to_string(&profile).unwrap();
        Python::initialize();
        Python::attach(|py| {
            let native = Py::new(py, crate::python::PyTBankCashHistoryAudit::from(audit)).unwrap();
            let report = native.bind(py);
            assert_eq!(
                report
                    .getattr("portfolio_value_rub_nanos")
                    .unwrap()
                    .extract::<i128>()
                    .unwrap(),
                901
            );
            let result = report.call_method1("daily_equity", (&json, 2)).unwrap();

            for (field, expected) in [
                ("reported_rub_nanos", 901),
                ("net_transfers_rub_nanos", -1),
                ("adjusted_rub_nanos", 902),
                ("after_fees_rub_nanos", 900),
                ("floor_rub_nanos", 900),
            ] {
                assert_eq!(
                    result.getattr(field).unwrap().extract::<i128>().unwrap(),
                    expected
                );
            }
            assert!(
                !result
                    .getattr("above_floor")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            assert!(report.call_method1("daily_equity", ("{}", 0)).is_err());
            assert!(report.call_method1("daily_equity", (&json, -1)).is_err());
        });
    }

    #[rstest::rstest]
    fn transfers_exclude_midnight_funding_from_drawdown_without_changing_cash() {
        use crate::history_recovery::CashTransferPosting;

        let (risk, snapshot, now) = setup();
        let posting = |id: &str, at: u64, amount_nanos| CashTransferPosting {
            operation_id: id.into(),
            at: at.into(),
            amount_nanos,
        };
        let at = now.as_u64();
        let mut rows = vec![posting("previous", at - 1, 200), posting("deposit", at, 1)];
        assert!(risk.check_equity(&snapshot, 0).is_ok());
        let adjusted = risk.performance_snapshot(&snapshot, Some(&rows)).unwrap();
        assert!(risk.check_equity(&adjusted, 0).is_err());
        rows.push(posting("withdrawal", at, -2));
        let adjusted = risk.performance_snapshot(&snapshot, Some(&rows)).unwrap();
        risk.check_equity(&adjusted, 1).unwrap();
        assert!(risk.check_equity(&adjusted, 2).is_err());
        assert_eq!(
            snapshot
                .reported_portfolio_value
                .as_ref()
                .unwrap()
                .amount_nanos,
            901
        );
        assert!(risk.performance_snapshot(&snapshot, None).is_err());
        rows.push(posting("late", at + 1, -3));
        assert!(risk.performance_snapshot(&snapshot, Some(&rows)).is_err());
        let overflow = [posting("huge", at, i128::MIN)];
        assert!(
            risk.performance_snapshot(&snapshot, Some(&overflow))
                .is_err()
        );
    }

    #[rstest::rstest]
    fn production_repricing_requires_consent_freshness_and_revised_budget() {
        use nautilus_model::{
            data::QuoteTick,
            types::{Price, Quantity},
        };

        use crate::recovery::tests::{reopen_working, working_account, working_journal};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("repricing.jsonl");
        drop(working_journal(&path, true));
        let (profile, mut snapshot, now) = setup();
        let strategy = profile.strategy_id;
        let mut owner = reopen_working(&path, true, strategy, 1);
        snapshot
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos = 5_000_000_000_000;
        snapshot.reported_cash_exposure_rub_nanos = Some(0);
        let original = prepared();
        let (verified, terms) = fixture();
        let mut order = PreparedOrder::prepare(
            original.account(),
            UUID4::new(),
            original.client_order_id(),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(10030, 2)),
            15.into(),
            5,
        )
        .unwrap();
        let quote = QuoteTick::new_checked(
            order.instrument(),
            Price::from("100.30"),
            Price::from("100.31"),
            Quantity::from(10),
            Quantity::from(10),
            (now.as_u64() - 1).into(),
            now,
        )
        .unwrap();
        order.retain_reprice_book(
            original.request_id(),
            &[original.request_id()],
            working_account(true),
            quote,
            now,
            1,
        );
        order.validate_replacement(&original).unwrap();
        let mut budget = PurchaseBudget {
            proposed: PurchaseCost {
                request: order.request_id(),
                debit: 2_010_000_000_000,
                fee: 4_000_000_000,
            },
            sale_fees: HashMap::new(),
            peers: Vec::new(),
        };
        let check =
            |owner: &SandboxOrderClient, order: &PreparedOrder, at, budget: &PurchaseBudget| {
                owner.check_production_risk(strategy, order, &snapshot, at, 2, Some(budget))
            };
        assert!(check(&owner, &order, now, &budget).is_err());
        owner.max_reprice_book_age_ns = Some(2);
        assert!(check(&owner, &order, now, &budget).is_err());
        owner.max_reprice_book_age_ns = Some(1);
        check(&owner, &order, now, &budget).unwrap();
        assert!(check(&owner, &order, (now.as_u64() + 1).into(), &budget).is_err());
        let mut foreign = order.clone();
        foreign.retain_reprice_book(
            original.request_id(),
            &[original.request_id()],
            working_account(false),
            quote,
            now,
            1,
        );
        assert!(check(&owner, &foreign, now, &budget).is_err());
        budget.proposed.debit += 1;
        assert!(check(&owner, &order, now, &budget).is_err());
        budget.proposed.debit -= 1;
        budget.proposed.request = original.request_id();
        assert!(check(&owner, &order, now, &budget).is_err());
    }

    #[rstest::rstest]
    fn working_purchase_budget_after_restart_counts_each_request_once(
        #[values(false, true)] same: bool,
    ) {
        use nautilus_model::orders::Order;

        use crate::recovery::tests::{
            reopen_with_limits, reopen_working, working_journal, working_pair_on,
        };

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("working.jsonl");
        let mut journal = working_journal(&path, true);
        let pair = working_pair_on(&mut journal, true, same);
        let strategy = pair.snapshots[0].1.strategy_id();
        let original = pair.snapshots[0].0;
        let peer = pair.snapshots[1].0;
        drop(journal);

        let (_, mut snapshot, now) = setup();
        let rub = |amount_nanos| ExactMoney {
            currency: Currency::RUB(),
            amount_nanos,
        };
        snapshot.reported_portfolio_value = Some(rub(5_000_000_000_000));
        snapshot.reported_cash_exposure_rub_nanos = Some(0);
        snapshot.money.push(rub(990_000_000_000));
        snapshot.blocked_money.push(rub(4_010_000_000_000));
        let order = prepared();
        let cost = |request| PurchaseCost {
            request,
            debit: 2_006_000_000_000,
            fee: 1_000_000_000,
        };
        let mut budget = PurchaseBudget {
            proposed: cost(order.request_id()),
            sale_fees: HashMap::new(),
            peers: vec![cost(peer)],
        };
        let owner = reopen_working(&path, true, strategy, 1);
        assert!(
            owner
                .check_production_risk(strategy, &order, &snapshot, now, 1, Some(&budget))
                .is_err()
        );
        drop(owner);

        if same {
            for (cap, position, reason) in [
                (
                    1,
                    40,
                    "production working order limit per instrument reached",
                ),
                (2, 39, "production position limit exceeded"),
            ] {
                let owner = reopen_with_limits(&path, true, strategy, 3, cap, position);
                let error = owner
                    .check_production_risk(strategy, &order, &snapshot, now, 1, Some(&budget))
                    .unwrap_err();
                assert_eq!(error.to_string(), reason);
                assert!(
                    owner
                        .verify_working_scope(
                            &owner.journal().pending(),
                            &pair.snapshots,
                            Some(order.instrument())
                        )
                        .is_err()
                );
            }
        }
        let owner = reopen_with_limits(
            &path,
            true,
            strategy,
            2,
            if same { 2 } else { 1 },
            if same { 40 } else { 20 },
        );
        let check = |snapshot: &AccountObservation, budget: &PurchaseBudget| {
            owner.check_production_risk(strategy, &order, snapshot, now, 1, Some(budget))
        };
        check(&snapshot, &budget).unwrap();
        let pending = owner.journal().pending();
        owner
            .verify_working_scope(&pending, &pair.snapshots, None)
            .unwrap();
        assert!(
            owner
                .verify_working_scope(&pending, &pair.snapshots, Some(order.instrument()))
                .is_err()
        );
        budget.peers.clear();
        assert!(check(&snapshot, &budget).is_err());
        budget.peers.push(cost(original));
        assert!(check(&snapshot, &budget).is_err());
        budget.peers[0] = cost(peer);
        budget.peers.push(cost(peer));
        assert!(check(&snapshot, &budget).is_err());
        budget.peers.pop();
        snapshot.reported_cash_exposure_rub_nanos = Some(1);
        assert!(check(&snapshot, &budget).is_err());
        snapshot.reported_cash_exposure_rub_nanos = Some(0);
        snapshot.reported_portfolio_value = Some(rub(4_997_000_000_000));
        assert!(check(&snapshot, &budget).is_err());
        snapshot.reported_portfolio_value = Some(rub(4_997_000_000_001));
        check(&snapshot, &budget).unwrap();
        snapshot.money[0] = rub(1_999_999_999);
        assert!(check(&snapshot, &budget).is_err());
        snapshot.money[0] = rub(2_000_000_000);
        check(&snapshot, &budget).unwrap();
        budget.peers[0].debit = i128::MAX;
        assert!(check(&snapshot, &budget).is_err());
        drop(owner);
        let owner = reopen_working(&path, true, StrategyId::from("OTHER-001"), 3);
        assert!(
            owner
                .verify_working_scope(&pending, &pair.snapshots, None)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case::clean(2800, 7)]
    #[case::dirty(2807, 0)]
    fn gross_limit_counts_interest_once_across_fixed_and_floating_bonds(
        #[case] total: i64,
        #[case] adjustment: i128,
    ) {
        use serde_json::json;

        let rub = |units: i64| json!({"currency":"rub","units":units.to_string()});
        let mut positions = json!({"accountId":"a","money":[rub(100)],"securities":[]});
        let mut portfolio = json!({
            "accountId":"a","positions":[],
            "totalAmountPortfolio":rub(total+100),"totalAmountCurrencies":rub(100),
            "totalAmountBonds":rub(total),"totalAmountShares":rub(0),"totalAmountEtf":rub(0)
        });
        let mut inventory = Vec::new();

        for (uid, floating, quantity, clean, accrued) in
            [("FIXED", false, 2, 900, 2), ("FLOAT", true, 1, 1000, 3)]
        {
            let (mut issue, _) = crate::orders::tests::bond_fixture();
            issue.manifest.mapping.instrument = format!("{uid}.MOEX").parse().unwrap();
            issue.manifest.mapping.uid = uid.into();
            issue.manifest.position_uid = format!("pos-{uid}");
            issue.source["instrument"]["floatingCouponFlag"] = json!(floating);
            issue.source["instrument"]["indexedNominalFlag"] = json!(false);
            issue.production_bond_history_nominal().unwrap();
            positions["securities"].as_array_mut().unwrap().push(json!({
                "instrumentUid":uid,"positionUid":issue.manifest.position_uid,"balance":quantity.to_string()
            }));
            portfolio["positions"].as_array_mut().unwrap().push(json!({
                "instrumentUid":uid,"positionUid":issue.manifest.position_uid,"instrumentType":"bond",
                "quantity":{"units":quantity.to_string()},"currentPrice":rub(clean),"currentNkd":rub(accrued)
            }));
            inventory.push(issue);
        }
        let window = ObservationWindow {
            started_at: 1.into(),
            received_at: 2.into(),
        };
        let decode = |data| {
            crate::accounts::decode("a", positions.clone(), data, &inventory, (window, window))
                .unwrap()
        };
        let snapshot = decode(portfolio.clone());
        assert_eq!(
            snapshot.reported_cash_exposure_rub_nanos,
            Some(i128::from(total) * 1_000_000_000)
        );
        assert_eq!(
            snapshot.bond_exposure_adjustment,
            Some(adjustment * 1_000_000_000)
        );
        assert_eq!(snapshot.bond_marks.len(), 2);
        let buys = [PurchaseCost {
            request: UUID4::new(),
            debit: 10_000_000_001,
            fee: 1,
        }];
        let mut limits = CashExposureLimits {
            max_purchase_rub_nanos: buys[0].debit,
            max_gross_exposure_rub_nanos: 2_817_000_000_000,
        };
        limits.check_purchases(&snapshot, &buys).unwrap();
        limits.max_gross_exposure_rub_nanos -= 1;
        assert!(limits.check_purchases(&snapshot, &buys).is_err());
        limits.max_gross_exposure_rub_nanos = i128::MAX;

        for (field, value) in [
            ("currentNkd", serde_json::Value::Null),
            ("currentPrice", rub(999)),
            ("currentNkd", json!({"currency":"usd","units":"3"})),
        ] {
            let mut changed = portfolio.clone();
            changed["positions"][1][field] = value;
            let incomplete = decode(changed);
            assert_eq!(
                incomplete.reported_cash_exposure_rub_nanos,
                snapshot.reported_cash_exposure_rub_nanos
            );
            assert!(incomplete.bond_marks.is_empty());
            assert!(limits.check_purchases(&incomplete, &buys).is_err());
        }
    }

    #[rstest::rstest]
    fn above_gross_limit_allows_sale_only_budget_with_reconciled_marks() {
        let (_, mut snapshot, _) = setup();
        let limits = CashExposureLimits {
            max_purchase_rub_nanos: 1_000_000_000_000,
            max_gross_exposure_rub_nanos: 3_000_000_000_000,
        };
        let purchase = PurchaseCost {
            request: UUID4::new(),
            debit: 1_000_000_000,
            fee: 1_000_000,
        };
        snapshot.reported_cash_exposure_rub_nanos = Some(limits.max_gross_exposure_rub_nanos + 1);
        limits.check_purchases(&snapshot, []).unwrap();
        assert!(limits.check_purchases(&snapshot, [&purchase]).is_err());

        snapshot.bond_exposure_adjustment = None;
        assert!(limits.check_purchases(&snapshot, []).is_err());
        snapshot.bond_exposure_adjustment = Some(0);
        snapshot.reported_cash_exposure_rub_nanos = None;
        assert!(limits.check_purchases(&snapshot, []).is_err());
    }

    #[rstest::rstest]
    fn delivery_purchases_share_marked_exposure_and_charge_fees_per_debit() {
        let (_, mut snapshot, _) = setup();
        let cost = |debit, fee| PurchaseCost {
            request: UUID4::new(),
            debit,
            fee,
        };
        let buys = [cost(101, 1), cost(202, 2)];
        let mut limits = CashExposureLimits {
            max_purchase_rub_nanos: 202,
            max_gross_exposure_rub_nanos: 700,
        };
        snapshot.reported_cash_exposure_rub_nanos = Some(400);
        limits.check_purchases(&snapshot, &buys).unwrap();
        limits.max_purchase_rub_nanos = 201;
        assert!(limits.check_purchases(&snapshot, &buys).is_err());
        limits.max_purchase_rub_nanos = 202;

        for mark in [None, Some(401), Some(-1), Some(i128::MAX)] {
            snapshot.reported_cash_exposure_rub_nanos = mark;
            assert!(limits.check_purchases(&snapshot, &buys).is_err());
        }
    }

    #[rstest::rstest]
    fn purchase_includes_commission_in_drawdown_and_debit_only() {
        use nautilus_model::types::Money;

        use crate::{production_cash::ProductionOrderPreview, risk::OrderFunding};

        let (profile, mut snapshot, _) = setup();
        let order = prepared();
        let mut preview = ProductionOrderPreview {
            lots: order.lots(),
            max_lots: order.lots(),
            funding: OrderFunding::OwnFunds,
            principal: Money::from("2005 RUB"),
            accrued_interest: None,
            commission: Money::from("1 RUB"),
            estimated_cash_movement: Money::from("2006 RUB"),
        };
        let estimate = PurchaseBudget {
            proposed: PurchaseCost::new(&order, &preview).unwrap(),
            sale_fees: HashMap::new(),
            peers: Vec::new(),
        };
        let mut risk = ProductionAdmissionRisk {
            max_order_value_rub_nanos: None,
            profile,
            exposure: None,
            max_working_orders: 1,
            max_working_orders_per_instrument: 1,
            allow_order_lists: false,
            allow_mixed_cash_lists: false,
            allow_immediate_limits: false,
        };
        snapshot
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos = 1_000_000_900;
        assert!(risk.check_cost(&order, &snapshot, Some(&estimate)).is_err());
        snapshot
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos += 1;
        risk.check_cost(&order, &snapshot, Some(&estimate)).unwrap();
        let limits = CashExposureLimits {
            max_purchase_rub_nanos: 2_006_000_000_000,
            max_gross_exposure_rub_nanos: 2_105_000_000_000,
        };
        risk.exposure = Some(limits);
        assert!(risk.check_cost(&order, &snapshot, Some(&estimate)).is_err());
        snapshot.reported_cash_exposure_rub_nanos = Some(100_000_000_000);
        risk.check_cost(&order, &snapshot, Some(&estimate)).unwrap();
        assert!(risk.check_cost(&order, &snapshot, None).is_err());
        risk.exposure.as_mut().unwrap().max_purchase_rub_nanos -= 1;
        assert!(risk.check_cost(&order, &snapshot, Some(&estimate)).is_err());
        risk.exposure = Some(limits);
        snapshot.reported_cash_exposure_rub_nanos = Some(100_000_000_001);
        assert!(risk.check_cost(&order, &snapshot, Some(&estimate)).is_err());
        snapshot.reported_cash_exposure_rub_nanos = Some(i128::MAX);
        assert!(risk.check_cost(&order, &snapshot, Some(&estimate)).is_err());
        snapshot.reported_cash_exposure_rub_nanos = Some(0);
        assert!(
            risk.check_cost(&prepared(), &snapshot, Some(&estimate))
                .is_err()
        );
        preview.lots += 1;
        assert!(PurchaseCost::new(&order, &preview).is_err());
    }

    #[rstest::rstest]
    fn checks_day_strategy_equity_and_native_units() {
        let (mut profile, mut snapshot, now) = setup();
        let strategy = profile.strategy_id;
        let order = prepared();
        profile
            .check(strategy, &order, &snapshot, now, 1, 0)
            .unwrap();
        assert!(
            profile
                .check(StrategyId::from("OTHER-001"), &order, &snapshot, now, 1, 0)
                .is_err()
        );
        assert!(
            profile
                .check(strategy, &order, &snapshot, (now.as_u64() + 2).into(), 1, 0)
                .is_err()
        );
        assert!(
            profile
                .check_day((now.as_u64() + 86_400_000_000_000).into())
                .is_err()
        );
        profile
            .limits
            .get_mut(&order.instrument())
            .unwrap()
            .max_order_units = 19;
        assert!(
            profile
                .check(strategy, &order, &snapshot, now, 1, 0)
                .is_err()
        );
        profile
            .limits
            .get_mut(&order.instrument())
            .unwrap()
            .max_order_units = 20;
        snapshot
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos = 900;
        assert!(
            profile
                .check(strategy, &order, &snapshot, now, 1, 0)
                .is_err()
        );
        snapshot.reported_portfolio_value = None;
        assert!(
            profile
                .check(strategy, &order, &snapshot, now, 1, 0)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn spot_reservation_rejects_mismatched_custody_before_position_sizing() {
        let (mut profile, mut snapshot, now) = setup();
        let order = prepared();
        profile
            .limits
            .get_mut(&order.instrument())
            .unwrap()
            .max_position_units = 50;
        let check = |snapshot: &AccountObservation| {
            profile.check(profile.strategy_id, &order, snapshot, now, 1, 0)
        };
        let row = Holding {
            instrument: order.instrument(),
            uid: "uid".into(),
            position_uid: "pos".into(),
            terms_id: "terms".into(),
            unblocked: 10,
            blocked: 10,
            quantity: 20,
        };
        snapshot.holdings.push(row.clone());
        check(&snapshot).unwrap();
        for changed in [
            Holding {
                instrument: "OTHER.MOEX".parse().unwrap(),
                ..row.clone()
            },
            Holding {
                uid: "foreign".into(),
                ..row.clone()
            },
            Holding {
                position_uid: "position".into(),
                ..row.clone()
            },
            Holding {
                terms_id: "revised".into(),
                ..row.clone()
            },
            Holding {
                blocked: 0,
                ..row.clone()
            },
            Holding {
                unblocked: -1,
                blocked: 21,
                ..row.clone()
            },
            Holding {
                unblocked: i64::MAX,
                ..row.clone()
            },
        ] {
            snapshot.holdings[0] = changed;
            assert!(check(&snapshot).is_err());
        }
        snapshot.holdings = vec![row.clone(), row];
        assert!(check(&snapshot).is_err());
    }

    #[rstest::rstest]
    fn limits_existing_inventory_and_permits_only_covered_sales_at_floor() {
        let (profile, mut snapshot, now) = setup();
        let (instrument, terms) = fixture();
        let buy = prepared();
        let sell = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("sell"),
            &instrument,
            &terms,
            OrderSide::Sell,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::ONE),
            11_u64.into(),
            5,
        )
        .unwrap();
        let check = |order, snapshot: &AccountObservation| {
            profile.check(profile.strategy_id, order, snapshot, now, 1, 0)
        };
        assert!(check(&sell, &snapshot).is_err());
        snapshot.holdings.push(Holding {
            instrument: buy.instrument(),
            uid: "uid".into(),
            position_uid: instrument.manifest.position_uid,
            terms_id: "terms".into(),
            unblocked: 20,
            blocked: 0,
            quantity: 20,
        });
        assert!(check(&buy, &snapshot).is_err());
        snapshot
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos = 900;
        check(&sell, &snapshot).unwrap();

        for reserved in [1, i64::MAX] {
            assert!(
                profile
                    .check(profile.strategy_id, &sell, &snapshot, now, 1, reserved)
                    .is_err()
            );
        }
        snapshot.holdings[0].quantity = 40;
        snapshot.holdings[0].blocked = 20;
        profile
            .check(profile.strategy_id, &sell, &snapshot, now, 1, 20)
            .unwrap();
        ProductionAdmissionRisk {
            max_order_value_rub_nanos: None,
            profile: profile.clone(),
            max_working_orders: 1,
            max_working_orders_per_instrument: 1,
            allow_order_lists: false,
            allow_mixed_cash_lists: false,
            allow_immediate_limits: false,
            exposure: Some(CashExposureLimits {
                max_purchase_rub_nanos: 1,
                max_gross_exposure_rub_nanos: 1,
            }),
        }
        .check_cost(&sell, &snapshot, None)
        .unwrap();
        snapshot.account = "other".into();
        assert!(check(&sell, &snapshot).is_err());
    }

    #[rstest::rstest]
    fn production_owner_without_profile_refuses_admission_after_restart() {
        let (profile, snapshot, _) = setup();
        let order = prepared();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cash.journal");
        drop(
            OrderJournal::create_scoped(&path, order.account(), Some(order.instrument())).unwrap(),
        );
        let owner = SandboxOrderClient::reopen_production(
            &path,
            order.account(),
            "fixture".to_owned().into(),
            10,
            order.instrument(),
            None,
        )
        .unwrap();
        let error = owner
            .check_production_risk(profile.strategy_id, &order, &snapshot, 10.into(), 1, None)
            .unwrap_err();
        assert_eq!(error.to_string(), "missing production cash risk profile");
        assert!(owner.journal().requests().is_empty());
    }
}

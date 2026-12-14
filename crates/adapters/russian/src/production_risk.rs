//! Operator-supplied admission limits for the unleveraged production cash route.

use std::{collections::HashMap, fmt::Display};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::OrderSide,
    identifiers::{InstrumentId, StrategyId},
    types::Currency,
};
use serde::Deserialize;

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

/// Long-only limits in native security units, including any existing holdings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CashPositionLimits {
    pub max_order_units: i64,
    pub max_position_units: i64,
}

/// Operator-owned, single Moscow day limits. Equity includes broker marks and cash flows.
/// The cash route disables margin consent independently of this profile.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProductionCashRisk {
    pub broker_account: String,
    pub strategy_id: StrategyId,
    /// UTC Unix seconds at Moscow midnight for the authorized day.
    pub day_start_secs: u64,
    pub opening_equity_rub_nanos: i128,
    pub max_daily_loss_rub_nanos: i128,
    pub limits: HashMap<InstrumentId, CashPositionLimits>,
}

/// Additional buy-side limits in billionths of a ruble.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CashExposureLimits {
    /// Maximum estimated debit, including accrued interest and commission.
    pub max_purchase_rub_nanos: i128,
    /// Maximum marked securities plus dirty consideration of the proposed order.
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
}

#[derive(Clone, Debug)]
pub(crate) struct ProductionAdmissionRisk {
    pub profile: ProductionCashRisk,
    pub exposure: Option<CashExposureLimits>,
}

/// Bind the verified broker estimate to exactly one prepared request.
#[derive(Debug)]
pub(crate) struct PurchaseCost {
    request: nautilus_core::UUID4,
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
        let debit = crate::execution::money_nanos(estimate.estimated_cash_movement)?;
        anyhow::ensure!(fee >= 0 && debit > fee, "invalid production purchase debit");
        Ok(Self {
            request: order.request_id(),
            debit,
            fee,
        })
    }
}

impl ProductionAdmissionRisk {
    pub(crate) fn check_cost(
        &self,
        order: &PreparedOrder,
        snapshot: &AccountObservation,
        estimate: Option<&PurchaseCost>,
    ) -> anyhow::Result<()> {
        if order.side() == OrderSide::Sell {
            return Ok(());
        }
        let estimate = estimate.context("missing production purchase estimate")?;
        anyhow::ensure!(
            estimate.request == order.request_id(),
            "production purchase estimate belongs to another request"
        );
        let fee = estimate.fee;
        let debit = estimate.debit;
        self.profile.check_equity(snapshot, fee)?;

        if let Some(limits) = self.exposure {
            let marked = snapshot
                .reported_cash_exposure_rub_nanos
                .context("missing reconciled production securities valuation")?;
            anyhow::ensure!(
                debit <= limits.max_purchase_rub_nanos
                    && marked >= 0
                    && marked
                        .checked_add(debit - fee)
                        .is_some_and(|gross| gross <= limits.max_gross_exposure_rub_nanos),
                "production purchase or gross exposure limit exceeded"
            );
        }
        Ok(())
    }
}

impl ProductionCashRisk {
    fn check_equity(&self, snapshot: &AccountObservation, fee: i128) -> anyhow::Result<()> {
        let equity = snapshot
            .reported_portfolio_value
            .as_ref()
            .context("missing production equity")?;
        anyhow::ensure!(
            equity.currency == Currency::RUB()
                && self.max_daily_loss_rub_nanos > 0
                && self.opening_equity_rub_nanos > self.max_daily_loss_rub_nanos
                && equity.amount_nanos.checked_sub(fee).is_some_and(
                    |net| net > self.opening_equity_rub_nanos - self.max_daily_loss_rub_nanos
                ),
            "production daily equity floor reached or invalid"
        );
        Ok(())
    }

    fn check_day(&self, at: UnixNanos) -> anyhow::Result<()> {
        let start = self.day_start_secs;
        anyhow::ensure!(
            start % 86_400 == 21 * 3600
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
    ) -> anyhow::Result<()> {
        self.check_day(now)?;
        anyhow::ensure!(
            self.strategy_id == strategy
                && self.broker_account == order.account()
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
        let mut positions = snapshot
            .holdings
            .iter()
            .filter(|row| row.instrument == order.instrument());
        let held = positions.next().map_or(0, |row| row.quantity);
        anyhow::ensure!(
            held >= 0 && positions.next().is_none(),
            "invalid production cash holding"
        );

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
mod tests {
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

    fn setup() -> (ProductionCashRisk, AccountObservation, UnixNanos) {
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
            reported_cash_exposure_rub_nanos: None,
            reported_portfolio_value: Some(ExactMoney {
                currency: Currency::RUB(),
                amount_nanos: 901,
            }),
            futures_margin: None,
        };
        (profile, snapshot, now)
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
        let estimate = PurchaseCost::new(&order, &preview).unwrap();
        let mut risk = ProductionAdmissionRisk {
            profile,
            exposure: None,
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
        profile.check(strategy, &order, &snapshot, now, 1).unwrap();
        assert!(
            profile
                .check(StrategyId::from("OTHER-001"), &order, &snapshot, now, 1)
                .is_err()
        );
        assert!(
            profile
                .check(strategy, &order, &snapshot, (now.as_u64() + 2).into(), 1)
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
        assert!(profile.check(strategy, &order, &snapshot, now, 1).is_err());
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
        assert!(profile.check(strategy, &order, &snapshot, now, 1).is_err());
        snapshot.reported_portfolio_value = None;
        assert!(profile.check(strategy, &order, &snapshot, now, 1).is_err());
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
            profile.check(profile.strategy_id, order, snapshot, now, 1)
        };
        assert!(check(&sell, &snapshot).is_err());
        snapshot.holdings.push(Holding {
            instrument: buy.instrument(),
            uid: "uid".into(),
            position_uid: "position".into(),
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
        ProductionAdmissionRisk {
            profile: profile.clone(),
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
            .check_production_risk(profile.strategy_id, &order, &snapshot, 1, None)
            .unwrap_err();
        assert_eq!(error.to_string(), "missing production cash risk profile");
        assert!(owner.journal().requests().is_empty());
    }
}

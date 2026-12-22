//! Operator limits shared by sandbox execution and production derivative previews.

use super::{
    AccountObservation, Context, Deserialize, HashMap, InstrumentId, ProductionCashRisk,
    StrategyId, UnixNanos,
};
use crate::{
    execution::money_nanos,
    history_recovery::CashTransferPosting,
    provider::{DerivativeOrderPreview, InstrumentFamily, VerifiedInstrument},
};

/// Explicit Moscow-day limits. The profile supplies routing, loss and long
/// position limits. Short limits apply only to futures and default to zero
/// for instruments absent from the map. All quantities are native units.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProductionDerivativeRisk {
    pub profile: ProductionCashRisk,
    pub max_short_units: HashMap<InstrumentId, i64>,
    pub max_batch_debit_rub_nanos: i128,
    pub min_free_rub_nanos: i128,
}

impl ProductionDerivativeRisk {
    pub(crate) fn short_lots(&self, item: &VerifiedInstrument) -> Option<i64> {
        self.max_short_units
            .get(&item.manifest.mapping.instrument)
            .filter(|units| **units > 0)
            .and_then(|units| units.checked_div(i64::from(item.manifest.mapping.lot_size)))
    }

    pub(crate) fn validate(
        &self,
        account: &str,
        strategy: StrategyId,
        listings: &[VerifiedInstrument],
        now: UnixNanos,
    ) -> anyhow::Result<()> {
        self.profile.check_day(now)?;
        self.validate_scope(account, strategy, listings)
    }

    pub(crate) fn validate_scope(
        &self,
        account: &str,
        strategy: StrategyId,
        listings: &[VerifiedInstrument],
    ) -> anyhow::Result<()> {
        let profile = &self.profile;
        anyhow::ensure!(
            account == profile.broker_account
                && strategy == profile.strategy_id
                && !profile.limits.is_empty()
                && profile.opening_equity_rub_nanos > profile.max_daily_loss_rub_nanos
                && profile.max_daily_loss_rub_nanos > 0
                && self.max_batch_debit_rub_nanos > 0
                && self.min_free_rub_nanos >= 0
                && self
                    .max_short_units
                    .keys()
                    .all(|id| profile.limits.contains_key(id)),
            "invalid derivative profile or routing"
        );

        for (id, limits) in &profile.limits {
            let item = listings
                .iter()
                .find(|row| row.manifest.mapping.instrument == *id)
                .context("derivative profile outside inventory")?;
            let lot = i64::from(item.manifest.mapping.lot_size);
            let short = self.max_short_units.get(id).copied().unwrap_or(0);
            anyhow::ensure!(
                matches!(
                    item.manifest.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                ) && lot > 0
                    && limits.max_order_units > 0
                    && limits.max_position_units > 0
                    && limits.max_order_units % lot == 0
                    && limits.max_position_units % lot == 0
                    && short >= 0
                    && short % lot == 0
                    && (short == 0 || item.manifest.family == InstrumentFamily::Future),
                "invalid derivative position limits"
            );
        }
        Ok(())
    }

    pub(crate) fn check_position(
        &self,
        id: InstrumentId,
        max_order_units: u64,
        projected: i64,
    ) -> anyhow::Result<()> {
        let limits = self
            .profile
            .limits
            .get(&id)
            .context("contract outside derivative profile")?;
        let short = self.max_short_units.get(&id).copied().unwrap_or(0);
        anyhow::ensure!(
            max_order_units > 0
                && max_order_units <= u64::try_from(limits.max_order_units)?
                && projected <= limits.max_position_units
                && projected >= short.checked_neg().context("short limit overflow")?,
            "derivative order or position exceeds profile"
        );
        Ok(())
    }

    pub(crate) fn check_batch(&self, previews: &[DerivativeOrderPreview]) -> anyhow::Result<i128> {
        anyhow::ensure!(!previews.is_empty(), "empty derivative risk batch");
        let mut debit = 0_i128;
        let mut fees = 0_i128;

        for row in previews {
            self.check_position(
                row.instrument_id,
                row.projected_units.abs_diff(row.position_units),
                row.projected_units,
            )?;
            let cost = money_nanos(row.required_cash)?;
            let fee = money_nanos(row.commission)?;
            debit = debit
                .checked_add(cost)
                .context("derivative debit overflow")?;
            fees = fees.checked_add(fee).context("derivative fee overflow")?;
            anyhow::ensure!(
                fee >= 0
                    && cost >= fee
                    && debit <= self.max_batch_debit_rub_nanos
                    && money_nanos(row.remaining_cash)? >= self.min_free_rub_nanos,
                "derivative debit or free cash limit exceeded"
            );
        }
        Ok(fees)
    }

    pub(crate) fn check_observations(
        &self,
        snapshots: &[&AccountObservation],
        transfers: Option<&[CashTransferPosting]>,
        fees: i128,
        now: UnixNanos,
    ) -> anyhow::Result<()> {
        self.profile.check_day(now)?;

        for snapshot in snapshots {
            self.profile
                .check_day(snapshot.positions_window.started_at)?;
            self.profile
                .check_day(snapshot.portfolio_window.started_at)?;
            let adjusted = self.profile.performance_snapshot(snapshot, transfers)?;
            self.profile.check_equity(&adjusted, fees)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::OrderSide,
        identifiers::AccountId,
        types::{Currency, Money},
    };
    use rust_decimal::Decimal;

    use super::*;
    use crate::{orders::tests::fixture, production_risk::tests::setup};

    fn risk() -> ProductionDerivativeRisk {
        ProductionDerivativeRisk {
            profile: setup().0,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 10,
        }
    }

    fn rub(nanos: i64) -> Money {
        Money::from_decimal_exact(Decimal::new(nanos, 9), Currency::RUB()).unwrap()
    }

    #[rstest::rstest]
    fn derivative_profile_requires_routing_day_and_explicit_futures_short_limit() {
        let mut risk = risk();
        let (_, _, now) = setup();
        let (mut item, _) = fixture();
        let id = item.manifest.mapping.instrument;
        let account = risk.profile.broker_account.clone();
        let strategy = risk.profile.strategy_id;
        let validate = |risk: &ProductionDerivativeRisk, item: &VerifiedInstrument, at| {
            risk.validate(&account, strategy, std::slice::from_ref(item), at)
        };
        assert!(validate(&risk, &item, now).is_err());
        item.manifest.family = InstrumentFamily::Option;
        validate(&risk, &item, now).unwrap();
        risk.max_short_units.insert(id, 10);
        assert!(validate(&risk, &item, now).is_err());
        item.manifest.family = InstrumentFamily::Future;
        validate(&risk, &item, now).unwrap();
        assert!(validate(&risk, &item, (now.as_u64() + 86_400_000_000_000).into()).is_err());
        assert!(
            risk.validate("other", strategy, std::slice::from_ref(&item), now)
                .is_err()
        );
        assert!(
            risk.validate(
                &account,
                StrategyId::from("OTHER-001"),
                std::slice::from_ref(&item),
                now
            )
            .is_err()
        );
        risk.max_short_units.insert(id, 9);
        assert!(validate(&risk, &item, now).is_err());
    }

    #[rstest::rstest]
    fn derivative_profile_caps_signed_positions_and_aggregate_debits() {
        let mut risk = risk();
        let id = fixture().0.manifest.mapping.instrument;
        let other = InstrumentId::from("SECOND.MOEX");
        risk.profile
            .limits
            .insert(other, risk.profile.limits[&id].clone());
        let first = DerivativeOrderPreview {
            account_id: AccountId::from("TBANK-123"),
            instrument_id: id,
            side: OrderSide::Sell,
            lots: 1,
            max_lots: 2,
            position_units: 0,
            projected_units: -10,
            required_cash: rub(60),
            remaining_cash: rub(50),
            commission: rub(1),
            exchange_limit_orders: true,
            observed_at: setup().2,
        };
        assert!(risk.check_batch(&[first]).is_err());
        risk.max_short_units.insert(id, 10);
        let mut second = DerivativeOrderPreview {
            instrument_id: other,
            side: OrderSide::Buy,
            position_units: 10,
            projected_units: 20,
            required_cash: rub(40),
            remaining_cash: rub(10),
            commission: rub(2),
            ..first
        };
        assert_eq!(risk.check_batch(&[first, second]).unwrap(), 3);
        second.required_cash = rub(41);
        assert!(risk.check_batch(&[first, second]).is_err());
        second.required_cash = rub(40);
        second.remaining_cash = rub(9);
        assert!(risk.check_batch(&[first, second]).is_err());
        second.remaining_cash = rub(10);
        second.projected_units = 30;
        assert!(risk.check_batch(&[first, second]).is_err());
        second.projected_units = 20;
        second.position_units = 0;
        risk.profile.limits.get_mut(&other).unwrap().max_order_units = 10;
        assert!(risk.check_batch(&[first, second]).is_err());
    }

    #[rstest::rstest]
    fn derivative_profile_checks_fees_and_transfers_at_every_observation() {
        let risk = risk();
        let (_, snapshot, now) = setup();
        let mut better = snapshot.clone();
        better
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos += 10;
        let checks = [&better, &snapshot, &better];
        risk.check_observations(&checks, Some(&[]), 0, now).unwrap();
        assert!(risk.check_observations(&checks, Some(&[]), 1, now).is_err());
        assert!(risk.check_observations(&checks, None, 0, now).is_err());
        let deposit = CashTransferPosting {
            operation_id: "deposit".into(),
            at: now,
            amount_nanos: 1,
        };
        assert!(
            risk.check_observations(&checks, Some(&[deposit]), 0, now)
                .is_err()
        );
        assert!(
            risk.check_observations(
                &checks,
                Some(&[]),
                0,
                (now.as_u64() + 86_400_000_000_000).into()
            )
            .is_err()
        );
    }
}

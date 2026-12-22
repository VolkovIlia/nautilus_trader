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

    fn check_holding(&self, id: InstrumentId, quantity: i64) -> anyhow::Result<()> {
        let limits = self
            .profile
            .limits
            .get(&id)
            .context("contract outside derivative profile")?;
        let short = self.max_short_units.get(&id).copied().unwrap_or(0);
        anyhow::ensure!(
            quantity <= limits.max_position_units
                && quantity >= short.checked_neg().context("short limit overflow")?,
            "derivative order or position exceeds profile"
        );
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
        anyhow::ensure!(
            max_order_units > 0 && max_order_units <= u64::try_from(limits.max_order_units)?,
            "derivative order or position exceeds profile"
        );
        self.check_holding(id, projected)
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

    // Orders in a batch can execute independently. Never use a planned
    // reduction to justify an increase while any contract breaches its cap.
    pub(crate) fn check_portfolio(
        &self,
        listings: &[VerifiedInstrument],
        snapshots: &[&AccountObservation],
        projections: impl IntoIterator<Item = (InstrumentId, i64, i64)>,
        transfers: Option<&[CashTransferPosting]>,
        fees: i128,
        now: UnixNanos,
    ) -> anyhow::Result<()> {
        self.check_observations(snapshots, transfers, fees, now)?;
        let inventory: HashMap<_, _> = listings
            .iter()
            .map(|item| (item.manifest.mapping.instrument, item))
            .collect();
        anyhow::ensure!(
            inventory.len() == listings.len(),
            "duplicate derivative inventory"
        );
        let mut positions = HashMap::new();
        let mut reducing = true;

        for (id, held, projected) in projections {
            let item = inventory.get(&id).context("projection outside inventory")?;
            let lot = i64::from(item.manifest.mapping.lot_size);
            anyhow::ensure!(
                matches!(
                    item.manifest.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                ) && lot > 0
                    && projected % lot == 0
                    && positions.insert(id, held).is_none()
                    && held != projected
                    && (held == 0 || projected == 0 || held.signum() == projected.signum()),
                "invalid derivative portfolio projection"
            );
            self.check_holding(id, projected)?;
            reducing &= projected.unsigned_abs() < held.unsigned_abs();
        }
        anyhow::ensure!(
            !positions.is_empty() && !snapshots.is_empty(),
            "missing derivative portfolio evidence"
        );

        for snapshot in snapshots {
            anyhow::ensure!(
                snapshot.account == self.profile.broker_account,
                "derivative portfolio account mismatch"
            );
            let mut observed = HashMap::new();

            for row in &snapshot.holdings {
                let item = inventory
                    .get(&row.instrument)
                    .context("unmapped portfolio holding")?;
                let mapping = &item.manifest.mapping;
                anyhow::ensure!(
                    row.uid == mapping.uid
                        && row.position_uid == item.manifest.position_uid
                        && row.terms_id == item.terms_id
                        && observed.insert(row.instrument, row.quantity).is_none(),
                    "derivative portfolio holding identity mismatch"
                );

                if !matches!(
                    item.manifest.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                ) {
                    continue;
                }
                let lot = i64::from(mapping.lot_size);
                anyhow::ensure!(
                    lot > 0
                        && row.quantity % lot == 0
                        && row.blocked >= 0
                        && row.unblocked.checked_add(row.blocked) == Some(row.quantity),
                    "invalid derivative portfolio quantity"
                );

                if !reducing && row.quantity != 0 {
                    self.check_holding(row.instrument, row.quantity)?;
                }
            }

            for (id, held) in &positions {
                anyhow::ensure!(
                    observed.get(id).copied().unwrap_or(0) == *held,
                    "derivative projection differs from account holdings"
                );
            }
        }
        Ok(())
    }

    fn check_observations(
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

    fn contract(
        symbol: &str,
        family: InstrumentFamily,
        quantity: i64,
    ) -> (VerifiedInstrument, crate::accounts::Holding) {
        let (mut item, _) = fixture();
        let instrument = InstrumentId::from(symbol);
        item.manifest.family = family;
        item.manifest.mapping.instrument = instrument;
        item.manifest.mapping.uid = format!("uid-{symbol}");
        item.manifest.position_uid = format!("position-{symbol}");
        let holding = crate::accounts::Holding {
            instrument,
            uid: item.manifest.mapping.uid.clone(),
            position_uid: item.manifest.position_uid.clone(),
            terms_id: item.terms_id.clone(),
            unblocked: quantity,
            blocked: 0,
            quantity,
        };
        (item, holding)
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, 20, true, true)]
    #[case(InstrumentFamily::Future, 30, true, false)]
    #[case(InstrumentFamily::Future, -10, true, true)]
    #[case(InstrumentFamily::Future, -20, true, false)]
    #[case(InstrumentFamily::Option, 30, true, false)]
    #[case(InstrumentFamily::Option, -10, true, false)]
    #[case(InstrumentFamily::Option, 10, false, false)]
    #[case(InstrumentFamily::Future, 0, false, true)]
    #[case(InstrumentFamily::Bond, 100, false, true)]
    fn derivative_portfolio_limits_each_held_contract(
        #[case] family: InstrumentFamily,
        #[case] quantity: i64,
        #[case] authorized: bool,
        #[case] allowed: bool,
        #[values(false, true)] closing: bool,
    ) {
        let mut risk = risk();
        let (_, mut snapshot, now) = setup();
        let id = fixture().0.manifest.mapping.instrument;
        let (target, held) = contract(&id.to_string(), InstrumentFamily::Future, 10);
        let (peer, mut other) = contract("PEER.MOEX", family, quantity);

        if authorized {
            risk.profile
                .limits
                .insert(other.instrument, risk.profile.limits[&id].clone());
            if family == InstrumentFamily::Future {
                risk.max_short_units.insert(other.instrument, 10);
            }
        }

        if quantity > 0 {
            other.blocked = 10;
            other.unblocked -= 10;
        }
        let listings = [target, peer];
        risk.validate_scope(&snapshot.account, risk.profile.strategy_id, &listings)
            .unwrap();
        snapshot.holdings = vec![held, other];
        let projected = if closing { 0 } else { 20 };
        let result = risk.check_portfolio(
            &listings,
            &[&snapshot],
            [(id, 10, projected)],
            Some(&[]),
            0,
            now,
        );
        assert_eq!(result.is_ok(), allowed || closing, "{result:?}");
    }

    #[rstest::rstest]
    #[case("scope")]
    #[case("account")]
    #[case("uid")]
    #[case("position")]
    #[case("terms")]
    #[case("blocked")]
    #[case("duplicate")]
    #[case("lot")]
    #[case("quantity")]
    #[case("missing")]
    fn derivative_portfolio_checks_every_observation_even_on_exit(#[case] change: &str) {
        let risk = risk();
        let (_, mut snapshot, now) = setup();
        let id = fixture().0.manifest.mapping.instrument;
        let (target, held) = contract(&id.to_string(), InstrumentFamily::Future, 10);
        snapshot.holdings.push(held.clone());
        let mut other = snapshot.clone();
        let row = &mut other.holdings[0];

        match change {
            "scope" => row.instrument = InstrumentId::from("OTHER.MOEX"),
            "account" => other.account = "other".into(),
            "uid" => row.uid.push('x'),
            "position" => row.position_uid.push('x'),
            "terms" => row.terms_id.push('x'),
            "blocked" => row.blocked = 10,
            "duplicate" => other.holdings.push(held),
            "lot" => {
                row.quantity = 9;
                row.unblocked = 9;
            }
            "quantity" => {
                row.quantity = 20;
                row.unblocked = 20;
            }
            "missing" => other.holdings.clear(),
            _ => unreachable!(),
        }
        assert!(
            risk.check_portfolio(
                &[target],
                &[&snapshot, &other, &snapshot],
                [(id, 10, 0)],
                Some(&[]),
                0,
                now,
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    #[case(-30)]
    #[case(30)]
    fn derivative_portfolio_never_funds_an_increase_with_an_unfilled_exit(#[case] quantity: i64) {
        let mut risk = risk();
        let (_, mut snapshot, now) = setup();
        let id = fixture().0.manifest.mapping.instrument;
        let (target, held) = contract(&id.to_string(), InstrumentFamily::Future, quantity);
        let (peer, other) = contract("PEER.MOEX", InstrumentFamily::Option, 10);
        let second = other.instrument;
        risk.profile
            .limits
            .insert(second, risk.profile.limits[&id].clone());
        risk.max_short_units.insert(id, 20);
        snapshot.holdings = vec![held, other];
        let listings = [target, peer];
        let check = |next| {
            risk.check_portfolio(
                &listings,
                &[&snapshot],
                [(id, quantity, quantity.signum() * 10), (second, 10, next)],
                Some(&[]),
                0,
                now,
            )
        };
        check(0).unwrap();
        assert!(check(20).is_err());
        assert!(check(-10).is_err());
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

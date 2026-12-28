//! Static production limits available to strategies before broker admission.

use nautilus_model::enums::TimeInForce;
use serde::Serialize;

use super::*;
use crate::production_risk::ProductionAdmissionRisk;

/// Configured limits for direct, fully funded production limit orders.
/// The account, session, holdings, daily loss and working orders are checked at dispatch.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CashOrderLimits {
    pub instrument_id: InstrumentId,
    pub strategy_id: StrategyId,
    pub day_start_secs: u64,
    pub lot_size: u32,
    pub max_order_units: i64,
    pub max_position_units: i64,
    pub max_purchase_rub_nanos: Option<i128>,
    pub max_gross_exposure_rub_nanos: Option<i128>,
    pub max_working_orders: usize,
    pub max_working_orders_per_instrument: usize,
    pub time_in_force: Vec<TimeInForce>,
    pub allow_order_lists: bool,
    pub allow_mixed_cash_lists: bool,
    pub max_reprice_book_age_ns: Option<u64>,
}

impl TBankProductionExecutionFactory {
    /// Returns static limits for a profiled security or delivery instrument.
    /// Returns None for observation, derivative or unprofiled routes.
    ///
    /// # Errors
    ///
    /// Returns an error if the configured cash inventory or risk policy is inconsistent.
    pub fn cash_order_limits(
        config: &dyn ClientConfig,
        instrument_id: InstrumentId,
    ) -> anyhow::Result<Option<CashOrderLimits>> {
        let (config, _) = list_age_config(config);
        let Some(policy) = config.as_any().downcast_ref::<ProfiledProductionConfig>() else {
            return Ok(None);
        };
        let risk = &policy.risk;
        let execution = &policy.execution;
        let broker = &execution.reconciliation;
        let scope = std::iter::once(execution.instrument)
            .chain(execution.additional_instruments.iter().copied())
            .collect::<Vec<_>>();
        let inventory = broker
            .instruments
            .iter()
            .map(|item| item.manifest.clone())
            .collect::<Vec<_>>();
        ProductionAdmissionRisk::validate_capacity(
            risk.max_working_orders,
            risk.max_working_orders_per_instrument,
            risk.exposure,
        )?;
        risk.validate_list_policy()?;
        let delivery = policy.delivery;

        if delivery.ioc || delivery.fok {
            validate_delivery_limit_scope(
                &inventory,
                &broker.broker_account,
                &scope,
                &risk.profile,
                risk.exposure.context("missing delivery exposure limits")?,
            )?;
        } else {
            validate_production_scope(
                &inventory,
                &broker.broker_account,
                &scope,
                Some(&risk.profile),
            )?;
        }
        let Some(limit) = risk.profile.limits.get(&instrument_id) else {
            return Ok(None);
        };
        let item = broker
            .instruments
            .iter()
            .find(|row| row.manifest.mapping.instrument == instrument_id)
            .context("missing profiled listing")?;
        let equity = matches!(
            item.manifest.family,
            InstrumentFamily::Share | InstrumentFamily::Fund
        );

        if item.manifest.family == InstrumentFamily::Bond {
            item.production_bond_nominal()?;
        }
        let lot_size = item.manifest.mapping.lot_size;
        anyhow::ensure!(lot_size > 0, "invalid cash lot size");
        let mut time_in_force = Vec::new();
        if item.manifest.family != InstrumentFamily::Currency {
            time_in_force.push(TimeInForce::Day);
        }

        if delivery.ioc || (equity && risk.allow_immediate_limits) {
            time_in_force.push(TimeInForce::Ioc);
        }

        if delivery.fok || (equity && risk.allow_immediate_limits) {
            time_in_force.push(TimeInForce::Fok);
        }
        Ok(Some(CashOrderLimits {
            instrument_id,
            strategy_id: risk.profile.strategy_id,
            day_start_secs: risk.profile.day_start_secs,
            lot_size,
            max_order_units: limit.max_order_units,
            max_position_units: limit.max_position_units,
            max_purchase_rub_nanos: risk.exposure.map(|limits| limits.max_purchase_rub_nanos),
            max_gross_exposure_rub_nanos: risk
                .exposure
                .map(|limits| limits.max_gross_exposure_rub_nanos),
            max_working_orders: risk.max_working_orders,
            max_working_orders_per_instrument: risk.max_working_orders_per_instrument,
            time_in_force,
            allow_order_lists: equity && risk.allow_order_lists,
            allow_mixed_cash_lists: equity && risk.allow_mixed_cash_lists,
            max_reprice_book_age_ns: if equity {
                policy.max_reprice_book_age_ns
            } else {
                None
            },
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        orders::tests::{bond_fixture, fixture},
        production_risk::{CashExposureLimits, tests::setup},
    };

    #[rstest::rstest]
    fn mixed_cash_lists_preserve_limits_and_require_two_profiled_equities() {
        let (first, terms) = fixture();
        let id = terms.instrument;
        let other = InstrumentId::from("SECOND.MOEX");
        let (mut fund, mut dated) = fixture();
        fund.manifest.family = InstrumentFamily::Fund;
        fund.manifest.mapping.instrument = other;
        fund.manifest.mapping.uid = "second".into();
        fund.manifest.position_uid = "second-position".into();
        dated.instrument = other;
        dated.id = "second-terms".into();
        fund.terms_id = dated.id.clone();
        let (mut profile, _, _) = setup();
        let config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: profile.broker_account.clone(),
                token: "test-token".to_owned().into(),
                journal_path: "unused".into(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![first, fund],
            },
            instrument: id,
            terms: vec![terms, dated],
            additional_instruments: vec![other],
            max_age_ns: 10,
        };
        let exposure = CashExposureLimits {
            max_purchase_rub_nanos: 100,
            max_gross_exposure_rub_nanos: 200,
        };
        assert!(with_mixed_cash_lists(&config).is_err());
        let one = config
            .clone()
            .with_cash_order_lists(profile.clone(), exposure, 3, 2);
        assert!(with_mixed_cash_lists(one.as_ref()).is_err());
        profile.limits.insert(other, profile.limits[&id].clone());
        let no_lists =
            config
                .clone()
                .with_instrument_order_limits(profile.clone(), Some(exposure), 3, 2);
        assert!(with_mixed_cash_lists(no_lists.as_ref()).is_err());
        assert!(with_distinct_cash_lists(no_lists.as_ref()).is_err());
        assert!(with_distinct_cash_lists(one.as_ref()).is_err());
        let policy = config
            .with_equity_order_policy(profile, exposure, 3, 2, true, Some(5), true)
            .unwrap();
        let base = with_order_list_age(policy, 20).unwrap();
        let enabled = with_mixed_cash_lists(base.as_ref()).unwrap();
        assert_eq!(list_age_config(enabled.as_ref()).1, Some(20));
        let distinct = with_distinct_cash_lists(base.as_ref()).unwrap();
        let repeated = with_mixed_cash_lists(distinct.as_ref()).unwrap();
        assert_eq!(list_age_config(distinct.as_ref()).1, Some(20));

        for key in [id, other] {
            let limits = TBankProductionExecutionFactory::cash_order_limits;
            let mut original = limits(base.as_ref(), key).unwrap().unwrap();
            assert!(!original.allow_mixed_cash_lists);
            original.allow_mixed_cash_lists = true;
            assert_eq!(
                limits(enabled.as_ref(), key).unwrap(),
                Some(original.clone())
            );
            original.max_working_orders_per_instrument = 1;

            for policy in [&distinct, &repeated] {
                assert_eq!(
                    limits(policy.as_ref(), key).unwrap(),
                    Some(original.clone())
                );
            }
        }
    }

    #[rstest::rstest]
    fn cash_limits_follow_profile_and_listing(
        #[values(InstrumentFamily::Share, InstrumentFamily::Fund)] family: InstrumentFamily,
    ) {
        let (mut item, terms) = fixture();
        item.manifest.family = family;
        let id = terms.instrument;
        let (mut bond, mut dated) = bond_fixture();
        let other = InstrumentId::from("BOND.MOEX");
        bond.manifest.mapping.instrument = other;
        bond.manifest.mapping.uid = "bond".into();
        bond.manifest.position_uid = "bond-position".into();
        dated.instrument = other;
        let (mut profile, _, _) = setup();
        let config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: profile.broker_account.clone(),
                token: "test-token".to_owned().into(),
                journal_path: "unused".into(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![item, bond],
            },
            instrument: id,
            terms: vec![terms, dated],
            additional_instruments: vec![other],
            max_age_ns: 10,
        };
        let limits = TBankProductionExecutionFactory::cash_order_limits;
        assert!(limits(&config, id).unwrap().is_none());
        let basic = config.clone().with_risk(profile.clone());
        assert!(limits(basic.as_ref(), other).unwrap().is_none());
        let row = limits(basic.as_ref(), id).unwrap().unwrap();
        assert_eq!(row.time_in_force, [TimeInForce::Day]);
        assert_eq!(row.lot_size, 10);
        assert_eq!(row.strategy_id, profile.strategy_id);
        assert_eq!(row.max_order_units, 20);
        assert_eq!(row.max_position_units, 20);
        assert_eq!(row.max_purchase_rub_nanos, None);
        let invalid = config.clone().with_order_limits(profile.clone(), None, 2);
        assert!(limits(invalid.as_ref(), id).is_err());

        profile.limits.insert(other, profile.limits[&id].clone());
        let exposure = CashExposureLimits {
            max_purchase_rub_nanos: 100,
            max_gross_exposure_rub_nanos: 200,
        };
        let policy = config
            .with_equity_order_policy(profile, exposure, 3, 2, true, Some(5), true)
            .unwrap();
        let wrapped = with_order_list_age(policy, 10).unwrap();
        let row = limits(wrapped.as_ref(), id).unwrap().unwrap();
        assert_eq!(
            row.time_in_force,
            [TimeInForce::Day, TimeInForce::Ioc, TimeInForce::Fok]
        );
        assert!(row.allow_order_lists);
        assert!(with_mixed_cash_lists(wrapped.as_ref()).is_err());
        assert_eq!(row.max_working_orders, 3);
        assert_eq!(row.max_working_orders_per_instrument, 2);
        assert_eq!(row.max_reprice_book_age_ns, Some(5));
        assert_eq!(row.max_purchase_rub_nanos, Some(100));
        assert_eq!(row.max_gross_exposure_rub_nanos, Some(200));
        let row = limits(wrapped.as_ref(), other).unwrap().unwrap();
        assert_eq!(row.time_in_force, [TimeInForce::Day]);
        assert_eq!(row.lot_size, 1);
        assert!(!row.allow_order_lists);
        assert_eq!(row.max_reprice_book_age_ns, None);
    }
}

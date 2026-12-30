//! Static cash limits available to strategies before broker admission.

use nautilus_model::{
    enums::{OrderType, TimeInForce},
    financial::QuoteConvention,
    identifiers::PositionId,
    types::Currency,
};
use serde::Serialize;

use super::*;
use crate::{
    history_recovery::ProductionCashOpening,
    orders::PreparedOrder,
    production_cash::ProductionCashHistoryAudit,
    production_risk::{CashTradingLimits, ProductionAdmissionRisk},
    tbank::Environment,
};

impl TBankProductionExecutionConfig {
    /// Recover independent DAY order limits from a trusted same-day cash archive.
    /// No broker connection is opened and no journal is created by this method.
    ///
    /// # Errors
    /// Returns an error if audits, limits, account or instrument scope conflict.
    pub fn with_restored_cash_risk(
        self,
        audit: &ProductionCashHistoryAudit,
        opening: &ProductionCashOpening,
        limits: &CashTradingLimits,
        archive: &[u8],
        digest: &str,
    ) -> anyhow::Result<Box<dyn ClientConfig>> {
        let risk = self.restored_cash_profile(audit, opening, limits, archive, digest)?;
        let orders = limits.orders;
        let config = self.with_instrument_order_limits(
            risk,
            Some(orders.exposure),
            orders.max_working_orders,
            orders.max_working_orders_per_instrument,
        );
        with_cash_order_value_limit(config.as_ref(), orders.max_order_value_rub_nanos)
    }

    pub(crate) fn restored_cash_profile(
        &self,
        audit: &ProductionCashHistoryAudit,
        opening: &ProductionCashOpening,
        limits: &CashTradingLimits,
        archive: &[u8],
        digest: &str,
    ) -> anyhow::Result<ProductionCashRisk> {
        let risk = audit.restore_trading_profile(opening, limits, archive, digest)?;
        let broker = &self.reconciliation;
        let scope = std::iter::once(self.instrument)
            .chain(self.additional_instruments.iter().copied())
            .collect::<Vec<_>>();
        let inventory = broker
            .instruments
            .iter()
            .map(|item| item.manifest.clone())
            .collect::<Vec<_>>();
        validate_production_scope(&inventory, &broker.broker_account, &scope, Some(&risk))?;
        Ok(risk)
    }
}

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
    /// Optional per-order limit value for either side, excluding fees.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_order_value_rub_nanos: Option<i128>,
    pub max_purchase_rub_nanos: Option<i128>,
    pub max_gross_exposure_rub_nanos: Option<i128>,
    pub max_working_orders: usize,
    pub max_working_orders_per_instrument: usize,
    pub time_in_force: Vec<TimeInForce>,
    pub allow_order_lists: bool,
    pub allow_mixed_cash_lists: bool,
    pub max_reprice_book_age_ns: Option<u64>,
}

/// A direct cash limit checked against the configured listing and operator policy.
/// The value includes accrued bond interest and excludes commissions.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CashOrderCheck<L = CashOrderLimits> {
    pub limits: L,
    pub lots: i64,
    pub limit_value_rub_nanos: i128,
}

fn prepare_cash_limit<'a>(
    rc: &'a TBankReconciliationConfig,
    book: &'a TermsBook,
    max_age_ns: u64,
    init: &OrderInitialized,
    position_id: Option<PositionId>,
    at: UnixNanos,
) -> anyhow::Result<(PreparedOrder, &'a VerifiedInstrument, &'a DatedTerms)> {
    anyhow::ensure!(
        init.ts_init <= at
            && init.ts_event <= at
            && init.order_type == OrderType::Limit
            && init.order_list_id.is_none(),
        "expected a standalone cash limit without future timestamps"
    );
    let item = rc
        .instruments
        .iter()
        .find(|item| item.manifest.mapping.instrument == init.instrument_id)
        .context("missing configured cash listing")?;
    let mapping = &item.manifest.mapping;
    anyhow::ensure!(
        init.quantity.precision <= mapping.size_precision
            && init
                .price
                .is_some_and(|price| price.precision <= mapping.price_precision),
        "cash order exceeds configured price or quantity precision"
    );
    let target = nautilus_common::cache::netting_position_id(init.instrument_id, init.strategy_id);
    anyhow::ensure!(
        position_id.is_none_or(|id| id == target)
            && (!init.reduce_only
                || (init.order_side == OrderSide::Sell && position_id == Some(target))),
        "invalid cash position target"
    );
    OrderAny::try_from(init.clone())?;
    let mut wire = init.clone();
    wire.reduce_only = false;
    let instruction = PreparedOrder::check_instruction(&wire)?;
    let terms = book.resolve(init.instrument_id, at, at)?;
    anyhow::ensure!(
        terms.money.currency == Currency::RUB(),
        "expected RUB settlement"
    );
    let order = PreparedOrder::prepare(
        &rc.broker_account,
        init.event_id,
        init.client_order_id,
        item,
        terms,
        init.order_side,
        instruction,
        init.quantity.as_decimal(),
        init.price.map(|price| price.as_decimal()),
        at,
        max_age_ns,
    )?;

    Ok((order, item, terms))
}

/// Static sandbox limit instructions. No production account or operator caps are inferred.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SandboxCashOrderLimits {
    pub instrument_id: InstrumentId,
    pub lot_size: u32,
    pub time_in_force: Vec<TimeInForce>,
}

fn sandbox_cash_config(config: &dyn ClientConfig) -> anyhow::Result<&TBankSandboxExecutionConfig> {
    let (base, _) = list_age_config(config);
    let config = base
        .as_any()
        .downcast_ref::<TBankSandboxOrderConfig>()
        .map(|policy| &policy.base)
        .or_else(|| base.as_any().downcast_ref::<TBankSandboxExecutionConfig>())
        .context("expected a trading sandbox configuration")?;
    let rc = &config.reconciliation;
    anyhow::ensure!(
        (1..=120_000_000_000).contains(&config.max_age_ns)
            && (1..=100).contains(&rc.max_operation_pages),
        "invalid sandbox cash configuration"
    );
    reconciliation_ids(rc.instruments.iter().map(|item| &item.manifest))?;

    if rc.sandbox_equity_order_scope().is_empty() {
        crate::class_recovery::ClassScope::validate_sandbox_scope(&rc.instruments)?;
    }
    Ok(config)
}

impl TBankSandboxExecutionFactory {
    /// Return the standalone limit instructions for a sandbox cash listing.
    /// Returns None outside the cash inventory or in derivative recovery mode.
    ///
    /// # Errors
    /// Returns an error if the sandbox inventory or configuration is invalid.
    pub fn cash_order_limits(
        config: &dyn ClientConfig,
        instrument_id: InstrumentId,
    ) -> anyhow::Result<Option<SandboxCashOrderLimits>> {
        if list_age_config(config)
            .0
            .as_any()
            .is::<TBankSandboxDerivativeRecoveryConfig>()
        {
            return Ok(None);
        }
        let config = sandbox_cash_config(config)?;
        let Some(item) = config
            .reconciliation
            .instruments
            .iter()
            .find(|item| item.manifest.mapping.instrument == instrument_id)
        else {
            return Ok(None);
        };

        match item.manifest.family {
            InstrumentFamily::Future | InstrumentFamily::Option => return Ok(None),
            InstrumentFamily::Currency => {
                crate::accounts::delivery_asset(item)?;
            }
            InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond => {}
        }
        let lot_size = item.manifest.mapping.lot_size;
        anyhow::ensure!(lot_size > 0, "invalid sandbox cash lot size");
        Ok(Some(SandboxCashOrderLimits {
            instrument_id,
            lot_size,
            time_in_force: vec![TimeInForce::Day, TimeInForce::Ioc, TimeInForce::Fok],
        }))
    }

    /// Check a standalone sandbox limit without broker I/O or journal access.
    /// The client still checks the current account and active orders at dispatch.
    ///
    /// # Errors
    /// Returns an error if the listing is stale or the order conflicts with the
    /// sandbox route, instrument terms or position target.
    pub fn check_cash_order(
        config: &dyn ClientConfig,
        init: &OrderInitialized,
        position_id: Option<PositionId>,
    ) -> anyhow::Result<CashOrderCheck<SandboxCashOrderLimits>> {
        let limits = Self::cash_order_limits(config, init.instrument_id)?
            .context("missing sandbox cash listing")?;
        let config = sandbox_cash_config(config)?;
        let at = get_atomic_clock_realtime().get_time_ns();
        let book = TermsBook::new(config.terms.clone())?;
        let (order, item, terms) = prepare_cash_limit(
            &config.reconciliation,
            &book,
            config.max_age_ns,
            init,
            position_id,
            at,
        )?;
        let units = order.native_units(order.lots())?;
        let value = match item.manifest.family {
            InstrumentFamily::Bond => {
                item.require_bond_window(init.ts_init.min(init.ts_event), at)?;
                order.class_unit_limit(terms)?;
                item.cash_bond_order_nominal(terms, Environment::Sandbox)?;
                crate::class_execution::bond_economics(
                    item,
                    terms,
                    order.side(),
                    Decimal::from(units),
                    order.native_price().context("missing bond limit")?,
                )?
                .consideration
                .dirty()?
                .amount_nanos
            }
            InstrumentFamily::Currency => {
                order.class_unit_limit(terms)?;
                let asset = crate::accounts::delivery_asset(item)?;
                let nominal =
                    crate::live_instruments::money(&item.source["instrument"]["nominal"], asset)?;
                anyhow::ensure!(
                    matches!(terms.money.quotation, QuoteConvention::CurrencyPerQuoteNominal {
                        quote_nominal
                    } if quote_nominal == nominal),
                    "inconsistent sandbox delivery terms"
                );
                order.cash_limit_value(item, units)?
            }
            InstrumentFamily::Share | InstrumentFamily::Fund => {
                order.cash_limit_value(item, units)?
            }
            _ => anyhow::bail!("unsupported sandbox cash listing"),
        };
        Ok(CashOrderCheck {
            limits,
            lots: order.lots(),
            limit_value_rub_nanos: value,
        })
    }
}

impl TBankProductionExecutionFactory {
    /// Evaluate the daily equity floor of a configured cash client without placing orders.
    ///
    /// # Errors
    /// Returns an error if no cash policy is installed or the audit or fees are inconsistent.
    pub fn cash_daily_equity(
        config: &dyn ClientConfig,
        audit: &ProductionCashHistoryAudit,
        fees_rub_nanos: i128,
    ) -> anyhow::Result<crate::production_risk::DailyCashEquity> {
        let (base, _) = list_age_config(config);
        let policy = base
            .as_any()
            .downcast_ref::<ProfiledProductionConfig>()
            .context("daily equity requires a production cash profile")?;
        anyhow::ensure!(
            policy.risk.profile.broker_account == policy.execution.reconciliation.broker_account,
            "cash profile account mismatch"
        );
        audit.daily_equity(&policy.risk.profile, fees_rub_nanos)
    }

    /// Check a standalone cash limit using the configured reference snapshot.
    /// No broker I/O, journal access or reservation is performed. Dispatch
    /// still checks the current account, fees, session and refreshed listing.
    ///
    /// # Errors
    /// Returns an error if the snapshot is stale or the order conflicts with
    /// the dated terms, route, size limits or purchase caps.
    pub fn check_cash_order(
        config: &dyn ClientConfig,
        init: &OrderInitialized,
        position_id: Option<PositionId>,
    ) -> anyhow::Result<CashOrderCheck> {
        let limits = Self::cash_order_limits(config, init.instrument_id)?
            .context("missing production cash order limits")?;
        let (base, _) = list_age_config(config);
        let policy = base
            .as_any()
            .downcast_ref::<ProfiledProductionConfig>()
            .context("missing production cash profile")?;
        let at = get_atomic_clock_realtime().get_time_ns();

        for time in [at, init.ts_init, init.ts_event] {
            policy.risk.profile.check_day(time)?;
        }
        anyhow::ensure!(
            init.strategy_id == limits.strategy_id
                && limits.time_in_force.contains(&init.time_in_force),
            "order outside configured production cash route"
        );
        let execution = &policy.execution;
        let book = TermsBook::new(execution.terms.clone())?;
        let (mut order, item, terms) = prepare_cash_limit(
            &execution.reconciliation,
            &book,
            execution.max_age_ns,
            init,
            position_id,
            at,
        )?;

        match item.manifest.family {
            InstrumentFamily::Bond => {
                item.require_bond_window(init.ts_init.min(init.ts_event), at)?;
                let expected = item.cash_bond_order_nominal(terms, Environment::Production)?;
                order = order.with_production_bond_nominal(expected)?;
            }
            InstrumentFamily::Currency => order.bind_production_delivery(item, terms)?,
            InstrumentFamily::Share | InstrumentFamily::Fund => {}
            _ => anyhow::bail!("unsupported cash listing"),
        }
        let units = order.native_units(order.lots())?;
        anyhow::ensure!(
            units <= limits.max_order_units
                && (init.order_side == OrderSide::Sell || units <= limits.max_position_units),
            "order exceeds configured cash units"
        );
        policy.risk.check_order_value(&order, Some(item))?;
        let value = order.cash_limit_value(item, units)?;

        if init.order_side == OrderSide::Buy {
            anyhow::ensure!(
                limits.max_purchase_rub_nanos.is_none_or(|cap| value <= cap)
                    && limits
                        .max_gross_exposure_rub_nanos
                        .is_none_or(|cap| value <= cap),
                "cash limit value exceeds configured purchase or gross exposure cap"
            );
        }
        Ok(CashOrderCheck {
            limits,
            lots: order.lots(),
            limit_value_rub_nanos: value,
        })
    }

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
            max_order_value_rub_nanos: risk.max_order_value_rub_nanos,
            max_purchase_rub_nanos: risk.exposure.map(|limits| limits.max_purchase_rub_nanos),
            max_gross_exposure_rub_nanos: risk
                .exposure
                .map(|limits| limits.max_gross_exposure_rub_nanos),
            max_working_orders: risk.max_working_orders,
            max_working_orders_per_instrument: if equity {
                risk.max_working_orders_per_instrument
            } else {
                1
            },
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
    #[case(InstrumentFamily::Share, TimeInForce::Day, 2_005_000_000_000)]
    #[case(InstrumentFamily::Fund, TimeInForce::Ioc, 2_005_000_000_000)]
    #[case(InstrumentFamily::Bond, TimeInForce::Day, 20_090_000_000_000)]
    #[case(InstrumentFamily::Currency, TimeInForce::Ioc, 20_050_000_000)]
    fn cash_check_uses_native_units_and_target_without_opening_journal(
        #[case] family: InstrumentFamily,
        #[case] tif: TimeInForce,
        #[case] value: i128,
    ) {
        use nautilus_model::{identifiers::OrderListId, orders::OrderTestBuilder};
        use serde_json::json;

        let (mut item, mut terms) = if family == InstrumentFamily::Bond {
            bond_fixture()
        } else {
            fixture()
        };
        let at = get_atomic_clock_realtime().get_time_ns();
        let id = terms.instrument;
        item.manifest.family = family;
        item.observed_at = at;

        if family == InstrumentFamily::Bond {
            let row = &mut item.source["instrument"];
            row["placementDate"] = json!("2000-01-01T00:00:00Z");
            row["maturityDate"] = json!("2100-01-01T00:00:00Z");
            row["indexedNominalFlag"] = json!(false);
        } else if family == InstrumentFamily::Currency {
            item.source =
                json!({"instrument":{"currency":"rub","nominal":{"currency":"kzt","units":"100"}}});
            terms.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(100),
            };
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("not-opened");
        let (mut profile, _, _) = setup();
        let seconds = at.as_u64() / 1_000_000_000;
        profile.day_start_secs = seconds - (seconds + 10_800) % 86_400;
        let config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: profile.broker_account.clone(),
                token: "fixture".into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![item],
            },
            instrument: id,
            terms: vec![terms],
            max_age_ns: 30_000_000_000,
            additional_instruments: vec![],
        };
        let policy = |config: TBankProductionExecutionConfig, purchase, gross| {
            let exposure = CashExposureLimits {
                max_purchase_rub_nanos: purchase,
                max_gross_exposure_rub_nanos: gross,
            };

            match family {
                InstrumentFamily::Bond => {
                    config.with_risk_and_exposure(profile.clone(), Some(exposure))
                }
                InstrumentFamily::Currency => config
                    .with_delivery_limits(profile.clone(), exposure, false, true)
                    .unwrap(),
                _ => config
                    .with_equity_order_policy(profile.clone(), exposure, 1, 1, false, None, true)
                    .unwrap(),
            }
        };
        let strategy = profile.strategy_id;
        let target = nautilus_common::cache::netting_position_id(id, strategy);
        let make = |side, reduce| {
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(id)
                .strategy_id(strategy)
                .side(side)
                .reduce_only(reduce)
                .quantity(Quantity::from(20))
                .price(Price::from("100.25"))
                .time_in_force(tif)
                .ts_init(at)
                .build()
        };
        let buy = make(OrderSide::Buy, false);
        let sell = make(OrderSide::Sell, true);
        let check = TBankProductionExecutionFactory::check_cash_order;
        assert!(check(&config, buy.init_event(), None).is_err());
        let enabled = policy(config.clone(), value, value);
        let cap = crate::execution_client::with_cash_order_value_limit;
        assert!(cap(&config, value).is_err());
        assert!(cap(enabled.as_ref(), 0).is_err());
        let exact = cap(enabled.as_ref(), value).unwrap();
        let lower = cap(exact.as_ref(), value - 1).unwrap();
        assert!(cap(lower.as_ref(), value).is_err());

        for (event, position) in [(buy.init_event(), None), (sell.init_event(), Some(target))] {
            let accepted = check(exact.as_ref(), event, position).unwrap();
            assert_eq!(accepted.limits.max_order_value_rub_nanos, Some(value));
            assert_eq!(accepted.limit_value_rub_nanos, value);
            assert!(check(lower.as_ref(), event, position).is_err());
        }
        let checked = check(enabled.as_ref(), buy.init_event(), None).unwrap();
        assert_eq!(checked.limit_value_rub_nanos, value);
        assert_eq!(
            checked.lots,
            if family == InstrumentFamily::Bond {
                20
            } else {
                2
            }
        );
        assert_eq!(
            check(enabled.as_ref(), sell.init_event(), Some(target)).unwrap(),
            checked
        );
        assert!(check(enabled.as_ref(), sell.init_event(), None).is_err());
        assert!(
            check(
                enabled.as_ref(),
                sell.init_event(),
                Some(PositionId::from("OTHER"))
            )
            .is_err()
        );

        let sandbox = TBankSandboxExecutionConfig {
            reconciliation: config.reconciliation.clone(),
            terms: config.terms.clone(),
            max_age_ns: config.max_age_ns,
        };
        let sandbox_check = TBankSandboxExecutionFactory::check_cash_order;
        let rehearsal = sandbox_check(&sandbox, buy.init_event(), None).unwrap();
        assert_eq!(rehearsal.lots, checked.lots);
        assert_eq!(
            rehearsal.limit_value_rub_nanos,
            checked.limit_value_rub_nanos
        );
        assert_eq!(rehearsal.limits.instrument_id, id);
        assert_eq!(rehearsal.limits.lot_size, checked.limits.lot_size);
        let wrapped =
            with_order_list_age(Box::new(sandbox.clone().with_exchange_session()), 10).unwrap();
        assert_eq!(
            sandbox_check(wrapped.as_ref(), sell.init_event(), Some(target)).unwrap(),
            rehearsal
        );
        assert!(sandbox_check(&sandbox, sell.init_event(), None).is_err());
        assert!(
            sandbox_check(&sandbox, buy.init_event(), Some(PositionId::from("OTHER"))).is_err()
        );
        assert!(
            TBankSandboxExecutionFactory::cash_order_limits(
                &sandbox,
                InstrumentId::from("OTHER.MOEX")
            )
            .unwrap()
            .is_none()
        );
        let mut conflict = sandbox.clone();
        conflict
            .reconciliation
            .instruments
            .push(config.reconciliation.instruments[0].clone());
        assert!(sandbox_check(&conflict, buy.init_event(), None).is_err());
        let mut expired = sandbox.clone();
        expired.reconciliation.instruments[0].observed_at = 1.into();
        assert!(sandbox_check(&expired, buy.init_event(), None).is_err());

        if matches!(family, InstrumentFamily::Currency | InstrumentFamily::Bond) {
            let mut altered = sandbox.clone();
            altered.reconciliation.instruments[0].source["instrument"]["nominal"]["units"] =
                json!("1");
            assert!(sandbox_check(&altered, buy.init_event(), None).is_err());
        }

        if family == InstrumentFamily::Bond {
            let mut immediate = buy.init_event().clone();
            immediate.time_in_force = TimeInForce::Ioc;
            assert_eq!(
                sandbox_check(&sandbox, &immediate, None).unwrap(),
                rehearsal
            );
            assert!(check(enabled.as_ref(), &immediate, None).is_err());
        }

        for (debit, gross) in [(value - 1, value), (value, value - 1)] {
            let tight = policy(config.clone(), debit, gross);
            assert!(check(tight.as_ref(), buy.init_event(), None).is_err());
            assert!(check(tight.as_ref(), sell.init_event(), Some(target)).is_ok());
        }

        for field in [
            "units",
            "step",
            "price_precision",
            "size_precision",
            "strategy",
            "day",
            "future",
            "reduce",
            "tif",
            "post",
            "list",
        ] {
            let mut bad = buy.init_event().clone();
            match field {
                "units" => bad.quantity = Quantity::from(21),
                "step" => bad.price = Some(Price::from("100.251")),
                "price_precision" => bad.price = Some(Price::from("100.250")),
                "size_precision" => bad.quantity = Quantity::from("20.0"),
                "strategy" => bad.strategy_id = StrategyId::from("OTHER-001"),
                "day" => bad.ts_init = 1.into(),
                "future" => bad.ts_event = u64::MAX.into(),
                "reduce" => bad.reduce_only = true,
                "tif" => bad.time_in_force = TimeInForce::Gtc,
                "post" => bad.post_only = true,
                _ => bad.order_list_id = Some(OrderListId::from("LIST")),
            }
            assert!(check(enabled.as_ref(), &bad, None).is_err(), "{field}");
            if !matches!(field, "day" | "strategy")
                && (field != "units" || family != InstrumentFamily::Bond)
            {
                assert!(sandbox_check(&sandbox, &bad, None).is_err(), "{field}");
            }
        }
        let mut grid = config.clone();
        grid.terms[0].money.price_increment = Decimal::new(1, 1);
        grid.reconciliation.instruments[0].min_price_increment = Decimal::new(1, 1);
        assert!(check(policy(grid, value, value).as_ref(), buy.init_event(), None).is_err());
        let mut stale = config.clone();
        stale.reconciliation.instruments[0].observed_at = 1.into();
        assert!(check(policy(stale, value, value).as_ref(), buy.init_event(), None).is_err());

        match family {
            InstrumentFamily::Bond => {
                let mut floating = config.clone();
                floating.reconciliation.instruments[0].source["instrument"]["floatingCouponFlag"] =
                    json!(true);
                let enabled = policy(floating.clone(), value, value);
                assert_eq!(
                    check(enabled.as_ref(), buy.init_event(), None).unwrap(),
                    checked
                );
                assert_eq!(
                    check(enabled.as_ref(), sell.init_event(), Some(target)).unwrap(),
                    checked
                );
                floating.reconciliation.instruments[0].source["instrument"]["indexedNominalFlag"] =
                    json!(true);
                assert!(
                    check(
                        policy(floating, value, value).as_ref(),
                        buy.init_event(),
                        None
                    )
                    .is_err()
                );

                let mut indexed = config;
                indexed.reconciliation.instruments[0].source["instrument"]["indexedNominalFlag"] =
                    json!(true);
                assert!(
                    check(
                        policy(indexed, value, value).as_ref(),
                        buy.init_event(),
                        None
                    )
                    .is_err()
                );
            }
            #[cfg(feature = "python")]
            InstrumentFamily::Share => {
                crate::python::check_cash_order_binding(
                    config,
                    profile,
                    buy.init_event(),
                    &checked,
                );
            }
            _ => {}
        }
        assert!(!path.exists());
    }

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
        let capped =
            crate::execution_client::with_cash_order_value_limit(base.as_ref(), 100).unwrap();
        let mixed = with_mixed_cash_lists(capped.as_ref()).unwrap();
        assert_eq!(list_age_config(mixed.as_ref()).1, Some(20));
        for key in [id, other] {
            let row = TBankProductionExecutionFactory::cash_order_limits(mixed.as_ref(), key)
                .unwrap()
                .unwrap();
            assert_eq!(row.max_order_value_rub_nanos, Some(100));
        }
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
        assert_eq!(row.max_working_orders_per_instrument, 1);
        assert!(!row.allow_order_lists);
        assert_eq!(row.max_reprice_book_age_ns, None);
    }
}

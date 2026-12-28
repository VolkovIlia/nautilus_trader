//! Static strategy routing for sandbox and production futures and options.

use nautilus_model::{
    enums::{OrderType, TimeInForce},
    identifiers::PositionId,
};
use serde::Serialize;

use super::*;
use crate::{
    production_cash::OrderFunding, production_risk::ProductionDerivativeRisk,
    provider::DerivativeBatch, tbank::Environment,
};

/// One configured route before journal, account, market and portfolio checks.
/// Entry limits are shared across the journal, including all DAY group members.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct DerivativeOrderRoute {
    pub account_id: AccountId,
    pub strategy_id: StrategyId,
    pub day_start_secs: u64,
    pub anchor: InstrumentId,
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub time_in_force: TimeInForce,
    pub funding: OrderFunding,
    pub lot_size: u32,
    pub max_order_units: i64,
    pub max_position_units: i64,
    pub max_entries: u32,
    /// Additional purchases require all earlier orders to be working and unfilled.
    pub working_day_group: bool,
    /// A target is mandatory for a reduce-only sale and forbidden for a purchase.
    pub position_id: Option<PositionId>,
    /// Requires a local conditional order, a running node and its trigger feed.
    pub order_emulator: bool,
}

/// A standalone sandbox route under an explicit derivative profile.
/// An opening with an explicit target requires a flat contract. Reductions
/// always name the owned netting position. Short limits are in native units.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SandboxDerivativeOrderRoute {
    pub account_id: AccountId,
    pub strategy_id: StrategyId,
    pub day_start_secs: u64,
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub time_in_force: TimeInForce,
    pub funding: OrderFunding,
    pub lot_size: u32,
    pub max_order_units: i64,
    pub max_position_units: i64,
    pub max_short_units: i64,
    pub reduce_only: bool,
    pub position_id: Option<PositionId>,
    pub order_emulator: bool,
}

/// Configured limits for a direct IOC purchase and a targeted reduce-only IOC sale.
/// The profile day and remaining capacity still require validation at submission.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct LongIocLimits {
    pub strategy_id: StrategyId,
    pub day_start_secs: u64,
    pub lot_size: u32,
    pub max_order_units: i64,
    pub max_position_units: i64,
}

/// Direct DAY purchase and targeted IOC reduction limits for one contract.
/// Production binds the first instrument and a journal-wide purchase count.
/// Sandbox profiles have no such group restrictions.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct LongDayLimits {
    pub strategy_id: StrategyId,
    pub day_start_secs: u64,
    pub lot_size: u32,
    pub max_order_units: i64,
    pub max_position_units: i64,
    pub anchor: Option<InstrumentId>,
    pub max_entries: Option<u32>,
}

impl ContractPolicy {
    pub(crate) fn long_day_limits(
        self,
        config: &TBankProductionExecutionConfig,
        risk: &ProductionDerivativeRisk,
        instrument_id: InstrumentId,
    ) -> anyhow::Result<Option<LongDayLimits>> {
        if !matches!(self, Self::DayGroupLongOnly(_)) {
            return Ok(None);
        }
        Ok(self
            .routes(config, risk)?
            .into_iter()
            .find(|row| row.instrument_id == instrument_id && row.side == OrderSide::Buy)
            .map(|row| LongDayLimits {
                strategy_id: row.strategy_id,
                day_start_secs: row.day_start_secs,
                lot_size: row.lot_size,
                max_order_units: row.max_order_units,
                max_position_units: row.max_position_units,
                anchor: Some(row.anchor),
                max_entries: Some(row.max_entries),
            }))
    }

    pub(crate) fn long_ioc_limits(
        self,
        config: &TBankProductionExecutionConfig,
        risk: &ProductionDerivativeRisk,
        instrument_id: InstrumentId,
    ) -> anyhow::Result<Option<LongIocLimits>> {
        let routes = self.routes(config, risk)?;
        let mut direct = routes.iter().filter(|row| {
            row.instrument_id == instrument_id
                && row.time_in_force == TimeInForce::Ioc
                && !row.order_emulator
        });

        if !direct.clone().any(|row| row.side == OrderSide::Sell) {
            return Ok(None);
        }
        Ok(direct
            .find(|row| row.side == OrderSide::Buy)
            .map(|row| LongIocLimits {
                strategy_id: row.strategy_id,
                day_start_secs: row.day_start_secs,
                lot_size: row.lot_size,
                max_order_units: row.max_order_units,
                max_position_units: row.max_position_units,
            }))
    }
}

impl TBankSandboxOrderConfig {
    /// List standalone profiled limits and local triggers independently of broker state.
    /// Recovery, cancellation-only and unprofiled configurations have no profiled routes.
    ///
    /// # Errors
    /// Returns an error if the configured account or contract inventory is inconsistent.
    pub fn derivative_order_routes(&self) -> anyhow::Result<Vec<SandboxDerivativeOrderRoute>> {
        let Some(risk) = &self.derivative_risk else {
            return Ok(Vec::new());
        };
        let config = &self.base.reconciliation;
        let mode = match self.derivative_mode {
            DerivativeMode::Standard if config.instruments.len() == 1 => DerivativeMode::DayAndIoc,
            DerivativeMode::Standard | DerivativeMode::CancelOnly => return Ok(Vec::new()),
            other => other,
        };
        let profile = &risk.profile;
        let account_id = Environment::Sandbox.account_id(&config.broker_account)?;
        let mut routes = Vec::new();

        for item in &config.instruments {
            let instrument_id = item.manifest.mapping.instrument;
            let Some(limits) = profile.limits.get(&instrument_id) else {
                continue;
            };
            let funding = item.manifest.family.derivative_funding()?;
            let max_short_units = risk
                .max_short_units
                .get(&instrument_id)
                .copied()
                .unwrap_or_default();
            let target =
                nautilus_common::cache::netting_position_id(instrument_id, profile.strategy_id);
            let mut add = |side, time_in_force, reduce_only, position_id, order_emulator| {
                routes.push(SandboxDerivativeOrderRoute {
                    account_id,
                    strategy_id: profile.strategy_id,
                    day_start_secs: profile.day_start_secs,
                    instrument_id,
                    side,
                    time_in_force,
                    funding,
                    lot_size: item.manifest.mapping.lot_size,
                    max_order_units: limits.max_order_units,
                    max_position_units: limits.max_position_units,
                    max_short_units,
                    reduce_only,
                    position_id,
                    order_emulator,
                });
            };

            for tif in [TimeInForce::Day, TimeInForce::Ioc] {
                if (tif == TimeInForce::Day && !mode.allows_day())
                    || (tif == TimeInForce::Ioc && mode == DerivativeMode::Day)
                {
                    continue;
                }

                for position in [None, Some(target)] {
                    add(OrderSide::Buy, tif, false, position, false);
                    if tif == TimeInForce::Ioc && max_short_units > 0 {
                        add(OrderSide::Sell, tif, false, position, false);
                    }
                }
                add(OrderSide::Buy, tif, false, None, true);

                if tif == TimeInForce::Ioc {
                    for local in [false, true] {
                        add(OrderSide::Sell, tif, true, Some(target), local);
                        if max_short_units > 0 {
                            add(OrderSide::Buy, tif, true, Some(target), local);
                        }
                    }
                }
            }
        }
        Ok(routes)
    }

    /// Check a standalone initialization against the configured sandbox profile.
    /// This does not read the journal, check holdings or authorize dispatch.
    ///
    /// # Errors
    /// Returns an error if the event or target does not fit the sandbox policy.
    pub fn check_derivative_order(
        &self,
        init: &OrderInitialized,
        position_id: Option<PositionId>,
    ) -> anyhow::Result<SandboxDerivativeOrderRoute> {
        let risk = self
            .derivative_risk
            .as_ref()
            .context("missing sandbox derivative profile")?;
        let route = self
            .derivative_order_routes()?
            .into_iter()
            .find(|row| {
                row.strategy_id == init.strategy_id
                    && row.instrument_id == init.instrument_id
                    && row.side == init.order_side
                    && row.time_in_force == init.time_in_force
                    && row.order_emulator == init.emulation_trigger.is_some()
                    && row.position_id == position_id
                    && row.reduce_only == init.reduce_only
            })
            .context("order outside configured sandbox derivative routes")?;
        check_contract_order(&self.base.reconciliation, risk, init)?;
        Ok(route)
    }

    /// Return limits for a DAY group purchase followed by a direct IOC reduction.
    #[must_use]
    pub fn long_day_limits(&self, instrument_id: InstrumentId) -> Option<LongDayLimits> {
        if self.derivative_mode != DerivativeMode::DayAndIoc {
            return None;
        }
        let limits = self.long_ioc_limits(instrument_id)?;
        Some(LongDayLimits {
            strategy_id: limits.strategy_id,
            day_start_secs: limits.day_start_secs,
            lot_size: limits.lot_size,
            max_order_units: limits.max_order_units,
            max_position_units: limits.max_position_units,
            anchor: None,
            max_entries: None,
        })
    }

    /// Return the profiled limits for a direct IOC long round trip, if configured.
    #[must_use]
    pub fn long_ioc_limits(&self, instrument_id: InstrumentId) -> Option<LongIocLimits> {
        let risk = self.derivative_risk.as_ref()?;
        let contracts = &self.base.reconciliation.instruments;

        if !matches!(
            self.derivative_mode,
            DerivativeMode::Ioc | DerivativeMode::DayAndIoc
        ) && !(self.derivative_mode == DerivativeMode::Standard && contracts.len() == 1)
        {
            return None;
        }
        let limits = risk.profile.limits.get(&instrument_id)?;
        let item = contracts
            .iter()
            .find(|item| item.manifest.mapping.instrument == instrument_id)?;
        Some(LongIocLimits {
            strategy_id: risk.profile.strategy_id,
            day_start_secs: risk.profile.day_start_secs,
            lot_size: item.manifest.mapping.lot_size,
            max_order_units: limits.max_order_units,
            max_position_units: limits.max_position_units,
        })
    }
}

impl VerifiedInstrument {
    pub(crate) fn check_contract_prices(&self, init: &OrderInitialized) -> anyhow::Result<()> {
        for price in [init.price, init.trigger_price, init.activation_price]
            .into_iter()
            .flatten()
        {
            let value = price.as_decimal();
            anyhow::ensure!(
                price.precision <= self.manifest.mapping.price_precision
                    && (self.manifest.family == InstrumentFamily::Future || value > Decimal::ZERO)
                    && value.checked_rem(self.min_price_increment) == Some(Decimal::ZERO),
                "contract price outside instrument grid"
            );
        }

        Ok(())
    }
}

impl ContractPolicy {
    pub(crate) fn routes(
        self,
        config: &TBankProductionExecutionConfig,
        risk: &ProductionDerivativeRisk,
    ) -> anyhow::Result<Vec<DerivativeOrderRoute>> {
        let (max_entries, triggers, reductions) = match self {
            Self::CancelOnly => return Ok(Vec::new()),
            Self::OpeningPurchase => (1, ContractTriggers::None, false),
            Self::TriggerPurchase => (1, ContractTriggers::Purchase, false),
            Self::TriggerLongOnly => (1, ContractTriggers::Both, true),
            Self::TriggerExit => (1, ContractTriggers::Exit, true),
            Self::LongOnly => (1, ContractTriggers::None, true),
            Self::Cycles(count) => (count, ContractTriggers::None, true),
            Self::DayGroup(count) => (count, ContractTriggers::None, false),
            Self::DayGroupLongOnly(count) => (count, ContractTriggers::None, true),
        };
        let working_day_group = matches!(self, Self::DayGroup(_) | Self::DayGroupLongOnly(_));
        let profile = &risk.profile;
        let account_id =
            Environment::Production.account_id(&config.reconciliation.broker_account)?;
        let mut routes = Vec::new();

        for instrument_id in std::iter::once(config.instrument).chain(
            config
                .additional_instruments
                .iter()
                .copied()
                .filter(|_| working_day_group),
        ) {
            let Some(limits) = profile.limits.get(&instrument_id) else {
                continue;
            };
            let item = config
                .reconciliation
                .instruments
                .iter()
                .find(|item| item.manifest.mapping.instrument == instrument_id)
                .context("missing contract inventory")?;
            let funding = item.manifest.family.derivative_funding()?;
            let route = |side, time_in_force| DerivativeOrderRoute {
                account_id,
                strategy_id: profile.strategy_id,
                day_start_secs: profile.day_start_secs,
                anchor: config.instrument,
                instrument_id,
                side,
                time_in_force,
                funding,
                lot_size: item.manifest.mapping.lot_size,
                max_order_units: limits.max_order_units,
                max_position_units: limits.max_position_units,
                max_entries,
                working_day_group,
                position_id: (side == OrderSide::Sell).then(|| {
                    nautilus_common::cache::netting_position_id(instrument_id, profile.strategy_id)
                }),
                order_emulator: triggers.requires(side),
            };
            routes.push(route(OrderSide::Buy, TimeInForce::Day));

            if !working_day_group {
                routes.push(route(OrderSide::Buy, TimeInForce::Ioc));
            }

            if reductions {
                routes.push(route(OrderSide::Sell, TimeInForce::Ioc));
            }
        }
        Ok(routes)
    }

    pub(crate) fn check_route(
        self,
        config: &TBankProductionExecutionConfig,
        risk: &ProductionDerivativeRisk,
        init: &OrderInitialized,
        position_id: Option<PositionId>,
    ) -> anyhow::Result<DerivativeOrderRoute> {
        let route = self
            .routes(config, risk)?
            .into_iter()
            .find(|row| {
                row.strategy_id == init.strategy_id
                    && row.instrument_id == init.instrument_id
                    && row.side == init.order_side
                    && row.time_in_force == init.time_in_force
                    && row.order_emulator == init.emulation_trigger.is_some()
                    && row.position_id == position_id
                    && init.reduce_only == position_id.is_some()
            })
            .context("order outside configured production derivative routes")?;
        check_contract_order(&config.reconciliation, risk, init)?;
        Ok(route)
    }
}

fn check_contract_order(
    config: &TBankReconciliationConfig,
    risk: &ProductionDerivativeRisk,
    init: &OrderInitialized,
) -> anyhow::Result<()> {
    let now = get_atomic_clock_realtime().get_time_ns();
    risk.profile.check_day(now)?;
    risk.profile.check_day(init.ts_init)?;
    risk.profile.check_day(init.ts_event)?;
    anyhow::ensure!(
        init.ts_init <= now && init.ts_event <= now && init.order_list_id.is_none(),
        "expected a standalone contract order without future timestamps"
    );
    let item = config
        .instruments
        .iter()
        .find(|item| item.manifest.mapping.instrument == init.instrument_id)
        .context("missing contract inventory")?;
    let quantity = init.quantity.as_decimal();
    anyhow::ensure!(
        quantity > Decimal::ZERO
            && quantity.checked_rem(Decimal::from(item.manifest.mapping.lot_size))
                == Some(Decimal::ZERO),
        "expected whole contract lots"
    );
    let units = i64::try_from(quantity)?;
    // A reduction needs a holding of at least the requested size in
    // the opposite direction. Admission checks the actual holding.
    let short = (init.order_side == OrderSide::Sell) != init.reduce_only;
    let required = if short { -units } else { units };
    risk.check_position(init.instrument_id, units.unsigned_abs(), required)?;

    OrderAny::try_from(init.clone())?;

    item.check_contract_prices(init)?;

    if init.emulation_trigger.is_some() {
        anyhow::ensure!(
            crate::class_execution::contract_trigger_instruction(init, DerivativeMode::DayAndIoc)
                && init.quantity.precision <= item.manifest.mapping.size_precision,
            "invalid local contract trigger"
        );
    } else {
        let instruction =
            crate::orders::OrderInstruction::from_native(init.order_type, init.time_in_force)?;
        anyhow::ensure!(
            init.order_type == OrderType::Limit,
            "expected contract limit"
        );
        DerivativeBatch::native_limits(
            instruction,
            std::slice::from_ref(init),
            &config.instruments,
        )?;
    }
    Ok(())
}

impl TBankProductionExecutionFactory {
    /// Return limits for a DAY group purchase followed by a direct IOC reduction.
    ///
    /// # Errors
    /// Returns an error if the configured contract inventory is inconsistent.
    pub fn long_day_limits(
        config: &dyn ClientConfig,
        instrument_id: InstrumentId,
    ) -> anyhow::Result<Option<LongDayLimits>> {
        let Some(config) = config.as_any().downcast_ref::<ContractOrderConfig>() else {
            return Ok(None);
        };
        config
            .policy
            .long_day_limits(&config.execution, &config.risk, instrument_id)
    }

    /// Return the profiled limits for a direct IOC long round trip, if configured.
    ///
    /// # Errors
    /// Returns an error if the configured contract inventory is inconsistent.
    pub fn long_ioc_limits(
        config: &dyn ClientConfig,
        instrument_id: InstrumentId,
    ) -> anyhow::Result<Option<LongIocLimits>> {
        let Some(config) = config.as_any().downcast_ref::<ContractOrderConfig>() else {
            return Ok(None);
        };
        config
            .policy
            .long_ioc_limits(&config.execution, &config.risk, instrument_id)
    }

    /// List configured production contract routes, independently of remaining journal capacity.
    /// Observers, cancellation-only and cash policies have no derivative submission routes.
    ///
    /// # Errors
    /// Returns an error if the configured contract inventory is inconsistent.
    pub fn derivative_order_routes(
        config: &dyn ClientConfig,
    ) -> anyhow::Result<Vec<DerivativeOrderRoute>> {
        let Some(config) = config.as_any().downcast_ref::<ContractOrderConfig>() else {
            return Ok(Vec::new());
        };
        config.policy.routes(&config.execution, &config.risk)
    }

    /// Check a native initialization against the configured strategy, day, target and size.
    /// Does not inspect the journal, quote a price, reserve funds or authorize execution.
    ///
    /// # Errors
    /// Returns an error if the event or target does not fit the production policy.
    pub fn check_derivative_order(
        config: &dyn ClientConfig,
        init: &OrderInitialized,
        position_id: Option<PositionId>,
    ) -> anyhow::Result<DerivativeOrderRoute> {
        let policy = config
            .as_any()
            .downcast_ref::<ContractOrderConfig>()
            .context("missing production derivative policy")?;
        policy
            .policy
            .check_route(&policy.execution, &policy.risk, init, position_id)
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{enums::TriggerType, orders::OrderTestBuilder};

    use super::*;
    use crate::{execution::tests::purchase_opening, production_risk::tests::setup};

    #[rstest::rstest]
    fn sandbox_derivative_routes_match_native_orders(
        #[values(true, false)] future: bool,
        #[values(true, false)] single: bool,
        #[values(true, false)] short_enabled: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent.jsonl");
        let (mut item, dated) = crate::orders::tests::fixture();
        let id = dated.instrument;
        item.manifest.family = if future {
            InstrumentFamily::Future
        } else {
            InstrumentFamily::Option
        };
        let mut instruments = vec![item.clone()];
        let mut terms = vec![dated.clone()];

        if !single {
            let other = InstrumentId::from("SECOND.MOEX");
            item.manifest.mapping.instrument = other;
            item.manifest.mapping.uid = "second".into();
            item.manifest.position_uid = "second-position".into();
            item.terms_id = "second-terms".into();
            let mut peer = dated;
            peer.instrument = other;
            peer.id = item.terms_id.clone();
            instruments.push(item);
            terms.push(peer);
        }
        let (mut profile, _, _) = setup();
        let at = get_atomic_clock_realtime().get_time_ns();
        let seconds = at.as_u64() / 1_000_000_000;
        profile.day_start_secs = seconds - (seconds + 10_800) % 86_400;
        let strategy = profile.strategy_id;
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: profile.broker_account.clone(),
                token: "fixture".into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments,
            },
            terms,
            max_age_ns: 30_000_000_000,
        };
        let risk = ProductionDerivativeRisk {
            profile,
            max_short_units: if future && short_enabled {
                HashMap::from([(id, 10)])
            } else {
                HashMap::new()
            },
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 0,
        };
        let policy = config.with_derivative_risk(risk).unwrap();
        let policy = if single {
            policy
        } else {
            assert!(policy.derivative_order_routes().unwrap().is_empty());
            policy.with_derivative_day_and_ioc().unwrap()
        };
        let routes = policy.derivative_order_routes().unwrap();
        assert_eq!(routes.len(), if future && short_enabled { 12 } else { 8 });
        let target = nautilus_common::cache::netting_position_id(id, strategy);
        let mut matched = 0;

        for side in [OrderSide::Buy, OrderSide::Sell] {
            for tif in [TimeInForce::Day, TimeInForce::Ioc] {
                for local in [false, true] {
                    for closing in [false, true] {
                        let kind = if local {
                            OrderType::StopLimit
                        } else {
                            OrderType::Limit
                        };
                        let mut builder = OrderTestBuilder::new(kind);
                        builder
                            .instrument_id(id)
                            .strategy_id(strategy)
                            .side(side)
                            .reduce_only(closing)
                            .quantity(Quantity::from(10))
                            .price(Price::from("1.25"))
                            .time_in_force(tif)
                            .ts_init(at);

                        if local {
                            builder
                                .trigger_price(Price::from("1.25"))
                                .emulation_trigger(TriggerType::BidAsk);
                        }
                        let order = builder.build();
                        let init = order.init_event();

                        for position in [None, Some(target)] {
                            let expected = match (side, closing) {
                                (OrderSide::Buy, false) => !local || position.is_none(),
                                (OrderSide::Sell, false) => {
                                    future && short_enabled && !local && tif == TimeInForce::Ioc
                                }
                                (OrderSide::Buy, true) => {
                                    future
                                        && short_enabled
                                        && position.is_some()
                                        && tif == TimeInForce::Ioc
                                }
                                (OrderSide::Sell, true) => {
                                    position.is_some() && tif == TimeInForce::Ioc
                                }
                            };
                            let result = policy.check_derivative_order(init, position);
                            assert_eq!(
                                result.is_ok(),
                                expected,
                                "{side:?} {tif:?} {closing} {local} {position:?}: {result:?}"
                            );

                            if let Ok(row) = result {
                                matched += 1;
                                assert!(routes.contains(&row));
                                assert_eq!(row.position_id, position);
                                assert_eq!(row.reduce_only, closing);
                                let mut changed = init.clone();
                                changed.quantity = Quantity::from(20);
                                let short = (side == OrderSide::Sell) != closing;
                                assert_eq!(
                                    policy.check_derivative_order(&changed, position).is_ok(),
                                    !short
                                );
                                changed.quantity = Quantity::from(11);
                                assert!(policy.check_derivative_order(&changed, position).is_err());
                                changed.quantity = Quantity::from(10);
                                changed.price = Some(Price::from("1.251"));
                                assert!(policy.check_derivative_order(&changed, position).is_err());
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(matched, routes.len());
        assert!(!path.exists());
    }

    #[rstest::rstest]
    fn production_derivative_routes_match_native_orders(
        #[values(true, false)] future: bool,
        #[values(
            ContractPolicy::OpeningPurchase,
            ContractPolicy::TriggerPurchase,
            ContractPolicy::LongOnly,
            ContractPolicy::TriggerExit,
            ContractPolicy::TriggerLongOnly,
            ContractPolicy::Cycles(3),
            ContractPolicy::DayGroup(4),
            ContractPolicy::DayGroupLongOnly(4),
            ContractPolicy::CancelOnly
        )]
        policy: ContractPolicy,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("opening.jsonl");
        let (item, terms, journal) = purchase_opening(future, &path);
        drop(journal);
        let before = std::fs::read(&path).unwrap();
        let at = get_atomic_clock_realtime().get_time_ns();
        let id = terms.instrument;
        let config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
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
        let (mut profile, _, _) = setup();
        let seconds = at.as_u64() / 1_000_000_000;
        profile.day_start_secs = seconds - (seconds + 10_800) % 86_400;
        let strategy = profile.strategy_id;
        let risk = ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 0,
        };
        let routes = TBankProductionExecutionFactory::derivative_order_routes;
        assert!(routes(&config).unwrap().is_empty());
        let configured = config.with_contract_policy(policy, risk).unwrap();
        let rows = routes(configured.as_ref()).unwrap();
        let day =
            TBankProductionExecutionFactory::long_day_limits(configured.as_ref(), id).unwrap();
        assert_eq!(
            day.is_some(),
            matches!(policy, ContractPolicy::DayGroupLongOnly(_))
        );

        if let Some(day) = day {
            assert_eq!(day.anchor, Some(id));
            assert_eq!(day.max_entries, Some(4));
            assert_eq!(day.strategy_id, strategy);
            assert_eq!(day.lot_size, 10);
        }
        let limits =
            TBankProductionExecutionFactory::long_ioc_limits(configured.as_ref(), id).unwrap();
        assert_eq!(
            limits.is_some(),
            matches!(policy, ContractPolicy::LongOnly | ContractPolicy::Cycles(_))
        );
        assert!(
            TBankProductionExecutionFactory::long_ioc_limits(
                configured.as_ref(),
                InstrumentId::from("OTHER.MOEX")
            )
            .unwrap()
            .is_none()
        );
        let check = |event: &OrderInitialized, target| {
            TBankProductionExecutionFactory::check_derivative_order(
                configured.as_ref(),
                event,
                target,
            )
        };
        let target = nautilus_common::cache::netting_position_id(id, strategy);
        let mut matched = 0;

        for side in [OrderSide::Buy, OrderSide::Sell] {
            let closing = side == OrderSide::Sell;

            for tif in [TimeInForce::Day, TimeInForce::Ioc] {
                for local in [true, false] {
                    let kind = if local {
                        OrderType::StopLimit
                    } else {
                        OrderType::Limit
                    };
                    let mut builder = OrderTestBuilder::new(kind);
                    builder
                        .instrument_id(id)
                        .strategy_id(strategy)
                        .side(side)
                        .reduce_only(closing)
                        .quantity(Quantity::from(10))
                        .price(Price::from("1.25"))
                        .time_in_force(tif)
                        .ts_init(at);

                    if local {
                        builder
                            .trigger_price(Price::from("1.25"))
                            .emulation_trigger(TriggerType::BidAsk);
                    }
                    let order = builder.build();
                    let init = order.init_event();
                    let result = check(init, closing.then_some(target));
                    let expected = match policy {
                        ContractPolicy::CancelOnly => false,
                        ContractPolicy::DayGroup(_) => {
                            !closing && tif == TimeInForce::Day && !local
                        }
                        ContractPolicy::DayGroupLongOnly(_) => {
                            !local && (closing || tif == TimeInForce::Day)
                        }
                        ContractPolicy::OpeningPurchase => !closing && !local,
                        ContractPolicy::TriggerPurchase => !closing && local,
                        ContractPolicy::TriggerExit => local == closing,
                        ContractPolicy::TriggerLongOnly => local,
                        ContractPolicy::LongOnly | ContractPolicy::Cycles(_) => !local,
                    } && (!closing || tif == TimeInForce::Ioc);
                    assert_eq!(result.is_ok(), expected, "{result:?}");

                    if let Ok(route) = result {
                        matched += 1;
                        assert!(rows.contains(&route));
                        assert_eq!(route.position_id, closing.then_some(target));
                        assert_eq!(route.funding == OrderFunding::Margin, future);
                        assert_eq!(route.lot_size, 10);
                        assert!(check(init, (!closing).then_some(target)).is_err());

                        for change in ["strategy", "quantity", "lot", "day", "price", "reduce"] {
                            let mut bad = init.clone();
                            match change {
                                "strategy" => bad.strategy_id = StrategyId::from("OTHER-001"),
                                "quantity" => bad.quantity = Quantity::from(30),
                                "lot" => bad.quantity = Quantity::from(11),
                                "day" => bad.ts_init = 1.into(),
                                "price" => bad.price = Some(Price::from("1.251")),
                                "reduce" => bad.reduce_only = !closing,
                                _ => unreachable!(),
                            }
                            assert!(check(&bad, route.position_id).is_err(), "{change}");
                        }
                    }
                }
            }
        }
        assert_eq!(rows.len(), matched);
        assert_eq!(std::fs::read(path).unwrap(), before);
    }
}

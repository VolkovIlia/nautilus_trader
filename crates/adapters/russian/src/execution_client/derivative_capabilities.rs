//! Account observations for configured contract routes, without execution or journal access.

use nautilus_model::enums::{OrderType, TimeInForce};
use serde::Serialize;

use super::*;
use crate::{
    class_recovery::ClassScope,
    orders::OrderInstruction,
    production_risk::ProductionDerivativeRisk,
    provider::{InstrumentCapabilities, OrderCapability, OrderConstraint},
    tbank::{Environment, TBankClient},
};

/// A configured route and the independent broker observations relevant to that route.
#[derive(Clone, Debug, Serialize)]
pub struct DerivativeRouteCheck<R> {
    pub route: R,
    /// Per-order and directional position limits expressed in whole lots.
    /// This does not deduct existing positions or working orders.
    pub profile_lots: i64,
    /// Unpriced account capacity. A missing bucket is distinct from zero.
    pub reported_lots: Option<i64>,
    pub constraints: Vec<OrderConstraint>,
}

/// One fresh account observation and all matching configured routes.
/// Empty constraints do not authorize an order or reserve trading capacity.
#[derive(Clone, Debug, Serialize)]
pub struct DerivativeOrderCapabilities<R> {
    pub observation: InstrumentCapabilities,
    pub checks: Vec<DerivativeRouteCheck<R>>,
}

struct Intent {
    instrument_id: InstrumentId,
    side: OrderSide,
    tif: TimeInForce,
    reduce_only: bool,
}

impl From<&SandboxDerivativeOrderRoute> for Intent {
    fn from(route: &SandboxDerivativeOrderRoute) -> Self {
        Self {
            instrument_id: route.instrument_id,
            side: route.side,
            tif: route.time_in_force,
            reduce_only: route.reduce_only,
        }
    }
}

impl From<&DerivativeOrderRoute> for Intent {
    fn from(route: &DerivativeOrderRoute) -> Self {
        Self {
            instrument_id: route.instrument_id,
            side: route.side,
            tif: route.time_in_force,
            reduce_only: route.position_id.is_some(),
        }
    }
}

fn check_route<R>(
    route: R,
    intent: &Intent,
    buckets: &[OrderCapability],
    short_enabled: Option<bool>,
    risk: &ProductionDerivativeRisk,
    item: &VerifiedInstrument,
) -> anyhow::Result<DerivativeRouteCheck<R>> {
    let id = intent.instrument_id;
    let funding = item.manifest.family.derivative_funding()?;
    let instruction = OrderInstruction::from_native(OrderType::Limit, intent.tif)?;
    let bucket = buckets
        .iter()
        .find(|row| {
            row.instruction == instruction && row.side == intent.side && row.funding == funding
        })
        .context("missing derivative capacity bucket")?;
    let mut constraints = bucket.constraints.clone();
    let opens_short = intent.side == OrderSide::Sell && !intent.reduce_only;
    if opens_short && short_enabled != Some(true) {
        constraints.push(OrderConstraint::ShortPermission);
    }
    let limits = risk
        .profile
        .limits
        .get(&id)
        .context("missing derivative limits")?;
    let directional = if opens_short || intent.side == OrderSide::Buy && intent.reduce_only {
        *risk
            .max_short_units
            .get(&id)
            .context("missing short limit")?
    } else {
        limits.max_position_units
    };
    let profile_lots = directional
        .min(limits.max_order_units)
        .checked_div(i64::from(item.manifest.mapping.lot_size))
        .filter(|lots| *lots > 0)
        .context("invalid derivative route limit")?;
    Ok(DerivativeRouteCheck {
        route,
        profile_lots,
        reported_lots: bucket.reported_lots,
        constraints,
    })
}

async fn observe<R: Clone>(
    config: &TBankReconciliationConfig,
    scope: ClassScope,
    environment: Environment,
    risk: &ProductionDerivativeRisk,
    routes: Vec<R>,
    ids: &[InstrumentId],
) -> anyhow::Result<Vec<DerivativeOrderCapabilities<R>>>
where
    for<'a> Intent: From<&'a R>,
{
    let account = &config.broker_account;
    let account_id = environment.account_id(account)?;
    anyhow::ensure!(
        !ids.is_empty()
            && ids.iter().all(|id| routes
                .iter()
                .any(|row| Intent::from(row).instrument_id == *id)),
        "expected configured derivative routes for every requested instrument"
    );
    risk.validate(
        account,
        risk.profile.strategy_id,
        scope.instruments(),
        get_atomic_clock_realtime().get_time_ns(),
    )?;
    let provider = scope.derivative_provider()?;
    let client = TBankClient::new(environment, config.token.clone(), config.timeout_secs)?;
    let reports = client
        .batched_instrument_capabilities(&provider, ids, account, scope.max_age_ns)
        .await?;
    reports
        .into_iter()
        .map(|observation| {
            let id = observation.instrument_id;
            let item = scope.listing(id)?;
            risk.profile.check_day(observation.started_at)?;
            risk.profile.check_day(observation.received_at)?;
            anyhow::ensure!(
                observation.environment == environment
                    && observation.account_id == account_id
                    && observation.uid == item.manifest.mapping.uid
                    && observation.board == item.manifest.class_code
                    && observation.terms_id == item.terms_id
                    && observation.lot_size == item.manifest.mapping.lot_size
                    && observation.reference_at >= item.observed_at,
                "derivative observation differs from configured listing or account"
            );
            let mut checks = Vec::new();

            for route in &routes {
                let intent = Intent::from(route);
                if intent.instrument_id == id {
                    checks.push(check_route(
                        route.clone(),
                        &intent,
                        &observation.order_checks,
                        observation.short_enabled,
                        risk,
                        item,
                    )?);
                }
            }
            Ok(DerivativeOrderCapabilities {
                observation,
                checks,
            })
        })
        .collect()
}

impl TBankSandboxOrderConfig {
    /// Read current sandbox checks for distinct profiled contracts under one deadline.
    ///
    /// # Errors
    /// Returns an error if routes are missing, the profile is stale, terms conflict or a broker read fails.
    pub async fn derivative_order_capabilities(
        &self,
        instrument_ids: &[InstrumentId],
    ) -> anyhow::Result<Vec<DerivativeOrderCapabilities<SandboxDerivativeOrderRoute>>> {
        let risk = self
            .derivative_risk
            .as_ref()
            .context("missing sandbox derivative profile")?;
        let config = &self.base.reconciliation;
        let scope = ClassScope::configured(config, &self.base.terms, self.base.max_age_ns)?;
        observe(
            config,
            scope,
            Environment::Sandbox,
            risk,
            self.derivative_order_routes()?,
            instrument_ids,
        )
        .await
    }
}

impl ContractPolicy {
    pub(crate) async fn capabilities(
        self,
        config: &TBankProductionExecutionConfig,
        risk: &ProductionDerivativeRisk,
        instrument_ids: &[InstrumentId],
    ) -> anyhow::Result<Vec<DerivativeOrderCapabilities<DerivativeOrderRoute>>> {
        observe(
            &config.reconciliation,
            config.derivative_scope()?,
            Environment::Production,
            risk,
            self.routes(config, risk)?,
            instrument_ids,
        )
        .await
    }
}

impl TBankProductionExecutionFactory {
    /// Read current production checks for distinct profiled contracts under one deadline.
    /// This only reads account access, instrument details, lot limits and trading status.
    ///
    /// # Errors
    /// Returns an error if routes are missing, the profile is stale, terms conflict or a broker read fails.
    pub async fn derivative_order_capabilities(
        config: &dyn ClientConfig,
        instrument_ids: &[InstrumentId],
    ) -> anyhow::Result<Vec<DerivativeOrderCapabilities<DerivativeOrderRoute>>> {
        let policy = config
            .as_any()
            .downcast_ref::<ContractOrderConfig>()
            .context("missing production derivative policy")?;
        policy
            .policy
            .capabilities(&policy.execution, &policy.risk, instrument_ids)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{production_cash::OrderFunding, production_risk::tests::setup};

    #[rstest::rstest]
    fn derivative_capabilities_keep_directional_limits_and_permissions_separate(
        #[values(true, false)] future: bool,
        #[values(None, Some(false), Some(true))] short_enabled: Option<bool>,
    ) {
        let (mut item, _) = crate::orders::tests::fixture();
        item.manifest.family = if future {
            InstrumentFamily::Future
        } else {
            InstrumentFamily::Option
        };
        let id = item.manifest.mapping.instrument;
        let (profile, _, _) = setup();
        let risk = ProductionDerivativeRisk {
            profile,
            max_short_units: if future {
                HashMap::from([(id, 10)])
            } else {
                HashMap::new()
            },
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 0,
        };
        let bucket = |side, funding, lots| OrderCapability {
            instruction: OrderInstruction::LimitIoc,
            side,
            funding,
            reported_lots: lots,
            constraints: if lots.is_some() {
                vec![OrderConstraint::ExchangePermission]
            } else {
                vec![OrderConstraint::MissingLotLimit]
            },
        };
        let buckets = [
            bucket(OrderSide::Buy, OrderFunding::Margin, Some(13)),
            bucket(OrderSide::Sell, OrderFunding::Margin, Some(7)),
            bucket(OrderSide::Buy, OrderFunding::OwnFunds, Some(3)),
            bucket(OrderSide::Sell, OrderFunding::OwnFunds, None),
        ];

        for (side, reducing, short, expected) in [
            (
                OrderSide::Buy,
                false,
                false,
                if future { Some(13) } else { Some(3) },
            ),
            (OrderSide::Sell, true, false, future.then_some(7)),
            (OrderSide::Sell, false, true, Some(7)),
            (OrderSide::Buy, true, true, Some(13)),
        ] {
            let intent = Intent {
                instrument_id: id,
                side,
                tif: TimeInForce::Ioc,
                reduce_only: reducing,
            };
            let check = check_route((), &intent, &buckets, short_enabled, &risk, &item);
            if short && !future {
                assert!(check.is_err());
                continue;
            }

            let result = check.unwrap();
            assert_eq!(result.profile_lots, if short { 1 } else { 2 });
            assert_eq!(result.reported_lots, expected);
            let mut denied = if expected.is_some() {
                vec![OrderConstraint::ExchangePermission]
            } else {
                vec![OrderConstraint::MissingLotLimit]
            };

            if short && !reducing && short_enabled != Some(true) {
                denied.push(OrderConstraint::ShortPermission);
            }
            assert_eq!(result.constraints, denied);
            assert!(check_route((), &intent, &[], short_enabled, &risk, &item).is_err());
        }
    }
}

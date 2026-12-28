//! Replay verified broker cuts through LiveNode without an HTTP connection.

use std::path::Path;

use nautilus_common::{
    cache::{
        CacheConfig,
        database::{CacheDatabaseAdapter, CacheDatabaseFactory},
    },
    enums::Environment as NodeEnvironment,
    factories::{ClientConfig, ExecutionClientFactory},
};
use nautilus_infrastructure::sql::cache::PostgresCacheConfig;
use nautilus_live::{config::LiveExecutionEngineConfig, node::LiveNode};

use super::*;
use crate::execution_client::{
    TBankProductionExecutionConfig, TBankProductionExecutionFactory, TBankReconciliationConfig,
};

#[derive(Debug)]
struct ReplayFactory {
    state: AccountState,
    status: ExecutionMassStatus,
    prior: Prior,
    paired: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Prior {
    Initialized,
    Partial,
    Settled,
    ExitInitialized,
    ExitDenied,
    GroupSaleInitialized,
    GroupSaleSettled,
    TriggerReleased,
    TriggerSettled,
    EntryInitialized,
    SaleInitialized,
    SaleReleased,
    ReentryInitialized,
    LongSettled,
}

impl ExecutionClientFactory for ReplayFactory {
    fn name(&self) -> &str {
        TBankProductionExecutionFactory.name()
    }
    fn config_type(&self) -> &str {
        TBankProductionExecutionFactory.config_type()
    }
    fn requires_live_risk_checks(&self) -> bool {
        true
    }
    fn requires_order_retention_on_command_timeout(&self) -> bool {
        true
    }

    fn create(
        &self,
        trader: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let adapter =
            TBankProductionExecutionFactory.create(trader, name, config, cache.clone(), clock)?;
        Ok(Box::new(ReplayClient {
            adapter,
            cache,
            prior: self.prior,
            paired: self.paired,
            state: self.state.clone(),
            status: self.status.clone(),
            connected: false,
        }))
    }
}

struct ReplayClient {
    adapter: Box<dyn ExecutionClient>,
    cache: CacheView,
    prior: Prior,
    paired: bool,
    state: AccountState,
    status: ExecutionMassStatus,
    connected: bool,
}

#[async_trait(?Send)]
impl ExecutionClient for ReplayClient {
    fn client_id(&self) -> ClientId {
        self.adapter.client_id()
    }
    fn account_id(&self) -> AccountId {
        self.adapter.account_id()
    }
    fn venue(&self) -> Venue {
        self.adapter.venue()
    }
    fn oms_type(&self) -> OmsType {
        self.adapter.oms_type()
    }
    fn get_account(&self) -> Option<AccountAny> {
        self.adapter.get_account()
    }
    fn is_connected(&self) -> bool {
        self.connected
    }
    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    async fn connect(&mut self) -> anyhow::Result<()> {
        // Inspect the database projection before the node sees any broker
        // response. A fresh replay alone could mask lost persistent state.
        let cache = self.cache.try_borrow()?;
        let facts = cache.load_execution_fact_deltas()?;

        let (count, pending) = match self.prior {
            Prior::Initialized => (0, 0),
            Prior::Partial => (4, 2),
            Prior::Settled
            | Prior::ExitInitialized
            | Prior::ExitDenied
            | Prior::GroupSaleInitialized => (5, 0),
            Prior::GroupSaleSettled => (7, 0),
            Prior::ReentryInitialized => {
                assert!(self.adapter.requires_netting_reduction_target());
                assert_eq!(facts.len(), 4);

                for report in self.status.order_reports().values() {
                    let id = report.client_order_id.unwrap();
                    let order = cache.try_order_owned(&id)?;
                    assert_eq!(cache.client_id(&id), Some(&self.client_id()));
                    if id == ClientOrderId::from("REOPEN") {
                        assert_eq!(order.status(), OrderStatus::Initialized);
                        assert!(cache.position_id(&id).is_none());
                        assert!(order.trade_ids().is_empty());
                    } else {
                        let target = nautilus_common::cache::netting_position_id(
                            order.instrument_id(),
                            order.strategy_id(),
                        );
                        assert_eq!(cache.position_id(&id), Some(&target));
                        let position = cache.position(&target).unwrap();
                        assert!(position.is_closed());
                        assert_eq!(position.events.len(), 4);
                        assert_eq!(order.status(), OrderStatus::Filled);
                        assert_eq!(order.trade_ids().len(), 2);
                    }
                }
                self.connected = true;
                return Ok(());
            }
            Prior::TriggerReleased | Prior::TriggerSettled => {
                assert_eq!(
                    self.adapter.requires_netting_reduction_target(),
                    self.paired
                );
                let reports = self.status.order_reports();
                assert_eq!(reports.len(), 1);
                let report = reports.values().next().unwrap();
                let id = report.client_order_id.unwrap();
                let order = cache.try_order_owned(&id)?;
                assert_eq!(cache.client_id(&id), Some(&self.client_id()));
                let event = self.adapter.retained_release_submission(report)?.unwrap();
                let [
                    OrderEventAny::Initialized(stop),
                    OrderEventAny::Initialized(limit),
                    OrderEventAny::Released(release),
                    tail @ ..,
                ] = order.events_ref()
                else {
                    panic!("lost conditional purchase history");
                };
                assert!(stop.emulation_trigger.is_some());
                assert_eq!(limit.trigger_instrument_id, Some(order.instrument_id()));
                assert_eq!(event.causation_id, Some(release.event_id));

                if self.prior == Prior::TriggerReleased {
                    assert!(facts.is_empty() && tail.is_empty());
                    assert!(cache.position_id(&id).is_none());
                    assert_eq!(order.status(), OrderStatus::Released);
                } else {
                    assert_eq!(tail.first(), Some(&OrderEventAny::Submitted(event)));
                    check_recovery(&cache, &self.state, &self.status);
                }
                self.connected = true;
                return Ok(());
            }
            Prior::EntryInitialized
            | Prior::SaleInitialized
            | Prior::SaleReleased
            | Prior::LongSettled => {
                assert!(self.adapter.requires_netting_reduction_target());

                if self.prior == Prior::LongSettled {
                    check_recovery(&cache, &self.state, &self.status);
                } else {
                    let selling =
                        matches!(self.prior, Prior::SaleInitialized | Prior::SaleReleased);
                    assert_eq!(facts.len(), if selling { 2 } else { 0 });

                    for report in self.status.order_reports().values() {
                        let id = report.client_order_id.unwrap();
                        let order = cache.try_order_owned(&id)?;
                        assert_eq!(cache.client_id(&id), Some(&self.client_id()));
                        if selling {
                            let target = nautilus_common::cache::netting_position_id(
                                order.instrument_id(),
                                order.strategy_id(),
                            );
                            assert_eq!(cache.position_id(&id), Some(&target));
                            let position = cache.position(&target).unwrap();
                            assert_eq!(position.signed_qty, Decimal::from(10));
                            assert_eq!(position.events.len(), 2);
                            if !order.is_reduce_only() {
                                assert_eq!(order.status(), OrderStatus::Filled);
                                assert_eq!(order.trade_ids().len(), 2);
                                continue;
                            }
                        } else {
                            assert!(cache.position_id(&id).is_none());
                        }

                        if self.prior == Prior::SaleReleased {
                            assert_eq!(order.status(), OrderStatus::Released);
                            let trigger = crate::orders::DerivativeRelease::capture(&order)?;
                            let submitted =
                                self.adapter.retained_release_submission(report)?.unwrap();
                            assert_eq!(submitted.causation_id, Some(trigger.release.event_id));
                            assert!(trigger.original.reduce_only && trigger.limit.reduce_only);
                        } else {
                            assert_eq!(order.status(), OrderStatus::Initialized);
                        }
                        assert!(order.trade_ids().is_empty());
                    }
                }
                self.connected = true;
                return Ok(());
            }
        };
        assert_eq!(facts.len(), count);
        assert_eq!(
            facts
                .iter()
                .filter(|(_, row)| row.commission == FillCommission::Unknown)
                .count(),
            pending
        );

        let interrupted = cache.try_order_owned(&ClientOrderId::from("INTERRUPTED"))?;
        assert_eq!(
            interrupted.status(),
            if self.prior == Prior::Initialized {
                OrderStatus::Initialized
            } else {
                OrderStatus::Denied
            }
        );

        if matches!(self.prior, Prior::ExitInitialized | Prior::ExitDenied) {
            let id = ClientOrderId::from("INTERRUPTED-EXIT");
            let exit = cache.try_order_owned(&id)?;
            let target = nautilus_common::cache::netting_position_id(
                exit.instrument_id(),
                exit.strategy_id(),
            );
            assert_eq!(cache.position_id(&id), Some(&target));
            assert_eq!(
                exit.status(),
                if self.prior == Prior::ExitInitialized {
                    OrderStatus::Initialized
                } else {
                    OrderStatus::Denied
                }
            );
            assert!(exit.is_reduce_only());
            assert!(cache.position(&target).unwrap().is_open());
        }

        for report in self.status.order_reports().values() {
            let id = report.client_order_id.unwrap();
            let order = cache.order(&id).unwrap();
            assert_eq!(cache.client_id(&id), Some(&self.client_id()));

            if self.prior == Prior::GroupSaleInitialized && order.is_reduce_only() {
                let target = nautilus_common::cache::netting_position_id(
                    order.instrument_id(),
                    order.strategy_id(),
                );
                assert_eq!(order.status(), OrderStatus::Initialized);
                assert_eq!(cache.position_id(&id), Some(&target));
                assert!(cache.position(&target).unwrap().is_open());
            } else if self.prior == Prior::Initialized {
                assert_eq!(order.status(), OrderStatus::Initialized);
                assert!(cache.position_id(&id).is_none());
            } else {
                let target = order.position_id().unwrap();
                assert_eq!(cache.position_id(&id), Some(&target));
                let position = cache.position(&target).unwrap();
                let mut seen = 0;

                for (client, fact) in &facts {
                    if fact.client_order_id == Some(id) {
                        assert_eq!(*client, self.client_id());
                        assert!(position.events.iter().any(
                            |fill| fill.client_order_id == id && fill.trade_id == fact.trade_id
                        ));
                        seen += 1;
                    }
                }
                assert!(seen > 0);
                assert_eq!(order.trade_ids().len(), seen);
            }
        }
        self.connected = true;
        Ok(())
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        Ok(())
    }
    fn generate_account_state(
        &self,
        _: Vec<AccountBalance>,
        _: Vec<MarginBalance>,
        _: bool,
        _: UnixNanos,
        _: Option<Params>,
    ) -> anyhow::Result<()> {
        anyhow::bail!("unexpected account generation")
    }
    fn requires_netting_reduction_target(&self) -> bool {
        self.adapter.requires_netting_reduction_target()
    }
    fn requires_authoritative_fills(&self) -> bool {
        self.adapter.requires_authoritative_fills()
    }
    fn requires_durable_execution_facts(&self) -> bool {
        self.adapter.requires_durable_execution_facts()
    }
    fn retain_unresolved_submissions(&self) -> bool {
        self.adapter.retain_unresolved_submissions()
    }
    fn supports_deferred_futures_fill(&self, instrument: InstrumentId) -> bool {
        self.adapter.supports_deferred_futures_fill(instrument)
    }
    fn supports_deferred_margin_option_fill(&self, instrument: InstrumentId) -> bool {
        self.adapter
            .supports_deferred_margin_option_fill(instrument)
    }
    fn retained_undispatched_orders(&self) -> anyhow::Result<Vec<(ClientOrderId, UUID4)>> {
        self.adapter.retained_undispatched_orders()
    }
    fn retained_release_submission(
        &self,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        self.adapter.retained_release_submission(report)
    }
    fn retained_direct_submission(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        self.adapter.retained_direct_submission(order, report)
    }
    fn retained_original_acceptance(
        &self,
        order: &OrderAny,
        report: &OrderStatusReport,
    ) -> anyhow::Result<Option<OrderAccepted>> {
        self.adapter.retained_original_acceptance(order, report)
    }
    async fn generate_retained_execution_recovery(
        &self,
    ) -> anyhow::Result<Option<RetainedExecutionRecovery>> {
        Ok(Some(RetainedExecutionRecovery {
            orders: Some(self.status.order_reports().into_values().collect()),
            facts: self.status.execution_facts().to_vec(),
            option_deliveries: Vec::new(),
        }))
    }
    async fn generate_startup_cash_state(&self) -> anyhow::Result<Option<AccountState>> {
        Ok(Some(self.state.clone()))
    }
    async fn generate_recovered_mass_status(
        &self,
        _: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        Ok(Some(self.status.clone()))
    }
}

// Each broker cut uses a fresh journal copy. Recreate the same receipt
// beside the three dispatched contracts in both copies.
fn interrupted_purchase(
    config: &TBankProductionExecutionConfig,
    client: ClientId,
    first: &OrderAny,
) -> OrderAny {
    use nautilus_model::{
        enums::{OrderType, TimeInForce},
        orders::OrderTestBuilder,
        types::{Price, Quantity},
    };

    use crate::order_journal::OrderJournal;

    let order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(first.trader_id())
        .strategy_id(first.strategy_id())
        .client_order_id(ClientOrderId::from("INTERRUPTED"))
        .instrument_id(config.instrument)
        .init_id(UUID4::from("e1613166-edfe-4ee2-94f1-0dd787aed161"))
        .side(OrderSide::Buy)
        .time_in_force(TimeInForce::Day)
        .quantity(Quantity::from(10))
        .price(Price::from("1.25"))
        .ts_init(first.init_event().ts_init)
        .build();
    let command = SubmitOrder::from_order(
        &order,
        order.trader_id(),
        Some(client),
        None,
        UUID4::from("63460a15-b64c-4c12-972c-d5d1e4cfc69c"),
        order.ts_last(),
    );
    let mut cache = Cache::default();
    cache
        .add_order(order.clone(), None, Some(client), false)
        .unwrap();
    let journal = OrderJournal::reopen_scoped(
        &config.reconciliation.journal_path,
        "account",
        Some(config.instrument),
    )
    .unwrap();
    journal
        .retain_admission(
            &cache,
            client,
            &command,
            &config.reconciliation.instruments[0],
        )
        .unwrap();
    order
}

pub(crate) fn restart(
    path: &Path,
    scope: &ClassScope,
    original: &Cache,
    state: AccountState,
    status: ExecutionMassStatus,
) {
    restart_cuts(path, scope, original, state, status, None);
}

// Replay a settled opening, then restore its targeted sale in the same database.
// Check the previous persisted position before each new broker cut is applied.
pub(crate) fn restart_long_only(
    path: &Path,
    scope: &ClassScope,
    original: &Cache,
    state: AccountState,
    status: ExecutionMassStatus,
    risk: &crate::production_risk::ProductionDerivativeRisk,
) {
    restart_cuts(path, scope, original, state, status, Some(risk));
}

fn restart_cuts(
    path: &Path,
    scope: &ClassScope,
    original: &Cache,
    state: AccountState,
    status: ExecutionMassStatus,
    risk: Option<&crate::production_risk::ProductionDerivativeRisk>,
) {
    assert_eq!(
        std::env::var("POSTGRES_DATABASE").as_deref(),
        Ok("nautilus_moex_test")
    );
    assert_eq!(std::env::var("POSTGRES_HOST").as_deref(), Ok("127.0.0.1"));
    let copy = path.with_file_name("live.jsonl");
    std::fs::copy(path, &copy).unwrap();
    let config = TBankProductionExecutionConfig {
        reconciliation: TBankReconciliationConfig {
            broker_account: "account".into(),
            token: "fixture".into(),
            journal_path: copy,
            timeout_secs: 1,
            max_operation_pages: 1,
            instruments: scope.instruments().to_vec(),
        },
        instrument: scope.instrument(),
        terms: scope.book.ordered_versions(),
        max_age_ns: 30_000_000_000,
        additional_instruments: scope.instruments()[1..]
            .iter()
            .map(|item| item.manifest.mapping.instrument)
            .collect(),
    };
    let retained = crate::order_journal::OrderJournal::reopen_scoped(
        &config.reconciliation.journal_path,
        "account",
        Some(config.instrument),
    )
    .unwrap();
    let paired = retained.has_protective_exit();
    let day_group = retained.day_group().cloned();
    drop(retained);
    let mut orders: Vec<_> = status
        .order_reports()
        .values()
        .map(|row| {
            original
                .try_order_owned(&row.client_order_id.unwrap())
                .unwrap()
        })
        .collect();
    let attempts: &[Prior] = if risk.is_some() {
        assert_eq!(scope.instruments().len(), 1);
        orders.sort_by_key(|order| {
            (
                order.client_order_id() == ClientOrderId::from("REOPEN"),
                order.is_reduce_only(),
            )
        });

        match orders.as_slice() {
            [entry] if entry.status() == OrderStatus::Released => &[
                Prior::TriggerReleased,
                Prior::TriggerSettled,
                Prior::TriggerSettled,
            ],
            [entry] if !entry.is_reduce_only() => &[
                Prior::EntryInitialized,
                Prior::LongSettled,
                Prior::LongSettled,
            ],
            [entry, exit]
                if !entry.is_reduce_only()
                    && exit.is_reduce_only()
                    && exit.status() == OrderStatus::Released =>
            {
                &[Prior::SaleReleased, Prior::LongSettled, Prior::LongSettled]
            }
            [entry, exit] if !entry.is_reduce_only() && exit.is_reduce_only() => &[
                Prior::SaleInitialized,
                Prior::LongSettled,
                Prior::LongSettled,
            ],
            [entry, exit, next]
                if !entry.is_reduce_only() && exit.is_reduce_only() && !next.is_reduce_only() =>
            {
                &[
                    Prior::ReentryInitialized,
                    Prior::LongSettled,
                    Prior::LongSettled,
                ]
            }
            _ => panic!("expected a purchase and an optional targeted sale"),
        }
    } else if orders.iter().any(|order| order.is_reduce_only()) {
        assert!(day_group.as_ref().unwrap().reductions);
        assert_eq!(orders.len(), 4);
        assert_eq!(
            orders.iter().filter(|order| order.is_reduce_only()).count(),
            1
        );
        &[Prior::GroupSaleInitialized, Prior::GroupSaleSettled]
    } else {
        orders.sort_by_key(|order| order.client_order_id());
        orders.push(interrupted_purchase(&config, status.client_id, &orders[0]));
        assert_eq!(orders.len(), 4);
        assert_eq!(scope.instruments().len(), 2);

        if status
            .execution_facts()
            .iter()
            .any(|row| row.commission == FillCommission::Unknown)
        {
            &[Prior::Initialized, Prior::Partial]
        } else {
            &[
                Prior::Partial,
                Prior::Settled,
                Prior::ExitInitialized,
                Prior::ExitDenied,
            ]
        }
    };

    // A new owner thread also gives each node a fresh message bus and clock.
    for &prior in attempts {
        let config = config.clone();
        let state = state.clone();
        let status = status.clone();
        let orders = orders.clone();
        let risk = risk.cloned();
        let group = day_group.clone();
        std::thread::spawn(move || {
            let policy = if let Some(group) = group {
                assert_eq!(group.max_orders, 3);
                assert!(risk.is_none());
                Some(
                    if group.reductions {
                        config
                            .clone()
                            .with_derivative_day_long_only(group.risk, group.max_orders)
                    } else {
                        config
                            .clone()
                            .with_derivative_day_orders(group.risk, group.max_orders)
                    }
                    .unwrap(),
                )
            } else {
                risk.map(|risk| {
                    if paired {
                        config
                            .clone()
                            .with_derivative_trigger_long_only(risk)
                            .unwrap()
                    } else if matches!(prior, Prior::TriggerReleased | Prior::TriggerSettled) {
                        config
                            .clone()
                            .with_derivative_trigger_purchase(risk)
                            .unwrap()
                    } else if orders.len() == 2 && orders[1].status() == OrderStatus::Released {
                        config.clone().with_derivative_trigger_exit(risk).unwrap()
                    } else if orders.len() == 3 {
                        config.clone().with_derivative_cycles(risk, 2).unwrap()
                    } else {
                        config.clone().with_derivative_long_only(risk).unwrap()
                    }
                })
            };
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(run_node(
                    config, orders, state, status, prior, policy, paired,
                ));
        })
        .join()
        .unwrap();
    }
}

async fn run_node(
    config: TBankProductionExecutionConfig,
    orders: Vec<OrderAny>,
    state: AccountState,
    status: ExecutionMassStatus,
    prior: Prior,
    policy: Option<Box<dyn ClientConfig>>,
    paired: bool,
) {
    let trader = orders[0].trader_id();
    let db = PostgresCacheConfig::default();

    if matches!(
        prior,
        Prior::Initialized | Prior::EntryInitialized | Prior::TriggerReleased
    ) {
        seed_cache(&db, &config, &orders, &state, status.client_id).await;
    } else if prior == Prior::ReentryInitialized {
        let next = &orders[2];
        assert_eq!(next.client_order_id(), ClientOrderId::from("REOPEN"));
        let mut writer = db
            .create(trader, UUID4::new(), CacheConfig::default())
            .await
            .unwrap();
        writer.add_order(next, Some(status.client_id)).unwrap();
        let loaded = writer.load_full_recovery().await.unwrap();
        assert_eq!(loaded.cache.orders.len(), 3);
        writer.close().unwrap();
    } else if matches!(
        prior,
        Prior::SaleInitialized | Prior::SaleReleased | Prior::GroupSaleInitialized
    ) {
        let exit = orders.iter().find(|order| order.is_reduce_only()).unwrap();
        assert!(exit.is_reduce_only());
        let target =
            nautilus_common::cache::netting_position_id(exit.instrument_id(), exit.strategy_id());
        let mut writer = db
            .create(trader, UUID4::new(), CacheConfig::default())
            .await
            .unwrap();
        seed_order(writer.as_ref(), exit, status.client_id);
        writer
            .index_order_position(exit.client_order_id(), target)
            .unwrap();
        let loaded = writer.load_full_recovery().await.unwrap();
        assert_eq!(
            loaded.cache.orders.len(),
            if prior == Prior::GroupSaleInitialized {
                6
            } else {
                2
            }
        );
        writer.close().unwrap();
    } else if prior == Prior::ExitInitialized {
        seed_exit(&db, &config, &orders[0], status.client_id).await;
    }

    let mut node = LiveNode::builder(trader, NodeEnvironment::Live)
        .unwrap()
        .with_delay_post_stop_secs(0)
        .with_exec_engine_config(LiveExecutionEngineConfig {
            load_cache: true,
            reconciliation: true,
            ..Default::default()
        })
        .with_cache_database_factory(Box::new(db))
        .add_exec_client(
            Some(status.client_id.to_string()),
            Box::new(ReplayFactory {
                state: state.clone(),
                status: status.clone(),
                prior,
                paired,
            }),
            policy.unwrap_or_else(|| Box::new(config)),
        )
        .unwrap()
        .build()
        .unwrap();
    node.start().await.unwrap();
    if !matches!(
        prior,
        Prior::EntryInitialized
            | Prior::TriggerReleased
            | Prior::TriggerSettled
            | Prior::SaleInitialized
            | Prior::SaleReleased
            | Prior::ReentryInitialized
            | Prior::LongSettled
    ) {
        check_interrupted(&node.kernel().cache().borrow());
    }
    check_recovery(&node.kernel().cache().borrow(), &state, &status);
    if matches!(prior, Prior::ExitInitialized | Prior::ExitDenied) {
        let shared = node.kernel().cache();
        let cache = shared.borrow();
        let exit = cache
            .try_order_owned(&ClientOrderId::from("INTERRUPTED-EXIT"))
            .unwrap();
        let [
            OrderEventAny::Initialized(init),
            OrderEventAny::Denied(denied),
        ] = exit.events_ref()
        else {
            panic!("expected exactly one interrupted sale denial");
        };
        assert_eq!(denied.causation_id, Some(init.event_id));
        assert!(exit.venue_order_id().is_none());
        assert!(exit.filled_qty().is_zero());
    }
    node.stop().await.unwrap();
}

// Crash after writing the native receipt, before a broker intent exists.
// The position index must survive even though there is no fill for this exit.
async fn seed_exit(
    db: &PostgresCacheConfig,
    config: &TBankProductionExecutionConfig,
    first: &OrderAny,
    client: ClientId,
) {
    use nautilus_model::{
        enums::{OrderType, TimeInForce},
        orders::OrderTestBuilder,
        types::{Price, Quantity},
    };

    use crate::order_journal::OrderJournal;

    let order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(first.trader_id())
        .strategy_id(first.strategy_id())
        .client_order_id(ClientOrderId::from("INTERRUPTED-EXIT"))
        .instrument_id(config.instrument)
        .side(OrderSide::Sell)
        .time_in_force(TimeInForce::Ioc)
        .quantity(Quantity::from(5))
        .price(Price::from("1.25"))
        .reduce_only(true)
        .ts_init(clock())
        .build();
    let target =
        nautilus_common::cache::netting_position_id(config.instrument, order.strategy_id());
    let command = SubmitOrder::from_order(
        &order,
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
    let mut writer = db
        .create(first.trader_id(), UUID4::new(), CacheConfig::default())
        .await
        .unwrap();
    writer.add_order(&order, Some(client)).unwrap();
    writer
        .index_order_position(order.client_order_id(), target)
        .unwrap();
    let loaded = writer.load_full_recovery().await.unwrap();
    assert_eq!(loaded.cache.orders.len(), 5);
    writer.close().unwrap();
    let journal = OrderJournal::reopen_scoped(
        &config.reconciliation.journal_path,
        "account",
        Some(config.instrument),
    )
    .unwrap();
    journal
        .retain_admission(
            &cache,
            client,
            &command,
            &config.reconciliation.instruments[0],
        )
        .unwrap();
}

fn seed_order(writer: &dyn CacheDatabaseAdapter, order: &OrderAny, client: ClientId) {
    writer.add_order(order, Some(client)).unwrap();
    if order.status() == OrderStatus::Released {
        let trigger = crate::orders::DerivativeRelease::capture(order).unwrap();
        let OrderAny::Limit(mut limit) = OrderAny::try_from(trigger.limit).unwrap() else {
            panic!("expected released limit");
        };
        limit.prepend_events([OrderEventAny::Initialized(trigger.original)].into_iter());
        writer
            .add_order(&OrderAny::Limit(limit), Some(client))
            .unwrap();
        writer.update_order_from_state(order).unwrap();
    }
}

async fn seed_cache(
    db: &PostgresCacheConfig,
    config: &TBankProductionExecutionConfig,
    orders: &[OrderAny],
    state: &AccountState,
    client: ClientId,
) {
    let trader = orders[0].trader_id();
    let mut writer = db
        .create(trader, UUID4::new(), CacheConfig::default())
        .await
        .unwrap();
    assert!(
        writer
            .load_full_recovery()
            .await
            .unwrap()
            .cache
            .orders
            .is_empty()
    );
    writer.add_currency(&Currency::RUB()).unwrap();

    for item in &config.reconciliation.instruments {
        let id = item.manifest.mapping.instrument;
        let instrument = if item.manifest.family == InstrumentFamily::Future {
            InstrumentAny::FuturesContract(tests::replay_future(id))
        } else {
            InstrumentAny::OptionContract(tests::replay_option(id))
        };
        writer.add_instrument(&instrument).unwrap();
    }
    writer
        .add_account(&AccountAny::from(state.clone()))
        .unwrap();

    for order in orders {
        seed_order(writer.as_ref(), order, client);
    }
    let loaded = writer.load_full_recovery().await.unwrap();
    assert_eq!(loaded.cache.orders.len(), orders.len());
    assert_eq!(
        loaded.cache.instruments.len(),
        config.reconciliation.instruments.len()
    );
    writer.close().unwrap();
}

fn check_interrupted(cache: &Cache) {
    let interrupted = cache
        .try_order_owned(&ClientOrderId::from("INTERRUPTED"))
        .unwrap();
    assert_eq!(interrupted.status(), OrderStatus::Denied);
    let [
        OrderEventAny::Initialized(init),
        OrderEventAny::Denied(denied),
    ] = interrupted.events_ref()
    else {
        panic!("expected exactly one denial after restart");
    };
    assert_eq!(denied.causation_id, Some(init.event_id));
    assert!(interrupted.venue_order_id().is_none());
    assert!(interrupted.position_id().is_none());
}

fn check_recovery(cache: &Cache, state: &AccountState, status: &ExecutionMassStatus) {
    let saved = cache.load_execution_fact_deltas().unwrap();
    assert_eq!(saved.len(), status.execution_facts().len());
    for fact in status.execution_facts() {
        let mut matches = saved
            .iter()
            .filter(|(client, row)| *client == status.client_id && fact.same_execution(row));
        let (_, row) = matches.next().expect("missing stored execution");
        assert_eq!(row.commission, fact.commission);
        assert!(matches.next().is_none());
    }

    for report in status.order_reports().values() {
        let id = report.client_order_id.unwrap();
        let order = cache.order(&id).unwrap();
        assert_eq!(cache.client_id(&id), Some(&status.client_id));
        assert_eq!(order.status(), report.order_status);
        assert_eq!(order.filled_qty(), report.filled_qty);
        let target = order.position_id().unwrap();
        assert_eq!(cache.position_id(&id), Some(&target));
        assert!(
            cache
                .orders_for_position(&target)
                .iter()
                .any(|o| o.client_order_id() == id)
        );
        let position = cache.position(&target).unwrap();
        let facts: Vec<_> = status
            .execution_facts()
            .iter()
            .filter(|fact| fact.instrument_id == report.instrument_id)
            .collect();
        let closed = position.replay_closed_cycles().unwrap();
        if status
            .order_reports()
            .values()
            .any(|row| row.client_order_id == Some(ClientOrderId::from("REOPEN")))
        {
            assert_eq!(closed.len(), 1);
            assert_eq!(closed[0].events.len(), 4);
            assert!(closed[0].is_closed());
            assert_eq!(position.opening_order_id, ClientOrderId::from("REOPEN"));
            assert_eq!(position.events.len(), 1);
        } else {
            assert!(closed.is_empty());
        }
        let fills: Vec<_> = closed
            .iter()
            .flat_map(|cycle| &cycle.events)
            .chain(&position.events)
            .collect();
        assert_eq!(fills.len(), facts.len());
        assert_eq!(
            position.signed_qty,
            status.position_reports()[&report.instrument_id][0].signed_decimal_qty
        );

        let flat = position.signed_qty.is_zero();
        assert_eq!(position.is_closed(), flat);
        let open = cache.positions_open(
            None,
            Some(&report.instrument_id),
            None,
            Some(&state.account_id),
            None,
        );
        assert_eq!(open.len(), usize::from(!flat));

        for fact in facts {
            let fill = fills.iter().find(|f| f.trade_id == fact.trade_id).unwrap();
            assert_eq!(Some(fill.client_order_id), fact.client_order_id);
            assert_eq!(fill.last_qty, fact.last_qty);
            assert_eq!(fill.last_px, fact.last_px);
            assert_eq!(
                fill.commission,
                match fact.commission {
                    FillCommission::Final(fee) => Some(fee),
                    FillCommission::Unknown => None,
                    _ => panic!("unexpected commission estimate"),
                }
            );
        }
    }
    assert_eq!(
        cache.account(&state.account_id).unwrap().balances()[&Currency::RUB()],
        state.balances[0]
    );
}

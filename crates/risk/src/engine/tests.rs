// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use nautilus_common::{clock::VirtualClock, msgbus::stubs::get_typed_into_message_saving_handler};
use nautilus_core::UnixNanos;
use nautilus_model::{
    accounts::CashAccount, identifiers::ClientOrderId, instruments::stubs::audusd_sim,
    orders::OrderTestBuilder, types::money::MONEY_RAW_MAX,
};
use rstest::{fixture, rstest};
use rust_decimal_macros::dec;

use super::*;

#[fixture]
fn engine() -> RiskEngine {
    let cache = Rc::new(RefCell::new(Cache::default()));
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let portfolio = Portfolio::new(
        Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
        Rc::clone(&cache),
        None,
    );
    RiskEngine::new(RiskEngineConfig::default(), portfolio, clock, cache)
}

#[rstest]
#[case::increase("7 USD", "3 USD", "4 USD")]
#[case::reduction("3 USD", "7 USD", "0 USD")]
#[case::equal("7 USD", "7 USD", "0 USD")]
#[case::negative_previous("7 USD", "-3 USD", "7 USD")]
#[case::negative_current("-7 USD", "3 USD", "0 USD")]
#[case::both_negative("-7 USD", "-3 USD", "0 USD")]
fn test_risk_increase_clamps_credits(
    engine: RiskEngine,
    #[case] current: &str,
    #[case] previous: &str,
    #[case] expected: &str,
) {
    let order = OrderTestBuilder::new(OrderType::Market)
        .instrument_id(InstrumentId::from("AUD/USD.SIM"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("100"))
        .build();
    let (handler, saved) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
    msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);

    let increase = engine.check_risk_increase(
        RiskCheck::Submit,
        &order,
        Money::from(current),
        Money::from(previous),
    );

    assert_eq!(increase, Some(Money::from(expected)));
    assert!(saved.get_messages().is_empty());
}

#[rstest]
fn test_risk_increase_at_money_bounds(engine: RiskEngine) {
    let order = OrderTestBuilder::new(OrderType::Market)
        .instrument_id(InstrumentId::from("AUD/USD.SIM"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("100"))
        .build();
    let maximum = Money::from_raw(MONEY_RAW_MAX, Currency::USD());

    assert_eq!(
        engine.check_risk_increase(RiskCheck::Submit, &order, maximum, -maximum),
        Some(maximum)
    );
    assert_eq!(
        engine.check_risk_increase(RiskCheck::Submit, &order, -maximum, maximum),
        Some(Money::zero(Currency::USD()))
    );
}

#[rstest]
#[case::increase(false)]
#[case::cumulative(true)]
fn test_risk_arithmetic_rejects_incompatible_currency(
    engine: RiskEngine,
    #[case] cumulative: bool,
) {
    let order = OrderTestBuilder::new(OrderType::Market)
        .instrument_id(InstrumentId::from("AUD/USD.SIM"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("100"))
        .build();
    let (handler, saved) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
    msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);
    let initial = Money::from("3 USD");
    let mut total = Some(initial);
    let incoming = Money::from("7 GBP");

    let accepted = if cumulative {
        engine.accumulate_notional(RiskCheck::Submit, &order, &mut total, incoming)
    } else {
        engine
            .check_risk_increase(RiskCheck::Submit, &order, incoming, initial)
            .is_some()
    };

    let detail = if cumulative {
        "cumulative notional exceeds Money bounds or has incompatible currency or scale"
    } else {
        "amendment risk increase exceeds Money bounds or has incompatible currency"
    };

    let events = saved.get_messages();
    assert!(!accepted);
    assert_eq!(total, Some(initial));
    assert_eq!(events.len(), 1);

    let OrderEventAny::Denied(event) = &events[0] else {
        panic!("Expected OrderDenied")
    };

    assert_eq!(event.trader_id, order.trader_id());
    assert_eq!(event.strategy_id, order.strategy_id());
    assert_eq!(event.instrument_id, order.instrument_id());
    assert_eq!(event.ts_event, UnixNanos::default());
    assert_eq!(event.ts_init, UnixNanos::default());
    assert_eq!(events[0].client_order_id(), order.client_order_id());
    assert_eq!(
        events[0].message(),
        Some(Ustr::from(
            &OrderDeniedReason::NotionalCalculationFailed {
                detail: detail.to_string()
            }
            .to_string()
        ))
    );
}

#[rstest]
fn test_cash_sell_accumulation_rejects_overflow(engine: RiskEngine) {
    let order = OrderTestBuilder::new(OrderType::Market)
        .instrument_id(InstrumentId::from("AUD/USD.SIM"))
        .quantity(Quantity::from("100"))
        .side(OrderSide::Sell)
        .build();
    let (handler, saved) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
    msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);
    let maximum = Money::from_raw(MONEY_RAW_MAX, Currency::USD());
    let quantity = Quantity::from_decimal_dp(maximum.as_decimal() * dec!(0.75), 0).unwrap();
    let initial = Some(Money::from_quantity(quantity, Currency::USD()).unwrap());
    let mut total = initial;
    let account = CashAccount::default();

    let accepted = engine.check_cash_sell_balance(
        RiskCheck::Submit,
        &account,
        true,
        &order,
        quantity,
        Money::zero(Currency::USD()),
        &mut total,
    );

    let events = saved.get_messages();
    assert!(accepted.is_err());
    assert_eq!(total, initial);
    assert_eq!(events.len(), 1);

    let OrderEventAny::Denied(event) = &events[0] else {
        panic!("Expected OrderDenied")
    };

    assert_eq!(event.trader_id, order.trader_id());
    assert_eq!(event.strategy_id, order.strategy_id());
    assert_eq!(event.instrument_id, order.instrument_id());
    assert_eq!(event.ts_event, UnixNanos::default());
    assert_eq!(event.ts_init, UnixNanos::default());
    assert_eq!(events[0].client_order_id(), order.client_order_id());
    assert_eq!(
        events[0].message(),
        Some(Ustr::from(
            &OrderDeniedReason::NotionalCalculationFailed {
                detail:
                    "cumulative notional exceeds Money bounds or has incompatible currency or scale"
                        .to_string(),
            }
            .to_string()
        ))
    );
}

#[rstest]
fn test_submit_orders_reject_invalid_notional_limit(mut engine: RiskEngine) {
    let instrument = InstrumentAny::CurrencyPair(audusd_sim());
    engine.set_max_notional_per_order(instrument.id(), Decimal::MAX);

    let orders: Vec<_> = ["O-001", "O-002"]
        .into_iter()
        .map(|id| {
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(instrument.id())
                .client_order_id(ClientOrderId::from(id))
                .side(OrderSide::Buy)
                .quantity(Quantity::from("100"))
                .price(Price::from("1.00000"))
                .build()
        })
        .collect();

    let (handler, saved) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
    msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);

    let accepted = engine.check_orders_risk(&instrument, &orders, false, RiskCheck::Submit, None);

    let events = saved.get_messages();
    assert!(accepted.is_none());
    assert_eq!(events.len(), 2);

    for (event, order) in events.iter().zip(&orders) {
        let OrderEventAny::Denied(event) = event else {
            panic!("Expected OrderDenied")
        };

        assert_eq!(event.trader_id, order.trader_id());
        assert_eq!(event.strategy_id, order.strategy_id());
        assert_eq!(event.instrument_id, instrument.id());
        assert_eq!(event.client_order_id, order.client_order_id());
        assert_eq!(event.ts_event, UnixNanos::default());
        assert_eq!(event.ts_init, UnixNanos::default());
        assert_eq!(
            event.reason,
            Ustr::from(
                &OrderDeniedReason::InvalidMaxNotionalPerOrder {
                    instrument_id: instrument.id(),
                    value: Decimal::MAX,
                }
                .to_string()
            )
        );
    }
}

#[rstest]
#[case(TradingState::Active, TradingState::Reducing)]
#[case(TradingState::Halted, TradingState::Halted)]
fn test_dated_checkpoint_keeps_stricter_limits(
    mut engine: RiskEngine,
    #[case] initial: TradingState,
    #[case] expected: TradingState,
) {
    let stock = InstrumentId::from("STOCK.MOEX");
    let bond = InstrumentId::from("BOND.MOEX");
    engine.trading_state = TradingState::Reducing;
    engine.set_max_notional_per_order(stock, dec!(100));
    engine.set_max_notional_per_order(bond, dec!(50));
    assert!(engine.throttler_submit.try_reserve(2));
    assert!(engine.dated_checkpoint(1).is_err());
    let saved = engine.dated_checkpoint(2).unwrap();

    engine.reset();
    engine.trading_state = initial;
    engine.set_max_notional_per_order(stock, dec!(90));
    engine.set_max_notional_per_order(bond, dec!(60));
    let admitted = [UnixNanos::from(0_u64); 2];
    let mut invalid = saved.clone();
    invalid.max_order_submit = RateLimit::new(1, nautilus_core::DurationNanos::from_secs(1));
    assert!(
        engine
            .restore_dated_checkpoint(Some(&invalid), &admitted)
            .is_err()
    );
    assert!(
        engine
            .restore_dated_checkpoint(Some(&saved), &admitted[..1])
            .is_err()
    );
    assert_eq!(engine.trading_state(), initial);
    assert_eq!(engine.throttler_submit.sent_count(), 0);
    engine
        .restore_dated_checkpoint(Some(&saved), &admitted)
        .unwrap();
    assert_eq!(engine.trading_state(), expected);
    assert_eq!(engine.max_notional_per_order()[&stock], dec!(90));
    assert_eq!(engine.max_notional_per_order()[&bond], dec!(50));
    assert!(engine.throttler_submit.try_reserve(98));
    assert!(!engine.throttler_submit.try_reserve(1));
}

#[rstest]
fn test_mixed_modify_checkpoint_restores_both_budgets_atomically(mut engine: RiskEngine) {
    assert!(engine.throttler_submit.try_reserve(1));
    assert!(engine.throttler_modify.try_reserve(2));
    assert!(engine.dated_checkpoint(1).is_err());
    let saved = engine.dated_checkpoint_with_modifications(1, 2).unwrap();
    engine.reset();
    let submits = [UnixNanos::default()];
    let changes = [UnixNanos::default(); 2];
    let future = [UnixNanos::from(1); 2];
    assert!(
        engine
            .restore_dated_checkpoint(Some(&saved), &submits)
            .is_err()
    );
    assert!(
        engine
            .restore_dated_checkpoint_with_modifications(Some(&saved), &submits, &future)
            .is_err()
    );
    assert_eq!(engine.throttler_submit.sent_count(), 0);
    assert_eq!(engine.throttler_modify.sent_count(), 0);
    engine
        .restore_dated_checkpoint_with_modifications(Some(&saved), &submits, &changes)
        .unwrap();
    assert_eq!(engine.throttler_submit.sent_count(), 1);
    assert_eq!(engine.throttler_modify.sent_count(), 2);
    assert_eq!(
        engine.dated_checkpoint_with_modifications(1, 2).unwrap(),
        saved
    );
}

#[rstest]
#[case::same_scope("valid")]
#[case::foreign_client("client")]
#[case::different_timestamp("clock")]
#[case::duplicate_command("command")]
#[case::legacy_owner("legacy")]
fn test_mixed_batch_routing_is_exclusive(mut engine: RiskEngine, #[case] scenario: &str) {
    let instrument = InstrumentAny::CurrencyPair(audusd_sim());
    let id = instrument.id();
    engine
        .cache
        .borrow_mut()
        .add_instrument(instrument)
        .unwrap();
    let mut changes = Vec::new();

    for name in ["O-001", "O-002"] {
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .client_order_id(ClientOrderId::from(name))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("100"))
            .price(Price::from("1.00000"))
            .build();
        changes.push(ModifyOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            id,
            order.client_order_id(),
            None,
            Some(Quantity::from("200")),
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ));
        engine
            .cache
            .borrow_mut()
            .add_order(order, None, None, true)
            .unwrap();
    }

    match scenario {
        "client" => changes[1].client_id = Some(ClientId::from("OTHER")),
        "clock" => changes[1].ts_init = UnixNanos::from(1),
        "command" => changes[1].command_id = changes[0].command_id,
        _ => {}
    }
    let batch = BatchModifyOrders::new(
        changes[0].trader_id,
        None,
        changes[0].strategy_id,
        id,
        changes.clone(),
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );
    let (handler, saved) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
    msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);
    engine
        .register_mixed_submit_route(id, Rc::new(|_, _| unreachable!()))
        .unwrap();
    let routed = Rc::new(RefCell::new(Vec::new()));

    if scenario == "legacy" {
        engine
            .register_mixed_modify_route(id, Rc::new(|_, _| unreachable!()))
            .unwrap();
    } else {
        let received = Rc::clone(&routed);
        engine
            .register_mixed_modifications_route(
                id,
                Rc::new(move |_, commands| {
                    received.borrow_mut().push(commands.to_vec());
                    Ok(())
                }),
            )
            .unwrap();
    }
    engine.execute(TradingCommand::ModifyOrders(batch));
    let events = saved.get_messages();

    if scenario == "valid" {
        assert!(events.is_empty());
        assert_eq!(*routed.borrow(), vec![changes]);
    } else {
        assert!(routed.borrow().is_empty());
        assert_eq!(events.len(), changes.len());

        for (event, change) in events.iter().zip(changes) {
            let OrderEventAny::ModifyDenied(denied) = event else {
                panic!("expected modification denial");
            };
            assert_eq!(denied.client_order_id, change.client_order_id);
            assert_eq!(denied.causation_id, Some(change.command_id));
        }
    }
}

#[rstest]
#[case::independent("valid")]
#[case::separate_accounts("owner")]
#[case::unsupported_owner("legacy")]
#[case::changed_terms("quantity")]
#[case::wrong_list("identity")]
#[case::missing_list("missing")]
#[case::wrong_order("order")]
#[case::contingent("linked")]
fn test_mixed_list_checks_every_leg_before_dispatch(
    mut engine: RiskEngine,
    #[case] scenario: &str,
) {
    use nautilus_model::{
        identifiers::OrderListId, instruments::stubs::gbpusd_sim, orders::OrderList,
    };

    let routed = Rc::new(RefCell::new(Vec::new()));
    let received = Rc::clone(&routed);
    let route: MixedSubmissionsRoute = Rc::new(move |_, commands| {
        received.borrow_mut().push(commands.to_vec());
        Ok(())
    });
    let mut orders = Vec::new();

    for (name, pair) in [("O-001", audusd_sim()), ("O-002", gbpusd_sim())] {
        let id = pair.id();
        engine
            .cache
            .borrow_mut()
            .add_instrument(InstrumentAny::CurrencyPair(pair))
            .unwrap();

        if scenario == "legacy" {
            engine
                .register_mixed_submit_route(id, Rc::new(|_, _| unreachable!()))
                .unwrap();
        } else {
            let owner: MixedSubmissionsRoute = if scenario == "owner" && !orders.is_empty() {
                Rc::new(|_, _| unreachable!())
            } else {
                Rc::clone(&route)
            };
            engine.register_mixed_submissions_route(id, owner).unwrap();
        }
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .client_order_id(ClientOrderId::from(name))
            .order_list_id(OrderListId::from("LIST-1"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("100"))
            .price(Price::from("1.00000"))
            .build();
        engine
            .cache
            .borrow_mut()
            .add_order(order.clone(), None, None, true)
            .unwrap();
        orders.push(order);
    }
    let list = OrderList::from_orders(&orders, 1.into());

    if scenario != "missing" {
        engine
            .cache
            .borrow_mut()
            .add_order_list(list.clone())
            .unwrap();
    }
    let mut cmd = SubmitOrderList::new(
        orders[0].trader_id(),
        None,
        orders[0].strategy_id(),
        list,
        orders
            .iter()
            .map(|order| order.init_event().clone())
            .collect(),
        None,
        None,
        None,
        UUID4::new(),
        1.into(),
        None,
    );
    let parent = cmd.command_id;
    match scenario {
        "identity" => cmd.order_inits[1].order_list_id = Some(OrderListId::from("OTHER")),
        "quantity" => cmd.order_inits[1].quantity = Quantity::from(200),
        "order" => cmd.order_list.client_order_ids.reverse(),
        "linked" => cmd.order_inits[1].contingency_type = Some(ContingencyType::Oco),
        _ => {}
    }
    let (handler, saved) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
    msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);
    engine.execute(TradingCommand::SubmitOrderList(cmd));
    let events = saved.get_messages();
    let batches = routed.borrow();

    if scenario == "valid" {
        assert!(events.is_empty());
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].len(), 2);
        assert_ne!(batches[0][0].command_id, batches[0][1].command_id);
        for (command, order) in batches[0].iter().zip(orders) {
            assert_eq!(command.causation_id, Some(parent));
            assert_eq!(&command.order_init, order.init_event());
        }
    } else {
        assert!(batches.is_empty());
        assert_eq!(events.len(), 2);
        assert!(
            events
                .iter()
                .all(|event| matches!(event, OrderEventAny::Denied(_)))
        );
    }
}

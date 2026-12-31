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
#[case::odd_leaves("MOEX", 10, None, true, false)]
#[case::odd_leaves_resize("MOEX", 10, Some(60), true, false)]
#[case::valid_leaves("MOEX", 20, Some(60), true, true)]
#[case::no_leaves("MOEX", 20, Some(20), true, false)]
#[case::below_filled("MOEX", 30, Some(20), true, false)]
#[case::other_venue("NASDAQ", 10, Some(60), true, true)]
#[case::stale_price("MOEX", 20, Some(60), false, false)]
#[case::other_venue_retained("NASDAQ", 20, Some(60), false, true)]
fn moex_lot_change_rechecks_amendment(
    engine: RiskEngine,
    #[case] venue: &str,
    #[case] filled: u64,
    #[case] quantity: Option<u64>,
    #[case] amend_price: bool,
    #[case] allowed: bool,
) {
    use nautilus_model::{
        identifiers::VenueOrderId, instruments::stubs::equity_aapl,
        orders::stubs::TestOrderEventStubs,
    };

    let (handler, saved) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
    msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);
    let mut equity = equity_aapl();
    equity.id = InstrumentId::from(format!("TEST.{venue}").as_str());
    equity.lot_size = Some(Quantity::from(10));
    let account = AccountId::from("SIM-001");
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(equity.id)
        .side(OrderSide::Buy)
        .price(Price::from("100.01"))
        .quantity(Quantity::from(40))
        .build();
    order
        .apply(TestOrderEventStubs::submitted(&order, account))
        .unwrap();
    order
        .apply(TestOrderEventStubs::accepted(
            &order,
            account,
            VenueOrderId::from("V1"),
        ))
        .unwrap();
    order
        .apply(TestOrderEventStubs::filled(
            &order,
            &InstrumentAny::Equity(equity.clone()),
            None,
            None,
            Some(Price::from("100.01")),
            Some(Quantity::from(filled)),
            None,
            None,
            None,
            Some(account),
        ))
        .unwrap();
    equity.lot_size = Some(Quantity::from(20));
    equity.price_increment = Price::from("0.05");
    engine
        .cache
        .borrow_mut()
        .add_instrument(InstrumentAny::Equity(equity))
        .unwrap();
    engine
        .cache
        .borrow_mut()
        .add_order(order.clone(), None, None, false)
        .unwrap();
    let command = ModifyOrder::new(
        order.trader_id(),
        None,
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        order.venue_order_id(),
        quantity.map(Quantity::from),
        amend_price.then(|| Price::from("99.00")),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
        None,
    );
    assert_eq!(engine.validate_modify_order(&command), allowed);
    assert_eq!(saved.get_messages().is_empty(), allowed);
    assert_eq!(
        engine
            .cache
            .borrow()
            .order(&order.client_order_id())
            .unwrap()
            .leaves_qty(),
        Quantity::from(40 - filled)
    );
}

#[rstest]
#[case::moex("MOEX", "81.9050")]
#[case::other_venue("SIM", "81.9040")]
fn test_market_order_skips_off_grid_quote_and_trade(
    mut engine: RiskEngine,
    #[case] venue: &str,
    #[case] expected: &str,
) {
    use nautilus_model::{
        data::{Bar, BarType, QuoteTick, TradeTick},
        enums::AggressorSide,
        identifiers::{Symbol, TradeId},
        instruments::stubs::default_fx_ccy,
    };

    let mut pair = default_fx_ccy(Symbol::from("USD/RUB"), Some(Venue::from(venue)));
    pair.price_increment = Price::from("0.00250");
    let id = pair.id;
    let instrument = InstrumentAny::CurrencyPair(pair);
    let mut cache = engine.cache.borrow_mut();
    cache.add_instrument(instrument.clone()).unwrap();
    let invalid = Price::from("81.90400");
    let valid = Price::from("81.90500");
    let size = Quantity::from(1);
    cache
        .add_quote(QuoteTick::new(
            id,
            Price::from("81.90250"),
            invalid,
            size,
            size,
            1.into(),
            1.into(),
        ))
        .unwrap();
    cache
        .add_trade(TradeTick::new(
            id,
            invalid,
            size,
            AggressorSide::Buy,
            TradeId::from("T-GRID"),
            2.into(),
            2.into(),
        ))
        .unwrap();

    for (side, price) in [("ASK", invalid), ("LAST", valid)] {
        let bar_type = BarType::from(format!("{id}-1-MINUTE-{side}-EXTERNAL").as_str());
        cache
            .add_bar(Bar::new(
                bar_type,
                price,
                price,
                price,
                price,
                size,
                3.into(),
                3.into(),
            ))
            .unwrap();
    }
    drop(cache);

    if venue == "MOEX" {
        assert_eq!(engine.market_order_price(&instrument, OrderSide::Buy), None);
    }
    let clock = VirtualClock::new();
    clock.set_time(3.into());
    engine.clock = Rc::new(RefCell::new(clock));
    assert_eq!(
        engine.market_order_price(&instrument, OrderSide::Buy),
        Some(Price::from(expected))
    );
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
        RiskCheck::Submit(UUID4::new()),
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
        engine.check_risk_increase(RiskCheck::Submit(UUID4::new()), &order, maximum, -maximum),
        Some(maximum)
    );
    assert_eq!(
        engine.check_risk_increase(RiskCheck::Submit(UUID4::new()), &order, -maximum, maximum),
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

    let command_id = UUID4::new();
    let accepted = if cumulative {
        engine.accumulate_notional(RiskCheck::Submit(command_id), &order, &mut total, incoming)
    } else {
        engine
            .check_risk_increase(RiskCheck::Submit(command_id), &order, incoming, initial)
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
    assert_eq!(event.causation_id, Some(command_id));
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

    let command_id = UUID4::new();
    let accepted = engine.check_cash_sell_balance(
        RiskCheck::Submit(command_id),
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
    assert_eq!(event.causation_id, Some(command_id));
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

    let command_id = UUID4::new();
    let accepted = engine.check_orders_risk(
        &instrument,
        &orders,
        false,
        RiskCheck::Submit(command_id),
        None,
    );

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
        assert_eq!(event.causation_id, Some(command_id));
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

#[rstest]
#[case::short_future(OrderSide::Buy, false)]
#[case::long_future(OrderSide::Sell, false)]
#[case::long_option(OrderSide::Sell, true)]
fn moex_derivative_exits_reserve_capacity_until_cancel(
    mut engine: RiskEngine,
    #[case] side: OrderSide,
    #[case] option: bool,
    #[values(false, true)] owned_entry: bool,
) {
    use nautilus_model::{
        accounts::stubs::margin_account,
        enums::OmsType,
        events::{OrderPendingUpdate, account::stubs::margin_account_state},
        identifiers::{TradeId, VenueOrderId},
        instruments::stubs::{futures_contract_es, option_contract_appl},
        orders::stubs::TestOrderEventStubs,
        position::Position,
    };

    let id = InstrumentId::from("TEST-SPBFUT.MOEX");
    let instrument = if option {
        let mut contract = option_contract_appl();
        contract.id = id;
        InstrumentAny::OptionContract(contract)
    } else {
        let mut contract = futures_contract_es(None, None);
        contract.id = id;
        InstrumentAny::FuturesContract(contract)
    };
    let account = AccountAny::Margin(margin_account(margin_account_state()));
    let account_id = account.id();
    let make = |name: &str, side: OrderSide, qty: u64, exit: bool| {
        OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .client_order_id(ClientOrderId::from(name))
            .side(side)
            .quantity(Quantity::from(qty))
            .price(Price::from("100.00"))
            .reduce_only(exit)
            .build()
    };
    let entry = make(
        "ENTRY",
        if side == OrderSide::Sell {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        },
        3,
        false,
    );
    let target = nautilus_common::cache::netting_position_id(id, entry.strategy_id());
    let fill = TestOrderEventStubs::filled(
        &entry,
        &instrument,
        Some(TradeId::from("OPEN")),
        Some(target),
        entry.price(),
        Some(entry.quantity()),
        None,
        None,
        Some(1.into()),
        Some(account_id),
    );
    let client = ClientId::from("TBANK");
    let mut position = Position::new(&instrument, fill.into());
    let mut first = make("A", side, 2, true);
    let next = make("B", side, 2, true);
    let small = make("C", side, 1, true);
    {
        let mut cache = engine.cache.borrow_mut();
        cache.add_instrument(instrument.clone()).unwrap();
        cache.add_account(account).unwrap();
        for order in [&entry, &first, &next, &small] {
            cache
                .add_order(
                    order.clone(),
                    Some(target),
                    (owned_entry && order.client_order_id() == entry.client_order_id())
                        .then_some(client),
                    false,
                )
                .unwrap();
        }
        cache.add_position(&position, OmsType::Netting).unwrap();
    }
    let (handler, saved) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
    msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);
    let risk = |engine: &RiskEngine, orders: &[&OrderAny]| {
        engine.check_orders_risk_for_account(
            &instrument,
            orders,
            Some(account_id),
            None,
            false,
            RiskCheck::Submit(UUID4::new()),
        )
    };
    let untargeted = make("UNBOUND", side, 1, true);
    {
        let mut cache = engine.cache.borrow_mut();
        cache
            .add_order(untargeted.clone(), None, Some(client), false)
            .unwrap();
    }
    assert!(risk(&engine, &[&untargeted]).is_some());
    engine
        .cache
        .borrow_mut()
        .set_netting_reduction_required(client, true);
    assert!(
        engine
            .check_moex_derivative_exits(
                account_id,
                &[&untargeted],
                RiskCheck::Submit(UUID4::new())
            )
            .is_err()
    );
    engine
        .cache
        .borrow_mut()
        .mark_orders_dispatched([first.client_order_id()]);
    assert!(
        engine
            .check_moex_derivative_exits(account_id, &[&next], RiskCheck::Submit(UUID4::new()))
            .is_err()
    );
    engine
        .cache
        .borrow_mut()
        .clear_order_dispatch(&first.client_order_id());
    assert!(risk(&engine, &[&first, &small]).is_some());
    let reservations = risk(&engine, &[&first]).unwrap();
    engine.record_reservations(reservations);
    assert!(risk(&engine, &[&next]).is_none());
    assert_eq!(saved.get_messages().len(), 1);
    let venue = VenueOrderId::from("VENUE-A");

    for event in [
        TestOrderEventStubs::submitted(&first, account_id),
        TestOrderEventStubs::accepted(&first, account_id, venue),
    ] {
        first.apply(event.clone()).unwrap();
        engine.cache.borrow_mut().update_order(&event).unwrap();
        engine.release_reservations();
        assert!(risk(&engine, &[&small]).is_some());
        assert!(risk(&engine, &[&next]).is_none());
    }
    let enlarged = make("A", side, 3, true);
    let excessive = make("A", side, 4, true);
    let modify = RiskCheck::Modify(std::slice::from_ref(&first), &[]);
    engine
        .check_moex_derivative_exits(account_id, &[&enlarged], modify)
        .unwrap();
    assert!(
        engine
            .check_moex_derivative_exits(account_id, &[&excessive], modify)
            .is_err()
    );
    assert!(
        engine
            .check_moex_derivative_exits(
                AccountId::from("OTHER-001"),
                &[&small],
                RiskCheck::Submit(UUID4::new())
            )
            .is_err()
    );

    let partial = TestOrderEventStubs::filled(
        &first,
        &instrument,
        Some(TradeId::from("CLOSE")),
        Some(target),
        first.price(),
        Some(Quantity::from(1)),
        None,
        None,
        Some(2.into()),
        Some(account_id),
    );
    first.apply(partial.clone()).unwrap();
    engine.cache.borrow_mut().update_order(&partial).unwrap();
    position.apply(&partial.into());
    engine
        .cache
        .borrow_mut()
        .update_position(&position)
        .unwrap();
    assert!(risk(&engine, &[&small]).is_some());
    assert!(risk(&engine, &[&next]).is_none());

    let pending = OrderEventAny::PendingUpdate(OrderPendingUpdate::new(
        first.trader_id(),
        first.strategy_id(),
        id,
        first.client_order_id(),
        Some(account_id),
        UUID4::new(),
        3.into(),
        3.into(),
        false,
        Some(venue),
        None,
        None,
    ));
    first.apply(pending.clone()).unwrap();
    engine.cache.borrow_mut().update_order(&pending).unwrap();
    assert!(risk(&engine, &[&small]).is_none());
    engine
        .cache
        .borrow_mut()
        .update_order(&TestOrderEventStubs::canceled(
            &first,
            account_id,
            Some(venue),
        ))
        .unwrap();
    assert!(risk(&engine, &[&next]).is_some());
    assert!(risk(&engine, &[&next, &small]).is_none());

    // An explicit target must still belong to the registered execution route.
    let routed = make("ROUTED", side, 1, true);
    {
        let mut cache = engine.cache.borrow_mut();
        cache.add_client_account(client, account_id);
        cache
            .add_order(routed.clone(), Some(target), Some(client), false)
            .unwrap();
    }
    let admitted = || {
        engine
            .check_moex_derivative_exits(account_id, &[&routed], RiskCheck::Submit(UUID4::new()))
            .is_ok()
    };
    assert_eq!(admitted(), owned_entry);
    engine
        .cache
        .borrow_mut()
        .add_client_account(client, AccountId::from("OTHER-001"));
    assert!(!admitted());
    engine
        .cache
        .borrow_mut()
        .add_client_account(client, account_id);
    engine
        .cache
        .borrow_mut()
        .set_strategy_oms_type(routed.strategy_id(), OmsType::Hedging);
    assert!(!admitted());
    engine
        .cache
        .borrow_mut()
        .set_strategy_oms_type(routed.strategy_id(), OmsType::Netting);
    assert_eq!(admitted(), owned_entry);
}

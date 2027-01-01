// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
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

use nautilus_common::msgbus::ShareableMessageHandler;

use super::*;

#[rstest]
#[case::owned(false)]
#[case::borrowed(true)]
fn test_process_quote_tick(
    #[case] borrowed: bool,
    audusd_sim: CurrencyPair,
    data_engine: Rc<RefCell<DataEngine>>,
    data_client: DataClientAdapter,
) {
    let client_id = data_client.client_id;
    let venue = data_client.venue;
    data_engine.borrow_mut().register_client(data_client, None);

    let sub = SubscribeQuotes::new(
        audusd_sim.id,
        Some(client_id),
        venue,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );
    let cmd = DataCommand::Subscribe(SubscribeCommand::Quotes(sub));

    data_engine.borrow_mut().execute(cmd);

    let quote = QuoteTick::default();
    let (handler, saver) = get_typed_message_saving_handler::<QuoteTick>(None);
    let topic = switchboard::get_quotes_topic(quote.instrument_id);
    msgbus::subscribe_quotes(topic.into(), handler, None);

    let mut data_engine = data_engine.borrow_mut();
    dispatch_data(&mut data_engine, Data::Quote(quote), borrowed);
    let cache = &data_engine.cache().borrow();
    let messages = saver.get_messages();

    assert_eq!(cache.quote(&quote.instrument_id), Some(quote).as_ref());
    assert_eq!(messages.len(), 1);
    assert!(messages.contains(&quote));
}

#[rstest]
#[case::owned(false)]
#[case::borrowed(true)]
fn test_process_trade_tick(
    #[case] borrowed: bool,
    audusd_sim: CurrencyPair,
    data_engine: Rc<RefCell<DataEngine>>,
    data_client: DataClientAdapter,
) {
    let client_id = data_client.client_id;
    let venue = data_client.venue;
    data_engine.borrow_mut().register_client(data_client, None);

    let sub = SubscribeTrades::new(
        audusd_sim.id,
        Some(client_id),
        venue,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );
    let cmd = DataCommand::Subscribe(SubscribeCommand::Trades(sub));

    data_engine.borrow_mut().execute(cmd);

    let trade = TradeTick::default();
    let (handler, saver) = get_typed_message_saving_handler::<TradeTick>(None);
    let topic = switchboard::get_trades_topic(trade.instrument_id);
    msgbus::subscribe_trades(topic.into(), handler, None);

    let mut data_engine = data_engine.borrow_mut();
    dispatch_data(&mut data_engine, Data::Trade(trade), borrowed);
    let cache = &data_engine.cache().borrow();
    let messages = saver.get_messages();

    assert_eq!(cache.trade(&trade.instrument_id), Some(trade).as_ref());
    assert_eq!(messages.len(), 1);
    assert!(messages.contains(&trade));
}

#[rstest]
fn test_synthetic_quote_and_trade_commands_do_not_forward_to_client(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    client_id: ClientId,
    venue: Venue,
) {
    let _ = stub_msgbus;
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let cache: Rc<RefCell<Cache>> = Rc::new(RefCell::new(Cache::default()));
    let engine_clock = Rc::clone(&clock) as Rc<RefCell<dyn Clock>>;
    let mut data_engine = DataEngine::new(engine_clock, Rc::clone(&cache), None);
    let recorder: Rc<RefCell<Vec<DataCommand>>> = Rc::new(RefCell::new(Vec::new()));
    register_mock_client(
        clock,
        Rc::clone(&cache),
        client_id,
        venue,
        None,
        &recorder,
        &mut data_engine,
    );

    let (synthetic, _, _) = synthetic_index();
    let synthetic_id = synthetic.id;
    cache.borrow_mut().add_synthetic(synthetic).unwrap();

    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Quotes(
        SubscribeQuotes::new(
            synthetic_id,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));
    data_engine.execute(DataCommand::Subscribe(SubscribeCommand::Trades(
        SubscribeTrades::new(
            synthetic_id,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));
    let subscribed_quotes = data_engine.subscribed_synthetic_quotes();
    let subscribed_trades = data_engine.subscribed_synthetic_trades();

    data_engine.execute(DataCommand::Unsubscribe(UnsubscribeCommand::Quotes(
        UnsubscribeQuotes::new(
            synthetic_id,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));
    data_engine.execute(DataCommand::Unsubscribe(UnsubscribeCommand::Trades(
        UnsubscribeTrades::new(
            synthetic_id,
            Some(client_id),
            Some(venue),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ),
    )));

    assert!(subscribed_quotes.contains(&synthetic_id));
    assert!(subscribed_trades.contains(&synthetic_id));
    assert!(
        !data_engine
            .subscribed_synthetic_quotes()
            .contains(&synthetic_id)
    );
    assert!(
        !data_engine
            .subscribed_synthetic_trades()
            .contains(&synthetic_id)
    );
    assert!(recorder.borrow().is_empty());
}

#[rstest]
fn test_trim_to_bounds_trims_trades(audusd_sim: CurrencyPair) {
    let instrument_id = audusd_sim.id;

    let make_trade = |ts: u64, trade_id: &str| {
        TradeTick::new(
            instrument_id,
            Price::from("1.00000"),
            Quantity::from("1"),
            AggressorSide::Buy,
            TradeId::new(trade_id),
            UnixNanos::from(ts),
            UnixNanos::from(ts),
        )
    };

    let mut resp = DataResponse::Trades(TradesResponse::new(
        UUID4::new(),
        ClientId::test_default(),
        instrument_id,
        vec![
            make_trade(1_000, "t1"),
            make_trade(2_000, "t2"),
            make_trade(3_000, "t3"),
        ],
        Some(UnixNanos::from(2_000)),
        Some(UnixNanos::from(2_000)),
        UnixNanos::default(),
        None,
    ));

    resp.trim_to_bounds();

    let DataResponse::Trades(trades) = resp else {
        panic!("expected Trades variant");
    };

    let ts_inits: Vec<u64> = trades.data.iter().map(|t| t.ts_init.as_u64()).collect();
    assert_eq!(ts_inits, vec![2_000]);
}

fn moex_stream_engine(buffer_deltas: bool) -> (DataEngine, InstrumentId) {
    let cache = Rc::new(RefCell::new(Cache::default()));
    let mut contract = make_es_future("SiM8-SPBFUT.MOEX", "SiM8");
    contract.activation_ns = 10.into();
    contract.expiration_ns = 20.into();
    let id = contract.id;
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::FuturesContract(contract))
        .unwrap();
    let config = DataEngineConfig {
        buffer_deltas,
        ..Default::default()
    };
    (
        DataEngine::new(data_engine_clock_at(100), cache, Some(config)),
        id,
    )
}

#[rstest]
fn test_moex_option_trading_ends_before_series_expiry(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    #[values(false, true)] pipeline: bool,
) {
    let _ = stub_msgbus;
    let mut option = nautilus_model::instruments::stubs::option_contract_appl();
    let id = InstrumentId::from("OPT-SPBOPT.MOEX");
    option.id = id;
    option.activation_ns = 10.into();
    option.expiration_ns = 30.into();
    option.info = Some(Params::new(
        [(OptionContract::MOEX_LAST_TRADE_NS.to_owned(), json!(20))].into(),
    ));
    let instrument = InstrumentAny::OptionContract(option);
    assert!(instrument.contract_available_at(19.into()));
    assert!(!instrument.contract_available_at(20.into()));
    assert!(instrument.accepts_bar_close_time(20.into(), 25.into()));
    assert!(!instrument.accepts_bar_close_time(21.into(), 25.into()));
    let cache = Rc::new(RefCell::new(Cache::default()));
    cache.borrow_mut().add_instrument(instrument).unwrap();
    let mut engine = DataEngine::new(data_engine_clock_at(100), cache, None);
    let topic = if pipeline {
        switchboard::get_pipeline_instrument_close_topic(id)
    } else {
        switchboard::get_instrument_close_topic(id)
    };
    let observed = Rc::new(RefCell::new(Vec::new()));
    let saved = Rc::clone(&observed);
    let handler = ShareableMessageHandler::from_typed(move |item: &InstrumentClose| {
        saved.borrow_mut().push(*item);
    });
    msgbus::subscribe_any(topic.into(), handler, None);
    let close = InstrumentClose::new(
        id,
        Price::from("100.00"),
        InstrumentCloseType::ContractExpired,
        30.into(),
        35.into(),
    );

    for row in [
        Data::Quote(quote_tick(id, "100", "101", 19)),
        Data::Quote(quote_tick(id, "101", "102", 20)),
        Data::InstrumentClose(close),
    ] {
        if pipeline {
            engine.process_pipeline(row);
        } else {
            engine.process_data(row);
        }
    }
    let cache = engine.cache().borrow();
    assert_eq!(cache.quote(&id).unwrap().ts_event, UnixNanos::from(19));
    assert_eq!(*observed.borrow(), vec![close]);
    // Only the execution path can confirm an expiry close.
    assert!(cache.instrument_close(&id).is_none());
    drop(cache);
    engine
        .cache()
        .borrow_mut()
        .add_instrument_close(close)
        .unwrap();
    assert_eq!(
        engine.cache().borrow().instrument_expiry_close(&id),
        Some(&close)
    );
}

#[rstest]
fn test_moex_stream_delayed_quotes(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    #[values(false, true)] pipeline: bool,
) {
    let _ = stub_msgbus;
    let (mut engine, id) = moex_stream_engine(false);
    let (handler, saver) = get_typed_message_saving_handler::<QuoteTick>(None);
    let topic = if pipeline {
        switchboard::get_pipeline_quotes_topic(id)
    } else {
        switchboard::get_quotes_topic(id)
    };
    msgbus::subscribe_quotes(topic.into(), handler, None);

    for (index, event) in [10_u64, 9, 19, 20].into_iter().enumerate() {
        let mut quote = quote_tick(id, "100", "101", event);
        quote.ts_init = (100 + index as u64).into();

        if pipeline {
            engine.process_pipeline(Data::Quote(quote));
        } else {
            dispatch_data(&mut engine, Data::Quote(quote), index % 2 == 0);
        }
    }

    assert_eq!(
        saver
            .get_messages()
            .iter()
            .map(|q| q.ts_event.as_u64())
            .collect::<Vec<_>>(),
        vec![10, 19]
    );
    let cache = engine.cache().borrow();
    assert_eq!(cache.quotes(&id).unwrap().len(), 2);
    assert_eq!(cache.quote(&id).unwrap().ts_event, UnixNanos::from(19));
}

#[rstest]
fn test_moex_stream_funding_rate(stub_msgbus: Rc<RefCell<MessageBus>>) {
    let _ = stub_msgbus;
    let (mut engine, id) = moex_stream_engine(false);
    let (handler, saver) = get_typed_message_saving_handler::<FundingRateUpdate>(None);
    msgbus::subscribe_funding_rates(
        switchboard::get_funding_rate_topic(id).into(),
        handler,
        None,
    );
    let rate = |time: u64| {
        FundingRateUpdate::new(
            id,
            "0.0001".parse().unwrap(),
            None,
            None,
            time.into(),
            100.into(),
        )
    };
    engine.process(&rate(9));
    engine.process_data(Data::FundingRate(rate(10)));
    engine.handle_funding_rate(rate(20));
    assert_eq!(saver.get_messages(), vec![rate(10)]);
    assert_eq!(engine.cache().borrow().funding_rate(&id), Some(&rate(10)));
}

#[rstest]
fn test_moex_stream_rejects_mixed_book_frame(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    #[values(false, true)] buffer: bool,
) {
    let _ = stub_msgbus;
    let (mut engine, id) = moex_stream_engine(buffer);
    let (handler, saver) = get_typed_message_saving_handler::<OrderBookDeltas>(None);
    msgbus::subscribe_book_deltas(switchboard::get_book_deltas_topic(id).into(), handler, None);
    let last = RecordFlag::F_LAST as u8;
    let first = delta_with_flag(id, 9, 0);
    let second = delta_with_flag(id, 10, last);

    if buffer {
        engine.process_data(Data::BookDelta(first));
        engine.process_data(Data::BookDelta(second));
    } else {
        engine.process_data(Data::BookDeltas(
            OrderBookDeltas::new(id, vec![first, second]).into(),
        ));
    }
    engine.process_data(Data::BookDelta(delta_with_flag(id, 11, last)));
    let frames = saver.get_messages();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].deltas, vec![delta_with_flag(id, 11, last)]);
}

#[rstest]
fn test_moex_stream_rejects_reused_definition_before_cache_update(
    stub_msgbus: Rc<RefCell<MessageBus>>,
) {
    let _ = stub_msgbus;
    let (mut engine, id) = moex_stream_engine(false);
    let mut other = make_es_future("SiM8-SPBFUT.MOEX", "SiM8");
    other.activation_ns = 20.into();
    other.expiration_ns = 30.into();
    other.ts_init = 100.into();
    let other = InstrumentAny::FuturesContract(other);
    engine.process(&other);
    engine.process_pipeline(other.clone().into());
    let request_id = UUID4::new();
    let (handler, saver) = get_typed_message_saving_handler::<DataResponseEnvelope>(None);
    msgbus::register_response_handler(&request_id, handler);
    let sibling = make_es_future("SiH8-SPBFUT.MOEX", "SiH8");
    let sibling_id = sibling.id;
    engine.response(DataResponse::Instruments(InstrumentsResponse::new(
        request_id,
        ClientId::test_default(),
        id.venue,
        vec![InstrumentAny::FuturesContract(sibling), other],
        None,
        None,
        100.into(),
        None,
    )));
    let replies = saver.get_messages();
    assert_eq!(replies.len(), 1);
    assert!(
        replies[0]
            .failure_reason()
            .unwrap()
            .contains("Conflicting MOEX derivative issue")
    );
    let cache = engine.cache().borrow();
    assert!(cache.instrument(&sibling_id).is_none());
    assert_eq!(
        cache.instrument(&id).unwrap().expiration_ns(),
        Some(20.into())
    );
}

#[rstest]
fn test_moex_stream_applies_corrected_cutoff(stub_msgbus: Rc<RefCell<MessageBus>>) {
    let _ = stub_msgbus;
    let (mut engine, id) = moex_stream_engine(false);
    let mut revision = make_es_future("SiM8-SPBFUT.MOEX", "SiM8");
    revision.activation_ns = 10.into();
    revision.expiration_ns = 21.into();
    revision.ts_init = 100.into();
    engine.process_data(InstrumentAny::FuturesContract(revision).into());
    engine.process_data(Data::Quote(quote_tick(id, "100", "101", 20)));
    engine.process_data(Data::Quote(quote_tick(id, "101", "102", 21)));
    let cache = engine.cache().borrow();
    assert_eq!(
        cache.instrument(&id).unwrap().expiration_ns(),
        Some(21.into())
    );
    assert_eq!(cache.quote(&id).unwrap().ts_event, UnixNanos::from(20));
}

#[rstest]
fn test_moex_stream_rejects_conflicting_first_batch(
    stub_msgbus: Rc<RefCell<MessageBus>>,
    cache: Rc<RefCell<Cache>>,
) {
    let _ = stub_msgbus;
    let mut engine = DataEngine::new(data_engine_clock_at(100), Rc::clone(&cache), None);
    let mut first = make_es_future("SiM8-SPBFUT.MOEX", "SiM8");
    first.activation_ns = 10.into();
    first.expiration_ns = 20.into();
    let mut second = first.clone();
    second.activation_ns = 20.into();
    second.expiration_ns = 30.into();
    let id = first.id;
    let request_id = UUID4::new();
    let (handler, saver) = get_typed_message_saving_handler::<DataResponseEnvelope>(None);
    msgbus::register_response_handler(&request_id, handler);
    engine.response(DataResponse::Instruments(InstrumentsResponse::new(
        request_id,
        ClientId::test_default(),
        id.venue,
        vec![
            InstrumentAny::FuturesContract(first),
            InstrumentAny::FuturesContract(second),
        ],
        None,
        None,
        100.into(),
        None,
    )));
    let replies = saver.get_messages();
    assert_eq!(replies.len(), 1);
    assert!(
        replies[0]
            .failure_reason()
            .unwrap()
            .contains("Conflicting MOEX derivative issue")
    );
    assert!(cache.borrow().instrument(&id).is_none());
}

#[rstest]
fn test_moex_stream_inverted_quote(stub_msgbus: Rc<RefCell<MessageBus>>) {
    let _ = stub_msgbus;
    let (mut engine, id) = moex_stream_engine(false);
    let (handler, saver) = get_typed_message_saving_handler::<QuoteTick>(None);
    msgbus::subscribe_quotes(switchboard::get_quotes_topic(id).into(), handler, None);
    let mut quote = quote_tick(id, "100", "101", 15);
    quote.ts_init = 14.into();
    engine.process_data(Data::Quote(quote));
    assert!(saver.get_messages().is_empty());
    assert!(engine.cache().borrow().quote(&id).is_none());
}

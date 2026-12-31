//! Bootstrap dynamic option strikes with a verified exchange last price.

use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::AssetClass,
    instruments::{Instrument, InstrumentAny},
    types::{Price, Quantity},
};

use super::*;
use crate::{market::MarketLastPrice, provider::DerivativeTradingWindow};

struct ChainReference {
    mapping: MarketMapping,
    tick: Price,
    window: DerivativeTradingWindow,
}

impl ChainReference {
    fn resolve(
        universe: &TBankInstrumentUniverse,
        store: &InstrumentStore,
        request: &RequestOptionChainReferencePrice,
    ) -> anyhow::Result<Self> {
        let series = request.series_id;
        let id = request.instrument_id;
        let Some(InstrumentAny::OptionContract(option)) = store.find(&id) else {
            anyhow::bail!("missing T-Bank option definition");
        };
        anyhow::ensure!(
            series.is_derived()
                && series.venue == id.venue
                && series.underlying == option.underlying
                && series.expiration_ns == option.expiration_ns
                && series.settlement_currency == option.settlement_currency.code,
            "T-Bank option series mismatch"
        );
        let underlying = universe.derivative_underlying_id(id)?;
        let asset = store
            .find(&underlying)
            .context("missing T-Bank underlying definition")?;

        match (option.asset_class, asset) {
            (AssetClass::Equity, InstrumentAny::Equity(_)) => {}
            (AssetClass::FX, InstrumentAny::CurrencyPair(_) | InstrumentAny::Commodity(_)) => {
                // A contract multiplier scales its premium, never the displayed strike.
                anyhow::ensure!(
                    asset.cash_asset_currency()?.is_some()
                        && asset.multiplier() == Quantity::from(1),
                    "option reference requires a unit deliverable quote"
                );
            }
            _ => anyhow::bail!("option underlying asset class mismatch"),
        }
        anyhow::ensure!(
            asset.raw_symbol().as_str() == series.underlying.as_str(),
            "option underlying symbol mismatch"
        );
        let mut window = universe
            .derivative_trading_window(id)?
            .context("missing option trading window")?;
        // DataEngine requests one representative but activates every matching leg.
        for instrument in store.get_all().values() {
            let InstrumentAny::OptionContract(leg) = instrument else {
                continue;
            };

            if leg.id.venue != series.venue
                || leg.underlying != series.underlying
                || leg.expiration_ns != series.expiration_ns
                || leg.settlement_currency.code != series.settlement_currency
            {
                continue;
            }
            anyhow::ensure!(
                leg.asset_class == option.asset_class
                    && leg.strike_currency == asset.quote_currency()
                    && leg
                        .underlying_instrument_id
                        .is_none_or(|value| value == underlying)
                    && universe.derivative_underlying_id(leg.id)? == underlying,
                "option underlying or strike currency mismatch"
            );
            let bounds = universe
                .derivative_trading_window(leg.id)?
                .context("missing option trading window")?;
            window.first_trade = window.first_trade.max(bounds.first_trade);
            window.last_trade = window.last_trade.min(bounds.last_trade);
        }
        let mapping = universe
            .mapping(underlying)
            .context("unmapped underlying")?
            .clone();
        Ok(Self {
            mapping,
            tick: asset.price_increment(),
            window,
        })
    }

    fn valid_until(&self, event: UnixNanos, limit: Option<NonZeroU64>) -> UnixNanos {
        let cutoff = self.window.last_trade.min(self.window.expiry);
        event
            .saturating_add(nautilus_common::greeks::option_chain_max_age(limit))
            .min(cutoff.saturating_sub(DurationNanos::new(1)))
    }

    fn price(
        &self,
        last: MarketLastPrice,
        now: UnixNanos,
        limit: Option<NonZeroU64>,
    ) -> anyhow::Result<Price> {
        anyhow::ensure!(
            last.instrument == self.mapping.instrument
                && last.ts_event <= last.ts_init
                && last.ts_init <= now
                && now <= self.valid_until(last.ts_event, limit)
                && self.window.contains(last.ts_event),
            "stale or unrelated option chain reference"
        );
        anyhow::ensure!(
            last.price.is_positive()
                && self.tick.is_positive()
                && (last.price.as_decimal() % self.tick.as_decimal()).is_zero(),
            "invalid option chain reference price"
        );
        Ok(last.price)
    }
}

impl RussianHistoryDataClient {
    pub(super) fn request_chain_reference(
        &self,
        request: RequestOptionChainReferencePrice,
    ) -> anyhow::Result<()> {
        let slot = Arc::clone(&self.request_slots)
            .try_acquire_owned()
            .context("market request admission exhausted")?;
        let Provider::TBank(client) = &self.provider else {
            anyhow::bail!("MOEX ISS option chain references are unsupported");
        };
        let provider = self
            .instruments
            .as_ref()
            .context("option chain requires an online instrument provider")?;
        let reference = {
            let store = self.instrument_store(request.client_id)?;
            ChainReference::resolve(provider.universe(), &store, &request)?
        };
        let client = client.clone();
        let cancel = self.tasks.cancellation_token();
        let client_id = self.id;
        self.spawn_request(
            request.request_id,
            Some("tbank-option-chain-reference"),
            |sender| async move {
                let _slot = slot;
                let result = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    result = client.last_price(&reference.mapping) => result,
                };

                if cancel.is_cancelled() {
                    return;
                }
                let now = get_atomic_clock_realtime().get_time_ns();
                let verified = match result.and_then(|last| {
                    let until = reference.valid_until(last.ts_event, client.max_book_age_ns);
                    reference
                        .price(last, now, client.max_book_age_ns)
                        .map(|price| (price, until))
                }) {
                    Ok(pair) => Some(pair),
                    Err(e) => {
                        log::warn!(
                            "T-Bank reference unavailable for {}: {e}",
                            request.series_id
                        );
                        None
                    }
                };
                let response = OptionChainReferencePriceResponse::new(
                    request.request_id,
                    client_id,
                    request.series_id,
                    verified.map(|(price, _)| price),
                    now,
                    request.params,
                );

                let response = match verified {
                    Some((_, until)) => response.with_valid_until(until),
                    None => response,
                };

                if sender
                    .send(DataEvent::Response(
                        DataResponse::OptionChainReferencePrice(response),
                    ))
                    .is_err()
                {
                    log::error!("option chain response receiver closed");
                }
            },
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_core::UUID4;
    use nautilus_model::{identifiers::OptionSeriesId, types::Currency};
    use serde_json::json;

    use super::*;
    use crate::provider::{InstrumentFamily, tests::listing};

    fn option_listing() -> serde_json::Value {
        json!({
            "uid":"option", "positionUid":"option-position", "ticker":"OPT",
            "classCode":"SPBOPT", "currency":"rub", "exchange":"MOEX",
            "realExchange":"REAL_EXCHANGE_MOEX", "lot":1, "apiTradeAvailableFlag":true,
            "minPriceIncrement":{"nano":10_000_000}, "basicAsset":"SBER",
            "basicAssetPositionUid":"position", "basicAssetSize":{"units":"100"},
            "assetType":"TYPE_SECURITY", "direction":"OPTION_DIRECTION_PUT",
            "paymentType":"OPTION_PAYMENT_TYPE_PREMIUM", "settlementCurrency":"rub",
            "settlementType":"OPTION_EXECUTION_TYPE_CASH_SETTLEMENT",
            "strikePrice":{"currency":"rub","units":"270"}, "style":"OPTION_STYLE_EUROPEAN",
            "firstTradeDate":"1970-01-01T00:00:00.000000001Z",
            "lastTradeDate":"1970-01-01T00:00:00.000000900Z",
            "expirationDate":"1970-01-01T00:00:00.000001Z"
        })
    }

    #[rstest::rstest]
    #[case("1970-01-01T00:00:00.000000900Z", 900)]
    #[case("1970-01-01T00:00:00.000001100Z", 1000)]
    fn option_chain_quote_window_uses_earlier_cutoff(#[case] last: &str, #[case] end: u64) {
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        nautilus_common::live::runner::set_data_event_sender(sender);
        let mut row = option_listing();
        row["lastTradeDate"] = json!(last);
        let rows = [(InstrumentFamily::Option, row)];
        let universe = TBankInstrumentUniverse::from_listings(&rows, 100.into()).unwrap();
        let id = universe.id_by_uid("option").unwrap();
        let transport = TBankClient::new(Environment::Sandbox, "fixture".into(), 1).unwrap();
        let client = RussianHistoryDataClient::new(
            ClientId::from("TBANK"),
            Provider::TBank(transport.clone()),
            vec![],
            Some(TBankInstrumentProvider::new(transport, universe)),
        )
        .unwrap();
        assert_eq!(
            client.option_chain_quote_window(id).unwrap(),
            Some(1.into()..end.into())
        );
        assert!(
            client
                .option_chain_quote_window(InstrumentId::from("UNKNOWN-SPBOPT.MOEX"))
                .is_err()
        );
    }

    #[rstest::rstest]
    fn chain_reference_uses_only_the_selected_board_after_restore() {
        let mut alias = listing();
        alias["classCode"] = json!("SPEQ");
        alias["uid"] = json!("secondary");
        let rows = [
            (InstrumentFamily::Share, listing()),
            (InstrumentFamily::Option, option_listing()),
            (InstrumentFamily::Share, alias),
        ];
        let full = TBankInstrumentUniverse::from_listings(&rows, 100.into()).unwrap();
        let id = full.id_by_uid("option").unwrap();
        let underlying = full.id_by_uid("secondary").unwrap();
        assert!(full.derivative_underlying_id(id).is_err());
        assert!(full.select_option_chain(id, None).is_err());
        let chain = full
            .select_option_chain(underlying, Some(1000.into()))
            .unwrap();
        let restored =
            TBankInstrumentUniverse::from_snapshot_json(&chain.snapshot_json().unwrap()).unwrap();
        assert!(restored.id_by_uid("uid").is_err());
        let mut store = InstrumentStore::new();

        for (_, row) in &rows[1..] {
            let key = restored.id_by_uid(row["uid"].as_str().unwrap()).unwrap();
            store.add(
                restored
                    .load_reference(key, json!({"instrument":row}), 101.into())
                    .unwrap(),
            );
        }
        let request = RequestOptionChainReferencePrice::new(
            OptionSeriesId::new_derived(id.venue, "SBER".into(), "RUB".into(), 1000.into()),
            id,
            None,
            UUID4::new(),
            100.into(),
            None,
        );
        let live = ChainReference::resolve(&restored, &store, &request).unwrap();
        let replay = restored.option_chain_trade_sources(&[id]).unwrap();
        assert_eq!(live.mapping.instrument, underlying);
        assert_eq!(replay[&id], (underlying, live.window.last_trade.as_u64()));
    }

    #[rstest::rstest]
    #[case("basicAssetPositionUid", json!("other"))]
    #[case("basicAsset", json!("OTHER"))]
    #[case("assetType", json!("TYPE_CURRENCY"))]
    #[case("positionUid", json!("position"))]
    fn select_option_chain_rejects_conflicting_leg(
        #[case] field: &str,
        #[case] value: serde_json::Value,
    ) {
        let mut option = option_listing();
        option[field] = value;
        let rows = [
            (InstrumentFamily::Share, listing()),
            (InstrumentFamily::Option, option),
        ];
        let full = TBankInstrumentUniverse::from_listings(&rows, 100.into()).unwrap();
        let asset = full.id_by_uid("uid").unwrap();
        assert!(full.select_option_chain(asset, None).is_err());
    }

    #[rstest::rstest]
    fn chain_reference_requires_selected_equity_and_matching_series() {
        let share = listing();
        let option = option_listing();
        let rows = [
            (InstrumentFamily::Share, share),
            (InstrumentFamily::Option, option),
        ];
        let universe = TBankInstrumentUniverse::from_listings(&rows, 100.into()).unwrap();
        let id = universe.id_by_uid("option").unwrap();
        let equity = universe.id_by_uid("uid").unwrap();
        let mut store = InstrumentStore::new();
        let mut request = RequestOptionChainReferencePrice::new(
            OptionSeriesId::new_derived(id.venue, "SBER".into(), "RUB".into(), 1000.into()),
            id,
            None,
            UUID4::new(),
            100.into(),
            None,
        );

        for (_, row) in rows.iter().rev() {
            assert!(ChainReference::resolve(&universe, &store, &request).is_err());
            let key = universe.id_by_uid(row["uid"].as_str().unwrap()).unwrap();
            store.add(
                universe
                    .load_reference(key, json!({"instrument":row}), 101.into())
                    .unwrap(),
            );
        }
        let reference = ChainReference::resolve(&universe, &store, &request).unwrap();
        assert_eq!(reference.mapping.instrument, equity);
        let original = request.series_id;
        request.series_id.expiration_ns = 999.into();
        assert!(ChainReference::resolve(&universe, &store, &request).is_err());
        request.series_id = original;
        request.series_id.settlement_currency = "USD".into();
        assert!(ChainReference::resolve(&universe, &store, &request).is_err());
        request.series_id = original;
        request.series_id.underlying = "GAZP".into();
        assert!(ChainReference::resolve(&universe, &store, &request).is_err());
    }

    #[rstest::rstest]
    #[case("cny", "1", true)]
    #[case("xau", "1", true)]
    #[case("xag", "1", true)]
    #[case("kzt", "100", false)]
    fn chain_reference_compares_deliverable_unit_prices(
        #[case] code: &str,
        #[case] units: &str,
        #[case] supported: bool,
    ) {
        let asset = json!({
            "uid":"uid", "positionUid":"position", "ticker":"ASSET_TOM",
            "classCode":"CETS", "realExchange":"REAL_EXCHANGE_MOEX", "exchange":"FX",
            "currency":"rub", "lot":1000, "isoCurrencyName":code,
            "nominal":{"currency":code,"units":units}, "minPriceIncrement":{"nano":2_500_000}
        });
        let mut put = option_listing();
        put["assetType"] = json!("TYPE_CURRENCY");
        put["basicAsset"] = json!("ASSET_TOM");
        let mut call = put.clone();
        call["direction"] = json!("OPTION_DIRECTION_CALL");
        call["uid"] = json!("call");
        call["positionUid"] = json!("call-position");
        call["ticker"] = json!("CALL");
        call["lastTradeDate"] = json!("1970-01-01T00:00:00.000000800Z");
        let rows = [
            (InstrumentFamily::Currency, asset),
            (InstrumentFamily::Option, put),
            (InstrumentFamily::Option, call),
        ];
        let universe = TBankInstrumentUniverse::from_listings(&rows, 100.into()).unwrap();
        let mut store = InstrumentStore::new();

        for (_, row) in rows {
            let key = universe.id_by_uid(row["uid"].as_str().unwrap()).unwrap();
            store.add(
                universe
                    .load_reference(key, json!({"instrument":row}), 101.into())
                    .unwrap(),
            );
        }
        let id = universe.id_by_uid("option").unwrap();
        let request = RequestOptionChainReferencePrice::new(
            OptionSeriesId::new_derived(id.venue, "ASSET_TOM".into(), "RUB".into(), 1000.into()),
            id,
            None,
            UUID4::new(),
            100.into(),
            None,
        );
        let result = ChainReference::resolve(&universe, &store, &request);

        if !supported {
            assert!(
                result
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("unit deliverable quote")
            );
            return;
        }
        let reference = result.unwrap();
        let last = MarketLastPrice {
            instrument: universe.id_by_uid("uid").unwrap(),
            price: Price::from("12.0025"),
            ts_event: 120.into(),
            ts_init: 125.into(),
        };
        assert_eq!(
            reference.valid_until(last.ts_event, None),
            UnixNanos::from(799)
        );
        assert_eq!(reference.price(last, 799.into(), None).unwrap(), last.price);
        assert!(reference.price(last, 800.into(), None).is_err());
        let other = universe.id_by_uid("call").unwrap();
        let Some(InstrumentAny::OptionContract(mut leg)) = store.find(&other).cloned() else {
            panic!("expected an option");
        };
        leg.underlying_instrument_id = Some(InstrumentId::from("OTHER-CETS.MOEX"));
        store.add(InstrumentAny::OptionContract(leg.clone()));
        assert!(ChainReference::resolve(&universe, &store, &request).is_err());
        leg.underlying_instrument_id = None;
        leg.strike_currency = Currency::USD();
        store.add(InstrumentAny::OptionContract(leg));
        assert!(ChainReference::resolve(&universe, &store, &request).is_err());
    }

    #[rstest::rstest]
    fn chain_reference_checks_price_grid_clock_and_trading_cutoff() {
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let reference = ChainReference {
            mapping: MarketMapping {
                instrument: id,
                uid: "uid".into(),
                price_precision: 2,
                size_precision: 0,
                lot_size: 10,
            },
            tick: Price::from("0.05"),
            window: DerivativeTradingWindow {
                first_trade: 1.into(),
                last_trade: 50_000_000_000.into(),
                expiry: 60_000_000_000.into(),
            },
        };
        let last = MarketLastPrice {
            instrument: id,
            price: Price::from("270.05"),
            ts_event: 10.into(),
            ts_init: 20.into(),
        };
        assert_eq!(
            reference
                .price(last, 20.into(), NonZeroU64::new(10))
                .unwrap(),
            last.price
        );
        assert!(
            reference
                .price(last, 21.into(), NonZeroU64::new(10))
                .is_err()
        );
        assert_eq!(
            reference.valid_until(last.ts_event, NonZeroU64::new(10)),
            UnixNanos::from(20)
        );
        assert_eq!(
            reference.valid_until(last.ts_event, None),
            UnixNanos::from(30_000_000_010_u64)
        );
        assert!(reference.price(last, 30_000_000_011.into(), None).is_err());
        assert!(reference.price(last, 19.into(), None).is_err());
        let late = MarketLastPrice {
            ts_event: 49_999_999_999.into(),
            ts_init: 50_000_000_000.into(),
            ..last
        };
        assert!(reference.price(late, late.ts_init, None).is_err());
        for invalid in [
            MarketLastPrice {
                ts_event: 21.into(),
                ..last
            },
            MarketLastPrice {
                price: Price::from("270.01"),
                ..last
            },
            MarketLastPrice {
                price: Price::from("0.00"),
                ..last
            },
            MarketLastPrice {
                instrument: InstrumentId::from("SBERP-TQBR.MOEX"),
                ..last
            },
        ] {
            assert!(reference.price(invalid, 25.into(), None).is_err());
        }
    }
}

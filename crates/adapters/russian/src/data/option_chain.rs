//! Bootstrap dynamic equity option strikes with a verified exchange last price.

use nautilus_core::UnixNanos;
use nautilus_model::{enums::AssetClass, instruments::InstrumentAny, types::Price};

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
                && series.settlement_currency == option.settlement_currency.code
                && option.asset_class == AssetClass::Equity,
            "T-Bank equity option series mismatch"
        );
        let underlying = universe.derivative_underlying_id(id)?;
        let Some(InstrumentAny::Equity(equity)) = store.find(&underlying) else {
            anyhow::bail!("missing T-Bank underlying equity definition");
        };
        anyhow::ensure!(
            equity.raw_symbol.as_str() == series.underlying.as_str()
                && equity.currency == option.strike_currency
                && option
                    .underlying_instrument_id
                    .is_none_or(|value| value == underlying),
            "option underlying or strike currency mismatch"
        );
        let mapping = universe
            .mapping(underlying)
            .context("unmapped equity")?
            .clone();
        let window = universe
            .derivative_trading_window(id)?
            .context("missing option trading window")?;
        Ok(Self {
            mapping,
            tick: equity.price_increment,
            window,
        })
    }

    fn price(
        &self,
        last: MarketLastPrice,
        now: UnixNanos,
        limit: Option<NonZeroU64>,
    ) -> anyhow::Result<Price> {
        const MAX_AGE_NS: u64 = 30_000_000_000;
        let age_limit = limit.map_or(MAX_AGE_NS, |age| age.get().min(MAX_AGE_NS));
        anyhow::ensure!(
            last.instrument == self.mapping.instrument
                && last.ts_event <= last.ts_init
                && last.ts_init <= now
                && now.as_u64() - last.ts_event.as_u64() <= age_limit
                && self.window.contains(now)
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
        anyhow::ensure!(self.tasks.len() < 4, "market request admission exhausted");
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
        let sender = self.sender.clone();
        let cancel = self.tasks.cancellation_token();
        let client_id = self.id;
        self.tasks
            .spawn_named("tbank-option-chain-reference", async move {
                let result = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    result = client.last_price(&reference.mapping) => result,
                };

                if cancel.is_cancelled() {
                    return;
                }
                let now = get_atomic_clock_realtime().get_time_ns();
                let price = match result
                    .and_then(|last| reference.price(last, now, client.max_book_age_ns))
                {
                    Ok(price) => Some(price),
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
                    price,
                    now,
                    request.params,
                );

                if sender
                    .send(DataEvent::Response(
                        DataResponse::OptionChainReferencePrice(response),
                    ))
                    .is_err()
                {
                    log::error!("option chain response receiver closed");
                }
            })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_core::UUID4;
    use nautilus_model::identifiers::OptionSeriesId;
    use serde_json::json;

    use super::*;
    use crate::provider::{InstrumentFamily, tests::listing};

    #[rstest::rstest]
    fn chain_reference_requires_selected_equity_and_matching_series() {
        let share = listing();
        let option = json!({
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
        });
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

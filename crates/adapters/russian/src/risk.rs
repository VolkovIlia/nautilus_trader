//! Broker lot limits for sandbox admission and production order previews.

use anyhow::Context;
use nautilus_model::{enums::OrderSide, financial::DatedTerms, types::Currency};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    orders::{OrderInstruction, PreparedOrder},
    tbank::{TBankClient, integer},
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Limits {
    currency: String,
    buy_limits: Option<BuyLimits>,
    buy_margin_limits: Option<BuyLimits>,
    sell_limits: Option<SellLimits>,
    sell_margin_limits: Option<SellLimits>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BuyLimits {
    buy_max_lots: Option<Value>,
    buy_max_market_lots: Option<Value>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SellLimits {
    sell_max_lots: Option<Value>,
}

/// Selects the broker's own-funds or margin lot limit for an order preview.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderFunding {
    #[default]
    OwnFunds,
    Margin,
}

/// Broker capacity in whole lots. A missing side has no reported limit.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub struct LotLimits {
    pub buy: Option<i64>,
    pub market_buy: Option<i64>,
    pub sell: Option<i64>,
}

pub(crate) fn sandbox_commission_allowance(notional: Decimal) -> anyhow::Result<Decimal> {
    notional
        .abs()
        .checked_mul(Decimal::new(5, 4))
        .context("sandbox commission allowance overflow")
}

fn parse_limits(value: Value, currency: Currency) -> anyhow::Result<Limits> {
    let limits: Limits = serde_json::from_value(value)?;
    anyhow::ensure!(
        limits.currency.to_ascii_uppercase() == currency.code.as_str(),
        "broker limit currency mismatch"
    );
    Ok(limits)
}

fn lot_count(value: Option<&Value>) -> anyhow::Result<i64> {
    // Omitted proto3 scalar fields in a present bucket represent zero.
    let lots = value.map(integer).transpose()?.unwrap_or(0);
    anyhow::ensure!(lots >= 0, "negative broker lot limit");
    Ok(lots)
}

pub(crate) fn reported_limits(
    value: Value,
    currency: Currency,
) -> anyhow::Result<(LotLimits, LotLimits)> {
    let limits = parse_limits(value, currency)?;
    let bucket = |buy: Option<BuyLimits>, sell: Option<SellLimits>| -> anyhow::Result<LotLimits> {
        Ok(LotLimits {
            buy: buy
                .as_ref()
                .map(|b| lot_count(b.buy_max_lots.as_ref()))
                .transpose()?,
            market_buy: buy
                .as_ref()
                .map(|b| lot_count(b.buy_max_market_lots.as_ref()))
                .transpose()?,
            sell: sell
                .map(|s| lot_count(s.sell_max_lots.as_ref()))
                .transpose()?,
        })
    };
    Ok((
        bucket(limits.buy_limits, limits.sell_limits)?,
        bucket(limits.buy_margin_limits, limits.sell_margin_limits)?,
    ))
}

pub(crate) fn verify(
    order: &PreparedOrder,
    value: Value,
    currency: Currency,
    funding: OrderFunding,
) -> anyhow::Result<i64> {
    let lots = available_lots(order, value, currency, funding)?;
    anyhow::ensure!(
        lots >= order.lots(),
        "broker {funding:?} lot limit insufficient ({lots} available)"
    );
    Ok(lots)
}

fn available_lots(
    order: &PreparedOrder,
    value: Value,
    currency: Currency,
    funding: OrderFunding,
) -> anyhow::Result<i64> {
    let limits = parse_limits(value, currency)?;
    let (buys, sells) = match funding {
        OrderFunding::OwnFunds => (limits.buy_limits, limits.sell_limits),
        OrderFunding::Margin => (limits.buy_margin_limits, limits.sell_margin_limits),
    };
    let available = match order.side() {
        OrderSide::Buy => {
            let buy = buys.context("selected broker buy limits unavailable")?;
            if order.instruction() == OrderInstruction::Market {
                buy.buy_max_market_lots
            } else {
                buy.buy_max_lots
            }
        }
        OrderSide::Sell => {
            sells
                .context("selected broker sell limits unavailable")?
                .sell_max_lots
        }
    };
    lot_count(available.as_ref())
}

// Only the unfilled target can release its own units. The broker's free
// sell bucket must independently cover any increase, without margin.
pub(crate) fn delivery_sale_capacity(
    revised: &PreparedOrder,
    original: &PreparedOrder,
    value: Value,
) -> anyhow::Result<i64> {
    revised.validate_replacement(original)?;
    anyhow::ensure!(
        revised.side() == OrderSide::Sell && !revised.opens_short(),
        "expected a covered delivery sale"
    );
    let free = available_lots(revised, value, Currency::RUB(), OrderFunding::OwnFunds)?;
    let capacity = original
        .lots()
        .checked_add(free)
        .context("delivery sale capacity overflow")?;
    anyhow::ensure!(
        capacity >= revised.lots(),
        "insufficient additional delivery sell capacity"
    );
    Ok(capacity)
}

pub(crate) fn requires_class_capacity(
    order: &PreparedOrder,
    original: Option<&PreparedOrder>,
) -> anyhow::Result<bool> {
    if order.opens_short() {
        // Recheck the sell margin bucket on every replacement, even a price decrease.
        return Ok(true);
    }

    if order.side() != OrderSide::Buy {
        return Ok(false);
    }
    let Some(original) = original else {
        return Ok(true);
    };
    let price = order.native_price().context("missing revised limit")?;
    let prior = original.native_price().context("missing original limit")?;
    Ok(order.lots() > original.lots() || price > prior || price.abs() > prior.abs())
}

fn class_limit_requests(
    order: &PreparedOrder,
    terms: &DatedTerms,
) -> anyhow::Result<(OrderFunding, Vec<Value>)> {
    let price = order.class_unit_limit(terms)?;
    let request = |price: &Value| json!({"accountId":order.account(),"instrumentId":order.uid(),"price":price});
    let mut requests = vec![request(&price)];
    let funding = if order.has_futures_tick() {
        // Sandbox responses may be based on the point quote even where
        // the monetary tick differs. Require both limits in that case.
        let points = order.cash_limit()?.context("missing futures point price")?;

        if points != price {
            requests.push(request(&points));
        }
        OrderFunding::Margin
    } else {
        OrderFunding::OwnFunds
    };
    Ok((funding, requests))
}

pub(crate) async fn check_class_capacity(
    client: &TBankClient,
    order: &PreparedOrder,
    original: Option<&PreparedOrder>,
    terms: &DatedTerms,
) -> anyhow::Result<()> {
    if !requires_class_capacity(order, original)? {
        return Ok(());
    }

    anyhow::ensure!(
        client.environment() == crate::tbank::Environment::Sandbox,
        "expected sandbox class account"
    );
    anyhow::ensure!(
        order.side() == OrderSide::Buy || order.opens_short(),
        "expected funded class limit"
    );
    priced_capacity(client, order, terms).await.map(|_| ())
}

pub(crate) async fn priced_capacity(
    client: &TBankClient,
    order: &PreparedOrder,
    terms: &DatedTerms,
) -> anyhow::Result<i64> {
    let (funding, requests) = class_limit_requests(order, terms)?;
    let mut limits = Vec::new();

    for body in requests {
        limits.push(verify(
            order,
            client.max_lots(body).await?,
            Currency::RUB(),
            funding,
        )?);
    }
    limits.into_iter().min().context("missing priced lot limit")
}

impl TBankClient {
    pub(crate) async fn max_lots(&self, body: Value) -> anyhow::Result<Value> {
        let (service, method) = match self.environment() {
            crate::tbank::Environment::Sandbox => ("SandboxService", "GetSandboxMaxLots"),
            crate::tbank::Environment::Production => ("OrdersService", "GetMaxLots"),
        };
        self.post(service, method, body).await
    }
}

pub(crate) async fn check_own_lots(
    client: &TBankClient,
    order: &PreparedOrder,
    currency: Currency,
) -> anyhow::Result<()> {
    let mut body = json!({"accountId":order.account(),"instrumentId":order.uid()});
    if let Some(price) = order.cash_limit()? {
        body["price"] = price;
    }
    let value = client.max_lots(body).await?;
    verify(order, value, currency, OrderFunding::OwnFunds)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use nautilus_core::UUID4;
    use nautilus_model::identifiers::ClientOrderId;
    use rust_decimal::Decimal;

    use super::*;
    use crate::{
        orders::tests::{bond_fixture, fixture, prepared},
        provider::InstrumentFamily,
    };

    #[rstest::rstest]
    #[case::bond(InstrumentFamily::Bond, 1000, 0)]
    #[case::option(InstrumentFamily::Option, 100, 0)]
    #[case::currency(InstrumentFamily::Currency, 1, 0)]
    #[case::future(InstrumentFamily::Future, 2500, 100)]
    fn class_capacity_uses_price_per_security_without_fees_or_accrual(
        #[case] family: InstrumentFamily,
        #[case] cash: i64,
        #[case] points: i64,
    ) {
        use nautilus_model::financial::QuoteConvention;

        let (mut verified, mut terms) = bond_fixture();
        verified.manifest.family = family;
        terms.money.quotation = match family {
            InstrumentFamily::Bond => terms.money.quotation,
            InstrumentFamily::Option => QuoteConvention::CurrencyPerUnit,
            InstrumentFamily::Currency => QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(100),
            },
            InstrumentFamily::Future => QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            },
            _ => unreachable!(),
        };
        verified.manifest.mapping.lot_size = 10;
        terms.money.lot_size = Decimal::TEN;
        let buy = |quantity, price| {
            PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("capacity"),
                &verified,
                &terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::from(quantity),
                Some(Decimal::from(price)),
                11.into(),
                5,
            )
            .unwrap()
        };
        let order = buy(20, 100);
        let (funding, requests) = class_limit_requests(&order, &terms).unwrap();
        let body = |price: i64| {
            json!({"accountId":"account","instrumentId":"uid",
            "price":{"units":price.to_string(),"nano":0}})
        };

        if points == 0 {
            assert_eq!(funding, OrderFunding::OwnFunds);
            assert_eq!(requests, vec![body(cash)]);
        } else {
            assert_eq!(funding, OrderFunding::Margin);
            assert_eq!(requests, vec![body(cash), body(points)]);
            assert!(requires_class_capacity(&buy(20, -101), Some(&buy(20, -100))).unwrap());
            let mut changed = terms.clone();
            changed.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::ONE,
            };
            assert!(class_limit_requests(&order, &changed).is_err());
        }
        assert!(requires_class_capacity(&order, None).unwrap());
        assert!(requires_class_capacity(&buy(20, 101), Some(&order)).unwrap());
        assert!(requires_class_capacity(&buy(30, 99), Some(&order)).unwrap());
        assert!(!requires_class_capacity(&buy(20, 99), Some(&order)).unwrap());
        let mut changed = terms.clone();
        changed.id.push_str("-new");
        assert!(class_limit_requests(&order, &changed).is_err());
    }

    #[rstest::rstest]
    fn exact_lot_total_cannot_mask_a_fractional_nano_per_bond() {
        use nautilus_model::financial::QuoteConvention;

        let (mut verified, mut terms) = bond_fixture();
        verified.manifest.mapping.lot_size = 10;
        terms.money.lot_size = Decimal::TEN;
        terms.money.quotation = QuoteConvention::CleanPercent {
            nominal: Decimal::new(1, 6),
            nominal_currency: Currency::RUB(),
            nominal_fx: None,
        };
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("bond"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::TEN,
            Some(Decimal::new(1, 2)),
            11.into(),
            5,
        )
        .unwrap();
        let err = class_limit_requests(&order, &terms).unwrap_err();
        assert!(err.to_string().contains("inexact monetary price"));
    }

    #[rstest::rstest]
    fn short_futures_require_sell_margin_for_both_price_conventions() {
        use nautilus_model::{financial::QuoteConvention, identifiers::StrategyId};
        let (mut verified, mut terms) = bond_fixture();
        verified.manifest.family = InstrumentFamily::Future;
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::new(25, 2),
        };
        let mut order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("short"),
            &verified,
            &terms,
            OrderSide::Sell,
            OrderInstruction::LimitDay,
            Decimal::from(2),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        assert!(!requires_class_capacity(&order, None).unwrap());
        order.short_strategy = Some(StrategyId::from("SHORT-001"));
        assert!(requires_class_capacity(&order, None).unwrap());
        assert!(requires_class_capacity(&order, Some(&order)).unwrap());
        let (funding, requests) = class_limit_requests(&order, &terms).unwrap();
        assert_eq!(funding, OrderFunding::Margin);
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0]["price"]["units"], "2500");
        assert_eq!(requests[1]["price"]["units"], "100");
        let limits = |lots: i64| {
            json!({"currency":"rub","sellLimits":{"sellMaxLots":"100"},
            "buyMarginLimits":{"buyMaxLots":"100"},"sellMarginLimits":{"sellMaxLots":lots.to_string()}})
        };
        assert!(verify(&order, limits(1), Currency::RUB(), funding).is_err());
        assert_eq!(
            verify(&order, limits(2), Currency::RUB(), funding).unwrap(),
            2
        );
    }

    #[rstest::rstest]
    fn futures_capacity_checks_priced_lots_even_when_market_capacity_is_larger() {
        use nautilus_model::financial::QuoteConvention;

        let (mut verified, mut terms) = bond_fixture();
        verified.manifest.family = InstrumentFamily::Future;
        verified.min_price_increment = Decimal::from(25);
        terms.money.price_increment = verified.min_price_increment;
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::from(25),
        };
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("future"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(7),
            Some(Decimal::from(224_500)),
            11.into(),
            5,
        )
        .unwrap();
        let (funding, requests) = class_limit_requests(&order, &terms).unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["price"], json!({"units":"224500","nano":0}));
        let limits = |lots: i64| {
            json!({"currency":"rub","buyMarginLimits":{
            "buyMaxLots":lots.to_string(),"buyMaxMarketLots":"7"}})
        };
        assert!(verify(&order, limits(6), Currency::RUB(), funding).is_err());
        assert_eq!(
            verify(&order, limits(7), Currency::RUB(), funding).unwrap(),
            7
        );
    }

    #[rstest::rstest]
    fn margin_capacity_never_substitutes_for_own_cash() {
        let order = prepared();
        let currency = "RUB".parse().unwrap();
        let value = json!({"currency":"rub","buyLimits":{"buyMaxLots":"1"},
            "buyMarginLimits":{"buyMaxLots":"1000"}});
        assert!(verify(&order, value.clone(), currency, OrderFunding::OwnFunds).is_err());
        assert_eq!(
            verify(&order, value, currency, OrderFunding::Margin).unwrap(),
            1_000
        );
        let own_only = json!({"currency":"rub","buyLimits":{"buyMaxLots":"2"}});
        assert!(verify(&order, own_only.clone(), currency, OrderFunding::OwnFunds).is_ok());
        assert!(verify(&order, own_only, currency, OrderFunding::Margin).is_err());
        assert!(
            verify(
                &order,
                json!({"currency":"usd","buyLimits":{"buyMaxLots":"2"}}),
                currency,
                OrderFunding::OwnFunds
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    fn sell_admission_uses_only_the_selected_sell_limits() {
        let (instrument, terms) = fixture();
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("sell"),
            &instrument,
            &terms,
            OrderSide::Sell,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::ONE),
            11_u64.into(),
            5,
        )
        .unwrap();
        assert!(!requires_class_capacity(&order, None).unwrap());
        assert!(!requires_class_capacity(&order, Some(&order)).unwrap());
        let limits = json!({
            "currency": "rub", "sellLimits": {"sellMaxLots": "1"},
            "sellMarginLimits": {"sellMaxLots": "4"}, "buyMarginLimits": {"buyMaxLots": "900"},
        });
        assert!(
            verify(
                &order,
                limits.clone(),
                Currency::RUB(),
                OrderFunding::OwnFunds
            )
            .is_err()
        );
        assert_eq!(
            verify(&order, limits, Currency::RUB(), OrderFunding::Margin).unwrap(),
            4
        );
        let zero = json!({"currency": "rub", "sellMarginLimits": {}});
        assert!(verify(&order, zero, Currency::RUB(), OrderFunding::Margin).is_err());
    }
}

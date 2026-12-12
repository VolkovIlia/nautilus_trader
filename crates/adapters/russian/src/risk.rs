//! Broker lot limits for sandbox spot admission and production order previews.

use anyhow::Context;
use nautilus_model::{enums::OrderSide, types::Currency};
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

pub(crate) fn verify(
    order: &PreparedOrder,
    value: Value,
    currency: Currency,
    funding: OrderFunding,
) -> anyhow::Result<i64> {
    let limits: Limits = serde_json::from_value(value)?;
    anyhow::ensure!(
        limits.currency.to_ascii_uppercase() == currency.code.as_str(),
        "broker limit currency mismatch"
    );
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
    // Omitted proto3 scalar fields represent zero available lots
    let lots = available.as_ref().map(integer).transpose()?.unwrap_or(0);
    anyhow::ensure!(
        lots >= order.lots(),
        "broker {funding:?} lot limit insufficient ({lots} available)"
    );
    Ok(lots)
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
    let (service, method) = match client.environment() {
        crate::tbank::Environment::Sandbox => ("SandboxService", "GetSandboxMaxLots"),
        crate::tbank::Environment::Production => ("OrdersService", "GetMaxLots"),
    };
    let value = client.post(service, method, body).await?;
    verify(order, value, currency, OrderFunding::OwnFunds)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use nautilus_core::UUID4;
    use nautilus_model::identifiers::ClientOrderId;
    use rust_decimal::Decimal;

    use super::*;
    use crate::orders::tests::{fixture, prepared};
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

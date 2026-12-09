//! Conservative sandbox spot admission using broker own-funds and own-position
//! limits. Margin limits are never used. A successful check is a point-in-time
//! observation, not an atomic cash reservation or a live-engine readiness proof.

use anyhow::{Context,ensure};
use nautilus_model::{enums::OrderSide,types::Currency};
use serde::Deserialize;
use serde_json::{Value,json};
use crate::{orders::{OrderInstruction,PreparedOrder},tbank::{TBankClient,integer}};

#[derive(Deserialize)]
#[serde(rename_all="camelCase")]
struct Limits {
    currency:String,
    buy_limits:Option<BuyLimits>,
    sell_limits:Option<SellLimits>,
}
#[derive(Deserialize)]
#[serde(rename_all="camelCase")]
struct BuyLimits {
    buy_max_lots:Option<Value>,
    buy_max_market_lots:Option<Value>,
}
#[derive(Deserialize)]
#[serde(rename_all="camelCase")]
struct SellLimits { sell_max_lots:Option<Value> }

fn verify(order:&PreparedOrder,value:Value,currency:Currency)->anyhow::Result<()>{
    let limits:Limits=serde_json::from_value(value)?;
    ensure!(limits.currency.to_ascii_uppercase()==currency.code.as_str(),"broker limit currency mismatch");
    let available=match order.side(){
        OrderSide::Buy=>{
            let buy=limits.buy_limits.context("own-funds buy limits unavailable")?;
            if order.instruction()==OrderInstruction::Market {buy.buy_max_market_lots} else {buy.buy_max_lots}
        }
        OrderSide::Sell=>limits.sell_limits.context("own-position sell limits unavailable")?.sell_max_lots,
    };
    // Omitted proto3 zero is conservative zero, never a margin allowance.
    let lots=available.as_ref().map(integer).transpose()?.unwrap_or(0);
    ensure!(lots>=order.lots(),"broker own-funds/position lot limit insufficient");
    Ok(())
}

pub(crate) async fn check_own_lots(client:&TBankClient,order:&PreparedOrder,currency:Currency)->anyhow::Result<()>{
    let request=order.request_body()?;
    let mut body=json!({"accountId":order.account(),"instrumentId":order.uid()});
    if let Some(price)=request.get("price"){body["price"]=price.clone();}
    let value=client.post("SandboxService","GetSandboxMaxLots",body).await?;
    verify(order,value,currency)
}

#[cfg(test)]
mod tests{
    use super::*;
    use crate::orders::tests::prepared;
    #[test]
    fn margin_capacity_never_substitutes_for_own_cash(){
        let order=prepared();
        let currency="RUB".parse().unwrap();
        let value=json!({"currency":"rub","buyLimits":{"buyMaxLots":"1"},
            "buyMarginLimits":{"buyMaxLots":"1000"}});
        assert!(verify(&order,value,currency).is_err());
        assert!(verify(&order,json!({"currency":"rub","buyLimits":{"buyMaxLots":"2"}}),currency).is_ok());
        assert!(verify(&order,json!({"currency":"usd","buyLimits":{"buyMaxLots":"2"}}),currency).is_err());
    }
}

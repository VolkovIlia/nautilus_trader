//! Futures opening collateral for a specific broker account, side and limit.

use std::time::Duration;

use anyhow::Context;
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::OrderSide,
    financial::{DatedTerms, QuantityUnit},
    identifiers::ClientOrderId,
    types::{Currency, Money},
};
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{Value, json};

use super::{InstrumentFamily, TBankInstrumentUniverse};
use crate::{
    live_instruments::{futures_margin, money},
    orders::{OrderInstruction, PreparedOrder},
    production_cash::{OrderFunding, ProductionOrderPreviewRequest},
    tbank::{Environment, TBankClient, integer},
};

/// RUB amounts for the entire requested number of lots. No account funds are reserved.
#[derive(Clone, Copy, Debug)]
pub struct FuturesOrderMargin {
    pub notional: Money,
    pub broker_notional: Money,
    pub reference_margin: Money,
    pub order_margin: Money,
    pub commission: Money,
    pub required_cash: Money,
}

impl FuturesOrderMargin {
    // The existing group budget already includes reference collateral and
    // a commission allowance. Take the higher amount for each component
    // separately so an overestimate on one leg cannot mask another.
    pub(crate) fn sandbox_surcharge(&self) -> anyhow::Result<Decimal> {
        let margin = self
            .order_margin
            .as_decimal()
            .checked_sub(self.reference_margin.as_decimal())
            .context("futures margin difference overflow")?;
        let allowance = crate::risk::sandbox_commission_allowance(self.notional.as_decimal())?;
        let fee = self
            .commission
            .as_decimal()
            .checked_sub(allowance)
            .context("futures fee difference overflow")?;
        margin
            .max(Decimal::ZERO)
            .checked_add(fee.max(Decimal::ZERO))
            .context("futures reserve difference overflow")
    }
}

impl TBankClient {
    /// Estimate opening collateral at a futures limit in exchange points.
    /// This read checks the broker's margin and fee estimates independently of
    /// position ownership, trading hours, wallet coverage and submission rights.
    ///
    /// # Errors
    /// Returns an error if terms, amounts, account access or observation times disagree.
    pub async fn futures_order_margin(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        request: &ProductionOrderPreviewRequest,
        max_age_ns: u64,
    ) -> anyhow::Result<FuturesOrderMargin> {
        self.scoped_account(account)?;
        let manifest = provider.manifest(&request.instrument_id)?;
        anyhow::ensure!(
            manifest.family == InstrumentFamily::Future
                && request.funding == OrderFunding::Margin
                && (1..=120_000_000_000).contains(&max_age_ns),
            "expected a futures margin request with a bounded observation budget"
        );
        let units = request
            .lots
            .checked_mul(i64::from(manifest.mapping.lot_size))
            .filter(|qty| *qty > 0)
            .context("invalid futures lot count")?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let first = self.account_access(account).await?;
            let item = self.verify_instrument(manifest, &provider.book).await?;
            provider.check_listing(&item)?;
            let last_trade =
                crate::lifecycle::timestamp(&item.source["instrument"]["lastTradeDate"])?;
            let at = get_atomic_clock_realtime().get_time_ns();
            anyhow::ensure!(at <= last_trade, "futures trading lifetime ended");
            let terms = provider.book.resolve(request.instrument_id, at, at)?;
            let order = PreparedOrder::prepare(
                account,
                UUID4::new(),
                ClientOrderId::from("FUTURES-MARGIN"),
                &item,
                terms,
                request.side,
                OrderInstruction::LimitDay,
                Decimal::from(units),
                Some(request.price),
                at,
                max_age_ns,
            )?;
            let (buy, sell) = futures_margin(self, &item).await?;
            let reference = if request.side == OrderSide::Buy {
                buy
            } else {
                sell
            };
            let estimate = self
                .estimate_futures_margin(&order, order.lots(), terms, reference)
                .await?;
            let last = self.account_access(account).await?;
            let end = last.window.received_at;
            first.window.validate(end, max_age_ns, max_age_ns)?;
            last.window.validate(end, max_age_ns, max_age_ns)?;
            anyhow::ensure!(
                end <= last_trade
                    && first.full_access == last.full_access
                    && first.opened_at == last.opened_at
                    && first.window.received_at <= item.observed_at
                    && at <= last.window.started_at
                    && manifest
                        .expected_activation
                        .is_some_and(|start| start <= at)
                    && manifest.expected_expiry.is_some_and(|expiry| end < expiry)
                    && provider.book.resolve(request.instrument_id, end, end)?.id == terms.id,
                "account or futures specification changed during margin estimate"
            );
            provider.retain_live_details([&item])?;
            Ok(estimate)
        })
        .await
        .context("futures margin estimate timed out")?
    }

    pub(crate) async fn estimate_futures_margin(
        &self,
        order: &PreparedOrder,
        lots: i64,
        terms: &DatedTerms,
        reference_per_lot: Decimal,
    ) -> anyhow::Result<FuturesOrderMargin> {
        anyhow::ensure!(
            (1..=order.lots()).contains(&lots),
            "invalid futures estimate size"
        );
        order.verify_futures_tick(terms)?;
        let (service, method) = match self.environment() {
            Environment::Sandbox => ("SandboxService", "GetSandboxOrderPrice"),
            Environment::Production => ("OrdersService", "GetOrderPrice"),
        };
        let request = order.request_body()?;
        let response = self.post(service, method, json!({
            "accountId":order.account(), "instrumentId":order.uid(), "price":request["price"],
            "direction":request["direction"], "quantity":lots.to_string(),
        })).await?;
        checked_margin(
            self.environment(),
            order,
            lots,
            terms,
            reference_per_lot,
            &response,
        )
    }
}

fn checked_margin(
    environment: Environment,
    order: &PreparedOrder,
    lots: i64,
    terms: &DatedTerms,
    reference_per_lot: Decimal,
    response: &Value,
) -> anyhow::Result<FuturesOrderMargin> {
    order.verify_futures_tick(terms)?;

    let rub = Currency::RUB();
    anyhow::ensure!(
        (1..=order.lots()).contains(&lots)
            && order.instrument() == terms.instrument
            && order.terms_id() == terms.id
            && Decimal::from(order.native_units(1)?) == terms.money.lot_size
            && terms.money.currency == rub
            && reference_per_lot > Decimal::ZERO
            && integer(&response["lotsRequested"])? == lots,
        "futures margin terms or lots mismatch"
    );
    let price = order.native_price().context("missing futures limit")?;
    let amount = terms.money.consideration(
        price,
        Decimal::from(order.native_units(lots)?),
        QuantityUnit::Native,
    )?;
    let notional = Decimal::try_from_i128_with_scale(amount.amount_nanos, 9)?;
    let broker_notional = money(&response["initialOrderAmount"], rub)?;
    // Production rounds the extended quantity once. Do not round the
    // exchange quote, monetary tick or per-contract value.
    let quoted = match environment {
        Environment::Sandbox => notional,
        Environment::Production => {
            notional.round_dp_with_strategy(2, RoundingStrategy::MidpointAwayFromZero)
        }
    };
    let commission = money(&response["executedCommission"], rub)?;
    let total = money(&response["totalOrderAmount"], rub)?;
    let margin = money(&response["extraFuture"]["initialMargin"], rub)?;
    let expected = match order.side() {
        OrderSide::Buy => quoted.checked_add(commission),
        OrderSide::Sell => quoted.checked_sub(commission),
    };
    anyhow::ensure!(
        quoted == broker_notional
            && expected == Some(total)
            && commission >= Decimal::ZERO
            && margin > Decimal::ZERO,
        "futures price, commission or margin mismatch"
    );

    if let Some(reported) = response.get("executedCommissionRub") {
        anyhow::ensure!(
            money(reported, rub)? == commission,
            "conflicting RUB futures commission"
        );
    }
    let reference = reference_per_lot
        .checked_mul(Decimal::from(lots))
        .context("reference margin overflow")?;
    let required = reference
        .max(margin)
        .checked_add(commission)
        .context("futures opening cost overflow")?;
    let exact = |value| Money::from_decimal_exact(value, rub);
    Ok(FuturesOrderMargin {
        notional: exact(notional)?,
        broker_notional: exact(broker_notional)?,
        reference_margin: exact(reference)?,
        order_margin: exact(margin)?,
        commission: exact(commission)?,
        required_cash: exact(required)?,
    })
}

#[cfg(test)]
mod tests {
    use nautilus_model::financial::QuoteConvention;

    use super::*;

    #[rstest::rstest]
    #[case(6427, 10695, 941_940_000, 940_000_000, 2)]
    #[case(6428, 16046, 409_240_000, 410_000_000, 3)]
    #[case(6500, 16226, 145_000_000, 150_000_000, 3)]
    fn futures_production_rounds_only_the_full_broker_notional(
        #[case] points: i64,
        #[case] units: i64,
        #[case] exact: i32,
        #[case] rounded: i32,
        #[case] lots: i64,
    ) {
        let (mut verified, mut terms) = crate::orders::tests::bond_fixture();
        verified.manifest.family = InstrumentFamily::Future;
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::new(83211, 5),
        };
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("margin"),
            &verified,
            &terms,
            OrderSide::Sell,
            OrderInstruction::LimitDay,
            Decimal::from(lots),
            Some(Decimal::new(points, 2)),
            11.into(),
            5,
        )
        .unwrap();
        let response = |nano| {
            json!({
                "lotsRequested":lots.to_string(),
                "initialOrderAmount":{"currency":"rub","units":units.to_string(),"nano":nano},
                "totalOrderAmount":{"currency":"rub","units":(units-1).to_string(),"nano":nano},
                "executedCommission":{"currency":"rub","units":"1"},
                "extraFuture":{"initialMargin":{"currency":"rub","units":"2500"}}
            })
        };
        let check = |env, nano| {
            checked_margin(
                env,
                &order,
                order.lots(),
                &terms,
                Decimal::from(800),
                &response(nano),
            )
        };
        let result = check(Environment::Production, rounded).unwrap();
        let value = |nano: i32| Decimal::from(units) + Decimal::new(i64::from(nano), 9);
        assert_eq!(result.notional.as_decimal(), value(exact));
        assert_eq!(result.broker_notional.as_decimal(), value(rounded));
        assert!(check(Environment::Production, rounded - 1).is_err());
        assert!(check(Environment::Sandbox, rounded).is_err());
        assert!(check(Environment::Sandbox, exact).is_ok());
    }

    #[rstest::rstest]
    #[case(OrderSide::Buy, 5464, 556_737_146, 10701, 289_910_970)]
    #[case(OrderSide::Sell, 6435, 748_265_298, 10690, 593_969_030)]
    fn futures_estimate_converts_points_and_checks_entire_lot_margin(
        #[case] side: OrderSide,
        #[case] deposit: i64,
        #[case] deposit_nanos: i32,
        #[case] total: i64,
        #[case] total_nanos: i32,
    ) {
        let (mut verified, mut terms) = crate::orders::tests::bond_fixture();
        verified.manifest.family = InstrumentFamily::Future;
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::new(83211, 5),
        };
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("margin"),
            &verified,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::TWO,
            Some(Decimal::new(6427, 2)),
            11.into(),
            5,
        )
        .unwrap();
        let rub =
            |units: i64, nano: i32| json!({"currency":"rub","units":units.to_string(),"nano":nano});
        let response = json!({
            "lotsRequested":"2",
            "initialOrderAmount":rub(10695,941_940_000),
            "executedCommission":rub(5,347_970_970),
            "executedCommissionRub":rub(5,347_970_970),
            "totalOrderAmount":rub(total,total_nanos),
            "extraFuture":{"initialMargin":rub(deposit,deposit_nanos)}
        });
        let check = |value: &Value, reference| {
            checked_margin(
                Environment::Sandbox,
                &order,
                order.lots(),
                &terms,
                reference,
                value,
            )
        };
        let reference = Decimal::from(1000);
        let result = check(&response, reference).unwrap();
        let remaining = |lots, value: &Value| {
            checked_margin(Environment::Sandbox, &order, lots, &terms, reference, value)
        };
        assert!(remaining(1, &response).is_err());
        let mut single = response.clone();
        single["lotsRequested"] = json!("1");
        single["initialOrderAmount"] = rub(5347, 970_970_000);
        single["totalOrderAmount"] = if side == OrderSide::Buy {
            rub(5353, 318_940_970)
        } else {
            rub(5342, 622_999_030)
        };
        let single = remaining(1, &single).unwrap();
        assert_eq!(
            single.notional.as_decimal() * Decimal::TWO,
            result.notional.as_decimal()
        );
        assert_eq!(single.reference_margin.as_decimal(), reference);
        assert_eq!(single.commission, result.commission);
        let expected = Decimal::from(deposit) + Decimal::new(i64::from(deposit_nanos), 9);
        let fee = Decimal::new(5_347_970_970, 9);
        assert_eq!(result.order_margin.as_decimal(), expected);
        assert_eq!(result.required_cash.as_decimal(), expected + fee);
        assert_eq!(
            result.sandbox_surcharge().unwrap(),
            expected - Decimal::from(2000)
        );
        let high = check(&response, Decimal::from(4000)).unwrap();
        assert_eq!(high.required_cash.as_decimal(), Decimal::from(8000) + fee);
        assert_eq!(high.sandbox_surcharge().unwrap(), Decimal::ZERO);
        let mut higher_fee = high;
        higher_fee.commission =
            Money::from_decimal_exact(fee + Decimal::new(1, 9), Currency::RUB()).unwrap();
        assert_eq!(higher_fee.sandbox_surcharge().unwrap(), Decimal::new(1, 9));

        for (path, changed) in [
            ("/lotsRequested", json!("1")),
            ("/initialOrderAmount", rub(128, 540_000_000)),
            ("/totalOrderAmount/nano", json!(total_nanos + 1)),
            ("/executedCommissionRub/nano", json!(347_970_971)),
            ("/executedCommission/currency", json!("usd")),
            ("/extraFuture/initialMargin", rub(0, 0)),
            ("/extraFuture/initialMargin/currency", json!("usd")),
            ("/extraFuture", Value::Null),
        ] {
            let mut bad = response.clone();
            *bad.pointer_mut(path).unwrap() = changed;
            assert!(check(&bad, reference).is_err(), "{path}");
        }
    }
}

//! Futures opening collateral for a specific broker account, side and limit.

use std::time::Duration;

use anyhow::Context;
use nautilus_model::{
    enums::OrderSide,
    financial::{DatedTerms, QuantityUnit},
    types::{Currency, Money},
};
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::Value;

use super::{InstrumentFamily, TBankInstrumentUniverse, derivative_price::DerivativePrice};
use crate::{
    live_instruments::{futures_margin, money},
    orders::PreparedOrder,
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
    /// Return the exact gross opening leverage as (notional, collateral) in RUB nanounits.
    /// Use the larger of exchange and broker margin. Fees consume cash separately.
    /// This ratio applies to the quoted order only.
    ///
    /// # Errors
    /// Returns an error if currencies, cash requirements or margin amounts are inconsistent.
    pub fn opening_leverage_ratio(&self) -> anyhow::Result<(i128, i128)> {
        use crate::execution::money_nanos;

        anyhow::ensure!(
            [
                self.notional,
                self.broker_notional,
                self.order_margin,
                self.reference_margin,
                self.commission,
                self.required_cash
            ]
            .iter()
            .all(|m| m.currency == Currency::RUB()),
            "expected RUB futures estimate"
        );
        let exposure = money_nanos(self.notional)?
            .checked_abs()
            .context("futures notional overflow")?;
        let reference = money_nanos(self.reference_margin)?;
        let broker = money_nanos(self.order_margin)?;
        let fee = money_nanos(self.commission)?;
        let collateral = reference.max(broker);
        anyhow::ensure!(
            reference > 0
                && broker > 0
                && fee >= 0
                && collateral.checked_add(fee) == Some(money_nanos(self.required_cash)?),
            "inconsistent opening collateral"
        );
        Ok((exposure, collateral))
    }

    // The existing group budget already includes reference collateral and
    // a commission allowance. Take the higher amount for each component
    // separately so an overestimate on one leg cannot mask another.
    pub(crate) fn sandbox_surcharge(&self) -> anyhow::Result<Decimal> {
        let margin = self
            .order_margin
            .as_decimal()
            .checked_sub(self.reference_margin.as_decimal())
            .context("futures margin difference overflow")?;
        let fee = excess_commission(self.notional.as_decimal(), self.commission.as_decimal())?;
        margin
            .max(Decimal::ZERO)
            .checked_add(fee)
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
            let quote = DerivativePrice::prepare(
                self, account, provider, manifest, request, units, max_age_ns,
            )
            .await?;
            let (buy, sell) = futures_margin(self, &quote.item).await?;
            let reference = if request.side == OrderSide::Buy {
                buy
            } else {
                sell
            };
            let estimate = self
                .estimate_futures_margin(&quote.order, quote.order.lots(), quote.terms, reference)
                .await?;
            quote.confirm(self, provider, max_age_ns).await?;
            Ok(estimate)
        })
        .await
        .context("futures margin estimate timed out")?
    }

    pub(crate) async fn sandbox_futures_surcharge(
        &self,
        order: &PreparedOrder,
        lots: i64,
        terms: &DatedTerms,
        reference: Option<Decimal>,
    ) -> anyhow::Result<(Decimal, Decimal)> {
        anyhow::ensure!(
            self.environment() == Environment::Sandbox,
            "expected sandbox futures funding"
        );

        if let Some(reference) = reference {
            let quote = self
                .estimate_futures_margin(order, lots, terms, reference)
                .await?;
            return Ok((quote.sandbox_surcharge()?, quote.commission.as_decimal()));
        }
        // A reduction requires the broker fee, without reserving another
        // opening guarantee or anticipating release of existing collateral.
        anyhow::ensure!(
            order.covers_short() || (order.side() == OrderSide::Sell && !order.opens_short()),
            "missing futures opening margin"
        );
        order.verify_futures_tick(terms)?;
        let response = self.derivative_order_price(order, lots).await?;
        let (notional, _, fee) =
            checked_amounts(self.environment(), order, lots, terms, &response)?;
        Ok((excess_commission(notional, fee)?, fee))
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
        let response = self.derivative_order_price(order, lots).await?;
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

fn excess_commission(notional: Decimal, commission: Decimal) -> anyhow::Result<Decimal> {
    let allowance = crate::risk::sandbox_commission_allowance(notional)?;
    commission
        .checked_sub(allowance)
        .map(|extra| extra.max(Decimal::ZERO))
        .context("futures fee difference overflow")
}

pub(super) fn checked_amounts(
    environment: Environment,
    order: &PreparedOrder,
    lots: i64,
    terms: &DatedTerms,
    response: &Value,
) -> anyhow::Result<(Decimal, Decimal, Decimal)> {
    order.verify_futures_tick(terms)?;

    let rub = Currency::RUB();
    anyhow::ensure!(
        (1..=order.lots()).contains(&lots)
            && order.instrument() == terms.instrument
            && order.terms_id() == terms.id
            && Decimal::from(order.native_units(1)?) == terms.money.lot_size
            && terms.money.currency == rub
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
    let expected = match order.side() {
        OrderSide::Buy => quoted.checked_add(commission),
        OrderSide::Sell => quoted.checked_sub(commission),
    };
    anyhow::ensure!(
        quoted == broker_notional && expected == Some(total) && commission >= Decimal::ZERO,
        "futures price or commission mismatch"
    );

    if let Some(reported) = response.get("executedCommissionRub") {
        anyhow::ensure!(
            money(reported, rub)? == commission,
            "conflicting RUB futures commission"
        );
    }
    Ok((notional, broker_notional, commission))
}

fn checked_margin(
    environment: Environment,
    order: &PreparedOrder,
    lots: i64,
    terms: &DatedTerms,
    reference_per_lot: Decimal,
    response: &Value,
) -> anyhow::Result<FuturesOrderMargin> {
    let (notional, broker_notional, commission) =
        checked_amounts(environment, order, lots, terms, response)?;
    let rub = Currency::RUB();
    let margin = money(&response["extraFuture"]["initialMargin"], rub)?;
    anyhow::ensure!(
        reference_per_lot > Decimal::ZERO && margin > Decimal::ZERO,
        "invalid futures margin"
    );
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
    use nautilus_core::UUID4;
    use nautilus_model::{financial::QuoteConvention, identifiers::ClientOrderId};
    use serde_json::json;

    use super::*;
    use crate::orders::OrderInstruction;

    #[rstest::rstest]
    #[case("4 RUB", "3 RUB")]
    #[case("2 RUB", "4 RUB")]
    fn opening_leverage_preserves_exact_notional_and_excludes_fees(
        #[case] reference: &str,
        #[case] broker: &str,
    ) {
        let mut quote = FuturesOrderMargin {
            notional: Money::from_decimal_exact(Decimal::new(10_000_000_001, 9), Currency::RUB())
                .unwrap(),
            broker_notional: Money::from("10 RUB"),
            order_margin: Money::from(broker),
            reference_margin: Money::from(reference),
            commission: Money::from("0.01 RUB"),
            required_cash: Money::from("4.01 RUB"),
        };
        assert_eq!(
            quote.opening_leverage_ratio().unwrap(),
            (10_000_000_001, 4_000_000_000)
        );
        quote.required_cash = Money::from("4 RUB");
        assert!(quote.opening_leverage_ratio().is_err());
        quote.required_cash = Money::from("4.01 RUB");
        quote.commission = Money::from("0.01 USD");
        assert!(quote.opening_leverage_ratio().is_err());
    }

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
        let mut reduction = single.clone();
        reduction.as_object_mut().unwrap().remove("extraFuture");
        let (notional, _, commission) =
            checked_amounts(Environment::Sandbox, &order, 1, &terms, &reduction).unwrap();
        assert_eq!(
            excess_commission(notional, commission).unwrap(),
            Decimal::new(2_673_985_485, 9)
        );
        assert!(remaining(1, &reduction).is_err());
        assert!(checked_amounts(Environment::Sandbox, &order, 2, &terms, &reduction).is_err());
        reduction["executedCommissionRub"]["nano"] = json!(347_970_971);
        assert!(checked_amounts(Environment::Sandbox, &order, 1, &terms, &reduction).is_err());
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

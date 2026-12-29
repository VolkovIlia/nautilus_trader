//! Sandbox price evidence for a native bond order or replacement.

use serde_json::Value;

use super::*;

pub(super) async fn confirm_price(
    client: &TBankClient,
    order: &PreparedOrder,
    verified: &VerifiedInstrument,
    scope: &ClassScope,
    admitted_accrual: Decimal,
    start: UnixNanos,
) -> anyhow::Result<()> {
    let at = clock();
    verified.require_bond_window(start, at)?;
    let terms = scope.book.resolve(order.instrument(), at, at)?;
    let remaining = order.dispatch_time_left(at, scope.max_age_ns, Some(&scope.book))?;
    anyhow::ensure!(
        order.matches_listing(verified) && verified.bond_accrued()? == admitted_accrual,
        "bond changed since risk admission"
    );
    tokio::time::timeout(
        remaining,
        Box::pin(async {
            let response = client.sandbox_bond_price_response(order, terms).await?;
            let current = verified.refreshed(client, &scope.book).await?;
            current.require_bond_window(start, clock())?;
            verify_price(order, &current, terms, admitted_accrual, response)
        }),
    )
    .await
    .context("sandbox bond estimate exceeded order lifetime")?
}

fn verify_price(
    order: &PreparedOrder,
    current: &VerifiedInstrument,
    terms: &DatedTerms,
    admitted_accrual: Decimal,
    response: Value,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        current.manifest.family == InstrumentFamily::Bond
            && order.matches_listing(current)
            && order.terms_id() == current.terms_id
            && current.terms_id == terms.id
            && terms.instrument == order.instrument()
            && current.bond_accrued()? == admitted_accrual
            && current.api_trade_available
            && match order.side() {
                OrderSide::Buy => current.buy_available,
                OrderSide::Sell => current.sell_available,
            },
        "sandbox bond terms or permissions changed during estimate"
    );
    let economics = bond_economics(
        current,
        terms,
        order.side(),
        Decimal::from(order.native_units(order.lots())?),
        order.native_price().context("missing sandbox bond limit")?,
    )?;
    let amounts = economics.consideration;
    let quote = crate::production_cash::verify_cash_amounts(
        order,
        response,
        amounts.clean.amount_nanos,
        Some(Environment::Sandbox),
    )?;
    let fee_bound = match order.side() {
        OrderSide::Buy => economics.cash_required.checked_sub(amounts.dirty()?)?,
        OrderSide::Sell => economics.cash_required,
    };
    anyhow::ensure!(
        fee_bound.currency == Currency::RUB()
            && crate::execution::money_nanos(quote.commission)? <= fee_bound.amount_nanos
            && crate::execution::money_nanos(
                quote
                    .accrued_interest
                    .context("missing sandbox bond interest")?
            )? == amounts.accrued.amount_nanos,
        "sandbox bond estimate exceeds reserved fee or disagrees with accrued interest"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[rstest::rstest]
    #[case::day(OrderInstruction::LimitDay)]
    #[case::ioc(OrderInstruction::LimitIoc)]
    #[case::fok(OrderInstruction::LimitFok)]
    fn sandbox_bond_estimate_preserves_points_and_checks_the_entire_order(
        #[case] instruction: OrderInstruction,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    ) {
        let (mut verified, mut terms) = crate::orders::tests::bond_fixture();
        verified.manifest.mapping.lot_size = 2;
        terms.money.lot_size = Decimal::TWO;
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("BOND"),
            &verified,
            &terms,
            side,
            instruction,
            Decimal::from(6),
            Some(Decimal::from(91)),
            11.into(),
            10,
        )
        .unwrap();
        assert_eq!(order.lots(), 3);
        assert!(order.production_bond_nominal().is_none());
        assert_eq!(order.class_unit_limit(&terms).unwrap()["units"], "910");
        assert_eq!(order.request_body().unwrap()["price"]["units"], "91");
        let rub = |units: i64| json!({"currency":"rub","units":units.to_string(),"nano":0});
        let response = |lots: i64, principal: i64, interest: i64, fee: i64| {
            let net = principal + interest + if side == OrderSide::Buy { fee } else { -fee };
            json!({
                "lotsRequested":lots.to_string(), "initialOrderAmount":rub(principal),
                "executedCommission":rub(fee), "totalOrderAmount":rub(net),
                "extraBond":{"aciValue":rub(interest)}
            })
        };
        let check = |issue, value| verify_price(&order, issue, &terms, Decimal::TWO, value);
        let valid = response(3, 5460, 12, 2);
        check(&verified, valid.clone()).unwrap();
        for wrong in [
            response(2, 5460, 12, 2),
            response(3, 546, 12, 2),
            response(3, 5460, 2, 2),
            response(3, 5460, 36, 2),
            response(3, 5460, 12, 3),
        ] {
            assert!(check(&verified, wrong).is_err());
        }
        let mut changed = verified.clone();
        changed.source["instrument"]["aciValue"] = rub(1);
        assert!(check(&changed, response(3, 5460, 6, 2)).is_err());
        let mut closed = verified.clone();
        closed.api_trade_available = false;
        assert!(check(&closed, valid.clone()).is_err());
        let mut wrong = valid;
        wrong["totalOrderAmount"] = rub(5472);
        assert!(check(&verified, wrong).is_err());
    }
}

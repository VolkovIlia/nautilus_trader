//! Broker averages are custody observations. Only executions establish journal cost.

use std::time::Duration;

use nautilus_model::enums::AvgPxReconciliation;

use super::*;

// PortfolioPosition.average_position_price can lag a trade by up to one second.
// https://developer.tbank.ru/invest/services/operations/methods
const REFRESH_NS: u64 = 1_000_000_000;

impl PortfolioRow {
    pub(super) fn reported_average(&self, item: &VerifiedInstrument) -> Option<Decimal> {
        let unit = match item.manifest.family {
            InstrumentFamily::Future => "pt.",
            InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Option => {
                item.source["instrument"]["currency"].as_str()?
            }
            // Bond cash costs and delivery wallet averages are not native quotes.
            InstrumentFamily::Bond | InstrumentFamily::Currency => return None,
        };
        let wire = WireMoney::deserialize(self.average_position_price.as_ref()?).ok()?;
        if unit.is_empty() || !wire.currency.eq_ignore_ascii_case(unit) {
            return None;
        }
        let price = wire.value.decimal().ok()?;
        (price > Decimal::ZERO).then_some(price)
    }
}

impl AccountObservation {
    pub(super) async fn wait_for_average_refresh(&self, max_age_ns: u64) {
        if self.reported_averages.is_empty() {
            return;
        }
        let at = now().as_u64();
        let elapsed = at.saturating_sub(self.portfolio_window.received_at.as_u64());
        let wait = REFRESH_NS.saturating_sub(elapsed);
        let spent = at.saturating_sub(self.positions_window.started_at.as_u64());
        // Leave at least the first observation's duration for a second read.
        if wait > 0 && wait < max_age_ns.saturating_sub(spent.saturating_mul(2)) {
            tokio::time::sleep(Duration::from_nanos(wait)).await;
        }
    }

    // Only attach prices after both complete inventories have converged.
    pub(super) fn attach_reported_averages(
        &self,
        before: &Self,
        reports: &mut [PositionStatusReport],
    ) {
        for report in reports {
            if !report.is_flat()
                && report.avg_px_open.is_none()
                && let Some(average) = self.stable_average(before, report.instrument_id)
            {
                report.avg_px_open = Some(average);
                report.avg_px_open_reconciliation = AvgPxReconciliation::OpeningOnly;
            }
        }
    }

    pub(crate) fn stable_average(&self, before: &Self, id: InstrumentId) -> Option<Decimal> {
        let spacing = self
            .portfolio_window
            .started_at
            .as_u64()
            .saturating_sub(before.portfolio_window.received_at.as_u64());

        let average = *self.reported_averages.get(&id)?;
        (spacing >= REFRESH_NS && before.reported_averages.get(&id) == Some(&average))
            .then_some(average)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::accounts::tests::window;

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, "pt.", true)]
    #[case(InstrumentFamily::Future, "rub", false)]
    #[case(InstrumentFamily::Option, "rub", true)]
    #[case(InstrumentFamily::Option, "pt.", false)]
    #[case(InstrumentFamily::Share, "RUB", true)]
    #[case(InstrumentFamily::Fund, "usd", false)]
    #[case(InstrumentFamily::Bond, "rub", false)]
    #[case(InstrumentFamily::Currency, "rub", false)]
    fn reported_average_requires_native_units(
        #[case] family: InstrumentFamily,
        #[case] currency: &str,
        #[case] accepted: bool,
    ) {
        let (mut verified, _) = crate::orders::tests::fixture();
        verified.manifest.family = family;
        verified.source = json!({"instrument":{"currency":"rub"}});
        let read = |value: Value| {
            let row = PortfolioRow::deserialize(json!({
                "instrumentUid":"uid","positionUid":"pos","instrumentType":"futures",
                "quantity":{"units":"1"}, "averagePositionPrice":value,
                "averagePositionPricePt":{"units":"2"},
                "averagePositionPriceFifo":{"currency":"rub","units":"3"},
                "currentPrice":{"currency":"rub","units":"4"}
            }))
            .unwrap();
            row.reported_average(&verified)
        };
        let observed = read(json!({"currency":currency,"units":"12","nano":1}));
        assert_eq!(
            observed,
            accepted.then_some(Decimal::new(12_000_000_001, 9))
        );

        for value in [
            Value::Null,
            json!({"currency":currency,"units":"0"}),
            json!({"currency":currency,"units":"-1"}),
            json!({"currency":currency,"units":"1","nano":-1}),
            json!({"currency":currency,"units":"bad"}),
        ] {
            assert!(read(value).is_none());
        }
    }

    #[rstest::rstest]
    #[case(-2)]
    #[case(1)]
    fn derivative_average_requires_two_stable_portfolio_reads(#[case] qty: i64) {
        let (mut item, _) = crate::orders::tests::fixture();
        item.manifest.family = InstrumentFamily::Future;
        let items = [item];
        let id = AccountId::from("TBANK_SANDBOX-a");
        let read = |at, nano| {
            decode(
                "a",
                json!({"accountId":"a","futures":[{"instrumentUid":"uid","positionUid":"pos","balance":qty.to_string()}]}),
                json!({"accountId":"a","positions":[{
                    "instrumentUid":"uid","positionUid":"pos","instrumentType":"futures",
                    "quantity":{"units":qty.to_string()},
                    "averagePositionPrice":{"currency":"pt.","units":"27729","nano":nano}
                }]}),
                &items,
                (window(at,at+1),window(at+1,at+2)),
            ).unwrap()
        };
        let before = read(1, 1);
        let report = |at, nano| {
            let after = read(at, nano);
            before
                .verify_convergence(&after, (at + 3).into(), 2 * REFRESH_NS, REFRESH_NS)
                .unwrap();
            let mut reports = after.security_position_reports(id, &items, None).unwrap();
            after.attach_reported_averages(&before, &mut reports);
            reports.pop().unwrap()
        };
        assert!(report(REFRESH_NS + 1, 1).avg_px_open.is_none());
        assert!(report(REFRESH_NS + 2, 2).avg_px_open.is_none());
        let stable = report(REFRESH_NS + 2, 1);
        assert_eq!(stable.signed_decimal_qty, Decimal::from(qty));
        assert_eq!(
            stable.avg_px_open,
            Some(Decimal::new(27_729_000_000_001, 9))
        );
        assert_eq!(
            stable.avg_px_open_reconciliation,
            AvgPxReconciliation::OpeningOnly
        );
    }
}

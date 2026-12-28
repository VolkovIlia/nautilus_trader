//! Read-only RUB estimates independent of order admission and available buying power.

use std::time::Duration;

use anyhow::Context;
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    financial::{DatedTerms, QuoteConvention},
    identifiers::ClientOrderId,
    types::Currency,
};
use rust_decimal::Decimal;

use super::{InstrumentFamily, TBankInstrumentUniverse, VerifiedInstrument};
use crate::{
    orders::{OrderInstruction, PreparedOrder},
    production_cash::{
        CashOrderPrice, OrderFunding, ProductionCashAudit, ProductionOrderPreview,
        ProductionOrderPreviewRequest, verify_cash_coverage, verify_cash_price,
    },
    tbank::{Environment, TBankClient},
};

impl TBankClient {
    /// Estimate a whole-lot share, fund or bond limit without submitting an order.
    /// Prices are RUB per unit for equities and clean percentages for bonds.
    /// No session availability, ownership, cash coverage or order permission is inferred.
    ///
    /// # Errors
    /// Returns an error if terms are unsupported, observations are stale or amounts disagree.
    pub async fn cash_order_price(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        request: &ProductionOrderPreviewRequest,
        max_age_ns: u64,
    ) -> anyhow::Result<CashOrderPrice> {
        let (price, _, _) = self
            .cash_price_and_order(account, provider, request, max_age_ns)
            .await?;
        Ok(price)
    }

    /// Check a DAY limit against broker capacity and an unencumbered RUB account.
    /// No order is sent and no funds or securities are reserved.
    ///
    /// # Errors
    /// Returns an error if inventory is incomplete, terms change, orders remain open,
    /// trading is unavailable, coverage is insufficient or estimates disagree.
    pub async fn preview_cash_order(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        request: &ProductionOrderPreviewRequest,
        max_age_ns: u64,
    ) -> anyhow::Result<ProductionOrderPreview> {
        self.cash_request_units(account, provider, request, max_age_ns)?;
        provider.check_position_scope()?;
        provider.check_spot_inventory()?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let access = self.account_access(account).await?;
            let verified = provider.verify_all(self).await?;
            let item = verified
                .iter()
                .find(|row| row.manifest.mapping.instrument == request.instrument_id)
                .context("cash preview instrument missing")?;
            self.require_quiet_account(account).await?;
            let before = self.account_observation(account, &verified).await?;
            let left = self.account_withdrawal(account).await?;
            let (price, order, quoted) = self
                .cash_price_and_order(account, provider, request, max_age_ns)
                .await?;
            anyhow::ensure!(
                order.matches_listing(item) && order.terms_id() == item.terms_id,
                "cash preview terms changed"
            );
            let max_lots = crate::risk::check_own_lots(self, &order, Currency::RUB()).await?;
            self.trading_status(&item.manifest.mapping)
                .await?
                .require_exchange_order(OrderInstruction::LimitDay)?;
            let inventory = self.account_observation(account, &verified).await?;
            let right = self.account_withdrawal(account).await?;
            self.require_quiet_account(account).await?;
            let last = self.account_access(account).await?;
            let end = last.window.received_at;
            access.window.validate(end, max_age_ns, max_age_ns)?;
            anyhow::ensure!(
                access.opened_at == last.opened_at
                    && access.full_access == last.full_access
                    && access.window.received_at <= before.positions_window.started_at
                    && left.window.received_at <= order.prepared_at()
                    && order.prepared_at() <= inventory.positions_window.started_at
                    && right.window.received_at <= last.window.started_at,
                "account changed or cash preview observations out of order"
            );
            provider.check_inventory_terms(&verified, end)?;
            if item.manifest.family == InstrumentFamily::Bond {
                item.require_bond_window(access.window.started_at, end)?;
                verify_interest(item, &quoted, &price)?;
            }
            let balance = crate::accounts::unencumbered_cash_balance(
                &before, &left, &inventory, &right, end, max_age_ns,
            )?;
            let preview = price.into_preview(request.funding, max_lots);
            verify_cash_coverage(
                &ProductionCashAudit {
                    access,
                    balance,
                    inventory,
                },
                &order,
                &preview,
            )?;
            Ok(preview)
        })
        .await
        .context("cash preview exceeded observation budget")?
    }

    fn cash_request_units(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        request: &ProductionOrderPreviewRequest,
        max_age_ns: u64,
    ) -> anyhow::Result<i64> {
        self.scoped_account(account)?;
        provider.check_fx_environment(self)?;
        let manifest = provider.manifest(&request.instrument_id)?;
        anyhow::ensure!(
            matches!(
                manifest.family,
                InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
            ) && request.funding == OrderFunding::OwnFunds
                && (1..=120_000_000_000).contains(&max_age_ns),
            "expected a cash security and a bounded observation budget"
        );
        let units = request
            .lots
            .checked_mul(i64::from(manifest.mapping.lot_size))
            .filter(|qty| *qty > 0 && request.price > Decimal::ZERO)
            .context("invalid cash price or lot count")?;
        Ok(units)
    }

    async fn cash_price_and_order(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        request: &ProductionOrderPreviewRequest,
        max_age_ns: u64,
    ) -> anyhow::Result<(CashOrderPrice, PreparedOrder, VerifiedInstrument)> {
        let units = self.cash_request_units(account, provider, request, max_age_ns)?;
        let manifest = provider.manifest(&request.instrument_id)?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let first = self.account_access(account).await?;
            let boards = provider.refresh_boards(self, &[manifest]).await?;
            let book = provider.current_book();
            let item = self.verify_instrument(manifest, &book).await?;
            provider.check_listing(&item)?;
            let observed_at = item.observed_at;
            let at = get_atomic_clock_realtime().get_time_ns();
            let terms = book.resolve(request.instrument_id, at, at)?;
            anyhow::ensure!(
                terms.money.currency == Currency::RUB(),
                "RUB settlement required"
            );
            let mut order = PreparedOrder::prepare(
                account,
                UUID4::new(),
                ClientOrderId::from("CASH-PRICE"),
                &item,
                terms,
                request.side,
                OrderInstruction::LimitDay,
                Decimal::from(units),
                Some(request.price),
                at,
                max_age_ns,
            )?;
            let bond = manifest.family == InstrumentFamily::Bond;
            if bond {
                order = order.with_production_bond_nominal(bond_nominal(&item, terms, at)?)?;
            }
            let response = if bond && self.environment() == Environment::Sandbox {
                self.sandbox_bond_price_response(&order, terms).await?
            } else {
                self.cash_price_response(&order).await?
            };
            let quote = verify_cash_price(&order, response)?;
            // A coupon reset during the request invalidates even a consistent
            // price response based on the previous reference.
            let current = if bond {
                let current = item.refreshed(self, &book).await?;
                verify_interest(&item, &current, &quote)?;
                provider
                    .check_refresh_accrual(self, &boards, &current, &book)
                    .await?;
                current
            } else {
                item
            };
            let last = self.account_access(account).await?;
            let end = last.window.received_at;
            first.window.validate(end, max_age_ns, max_age_ns)?;
            last.window.validate(end, max_age_ns, max_age_ns)?;
            anyhow::ensure!(
                first.full_access == last.full_access
                    && first.opened_at == last.opened_at
                    && first.window.received_at <= observed_at
                    && at <= last.window.started_at
                    && current.observed_at <= last.window.started_at
                    && book.resolve(request.instrument_id, end, end)?.id == terms.id
                    && (!bond
                        || Some(bond_nominal(&current, terms, end)?)
                            == order.production_bond_nominal()),
                "account or terms changed during cash estimate"
            );

            for board in boards.values() {
                board.check_refresh_time(end)?;
            }
            provider.check_inventory_terms(std::slice::from_ref(&current), end)?;
            provider.retain_live_details([&current])?;
            Ok((quote, order, current))
        })
        .await
        .context("cash estimate exceeded observation budget")?
    }
}

fn bond_nominal(
    item: &VerifiedInstrument,
    terms: &DatedTerms,
    at: UnixNanos,
) -> anyhow::Result<Decimal> {
    let row = &item.source["instrument"];
    anyhow::ensure!(
        row["indexedNominalFlag"] == false,
        "cash price requires an explicitly non-indexed nominal"
    );
    let face = item.production_bond_history_nominal()?;
    item.require_bond_window(at, at)?;
    anyhow::ensure!(
        terms.id == item.terms_id
            && terms.money.quotation
                == (QuoteConvention::CleanPercent {
                    nominal: face,
                    nominal_currency: Currency::RUB(),
                    nominal_fx: None,
                })
            && item.bond_accrued()? >= Decimal::ZERO,
        "bond lifecycle or principal conflicts with cash estimate"
    );
    Ok(face)
}

fn verify_interest(
    original: &VerifiedInstrument,
    current: &VerifiedInstrument,
    quote: &CashOrderPrice,
) -> anyhow::Result<()> {
    let interest = original.bond_accrued()?;
    let quoted = quote
        .accrued_interest
        .context("missing quoted bond interest")?;
    anyhow::ensure!(
        current.bond_accrued()? == interest
            && quoted.currency == Currency::RUB()
            && interest.checked_mul(Decimal::from(quote.lots)) == Some(quoted.as_decimal()),
        "bond interest changed or conflicts with cash estimate"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use nautilus_model::types::Money;
    use serde_json::json;

    use super::*;

    #[rstest::rstest]
    #[case::fixed(false)]
    #[case::floating(true)]
    fn cash_price_checks_bond_terms_and_interest_across_quote(#[case] floating: bool) {
        let (mut issue, terms) = crate::orders::tests::bond_fixture();
        let row = &mut issue.source["instrument"];
        row["placementDate"] = json!("1970-01-01T00:00:00.000000005Z");
        row["maturityDate"] = json!("1970-01-01T00:00:00.000000020Z");
        row["floatingCouponFlag"] = json!(floating);
        assert!(bond_nominal(&issue, &terms, 10.into()).is_err());
        issue.source["instrument"]["indexedNominalFlag"] = json!(false);
        assert_eq!(
            bond_nominal(&issue, &terms, 10.into()).unwrap(),
            Decimal::from(1000)
        );
        assert_eq!(issue.production_bond_order_nominal().is_ok(), !floating);
        assert!(bond_nominal(&issue, &terms, 4.into()).is_err());
        assert!(bond_nominal(&issue, &terms, 20.into()).is_err());
        let mut quote = CashOrderPrice {
            lots: 3,
            principal: Money::from("3000 RUB"),
            accrued_interest: Some(Money::from("6 RUB")),
            commission: Money::from("1 RUB"),
            estimated_cash_movement: Money::from("3007 RUB"),
        };
        verify_interest(&issue, &issue, &quote).unwrap();
        let mut reset = issue.clone();
        reset.source["instrument"]["aciValue"]["units"] = json!("0");
        assert!(verify_interest(&issue, &reset, &quote).is_err());
        quote.accrued_interest = Some(Money::from_str_exact("6.000000001 RUB").unwrap());
        assert!(verify_interest(&issue, &issue, &quote).is_err());
        issue.source["instrument"]["indexedNominalFlag"] = json!(true);
        assert!(bond_nominal(&issue, &terms, 10.into()).is_err());
    }
}

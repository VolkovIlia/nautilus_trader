//! Read-only estimates sharing one observed derivative wallet.

use std::time::Duration;

use anyhow::Context;
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::OrderSide,
    financial::DatedTerms,
    identifiers::{AccountId, ClientOrderId, InstrumentId},
    types::{Currency, Money},
};
use rust_decimal::Decimal;

use super::{
    InstrumentFamily, TBankInstrumentUniverse, VerifiedInstrument, futures::checked_amounts,
};
use crate::{
    live_instruments::futures_margin,
    orders::{OrderInstruction, PreparedOrder},
    production_cash::{OrderFunding, ProductionOrderPreviewRequest},
    risk::priced_capacity,
    tbank::TBankClient,
};

/// One limit order in a sequential estimate. Positions are signed native units.
/// Broker lot limits apply to this listing independently of the batch.
#[derive(Clone, Copy, Debug)]
pub struct DerivativeOrderPreview {
    pub account_id: AccountId,
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub lots: i64,
    pub max_lots: i64,
    pub position_units: i64,
    pub projected_units: i64,
    /// Additional cash including the quoted commission.
    pub required_cash: Money,
    /// Free RUB after this and all preceding estimates.
    pub remaining_cash: Money,
    pub commission: Money,
    pub exchange_limit_orders: bool,
    pub observed_at: UnixNanos,
}

struct Estimate {
    position_units: i64,
    projected_units: i64,
    max_lots: i64,
    required_cash: Money,
    remaining_cash: Money,
    commission: Money,
}

impl TBankInstrumentUniverse {
    pub(crate) fn derivative_funding(&self, id: InstrumentId) -> anyhow::Result<OrderFunding> {
        self.manifest(&id)?.family.derivative_funding()
    }
}

impl super::InstrumentManifest {
    pub(crate) fn derivative_request_units(
        &self,
        request: &ProductionOrderPreviewRequest,
    ) -> anyhow::Result<i64> {
        anyhow::ensure!(
            request.instrument_id == self.mapping.instrument,
            "instrument outside derivative inventory"
        );
        anyhow::ensure!(
            request.funding == self.family.derivative_funding()?,
            "incorrect derivative funding"
        );
        anyhow::ensure!(
            self.family != InstrumentFamily::Option || request.price > Decimal::ZERO,
            "invalid option price"
        );
        request
            .lots
            .checked_mul(i64::from(self.mapping.lot_size))
            .filter(|n| *n > 0)
            .context("invalid derivative lot count")
    }
}

impl InstrumentFamily {
    pub(crate) fn derivative_funding(self) -> anyhow::Result<OrderFunding> {
        match self {
            Self::Future => Ok(OrderFunding::Margin),
            Self::Option => Ok(OrderFunding::OwnFunds),
            _ => anyhow::bail!("expected a future or option"),
        }
    }
}

fn project(
    held: i64,
    side: OrderSide,
    units: i64,
    lot: u32,
    future: bool,
    shortable: bool,
) -> anyhow::Result<i64> {
    anyhow::ensure!(
        lot > 0 && held % i64::from(lot) == 0 && units > 0 && units % i64::from(lot) == 0,
        "invalid derivative lot alignment"
    );
    let next = match side {
        OrderSide::Buy => held.checked_add(units),
        OrderSide::Sell => held.checked_sub(units),
    }
    .context("derivative position overflow")?;
    anyhow::ensure!(
        held == 0 || next == 0 || held.signum() == next.signum(),
        "derivative reversal requires separate orders"
    );
    anyhow::ensure!(
        future || (held >= 0 && next >= 0),
        "uncovered option position"
    );
    anyhow::ensure!(
        next >= 0 || next > held || shortable,
        "short futures unavailable"
    );
    Ok(next)
}

fn debit(free: Money, cost: Money) -> anyhow::Result<Money> {
    let remaining = free
        .as_decimal()
        .checked_sub(cost.as_decimal())
        .context("derivative budget overflow")?;
    anyhow::ensure!(
        cost.as_decimal() >= Decimal::ZERO && remaining >= Decimal::ZERO,
        "insufficient derivative cash or invalid debit"
    );
    Ok(Money::from_decimal_exact(remaining, Currency::RUB())?)
}

impl TBankClient {
    async fn derivative_cost(
        &self,
        item: &VerifiedInstrument,
        terms: &DatedTerms,
        order: &PreparedOrder,
        increasing: bool,
    ) -> anyhow::Result<(Money, Money)> {
        let lots = order.lots();

        if item.manifest.family == InstrumentFamily::Option {
            let quote = self
                .estimate_option_premium(order, lots, item, terms)
                .await?;
            let fee = quote.commission;
            let cost = if increasing {
                let total = quote
                    .broker_premium
                    .as_decimal()
                    .checked_add(fee.as_decimal())
                    .context("option premium overflow")?;
                Money::from_decimal_exact(total, Currency::RUB())?
            } else {
                fee
            };
            return Ok((cost, fee));
        }

        if increasing {
            let (buy, sell) = futures_margin(self, item).await?;
            let reference = if order.side() == OrderSide::Buy {
                buy
            } else {
                sell
            };
            let quote = self
                .estimate_futures_margin(order, lots, terms, reference)
                .await?;
            return Ok((quote.required_cash, quote.commission));
        }
        let response = self.derivative_order_price(order, lots).await?;
        let (_, _, commission) =
            checked_amounts(self.environment(), order, lots, terms, &response)?;
        let fee = Money::from_decimal_exact(commission, Currency::RUB())?;
        Ok((fee, fee))
    }

    /// Estimate distinct derivative limits against one quiet RUB account in request order.
    /// No sale proceeds or collateral releases are credited. Exchange availability is
    /// reported separately. This does not reserve funds or authorize execution.
    ///
    /// # Errors
    /// Returns an error if observations disagree, an order reverses a position,
    /// an option sale is uncovered, terms are invalid or limits or funds are insufficient.
    pub async fn preview_derivative_orders(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        requests: &[ProductionOrderPreviewRequest],
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<DerivativeOrderPreview>> {
        let (previews, _, _) = self
            .derivative_preview_cut(account, provider, requests, max_age_ns)
            .await?;
        Ok(previews)
    }

    pub(crate) async fn derivative_preview_cut(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        requests: &[ProductionOrderPreviewRequest],
        max_age_ns: u64,
    ) -> anyhow::Result<(
        Vec<DerivativeOrderPreview>,
        crate::accounts::AccountObservation,
        crate::accounts::AccountObservation,
    )> {
        let account_id = self.scoped_account(account)?;
        provider.check_position_scope()?;
        provider.check_derivative_inventory()?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid derivative preview age budget"
        );
        anyhow::ensure!(!requests.is_empty(), "empty derivative preview");
        let mut quantities = Vec::new();
        let mut mappings = Vec::new();

        for request in requests {
            let manifest = provider.manifest(&request.instrument_id)?;
            quantities.push(manifest.derivative_request_units(request)?);
            mappings.push(manifest.mapping.clone());
        }
        crate::market::validate_snapshot_batch(&mappings)?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let first = self.account_access(account).await?;
            anyhow::ensure!(
                first.full_access,
                "derivative preview requires full account access"
            );
            let verified = provider.verify_all(self).await?;
            self.require_quiet_derivative_account(account).await?;
            let before = self.account_observation(account, &verified).await?;
            let left = self.account_withdrawal(account).await?;
            let now = || get_atomic_clock_realtime().get_time_ns();
            let balance = before.derivative_balance(&verified, &left, now(), max_age_ns)?;
            let mut free = balance.free;
            let mut estimates = Vec::new();

            for (request, units) in requests.iter().zip(quantities) {
                let instrument_id = request.instrument_id;
                let item = verified
                    .iter()
                    .find(|row| row.manifest.mapping.instrument == instrument_id)
                    .context("derivative outside verified scope")?;
                let at = now();
                anyhow::ensure!(
                    first.window.received_at <= item.observed_at
                        && item.observed_at <= before.positions_window.started_at
                        && left.window.received_at <= at,
                    "derivative observations out of order"
                );
                item.require_derivative_window(at)?;
                let terms = provider.book.resolve(instrument_id, at, at)?;
                let order = PreparedOrder::prepare(
                    account,
                    UUID4::new(),
                    ClientOrderId::from("DERIVATIVE-PREVIEW"),
                    item,
                    terms,
                    request.side,
                    OrderInstruction::LimitDay,
                    Decimal::from(units),
                    Some(request.price),
                    at,
                    max_age_ns,
                )?;
                let held = before
                    .holdings
                    .iter()
                    .find(|row| row.instrument == instrument_id)
                    .map_or(0, |row| row.quantity);
                let next = project(
                    held,
                    request.side,
                    units,
                    item.manifest.mapping.lot_size,
                    item.manifest.family == InstrumentFamily::Future,
                    item.source["instrument"]["shortEnabledFlag"].as_bool() == Some(true),
                )?;
                let max_lots = priced_capacity(self, &order, terms).await?;
                let (required_cash, commission) = self
                    .derivative_cost(
                        item,
                        terms,
                        &order,
                        next.unsigned_abs() > held.unsigned_abs(),
                    )
                    .await?;
                free = debit(free, required_cash)?;
                estimates.push((
                    item,
                    &terms.id,
                    Estimate {
                        position_units: held,
                        projected_units: next,
                        max_lots,
                        required_cash,
                        remaining_cash: free,
                        commission,
                    },
                ));
            }
            let priced_at = now();
            let after = self.account_observation(account, &verified).await?;
            let right = self.account_withdrawal(account).await?;
            self.require_quiet_derivative_account(account).await?;
            let statuses = if let [mapping] = mappings.as_slice() {
                vec![self.trading_status(mapping).await?]
            } else {
                self.trading_statuses(&mappings).await?
            };
            let last = self.account_access(account).await?;
            let end = last.window.received_at;
            first.window.validate(end, max_age_ns, max_age_ns)?;
            last.window.validate(end, max_age_ns, max_age_ns)?;
            anyhow::ensure!(
                last.full_access
                    && first.opened_at == last.opened_at
                    && statuses.len() == requests.len()
                    && left.window.received_at <= priced_at
                    && priced_at <= after.positions_window.started_at,
                "derivative account or chronology changed"
            );
            before.verify_convergence(&after, end, max_age_ns, max_age_ns)?;
            anyhow::ensure!(
                balance == after.derivative_balance(&verified, &right, end, max_age_ns)?,
                "derivative wallet changed"
            );
            let mut previews = Vec::new();

            for ((request, status), (item, terms_id, estimate)) in
                requests.iter().zip(statuses).zip(estimates)
            {
                item.require_derivative_window(end)?;
                anyhow::ensure!(
                    status.instrument == request.instrument_id
                        && right.window.received_at <= status.observed_at
                        && status.observed_at <= last.window.started_at
                        && &provider.book.resolve(request.instrument_id, end, end)?.id == terms_id,
                    "derivative status or terms changed"
                );
                previews.push(DerivativeOrderPreview {
                    account_id,
                    instrument_id: request.instrument_id,
                    side: request.side,
                    lots: request.lots,
                    max_lots: estimate.max_lots,
                    position_units: estimate.position_units,
                    projected_units: estimate.projected_units,
                    required_cash: estimate.required_cash,
                    remaining_cash: estimate.remaining_cash,
                    commission: estimate.commission,
                    exchange_limit_orders: status
                        .require_exchange_order(OrderInstruction::LimitDay)
                        .is_ok(),
                    observed_at: end,
                });
            }
            Ok((previews, before, after))
        })
        .await
        .context("derivative preview timed out")?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, OrderFunding::Margin)]
    #[case(InstrumentFamily::Option, OrderFunding::OwnFunds)]
    fn derivative_request_checks_identity_funding_and_native_units(
        #[case] family: InstrumentFamily,
        #[case] funding: OrderFunding,
    ) {
        let (item, _) = crate::orders::tests::fixture();
        let mut manifest = item.manifest;
        manifest.family = family;
        let mut request = ProductionOrderPreviewRequest {
            instrument_id: manifest.mapping.instrument,
            side: OrderSide::Buy,
            lots: 2,
            price: Decimal::ONE,
            funding,
        };
        assert_eq!(manifest.derivative_request_units(&request).unwrap(), 20);
        for lots in [0, -1, i64::MAX] {
            request.lots = lots;
            assert!(manifest.derivative_request_units(&request).is_err());
        }
        request.lots = 1;
        request.price = Decimal::ZERO;
        assert_eq!(
            manifest.derivative_request_units(&request).is_err(),
            family == InstrumentFamily::Option
        );
        request.price = Decimal::ONE;
        request.funding = if family == InstrumentFamily::Option {
            OrderFunding::Margin
        } else {
            OrderFunding::OwnFunds
        };
        assert!(manifest.derivative_request_units(&request).is_err());
        request.funding = funding;
        request.instrument_id = "OTHER.MOEX".parse().unwrap();
        assert!(manifest.derivative_request_units(&request).is_err());
    }

    #[rstest::rstest]
    fn derivative_positions_require_covered_options_and_separate_reversals() {
        use OrderSide::{Buy, Sell};
        assert_eq!(project(4, Sell, 2, 2, false, false).unwrap(), 2);
        assert_eq!(project(4, Sell, 4, 2, false, false).unwrap(), 0);
        assert_eq!(project(0, Sell, 2, 2, true, true).unwrap(), -2);
        assert_eq!(project(-4, Buy, 2, 2, true, false).unwrap(), -2);
        assert!(project(0, Sell, 2, 2, false, true).is_err());
        assert!(project(-2, Buy, 2, 2, false, true).is_err());
        assert!(project(-2, Sell, 2, 2, true, false).is_err());
        assert!(project(2, Sell, 4, 2, true, true).is_err());
        assert!(project(-2, Buy, 4, 2, true, true).is_err());
        assert!(project(1, Buy, 2, 2, true, true).is_err());
        assert!(project(i64::MAX, Buy, 1, 1, true, true).is_err());
        assert!(project(i64::MIN, Sell, 1, 1, true, true).is_err());
    }

    #[rstest::rstest]
    fn derivative_budget_rejects_reuse_and_proceeds() {
        let rub = |n| Money::from_decimal_exact(Decimal::new(n, 9), Currency::RUB()).unwrap();
        let free = rub(10_000_000_000);
        let margin = rub(6_000_000_001);
        let premium = rub(4_000_000_000);
        assert!(debit(debit(free, margin).unwrap(), premium).is_err());
        assert!(debit(debit(free, premium).unwrap(), margin).is_err());
        assert_eq!(
            debit(debit(free, margin).unwrap(), rub(3_999_999_999)).unwrap(),
            rub(0)
        );
        assert!(debit(free, rub(-1)).is_err());
    }
}

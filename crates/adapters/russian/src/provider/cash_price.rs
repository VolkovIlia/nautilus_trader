//! Indicative and funded RUB estimates without order admission or submission.

use std::{collections::HashMap, time::Duration};

use anyhow::Context;
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    financial::{DatedTerms, QuoteConvention, TermsBook},
    identifiers::ClientOrderId,
    types::Currency,
};
use rust_decimal::Decimal;

use super::{
    InstrumentFamily, TBankInstrumentUniverse, VerifiedInstrument, accrual::RubPrincipal,
    ticker_and_board,
};
use crate::{
    broker_report::{BrokerReportTask, validate_tasks},
    execution::CashListBudget,
    moex::IssBondBoard,
    orders::{OrderInstruction, PreparedOrder},
    production_cash::{
        CashOrderPrice, OrderFunding, ProductionCashAudit, ProductionOrderPreview,
        ProductionOrderPreviewRequest, verify_cash_price, verify_indexed_cash_price,
    },
    production_risk::{CashExposureLimits, ProductionCashRisk},
    tbank::{Environment, TBankClient},
};

struct CashPriceTerms<'a> {
    terms: &'a DatedTerms,
    settlement_board: Option<&'a IssBondBoard>,
}

#[derive(Clone, Copy)]
struct CashPreviewRisk<'a> {
    profile: &'a ProductionCashRisk,
    max_pages: usize,
    tasks: Option<&'a [BrokerReportTask]>,
}

impl TBankInstrumentUniverse {
    // Current settlement evidence admits a listing to an audit only.
    // Variable principal requires independent broker reports for every fill.
    fn dated_price_board<'a>(
        &self,
        boards: &'a HashMap<String, IssBondBoard>,
        item: &VerifiedInstrument,
    ) -> anyhow::Result<Option<&'a IssBondBoard>> {
        let id = item.manifest.mapping.instrument;
        match self.iss_rub_bonds.get(&id) {
            Some(RubPrincipal::Amortization { .. }) => boards
                .get(ticker_and_board(&id)?.1)
                .map(Some)
                .context("missing amortization board"),
            _ => self.indexed_price_board(boards, item),
        }
    }

    pub(super) async fn check_history_bond(
        &self,
        client: &TBankClient,
        boards: &HashMap<String, IssBondBoard>,
        item: &VerifiedInstrument,
        book: &TermsBook,
    ) -> anyhow::Result<()> {
        if let Some(board) = self.dated_price_board(boards, item)? {
            self.check_publication_accrual(client, boards, item, book)
                .await?;
            let at = get_atomic_clock_realtime().get_time_ns();
            let terms = book.resolve(item.manifest.mapping.instrument, at, at)?;
            bond_nominal(item, terms, at, Some(board))?;
        } else {
            item.production_bond_history_nominal()?;
        }
        Ok(())
    }

    fn indexed_price_board<'a>(
        &self,
        boards: &'a HashMap<String, IssBondBoard>,
        item: &VerifiedInstrument,
    ) -> anyhow::Result<Option<&'a IssBondBoard>> {
        let id = item.manifest.mapping.instrument;
        if self.iss_rub_bonds.get(&id) != Some(&RubPrincipal::Indexed) {
            return Ok(None);
        }
        boards
            .get(ticker_and_board(&id)?.1)
            .map(Some)
            .context("missing indexed bond board")
    }
}

impl TBankClient {
    /// Cap each cash preview at the submitted price in RUB nanounits on either side.
    /// Includes accrued interest and excludes commission. Covers securities and
    /// delivery previews only. Configure the execution client's limit separately.
    ///
    /// # Errors
    /// Returns an error if the limit is nonpositive or exceeds a previously set limit.
    pub fn with_cash_preview_value_limit(
        mut self,
        max_order_value_rub_nanos: i128,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            max_order_value_rub_nanos > 0
                && self
                    .cash_preview_value_limit
                    .is_none_or(|cap| max_order_value_rub_nanos <= cap),
            "invalid or increased cash preview value limit"
        );
        self.cash_preview_value_limit = Some(max_order_value_rub_nanos);
        Ok(self)
    }

    /// Estimate a whole-lot share, fund or bond limit without submitting an order.
    /// Prices are RUB per unit for equities and clean percentages for bonds.
    /// For amortizing RUB issues, use a provider discovered from the ISS bond board.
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
        let units = self.cash_request_units(account, provider, request, max_age_ns)?;
        let manifest = provider.manifest(&request.instrument_id)?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let first = self.account_access(account).await?;
            let boards = provider.refresh_boards(self, &[manifest]).await?;
            let book = provider.current_book();
            let item = self.verify_instrument(manifest, &book).await?;
            provider.check_listing(&item)?;
            let observed_at = item.observed_at;
            let settlement_board = provider.dated_price_board(&boards, &item)?;

            if settlement_board.is_some() {
                provider
                    .check_publication_accrual(self, &boards, &item, &book)
                    .await?;
            }
            let at = get_atomic_clock_realtime().get_time_ns();
            let terms = book.resolve(request.instrument_id, at, at)?;
            let (quote, order) = self
                .quote_cash_order(
                    account,
                    request,
                    units,
                    &item,
                    CashPriceTerms {
                        terms,
                        settlement_board,
                    },
                    max_age_ns,
                )
                .await?;
            let bond = manifest.family == InstrumentFamily::Bond;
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
                        || Some(bond_nominal(&current, terms, end, settlement_board)?)
                            == order.production_bond_nominal()),
                "account or terms changed during cash estimate"
            );

            for board in boards.values() {
                board.check_refresh_time(end)?;
            }
            provider.check_inventory_terms(std::slice::from_ref(&current), end)?;
            provider.retain_live_details([&current])?;
            Ok(quote)
        })
        .await
        .context("cash estimate exceeded observation budget")?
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
        let mut previews = self
            .preview_cash_orders(account, provider, std::slice::from_ref(request), max_age_ns)
            .await?;
        previews.pop().context("missing cash estimate")
    }

    /// Check distinct DAY limits against one RUB wallet in request order.
    /// No sale proceeds are available for purchases or other commissions.
    ///
    /// # Errors
    /// Returns an error if scope, coverage, availability or freshness checks fail.
    pub async fn preview_cash_orders(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        requests: &[ProductionOrderPreviewRequest],
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<ProductionOrderPreview>> {
        self.preview_cash_orders_with_limits(account, provider, requests, max_age_ns, None)
            .await
    }

    /// Check up to 16 distinct DAY limits with optional debit and gross exposure caps.
    /// Both account observations must support the full set of purchases.
    ///
    /// # Errors
    /// Returns an error if any request, observation, reservation or limit is invalid.
    pub async fn preview_cash_orders_with_limits(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        requests: &[ProductionOrderPreviewRequest],
        max_age_ns: u64,
        limits: Option<CashExposureLimits>,
    ) -> anyhow::Result<Vec<ProductionOrderPreview>> {
        self.checked_cash_previews(account, provider, requests, max_age_ns, limits, None)
            .await
    }

    /// Estimate DAY limits under an operator profile and portfolio-wide RUB caps.
    /// Requires production access and reconciles the complete cash history first.
    /// No journal is opened and a successful preview grants no trading authority.
    ///
    /// # Errors
    /// Returns an error if the scope, account observations, fees or limits disagree.
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit profile, account and audit bounds"
    )]
    pub async fn preview_cash_orders_with_profile(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        requests: &[ProductionOrderPreviewRequest],
        max_age_ns: u64,
        limits: CashExposureLimits,
        profile: &ProductionCashRisk,
        max_pages: usize,
    ) -> anyhow::Result<Vec<ProductionOrderPreview>> {
        self.checked_cash_previews(
            account,
            provider,
            requests,
            max_age_ns,
            Some(limits),
            Some(CashPreviewRisk {
                profile,
                max_pages,
                tasks: None,
            }),
        )
        .await
    }

    /// Reconcile complete broker reports before checking a profiled cash
    /// preview. Indexed fills require independent execution quotes.
    ///
    /// # Errors
    /// Returns an error if reports are incomplete, observations are stale
    /// or the account, funding or daily profile checks fail.
    #[expect(
        clippy::too_many_arguments,
        reason = "explicit profile, broker evidence and audit bounds"
    )]
    pub async fn preview_cash_orders_with_reports(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        requests: &[ProductionOrderPreviewRequest],
        max_age_ns: u64,
        limits: CashExposureLimits,
        profile: &ProductionCashRisk,
        max_pages: usize,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<Vec<ProductionOrderPreview>> {
        validate_tasks(self.environment(), account, tasks)?;
        self.checked_cash_previews(
            account,
            provider,
            requests,
            max_age_ns,
            Some(limits),
            Some(CashPreviewRisk {
                profile,
                max_pages,
                tasks: Some(tasks),
            }),
        )
        .await
    }

    async fn checked_cash_previews(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        requests: &[ProductionOrderPreviewRequest],
        max_age_ns: u64,
        limits: Option<CashExposureLimits>,
        risk: Option<CashPreviewRisk<'_>>,
    ) -> anyhow::Result<Vec<ProductionOrderPreview>> {
        if let Some(CashPreviewRisk {
            profile, max_pages, ..
        }) = risk
        {
            anyhow::ensure!(
                self.environment() == Environment::Production,
                "production endpoint required"
            );
            let scope = profile.limits.keys().copied().collect::<Vec<_>>();
            crate::execution_client::validate_production_scope(
                &provider.manifests,
                account,
                &scope,
                Some(profile),
            )?;
            profile.check_day(get_atomic_clock_realtime().get_time_ns())?;
            anyhow::ensure!(
                (1..=100).contains(&max_pages)
                    && requests
                        .iter()
                        .all(|request| profile.limits.contains_key(&request.instrument_id)),
                "cash preview outside profile or invalid history page limit"
            );
        }

        if let Some(limits) = limits {
            limits.validate()?;
        }
        anyhow::ensure!(
            (1..=crate::subscriptions::snapshot::MAX_SNAPSHOT_BATCH).contains(&requests.len()),
            "expected 1 to 16 cash limits"
        );
        let mut quantities = Vec::new();
        let mut manifests = Vec::new();
        let mut mappings = Vec::new();

        for request in requests {
            let units = self.cash_request_units(account, provider, request, max_age_ns)?;

            if let Some(CashPreviewRisk { profile, .. }) = risk {
                anyhow::ensure!(
                    profile
                        .limits
                        .get(&request.instrument_id)
                        .is_some_and(|row| units <= row.max_order_units),
                    "production order size exceeds profile"
                );
            }
            quantities.push(units);
            let manifest = provider.manifest(&request.instrument_id)?;
            manifests.push(manifest);
            mappings.push(manifest.mapping.clone());
        }
        crate::market::validate_snapshot_batch(&mappings)?;
        provider.check_position_scope()?;
        provider.check_spot_inventory()?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let history = if let Some(risk) = risk {
                let audit = if let Some(tasks) = risk.tasks {
                    let (audit, coverage) = provider
                        .audit_production_broker_reports(
                            self,
                            account,
                            max_age_ns,
                            risk.max_pages,
                            tasks,
                        )
                        .await?;
                    coverage.require_complete()?;
                    audit
                } else {
                    provider
                        .audit_production_cash_history(self, account, max_age_ns, risk.max_pages)
                        .await?
                };
                Some((audit, risk.profile))
            } else {
                None
            };
            let access = self.account_access(account).await?;
            let (verified, boards) = provider
                .verify_with_boards(self, provider.manifests.iter())
                .await?;
            self.require_quiet_account(account).await?;
            let before = self.account_observation(account, &verified).await?;
            let left = self.account_withdrawal(account).await?;
            let book = provider.current_book();
            let mut quotes = Vec::new();

            for (request, units) in requests.iter().zip(quantities) {
                let item = verified
                    .iter()
                    .find(|row| row.manifest.mapping.instrument == request.instrument_id)
                    .context("cash preview instrument missing")?;
                let settlement_board = provider.indexed_price_board(&boards, item)?;
                if settlement_board.is_some() {
                    provider
                        .check_publication_accrual(self, &boards, item, &book)
                        .await?;
                }
                let at = get_atomic_clock_realtime().get_time_ns();
                let terms = book.resolve(request.instrument_id, at, at)?;
                let (price, order) = self
                    .quote_cash_order(
                        account,
                        request,
                        units,
                        item,
                        CashPriceTerms {
                            terms,
                            settlement_board,
                        },
                        max_age_ns,
                    )
                    .await?;
                let max_lots = crate::risk::check_own_lots(self, &order, Currency::RUB()).await?;
                quotes.push((item, order, price, max_lots));
            }
            // Recheck the first issue after the last quote, including coupon changes.
            let (refreshed, current_boards) = provider
                .verify_with_boards(self, manifests.into_iter())
                .await?;
            let inventory = self.account_observation(account, &verified).await?;
            let right = self.account_withdrawal(account).await?;
            self.require_quiet_account(account).await?;
            let statuses = if let [mapping] = mappings.as_slice() {
                vec![self.trading_status(mapping).await?]
            } else {
                self.trading_statuses(&mappings).await?
            };
            let last = self.account_access(account).await?;
            let end = last.window.received_at;
            access.window.validate(end, max_age_ns, max_age_ns)?;
            last.window.validate(end, max_age_ns, max_age_ns)?;
            anyhow::ensure!(
                access.opened_at == last.opened_at
                    && access.full_access == last.full_access
                    && access.window.received_at <= before.positions_window.started_at
                    && right.window.received_at <= last.window.started_at
                    && statuses.len() == requests.len()
                    && refreshed.len() == requests.len(),
                "account changed or cash preview observations out of order"
            );
            provider.check_inventory_terms(&verified, end)?;
            let balance = crate::accounts::unencumbered_cash_balance(
                &before, &left, &inventory, &right, end, max_age_ns,
            )?;
            let mut estimates = Vec::new();

            for (((item, order, price, max_lots), current), status) in
                quotes.into_iter().zip(refreshed).zip(statuses)
            {
                status.require_exchange_order(OrderInstruction::LimitDay)?;
                current.require_order_side(order.side())?;
                anyhow::ensure!(
                    status.instrument == order.instrument()
                        && order.matches_listing(&current)
                        && order.terms_id() == current.terms_id
                        && access.window.received_at <= item.observed_at
                        && item.observed_at <= before.positions_window.started_at
                        && left.window.received_at <= order.prepared_at()
                        && order.prepared_at() <= current.observed_at
                        && current.observed_at <= inventory.positions_window.started_at
                        && right.window.received_at <= status.observed_at
                        && status.observed_at <= last.window.started_at,
                    "cash preview terms or observation window changed"
                );

                if item.manifest.family == InstrumentFamily::Bond {
                    let terms = book.resolve(order.instrument(), end, end)?;
                    item.require_bond_window(access.window.started_at, end)?;
                    let original = provider.indexed_price_board(&boards, item)?;
                    let latest = provider.indexed_price_board(&current_boards, &current)?;

                    if let Some(board) = original {
                        verify_settlement(
                            board,
                            latest.context("missing refreshed indexed board")?,
                            item,
                            end,
                        )?;
                    }
                    anyhow::ensure!(
                        Some(bond_nominal(&current, terms, end, latest)?)
                            == order.production_bond_nominal(),
                        "bond nominal changed during cash preview"
                    );
                    verify_interest(item, &current, &price)?;
                }
                estimates.push((order, price.into_preview(OrderFunding::OwnFunds, max_lots)));
            }
            let cut = ProductionCashAudit {
                access,
                balance,
                inventory,
            };
            let budget = CashListBudget::verify_previews(&before, &cut, &estimates, limits)?;

            if let Some((audit, profile)) = history {
                profile.check_day(end)?;
                audit.window.validate(end, max_age_ns, max_age_ns)?;
                budget.check_preview_profile(
                    &audit, profile, &before, &cut, &estimates, max_age_ns,
                )?;
            }
            Ok(estimates.into_iter().map(|(_, preview)| preview).collect())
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

    async fn quote_cash_order(
        &self,
        account: &str,
        request: &ProductionOrderPreviewRequest,
        units: i64,
        item: &VerifiedInstrument,
        pricing: CashPriceTerms<'_>,
        max_age_ns: u64,
    ) -> anyhow::Result<(CashOrderPrice, PreparedOrder)> {
        let terms = pricing.terms;
        let at = get_atomic_clock_realtime().get_time_ns();
        anyhow::ensure!(
            terms.money.currency == Currency::RUB(),
            "RUB settlement required"
        );
        let mut order = PreparedOrder::prepare(
            account,
            UUID4::new(),
            ClientOrderId::from("CASH-PRICE"),
            item,
            terms,
            request.side,
            OrderInstruction::LimitDay,
            Decimal::from(units),
            Some(request.price),
            at,
            max_age_ns,
        )?;
        let bond = item.manifest.family == InstrumentFamily::Bond;
        if bond {
            order = order.with_production_bond_nominal(bond_nominal(
                item,
                terms,
                at,
                pricing.settlement_board,
            )?)?;
        }
        crate::production_risk::check_cash_order_value(
            &order,
            Some(item),
            self.cash_preview_value_limit,
        )?;
        let response = if bond && self.environment() == Environment::Sandbox {
            self.sandbox_bond_price_response(&order, terms).await?
        } else {
            self.cash_price_response(&order).await?
        };
        let quote = if self.environment() == Environment::Production
            && pricing.settlement_board.is_some()
            && item.source["instrument"]["indexedNominalFlag"] == true
        {
            verify_indexed_cash_price(&order, response)?
        } else {
            verify_cash_price(&order, response, self.environment())?
        };
        Ok((quote, order))
    }
}

fn verify_settlement(
    first: &IssBondBoard,
    last: &IssBondBoard,
    item: &VerifiedInstrument,
    end: UnixNanos,
) -> anyhow::Result<()> {
    let id = item.manifest.mapping.instrument;
    first.check_refresh_time(end)?;
    last.check_refresh_time(end)?;
    anyhow::ensure!(
        first.received_at() <= last.received_at()
            && first.listing(id)?.settlement == last.listing(id)?.settlement,
        "indexed bond settlement changed during cash preview"
    );
    Ok(())
}

fn bond_nominal(
    item: &VerifiedInstrument,
    terms: &DatedTerms,
    at: UnixNanos,
    settlement_board: Option<&IssBondBoard>,
) -> anyhow::Result<Decimal> {
    let face = if let Some(board) = settlement_board {
        board.settlement_cash_nominal(item, at)?
    } else {
        anyhow::ensure!(
            item.source["instrument"]["indexedNominalFlag"] == false,
            "cash price requires a verified ISS board for indexed nominal"
        );
        item.production_bond_history_nominal()?
    };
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
        current.bond_accrued()? == interest,
        "bond interest changed during cash estimate"
    );
    anyhow::ensure!(
        quoted.currency == Currency::RUB() && quote.lots > 0,
        "invalid bond interest currency or lots"
    );
    let expected = interest
        .checked_mul(Decimal::from(quote.lots))
        .context("bond interest overflow")?;
    let actual = quoted.as_decimal();

    if expected != actual {
        // Classify precision conflicts without accepting rounding or exposing order size.
        if expected
            .checked_sub(actual)
            .is_some_and(|delta| delta.abs() < Decimal::new(1, 2))
        {
            anyhow::bail!("bond interest conflicts with cash estimate by less than one kopeck");
        }
        anyhow::bail!("bond interest conflicts with cash estimate");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use nautilus_model::types::Money;
    use serde_json::json;

    use super::*;

    #[rstest::rstest]
    #[case(InstrumentFamily::Share, 2_005_000_000_000)]
    #[case(InstrumentFamily::Fund, 2_005_000_000_000)]
    #[case(InstrumentFamily::Bond, 20_090_000_000_000)]
    #[case(InstrumentFamily::Currency, 20_050_000_000)]
    fn cash_preview_value_uses_exact_admission_units(
        #[case] family: InstrumentFamily,
        #[case] expected: i128,
    ) {
        use nautilus_model::enums::OrderSide;

        use crate::production_risk::check_cash_order_value;

        let (mut item, mut terms) = if family == InstrumentFamily::Bond {
            crate::orders::tests::bond_fixture()
        } else {
            crate::orders::tests::fixture()
        };
        item.manifest.family = family;

        if family == InstrumentFamily::Currency {
            terms.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(100),
            };
        }
        let client = TBankClient::new(Environment::Sandbox, "fixture".into(), 1).unwrap();
        assert!(client.clone().with_cash_preview_value_limit(0).is_err());
        let exact = client.with_cash_preview_value_limit(expected).unwrap();
        let lower = exact
            .clone()
            .with_cash_preview_value_limit(expected - 1)
            .unwrap()
            .with_direct_lookups();
        assert!(
            lower
                .clone()
                .with_cash_preview_value_limit(expected)
                .is_err()
        );

        for side in [OrderSide::Buy, OrderSide::Sell] {
            let mut order = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("VALUE-PREVIEW"),
                &item,
                &terms,
                side,
                OrderInstruction::LimitDay,
                Decimal::from(20),
                Some(Decimal::new(10025, 2)),
                11.into(),
                10,
            )
            .unwrap();

            if family == InstrumentFamily::Bond {
                order = order
                    .with_production_bond_nominal(Decimal::from(1000))
                    .unwrap();
            }
            check_cash_order_value(&order, Some(&item), exact.cash_preview_value_limit).unwrap();
            assert!(
                check_cash_order_value(&order, Some(&item), lower.cash_preview_value_limit)
                    .is_err()
            );
        }
    }

    #[rstest::rstest]
    #[case("1970-01-02", 825)]
    #[case("1970-01-03", 1000)]
    fn amortizing_price_requires_remaining_principal_on_settlement(
        #[case] first_payment: &str,
        #[case] remaining: i64,
    ) {
        let data = json!({"securities":{
            "columns":["SECID","BOARDID","ISIN","SECTYPE","LOTSIZE","MINSTEP","STATUS",
                "FACEVALUE","FACEUNIT","ACCRUEDINT","SETTLEDATE","CURRENCYID"],
            "data":[["SU46012RMFS9","TQOB","RU0002868001","3",1,0.001,"A",1000,"SUR",
                2,"1970-01-02","SUR"]]
        }});
        let schedule = json!({"amortizations":{
            "columns":["isin","name","issuevalue","amortdate","facevalue","initialfacevalue",
                "faceunit","valueprc","value","value_rub","data_source","secid","primary_boardid"],
            "data":[
                ["RU0002868001","issue",10000,first_payment,1000,1000,"RUB",17.5,175,175,
                    "amortization","SU46012RMFS9","TQOB"],
                ["RU0002868001","issue",10000,"1970-02-04",1000,1000,"RUB",82.5,825,825,
                    "amortization","SU46012RMFS9","TQOB"]
            ]
        }});
        let board =
            IssBondBoard::from_response(&serde_json::to_vec(&data).unwrap(), 9.into(), "TQOB")
                .unwrap();
        let id = board.listings()[0].id;
        let scheduled = board
            .clone()
            .with_amortization(id, &serde_json::to_vec(&schedule).unwrap(), 10.into())
            .unwrap();
        let (mut issue, mut terms) = crate::orders::tests::bond_fixture();
        terms.instrument = id;
        issue.manifest.mapping.instrument = id;
        let row = &mut issue.source["instrument"];
        row["placementDate"] = json!("1970-01-01T00:00:00Z");
        row["maturityDate"] = json!("1970-02-04T00:00:00Z");
        row["indexedNominalFlag"] = json!(false);
        row["amortizationFlag"] = json!(true);
        row["nominal"]["units"] = json!(remaining.to_string());
        terms.money.quotation = QuoteConvention::CleanPercent {
            nominal: Decimal::from(remaining),
            nominal_currency: Currency::RUB(),
            nominal_fx: None,
        };
        let check = |item: &VerifiedInstrument, board, at: u64| {
            bond_nominal(item, &terms, at.into(), board)
        };
        assert_eq!(
            check(&issue, Some(&scheduled), 11).unwrap(),
            Decimal::from(remaining)
        );
        assert!(check(&issue, Some(&scheduled), 9).is_err());
        assert!(check(&issue, Some(&board), 11).is_err());
        assert!(check(&issue, None, 11).is_err());
        assert!(issue.production_bond_order_nominal().is_err());
        assert!(issue.production_bond_history_nominal().is_err());
        for field in ["initialNominal", "nominal", "aciValue"] {
            let mut changed = issue.clone();
            changed.source["instrument"][field]["nano"] = json!(1);
            assert!(check(&changed, Some(&scheduled), 11).is_err());
        }
    }

    #[rstest::rstest]
    fn indexed_price_requires_verified_settlement_face_and_accrual() {
        let data = json!({"securities":{
            "columns":["SECID","BOARDID","ISIN","SECTYPE","LOTSIZE","MINSTEP","STATUS",
                "FACEVALUE","FACEUNIT","ACCRUEDINT","SETTLEDATE","CURRENCYID",
                "FACEVALUEONSETTLEDATE","FACEVALUE_TYPE"],
            "data":[["SU52004RMFS7","TQOB","RU000A103MX5","3",1,0.001,"A",1527.05,"SUR",
                10.25,"1970-01-02","SUR",1527.23,
                "\u{418}\u{43d}\u{434}\u{435}\u{43a}\u{441}\u{438}\u{440}\u{43e}\u{432}\u{430}\u{43d}\u{43d}\u{44b}\u{439}"]]
        }});
        let board =
            IssBondBoard::from_response(&serde_json::to_vec(&data).unwrap(), 9.into(), "TQOB")
                .unwrap();
        let (mut issue, mut terms) = crate::orders::tests::bond_fixture();
        terms.instrument = "SU52004RMFS7-TQOB.MOEX".parse().unwrap();
        issue.manifest.mapping.instrument = terms.instrument;
        let row = &mut issue.source["instrument"];
        row["placementDate"] = json!("1970-01-01T00:00:00Z");
        row["maturityDate"] = json!("1971-01-01T00:00:00Z");
        row["indexedNominalFlag"] = json!(true);
        row["nominal"] = json!({"currency":"rub","units":"1527","nano":230_000_000});
        row["aciValue"] = json!({"currency":"rub","units":"10","nano":250_000_000});
        let nominal = Decimal::new(152_723, 2);
        let quotation = |nominal| QuoteConvention::CleanPercent {
            nominal,
            nominal_currency: Currency::RUB(),
            nominal_fx: None,
        };
        terms.money.quotation = quotation(nominal);
        let check = |item: &VerifiedInstrument, terms: &DatedTerms, at: u64| {
            bond_nominal(item, terms, at.into(), Some(&board))
        };
        assert_eq!(check(&issue, &terms, 10).unwrap(), nominal);
        let refresh = |date: &str| {
            let mut next = data.clone();
            next["securities"]["data"][0][10] = json!(date);
            IssBondBoard::from_response(&serde_json::to_vec(&next).unwrap(), 11.into(), "TQOB")
                .unwrap()
        };
        let same = refresh("1970-01-02");
        verify_settlement(&board, &same, &issue, 12.into()).unwrap();
        assert!(verify_settlement(&same, &board, &issue, 12.into()).is_err());
        assert!(verify_settlement(&board, &same, &issue, 120_000_000_010.into()).is_err());
        let rolled = refresh("1970-01-03");
        assert!(verify_settlement(&board, &rolled, &issue, 12.into()).is_err());
        assert!(bond_nominal(&issue, &terms, 10.into(), None).is_err());
        assert!(issue.production_bond_order_nominal().is_err());
        assert!(check(&issue, &terms, 8).is_err());
        assert!(check(&issue, &terms, 120_000_000_010).is_err());

        for (field, value) in [
            ("indexedNominalFlag", json!(false)),
            ("amortizationFlag", json!(true)),
            ("maturityDate", json!("1970-01-02T00:00:00Z")),
            (
                "aciValue",
                json!({"currency":"rub","units":"10","nano":250_000_001}),
            ),
            (
                "nominal",
                json!({"currency":"rub","units":"1527","nano":50_000_000}),
            ),
        ] {
            let mut changed = issue.clone();
            changed.source["instrument"][field] = value;
            assert!(check(&changed, &terms, 10).is_err(), "{field}");
        }
        terms.money.quotation = quotation(Decimal::new(152_705, 2));
        assert!(check(&issue, &terms, 10).is_err());
    }

    #[rstest::rstest]
    #[case::fixed(false)]
    #[case::floating(true)]
    fn cash_price_checks_bond_terms_and_interest_across_quote(#[case] floating: bool) {
        let (mut issue, terms) = crate::orders::tests::bond_fixture();
        let row = &mut issue.source["instrument"];
        row["placementDate"] = json!("1970-01-01T00:00:00.000000005Z");
        row["maturityDate"] = json!("1970-01-01T00:00:00.000000020Z");
        row["floatingCouponFlag"] = json!(floating);
        assert!(bond_nominal(&issue, &terms, 10.into(), None).is_err());
        issue.source["instrument"]["indexedNominalFlag"] = json!(false);
        assert_eq!(
            bond_nominal(&issue, &terms, 10.into(), None).unwrap(),
            Decimal::from(1000)
        );
        assert_eq!(
            issue.production_bond_order_nominal().unwrap(),
            Decimal::from(1000)
        );
        assert!(bond_nominal(&issue, &terms, 4.into(), None).is_err());
        assert!(bond_nominal(&issue, &terms, 20.into(), None).is_err());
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
        let conflict = |instrument: &VerifiedInstrument, price: &CashOrderPrice| {
            verify_interest(&issue, instrument, price)
                .unwrap_err()
                .to_string()
        };
        assert_eq!(
            conflict(&reset, &quote),
            "bond interest changed during cash estimate"
        );
        assert_eq!(
            conflict(&issue, &quote),
            "bond interest conflicts with cash estimate by less than one kopeck"
        );

        for amount in ["5.99 RUB", "6.01 RUB"] {
            quote.accrued_interest = Some(Money::from_str_exact(amount).unwrap());
            assert_eq!(
                conflict(&issue, &quote),
                "bond interest conflicts with cash estimate"
            );
        }
        quote.accrued_interest = Some(Money::from("0 RUB"));
        quote.lots = 0;
        assert!(verify_interest(&issue, &issue, &quote).is_err());
        issue.source["instrument"]["indexedNominalFlag"] = json!(true);
        assert!(bond_nominal(&issue, &terms, 10.into(), None).is_err());
    }
}

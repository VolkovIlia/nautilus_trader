//! Read-only broker observations for one configured account and listing.

use std::{collections::BTreeMap, time::Duration};

use anyhow::Context;
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::OrderSide,
    identifiers::{AccountId, ClientOrderId, InstrumentId},
    instruments::InstrumentAny,
    types::Currency,
};
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::{Value, json};

use super::{InstrumentFamily, LotLimits, TBankInstrumentUniverse, VerifiedInstrument};
use crate::{
    accounts::AccountAccess,
    live_instruments,
    market::TradingStatus,
    orders::{OrderInstruction, PreparedOrder},
    production_cash::{OrderFunding, ProductionOrderPreview, ProductionOrderPreviewRequest},
    production_risk::{CashExposureLimits, PurchaseCost},
    reconciliation,
    risk::reported_limits,
    tbank::{Environment, TBankClient},
};

/// A successful read of the named broker method in the selected environment.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadVerification {
    SandboxVerified,
    ProductionVerified,
}

/// One failed prerequisite for preparing an order from an account observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderConstraint {
    AccountAccess,
    InstrumentApi,
    Direction,
    ContractLifetime,
    /// The listing cannot establish the nominal or accrued interest for this cash route.
    BondTerms,
    OrderFamily,
    SubmissionDay,
    ExchangePermission,
    /// A futures short entry needs explicit permission in the refreshed listing.
    ShortPermission,
    MissingLotLimit,
    ZeroLotLimit,
}

/// Snapshot of the checks that can be performed without a price, strategy or position.
/// An empty constraint list grants no execution authority.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct OrderCapability {
    pub instruction: OrderInstruction,
    pub side: OrderSide,
    pub funding: OrderFunding,
    /// Unadjusted broker capacity, even if another prerequisite failed.
    pub reported_lots: Option<i64>,
    pub constraints: Vec<OrderConstraint>,
}

/// Independent broker reads within a bounded interval. These observations
/// neither reserve funds nor grant order admission to a strategy.
#[derive(Clone, Debug, Serialize)]
pub struct InstrumentCapabilities {
    pub account_id: AccountId,
    pub instrument_id: InstrumentId,
    pub uid: String,
    pub board: String,
    pub instrument_class: &'static str,
    pub environment: Environment,
    pub terms_id: String,
    pub currency: Currency,
    pub lot_size: u32,
    pub started_at: UnixNanos,
    pub reference_at: UnixNanos,
    pub limits_at: UnixNanos,
    pub received_at: UnixNanos,
    pub full_access: bool,
    pub api_trade_available: bool,
    /// Contract lifetime at receipt, independent of broker permission and exchange phase.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub within_derivative_lifetime: Option<bool>,
    pub buy_available: bool,
    pub sell_available: bool,
    /// Raw broker permission. Only a positive value permits a new futures short.
    pub short_enabled: Option<bool>,
    pub trading_status: TradingStatus,
    /// Exchange phase and broker API flags only, independent of wallet limits.
    pub exchange_limit_orders: bool,
    pub exchange_market_orders: bool,
    pub own_funds: LotLimits,
    pub margin: LotLimits,
    /// Independent of policy, reservations, price, holdings and strategy risk limits.
    pub order_checks: Vec<OrderCapability>,
    /// Successful API reads only. An order operation never inherits these statuses.
    pub reads: BTreeMap<&'static str, ReadVerification>,
}

struct Observation {
    first: AccountAccess,
    reference: VerifiedInstrument,
    limits: Value,
    limits_at: UnixNanos,
    status: TradingStatus,
    last: AccountAccess,
}

fn order_checks(
    item: &VerifiedInstrument,
    status: &TradingStatus,
    full_access: bool,
    contract_constraints: &[OrderConstraint],
    received_at: UnixNanos,
    own_funds: LotLimits,
    margin: LotLimits,
) -> Vec<OrderCapability> {
    let mut checks = Vec::with_capacity(16);

    for instruction in [
        OrderInstruction::Market,
        OrderInstruction::LimitDay,
        OrderInstruction::LimitIoc,
        OrderInstruction::LimitFok,
    ] {
        let mut common = Vec::new();

        if !full_access {
            common.push(OrderConstraint::AccountAccess);
        }

        if !item.api_trade_available {
            common.push(OrderConstraint::InstrumentApi);
        }

        common.extend_from_slice(contract_constraints);

        if instruction.check_family(item.manifest.family).is_err() {
            common.push(OrderConstraint::OrderFamily);
        }

        if instruction.check_submission_day(received_at).is_err() {
            common.push(OrderConstraint::SubmissionDay);
        }

        if status.require_exchange_order(instruction).is_err() {
            common.push(OrderConstraint::ExchangePermission);
        }

        for (side, available) in [
            (OrderSide::Buy, item.buy_available),
            (OrderSide::Sell, item.sell_available),
        ] {
            for (funding, limits) in [
                (OrderFunding::OwnFunds, own_funds),
                (OrderFunding::Margin, margin),
            ] {
                let mut constraints = common.clone();

                if !available {
                    constraints.push(OrderConstraint::Direction);
                }
                let reported_lots = match side {
                    OrderSide::Buy if instruction == OrderInstruction::Market => limits.market_buy,
                    OrderSide::Buy => limits.buy,
                    OrderSide::Sell => limits.sell,
                };

                match reported_lots {
                    None => constraints.push(OrderConstraint::MissingLotLimit),
                    Some(0) => constraints.push(OrderConstraint::ZeroLotLimit),
                    Some(_) => {}
                }
                checks.push(OrderCapability {
                    instruction,
                    side,
                    funding,
                    reported_lots,
                    constraints,
                });
            }
        }
    }
    checks
}

impl Observation {
    fn report(
        self,
        provider: &TBankInstrumentUniverse,
        environment: Environment,
        max_age_ns: u64,
    ) -> anyhow::Result<InstrumentCapabilities> {
        let (report, reference) =
            self.checked(provider, environment, max_age_ns, "GetTradingStatus")?;
        provider.retain_live_details([&reference])?;
        Ok(report)
    }

    fn checked(
        self,
        provider: &TBankInstrumentUniverse,
        environment: Environment,
        max_age_ns: u64,
        status_method: &'static str,
    ) -> anyhow::Result<(InstrumentCapabilities, VerifiedInstrument)> {
        let started_at = self.first.window.started_at;
        let received_at = self.last.window.received_at;
        self.first
            .window
            .validate(received_at, max_age_ns, max_age_ns)?;
        self.last
            .window
            .validate(received_at, max_age_ns, max_age_ns)?;
        let item = self.reference;
        let manifest = &item.manifest;
        let instrument_id = manifest.mapping.instrument;
        anyhow::ensure!(
            self.first.account == self.last.account
                && self.first.full_access == self.last.full_access
                && self.first.opened_at == self.last.opened_at
                && self
                    .first
                    .opened_at
                    .is_none_or(|opened| opened <= started_at),
            "account changed during capability request"
        );
        anyhow::ensure!(
            self.first.window.received_at <= item.observed_at
                && item.observed_at <= self.limits_at
                && self.limits_at <= self.status.observed_at
                && self.status.observed_at <= self.last.window.started_at,
            "capability observation clock regressed"
        );
        let book = provider.current_book();
        let terms = book.resolve(instrument_id, received_at, received_at)?;
        anyhow::ensure!(
            self.status.instrument == instrument_id && terms.id == item.terms_id,
            "capability status or terms mismatch"
        );
        let currency = terms.money.currency;
        let (own_funds, margin) = reported_limits(self.limits, currency)?;
        let instrument_class = match manifest.family {
            InstrumentFamily::Share => "share",
            InstrumentFamily::Fund => "fund",
            InstrumentFamily::Bond => "bond",
            InstrumentFamily::Future => "future",
            InstrumentFamily::Option => "option",
            InstrumentFamily::Currency => {
                match live_instruments::definition(&item, &book, None)?.instrument {
                    InstrumentAny::Commodity(_) => "metal",
                    InstrumentAny::CurrencyPair(_) => "currency",
                    _ => anyhow::bail!("unexpected delivery instrument"),
                }
            }
        };
        let (verification, accounts, limits) = match environment {
            Environment::Sandbox => (
                ReadVerification::SandboxVerified,
                "GetSandboxAccounts",
                "GetSandboxMaxLots",
            ),
            Environment::Production => (
                ReadVerification::ProductionVerified,
                "GetAccounts",
                "GetMaxLots",
            ),
        };
        let reads = [accounts, manifest.family.method(), limits, status_method]
            .map(|method| (method, verification))
            .into();
        let account_id = environment.account_id(&self.first.account)?;
        let within_derivative_lifetime = match manifest.family {
            InstrumentFamily::Future | InstrumentFamily::Option => Some(
                super::in_derivative_window(&item.source["instrument"], received_at)?,
            ),
            _ => None,
        };
        let mut contract_constraints = Vec::new();
        if within_derivative_lifetime == Some(false) {
            contract_constraints.push(OrderConstraint::ContractLifetime);
        }

        if manifest.family == InstrumentFamily::Bond {
            if item.require_bond_window(started_at, received_at).is_err() {
                contract_constraints.push(OrderConstraint::ContractLifetime);
            }

            if item.cash_bond_order_nominal(terms, environment).is_err() {
                contract_constraints.push(OrderConstraint::BondTerms);
            }
        }
        let order_checks = order_checks(
            &item,
            &self.status,
            self.first.full_access,
            &contract_constraints,
            received_at,
            own_funds,
            margin,
        );
        Ok((
            InstrumentCapabilities {
                account_id,
                instrument_id,
                uid: manifest.mapping.uid.clone(),
                board: manifest.class_code.clone(),
                instrument_class,
                environment,
                terms_id: item.terms_id.clone(),
                currency,
                lot_size: manifest.mapping.lot_size,
                started_at,
                reference_at: item.observed_at,
                limits_at: self.limits_at,
                received_at,
                full_access: self.first.full_access,
                api_trade_available: item.api_trade_available,
                within_derivative_lifetime,
                order_checks,
                buy_available: item.buy_available,
                sell_available: item.sell_available,
                short_enabled: item.short_enabled(),
                exchange_limit_orders: self
                    .status
                    .require_exchange_order(OrderInstruction::LimitDay)
                    .is_ok(),
                exchange_market_orders: self
                    .status
                    .require_exchange_order(OrderInstruction::Market)
                    .is_ok(),
                trading_status: self.status,
                own_funds,
                margin,
                reads,
            },
            item,
        ))
    }
}

impl TBankClient {
    /// Check a RUB-settled currency or metal limit against broker capacity,
    /// estimated fees and two independent account observations. The request
    /// uses exchange quotes and whole lots. No order or reservation is created.
    ///
    /// # Errors
    /// Returns an error if the instrument, funding, trading permissions, account
    /// inventory, price estimate or freshness budget cannot be verified.
    pub async fn preview_delivery_order(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        request: &ProductionOrderPreviewRequest,
        max_age_ns: u64,
    ) -> anyhow::Result<ProductionOrderPreview> {
        let mut previews = self
            .preview_delivery_orders(account, provider, std::slice::from_ref(request), max_age_ns)
            .await?;
        previews.pop().context("missing delivery estimate")
    }

    /// Check distinct currency and metal limits against one shared cash balance.
    /// Results follow request order. Each broker lot limit is per instrument.
    /// Execution proceeds cannot fund another leg. No orders are submitted.
    ///
    /// # Errors
    /// Returns an error if the selection is empty or ambiguous, aggregate funds
    /// are insufficient, an instrument is unavailable or broker observations disagree.
    pub async fn preview_delivery_orders(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        requests: &[ProductionOrderPreviewRequest],
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<ProductionOrderPreview>> {
        self.preview_delivery_orders_with_limits(account, provider, requests, max_age_ns, None)
            .await
    }

    /// Check delivery estimates against a shared RUB budget and optional exposure limits.
    /// Pending sales cannot offset marked inventory or finance purchases.
    ///
    /// # Errors
    /// Returns an error if a limit is invalid, a required valuation is missing,
    /// a purchase exceeds a limit or a delivery preview check fails.
    pub async fn preview_delivery_orders_with_limits(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        requests: &[ProductionOrderPreviewRequest],
        max_age_ns: u64,
        limits: Option<CashExposureLimits>,
    ) -> anyhow::Result<Vec<ProductionOrderPreview>> {
        if let Some(limits) = limits {
            limits.validate()?;
        }
        let id = self.scoped_account(account)?;
        provider.check_position_scope()?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid delivery preview age budget"
        );
        anyhow::ensure!(!requests.is_empty(), "empty delivery preview");
        let mut quantities = Vec::new();
        let mut mappings = Vec::new();

        for request in requests {
            let manifest = provider.manifest(&request.instrument_id)?;
            anyhow::ensure!(
                manifest.family == InstrumentFamily::Currency
                    && request.funding == OrderFunding::OwnFunds,
                "delivery preview requires own funds and a currency or metal"
            );
            let units = request
                .lots
                .checked_mul(i64::from(manifest.mapping.lot_size))
                .filter(|value| *value > 0)
                .context("invalid delivery lot count")?;
            anyhow::ensure!(
                request.price > Decimal::ZERO,
                "invalid delivery limit price"
            );
            quantities.push(units);
            mappings.push(manifest.mapping.clone());
        }
        crate::market::validate_snapshot_batch(&mappings)?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let first = self.account_access(account).await?;
            anyhow::ensure!(
                first.full_access,
                "delivery preview requires full account access"
            );
            let verified = provider.verify_all(self).await?;
            self.require_quiet_account(account).await?;
            let before = self.account_observation(account, &verified).await?;
            let mut estimates = Vec::new();

            for (request, units) in requests.iter().zip(quantities) {
                let item = verified
                    .iter()
                    .find(|row| row.manifest.mapping.instrument == request.instrument_id)
                    .context("delivery instrument outside verified scope")?;
                let at = get_atomic_clock_realtime().get_time_ns();
                let terms = provider.book.resolve(request.instrument_id, at, at)?;
                let order = PreparedOrder::prepare(
                    account,
                    UUID4::new(),
                    ClientOrderId::from("DELIVERY-PREVIEW"),
                    item,
                    terms,
                    request.side,
                    OrderInstruction::LimitDay,
                    Decimal::from(units),
                    Some(request.price),
                    at,
                    max_age_ns,
                )?;
                crate::production_risk::check_cash_order_value(
                    &order,
                    None,
                    self.cash_preview_value_limit,
                )?;
                let preview = self.delivery_order_estimate(&order, terms).await?;
                anyhow::ensure!(
                    first.window.received_at <= item.observed_at
                        && item.observed_at <= before.positions_window.started_at,
                    "delivery terms outside inventory window"
                );
                estimates.push((order, preview, &terms.id));
            }
            let withdrawal = self.account_withdrawal(account).await?;
            let after = self.account_observation(account, &verified).await?;
            let positions = after.security_position_reports(id, &verified, None)?;
            self.require_quiet_account(account).await?;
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
                    && statuses.len() == requests.len(),
                "delivery account or status scope changed during preview"
            );
            provider.check_inventory_terms(&verified, end)?;
            let mut cash = withdrawal.verify_delivery_cash(&before, &after, end, max_age_ns)?;
            let mut previews = Vec::new();
            let mut purchases = Vec::new();

            for ((request, status), (order, preview, terms_id)) in
                requests.iter().zip(statuses).zip(estimates)
            {
                status.require_exchange_order(order.instruction())?;
                anyhow::ensure!(
                    status.instrument == request.instrument_id
                        && after.portfolio_window.received_at <= status.observed_at
                        && status.observed_at <= last.window.started_at
                        && &provider.book.resolve(request.instrument_id, end, end)?.id == terms_id,
                    "delivery account or terms changed during preview"
                );
                let position = positions
                    .iter()
                    .find(|row| row.instrument_id == request.instrument_id)
                    .context("missing delivery position report")?;
                cash =
                    preview.verify_delivery_coverage(&order, cash, position.signed_decimal_qty)?;
                if limits.is_some() && order.side() == OrderSide::Buy {
                    purchases.push(PurchaseCost::new(&order, &preview)?);
                }
                previews.push(preview);
            }

            if let Some(limits) = limits
                && !purchases.is_empty()
            {
                limits.check_purchases(&before, &purchases)?;
                limits.check_purchases(&after, &purchases)?;
            }
            Ok(previews)
        })
        .await
        .context("delivery preview timed out")?
    }

    pub(crate) async fn require_quiet_account(&self, account: &str) -> anyhow::Result<()> {
        self.account_no_stops(account).await?;
        anyhow::ensure!(
            reconciliation::active_requests(self, account)
                .await?
                .is_empty(),
            "working orders during account verification"
        );
        Ok(())
    }

    async fn capability_limits(
        &self,
        provider: &TBankInstrumentUniverse,
        manifest: &super::InstrumentManifest,
        account: &str,
    ) -> anyhow::Result<(VerifiedInstrument, Value, UnixNanos)> {
        let reference = self
            .verify_instrument(manifest, &provider.current_book())
            .await?;
        provider.check_listing(&reference)?;
        let limits = self
            .max_lots(json!({
                "accountId": account, "instrumentId": manifest.mapping.uid,
            }))
            .await?;
        let limits_at = get_atomic_clock_realtime().get_time_ns();
        Ok((reference, limits, limits_at))
    }

    /// Reads account access, current instrument terms, unpriced lot limits and
    /// exchange status, then checks account access again. The entire request
    /// must fit the supplied budget of at most 120 seconds.
    ///
    /// # Errors
    /// Returns an error if the account or instrument is unknown, observations are
    /// stale or inconsistent, limits are invalid or a broker read fails.
    pub async fn instrument_capabilities(
        &self,
        provider: &TBankInstrumentUniverse,
        instrument_id: InstrumentId,
        account: &str,
        max_age_ns: u64,
    ) -> anyhow::Result<InstrumentCapabilities> {
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid capability age budget"
        );
        provider.check_fx_environment(self)?;
        let manifest = provider.manifest(&instrument_id)?;
        let environment = self.environment();
        environment.account_id(account)?;

        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let first = self.account_access(account).await?;
            let (reference, limits, limits_at) =
                self.capability_limits(provider, manifest, account).await?;
            let status = self.trading_status(&manifest.mapping).await?;
            let last = self.account_access(account).await?;
            Observation {
                first,
                reference,
                limits,
                limits_at,
                status,
                last,
            }
            .report(provider, environment, max_age_ns)
        })
        .await
        .context("capability request timed out")?
    }

    /// Read permissions and lot limits for 1 to 16 distinct listings on one account.
    /// The group shares account checks and one status response. Limits are
    /// independent observations, not a reservation or an execution guarantee.
    ///
    /// # Errors
    /// Returns an error if the selection is invalid, a read fails or expires,
    /// or account or listing evidence conflicts. No partial result is returned.
    pub async fn instrument_capabilities_batch(
        &self,
        provider: &TBankInstrumentUniverse,
        instrument_ids: &[InstrumentId],
        account: &str,
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<InstrumentCapabilities>> {
        anyhow::ensure!(
            (1..=crate::subscriptions::snapshot::MAX_SNAPSHOT_BATCH)
                .contains(&instrument_ids.len()),
            "expected 1 to 16 capability instruments"
        );
        self.batched_instrument_capabilities(provider, instrument_ids, account, max_age_ns)
            .await
    }

    /// Reads one account's capabilities across sequential status groups of up to 16.
    ///
    /// The entire selection shares one deadline and one pair of account checks.
    /// The observations are ordered by request and do not reserve funds.
    ///
    /// # Errors
    ///
    /// Returns an error if any listing is invalid, an observation fails
    /// verification or the combined read times out.
    /// No partial listing updates are retained.
    pub async fn batched_instrument_capabilities(
        &self,
        provider: &TBankInstrumentUniverse,
        instrument_ids: &[InstrumentId],
        account: &str,
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<InstrumentCapabilities>> {
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid capability age budget"
        );
        provider.check_fx_environment(self)?;
        let environment = self.environment();
        environment.account_id(account)?;
        let manifests = instrument_ids
            .iter()
            .map(|id| provider.manifest(id))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let mappings = manifests
            .iter()
            .map(|item| item.mapping.clone())
            .collect::<Vec<_>>();
        crate::market::validate_snapshot_selection(&mappings)?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let first = self.account_access(account).await?;
            let mut rows = Vec::with_capacity(manifests.len());
            let mut previous = first.window.received_at;

            for manifest in manifests {
                let (reference, limits, limits_at) =
                    self.capability_limits(provider, manifest, account).await?;
                anyhow::ensure!(
                    previous <= reference.observed_at,
                    "capability group clock regressed"
                );
                previous = limits_at;
                rows.push((reference, limits, limits_at));
            }
            let statuses = self.batched_trading_statuses(&mappings).await?;
            let last = self.account_access(account).await?;
            let observations = rows
                .into_iter()
                .zip(statuses)
                .map(|((reference, limits, limits_at), status)| Observation {
                    first: first.clone(),
                    reference,
                    limits,
                    limits_at,
                    status,
                    last: last.clone(),
                })
                .collect();
            capability_reports(
                provider,
                environment,
                max_age_ns,
                instrument_ids,
                observations,
            )
        })
        .await
        .context("capability request timed out")?
    }
}

fn capability_reports(
    provider: &TBankInstrumentUniverse,
    environment: Environment,
    max_age_ns: u64,
    instrument_ids: &[InstrumentId],
    observations: Vec<Observation>,
) -> anyhow::Result<Vec<InstrumentCapabilities>> {
    anyhow::ensure!(
        !instrument_ids.is_empty() && instrument_ids.len() == observations.len(),
        "incomplete capability group"
    );
    // All lot limits are collected before the first status group.
    let mut previous = observations
        .last()
        .context("missing capability row")?
        .limits_at;
    let mut reports = Vec::with_capacity(instrument_ids.len());
    let mut references = Vec::with_capacity(instrument_ids.len());

    for (id, observation) in instrument_ids.iter().zip(observations) {
        anyhow::ensure!(
            previous <= observation.status.observed_at,
            "capability status clock regressed"
        );
        previous = observation.status.observed_at;
        let (report, reference) =
            observation.checked(provider, environment, max_age_ns, "GetTradingStatuses")?;
        anyhow::ensure!(report.instrument_id == *id, "unexpected capability listing");
        references.push(reference);
        reports.push(report);
    }
    provider.retain_live_details(&references)?;
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{accounts::ObservationWindow, provider::tests::listing};

    fn observed(family: InstrumentFamily, row: &Value) -> (TBankInstrumentUniverse, Observation) {
        let universe =
            TBankInstrumentUniverse::from_listings(&[(family, row.clone())], 1.into()).unwrap();
        let id = universe.mappings().next().unwrap().instrument;
        let reference = universe
            .archived_reference(id, json!({"instrument":row}), 4.into())
            .unwrap();
        let first = AccountAccess {
            account: "account".into(),
            full_access: false,
            opened_at: Some(1.into()),
            window: ObservationWindow {
                started_at: 2.into(),
                received_at: 3.into(),
            },
        };
        let last = AccountAccess {
            window: ObservationWindow {
                started_at: 7.into(),
                received_at: 8.into(),
            },
            ..first.clone()
        };
        let status = TradingStatus {
            instrument: id,
            source_status: "SECURITY_TRADING_STATUS_NORMAL_TRADING".into(),
            limit_orders: true,
            market_orders: false,
            api_trading: true,
            observed_at: 6.into(),
        };
        let limits = json!({
            "currency":"rub",
            "buyLimits":{"buyMaxLots":"0"},
            "buyMarginLimits":{"buyMaxLots":7,"buyMaxMarketLots":"5"},
            "sellMarginLimits":{"sellMaxLots":"3"}
        });
        (
            universe,
            Observation {
                first,
                reference,
                limits,
                limits_at: 5.into(),
                status,
                last,
            },
        )
    }

    fn bond_listing(placement: u64, maturity: u64, indexed: bool) -> Value {
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["bondType"] = json!("BOND_TYPE_UNSPECIFIED");
        row["nominal"] = json!({"currency":"rub","units":"1000"});
        row["initialNominal"] = row["nominal"].clone();
        row["aciValue"] = json!({"currency":"rub","units":"1"});
        row["lot"] = json!(1);
        row["perpetualFlag"] = json!(false);
        row["floatingCouponFlag"] = json!(false);
        row["amortizationFlag"] = json!(false);
        row["indexedNominalFlag"] = json!(indexed);
        row["placementDate"] = json!(format!("1970-01-01T00:00:00.{placement:09}Z"));
        row["maturityDate"] = json!(format!("1970-01-01T00:00:00.{maturity:09}Z"));
        row
    }

    #[rstest::rstest]
    #[case::missing_amount(Value::Null)]
    #[case::negative(json!({"currency":"rub","units":"-1"}))]
    #[case::wrong_currency(json!({"currency":"usd","units":"1"}))]
    fn bond_capabilities_preserve_lots_with_unusable_accrual(
        #[case] accrual: Value,
        #[values(Environment::Production, Environment::Sandbox)] environment: Environment,
    ) {
        let mut row = bond_listing(1, 9, false);
        row["aciValue"] = accrual;
        let (catalog, observation) = observed(InstrumentFamily::Bond, &row);
        let report = observation.report(&catalog, environment, 6).unwrap();
        assert_eq!(report.order_checks.len(), 16);
        for check in report.order_checks {
            assert!(check.constraints.contains(&OrderConstraint::BondTerms));
            assert!(
                !check
                    .constraints
                    .contains(&OrderConstraint::ContractLifetime)
            );

            if check.side == OrderSide::Sell && check.funding == OrderFunding::Margin {
                assert_eq!(check.reported_lots, Some(3));
            }
        }
    }

    #[rstest::rstest]
    #[case::placed_at_start(2, 9, false, false)]
    #[case::placed_during_read(3, 9, false, true)]
    #[case::matured_at_receipt(1, 8, false, true)]
    #[case::indexed(1, 9, true, false)]
    #[case::both(1, 8, true, true)]
    fn bond_capabilities_check_the_full_window_and_route_terms(
        #[case] placement: u64,
        #[case] maturity: u64,
        #[case] indexed: bool,
        #[case] outside: bool,
        #[values(Environment::Production, Environment::Sandbox)] environment: Environment,
    ) {
        let row = bond_listing(placement, maturity, indexed);
        let (catalog, observation) = observed(InstrumentFamily::Bond, &row);
        let report = observation.report(&catalog, environment, 6).unwrap();
        assert!(report.exchange_limit_orders);
        assert_eq!(report.margin.buy, Some(7));
        assert_eq!(report.order_checks.len(), 16);
        let value = serde_json::to_value(report).unwrap();
        assert!(value.get("within_derivative_lifetime").is_none());

        for check in value["order_checks"].as_array().unwrap() {
            let constraints = check["constraints"].as_array().unwrap();
            assert_eq!(constraints.contains(&json!("contract_lifetime")), outside);
            assert_eq!(
                constraints.contains(&json!("bond_terms")),
                indexed && environment == Environment::Production
            );
        }
    }

    #[rstest::rstest]
    fn derivative_capabilities_separate_lifetime_from_exchange_and_api_flags() {
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["classCode"] = json!("SPBFUT");
        row["futuresType"] = json!("DELIVERY_TYPE_PHYSICAL_DELIVERY");
        row["minPriceIncrementAmount"] = json!({"units":"1"});
        row["basicAssetSize"] = json!({"units":"100"});
        row["basicAsset"] = json!("SBER");
        row["assetType"] = json!("TYPE_SECURITY");
        row["expirationDate"] = json!("1970-01-01T00:00:00.000000020Z");
        row["firstTradeDate"] = json!("1970-01-01T00:00:00.000000001Z");
        for (last, active) in [
            ("1970-01-01T00:00:00.000000008Z", false),
            ("1970-01-01T00:00:00.000000009Z", true),
        ] {
            row["lastTradeDate"] = json!(last);
            let (catalog, observation) = observed(InstrumentFamily::Future, &row);
            let report = observation
                .report(&catalog, Environment::Sandbox, 6)
                .unwrap();
            assert!(report.api_trade_available && report.exchange_limit_orders);
            assert_eq!(report.within_derivative_lifetime, Some(active));

            for check in report.order_checks {
                assert_eq!(
                    check
                        .constraints
                        .contains(&OrderConstraint::ContractLifetime),
                    !active
                );
                assert_eq!(
                    check.constraints.contains(&OrderConstraint::OrderFamily),
                    matches!(
                        check.instruction,
                        OrderInstruction::Market | OrderInstruction::LimitFok
                    )
                );
            }
        }
    }

    #[rstest::rstest]
    #[case(Environment::Production, true)]
    #[case(Environment::Sandbox, false)]
    fn order_checks_keep_permissions_and_capacity_independent(
        #[case] environment: Environment,
        #[case] full_access: bool,
    ) {
        let (universe, mut observation) = observed(InstrumentFamily::Share, &listing());
        observation.first.full_access = full_access;
        observation.last.full_access = full_access;
        observation.reference.buy_available = true;
        observation.reference.sell_available = false;
        let report = observation.report(&universe, environment, 6).unwrap();
        assert_eq!(report.order_checks.len(), 16);

        for instruction in [
            OrderInstruction::Market,
            OrderInstruction::LimitDay,
            OrderInstruction::LimitIoc,
            OrderInstruction::LimitFok,
        ] {
            let market = instruction == OrderInstruction::Market;

            for (side, funding, lots) in [
                (OrderSide::Buy, OrderFunding::OwnFunds, Some(0)),
                (
                    OrderSide::Buy,
                    OrderFunding::Margin,
                    Some(if market { 5 } else { 7 }),
                ),
                (OrderSide::Sell, OrderFunding::OwnFunds, None),
                (OrderSide::Sell, OrderFunding::Margin, Some(3)),
            ] {
                let check = report
                    .order_checks
                    .iter()
                    .find(|row| {
                        row.side == side && row.funding == funding && row.instruction == instruction
                    })
                    .unwrap();
                assert_eq!(check.reported_lots, lots);
                let mut expected = Vec::new();

                if !full_access {
                    expected.push(OrderConstraint::AccountAccess);
                }

                if market {
                    expected.push(OrderConstraint::ExchangePermission);
                }

                if side == OrderSide::Sell {
                    expected.push(OrderConstraint::Direction);
                }

                if funding == OrderFunding::OwnFunds {
                    expected.push(if side == OrderSide::Buy {
                        OrderConstraint::ZeroLotLimit
                    } else {
                        OrderConstraint::MissingLotLimit
                    });
                }
                assert_eq!(check.constraints, expected);
            }
        }
        let value = serde_json::to_value(report).unwrap();
        assert_eq!(value["order_checks"].as_array().unwrap().len(), 16);
        assert_eq!(value["order_checks"][0]["instruction"], "Market");
        assert_eq!(value["order_checks"][0]["funding"], "own_funds");
    }

    #[rstest::rstest]
    fn order_checks_include_instrument_and_session_restrictions() {
        let (_, mut observation) = observed(InstrumentFamily::Share, &listing());
        observation.reference.api_trade_available = false;
        observation.status.source_status =
            "SECURITY_TRADING_STATUS_NOT_AVAILABLE_FOR_TRADING".into();
        let limits = LotLimits {
            buy: Some(1),
            market_buy: Some(1),
            sell: Some(1),
        };
        let saturday = UnixNanos::from(2 * 86_400_000_000_000_u64);
        let checks = order_checks(
            &observation.reference,
            &observation.status,
            true,
            &[],
            saturday,
            limits,
            limits,
        );

        for check in checks {
            assert!(check.constraints.contains(&OrderConstraint::InstrumentApi));
            assert!(
                check
                    .constraints
                    .contains(&OrderConstraint::ExchangePermission)
            );
            assert_eq!(
                check.constraints.contains(&OrderConstraint::SubmissionDay),
                check.instruction == OrderInstruction::LimitFok
            );
        }
    }

    #[rstest::rstest]
    fn capability_status_groups_share_one_verified_window_and_commit() {
        let listings = (0..17)
            .map(|index| {
                let mut row = listing();
                row["ticker"] = json!(format!("TEST{index}"));
                row["uid"] = json!(format!("uid-{index}"));
                row["positionUid"] = json!(format!("position-{index}"));
                row
            })
            .collect::<Vec<_>>();
        let (catalog, _) =
            TBankInstrumentUniverse::from_shares(listings.clone(), 1.into()).unwrap();
        let universe = TBankInstrumentUniverse::new(catalog.manifests, catalog.book).unwrap();
        let group = || {
            listings
                .iter()
                .map(|row| observed(InstrumentFamily::Share, row).1)
                .collect::<Vec<_>>()
        };
        let ids = group()
            .iter()
            .map(|row| row.status.instrument)
            .collect::<Vec<_>>();
        let check = |rows| capability_reports(&universe, Environment::Sandbox, 6, &ids, rows);
        let mut regressed = group();

        for row in &mut regressed[..16] {
            row.status.observed_at = 7.into();
        }
        let error = check(regressed).unwrap_err();
        assert!(error.to_string().contains("status clock regressed"));

        let mut changed = group();
        changed[16].last.full_access = true;
        assert!(check(changed).is_err());
        let mut incomplete = group();
        incomplete.pop();
        assert!(check(incomplete).is_err());
        let mut valid = group();
        valid[0].reference.source["instrument"]["assetUid"] = json!("confirmed");
        valid[16].status.observed_at = 7.into();
        let reports = check(valid).unwrap();
        assert_eq!(reports.len(), ids.len());

        for (report, &id) in reports.iter().zip(&ids) {
            assert_eq!(report.instrument_id, id);
            assert_eq!(report.started_at, UnixNanos::from(2));
            assert_eq!(report.received_at, UnixNanos::from(8));
        }
        assert!(check(group()).is_err());
    }

    #[rstest::rstest]
    fn capability_batch_checks_every_row_before_pinning_listing_details() {
        let mut other = listing();
        other["ticker"] = json!("OTHER");
        other["uid"] = json!("second");
        other["positionUid"] = json!("position-two");
        let (catalog, _) =
            TBankInstrumentUniverse::from_shares(vec![listing(), other.clone()], 1.into()).unwrap();
        let universe = TBankInstrumentUniverse::new(catalog.manifests, catalog.book).unwrap();
        let pair = || {
            let (_, first) = observed(InstrumentFamily::Share, &listing());
            let (_, second) = observed(InstrumentFamily::Share, &other);
            [first, second]
        };
        let ids = pair().map(|obs| obs.status.instrument);
        let check = |rows| capability_reports(&universe, Environment::Sandbox, 6, &ids, rows);
        let [first, mut bad] = pair();
        bad.last.full_access = true;
        assert!(check(vec![first, bad]).is_err());
        let [first, second] = pair();
        assert!(check(vec![second, first]).is_err());
        let [first, mut second] = pair();
        second.status.instrument = ids[0];
        assert!(check(vec![first, second]).is_err());
        let [mut first, second] = pair();
        first.reference.source["instrument"]["assetUid"] = json!("confirmed");
        let reports = check(vec![first, second]).unwrap();
        for (report, id) in reports.iter().zip(ids) {
            assert_eq!(report.instrument_id, id);
            assert_eq!(report.within_derivative_lifetime, None);
            assert_eq!(
                report.reads["GetTradingStatuses"],
                ReadVerification::SandboxVerified
            );
            assert!(!report.reads.contains_key("GetTradingStatus"));
        }
        assert!(check(Vec::from(pair())).is_err());
    }

    #[rstest::rstest]
    fn manifest_refresh_pins_only_valid_capability_observations() {
        let (catalog, mut invalid) = observed(InstrumentFamily::Share, &listing());
        let universe = TBankInstrumentUniverse::new(catalog.manifests, catalog.book).unwrap();
        invalid.last.full_access = true;
        assert!(invalid.report(&universe, Environment::Sandbox, 6).is_err());
        let mut row = listing();
        row["assetUid"] = json!("confirmed");
        let (_, valid) = observed(InstrumentFamily::Share, &row);
        valid.report(&universe, Environment::Sandbox, 6).unwrap();
        let (_, changed) = observed(InstrumentFamily::Share, &listing());
        let err = changed
            .report(&universe, Environment::Sandbox, 6)
            .unwrap_err();
        assert!(err.to_string().contains("previous live reference"));
    }

    #[rstest::rstest]
    #[case(
        Environment::Sandbox,
        "TBANK_SANDBOX-account",
        "GetSandboxMaxLots",
        "sandbox_verified"
    )]
    #[case(
        Environment::Production,
        "TBANK_PRODUCTION-account",
        "GetMaxLots",
        "production_verified"
    )]
    fn separates_read_evidence_from_permissions_and_missing_limits(
        #[case] environment: Environment,
        #[case] account: &str,
        #[case] method: &str,
        #[case] status: &str,
    ) {
        let (universe, observation) = observed(InstrumentFamily::Share, &listing());
        let report = observation.report(&universe, environment, 6).unwrap();
        assert_eq!(report.instrument_id, InstrumentId::from("SBER-TQBR.MOEX"));
        assert_eq!(report.account_id, AccountId::from(account));
        assert_eq!(report.board, "TQBR");
        assert_eq!(report.instrument_class, "share");
        assert_eq!(report.lot_size, 10);
        assert!(report.exchange_limit_orders);
        assert!(!report.exchange_market_orders);
        assert!(!report.full_access);
        assert!(!report.buy_available);
        assert_eq!(report.own_funds.buy, Some(0));
        assert_eq!(report.own_funds.market_buy, Some(0));
        assert_eq!(report.own_funds.sell, None);
        assert_eq!(report.margin.buy, Some(7));
        assert_eq!(report.margin.market_buy, Some(5));
        assert_eq!(report.margin.sell, Some(3));
        assert_eq!(report.reads.len(), 4);
        let value = serde_json::to_value(report).unwrap();
        assert_eq!(value["reads"][method], status);
        assert_eq!(value["reads"]["ShareBy"], status);
        assert!(value["reads"].get("PostOrder").is_none());
    }

    #[rstest::rstest]
    #[case("xau", "metal")]
    #[case("cny", "currency")]
    fn delivery_class_uses_verified_nominal(#[case] asset: &str, #[case] class: &str) {
        let row = json!({
            "uid":"uid", "positionUid":"position", "ticker":"ASSET_TOM",
            "classCode":"CETS", "realExchange":"REAL_EXCHANGE_MOEX", "exchange":"FX",
            "currency":"rub", "lot":1, "isoCurrencyName":asset,
            "nominal":{"currency":asset,"units":"1"}, "minPriceIncrement":{"nano":2_500_000}
        });
        let (universe, mut observation) = observed(InstrumentFamily::Currency, &row);
        observation.status.source_status = "SECURITY_TRADING_STATUS_DEALER_NORMAL_TRADING".into();
        observation.status.market_orders = true;
        let report = observation
            .report(&universe, Environment::Sandbox, 6)
            .unwrap();
        assert_eq!(report.instrument_class, class);
        assert!(!report.exchange_limit_orders);
        assert!(!report.exchange_market_orders);
    }

    #[rstest::rstest]
    fn rejects_inconsistent_account_terms_and_permissions() {
        let reject = |edit: fn(&mut Observation), budget| {
            let (universe, mut observation) = observed(InstrumentFamily::Share, &listing());
            edit(&mut observation);
            assert!(
                observation
                    .report(&universe, Environment::Sandbox, budget)
                    .is_err()
            );
        };
        reject(|_| {}, 5);
        reject(|o| o.last.account = "other".into(), 6);
        reject(|o| o.last.full_access = true, 6);
        reject(|o| o.last.opened_at = None, 6);
        reject(|o| o.limits_at = 3.into(), 6);
        reject(|o| o.status.observed_at = 8.into(), 6);
        reject(
            |o| o.status.instrument = InstrumentId::from("OTHER.MOEX"),
            6,
        );
        reject(|o| o.reference.terms_id = "new".into(), 6);
        reject(|o| o.limits["currency"] = json!("usd"), 6);
        reject(
            |o| o.limits["buyMarginLimits"]["buyMaxLots"] = json!("-1"),
            6,
        );
        reject(
            |o| o.limits["sellMarginLimits"]["sellMaxLots"] = json!(1.5),
            6,
        );
    }
}

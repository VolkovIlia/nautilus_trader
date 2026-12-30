// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Read-only production account reconciliation and limit order previews.

use std::collections::HashMap;

use anyhow::Context;
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::OrderSide,
    financial::{DatedTerms, QuoteConvention, TermsBook},
    identifiers::{ClientOrderId, InstrumentId},
    types::{AccountBalance, Currency, MarginBalance, Money},
};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub use crate::risk::OrderFunding;
use crate::{
    accounts::{
        self, AccountAccess, AccountObservation, ObservationWindow, WireMoney,
        WithdrawalObservation,
    },
    broker_report::{BrokerReportCoverage, BrokerReportTask},
    common::segment,
    financial_inventory::PositionInventory,
    financial_stream::{FinancialObservation, MissingInitialSnapshot},
    history_recovery,
    moex::IssBondBoard,
    orders::{OrderInstruction, PreparedOrder},
    provider::{InstrumentFamily, InstrumentManifest, VerifiedInstrument},
    reconciliation, risk,
    tbank::{BusinessError, Environment, TBankClient, TBankHttpStatus, integer},
};

/// A reconciled production cash inventory. Holdings retain the reported quantity,
/// without deriving an acquisition basis or creating native execution events.
#[derive(Debug)]
pub struct ProductionCashAudit {
    pub access: AccountAccess,
    pub balance: AccountBalance,
    pub inventory: AccountObservation,
}

/// Production operations whose exact cash and security movements agree with current inventory.
#[derive(Debug)]
pub struct ProductionCashHistoryAudit {
    /// Local interval covering both account reads and all operations pages.
    pub window: ObservationWindow,
    /// Executed operations in broker operation ID order with exact fees and trades.
    pub executions: Vec<history_recovery::HistoricalSpotExecution>,
    pub account: ProductionCashAudit,
    pub operations: usize,
    pub spot_executions: usize,
    pub trades: usize,
    pub bond_coupon_postings: usize,
    /// Executed coupon credits in broker operation ID order.
    pub bond_coupons: Vec<history_recovery::BondCouponPosting>,
    /// Confirmed principal returns, separate from coupons and trade proceeds.
    pub bond_principal: Vec<history_recovery::BondPrincipalPosting>,
    pub dividends: Vec<history_recovery::DividendPosting>,
    pub transfers: Vec<history_recovery::CashTransferPosting>,
}

impl ProductionCashHistoryAudit {
    /// Compare successive reconciled observations of one account and return
    /// the unchanged RUB valuation. The span covers both broker reads.
    /// This does not establish an atomic snapshot or grant trading authority.
    ///
    /// # Errors
    /// Returns an error if observations overlap, exceed the supplied span (up to
    /// 120 seconds), or disagree on custody, operations, exposure or valuation.
    pub fn stable_equity_rub_nanos(
        &self,
        previous: &Self,
        max_span_ns: u64,
    ) -> anyhow::Result<i128> {
        self.verify_audit_pair(previous, max_span_ns)?;
        let before = &previous.account.inventory;
        let after = &self.account.inventory;
        let value = after
            .reported_portfolio_value
            .context("missing portfolio valuation")?;
        let exposure = after
            .reported_cash_exposure_rub_nanos
            .context("missing reconciled cash exposure")?;
        let (wallet, locked) = after.recovery_cash_components()?;
        anyhow::ensure!(
            value.currency == Currency::RUB()
                && exposure >= 0
                && locked == 0
                && wallet.amount_nanos.checked_add(exposure) == Some(value.amount_nanos)
                && after.recovery_cash_balance(wallet.amount_nanos)? == self.account.balance
                && before.reported_portfolio_value == Some(value)
                && before.reported_cash_exposure_rub_nanos == Some(exposure)
                && before.reported_averages == after.reported_averages
                && before.bond_marks == after.bond_marks
                && before.bond_exposure_adjustment == after.bond_exposure_adjustment,
            "cash audit valuations differ or are incomplete"
        );
        Ok(value.amount_nanos)
    }

    fn verify_audit_pair(&self, previous: &Self, max_span_ns: u64) -> anyhow::Result<()> {
        let before = &previous.account.inventory;
        let after = &self.account.inventory;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_span_ns)
                && previous.window.received_at < self.window.started_at
                && previous.window.started_at <= before.positions_window.started_at
                && before.portfolio_window.received_at <= previous.window.received_at
                && self.window.started_at <= after.positions_window.started_at
                && after.portfolio_window.received_at <= self.window.received_at
                && previous.account.access.account == before.account
                && self.account.access.account == after.account
                && self.account.access.opened_at == previous.account.access.opened_at
                && self
                    .account
                    .access
                    .opened_at
                    .is_some_and(|at| at <= before.positions_window.started_at),
            "invalid cash audit scope or observation span"
        );
        previous
            .window
            .validate(self.window.received_at, max_span_ns, max_span_ns)?;
        before.verify_convergence(after, self.window.received_at, max_span_ns, max_span_ns)?;
        anyhow::ensure!(
            previous.operations == self.operations
                && previous.spot_executions == self.spot_executions
                && previous.trades == self.trades
                && previous.executions == self.executions
                && previous.bond_coupon_postings == self.bond_coupon_postings
                && previous.bond_coupons == self.bond_coupons
                && previous.bond_principal == self.bond_principal
                && previous.dividends == self.dividends
                && previous.transfers == self.transfers
                && previous.account.balance == self.account.balance,
            "cash audit activity changed"
        );
        Ok(())
    }

    /// Compare broker equity minus daily yield while marks move during a Moscow day.
    /// This diagnostic cannot replace the midnight audit or authorize an order.
    ///
    /// # Errors
    /// Returns an error if observations disagree, lack RUB marks, cross a day
    /// boundary or imply different reference values.
    pub fn daily_reference_rub_nanos(
        &self,
        previous: &Self,
        max_span_ns: u64,
    ) -> anyhow::Result<i128> {
        self.verify_audit_pair(previous, max_span_ns)?;
        let day = |at: UnixNanos| (at.as_u64() / 1_000_000_000 + 10_800) / 86_400;
        anyhow::ensure!(
            day(previous.window.started_at) == day(self.window.received_at),
            "daily observations cross Moscow midnight"
        );
        let reference = |audit: &Self| -> anyhow::Result<i128> {
            let inventory = &audit.account.inventory;
            let value = inventory
                .reported_portfolio_value
                .filter(|v| v.currency == Currency::RUB())
                .context("missing RUB portfolio value")?;
            let exposure = inventory
                .reported_cash_exposure_rub_nanos
                .filter(|v| *v >= 0)
                .context("missing reconciled cash exposure")?;
            let (wallet, locked) = inventory.recovery_cash_components()?;
            anyhow::ensure!(
                locked == 0
                    && wallet.amount_nanos.checked_add(exposure) == Some(value.amount_nanos)
                    && inventory.recovery_cash_balance(wallet.amount_nanos)?
                        == audit.account.balance,
                "inconsistent daily cash valuation"
            );
            let change = inventory
                .reported_daily_yield_rub_nanos
                .context("missing daily RUB yield")?;
            value
                .amount_nanos
                .checked_sub(change)
                .filter(|v| *v > 0)
                .context("invalid daily reference")
        };
        let current = reference(self)?;
        anyhow::ensure!(current == reference(previous)?, "daily reference changed");
        Ok(current)
    }

    /// Check the broker valuation immediately around a reconstructed Moscow opening.
    /// The two audits bound the observation interval, not an exact tick at midnight.
    ///
    /// # Errors
    /// Returns an error if the audits do not straddle midnight, the opening
    /// inventory differs, or the two valuations cannot be reconciled.
    pub fn opening_equity_rub_nanos(
        &self,
        previous: &Self,
        opening: &history_recovery::ProductionCashOpening,
        max_span_ns: u64,
    ) -> anyhow::Result<i128> {
        let midnight = opening
            .day_start_secs
            .checked_mul(1_000_000_000)
            .context("invalid opening timestamp")?;
        let after = &self.account.inventory;
        anyhow::ensure!(
            opening.day_start_secs % 86_400 == 21 * 3600
                && previous.window.received_at.as_u64() < midnight
                && self.window.started_at.as_u64() >= midnight,
            "cash audits must straddle Moscow midnight"
        );
        let value = self.stable_equity_rub_nanos(previous, max_span_ns)?;
        let positions = opening
            .holdings
            .iter()
            .map(|(id, units)| (*id, Decimal::from(*units)))
            .collect();
        after.verify_positions(&positions)?;
        anyhow::ensure!(
            after.recovery_cash_balance(opening.cash_rub_nanos)? == self.account.balance
                && opening.equity_rub_nanos().is_none_or(|cash| cash == value),
            "opening balance disagrees with audited portfolio"
        );
        Ok(value)
    }
}

pub(crate) struct CashHistoryCut {
    pub(crate) boards: HashMap<String, IssBondBoard>,
    window: ObservationWindow,
    after: ProductionCashAudit,
    opened_at: UnixNanos,
    cut: UnixNanos,
    operations: Vec<Value>,
    pub(crate) verified: Vec<VerifiedInstrument>,
}

impl CashHistoryCut {
    pub(crate) fn opening(&self) -> anyhow::Result<history_recovery::ProductionCashOpening> {
        let opening = history_recovery::cash_opening(
            self.opened_at,
            self.cut,
            &self.operations,
            &self.after.inventory,
            &self.verified,
        )?;
        self.check_opening_window(&opening)?;
        Ok(opening)
    }

    pub(crate) fn reported_opening(
        &self,
        quotes: crate::broker_report::ReportedBondQuotes<'_>,
    ) -> anyhow::Result<history_recovery::ProductionCashOpening> {
        let opening = history_recovery::cash_opening_with_quotes(
            self.opened_at,
            self.cut,
            &self.operations,
            &self.after.inventory,
            &self.verified,
            Some(quotes.with_boards(&self.boards)),
        )?;
        self.check_opening_window(&opening)?;
        Ok(opening)
    }

    fn check_opening_window(
        &self,
        opening: &history_recovery::ProductionCashOpening,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.window.started_at.as_u64() / 1_000_000_000 >= opening.day_start_secs
                && self.window.received_at.as_u64() / 1_000_000_000
                    < opening.day_start_secs + 86_400,
            "cash history observation crosses Moscow midnight"
        );
        Ok(())
    }

    pub(crate) fn reconcile(
        self,
    ) -> anyhow::Result<(
        ProductionCashHistoryAudit,
        history_recovery::ReconciledSpotHistory,
        Vec<VerifiedInstrument>,
    )> {
        self.reconcile_with_quotes(None)
    }

    pub(crate) fn account(&self) -> &str {
        &self.after.inventory.account
    }

    pub(crate) fn reconcile_with_quotes(
        self,
        quotes: Option<crate::broker_report::ReportedBondQuotes<'_>>,
    ) -> anyhow::Result<(
        ProductionCashHistoryAudit,
        history_recovery::ReconciledSpotHistory,
        Vec<VerifiedInstrument>,
    )> {
        let Self {
            boards,
            window,
            after,
            opened_at,
            cut,
            operations,
            verified,
        } = self;
        let operations_count = operations.len();
        let history = if let Some(quotes) = quotes {
            history_recovery::replay_reported_production(
                opened_at,
                cut,
                operations,
                &after.inventory,
                &verified,
                quotes.with_boards(&boards),
            )?
        } else {
            history_recovery::replay_production(
                &after.inventory.account,
                opened_at,
                cut,
                operations,
                &after.inventory,
                &verified,
            )?
        };
        let audit = ProductionCashHistoryAudit {
            window,
            executions: history.executions.clone(),
            account: after,
            operations: operations_count,
            spot_executions: history.executions.len(),
            trades: history
                .executions
                .iter()
                .map(|execution| execution.trades.len())
                .sum(),
            bond_coupon_postings: history.bond_coupons.len(),
            bond_coupons: history.bond_coupons.clone(),
            bond_principal: history.bond_principal.clone(),
            dividends: history.dividends.clone(),
            transfers: history
                .transfers
                .clone()
                .context("missing production transfer history")?,
        };
        Ok((audit, history, verified))
    }
}

/// A checked private-stream startup cut and the provenance of its portfolio snapshot.
#[derive(Debug)]
pub struct ProductionPrivateStreamAudit {
    pub account: ProductionCashAudit,
    pub portfolio_snapshot_from_stream: bool,
}

/// Parameters of a production limit order preview.
#[derive(Clone, Debug, Deserialize)]
pub struct ProductionOrderPreviewRequest {
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub lots: i64,
    pub price: Decimal,
    #[serde(default)]
    pub funding: OrderFunding,
}

/// Indicative RUB amounts for a limit price. This quote carries no funding
/// limit or trading permission. Cash movement is unsigned on either side.
#[derive(Debug)]
pub struct CashOrderPrice {
    pub lots: i64,
    pub principal: Money,
    pub accrued_interest: Option<Money>,
    pub commission: Money,
    pub estimated_cash_movement: Money,
}

/// Broker estimate checked against the selected funding limit.
#[derive(Debug)]
pub struct ProductionOrderPreview {
    pub lots: i64,
    pub max_lots: i64,
    pub funding: OrderFunding,
    pub principal: Money,
    pub accrued_interest: Option<Money>,
    pub commission: Money,
    pub estimated_cash_movement: Money,
}

impl ProductionOrderPreview {
    // A downward rounding in GetOrderPrice must never release the difference
    // for a second order or understate the account's exposure.
    pub(crate) fn required_buy_cash(&self, order: &PreparedOrder) -> anyhow::Result<Money> {
        if !matches!(
            order.family(),
            Some(InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond)
        ) {
            return Ok(self.estimated_cash_movement);
        }

        let rub = Currency::RUB();
        anyhow::ensure!(
            self.commission.currency == rub && self.estimated_cash_movement.currency == rub,
            "expected RUB purchase amounts"
        );
        let principal = Decimal::try_from_i128_with_scale(cash_principal_nanos(order)?, 9)?;
        let interest = if order.family() == Some(InstrumentFamily::Bond) {
            let interest = self.accrued_interest.context("missing purchase interest")?;
            anyhow::ensure!(
                interest.currency == rub && interest >= Money::zero(rub),
                "invalid purchase interest"
            );
            interest
        } else {
            Money::zero(rub)
        };
        let exact = Money::from_decimal_exact(principal, rub)?
            .checked_add(interest)
            .and_then(|amount| amount.checked_add(self.commission))
            .context("purchase reservation overflow")?;
        Ok(self.estimated_cash_movement.max(exact))
    }

    pub(crate) fn verify_delivery_coverage(
        &self,
        order: &PreparedOrder,
        cash: Money,
        holdings: Decimal,
    ) -> anyhow::Result<Money> {
        anyhow::ensure!(
            self.funding == OrderFunding::OwnFunds
                && self.lots == order.lots()
                && self.max_lots >= self.lots
                && self.accrued_interest.is_none()
                && cash.currency == Currency::RUB(),
            "invalid delivery funding"
        );
        let required = match order.side() {
            OrderSide::Buy => self.estimated_cash_movement,
            OrderSide::Sell => {
                let units = Decimal::from(order.native_units(self.lots)?);
                anyhow::ensure!(holdings >= units, "sale exceeds delivery wallet");
                self.commission
            }
        };
        anyhow::ensure!(
            required.currency == cash.currency && required <= cash,
            "insufficient settlement cash for delivery and fees"
        );
        cash.checked_sub(required)
            .context("delivery cash subtraction overflow")
    }
}

/// Margin availability reported by the production broker account endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProductionMarginStatus {
    Available,
    Disabled,
}

/// Production margin components reported by T-Bank for the account.
#[derive(Debug)]
pub struct ProductionMarginAudit {
    pub liquid_portfolio: Money,
    pub margin: MarginBalance,
    pub margin_with_orders: Money,
    pub funds_shortfall: Money,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarginAttributes {
    liquid_portfolio: WireMoney,
    starting_margin: WireMoney,
    minimal_margin: WireMoney,
    corrected_margin: WireMoney,
    amount_of_missing_funds: WireMoney,
}

impl MarginAttributes {
    fn into_audit(self) -> anyhow::Result<ProductionMarginAudit> {
        let rub = Currency::RUB();
        let as_money = |field: WireMoney| -> anyhow::Result<Money> {
            let amount = field.exact()?;
            anyhow::ensure!(
                amount.currency == rub,
                "unexpected production margin currency"
            );
            let decimal = Decimal::try_from_i128_with_scale(amount.amount_nanos, 9)?;
            Money::from_decimal_exact(decimal, rub).map_err(Into::into)
        };
        let liquid_portfolio = as_money(self.liquid_portfolio)?;
        let initial = as_money(self.starting_margin)?;
        let maintenance = as_money(self.minimal_margin)?;
        let margin_with_orders = as_money(self.corrected_margin)?;
        let zero = Money::zero(rub);
        anyhow::ensure!(
            initial >= zero && maintenance >= zero && margin_with_orders >= zero,
            "broker margin requirements contain a negative amount"
        );
        Ok(ProductionMarginAudit {
            liquid_portfolio,
            margin: MarginBalance::new_checked(initial, maintenance, None)?,
            margin_with_orders,
            funds_shortfall: as_money(self.amount_of_missing_funds)?,
        })
    }
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

fn require_empty(response: &Value, field: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        response
            .get(field)
            .and_then(Value::as_array)
            .is_some_and(Vec::is_empty),
        "active or incomplete production order inventory"
    );
    Ok(())
}

fn verify_portfolio_cash(portfolio: &Value) -> anyhow::Result<()> {
    let rows = portfolio["positions"]
        .as_array()
        .context("missing portfolio positions")?;
    anyhow::ensure!(
        rows.iter()
            .filter(|row| row["instrumentType"] == "currency")
            .all(|row| {
                row["ticker"] == "RUB000UTSTOM" && row["currentPrice"]["currency"] == "rub"
            }),
        "production cash route requires a RUB portfolio currency row"
    );
    Ok(())
}

pub(crate) fn decode_derivative_inventory(
    account: &str,
    positions: Value,
    portfolio: Value,
    verified: &[VerifiedInstrument],
    windows: (ObservationWindow, ObservationWindow),
    priced_purchases: Option<i128>,
) -> anyhow::Result<AccountObservation> {
    verify_portfolio_cash(&portfolio)?;
    let variation = verify_no_variation_margin(&portfolio);
    let inventory = accounts::decode_inventory(
        account,
        positions,
        portfolio,
        verified,
        windows,
        None,
        priced_purchases,
    )?;

    if inventory.holdings.iter().all(|h| h.quantity == 0) {
        variation?;
        anyhow::ensure!(
            inventory.reported_cash_exposure_rub_nanos == Some(0),
            "flat production account has unexplained exposure"
        );
    }
    Ok(inventory)
}

fn verify_derivative_margin(
    portfolio: &Value,
    verified: &[VerifiedInstrument],
) -> anyhow::Result<bool> {
    let derivative = verified.iter().any(|item| {
        matches!(
            item.manifest.family,
            InstrumentFamily::Future | InstrumentFamily::Option
        )
    });

    if derivative {
        verify_no_variation_margin(portfolio)?;
    }
    Ok(derivative)
}

// A cash history may include untraded contracts for market observation.
// The cash history cannot reconcile derivative holdings.
fn verify_flat_contracts(
    inventory: &AccountObservation,
    verified: &[VerifiedInstrument],
) -> anyhow::Result<()> {
    let securities = verified
        .iter()
        .filter(|item| {
            matches!(
                item.manifest.family,
                InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
            )
        })
        .map(|item| item.manifest.mapping.instrument)
        .collect::<std::collections::HashSet<_>>();
    anyhow::ensure!(
        inventory
            .holdings
            .iter()
            .all(|h| securities.contains(&h.instrument))
            && (!securities.is_empty() || inventory.reported_cash_exposure_rub_nanos == Some(0)),
        "cash observation requires flat derivative positions"
    );
    Ok(())
}

fn verify_no_variation_margin(portfolio: &Value) -> anyhow::Result<()> {
    for name in ["totalVarMargin", "totalVarMarginSettled"] {
        if let Some(value) = portfolio.get(name) {
            let amount = serde_json::from_value::<WireMoney>(value.clone())?.exact()?;
            anyhow::ensure!(
                amount.currency == Currency::RUB() && amount.amount_nanos == 0,
                "unreconciled production variation margin"
            );
        }
    }
    Ok(())
}

impl TBankClient {
    /// Reads the production account margin status without requesting a trade.
    /// A transport or authorization failure cannot establish that margin is disabled.
    ///
    /// # Errors
    /// Returns an error if the account or the broker's margin response cannot be verified.
    pub async fn production_margin_status(
        &self,
        account: &str,
    ) -> anyhow::Result<ProductionMarginStatus> {
        Ok(if self.audit_production_margin(account).await?.is_some() {
            ProductionMarginStatus::Available
        } else {
            ProductionMarginStatus::Disabled
        })
    }

    /// Returns exact broker margin components, or `None` when the broker reports disabled margin.
    ///
    /// # Errors
    /// Returns an error if it encounters an invalid account, a malformed response, or transport
    /// failure.
    pub async fn audit_production_margin(
        &self,
        account: &str,
    ) -> anyhow::Result<Option<ProductionMarginAudit>> {
        anyhow::ensure!(
            self.environment() == Environment::Production,
            "production endpoint required"
        );
        segment(account)?;
        let response = self
            .post(
                "UsersService",
                "GetMarginAttributes",
                json!({"accountId": account}),
            )
            .await;

        match response {
            Ok(value) => {
                let attributes: MarginAttributes = serde_json::from_value(value)?;
                Ok(Some(attributes.into_audit()?))
            }
            Err(e)
                if e.downcast_ref::<TBankHttpStatus>()
                    .is_some_and(|status| status.1 == Some(BusinessError::MarginDisabled)) =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// Read and reconcile an unencumbered production RUB account twice.
    ///
    /// Every existing holding needs a matching verified share or fund manifest.
    /// The returned cut is point-in-time evidence for the configured account.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent, encumbered, unsupported, or stale account
    /// state.
    pub async fn audit_production_cash(
        &self,
        account: &str,
        manifests: &[InstrumentManifest],
        book: &TermsBook,
        max_age_ns: u64,
    ) -> anyhow::Result<ProductionCashAudit> {
        let verified = self
            .verify_production_cash_instruments(manifests, book)
            .await?;
        self.production_cash_cut(account, &verified, max_age_ns)
            .await
    }

    /// Checks the four private stream subscriptions and reconciles initial positions against
    /// stable production REST inventory. An idle portfolio stream can use the REST snapshot
    /// for the startup cut after the broker acknowledges the subscription and sends a heartbeat.
    ///
    /// # Errors
    /// Returns an error if it encounters unavailable or unacknowledged streams and mismatched or
    /// stale inventory.
    pub async fn audit_production_private_streams(
        &self,
        account: &str,
        manifests: &[InstrumentManifest],
        book: &TermsBook,
        max_age_ns: u64,
    ) -> anyhow::Result<ProductionPrivateStreamAudit> {
        let verified = self
            .verify_production_cash_instruments(manifests, book)
            .await?;
        let before = self
            .production_cash_cut(account, &verified, max_age_ns)
            .await?;
        let started_at = now();
        let (mut orders, mut trades, mut positions, mut portfolio) = tokio::try_join!(
            self.private_orders(account.to_owned()),
            self.private_trades(account.to_owned()),
            self.financial_stream(account.to_owned(), true),
            self.financial_stream(account.to_owned(), false),
        )?;
        let order_and_trade_acknowledgement = async {
            orders
                .acknowledge()
                .await
                .context("production order stream acknowledgement")?;
            trades
                .acknowledge(&orders)
                .await
                .context("production trade stream acknowledgement")
        };
        let positions_snapshot = async {
            positions
                .next_observation()
                .await
                .context("production positions stream snapshot")
        };
        let portfolio_snapshot = async {
            match portfolio.next_observation().await {
                Ok(snapshot) => Ok(Some(snapshot)),
                Err(e) if e.is::<MissingInitialSnapshot>() => Ok(None),
                Err(e) => Err(e.context("production portfolio stream snapshot")),
            }
        };
        let ((), positions, portfolio) = tokio::try_join!(
            order_and_trade_acknowledgement,
            positions_snapshot,
            portfolio_snapshot,
        )?;
        let after = self
            .production_cash_cut(account, &verified, max_age_ns)
            .await?;
        let as_of = now();
        before
            .inventory
            .verify_convergence(&after.inventory, as_of, max_age_ns, max_age_ns)?;
        let valid_observation = |observation: &FinancialObservation| {
            observation.account == account
                && (started_at..=as_of).contains(&observation.received_at)
        };
        anyhow::ensure!(
            as_of.as_u64().saturating_sub(started_at.as_u64()) <= max_age_ns
                && valid_observation(&positions)
                && portfolio.as_ref().is_none_or(valid_observation),
            "production private stream observations do not share the verified account cut"
        );
        let positions = PositionInventory::initial(&positions.payload)?;
        if let Some(snapshot) = &portfolio {
            positions.verify(&after.inventory, &snapshot.payload)?;
        } else {
            positions.verify_positions(&after.inventory)?;
        }
        Ok(ProductionPrivateStreamAudit {
            account: after,
            portfolio_snapshot_from_stream: portfolio.is_some(),
        })
    }

    /// Reconcile production operations from account opening with current cash and holdings.
    ///
    /// Supply verified manifests for closed holdings as well as current positions.
    /// Operation rows attest payments and quantities. A broker trade report is a separate source of
    /// historical order identities.
    ///
    /// # Errors
    /// Returns an error if it encounters missing or unsupported operations, an unstable account,
    /// and any accounting difference.
    pub async fn audit_production_cash_history(
        &self,
        account: &str,
        manifests: &[InstrumentManifest],
        book: &TermsBook,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<ProductionCashHistoryAudit> {
        let (audit, _, _) = self
            .production_cash_history(account, manifests, book, max_age_ns, max_pages)
            .await?;
        Ok(audit)
    }

    /// Compares the cash history with independently generated broker report tasks.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent report identities, trade details, fees, or
    /// cash history.
    pub async fn audit_production_broker_reports(
        &self,
        account: &str,
        manifests: &[InstrumentManifest],
        book: &TermsBook,
        max_age_ns: u64,
        max_pages: usize,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<(ProductionCashHistoryAudit, BrokerReportCoverage)> {
        crate::broker_report::validate_tasks(self.environment(), account, tasks)?;
        let (audit, history, instruments) = self
            .production_cash_history(account, manifests, book, max_age_ns, max_pages)
            .await?;
        let coverage = self
            .verify_broker_reports(tasks, &history, &instruments)
            .await?;
        Ok((audit, coverage))
    }

    pub(crate) async fn production_cash_history(
        &self,
        account: &str,
        manifests: &[InstrumentManifest],
        book: &TermsBook,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<(
        ProductionCashHistoryAudit,
        history_recovery::ReconciledSpotHistory,
        Vec<VerifiedInstrument>,
    )> {
        let verified = self.verify_history_inventory(manifests, book).await?;

        for item in &verified {
            if item.manifest.family == InstrumentFamily::Bond {
                item.production_bond_history_nominal()?;
            }
        }
        self.production_cash_history_cut(account, verified, max_age_ns, max_pages)
            .await?
            .reconcile()
    }

    pub(crate) async fn verify_history_inventory(
        &self,
        manifests: &[InstrumentManifest],
        book: &TermsBook,
    ) -> anyhow::Result<Vec<VerifiedInstrument>> {
        self.verify_cash_inventory(manifests, book, true).await
    }

    pub(crate) async fn production_cash_history_cut(
        &self,
        account: &str,
        verified: Vec<VerifiedInstrument>,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<CashHistoryCut> {
        let started_at = now();
        let before = self
            .production_cash_cut(account, &verified, max_age_ns)
            .await?;
        let opened_at = before
            .access
            .opened_at
            .context("production account opening time missing")?;
        let cut = now();
        let operations =
            reconciliation::account_operations(self, account, opened_at, cut, max_pages).await?;
        let after = self
            .production_cash_cut(account, &verified, max_age_ns)
            .await?;
        let window = ObservationWindow {
            started_at,
            received_at: now(),
        };
        window.validate(window.received_at, max_age_ns, max_age_ns)?;
        before.inventory.verify_convergence(
            &after.inventory,
            window.received_at,
            max_age_ns,
            max_age_ns,
        )?;
        anyhow::ensure!(
            started_at <= before.access.window.started_at
                && before.inventory.portfolio_window.received_at <= cut
                && cut <= after.access.window.started_at
                && after.access.window.received_at <= after.inventory.positions_window.started_at,
            "cash history observations out of order"
        );
        anyhow::ensure!(
            after.inventory.account == account
                && after.access.account == account
                && after.access.opened_at == Some(opened_at),
            "production history account changed"
        );
        Ok(CashHistoryCut {
            boards: HashMap::new(),
            window,
            after,
            opened_at,
            cut,
            operations,
            verified,
        })
    }

    /// Checks the selected funding limits and gets a production broker estimate for a limit order.
    ///
    /// The check is read-only and does not reserve balance or authorize a later submission.
    ///
    /// # Errors
    /// Returns an error if it encounters unavailable trading, insufficient lot limits, and
    /// invalid estimates.
    pub async fn preview_production_order(
        &self,
        account: &str,
        manifests: &[InstrumentManifest],
        book: &TermsBook,
        request: &ProductionOrderPreviewRequest,
        max_age_ns: u64,
    ) -> anyhow::Result<ProductionOrderPreview> {
        let verified = self
            .verify_production_cash_instruments(manifests, book)
            .await?;
        let instrument = verified
            .iter()
            .find(|item| item.manifest.mapping.instrument == request.instrument_id)
            .context("order instrument absent from verified production scope")?;
        anyhow::ensure!(
            request.lots > 0,
            "order preview requires positive integral lots"
        );
        let started_at = now();
        let cut = match request.funding {
            OrderFunding::OwnFunds => Some(
                self.production_cash_cut(account, &verified, max_age_ns)
                    .await?,
            ),
            OrderFunding::Margin => {
                anyhow::ensure!(
                    self.production_account_access(account).await?.full_access,
                    "production account lacks full access"
                );
                anyhow::ensure!(
                    self.production_margin_status(account).await?
                        == ProductionMarginStatus::Available,
                    "broker margin facility is disabled for this account"
                );
                None
            }
        };
        let status = self.trading_status(&instrument.manifest.mapping).await?;
        status.require_exchange_order(OrderInstruction::LimitDay)?;
        let at = now();
        let terms = book.resolve(request.instrument_id, at, at)?;
        let mut order = PreparedOrder::prepare(
            account,
            UUID4::new(),
            ClientOrderId::from("ORDER-PREVIEW"),
            instrument,
            terms,
            request.side,
            OrderInstruction::LimitDay,
            Decimal::from(request.lots) * Decimal::from(instrument.manifest.mapping.lot_size),
            Some(request.price),
            at,
            max_age_ns,
        )?;

        if instrument.manifest.family == InstrumentFamily::Bond {
            instrument.require_bond_window(started_at, at)?;
            order =
                order.with_production_bond_nominal(instrument.production_bond_order_nominal()?)?;
        }
        crate::production_risk::check_cash_order_value(
            &order,
            Some(instrument),
            self.cash_preview_value_limit,
        )?;
        let order_params = json!({"accountId": account, "instrumentId": order.uid(), "price": order.cash_limit()?});
        let limits = self
            .post("OrdersService", "GetMaxLots", order_params.clone())
            .await?;
        let max_lots = risk::verify(&order, limits, Currency::RUB(), request.funding)?;
        let preview = self
            .production_order_estimate(&order, request.funding, max_lots)
            .await?;

        if let Some(cut) = &cut {
            verify_cash_coverage(cut, &order, &preview)?;
            self.production_no_orders(account).await?;
        }
        let bond = instrument.manifest.family == InstrumentFamily::Bond;
        if bond {
            crate::production_bonds::verify_accrued(instrument, &order, &preview)?;
            let refreshed = instrument.refreshed(self, book).await?;
            crate::production_bonds::verify_accrued(&refreshed, &order, &preview)?;
        }
        let end = now();
        if bond {
            instrument.require_bond_window(started_at, end)?;
        }
        anyhow::ensure!(
            end.as_u64()
                .checked_sub(started_at.as_u64())
                .is_some_and(|age| age <= max_age_ns)
                && book.resolve(request.instrument_id, end, end)?.id == terms.id,
            "production order preview exceeded the freshness budget or changed terms"
        );
        Ok(preview)
    }

    pub(crate) async fn delivery_order_estimate(
        &self,
        order: &PreparedOrder,
        terms: &DatedTerms,
    ) -> anyhow::Result<ProductionOrderPreview> {
        let price = delivery_limit(order, terms)?;
        let limits = self
            .max_lots(json!({
                "accountId":order.account(),"instrumentId":order.uid(),"price":price
            }))
            .await?;
        let funding = OrderFunding::OwnFunds;
        let max_lots = risk::verify(order, limits, Currency::RUB(), funding)?;
        self.cash_order_estimate(order, funding, max_lots).await
    }

    pub(crate) async fn sandbox_delivery_replacement_estimate(
        &self,
        revised: &PreparedOrder,
        original: &PreparedOrder,
        terms: &DatedTerms,
    ) -> anyhow::Result<ProductionOrderPreview> {
        anyhow::ensure!(
            self.environment() == Environment::Sandbox,
            "expected sandbox class account"
        );
        revised.validate_replacement(original)?;
        let price = delivery_limit(revised, terms)?;
        let funding = OrderFunding::OwnFunds;
        let capacity = if risk::requires_class_capacity(revised, Some(original))?
            || revised.lots() > original.lots()
        {
            let limits = self
                .max_lots(json!({
                    "accountId":revised.account(),"instrumentId":revised.uid(),"price":price
                }))
                .await?;

            match revised.side() {
                OrderSide::Buy => risk::verify(revised, limits, Currency::RUB(), funding)?,
                OrderSide::Sell => risk::delivery_sale_capacity(revised, original, limits)?,
            }
        } else {
            // The retained order already reserves this quantity. The live
            // wallet check below still has to cover the revised commission.
            original.lots()
        };
        self.cash_order_estimate(revised, funding, capacity).await
    }

    pub(crate) async fn production_order_estimate(
        &self,
        order: &PreparedOrder,
        funding: OrderFunding,
        max_lots: i64,
    ) -> anyhow::Result<ProductionOrderPreview> {
        anyhow::ensure!(
            self.environment() == Environment::Production,
            "production endpoint required"
        );
        self.cash_order_estimate(order, funding, max_lots).await
    }

    pub(crate) async fn cash_order_estimate(
        &self,
        order: &PreparedOrder,
        funding: OrderFunding,
        max_lots: i64,
    ) -> anyhow::Result<ProductionOrderPreview> {
        let quoted = self.cash_price_response(order).await?;
        verify_estimate(order, quoted, funding, max_lots)
    }

    pub(crate) async fn cash_price_response(&self, order: &PreparedOrder) -> anyhow::Result<Value> {
        self.cash_price_at(order, order.cash_limit()?).await
    }

    pub(crate) async fn sandbox_bond_price_response(
        &self,
        order: &PreparedOrder,
        terms: &DatedTerms,
    ) -> anyhow::Result<Value> {
        anyhow::ensure!(
            self.environment() == Environment::Sandbox
                && matches!(terms.money.quotation, QuoteConvention::CleanPercent { nominal_currency, nominal_fx: None, .. } if nominal_currency == Currency::RUB()),
            "expected a sandbox bond limit with RUB nominal"
        );
        let price = order.class_unit_limit(terms)?;
        if order.production_bond_nominal().is_some() {
            anyhow::ensure!(
                order.cash_limit()?.as_ref() == Some(&price),
                "bond estimate differs from dated clean price"
            );
        }
        self.cash_price_at(order, Some(price)).await
    }

    async fn cash_price_at(
        &self,
        order: &PreparedOrder,
        price: Option<Value>,
    ) -> anyhow::Result<Value> {
        let (service, method) = match self.environment() {
            Environment::Sandbox => ("SandboxService", "GetSandboxOrderPrice"),
            Environment::Production => ("OrdersService", "GetOrderPrice"),
        };
        let body = order.request_body()?;
        self.post(service, method, json!({
            "accountId": order.account(), "instrumentId": order.uid(),
            "price": price, "direction": body["direction"], "quantity": order.lots().to_string(),
        })).await
    }

    async fn verify_production_cash_instruments(
        &self,
        manifests: &[InstrumentManifest],
        book: &TermsBook,
    ) -> anyhow::Result<Vec<VerifiedInstrument>> {
        self.verify_cash_inventory(manifests, book, false).await
    }

    async fn verify_cash_inventory(
        &self,
        manifests: &[InstrumentManifest],
        book: &TermsBook,
        history: bool,
    ) -> anyhow::Result<Vec<VerifiedInstrument>> {
        let with_contracts = history
            && manifests.iter().any(|m| {
                matches!(
                    m.family,
                    InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
                )
            });
        anyhow::ensure!(
            self.environment() == Environment::Production,
            "production endpoint required"
        );
        let mut verified = Vec::with_capacity(manifests.len());
        for manifest in manifests {
            anyhow::ensure!(
                matches!(
                    manifest.family,
                    InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
                ) || with_contracts
                    && matches!(
                        manifest.family,
                        InstrumentFamily::Future | InstrumentFamily::Option
                    ),
                "unsupported production cash instrument"
            );
            let instrument = self.verify_instrument(manifest, book).await?;
            if !history && manifest.family == InstrumentFamily::Bond {
                instrument.production_bond_history_nominal()?;
            }
            let at = now();
            let terms = book.resolve(manifest.mapping.instrument, at, at)?;
            anyhow::ensure!(
                terms.money.currency == Currency::RUB(),
                "production cash scope requires RUB settlement"
            );
            verified.push(instrument);
        }
        Ok(verified)
    }

    async fn production_no_orders(&self, account: &str) -> anyhow::Result<()> {
        let request = json!({"accountId": account});
        let orders = self
            .post("OrdersService", "GetOrders", request.clone())
            .await?;
        require_empty(&orders, "orders")?;
        let mut stop_request = request;
        stop_request["status"] = json!("STOP_ORDER_STATUS_ACTIVE");
        let stops = self
            .post("StopOrdersService", "GetStopOrders", stop_request)
            .await?;
        require_empty(&stops, "stopOrders")
    }

    pub(crate) async fn production_cash_cut(
        &self,
        account: &str,
        verified: &[VerifiedInstrument],
        max_age_ns: u64,
    ) -> anyhow::Result<ProductionCashAudit> {
        anyhow::ensure!(
            self.environment() == Environment::Production,
            "production endpoint required"
        );
        let started_at = now();
        let access = self.production_account_access(account).await?;
        self.production_no_orders(account).await?;
        let (before, left) = self.production_cash_observation(account, verified).await?;
        let (inventory, right) = self.production_cash_observation(account, verified).await?;
        self.production_no_orders(account).await?;
        let at = now();
        anyhow::ensure!(
            at.as_u64().saturating_sub(started_at.as_u64()) <= max_age_ns,
            "production account and orders cut exceeded the freshness budget"
        );
        let balance = accounts::unencumbered_cash_balance(
            &before, &left, &inventory, &right, at, max_age_ns,
        )?;
        let [portfolio_rub] = inventory.currency_rows.as_slice() else {
            anyhow::bail!("expected one RUB cash row in the production portfolio");
        };
        anyhow::ensure!(
            portfolio_rub.quantity == balance.total.as_decimal(),
            "production portfolio cash differs from Positions"
        );
        Ok(ProductionCashAudit {
            access,
            balance,
            inventory,
        })
    }

    async fn production_account_access(&self, account: &str) -> anyhow::Result<AccountAccess> {
        anyhow::ensure!(
            self.environment() == Environment::Production,
            "production account access requires a production client"
        );
        self.account_access(account).await
    }

    async fn production_cash_observation(
        &self,
        account: &str,
        verified: &[VerifiedInstrument],
    ) -> anyhow::Result<(AccountObservation, WithdrawalObservation)> {
        let request = json!({"accountId": account});
        let started_at = now();
        let positions = self
            .post("OperationsService", "GetPositions", request.clone())
            .await?;
        let positions_window = ObservationWindow {
            started_at,
            received_at: now(),
        };
        let started_at = now();
        let portfolio = self
            .post("OperationsService", "GetPortfolio", request.clone())
            .await?;
        let portfolio_window = ObservationWindow {
            started_at,
            received_at: now(),
        };
        verify_portfolio_cash(&portfolio)?;
        let derivative = verify_derivative_margin(&portfolio, verified)?;
        let inventory = accounts::decode(
            account,
            positions,
            portfolio,
            verified,
            (positions_window, portfolio_window),
        )?;

        if derivative {
            verify_flat_contracts(&inventory, verified)?;
        }
        let started_at = now();
        let limits = self
            .post("OperationsService", "GetWithdrawLimits", request)
            .await?;
        let withdrawal = WithdrawalObservation::decode(
            limits,
            ObservationWindow {
                started_at,
                received_at: now(),
            },
        )?;
        Ok((inventory, withdrawal))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Estimate {
    total_order_amount: WireMoney,
    initial_order_amount: WireMoney,
    executed_commission: WireMoney,
    lots_requested: Value,
    extra_bond: Option<BondEstimate>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BondEstimate {
    aci_value: WireMoney,
}

fn delivery_limit(order: &PreparedOrder, terms: &DatedTerms) -> anyhow::Result<Value> {
    let price = order.class_unit_limit(terms)?;
    anyhow::ensure!(
        matches!(
            terms.money.quotation,
            QuoteConvention::CurrencyPerQuoteNominal { .. }
        ) && order.cash_limit()?.as_ref() == Some(&price),
        "delivery price differs from monetary unit limit"
    );
    Ok(price)
}

fn verify_estimate(
    order: &PreparedOrder,
    response: Value,
    funding: OrderFunding,
    max_lots: i64,
) -> anyhow::Result<ProductionOrderPreview> {
    let price = verify_cash_price(order, response, Environment::Production)?;
    Ok(price.into_preview(funding, max_lots))
}

impl CashOrderPrice {
    pub(crate) fn into_preview(
        self,
        funding: OrderFunding,
        max_lots: i64,
    ) -> ProductionOrderPreview {
        ProductionOrderPreview {
            lots: self.lots,
            funding,
            max_lots,
            principal: self.principal,
            accrued_interest: self.accrued_interest,
            commission: self.commission,
            estimated_cash_movement: self.estimated_cash_movement,
        }
    }
}

fn cash_principal_nanos(order: &PreparedOrder) -> anyhow::Result<i128> {
    let units = order.native_units(order.lots())?;
    // The broker quotes cash per native unit, including FX contracts
    // whose exchange price is quoted for a multiple of the base asset.
    order
        .cash_price_nanos()?
        .context("limit price required")?
        .checked_mul(i128::from(units))
        .context("production order notional overflow")
}

pub(crate) fn verify_cash_price(
    order: &PreparedOrder,
    response: Value,
    environment: Environment,
) -> anyhow::Result<CashOrderPrice> {
    verify_cash_amounts(
        order,
        response,
        cash_principal_nanos(order)?,
        order.production_bond_nominal().map(|_| environment),
    )
}

// Production GetOrderPrice rounds the total clean value of an indexed
// issue to kopecks, including half-kopeck ties. Keep the wire price exact.
pub(crate) fn verify_indexed_cash_price(
    order: &PreparedOrder,
    response: Value,
) -> anyhow::Result<CashOrderPrice> {
    const KOPECK: i128 = 10_000_000;
    let nanos = cash_principal_nanos(order)?;
    let principal = nanos
        .checked_add(KOPECK / 2)
        .context("indexed principal rounding overflow")?
        / KOPECK
        * KOPECK;
    anyhow::ensure!(
        order.production_bond_nominal().is_some() && principal > 0,
        "expected a positive indexed bond price"
    );
    verify_cash_amounts(order, response, principal, Some(Environment::Production))
}

pub(crate) fn verify_cash_amounts(
    order: &PreparedOrder,
    response: Value,
    principal_nanos: i128,
    bond_environment: Option<Environment>,
) -> anyhow::Result<CashOrderPrice> {
    let bond = bond_environment.is_some();
    let estimate: Estimate = serde_json::from_value(response)?;
    let principal = estimate.initial_order_amount.exact()?;
    let commission = estimate.executed_commission.exact()?;
    let total = estimate.total_order_amount.exact()?;
    let rub = Currency::RUB();
    anyhow::ensure!(
        [principal, commission, total]
            .iter()
            .all(|amount| amount.currency == rub && amount.amount_nanos >= 0),
        "production price estimate requires nonnegative RUB amounts"
    );
    let exact = Decimal::try_from_i128_with_scale(principal_nanos, 9)?;
    let principal_amount = Decimal::try_from_i128_with_scale(principal.amount_nanos, 9)?;
    // GetOrderPrice can settle the aggregate share or fund estimate to
    // kopecks. Keep the submitted limit and the execution ledger exact.
    let rounded_equity = !bond
        && matches!(
            order.family(),
            Some(InstrumentFamily::Share | InstrumentFamily::Fund)
        )
        && principal_amount > Decimal::ZERO
        && principal_amount
            == exact.round_dp_with_strategy(2, RoundingStrategy::MidpointAwayFromZero);
    let mut accrued = Decimal::ZERO;

    if bond {
        let value = estimate
            .extra_bond
            .context("production estimate omitted bond accrued interest")?
            .aci_value
            .exact()?;
        anyhow::ensure!(
            value.currency == rub && value.amount_nanos >= 0,
            "invalid estimated bond accrued interest"
        );
        // Both order price endpoints return interest for the entire request.
        // Only the instrument reference expresses it per security.
        accrued = Decimal::try_from_i128_with_scale(value.amount_nanos, 9)?;
    }
    anyhow::ensure!(
        integer(&estimate.lots_requested)? == order.lots()
            && (principal_amount == exact || rounded_equity),
        "broker order estimate disagrees with requested price or lots"
    );
    let amount = |value| Decimal::try_from_i128_with_scale(value, 9);
    let fee = amount(commission.amount_nanos)?;
    let estimated_total = amount(total.amount_nanos)?;
    let dirty = principal_amount
        .checked_add(accrued)
        .context("production dirty notional overflow")?;
    // Sandbox truncates the 0.05% commission and the net sale amount
    // independently to nanorubles. The fractional fee reduces proceeds by
    // exactly one more nanoruble than the displayed fee.
    let fractional_fee =
        bond_environment == Some(Environment::Sandbox) && principal.amount_nanos % 2_000 != 0;

    if fractional_fee {
        anyhow::ensure!(
            commission.amount_nanos == principal.amount_nanos / 2_000,
            "sandbox bond fractional commission mismatch"
        );
    }
    let calculated_total = match order.side() {
        OrderSide::Buy => dirty.checked_add(fee),
        OrderSide::Sell if fractional_fee => dirty
            .checked_sub(fee)
            .and_then(|amount| amount.checked_sub(Decimal::new(1, 9))),
        OrderSide::Sell => dirty.checked_sub(fee),
    };
    anyhow::ensure!(
        calculated_total == Some(estimated_total),
        "production order estimate disagrees with fees"
    );
    Ok(CashOrderPrice {
        lots: order.lots(),
        principal: Money::from_decimal_exact(principal_amount, rub)?,
        accrued_interest: bond
            .then(|| Money::from_decimal_exact(accrued, rub))
            .transpose()?,
        commission: Money::from_decimal_exact(fee, rub)?,
        estimated_cash_movement: Money::from_decimal_exact(estimated_total, rub)?,
    })
}

pub(crate) fn verify_cash_coverage(
    cut: &ProductionCashAudit,
    order: &PreparedOrder,
    preview: &ProductionOrderPreview,
) -> anyhow::Result<()> {
    match order.side() {
        OrderSide::Buy => anyhow::ensure!(
            preview.required_buy_cash(order)? <= cut.balance.free,
            "purchase including commission exceeds own cash"
        ),
        OrderSide::Sell => {
            let held = order
                .spot_holding(&cut.inventory)?
                .map_or(0, |row| row.unblocked);
            anyhow::ensure!(
                held >= order.native_units(order.lots())?,
                "sale exceeds own unblocked position"
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::orders::tests::prepared;

    fn indexed_order(side: OrderSide, lots: i64, price: Decimal) -> PreparedOrder {
        let (mut issue, mut terms) = crate::orders::tests::bond_fixture();
        issue.source["instrument"]["indexedNominalFlag"] = json!(true);
        issue.manifest.mapping.price_precision = 3;
        issue.min_price_increment = Decimal::new(1, 3);
        terms.money.price_increment = issue.min_price_increment;
        let nominal = Decimal::new(152_723, 2);
        terms.money.quotation = QuoteConvention::CleanPercent {
            nominal,
            nominal_currency: Currency::RUB(),
            nominal_fx: None,
        };
        PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("INDEXED"),
            &issue,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::from(lots),
            Some(price),
            11.into(),
            5,
        )
        .unwrap()
        .with_production_bond_nominal(nominal)
        .unwrap()
    }

    #[rstest]
    fn indexed_preview_checks_exact_purchase_and_gross_limits_after_rounding_down() {
        use crate::production_risk::{CashExposureLimits, PurchaseCost, tests::setup};

        let order = indexed_order(OrderSide::Buy, 1, Decimal::new(81_999, 3));
        let preview = ProductionOrderPreview {
            lots: 1,
            max_lots: 1,
            funding: OrderFunding::OwnFunds,
            principal: Money::from("1252.31 RUB"),
            accrued_interest: Some(Money::from("10.25 RUB")),
            commission: Money::from("3.76 RUB"),
            estimated_cash_movement: Money::from("1266.32 RUB"),
        };
        let cost = PurchaseCost::new(&order, &preview).unwrap();
        let (_, mut inventory, _) = setup();
        inventory.reported_cash_exposure_rub_nanos = Some(0);
        let mut caps = CashExposureLimits {
            max_purchase_rub_nanos: 1_266_323_327_700,
            max_gross_exposure_rub_nanos: 1_262_563_327_700,
        };
        caps.check_purchases(&inventory, [&cost]).unwrap();
        caps.max_purchase_rub_nanos -= 1;
        assert!(caps.check_purchases(&inventory, [&cost]).is_err());
        caps.max_purchase_rub_nanos += 1;
        caps.max_gross_exposure_rub_nanos -= 1;
        assert!(caps.check_purchases(&inventory, [&cost]).is_err());
    }

    #[rstest]
    fn sandbox_indexed_sale_checks_independently_truncated_fee_and_proceeds() {
        let order = indexed_order(OrderSide::Sell, 2, Decimal::new(97_531, 3));
        let rub =
            |units: i64, nano: i32| json!({"currency":"rub","units":units.to_string(),"nano":nano});
        let response = |nano| {
            json!({
                "lotsRequested":"2","initialOrderAmount":rub(2979,45_382_600),
                "executedCommission":rub(1,489_522_691),"totalOrderAmount":rub(2998,nano),
                "extraBond":{"aciValue":rub(20,500_000_000)}
            })
        };
        let total = 55_859_908;
        let check = |value| verify_cash_price(&order, value, Environment::Sandbox);
        let price = check(response(total)).unwrap();
        assert_eq!(
            price.commission.as_decimal(),
            Decimal::new(1_489_522_691, 9)
        );
        assert_eq!(
            price.estimated_cash_movement.as_decimal(),
            Decimal::new(2_998_055_859_908, 9)
        );
        let mut wrong_fee = response(total);
        wrong_fee["executedCommission"] = rub(1, 489_522_692);
        assert!(check(wrong_fee).is_err());
        assert!(check(response(total + 1)).is_err());
        assert!(check(response(total - 1)).is_err());
        assert!(verify_cash_price(&order, response(total), Environment::Production).is_err());
    }

    #[rstest::rstest]
    #[case(97_531, 1, 148_952)]
    #[case(97_531, 2, 297_905)]
    #[case(97_531, 3, 446_857)]
    #[case(50_000, 1, 76_362)]
    #[case(50_000, 3, 229_085)]
    fn indexed_estimate_rounds_aggregate_only(
        #[case] millis: i64,
        #[case] lots: i64,
        #[case] principal: i64,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    ) {
        let price = Decimal::new(millis, 3);
        let order = indexed_order(side, lots, price);
        let wire = |n: i64| json!({"currency":"rub","units":(n / 100).to_string(),"nano":(n % 100) * 10_000_000});
        let interest = lots * 1025;
        let fee = if side == OrderSide::Buy { 10 } else { -10 };
        let response = |amount| {
            json!({
                "lotsRequested":lots.to_string(), "initialOrderAmount":wire(amount),
                "executedCommission":wire(10), "totalOrderAmount":wire(amount + interest + fee),
                "extraBond":{"aciValue":wire(interest)}
            })
        };
        let check = |amount| verify_indexed_cash_price(&order, response(amount));
        let quote = check(principal).unwrap();
        assert_eq!(quote.principal.as_decimal(), Decimal::new(principal, 2));
        assert_eq!(
            quote.estimated_cash_movement.as_decimal(),
            Decimal::new(principal + interest + fee, 2)
        );
        assert_eq!(order.native_price(), Some(price));

        if side == OrderSide::Buy {
            let preview = quote.into_preview(OrderFunding::OwnFunds, lots);
            let exact = price * Decimal::new(152_723, 4) * Decimal::from(lots)
                + Decimal::new(interest + fee, 2);
            let debit = preview.required_buy_cash(&order).unwrap();
            assert_eq!(
                debit.as_decimal(),
                exact.max(preview.estimated_cash_movement.as_decimal())
            );
        }
        assert!(check(principal - 1).is_err());
        assert!(check(principal + 1).is_err());
        assert!(verify_cash_price(&order, response(principal), Environment::Production).is_err());
    }

    #[rstest]
    #[case(InstrumentFamily::Fund, 15_994, 1, 1_599, 5)]
    #[case(InstrumentFamily::Fund, 15_994, 2, 3_199, 10)]
    #[case(InstrumentFamily::Fund, 15_994, 3, 4_798, 15)]
    #[case(InstrumentFamily::Fund, 15_994, 7, 11_196, 34)]
    #[case(InstrumentFamily::Share, 52_735, 1, 5_274, 16)]
    #[case(InstrumentFamily::Share, 52_735, 2, 10_547, 32)]
    #[case(InstrumentFamily::Share, 52_735, 3, 15_821, 48)]
    #[case(InstrumentFamily::Share, 52_735, 7, 36_915, 111)]
    fn equity_estimate_rounds_aggregate_but_reserves_at_least_the_exact_limit(
        #[case] family: InstrumentFamily,
        #[case] millis: i64,
        #[case] lots: i64,
        #[case] principal: i64,
        #[case] fee: i64,
    ) {
        let (mut verified, mut terms) = crate::orders::tests::fixture();
        verified.manifest.family = family;
        verified.manifest.mapping.lot_size = 1;
        verified.manifest.mapping.price_precision = 3;
        verified.min_price_increment = Decimal::new(1, 3);
        terms.money.price_increment = verified.min_price_increment;
        terms.money.lot_size = Decimal::ONE;
        let price = Decimal::new(millis, 3);
        let wire = |n: i64| json!({"currency":"rub","units":(n / 100).to_string(),"nano":(n % 100) * 10_000_000});

        for side in [OrderSide::Buy, OrderSide::Sell] {
            let order = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("EQUITY"),
                &verified,
                &terms,
                side,
                OrderInstruction::LimitDay,
                Decimal::from(lots),
                Some(price),
                11.into(),
                5,
            )
            .unwrap();
            let delta = if side == OrderSide::Buy { fee } else { -fee };
            let response = |amount| {
                json!({
                    "lotsRequested": lots.to_string(), "initialOrderAmount": wire(amount),
                    "executedCommission": wire(fee), "totalOrderAmount": wire(amount + delta),
                })
            };
            let check = |value| verify_estimate(&order, value, OrderFunding::OwnFunds, lots);
            let preview = check(response(principal)).unwrap();
            assert_eq!(preview.principal.as_decimal(), Decimal::new(principal, 2));
            assert_eq!(
                preview.estimated_cash_movement.as_decimal(),
                Decimal::new(principal + delta, 2)
            );
            assert_eq!(order.native_price(), Some(price));

            // Even a self-consistent estimate one kopeck away must fail.
            assert!(check(response(principal + 1)).is_err());
            assert!(check(response(principal - 1)).is_err());
            let mut wrong = response(principal);
            wrong["lotsRequested"] = json!((lots + 1).to_string());
            assert!(check(wrong).is_err());
            let mut wrong = response(principal);
            wrong["totalOrderAmount"] = wire(principal + delta + 1);
            assert!(check(wrong).is_err());

            if side == OrderSide::Buy {
                let exact = price * Decimal::from(lots);
                let reserve = exact.max(Decimal::new(principal, 2)) + Decimal::new(fee, 2);
                assert_eq!(
                    preview.required_buy_cash(&order).unwrap().as_decimal(),
                    reserve
                );
                check_equity_reservation(order, preview, reserve);
            }
        }
    }

    fn check_equity_reservation(
        order: PreparedOrder,
        preview: ProductionOrderPreview,
        reserve: Decimal,
    ) {
        use crate::{
            execution::{CashListBudget, money_nanos},
            production_risk::{CashExposureLimits, tests::setup},
        };

        let (_, mut inventory, _) = setup();
        inventory.reported_cash_exposure_rub_nanos = Some(0);
        let access = AccountAccess {
            account: order.account().to_owned(),
            full_access: true,
            opened_at: None,
            window: inventory.positions_window,
        };
        let balance = |amount| {
            let rub = Currency::RUB();
            let free = Money::from_decimal_exact(amount, rub).unwrap();
            AccountBalance::new_checked(free, Money::zero(rub), free).unwrap()
        };
        let mut cut = ProductionCashAudit {
            access,
            inventory,
            balance: balance(reserve),
        };
        let debit = money_nanos(cut.balance.free).unwrap();
        let limits = CashExposureLimits {
            max_purchase_rub_nanos: debit,
            max_gross_exposure_rub_nanos: debit - money_nanos(preview.commission).unwrap(),
        };
        let estimates = [(order, preview)];
        let check = |audit: &ProductionCashAudit, limits| {
            CashListBudget::verify_previews(&audit.inventory, audit, &estimates, Some(limits))
        };
        check(&cut, limits).unwrap();
        let mut tight = limits;
        tight.max_purchase_rub_nanos -= 1;
        assert!(check(&cut, tight).is_err());
        tight = limits;
        tight.max_gross_exposure_rub_nanos -= 1;
        assert!(check(&cut, tight).is_err());
        cut.balance = balance(reserve - Decimal::new(1, 9));
        assert!(check(&cut, limits).is_err());
    }

    #[rstest]
    #[case(1000, 1, 123_755, 1, 12_375_500_000_000, 6_187_750_000)]
    #[case(1, 1, 97_775_000, 1, 9_777_500_000_000, 4_888_750_000)]
    #[case(10_000, 100, 1_002_500, 2, 20_050_000_000_000, 10_025_000_000)]
    fn delivery_estimate_checks_cash_per_unit_and_free_balances(
        #[case] lot: u32,
        #[case] nominal: u32,
        #[case] quote: i64,
        #[case] lots: i64,
        #[case] principal: i64,
        #[case] fee: i64,
    ) {
        let (mut verified, mut terms) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Currency;
        verified.manifest.mapping.lot_size = lot;
        verified.manifest.mapping.price_precision = 4;
        verified.min_price_increment = Decimal::new(1, 4);
        terms.money.lot_size = Decimal::from(lot);
        terms.money.price_increment = verified.min_price_increment;
        terms.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
            quote_nominal: Decimal::from(nominal),
        };
        let units = Decimal::from(lot) * Decimal::from(lots);
        let wire = |n: i64| json!({"currency":"rub","units":(n / 1_000_000_000).to_string(),"nano":n % 1_000_000_000});
        let money = |n| Money::from_decimal_exact(Decimal::new(n, 9), Currency::RUB()).unwrap();

        for side in [OrderSide::Buy, OrderSide::Sell] {
            let order = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("DELIVERY"),
                &verified,
                &terms,
                side,
                OrderInstruction::LimitDay,
                units,
                Some(Decimal::new(quote, 4)),
                11.into(),
                5,
            )
            .unwrap();
            assert_eq!(
                order.cash_limit().unwrap(),
                Some(order.class_unit_limit(&terms).unwrap())
            );
            let total = if side == OrderSide::Buy {
                principal + fee
            } else {
                principal - fee
            };
            let response = json!({
                "lotsRequested":lots.to_string(), "initialOrderAmount":wire(principal),
                "executedCommission":wire(fee), "totalOrderAmount":wire(total),
            });
            let check = |value| verify_estimate(&order, value, OrderFunding::OwnFunds, lots);
            let preview = check(response.clone()).unwrap();
            assert_eq!(preview.principal, money(principal));
            assert_eq!(preview.estimated_cash_movement, money(total));
            let required = if side == OrderSide::Buy { total } else { fee };
            // The next leg may use only the residual balance. No proceeds
            // from an unfilled sale can fund a subsequent purchase.
            let residual = preview
                .verify_delivery_coverage(&order, money(required * 2 - 1), units)
                .unwrap();
            assert_eq!(residual, money(required - 1));
            assert!(
                preview
                    .verify_delivery_coverage(&order, residual, units)
                    .is_err()
            );
            preview
                .verify_delivery_coverage(&order, money(required), units)
                .unwrap();
            assert!(
                preview
                    .verify_delivery_coverage(&order, money(required - 1), units)
                    .is_err()
            );

            if side == OrderSide::Sell {
                assert!(
                    preview
                        .verify_delivery_coverage(&order, money(required), units - Decimal::ONE)
                        .is_err()
                );
            }

            for (field, invalid) in [
                ("initialOrderAmount", wire(principal + 1)),
                ("executedCommission", wire(fee - 1)),
                ("totalOrderAmount", wire(total + 1)),
                ("lotsRequested", json!("0")),
                ("executedCommission", json!({"currency":"usd","units":"1"})),
            ] {
                let mut changed = response.clone();
                changed[field] = invalid;
                assert!(check(changed).is_err());
            }
        }
    }

    #[rstest]
    fn production_bond_multiple_lots_reconcile_quote_partial_reserve_and_split_fills() {
        use nautilus_model::{financial::QuoteConvention, identifiers::AccountId};

        use crate::{orders::BrokerOrderObservation, production_bonds::verify_accrued, reports};

        let (mut bond, mut terms) = crate::orders::tests::fixture();
        let money = |units: &str, nano: i32| json!({"currency":"rub","units":units,"nano":nano});
        bond.manifest.family = InstrumentFamily::Bond;
        bond.manifest.mapping.lot_size = 1;
        bond.manifest.mapping.price_precision = 3;
        bond.min_price_increment = Decimal::new(1, 3);
        bond.source = json!({"instrument": {
            "nominal":money("1000", 0),"initialNominal":money("1000", 0),
            "aciValue":money("2",330_000_000),
            "floatingCouponFlag":false,"perpetualFlag":false,"amortizationFlag":false
        }});
        let nominal = bond.production_bond_nominal().unwrap();
        terms.money.lot_size = Decimal::ONE;
        terms.money.price_increment = bond.min_price_increment;
        terms.money.quotation = QuoteConvention::CleanPercent {
            nominal,
            nominal_currency: Currency::RUB(),
            nominal_fx: None,
        };
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("MULTI"),
            &bond,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(3),
            Some(Decimal::new(49_954, 3)),
            11.into(),
            5,
        )
        .unwrap()
        .with_production_bond_nominal(nominal)
        .unwrap();
        let preview = verify_estimate(&order, json!({
            "lotsRequested":"3", "initialOrderAmount":money("1498",620_000_000),
            "executedCommission":money("1",500_000_000), "totalOrderAmount":money("1507",110_000_000),
            "extraBond":{"aciValue":money("6",990_000_000)}
        }), OrderFunding::OwnFunds, 3).unwrap();
        verify_accrued(&bond, &order, &preview).unwrap();
        let mut changed = bond.clone();
        changed.source["instrument"]["aciValue"]["nano"] = json!(330_000_001);
        assert!(verify_accrued(&changed, &order, &preview).is_err());

        let at = "1970-01-01T00:00:00.000000012Z";
        let mut state = json!({
            "orderId":"venue", "orderRequestId":order.request_id().to_string(), "instrumentUid":"uid",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
            "lotsRequested":"3","lotsExecuted":"1","direction":"ORDER_DIRECTION_BUY",
            "orderType":"ORDER_TYPE_LIMIT", "stages":[
                {"tradeId":"one","executionTime":at,"quantity":"1","price":money("499",500_000_000)}
            ]
        });
        let partial = BrokerOrderObservation::decode(&order, state.clone(), 15.into()).unwrap();
        assert_eq!(
            order.remaining_spot_buy_notional(&partial, &bond).unwrap(),
            1_003_740_000_000
        );
        state["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_FILL");
        state["lotsExecuted"] = json!("3");
        state["executedCommission"] = money("1", 500_000_000);
        state["stages"].as_array_mut().unwrap().push(json!({
            "tradeId":"two","executionTime":at,"quantity":"2","price":money("499",540_000_000)
        }));
        let terminal = BrokerOrderObservation::decode(&order, state, 20.into()).unwrap();
        let mut operation = json!({
            "id":"venue","brokerAccountId":"account","instrumentUid":"uid","positionUid":"pos",
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BUY",
            "quantity":"3","quantityDone":"3","payment":money("-1505",-570_000_000),
            "commission":money("-1",-500_000_000),"accruedInt":money("6",990_000_000),
            "tradesInfo":{"trades":[
                {"num":"one","date":at,"quantity":"1","price":money("499",500_000_000)},
                {"num":"two","date":at,"quantity":"2","price":money("499",540_000_000)}
            ]}
        });
        let reconcile = |op| {
            reports::match_terminal_costs_at_precision(
                &order,
                &terminal,
                &terminal.stages,
                &bond,
                op,
                true,
                false,
            )
        };
        let costs = reconcile(operation.clone()).unwrap();
        assert_eq!(costs.bond_cash.unwrap().dirty().unwrap(), 1_505_570_000_000);
        let fills = reports::fill_reports(
            AccountId::from("TBANK_PRODUCTION-account"),
            &order,
            &terminal,
            &costs,
        )
        .unwrap();
        assert_eq!(fills.len(), 2);
        assert_eq!(fills[0].last_px.as_decimal(), Decimal::new(4995, 2));
        assert_eq!(fills[1].last_qty.as_decimal(), Decimal::from(2));
        assert_eq!(fills[1].last_px.as_decimal(), Decimal::new(49954, 3));
        assert_eq!(fills[0].commission.as_decimal(), Decimal::new(5, 1));
        assert_eq!(fills[1].commission.as_decimal(), Decimal::ONE);
        operation["accruedInt"] = money("2", 330_000_000);
        assert!(reconcile(operation).is_err());
    }

    #[rstest]
    #[case::buy(OrderSide::Buy, 2, 1990, 47, 480_000_000, 2038)]
    #[case::sell(OrderSide::Sell, 3, 2985, 71, 220_000_000, 3055)]
    fn cash_price_uses_whole_order_bond_interest_once(
        #[case] side: OrderSide,
        #[case] lots: i64,
        #[case] principal: i64,
        #[case] interest: i64,
        #[case] nano: i32,
        #[case] total: i64,
    ) {
        let (bond, terms) = crate::orders::tests::bond_fixture();
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("BOND-PRICE"),
            &bond,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::from(lots),
            Some(Decimal::new(995, 1)),
            11.into(),
            5,
        )
        .unwrap()
        .with_production_bond_nominal(Decimal::from(1000))
        .unwrap();
        let rub =
            |units: i64, nano: i32| json!({"currency":"rub","units":units.to_string(),"nano":nano});
        let mut response = json!({
            "lotsRequested":lots.to_string(), "initialOrderAmount":rub(principal,0),
            "executedCommission":rub(1,0), "totalOrderAmount":rub(total,nano),
            "extraBond":{"aciValue":rub(interest,nano)}
        });
        let price = verify_cash_price(&order, response.clone(), Environment::Production).unwrap();
        assert_eq!(
            price.accrued_interest.unwrap().as_decimal(),
            Decimal::new(2374, 2) * Decimal::from(lots)
        );
        assert_eq!(
            price.estimated_cash_movement.as_decimal(),
            Decimal::from(total) + Decimal::new(i64::from(nano), 9)
        );
        response["extraBond"]["aciValue"] = rub(23, 740_000_000);
        assert!(verify_cash_price(&order, response, Environment::Production).is_err());
    }

    #[rstest::rstest]
    fn bond_preview_verifies_clean_amount_accrued_interest_and_fee() {
        use nautilus_model::financial::QuoteConvention;

        let (mut verified, mut terms) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Bond;
        verified.manifest.mapping.lot_size = 1;
        verified.manifest.mapping.price_precision = 3;
        verified.min_price_increment = Decimal::new(1, 3);
        terms.money.lot_size = Decimal::ONE;
        terms.money.price_increment = Decimal::new(1, 3);
        let nominal = Decimal::from(1000);
        terms.money.quotation = QuoteConvention::CleanPercent {
            nominal,
            nominal_currency: Currency::RUB(),
            nominal_fx: None,
        };
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("BOND"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::ONE,
            Some(Decimal::new(49_954, 3)),
            11_u64.into(),
            5,
        )
        .unwrap()
        .with_production_bond_nominal(nominal)
        .unwrap();
        assert_eq!(
            order.cash_limit().unwrap(),
            Some(json!({"units":"499","nano":540_000_000}))
        );
        assert_eq!(
            order.request_body().unwrap()["price"],
            json!({"units":"49","nano":954_000_000})
        );
        let money = |units, nano| json!({"currency":"rub","units":units,"nano":nano});
        let mut response = json!({
            "lotsRequested":"1", "initialOrderAmount":money("499", 540_000_000),
            "executedCommission":money("1", 500_000_000), "totalOrderAmount":money("503", 370_000_000),
            "extraBond":{"aciValue":money("2", 330_000_000)}
        });
        let checked = verify_estimate(&order, response.clone(), OrderFunding::OwnFunds, 9).unwrap();
        assert_eq!(
            checked.accrued_interest.unwrap().as_decimal(),
            Decimal::new(233, 2)
        );
        response["extraBond"]["aciValue"]["nano"] = json!(340_000_000);
        assert!(verify_estimate(&order, response, OrderFunding::OwnFunds, 9).is_err());
    }

    #[rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    fn cash_history_rejects_contract_holdings_in_a_mixed_provider(
        #[case] family: InstrumentFamily,
    ) {
        let (mut share, _) = crate::orders::tests::fixture();
        share.manifest.family = InstrumentFamily::Share;
        let mut contract = share.clone();
        contract.manifest.family = family;
        contract.manifest.mapping.instrument = InstrumentId::from("OTHER.MOEX");
        contract.manifest.mapping.uid = "other".into();
        contract.manifest.position_uid = "other-position".into();
        let listings = [share, contract];
        let window = |a: u64, b: u64| ObservationWindow {
            started_at: a.into(),
            received_at: b.into(),
        };
        let mut inventory = accounts::decode(
            "account",
            json!({"accountId":"account"}),
            json!({"accountId":"account","positions":[]}),
            &listings,
            (window(1, 2), window(3, 4)),
        )
        .unwrap();
        inventory.holdings.push(accounts::Holding {
            instrument: listings[0].manifest.mapping.instrument,
            uid: "uid".into(),
            position_uid: "pos".into(),
            terms_id: "terms".into(),
            quantity: 1,
            unblocked: 1,
            blocked: 0,
        });
        verify_flat_contracts(&inventory, &listings).unwrap();
        assert!(verify_flat_contracts(&inventory, &listings[1..]).is_err());
        inventory.holdings[0].instrument = listings[1].manifest.mapping.instrument;
        assert!(verify_flat_contracts(&inventory, &listings).is_err());
    }

    #[rstest]
    fn production_contract_inventory_checks_flat_wallet_and_variation_before_publication() {
        let (mut future, _) = crate::orders::tests::fixture();
        future.manifest.family = InstrumentFamily::Future;
        let window = |n: u64| ObservationWindow {
            started_at: n.into(),
            received_at: (n + 1).into(),
        };
        let zero = json!({"currency":"rub","units":"0"});
        let wallet = json!({"currency":"rub","units":"100"});
        let portfolio = json!({"accountId":"account","positions":[{
            "instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
            "ticker":"RUB000UTSTOM","quantity":{"units":"100"},"blockedLots":{"units":"0"},
            "currentPrice":{"currency":"rub","units":"1"}
        }],"totalAmountShares":zero,"totalAmountBonds":zero,"totalAmountEtf":zero,
        "totalAmountCurrencies":wallet,"totalAmountPortfolio":wallet});
        let read = |rows| {
            decode_derivative_inventory(
                "account",
                json!({"accountId":"account","money":[wallet]}),
                rows,
                std::slice::from_ref(&future),
                (window(1), window(3)),
                None,
            )
        };
        read(portfolio.clone()).unwrap();
        for field in [
            "totalVarMargin",
            "totalVarMarginSettled",
            "totalAmountShares",
        ] {
            let mut changed = portfolio.clone();
            changed[field] = json!({"currency":"rub","nano":1});
            assert!(read(changed).is_err());
        }
        let mut missing = portfolio;
        missing["positions"][0]["currentPrice"] = Value::Null;
        assert!(read(missing).is_err());
    }

    #[rstest]
    #[case("totalVarMargin")]
    #[case("totalVarMarginSettled")]
    fn production_derivative_requires_no_unsettled_variation(#[case] field: &str) {
        let (mut future, _) = crate::orders::tests::fixture();
        future.manifest.family = InstrumentFamily::Future;
        let mut option = future.clone();
        option.manifest.family = InstrumentFamily::Option;
        let contracts = [option, future];
        let mut portfolio = json!({});
        verify_no_variation_margin(&portfolio).unwrap();
        portfolio[field] = json!({"currency":"rub","units":"0"});
        verify_no_variation_margin(&portfolio).unwrap();
        assert!(verify_derivative_margin(&portfolio, &contracts).unwrap());

        for value in [
            json!({"currency":"rub","nano":1}),
            json!({"currency":"rub","nano":-1}),
            json!({"currency":"usd","units":"0"}),
            Value::Null,
        ] {
            portfolio[field] = value;
            assert!(verify_no_variation_margin(&portfolio).is_err());
            assert!(verify_derivative_margin(&portfolio, &contracts).is_err());
        }
    }

    #[rstest::rstest]
    fn margin_components_preserve_signed_equity_and_separate_order_reserves() {
        let money = |units| json!({"currency": "rub", "units": units});
        let mut response = json!({
            "liquidPortfolio": money(-10), "startingMargin": money(45),
            "minimalMargin": money(30), "correctedMargin": money(52),
            "amountOfMissingFunds": money(55),
        });
        let audit = serde_json::from_value::<MarginAttributes>(response.clone())
            .unwrap()
            .into_audit()
            .unwrap();
        assert_eq!(audit.liquid_portfolio.as_decimal(), Decimal::from(-10));
        assert_eq!(audit.margin.initial.as_decimal(), Decimal::from(45));
        assert_eq!(audit.margin.maintenance.as_decimal(), Decimal::from(30));
        assert_eq!(audit.margin_with_orders.as_decimal(), Decimal::from(52));
        assert_eq!(audit.funds_shortfall.as_decimal(), Decimal::from(55));
        assert!(audit.margin.instrument_id.is_none());

        response["correctedMargin"]["currency"] = json!("usd");
        assert!(
            serde_json::from_value::<MarginAttributes>(response)
                .unwrap()
                .into_audit()
                .is_err()
        );
    }

    #[rstest]
    #[case(2_011, 2_011, true)]
    #[case(2_010, 2_011, false)]
    #[case(3_000, 2_010, false)]
    fn cash_preview_requires_own_cash_for_fees(
        #[case] available: i64,
        #[case] total: i64,
        #[case] allowed: bool,
    ) {
        let order = prepared();
        let rub = Currency::RUB();
        let available = Money::from_decimal_exact(Decimal::from(available), rub).unwrap();
        let window = ObservationWindow {
            started_at: 1_u64.into(),
            received_at: 2_u64.into(),
        };
        let cut = ProductionCashAudit {
            access: AccountAccess {
                account: "account".to_owned(),
                full_access: true,
                opened_at: None,
                window,
            },
            balance: AccountBalance::new_checked(available, Money::zero(rub), available).unwrap(),
            inventory: AccountObservation {
                account: "account".to_owned(),
                positions_window: window,
                portfolio_window: window,
                holdings: vec![],
                money: vec![],
                blocked_money: vec![],
                currency_rows: vec![],
                portfolio_rub: None,
                reported_cash_exposure_rub_nanos: None,
                bond_exposure_adjustment: Some(0),
                reported_daily_yield_rub_nanos: None,
                reported_portfolio_value: None,
                reported_averages: std::collections::HashMap::new(),
                bond_marks: std::collections::HashMap::new(),
                futures_margin: None,
            },
        };
        let money = |units| json!({"currency": "rub", "units": units, "nano": 0});
        let response = json!({
            "lotsRequested": "2", "initialOrderAmount": money(2_005),
            "executedCommission": money(6), "totalOrderAmount": money(total),
        });
        let result = verify_estimate(&order, response, OrderFunding::OwnFunds, 2)
            .and_then(|preview| verify_cash_coverage(&cut, &order, &preview));
        assert_eq!(result.is_ok(), allowed);
    }
}

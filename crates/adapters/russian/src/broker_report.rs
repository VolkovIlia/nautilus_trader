// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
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

//! Independent spot execution evidence from T-Bank production broker reports.

use std::{
    collections::{BTreeMap, HashMap, HashSet, hash_map::Entry},
    fmt::Debug,
};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_common::messages::execution::GenerateFillReports;
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::OrderSide,
    financial::TermsBook,
    identifiers::{InstrumentId, TradeId, VenueOrderId},
    reports::FillReport,
    types::Currency,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    accounts::WireMoney,
    bond_valuation::BondSettlements,
    common::segment,
    execution_client::TBankProductionExecutionConfig,
    history_recovery::{HistoricalSpotExecution, ProductionCashOpening, ReconciledSpotHistory},
    order_journal::OrderJournal,
    production_cash::{CashHistoryCut, ProductionCashHistoryAudit},
    provider::{InstrumentFamily, VerifiedInstrument},
    reports::{BondTradeCash, MatchedCosts},
    tbank::{
        BusinessError, Environment, Quotation, TBankClient, TBankHttpStatus, evidence_digest,
        integer,
    },
};

const MAX_TASKS: usize = 24;
const MAX_PAGES: usize = 128;
const MAX_ROWS: usize = 10_000;

// Exact direction labels in Russian-language broker reports.
const BUY_DIRECTION: &str = "\u{41f}\u{43e}\u{43a}\u{443}\u{43f}\u{43a}\u{430}";
const SELL_DIRECTION: &str = "\u{41f}\u{440}\u{43e}\u{434}\u{430}\u{436}\u{430}";

/// A report request interval in UTC.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerReportPeriod {
    pub from: Timestamp,
    pub to: Timestamp,
}

impl BrokerReportPeriod {
    fn validate(self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.from < self.to && self.to <= Timestamp::now(),
            "invalid T-Bank report period"
        );
        Ok(())
    }
}

/// The account and period bound to a broker report task when it is created.
/// Retain this descriptor in private state to fetch the same report after restart.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerReportTask {
    account: String,
    period: BrokerReportPeriod,
    task_id: String,
}

/// Coverage of the independently reconciled production cash history.
#[derive(Default, Serialize)]
pub struct BrokerReportCoverage {
    pub ready_reports: usize,
    pub pending_reports: usize,
    pub matched_trades: usize,
    pub missing_trades: usize,
    pub matched_orders: usize,
    pub matched_evidence_sha256: String,
    /// Exact broker commissions for matched trades. An absent key is unverified.
    /// Excluded from summary serialization and logs to keep trade IDs private.
    #[serde(skip)]
    pub trade_commissions_rub_nanos: HashMap<(InstrumentId, TradeId), i128>,
}

impl Debug for BrokerReportCoverage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(BrokerReportCoverage))
            .field("ready_reports", &self.ready_reports)
            .field("pending_reports", &self.pending_reports)
            .field("matched_trades", &self.matched_trades)
            .field("missing_trades", &self.missing_trades)
            .field("matched_orders", &self.matched_orders)
            .field("matched_evidence_sha256", &self.matched_evidence_sha256)
            .finish_non_exhaustive()
    }
}

impl BrokerReportCoverage {
    /// Returns whether all report tasks and historical executions are accounted for.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        self.ready_reports > 0 && self.pending_reports == 0 && self.missing_trades == 0
    }

    // An order total cannot establish how a fee was split across partial
    // fills. A different final allocation requires explicit reconciliation.
    pub(crate) fn verify_retained_costs(
        &self,
        instrument: InstrumentId,
        costs: &MatchedCosts,
    ) -> anyhow::Result<()> {
        for cost in &costs.costs {
            let trade_id = TradeId::new_checked(&cost.stage.trade_id)?;
            let reported = self
                .trade_commissions_rub_nanos
                .get(&(instrument, trade_id))
                .context("missing reported commission for retained trade")?;
            anyhow::ensure!(
                cost.commission.currency == Currency::RUB()
                    && *reported >= 0
                    && cost.commission.amount_nanos == *reported,
                "retained trade commission disagrees with broker report"
            );
        }
        Ok(())
    }

    pub(crate) fn require_complete(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.is_complete() && !self.matched_evidence_sha256.is_empty(),
            "incomplete broker reports for cash audit"
        );
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeneratedReport {
    task_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum ReportResponse {
    GenerateBrokerReportResponse(GeneratedReport),
    GetBrokerReportResponse(ReportPage),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReportPage {
    task_id: String,
    pages_count: usize,
    items_count: usize,
    page: usize,
    #[serde(default)]
    broker_report: Vec<ReportTrade>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReportTrade {
    trade_id: String,
    order_id: String,
    figi: String,
    class_code: String,
    ticker: String,
    trade_datetime: Timestamp,
    direction: String,
    quantity: Value,
    price: ReportPrice,
    order_amount: Option<WireMoney>,
    aci_value: Option<Quotation>,
    total_order_amount: Option<WireMoney>,
    broker_commission: WireMoney,
}

// A bond quote carries "%" in the wire currency field.
#[derive(Deserialize)]
struct ReportPrice {
    currency: String,
    #[serde(flatten)]
    value: Quotation,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
struct VerifiedReportTrade {
    order_id: VenueOrderId,
    figi: String,
    class_code: String,
    ticker: String,
    at_seconds: u64,
    side: OrderSide,
    units: i64,
    price_nanos: i128,
    commission_nanos: i128,
    #[serde(skip_serializing_if = "Option::is_none")]
    bond_cash: Option<BondTradeCash>,
}

impl ReportTrade {
    fn verify(self, period: BrokerReportPeriod) -> anyhow::Result<VerifiedReportTrade> {
        let timestamp = self.trade_datetime.as_second();
        anyhow::ensure!(
            (period.from.as_second()..=period.to.as_second()).contains(&timestamp),
            "broker report trade lies outside the requested period"
        );
        let side = match self.direction.as_str() {
            BUY_DIRECTION => OrderSide::Buy,
            SELL_DIRECTION => OrderSide::Sell,
            _ => anyhow::bail!("unsupported broker report trade direction"),
        };
        let units = integer(&self.quantity)?;
        let price_nanos = self.price.value.decimal()?.mantissa();
        let bond_cash = if self.price.currency == "%" {
            let clean = self
                .order_amount
                .context("missing clean bond amount")?
                .exact()?;
            let accrued = self
                .aci_value
                .context("missing bond accrued interest")?
                .decimal()?;
            let total = self
                .total_order_amount
                .context("missing total bond amount")?
                .exact()?;
            let cash = BondTradeCash {
                clean_nanos: clean.amount_nanos,
                accrued_nanos: accrued.mantissa(),
            };
            anyhow::ensure!(
                clean.currency == Currency::RUB()
                    && total.currency == Currency::RUB()
                    && cash.dirty()? == total.amount_nanos,
                "invalid broker report bond amounts"
            );
            Some(cash)
        } else {
            anyhow::ensure!(
                self.price.currency.eq_ignore_ascii_case("rub"),
                "unsupported broker report price currency"
            );
            None
        };
        let commission = self.broker_commission.exact()?;
        anyhow::ensure!(
            units > 0
                && price_nanos > 0
                && commission.currency == Currency::RUB()
                && commission.amount_nanos >= 0,
            "invalid broker report trade price, quantity, or commission"
        );
        Ok(VerifiedReportTrade {
            order_id: VenueOrderId::new_checked(self.order_id)?,
            figi: self.figi,
            class_code: self.class_code,
            ticker: self.ticker,
            at_seconds: u64::try_from(timestamp)?,
            side,
            units,
            price_nanos,
            bond_cash,
            commission_nanos: commission.amount_nanos,
        })
    }
}

// A page request carries only the task ID. Check any account evidence
// against the retained descriptor before deserialization discards it.
fn decode_report_response(account: &str, raw: Value) -> anyhow::Result<ReportResponse> {
    crate::tbank::verify_response_account(account, &raw)?;

    for field in ["generateBrokerReportResponse", "getBrokerReportResponse"] {
        if let Some(payload) = raw.get(field) {
            crate::tbank::verify_response_account(account, payload)?;
        }
    }
    Ok(serde_json::from_value(raw)?)
}

impl TBankClient {
    /// Requests an asynchronous production broker report for an account.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid input, a failed request, or an invalid task ID.
    pub async fn request_broker_report(
        &self,
        account: &str,
        period: BrokerReportPeriod,
    ) -> anyhow::Result<BrokerReportTask> {
        anyhow::ensure!(
            self.environment() == Environment::Production,
            "production endpoint required"
        );
        segment(account)?;
        period.validate()?;
        let response = self.post(
            "OperationsService", "GetBrokerReport",
            json!({"generateBrokerReportRequest": {"accountId": account, "from": period.from, "to": period.to}}),
        ).await?;
        let task_id = match decode_report_response(account, response)? {
            ReportResponse::GenerateBrokerReportResponse(task) => task.task_id,
            ReportResponse::GetBrokerReportResponse(page) => {
                anyhow::ensure!(
                    page.page == 0,
                    "broker returned a different initial report page"
                );
                page.task_id
            }
        };
        anyhow::ensure!(
            !task_id.is_empty(),
            "broker report is not available for the requested period"
        );
        segment(&task_id)?;
        Ok(BrokerReportTask {
            account: account.into(),
            period,
            task_id,
        })
    }

    async fn get_broker_report_page(
        &self,
        task: &BrokerReportTask,
        page: usize,
    ) -> anyhow::Result<Option<ReportPage>> {
        let response = match self
            .post(
                "OperationsService",
                "GetBrokerReport",
                json!({"getBrokerReportRequest": {"taskId": task.task_id, "page": page}}),
            )
            .await
        {
            Err(e)
                if e.downcast_ref::<TBankHttpStatus>()
                    .is_some_and(|status| status.1 == Some(BusinessError::ReportPending)) =>
            {
                return Ok(None);
            }
            response => response?,
        };
        let ReportResponse::GetBrokerReportResponse(page_response) =
            decode_report_response(&task.account, response)?
        else {
            anyhow::bail!("broker returned a report task instead of a report page");
        };
        anyhow::ensure!(
            page_response.page == page,
            "broker report page number mismatch"
        );

        if page_response.task_id.is_empty()
            && page_response.pages_count == 0
            && page_response.items_count == 0
            && page_response.broker_report.is_empty()
        {
            return Ok(None);
        }
        Ok(Some(page_response))
    }

    pub(crate) async fn verify_broker_reports(
        &self,
        tasks: &[BrokerReportTask],
        history: &ReconciledSpotHistory,
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<BrokerReportCoverage> {
        let (mut coverage, mut rows) = self.load_broker_reports(&history.account, tasks).await?;
        verify_coverage(history, instruments, &mut rows, &mut coverage)?;
        Ok(coverage)
    }

    pub(crate) async fn reconcile_reported_cash(
        &self,
        tasks: &[BrokerReportTask],
        cut: CashHistoryCut,
    ) -> anyhow::Result<(ProductionCashHistoryAudit, BrokerReportCoverage)> {
        let (mut coverage, mut rows) = self.load_broker_reports(cut.account(), tasks).await?;
        let (audit, history, verified) =
            cut.reconcile_with_quotes(Some(ReportedBondQuotes::new(&rows)))?;
        verify_replayed_coverage(&history, &verified, &mut rows, &mut coverage)?;
        Ok((audit, coverage))
    }

    pub(crate) async fn reconcile_reported_spot(
        &self,
        tasks: &[BrokerReportTask],
        cut: CashHistoryCut,
    ) -> anyhow::Result<(
        ProductionCashHistoryAudit,
        ReconciledSpotHistory,
        Vec<VerifiedInstrument>,
        BondSettlements,
    )> {
        let (mut coverage, mut rows) = self.load_broker_reports(cut.account(), tasks).await?;
        let (audit, history, verified) =
            cut.reconcile_with_quotes(Some(ReportedBondQuotes::new(&rows)))?;
        let settlements = verify_replayed_coverage(&history, &verified, &mut rows, &mut coverage)?;
        coverage.require_complete()?;
        Ok((audit, history, verified, settlements))
    }

    pub(crate) async fn reconcile_reported_day(
        &self,
        tasks: &[BrokerReportTask],
        cut: CashHistoryCut,
    ) -> anyhow::Result<(
        ProductionCashHistoryAudit,
        ProductionCashOpening,
        BrokerReportCoverage,
    )> {
        let (mut coverage, mut rows) = self.load_broker_reports(cut.account(), tasks).await?;
        // Never publish the prefix until the entire ledger agrees with the
        // same report pages, custody and current RUB balance.
        let quotes = ReportedBondQuotes::new(&rows);
        let opening = cut.reported_opening(quotes)?;
        let (audit, history, verified) = cut.reconcile_with_quotes(Some(quotes))?;
        verify_replayed_coverage(&history, &verified, &mut rows, &mut coverage)?;
        coverage.require_complete()?;
        Ok((audit, opening, coverage))
    }

    pub(crate) async fn execution_reports(
        &self,
        account: &str,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<ExecutionReports> {
        let (coverage, rows) = self.load_broker_reports(account, tasks).await?;
        coverage.require_complete()?;
        Ok(ExecutionReports { coverage, rows })
    }

    async fn load_broker_reports(
        &self,
        account: &str,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<(BrokerReportCoverage, ReportRows)> {
        validate_tasks(self.environment(), account, tasks)?;
        let mut rows = HashMap::new();
        let mut coverage = BrokerReportCoverage::default();

        for task in tasks {
            let Some(first) = self.get_broker_report_page(task, 0).await? else {
                coverage.pending_reports += 1;
                continue;
            };
            let pages = first.pages_count;
            anyhow::ensure!(pages <= MAX_PAGES, "broker report exceeds page budget");
            let mut task_trades = HashSet::new();
            add_page(task, pages, first, &mut task_trades, &mut rows)?;
            for page in 1..pages {
                let response = self
                    .get_broker_report_page(task, page)
                    .await?
                    .context("broker report became incomplete during pagination")?;
                add_page(task, pages, response, &mut task_trades, &mut rows)?;
            }
            coverage.ready_reports += 1;
        }
        coverage.matched_evidence_sha256 = report_digest(account, &rows)?;
        Ok((coverage, rows))
    }
}

impl TBankProductionExecutionConfig {
    /// Compare all retained cash fills, including opening trades, with operations and reports.
    /// Requires a quiet account and exclusive read access to the stopped node's journal.
    /// Missing report rows leave coverage incomplete. No journal records are written.
    ///
    /// # Errors
    /// Returns an error if the journal, broker inventory, order identities or fill economics disagree.
    pub async fn audit_retained_broker_reports(
        &self,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<BrokerReportCoverage> {
        let config = &self.reconciliation;
        let account = &config.broker_account;
        validate_tasks(Environment::Production, account, tasks)?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&self.max_age_ns)
                && (1..=100).contains(&config.max_operation_pages),
            "invalid cash audit limits"
        );
        let client = TBankClient::new(
            Environment::Production,
            config.token.clone(),
            config.timeout_secs,
        )?;
        let book = TermsBook::new(self.terms.clone())?;
        let manifests: Vec<_> = config
            .instruments
            .iter()
            .map(|item| item.manifest.clone())
            .collect();
        crate::execution_client::reconciliation_ids(manifests.iter())?;
        let journal =
            OrderJournal::read_scoped(&config.journal_path, account, Some(self.instrument))?;
        journal.verify_private_inventory()?;
        anyhow::ensure!(
            journal.active_execution_venues()?.is_empty(),
            "working orders in retained journal"
        );
        let query = GenerateFillReports::new(
            UUID4::new(),
            get_atomic_clock_realtime().get_time_ns(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let fills = journal.retained_fill_reports_with_opening(&query, &config.instruments)?;
        let (_, history, verified) = client
            .production_cash_history(
                account,
                &manifests,
                &book,
                self.max_age_ns,
                config.max_operation_pages,
            )
            .await?;

        for (original, current) in config.instruments.iter().zip(&verified) {
            original.check_execution_refresh(current)?;
        }
        let (mut coverage, mut rows) = client.load_broker_reports(account, tasks).await?;
        verify_retained(&history, &verified, &rows, &fills)?;
        verify_coverage(&history, &verified, &mut rows, &mut coverage)?;
        Ok(coverage)
    }
}

fn verify_retained(
    history: &ReconciledSpotHistory,
    instruments: &[VerifiedInstrument],
    rows: &ReportRows,
    fills: &[FillReport],
) -> anyhow::Result<()> {
    let account = Environment::Production.account_id(&history.account)?;
    let mut retained = HashMap::new();

    for fill in fills {
        anyhow::ensure!(
            fill.account_id == account
                && retained
                    .insert((fill.instrument_id, fill.trade_id), fill)
                    .is_none(),
            "foreign account or duplicate retained trade"
        );
    }

    for execution in &history.executions {
        let instrument = instruments
            .iter()
            .find(|item| item.manifest.mapping.instrument == execution.instrument_id)
            .context("missing retained trade instrument")?;
        let figi = instrument.source["instrument"]["figi"]
            .as_str()
            .filter(|id| !id.is_empty())
            .context("missing retained trade FIGI")?;
        let mut commission = Decimal::ZERO;

        for trade in &execution.trades {
            let fill = retained
                .remove(&(execution.instrument_id, trade.id))
                .context("broker trade missing from retained fills")?;
            anyhow::ensure!(
                fill.venue_order_id.as_str() == execution.operation_id
                    && fill.order_side == execution.side
                    && fill.last_qty.as_decimal() == Decimal::from(trade.units)
                    && fill.last_px.as_decimal()
                        == Decimal::try_from_i128_with_scale(trade.price_nanos, 9)?
                    && crate::orders::operation_trade_time_matches(trade.at, fill.ts_event, true),
                "retained fill disagrees with broker operation"
            );
            let fee = fill.commission.as_decimal();
            anyhow::ensure!(
                fill.commission.currency == Currency::RUB() && fee >= Decimal::ZERO,
                "invalid retained commission"
            );
            commission = commission
                .checked_add(fee)
                .context("retained commission overflow")?;

            if let Some(row) = rows.get(&(trade.id, figi.to_owned())) {
                anyhow::ensure!(
                    row.order_id == fill.venue_order_id
                        && fee == Decimal::try_from_i128_with_scale(row.commission_nanos, 9)?,
                    "retained fill order or commission disagrees with broker report"
                );
            }
        }
        anyhow::ensure!(
            commission == Decimal::try_from_i128_with_scale(execution.commission_nanos, 9)?,
            "retained commissions disagree with operation"
        );
    }
    anyhow::ensure!(
        retained.is_empty(),
        "retained fill absent from broker operations"
    );
    Ok(())
}

pub(crate) fn validate_tasks(
    environment: Environment,
    account: &str,
    tasks: &[BrokerReportTask],
) -> anyhow::Result<()> {
    anyhow::ensure!(
        environment == Environment::Production,
        "production endpoint required"
    );
    environment.account_id(account)?;
    anyhow::ensure!(
        (1..=MAX_TASKS).contains(&tasks.len()),
        "invalid broker report task count"
    );
    let mut seen = HashSet::new();

    for task in tasks {
        segment(&task.task_id)?;
        task.period.validate()?;
        anyhow::ensure!(
            task.account == account && seen.insert(&task.task_id),
            "invalid broker report task scope"
        );
    }
    Ok(())
}

// The operations ledger scopes trade numbers by instrument. Report pages carry
// FIGI instead of the native ID. Check the listing board and ticker at the join.
type ReportKey = (TradeId, String);
type ReportRows = HashMap<ReportKey, VerifiedReportTrade>;

// Keep the same immutable pages through both operation cuts and the
// intervening order checks. Publish fees only after matching every row.
pub(crate) struct ExecutionReports {
    coverage: BrokerReportCoverage,
    rows: ReportRows,
}

impl ExecutionReports {
    pub(crate) fn quotes(&self) -> ReportedBondQuotes<'_> {
        ReportedBondQuotes::new(&self.rows)
    }

    pub(crate) fn verify(
        mut self,
        history: &ReconciledSpotHistory,
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<(BrokerReportCoverage, BondSettlements)> {
        history.validate_opening_orders()?;
        let settlements =
            verify_replayed_coverage(history, instruments, &mut self.rows, &mut self.coverage)?;
        self.coverage.require_complete()?;
        Ok((self.coverage, settlements))
    }
}

// Borrow only the account-bound report pages used for the final coverage
// check. A current nominal cannot convert a variable-principal execution.
#[derive(Clone, Copy)]
pub(crate) struct ReportedBondQuotes<'a> {
    rows: &'a ReportRows,
    boards: Option<&'a HashMap<String, crate::moex::IssBondBoard>>,
}

impl<'a> ReportedBondQuotes<'a> {
    fn new(rows: &'a ReportRows) -> Self {
        Self { rows, boards: None }
    }

    pub(crate) fn with_boards(
        self,
        boards: &'a HashMap<String, crate::moex::IssBondBoard>,
    ) -> Self {
        Self {
            boards: Some(boards),
            ..self
        }
    }

    pub(crate) fn repayment_board(
        &self,
        issue: &VerifiedInstrument,
    ) -> anyhow::Result<&crate::moex::IssBondBoard> {
        self.boards
            .and_then(|boards| boards.get(&issue.manifest.class_code))
            .context("missing verified amortization board for historical fill")
    }

    fn trade(
        &self,
        issue: &VerifiedInstrument,
        id: TradeId,
    ) -> anyhow::Result<&VerifiedReportTrade> {
        let figi = issue.source["instrument"]["figi"]
            .as_str()
            .filter(|figi| !figi.is_empty())
            .context("missing reported bond FIGI")?;
        let row = self
            .rows
            .get(&(id, figi.to_owned()))
            .context("missing bond trade in broker reports")?;

        if issue.source["instrument"]["amortizationFlag"] == true {
            let board = self.repayment_board(issue)?;
            let face =
                board.historical_principal(issue.manifest.mapping.instrument, row.at_seconds)?;
            let units = i128::from(row.units);
            let clean = row
                .bond_cash
                .context("missing amortizing trade cash")?
                .clean_nanos;
            anyhow::ensure!(
                issue.source["instrument"]["indexedNominalFlag"] == false
                    && units > 0
                    && clean % units == 0
                    && crate::history_recovery::clean_bond_quote(clean / units, face)?
                        == row.price_nanos,
                "historical principal disagrees with reported clean quote"
            );
        }
        Ok(row)
    }

    pub(crate) fn check_reported_limit(
        self,
        issue: &VerifiedInstrument,
        execution: &HistoricalSpotExecution,
        unit_limit: i128,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            unit_limit > 0 && !execution.trades.is_empty(),
            "invalid reported cash limit"
        );

        for trade in &execution.trades {
            let row = self.trade(issue, trade.id)?;
            let clean = row
                .bond_cash
                .context("missing reported settlement")?
                .clean_nanos;
            let limit = unit_limit
                .checked_mul(i128::from(trade.units))
                .context("reported limit overflow")?;
            anyhow::ensure!(
                row.units == trade.units
                    && row.price_nanos == trade.price_nanos
                    && row.side == execution.side
                    && match execution.side {
                        OrderSide::Buy => clean <= limit,
                        OrderSide::Sell => clean >= limit,
                    },
                "reported cash limit disagrees with reported trade"
            );
        }
        Ok(())
    }

    pub(crate) fn reported_quote(
        self,
        issue: &VerifiedInstrument,
        id: TradeId,
        units: i64,
        clean_nanos: i128,
    ) -> anyhow::Result<i128> {
        let row = self.trade(issue, id)?;
        let cash = row
            .bond_cash
            .context("missing reported bond percentage quote")?;
        let price = Decimal::try_from_i128_with_scale(row.price_nanos, 9)?;
        anyhow::ensure!(
            issue.manifest.mapping.lot_size == 1
                && row.units == units
                && cash.clean_nanos == clean_nanos
                && issue.min_price_increment > Decimal::ZERO
                && price.checked_rem(issue.min_price_increment) == Some(Decimal::ZERO),
            "bond report quantity, clean amount or quote grid mismatch"
        );
        Ok(row.price_nanos)
    }
}

fn report_digest(account: &str, rows: &ReportRows) -> anyhow::Result<String> {
    let ordered: BTreeMap<_, _> = rows.iter().map(|((id, _), row)| (id, row)).collect();
    // Preserve stored digests for every previously representable report.
    let evidence = if ordered.len() == rows.len() {
        serde_json::to_vec(&(1, account, ordered))?
    } else {
        let mut trades: Vec<_> = rows.iter().collect();
        trades.sort_unstable_by_key(|(key, _)| *key);
        serde_json::to_vec(&(2, account, trades))?
    };
    Ok(evidence_digest(&evidence))
}

fn add_page(
    task: &BrokerReportTask,
    pages: usize,
    page: ReportPage,
    task_trades: &mut HashSet<ReportKey>,
    rows: &mut ReportRows,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        page.task_id == task.task_id,
        "broker report task identity changed"
    );
    anyhow::ensure!(
        page.pages_count == pages && page.items_count == page.broker_report.len(),
        "broker report page or row count mismatch"
    );
    anyhow::ensure!(
        pages == 0 || !page.broker_report.is_empty(),
        "broker report advertised pages but returned an empty page"
    );
    anyhow::ensure!(
        pages != 0 || page.broker_report.is_empty(),
        "broker report rows without a page"
    );
    anyhow::ensure!(
        task_trades.len() + page.items_count <= MAX_ROWS,
        "broker report exceeds row budget"
    );

    for row in page.broker_report {
        let id = (TradeId::new_checked(&row.trade_id)?, row.figi.clone());
        anyhow::ensure!(
            task_trades.insert(id.clone()),
            "duplicate trade within broker report"
        );
        let verified = row.verify(task.period)?;

        match rows.entry(id) {
            Entry::Vacant(entry) => {
                entry.insert(verified);
            }
            Entry::Occupied(entry) => {
                anyhow::ensure!(*entry.get() == verified, "conflicting broker report trade");
            }
        }
    }
    anyhow::ensure!(
        rows.len() <= MAX_ROWS,
        "combined broker reports exceed row budget"
    );
    Ok(())
}

fn reconcile_bond_trade(
    instrument: &VerifiedInstrument,
    row: &VerifiedReportTrade,
    remaining: &mut Option<BondTradeCash>,
) -> anyhow::Result<()> {
    match (instrument.manifest.family, row.bond_cash, remaining) {
        (InstrumentFamily::Bond, Some(cash), Some(balance)) => {
            // Variable principal amounts were matched per fill to the independent
            // operation price during replay. Fixed faces also allow inversion.
            if !instrument.requires_reported_bond_quote() {
                let units = i128::from(row.units);
                let nominal = instrument.production_bond_history_nominal()?;
                anyhow::ensure!(
                    cash.clean_nanos % units == 0
                        && crate::history_recovery::clean_bond_quote(
                            cash.clean_nanos / units,
                            nominal
                        )? == row.price_nanos,
                    "broker report clean amount disagrees with bond quote"
                );
            }
            anyhow::ensure!(
                cash.clean_nanos <= balance.clean_nanos
                    && cash.accrued_nanos <= balance.accrued_nanos,
                "broker report exceeds bond payment"
            );
            balance.clean_nanos -= cash.clean_nanos;
            balance.accrued_nanos -= cash.accrued_nanos;
        }
        (InstrumentFamily::Share | InstrumentFamily::Fund, None, None) => {}
        _ => anyhow::bail!("broker report quote convention conflicts with instrument"),
    }
    Ok(())
}

fn verify_coverage(
    history: &ReconciledSpotHistory,
    instruments: &[VerifiedInstrument],
    rows: &mut ReportRows,
    coverage: &mut BrokerReportCoverage,
) -> anyhow::Result<()> {
    // Retained journals and manifest-only audits have no per-trade
    // comparison of variable-principal clean cash against the report during replay.
    for item in instruments {
        if item.manifest.family == InstrumentFamily::Bond {
            item.production_bond_history_nominal()?;
        }
    }
    verify_replayed_coverage(history, instruments, rows, coverage).map(|_| ())
}

fn verify_replayed_coverage(
    history: &ReconciledSpotHistory,
    instruments: &[VerifiedInstrument],
    rows: &mut ReportRows,
    coverage: &mut BrokerReportCoverage,
) -> anyhow::Result<BondSettlements> {
    let mut settlements = BondSettlements::new();
    let instruments: HashMap<_, _> = instruments
        .iter()
        .map(|instrument| (instrument.manifest.mapping.instrument, instrument))
        .collect();
    let mut commissions = HashMap::with_capacity(rows.len());
    let mut matched_orders = HashSet::new();
    let mut order_scopes = HashMap::new();
    let principal_issues: HashSet<_> = history
        .bond_principal
        .iter()
        .map(|p| p.instrument_id)
        .collect();

    for execution in &history.executions {
        let instrument = instruments
            .get(&execution.instrument_id)
            .context("unverified broker report instrument")?;
        let mut order = None;
        let mut fee_nanos = 0_i128;
        let mut matched = 0;
        let mut remaining = execution.bond_cash;

        for trade in &execution.trades {
            let Some(figi) = instrument.source["instrument"]["figi"].as_str() else {
                continue;
            };
            let Some(row) = rows.remove(&(trade.id, figi.to_owned())) else {
                continue;
            };
            anyhow::ensure!(
                !row.figi.is_empty()
                    && instrument.source["instrument"]["figi"] == row.figi
                    && instrument.manifest.class_code == row.class_code
                    && instrument.manifest.ticker == row.ticker,
                "broker report trade disagrees with verified instrument identity"
            );
            anyhow::ensure!(
                execution.side == row.side
                    && trade.units == row.units
                    && trade.price_nanos == row.price_nanos
                    && trade.at.as_u64() / 1_000_000_000 == row.at_seconds,
                "broker report trade details disagree with operation"
            );
            anyhow::ensure!(
                *order.get_or_insert(row.order_id) == row.order_id
                    && history
                        .orders
                        .get(&execution.operation_id)
                        .is_none_or(|placed| placed.venue_order_id == row.order_id),
                "broker report order differs from reconciled order"
            );
            reconcile_bond_trade(instrument, &row, &mut remaining)?;
            if let Some(cash) = row.bond_cash {
                settlements.insert(
                    (execution.instrument_id, trade.id),
                    (cash, row.commission_nanos),
                );
            }
            let scope = (execution.instrument_id, execution.side);
            anyhow::ensure!(
                *order_scopes.entry(row.order_id).or_insert(scope) == scope,
                "broker report order spans multiple instruments or sides"
            );
            fee_nanos = fee_nanos
                .checked_add(row.commission_nanos)
                .context("broker report fee overflow")?;
            anyhow::ensure!(
                commissions
                    .insert((execution.instrument_id, trade.id), row.commission_nanos)
                    .is_none(),
                "duplicate commission for instrument and trade"
            );
            matched += 1;
        }
        let missing = execution.trades.len() - matched;
        anyhow::ensure!(
            missing == 0
                || instrument.manifest.family != InstrumentFamily::Bond
                || (!instrument.requires_reported_bond_quote()
                    && !principal_issues.contains(&execution.instrument_id)),
            "incomplete bond report coverage"
        );
        anyhow::ensure!(
            fee_nanos <= execution.commission_nanos
                && (missing > 0 || fee_nanos == execution.commission_nanos),
            "broker report fee disagrees with operation"
        );

        if missing == 0 {
            anyhow::ensure!(
                remaining.is_none_or(|cash| cash.clean_nanos == 0 && cash.accrued_nanos == 0),
                "broker report does not cover bond payment"
            );
            matched_orders.insert(order.context("broker report order missing")?);
        }
        coverage.matched_trades += matched;
        coverage.missing_trades += missing;
    }
    anyhow::ensure!(
        rows.is_empty(),
        "broker report contains trades absent from the reconciled history"
    );
    coverage.trade_commissions_rub_nanos = commissions;
    coverage.matched_orders = matched_orders.len();
    Ok(settlements)
}

#[cfg(test)]
mod tests {
    use nautilus_core::{UnixNanos, datetime::try_datetime_to_unix_nanos};
    use nautilus_model::enums::OrderType;

    use super::*;
    use crate::{history_recovery::HistoricalSpotTrade, provider::InstrumentManifest};

    fn report_trade() -> Value {
        json!({
            "tradeId": "trade-1", "orderId": "order-1", "figi": "BBG000000000",
            "ticker": "SBER", "classCode": "TQBR", "quantity": "10", "direction": "\u{41f}\u{43e}\u{43a}\u{443}\u{43f}\u{43a}\u{430}",
            "tradeDatetime": "2026-01-02T10:00:00Z",
            "price": {"currency": "rub", "units": "300", "nano": 0},
            "brokerCommission": {"currency": "rub", "units": "2", "nano": 500_000_000}
        })
    }

    fn task() -> BrokerReportTask {
        BrokerReportTask {
            account: "fixture-account".into(),
            task_id: "task-1".into(),
            period: BrokerReportPeriod {
                from: "2026-01-01T00:00:00Z".parse().unwrap(),
                to: "2026-01-03T00:00:00Z".parse().unwrap(),
            },
        }
    }

    fn report_page(rows: &[Value]) -> ReportPage {
        serde_json::from_value(json!({
            "taskId": "task-1", "pagesCount": 1, "page": 0,
            "itemsCount": rows.len(), "brokerReport": rows,
        }))
        .unwrap()
    }

    #[rstest::rstest]
    fn report_task_and_page_require_consistent_account_evidence() {
        let task = task();
        let generated =
            json!({"generateBrokerReportResponse":{"taskId":"task-1","accountId":"foreign"}});
        assert!(decode_report_response(&task.account, generated).is_err());
        let mut response = json!({"getBrokerReportResponse":{
            "taskId":"task-1","pagesCount":1,"page":0,"itemsCount":2,
            "accountId":task.account,"brokerReport":[report_trade(),report_trade()]
        }});
        response["getBrokerReportResponse"]["brokerReport"][1]["tradeId"] = json!("trade-2");
        assert!(decode_report_response(&task.account, response.clone()).is_ok());

        let mut changed = response.clone();
        changed["getBrokerReportResponse"]["accountId"] = json!("foreign");
        assert!(decode_report_response(&task.account, changed).is_err());
        response["getBrokerReportResponse"]["brokerReport"][1]["brokerAccountId"] =
            json!("foreign");
        assert!(decode_report_response(&task.account, response).is_err());
    }

    #[rstest::rstest]
    fn report_rejects_empty_advertised_pages_without_accepting_partial_coverage(
        #[values(0, 1)] index: usize,
    ) {
        let task = task();
        let mut rows = ReportRows::new();
        let mut seen = HashSet::new();

        if index == 1 {
            let mut first = report_page(&[report_trade()]);
            first.pages_count = 2;
            add_page(&task, 2, first, &mut seen, &mut rows).unwrap();
        }
        let mut empty = report_page(&[]);
        empty.page = index;
        empty.pages_count = 2;
        let error = add_page(&task, 2, empty, &mut seen, &mut rows).unwrap_err();
        assert!(error.to_string().contains("empty page"));
        assert_eq!(rows.len(), index);
        assert_eq!(seen.len(), index);
    }

    #[rstest::rstest]
    fn report_page_rejects_duplicate_out_of_period_or_inconsistent_rows() {
        let task = task();
        let row = report_trade();
        let duplicate = report_page(&[row.clone(), row.clone()]);
        assert!(
            add_page(
                &task,
                1,
                duplicate,
                &mut HashSet::new(),
                &mut HashMap::new()
            )
            .is_err()
        );

        let mut bad_scope = row.clone();
        bad_scope["tradeDatetime"] = json!("2026-01-04T10:00:00Z");
        assert!(
            add_page(
                &task,
                1,
                report_page(&[bad_scope]),
                &mut HashSet::new(),
                &mut HashMap::new()
            )
            .is_err()
        );

        let mut inconsistent = report_page(&[row]);
        inconsistent.items_count = 2;
        assert!(
            add_page(
                &task,
                1,
                inconsistent,
                &mut HashSet::new(),
                &mut HashMap::new()
            )
            .is_err()
        );
    }

    fn report_history() -> (ReconciledSpotHistory, VerifiedInstrument) {
        let at = try_datetime_to_unix_nanos("2026-01-02T10:00:00.427Z".parse().unwrap()).unwrap();
        let instrument = VerifiedInstrument {
            manifest: serde_json::from_value::<InstrumentManifest>(json!({
                "mapping": {"instrument": "SBER.MOEX", "uid": "share", "lot_size": 10,
                    "price_precision": 2, "size_precision": 0},
                "family": "share", "position_uid": "position", "ticker": "SBER",
                "class_code": "TQBR", "exchange": "MOEX"
            }))
            .unwrap(),
            source: json!({"instrument": {"figi": "BBG000000000"}}),
            terms_id: "terms".into(),
            min_price_increment: Decimal::new(1, 2),
            observed_at: at,
            api_trade_available: true,
            buy_available: true,
            sell_available: true,
        };
        let history = ReconciledSpotHistory {
            contract_postings: None,
            bond_principal: vec![],
            bond_coupons: vec![],
            dividends: vec![],
            transfers: None,
            account: task().account,
            opened_at: UnixNanos::default(),
            as_of: at,
            cash_nanos: 0,
            positions: HashMap::new(),
            executions: vec![HistoricalSpotExecution {
                opening: None,
                contract: None,
                bond_cash: None,
                operation_id: "operation-1".into(),
                instrument_id: instrument.manifest.mapping.instrument,
                side: OrderSide::Buy,
                commission_nanos: 2_500_000_000,
                trades: vec![HistoricalSpotTrade {
                    id: TradeId::new("trade-1"),
                    at,
                    units: 10,
                    price_nanos: 300_000_000_000,
                }],
            }],
            orders: HashMap::new(),
        };
        (history, instrument)
    }

    #[rstest::rstest]
    #[case("valid", true)]
    #[case("pending", true)]
    #[case("partial report", true)]
    #[case("misallocated", false)]
    #[case("partial misallocated", false)]
    #[case("wrong aggregate", false)]
    #[case("wrong venue", false)]
    #[case("wrong report order", false)]
    #[case("wrong account", false)]
    #[case("wrong time", false)]
    #[case("missing", false)]
    #[case("duplicate", false)]
    #[case("extra", false)]
    fn retained_fill_fees_match_each_broker_trade(#[case] change: &str, #[case] valid: bool) {
        use nautilus_model::{
            enums::LiquiditySide,
            types::{Money, Price, Quantity},
        };

        let (mut history, instrument) = report_history();
        let execution = &mut history.executions[0];
        execution.operation_id = "order-1".to_owned();
        let mut other = execution.trades[0].clone();
        other.id = TradeId::new("trade-2");
        execution.trades.push(other);
        let mut fills: Vec<_> = execution
            .trades
            .iter()
            .zip(["1 RUB", "1.50 RUB"])
            .map(|(trade, fee)| {
                FillReport::new(
                    Environment::Production
                        .account_id(&history.account)
                        .unwrap(),
                    execution.instrument_id,
                    VenueOrderId::new("order-1"),
                    trade.id,
                    execution.side,
                    Quantity::from(10),
                    Price::from("300.00"),
                    Money::from(fee),
                    LiquiditySide::NoLiquiditySide,
                    None,
                    None,
                    trade.at,
                    trade.at,
                    None,
                )
            })
            .collect();
        let mut first = report_trade();
        first["brokerCommission"] = json!({"currency":"rub","units":"1"});
        let mut second = report_trade();
        second["tradeId"] = json!("trade-2");
        second["brokerCommission"]["units"] = json!("1");
        let mut rows = ReportRows::new();
        add_page(
            &task(),
            1,
            report_page(&[first, second]),
            &mut HashSet::new(),
            &mut rows,
        )
        .unwrap();

        if change.starts_with("partial") {
            rows.retain(|(trade, _), _| trade.as_str() == "trade-1");
        }

        match change {
            "valid" | "partial report" => {}
            "pending" => rows.clear(),
            "misallocated" | "partial misallocated" => {
                fills[0].commission = Money::from("1.50 RUB");
                fills[1].commission = Money::from("1 RUB");
            }
            "wrong aggregate" => {
                rows.clear();
                fills[0].commission = Money::from("2 RUB");
            }
            "wrong venue" => fills[0].venue_order_id = VenueOrderId::new("other"),
            "wrong report order" => {
                rows.values_mut().next().unwrap().order_id = VenueOrderId::new("other");
            }
            "wrong account" => {
                fills[0].account_id = Environment::Sandbox.account_id(&history.account).unwrap();
            }
            "wrong time" => fills[0].ts_event = UnixNanos::default(),
            "missing" => {
                fills.pop();
            }
            "duplicate" => fills.push(fills[0].clone()),
            "extra" => {
                let mut extra = fills[0].clone();
                extra.trade_id = TradeId::new("extra");
                fills.push(extra);
            }
            _ => unreachable!(),
        }
        fills.reverse();
        assert_eq!(
            verify_retained(&history, &[instrument], &rows, &fills).is_ok(),
            valid
        );
    }

    #[rstest::rstest]
    #[case("valid", true)]
    #[case("floating", true)]
    #[case("wrong nominal", false)]
    #[case("wrong price unit", false)]
    #[case("missing accrued", false)]
    #[case("wrong clean", false)]
    #[case("wrong accrued", false)]
    #[case("wrong total", false)]
    #[case("wrong currency", false)]
    #[case("wrong family", false)]
    fn report_bond_quote_requires_clean_accrued_and_dirty_cash(
        #[case] change: &str,
        #[case] valid: bool,
    ) {
        let (mut history, mut instrument) = report_history();
        instrument.manifest.family = InstrumentFamily::Bond;
        instrument.manifest.mapping.lot_size = 1;
        let reference = &mut instrument.source["instrument"];
        reference["nominal"] = json!({"currency": "rub", "units": "1000"});
        reference["initialNominal"] = reference["nominal"].clone();
        for field in ["floatingCouponFlag", "perpetualFlag", "amortizationFlag"] {
            reference[field] = json!(false);
        }
        let execution = &mut history.executions[0];
        execution.trades[0].price_nanos = 95_125_000_000;
        execution.bond_cash = Some(BondTradeCash {
            clean_nanos: 9_512_500_000_000,
            accrued_nanos: 20_000_000_000,
        });
        let mut row = report_trade();
        row["price"] = json!({"currency":"%", "units":"95","nano":125_000_000});
        row["orderAmount"] = json!({"currency":"rub","units":"9512","nano":500_000_000});
        row["aciValue"] = json!({"units":"20"});
        row["totalOrderAmount"] = json!({"currency":"rub","units":"9532","nano":500_000_000});

        match change {
            "valid" => {}
            "floating" => {
                reference["floatingCouponFlag"] = json!(true);
                reference["indexedNominalFlag"] = json!(false);
                reference["aciValue"] = json!({"currency":"rub","units":"27"});
            }
            "wrong nominal" => {
                reference["nominal"]["units"] = json!("500");
                reference["initialNominal"]["units"] = json!("500");
            }
            "wrong price unit" => row["price"]["currency"] = json!("rub"),
            "missing accrued" => row["aciValue"] = Value::Null,
            "wrong clean" => {
                row["orderAmount"]["units"] = json!("9511");
                row["totalOrderAmount"]["units"] = json!("9531");
            }
            "wrong accrued" => {
                row["aciValue"]["units"] = json!("19");
                row["totalOrderAmount"]["units"] = json!("9531");
            }
            "wrong total" => row["totalOrderAmount"]["units"] = json!("9531"),
            "wrong currency" => row["totalOrderAmount"]["currency"] = json!("usd"),
            "wrong family" => instrument.manifest.family = InstrumentFamily::Share,
            _ => unreachable!(),
        }
        let mut rows = ReportRows::new();
        let result = add_page(
            &task(),
            1,
            report_page(&[row]),
            &mut HashSet::new(),
            &mut rows,
        )
        .and_then(|()| {
            verify_coverage(
                &history,
                &[instrument],
                &mut rows,
                &mut BrokerReportCoverage::default(),
            )
        });
        assert_eq!(result.is_ok(), valid, "{result:?}");
    }

    fn historical_board(payment: &str) -> HashMap<String, crate::moex::IssBondBoard> {
        let listing = json!({"securities":{
            "columns":["SECID","BOARDID","ISIN","SECTYPE","LOTSIZE","MINSTEP","STATUS",
                "FACEVALUE","FACEUNIT","ACCRUEDINT","SETTLEDATE","CURRENCYID"],
            "data":[["SU46020RMFS2","TQOB","RU000A0GN9A7","3",1,0.001,"A",1000,"SUR",
                2,"2026-01-08","SUR"]]
        }});
        let leg = |date: &str, percent: i64| {
            json!([
                "RU000A0GN9A7",
                "fixture",
                10000,
                date,
                1000,
                2000,
                "RUB",
                percent,
                percent * 20,
                percent * 20,
                "amortization",
                "SU46020RMFS2",
                "TQOB"
            ])
        };
        let data = json!({"amortizations":{
            "columns":["isin","name","issuevalue","amortdate","facevalue","initialfacevalue",
                "faceunit","valueprc","value","value_rub","data_source","secid","primary_boardid"],
            "data":[leg("2025-01-01",25),leg(payment,25),leg("2032-01-01",50)]
        }});
        let at = nautilus_core::UnixNanos::from(1_767_744_000_000_000_000_u64);
        let board = crate::moex::IssBondBoard::from_response(
            &serde_json::to_vec(&listing).unwrap(),
            at,
            "TQOB",
        )
        .unwrap();
        let id = board.listings()[0].id;
        let board = board
            .with_amortization(id, &serde_json::to_vec(&data).unwrap(), at)
            .unwrap();
        HashMap::from([("TQOB".to_owned(), board)])
    }

    #[rstest::rstest]
    fn principal_returns_reconcile_cash_and_basis_without_a_sale(
        #[values(false, true)] full: bool,
    ) {
        use nautilus_model::financial::ReportedBondValuation;

        use crate::history_recovery::{
            BOND_PRINCIPAL_INFO, replay_reported_production, tests::spot_fixture,
        };

        let (start, end, mut issue, mut inventory, mut operations) = spot_fixture();
        let rub = |units: i64| json!({"currency":"rub","units":units.to_string(),"nano":0});
        let id = InstrumentId::from("SU46020RMFS2-TQOB.MOEX");
        issue.manifest.family = InstrumentFamily::Bond;
        issue.manifest.mapping.instrument = id;
        issue.manifest.mapping.lot_size = 1;
        issue.manifest.class_code = "TQOB".into();
        issue.manifest.ticker = "SU46020RMFS2".into();
        issue.source = json!({"instrument":{
            "figi":"BBG000000000","indexedNominalFlag":false,"perpetualFlag":false,
            "amortizationFlag":!full,"floatingCouponFlag":false,
            "placementDate":"2021-01-01T00:00:00Z",
            "maturityDate":if full {"2026-01-03T00:00:00Z"} else {"2032-01-01T00:00:00Z"},
            "initialNominal":rub(if full {1500} else {2000}),
            "nominal":rub(if full {1500} else {1000})
        }});
        let instruments = [issue];
        let boards = if full {
            HashMap::new()
        } else {
            historical_board("2026-01-03")
        };
        let payment = if full { 4500 } else { 1500 };
        inventory.money[0].amount_nanos = i128::from(7117 + payment) * 1_000_000_000;

        if full {
            inventory.holdings.clear();
        } else {
            inventory.holdings[0].instrument = id;
            inventory.holdings[0].quantity = 3;
            inventory.holdings[0].unblocked = 3;
        }
        operations[0]["payment"] = rub(10000);
        let buy = &mut operations[1];
        buy["quantity"] = json!("3");
        buy["quantityDone"] = json!("3");
        buy["payment"] = rub(-2880);
        buy["accruedInt"] = rub(0);
        let trade = &mut buy["tradesInfo"]["trades"][0];
        trade["quantity"] = json!("3");
        trade["price"] = rub(960);
        trade["num"] = json!("trade-1");
        let kind = if full {
            "OPERATION_TYPE_BOND_REPAYMENT_FULL"
        } else {
            "OPERATION_TYPE_BOND_REPAYMENT"
        };
        let posting = json!({
            "id":"return","brokerAccountId":"account","date":"2026-01-03T00:00:00Z",
            "type":kind,"state":"OPERATION_STATE_EXECUTED","instrumentUid":"share",
            "positionUid":"position","quantity":"3","payment":rub(payment)
        });
        // The broker can return a credit before the operations that established title.
        operations.insert(0, posting.clone());
        let mut row = report_trade();
        row["ticker"] = json!("SU46020RMFS2");
        row["classCode"] = json!("TQOB");
        row["quantity"] = json!("3");
        row["price"] = json!({"currency":"%","units":"64","nano":0});
        row["orderAmount"] = rub(2880);
        row["aciValue"] = json!({"units":"0"});
        row["totalOrderAmount"] = rub(2880);
        row["brokerCommission"] = rub(3);
        let mut rows = ReportRows::new();
        add_page(
            &task(),
            1,
            report_page(&[row]),
            &mut HashSet::new(),
            &mut rows,
        )
        .unwrap();
        let quotes = ReportedBondQuotes::new(&rows).with_boards(&boards);
        let replay =
            |ops| replay_reported_production(start, end, ops, &inventory, &instruments, quotes);
        let mut duplicate = operations.clone();
        let mut second = posting;
        second["id"] = json!("other");
        duplicate.push(second);
        assert!(
            replay(duplicate)
                .unwrap_err()
                .to_string()
                .contains("duplicate bond repayment")
        );

        for (field, value) in [
            ("quantity", json!("2")),
            ("positionUid", json!("other")),
            ("date", json!("2026-01-02T11:00:00Z")),
            ("commission", rub(-1)),
            (
                "payment",
                json!({"currency":"rub","units":payment.to_string(),"nano":1}),
            ),
        ] {
            let mut changed = operations.clone();
            changed[0][field] = value;
            assert!(replay(changed).is_err(), "{field}");
        }
        let mut history = replay(operations.clone()).unwrap();
        operations.reverse();
        history.verify_replay(&replay(operations).unwrap()).unwrap();
        history.orders.insert(
            "buy".into(),
            crate::history_recovery::HistoricalSpotOrder {
                venue_order_id: VenueOrderId::from("order-1"),
                request_id: "request".into(),
                order_type: OrderType::Limit,
                placed_at: start,
            },
        );
        assert_eq!(history.executions.len(), 1);
        assert!(history.bond_coupons.is_empty());
        assert_eq!(history.bond_principal.len(), 1);
        assert_eq!(
            history.bond_principal[0].nominal_before,
            Decimal::from(1500)
        );
        assert_eq!(history.positions.is_empty(), full);
        let mut coverage = BrokerReportCoverage::default();
        let settlements =
            verify_replayed_coverage(&history, &instruments, &mut rows, &mut coverage).unwrap();
        let mut state = inventory
            .spot_state(
                Environment::Production
                    .account_id(&inventory.account)
                    .unwrap(),
                inventory.recovery_cash_balance(history.cash_nanos).unwrap(),
                inventory.portfolio_window,
                end,
            )
            .unwrap();
        history.attach_cash_postings(&mut state).unwrap();
        history
            .attach_reported_bond_values(&mut state, &instruments, &inventory, 10, settlements)
            .unwrap();
        let info = state.info.as_ref().unwrap();
        assert_eq!(
            info.get(BOND_PRINCIPAL_INFO).unwrap()[0]["operation_id"],
            "return"
        );
        let value = &info.get(ReportedBondValuation::KEY).unwrap()["instruments"][id.to_string()];
        assert_eq!(
            value["remaining_dirty_basis"],
            if full { "0" } else { "1920000000000" }
        );
        assert_eq!(
            value["realized_net"],
            if full {
                "1617000000000"
            } else {
                "537000000000"
            }
        );
        assert_eq!(value["quantity"], if full { "0" } else { "3" });

        #[cfg(feature = "python")]
        {
            use pyo3::prelude::*;

            use crate::{production_risk::tests::boundary_audit, python::PyTBankCashHistoryAudit};

            let mut audit = boundary_audit(0, true);
            audit.bond_principal.clone_from(&history.bond_principal);
            Python::initialize();
            Python::attach(|py| {
                let audit = Py::new(py, PyTBankCashHistoryAudit::from(audit)).unwrap();
                let payments = audit.bind(py).getattr("bond_principal").unwrap();
                let credit = payments.get_item(0).unwrap();
                assert_eq!(
                    credit
                        .getattr("nominal_after")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    if full { "0" } else { "1000" }
                );
                assert_eq!(
                    credit
                        .getattr("amount_nanos")
                        .unwrap()
                        .extract::<i128>()
                        .unwrap(),
                    i128::from(payment) * 1_000_000_000
                );
            });
        }

        {
            use std::{cell::RefCell, rc::Rc};

            use nautilus_common::{cache::Cache, clock::VirtualClock};
            use nautilus_core::Params;
            use nautilus_model::{
                accounts::{AccountAny, CashAccount},
                enums::OmsType,
                identifiers::{Symbol, TraderId},
                instruments::{Bond, InstrumentAny},
                position::{Position, PositionReplayEvent},
                types::{Money, Price},
            };
            use nautilus_portfolio::portfolio::Portfolio;

            let (_, mut terms) = crate::orders::tests::bond_fixture();
            terms.instrument = id;
            let book = TermsBook::new(vec![terms]).unwrap();
            let bond = Bond::new(
                id,
                Symbol::from("SU46020RMFS2"),
                1.into(),
                (end.as_u64() + 1_000_000_000).into(),
                2.into(),
                2.into(),
                2,
                &book,
            )
            .unwrap();
            let definitions = HashMap::from([(id, InstrumentAny::Bond(bond))]);
            let positions = history
                .native_positions_for_account(
                    state.account_id,
                    TraderId::from("TEST-001"),
                    &definitions,
                )
                .unwrap();
            let (fills, cycles) = history
                .spot_execution_snapshot(
                    state.account_id,
                    TraderId::from("TEST-001"),
                    &definitions,
                    None,
                )
                .unwrap();
            assert_eq!(fills.len(), 1);
            assert_eq!(cycles.len(), 1);
            assert_eq!(cycles[0].is_settled(), full);
            assert!(ReportedBondValuation::resolve(&state, &cycles[0], end).is_some());
            assert_eq!(positions.len(), 1);
            let position: Position =
                serde_json::from_slice(&serde_json::to_vec(&positions[0]).unwrap()).unwrap();
            assert_eq!(position.events.len(), 1);
            assert_eq!(position.is_settled(), full);
            assert_eq!(position.is_closed(), full);
            assert!(position.closing_order_id.is_none());
            assert!(position.replay_closed_cycles().unwrap().is_empty());
            assert!(
                ReportedBondValuation::resolve_trades(&state, &position, end)
                    .unwrap()
                    .is_empty()
            );

            if full {
                let Some(PositionReplayEvent::InstrumentClosed(close)) =
                    position.replay_events.last()
                else {
                    panic!("expected native redemption");
                };
                assert_eq!(position.settled_signed_qty(), Some(Decimal::from(3)));
                assert_eq!(close.ts_event, history.bond_principal[0].at);
                let mut open = Position::from_reported_bond_fill(
                    &definitions[&id],
                    position.events[0].clone(),
                )
                .unwrap();
                let mut bad = *close;
                bad.close_price = Price::from("99");
                assert!(open.apply_instrument_close(bad).is_err());
                bad = *close;
                bad.ts_event = open.ts_last;
                assert!(open.apply_instrument_close(bad).is_err());
                assert!(
                    open.apply_settlement(*close, Money::from("1 RUB"), TradeId::from("invalid"))
                        .is_err()
                );
                assert!(open.is_open());
                assert_eq!(open.replay_events.len(), 1);

                for (field, wrong) in [
                    ("operation_id", json!("other")),
                    ("amount_nanos", json!("4499999999999")),
                    ("units", json!(2)),
                    ("ts_event", json!(0)),
                    ("nominal_after", json!("1")),
                ] {
                    let mut altered = state.clone();
                    let mut values = info.to_shared_map();
                    let mut credits = info.get(BOND_PRINCIPAL_INFO).unwrap().clone();
                    credits[0][field] = wrong;
                    values.insert(BOND_PRINCIPAL_INFO.to_owned(), credits.into());
                    altered.info = Some(Params::from_shared(values));
                    assert!(ReportedBondValuation::resolve(&altered, &position, end).is_none());
                }
            }
            let restored = serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
            let mut cache = Cache::new(None, None);
            cache
                .add_account(AccountAny::Cash(CashAccount::new(restored, false, false)))
                .unwrap();
            cache.add_instrument(definitions[&id].clone()).unwrap();
            cache
                .add_position_without_order(&position, OmsType::Netting)
                .unwrap();
            let clock = Rc::new(RefCell::new(VirtualClock::new()));
            clock.borrow_mut().set_time(end);
            let mut portfolio = Portfolio::new(clock, Rc::new(RefCell::new(cache)), None);
            assert_eq!(
                portfolio.realized_pnl(&id),
                Some(Money::from(if full { "1617 RUB" } else { "537 RUB" }))
            );
        }
    }

    #[rstest::rstest]
    #[case("valid", true)]
    #[case("closed", true)]
    #[case("unreported close", false)]
    #[case("close at midnight", true)]
    #[case("wrong direction", false)]
    #[case("missing leg", false)]
    #[case("redistributed cash", false)]
    #[case("wrong fee", false)]
    #[case("wrong accrued", false)]
    #[case("off grid", false)]
    #[case("wrong time", false)]
    #[case("wrong board", false)]
    #[case("wrong FIGI", false)]
    #[case("different order", false)]
    #[case("before placement", false)]
    fn variable_principal_history_uses_report_quotes_and_independent_operation_cash(
        #[case] change: &str,
        #[case] valid: bool,
        #[values(false, true)] amortizing: bool,
    ) {
        use nautilus_model::financial::ReportedBondValuation;

        use crate::history_recovery::{replay_reported_production, tests::spot_fixture};

        let (start, end, mut issue, mut inventory, mut operations) = spot_fixture();
        let money =
            |units: i64, nano: i32| json!({"currency":"rub","units":units.to_string(),"nano":nano});
        let ticker = if amortizing {
            "SU46020RMFS2"
        } else {
            "SU52004RMFS7"
        };
        let id = InstrumentId::from(format!("{ticker}-TQOB.MOEX").as_str());
        issue.manifest.family = InstrumentFamily::Bond;
        issue.manifest.mapping.instrument = id;
        issue.manifest.mapping.lot_size = 1;
        issue.manifest.class_code = "TQOB".into();
        issue.manifest.ticker = ticker.into();
        issue.source = json!({"instrument":{
            "figi":"BBG000000000","indexedNominalFlag":true,"perpetualFlag":false,
            "amortizationFlag":false,"floatingCouponFlag":false,
            "placementDate":"2021-01-01T00:00:00Z","maturityDate":"2032-01-01T00:00:00Z",
            "initialNominal":money(1000,0),"nominal":money(1527,230_000_000)
        }});
        let mut boards = HashMap::new();

        if amortizing {
            let row = &mut issue.source["instrument"];
            row["amortizationFlag"] = json!(true);
            row["indexedNominalFlag"] = json!(false);
            row["initialNominal"] = money(2000, 0);
            row["nominal"] = money(1000, 0);
            boards = historical_board("2026-01-05");
        }
        inventory.holdings[0].instrument = id;
        inventory.holdings[0].quantity = 3;
        inventory.holdings[0].unblocked = 3;
        inventory.money[0].amount_nanos = 6_388_000_000_000;
        operations[0]["payment"] = money(10000, 0);
        let buy = &mut operations[1];
        buy["quantity"] = json!("3");
        buy["quantityDone"] = json!("3");
        buy["payment"] = money(-3609, 0);
        buy["accruedInt"] = money(6, 0);
        buy["tradesInfo"]["trades"] = json!([
            {"num":"trade-1","date":"2026-01-02T10:00:00Z","quantity":"1","price":money(1200,0)},
            {"num":"trade-2","date":"2026-01-02T10:00:00Z","quantity":"2","price":money(1201,500_000_000)}
        ]);
        let leg = |n: i64, clean: i64, nano: i32| {
            let mut row = report_trade();
            row["ticker"] = json!(ticker);
            row["classCode"] = json!("TQOB");
            row["tradeId"] = json!(format!("trade-{n}"));
            row["quantity"] = json!(n.to_string());
            row["price"] = json!({"currency":"%","units":"80","nano":nano});
            row["orderAmount"] = money(clean, 0);
            row["aciValue"] = json!({"units":(2*n).to_string()});
            row["totalOrderAmount"] = money(clean + 2 * n, 0);
            row["brokerCommission"] = money(n, 0);
            row
        };
        let mut reports = vec![leg(1, 1200, 0), leg(2, 2403, 100_000_000)];

        match change {
            "valid" => {}
            "closed" | "unreported close" | "close at midnight" => {
                let at = if change == "close at midnight" {
                    "2026-01-02T21:00:00Z"
                } else {
                    "2026-01-02T11:00:00Z"
                };
                let mut sell = operations[1].clone();
                sell["id"] = json!("sell");
                sell["date"] = json!(at);
                sell["type"] = json!("OPERATION_TYPE_SELL");
                sell["payment"] = money(3696, 0);
                sell["tradesInfo"]["trades"] = json!([
                    {"num":"trade-3","date":at,"quantity":"3","price":money(1230,0)}
                ]);
                let mut fee = operations[2].clone();
                fee["date"] = json!(at);
                fee["id"] = json!("sell-fee");
                fee["parentOperationId"] = json!("sell");
                operations.extend([sell, fee]);
                inventory.holdings.clear();
                inventory.money[0].amount_nanos = 10_081_000_000_000;

                if change != "unreported close" {
                    let mut close = leg(3, 3690, 0);
                    close["tradeDatetime"] = json!(at);
                    close["direction"] = json!(SELL_DIRECTION);
                    close["orderId"] = json!("order-2");
                    close["price"]["units"] = json!("82");
                    reports.push(close);
                }
            }
            "wrong direction" => reports[1]["direction"] = json!(SELL_DIRECTION),
            "missing leg" => reports.truncate(1),
            "redistributed cash" => {
                reports[0] = leg(1, 1201, 0);
                reports[1] = leg(2, 2402, 100_000_000);
            }
            "wrong fee" => reports[1]["brokerCommission"] = money(2, 1),
            "wrong accrued" => {
                reports[1]["aciValue"]["nano"] = json!(1);
                reports[1]["totalOrderAmount"] = money(2407, 1);
            }
            "off grid" => reports[1]["price"]["nano"] = json!(100_000_001),
            "wrong time" => reports[1]["tradeDatetime"] = json!("2026-01-02T10:00:01Z"),
            "wrong board" => reports[1]["classCode"] = json!("TQCB"),
            "wrong FIGI" => reports[1]["figi"] = json!("other"),
            "different order" => reports[1]["orderId"] = json!("other"),
            "before placement" => {
                issue.source["instrument"]["placementDate"] = json!("2026-01-03T00:00:00Z");
            }
            _ => unreachable!(),
        }
        let mut rows = ReportRows::new();
        add_page(
            &task(),
            1,
            report_page(&reports),
            &mut HashSet::new(),
            &mut rows,
        )
        .unwrap();
        let mut coverage = BrokerReportCoverage::default();
        let instruments = [issue];
        let raw_quotes = ReportedBondQuotes::new(&rows);
        let quotes = raw_quotes.with_boards(&boards);

        if amortizing && change == "valid" {
            let replay = |quotes| {
                replay_reported_production(
                    start,
                    end,
                    operations.clone(),
                    &inventory,
                    &instruments,
                    quotes,
                )
            };
            assert!(replay(raw_quotes).is_err());
            // The same trade would be ambiguous on payment day, or at the
            // wrong percentage after a repayment already reduced the face.
            let alternatives = ["2026-01-02", "2026-01-01"].map(historical_board);
            for changed in &alternatives {
                assert!(replay(raw_quotes.with_boards(changed)).is_err());
            }
        }
        let opening = crate::history_recovery::cash_opening_with_quotes(
            start,
            end,
            &operations,
            &inventory,
            &instruments,
            Some(quotes),
        );

        if valid {
            let opening = opening.unwrap();

            if change == "closed" {
                assert_eq!(opening.equity_rub_nanos(), Some(10_081_000_000_000));
            } else {
                assert_eq!(opening.cash_rub_nanos, 6_388_000_000_000);
                assert_eq!(opening.holdings[&id], 3);
                assert_eq!(opening.equity_rub_nanos(), None);
            }
        }
        let result = replay_reported_production(
            start,
            end,
            operations,
            &inventory,
            &instruments,
            quotes,
        )
        .and_then(|history| {
            if change == "valid" {
                let execution = &history.executions[0];
                let quotes = ReportedBondQuotes::new(&rows).with_boards(&boards);
                let date = "2026-01-02T10:00:00Z";
                let mut state = json!({
                    "orderId":execution.operation_id, "orderRequestId":"request",
                    "instrumentUid":"share", "orderType":"ORDER_TYPE_MARKET",
                    "direction":"ORDER_DIRECTION_BUY", "orderDate":date,
                    "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL",
                    "lotsExecuted":"3","lotsRequested":"3",
                    "executedOrderPrice":money(3603,0),"executedCommission":money(3,0),
                    "stages":[
                        {"tradeId":"trade-1","quantity":"1","price":money(1200,0),"executionTime":date},
                        {"tradeId":"trade-2","quantity":"2","price":money(1201,500_000_000),"executionTime":date}
                    ]
                });
                let check = |raw| crate::history_recovery::verify_reported_order(
                    execution, &instruments[0], raw, quotes);
                state["orderType"] = json!("ORDER_TYPE_LIMIT");
                state["initialSecurityPrice"] = money(1201,500_000_000);
                let order = check(state.clone()).unwrap();
                let confirm = |raw: &Value| execution.clone().confirm_opening_with_quotes(
                    &order, &instruments[0], raw, Some(quotes));
                confirm(&state).unwrap();
                state["initialSecurityPrice"] = money(1201,499_999_999);
                assert!(confirm(&state).is_err());
                state["stages"][1]["price"] = money(1201,500_000_001);
                assert!(check(state).is_err());
            }
            let settlements =
                verify_replayed_coverage(&history, &instruments, &mut rows, &mut coverage)?;
            Ok((history, settlements))
        });
        assert_eq!(result.is_ok(), valid, "{result:?}");

        if valid {
            let (history, settlements) = result.unwrap();
            let mut state = inventory
                .spot_state(
                    Environment::Production
                        .account_id(&inventory.account)
                        .unwrap(),
                    inventory.recovery_cash_balance(history.cash_nanos).unwrap(),
                    inventory.portfolio_window,
                    end,
                )
                .unwrap();
            history.attach_cash_postings(&mut state).unwrap();
            history
                .attach_reported_bond_values(&mut state, &instruments, &inventory, 10, settlements)
                .unwrap();
            let info = state.info.unwrap();
            assert!(info.get("tbank.spot.v1").is_some());
            let data = info.get(ReportedBondValuation::KEY).unwrap();
            let valuation = &data["instruments"][id.to_string()];

            if matches!(change, "closed" | "close at midnight") {
                assert_eq!(valuation["remaining_dirty_basis"], "0");
                assert_eq!(valuation["realized_net"], "81000000000");
                assert_eq!(history.cash_nanos, 10_081_000_000_000);
                assert!(history.positions.is_empty());
                assert_eq!(history.executions[1].trades[0].price_nanos, 82_000_000_000);
            } else {
                assert_eq!(valuation["remaining_dirty_basis"], "3609000000000");
                assert_eq!(valuation["realized_net"], "-3000000000");
                assert_eq!(history.cash_nanos, 6_388_000_000_000);
                assert_eq!(history.positions[&id], Decimal::from(3));
            }
            let trades = &history.executions[0].trades;
            assert_eq!(trades[0].price_nanos, 80_000_000_000);
            assert_eq!(trades[1].price_nanos, 80_100_000_000);
            assert_eq!(coverage.matched_trades, reports.len());
            assert_eq!(
                coverage.trade_commissions_rub_nanos[&(id, trades[1].id)],
                2_000_000_000
            );
        }
    }

    #[rstest::rstest]
    #[case("order-2", false)]
    #[case("order-1", true)]
    fn report_trade_numbers_are_scoped_to_the_instrument(
        #[case] order_id: &str,
        #[case] rejects: bool,
    ) {
        let task = task();
        let (mut history, first) = report_history();
        let mut second = first.clone();
        second.manifest.mapping.instrument = "OTHER.MOEX".parse().unwrap();
        second.manifest.mapping.uid = "other-uid".into();
        second.manifest.position_uid = "other-position".into();
        second.manifest.ticker = "OTHER".into();
        second.source["instrument"]["figi"] = json!("BBG111111111");
        let mut execution = history.executions[0].clone();
        execution.operation_id = "operation-2".into();
        execution.instrument_id = second.manifest.mapping.instrument;
        history.executions.push(execution);

        let mut other = report_trade();
        other["orderId"] = json!(order_id);
        other["ticker"] = json!("OTHER");
        other["figi"] = json!("BBG111111111");
        let mut rows = ReportRows::new();
        add_page(
            &task,
            1,
            report_page(&[report_trade(), other.clone()]),
            &mut HashSet::new(),
            &mut rows,
        )
        .unwrap();
        let digest = report_digest(&task.account, &rows).unwrap();
        let mut reverse = ReportRows::new();
        add_page(
            &task,
            1,
            report_page(&[other.clone(), report_trade()]),
            &mut HashSet::new(),
            &mut reverse,
        )
        .unwrap();
        assert_eq!(report_digest(&task.account, &reverse).unwrap(), digest);
        add_page(
            &task,
            1,
            report_page(&[other.clone()]),
            &mut HashSet::new(),
            &mut rows,
        )
        .unwrap();
        assert_eq!(rows.len(), 2);
        other["quantity"] = json!("12");
        assert!(
            add_page(
                &task,
                1,
                report_page(&[other]),
                &mut HashSet::new(),
                &mut reverse
            )
            .is_err()
        );
        let mut coverage = BrokerReportCoverage {
            ready_reports: 2,
            ..Default::default()
        };
        let result = verify_coverage(&history, &[first, second], &mut rows, &mut coverage);
        assert_eq!(result.is_err(), rejects);
        if !rejects {
            assert!(coverage.is_complete());
            assert_eq!(coverage.matched_trades, 2);
            assert_eq!(coverage.matched_orders, 2);
            assert_eq!(coverage.trade_commissions_rub_nanos.len(), 2);

            for execution in history.executions {
                assert_eq!(
                    coverage.trade_commissions_rub_nanos
                        [&(execution.instrument_id, TradeId::new("trade-1"))],
                    execution.commission_nanos
                );
            }
        }
    }

    #[rstest::rstest]
    fn report_commissions_preserve_zero_and_unequal_fees_without_guessing_missing_trades(
        #[values(false, true)] partial: bool,
    ) {
        let (mut history, instrument) = report_history();
        let execution = &mut history.executions[0];
        let id = execution.instrument_id;
        let mut second = execution.trades[0].clone();
        second.id = TradeId::new("trade-2");
        execution.trades.push(second);
        let mut first = report_trade();
        first["brokerCommission"] = json!({"currency":"rub","units":"0"});
        let mut data = vec![first];

        if !partial {
            let mut last = report_trade();
            last["tradeId"] = json!("trade-2");
            data.insert(0, last);
        }
        let mut rows = ReportRows::new();
        add_page(
            &task(),
            1,
            report_page(&data),
            &mut HashSet::new(),
            &mut rows,
        )
        .unwrap();
        let mut coverage = BrokerReportCoverage {
            ready_reports: 1,
            ..Default::default()
        };
        verify_coverage(&history, &[instrument], &mut rows, &mut coverage).unwrap();
        let fees = &coverage.trade_commissions_rub_nanos;
        assert_eq!(fees.len(), coverage.matched_trades);
        assert_eq!(fees[&(id, TradeId::new("trade-1"))], 0);
        assert_eq!(
            fees.get(&(id, TradeId::new("trade-2"))).copied(),
            (!partial).then_some(2_500_000_000)
        );
        assert_eq!(coverage.is_complete(), !partial);
        assert!(!format!("{coverage:?}").contains("trade-1"));
        assert!(
            !serde_json::to_string(&coverage)
                .unwrap()
                .contains("trade-1")
        );
    }

    #[rstest::rstest]
    fn retained_commissions_require_the_same_split_even_when_order_totals_match() {
        use nautilus_model::financial::ExactMoney;

        use crate::{orders::BrokerFillStage, reports::AllocatedTradeCost};

        let instrument = InstrumentId::from("SBER.MOEX");
        let other = InstrumentId::from("VTBR.MOEX");
        let mut coverage = BrokerReportCoverage::default();
        let amounts = &mut coverage.trade_commissions_rub_nanos;
        amounts.insert((instrument, TradeId::new("trade-1")), 0);
        amounts.insert((instrument, TradeId::new("trade-2")), 2_500_000_000);
        amounts.insert((other, TradeId::new("trade-1")), 1);
        let cash = |amount_nanos| ExactMoney {
            currency: Currency::RUB(),
            amount_nanos,
        };
        let cost = |id: &str, fee| AllocatedTradeCost {
            stage: BrokerFillStage {
                trade_id: id.to_owned(),
                lots: 1,
                price: cash(300_000_000_000),
                execution_at: UnixNanos::from(1_u64),
            },
            commission: cash(fee),
        };
        let mut costs = MatchedCosts {
            operation_id: "order-1".to_owned(),
            costs: vec![cost("trade-2", 2_500_000_000), cost("trade-1", 0)],
            bond_cash: None,
        };
        coverage.verify_retained_costs(instrument, &costs).unwrap();
        assert!(coverage.verify_retained_costs(other, &costs).is_err());
        costs.costs[0].commission.amount_nanos -= 1;
        costs.costs[1].commission.amount_nanos += 1;
        assert!(coverage.verify_retained_costs(instrument, &costs).is_err());
    }

    #[rstest::rstest]
    fn legacy_snapshot_requires_exact_cash_inventory_and_trades_at_original_cut() {
        use crate::history_recovery::{replay_production, tests::spot_fixture};

        let (start, end, issue, mut inventory, mut rows) = spot_fixture();
        let instruments = [issue];
        inventory.money[0].amount_nanos += 1_000_000_000;
        rows.push(json!({
            "id":"credit","brokerAccountId":"account","date":"2026-01-03T00:00:00Z",
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_DIVIDEND",
            "positionUid":"position","ticker":"SBER","classCode":"TQBR",
            "payment":{"currency":"rub","units":"1"}
        }));
        let original = replay_production(
            "account",
            start,
            end,
            rows.clone(),
            &inventory,
            &instruments,
        )
        .unwrap();
        let mut legacy = original.clone();
        legacy.transfers = None;
        legacy.dividends.clear();
        legacy.executions[0].opening = None;
        let reports = ReportRows::new();
        let check = |opening: &ReconciledSpotHistory, operations: &[Value]| {
            opening.verify_legacy_spot_cut(
                "account",
                start,
                operations,
                &instruments,
                ReportedBondQuotes::new(&reports),
            )
        };
        rows.push(json!({
            "id":"later","brokerAccountId":"account","date":"2026-01-03T00:00:00.000000001Z",
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_INPUT",
            "payment":{"currency":"rub","units":"2"}
        }));
        check(&legacy, &rows).unwrap();
        let mut precise = legacy.clone();
        let at = precise.executions[0].trades[0].at.as_u64();
        precise.executions[0].trades[0].at = (at + 216_000).into();
        check(&precise, &rows).unwrap();
        let mut state = json!({
            "orderId":"buy", "orderRequestId":"request", "orderType":"ORDER_TYPE_LIMIT",
            "instrumentUid":"share", "direction":"ORDER_DIRECTION_BUY",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_FILL", "lotsExecuted":"1",
            "lotsRequested":"1", "orderDate":"2026-01-02T10:00:00Z",
            "executedOrderPrice":{"currency":"rub","units":"100"},
            "executedCommission":{"currency":"rub","units":"3"},
            "stages":[{"tradeId":"trade","executionTime":"2026-01-02T10:00:00.000216Z",
                       "quantity":"1","price":{"currency":"rub","units":"10"}}]
        });
        let confirm = |raw| {
            crate::history_recovery::verify_reported_order(
                &precise.executions[0],
                &instruments[0],
                raw,
                ReportedBondQuotes::new(&reports),
            )
        };
        confirm(state.clone()).unwrap();
        state["stages"][0]["executionTime"] = json!("2026-01-02T10:00:00.000216001Z");
        assert!(confirm(state).is_err());
        precise.executions[0].trades[0].at = (at + 1_000_000).into();
        assert!(check(&precise, &rows).is_err());
        assert!(check(&original, &rows).is_err());
        assert!(check(&legacy, &rows[..3]).is_err());
        let mut altered = legacy.clone();
        altered.cash_nanos += 1;
        assert!(check(&altered, &rows).is_err());
        let mut altered = legacy.clone();
        altered.positions.clear();
        assert!(check(&altered, &rows).is_err());
        let mut altered = rows.clone();
        altered[1]["tradesInfo"]["trades"][0]["num"] = json!("changed");
        assert!(check(&legacy, &altered).is_err());
        rows[1]["tradesInfo"]["trades"][0]["date"] = json!("2026-01-03T00:00:01Z");
        assert!(check(&legacy, &rows).is_err());
    }

    #[rstest::rstest]
    fn reported_snapshot_uses_broker_fees_for_fills_and_native_positions() {
        use nautilus_model::{
            identifiers::{Symbol, TraderId},
            instruments::{Equity, InstrumentAny},
            types::Price,
        };

        use crate::history_recovery::HistoricalSpotOrder;

        let (mut history, instrument) = report_history();
        history.account = "account".into();
        let id = instrument.manifest.mapping.instrument;
        let mut second = history.executions[0].trades[0].clone();
        second.id = TradeId::new("trade-2");
        history.executions[0].trades.push(second);
        history.positions.insert(id, Decimal::from(20));
        history.orders.insert(
            "operation-1".into(),
            HistoricalSpotOrder {
                venue_order_id: VenueOrderId::new("order-1"),
                request_id: "request".into(),
                order_type: OrderType::Market,
                placed_at: history.opened_at,
            },
        );
        let mut first = report_trade();
        first["brokerCommission"] = json!({"currency":"rub","units":"0"});
        let mut last = report_trade();
        last["tradeId"] = json!("trade-2");
        let verify = |data: &[Value]| {
            let mut rows = ReportRows::new();
            add_page(
                &task(),
                1,
                report_page(data),
                &mut HashSet::new(),
                &mut rows,
            )
            .unwrap();
            let coverage = BrokerReportCoverage {
                ready_reports: 1,
                matched_evidence_sha256: report_digest(&history.account, &rows).unwrap(),
                ..Default::default()
            };
            ExecutionReports { coverage, rows }.verify(&history, std::slice::from_ref(&instrument))
        };
        assert!(verify(std::slice::from_ref(&first)).is_err());
        let (coverage, settlements) = verify(&[last, first]).unwrap();
        assert!(settlements.is_empty());
        let equity = Equity::builder()
            .instrument_id(id)
            .raw_symbol(Symbol::from("SBER"))
            .currency(Currency::RUB())
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .ts_event(history.as_of)
            .ts_init(history.as_of)
            .build()
            .unwrap();
        let definitions = HashMap::from([(id, InstrumentAny::Equity(equity))]);
        let snapshot = |ledger: &ReconciledSpotHistory, coverage: &BrokerReportCoverage| {
            ledger.spot_execution_snapshot(
                Environment::Production.account_id("account").unwrap(),
                TraderId::from("TEST-001"),
                &definitions,
                Some(coverage),
            )
        };
        let (fills, positions) = snapshot(&history, &coverage).unwrap();
        assert_eq!(fills.len(), 2);
        assert_eq!(fills[0].commission.as_decimal(), Decimal::ZERO);
        assert_eq!(fills[1].commission.as_decimal(), Decimal::new(25, 1));
        assert_eq!(positions[0].commissions(), vec![fills[1].commission]);
        assert_eq!(positions[0].signed_qty, Decimal::from(20));
        let mut changed = history.clone();
        changed.executions[0].commission_nanos += 1;
        assert!(snapshot(&changed, &coverage).is_err());
        let mut missing = coverage;
        missing
            .trade_commissions_rub_nanos
            .remove(&(id, fills[0].trade_id));
        assert!(snapshot(&history, &missing).is_err());
    }

    #[rstest::rstest]
    fn report_commissions_require_the_independently_confirmed_order() {
        let (mut history, instrument) = report_history();
        history.orders.insert(
            "operation-1".into(),
            crate::history_recovery::HistoricalSpotOrder {
                venue_order_id: VenueOrderId::new("another"),
                request_id: "request".into(),
                order_type: OrderType::Limit,
                placed_at: history.opened_at,
            },
        );
        let mut rows = ReportRows::new();
        add_page(
            &task(),
            1,
            report_page(&[report_trade()]),
            &mut HashSet::new(),
            &mut rows,
        )
        .unwrap();
        let mut coverage = BrokerReportCoverage::default();
        assert!(verify_coverage(&history, &[instrument], &mut rows, &mut coverage).is_err());
        assert!(coverage.trade_commissions_rub_nanos.is_empty());
    }

    #[rstest::rstest]
    fn report_digest_preserves_single_instrument_evidence() {
        let task = task();
        let mut rows = ReportRows::new();
        add_page(
            &task,
            1,
            report_page(&[report_trade()]),
            &mut HashSet::new(),
            &mut rows,
        )
        .unwrap();
        let trade = rows.values().next().unwrap();
        let prior = BTreeMap::from([(TradeId::new("trade-1"), trade)]);
        let evidence = serde_json::to_vec(&(1, &task.account, prior)).unwrap();
        assert_eq!(
            report_digest(&task.account, &rows).unwrap(),
            evidence_digest(&evidence)
        );
    }

    #[rstest::rstest]
    #[case(None, false)]
    #[case(Some(("figi", json!("BBG111111111"))), true)]
    #[case(Some(("quantity", json!("11"))), true)]
    #[case(Some(("brokerCommission", json!({"currency": "rub", "units": "2", "nano": 0}))), true)]
    fn checks_exact_report_against_operation_and_instrument(
        #[case] change: Option<(&str, Value)>,
        #[case] rejects: bool,
    ) {
        let task = task();
        let (history, instrument) = report_history();
        let mut row = report_trade();
        if let Some((field, value)) = change {
            row[field] = value;
        }
        let mut rows = HashMap::new();
        add_page(
            &task,
            1,
            report_page(&[row]),
            &mut HashSet::new(),
            &mut rows,
        )
        .unwrap();
        let mut coverage = BrokerReportCoverage {
            ready_reports: 1,
            ..Default::default()
        };
        let result = verify_coverage(
            &history,
            std::slice::from_ref(&instrument),
            &mut rows,
            &mut coverage,
        );
        assert_eq!(result.is_err(), rejects);
        if !rejects {
            assert!(coverage.is_complete());
            assert_eq!(coverage.matched_trades, 1);
            assert_eq!(coverage.matched_orders, 1);
            let mut missing = BrokerReportCoverage::default();
            verify_coverage(&history, &[instrument], &mut HashMap::new(), &mut missing).unwrap();
            assert_eq!(missing.missing_trades, 1);
            assert!(!missing.is_complete());
        }
    }
}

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

//! Independent spot execution evidence from T-Bank production broker reports.

use std::collections::{BTreeMap, HashMap, HashSet, hash_map::Entry};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_model::{
    enums::OrderSide,
    identifiers::{TradeId, VenueOrderId},
    types::Currency,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    accounts::WireMoney,
    common::segment,
    history_recovery::ReconciledSpotHistory,
    provider::VerifiedInstrument,
    tbank::{BusinessError, Environment, TBankClient, TBankHttpStatus, evidence_digest, integer},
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
#[derive(Debug, Default, Serialize)]
pub struct BrokerReportCoverage {
    pub ready_reports: usize,
    pub pending_reports: usize,
    pub matched_trades: usize,
    pub missing_trades: usize,
    pub matched_orders: usize,
    pub matched_evidence_sha256: String,
}

impl BrokerReportCoverage {
    /// Returns whether all report tasks and historical executions are accounted for.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        self.ready_reports > 0 && self.pending_reports == 0 && self.missing_trades == 0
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
    price: WireMoney,
    broker_commission: WireMoney,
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
        let price = self.price.exact()?;
        let commission = self.broker_commission.exact()?;
        anyhow::ensure!(
            units > 0
                && price.currency == Currency::RUB()
                && price.amount_nanos > 0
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
            price_nanos: price.amount_nanos,
            commission_nanos: commission.amount_nanos,
        })
    }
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
        let task_id = match serde_json::from_value(response)? {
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
            serde_json::from_value(response)?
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
        anyhow::ensure!(
            self.environment() == Environment::Production,
            "production endpoint required"
        );
        anyhow::ensure!(
            (1..=MAX_TASKS).contains(&tasks.len()),
            "invalid broker report task count"
        );
        let mut seen_tasks = HashSet::new();
        let mut rows = HashMap::new();
        let mut coverage = BrokerReportCoverage::default();

        for task in tasks {
            segment(&task.task_id)?;
            task.period.validate()?;
            anyhow::ensure!(
                task.account == history.account && seen_tasks.insert(&task.task_id),
                "invalid broker report task scope"
            );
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
        let ordered: BTreeMap<_, _> = rows.iter().collect();
        let evidence = serde_json::to_vec(&(1, &history.account, ordered))?;
        verify_coverage(history, instruments, &mut rows, &mut coverage)?;
        coverage.matched_evidence_sha256 = evidence_digest(&evidence);
        Ok(coverage)
    }
}

fn add_page(
    task: &BrokerReportTask,
    pages: usize,
    page: ReportPage,
    task_trades: &mut HashSet<TradeId>,
    rows: &mut HashMap<TradeId, VerifiedReportTrade>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        page.task_id == task.task_id
            && page.pages_count == pages
            && page.items_count == page.broker_report.len()
            && (pages == 0) == page.broker_report.is_empty(),
        "broker report task or page contents mismatch"
    );
    anyhow::ensure!(
        task_trades.len() + page.items_count <= MAX_ROWS,
        "broker report exceeds row budget"
    );

    for row in page.broker_report {
        let id = TradeId::new_checked(&row.trade_id)?;
        anyhow::ensure!(
            task_trades.insert(id),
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

fn verify_coverage(
    history: &ReconciledSpotHistory,
    instruments: &[VerifiedInstrument],
    rows: &mut HashMap<TradeId, VerifiedReportTrade>,
    coverage: &mut BrokerReportCoverage,
) -> anyhow::Result<()> {
    let instruments: HashMap<_, _> = instruments
        .iter()
        .map(|instrument| (instrument.manifest.mapping.instrument, instrument))
        .collect();
    let mut matched_orders = HashSet::new();

    for execution in &history.executions {
        let instrument = instruments
            .get(&execution.instrument_id)
            .context("unverified broker report instrument")?;
        let mut order = None;
        let mut fee_nanos = 0_i128;
        let mut matched = 0;

        for trade in &execution.trades {
            let Some(row) = rows.remove(&trade.id) else {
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
                *order.get_or_insert(row.order_id) == row.order_id,
                "broker report has multiple orders for an operation"
            );
            fee_nanos = fee_nanos
                .checked_add(row.commission_nanos)
                .context("broker report fee overflow")?;
            matched += 1;
        }
        let missing = execution.trades.len() - matched;
        anyhow::ensure!(
            fee_nanos <= execution.commission_nanos
                && (missing > 0 || fee_nanos == execution.commission_nanos),
            "broker report fee disagrees with operation"
        );

        if missing == 0 {
            matched_orders.insert(order.context("broker report order missing")?);
        }
        coverage.matched_trades += matched;
        coverage.missing_trades += missing;
    }
    anyhow::ensure!(
        rows.is_empty(),
        "broker report contains trades absent from the reconciled history"
    );
    coverage.matched_orders = matched_orders.len();
    Ok(())
}

#[cfg(test)]
mod tests {
    use nautilus_core::{UnixNanos, datetime::try_datetime_to_unix_nanos};
    use rust_decimal::Decimal;

    use super::*;
    use crate::{
        history_recovery::{HistoricalSpotExecution, HistoricalSpotTrade},
        provider::InstrumentManifest,
    };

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
            bond_coupons: vec![],
            dividends: vec![],
            transfers: None,
            account: task.account.clone(),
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

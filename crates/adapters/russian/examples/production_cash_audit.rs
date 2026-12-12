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

//! Audit a production T-Bank RUB account or obtain a cash-only price preview.

use std::{env, fs, path::PathBuf};

use anyhow::Context;
use nautilus_model::financial::{DatedTerms, TermsBook};
use nautilus_russian::{
    broker_report::{BrokerReportPeriod, BrokerReportTask},
    production_cash::ProductionOrderPreviewRequest,
    provider::InstrumentManifest,
    tbank::{Environment, TBankClient},
};
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
struct Config {
    account: String,
    manifests: Vec<InstrumentManifest>,
    terms: Vec<DatedTerms>,
    preview: Option<ProductionOrderPreviewRequest>,
    #[serde(default)]
    audit_history: bool,
    request_broker_report: Option<BrokerReportPeriod>,
    broker_report_tasks: Option<Vec<BrokerReportTask>>,
    #[serde(default)]
    inspect_margin: bool,
    #[serde(default)]
    audit_private_streams: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<PathBuf> = env::args_os().skip(1).map(PathBuf::from).collect();
    let [config, token_file] = args.as_slice() else {
        anyhow::bail!("usage: production_cash_audit CONFIG_JSON TOKEN_FILE");
    };
    let config: Config =
        serde_json::from_slice(&fs::read(config).context("read account audit config")?)?;
    let token = fs::read_to_string(token_file).context("read production token file")?;
    let client = TBankClient::new(Environment::Production, token.trim().to_owned().into(), 12)?;
    anyhow::ensure!(
        [
            config.preview.is_some(),
            config.request_broker_report.is_some(),
            config.audit_history || config.broker_report_tasks.is_some(),
            config.inspect_margin,
            config.audit_private_streams,
        ]
        .into_iter()
        .filter(|selected| *selected)
        .count()
            <= 1,
        "select only one account audit mode"
    );

    if config.inspect_margin {
        let output = if let Some(report) = client.audit_production_margin(&config.account).await? {
            json!({
                "margin_status": "available",
                "liquid_portfolio_rub": report.liquid_portfolio.as_decimal().to_string(),
                "initial_margin_rub": report.margin.initial.as_decimal().to_string(),
                "maintenance_margin_rub": report.margin.maintenance.as_decimal().to_string(),
                "margin_with_orders_rub": report.margin_with_orders.as_decimal().to_string(),
                "funds_shortfall_rub": report.funds_shortfall.as_decimal().to_string(),
            })
        } else {
            json!({"margin_status": "disabled"})
        };
        println!("{output}");
        return Ok(());
    }

    if let Some(period) = config.request_broker_report {
        let task = client
            .request_broker_report(&config.account, period)
            .await?;
        println!("{}", serde_json::to_string(&task)?);
        return Ok(());
    }
    let book = TermsBook::new(config.terms)?;
    let budget = 60_000_000_000;

    if let Some(request) = config.preview {
        let preview = client
            .preview_production_order(&config.account, &config.manifests, &book, &request, budget)
            .await?;
        println!(
            "{}",
            json!({
                "instrument": request.instrument_id.to_string(), "side": request.side.to_string(),
                "lots": preview.lots, "funding": preview.funding, "max_lots": preview.max_lots,
                "principal_rub": preview.principal.as_decimal().to_string(),
                "accrued_interest_rub": preview.accrued_interest.map(|value| value.as_decimal().to_string()),
                "commission_rub": preview.commission.as_decimal().to_string(),
                "estimated_cash_movement_rub": preview.estimated_cash_movement.as_decimal().to_string(),
            })
        );
    } else if config.audit_history || config.broker_report_tasks.is_some() {
        let (report, coverage) = if let Some(tasks) = config.broker_report_tasks {
            let (report, coverage) = client
                .audit_production_broker_reports(
                    &config.account,
                    &config.manifests,
                    &book,
                    budget,
                    30,
                    &tasks,
                )
                .await?;
            (report, Some(coverage))
        } else {
            let report = client
                .audit_production_cash_history(
                    &config.account,
                    &config.manifests,
                    &book,
                    budget,
                    30,
                )
                .await?;
            (report, None)
        };
        let mut output = json!({
            "free_cash_rub": report.account.balance.free.as_decimal().to_string(),
            "holdings": report.account.inventory.holdings.len(),
            "operations": report.operations,
            "spot_executions": report.spot_executions,
            "trades": report.trades,
            "bond_coupon_postings": report.bond_coupon_postings,
        });

        if let Some(ref coverage) = coverage {
            output["broker_report"] = json!(coverage);
        }
        println!("{output}");
        anyhow::ensure!(
            coverage.is_none_or(|value| value.is_complete()),
            "production broker report coverage is incomplete"
        );
    } else {
        let (audit, portfolio_source) = if config.audit_private_streams {
            let result = client
                .audit_production_private_streams(&config.account, &config.manifests, &book, budget)
                .await?;
            let source = if result.portfolio_snapshot_from_stream {
                "stream"
            } else {
                "rest"
            };
            (result.account, Some(source))
        } else {
            let result = client
                .audit_production_cash(&config.account, &config.manifests, &book, budget)
                .await?;
            (result, None)
        };
        let mut output = json!({
            "full_access": audit.access.full_access,
            "free_cash_rub": audit.balance.free.as_decimal().to_string(),
            "locked_cash_rub": audit.balance.locked.as_decimal().to_string(),
            "holdings": audit.inventory.holdings.len(),
        });

        if let Some(source) = portfolio_source {
            output["private_portfolio_snapshot_source"] = json!(source);
        }
        println!("{output}");
    }
    Ok(())
}

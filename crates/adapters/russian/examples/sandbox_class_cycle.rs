//! One-lot, journal-backed sandbox execution with authenticated terminal fills.

use std::{
    fs::{self, File},
    io::BufReader,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::Context;
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::OrderSide,
    financial::{DatedTerms, TermsBook},
    identifiers::{AccountId, ClientOrderId},
};
use nautilus_russian::{
    execution::SandboxOrderClient,
    order_journal::OrderJournal,
    orders::{BrokerOrderStatus, OrderInstruction, PreparedOrder},
    provider::InstrumentManifest,
    reports::SandboxExecution,
    tbank::{Environment, TBankClient},
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Account {
    account_id: String,
    name: String,
}

fn now() -> nautilus_core::UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

async fn execute(
    client: &TBankClient,
    owner: &mut SandboxOrderClient,
    manifest: &InstrumentManifest,
    book: &TermsBook,
    side: OrderSide,
) -> anyhow::Result<SandboxExecution> {
    let mapping = &manifest.mapping;
    let verified = client.verify_instrument(manifest, book).await?;
    let status = client.trading_status(mapping).await?;
    anyhow::ensure!(
        status.limit_orders && status.api_trading,
        "broker limit orders unavailable"
    );
    let snapshot = client.order_book(mapping, 1).await?;
    let quote = snapshot.quote.context("two-sided snapshot unavailable")?;
    let at = now();
    anyhow::ensure!(
        at >= quote.ts_event && at.as_u64() - quote.ts_event.as_u64() <= 60_000_000_000,
        "sandbox quote is stale"
    );
    let (price, available, label) = match side {
        OrderSide::Buy => (quote.ask_price, quote.ask_size, "BUY"),
        OrderSide::Sell => (quote.bid_price, quote.bid_size, "SELL"),
    };
    let lot = Decimal::from(mapping.lot_size);
    anyhow::ensure!(available.as_decimal() >= lot, "fresh book lacks one lot");
    let terms = book.resolve(mapping.instrument, at, at)?;
    let request = UUID4::new();
    let order = PreparedOrder::prepare(
        owner.journal().account(),
        request,
        ClientOrderId::new_checked(format!("PROBE-{label}-{request}"))?,
        &verified,
        terms,
        side,
        OrderInstruction::LimitDay,
        lot,
        Some(price.as_decimal()),
        at,
        30_000_000_000,
    )?;

    if let Err(e) = owner.submit(order, 30_000_000_000).await {
        eprintln!("{label} submission needs recovery: {e:#}");
    }
    let mut last = None;

    for _ in 0..15 {
        match owner.recover(request).await {
            Ok(observation) if observation.status == BrokerOrderStatus::Filled => {
                // The operation may appear slightly after the terminal order state.
                let mut last_error = None;

                for _ in 0..5 {
                    match owner
                        .reconcile_terminal_execution(request, &verified, terms, 5)
                        .await
                    {
                        Ok(fill) => return Ok(fill),
                        Err(e) => last_error = Some(e),
                    }
                    tokio::time::sleep(Duration::from_millis(700)).await;
                }
                return Err(last_error.context("no reconciled execution")?);
            }
            Ok(observation) if observation.status.is_terminal() => {
                anyhow::bail!("{label} terminal without fill: {:?}", observation.status);
            }
            Ok(observation) => last = Some(observation),
            Err(e) => eprintln!("{label} recovery pending: {e:#}"),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    if last.is_some() {
        owner.cancel(UUID4::new(), request).await?;
        let final_state = owner.recover(request).await?;
        if final_state.status == BrokerOrderStatus::Filled {
            return owner
                .reconcile_terminal_execution(request, &verified, terms, 5)
                .await;
        }
        anyhow::ensure!(
            final_state.status.is_terminal(),
            "cancellation not confirmed"
        );
    }
    anyhow::bail!("{label} did not confirm one fill, inspect retained journal request {request}");
}

fn save_fill(path: &Path, fill: &SandboxExecution) -> anyhow::Result<()> {
    let file = File::options().write(true).create_new(true).open(path)?;
    serde_json::to_writer_pretty(&file, fill)?;
    file.sync_all()?;
    Ok(())
}

fn replay(
    input: &Path,
    output: &Path,
    account: &Account,
    manifest: &InstrumentManifest,
    book: &TermsBook,
) -> anyhow::Result<()> {
    let journal = OrderJournal::reopen(&output.join("orders.journal"), &account.account_id)?;
    let requests = journal.requests();
    anyhow::ensure!(requests.len() == 2, "expected exactly two journaled orders");
    let source: Value = serde_json::from_slice(&fs::read(input.join("instrument.json"))?)?;
    let operations: Value =
        serde_json::from_slice(&fs::read(output.join("closing-operations.json"))?)?;
    anyhow::ensure!(
        operations["hasNext"] == false,
        "incomplete captured operation history"
    );
    let rows = operations["items"]
        .as_array()
        .context("missing captured operation rows")?;
    let native_account = AccountId::new_checked(format!("TBANK_SANDBOX-{}", account.account_id))?;

    for request in requests {
        let order = journal.order(request).context("missing retained order")?;
        let obs = journal
            .latest(request)
            .context("missing retained order state")?;
        let terms = book.resolve(order.instrument(), order.prepared_at(), order.prepared_at())?;
        let verified = manifest.verify_reference(
            serde_json::json!({"instrument": source}),
            book,
            order.prepared_at(),
        )?;
        let operation = rows
            .iter()
            .filter(|row| row["id"] == obs.venue_order_id)
            .collect::<Vec<_>>();
        let [operation] = operation.as_slice() else {
            anyhow::bail!("missing or duplicate captured operation");
        };
        let fee_debits = rows
            .iter()
            .filter(|row| {
                row["parentOperationId"] == obs.venue_order_id
                    && row["type"] == "OPERATION_TYPE_BROKER_FEE"
            })
            .collect::<Vec<_>>();
        anyhow::ensure!(fee_debits.len() <= 1, "duplicate captured fee debit");
        let replayed = nautilus_russian::reports::sandbox_execution(
            native_account,
            order,
            obs,
            &verified,
            terms,
            (*operation).clone(),
            fee_debits.first().copied(),
        )?;
        let side = match replayed.fill.order_side {
            OrderSide::Buy => "buy",
            OrderSide::Sell => "sell",
        };
        let mut captured: Value =
            serde_json::from_slice(&fs::read(output.join(format!("{side}.json")))?)?;
        let mut replayed = serde_json::to_value(replayed)?;
        // The report UUID describes an emission. The authenticated trade ID is stable.
        captured["fill"]["report_id"] = Value::Null;
        replayed["fill"]["report_id"] = Value::Null;
        anyhow::ensure!(
            captured == replayed,
            "native fill replay differs for {side}"
        );
    }
    println!(
        "Replayed two authenticated native fills for {}",
        manifest.mapping.instrument
    );
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let input = PathBuf::from(
        args.next()
            .context("missing directory with account, manifest and terms")?,
    );
    let output = PathBuf::from(args.next().context("missing new evidence directory")?);
    let action = args
        .next()
        .context("expected sandbox token file or --replay")?;
    anyhow::ensure!(
        args.next().is_none(),
        "usage: sandbox_class_cycle INPUT NEW_OUTPUT TOKEN_FILE"
    );
    let account: Account =
        serde_json::from_reader(BufReader::new(File::open(input.join("account.json"))?))?;
    anyhow::ensure!(
        account.name.starts_with("nautilus-"),
        "dedicated reference account required"
    );
    let manifest =
        serde_json::from_reader(BufReader::new(File::open(input.join("manifest.json"))?))?;
    let terms: Vec<DatedTerms> =
        serde_json::from_reader(BufReader::new(File::open(input.join("terms.json"))?))?;
    let book = TermsBook::new(terms)?;
    if action == "--replay" {
        return replay(&input, &output, &account, &manifest, &book);
    }
    let token = fs::read_to_string(PathBuf::from(action))?;
    let token = token.trim().to_owned();
    fs::create_dir(&output).context("create a new evidence directory")?;
    let journal = output.join("orders.journal");
    let client = TBankClient::new(Environment::Sandbox, token.clone().into(), 15)?;
    let mut owner =
        SandboxOrderClient::create(&journal, &account.account_id, token.clone().into(), 15)?;
    let buy = execute(&client, &mut owner, &manifest, &book, OrderSide::Buy).await?;
    save_fill(&output.join("buy.json"), &buy)?;
    // Reopen the durable journal before placing the matching closing sale.
    drop(owner);
    let mut owner = SandboxOrderClient::reopen(&journal, &account.account_id, token.into(), 15)?;
    let sell = execute(&client, &mut owner, &manifest, &book, OrderSide::Sell).await?;
    save_fill(&output.join("sell.json"), &sell)?;
    println!("{}", serde_json::to_string(&[buy, sell])?);
    Ok(())
}

//! Read-only T-Bank catalog capture and deterministic native price/quantity audit.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{BufReader, BufWriter, Write},
    path::{Path, PathBuf},
};

use anyhow::Context;
use nautilus_model::{
    identifiers::InstrumentId,
    types::{Price, Quantity},
};
use nautilus_russian::tbank::{Environment, InstrumentKind, TBankClient};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Deserialize)]
struct Catalog {
    instruments: Vec<CatalogRow>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CatalogRow {
    #[serde(default)]
    uid: String,
    #[serde(default)]
    ticker: String,
    #[serde(default)]
    class_code: String,
    real_exchange: Option<String>,
    exchange: Option<String>,
    lot: Option<u32>,
    min_price_increment: Option<Quotation>,
    api_trade_available_flag: Option<bool>,
}

#[derive(Deserialize)]
struct Quotation {
    units: Option<Value>,
    #[serde(default)]
    nano: i32,
}

impl Quotation {
    fn decimal(&self) -> anyhow::Result<Decimal> {
        let units: i64 = match self.units.as_ref() {
            None => 0,
            Some(Value::String(value)) => value.parse().context("invalid units")?,
            Some(value) => value.as_i64().context("invalid units")?,
        };
        let nano = self.nano;
        anyhow::ensure!(nano.unsigned_abs() < 1_000_000_000, "invalid nanounits");
        anyhow::ensure!(
            units == 0 || nano == 0 || (units > 0) == (nano > 0),
            "mixed-sign quotation"
        );
        Ok(Decimal::from_i128_with_scale(
            i128::from(units) * 1_000_000_000 + i128::from(nano),
            9,
        ))
    }
}

impl CatalogRow {
    fn instrument_id(&self) -> anyhow::Result<InstrumentId> {
        anyhow::ensure!(
            !self.uid.is_empty()
                && !self.ticker.is_empty()
                && !self.class_code.is_empty()
                && !self.class_code.contains('.'),
            "missing or invalid UID, ticker or board",
        );
        let venue = self
            .real_exchange
            .as_deref()
            .or(self.exchange.as_deref())
            .unwrap_or_default();
        let venue = venue.strip_prefix("REAL_EXCHANGE_").unwrap_or(venue);
        let venue = if venue.is_empty() {
            "UNSPECIFIED"
        } else {
            venue
        };
        let instrument = format!("{}-{}.{venue}", self.ticker, self.class_code);
        Ok(instrument.parse()?)
    }

    fn verify_grid(&self) -> anyhow::Result<(Price, Quantity)> {
        let lot = self
            .lot
            .filter(|value| *value > 0)
            .context("missing or zero lot size")?;
        let tick = self
            .min_price_increment
            .as_ref()
            .context("missing price increment")?
            .decimal()?;
        anyhow::ensure!(tick > Decimal::ZERO, "non-positive price increment");
        let quantity = Quantity::from_decimal(Decimal::from(lot))?;
        let price = Price::from_decimal(tick.normalize())?;
        anyhow::ensure!(
            quantity.as_decimal() == Decimal::from(lot) && price.as_decimal() == tick,
            "Nautilus lot or tick loses precision",
        );
        Ok((price, quantity))
    }
}

#[derive(Default, Serialize)]
struct Counts {
    rows: usize,
    exact_native_grid: usize,
    moex: usize,
    moex_api_flag: usize,
    moex_api_exact_native_grid: usize,
}

#[derive(Serialize)]
struct AuditRow<'a> {
    family: &'a str,
    uid: &'a str,
    ticker: &'a str,
    board: &'a str,
    real_exchange: Option<&'a str>,
    exchange: Option<&'a str>,
    api_trade_available: Option<bool>,
    native_id: Option<InstrumentId>,
    broker_lot: Option<u32>,
    broker_tick: Option<Decimal>,
    exact_native_grid: bool,
    error: Option<String>,
}

async fn capture(directory: &Path, token_file: &Path) -> anyhow::Result<()> {
    let token = fs::read_to_string(token_file).context("read sandbox token file")?;
    let client = TBankClient::new(Environment::Sandbox, token.trim().to_owned().into(), 30)?;
    // Use a new directory so partially captured data cannot mix with an earlier run.
    fs::create_dir(directory).context("create a new capture directory")?;

    for kind in InstrumentKind::ALL {
        let family = kind.method();
        let catalog = client
            .instrument_catalog(kind)
            .await
            .with_context(|| format!("capture {family}"))?;
        let count = catalog["instruments"]
            .as_array()
            .context("missing instruments array")?
            .len();
        let mut writer = BufWriter::new(File::create(directory.join(format!("{family}.json")))?);
        serde_json::to_writer(&mut writer, &catalog)?;
        writer.flush()?;
        eprintln!("{family}: {count}");
    }
    Ok(())
}

fn audit(directory: &Path) -> anyhow::Result<()> {
    let catalogs = InstrumentKind::ALL
        .into_iter()
        .map(|kind| {
            let family = kind.method();
            let file = File::open(directory.join(format!("{family}.json")))
                .with_context(|| format!("open {family} catalog"))?;
            let catalog: Catalog = serde_json::from_reader(BufReader::new(file))
                .with_context(|| format!("decode {family} catalog"))?;
            Ok::<_, anyhow::Error>((family, catalog.instruments))
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut identities = BTreeMap::<InstrumentId, BTreeSet<&str>>::new();

    for (_, rows) in &catalogs {
        for row in rows {
            if let Ok(id) = row.instrument_id() {
                identities.entry(id).or_default().insert(&row.uid);
            }
        }
    }

    let mut report = BufWriter::new(File::create(directory.join("catalog-grid.jsonl"))?);
    let mut summary = BTreeMap::new();

    for (family, rows) in &catalogs {
        let mut counts = Counts::default();

        for row in rows {
            let id = row.instrument_id();
            let grid = id
                .as_ref()
                .map_err(|e| anyhow::anyhow!("{e}"))
                .and_then(|id| {
                    anyhow::ensure!(
                        identities[id].len() == 1,
                        "board-qualified instrument ID collision"
                    );
                    row.verify_grid()
                });
            let exact = grid.is_ok();
            let moex = row.real_exchange.as_deref() == Some("REAL_EXCHANGE_MOEX");
            let moex_api = moex && row.api_trade_available_flag == Some(true);
            counts.rows += 1;
            counts.exact_native_grid += usize::from(exact);
            counts.moex += usize::from(moex);
            counts.moex_api_flag += usize::from(moex_api);
            counts.moex_api_exact_native_grid += usize::from(moex_api && exact);
            serde_json::to_writer(
                &mut report,
                &AuditRow {
                    family,
                    uid: &row.uid,
                    ticker: &row.ticker,
                    board: &row.class_code,
                    real_exchange: row.real_exchange.as_deref(),
                    exchange: row.exchange.as_deref(),
                    api_trade_available: row.api_trade_available_flag,
                    native_id: id.ok(),
                    broker_lot: row.lot,
                    broker_tick: row
                        .min_price_increment
                        .as_ref()
                        .and_then(|quote| quote.decimal().ok()),
                    exact_native_grid: exact,
                    error: grid.err().map(|e| e.to_string()),
                },
            )?;
            writeln!(report)?;
        }
        summary.insert(family, counts);
    }
    report.flush()?;

    let mut writer = BufWriter::new(File::create(directory.join("catalog-summary.json"))?);
    serde_json::to_writer_pretty(&mut writer, &summary)?;
    writeln!(writer)?;
    writer.flush()?;
    println!("{}", serde_json::to_string_pretty(&summary)?);
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let command = args.next().context("expected capture or replay")?;
    let output = PathBuf::from(
        args.next()
            .context("expected the catalog capture directory")?,
    );

    if command == "capture" {
        let token_file = PathBuf::from(args.next().context("expected the sandbox token file")?);
        anyhow::ensure!(
            args.next().is_none(),
            "usage: catalog_audit capture NEW_DIRECTORY TOKEN_FILE"
        );
        capture(&output, &token_file).await?;
    } else {
        anyhow::ensure!(
            command == "replay" && args.next().is_none(),
            "usage: catalog_audit replay DIRECTORY"
        );
    }
    audit(&output)
}

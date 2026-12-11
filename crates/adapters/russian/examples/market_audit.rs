//! Read-only native market-data acceptance and offline candle replay.

#[cfg(not(unix))]
fn main() -> anyhow::Result<()> {
    anyhow::bail!("market_audit requires the Unix history archive implementation");
}

#[cfg(unix)]
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    audit::run().await
}

#[cfg(unix)]
mod audit {
    use std::{
        collections::BTreeMap,
        fs,
        path::{Path, PathBuf},
    };

    use anyhow::{Context, ensure};
    use jiff::Timestamp;
    use nautilus_model::identifiers::InstrumentId;
    use nautilus_russian::{
        BarMapping,
        market::{MarketMapping, MarketSnapshot},
        moex::{IssHistory, MoexIssClient, Security},
        tbank::{CandleHistory, Environment, TBankClient},
    };
    use rust_decimal::Decimal;
    use serde::{Deserialize, Serialize};

    #[derive(Deserialize, Serialize)]
    #[serde(deny_unknown_fields)]
    struct Manifest {
        #[serde(default = "sandbox_environment")]
        tbank_environment: Environment,
        start: String,
        end: String,
        samples: BTreeMap<InstrumentId, Sample>,
    }

    const fn sandbox_environment() -> Environment {
        Environment::Sandbox
    }

    #[derive(Deserialize, Serialize)]
    #[serde(deny_unknown_fields)]
    struct Sample {
        tbank_uid: String,
        tbank_price_precision: u8,
        tbank_volume_multiplier: u32,
        tbank_book: bool,
        iss: IssSample,
    }

    #[derive(Deserialize, Serialize)]
    #[serde(deny_unknown_fields)]
    struct IssSample {
        engine: String,
        market: String,
        board: String,
        ticker: String,
        price_precision: u8,
        volume_multiplier: u32,
    }

    #[derive(Deserialize, Serialize)]
    struct CandleResult {
        bars: usize,
        digest: String,
    }

    #[derive(Deserialize, Serialize)]
    struct BookResult {
        two_sided: bool,
        bids: usize,
        asks: usize,
    }

    impl From<MarketSnapshot> for BookResult {
        fn from(snapshot: MarketSnapshot) -> Self {
            Self {
                two_sided: snapshot.quote.is_some(),
                bids: snapshot
                    .depth
                    .bids
                    .iter()
                    .filter(|order| order.size.is_positive())
                    .count(),
                asks: snapshot
                    .depth
                    .asks
                    .iter()
                    .filter(|order| order.size.is_positive())
                    .count(),
            }
        }
    }

    #[derive(Deserialize, Serialize)]
    struct Observation {
        tbank_history: Result<CandleResult, String>,
        iss_history: Result<CandleResult, String>,
        rest_book: Option<Result<BookResult, String>>,
        grpc_book: Option<Result<BookResult, String>>,
    }

    impl IssSample {
        fn security(&self) -> Security {
            Security {
                engine: self.engine.clone(),
                market: self.market.clone(),
                board: self.board.clone(),
                secid: self.ticker.clone(),
            }
        }
    }

    fn bar_mapping(id: InstrumentId, precision: u8, multiplier: u32) -> anyhow::Result<BarMapping> {
        ensure!(multiplier > 0, "expected positive volume multiplier");
        Ok(BarMapping {
            bar_type: format!("{id}-1-MINUTE-LAST-EXTERNAL").parse()?,
            price_precision: precision,
            size_precision: 0,
            volume_multiplier: Decimal::from(multiplier),
        })
    }

    async fn observe(
        directory: &Path,
        tbank: &TBankClient,
        iss: &MoexIssClient,
        manifest: &Manifest,
        latest_books: bool,
    ) -> anyhow::Result<BTreeMap<InstrumentId, Observation>> {
        let from: Timestamp = manifest.start.parse()?;
        let to: Timestamp = manifest.end.parse()?;
        ensure!(
            from < to && !manifest.samples.is_empty(),
            "invalid audit window or empty manifest"
        );
        let mut results = BTreeMap::new();

        for (&id, sample) in &manifest.samples {
            let tbank_mapping = bar_mapping(
                id,
                sample.tbank_price_precision,
                sample.tbank_volume_multiplier,
            )?;
            let iss_mapping =
                bar_mapping(id, sample.iss.price_precision, sample.iss.volume_multiplier)?;
            let security = sample.iss.security();
            let uid = &sample.tbank_uid;
            let tbank_history = match tbank.history(uid, tbank_mapping, from, to, 12).await {
                Ok(history) => Ok(CandleResult {
                    bars: history.bars.len(),
                    digest: history.persist(
                        directory,
                        manifest.tbank_environment,
                        uid,
                        tbank_mapping,
                        from,
                        to,
                    )?,
                }),
                Err(error) => Err(format!("{error:#}")),
            };
            let iss_history = match iss.history(&security, iss_mapping, from, to, 12).await {
                Ok(history) => Ok(CandleResult {
                    bars: history.bars.len(),
                    digest: history.persist(directory, &security, iss_mapping, from, to)?,
                }),
                Err(error) => Err(format!("{error:#}")),
            };
            let (rest_book, grpc_book) = if latest_books && sample.tbank_book {
                let mapping = MarketMapping {
                    instrument: id,
                    uid: uid.clone(),
                    lot_size: sample.tbank_volume_multiplier,
                    price_precision: sample.tbank_price_precision,
                    size_precision: 0,
                };
                let rest = tbank.order_book(&mapping, 10).await;
                let grpc = match tbank.book_stream(mapping, 10).await {
                    Ok(mut stream) => stream.next_snapshot().await,
                    Err(error) => Err(error),
                };
                (
                    Some(
                        rest.map(BookResult::from)
                            .map_err(|error| format!("{error:#}")),
                    ),
                    Some(
                        grpc.map(BookResult::from)
                            .map_err(|error| format!("{error:#}")),
                    ),
                )
            } else {
                (None, None)
            };
            let observation = Observation {
                tbank_history,
                iss_history,
                rest_book,
                grpc_book,
            };
            eprintln!("{id} {}", serde_json::to_string(&observation)?);
            results.insert(id, observation);
        }
        Ok(results)
    }

    fn replay(directory: &Path, manifest: &Manifest) -> anyhow::Result<()> {
        let results: BTreeMap<InstrumentId, Observation> =
            serde_json::from_slice(&fs::read(directory.join("market-audit.json"))?)?;
        ensure!(
            manifest.samples.keys().eq(results.keys()),
            "sample and result identities differ"
        );
        let from = manifest.start.parse()?;
        let to = manifest.end.parse()?;
        let mut verified = 0;

        for (&id, result) in &results {
            let sample = &manifest.samples[&id];

            if let Ok(expected) = &result.tbank_history {
                let mapping = bar_mapping(
                    id,
                    sample.tbank_price_precision,
                    sample.tbank_volume_multiplier,
                )?;
                let history = CandleHistory::load(
                    directory,
                    &expected.digest,
                    manifest.tbank_environment,
                    &sample.tbank_uid,
                    mapping,
                    from,
                    to,
                )?;
                ensure!(
                    history.bars.len() == expected.bars,
                    "T-Bank bar count differs for {id}"
                );
                verified += 1;
            }

            if let Ok(expected) = &result.iss_history {
                let mapping =
                    bar_mapping(id, sample.iss.price_precision, sample.iss.volume_multiplier)?;
                let history = IssHistory::load(
                    directory,
                    &expected.digest,
                    &sample.iss.security(),
                    mapping,
                    from,
                    to,
                )?;
                ensure!(
                    history.bars.len() == expected.bars,
                    "ISS bar count differs for {id}"
                );
                verified += 1;
            }
        }
        ensure!(
            verified > 0,
            "no successful historical observations to replay"
        );
        println!("Replayed {verified} native candle archives");
        Ok(())
    }

    pub(super) async fn run() -> anyhow::Result<()> {
        let mut args = std::env::args_os().skip(1);
        let command = args.next().context("expected capture or replay")?;
        let directory = PathBuf::from(args.next().context("expected the capture directory")?);
        if command == "capture" {
            let manifest_file = PathBuf::from(args.next().context("expected sample manifest")?);
            let token_file = PathBuf::from(args.next().context("expected T-Bank token file")?);
            let books = match args.next() {
                None => false,
                Some(flag) if flag == "--books" => true,
                Some(_) => anyhow::bail!("unknown argument"),
            };
            ensure!(
                args.next().is_none(),
                "usage: market_audit capture NEW_DIRECTORY MANIFEST TOKEN_FILE [--books]"
            );
            let manifest: Manifest = serde_json::from_slice(&fs::read(manifest_file)?)?;
            let token = fs::read_to_string(token_file).context("read T-Bank token file")?;
            let tbank = TBankClient::new(
                manifest.tbank_environment,
                token.trim().to_owned().into(),
                25,
            )?;
            let iss = MoexIssClient::new(25)?;
            fs::create_dir(&directory).context("create a new capture directory")?;
            let results = observe(&directory, &tbank, &iss, &manifest, books).await?;
            fs::write(
                directory.join("manifest.json"),
                serde_json::to_vec_pretty(&manifest)?,
            )?;
            fs::write(
                directory.join("market-audit.json"),
                serde_json::to_vec_pretty(&results)?,
            )?;
        } else {
            ensure!(
                command == "replay" && args.next().is_none(),
                "usage: market_audit replay DIRECTORY"
            );
            let manifest = serde_json::from_slice(&fs::read(directory.join("manifest.json"))?)?;
            replay(&directory, &manifest)?;
        }
        Ok(())
    }
}

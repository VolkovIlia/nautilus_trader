//! T-Bank Invest read-only historical data using the official REST endpoint.
use std::{collections::HashMap, fmt::Display, num::NonZeroU64, sync::Arc};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::{UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_model::{data::Bar, financial::TermsBook, identifiers::AccountId};
use nautilus_network::http::{HttpClient, HttpClientError, HttpResponse};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub use crate::common::ReplayAvailability;
use crate::{
    BarMapping,
    common::{ordered, segment, transport},
    moex::MoexIssClient,
};

/// Explicit environment; no automatic fallback from sandbox to production.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Environment {
    Sandbox,
    Production,
}

impl Environment {
    /// Return the native account ID used by execution, reconciliation and Portfolio.
    ///
    /// # Errors
    ///
    /// Returns an error if the broker account is not a valid account identifier.
    pub fn account_id(self, account: &str) -> anyhow::Result<AccountId> {
        segment(account)?;
        let issuer = match self {
            Self::Sandbox => "TBANK_SANDBOX",
            Self::Production => "TBANK_PRODUCTION",
        };
        Ok(AccountId::new_checked(format!("{issuer}-{account}"))?)
    }

    const fn base(self) -> &'static str {
        match self {
            Self::Sandbox => "https://sandbox-invest-public-api.tbank.ru/rest/",
            Self::Production => "https://invest-public-api.tbank.ru/rest/",
        }
    }
}

/// Original candle response and the request identity, without authentication data.
#[derive(Clone, Debug)]
pub struct CandleEvidence {
    pub environment: Environment,
    pub instrument: String,
    pub interval: String,
    pub from: Timestamp,
    pub to: Timestamp,
    pub received_at: UnixNanos,
    pub sha256: String,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct CandleHistory {
    pub bars: Vec<Bar>,
    pub evidence: Vec<CandleEvidence>,
}

const MAX_HISTORY_BYTES: usize = 128 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
const MAX_CATALOG_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

pub(crate) fn evidence_digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

const MAX_ARCHIVE_BYTES: usize = MAX_HISTORY_BYTES + 64 * 1024;

fn append_archive_field(out: &mut Vec<u8>, bytes: &[u8]) -> anyhow::Result<()> {
    out.extend_from_slice(&u32::try_from(bytes.len())?.to_le_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn take_archive_bytes<'a>(rest: &mut &'a [u8], len: usize) -> anyhow::Result<&'a [u8]> {
    let (head, tail) = rest
        .split_at_checked(len)
        .context("truncated T-Bank archive")?;
    *rest = tail;
    Ok(head)
}

fn take_archive_field<'a>(rest: &mut &'a [u8], limit: usize) -> anyhow::Result<&'a [u8]> {
    let len = u32::from_le_bytes(take_archive_bytes(rest, 4)?.try_into()?) as usize;
    anyhow::ensure!(len <= limit, "T-Bank archive field exceeds budget");
    take_archive_bytes(rest, len)
}

#[cfg(unix)]
pub(crate) fn read_archive(directory: &std::path::Path, digest: &str) -> anyhow::Result<Vec<u8>> {
    use std::{fs, io::Read};
    anyhow::ensure!(
        digest.len() == 64
            && digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "invalid T-Bank archive digest"
    );
    let path = directory.join(format!("{digest}.tbhist"));
    let meta = fs::symlink_metadata(&path)?;
    anyhow::ensure!(
        meta.file_type().is_file() && meta.len() <= MAX_ARCHIVE_BYTES as u64,
        "invalid T-Bank archive file"
    );
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(MAX_ARCHIVE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    anyhow::ensure!(
        bytes.len() <= MAX_ARCHIVE_BYTES && evidence_digest(&bytes) == digest,
        "T-Bank archive digest mismatch"
    );
    Ok(bytes)
}

#[cfg(unix)]
pub(crate) fn persist_archive(directory: &std::path::Path, bytes: &[u8]) -> anyhow::Result<String> {
    use std::{
        fs,
        io::Write,
        os::unix::fs::OpenOptionsExt,
        sync::atomic::{AtomicU64, Ordering},
    };
    static NONCE: AtomicU64 = AtomicU64::new(0);
    anyhow::ensure!(
        bytes.len() <= MAX_ARCHIVE_BYTES,
        "T-Bank archive exceeds budget"
    );
    let digest = evidence_digest(bytes);
    let dir = fs::File::open(directory)?;
    anyhow::ensure!(
        dir.metadata()?.is_dir(),
        "T-Bank archive destination must be a directory"
    );
    let target = directory.join(format!("{digest}.tbhist"));
    let (temporary, mut file) = (0..128)
        .find_map(|_| {
            let path = directory.join(format!(
                ".tbhist-{}-{}.tmp",
                std::process::id(),
                NONCE.fetch_add(1, Ordering::Relaxed)
            ));

            match fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
            {
                Ok(file) => Some(Ok((path, file))),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
                Err(e) => Some(Err(e)),
            }
        })
        .context("T-Bank archive temporary filename exhausted")??;
    let result = (|| -> anyhow::Result<()> {
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);

        match fs::hard_link(&temporary, &target) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                anyhow::ensure!(
                    read_archive(directory, &digest)? == bytes,
                    "existing T-Bank archive differs"
                );
            }
            Err(e) => return Err(e.into()),
        }
        dir.sync_all()?;
        Ok(())
    })();
    let cleanup = fs::remove_file(&temporary);
    result?;
    cleanup?;
    dir.sync_all()?;
    Ok(digest)
}

#[cfg(unix)]
fn history_key(
    environment: Environment,
    instrument: &str,
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
) -> anyhow::Result<String> {
    crate::history_cache::HistoryCache::key(
        "tbank",
        &(
            environment,
            instrument,
            mapping.bar_type.to_string(),
            mapping.price_precision,
            mapping.size_precision,
            mapping.volume_multiplier.to_string(),
            from.to_string(),
            to.to_string(),
        ),
    )
}

const HALF_DAY_NS: i128 = 43_200_000_000_000;
const HOURLY_PAGE_NS: i128 = 60 * HALF_DAY_NS;

impl CandleHistory {
    fn extended_pages(&self) -> bool {
        self.evidence
            .iter()
            .any(|page| page.to.as_nanosecond() - page.from.as_nanosecond() > HALF_DAY_NS)
    }

    /// Encode the verified responses in the same format as the Unix file archive.
    /// Keep the returned SHA-256 separately from the bytes.
    ///
    /// # Errors
    /// Returns an error if evidence, request identity or size checks fail.
    pub fn to_archive(
        &self,
        environment: Environment,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        self.replay(environment, instrument, mapping, from, to)?;
        let mut bytes = Vec::new();
        bytes.extend_from_slice(if self.extended_pages() {
            b"TBHIST02"
        } else {
            b"TBHIST01"
        });
        // A compact binary envelope avoids JSON arrays of individual bytes.
        let metadata = serde_json::to_vec(&(
            environment,
            instrument,
            mapping.bar_type.to_string(),
            mapping.price_precision,
            mapping.size_precision,
            mapping.volume_multiplier.to_string(),
            from.to_string(),
            to.to_string(),
        ))?;
        append_archive_field(&mut bytes, &metadata)?;
        bytes.extend_from_slice(&u32::try_from(self.evidence.len())?.to_le_bytes());
        for page in &self.evidence {
            bytes.extend_from_slice(&page.received_at.as_u64().to_le_bytes());
            append_archive_field(&mut bytes, &page.bytes)?;
        }
        anyhow::ensure!(
            bytes.len() <= MAX_ARCHIVE_BYTES,
            "T-Bank archive exceeds budget"
        );
        let digest = evidence_digest(&bytes);
        Ok((digest, bytes))
    }

    #[cfg(unix)]
    fn check_cacheable(&self, mapping: BarMapping) -> anyhow::Result<()> {
        let now = get_atomic_clock_realtime().get_time_ns();

        for page in &self.evidence {
            anyhow::ensure!(
                page.received_at <= now
                    && i128::from(page.received_at.as_u64()) >= page.to.as_nanosecond(),
                "T-Bank cache requires completed windows and non-future receipts"
            );
            let decoded = decode_page(&page.bytes, mapping, page.from, page.to, page.received_at)?;
            anyhow::ensure!(
                decoded.pending.is_empty(),
                "unconfirmed closed T-Bank candle in cache"
            );
        }
        Ok(())
    }

    /// Index a verified observation for offline historical bar requests.
    ///
    /// # Errors
    ///
    /// Returns an error if a page was received too early, evidence is invalid,
    /// storage fails or another observation already exists for this request.
    #[cfg(unix)]
    pub fn publish_to_cache(
        &self,
        cache: &crate::history_cache::HistoryCache,
        environment: Environment,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<String> {
        self.check_cacheable(mapping)?;
        let key = history_key(environment, instrument, mapping, from, to)?;
        let hash = self.persist(
            cache.directory(),
            environment,
            instrument,
            mapping,
            from,
            to,
        )?;
        anyhow::ensure!(
            cache.publish(&key, &hash)? == hash,
            "conflicting T-Bank cache observation"
        );
        Ok(hash)
    }

    /// Write an immutable archive into a caller-owned directory. The archive
    /// digest must be retained separately to authenticate subsequent reads.
    /// The file contains original responses, not a broker token.
    #[cfg(unix)]
    pub fn persist(
        &self,
        directory: &std::path::Path,
        environment: Environment,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<String> {
        let (_, bytes) = self.to_archive(environment, instrument, mapping, from, to)?;
        persist_archive(directory, &bytes)
    }

    /// Load and validate a previously retained archive without network access.
    #[cfg(unix)]
    pub fn load(
        directory: &std::path::Path,
        digest: &str,
        environment: Environment,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<Self> {
        let bytes = read_archive(directory, digest)?;
        Self::decode_archive(&bytes, environment, instrument, mapping, from, to)
    }

    /// Check a trusted digest and the expected request before decoding offline.
    ///
    /// # Errors
    /// Returns an error if the digest, size or request identity fails validation.
    pub fn from_archive(
        bytes: &[u8],
        digest: &str,
        environment: Environment,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            bytes.len() <= MAX_ARCHIVE_BYTES && evidence_digest(bytes) == digest,
            "T-Bank archive digest mismatch"
        );
        Self::decode_archive(bytes, environment, instrument, mapping, from, to)
    }

    fn decode_archive(
        mut rest: &[u8],
        environment: Environment,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<Self> {
        segment(instrument)?;
        let extended = match take_archive_bytes(&mut rest, 8)? {
            b"TBHIST01" => false,
            b"TBHIST02" => true,
            _ => anyhow::bail!("invalid T-Bank archive version"),
        };
        let expected = serde_json::to_vec(&(
            environment,
            instrument,
            mapping.bar_type.to_string(),
            mapping.price_precision,
            mapping.size_precision,
            mapping.volume_multiplier.to_string(),
            from.to_string(),
            to.to_string(),
        ))?;
        anyhow::ensure!(
            take_archive_field(&mut rest, 4096)? == expected,
            "T-Bank archive request mismatch"
        );
        let count = u32::from_le_bytes(take_archive_bytes(&mut rest, 4)?.try_into()?) as usize;
        let windows = archive_windows(mapping, from, to, count, extended)?;
        anyhow::ensure!(
            windows.len() == count,
            "T-Bank archive window count mismatch"
        );
        let mut evidence = Vec::with_capacity(count);
        let mut bars = Vec::new();
        let mut total = 0_usize;
        let period = interval(mapping.minutes()?)?;

        for (start, end) in windows {
            let received_at = UnixNanos::from(u64::from_le_bytes(
                take_archive_bytes(&mut rest, 8)?.try_into()?,
            ));
            anyhow::ensure!(!received_at.is_zero(), "invalid T-Bank receipt clock");
            let body = take_archive_field(&mut rest, 32 * 1024 * 1024)?;
            total = total
                .checked_add(body.len())
                .context("T-Bank archive size overflow")?;
            anyhow::ensure!(
                total <= MAX_HISTORY_BYTES,
                "T-Bank evidence budget exceeded"
            );
            bars.extend(decode(body, mapping, start, end, received_at)?);
            anyhow::ensure!(
                bars.len() <= 1_000_000,
                "T-Bank history bar budget exceeded"
            );
            evidence.push(CandleEvidence {
                environment,
                instrument: instrument.to_owned(),
                interval: period.to_owned(),
                from: start,
                to: end,
                received_at,
                sha256: evidence_digest(body),
                bytes: body.to_vec(),
            });
        }
        anyhow::ensure!(rest.is_empty(), "trailing T-Bank archive bytes");
        ordered(&bars)?;
        Ok(Self { bars, evidence })
    }

    /// Reconstruct bars from retained bytes and verify exact request coverage.
    /// Digests detect corruption; the archive itself must be trusted.
    pub fn replay(
        &self,
        environment: Environment,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<Vec<Bar>> {
        self.replay_with_availability(
            environment,
            instrument,
            mapping,
            from,
            to,
            ReplayAvailability::Observed,
        )
    }

    /// Verify the original receipt clocks before applying a simulated delay to a copy.
    ///
    /// # Errors
    /// Returns an error if evidence is invalid or the simulated timestamp overflows.
    pub fn replay_with_availability(
        &self,
        environment: Environment,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
        availability: ReplayAvailability,
    ) -> anyhow::Result<Vec<Bar>> {
        segment(instrument)?;
        let windows = archive_windows(
            mapping,
            from,
            to,
            self.evidence.len(),
            self.extended_pages(),
        )?;
        let period = interval(mapping.minutes()?)?;
        anyhow::ensure!(
            windows.len() == self.evidence.len(),
            "missing T-Bank history evidence"
        );
        let mut total = 0_usize;
        let mut bars = Vec::new();

        for ((start, end), page) in windows.into_iter().zip(&self.evidence) {
            anyhow::ensure!(
                page.environment == environment
                    && page.instrument == instrument
                    && page.interval == period
                    && page.from == start
                    && page.to == end
                    && page.bytes.len() <= 32 * 1024 * 1024
                    && page.sha256 == evidence_digest(&page.bytes)
                    && !page.received_at.is_zero(),
                "T-Bank evidence identity or digest mismatch"
            );
            total = total
                .checked_add(page.bytes.len())
                .context("T-Bank evidence size overflow")?;
            anyhow::ensure!(
                total <= MAX_HISTORY_BYTES,
                "T-Bank evidence budget exceeded"
            );
            bars.extend(decode(&page.bytes, mapping, start, end, page.received_at)?);
            anyhow::ensure!(
                bars.len() <= 1_000_000,
                "T-Bank history bar budget exceeded"
            );
        }
        ordered(&bars)?;
        anyhow::ensure!(
            bars == self.bars,
            "T-Bank normalized history differs from evidence"
        );
        availability.apply(&mut bars)?;
        Ok(bars)
    }
}

#[derive(Clone, Debug)]
pub struct TBankClient {
    pub(crate) book_diagnostics: Option<crate::grpc::BookDiagnostics>,
    pub(crate) cash_preview_value_limit: Option<i128>,
    pub(crate) snapshot_terms: Option<std::sync::Arc<TermsBook>>,
    pub(crate) max_book_age_ns: Option<NonZeroU64>,
    pub(crate) initial_quote_max_age_ns: Option<NonZeroU64>,
    pub(crate) direct_lookups: bool,
    http: HttpClient,
    iss: Arc<tokio::sync::OnceCell<MoexIssClient>>,
    environment: Environment,
    token: SecretString,
    timeout_secs: u64,
    market_pacer: crate::common::RequestPacer,
    pub(crate) book_retry_pacer: crate::common::RequestPacer,
    reference_pacer: crate::common::RequestPacer,
    execution_pacer: crate::common::RequestPacer,
}

#[derive(Deserialize, serde::Serialize)]
pub(crate) struct Quotation {
    #[serde(default)]
    units: Option<Value>,
    #[serde(default)]
    nano: i32,
}

pub(crate) fn integer(value: &Value) -> anyhow::Result<i64> {
    match value {
        Value::String(s) => Ok(s.parse()?),
        Value::Number(n) => n.as_i64().context("invalid protobuf int64"),
        _ => anyhow::bail!("invalid protobuf int64"),
    }
}

impl Quotation {
    pub(crate) fn decimal(&self) -> anyhow::Result<Decimal> {
        let units = self.units.as_ref().map(integer).transpose()?.unwrap_or(0);
        anyhow::ensure!(
            (-999_999_999..=999_999_999).contains(&self.nano),
            "invalid quotation nano"
        );
        anyhow::ensure!(
            units == 0 || self.nano == 0 || (units > 0) == (self.nano > 0),
            "mixed-sign quotation"
        );
        Ok(Decimal::from_i128_with_scale(
            i128::from(units) * 1_000_000_000 + i128::from(self.nano),
            9,
        ))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Candle {
    candle_source: Option<String>,
    open: Quotation,
    high: Quotation,
    low: Quotation,
    close: Quotation,
    volume: Value,
    time: Timestamp,
    #[serde(default)]
    is_complete: bool,
}

#[derive(Deserialize)]
struct Response {
    candles: Vec<Candle>,
}

// Keep the REST history and gRPC subscription codes paired. Every live
// interval must also be recoverable from exchange-only candle history.
pub(crate) fn candle_intervals(minutes: usize) -> anyhow::Result<(&'static str, i32)> {
    match minutes {
        1 => Ok(("CANDLE_INTERVAL_1_MIN", 1)),
        2 => Ok(("CANDLE_INTERVAL_2_MIN", 6)),
        3 => Ok(("CANDLE_INTERVAL_3_MIN", 7)),
        5 => Ok(("CANDLE_INTERVAL_5_MIN", 2)),
        10 => Ok(("CANDLE_INTERVAL_10_MIN", 8)),
        15 => Ok(("CANDLE_INTERVAL_15_MIN", 3)),
        30 => Ok(("CANDLE_INTERVAL_30_MIN", 9)),
        60 => Ok(("CANDLE_INTERVAL_HOUR", 4)),
        120 => Ok(("CANDLE_INTERVAL_2_HOUR", 10)),
        240 => Ok(("CANDLE_INTERVAL_4_HOUR", 11)),
        _ => anyhow::bail!("unsupported T-Bank interval"),
    }
}

pub(crate) fn interval(minutes: usize) -> anyhow::Result<&'static str> {
    Ok(candle_intervals(minutes)?.0)
}

fn decode(
    body: &[u8],
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
    received: UnixNanos,
) -> anyhow::Result<Vec<Bar>> {
    // Portable archives remain a record of what was known at receipt time.
    Ok(decode_page(body, mapping, from, to, received)?.bars)
}

struct DecodedPage {
    bars: Vec<Bar>,
    pending: Vec<UnixNanos>,
}

impl DecodedPage {
    // A just-closed minute may still be absent from REST even when it
    // has already been published on the exchange stream. Empty trading
    // intervals remain valid after the bounded publication grace period.
    fn awaiting_close(
        &self,
        from: Timestamp,
        to: Timestamp,
        received: UnixNanos,
        minutes: usize,
    ) -> bool {
        const MINUTE: i128 = 60_000_000_000;
        let close = to.as_nanosecond().div_euclid(MINUTE) * MINUTE;
        let age = i128::from(received.as_u64()) - close;
        let previous = self.bars.last().map_or(from.as_nanosecond(), |bar| {
            i128::from(bar.ts_event.as_u64())
        });
        (0..14_000_000_000).contains(&age) && close - previous >= minutes as i128 * MINUTE
    }

    fn verify_followup(&self, prior: &Self) -> anyhow::Result<()> {
        let find = |close| {
            self.bars
                .binary_search_by_key(&close, |bar| bar.ts_event)
                .ok()
                .map(|index| &self.bars[index])
        };
        anyhow::ensure!(
            prior.pending.iter().all(|close| {
                find(*close).is_some() || self.pending.binary_search(close).is_ok()
            }),
            "pending T-Bank candle disappeared"
        );
        anyhow::ensure!(
            prior.bars.iter().all(
                |bar| find(bar.ts_event).is_some_and(|next| crate::common::same_bar(bar, next))
            ),
            "confirmed T-Bank candle changed during retry"
        );
        Ok(())
    }
}

fn decode_page(
    body: &[u8],
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
    received: UnixNanos,
) -> anyhow::Result<DecodedPage> {
    decode_candles(body, mapping, from, to, received, None)
}

fn decode_candles(
    body: &[u8],
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
    received: UnixNanos,
    terms: Option<&[DatedCandleWindow]>,
) -> anyhow::Result<DecodedPage> {
    let mut pending = Vec::new();
    let mut out = Vec::new();
    let minutes = mapping.minutes()?;
    let period_ns = i128::try_from(minutes)? * 60_000_000_000;
    let mut previous: Option<Timestamp> = None;

    let dfa = mapping.bar_type.instrument_id().venue.as_str() == crate::catalog::dfa::DFA_ROUTE;

    for candle in serde_json::from_slice::<Response>(body)?.candles {
        // Older filtered archives can omit the source. The unfiltered DFA
        // endpoint also returns unspecified prices and needs explicit proof.
        anyhow::ensure!(
            match candle.candle_source.as_deref() {
                Some("CANDLE_SOURCE_EXCHANGE") => true,
                None => !dfa,
                Some(_) => false,
            },
            "expected T-Bank exchange candle source"
        );
        // Check the source sequence before provisional or clipped rows disappear.
        if let Some(start) = previous {
            anyhow::ensure!(candle.time > start, "duplicate/out-of-order T-Bank rows");
            anyhow::ensure!(
                candle.time.as_nanosecond() - start.as_nanosecond() >= period_ns,
                "overlapping T-Bank candles"
            );
        }
        previous = Some(candle.time);
        if candle.time < from {
            continue;
        }
        let end = Timestamp::from_nanosecond(candle.time.as_nanosecond() + period_ns)?;

        if end > to || end.as_nanosecond() > i128::from(received.as_u64()) {
            continue;
        }

        if !candle.is_complete {
            pending.push(nautilus_core::datetime::try_datetime_to_unix_nanos(end)?);
            continue;
        }
        let lots = integer(&candle.volume)?;
        anyhow::ensure!(lots >= 0, "negative candle volume");
        // A recovery page can span several lot and tick regimes. Select
        // using the exchange open, even when a close is a revision boundary.
        let window = terms
            .map(|windows| {
                let index = windows.partition_point(|w| w.to <= candle.time);
                windows
                    .get(index)
                    .filter(|w| w.from <= candle.time && end <= w.to)
                    .context("repair candle outside dated terms")
            })
            .transpose()?;
        let mapping = window.map_or(mapping, |w| w.mapping);
        let bar = mapping.convert(
            [
                candle.open.decimal()?,
                candle.high.decimal()?,
                candle.low.decimal()?,
                candle.close.decimal()?,
            ],
            Decimal::from(lots),
            end,
            received,
        )?;
        anyhow::ensure!(
            window.is_none_or(|w| w.on_price_grid(&bar)),
            "historical T-Bank price is off published tick grid"
        );
        out.push(bar);
    }
    ordered(&out)?;
    Ok(DecodedPage { bars: out, pending })
}

// Window boundaries must align with the bar interval; otherwise a candle
// spanning two requests could be silently omitted by the containment filter.
fn history_windows(
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
    max_requests: usize,
) -> anyhow::Result<Vec<(Timestamp, Timestamp)>> {
    // A 30-day hourly page contains at most 720 closed bars, the same
    // bound as a half-day minute page. Never widen stream repair windows.
    let span = if mapping.minutes()? == 60 {
        HOURLY_PAGE_NS
    } else {
        HALF_DAY_NS
    };
    partition_history(mapping, from, to, max_requests, Timestamp::UNIX_EPOCH, span)
}

fn archive_windows(
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
    count: usize,
    extended: bool,
) -> anyhow::Result<Vec<(Timestamp, Timestamp)>> {
    if extended {
        anyhow::ensure!(
            mapping.minutes()? == 60 && to.as_nanosecond() - from.as_nanosecond() > HALF_DAY_NS,
            "invalid extended T-Bank hourly archive"
        );
        history_windows(mapping, from, to, count)
    } else {
        history_windows_on_grid(mapping, from, to, count, Timestamp::UNIX_EPOCH)
    }
}

fn history_windows_on_grid(
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
    max_requests: usize,
    origin: Timestamp,
) -> anyhow::Result<Vec<(Timestamp, Timestamp)>> {
    partition_history(mapping, from, to, max_requests, origin, HALF_DAY_NS)
}

fn partition_history(
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
    max_requests: usize,
    origin: Timestamp,
    span_ns: i128,
) -> anyhow::Result<Vec<(Timestamp, Timestamp)>> {
    let minutes = mapping.minutes()?;
    interval(minutes)?;
    anyhow::ensure!(
        mapping.volume_multiplier.fract().is_zero(),
        "lot size must be integral"
    );
    anyhow::ensure!(
        from < to && (1..=1000).contains(&max_requests),
        "invalid T-Bank history range or budget"
    );
    let step = i128::try_from(minutes)? * 60_000_000_000;
    let span = span_ns / step * step;
    let mut cursor = from.as_nanosecond();
    let end = to.as_nanosecond();
    let mut windows = Vec::new();

    while cursor < end {
        anyhow::ensure!(
            windows.len() < max_requests,
            "T-Bank history request budget exhausted"
        );
        // Keep each interior cut on the same grid as the source candles.
        // Preserve the requested outer bounds even for partial intervals.
        let next = if end - cursor <= span {
            end
        } else {
            let boundary = cursor + span;
            boundary - (boundary - origin.as_nanosecond()).rem_euclid(step)
        };
        anyhow::ensure!(next > cursor, "invalid T-Bank history partition");
        windows.push((
            Timestamp::from_nanosecond(cursor)?,
            Timestamp::from_nanosecond(next)?,
        ));
        cursor = next;
    }
    Ok(windows)
}

/// Validate request budget and candle alignment before task admission.
pub(crate) fn validate_history_range(
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
    max_requests: usize,
) -> anyhow::Result<()> {
    history_windows(mapping, from, to, max_requests).map(|_| ())
}

/// A half-open historical request segment with a single published lot/tick
/// specification. This plan is resolved at candle start, never using a
/// publication made later than the corresponding candle.
#[derive(Clone, Debug)]
pub struct DatedCandleWindow {
    pub from: Timestamp,
    pub to: Timestamp,
    pub mapping: BarMapping,
    pub terms_id: String,
    pub source_sha256: String,
    pub price_increment: Decimal,
}

impl DatedCandleWindow {
    pub(crate) fn live(
        mapping: BarMapping,
        book: &TermsBook,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<Self> {
        // The exchange start defines the grid for non-epoch-aligned bars.
        dated_windows_on_grid(mapping, book, from, to, 1, from)?
            .pop()
            .context("missing live candle terms")
    }

    pub(crate) fn on_price_grid(&self, bar: &Bar) -> bool {
        [bar.open, bar.high, bar.low, bar.close]
            .into_iter()
            .all(|price| {
                price.as_decimal().checked_rem(self.price_increment) == Some(Decimal::ZERO)
            })
    }
}

/// Resolve historical lot sizes and tick precision before issuing any network
/// requests. A terms change inside a candle is rejected rather than silently
/// normalizing the entire candle using the wrong specification.
///
/// # Errors
/// Returns an error if it encounters missing/ambiguous terms, off-grid changes and exhausted
/// budgets.
pub fn dated_history_windows(
    mapping: BarMapping,
    book: &TermsBook,
    from: Timestamp,
    to: Timestamp,
    max_requests: usize,
) -> anyhow::Result<Vec<DatedCandleWindow>> {
    dated_windows_on_grid(mapping, book, from, to, max_requests, Timestamp::UNIX_EPOCH)
}

fn dated_windows_on_grid(
    mapping: BarMapping,
    book: &TermsBook,
    from: Timestamp,
    to: Timestamp,
    max_requests: usize,
    origin: Timestamp,
) -> anyhow::Result<Vec<DatedCandleWindow>> {
    history_windows_on_grid(mapping, from, to, max_requests, origin)?;
    let segments = dated_segments_on_grid(mapping, book, from, to, origin)?;
    let mut result = Vec::new();

    for segment in segments {
        let budget = max_requests
            .checked_sub(result.len())
            .context("dated history budget exhausted")?;

        for (start, end) in
            history_windows_on_grid(segment.mapping, segment.from, segment.to, budget, origin)?
        {
            result.push(DatedCandleWindow {
                from: start,
                to: end,
                ..segment.clone()
            });
        }
    }
    Ok(result)
}

// Keep economic boundaries independent of the broker page size. Callers
// validate the transport window and request budget before resolving terms.
pub(crate) fn dated_segments_on_grid(
    mapping: BarMapping,
    book: &TermsBook,
    from: Timestamp,
    to: Timestamp,
    origin: Timestamp,
) -> anyhow::Result<Vec<DatedCandleWindow>> {
    use nautilus_core::datetime::try_datetime_to_unix_nanos;
    use nautilus_model::types::{Price, Quantity};
    let instrument = mapping.bar_type.instrument_id();
    let start = try_datetime_to_unix_nanos(from)?;
    let end = try_datetime_to_unix_nanos(to)?;
    let step = i128::try_from(mapping.minutes()?)? * 60_000_000_000;
    let mut boundaries = vec![start, end];

    for terms in book.publications(instrument) {
        for clock in [
            Some(terms.effective_from),
            terms.effective_to,
            Some(terms.available_at),
        ]
        .into_iter()
        .flatten()
        {
            if start < clock && clock < end {
                boundaries.push(clock);
            }
        }
    }
    boundaries.sort_unstable();
    boundaries.dedup();
    let mut segments: Vec<DatedCandleWindow> = Vec::new();

    for pair in boundaries.windows(2) {
        let terms = book.resolve(instrument, pair[0], pair[0])?;
        let money = terms.money;
        anyhow::ensure!(
            money.lot_size.fract().is_zero(),
            "dated T-Bank lot size must be integral"
        );
        let mut dated = mapping;
        dated.volume_multiplier = money.lot_size;
        // Use the caller's fixed native precision as a compatibility floor,
        // increasing it only when a published tick or quantity step requires it.
        dated.price_precision = dated
            .price_precision
            .max(u8::try_from(money.price_increment.normalize().scale())?);
        dated.size_precision = dated
            .size_precision
            .max(u8::try_from(money.quantity_increment.normalize().scale())?);
        anyhow::ensure!(
            Price::from_decimal_dp(money.price_increment, dated.price_precision)?.as_decimal()
                == money.price_increment
                && Quantity::from_decimal_dp(money.quantity_increment, dated.size_precision)?
                    .as_decimal()
                    == money.quantity_increment,
            "dated T-Bank increments cannot be represented"
        );
        let segment_from = Timestamp::from_nanosecond(i128::from(pair[0].as_u64()))?;
        let segment_to = Timestamp::from_nanosecond(i128::from(pair[1].as_u64()))?;

        if let Some(prior) = segments.last_mut() {
            if prior.terms_id == terms.id {
                prior.to = segment_to;
                continue;
            }
            anyhow::ensure!(
                (segment_from.as_nanosecond() - origin.as_nanosecond()).rem_euclid(step) == 0,
                "dated terms change inside a candle"
            );
        }
        segments.push(DatedCandleWindow {
            from: segment_from,
            to: segment_to,
            mapping: dated,
            terms_id: terms.id.clone(),
            source_sha256: terms.source_sha256.clone(),
            price_increment: money.price_increment,
        });
    }
    Ok(segments)
}

/// Original official trading schedule publication. This is a prospective
/// observation, not proof of historical sessions or instrument availability.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TradingScheduleEvidence {
    pub environment: Environment,
    pub exchange: String,
    pub from: Timestamp,
    pub to: Timestamp,
    pub received_at: UnixNanos,
    pub sha256: String,
    pub bytes: Vec<u8>,
}

#[derive(Deserialize)]
struct ScheduleResponse {
    exchanges: Vec<ScheduleExchange>,
}

#[derive(Deserialize)]
struct ScheduleExchange {
    exchange: String,
    days: Vec<ScheduleDay>,
}

/// Retain interval types verbatim. Exchange-level sessions cannot be mapped
/// to candle coverage until their types and board semantics are verified.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleDay {
    pub date: Timestamp,
    pub is_trading_day: bool,
    #[serde(default)]
    pub intervals: Vec<ScheduleInterval>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ScheduleInterval {
    #[serde(rename = "type")]
    pub kind: String,
    pub interval: ScheduleTimes,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleTimes {
    pub start_ts: Timestamp,
    pub end_ts: Timestamp,
}

const SCHEDULE_DAY_NS: i128 = 86_400_000_000_000;
const MAX_SCHEDULE_ARCHIVE_BYTES: usize = 40 * 1024 * 1024;

impl TradingScheduleEvidence {
    /// Encode the request, receipt time and original broker response for offline replay.
    /// Keep the returned archive SHA-256 separately from the bytes.
    ///
    /// # Errors
    /// Returns an error if the source cannot be verified or the archive exceeds its size limit.
    pub fn to_archive(&self) -> anyhow::Result<(String, Vec<u8>)> {
        self.days()?;
        let bytes = serde_json::to_vec(self)?;
        anyhow::ensure!(
            bytes.len() <= MAX_SCHEDULE_ARCHIVE_BYTES,
            "schedule archive exceeds budget"
        );
        Ok((evidence_digest(&bytes), bytes))
    }

    /// Verify a retained publication against a trusted digest and the complete request.
    ///
    /// # Errors
    /// Returns an error if the archive is corrupt, malformed or from another request.
    pub fn from_archive(
        bytes: &[u8],
        digest: &str,
        environment: Environment,
        exchange: &str,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<Self> {
        let evidence = Self::decode_archive(bytes, digest, environment, exchange)?;
        anyhow::ensure!(
            evidence.from == from && evidence.to == to,
            "schedule archive request window mismatch"
        );
        Ok(evidence)
    }

    fn decode_archive(
        bytes: &[u8],
        digest: &str,
        environment: Environment,
        exchange: &str,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            bytes.len() <= MAX_SCHEDULE_ARCHIVE_BYTES && evidence_digest(bytes) == digest,
            "schedule archive digest mismatch"
        );
        let evidence: Self = serde_json::from_slice(bytes)?;
        anyhow::ensure!(
            evidence.environment == environment && evidence.exchange.eq_ignore_ascii_case(exchange),
            "schedule archive scope mismatch"
        );
        evidence.days()?;
        Ok(evidence)
    }

    /// Persist a prospective publication with its request and receipt identity.
    /// The returned digest must be retained independently; this does not prove
    /// that scheduled sessions actually occurred.
    #[cfg(unix)]
    pub fn persist(&self, directory: &std::path::Path) -> anyhow::Result<String> {
        use std::{
            fs,
            io::Write,
            os::unix::fs::OpenOptionsExt,
            sync::atomic::{AtomicU64, Ordering},
        };
        static NONCE: AtomicU64 = AtomicU64::new(0);
        let (digest, bytes) = self.to_archive()?;
        let dir = fs::File::open(directory)?;
        anyhow::ensure!(
            dir.metadata()?.is_dir(),
            "schedule archive destination is not a directory"
        );
        let target = directory.join(format!("{digest}.tbschedule"));
        let (temporary, mut file) = (0..128)
            .find_map(|_| {
                let path = directory.join(format!(
                    ".tbschedule-{}-{}.tmp",
                    std::process::id(),
                    NONCE.fetch_add(1, Ordering::Relaxed)
                ));

                match fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&path)
                {
                    Ok(file) => Some(Ok((path, file))),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
                    Err(e) => Some(Err(e)),
                }
            })
            .context("schedule archive temporary filename exhausted")??;
        let result = (|| -> anyhow::Result<()> {
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);

            match fs::hard_link(&temporary, &target) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    let retained =
                        Self::load(directory, &digest, self.environment, &self.exchange)?;
                    anyhow::ensure!(
                        serde_json::to_vec(&retained)? == bytes,
                        "existing schedule archive differs"
                    );
                    fs::File::open(&target)?.sync_all()?;
                }
                Err(e) => return Err(e.into()),
            }
            dir.sync_all()?;
            Ok(())
        })();
        let cleanup = fs::remove_file(&temporary);
        result?;
        cleanup?;
        dir.sync_all()?;
        Ok(digest)
    }

    /// Read a retained publication and verify its full envelope commitment.
    #[cfg(unix)]
    pub fn load(
        directory: &std::path::Path,
        digest: &str,
        environment: Environment,
        exchange: &str,
    ) -> anyhow::Result<Self> {
        use std::{fs, io::Read};
        let limit = u64::try_from(MAX_SCHEDULE_ARCHIVE_BYTES)?;
        segment(exchange)?;
        anyhow::ensure!(
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid schedule archive digest"
        );
        let path = directory.join(format!("{digest}.tbschedule"));
        let meta = fs::symlink_metadata(&path)?;
        anyhow::ensure!(
            meta.file_type().is_file() && meta.len() <= limit,
            "invalid schedule archive file"
        );
        let mut bytes = Vec::new();
        fs::File::open(path)?
            .take(limit + 1)
            .read_to_end(&mut bytes)?;
        Self::decode_archive(&bytes, digest, environment, exchange)
    }

    /// Decode the selected exchange without inventing absent interval types.
    /// Original bytes retain legacy start/end fields even if intervals are absent.
    pub fn days(&self) -> anyhow::Result<Vec<ScheduleDay>> {
        segment(&self.exchange)?;
        anyhow::ensure!(
            self.from < self.to
                && !self.received_at.is_zero()
                && self.bytes.len() <= 8 * 1024 * 1024
                && evidence_digest(&self.bytes) == self.sha256,
            "invalid T-Bank schedule evidence"
        );
        let response: ScheduleResponse = serde_json::from_slice(&self.bytes)?;
        anyhow::ensure!(
            response.exchanges.len() == 1,
            "unexpected T-Bank schedule exchange inventory"
        );
        let exchange = response
            .exchanges
            .into_iter()
            .next()
            .context("missing schedule exchange")?;
        anyhow::ensure!(
            exchange.exchange == self.exchange && exchange.days.len() <= 8,
            "T-Bank schedule identity or day budget mismatch"
        );
        anyhow::ensure!(
            exchange
                .days
                .windows(2)
                .all(|pair| pair[0].date < pair[1].date),
            "duplicate or unordered T-Bank schedule days"
        );

        // A schedule labels whole UTC dates, including the end date even for
        // midnight requests. Phase timestamps may cross midnight.
        let dates = self.from.as_nanosecond().div_euclid(SCHEDULE_DAY_NS)
            ..=self.to.as_nanosecond().div_euclid(SCHEDULE_DAY_NS);
        for day in &exchange.days {
            let label = day.date.as_nanosecond();
            anyhow::ensure!(
                label.rem_euclid(SCHEDULE_DAY_NS) == 0
                    && dates.contains(&label.div_euclid(SCHEDULE_DAY_NS)),
                "T-Bank schedule day outside requested UTC dates or not midnight"
            );
            anyhow::ensure!(
                day.intervals.len() <= 128,
                "T-Bank schedule interval budget exceeded"
            );

            for interval in &day.intervals {
                anyhow::ensure!(
                    !interval.kind.is_empty()
                        && interval.kind.len() <= 128
                        && interval.interval.start_ts < interval.interval.end_ts,
                    "invalid T-Bank schedule interval"
                );
            }
        }
        Ok(exchange.days)
    }
}

#[derive(Debug)]
pub(crate) struct TBankHttpStatus(pub u16, pub Option<BusinessError>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BusinessError {
    MarginDisabled,
    ReportPending,
}

fn business_error(service: &str, method: &str, status: u16, bytes: &[u8]) -> Option<BusinessError> {
    if status != 400 || bytes.len() > 4096 {
        return None;
    }
    let response: Value = serde_json::from_slice(bytes).ok()?;
    if response["code"] != 3 {
        return None;
    }

    match (service, method, response["description"].as_str()?) {
        ("UsersService", "GetMarginAttributes", "30051") => Some(BusinessError::MarginDisabled),
        ("OperationsService", "GetBrokerReport", "30058") => Some(BusinessError::ReportPending),
        _ => None,
    }
}

impl Display for TBankHttpStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "T-Bank HTTP {}", self.0)
    }
}

impl std::error::Error for TBankHttpStatus {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RequestClass {
    Market,
    Reference,
    Execution,
}

#[derive(Clone, Copy)]
pub(crate) enum OrderRequest {
    Submit,
    Cancel,
    Replace,
}

/// One execution pacing interval, consumed by a single durable mutation.
/// Reserve before claiming a command so rate-limit waits stay cancellable.
#[derive(Debug)]
pub(crate) struct OrderSlot {
    permit: crate::common::RequestPermit,
}

impl OrderSlot {
    pub(crate) fn verify(&self, client: &TBankClient) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.permit.belongs_to(&client.execution_pacer),
            "foreign order pacing slot"
        );
        Ok(())
    }

    /// Routes a durable order intent. Production mutations are separate from the generic REST client.
    pub(crate) async fn apply(
        self,
        client: &TBankClient,
        operation: OrderRequest,
        body: Value,
    ) -> anyhow::Result<Value> {
        self.verify(client)?;
        let (service, method) = match (client.environment, operation) {
            (Environment::Sandbox, OrderRequest::Submit) => ("SandboxService", "PostSandboxOrder"),
            (Environment::Sandbox, OrderRequest::Cancel) => {
                ("SandboxService", "CancelSandboxOrder")
            }
            (Environment::Sandbox, OrderRequest::Replace) => {
                ("SandboxService", "ReplaceSandboxOrder")
            }
            (Environment::Production, OrderRequest::Submit) => ("OrdersService", "PostOrder"),
            (Environment::Production, OrderRequest::Cancel) => ("OrdersService", "CancelOrder"),
            (Environment::Production, OrderRequest::Replace) => ("OrdersService", "ReplaceOrder"),
        };
        // Start the interval after journaling. Never hold the gate while
        // awaiting the broker response or recovering an ambiguous send.
        self.permit.start();
        let response = client
            .post_bytes_with_limit(service, method, &body, MAX_RESPONSE_BYTES, true)
            .await?;
        decode_execution_response(method, &body, &response)
    }
}

// Fail closed: only explicitly known read-only methods may be retried.
// REST uses POST for both reads and mutations.
fn request_policy(service: &str, method: &str) -> (RequestClass, bool) {
    match (service, method) {
        (
            "MarketDataService",
            "GetCandles" | "GetClosePrices" | "GetOrderBook" | "GetLastPrices" | "GetLastTrades"
            | "GetTradingStatus" | "GetTradingStatuses",
        ) => (RequestClass::Market, true),
        (
            "InstrumentsService",
            "TradingSchedules"
            | "GetInstrumentBy"
            | "StructuredNoteBy"
            | "ShareBy"
            | "BondBy"
            | "EtfBy"
            | "FutureBy"
            | "GetFuturesMargin"
            | "CurrencyBy"
            | "OptionBy"
            | "GetBondEvents"
            | "GetAccruedInterests",
        ) => (RequestClass::Reference, true),
        ("InstrumentsService", method)
            if InstrumentKind::ALL
                .iter()
                .any(|kind| kind.method() == method) =>
        {
            (RequestClass::Reference, true)
        }
        // Reconciliation is read-only even though Invest REST uses POST.
        // Keep mutations excluded; an unknown method is never retried.
        (
            "SandboxService",
            "GetSandboxOrderState"
            | "GetSandboxOrders"
            | "GetSandboxOperationsByCursor"
            | "GetSandboxPortfolio"
            | "GetSandboxPositions"
            | "GetSandboxWithdrawLimits"
            | "GetSandboxAccounts"
            | "GetSandboxStopOrders"
            | "GetSandboxOrderPrice"
            | "GetSandboxMaxLots",
        ) => (RequestClass::Execution, true),
        ("UsersService", "GetAccounts" | "GetMarginAttributes")
        | (
            "OperationsService",
            "GetPositions"
            | "GetPortfolio"
            | "GetWithdrawLimits"
            | "GetOperationsByCursor"
            | "GetBrokerReport",
        )
        | ("OrdersService", "GetOrders" | "GetOrderState" | "GetMaxLots" | "GetOrderPrice")
        | ("StopOrdersService", "GetStopOrders") => (RequestClass::Execution, true),
        ("MarketDataService", _) => (RequestClass::Market, false),
        ("InstrumentsService", _) => (RequestClass::Reference, false),
        _ => (RequestClass::Execution, false),
    }
}

#[derive(Debug)]
pub(crate) struct CatalogTransportInterrupted;

impl Display for CatalogTransportInterrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("T-Bank transport failure")
    }
}

impl std::error::Error for CatalogTransportInterrupted {}

async fn load_full_catalog<F>(mut fetch: impl FnMut() -> F) -> anyhow::Result<Value>
where
    F: Future<Output = anyhow::Result<Value>>,
{
    match Box::pin(fetch()).await {
        Err(e) if e.is::<CatalogTransportInterrupted>() => {
            // A partial universe cannot be recovered through individual ticker lookups.
            tokio::time::sleep(std::time::Duration::from_secs(4)).await;
            Box::pin(fetch()).await
        }
        result => result,
    }
}

#[derive(Debug)]
struct CandleTransportInterrupted;

impl Display for CandleTransportInterrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("T-Bank transport failure")
    }
}

impl std::error::Error for CandleTransportInterrupted {}

#[derive(Default)]
struct CandlePages<'a> {
    terms: Option<&'a [DatedCandleWindow]>,
    retry_available: bool,
}

impl<'a> CandlePages<'a> {
    fn repair(terms: Option<&'a [DatedCandleWindow]>) -> Self {
        Self {
            terms,
            retry_available: true,
        }
    }

    // One reserve read per gap, shared across pages and close confirmations.
    async fn read<F>(&mut self, mut fetch: impl FnMut() -> F) -> anyhow::Result<CandleEvidence>
    where
        F: Future<Output = anyhow::Result<CandleEvidence>>,
    {
        match Box::pin(fetch()).await {
            Err(e) if self.retry_available && e.is::<CandleTransportInterrupted>() => {
                self.retry_available = false;
                tokio::time::sleep(std::time::Duration::from_secs(4)).await;
                Box::pin(fetch()).await
            }
            result => result,
        }
    }
}

// A dropped discovery read may be repeated once. Never repeat an order
// intent or an unknown operation, including on an ambiguous timeout.
fn retry_read_transport(
    service: &str,
    method: &str,
    order_intent: bool,
    retries: u32,
    error: &HttpClientError,
) -> bool {
    let (class, read_only) = request_policy(service, method);
    !order_intent
        && read_only
        && retries == 0
        && (class == RequestClass::Reference
            || matches!(
                method,
                "GetCandles"
                    | "GetOrderPrice"
                    | "GetSandboxOrderPrice"
                    | "GetMaxLots"
                    | "GetSandboxMaxLots"
            ))
        && matches!(
            error,
            HttpClientError::TransportError(_) | HttpClientError::TimeoutError(_)
        )
}

// Check only account-bearing records. A counterparty or transfer destination
// nested inside an operation does not identify the account being reconciled.
pub(crate) fn verify_response_account(account: &str, response: &Value) -> anyhow::Result<()> {
    let agrees = |row: &Value| {
        ["accountId", "brokerAccountId"]
            .iter()
            .all(|field| row.get(*field).is_none_or(|value| value == account))
    };
    anyhow::ensure!(
        !account.trim().is_empty() && agrees(response),
        "broker response differs from requested account"
    );

    for name in [
        "orders",
        "stopOrders",
        "items",
        "positions",
        "virtualPositions",
        "securities",
        "futures",
        "options",
        "money",
        "blocked",
        "blockedGuarantee",
        "brokerReport",
        "stages",
        "trades",
    ] {
        if let Some(rows) = response.get(name).and_then(Value::as_array) {
            for row in rows {
                anyhow::ensure!(agrees(row), "broker inventory contains another account");

                for trades in [row.get("stages"), row.pointer("/tradesInfo/trades")]
                    .into_iter()
                    .flatten()
                {
                    if let Some(trades) = trades.as_array() {
                        anyhow::ensure!(
                            trades.iter().all(agrees),
                            "trade belongs to another account"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

fn decode_execution_response(method: &str, body: &Value, bytes: &[u8]) -> anyhow::Result<Value> {
    let response = decode_response(method, bytes)?;

    if matches!(method, "GetOrderState" | "GetSandboxOrderState") {
        verify_order_read(body, &response)?;
    } else if let Some(account) = body.get("accountId") {
        verify_response_account(
            account.as_str().context("missing broker account")?,
            &response,
        )?;
    }
    Ok(response)
}

// The same account may be accessed by several clients. Bind a successful
// read to the exact key sent, including exchange-key lookups after replacement.
fn verify_order_read(query: &Value, response: &Value) -> anyhow::Result<()> {
    let account = query["accountId"]
        .as_str()
        .context("missing order account")?;
    let key = query["orderId"].as_str().context("missing order key")?;
    let field = match query["orderIdType"].as_str() {
        Some("ORDER_ID_TYPE_REQUEST") => "orderRequestId",
        Some("ORDER_ID_TYPE_EXCHANGE") => "orderId",
        _ => anyhow::bail!("unknown order lookup type"),
    };
    verify_response_account(account, response)?;
    anyhow::ensure!(
        !key.trim().is_empty() && response[field] == key,
        "T-Bank order response differs from requested key"
    );
    Ok(())
}

// Validate names before conversion to Value discards repeated keys. Leave
// numeric decoding to serde_json with the workspace's arbitrary precision.
struct UniqueFields;

impl<'de> Deserialize<'de> for UniqueFields {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        decoder.deserialize_any(Self)
    }
}

impl<'de> serde::de::Visitor<'de> for UniqueFields {
    type Value = Self;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("JSON with unique object fields")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        use serde::de::Error;

        let mut keys = std::collections::HashSet::new();

        while let Some(key) = map.next_key::<String>()? {
            if !keys.insert(key) {
                return Err(A::Error::custom("duplicate broker field"));
            }
            map.next_value::<Self>()?;
        }
        Ok(self)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self, A::Error> {
        while seq.next_element::<Self>()?.is_some() {}
        Ok(self)
    }

    fn visit_unit<E>(self) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_str<E>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }
}

fn check_broker_fields(bytes: &[u8]) -> anyhow::Result<()> {
    serde_json::from_slice::<UniqueFields>(bytes)
        .map(|_| ())
        .map_err(|_| anyhow::anyhow!("invalid or ambiguous T-Bank response JSON"))
}

// These REST reads provide negative evidence for execution admission.
// Check the wire envelope before converting to Value, which would otherwise
// keep only the last occurrence of a repeated field.
struct InventoryFields {
    required: &'static [&'static str],
    optional_objects: &'static [&'static str],
}

impl<'de> serde::de::Visitor<'de> for InventoryFields {
    type Value = Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a complete T-Bank inventory response")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        use serde::de::Error;

        let mut fields = serde_json::Map::new();

        while let Some(key) = map.next_key::<String>()? {
            let optional = self.optional_objects.contains(&key.as_str());
            if fields.contains_key(&key) || (!optional && !self.required.contains(&key.as_str())) {
                return Err(A::Error::custom("unexpected inventory field"));
            }
            let value: Value = map.next_value()?;
            let valid = match key.as_str() {
                "limitsLoadingInProgress" | "hasNext" => value.is_boolean(),
                "accountId" => value.as_str().is_some_and(|id| !id.is_empty()),
                _ if optional => value.is_object(),
                "nextCursor" => value.is_string(),
                _ => value.is_array(),
            };

            if !valid {
                return Err(A::Error::custom("invalid inventory field"));
            }
            fields.insert(key, value);
        }

        if self.required.iter().any(|key| !fields.contains_key(*key)) {
            return Err(A::Error::custom("incomplete inventory"));
        }
        Ok(Value::Object(fields))
    }
}

fn decode_response(method: &str, bytes: &[u8]) -> anyhow::Result<Value> {
    check_broker_fields(bytes)?;
    let required: &[&str] = match method {
        "GetPositions" | "GetSandboxPositions" => &[
            "accountId",
            "limitsLoadingInProgress",
            "money",
            "blocked",
            "securities",
            "futures",
            "options",
        ],
        "GetPortfolio" | "GetSandboxPortfolio" => &["accountId", "positions", "virtualPositions"],
        "GetOrders" | "GetSandboxOrders" => &["orders"],
        "GetStopOrders" | "GetSandboxStopOrders" => &["stopOrders"],
        "GetWithdrawLimits" | "GetSandboxWithdrawLimits" => {
            &["money", "blocked", "blockedGuarantee"]
        }
        "GetOperationsByCursor" | "GetSandboxOperationsByCursor" => {
            &["items", "hasNext", "nextCursor"]
        }
        _ => {
            return serde_json::from_slice(bytes)
                .map_err(|_| anyhow::anyhow!("invalid T-Bank response JSON"));
        }
    };
    // Yield and variation margin availability differs between accounts.
    let optional_objects: &[&str] = match method {
        "GetPortfolio" | "GetSandboxPortfolio" => &[
            "totalAmountShares",
            "totalAmountBonds",
            "totalAmountEtf",
            "totalAmountCurrencies",
            "totalAmountFutures",
            "totalAmountOptions",
            "totalAmountSp",
            "totalAmountPortfolio",
            "expectedYield",
            "dailyYield",
            "dailyYieldRelative",
            "totalVarMargin",
            "totalVarMarginSettled",
        ],
        _ => &[],
    };
    let fields = InventoryFields {
        required,
        optional_objects,
    };
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    serde::Deserializer::deserialize_map(&mut decoder, fields)
        .and_then(|value| decoder.end().map(|()| value))
        .map_err(|_| anyhow::anyhow!("invalid T-Bank {method} inventory response"))
}

impl TBankClient {
    // Keep public ISS throttling and connection reuse independent from authenticated RPCs.
    pub(crate) async fn iss_client(&self) -> anyhow::Result<&MoexIssClient> {
        self.iss
            .get_or_try_init(|| async { MoexIssClient::new(self.timeout_secs) })
            .await
    }

    pub(crate) const fn environment(&self) -> Environment {
        self.environment
    }

    pub(crate) fn scoped_account(&self, account: &str) -> anyhow::Result<AccountId> {
        self.environment.account_id(account)
    }

    pub(crate) async fn reserve_order(&self) -> OrderSlot {
        OrderSlot {
            permit: self.execution_pacer.reserve().await,
        }
    }

    pub(crate) async fn order_state(&self, body: Value) -> anyhow::Result<Value> {
        let (service, method) = match self.environment {
            Environment::Sandbox => ("SandboxService", "GetSandboxOrderState"),
            Environment::Production => ("OrdersService", "GetOrderState"),
        };
        self.post(service, method, body).await
    }

    /// Creates a direct client. Token is never part of the URL or Debug output.
    pub fn new(
        environment: Environment,
        token: SecretString,
        timeout_secs: u64,
    ) -> anyhow::Result<Self> {
        let raw = token.expose_secret();
        anyhow::ensure!(
            !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_graphic()),
            "invalid API token"
        );
        Ok(Self {
            book_diagnostics: None,
            direct_lookups: false,
            cash_preview_value_limit: None,
            http: transport(timeout_secs)?,
            iss: Arc::default(),
            max_book_age_ns: None,
            initial_quote_max_age_ns: None,
            snapshot_terms: None,
            environment,
            token,
            timeout_secs,
            book_retry_pacer: crate::common::RequestPacer::new(std::time::Duration::from_secs(5)),
            market_pacer: crate::common::RequestPacer::new(std::time::Duration::from_millis(250)),
            reference_pacer: crate::common::RequestPacer::new(std::time::Duration::from_millis(
                500,
            )),
            // Leave headroom under the sandbox service-wide limit of 200/min.
            execution_pacer: crate::common::RequestPacer::new(std::time::Duration::from_millis(
                350,
            )),
        })
    }

    /// Resolve explicit MOEX selections by ticker and board regardless of group size.
    /// Full catalog discovery and broker request pacing are unchanged.
    #[must_use]
    pub const fn with_direct_lookups(mut self) -> Self {
        self.direct_lookups = true;
        self
    }

    /// Resolve REST and streaming books, REST last prices and session closes
    /// using the terms published at each exchange event. Use a dated archive
    /// covering the requested instruments, including prior session closes.
    #[must_use]
    pub fn with_snapshot_terms(mut self, terms: std::sync::Arc<TermsBook>) -> Self {
        self.snapshot_terms = Some(terms);
        self
    }

    /// Limits exchange event age at receipt for REST books and book streams,
    /// including the quotes derived from them. Other market data is unaffected.
    #[must_use]
    pub const fn with_max_book_age_ns(mut self, age: NonZeroU64) -> Self {
        self.max_book_age_ns = Some(age);
        self
    }

    /// Opens a fixed-depth acknowledged exchange book session on the same environment.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid input, TLS or RPC failure.
    pub async fn book_stream(
        &self,
        mapping: crate::market::MarketMapping,
        depth: usize,
    ) -> anyhow::Result<crate::grpc::BookStream> {
        let mut stream = crate::grpc::BookStream::connect(
            self.environment,
            self.token.clone(),
            mapping,
            depth,
            self.timeout_secs,
        )
        .await?;
        stream.set_max_book_age_ns(self.max_book_age_ns);
        stream.set_terms(self.snapshot_terms.clone());
        Ok(stream)
    }

    pub(crate) async fn snapshot_stream(
        &self,
        mappings: &[crate::market::MarketMapping],
        kind: crate::subscriptions::snapshot::Kind,
    ) -> anyhow::Result<crate::subscriptions::snapshot::SnapshotStream> {
        crate::subscriptions::snapshot::SnapshotStream::connect(
            self.environment,
            self.token.clone(),
            mappings,
            self.timeout_secs,
            kind,
        )
        .await
    }

    /// Opens an acknowledged exchange candle stream.
    pub async fn candle_stream(
        &self,
        mapping: BarMapping,
        uid: String,
    ) -> anyhow::Result<crate::market_stream::MarketStream> {
        crate::market_stream::MarketStream::candles(
            self.environment,
            self.token.clone(),
            mapping,
            uid,
            self.timeout_secs,
        )
        .await
    }

    /// Opens an anonymous exchange trade stream, without synthesized trade identifiers.
    pub async fn trade_stream(
        &self,
        mapping: crate::market::MarketMapping,
    ) -> anyhow::Result<crate::market_stream::MarketStream> {
        crate::market_stream::MarketStream::trades(
            self.environment,
            self.token.clone(),
            mapping,
            self.timeout_secs,
        )
        .await
    }

    pub(crate) async fn batch_trade_stream(
        &self,
        mappings: Vec<crate::market::MarketMapping>,
    ) -> anyhow::Result<crate::market_stream::BatchTradeStream> {
        crate::market_stream::BatchTradeStream::connect(
            self.environment,
            self.token.clone(),
            mappings,
            self.timeout_secs,
        )
        .await
    }

    pub(crate) async fn private_trades(
        &self,
        account: String,
    ) -> anyhow::Result<crate::private_stream::PrivateTradeStream> {
        crate::private_stream::PrivateTradeStream::connect(
            self.environment,
            account,
            self.token.clone(),
            self.timeout_secs,
        )
        .await
    }

    pub(crate) async fn private_orders(
        &self,
        account: String,
    ) -> anyhow::Result<crate::private_stream::PrivateOrderStream> {
        crate::private_stream::PrivateOrderStream::connect(
            self.environment,
            account,
            self.token.clone(),
            self.timeout_secs,
        )
        .await
    }

    pub(crate) async fn financial_stream(
        &self,
        account: String,
        positions: bool,
    ) -> anyhow::Result<crate::financial_stream::FinancialStream> {
        crate::financial_stream::FinancialStream::connect(
            self.environment,
            account,
            self.token.clone(),
            self.timeout_secs,
            positions,
        )
        .await
    }

    /// Fetch the official prospective trading schedule for one exchange.
    /// No historical fallback: the provider documents a one-week forward
    /// horizon. Retain the response for later historical calendar construction.
    pub async fn trading_schedule(
        &self,
        exchange: &str,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<TradingScheduleEvidence> {
        segment(exchange)?;
        // The instrument catalog uses mixed case, while TradingSchedules echoes
        // canonical uppercase identifiers. Still require an exact response identity.
        let exchange = exchange.to_ascii_uppercase();
        let now = get_atomic_clock_realtime().get_time_ns();
        let now_ns = i128::from(now.as_u64());
        // Admit the current UTC day and a bounded forward horizon; the
        // provider may enforce a narrower calendar-day boundary.
        anyhow::ensure!(
            from < to
                && from.as_nanosecond() >= now_ns.div_euclid(SCHEDULE_DAY_NS) * SCHEDULE_DAY_NS
                && to.as_nanosecond() <= now_ns + 7 * SCHEDULE_DAY_NS
                && to.as_nanosecond() - from.as_nanosecond() <= 7 * SCHEDULE_DAY_NS,
            "T-Bank schedule request must be within the prospective week"
        );
        let bytes = self
            .post_bytes(
                "InstrumentsService",
                "TradingSchedules",
                json!({"exchange":exchange,"from":from.to_string(),"to":to.to_string()}),
            )
            .await?;
        let evidence = TradingScheduleEvidence {
            environment: self.environment,
            exchange,
            from,
            to,
            received_at: get_atomic_clock_realtime().get_time_ns(),
            sha256: evidence_digest(&bytes),
            bytes,
        };
        evidence.days()?;
        Ok(evidence)
    }

    /// Lists instruments for a supported asset class as provider JSON.
    /// Mapping into native instruments requires verified board, currency, lot
    /// and instrument terms; this method does not invent missing metadata.
    pub async fn instruments(&self, kind: InstrumentKind) -> anyhow::Result<Value> {
        self.post("InstrumentsService", kind.method(), kind.request(false))
            .await
    }

    /// Fetches the full reference catalog for one asset class, including
    /// instruments outside the broker's base list. Indicatives have no status filter.
    ///
    /// # Errors
    /// Returns an error if the request fails or the response exceeds the catalog budget.
    pub async fn instrument_catalog(&self, kind: InstrumentKind) -> anyhow::Result<Value> {
        load_full_catalog(|| self.fetch_catalog(kind)).await
    }

    pub(crate) async fn fetch_catalog(&self, kind: InstrumentKind) -> anyhow::Result<Value> {
        let response = self
            .post_bytes_with_limit(
                "InstrumentsService",
                kind.method(),
                &kind.request(true),
                MAX_CATALOG_RESPONSE_BYTES,
                false,
            )
            .await?;
        serde_json::from_slice(&response).context("invalid T-Bank catalog response JSON")
    }

    /// Retrieves complete exchange candles for an explicitly identified
    /// instrument. The supplied multiplier must be the applicable lot size.
    /// This first version limits each request to 12 hours (at most 720 bars).
    /// Split longer history into dated terms-aware windows at the caller.
    pub async fn bars(
        &self,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<Vec<Bar>> {
        segment(instrument)?;
        let period = interval(mapping.minutes()?)?;
        anyhow::ensure!(
            from < to && to.as_nanosecond() - from.as_nanosecond() <= 43_200_000_000_000,
            "T-Bank range must be positive and at most 12 hours"
        );
        anyhow::ensure!(
            mapping.volume_multiplier.fract().is_zero(),
            "lot size must be integral"
        );
        let (_, bars) = self
            .candle_page(
                instrument,
                mapping,
                period,
                from,
                to,
                &mut CandlePages::default(),
            )
            .await?;
        Ok(bars)
    }

    async fn candle_page(
        &self,
        instrument: &str,
        mapping: BarMapping,
        period: &str,
        from: Timestamp,
        to: Timestamp,
        pages: &mut CandlePages<'_>,
    ) -> anyhow::Result<(CandleEvidence, Vec<Bar>)> {
        let minutes = mapping.minutes()?;
        let mut previous: Option<(UnixNanos, DecodedPage)> = None;
        let mut delays = [2, 4, 8].into_iter();

        loop {
            let page = pages
                .read(|| self.candle_evidence(instrument, period, from, to))
                .await?;
            let decoded = decode_candles(
                &page.bytes,
                mapping,
                from,
                to,
                page.received_at,
                pages.terms,
            )?;

            if let Some((receipt, prior)) = previous.take() {
                anyhow::ensure!(
                    page.received_at >= receipt,
                    "T-Bank receipt clock regressed"
                );
                decoded.verify_followup(&prior)?;
            }

            if decoded.pending.is_empty()
                && !decoded.awaiting_close(from, to, page.received_at, minutes)
            {
                return Ok((page, decoded.bars));
            }
            let delay = delays.next().context("unconfirmed closed T-Bank candle")?;
            previous = Some((page.received_at, decoded));
            tokio::time::sleep(std::time::Duration::from_secs(delay)).await;
        }
    }

    async fn candle_evidence(
        &self,
        instrument: &str,
        period: &str,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<CandleEvidence> {
        // The API rejects a limit when requesting exchange-only candles
        let bytes = self
            .post_bytes(
                "MarketDataService",
                "GetCandles",
                json!({
                    "instrumentId":instrument, "from":from.to_string(), "to":to.to_string(),
                    "interval":period, "candleSourceType":"CANDLE_SOURCE_EXCHANGE"
                }),
            )
            .await?;
        let received_at = get_atomic_clock_realtime().get_time_ns();
        Ok(CandleEvidence {
            environment: self.environment,
            instrument: instrument.to_owned(),
            interval: period.to_owned(),
            from,
            to,
            received_at,
            sha256: evidence_digest(&bytes),
            bytes,
        })
    }

    /// Retrieve a long history in consecutive bounded windows with a fixed,
    /// explicitly verified instrument mapping. Split at any dated lot/price
    /// specification change before calling this method.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid ranges, exhausted request budgets and
    /// inconsistent bars. Empty exchange sessions are allowed; this does not certify gap-free
    /// data.
    pub async fn bars_range(
        &self,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
        max_requests: usize,
    ) -> anyhow::Result<Vec<Bar>> {
        segment(instrument)?;
        let windows = history_windows(mapping, from, to, max_requests)?;
        self.bars_for_windows(instrument, mapping, windows, CandlePages::default())
            .await
    }

    // Recovery bounds are complete candle edges derived from the live feed.
    // Preflight every page and dated revision before making the first request.
    pub(crate) async fn repair_bars(
        &self,
        instrument: &str,
        mapping: BarMapping,
        terms: Option<&[DatedCandleWindow]>,
        from: Timestamp,
        to: Timestamp,
        budget: usize,
    ) -> anyhow::Result<Vec<Bar>> {
        segment(instrument)?;

        let windows = history_windows_on_grid(mapping, from, to, budget, from)?;
        let Some(segments) = terms else {
            return self
                .bars_for_windows(instrument, mapping, windows, CandlePages::repair(None))
                .await;
        };
        // Unlike a portable dated archive, a repair publishes bars only.
        // Changes between bars need no extra broker requests.
        let history = self
            .history_pages(
                instrument,
                mapping,
                windows,
                CandlePages::repair(Some(segments)),
            )
            .await?;
        Ok(history.bars)
    }

    async fn bars_for_windows(
        &self,
        instrument: &str,
        mapping: BarMapping,
        windows: Vec<(Timestamp, Timestamp)>,
        mut pages: CandlePages<'_>,
    ) -> anyhow::Result<Vec<Bar>> {
        let period = interval(mapping.minutes()?)?;
        let mut all = Vec::new();

        for (start, end) in windows {
            let (_, bars) = self
                .candle_page(instrument, mapping, period, start, end, &mut pages)
                .await?;
            anyhow::ensure!(
                all.len() + bars.len() <= 1_000_000,
                "T-Bank history bar budget exceeded"
            );

            if let (Some(previous), Some(next)) = (all.last(), bars.first()) {
                let previous: &Bar = previous;
                anyhow::ensure!(
                    previous.ts_event < next.ts_event,
                    "overlapping T-Bank history windows"
                );
            }
            all.extend(bars);
        }
        ordered(&all)?;
        Ok(all)
    }

    /// Download historical candles using independently published dated terms.
    /// Return the terms identity and raw evidence for every request segment.
    pub async fn dated_history(
        &self,
        instrument: &str,
        mapping: BarMapping,
        book: &TermsBook,
        from: Timestamp,
        to: Timestamp,
        max_requests: usize,
    ) -> anyhow::Result<Vec<(DatedCandleWindow, CandleHistory)>> {
        segment(instrument)?;
        let windows = dated_history_windows(mapping, book, from, to, max_requests)?;
        self.dated_pages(instrument, windows).await
    }

    async fn dated_pages(
        &self,
        instrument: &str,
        windows: Vec<DatedCandleWindow>,
    ) -> anyhow::Result<Vec<(DatedCandleWindow, CandleHistory)>> {
        let mut total = 0_usize;
        let mut count = 0_usize;
        let mut previous = None;
        let mut result = Vec::with_capacity(windows.len());
        for window in windows {
            let history = self
                .history(instrument, window.mapping, window.from, window.to, 1)
                .await?;

            for page in &history.evidence {
                total = total
                    .checked_add(page.bytes.len())
                    .context("dated evidence size overflow")?;
            }
            anyhow::ensure!(
                total <= MAX_HISTORY_BYTES,
                "dated T-Bank evidence budget exceeded"
            );
            count = count
                .checked_add(history.bars.len())
                .context("dated history size overflow")?;
            anyhow::ensure!(
                count <= 1_000_000,
                "dated T-Bank history bar budget exceeded"
            );

            for bar in &history.bars {
                anyhow::ensure!(
                    previous.is_none_or(|at| at < bar.ts_event),
                    "dated T-Bank bars overlap"
                );

                anyhow::ensure!(
                    window.on_price_grid(bar),
                    "historical T-Bank price is off published tick grid"
                );
                previous = Some(bar.ts_event);
            }
            result.push((window, history));
        }
        Ok(result)
    }

    /// Read a retained historical observation or populate the immutable cache.
    /// Offline mode never contacts the broker, including on missing evidence.
    #[cfg(unix)]
    #[expect(
        clippy::too_many_arguments,
        reason = "keeps the existing cache API for explicit source scope and freshness"
    )]
    pub async fn cached_history(
        &self,
        cache: &crate::history_cache::HistoryCache,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
        max_requests: usize,
        offline: bool,
    ) -> anyhow::Result<CandleHistory> {
        segment(instrument)?;
        validate_history_range(mapping, from, to, max_requests)?;
        let key = history_key(self.environment, instrument, mapping, from, to)?;

        let environment = self.environment;
        let source = instrument.to_owned();
        let target = source.clone();
        cache
            .resolve(
                key,
                move |cache, hash| {
                    let history = CandleHistory::load(
                        cache.directory(),
                        hash,
                        environment,
                        &source,
                        mapping,
                        from,
                        to,
                    )?;
                    anyhow::ensure!(
                        history.evidence.len() <= max_requests,
                        "cached T-Bank history request budget exhausted"
                    );
                    history.check_cacheable(mapping)?;
                    Ok(history)
                },
                async {
                    anyhow::ensure!(!offline, "offline T-Bank historical cache miss");
                    anyhow::ensure!(
                        to.as_nanosecond()
                            <= i128::from(get_atomic_clock_realtime().get_time_ns().as_u64()),
                        "cannot cache an unfinished T-Bank history range"
                    );
                    self.history(instrument, mapping, from, to, max_requests)
                        .await
                },
                move |cache, history| {
                    history.persist(cache.directory(), environment, &target, mapping, from, to)
                },
            )
            .await
    }

    /// Resolve dated terms before cache lookup and revalidate every retained
    /// segment against the published tick grid. No current terms substitution.
    #[cfg(unix)]
    #[expect(
        clippy::too_many_arguments,
        reason = "keeps the existing cache API with independent dated terms and freshness"
    )]
    pub async fn cached_dated_history(
        &self,
        cache: &crate::history_cache::HistoryCache,
        instrument: &str,
        mapping: BarMapping,
        book: &TermsBook,
        from: Timestamp,
        to: Timestamp,
        max_requests: usize,
        offline: bool,
    ) -> anyhow::Result<Vec<(DatedCandleWindow, CandleHistory)>> {
        segment(instrument)?;
        let windows = dated_history_windows(mapping, book, from, to, max_requests)?;
        let mut total = 0_usize;
        let mut count = 0_usize;
        let mut previous = None;
        let mut result = Vec::with_capacity(windows.len());
        for window in windows {
            let history = self
                .cached_history(
                    cache,
                    instrument,
                    window.mapping,
                    window.from,
                    window.to,
                    1,
                    offline,
                )
                .await?;

            for page in &history.evidence {
                total = total
                    .checked_add(page.bytes.len())
                    .context("T-Bank evidence size overflow")?;
            }
            anyhow::ensure!(
                total <= MAX_HISTORY_BYTES,
                "cached dated T-Bank evidence budget exceeded"
            );
            count = count
                .checked_add(history.bars.len())
                .context("T-Bank history size overflow")?;
            anyhow::ensure!(
                count <= 1_000_000,
                "cached dated T-Bank bar budget exceeded"
            );

            for bar in &history.bars {
                anyhow::ensure!(
                    previous.is_none_or(|at| at < bar.ts_event),
                    "cached dated T-Bank bars overlap"
                );

                anyhow::ensure!(
                    window.on_price_grid(bar),
                    "cached T-Bank price is off published tick grid"
                );
                previous = Some(bar.ts_event);
            }
            result.push((window, history));
        }
        Ok(result)
    }

    /// Retrieve a bounded history and retain the original broker responses.
    /// No partially downloaded archive is returned on error.
    pub async fn history(
        &self,
        instrument: &str,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
        max_requests: usize,
    ) -> anyhow::Result<CandleHistory> {
        segment(instrument)?;
        let windows = history_windows(mapping, from, to, max_requests)?;
        self.history_pages(instrument, mapping, windows, CandlePages::default())
            .await
    }

    async fn history_pages(
        &self,
        instrument: &str,
        mapping: BarMapping,
        windows: Vec<(Timestamp, Timestamp)>,
        mut pages: CandlePages<'_>,
    ) -> anyhow::Result<CandleHistory> {
        let period = interval(mapping.minutes()?)?;
        let mut total = 0_usize;
        let mut bars = Vec::new();
        let mut evidence = Vec::with_capacity(windows.len());
        for (start, end) in windows {
            let (page, rows) = self
                .candle_page(instrument, mapping, period, start, end, &mut pages)
                .await?;
            total = total
                .checked_add(page.bytes.len())
                .context("T-Bank evidence size overflow")?;
            anyhow::ensure!(
                total <= MAX_HISTORY_BYTES,
                "T-Bank evidence budget exceeded"
            );
            bars.extend(rows);
            anyhow::ensure!(
                bars.len() <= 1_000_000,
                "T-Bank history bar budget exceeded"
            );
            evidence.push(page);
        }
        ordered(&bars)?;
        Ok(CandleHistory { bars, evidence })
    }

    pub(crate) async fn post(
        &self,
        service: &str,
        method: &str,
        body: Value,
    ) -> anyhow::Result<Value> {
        let response = self
            .post_bytes_with_limit(service, method, &body, MAX_RESPONSE_BYTES, false)
            .await?;

        if request_policy(service, method).0 == RequestClass::Execution {
            return decode_execution_response(method, &body, &response);
        }
        serde_json::from_slice(&response)
            .map_err(|_| anyhow::anyhow!("invalid T-Bank response JSON"))
    }

    async fn post_bytes(
        &self,
        service: &str,
        method: &str,
        body: Value,
    ) -> anyhow::Result<Vec<u8>> {
        self.post_bytes_with_limit(service, method, &body, MAX_RESPONSE_BYTES, false)
            .await
    }

    async fn post_bytes_with_limit(
        &self,
        service: &str,
        method: &str,
        body: &Value,
        max_response_bytes: usize,
        order_intent: bool,
    ) -> anyhow::Result<Vec<u8>> {
        let url = format!(
            "{}tinkoff.public.invest.api.contract.v1.{service}/{method}",
            self.environment.base()
        );
        let headers = HashMap::from([
            (
                "authorization".to_owned(),
                format!("Bearer {}", self.token.expose_secret()),
            ),
            ("content-type".to_owned(), "application/json".to_owned()),
        ]);
        // Do not propagate provider bodies or potentially sensitive transport errors.
        let encoded = serde_json::to_vec(body)?;
        let response = self
            .send_with_retry(service, method, body, order_intent, || {
                self.http.post(
                    url.clone(),
                    None,
                    Some(headers.clone()),
                    Some(encoded.clone()),
                    None,
                    None,
                )
            })
            .await?;

        if !response.status.is_success() {
            let status = response.status.as_u16();
            return Err(TBankHttpStatus(
                status,
                business_error(service, method, status, &response.body),
            )
            .into());
        }
        anyhow::ensure!(
            response.body.len() <= max_response_bytes,
            "T-Bank response exceeds byte budget"
        );
        Ok(response.body.to_vec())
    }

    async fn send_with_retry<F>(
        &self,
        service: &str,
        method: &str,
        body: &Value,
        order_intent: bool,
        mut send: impl FnMut() -> F,
    ) -> anyhow::Result<HttpResponse>
    where
        F: Future<Output = Result<HttpResponse, HttpClientError>>,
    {
        let (class, read_only) = request_policy(service, method);
        anyhow::ensure!(
            self.environment != Environment::Production
                || order_intent
                || (read_only && service != "SandboxService"),
            "T-Bank production transport allows only explicitly supported read operations"
        );
        let retryable = !order_intent
            && read_only
            && (method != "GetBrokerReport"
                || body.as_object().is_some_and(|fields| {
                    fields.len() == 1
                        && fields
                            .get("getBrokerReportRequest")
                            .is_some_and(Value::is_object)
                }));
        let pacer = match class {
            RequestClass::Market => &self.market_pacer,
            RequestClass::Reference => &self.reference_pacer,
            RequestClass::Execution => &self.execution_pacer,
        };
        let mut retries = 0_u32;
        let mut retrying_catalog = false;

        loop {
            // OrderSlot already waited before the final admission checks.
            if !order_intent {
                pacer.wait().await;
            }
            let response = send().await;
            let response = match response {
                Ok(response) => response,
                Err(e) if retry_read_transport(service, method, order_intent, retries, &e) => {
                    retrying_catalog = service == "InstrumentsService"
                        && InstrumentKind::ALL
                            .iter()
                            .any(|kind| kind.method() == method);
                    retries += 1;
                    // Keep the execution pacer available for cancellation while this read waits.
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    continue;
                }
                Err(HttpClientError::TransportError(_) | HttpClientError::TimeoutError(_))
                    if !order_intent
                        && service == "MarketDataService"
                        && method == "GetCandles" =>
                {
                    return Err(CandleTransportInterrupted.into());
                }
                Err(HttpClientError::TransportError(_) | HttpClientError::TimeoutError(_))
                    if retrying_catalog =>
                {
                    return Err(CatalogTransportInterrupted.into());
                }
                Err(_) => anyhow::bail!("T-Bank transport failure"),
            };

            retrying_catalog = false;
            let status = response.status.as_u16();
            if response.status.is_success() {
                anyhow::ensure!(
                    status == 200
                        && !response
                            .headers
                            .keys()
                            .any(|key| key.eq_ignore_ascii_case("content-range")),
                    "incomplete T-Bank RPC response"
                );
                return Ok(response);
            }
            // A gateway failure is local to this read. Keep cancellation
            // available and never replay a command with an unknown outcome.
            if retryable && retries == 0 && matches!(status, 500 | 502 | 504) {
                let (delay, allowed) =
                    crate::common::retry_delay(&response.headers, Timestamp::now(), retries);
                if allowed {
                    retries += 1;
                    tokio::time::sleep(delay).await;
                    continue;
                }
            }

            if matches!(status, 429 | 503) {
                // Apply shared backpressure even for a non-retryable command.
                // Never resubmit a mutation on ambiguous provider outcomes.
                let (delay, allowed) =
                    crate::common::retry_delay(&response.headers, Timestamp::now(), retries);
                pacer.defer(delay).await;

                if retryable && allowed && retries < 3 {
                    retries += 1;
                    continue;
                }
            }
            return Ok(response);
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum InstrumentKind {
    Shares,
    Bonds,
    Etfs,
    Futures,
    Currencies,
    Options,
    StructuredNotes,
    Dfas,
    Indicatives,
}

impl InstrumentKind {
    /// Instrument list methods exposed by the reference service.
    pub const ALL: [Self; 9] = [
        Self::Shares,
        Self::Bonds,
        Self::Etfs,
        Self::Currencies,
        Self::Futures,
        Self::Options,
        Self::StructuredNotes,
        Self::Dfas,
        Self::Indicatives,
    ];

    /// Provider RPC method and stable name for captured catalog snapshots.
    #[must_use]
    pub const fn method(self) -> &'static str {
        match self {
            Self::Shares => "Shares",
            Self::Bonds => "Bonds",
            Self::Etfs => "Etfs",
            Self::Futures => "Futures",
            Self::Currencies => "Currencies",
            Self::Options => "Options",
            Self::StructuredNotes => "StructuredNotes",
            Self::Dfas => "Dfas",
            Self::Indicatives => "Indicatives",
        }
    }

    fn request(self, entire_catalog: bool) -> Value {
        if matches!(self, Self::Indicatives) {
            return json!({});
        }
        let status = if entire_catalog {
            "INSTRUMENT_STATUS_ALL"
        } else {
            "INSTRUMENT_STATUS_BASE"
        };
        json!({"instrumentStatus": status})
    }
}

#[cfg(test)]
mod tests {
    use std::{future::ready, time::Duration};

    use nautilus_network::http::HttpStatus;

    use super::*;

    #[rstest::rstest]
    #[case("GetOrders", "orders", json!({"orders":[]}))]
    #[case("GetStopOrders", "stopOrders", json!({"stopOrders":[]}))]
    #[case("GetPortfolio", "positions", json!({"accountId":"A","positions":[],"virtualPositions":[]}))]
    #[case("GetPositions", "securities", json!({"accountId":"A","limitsLoadingInProgress":false,"money":[],"blocked":[],"securities":[],"futures":[],"options":[]}))]
    #[case("GetWithdrawLimits", "blockedGuarantee", json!({"money":[],"blocked":[],"blockedGuarantee":[]}))]
    #[case("GetOperationsByCursor", "items", json!({"items":[],"hasNext":false,"nextCursor":""}))]
    fn execution_inventory_checks_every_account_before_use(
        #[case] method: &str,
        #[case] name: &str,
        #[case] mut response: Value,
    ) {
        let request = json!({"accountId":"A"});

        for method in [method.to_string(), method.replacen("Get", "GetSandbox", 1)] {
            let decode = |row: &Value| {
                decode_execution_response(&method, &request, &serde_json::to_vec(row).unwrap())
            };
            response[name] = json!([{},{"accountId":"A","brokerAccountId":"A"}]);
            assert_eq!(decode(&response).unwrap(), response);

            for field in ["accountId", "brokerAccountId"] {
                for bad in [Value::Null, json!(""), json!(1), json!("foreign")] {
                    let mut changed = response.clone();
                    changed[name][1][field] = bad;
                    let error = decode(&changed).unwrap_err();
                    assert!(!error.to_string().contains("foreign"));
                }
            }
        }
    }

    #[rstest::rstest]
    #[case("PostOrder")]
    #[case("PostSandboxOrder")]
    #[case("CancelOrder")]
    #[case("ReplaceSandboxOrder")]
    #[case("GetOrderPrice")]
    #[case("GetSandboxMaxLots")]
    fn execution_response_checks_account_on_acknowledgements_and_estimates(#[case] method: &str) {
        let request = json!({"accountId":"A"});
        assert!(decode_execution_response(method, &request, b"{}").is_ok());
        assert!(
            decode_execution_response(
                method,
                &request,
                br#"{"accountId":"A","brokerAccountId":"B"}"#
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    fn execution_account_checks_nested_trades_without_rebinding_transfers() {
        let row = json!({"items":[{"brokerAccountId":"A","destination":{"accountId":"B"},
            "tradesInfo":{"trades":[{},{"accountId":"A"}]}}]});
        verify_response_account("A", &row).unwrap();
        assert!(verify_response_account("B", &row).is_err());
        let mut changed = row;
        changed["items"][0]["tradesInfo"]["trades"][1]["accountId"] = json!("B");
        assert!(verify_response_account("A", &changed).is_err());
        assert!(
            verify_response_account(
                "A",
                &json!({"orders":[{"stages":[{"brokerAccountId":"B"}]}]})
            )
            .is_err()
        );
        let request =
            json!({"accountId":"A","orderId":"venue","orderIdType":"ORDER_ID_TYPE_EXCHANGE"});
        assert!(
            decode_execution_response(
                "GetOrderState",
                &request,
                br#"{"orderId":"venue","stages":[{"accountId":"B"}]}"#
            )
            .is_err()
        );
        let discovery = br#"{"accounts":[{"id":"A"},{"id":"B"}]}"#;
        assert!(decode_execution_response("GetAccounts", &json!({}), discovery).is_ok());
    }

    #[rstest::rstest]
    #[case("ORDER_ID_TYPE_REQUEST", "orderRequestId", "request")]
    #[case("ORDER_ID_TYPE_EXCHANGE", "orderId", "venue")]
    fn order_state_binds_response_to_requested_account_and_key(
        #[case] kind: &str,
        #[case] field: &str,
        #[case] key: &str,
    ) {
        let query = json!({"accountId":"A","orderId":key,"orderIdType":kind});
        let mut response = json!({"orderId":"venue","orderRequestId":"request"});
        verify_order_read(&query, &response).unwrap();
        response["accountId"] = json!("A");
        response["brokerAccountId"] = json!("A");
        verify_order_read(&query, &response).unwrap();

        for name in [field, "accountId", "brokerAccountId"] {
            for value in [json!("another"), json!(""), json!(1), Value::Null] {
                let mut changed = response.clone();
                changed[name] = value;
                assert!(verify_order_read(&query, &changed).is_err());
            }
        }
        response.as_object_mut().unwrap().remove(field);
        assert!(verify_order_read(&query, &response).is_err());
    }

    #[rstest::rstest]
    #[case("GetOrderState", r#"{"orderId":"secret","order\u0049d":"other"}"#)]
    #[case(
        "GetSandboxOrderState",
        r#"{"stages":[{"tradeId":"one","tradeId":"two"}]}"#
    )]
    #[case("GetOrders", r#"{"orders":[{"lotsExecuted":2,"lotsExecuted":0}]}"#)]
    #[case(
        "GetSandboxStopOrders",
        r#"{"stopOrders":[{"accountId":"A","accountId":"B"}]}"#
    )]
    #[case(
        "GetOperationsByCursor",
        r#"{"items":[{"commission":{"nano":1,"nano":0}}],"hasNext":false,"nextCursor":""}"#
    )]
    #[case("GetOrderPrice", r#"{"totalOrderAmount":{"units":2,"units":1}}"#)]
    #[case("PostOrder", r#"{"orderRequestId":"one","orderRequestId":"two"}"#)]
    #[case("ReplaceSandboxOrder", r#"{"orderId":"first","orderId":"second"}"#)]
    #[case("CancelOrder", r#"{"time":null,"time":"later"}"#)]
    fn ambiguous_broker_fields_are_rejected_before_order_recovery(
        #[case] method: &str,
        #[case] raw: &str,
    ) {
        let err = decode_response(method, raw.as_bytes()).unwrap_err();
        assert_eq!(err.to_string(), "invalid or ambiguous T-Bank response JSON");
    }

    #[rstest::rstest]
    fn broker_fields_keep_independent_rows_and_exact_numeric_tokens() {
        let raw = br#"{"orders":[{"amount":123456789012345678901234.000000001,"n":-1},{"amount":0,"other":[true,null,"x"]}]}"#;
        let response = decode_response("GetSandboxOrders", raw).unwrap();
        assert_eq!(
            response["orders"][0]["amount"].to_string(),
            "123456789012345678901234.000000001"
        );
        assert_eq!(response, serde_json::from_slice::<Value>(raw).unwrap());
    }

    #[rstest::rstest]
    #[case("GetPositions", json!({"accountId":"A","limitsLoadingInProgress":false,"money":[],"blocked":[],"securities":[],"futures":[],"options":[]}))]
    #[case("GetPortfolio", json!({"accountId":"A","positions":[],"virtualPositions":[]}))]
    #[case("GetOrders", json!({"orders":[]}))]
    #[case("GetStopOrders", json!({"stopOrders":[]}))]
    #[case("GetWithdrawLimits", json!({"money":[],"blocked":[],"blockedGuarantee":[]}))]
    #[case("GetOperationsByCursor", json!({"items":[],"hasNext":false,"nextCursor":""}))]
    fn inventory_requires_every_wire_field_in_both_environments(
        #[case] method: &str,
        #[case] response: Value,
    ) {
        for method in [method.to_string(), method.replacen("Get", "GetSandbox", 1)] {
            let decode = |row: &Value| decode_response(&method, &serde_json::to_vec(row).unwrap());
            assert_eq!(decode(&response).unwrap(), response);
            for field in response.as_object().unwrap().keys() {
                let mut changed = response.clone();
                changed.as_object_mut().unwrap().remove(field);
                assert!(decode(&changed).is_err());
                changed[field] = Value::Null;
                assert!(decode(&changed).is_err());
                changed[field] = json!({});
                assert!(decode(&changed).is_err());
            }
            let mut error = response.clone();
            error["error"] = json!("sensitive payload");
            assert!(
                !decode(&error)
                    .unwrap_err()
                    .to_string()
                    .contains("sensitive")
            );
        }
    }

    #[rstest::rstest]
    #[case("GetPortfolio", "dailyYield")]
    #[case("GetSandboxPortfolio", "totalVarMargin")]
    fn optional_valuation_cannot_replace_portfolio_inventory(
        #[case] method: &str,
        #[case] key: &str,
    ) {
        let mut row =
            json!({"accountId":"A","positions":[],"virtualPositions":[],key:{"units":"1"}});
        let decode = |row: &Value| decode_response(method, &serde_json::to_vec(row).unwrap());
        assert_eq!(decode(&row).unwrap(), row);
        row[key] = json!([]);
        assert!(decode(&row).is_err());
        row[key] = json!({});
        row.as_object_mut().unwrap().remove("positions");
        assert!(decode(&row).is_err());
    }

    #[rstest::rstest]
    #[case(
        "GetPortfolio",
        r#"{"accountId":"A","positions":[{}],"positions":[],"virtualPositions":[]}"#
    )]
    #[case("GetOrders", r#"{"orders":[{}],"orders":[]}"#)]
    #[case("GetSandboxStopOrders", r#"{"stopOrders":[{}],"stopOrders":[]}"#)]
    #[case(
        "GetWithdrawLimits",
        r#"{"money":[],"blocked":[{}],"blocked":[],"blockedGuarantee":[]}"#
    )]
    #[case(
        "GetOperationsByCursor",
        r#"{"items":[],"hasNext":true,"hasNext":false,"nextCursor":""}"#
    )]
    #[case("GetOrders", r#"{"orders":[]} {}"#)]
    #[case("GetSandboxOrders", "[[]]")]
    fn ambiguous_inventory_cannot_confirm_a_quiet_account(#[case] method: &str, #[case] raw: &str) {
        assert!(decode_response(method, raw.as_bytes()).is_err());
    }

    #[rstest::rstest]
    fn native_account_identity_is_scoped_by_environment() {
        let sandbox = Environment::Sandbox.account_id("broker-42").unwrap();
        let production = Environment::Production.account_id("broker-42").unwrap();
        assert_eq!(sandbox, AccountId::from("TBANK_SANDBOX-broker-42"));
        assert_eq!(production, AccountId::from("TBANK_PRODUCTION-broker-42"));
        assert_ne!(sandbox, production);
        assert!(Environment::Production.account_id("").is_err());
        assert!(Environment::Sandbox.account_id("bad/account").is_err());
    }

    #[rstest::rstest]
    #[case(InstrumentKind::Bonds, "Bonds", true, json!({"instrumentStatus":"INSTRUMENT_STATUS_ALL"}))]
    #[case(InstrumentKind::Options, "Options", true, json!({"instrumentStatus":"INSTRUMENT_STATUS_ALL"}))]
    #[case(InstrumentKind::Dfas, "Dfas", true, json!({"instrumentStatus":"INSTRUMENT_STATUS_ALL"}))]
    #[case(InstrumentKind::StructuredNotes, "StructuredNotes", true, json!({"instrumentStatus":"INSTRUMENT_STATUS_ALL"}))]
    #[case(InstrumentKind::Indicatives, "Indicatives", true, json!({}))]
    #[case(InstrumentKind::Shares, "Shares", false, json!({"instrumentStatus":"INSTRUMENT_STATUS_BASE"}))]
    fn catalog_request(
        #[case] kind: InstrumentKind,
        #[case] method: &str,
        #[case] all: bool,
        #[case] body: Value,
    ) {
        assert_eq!(kind.method(), method);
        assert_eq!(kind.request(all), body);
        assert_eq!(
            request_policy("InstrumentsService", method),
            (RequestClass::Reference, true)
        );
    }

    fn mapping() -> BarMapping {
        BarMapping {
            bar_type: "SBER.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap(),
            price_precision: 2,
            size_precision: 0,
            volume_multiplier: Decimal::from(10),
        }
    }

    fn window() -> (Timestamp, Timestamp, UnixNanos) {
        let from: Timestamp = "2025-02-03T07:00:00Z".parse().unwrap();
        let to: Timestamp = "2025-02-03T07:02:00Z".parse().unwrap();
        let received = nautilus_core::datetime::try_datetime_to_unix_nanos(to).unwrap();
        (from, to, received)
    }

    #[rstest::rstest]
    #[case(None, false)]
    #[case(Some("CANDLE_SOURCE_UNSPECIFIED"), false)]
    #[case(Some("CANDLE_SOURCE_DEALER_WEEKEND"), false)]
    #[case(Some("CANDLE_SOURCE_EXCHANGE"), true)]
    fn dfa_candle_source(#[case] source: Option<&str>, #[case] allowed: bool) {
        let (from, to, received) = window();
        let mapping = BarMapping {
            bar_type: "NDM_TEST-07.28-DFA.TBANK_DFA-1-MINUTE-LAST-EXTERNAL"
                .parse()
                .unwrap(),
            ..mapping()
        };
        let row = json!({"time":from.to_string(),"isComplete":true,"volume":"0",
            "open":{"units":"100"},"high":{"units":"100"},"low":{"units":"100"},
            "close":{"units":"100"},"candleSource":source});
        let body = serde_json::to_vec(&json!({"candles":[row]})).unwrap();
        let result = decode(&body, mapping, from, to, received);
        if allowed {
            assert_eq!(result.unwrap().len(), 1);
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("exchange candle source")
            );
        }
    }

    #[rstest::rstest]
    #[case("CANDLE_SOURCE_UNSPECIFIED")]
    #[case("CANDLE_SOURCE_DEALER_WEEKEND")]
    #[case("UNKNOWN")]
    fn repair_rejects_non_exchange_candles_before_confirmation(#[case] source: &str) {
        let (from, to, received) = window();
        let row = json!({"time":from.to_string(),"isComplete":false,"volume":"1",
            "open":{"units":"100"},"high":{"units":"100"},"low":{"units":"100"},
            "close":{"units":"100"},"candleSource":source});
        let body = serde_json::to_vec(&json!({"candles":[row]})).unwrap();
        let error = decode_candles(&body, mapping(), from, to, received, None)
            .err()
            .unwrap();
        assert!(error.to_string().contains("exchange candle source"));
    }

    #[rstest::rstest]
    fn provisional_candle_requires_a_complete_consistent_replacement() {
        let (from, to, received) = window();
        let row = |minute, complete, volume| {
            json!({
                "time": format!("2025-02-03T07:{minute:02}:00Z"),
                "isComplete": complete, "volume": volume,
                "open": {"units":"100"}, "high": {"units":"100"},
                "low": {"units":"100"}, "close": {"units":"100"}
            })
        };
        let decode_rows = |rows| {
            let bytes = serde_json::to_vec(&json!({"candles": rows})).unwrap();
            decode_page(&bytes, mapping(), from, to, received).unwrap()
        };
        let initial = decode_rows(vec![row(0, true, "3"), row(1, false, "4")]);
        assert_eq!(initial.bars.len(), 1);
        assert_eq!(initial.pending, [received]);
        initial.verify_followup(&initial).unwrap();
        assert!(
            decode_rows(vec![row(0, true, "3")])
                .verify_followup(&initial)
                .is_err()
        );
        assert!(
            decode_rows(vec![row(1, true, "5")])
                .verify_followup(&initial)
                .is_err()
        );
        assert!(
            decode_rows(vec![row(0, true, "2"), row(1, true, "5")])
                .verify_followup(&initial)
                .is_err()
        );
        let final_page = decode_rows(vec![row(0, true, "3"), row(1, true, "5")]);
        final_page.verify_followup(&initial).unwrap();
        assert_eq!(final_page.bars[1].volume.as_decimal(), Decimal::from(50));
    }

    #[rstest::rstest]
    fn provisional_candle_absent_at_close_has_bounded_grace() {
        let (from, to, received) = window();
        let body = br#"{"candles":[]}"#;
        let empty = decode_page(body, mapping(), from, to, received).unwrap();
        assert!(empty.awaiting_close(from, to, received, 1));
        assert!(empty.awaiting_close(from, to, (received.as_u64() + 13_999_999_999).into(), 1));
        assert!(!empty.awaiting_close(from, to, (received.as_u64() + 14_000_000_000).into(), 1));
        assert!(!empty.awaiting_close(from, to, received, 3));
        assert!(!empty.awaiting_close(from, to, (received.as_u64() - 1).into(), 1));
        let body = br#"{"candles":[{"time":"2025-02-03T07:01:00Z","open":{"units":"100"},"high":{"units":"100"},"low":{"units":"100"},"close":{"units":"100"},"volume":"1","isComplete":true}]}"#;
        let ready = decode_page(body, mapping(), from, to, received).unwrap();
        assert!(!ready.awaiting_close(from, to, received, 1));
    }

    #[rstest::rstest]
    fn provisional_candle_outside_a_completed_slot_does_not_trigger_retry() {
        let (from, to, received) = window();
        let body = br#"{"candles":[{"time":"2025-02-03T07:01:00Z","open":{},"high":{},"low":{},"close":{},"volume":"1","isComplete":false}]}"#;
        let before = UnixNanos::from(received.as_u64() - 1);
        let partial = before.to_datetime_utc();

        for (start, end, at) in [
            (from, to, before),
            (from, partial, received),
            (partial, to, received),
        ] {
            let page = decode_page(body, mapping(), start, end, at).unwrap();
            assert!(page.pending.is_empty() && page.bars.is_empty());
        }
        let empty = decode_page(br#"{"candles":[]}"#, mapping(), from, to, received).unwrap();
        assert!(empty.pending.is_empty());
    }

    #[rstest::rstest]
    #[case("2025-02-03T08:59:59.999999999Z", false)]
    #[case("2025-02-03T09:00:00Z", true)]
    #[case("2025-02-03T11:00:00Z", true)]
    fn multi_hour_history_checks_shifted_intervals(#[case] next: &str, #[case] valid: bool) {
        let row = |time| {
            json!({
                "time": time, "volume": "1", "isComplete": true,
                "open": {"units":"100"}, "high": {"units":"100"},
                "low": {"units":"100"}, "close": {"units":"100"},
            })
        };
        let body = json!({"candles": [row("2025-02-03T07:00:00Z"), row(next)]});
        let (from, _, _) = window();
        let to = "2025-02-03T13:00:00Z".parse::<Timestamp>().unwrap();
        let received = nautilus_core::datetime::try_datetime_to_unix_nanos(to).unwrap();
        let mut mapping = mapping();
        mapping.bar_type = "SBER.MOEX-2-HOUR-LAST-EXTERNAL".parse().unwrap();
        let result = decode(
            &serde_json::to_vec(&body).unwrap(),
            mapping,
            from,
            to,
            received,
        );

        if valid {
            assert_eq!(result.unwrap().len(), 2);
        } else {
            assert_eq!(
                result.unwrap_err().to_string(),
                "overlapping T-Bank candles"
            );
        }
    }

    #[rstest::rstest]
    fn complete_candle_maps_to_close_time_and_security_units() {
        let body = br#"{"candles":[{"open":{"units":"100","nano":250000000},"high":{"units":"103"},"low":{"units":"99","nano":990000000},"close":{"units":"102","nano":150000000},"volume":"3","time":"2025-02-03T07:00:00Z","isComplete":true},{"open":{},"high":{},"low":{},"close":{},"volume":"1","time":"2025-02-03T07:01:00Z","isComplete":false}]}"#;
        let (from, to, received) = window();
        let bars = decode(body, mapping(), from, to, received).unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].open.as_decimal(), Decimal::new(10025, 2));
        assert_eq!(bars[0].volume.as_decimal(), Decimal::from(30));
        assert_eq!(
            bars[0].ts_event.as_u64(),
            received.as_u64() - 60_000_000_000
        );
        assert_eq!(bars[0].ts_init, received);
        let mut incompatible = mapping();
        incompatible.price_precision = 1;
        assert!(decode(body, incompatible, from, to, received).is_err());
    }

    #[rstest::rstest]
    fn complete_flag_does_not_make_future_candle_available() {
        let body = br#"{"candles":[{"open":{"units":"100"},"high":{"units":"100"},"low":{"units":"100"},"close":{"units":"100"},"volume":"1","time":"2025-02-03T07:01:00Z","isComplete":true}]}"#;
        let (from, to, _) = window();
        let received = nautilus_core::datetime::try_datetime_to_unix_nanos(
            "2025-02-03T07:01:30Z".parse::<Timestamp>().unwrap(),
        )
        .unwrap();
        assert!(
            decode(body, mapping(), from, to, received)
                .unwrap()
                .is_empty()
        );
    }

    #[rstest::rstest]
    #[case("2-MINUTE", "CANDLE_INTERVAL_2_MIN", 6)]
    #[case("3-MINUTE", "CANDLE_INTERVAL_3_MIN", 7)]
    #[case("2-HOUR", "CANDLE_INTERVAL_2_HOUR", 10)]
    #[case("4-HOUR", "CANDLE_INTERVAL_4_HOUR", 11)]
    fn candle_repair_pages_preserve_the_stream_grid(
        #[case] period: &str,
        #[case] rest: &str,
        #[case] stream: i32,
    ) {
        let mapping = BarMapping {
            bar_type: format!("SBER.MOEX-{period}-LAST-EXTERNAL").parse().unwrap(),
            ..mapping()
        };
        let minutes = mapping.minutes().unwrap();
        assert_eq!(interval(minutes).unwrap(), rest);
        assert_eq!(crate::market_stream::interval(minutes).unwrap(), stream);
        let from: Timestamp = "2025-02-03T05:01:30Z".parse().unwrap();
        let to: Timestamp = "2025-02-04T06:00:00Z".parse().unwrap();
        let pages = history_windows(mapping, from, to, 3).unwrap();
        let step = i128::try_from(minutes).unwrap() * 60_000_000_000;
        assert_eq!(pages.len(), 3);

        for pair in pages.windows(2) {
            assert_eq!(pair[0].1, pair[1].0);
            assert_eq!(pair[0].1.as_nanosecond() % step, 0);
        }
        assert!(history_windows(mapping, from, to, 2).is_err());
    }

    #[rstest::rstest]
    #[case("2-HOUR")]
    #[case("4-HOUR")]
    fn shifted_candle_grid_preserves_combined_page_budget(#[case] period: &str) {
        let mapping = BarMapping {
            bar_type: format!("SBER.MOEX-{period}-LAST-EXTERNAL").parse().unwrap(),
            ..mapping()
        };
        let start = "2025-02-03T07:00:00Z".parse().unwrap();
        let cut = "2025-02-03T19:00:00Z".parse().unwrap();
        let end = "2025-02-04T07:00:00Z".parse().unwrap();
        let pages = history_windows_on_grid(mapping, start, end, 2, start).unwrap();
        assert_eq!(pages, [(start, cut), (cut, end)]);
        assert!(history_windows_on_grid(mapping, start, end, 1, start).is_err());
        assert!(history_windows(mapping, start, end, 2).is_err());
    }

    #[rstest::rstest]
    fn long_history_partitions_without_gaps_and_preflights_budget() {
        let from: Timestamp = "2025-02-03T07:00:30Z".parse().unwrap();
        let to: Timestamp = "2025-02-04T08:00:30Z".parse().unwrap();
        let windows = history_windows(mapping(), from, to, 3).unwrap();
        assert_eq!(windows.len(), 3);
        assert_eq!(windows.first().unwrap().0, from);
        assert_eq!(windows.last().unwrap().1, to);
        assert!(windows.windows(2).all(|pair| pair[0].1 == pair[1].0));
        assert!(
            windows
                .iter()
                .all(|(a, b)| b.as_nanosecond() - a.as_nanosecond() <= 43_200_000_000_000)
        );
        assert!(
            windows[..2]
                .iter()
                .all(|(_, b)| b.as_nanosecond() % 60_000_000_000 == 0)
        );
        assert!(history_windows(mapping(), from, to, 2).is_err());
        assert!(history_windows(mapping(), to, from, 3).is_err());
    }

    #[rstest::rstest]
    fn hourly_history_keeps_utc_cuts_and_separate_repair_budget() {
        let hourly = BarMapping {
            bar_type: "SBER.MOEX-1-HOUR-LAST-EXTERNAL".parse().unwrap(),
            ..mapping()
        };
        let from = "2026-01-01T00:01:00Z".parse().unwrap();
        let to = "2026-04-11T00:00:00Z".parse().unwrap();
        let pages = history_windows(hourly, from, to, 4).unwrap();
        assert_eq!(pages.len(), 4);
        assert_eq!(pages[0], (from, "2026-01-31T00:00:00Z".parse().unwrap()));
        assert_eq!(pages.last().unwrap().1, to);
        assert!(pages.windows(2).all(|pair| pair[0].1 == pair[1].0));
        assert!(history_windows(hourly, from, to, 3).is_err());
        assert!(history_windows_on_grid(hourly, from, to, 4, from).is_err());
        assert!(archive_windows(mapping(), from, to, 4, true).is_err());
    }

    #[rstest::rstest]
    #[case(false, 26)]
    #[case(true, 1)]
    fn hourly_archive_layout_binds_page_boundaries(#[case] extended: bool, #[case] count: usize) {
        let hourly = BarMapping {
            bar_type: "SBER.MOEX-1-HOUR-LAST-EXTERNAL".parse().unwrap(),
            ..mapping()
        };
        let from = "2026-01-01T00:00:00Z".parse().unwrap();
        let to = "2026-01-14T00:00:00Z".parse().unwrap();
        let env = Environment::Sandbox;
        let bytes = br#"{"candles":[]}"#;
        let pages = archive_windows(hourly, from, to, count, extended).unwrap();
        assert_eq!(pages.len(), count);
        let history = CandleHistory {
            bars: vec![],
            evidence: pages
                .into_iter()
                .map(|(from, to)| CandleEvidence {
                    environment: env,
                    instrument: "uid".into(),
                    interval: interval(60).unwrap().into(),
                    from,
                    to,
                    received_at: nautilus_core::datetime::try_datetime_to_unix_nanos(to).unwrap(),
                    sha256: evidence_digest(bytes),
                    bytes: bytes.to_vec(),
                })
                .collect(),
        };
        let (digest, mut blob) = history.to_archive(env, "uid", hourly, from, to).unwrap();
        assert_eq!(&blob[..8], if extended { b"TBHIST02" } else { b"TBHIST01" });
        let load = |data: &[u8]| {
            CandleHistory::from_archive(data, &evidence_digest(data), env, "uid", hourly, from, to)
        };
        let restored = load(&blob).unwrap();
        assert_eq!(restored.evidence.len(), count);
        assert_eq!(
            restored.to_archive(env, "uid", hourly, from, to).unwrap(),
            (digest, blob.clone())
        );
        blob[7] = if extended { b'1' } else { b'2' };
        assert!(load(&blob).is_err());
    }

    #[rstest::rstest]
    fn portable_archive_preserves_observations_and_checks_simulated_clocks() {
        let (from, to, received_at) = window();
        let bytes = br#"{"candles":[{"open":{"units":"100"},"high":{"units":"100"},"low":{"units":"100"},"close":{"units":"100"},"volume":"3","time":"2025-02-03T07:00:00Z","isComplete":true}]}"#.to_vec();
        let env = Environment::Sandbox;
        let history = CandleHistory {
            bars: decode(&bytes, mapping(), from, to, received_at).unwrap(),
            evidence: vec![CandleEvidence {
                environment: env,
                instrument: "uid".into(),
                interval: interval(1).unwrap().into(),
                from,
                to,
                received_at,
                sha256: evidence_digest(&bytes),
                bytes,
            }],
        };
        let (digest, mut archive) = history.to_archive(env, "uid", mapping(), from, to).unwrap();
        let load = |bytes: &[u8], id: &str, digest: &str| {
            CandleHistory::from_archive(bytes, digest, env, id, mapping(), from, to)
        };
        assert!(load(&archive, "other", &digest).is_err());
        let restored = load(&archive, "uid", &digest).unwrap();
        let simulate = |delay| {
            restored.replay_with_availability(
                env,
                "uid",
                mapping(),
                from,
                to,
                ReplayAvailability::AssumedDelayNs(delay),
            )
        };
        let simulated = simulate(1_000_000_000).unwrap();
        assert_eq!(
            simulated[0].ts_init.as_u64(),
            simulated[0].ts_event.as_u64() + 1_000_000_000
        );
        assert_eq!(simulated[0].volume, history.bars[0].volume);
        assert!(simulate(u64::MAX).is_err());
        assert_eq!(
            restored.replay(env, "uid", mapping(), from, to).unwrap()[0].ts_init,
            received_at
        );
        assert_eq!(
            restored
                .to_archive(env, "uid", mapping(), from, to)
                .unwrap()
                .0,
            digest
        );
        archive.push(0);
        assert!(load(&archive, "uid", &digest).is_err());
        assert!(load(&archive, "uid", &evidence_digest(&archive)).is_err());
    }

    #[rstest::rstest]
    fn evidence_replay_rejects_tampering_and_wrong_environment() {
        let (from, to, received_at) = window();
        let bytes = br#"{"candles":[]}"#.to_vec();
        let page = CandleEvidence {
            environment: Environment::Sandbox,
            instrument: "uid".into(),
            interval: interval(1).unwrap().into(),
            from,
            to,
            received_at,
            sha256: evidence_digest(&bytes),
            bytes,
        };
        let mut history = CandleHistory {
            bars: vec![],
            evidence: vec![page],
        };
        assert!(
            history
                .replay(Environment::Sandbox, "uid", mapping(), from, to)
                .unwrap()
                .is_empty()
        );
        assert!(
            history
                .replay(Environment::Production, "uid", mapping(), from, to)
                .is_err()
        );
        assert!(
            history
                .replay(Environment::Sandbox, "other", mapping(), from, to)
                .is_err()
        );
        #[cfg(unix)]
        {
            let dir = tempfile::tempdir().unwrap();
            let digest = history
                .persist(dir.path(), Environment::Sandbox, "uid", mapping(), from, to)
                .unwrap();
            assert_eq!(
                history
                    .persist(dir.path(), Environment::Sandbox, "uid", mapping(), from, to)
                    .unwrap(),
                digest
            );
            let loaded = CandleHistory::load(
                dir.path(),
                &digest,
                Environment::Sandbox,
                "uid",
                mapping(),
                from,
                to,
            )
            .unwrap();
            assert_eq!(loaded.evidence[0].bytes, history.evidence[0].bytes);
            assert!(
                CandleHistory::load(
                    dir.path(),
                    &digest,
                    Environment::Production,
                    "uid",
                    mapping(),
                    from,
                    to
                )
                .is_err()
            );
            std::fs::write(dir.path().join(format!("{digest}.tbhist")), b"broken").unwrap();
            assert!(
                CandleHistory::load(
                    dir.path(),
                    &digest,
                    Environment::Sandbox,
                    "uid",
                    mapping(),
                    from,
                    to
                )
                .is_err()
            );
            assert!(
                history
                    .persist(dir.path(), Environment::Sandbox, "uid", mapping(), from, to)
                    .is_err()
            );
        }
        history.evidence[0].bytes.push(b' ');
        assert!(
            history
                .replay(Environment::Sandbox, "uid", mapping(), from, to)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn repair_decodes_each_candle_with_its_opening_terms_across_retries() {
        let (from, to, received) = window();
        let change = "2025-02-03T07:01:00Z".parse().unwrap();
        let old = DatedCandleWindow {
            from,
            to: change,
            mapping: mapping(),
            terms_id: "old".into(),
            source_sha256: "a".repeat(64),
            price_increment: Decimal::new(1, 2),
        };
        let new = DatedCandleWindow {
            from: change,
            to,
            mapping: BarMapping {
                volume_multiplier: Decimal::ONE,
                price_precision: 3,
                ..mapping()
            },
            terms_id: "new".into(),
            source_sha256: "b".repeat(64),
            price_increment: Decimal::new(5, 3),
        };
        let segments = [old, new];
        let row = |time: Timestamp, nano, complete| {
            let price = json!({"units":"100","nano":nano});
            json!({"time":time.to_string(),"isComplete":complete,"volume":"3",
                "open":price,"high":price,"low":price,"close":price})
        };
        let decode = |rows, windows: &[DatedCandleWindow]| {
            let body = serde_json::to_vec(&json!({"candles":rows})).unwrap();
            decode_candles(&body, mapping(), from, to, received, Some(windows))
        };
        let first = row(from, 10_000_000, true);
        let last = row(change, 5_000_000, true);
        let pending = decode(vec![first.clone(), row(change, 0, false)], &segments).unwrap();
        assert_eq!(pending.pending, [received]);
        let complete = decode(vec![first.clone(), last.clone()], &segments).unwrap();
        complete.verify_followup(&pending).unwrap();
        assert_eq!(complete.bars[0].volume.as_decimal(), Decimal::from(30));
        assert_eq!(complete.bars[1].volume.as_decimal(), Decimal::from(3));
        assert_eq!(
            complete.bars[1].close.as_decimal(),
            Decimal::new(100_005, 3)
        );
        assert!(decode(vec![first.clone(), row(change, 6_000_000, true)], &segments).is_err());
        assert!(decode(vec![first], &segments[1..]).is_err());
        assert!(decode(vec![last.clone()], &segments[..1]).is_err());
        let revised = decode(vec![row(from, 20_000_000, true), last], &segments).unwrap();
        assert!(revised.verify_followup(&pending).is_err());
    }

    #[rstest::rstest]
    fn dated_history_uses_published_lot_changes_without_lookahead() {
        use nautilus_core::datetime::try_datetime_to_unix_nanos;
        use nautilus_model::financial::{
            DatedTerms, MarginRates, MoneyTerms, QuoteConvention, TermsBook,
        };
        let (from, to, _) = window();
        let start = try_datetime_to_unix_nanos(from).unwrap();
        let change =
            try_datetime_to_unix_nanos("2025-02-03T07:01:00Z".parse::<Timestamp>().unwrap())
                .unwrap();
        let term = |id: &str, effective_from, effective_to, available_at, lot| DatedTerms {
            id: id.into(),
            instrument: mapping().bar_type.instrument_id(),
            effective_from,
            effective_to,
            available_at,
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: "RUB".parse().unwrap(),
                lot_size: Decimal::from(lot),
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        };
        let first = term("old", start, Some(change), start, 10_i64);
        let second = term("new", change, None, change, 1_i64);
        let book = TermsBook::new(vec![first.clone(), second.clone()]).unwrap();
        let windows = dated_history_windows(mapping(), &book, from, to, 2).unwrap();
        assert_eq!(windows.len(), 2);
        assert_eq!(windows[0].mapping.volume_multiplier, Decimal::TEN);
        assert_eq!(windows[1].mapping.volume_multiplier, Decimal::ONE);
        assert_eq!(windows[1].terms_id, "new");
        assert!(dated_history_windows(mapping(), &book, from, to, 1).is_err());
        // A live repair has one transport page and two economic segments.
        assert_eq!(
            history_windows_on_grid(mapping(), from, to, 1, from)
                .unwrap()
                .len(),
            1
        );
        let segments = dated_segments_on_grid(mapping(), &book, from, to, from).unwrap();
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[0].to, segments[1].from);
        assert_eq!(segments[1].terms_id, "new");
        let shifted = BarMapping {
            bar_type: "SBER.MOEX-4-HOUR-LAST-EXTERNAL".parse().unwrap(),
            ..mapping()
        };
        let shifted_book = |hour: u64| {
            let at = (start.as_u64() + hour * 3_600_000_000_000_u64).into();
            TermsBook::new(vec![
                term("old", start, Some(at), start, 10_i64),
                term("new", at, None, at, 1_i64),
            ])
            .unwrap()
        };
        let end = "2025-02-04T07:00:00Z".parse().unwrap();
        let pages =
            dated_windows_on_grid(shifted, &shifted_book(12_u64), from, end, 2, from).unwrap();
        assert_eq!(pages.len(), 2);
        assert_eq!(pages[0].to, pages[1].from);
        assert_eq!(pages[1].mapping.volume_multiplier, Decimal::ONE);
        // Midnight UTC grid alignment alone would allow a mid-candle change.
        assert!(dated_windows_on_grid(shifted, &shifted_book(1_u64), from, end, 4, from).is_err());

        let late = DatedTerms {
            available_at: (change.as_u64() + 1).into(),
            ..second
        };
        let book = TermsBook::new(vec![first, late]).unwrap();
        assert!(dated_history_windows(mapping(), &book, from, to, 2).is_err());
    }

    #[rstest::rstest]
    #[case("2025-02-02T00:00:00Z")]
    #[case("2025-02-04T00:00:00Z")]
    #[case("2025-02-03T08:00:00Z")]
    fn schedule_rejects_misdated_day_even_with_valid_digest(#[case] date: &str) {
        let (from, to, received_at) = window();
        let bytes = serde_json::to_vec(&json!({"exchanges": [{
            "exchange": "MOEX",
            "days": [{"date": date, "isTradingDay": false}]
        }]}))
        .unwrap();
        let evidence = TradingScheduleEvidence {
            environment: Environment::Sandbox,
            exchange: "MOEX".into(),
            from,
            to,
            received_at,
            sha256: evidence_digest(&bytes),
            bytes,
        };
        assert!(evidence.days().is_err());
        assert!(evidence.to_archive().is_err());
    }

    #[rstest::rstest]
    fn schedule_retains_explicit_interval_types_and_rejects_corruption() {
        let (from, to, received_at) = window();
        let bytes = br#"{"exchanges":[{"exchange":"MOEX","days":[{"date":"2025-02-03T00:00:00Z","isTradingDay":true,"intervals":[{"type":"provider-type","interval":{"startTs":"2025-02-03T07:00:00Z","endTs":"2025-02-03T07:02:00Z"}}]}]}]}"#.to_vec();
        let mut evidence = TradingScheduleEvidence {
            environment: Environment::Sandbox,
            exchange: "MOEX".into(),
            from,
            to,
            received_at,
            sha256: evidence_digest(&bytes),
            bytes,
        };
        let days = evidence.days().unwrap();
        assert_eq!(days.len(), 1);
        assert_eq!(days[0].intervals[0].kind, "provider-type");
        let (digest, archive) = evidence.to_archive().unwrap();
        let restore = |env, exchange, start, end| {
            TradingScheduleEvidence::from_archive(&archive, &digest, env, exchange, start, end)
        };
        let sandbox = Environment::Sandbox;
        let restored = restore(sandbox, "moex", from, to).unwrap();
        assert_eq!(restored.bytes, evidence.bytes);
        assert_eq!(restored.received_at, evidence.received_at);
        assert_eq!(restored.to_archive().unwrap().1, archive);
        assert!(restore(sandbox, "MOEX_FX", from, to).is_err());
        assert!(restore(Environment::Production, "MOEX", from, to).is_err());
        assert!(restore(sandbox, "MOEX", from, from).is_err());
        assert!(restore(sandbox, "MOEX", to, to).is_err());
        assert!(
            TradingScheduleEvidence::from_archive(
                &archive,
                &evidence.sha256,
                sandbox,
                "MOEX",
                from,
                to,
            )
            .is_err()
        );
        #[cfg(unix)]
        {
            let dir = tempfile::tempdir().unwrap();
            let hash = evidence.persist(dir.path()).unwrap();
            assert_eq!(hash, digest);
            assert_eq!(evidence.persist(dir.path()).unwrap(), hash);
            let restored =
                TradingScheduleEvidence::load(dir.path(), &hash, Environment::Sandbox, "MOEX")
                    .unwrap();
            assert!(
                TradingScheduleEvidence::load(dir.path(), &hash, Environment::Sandbox, "moex")
                    .is_ok()
            );
            assert!(
                TradingScheduleEvidence::load(dir.path(), &hash, Environment::Sandbox, "MOEX_FX")
                    .is_err()
            );
            assert_eq!(restored.bytes, evidence.bytes);
            assert_eq!(restored.received_at, evidence.received_at);
            assert!(
                TradingScheduleEvidence::load(dir.path(), &hash, Environment::Production, "MOEX")
                    .is_err()
            );
            std::fs::write(dir.path().join(format!("{hash}.tbschedule")), b"broken").unwrap();
            assert!(
                TradingScheduleEvidence::load(dir.path(), &hash, Environment::Sandbox, "MOEX")
                    .is_err()
            );
            assert!(evidence.persist(dir.path()).is_err());
        }
        evidence.exchange = "SPB".into();
        assert!(evidence.days().is_err());
        evidence.exchange = "MOEX".into();
        evidence.bytes.push(b' ');
        assert!(evidence.days().is_err());
    }

    #[rstest::rstest]
    fn direct_lookups_keep_reference_pacing_and_leave_the_original_policy_intact() {
        let client = TBankClient::new(Environment::Production, "fixture".into(), 1).unwrap();
        let direct = client.clone().with_direct_lookups();
        assert!(!client.direct_lookups);
        assert!(direct.direct_lookups);
        assert_eq!(client.environment(), direct.environment());
        assert!(client.reference_pacer.shares_clock(&direct.reference_pacer));
    }

    #[rstest::rstest]
    fn read_transport_retry_excludes_mutations_and_repeated_failures() {
        let dropped = HttpClientError::TransportError("connection closed".into());
        let timeout = HttpClientError::TimeoutError("timeout".into());

        for (service, method) in [
            ("MarketDataService", "GetCandles"),
            ("SandboxService", "GetSandboxOrderPrice"),
            ("OrdersService", "GetMaxLots"),
            ("SandboxService", "GetSandboxMaxLots"),
            ("OrdersService", "GetOrderPrice"),
            ("InstrumentsService", "GetInstrumentBy"),
            ("InstrumentsService", "StructuredNoteBy"),
            ("InstrumentsService", "BondBy"),
            ("InstrumentsService", "GetAccruedInterests"),
            ("InstrumentsService", "GetBondEvents"),
            ("InstrumentsService", "Bonds"),
        ] {
            assert!(retry_read_transport(service, method, false, 0, &dropped));
            assert!(retry_read_transport(service, method, false, 0, &timeout));
            assert!(!retry_read_transport(service, method, true, 0, &timeout));
            assert!(!retry_read_transport(service, method, false, 1, &dropped));
            assert!(!retry_read_transport(
                service,
                method,
                false,
                0,
                &HttpClientError::Error("invalid response".into())
            ));
        }

        for (service, method) in [
            ("MarketDataService", "GetOrderBook"),
            ("OrdersService", "GetCandles"),
            ("SandboxService", "PostSandboxOrder"),
            ("OrdersService", "ReplaceOrder"),
            ("OrdersService", "CancelOrder"),
            ("OperationsService", "GetBrokerReport"),
            ("InstrumentsService", "UnknownMethod"),
        ] {
            assert!(!retry_read_transport(service, method, false, 0, &timeout));
        }
    }

    #[rstest::rstest]
    fn retries_are_explicitly_read_only() {
        assert_eq!(
            request_policy("MarketDataService", "GetTradingStatuses"),
            (RequestClass::Market, true)
        );
        assert_eq!(
            request_policy("MarketDataService", "GetCandles"),
            (RequestClass::Market, true)
        );
        assert_eq!(
            request_policy("InstrumentsService", "TradingSchedules"),
            (RequestClass::Reference, true)
        );

        assert_eq!(
            request_policy("InstrumentsService", "GetFuturesMargin"),
            (RequestClass::Reference, true)
        );
        assert_eq!(
            request_policy("OrdersService", "GetFuturesMargin"),
            (RequestClass::Execution, false)
        );

        for method in [
            "PostOrder",
            "CancelOrder",
            "ReplaceOrder",
            "PostSandboxOrder",
            "SandboxPayIn",
        ] {
            assert_eq!(
                request_policy("SandboxService", method),
                (RequestClass::Execution, false)
            );
            assert_eq!(
                request_policy("OrdersService", method),
                (RequestClass::Execution, false)
            );
        }

        for method in [
            "GetSandboxOrderState",
            "GetSandboxOrderPrice",
            "GetSandboxOrders",
            "GetSandboxOperationsByCursor",
            "GetSandboxPortfolio",
            "GetSandboxPositions",
        ] {
            assert_eq!(
                request_policy("SandboxService", method),
                (RequestClass::Execution, true)
            );
        }
        assert_eq!(
            request_policy("SandboxService", "CancelSandboxOrder"),
            (RequestClass::Execution, false)
        );
        assert_eq!(
            request_policy("SandboxService", "UnknownMethod"),
            (RequestClass::Execution, false)
        );
        assert_eq!(
            request_policy("MarketDataService", "UnknownMethod"),
            (RequestClass::Market, false)
        );
    }

    fn response(status: u16) -> HttpResponse {
        HttpResponse {
            status: HttpStatus::try_from(status).unwrap(),
            headers: HashMap::new(),
            body: "{}".into(),
        }
    }

    #[rstest::rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn full_catalog_restarts_once_after_exhausted_transport(#[case] recover: bool) {
        let start = tokio::time::Instant::now();
        let mut reads = 0;
        let catalog = json!({"instruments": [{"uid": "fixture"}]});
        let result = load_full_catalog(|| {
            reads += 1;
            ready(if reads == 2 && recover {
                Ok(catalog.clone())
            } else {
                Err(CatalogTransportInterrupted.into())
            })
        })
        .await;
        assert_eq!(reads, 2);
        assert!(start.elapsed() >= Duration::from_secs(4));

        if recover {
            assert_eq!(result.unwrap(), catalog);
        } else {
            assert!(result.unwrap_err().is::<CatalogTransportInterrupted>());
        }
    }

    #[tokio::test]
    async fn full_catalog_propagates_untyped_errors_without_restart() {
        let mut reads = 0;
        let result = load_full_catalog(|| {
            reads += 1;
            ready(Err(anyhow::anyhow!("T-Bank transport failure")))
        })
        .await;
        assert_eq!(reads, 1);
        assert!(result.is_err());
    }

    #[rstest::rstest]
    #[case(206, None, false)]
    #[case(204, None, false)]
    #[case(200, Some("Content-Range"), false)]
    #[case(200, Some("content-range"), true)]
    #[tokio::test]
    async fn reject_incomplete_rpc_success(
        #[case] status: u16,
        #[case] header: Option<&str>,
        #[case] command: bool,
    ) {
        let client = TBankClient::new(Environment::Production, "fixture".into(), 1).unwrap();
        let (service, method) = if command {
            ("OrdersService", "PostOrder")
        } else {
            ("InstrumentsService", "Bonds")
        };
        let mut attempts = 0;
        let error = client
            .send_with_retry(service, method, &json!({}), command, || {
                attempts += 1;
                let mut reply = response(status);
                if let Some(key) = header {
                    reply.headers.insert(key.into(), "private".into());
                }
                ready(Ok(reply))
            })
            .await
            .unwrap_err();
        assert_eq!(attempts, 1);
        assert_eq!(error.to_string(), "incomplete T-Bank RPC response");
        assert!(!error.is::<CatalogTransportInterrupted>());
    }

    #[rstest::rstest]
    #[case("OrdersService", "GetMaxLots", 500, 200)]
    #[case("OperationsService", "GetPositions", 502, 502)]
    #[case("SandboxService", "GetSandboxOrderPrice", 504, 500)]
    #[tokio::test]
    async fn transient_http_read_retries_once(
        #[case] service: &str,
        #[case] method: &str,
        #[case] first: u16,
        #[case] second: u16,
    ) {
        let client = TBankClient::new(Environment::Sandbox, "fixture".into(), 1).unwrap();
        let start = tokio::time::Instant::now();
        let mut attempts = [first, second].into_iter();
        let result = client
            .send_with_retry(service, method, &json!({}), false, || {
                ready(Ok(response(attempts.next().unwrap())))
            })
            .await
            .unwrap();
        assert_eq!(result.status.as_u16(), second);
        assert!(attempts.next().is_none());
        assert!(start.elapsed() >= Duration::from_secs(2));
    }

    #[rstest::rstest]
    #[case("Shares", true)]
    #[case("Bonds", true)]
    #[case("ShareBy", false)]
    #[case("GetBondEvents", false)]
    #[tokio::test]
    async fn catalog_interruption_requires_exhausted_list_transport(
        #[case] method: &str,
        #[case] catalog: bool,
    ) {
        let client = TBankClient::new(Environment::Production, "fixture".into(), 1).unwrap();
        let mut attempts = 0;
        let error = client
            .send_with_retry("InstrumentsService", method, &json!({}), false, || {
                attempts += 1;
                ready(Err(HttpClientError::TimeoutError("private request".into())))
            })
            .await
            .err()
            .unwrap();
        assert_eq!(attempts, 2);
        assert_eq!(error.is::<CatalogTransportInterrupted>(), catalog);
        assert_eq!(error.to_string(), "T-Bank transport failure");
    }

    #[tokio::test]
    async fn catalog_gateway_error_then_timeout_does_not_trigger_direct_recovery() {
        let client = TBankClient::new(Environment::Sandbox, "fixture".into(), 1).unwrap();
        let mut attempts = [
            Ok(response(502)),
            Err(HttpClientError::TransportError("dropped".into())),
        ]
        .into_iter();
        let error = client
            .send_with_retry("InstrumentsService", "Shares", &json!({}), false, || {
                ready(attempts.next().unwrap())
            })
            .await
            .err()
            .unwrap();
        assert!(attempts.next().is_none());
        assert!(!error.is::<CatalogTransportInterrupted>());
    }

    #[tokio::test]
    async fn candle_repair_shares_one_reserve_read_across_pages() {
        let client = TBankClient::new(Environment::Production, "fixture".into(), 1).unwrap();
        let mut attempts = 0;
        let timeout = client
            .send_with_retry("MarketDataService", "GetCandles", &json!({}), false, || {
                attempts += 1;
                ready(Err(HttpClientError::TimeoutError("private request".into())))
            })
            .await
            .err()
            .unwrap();
        assert_eq!(attempts, 2);
        assert_eq!(timeout.to_string(), "T-Bank transport failure");
        let (from, to, received_at) = window();
        let bytes = br#"{"candles":[]}"#.to_vec();
        let page = CandleEvidence {
            environment: Environment::Production,
            instrument: "uid".into(),
            interval: interval(1).unwrap().into(),
            from,
            to,
            received_at,
            sha256: evidence_digest(&bytes),
            bytes,
        };
        let mut pages = CandlePages::repair(None);
        let mut results = [Err(timeout), Ok(page)].into_iter();
        let start = tokio::time::Instant::now();
        let recovered = pages.read(|| ready(results.next().unwrap())).await.unwrap();
        assert_eq!(recovered.from, from);
        assert!(start.elapsed() >= Duration::from_secs(4));
        let mut calls = 0;
        assert!(
            pages
                .read(|| {
                    calls += 1;
                    ready(Err(CandleTransportInterrupted.into()))
                })
                .await
                .is_err()
        );
        assert_eq!(calls, 1);
    }

    #[tokio::test]
    async fn candle_repair_excludes_http_errors_and_stops_on_cancellation() {
        let mut pages = CandlePages::repair(None);
        let mut calls = 0;
        let error = pages
            .read(|| {
                calls += 1;
                ready(Err(TBankHttpStatus(401, None).into()))
            })
            .await
            .unwrap_err();
        assert!(error.is::<TBankHttpStatus>());
        assert_eq!(calls, 1);
        let interrupted = || ready(Err(CandleTransportInterrupted.into()));
        assert!(CandlePages::default().read(interrupted).await.is_err());
        assert!(
            tokio::time::timeout(
                Duration::from_millis(50),
                pages.read(|| {
                    calls += 1;
                    interrupted()
                })
            )
            .await
            .is_err()
        );
        assert_eq!(calls, 2);
    }

    #[tokio::test]
    async fn order_slot_excludes_cloned_reads_until_dispatch_or_abandonment() {
        let mut client = TBankClient::new(Environment::Production, "fixture".into(), 1).unwrap();
        client.execution_pacer = crate::common::RequestPacer::new(Duration::ZERO);
        let peer = client.clone();
        let slot = client.reserve_order().await;
        slot.verify(&peer).unwrap();
        assert!(!peer.execution_pacer.try_acquire());
        assert!(peer.market_pacer.try_acquire());
        assert!(peer.reference_pacer.try_acquire());
        let body = json!({});
        let read = peer.send_with_retry("OrdersService", "GetOrderState", &body, false, || {
            ready(Ok(response(200)))
        });
        tokio::pin!(read);
        tokio::select! {
            biased;
            _ = &mut read => panic!("read overtook the final admission"),
            () = tokio::task::yield_now() => {}
        }
        drop(slot);
        assert!(read.await.unwrap().status.is_success());
        let slot = client.reserve_order().await;
        slot.permit.start();
        assert!(peer.execution_pacer.try_acquire());
    }

    #[tokio::test]
    async fn order_slot_charges_only_the_final_send_after_account_checks() {
        let mut client = TBankClient::new(Environment::Production, "fixture".into(), 1).unwrap();
        client.execution_pacer = crate::common::RequestPacer::new(Duration::from_secs(60));
        let peer = client.clone();
        // A preliminary wait precedes DAY inventory checks on the same lane.
        drop(client.reserve_order().await);
        assert!(peer.execution_pacer.try_acquire());
        let wait = client.reserve_order();
        tokio::pin!(wait);
        tokio::select! {
            biased;
            _ = &mut wait => panic!("final send skipped the account read interval"),
            () = tokio::task::yield_now() => {}
        }

        let fresh = TBankClient::new(Environment::Sandbox, "fixture".into(), 1).unwrap();
        let slot = fresh.reserve_order().await;
        slot.permit.start();
        assert!(!fresh.execution_pacer.try_acquire());
    }

    #[tokio::test]
    async fn transient_read_keeps_order_lane_available_and_respects_cancellation() {
        let client = TBankClient::new(Environment::Production, "fixture".into(), 1).unwrap();
        let body = json!({});
        let mut attempts = 0;
        let started = tokio::sync::Notify::new();
        {
            let read =
                client.send_with_retry("OrdersService", "GetOrderPrice", &body, false, || {
                    attempts += 1;
                    started.notify_one();
                    let mut reply = response(500);
                    reply
                        .headers
                        .insert("retry-after".to_string(), "30".to_string());
                    ready(Ok(reply))
                });
            tokio::pin!(read);
            tokio::select! {
                () = started.notified() => {}
                _ = &mut read => panic!("read did not wait for retry"),
            }
            let cancel =
                client.send_with_retry("OrdersService", "CancelOrder", &body, true, || {
                    ready(Ok(response(200)))
                });
            let result = tokio::time::timeout(Duration::from_secs(5), cancel)
                .await
                .unwrap()
                .unwrap();
            assert!(result.status.is_success());
        }
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn transient_http_never_replays_commands_or_report_generation() {
        for (service, method, intent, body) in [
            ("OrdersService", "PostOrder", true, json!({})),
            ("OrdersService", "ReplaceOrder", true, json!({})),
            ("OrdersService", "CancelOrder", true, json!({})),
            ("OrdersService", "GetOrderPrice", true, json!({})),
            ("SandboxService", "PostSandboxOrder", true, json!({})),
            ("SandboxService", "SandboxPayIn", false, json!({})),
            ("SandboxService", "OpenSandboxAccount", false, json!({})),
            ("SandboxService", "CloseSandboxAccount", false, json!({})),
            ("SandboxService", "UnknownMethod", false, json!({})),
            (
                "OperationsService",
                "GetBrokerReport",
                false,
                json!({"generateBrokerReportRequest": {}}),
            ),
            (
                "OperationsService",
                "GetBrokerReport",
                false,
                json!({"getBrokerReportRequest": {}, "generateBrokerReportRequest": {}}),
            ),
        ] {
            let client = TBankClient::new(Environment::Sandbox, "fixture".into(), 1).unwrap();
            let mut attempts = 0;
            let result = client
                .send_with_retry(service, method, &body, intent, || {
                    attempts += 1;
                    ready(Ok(response(500)))
                })
                .await
                .unwrap();
            assert_eq!(attempts, 1, "{method}");
            assert_eq!(result.status.as_u16(), 500);
        }
    }

    #[tokio::test]
    async fn read_stops_on_long_retry_after_and_preserves_business_status() {
        for (status, delay) in [(500, "61"), (400, "1"), (401, "1"), (501, "1")] {
            let client = TBankClient::new(Environment::Production, "fixture".into(), 1).unwrap();
            let mut attempts = 0;
            let result = client
                .send_with_retry("OrdersService", "GetMaxLots", &json!({}), false, || {
                    attempts += 1;
                    let mut reply = response(status);
                    reply
                        .headers
                        .insert("retry-after".to_string(), delay.to_string());
                    ready(Ok(reply))
                })
                .await
                .unwrap();
            assert_eq!(attempts, 1);
            assert_eq!(result.status.as_u16(), status);
        }
    }

    #[tokio::test]
    async fn production_transport_refuses_mutations_before_http() {
        let client = TBankClient::new(
            Environment::Production,
            "unused-fixture-token".to_owned().into(),
            1,
        )
        .unwrap();

        for (service, method) in [
            ("OrdersService", "PostOrder"),
            ("OrdersService", "CancelOrder"),
            ("OrdersService", "ReplaceOrder"),
            ("SandboxService", "GetSandboxOrders"),
        ] {
            let error = client.post(service, method, json!({})).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("allows only explicitly supported read operations")
            );
        }
    }

    #[rstest::rstest]
    fn business_status_requires_exact_endpoint_and_provider_code() {
        let disabled = br#"{"code":3,"description":"30051"}"#;
        let pending = br#"{"code":3,"description":"30058"}"#;
        assert_eq!(
            business_error("UsersService", "GetMarginAttributes", 400, disabled),
            Some(BusinessError::MarginDisabled)
        );
        assert_eq!(
            business_error("OperationsService", "GetBrokerReport", 400, pending),
            Some(BusinessError::ReportPending)
        );
        assert_eq!(
            business_error("UsersService", "GetMarginAttributes", 403, disabled),
            None
        );
        assert_eq!(
            business_error("OrdersService", "PostOrder", 400, disabled),
            None
        );
        assert_eq!(
            business_error("UsersService", "GetMarginAttributes", 400, pending),
            None
        );
    }

    #[rstest::rstest]
    fn quotation_exact_and_signed() {
        let q: Quotation = serde_json::from_str(r#"{"units":"-12","nano":-345678901}"#).unwrap();
        assert_eq!(q.decimal().unwrap().to_string(), "-12.345678901");
        let bad: Quotation = serde_json::from_str(r#"{"units":"-12","nano":1}"#).unwrap();
        assert!(bad.decimal().is_err());
    }

    #[rstest::rstest]
    fn fixed_endpoint_separates_environments() {
        assert_ne!(Environment::Sandbox.base(), Environment::Production.base());
        assert!(Environment::Sandbox.base().starts_with("https://sandbox-"));
    }
}

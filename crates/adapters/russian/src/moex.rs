//! Moscow Exchange ISS reference and historical data.
mod amortization;
mod board;
mod bonds;
mod contract;
mod daily;
mod derivatives;
mod description;
mod equity_expiry;
mod full_orders;
mod indicative;
mod perpetual;
mod plaza;
mod settlements;
mod shares;

use anyhow::Context;
pub use board::{IssShareBoard, ShareListing};
pub use bonds::{BondListing, IssBondBoard};
pub use contract::MoexContractSnapshot;
pub use derivatives::{FuturesSettlement, IssFuturesHistory, IssOptionHistory, OptionSettlement};
pub use description::{MoexFuturesDescription, MoexOptionDescription};
pub use full_orders::{
    FullOrderLog, FullOrderLogSampling, full_order_log, full_order_log_l3, full_order_log_trades,
    select_full_order_log, select_full_order_logs,
};
pub use indicative::{IssIndicativeHistory, MoexIndicativeRate};
use jiff::Timestamp;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{data::Bar, financial::TermsBook};
use nautilus_network::http::{HttpClient, HttpClientError, HttpResponse};
pub use perpetual::{FundingMidpoint, PerpetualFixing, PerpetualSpecification};
pub use plaza::read_futures_clearing;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
pub use settlements::{MoexFuturesSettlement, MoexOptionSettlement, register_moex_settlements};
use sha2::{Digest, Sha256};
pub use shares::{IssShareHistory, ShareSession};
use url::Url;

pub use crate::common::ReplayAvailability;
use crate::{
    BarMapping,
    common::{ordered, segment, transport},
};

const BASE: &str = "https://iss.moex.com/iss/";

/// Identifies a specific ISS trading board; never conflates identical tickers.
#[derive(Clone, Debug)]
pub struct Security {
    pub engine: String,
    pub market: String,
    pub board: String,
    pub secid: String,
}

impl Security {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        for s in [&self.engine, &self.market, &self.board, &self.secid] {
            segment(s)?;
        }
        Ok(())
    }

    fn url(&self) -> anyhow::Result<Url> {
        self.validate()?;
        Ok(Url::parse(&format!(
            "{BASE}engines/{}/markets/{}/boards/{}/securities/{}/candles.json",
            self.engine, self.market, self.board, self.secid
        ))?)
    }
}

/// One original ISS response, including the terminal empty page.
#[derive(Clone, Debug)]
pub struct IssPage {
    pub url: String,
    pub offset: usize,
    pub received_at: UnixNanos,
    pub sha256: String,
    pub bytes: Vec<u8>,
}

/// Complete bounded retrieval, with source bytes and normalized native bars.
#[derive(Clone, Debug)]
pub struct IssHistory {
    pub bars: Vec<Bar>,
    pub pages: Vec<IssPage>,
}

const MAX_PAGE_BYTES: usize = 8 * 1024 * 1024;
const MAX_HISTORY_BYTES: usize = 128 * 1024 * 1024;

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[derive(Clone, Debug)]
pub struct MoexIssClient {
    http: HttpClient,
    pacer: crate::common::RequestPacer,
}

#[derive(Deserialize)]
struct Table {
    columns: Vec<String>,
    data: Vec<Vec<Value>>,
}

#[derive(Deserialize)]
struct Response {
    candles: Table,
}

fn decimal(value: &Value) -> anyhow::Result<Decimal> {
    let text = match value {
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        _ => anyhow::bail!("missing or non-numeric ISS candle field"),
    };
    Ok(Decimal::from_str_exact(&text)?)
}

// ISS uses Moscow local civil timestamps. Restrict to the fixed UTC+3 era;
// older history needs explicit DST ambiguity resolution.
fn moscow_timestamp(value: &str) -> anyhow::Result<Timestamp> {
    anyhow::ensure!(
        value.len() == 19
            && value.as_bytes()[10] == b' '
            && value.is_ascii()
            && &value[..10] >= "2015-01-01",
        "unsupported ISS local timestamp (only 2015+ second precision)"
    );
    Ok(format!("{}T{}+03:00", &value[..10], &value[11..]).parse()?)
}

fn decode(
    body: &[u8],
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
    received: UnixNanos,
) -> anyhow::Result<(usize, Vec<Bar>)> {
    let period = i128::try_from(mapping.minutes()?)? * 60_000_000_000;
    let table = serde_json::from_slice::<Response>(body)?.candles;
    let col = |name: &str| -> anyhow::Result<usize> {
        let mut indices = table
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.as_str() == name);
        let index = indices.next().context("missing ISS column")?.0;
        anyhow::ensure!(indices.next().is_none(), "duplicate ISS column");
        Ok(index)
    };
    let [o, h, l, c, v, b, e] = ["open", "high", "low", "close", "volume", "begin", "end"]
        .map(col)
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?
        .try_into()
        .map_err(|_| anyhow::anyhow!("invalid ISS schema"))?;
    let mut out = Vec::new();
    let mut previous = None;

    for row in &table.data {
        anyhow::ensure!(row.len() == table.columns.len(), "invalid ISS row width");
        let start = moscow_timestamp(row[b].as_str().context("missing begin")?)?;
        let inclusive_end = moscow_timestamp(row[e].as_str().context("missing end")?)?;
        // Sparse ISS bars can report an end inside the bucket. A fixed-period
        // LAST bar is not complete until its scheduled close.
        let end = Timestamp::from_nanosecond(start.as_nanosecond() + period)?;
        anyhow::ensure!(
            start <= inclusive_end && inclusive_end < end,
            "invalid ISS time interval"
        );
        anyhow::ensure!(
            previous.is_none_or(|p| start > p),
            "duplicate/out-of-order ISS rows"
        );
        previous = Some(start);
        if start < from || end > to || end.as_nanosecond() > i128::from(received.as_u64()) {
            continue;
        }
        let volume = decimal(&row[v]).context("ISS candle volume unavailable or invalid")?;
        out.push(mapping.convert(
            [
                decimal(&row[o])?,
                decimal(&row[h])?,
                decimal(&row[l])?,
                decimal(&row[c])?,
            ],
            volume,
            end,
            received,
        )?);
    }
    Ok((table.data.len(), out))
}

fn validate_intervals(bars: &[Bar], minutes: usize) -> anyhow::Result<()> {
    ordered(bars)?;
    let period = u64::try_from(minutes)?
        .checked_mul(60_000_000_000)
        .context("ISS interval overflow")?;
    anyhow::ensure!(
        bars.windows(2)
            .all(|pair| pair[1].ts_event.as_u64() - pair[0].ts_event.as_u64() >= period),
        "overlapping ISS candles"
    );
    Ok(())
}

/// Explicit ISS volume semantics, sourced from the selected market and board.
/// Never infer lots versus securities from the ticker.
#[derive(Clone, Copy, Debug)]
pub enum IssVolumeUnit {
    Native,
    Lots,
}

/// A historical ISS segment with a single published trading specification.
#[derive(Clone, Debug)]
pub struct DatedIssWindow {
    pub from: Timestamp,
    pub to: Timestamp,
    pub mapping: BarMapping,
    pub terms_id: String,
    pub source_sha256: String,
    pub price_increment: Decimal,
}

/// Plan a point-in-time historical request without using future publications.
pub fn dated_history_windows(
    mapping: BarMapping,
    book: &TermsBook,
    from: Timestamp,
    to: Timestamp,
    volume_unit: IssVolumeUnit,
) -> anyhow::Result<Vec<DatedIssWindow>> {
    use nautilus_core::datetime::try_datetime_to_unix_nanos;
    use nautilus_model::types::{Price, Quantity};
    let minutes = mapping.minutes()?;
    anyhow::ensure!(
        matches!(minutes, 1 | 10 | 60) && from < to,
        "invalid dated ISS range"
    );
    let start = try_datetime_to_unix_nanos(from)?;
    let end = try_datetime_to_unix_nanos(to)?;
    let instrument = mapping.bar_type.instrument_id();
    let step = i128::try_from(minutes)? * 60_000_000_000;
    let mut boundaries = vec![start, end];

    for terms in book
        .ordered_versions()
        .into_iter()
        .filter(|terms| terms.instrument == instrument)
    {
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
    let mut result: Vec<DatedIssWindow> = Vec::new();

    for pair in boundaries.windows(2) {
        let terms = book.resolve(instrument, pair[0], pair[0])?;
        let money = terms.money;
        let mut dated = mapping;
        dated.volume_multiplier = match volume_unit {
            IssVolumeUnit::Native => Decimal::ONE,
            IssVolumeUnit::Lots => money.lot_size,
        };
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
            "dated ISS increments cannot be represented"
        );
        let from = Timestamp::from_nanosecond(i128::from(pair[0].as_u64()))?;
        let to = Timestamp::from_nanosecond(i128::from(pair[1].as_u64()))?;

        if let Some(prior) = result.last_mut() {
            if prior.terms_id == terms.id {
                prior.to = to;
                continue;
            }
            anyhow::ensure!(
                from.as_nanosecond().rem_euclid(step) == 0,
                "dated ISS terms change inside a candle"
            );
        }
        result.push(DatedIssWindow {
            from,
            to,
            mapping: dated,
            terms_id: terms.id.clone(),
            source_sha256: terms.source_sha256.clone(),
            price_increment: money.price_increment,
        });
        anyhow::ensure!(result.len() <= 1000, "dated ISS segment budget exceeded");
    }
    Ok(result)
}

impl MoexIssClient {
    /// Constructs a disconnected client with no credentials and no implicit proxy.
    pub fn new(timeout_secs: u64) -> anyhow::Result<Self> {
        Ok(Self {
            http: transport(timeout_secs)?,
            pacer: crate::common::RequestPacer::new(std::time::Duration::from_millis(250)),
        })
    }

    async fn get_page(&self, url: &Url) -> anyhow::Result<HttpResponse> {
        let mut retries = 0_u32;
        let response = loop {
            self.pacer.wait().await;
            let response = match self.http.get(url.to_string(), None, None, None, None).await {
                Ok(response) => response,
                Err(HttpClientError::TransportError(_) | HttpClientError::TimeoutError(_))
                    if retries == 0 =>
                {
                    retries += 1;
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    continue;
                }
                Err(HttpClientError::TimeoutError(_)) => anyhow::bail!("ISS request timed out"),
                Err(HttpClientError::TransportError(_)) => anyhow::bail!("ISS transport failure"),
                Err(_) => anyhow::bail!("ISS request or response failure"),
            };

            let status = response.status.as_u16();
            if matches!(status, 429 | 500 | 502 | 503 | 504) {
                let (delay, allowed) =
                    crate::common::retry_delay(&response.headers, Timestamp::now(), retries);
                // A gateway failure affects this page. Throttling and service
                // unavailability apply to subsequent reads across client clones.
                if matches!(status, 429 | 503) {
                    self.pacer.defer(delay).await;

                    if allowed && retries < 3 {
                        retries += 1;
                        continue;
                    }
                } else if allowed && retries == 0 {
                    retries += 1;
                    tokio::time::sleep(delay).await;
                    continue;
                }
            }
            break response;
        };
        anyhow::ensure!(
            response.status.as_u16() == 200,
            "ISS HTTP {}",
            response.status.as_u16()
        );
        anyhow::ensure!(
            !response
                .headers
                .keys()
                .any(|key| key.eq_ignore_ascii_case("content-range")),
            "partial ISS response"
        );
        anyhow::ensure!(
            response.body.len() <= MAX_PAGE_BYTES,
            "ISS page exceeds evidence budget"
        );
        Ok(response)
    }

    /// Retrieves board-specific intraday history with bounded, atomic pagination.
    /// Dates are UTC; ISS requests use Moscow calendar dates. Only fully contained
    /// closed candles are returned. Set a volume multiplier from verified ISS
    /// market/board metadata; do not assume all asset classes use the same units.
    ///
    /// # Errors
    /// Returns an error if it encounters unsupported intervals, malformed records, non-success
    /// HTTP responses, exhausted page budget, or duplicate bars. No partial results.
    pub async fn bars(
        &self,
        security: &Security,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
        max_pages: usize,
    ) -> anyhow::Result<Vec<Bar>> {
        Ok(self
            .history(security, mapping, from, to, max_pages)
            .await?
            .bars)
    }

    /// Retrieve dated ISS segments, retaining original pages and terms identity.
    /// The page and byte budgets apply to the entire request, not each segment.
    #[expect(
        clippy::too_many_arguments,
        reason = "keeps the existing history API for independently specified source bounds and terms"
    )]
    pub async fn dated_history(
        &self,
        security: &Security,
        mapping: BarMapping,
        book: &TermsBook,
        from: Timestamp,
        to: Timestamp,
        volume_unit: IssVolumeUnit,
        max_pages: usize,
    ) -> anyhow::Result<Vec<(DatedIssWindow, IssHistory)>> {
        security.validate()?;
        let windows = dated_history_windows(mapping, book, from, to, volume_unit)?;
        anyhow::ensure!(
            (1..=1000).contains(&max_pages) && windows.len() <= max_pages / 2,
            "invalid dated ISS page budget"
        );
        let mut remaining = max_pages;
        let mut total = 0_usize;
        let mut count = 0_usize;
        let mut previous = None;
        let mut result = Vec::with_capacity(windows.len());
        for window in windows {
            let history = self
                .history(security, window.mapping, window.from, window.to, remaining)
                .await?;
            remaining = remaining
                .checked_sub(history.pages.len())
                .context("ISS page budget exhausted")?;

            for page in &history.pages {
                total = total
                    .checked_add(page.bytes.len())
                    .context("ISS evidence size overflow")?;
            }
            anyhow::ensure!(
                total <= MAX_HISTORY_BYTES,
                "dated ISS evidence budget exceeded"
            );
            count = count
                .checked_add(history.bars.len())
                .context("ISS bar count overflow")?;
            anyhow::ensure!(count <= 1_000_000, "dated ISS bar budget exceeded");
            for bar in &history.bars {
                anyhow::ensure!(
                    previous.is_none_or(|at| at < bar.ts_event),
                    "dated ISS bars overlap"
                );

                for price in [bar.open, bar.high, bar.low, bar.close] {
                    anyhow::ensure!(
                        price.as_decimal().checked_rem(window.price_increment)
                            == Some(Decimal::ZERO),
                        "historical ISS price is off published tick grid"
                    );
                }
                previous = Some(bar.ts_event);
            }
            result.push((window, history));
        }
        Ok(result)
    }

    /// Read an immutable historical observation or populate the cache once.
    /// In offline mode a missing observation fails without network access.
    /// Only entirely elapsed ranges are eligible for cache population.
    #[cfg(unix)]
    #[expect(
        clippy::too_many_arguments,
        reason = "keeps the existing cache API for explicit source scope and freshness"
    )]
    pub async fn cached_history(
        &self,
        cache: &crate::history_cache::HistoryCache,
        security: &Security,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
        max_pages: usize,
        offline: bool,
    ) -> anyhow::Result<IssHistory> {
        security.validate()?;
        anyhow::ensure!(
            from < to
                && matches!(mapping.minutes()?, 1 | 10 | 60)
                && (1..=1000).contains(&max_pages),
            "invalid cached ISS request"
        );
        let key = history_key(security, mapping, from, to)?;
        let source = security.clone();
        let target = source.clone();
        cache
            .resolve(
                key,
                move |cache, hash| {
                    let history =
                        IssHistory::load(cache.directory(), hash, &source, mapping, from, to)?;
                    anyhow::ensure!(
                        history.pages.len() <= max_pages,
                        "cached ISS page budget exceeded"
                    );
                    Ok(history)
                },
                async {
                    anyhow::ensure!(!offline, "offline ISS historical cache miss");
                    anyhow::ensure!(
                        to.as_nanosecond()
                            <= i128::from(get_atomic_clock_realtime().get_time_ns().as_u64()),
                        "cannot cache an unfinished ISS history range"
                    );
                    self.history(security, mapping, from, to, max_pages).await
                },
                move |cache, history| {
                    history.persist(cache.directory(), &target, mapping, from, to)
                },
            )
            .await
    }

    /// Resolve dated terms before reading any cache entries. Every segment
    /// is revalidated against the currently supplied historical terms.
    #[cfg(unix)]
    #[expect(
        clippy::too_many_arguments,
        reason = "keeps the existing cache API with independent dated terms and freshness"
    )]
    pub async fn cached_dated_history(
        &self,
        cache: &crate::history_cache::HistoryCache,
        security: &Security,
        mapping: BarMapping,
        book: &TermsBook,
        from: Timestamp,
        to: Timestamp,
        unit: IssVolumeUnit,
        max_pages: usize,
        offline: bool,
    ) -> anyhow::Result<Vec<(DatedIssWindow, IssHistory)>> {
        security.validate()?;
        let windows = dated_history_windows(mapping, book, from, to, unit)?;
        anyhow::ensure!(
            (1..=1000).contains(&max_pages) && windows.len() <= max_pages,
            "invalid cached dated ISS page budget"
        );
        let mut remaining = max_pages;
        let mut total = 0_usize;
        let mut count = 0_usize;
        let mut previous = None;
        let mut result = Vec::with_capacity(windows.len());
        for window in windows {
            let history = self
                .cached_history(
                    cache,
                    security,
                    window.mapping,
                    window.from,
                    window.to,
                    remaining,
                    offline,
                )
                .await?;
            remaining = remaining
                .checked_sub(history.pages.len())
                .context("ISS page budget exhausted")?;

            for page in &history.pages {
                total = total
                    .checked_add(page.bytes.len())
                    .context("ISS evidence size overflow")?;
            }
            anyhow::ensure!(
                total <= MAX_HISTORY_BYTES,
                "cached dated ISS evidence budget exceeded"
            );
            count = count
                .checked_add(history.bars.len())
                .context("ISS bar count overflow")?;
            anyhow::ensure!(count <= 1_000_000, "cached dated ISS bar budget exceeded");
            for bar in &history.bars {
                anyhow::ensure!(
                    previous.is_none_or(|at| at < bar.ts_event),
                    "cached dated ISS bars overlap"
                );

                for price in [bar.open, bar.high, bar.low, bar.close] {
                    anyhow::ensure!(
                        price.as_decimal().checked_rem(window.price_increment)
                            == Some(Decimal::ZERO),
                        "cached ISS price is off published tick grid"
                    );
                }
                previous = Some(bar.ts_event);
            }
            result.push((window, history));
        }
        Ok(result)
    }

    /// Retrieve original pages and normalized history together, all or error.
    /// Byte and page budgets are explicit upper bounds for retained evidence.
    pub async fn history(
        &self,
        security: &Security,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
        max_pages: usize,
    ) -> anyhow::Result<IssHistory> {
        let minutes = mapping.minutes()?;
        anyhow::ensure!(matches!(minutes, 1 | 10 | 60), "unsupported ISS interval");
        anyhow::ensure!(
            from < to && (1..=1000).contains(&max_pages),
            "invalid range or page budget"
        );
        let tz = jiff::tz::TimeZone::get("Europe/Moscow")?;
        let first = from.to_zoned(tz.clone()).date().to_string();
        let last = to.to_zoned(tz).date().to_string();
        anyhow::ensure!(
            first.as_str() >= "2015-01-01",
            "ISS pre-2015 history is unsupported"
        );
        let mut offset = 0_usize;
        let mut pages = Vec::new();
        let mut bytes = 0_usize;
        let mut digests = std::collections::HashSet::new();
        let mut all: Vec<Bar> = Vec::new();

        for _ in 0..max_pages {
            let mut url = security.url()?;
            url.query_pairs_mut()
                .append_pair("iss.meta", "off")
                .append_pair("iss.only", "candles")
                .append_pair("from", &first)
                .append_pair("till", &last)
                .append_pair("interval", &minutes.to_string())
                .append_pair("start", &offset.to_string());
            let response = self.get_page(&url).await?;
            bytes = bytes
                .checked_add(response.body.len())
                .context("ISS evidence size overflow")?;
            anyhow::ensure!(
                bytes <= MAX_HISTORY_BYTES,
                "ISS history exceeds evidence budget"
            );
            let received_at = get_atomic_clock_realtime().get_time_ns();
            let (count, mut bars) = decode(&response.body, mapping, from, to, received_at)?;
            let sha256 = digest(&response.body);
            anyhow::ensure!(
                count == 0 || digests.insert(sha256.clone()),
                "repeated nonempty ISS page"
            );
            pages.push(IssPage {
                url: url.to_string(),
                offset,
                received_at,
                sha256,
                bytes: response.body.to_vec(),
            });

            if count == 0 {
                validate_intervals(&all, minutes)?;
                return Ok(IssHistory { bars: all, pages });
            }
            offset = offset
                .checked_add(count)
                .context("ISS pagination overflow")?;

            if let (Some(previous), Some(next)) = (all.last(), bars.first()) {
                anyhow::ensure!(
                    previous.ts_event < next.ts_event,
                    "duplicate/out-of-order ISS pages"
                );
            }
            all.append(&mut bars);
        }
        anyhow::bail!("ISS page budget exhausted before terminal empty page")
    }
}

#[cfg(unix)]
fn history_key(
    security: &Security,
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
) -> anyhow::Result<String> {
    crate::history_cache::HistoryCache::key(
        "moex",
        &(
            &security.engine,
            &security.market,
            &security.board,
            &security.secid,
            mapping.bar_type.to_string(),
            mapping.price_precision,
            mapping.size_precision,
            mapping.volume_multiplier.to_string(),
            from.to_string(),
            to.to_string(),
        ),
    )
}

const MAX_ARCHIVE_BYTES: usize = MAX_HISTORY_BYTES + 64 * 1024;

fn archive_metadata(
    security: &Security,
    mapping: BarMapping,
    from: Timestamp,
    to: Timestamp,
) -> anyhow::Result<Vec<u8>> {
    security.validate()?;
    Ok(serde_json::to_vec(&(
        &security.engine,
        &security.market,
        &security.board,
        &security.secid,
        mapping.bar_type.to_string(),
        mapping.price_precision,
        mapping.size_precision,
        mapping.volume_multiplier.to_string(),
        from.to_string(),
        to.to_string(),
    ))?)
}

fn archive_put(bytes: &mut Vec<u8>, field: &[u8]) -> anyhow::Result<()> {
    bytes.extend_from_slice(&u32::try_from(field.len())?.to_le_bytes());
    bytes.extend_from_slice(field);
    Ok(())
}

fn archive_take<'a>(rest: &mut &'a [u8], len: usize) -> anyhow::Result<&'a [u8]> {
    let (head, tail) = rest
        .split_at_checked(len)
        .context("truncated ISS archive")?;
    *rest = tail;
    Ok(head)
}

fn archive_field<'a>(rest: &mut &'a [u8], limit: usize) -> anyhow::Result<&'a [u8]> {
    let len = u32::from_le_bytes(archive_take(rest, 4)?.try_into()?) as usize;
    anyhow::ensure!(len <= limit, "ISS archive field exceeds budget");
    archive_take(rest, len)
}

#[cfg(unix)]
#[derive(Clone, Copy)]
struct ArchiveFormat {
    extension: &'static str,
    max_bytes: usize,
}

#[cfg(unix)]
impl ArchiveFormat {
    const CANDLES: Self = Self {
        extension: "isshist",
        max_bytes: MAX_ARCHIVE_BYTES,
    };
    const DAILY: Self = Self {
        extension: "issday",
        max_bytes: MAX_PAGE_BYTES + 512,
    };

    fn read(self, directory: &std::path::Path, expected: &str) -> anyhow::Result<Vec<u8>> {
        use std::{fs, io::Read};
        anyhow::ensure!(
            expected.len() == 64
                && expected
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid ISS archive digest"
        );
        let path = directory.join(format!("{expected}.{}", self.extension));
        let meta = fs::symlink_metadata(&path)?;
        anyhow::ensure!(
            meta.file_type().is_file() && meta.len() <= self.max_bytes as u64,
            "invalid ISS archive file"
        );
        let mut bytes = Vec::new();
        fs::File::open(path)?
            .take(self.max_bytes as u64 + 1)
            .read_to_end(&mut bytes)?;
        anyhow::ensure!(
            bytes.len() <= self.max_bytes && digest(&bytes) == expected,
            "ISS archive digest mismatch"
        );
        Ok(bytes)
    }

    fn persist(
        self,
        directory: &std::path::Path,
        expected: &str,
        bytes: &[u8],
    ) -> anyhow::Result<String> {
        use std::{
            fs,
            io::Write,
            os::unix::fs::OpenOptionsExt,
            sync::atomic::{AtomicU64, Ordering},
        };
        static NONCE: AtomicU64 = AtomicU64::new(0);
        anyhow::ensure!(
            bytes.len() <= self.max_bytes && digest(bytes) == expected,
            "invalid ISS archive content"
        );
        let dir = fs::File::open(directory)?;
        anyhow::ensure!(
            dir.metadata()?.is_dir(),
            "ISS archive destination must be a directory"
        );
        let target = directory.join(format!("{expected}.{}", self.extension));
        let (temporary, mut file) = (0..128)
            .find_map(|_| {
                let path = directory.join(format!(
                    ".{}-{}-{}.tmp",
                    self.extension,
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
            .context("ISS temporary filename exhausted")??;
        let result = (|| -> anyhow::Result<()> {
            file.write_all(bytes)?;
            file.sync_all()?;
            drop(file);

            match fs::hard_link(&temporary, &target) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    anyhow::ensure!(
                        self.read(directory, expected)? == bytes,
                        "existing ISS archive differs"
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
        Ok(expected.to_owned())
    }
}

impl IssHistory {
    /// Encode the verified request and original ISS pages for portable replay.
    ///
    /// # Errors
    ///
    /// Returns an error if replay fails or the archive exceeds the size limit.
    pub fn to_archive(
        &self,
        security: &Security,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        self.replay(security, mapping, from, to, ReplayAvailability::Observed)?;
        let mut bytes = b"ISSHIST1".to_vec();
        archive_put(&mut bytes, &archive_metadata(security, mapping, from, to)?)?;
        bytes.extend_from_slice(&u32::try_from(self.pages.len())?.to_le_bytes());
        for page in &self.pages {
            bytes.extend_from_slice(&page.received_at.as_u64().to_le_bytes());
            archive_put(&mut bytes, &page.bytes)?;
        }
        anyhow::ensure!(
            bytes.len() <= MAX_ARCHIVE_BYTES,
            "ISS archive exceeds budget"
        );
        let expected = digest(&bytes);
        Ok((expected, bytes))
    }

    /// Publish an archived observation for subsequent offline requests.
    ///
    /// # Errors
    ///
    /// Returns an error if the range is unfinished, verification or storage fails,
    /// or the request already identifies a different observation.
    #[cfg(unix)]
    pub fn publish_to_cache(
        &self,
        cache: &crate::history_cache::HistoryCache,
        security: &Security,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<String> {
        anyhow::ensure!(
            to.as_nanosecond() <= i128::from(get_atomic_clock_realtime().get_time_ns().as_u64()),
            "cannot cache an unfinished ISS history range"
        );
        let key = history_key(security, mapping, from, to)?;
        let hash = self.persist(cache.directory(), security, mapping, from, to)?;
        anyhow::ensure!(
            cache.publish(&key, &hash)? == hash,
            "conflicting ISS cache observation"
        );
        Ok(hash)
    }

    /// Persist original ISS pages as an immutable, content-addressed archive.
    /// Retain the returned digest independently of the archive directory.
    #[cfg(unix)]
    pub fn persist(
        &self,
        directory: &std::path::Path,
        security: &Security,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<String> {
        let (expected, bytes) = self.to_archive(security, mapping, from, to)?;
        ArchiveFormat::CANDLES.persist(directory, &expected, &bytes)
    }

    /// Reconstruct original page identities and native bars without networking.
    #[cfg(unix)]
    pub fn load(
        directory: &std::path::Path,
        expected: &str,
        security: &Security,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<Self> {
        let bytes = ArchiveFormat::CANDLES.read(directory, expected)?;
        Self::decode_archive(&bytes, security, mapping, from, to)
    }

    /// Verify portable ISS evidence against a trusted digest and request.
    ///
    /// # Errors
    ///
    /// Returns an error if the digest, request, pages or decoded data are invalid.
    pub fn from_archive(
        bytes: &[u8],
        expected: &str,
        security: &Security,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            bytes.len() <= MAX_ARCHIVE_BYTES && digest(bytes) == expected,
            "ISS archive digest mismatch"
        );
        Self::decode_archive(bytes, security, mapping, from, to)
    }

    fn decode_archive(
        mut rest: &[u8],
        security: &Security,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            archive_take(&mut rest, 8)? == b"ISSHIST1",
            "invalid ISS archive version"
        );
        anyhow::ensure!(
            archive_field(&mut rest, 4096)? == archive_metadata(security, mapping, from, to)?,
            "ISS archive request mismatch"
        );
        let count = u32::from_le_bytes(archive_take(&mut rest, 4)?.try_into()?) as usize;
        let minutes = mapping.minutes()?;
        anyhow::ensure!(
            (1..=1000).contains(&count) && matches!(minutes, 1 | 10 | 60) && from < to,
            "invalid ISS archive request"
        );
        let tz = jiff::tz::TimeZone::get("Europe/Moscow")?;
        let first = from.to_zoned(tz.clone()).date().to_string();
        let last = to.to_zoned(tz).date().to_string();
        let mut offset = 0_usize;
        let mut total = 0_usize;
        let mut pages = Vec::with_capacity(count);
        let mut bars = Vec::new();

        for _ in 0..count {
            let received_at =
                UnixNanos::from(u64::from_le_bytes(archive_take(&mut rest, 8)?.try_into()?));
            anyhow::ensure!(!received_at.is_zero(), "invalid ISS receipt clock");
            let body = archive_field(&mut rest, MAX_PAGE_BYTES)?;
            total = total
                .checked_add(body.len())
                .context("ISS archive size overflow")?;
            anyhow::ensure!(
                total <= MAX_HISTORY_BYTES,
                "ISS archive evidence budget exceeded"
            );
            let mut url = security.url()?;
            url.query_pairs_mut()
                .append_pair("iss.meta", "off")
                .append_pair("iss.only", "candles")
                .append_pair("from", &first)
                .append_pair("till", &last)
                .append_pair("interval", &minutes.to_string())
                .append_pair("start", &offset.to_string());
            let (rows, decoded) = decode(body, mapping, from, to, received_at)?;
            pages.push(IssPage {
                url: url.to_string(),
                offset,
                received_at,
                sha256: digest(body),
                bytes: body.to_vec(),
            });
            offset = offset.checked_add(rows).context("ISS offset overflow")?;
            bars.extend(decoded);
            anyhow::ensure!(bars.len() <= 1_000_000, "ISS archive bar budget exceeded");
        }
        anyhow::ensure!(rest.is_empty(), "trailing ISS archive bytes");
        let history = Self { bars, pages };
        history.replay(security, mapping, from, to, ReplayAvailability::Observed)?;
        Ok(history)
    }

    /// Re-decode every retained original response and prove that normalized
    /// bars match. This validates content and request identity, not a license
    /// or external signature. The trusted caller owns the evidence archive.
    pub fn replay(
        &self,
        security: &Security,
        mapping: BarMapping,
        from: Timestamp,
        to: Timestamp,
        availability: ReplayAvailability,
    ) -> anyhow::Result<Vec<Bar>> {
        anyhow::ensure!(
            self.bars.len() <= 1_000_000,
            "ISS archive bar budget exceeded"
        );
        let minutes = mapping.minutes()?;
        anyhow::ensure!(
            matches!(minutes, 1 | 10 | 60)
                && from < to
                && !self.pages.is_empty()
                && self.pages.len() <= 1000,
            "invalid retained ISS request"
        );
        let tz = jiff::tz::TimeZone::get("Europe/Moscow")?;
        let first = from.to_zoned(tz.clone()).date().to_string();
        let last = to.to_zoned(tz).date().to_string();
        anyhow::ensure!(
            first.as_str() >= "2015-01-01",
            "unsupported historical clock"
        );
        let mut offset = 0_usize;
        let mut total = 0_usize;
        let mut result = Vec::new();
        let mut seen = std::collections::HashSet::new();

        for (index, page) in self.pages.iter().enumerate() {
            anyhow::ensure!(!page.received_at.is_zero(), "invalid ISS receipt clock");
            let mut url = security.url()?;
            url.query_pairs_mut()
                .append_pair("iss.meta", "off")
                .append_pair("iss.only", "candles")
                .append_pair("from", &first)
                .append_pair("till", &last)
                .append_pair("interval", &minutes.to_string())
                .append_pair("start", &offset.to_string());
            anyhow::ensure!(
                page.offset == offset
                    && page.url == url.as_str()
                    && page.sha256 == digest(&page.bytes),
                "ISS evidence identity mismatch"
            );
            anyhow::ensure!(
                page.bytes.len() <= MAX_PAGE_BYTES,
                "ISS evidence page exceeds budget"
            );
            total = total
                .checked_add(page.bytes.len())
                .context("ISS evidence size overflow")?;
            anyhow::ensure!(total <= MAX_HISTORY_BYTES, "ISS evidence exceeds budget");
            let (count, mut bars) = decode(&page.bytes, mapping, from, to, page.received_at)?;
            anyhow::ensure!(
                (count == 0) == (index + 1 == self.pages.len()),
                "ISS terminal page missing or premature"
            );
            anyhow::ensure!(
                count == 0 || seen.insert(&page.sha256),
                "duplicate ISS evidence page"
            );
            offset = offset.checked_add(count).context("ISS offset overflow")?;
            result.append(&mut bars);
        }
        validate_intervals(&result, minutes)?;
        anyhow::ensure!(
            result == self.bars,
            "normalized ISS history differs from retained bytes"
        );

        availability.apply(&mut result)?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        time::{Instant, timeout},
    };

    use super::*;

    const COMPLETE: &str = "200 OK\r\nContent-Length: 2\r\n\r\n{}";

    async fn read_page(client: &MoexIssClient, replies: &[&str]) -> anyhow::Result<HttpResponse> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!(
            "http://{}/iss?start=7",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let serve = async {
            for reply in replies {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                assert_eq!(line, "GET /iss?start=7 HTTP/1.1\r\n");
                loop {
                    line.clear();
                    assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    assert!(!line.to_ascii_lowercase().starts_with("authorization:"));
                }

                if reply.is_empty() {
                    // Keep the connection open beyond the per-attempt timeout.
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
                let data = format!("HTTP/1.1 {reply}");
                stream.write_all(data.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
        };
        let request = async { tokio::join!(serve, client.get_page(&url)).1 };
        timeout(Duration::from_secs(10), request).await.unwrap()
    }

    #[tokio::test]
    async fn iss_retries_after_socket_timeout() {
        let client = MoexIssClient::new(1).unwrap();
        let response = read_page(&client, &["", COMPLETE]).await.unwrap();
        assert_eq!(response.body.as_ref(), b"{}");
    }

    #[rstest::rstest]
    #[case("200 OK\r\nContent-Length: 100\r\n\r\npartial")]
    #[case("502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")]
    #[case("503 Unavailable\r\nContent-Length: 0\r\n\r\n")]
    #[tokio::test]
    async fn iss_retries_interrupted_page_at_same_offset(#[case] first: &str) {
        let client = MoexIssClient::new(3).unwrap();
        let start = Instant::now();
        let response = read_page(&client, &[first, COMPLETE]).await.unwrap();
        assert_eq!(response.body.as_ref(), b"{}");
        assert!(start.elapsed() >= Duration::from_secs(2));
    }

    #[rstest::rstest]
    #[case("206 Partial Content\r\nContent-Length: 2\r\n\r\n{}", "ISS HTTP 206")]
    #[case(
        "200 OK\r\nContent-Range: bytes 0-1/4\r\nContent-Length: 2\r\n\r\n{}",
        "partial ISS response"
    )]
    #[case("404 Not Found\r\nContent-Length: 2\r\n\r\n{}", "ISS HTTP 404")]
    #[case(
        "504 Timeout\r\nRetry-After: 61\r\nContent-Length: 0\r\n\r\n",
        "ISS HTTP 504"
    )]
    #[tokio::test]
    async fn iss_rejects_unusable_pages_without_retry(#[case] reply: &str, #[case] expected: &str) {
        let client = MoexIssClient::new(3).unwrap();
        let error = read_page(&client, &[reply]).await.err().unwrap();
        assert_eq!(error.to_string(), expected);
    }

    #[tokio::test]
    async fn iss_interruption_and_gateway_share_one_retry() {
        let client = MoexIssClient::new(3).unwrap();
        let error = read_page(
            &client,
            &[
                "500 Error\r\nContent-Length: 0\r\n\r\n",
                "200 OK\r\nContent-Length: 100\r\n\r\nprivate",
            ],
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.to_string(), "ISS transport failure");
    }

    #[tokio::test]
    async fn iss_refresh_clients_keep_backpressure_across_clones() {
        use crate::tbank::{Environment, TBankClient};

        let client = TBankClient::new(Environment::Sandbox, "fixture".into(), 3).unwrap();
        let worker = client.clone();
        let iss = client.iss_client().await.unwrap();
        let error = read_page(
            iss,
            &["429 Limited\r\nRetry-After: 120\r\nContent-Length: 0\r\n\r\n"],
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.to_string(), "ISS HTTP 429");
        let later = worker.iss_client().await.unwrap();
        assert!(iss.pacer.shares_clock(&later.pacer));
        assert!(
            timeout(Duration::from_millis(500), later.pacer.wait())
                .await
                .is_err()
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
    fn decodes_reordered_columns_and_native_bars() {
        let body = br#"{"candles":{"columns":["volume","close","begin","open","end","low","high"],"data":[[3,102.15,"2025-02-03 10:00:00",100.25,"2025-02-03 10:00:59",99.99,103.00]]}}"#;
        let (from, to, received) = window();
        let (count, bars) = decode(body, mapping(), from, to, received).unwrap();
        assert_eq!(count, 1);
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].close.as_decimal(), Decimal::new(10215, 2));
        assert_eq!(bars[0].volume.as_decimal(), Decimal::from(30));
        assert_eq!(
            bars[0].ts_event.as_u64(),
            received.as_u64() - 60_000_000_000
        );
        assert_eq!(bars[0].ts_init, received);
    }

    #[rstest::rstest]
    fn sparse_iss_hour_waits_for_scheduled_close_and_receipt() {
        let body = br#"{"candles":{"columns":["volume","close","begin","open","end","low","high"],
            "data":[[1,3.7,"2026-12-29 12:00:00",3.7,"2026-12-29 12:21:22",3.7,3.7]]}}"#;
        let hour = BarMapping {
            bar_type: "SR280CA7-SPBOPT.MOEX-1-HOUR-LAST-EXTERNAL".parse().unwrap(),
            volume_multiplier: Decimal::ONE,
            ..mapping()
        };
        let from: Timestamp = "2026-12-29T09:00:00Z".parse().unwrap();
        let to: Timestamp = "2026-12-29T10:00:00Z".parse().unwrap();
        let close = nautilus_core::datetime::try_datetime_to_unix_nanos(to).unwrap();
        let earlier = Timestamp::from_nanosecond(to.as_nanosecond() - 1).unwrap();
        let early_receipt = UnixNanos::from(close.as_u64() - 1);

        for (limit, receipt) in [(earlier, close), (to, early_receipt)] {
            let (count, bars) = decode(body, hour, from, limit, receipt).unwrap();
            assert_eq!(count, 1);
            assert!(bars.is_empty());
        }

        let (_, bars) = decode(body, hour, from, to, close).unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].ts_event, close);
        assert_eq!(bars[0].ts_init, close);
        assert!(decode(body, mapping(), from, to, close).is_err());
    }

    #[rstest::rstest]
    fn rejects_overlapping_iss_intervals_across_pages() {
        let body = br#"{"candles":{"columns":["volume","close","begin","open","end","low","high"],
            "data":[[1,100,"2025-02-03 10:00:00",100,"2025-02-03 10:00:10",100,100]]}}"#;
        let (from, to, received) = window();
        let (_, first) = decode(body, mapping(), from, to, received).unwrap();
        let mut next = first[0];
        next.ts_event = UnixNanos::from(next.ts_event.as_u64() + 59_000_000_000);
        assert!(validate_intervals(&[first[0], next], 1).is_err());
        next.ts_event = received;
        assert!(validate_intervals(&[first[0], next], 1).is_ok());
    }

    #[rstest::rstest]
    fn rejects_price_only_iss_candles_without_fabricating_volume() {
        let body = br#"{"candles":{"columns":["open","close","high","low","value","volume","begin","end"],
            "data":[[12.3355,12.3395,12.34,12.3335,null,null,"2025-02-03 10:00:00","2025-02-03 10:00:59"]]}}"#;
        let (from, to, received) = window();
        let error = decode(body, mapping(), from, to, received).unwrap_err();
        assert_eq!(
            error.to_string(),
            "ISS candle volume unavailable or invalid"
        );
    }

    #[rstest::rstest]
    fn dated_iss_volume_units_are_explicit_and_point_in_time() {
        use nautilus_core::datetime::try_datetime_to_unix_nanos;
        use nautilus_model::financial::{
            DatedTerms, MarginRates, MoneyTerms, QuoteConvention, TermsBook,
        };
        let (from, to, _) = window();
        let start = try_datetime_to_unix_nanos(from).unwrap();
        let change = (start.as_u64() + 60_000_000_000).into();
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
        let old = term("old", start, Some(change), start, 10_i64);
        let new = term("new", change, None, change, 1_i64);
        let book = TermsBook::new(vec![old.clone(), new.clone()]).unwrap();
        let lots = dated_history_windows(mapping(), &book, from, to, IssVolumeUnit::Lots).unwrap();
        assert_eq!(lots.len(), 2);
        assert_eq!(lots[0].mapping.volume_multiplier, Decimal::TEN);
        assert_eq!(lots[1].mapping.volume_multiplier, Decimal::ONE);
        let native =
            dated_history_windows(mapping(), &book, from, to, IssVolumeUnit::Native).unwrap();
        assert!(
            native
                .iter()
                .all(|window| window.mapping.volume_multiplier == Decimal::ONE)
        );
        let late = DatedTerms {
            available_at: (change.as_u64() + 1).into(),
            ..new
        };
        let book = TermsBook::new(vec![old, late]).unwrap();
        assert!(dated_history_windows(mapping(), &book, from, to, IssVolumeUnit::Lots).is_err());
    }

    #[rstest::rstest]
    fn rejects_duplicate_columns_and_unsafe_paths() {
        let body = br#"{"candles":{"columns":["open","open","high","low","close","volume","begin","end"],"data":[]}}"#;
        let (from, to, received) = window();
        assert!(decode(body, mapping(), from, to, received).is_err());
        let security = Security {
            engine: "stock".into(),
            market: "shares".into(),
            board: "TQBR".into(),
            secid: "../SBER".into(),
        };
        assert!(security.validate().is_err());
    }

    #[rstest::rstest]
    fn retained_pages_replay_and_reject_changed_bytes() {
        let security = Security {
            engine: "stock".into(),
            market: "shares".into(),
            board: "TQBR".into(),
            secid: "SBER".into(),
        };
        let (from, to, received) = window();
        let body=br#"{"candles":{"columns":["volume","close","begin","open","end","low","high"],"data":[[3,102.15,"2025-02-03 10:00:00",100.25,"2025-02-03 10:00:59",99.99,103.00]]}}"#.to_vec();
        let empty=br#"{"candles":{"columns":["volume","close","begin","open","end","low","high"],"data":[]}}"#.to_vec();
        let (_, bars) = decode(&body, mapping(), from, to, received).unwrap();
        let make = |offset: usize, bytes: Vec<u8>| {
            let mut url = security.url().unwrap();
            url.query_pairs_mut()
                .append_pair("iss.meta", "off")
                .append_pair("iss.only", "candles")
                .append_pair("from", "2025-02-03")
                .append_pair("till", "2025-02-03")
                .append_pair("interval", "1")
                .append_pair("start", &offset.to_string());
            IssPage {
                url: url.to_string(),
                offset,
                received_at: received,
                sha256: digest(&bytes),
                bytes,
            }
        };
        let mut history = IssHistory {
            bars,
            pages: vec![make(0, body), make(1, empty)],
        };
        let bars = history
            .replay(
                &security,
                mapping(),
                from,
                to,
                ReplayAvailability::AssumedDelayNs(5),
            )
            .unwrap();
        assert_eq!(bars[0].ts_init.as_u64(), bars[0].ts_event.as_u64() + 5);
        let (digest, bytes) = history.to_archive(&security, mapping(), from, to).unwrap();
        let restored =
            IssHistory::from_archive(&bytes, &digest, &security, mapping(), from, to).unwrap();
        assert_eq!(restored.bars, history.bars);
        assert!(
            IssHistory::from_archive(&bytes[1..], &digest, &security, mapping(), from, to).is_err()
        );
        let other = Security {
            board: "TQTF".into(),
            ..security.clone()
        };
        assert!(IssHistory::from_archive(&bytes, &digest, &other, mapping(), from, to).is_err());
        #[cfg(unix)]
        {
            let dir = tempfile::tempdir().unwrap();
            let hash = history
                .persist(dir.path(), &security, mapping(), from, to)
                .unwrap();
            assert_eq!(
                history
                    .persist(dir.path(), &security, mapping(), from, to)
                    .unwrap(),
                hash
            );
            let loaded =
                IssHistory::load(dir.path(), &hash, &security, mapping(), from, to).unwrap();
            assert_eq!(loaded.bars, history.bars);
            assert_eq!(loaded.pages.len(), history.pages.len());
            for (actual, expected) in loaded.pages.iter().zip(&history.pages) {
                assert_eq!(actual.bytes, expected.bytes);
                assert_eq!(actual.sha256, expected.sha256);
                assert_eq!(actual.url, expected.url);
                assert_eq!(actual.offset, expected.offset);
                assert_eq!(actual.received_at, expected.received_at);
            }
            let mut wrong = security.clone();
            wrong.board = "TQTF".into();
            assert!(IssHistory::load(dir.path(), &hash, &wrong, mapping(), from, to).is_err());
            let mut wrong_mapping = mapping();
            wrong_mapping.volume_multiplier = Decimal::ONE;
            assert!(
                IssHistory::load(dir.path(), &hash, &security, wrong_mapping, from, to).is_err()
            );
            assert!(
                IssHistory::load(dir.path(), "../invalid", &security, mapping(), from, to).is_err()
            );
            let target = dir.path().join(format!("{hash}.isshist"));
            std::fs::write(&target, b"broken").unwrap();
            assert!(IssHistory::load(dir.path(), &hash, &security, mapping(), from, to).is_err());
            assert!(
                history
                    .persist(dir.path(), &security, mapping(), from, to)
                    .is_err()
            );
            assert_eq!(std::fs::read(target).unwrap(), b"broken");
        }
        let mut no_receipt = history.clone();
        no_receipt.pages[1].received_at = UnixNanos::from(0);
        assert!(
            no_receipt
                .to_archive(&security, mapping(), from, to)
                .is_err()
        );
        let mut incomplete = history.clone();
        incomplete.pages.pop();
        assert!(
            incomplete
                .replay(&security, mapping(), from, to, ReplayAvailability::Observed)
                .is_err()
        );
        history.pages[0].bytes.push(b' ');
        assert!(
            history
                .replay(&security, mapping(), from, to, ReplayAvailability::Observed)
                .is_err()
        );
    }

    #[rstest::rstest]
    fn maps_moscow_wall_clock() {
        let expected: Timestamp = "2025-02-03T07:00:00Z".parse().unwrap();
        assert_eq!(moscow_timestamp("2025-02-03 10:00:00").unwrap(), expected);
        assert!(moscow_timestamp("2013-10-27 02:30:00").is_err());
    }

    #[rstest::rstest]
    fn parses_decimal_without_float_roundtrip() {
        let value: Value = serde_json::from_str("12345678.123456789").unwrap();
        assert_eq!(decimal(&value).unwrap().to_string(), "12345678.123456789");
        assert!(decimal(&Value::Null).is_err());
    }
}

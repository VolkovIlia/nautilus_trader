//! Shared request scope, pagination and archive checks for board-level ISS history.
use std::collections::BTreeMap;

use anyhow::Context;
use jiff::{Timestamp, ToSpan, civil::Date, tz::TimeZone};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::data::HasTsInit;
use nautilus_network::http::HttpResponse;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use super::{
    BASE, MAX_PAGE_BYTES, MoexIssClient, Table, archive_field, archive_put, archive_take, digest,
};
use crate::common::segment;

pub(super) struct DailyBoard {
    pub engine: &'static str,
    pub market: &'static str,
    pub board: &'static str,
    pub columns: &'static [&'static str],
}

#[derive(Deserialize)]
struct Response {
    history: Table,
    #[serde(rename = "history.cursor")]
    cursor: Table,
}

pub(super) fn validate_digest(digest: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        digest.len() == 64
            && digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
        "invalid ISS source digest"
    );
    Ok(())
}

// Keep the full history in the catalog. Only a tie at the newest visible
// receipt can make the answer ambiguous, regardless of iteration order.
pub(super) fn latest_visible<'a, T, K>(
    rows: &'a [T],
    as_of: UnixNanos,
    key: impl Fn(&'a T) -> anyhow::Result<K>,
) -> anyhow::Result<Vec<T>>
where
    T: HasTsInit + Clone + PartialEq,
    K: Ord,
{
    let mut latest = BTreeMap::new();

    for row in rows.iter().filter(|row| row.ts_init() <= as_of) {
        let (held, conflict) = latest.entry(key(row)?).or_insert((row, false));

        if row.ts_init() > held.ts_init() {
            *held = row;
            *conflict = false;
        } else if row.ts_init() == held.ts_init() && row != *held {
            *conflict = true;
        }
    }

    latest
        .into_values()
        .map(|(row, conflict)| {
            anyhow::ensure!(!conflict, "ambiguous ISS observation at latest receipt");
            Ok(row.clone())
        })
        .collect()
}

pub(super) fn validate_observation(
    secid: &str,
    day: Date,
    received: UnixNanos,
) -> anyhow::Result<()> {
    segment(secid)?;
    let today = Timestamp::from_nanosecond(i128::from(received.as_u64()))?
        .to_zoned(TimeZone::get("Europe/Moscow")?)
        .date();
    anyhow::ensure!(
        day.year() >= 2015 && day == today,
        "expected current Moscow date"
    );
    Ok(())
}

pub(super) fn validate(
    secid: &str,
    from: Date,
    till: Date,
    received: UnixNanos,
) -> anyhow::Result<()> {
    segment(secid)?;
    let today = Timestamp::from_nanosecond(i128::from(received.as_u64()))?
        .to_zoned(TimeZone::get("Europe/Moscow")?)
        .date();
    anyhow::ensure!(
        from.year() >= 2015
            && from <= till
            && till < today
            && till <= from.checked_add(30.days())?,
        "expected up to 31 past Moscow dates from 2015"
    );
    Ok(())
}

pub(super) fn validate_cursor(cursor: &Table, length: usize) -> anyhow::Result<()> {
    anyhow::ensure!(
        cursor.columns == ["INDEX", "TOTAL", "PAGESIZE"]
            && cursor.data.len() == 1
            && cursor.data[0].len() == 3,
        "invalid ISS daily schema"
    );
    let page = &cursor.data[0];
    let count = u64::try_from(length)?;
    anyhow::ensure!(
        page[0].as_u64() == Some(0)
            && page[1].as_u64() == Some(count)
            && page[2]
                .as_u64()
                .is_some_and(|size| size > 0 && size >= count),
        "incomplete ISS daily page"
    );
    Ok(())
}

impl DailyBoard {
    pub(super) fn decode<T>(
        &self,
        bytes: &[u8],
        received_at: UnixNanos,
        secid: &str,
        from: Date,
        till: Date,
        parse: impl Fn(Date, &[Value]) -> anyhow::Result<T>,
    ) -> anyhow::Result<Vec<T>> {
        validate(secid, from, till, received_at)?;
        self.decode_rows(bytes, secid, from, till, parse)
    }

    pub(super) fn decode_observation<T>(
        &self,
        bytes: &[u8],
        received_at: UnixNanos,
        secid: &str,
        day: Date,
        parse: impl Fn(Date, &[Value]) -> anyhow::Result<T>,
    ) -> anyhow::Result<Option<T>> {
        validate_observation(secid, day, received_at)?;
        Ok(self.decode_rows(bytes, secid, day, day, parse)?.pop())
    }

    fn decode_rows<T>(
        &self,
        bytes: &[u8],
        secid: &str,
        from: Date,
        till: Date,
        parse: impl Fn(Date, &[Value]) -> anyhow::Result<T>,
    ) -> anyhow::Result<Vec<T>> {
        anyhow::ensure!(
            bytes.len() <= MAX_PAGE_BYTES,
            "oversized ISS daily response"
        );
        let Response { history, cursor } = serde_json::from_slice(bytes)?;
        anyhow::ensure!(history.columns == self.columns, "invalid ISS daily schema");
        validate_cursor(&cursor, history.data.len())?;
        let mut rows = Vec::new();
        let mut previous = None;

        for row in history.data {
            anyhow::ensure!(
                row.len() == self.columns.len() && row[0] == self.board && row[1] == secid,
                "unexpected ISS daily listing"
            );
            let text = row[2].as_str().context("missing ISS daily date")?;
            let trade_date = text.parse::<Date>()?;
            anyhow::ensure!(
                trade_date.to_string() == text
                    && (from..=till).contains(&trade_date)
                    && previous.is_none_or(|date| date < trade_date),
                "unexpected ISS daily date"
            );
            previous = Some(trade_date);
            rows.push(parse(trade_date, &row)?);
        }
        Ok(rows)
    }

    pub(super) fn archive(
        &self,
        body: &[u8],
        received: UnixNanos,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<(String, Vec<u8>)> {
        archive(self.board, body, received, secid, from, till)
    }

    pub(super) fn unpack<'a>(
        &self,
        bytes: &'a [u8],
        expected: &str,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<(&'a [u8], UnixNanos)> {
        unpack(self.board, bytes, expected, secid, from, till)
    }

    pub(super) async fn fetch(
        &self,
        client: &MoexIssClient,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<HttpResponse> {
        validate(secid, from, till, get_atomic_clock_realtime().get_time_ns())?;
        self.request(client, secid, from, till).await
    }

    pub(super) async fn fetch_observation(
        &self,
        client: &MoexIssClient,
        secid: &str,
        day: Date,
    ) -> anyhow::Result<HttpResponse> {
        validate_observation(secid, day, get_atomic_clock_realtime().get_time_ns())?;
        self.request(client, secid, day, day).await
    }

    async fn request(
        &self,
        client: &MoexIssClient,
        secid: &str,
        from: Date,
        till: Date,
    ) -> anyhow::Result<HttpResponse> {
        let mut url = Url::parse(&format!(
            "{BASE}history/engines/{}/markets/{}/boards/{}/securities/{secid}.json",
            self.engine, self.market, self.board
        ))?;
        url.query_pairs_mut()
            .append_pair("from", &from.to_string())
            .append_pair("till", &till.to_string())
            .append_pair("iss.meta", "off")
            .append_pair("history.columns", &self.columns.join(","));
        client.get_page(&url).await
    }
}

pub(super) fn archive(
    scope: &str,
    body: &[u8],
    received: UnixNanos,
    secid: &str,
    from: Date,
    till: Date,
) -> anyhow::Result<(String, Vec<u8>)> {
    let mut bytes = b"ISSDAY01".to_vec();
    archive_put(
        &mut bytes,
        &serde_json::to_vec(&(scope, secid, from.to_string(), till.to_string()))?,
    )?;
    bytes.extend_from_slice(&received.as_u64().to_le_bytes());
    archive_put(&mut bytes, body)?;
    Ok((digest(&bytes), bytes))
}

pub(super) fn unpack<'a>(
    scope: &str,
    bytes: &'a [u8],
    expected: &str,
    secid: &str,
    from: Date,
    till: Date,
) -> anyhow::Result<(&'a [u8], UnixNanos)> {
    anyhow::ensure!(
        bytes.len() <= MAX_PAGE_BYTES + 512 && digest(bytes) == expected,
        "ISS settlement archive digest mismatch"
    );
    segment(secid)?;
    let mut rest = bytes;
    anyhow::ensure!(
        archive_take(&mut rest, 8)? == b"ISSDAY01"
            && archive_field(&mut rest, 256)?
                == serde_json::to_vec(&(scope, secid, from.to_string(), till.to_string()))?,
        "ISS settlement archive request mismatch"
    );
    let received = UnixNanos::from(u64::from_le_bytes(archive_take(&mut rest, 8)?.try_into()?));
    let body = archive_field(&mut rest, MAX_PAGE_BYTES)?;
    anyhow::ensure!(rest.is_empty(), "trailing settlement archive data");
    Ok((body, received))
}

#[cfg(unix)]
pub(super) fn publish(
    cache: &crate::history_cache::HistoryCache,
    key: &str,
    archive: &[u8],
    expected: &str,
    received: UnixNanos,
) -> anyhow::Result<String> {
    use super::ArchiveFormat;

    anyhow::ensure!(
        received <= get_atomic_clock_realtime().get_time_ns(),
        "cannot cache a future ISS daily receipt"
    );

    if let Some(pinned) = cache.lookup(key)? {
        anyhow::ensure!(
            pinned == expected && ArchiveFormat::DAILY.read(cache.directory(), &pinned)? == archive,
            "conflicting ISS daily cache observation"
        );
        return Ok(pinned);
    }

    let hash = ArchiveFormat::DAILY.persist(cache.directory(), expected, archive)?;
    anyhow::ensure!(
        cache.publish(key, &hash)? == hash,
        "conflicting ISS daily cache observation"
    );
    Ok(hash)
}

#[cfg(unix)]
pub(super) async fn resolve(
    cache: &crate::history_cache::HistoryCache,
    key: String,
    fetch: impl Future<Output = anyhow::Result<(String, Vec<u8>)>>,
) -> anyhow::Result<(String, Vec<u8>)> {
    use super::ArchiveFormat;

    cache
        .resolve(
            key,
            |cache, hash| {
                let bytes = ArchiveFormat::DAILY.read(cache.directory(), hash)?;
                Ok((hash.to_owned(), bytes))
            },
            fetch,
            |cache, (hash, bytes)| ArchiveFormat::DAILY.persist(cache.directory(), hash, bytes),
        )
        .await
}

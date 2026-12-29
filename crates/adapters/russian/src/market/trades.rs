//! Closed exchange minutes can be reused across overlapping historical requests.
//! The cache holds broker lots, never a private execution or a live sequence.
use std::collections::{BTreeMap, HashSet};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::{
    UnixNanos, datetime::try_datetime_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_model::financial::TermsBook;
use serde::{Deserialize, Serialize};

use super::{AnonymousTrade, MarketMapping, Trades, WireTrade, decode_trades};
use crate::{
    data::HistoricalCachePolicy,
    history_cache::HistoryCache,
    tbank::{Environment, TBankClient},
};

const MAX_MINUTES: i64 = 1440;
const MAX_ROWS: usize = 1_000_000;
#[cfg(unix)]
const MAX_BYTES: usize = 128 * 1024 * 1024;

pub(super) struct Page {
    pub(super) wire: Trades,
    pub(super) start: Timestamp,
    pub(super) end: Timestamp,
    pub(super) received: UnixNanos,
}

fn bucket(at: Timestamp) -> i64 {
    at.as_second().div_euclid(60)
}

fn key(environment: Environment, mapping: &MarketMapping, minute: i64) -> anyhow::Result<String> {
    HistoryCache::key(
        "tbank-exchange-trades",
        &(
            environment,
            mapping.instrument.to_string(),
            &mapping.uid,
            minute,
        ),
    )
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Minute {
    key: String,
    received: UnixNanos,
    trades: Vec<WireTrade>,
}

impl Page {
    fn split(
        self,
        environment: Environment,
        mapping: &MarketMapping,
    ) -> anyhow::Result<BTreeMap<i64, Minute>> {
        let mut pages = BTreeMap::new();
        for minute in bucket(self.start)..bucket(self.end) {
            pages.insert(
                minute,
                Minute {
                    key: key(environment, mapping, minute)?,
                    received: self.received,
                    trades: Vec::new(),
                },
            );
        }

        for row in self.wire.trades {
            row.validate(mapping, self.start, self.end, self.received)?;
            pages
                .get_mut(&bucket(row.time))
                .context("trade outside requested minutes")?
                .trades
                .push(row);
        }
        Ok(pages)
    }
}

pub(super) struct Budget {
    rows: usize,
    #[cfg(unix)]
    bytes: usize,
}

pub(crate) fn validate_window(count: usize, from: Timestamp, to: Timestamp) -> anyhow::Result<()> {
    try_datetime_to_unix_nanos(from)?;
    let end = try_datetime_to_unix_nanos(to)?;
    anyhow::ensure!(
        from <= to && end <= get_atomic_clock_realtime().get_time_ns(),
        "invalid trade range"
    );
    let minutes = bucket(to) - bucket(from) + 1;
    anyhow::ensure!(
        count > 0 && i64::try_from(count)? <= MAX_MINUTES / minutes,
        "empty selection or trade minute budget exhausted"
    );
    Ok(())
}

impl Budget {
    pub(super) fn new(
        mappings: &[MarketMapping],
        from: Timestamp,
        to: Timestamp,
        limit: Option<usize>,
    ) -> anyhow::Result<Self> {
        validate_window(mappings.len(), from, to)?;
        anyhow::ensure!(
            limit.is_none() || (mappings.len() == 1 && limit != Some(0)),
            "invalid trade limit"
        );
        let mut ids = HashSet::new();
        let mut uids = HashSet::new();

        for mapping in mappings {
            mapping.validate()?;
            anyhow::ensure!(
                ids.insert(mapping.instrument) && uids.insert(&mapping.uid),
                "duplicate trade mapping"
            );
        }
        Ok(Self {
            rows: MAX_ROWS,
            #[cfg(unix)]
            bytes: MAX_BYTES,
        })
    }

    #[cfg(unix)]
    fn load(
        &mut self,
        cache: &HistoryCache,
        digest: &str,
        expected: &str,
        minute: i64,
    ) -> anyhow::Result<Minute> {
        let bytes = crate::tbank::read_archive(cache.directory(), digest)?;
        self.bytes = self
            .bytes
            .checked_sub(bytes.len())
            .context("trade cache byte budget exhausted")?;
        let page: Minute = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(
            page.key == expected
                && bucket(page.received.to_datetime_utc()) > minute
                && page.received <= get_atomic_clock_realtime().get_time_ns(),
            "trade archive identity or receipt mismatch"
        );
        Ok(page)
    }

    #[cfg(unix)]
    fn publish(
        &mut self,
        cache: &HistoryCache,
        minute: i64,
        page: Minute,
    ) -> anyhow::Result<Minute> {
        let bytes = serde_json::to_vec(&page)?;
        self.bytes = self
            .bytes
            .checked_sub(bytes.len())
            .context("trade cache byte budget exhausted")?;
        let digest = crate::tbank::persist_archive(cache.directory(), &bytes)?;
        let winner = cache.publish(&page.key, &digest)?;
        if winner == digest {
            return Ok(page);
        }
        self.load(cache, &winner, &page.key, minute)
    }

    // Only one minute at a time can outlive a cancelled request. Transfer
    // the remaining budget back before admitting the next archive operation.
    #[cfg(unix)]
    async fn archive<T: Send + 'static>(
        &mut self,
        cache: &HistoryCache,
        work: impl FnOnce(&mut Self, &HistoryCache) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let mut budget = Self {
            rows: self.rows,
            bytes: self.bytes,
        };
        let (value, remaining) = cache
            .blocking(move |cache| {
                let value = work(&mut budget, cache)?;
                Ok((value, budget))
            })
            .await?;
        *self = remaining;
        Ok(value)
    }

    pub(super) async fn read(
        &mut self,
        client: &TBankClient,
        mapping: &MarketMapping,
        from: Timestamp,
        to: Timestamp,
        terms: Option<&TermsBook>,
        history: Option<&HistoricalCachePolicy>,
    ) -> anyhow::Result<Vec<AnonymousTrade>> {
        let first = bucket(from);
        let last = bucket(to);
        let environment = client.environment();
        let mut pages = BTreeMap::new();
        let mut missing = Vec::new();

        #[cfg(not(unix))]
        anyhow::ensure!(history.is_none(), "historical disk cache requires Unix");

        for minute in first..=last {
            #[cfg(unix)]
            if let Some(policy) = history {
                let expected = key(environment, mapping, minute)?;
                let hit = self
                    .archive(&policy.cache, move |budget, cache| {
                        cache
                            .lookup(&expected)?
                            .map(|hash| budget.load(cache, &hash, &expected, minute))
                            .transpose()
                    })
                    .await?;

                if let Some(page) = hit {
                    pages.insert(minute, page);
                    continue;
                }
                anyhow::ensure!(!policy.offline, "offline T-Bank trade cache miss");
            }
            missing.push(minute);
        }

        if let (Some(&start), Some(&end)) = (missing.first(), missing.last()) {
            let lower = Timestamp::from_second(start * 60)?;
            let upper = Timestamp::from_nanosecond(
                to.as_nanosecond()
                    .min(i128::from(end + 1) * 60_000_000_000 - 1),
            )?;
            // A request sent before the close can return after it without the final trades.
            #[cfg(unix)]
            let open = bucket(get_atomic_clock_realtime().get_time_ns().to_datetime_utc());
            let page = client.trade_page(mapping, lower, upper).await?;
            let mut fresh = page.split(environment, mapping)?;

            for minute in missing {
                let page = fresh.remove(&minute).context("missing trade minute")?;
                #[cfg(unix)]
                let page = if let Some(policy) = history
                    && minute < open
                    && minute < bucket(page.received.to_datetime_utc())
                {
                    self.archive(&policy.cache, move |budget, cache| {
                        budget.publish(cache, minute, page)
                    })
                    .await?
                } else {
                    page
                };
                pages.insert(minute, page);
            }
        }
        let mut result = Vec::new();

        for (minute, page) in pages {
            self.rows = self
                .rows
                .checked_sub(page.trades.len())
                .context("trade row budget exhausted")?;
            result.extend(decode_trades(
                &page.trades,
                mapping,
                Timestamp::from_second(minute * 60)?,
                Timestamp::from_second((minute + 1) * 60)?,
                page.received,
                terms,
                from..=to,
            )?);
        }
        Ok(result)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use serde_json::json;

    use super::*;

    fn mapping() -> MarketMapping {
        MarketMapping {
            instrument: "SBER-TQBR.MOEX".parse().unwrap(),
            uid: "share-uid".to_string(),
            lot_size: 10,
            price_precision: 2,
            size_precision: 0,
        }
    }

    fn page() -> Page {
        let start = "2025-02-03T07:00:00Z".parse().unwrap();
        let end = "2025-02-03T07:02:00Z".parse().unwrap();
        let row = json!({"instrumentUid": "share-uid", "time": "2025-02-03T07:01:00Z",
            "price": {"units":"100"}, "quantity":"2", "tradeSource":"TRADE_SOURCE_EXCHANGE"});
        Page {
            wire: serde_json::from_value(json!({"trades":[row.clone(),row]})).unwrap(),
            start,
            end,
            received: try_datetime_to_unix_nanos(end).unwrap(),
        }
    }

    #[tokio::test]
    async fn trade_archive_workers_share_one_byte_budget() {
        let directory = tempfile::tempdir().unwrap();
        let cache = HistoryCache::new(directory.path().to_path_buf()).unwrap();
        let mut pages = page().split(Environment::Sandbox, &mapping()).unwrap();
        let (first, empty) = pages.pop_first().unwrap();
        let (next, trades) = pages.pop_first().unwrap();
        let key = trades.key.clone();
        let size = serde_json::to_vec(&trades).unwrap().len();
        let mut budget = Budget {
            rows: MAX_ROWS,
            bytes: serde_json::to_vec(&empty).unwrap().len() + size - 1,
        };
        budget
            .archive(&cache, move |budget, cache| {
                budget.publish(cache, first, empty)
            })
            .await
            .unwrap();
        assert_eq!(budget.bytes, size - 1);
        let result = budget
            .archive(&cache, move |budget, cache| {
                budget.publish(cache, next, trades)
            })
            .await;
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("byte budget exhausted")
        );
        assert!(cache.lookup(&key).unwrap().is_none());
    }

    #[rstest::rstest]
    fn archived_minutes_keep_first_observation_and_validate_scope() {
        let directory = tempfile::tempdir().unwrap();
        let cache = HistoryCache::new(directory.path().to_path_buf()).unwrap();
        let mapping = mapping();
        let first = bucket(page().start);
        let mut budget = Budget::new(
            std::slice::from_ref(&mapping),
            page().start,
            page().end,
            None,
        )
        .unwrap();
        let mut minutes = page().split(Environment::Sandbox, &mapping).unwrap();
        let empty = minutes.remove(&first).unwrap();
        let empty_key = empty.key.clone();
        assert!(
            budget
                .publish(&cache, first, empty)
                .unwrap()
                .trades
                .is_empty()
        );
        let next = minutes.remove(&(first + 1)).unwrap();
        let expected = next.key.clone();
        assert_eq!(
            budget
                .publish(&cache, first + 1, next)
                .unwrap()
                .trades
                .len(),
            2
        );
        let mut later = page()
            .split(Environment::Sandbox, &mapping)
            .unwrap()
            .remove(&(first + 1))
            .unwrap();
        later.trades.pop();
        assert_eq!(
            budget
                .publish(&cache, first + 1, later)
                .unwrap()
                .trades
                .len(),
            2
        );
        let digest = cache.lookup(&expected).unwrap().unwrap();
        let production = key(Environment::Production, &mapping, first + 1).unwrap();
        assert!(cache.lookup(&production).unwrap().is_none());
        for wrong in [empty_key, production] {
            assert!(budget.load(&cache, &digest, &wrong, first + 1).is_err());
        }
        budget.bytes = 0;
        assert!(budget.load(&cache, &digest, &expected, first + 1).is_err());
    }

    #[rstest::rstest]
    fn trade_windows_share_one_inclusive_minute_budget_across_all_instruments() {
        let start = page().start;
        let end = Timestamp::from_second(start.as_second() + 59 * 60).unwrap();
        assert!(validate_window(24, start, end).is_ok());
        assert!(validate_window(25, start, end).is_err());
        assert!(validate_window(1440, start, start).is_ok());
        assert!(validate_window(1441, start, start).is_err());
        assert!(validate_window(0, start, start).is_err());
        assert!(validate_window(usize::MAX, start, start).is_err());
        assert!(validate_window(1, end, start).is_err());
    }

    #[rstest::rstest]
    fn trade_batch_rejects_duplicate_bindings_and_unbounded_windows() {
        let mapping = mapping();
        let start = page().start;
        let end = page().end;
        let mut alias = mapping.clone();
        alias.instrument = "OTHER.MOEX".parse().unwrap();
        assert!(Budget::new(&[mapping.clone(), alias.clone()], start, end, None).is_err());
        alias.uid = "other-uid".to_string();
        assert!(Budget::new(&[mapping.clone(), alias], start, end, Some(1)).is_err());
        let mappings = std::slice::from_ref(&mapping);
        assert!(Budget::new(mappings, start, end, Some(0)).is_err());
        let next_day = Timestamp::from_second(start.as_second() + 86_400).unwrap();
        assert!(Budget::new(mappings, start, next_day, None).is_err());
        assert!(
            Budget::new(
                mappings,
                start,
                Timestamp::from_second(next_day.as_second() - 1).unwrap(),
                None
            )
            .is_ok()
        );
    }
}

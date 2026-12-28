use std::time::Duration;

use anyhow::Context;
use jiff::Timestamp;
use nautilus_common::clients::ClientConnectionIssue;
use nautilus_core::{
    UnixNanos, datetime::try_datetime_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_model::{
    data::{Bar, BarType},
    enums::{BarAggregation, PriceType},
    types::{Price, Quantity},
};
use nautilus_network::http::{HttpClient, HttpRedirectPolicy, create_standard_nautilus_headers};
use rust_decimal::Decimal;

// A small lead of the exchange clock must not result in future data reaching
// a strategy. Wait once, without rewriting the event or advancing the clock.
fn event_delay(at: UnixNanos, now: UnixNanos) -> anyhow::Result<Duration> {
    const LIMIT_MS: u64 = 250;
    let lead_ns = at.as_u64().saturating_sub(now.as_u64());
    let delay = Duration::from_nanos(lead_ns);
    anyhow::ensure!(
        delay <= Duration::from_millis(LIMIT_MS),
        ClientConnectionIssue::BrokerClockSkew {
            lead_ns,
            limit_ms: LIMIT_MS
        }
    );
    Ok(delay)
}

pub(crate) async fn receipt_time(event: UnixNanos) -> anyhow::Result<UnixNanos> {
    let clock = get_atomic_clock_realtime();
    let now = clock.get_time_ns();
    let delay = event_delay(event, now)?;
    if delay.is_zero() {
        return Ok(now);
    }
    tokio::time::sleep(delay).await;
    let received = clock.get_time_ns();
    anyhow::ensure!(received >= event, ClientConnectionIssue::ClockRegressed);
    Ok(received)
}

/// Explicit mapping from a verified instrument definition. The multiplier
/// converts source volume into Nautilus instrument units, not monetary value.
#[derive(Clone, Copy, Debug)]
pub struct BarMapping {
    pub bar_type: BarType,
    pub price_precision: u8,
    pub size_precision: u8,
    pub volume_multiplier: Decimal,
}

impl BarMapping {
    /// Validates the supported bar specification and returns its length in minutes.
    pub fn minutes(self) -> anyhow::Result<usize> {
        let spec = self.bar_type.spec();
        anyhow::ensure!(
            self.bar_type.is_standard() && self.bar_type.is_externally_aggregated(),
            "expected a standard external bar type"
        );
        anyhow::ensure!(
            spec.price_type == PriceType::Last,
            "only LAST bars are supported"
        );
        anyhow::ensure!(
            self.volume_multiplier > Decimal::ZERO,
            "volume multiplier must be positive"
        );

        match spec.aggregation {
            BarAggregation::Minute => Ok(spec.step.get()),
            BarAggregation::Hour => spec
                .step
                .get()
                .checked_mul(60)
                .context("bar interval overflow"),
            _ => anyhow::bail!("only intraday minute/hour bars are supported"),
        }
    }

    /// Converts a complete candle into a native Bar with no silent rounding.
    ///
    /// For historical data, availability is conservatively set to the supplied
    /// receipt timestamp, never silently fabricated from the candle start.
    pub(crate) fn convert(
        self,
        prices: [Decimal; 4],
        volume: Decimal,
        end: Timestamp,
        received: UnixNanos,
    ) -> anyhow::Result<Bar> {
        self.minutes()?;
        let price = |value: Decimal| -> anyhow::Result<Price> {
            let p = Price::from_decimal_dp(value, self.price_precision)?;
            anyhow::ensure!(
                p.as_decimal() == value,
                "price precision would lose information"
            );
            Ok(p)
        };
        let volume = volume
            .checked_mul(self.volume_multiplier)
            .context("volume overflow")?;
        let quantity = Quantity::from_decimal_dp(volume, self.size_precision)?;
        anyhow::ensure!(
            quantity.as_decimal() == volume,
            "quantity precision would lose information"
        );
        let end = try_datetime_to_unix_nanos(end)?;
        anyhow::ensure!(end <= received, "candle has not closed at receipt time");
        Bar::new_checked(
            self.bar_type,
            price(prices[0])?,
            price(prices[1])?,
            price(prices[2])?,
            price(prices[3])?,
            quantity,
            end,
            received,
        )
    }
}

/// Shared per-client pacing gate. Clones share the same admission clock.
/// Only read-only requests use retry logic; order submission never does.
#[derive(Clone, Debug)]
pub(crate) struct RequestPacer {
    next: std::sync::Arc<tokio::sync::Mutex<tokio::time::Instant>>,
    spacing: std::time::Duration,
}

/// Exclusive access between the final admission checks and the send.
/// Dropping an unused permit releases the lane without charging a request.
#[derive(Debug)]
pub(crate) struct RequestPermit {
    pacer: RequestPacer,
    next: tokio::sync::OwnedMutexGuard<tokio::time::Instant>,
}

impl RequestPermit {
    pub(crate) fn belongs_to(&self, pacer: &RequestPacer) -> bool {
        self.pacer.shares_clock(pacer)
    }

    pub(crate) fn start(mut self) {
        *self.next = tokio::time::Instant::now() + self.pacer.spacing;
    }
}

impl RequestPacer {
    pub(crate) fn new(spacing: std::time::Duration) -> Self {
        Self {
            next: std::sync::Arc::new(tokio::sync::Mutex::new(tokio::time::Instant::now())),
            spacing,
        }
    }

    pub(crate) fn shares_clock(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.next, &other.next)
    }

    /// Reserve a slot only if it is available now, without joining the queue.
    pub(crate) fn try_acquire(&self) -> bool {
        let Ok(mut next) = self.next.try_lock() else {
            return false;
        };
        let now = tokio::time::Instant::now();
        if *next > now {
            return false;
        }
        *next = now + self.spacing;
        true
    }

    pub(crate) async fn reserve(&self) -> RequestPermit {
        let next = self.next.clone().lock_owned().await;
        tokio::time::sleep_until(*next).await;
        RequestPermit {
            pacer: self.clone(),
            next,
        }
    }

    pub(crate) async fn wait(&self) {
        let mut next = self.next.lock().await;
        tokio::time::sleep_until(*next).await;
        *next = tokio::time::Instant::now() + self.spacing;
    }

    pub(crate) async fn defer(&self, delay: std::time::Duration) {
        let mut next = self.next.lock().await;
        *next = (*next).max(tokio::time::Instant::now() + delay);
    }
}

/// Honor provider Retry-After without retrying earlier than requested.
/// A delay beyond the bounded automatic retry horizon stops the current
/// operation, while still deferring other requests for up to one hour.
pub(crate) fn retry_delay(
    headers: &std::collections::HashMap<String, String>,
    now: Timestamp,
    retries: u32,
) -> (std::time::Duration, bool) {
    let fallback = Duration::from_secs(1_u64 << (retries.min(3) + 1));
    let server = headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("retry-after"))
        .and_then(|(_, value)| nautilus_network::http::parse_retry_after(value.trim(), now))
        .unwrap_or(Duration::ZERO);
    let reset = headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("x-ratelimit-reset"))
        .and_then(|(_, value)| value.trim().parse::<u64>().ok())
        .map_or(Duration::ZERO, Duration::from_secs);
    let delay = fallback.max(server).max(reset);
    (
        delay.min(Duration::from_secs(3600)),
        delay <= Duration::from_secs(60),
    )
}

pub(crate) fn transport(timeout_secs: u64) -> anyhow::Result<HttpClient> {
    anyhow::ensure!(
        (1..=120).contains(&timeout_secs),
        "timeout outside 1..=120 seconds"
    );
    Ok(HttpClient::builder()
        .headers(create_standard_nautilus_headers().into_iter().collect())
        .header_keys(vec![
            "content-range".to_owned(),
            "retry-after".to_owned(),
            "x-ratelimit-reset".to_owned(),
        ])
        .timeout_secs(timeout_secs)
        .redirect_policy(HttpRedirectPolicy::Reject)
        .redact_url(true)
        .use_system_proxy(false)
        .build()?)
}

pub(crate) fn segment(s: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !s.is_empty()
            && s.len() <= 128
            && s.bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
            && !matches!(s, "." | ".."),
        "invalid instrument or path identifier"
    );
    Ok(())
}

/// Explicit replay clock policy. Retrieval clocks are never confused with
/// simulated historical availability. The latency is a caller assumption.
#[derive(Clone, Copy, Debug)]
pub enum ReplayAvailability {
    Observed,
    AssumedDelayNs(u64),
}

impl ReplayAvailability {
    pub(crate) fn timestamp(
        self,
        event: UnixNanos,
        observed: UnixNanos,
    ) -> anyhow::Result<UnixNanos> {
        match self {
            Self::Observed => Ok(observed),
            Self::AssumedDelayNs(delay) => Ok(event
                .as_u64()
                .checked_add(delay)
                .context("replay clock overflow")?
                .into()),
        }
    }

    pub(crate) fn apply(self, bars: &mut [Bar]) -> anyhow::Result<()> {
        for bar in bars {
            bar.ts_init = self.timestamp(bar.ts_event, bar.ts_init)?;
        }
        Ok(())
    }
}

pub(crate) fn same_bar(a: &Bar, b: &Bar) -> bool {
    a.bar_type == b.bar_type
        && a.ts_event == b.ts_event
        && a.open == b.open
        && a.high == b.high
        && a.low == b.low
        && a.close == b.close
        && a.volume == b.volume
}

pub(crate) fn ordered(bars: &[Bar]) -> anyhow::Result<()> {
    anyhow::ensure!(
        bars.windows(2)
            .all(|pair| pair[0].ts_event < pair[1].ts_event),
        "duplicate or out-of-order bars"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[rstest::rstest]
    fn market_clock_wait_is_bounded_and_never_wraps() {
        let now = UnixNanos::from(1_000_000_000_u64);
        assert_eq!(
            event_delay(UnixNanos::default(), now).unwrap(),
            Duration::ZERO
        );
        assert_eq!(event_delay(now, now).unwrap(), Duration::ZERO);
        assert_eq!(
            event_delay(UnixNanos::from(1_120_000_000_u64), now).unwrap(),
            Duration::from_millis(120)
        );
        assert_eq!(
            event_delay(UnixNanos::from(1_250_000_000_u64), now).unwrap(),
            Duration::from_millis(250)
        );
        let excessive = event_delay(UnixNanos::from(1_250_000_001_u64), now).unwrap_err();
        assert_eq!(
            excessive.downcast_ref::<ClientConnectionIssue>(),
            Some(&ClientConnectionIssue::BrokerClockSkew {
                lead_ns: 250_000_001,
                limit_ms: 250
            })
        );
        assert!(excessive.to_string().contains("lead=250000001ns"));
        assert!(event_delay(UnixNanos::from(u64::MAX), now).is_err());
    }

    #[rstest::rstest]
    fn retry_after_respects_server_delay_and_bounded_retry_horizon() {
        let now: Timestamp = "2025-02-03T07:00:00Z".parse().unwrap();
        let headers = |value: &str| HashMap::from([("Retry-After".into(), value.into())]);
        assert_eq!(
            retry_delay(&HashMap::new(), now, 0),
            (Duration::from_secs(2), true)
        );
        assert_eq!(
            retry_delay(&headers("1"), now, 1),
            (Duration::from_secs(4), true)
        );
        assert_eq!(
            retry_delay(&headers("30"), now, 0),
            (Duration::from_secs(30), true)
        );
        assert_eq!(
            retry_delay(&headers("120"), now, 0),
            (Duration::from_secs(120), false)
        );
        assert_eq!(
            retry_delay(&headers("999999"), now, 0),
            (Duration::from_secs(3600), false)
        );
        assert_eq!(
            retry_delay(&headers("invalid"), now, 2),
            (Duration::from_secs(8), true)
        );
        let server_reset = HashMap::from([("X-RateLimit-Reset".into(), "45".into())]);
        assert_eq!(
            retry_delay(&server_reset, now, 0),
            (Duration::from_secs(45), true)
        );
    }
}

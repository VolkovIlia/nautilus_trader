//! Russian market `DataClient` and factories for the native live-node registry.
//!
//! T-Bank clients can verify and publish instrument definitions on connection.
//! Mapping-only clients retain the explicit preload contract.

mod books;
mod definitions;
mod option_chain;
mod settlements;

use std::{
    any::Any,
    cell::RefCell,
    collections::HashMap,
    num::NonZeroU64,
    ops::Range,
    rc::Rc,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use async_trait::async_trait;
use jiff::Timestamp;
use nautilus_common::{
    cache::CacheView,
    clients::{DataClient, execute_bar_subscriptions, execute_instrument_subscriptions},
    clock::Clock,
    factories::{ClientConfig, DataClientFactory},
    live::{runner::try_get_data_event_sender, sender::EventSender},
    messages::{DataEvent, DataResponse, data::*},
    providers::{InstrumentProvider, InstrumentStore},
};
use nautilus_core::{
    DurationNanos, Params, UUID4, UnixNanos, string::secret::SecretString,
    time::get_atomic_clock_realtime,
};
use nautilus_live::task::TaskGroup;
use nautilus_model::{
    data::{Bar, BarType, Data, TradeTick},
    enums::BookType,
    financial::TermsBook,
    identifiers::{ClientId, InstrumentId, Venue},
};

use crate::{
    BarMapping,
    common::ReplayAvailability,
    market::MarketMapping,
    moex::{MoexFuturesDescription, MoexIssClient, MoexOptionDescription, Security},
    provider::{TBankInstrumentProvider, TBankInstrumentUniverse},
    subscriptions::{Consumer, Subscriptions, candles, snapshot::Kind},
    tbank::{Environment, TBankClient},
};

// The task can be dropped before its first poll or while queued for a slot.
// Keep a second owner through admission so a synchronous rejection never
// generates a second failure through the data channel.
struct PendingResponse {
    request_id: UUID4,
    sender: EventSender<DataEvent>,
    finished: AtomicBool,
}

impl PendingResponse {
    fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }

    fn send(&self, event: DataEvent) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.finished.swap(true, Ordering::AcqRel),
            "request already completed"
        );
        self.sender
            .send(event)
            .map_err(|_| anyhow::anyhow!("data receiver closed"))
    }
}

impl Drop for PendingResponse {
    fn drop(&mut self) {
        if !*self.finished.get_mut() {
            let _ = self
                .sender
                .send(DataEvent::RequestFailed(DataRequestFailed {
                    request_id: self.request_id,
                    reason: "Russian data request terminated before completion".to_owned(),
                    response: None,
                }));
        }
    }
}

// Catalog intervals are inclusive and indexed by availability. Broker bar
// requests instead start at the opening of the first complete candle.
fn history_window(
    params: Option<&Params>,
    start: Timestamp,
    end: Timestamp,
    bar: Option<BarMapping>,
    limited: bool,
) -> anyhow::Result<(Timestamp, Timestamp, ReplayAvailability)> {
    let mut delay = None;
    let mut write = false;

    if let Some(params) = params {
        for (key, value) in params {
            match key.as_str() {
                "assumed_delay_ns" => {
                    delay = Some(value.as_u64().context("expected unsigned replay delay")?);
                }
                "update_catalog" => {
                    write = value.as_bool().context("expected boolean update_catalog")?;
                }
                "skip_catalog_data" => {
                    anyhow::ensure!(value.is_boolean(), "expected boolean skip_catalog_data");
                }
                "catalog_name" => {
                    anyhow::ensure!(
                        value.as_str().is_some_and(|name| !name.trim().is_empty()),
                        "expected non-empty catalog name"
                    );
                }
                _ => anyhow::bail!("unsupported historical request parameter: {key}"),
            }
        }
    }
    anyhow::ensure!(!write || !limited, "cannot persist limited history");
    let Some(delay) = delay else {
        anyhow::ensure!(!write, "historical catalog writes require assumed_delay_ns");
        return Ok((start, end, ReplayAvailability::Observed));
    };
    anyhow::ensure!(
        start <= end && end <= get_atomic_clock_realtime().get_time_ns().to_datetime_utc(),
        "invalid historical availability window"
    );
    let duration = match bar {
        Some(mapping) => i128::try_from(mapping.minutes()?)? * 60_000_000_000,
        None => 0,
    };
    let from = start.as_nanosecond() - i128::from(delay) - duration;
    anyhow::ensure!(from >= 0, "historical window precedes Unix epoch");
    Ok((
        Timestamp::from_nanosecond(from)?,
        Timestamp::from_nanosecond(end.as_nanosecond() - i128::from(delay))?,
        ReplayAvailability::AssumedDelayNs(delay),
    ))
}

// Parquet stores one precision pair per identifier in a batch. Widen
// display precision only after checking each row against its dated terms.
// Nautilus fixed-point raw values are independent of display precision.
fn align_catalog_bars(bars: &mut [Bar]) {
    let mut price = 0;
    let mut size = 0;

    for bar in bars.iter() {
        price = price
            .max(bar.open.precision)
            .max(bar.high.precision)
            .max(bar.low.precision)
            .max(bar.close.precision);
        size = size.max(bar.volume.precision);
    }

    for bar in bars {
        bar.open.precision = price;
        bar.high.precision = price;
        bar.low.precision = price;
        bar.close.precision = price;
        bar.volume.precision = size;
    }
}

pub(crate) fn align_catalog_trades(ticks: &mut [TradeTick]) {
    let mut precisions = HashMap::new();

    for tick in ticks.iter() {
        let (price, size) = precisions.entry(tick.instrument_id).or_insert((0, 0));
        *price = (*price).max(tick.price.precision);
        *size = (*size).max(tick.size.precision);
    }

    for tick in ticks {
        let (price, size) = precisions[&tick.instrument_id];
        tick.price.precision = price;
        tick.size.precision = size;
    }
}

fn writes_catalog(params: Option<&Params>) -> bool {
    params.and_then(|p| p.get_bool("update_catalog")) == Some(true)
}

fn validate_quote_request(request: &RequestQuotes) -> anyhow::Result<()> {
    anyhow::ensure!(
        request.start.is_none()
            && request.end.is_none()
            && request
                .limit
                .is_none_or(|limit| request.instrument_ids.len() == 1 && limit.get() == 1),
        "T-Bank only supplies current quotes without historical bounds"
    );

    if let Some(params) = &request.params {
        for (key, value) in params {
            anyhow::ensure!(
                matches!((key.as_str(), value.as_str()), ("schema", Some("bbo")))
                    || (key == "update_catalog" && value.as_bool() == Some(false)),
                "unsupported current quote parameter: {key}"
            );
        }
    }
    Ok(())
}

fn completed_history(response: DataResponse) -> DataEvent {
    DataEvent::ResponseEnvelope(DataResponseEnvelope::new(response, true, None))
}

fn history_response(response: DataResponse, limit: Option<std::num::NonZeroUsize>) -> DataEvent {
    // A latest-N selection completes the request without certifying the entire catalog interval.
    if limit.is_some() {
        DataEvent::Response(response)
    } else {
        completed_history(response)
    }
}

// The data engine supplies a null start_ns when no catalog resume point exists
fn is_live_subscription(params: Option<&Params>) -> bool {
    params.is_none_or(|values| {
        values
            .iter()
            .all(|(key, value)| key == "start_ns" && value.is_null())
    })
}

/// Historical MOEX ISS source. An empty instrument list permits only
/// instrument-independent requests for indicative currency fixings.
#[derive(Clone, Debug)]
pub struct MoexDataConfig {
    pub instruments: Vec<(BarMapping, Security)>,
    pub timeout_secs: u64,
    pub max_pages: usize,
}

/// Opt-in point-in-time historical specifications for ISS. Volume semantics
/// must be explicitly supplied for every configured bar type.
#[derive(Clone, Debug)]
pub struct MoexDatedDataConfig {
    pub base: MoexDataConfig,
    pub terms: std::sync::Arc<TermsBook>,
    pub volume_units: HashMap<BarType, crate::moex::IssVolumeUnit>,
}

impl ClientConfig for MoexDatedDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Historical T-Bank source for explicit provider instrument IDs.
#[derive(Clone, Debug)]
pub struct TBankDataConfig {
    pub instruments: Vec<(BarMapping, String)>,
    pub environment: Environment,
    pub token: SecretString,
    pub timeout_secs: u64,
}

/// Observe depth subscriptions without altering publication or retry policy.
#[derive(Debug)]
pub struct TBankMonitoredDataConfig {
    pub base: Box<dyn ClientConfig>,
    pub diagnostics: crate::grpc::BookDiagnostics,
}

impl ClientConfig for TBankMonitoredDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Outermost online configuration for a bounded initial two-sided quote.
///
/// After stream acknowledgement, request a depth-one snapshot unless a
/// stream image arrives first. Any stricter book age policy still applies.
#[derive(Debug)]
pub struct TBankInitialQuoteConfig {
    pub base: Box<dyn ClientConfig>,
    pub max_age_ns: NonZeroU64,
}

impl ClientConfig for TBankInitialQuoteConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Wrap a T-Bank data configuration, including optional calendars and cache,
/// to reject stale book snapshots and derived quotes at receipt.
#[derive(Debug)]
pub struct TBankBookDataConfig {
    pub base: Box<dyn ClientConfig>,
    pub max_book_age_ns: NonZeroU64,
}

impl ClientConfig for TBankBookDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Authenticate definitions on connection and use the same terms for historical bars.
/// An empty mapping list resolves supported candle types from the universe on demand.
#[derive(Clone, Debug)]
pub struct TBankProviderDataConfig {
    pub base: TBankDataConfig,
    pub universe: TBankInstrumentUniverse,
}

impl ClientConfig for TBankProviderDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Opt-in terms for T-Bank history, live candles and reconnect repairs.
/// Base mappings identify each stream and set its minimum precision.
#[derive(Clone, Debug)]
pub struct TBankDatedDataConfig {
    pub base: TBankDataConfig,
    pub terms: std::sync::Arc<TermsBook>,
}

impl ClientConfig for TBankDatedDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Optional validation policy for historical requests. Missing slots may be
/// legitimate illiquidity; strict coverage is therefore an explicit opt-in.
#[derive(Clone, Debug)]
pub struct CalendarPolicy {
    pub calendar: crate::calendar::HistoricalCalendar,
    pub reject_missing_slots: bool,
    pub reject_outside_session: bool,
}

/// Pin each RFUD mapping to a particular issue, including offline requests.
/// Wrap the cache or dated configuration inside this one and sessions outside.
#[derive(Debug)]
pub struct MoexContractDataConfig {
    pub base: Box<dyn ClientConfig>,
    pub futures: Vec<MoexFuturesDescription>,
}

impl ClientConfig for MoexContractDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl MoexContractDataConfig {
    pub(crate) fn validate(
        cards: &[MoexFuturesDescription],
        base: &MoexDataConfig,
        as_of: UnixNanos,
    ) -> anyhow::Result<HashMap<InstrumentId, MoexFuturesDescription>> {
        let mut index = HashMap::new();

        for card in cards {
            card.trading_dates(as_of)?;
            anyhow::ensure!(
                index.insert(card.instrument_id, card.clone()).is_none(),
                "duplicate RFUD contract"
            );
        }
        validate_contract_mappings(base, &index, "RFUD", "forts", "-SPBFUT.MOEX")?;
        Ok(index)
    }
}

/// Pin each ROPD mapping to a premium option listing. Wrap the RFUD
/// configuration inside this one when the client serves both boards.
#[derive(Debug)]
pub struct MoexOptionDataConfig {
    pub base: Box<dyn ClientConfig>,
    pub options: Vec<MoexOptionDescription>,
}

impl ClientConfig for MoexOptionDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl MoexOptionDataConfig {
    pub(crate) fn validate(
        cards: &[MoexOptionDescription],
        base: &MoexDataConfig,
        as_of: UnixNanos,
    ) -> anyhow::Result<HashMap<InstrumentId, MoexOptionDescription>> {
        let mut index = HashMap::new();

        for card in cards {
            card.coverage(as_of)?;
            anyhow::ensure!(
                index.insert(card.instrument_id, card.clone()).is_none(),
                "duplicate ROPD option"
            );
        }
        validate_contract_mappings(base, &index, "ROPD", "options", "-SPBOPT.MOEX")?;
        Ok(index)
    }
}

fn validate_contract_mappings<T>(
    base: &MoexDataConfig,
    index: &HashMap<InstrumentId, T>,
    board: &str,
    market: &str,
    suffix: &str,
) -> anyhow::Result<()> {
    let mut matched = std::collections::HashSet::new();

    for (mapping, security) in &base.instruments {
        let id = mapping.bar_type.instrument_id();

        if security.board == board || id.to_string().ends_with(suffix) || index.contains_key(&id) {
            anyhow::ensure!(
                security.engine == "futures"
                    && security.market == market
                    && security.board == board
                    && id.to_string() == format!("{}{suffix}", security.secid)
                    && index.contains_key(&id),
                "missing or mismatched {board} contract"
            );
            matched.insert(id);
        }
    }
    anyhow::ensure!(
        !index.is_empty() && matched.len() == index.len(),
        "unused or empty {board} contracts"
    );
    Ok(())
}

/// Attach published sessions to fixed, dated, cached or provider-backed clients.
#[derive(Debug)]
pub struct SessionDataConfig {
    pub base: Box<dyn ClientConfig>,
    pub calendars: HashMap<BarType, CalendarPolicy>,
}

impl ClientConfig for SessionDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl SessionDataConfig {
    fn unwrap_config(
        config: &dyn ClientConfig,
    ) -> (&dyn ClientConfig, HashMap<BarType, CalendarPolicy>) {
        if let Some(value) = config.as_any().downcast_ref::<Self>() {
            (value.base.as_ref(), value.calendars.clone())
        } else {
            (config, HashMap::new())
        }
    }
}

#[derive(Clone, Debug)]
pub struct MoexCalendarDataConfig {
    pub base: MoexDatedDataConfig,
    pub calendars: HashMap<BarType, CalendarPolicy>,
}

#[derive(Clone, Debug)]
pub struct TBankCalendarDataConfig {
    pub base: TBankDatedDataConfig,
    pub calendars: HashMap<BarType, CalendarPolicy>,
}

impl ClientConfig for MoexCalendarDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl ClientConfig for TBankCalendarDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl ClientConfig for MoexDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl ClientConfig for TBankDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Cache policy for historical bars and ISS daily observations. Offline also disables live
/// market subscriptions and snapshots on this data client.
#[derive(Clone, Debug)]
pub struct HistoricalCachePolicy {
    pub cache: crate::history_cache::HistoryCache,
    pub offline: bool,
}

/// Cached ISS requests for instruments with constant terms throughout the window.
#[derive(Clone, Debug)]
pub struct MoexFixedCachedDataConfig {
    pub base: MoexDataConfig,
    pub history: HistoricalCachePolicy,
}

impl ClientConfig for MoexFixedCachedDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Debug)]
pub struct MoexCachedDataConfig {
    pub base: MoexCalendarDataConfig,
    pub history: HistoricalCachePolicy,
}

/// Cache historical requests using the configured mappings or a live provider's dated terms.
/// Offline clients use the universe for mapping, board and dated terms only.
/// They never load current definitions from the broker.
#[derive(Clone, Debug)]
pub struct TBankCachedMarketDataConfig {
    pub base: TBankDataConfig,
    pub universe: Option<TBankInstrumentUniverse>,
    pub history: HistoricalCachePolicy,
}

impl ClientConfig for TBankCachedMarketDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Debug)]
pub struct TBankCachedDataConfig {
    pub base: TBankCalendarDataConfig,
    pub history: HistoricalCachePolicy,
}

impl ClientConfig for MoexCachedDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl ClientConfig for TBankCachedDataConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Debug)]
enum Provider {
    Moex(MoexIssClient, usize),
    TBank(TBankClient),
}

#[derive(Clone, Debug)]
enum Selection {
    Moex(BarMapping, Security),
    TBank(BarMapping, String),
}

impl Selection {
    fn mapping(&self) -> BarMapping {
        match self {
            Self::Moex(mapping, _) | Self::TBank(mapping, _) => *mapping,
        }
    }
}

/// Historical requests and live subscriptions through the native data engine.
#[derive(Debug)]
pub struct RussianHistoryDataClient {
    id: ClientId,
    provider: Provider,
    instruments: Option<TBankInstrumentProvider>,
    definitions: Arc<Mutex<InstrumentStore>>,
    selections: HashMap<BarType, Selection>,
    futures: HashMap<InstrumentId, MoexFuturesDescription>,
    options: HashMap<InstrumentId, MoexOptionDescription>,
    sender: EventSender<DataEvent>,
    tasks: TaskGroup,
    request_slots: Arc<tokio::sync::Semaphore>,
    connected: bool,
    streams: Subscriptions,
    historical_terms: Option<std::sync::Arc<TermsBook>>,
    iss_volume_units: HashMap<BarType, crate::moex::IssVolumeUnit>,
    calendars: HashMap<BarType, CalendarPolicy>,
    history_cache: Option<HistoricalCachePolicy>,
}

impl RussianHistoryDataClient {
    fn new(
        id: ClientId,
        provider: Provider,
        selections: Vec<Selection>,
        instruments: Option<TBankInstrumentProvider>,
    ) -> anyhow::Result<Self> {
        let mut index = HashMap::new();

        for selection in selections {
            let mapping = selection.mapping();
            let minutes = mapping.minutes()?;

            match &selection {
                Selection::Moex(_, security) => {
                    anyhow::ensure!(matches!(minutes, 1 | 10 | 60), "unsupported ISS interval");
                    security.validate()?;
                }
                Selection::TBank(_, uid) => {
                    if let Some(source) = &instruments {
                        let current = MarketMapping::from_bar(mapping, uid)?;
                        anyhow::ensure!(
                            source.universe().mapping(current.instrument) == Some(&current),
                            "bar mapping conflicts with instrument provider"
                        );
                    }
                    crate::tbank::interval(minutes)?;
                    crate::common::segment(uid)?;
                    anyhow::ensure!(
                        mapping.volume_multiplier.fract().is_zero(),
                        "lot size must be integral"
                    );
                }
            }
            anyhow::ensure!(
                index.insert(mapping.bar_type, selection).is_none(),
                "duplicate bar mapping"
            );
        }
        anyhow::ensure!(
            !index.is_empty() || instruments.is_some() || matches!(&provider, Provider::Moex(_, _)),
            "at least one explicit mapping is required"
        );
        let sender = try_get_data_event_sender().context("data event sender is not initialized")?;
        let mut instruments = instruments;
        let definitions = instruments
            .as_mut()
            .map_or_else(InstrumentStore::new, |source| {
                std::mem::take(source.store_mut())
            });
        Ok(Self {
            id,
            provider,
            definitions: Arc::new(Mutex::new(definitions)),
            instruments,
            selections: index,
            futures: HashMap::new(),
            options: HashMap::new(),
            sender,
            tasks: TaskGroup::new(),
            request_slots: Arc::new(tokio::sync::Semaphore::new(4)),
            connected: false,
            streams: Subscriptions::new(id),
            historical_terms: None,
            iss_volume_units: HashMap::new(),
            calendars: HashMap::new(),
            history_cache: None,
        })
    }

    // Named snapshot tasks already hold a slot. History waits for one under
    // the same cancellation policy as its subsequent network or archive read.
    fn spawn_request<F>(
        &self,
        request_id: UUID4,
        name: Option<&'static str>,
        work: impl FnOnce(Arc<PendingResponse>) -> F,
    ) -> anyhow::Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let pending = Arc::new(PendingResponse {
            request_id,
            sender: self.sender.clone(),
            finished: AtomicBool::new(false),
        });
        let task = work(Arc::clone(&pending));
        let result = match name {
            Some(name) => self
                .tasks
                .spawn_named(name, task)
                .map(|_| ())
                .map_err(Into::into),
            None => self.spawn_history(task),
        };

        if result.is_err() {
            pending.finished.store(true, Ordering::Release);
        }
        result
    }

    // One catalog request can fan out into a separate missing interval per
    // instrument. Bound queued work independently of concurrent broker calls.
    fn spawn_history(&self, work: impl Future<Output = ()> + Send + 'static) -> anyhow::Result<()> {
        anyhow::ensure!(self.tasks.len() < 64, RequestCapacityError::Historical);
        let slots = Arc::clone(&self.request_slots);
        let cancel = self.tasks.cancellation_token();
        self.tasks.spawn(async move {
            let _slot = tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                permit = slots.acquire() => permit.expect("request semaphore is never closed"),
            };
            work.await;
        })?;
        Ok(())
    }

    fn bar_selection(&self, bar_type: BarType) -> anyhow::Result<Selection> {
        if self.selections.is_empty()
            && let Some(provider) = &self.instruments
        {
            let (mapping, uid) = provider.universe().bar_mapping(bar_type)?;
            return Ok(Selection::TBank(mapping, uid));
        }
        self.selections
            .get(&bar_type)
            .cloned()
            .context("unmapped bar type")
    }

    fn install_calendars(
        &mut self,
        calendars: HashMap<BarType, CalendarPolicy>,
    ) -> anyhow::Result<()> {
        for (bar_type, policy) in &calendars {
            let selection = self
                .bar_selection(*bar_type)
                .context("calendar has unmapped bar type")?;
            anyhow::ensure!(
                policy.calendar.instrument == bar_type.instrument_id(),
                "calendar instrument mismatch"
            );

            let id = bar_type.instrument_id();
            let board = match &selection {
                Selection::Moex(_, security) => Some(security.board.as_str()),
                Selection::TBank(..) => match &self.instruments {
                    Some(provider) => Some(provider.universe().class_code(id)?),
                    None => id.symbol.as_str().rsplit_once('-').map(|(_, board)| board),
                },
            };
            anyhow::ensure!(
                board.is_none_or(|value| value == policy.calendar.board),
                "calendar board mismatch"
            );
            policy
                .calendar
                .validate_schedule(get_atomic_clock_realtime().get_time_ns())?;
        }
        self.calendars = calendars;
        Ok(())
    }

    fn instrument_store(
        &self,
        client: Option<ClientId>,
    ) -> anyhow::Result<MutexGuard<'_, InstrumentStore>> {
        anyhow::ensure!(
            self.connected && client.is_none_or(|id| id == self.id),
            "invalid instrument request routing"
        );
        let store = self
            .definitions
            .lock()
            .map_err(|_| anyhow::anyhow!("instrument store poisoned"))?;
        anyhow::ensure!(store.is_initialized(), "instrument provider unavailable");
        Ok(store)
    }

    fn send_instrument_response(&self, response: DataResponse) -> anyhow::Result<()> {
        // Only a complete, verified snapshot is eligible for DataEngine catalog writes.
        let envelope = DataResponseEnvelope::new(response, true, None);
        self.sender
            .send(DataEvent::ResponseEnvelope(envelope))
            .map_err(|_| anyhow::anyhow!("instrument response receiver closed"))
    }

    fn request_selection(
        &self,
        params: Option<&Params>,
    ) -> anyhow::Result<Option<Vec<InstrumentId>>> {
        let Some(params) = params.filter(|params| !params.is_empty()) else {
            return Ok(None);
        };
        let mut filters = HashMap::new();

        for (key, value) in params {
            // DataEngine owns catalog routing and persistence. Preserve its
            // parameters on the response without treating them as listing fields.
            match key.as_str() {
                "force_instrument_update" | "update_catalog" | "refresh_instruments" => {
                    anyhow::ensure!(
                        value.is_boolean(),
                        "expected boolean instrument routing flag"
                    );
                    continue;
                }
                "catalog_name" => {
                    anyhow::ensure!(
                        value.as_str().is_some_and(|name| !name.trim().is_empty()),
                        "expected non-empty catalog name"
                    );
                    continue;
                }
                _ => {}
            }
            let value = value
                .as_str()
                .context("expected string instrument filter")?;
            filters.insert(key.clone(), value.to_owned());
        }
        let source = self
            .instruments
            .as_ref()
            .context("missing instrument provider")?;
        source.universe().matching_ids(&filters).map(Some)
    }

    fn update_definitions(
        &mut self,
        ids: Option<&[InstrumentId]>,
        venue: Option<Venue>,
        client: Option<ClientId>,
        params: Option<&Params>,
        subscribe: bool,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            is_live_subscription(params) && venue.is_none_or(|venue| venue == Venue::from("MOEX")),
            "invalid MOEX instrument subscription"
        );
        let store = self.instrument_store(client)?;

        if let Some(ids) = ids {
            anyhow::ensure!(
                !ids.is_empty() && ids.iter().all(|id| store.contains(id)),
                "instrument subscription outside configured universe"
            );
        }
        drop(store);
        let source = self
            .instruments
            .as_ref()
            .context("missing instrument provider")?;
        let Provider::TBank(client) = &self.provider else {
            anyhow::bail!("MOEX ISS definition subscriptions are unsupported");
        };
        self.streams.update_definitions(
            ids,
            subscribe,
            Arc::clone(&self.definitions),
            self.sender.clone(),
            || TBankInstrumentProvider::new(client.clone(), source.universe().clone()),
        )
    }

    fn snapshot_mapping(&self, id: InstrumentId, kind: Kind) -> anyhow::Result<MarketMapping> {
        if kind != Kind::Index {
            return self.market_mapping(id);
        }
        anyhow::ensure!(
            !self
                .history_cache
                .as_ref()
                .is_some_and(|policy| policy.offline),
            "offline history client does not support live market requests"
        );
        let uid = crate::catalog::index_uid(id)?;

        for selection in self.selections.values() {
            if let Selection::TBank(bar, configured) = selection
                && bar.bar_type.instrument_id() == id
            {
                anyhow::ensure!(configured == uid, "index UID conflicts with bar mapping");
            }
        }
        // Index points use the full precision of the broker quotation.
        Ok(MarketMapping {
            instrument: id,
            uid: uid.to_owned(),
            price_precision: 9,
            size_precision: 0,
            lot_size: 1,
        })
    }

    fn subscribe_market_snapshot(
        &mut self,
        ids: &[InstrumentId],
        params: Option<&Params>,
        kind: Kind,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            is_live_subscription(params),
            "snapshot resume offsets and provider-specific params are unsupported"
        );
        anyhow::ensure!(self.connected, "market client is disconnected");

        if ids.len() > 1
            && let Provider::TBank(client) = &self.provider
            && let Ok(mappings) = ids
                .iter()
                .map(|&id| self.snapshot_mapping(id, kind))
                .collect::<anyhow::Result<Vec<_>>>()
            && self.streams.can_group_snapshots(&mappings, kind)
        {
            let mut accepted = Vec::new();

            for group in mappings.chunks(crate::subscriptions::snapshot::MAX_SNAPSHOT_BATCH) {
                if let Err(e) = self.streams.subscribe_snapshot_group(
                    client.clone(),
                    group.to_vec(),
                    kind,
                    self.sender.clone(),
                ) {
                    return Err(SubscriptionError::instruments(accepted, e).into());
                }
                accepted.extend(group.iter().map(|m| m.instrument));
            }
            return Ok(());
        }
        execute_instrument_subscriptions(ids, |id| {
            let Provider::TBank(client) = &self.provider else {
                anyhow::bail!("MOEX ISS streaming is unsupported");
            };
            let mapping = self.snapshot_mapping(id, kind)?;
            self.streams
                .subscribe_snapshot(client.clone(), mapping, kind, self.sender.clone())
        })
    }

    fn market_mapping(&self, instrument: InstrumentId) -> anyhow::Result<MarketMapping> {
        anyhow::ensure!(
            !self
                .history_cache
                .as_ref()
                .is_some_and(|policy| policy.offline),
            "offline history client does not support live market requests"
        );

        self.historical_mapping(instrument)
    }

    fn historical_mapping(&self, instrument: InstrumentId) -> anyhow::Result<MarketMapping> {
        if let Some(source) = &self.instruments {
            return source
                .universe()
                .mapping(instrument)
                .cloned()
                .context("unmapped T-Bank instrument");
        }
        let mut selected = None;

        for selection in self.selections.values() {
            if let Selection::TBank(mapping, uid) = selection
                && mapping.bar_type.instrument_id() == instrument
            {
                let current = MarketMapping::from_bar(*mapping, uid)?;
                anyhow::ensure!(
                    selected.as_ref().is_none_or(|prior| prior == &current),
                    "ambiguous T-Bank instrument mapping"
                );
                selected = Some(current);
            }
        }
        selected.context("unmapped T-Bank instrument")
    }

    fn subscribe_l2(
        &mut self,
        instruments: &[InstrumentId],
        book_type: BookType,
        depth: Option<std::num::NonZeroUsize>,
        params: Option<&Params>,
        consumer: Consumer,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            book_type == BookType::L2_MBP && params.is_none(),
            "only L2 exchange snapshots without provider params are supported"
        );
        let depth = depth.map_or(10, |n| n.get());
        execute_instrument_subscriptions(instruments, |id| {
            self.subscribe_stream(id, consumer, depth)
        })
    }

    fn subscribe_stream(
        &mut self,
        instrument: InstrumentId,
        consumer: Consumer,
        depth: usize,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(self.connected, "market client is disconnected");
        let Provider::TBank(client) = &self.provider else {
            anyhow::bail!("MOEX ISS streaming is unsupported");
        };
        let mapping = self.market_mapping(instrument)?;
        self.streams.subscribe(
            client.clone(),
            mapping,
            consumer,
            depth,
            self.sender.clone(),
        )
    }
}

#[async_trait(?Send)]
impl DataClient for RussianHistoryDataClient {
    fn client_id(&self) -> ClientId {
        self.id
    }

    fn venue(&self) -> Option<Venue> {
        None
    }

    fn allows_implicit_default_routing(&self) -> bool {
        false
    }

    fn option_chain_subscribes_greeks(&self) -> bool {
        false
    }

    fn option_chain_quote_max_age(&self) -> Option<DurationNanos> {
        let Provider::TBank(client) = &self.provider else {
            return None;
        };
        Some(nautilus_common::greeks::option_chain_max_age(
            client.max_book_age_ns,
        ))
    }

    fn option_chain_quote_window(
        &self,
        instrument_id: InstrumentId,
    ) -> anyhow::Result<Option<Range<UnixNanos>>> {
        if !matches!(&self.provider, Provider::TBank(_)) {
            return Ok(None);
        }
        let window = self
            .instruments
            .as_ref()
            .context("option chain requires an online instrument provider")?
            .universe()
            .derivative_trading_window(instrument_id)?
            .context("missing option trading window")?;
        Ok(Some(
            window.first_trade..window.last_trade.min(window.expiry),
        ))
    }

    fn requires_option_chain_reference_deadline(&self) -> bool {
        matches!(&self.provider, Provider::TBank(_))
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        self.streams.stop();
        self.tasks.abort();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn is_connected(&self) -> bool {
        self.connected && self.streams.healthy()
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.connected {
            anyhow::ensure!(
                self.streams.healthy(),
                "release failed subscriptions before reconnecting the data client"
            );
            return Ok(());
        }

        if let Provider::TBank(client) = &self.provider
            && !self
                .history_cache
                .as_ref()
                .is_some_and(|policy| policy.offline)
        {
            let dfas: Vec<_> = self
                .selections
                .values()
                .filter_map(|selection| match selection {
                    Selection::TBank(mapping, uid)
                        if mapping.bar_type.instrument_id().venue.as_str()
                            == crate::catalog::dfa::DFA_ROUTE =>
                    {
                        Some((*mapping, uid.as_str()))
                    }
                    _ => None,
                })
                .collect();

            if !dfas.is_empty() {
                crate::catalog::dfa::verify(&client.dfa_instruments().await?, &dfas)?;
            }
        }

        if let Some(source) = &self.instruments {
            let (items, pending) = source.stage_refresh(None, None).await?;

            let mut store = self
                .definitions
                .lock()
                .map_err(|_| anyhow::anyhow!("instrument store poisoned"))?;
            anyhow::ensure!(!self.sender.is_closed(), "instrument data receiver closed");
            crate::provider::validate_refresh(&store, items.get_all().values())?;
            pending.commit(source.universe())?;
            *store = items;

            for item in store.get_all().values() {
                self.sender
                    .send(DataEvent::Data(Data::Instrument(Box::new(item.clone()))))
                    .map_err(|_| anyhow::anyhow!("instrument data receiver closed"))?;
            }
        }

        if !self.tasks.is_open() {
            self.tasks
                .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
                .await?;
            self.tasks.start_generation()?;
        }
        self.streams.connect().await?;
        self.connected = true;
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        self.tasks.begin_shutdown();
        let streams = self.streams.disconnect().await;
        self.tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
            .await?;
        streams
    }

    fn request_data(&self, request: RequestCustomData) -> anyhow::Result<()> {
        self.request_settlements(request)
    }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        anyhow::ensure!(
            request.start.is_none() && request.end.is_none(),
            "only current instrument snapshots are supported"
        );
        self.request_definitions(
            request.request_id,
            request.client_id,
            Some(request.instrument_ids),
            request.params,
        )
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        anyhow::ensure!(
            request.start.is_none()
                && request.end.is_none()
                && request.venue.is_none_or(|v| v == Venue::from("MOEX")),
            "only current MOEX instrument snapshots are supported"
        );
        self.request_definitions(request.request_id, request.client_id, None, request.params)
    }

    fn request_bars(&self, request: RequestBars) -> anyhow::Result<()> {
        // Bound broker calls before admitting a historical request
        const TBANK_REQUEST_BUDGET: usize = 64;

        anyhow::ensure!(
            self.connected && request.client_id.is_none_or(|id| id == self.id),
            "invalid historical request routing"
        );
        let bar_type = request.single_bar_type()?;
        let selection = self.bar_selection(bar_type)?;
        let start = request.start.context("explicit UTC start is required")?;
        let end = request.end.context("explicit UTC end is required")?;
        let (from, to, availability) = history_window(
            request.params.as_ref(),
            start,
            end,
            Some(selection.mapping()),
            request.limit.is_some(),
        )?;
        anyhow::ensure!(from < to, "invalid historical window");

        if let Some(card) = self.futures.get(&bar_type.instrument_id()) {
            card.check_bar_window(from, to, get_atomic_clock_realtime().get_time_ns())?;
        }

        if let Some(card) = self.options.get(&bar_type.instrument_id()) {
            card.check_bar_window(from, to, get_atomic_clock_realtime().get_time_ns())?;
        }
        let historical_terms = self.historical_terms.clone();
        #[cfg(unix)]
        let history_cache = self.history_cache.clone();

        if let Selection::TBank(mapping, _) = &selection {
            if let Some(book) = &historical_terms {
                crate::tbank::dated_history_windows(
                    *mapping,
                    book,
                    from,
                    to,
                    TBANK_REQUEST_BUDGET,
                )?;
            } else {
                crate::tbank::validate_history_range(*mapping, from, to, TBANK_REQUEST_BUDGET)?;
            }
        }
        let iss_volume_unit = self.iss_volume_units.get(&bar_type).copied();
        if let (Provider::Moex(_, pages), Selection::Moex(mapping, _), Some(book)) =
            (&self.provider, &selection, &historical_terms)
        {
            let unit = iss_volume_unit.context("missing explicit ISS volume semantics")?;
            let windows = crate::moex::dated_history_windows(*mapping, book, from, to, unit)?;
            anyhow::ensure!(
                windows.len() <= *pages / 2,
                "dated ISS page budget exhausted"
            );
        }
        let calendar = self.calendars.get(&bar_type).cloned();
        let calendar_board = match &selection {
            Selection::Moex(_, security) => Some(security.board.clone()),
            Selection::TBank(_, _) => calendar
                .as_ref()
                .map(|policy| policy.calendar.board.clone()),
        };
        let mapping = selection.mapping();
        let start_ns = nautilus_core::datetime::try_datetime_to_unix_nanos(from)?;
        let end_ns = nautilus_core::datetime::try_datetime_to_unix_nanos(to)?;

        if let Some(policy) = &calendar {
            let now = get_atomic_clock_realtime().get_time_ns();
            policy.calendar.validate_schedule(now)?;
            anyhow::ensure!(
                policy.calendar.instrument == bar_type.instrument_id()
                    && calendar_board.as_deref() == Some(policy.calendar.board.as_str())
                    && policy.calendar.from <= start_ns
                    && end_ns <= now
                    && end_ns <= policy.calendar.to,
                "historical calendar does not cover request"
            );
        }
        let client_id = request.client_id.unwrap_or(self.id);
        let provider = self.provider.clone();
        let cancel = self.tasks.cancellation_token();
        self.spawn_request(request.request_id, None, |sender| async move {
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                result = async {
                    let mut bars: Vec<Bar> = async {
                    match (provider, selection) {
                        (Provider::Moex(client, pages), Selection::Moex(mapping, security)) => {
                            if let Some(book) = historical_terms {
                                let unit = iss_volume_unit.context("missing explicit ISS volume semantics")?;
                                #[cfg(unix)]
                                if let Some(policy) = &history_cache {
                                    let history = client.cached_dated_history(&policy.cache, &security, mapping,
                                        &book, from, to, unit, pages, policy.offline).await?;
                                    return Ok::<Vec<Bar>, anyhow::Error>(
                                        history.into_iter().flat_map(|(_, segment)| segment.bars).collect());
                                }
                                let history = client.dated_history(&security, mapping, &book, from, to, unit, pages).await?;
                                Ok(history.into_iter().flat_map(|(_, segment)| segment.bars).collect())
                            } else {
                                #[cfg(unix)]
                                if let Some(policy) = &history_cache {
                                    return Ok(client.cached_history(&policy.cache, &security, mapping,
                                        from, to, pages, policy.offline).await?.bars);
                                }
                                client.bars(&security, mapping, from, to, pages).await
                            }
                        },
                        (Provider::TBank(client), Selection::TBank(mapping, uid)) => {
                            if let Some(book) = historical_terms {
                                #[cfg(unix)]
                                if let Some(policy) = &history_cache {
                                    let history = client.cached_dated_history(&policy.cache, &uid, mapping,
                                        &book, from, to, TBANK_REQUEST_BUDGET, policy.offline).await?;
                                    return Ok::<Vec<Bar>, anyhow::Error>(
                                        history.into_iter().flat_map(|(_, segment)| segment.bars).collect());
                                }
                                let history = client.dated_history(&uid, mapping, &book, from, to, TBANK_REQUEST_BUDGET).await?;
                                Ok(history.into_iter().flat_map(|(_, segment)| segment.bars).collect())
                            } else {
                                #[cfg(unix)]
                                if let Some(policy) = &history_cache {
                                    return Ok(client.cached_history(&policy.cache, &uid, mapping,
                                        from, to, TBANK_REQUEST_BUDGET, policy.offline).await?.bars);
                                }
                                client.bars_range(&uid, mapping, from, to, TBANK_REQUEST_BUDGET).await
                            }
                        },
                        _ => anyhow::bail!("provider/selection mismatch"),
                    }
                    }.await?;
                    if let Some(policy) = calendar {
                        let report = policy.calendar.assess(mapping,
                            calendar_board.as_deref().context("missing calendar board")?,
                            start_ns, end_ns, get_atomic_clock_realtime().get_time_ns(), &bars)?;
                        anyhow::ensure!(!policy.reject_missing_slots || report.missing_full_slots.is_empty(),
                            "historical calendar detected {} missing full slots", report.missing_full_slots.len());
                        anyhow::ensure!(!policy.reject_outside_session || report.outside_session.is_empty(),
                            "historical calendar detected {} outside-session bars", report.outside_session.len());
                        if !report.missing_full_slots.is_empty() || !report.outside_session.is_empty()
                            || !report.partial_or_unaligned.is_empty() {
                            log::warn!("historical coverage {}: missing={}, outside={}, partial={}",
                                bar_type, report.missing_full_slots.len(), report.outside_session.len(),
                                report.partial_or_unaligned.len());
                        }
                    }
                    availability.apply(&mut bars)?;
                    if matches!(availability, ReplayAvailability::AssumedDelayNs(_)) {
                        // ISS may close a short auction candle inside the leading interval.
                        bars.retain(|bar| bar.ts_init.to_datetime_utc() >= start && bar.ts_init.to_datetime_utc() <= end);
                    }
                    Ok(bars)
                } => result,
            };

            match result {
                Ok(mut bars) if !cancel.is_cancelled() => {
                    // Check the entire requested window before selecting the latest closed bars.
                    if let Some(limit) = request.limit {
                        bars.drain(..bars.len().saturating_sub(limit.get()));
                    }

                    if writes_catalog(request.params.as_ref()) {
                        align_catalog_bars(&mut bars);
                    }
                    let response = DataResponse::Bars(BarsResponse::new(
                        request.request_id, client_id, bar_type, bars,
                        // Both sources bound candle time. BarsResponse would filter by
                        // receipt time, dropping history downloaded after the requested end.
                        None, None,
                        get_atomic_clock_realtime().get_time_ns(), request.params,
                    ));

                    if sender.send(history_response(response, request.limit)).is_err() {
                        log::error!("historical data receiver closed");
                    }
                }
                Err(e) => {
                    let failure = DataRequestFailed { request_id: request.request_id,
                        reason: format!("historical bar request failed: {e:#}"), response: None };
                    let _ = sender.send(DataEvent::RequestFailed(failure));
                },
                _ => {}
            }
        })?;
        Ok(())
    }

    fn request_option_chain_reference_price(
        &self,
        request: RequestOptionChainReferencePrice,
    ) -> anyhow::Result<()> {
        self.request_chain_reference(request)
    }

    fn request_quotes(&self, request: RequestQuotes) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.connected && request.client_id.is_none_or(|id| id == self.id),
            "invalid quote request routing"
        );
        validate_quote_request(&request)?;
        let Provider::TBank(client) = &self.provider else {
            anyhow::bail!("MOEX ISS current quotes are unsupported");
        };
        let mappings = request
            .instrument_ids
            .iter()
            .map(|&id| self.market_mapping(id))
            .collect::<anyhow::Result<Vec<_>>>()?;
        crate::market::validate_snapshot_selection(&mappings)?;
        let slot = Arc::clone(&self.request_slots)
            .try_acquire_owned()
            .context(RequestCapacityError::Market)?;
        let client = client.clone();
        let cancel = self.tasks.cancellation_token();
        let client_id = self.id;
        self.spawn_request(
            request.request_id,
            Some("tbank-quote-request"),
            |sender| async move {
                let _slot = slot;
                let result = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    result = client.current_quotes(&mappings) => result,
                };

                if cancel.is_cancelled() {
                    return;
                }
                let event = match result {
                    Ok((init, quotes)) => {
                        completed_history(DataResponse::Quotes(QuotesResponse::new(
                            request.request_id,
                            client_id,
                            request.instrument_ids,
                            quotes,
                            None,
                            None,
                            init,
                            request.params,
                        )))
                    }
                    Err(e) => DataEvent::RequestFailed(DataRequestFailed {
                        request_id: request.request_id,
                        reason: format!("T-Bank current quotes failed: {e:#}"),
                        response: None,
                    }),
                };

                if sender.send(event).is_err() {
                    log::error!("quote response receiver closed");
                }
            },
        )?;
        Ok(())
    }

    fn request_trades(&self, request: RequestTrades) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.connected && request.client_id.is_none_or(|id| id == self.id),
            "invalid historical request routing"
        );
        anyhow::ensure!(
            request.limit.is_none() || request.instrument_ids.len() == 1,
            "a trade limit requires one instrument"
        );
        let Provider::TBank(client) = &self.provider else {
            anyhow::bail!("MOEX ISS recent trades are unsupported");
        };
        let from = request
            .start
            .context("explicit UTC trade start is required")?;
        let to = request
            .end
            .unwrap_or_else(|| get_atomic_clock_realtime().get_time_ns().to_datetime_utc());
        let (from, to, availability) = history_window(
            request.params.as_ref(),
            from,
            to,
            None,
            request.limit.is_some(),
        )?;
        crate::market::validate_trade_window(request.instrument_ids.len(), from, to)?;
        let mappings = request
            .instrument_ids
            .iter()
            .map(|id| self.historical_mapping(*id))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let history = self.history_cache.clone();
        let terms = self.historical_terms.clone();
        let client = client.clone();
        let cancel = self.tasks.cancellation_token();
        let client_id = request.client_id.unwrap_or(self.id);

        self.spawn_request(request.request_id, None, |sender| async move {
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                result = client.trade_history(
                    &mappings, from, to, request.limit.map(|n| n.get()),
                    terms.as_deref(), history.as_ref(),
                ) => result,
            };

            if cancel.is_cancelled() {
                return;
            }
            let init = get_atomic_clock_realtime().get_time_ns();
            let result = result.and_then(|history| match availability {
                ReplayAvailability::Observed => history.into_batch(init),
                ReplayAvailability::AssumedDelayNs(_) => history.replay(availability),
            });
            // The broker bounds apply to ts_event. Applying them to the
            // later batch ts_init would discard the complete response.
            let event = match result {
                Ok(mut ticks) => {
                    if writes_catalog(request.params.as_ref()) {
                        align_catalog_trades(&mut ticks);
                    }
                    let response = DataResponse::Trades(TradesResponse::new(
                        request.request_id,
                        client_id,
                        request.instrument_ids,
                        ticks,
                        None,
                        None,
                        init,
                        request.params,
                    ));
                    history_response(response, request.limit)
                }
                Err(e) => DataEvent::RequestFailed(DataRequestFailed {
                    request_id: request.request_id,
                    reason: format!("T-Bank recent trades failed: {e:#}"),
                    response: None,
                }),
            };

            if sender.send(event).is_err() {
                log::error!("historical trade receiver closed");
            }
        })?;
        Ok(())
    }

    fn request_book_snapshot(&self, request: RequestBookSnapshot) -> anyhow::Result<()> {
        self.request_current_book(books::Read::try_from(request)?)
    }

    fn request_book_depth(&self, request: RequestBookDepth) -> anyhow::Result<()> {
        self.request_current_book(books::Read::try_from(request)?)
    }

    fn request_book_deltas(&self, request: RequestBookDeltas) -> anyhow::Result<()> {
        self.request_current_book(books::Read::try_from(request)?)
    }

    fn subscribe(&mut self, _cmd: SubscribeCustomData) -> anyhow::Result<()> {
        anyhow::bail!("historical-only client does not support subscriptions")
    }

    fn subscribe_instruments(&mut self, cmd: SubscribeInstruments) -> anyhow::Result<()> {
        self.update_definitions(
            None,
            Some(cmd.venue),
            cmd.client_id,
            cmd.params.as_ref(),
            true,
        )
    }

    fn subscribe_instrument(&mut self, cmd: SubscribeInstrument) -> anyhow::Result<()> {
        self.update_definitions(
            Some(&cmd.instrument_ids),
            cmd.venue,
            cmd.client_id,
            cmd.params.as_ref(),
            true,
        )
    }

    fn subscribe_book_deltas(&mut self, cmd: SubscribeBookDeltas) -> anyhow::Result<()> {
        self.subscribe_l2(
            &cmd.instrument_ids,
            cmd.book_type,
            cmd.depth,
            cmd.params.as_ref(),
            Consumer::Deltas,
        )
    }

    fn subscribe_book_depth(&mut self, cmd: SubscribeBookDepth) -> anyhow::Result<()> {
        self.subscribe_l2(
            &cmd.instrument_ids,
            cmd.book_type,
            cmd.depth,
            cmd.params.as_ref(),
            Consumer::Depth,
        )
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        anyhow::ensure!(
            is_live_subscription(cmd.params.as_ref()),
            "quote resume offsets and provider-specific params are unsupported"
        );
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.subscribe_stream(id, Consumer::Quote, 1)
        })
    }

    fn subscribe_trades(&mut self, cmd: SubscribeTrades) -> anyhow::Result<()> {
        anyhow::ensure!(
            is_live_subscription(cmd.params.as_ref()),
            "trade resume offsets and provider-specific params are unsupported"
        );
        anyhow::ensure!(self.connected, "market client is disconnected");
        let Provider::TBank(client) = &self.provider else {
            anyhow::bail!("MOEX ISS streaming is unsupported");
        };
        let client = client.clone();
        // A new homogeneous batch can share one server stream. Preserve
        // member-by-member acceptance for unmapped or existing subscriptions.
        if cmd.instrument_ids.len() > 1
            && let Ok(mappings) = cmd
                .instrument_ids
                .iter()
                .map(|&id| self.market_mapping(id))
                .collect::<anyhow::Result<Vec<_>>>()
            && self.streams.can_group_trades(&mappings)
        {
            // Bound the number of instruments affected by a single failed stream.
            const MAX_TRADE_BATCH: usize = 16;
            let mut accepted = Vec::new();
            let mut failure = None;

            for group in mappings.chunks(MAX_TRADE_BATCH) {
                match self.streams.subscribe_trade_batch(
                    client.clone(),
                    group.to_vec(),
                    self.historical_terms.clone(),
                    self.sender.clone(),
                ) {
                    Ok(()) => accepted.extend(group.iter().map(|mapping| mapping.instrument)),
                    Err(e) => failure = Some(e),
                }
            }

            if let Some(e) = failure {
                return Err(SubscriptionError::instruments(accepted, e).into());
            }
            return Ok(());
        }
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            let mapping = self.market_mapping(id)?;
            self.streams.subscribe_trades(
                client.clone(),
                mapping,
                self.historical_terms.clone(),
                self.sender.clone(),
            )
        })
    }

    fn subscribe_mark_prices(&mut self, _cmd: SubscribeMarkPrices) -> anyhow::Result<()> {
        anyhow::bail!("historical-only client does not support subscriptions")
    }

    fn subscribe_index_prices(&mut self, cmd: SubscribeIndexPrices) -> anyhow::Result<()> {
        self.subscribe_market_snapshot(&cmd.instrument_ids, cmd.params.as_ref(), Kind::Index)
    }

    fn subscribe_funding_rates(&mut self, _cmd: SubscribeFundingRates) -> anyhow::Result<()> {
        anyhow::bail!("historical-only client does not support subscriptions")
    }

    fn subscribe_bars(&mut self, cmd: SubscribeBars) -> anyhow::Result<()> {
        anyhow::ensure!(self.connected, "market client is disconnected");
        anyhow::ensure!(
            !self
                .history_cache
                .as_ref()
                .is_some_and(|policy| policy.offline),
            "offline history client does not support live market requests"
        );
        let now = get_atomic_clock_realtime().get_time_ns();
        let Provider::TBank(client) = &self.provider else {
            anyhow::bail!("MOEX ISS streaming is unsupported");
        };
        let client = client.clone();
        let cursor = candles::Cursor::parse(cmd.params.as_ref())?;
        execute_bar_subscriptions(&cmd.bar_types, |bar_type| {
            let Selection::TBank(mapping, uid) = self.bar_selection(bar_type)? else {
                anyhow::bail!("provider mismatch");
            };
            let calendar = self.calendars.get(&bar_type).map(|p| &p.calendar);
            let start = cursor.resume_start(now, calendar)?;
            self.streams.subscribe_candles(
                client.clone(),
                mapping,
                uid,
                candles::Recovery {
                    start,
                    scheduled_days: cursor.days,
                    terms: self.historical_terms.clone(),
                    calendar: calendar.cloned(),
                },
                self.sender.clone(),
            )
        })
    }

    fn subscribe_instrument_status(
        &mut self,
        cmd: SubscribeInstrumentStatus,
    ) -> anyhow::Result<()> {
        self.subscribe_market_snapshot(&cmd.instrument_ids, cmd.params.as_ref(), Kind::Status)
    }

    fn subscribe_instrument_close(&mut self, cmd: SubscribeInstrumentClose) -> anyhow::Result<()> {
        self.subscribe_market_snapshot(&cmd.instrument_ids, cmd.params.as_ref(), Kind::Close)
    }

    fn subscribe_option_greeks(&mut self, _cmd: SubscribeOptionGreeks) -> anyhow::Result<()> {
        anyhow::bail!("option Greeks feed unavailable")
    }

    fn unsubscribe(&mut self, _cmd: &UnsubscribeCustomData) -> anyhow::Result<()> {
        anyhow::bail!("historical-only client does not support subscriptions")
    }

    fn unsubscribe_instruments(&mut self, cmd: &UnsubscribeInstruments) -> anyhow::Result<()> {
        self.update_definitions(
            None,
            Some(cmd.venue),
            cmd.client_id,
            cmd.params.as_ref(),
            false,
        )
    }

    fn unsubscribe_instrument(&mut self, cmd: &UnsubscribeInstrument) -> anyhow::Result<()> {
        self.update_definitions(
            Some(&cmd.instrument_ids),
            cmd.venue,
            cmd.client_id,
            cmd.params.as_ref(),
            false,
        )
    }

    fn unsubscribe_book_deltas(&mut self, cmd: &UnsubscribeBookDeltas) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.params.is_none(),
            "provider-specific unsubscribe params are unsupported"
        );
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.streams.unsubscribe(id, Consumer::Deltas);
            Ok(())
        })
    }

    fn unsubscribe_book_depth(&mut self, cmd: &UnsubscribeBookDepth) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.params.is_none(),
            "provider-specific unsubscribe params are unsupported"
        );
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.streams.unsubscribe(id, Consumer::Depth);
            Ok(())
        })
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.params.is_none(),
            "provider-specific unsubscribe params are unsupported"
        );
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.streams.unsubscribe(id, Consumer::Quote);
            Ok(())
        })
    }

    fn unsubscribe_trades(&mut self, cmd: &UnsubscribeTrades) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.params.is_none(),
            "provider-specific unsubscribe params are unsupported"
        );
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.streams.unsubscribe_trades(id);
            Ok(())
        })
    }

    fn unsubscribe_mark_prices(&mut self, _cmd: &UnsubscribeMarkPrices) -> anyhow::Result<()> {
        anyhow::bail!("historical-only client does not support subscriptions")
    }

    fn unsubscribe_index_prices(&mut self, cmd: &UnsubscribeIndexPrices) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.params.is_none(),
            "provider-specific unsubscribe params are unsupported"
        );
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.streams.unsubscribe_snapshot(id, Kind::Index);
            Ok(())
        })
    }

    fn unsubscribe_funding_rates(&mut self, _cmd: &UnsubscribeFundingRates) -> anyhow::Result<()> {
        anyhow::bail!("historical-only client does not support subscriptions")
    }

    fn unsubscribe_bars(&mut self, cmd: &UnsubscribeBars) -> anyhow::Result<()> {
        candles::Cursor::parse(cmd.params.as_ref())?;
        execute_bar_subscriptions(&cmd.bar_types, |bar_type| {
            self.streams.unsubscribe_candles(bar_type);
            Ok(())
        })
    }

    fn unsubscribe_instrument_status(
        &mut self,
        cmd: &UnsubscribeInstrumentStatus,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.params.is_none(),
            "provider-specific unsubscribe params are unsupported"
        );
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.streams.unsubscribe_snapshot(id, Kind::Status);
            Ok(())
        })
    }

    fn unsubscribe_instrument_close(
        &mut self,
        cmd: &UnsubscribeInstrumentClose,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.params.is_none(),
            "provider-specific unsubscribe params are unsupported"
        );
        execute_instrument_subscriptions(&cmd.instrument_ids, |id| {
            self.streams.unsubscribe_snapshot(id, Kind::Close);
            Ok(())
        })
    }

    fn unsubscribe_option_greeks(&mut self, _cmd: &UnsubscribeOptionGreeks) -> anyhow::Result<()> {
        anyhow::bail!("option Greeks feed unavailable")
    }
}

/// Registers a historical-only MOEX client using the standard native factory interface.
#[derive(Clone, Copy, Debug, Default)]
pub struct MoexDataClientFactory;

impl DataClientFactory for MoexDataClientFactory {
    fn name(&self) -> &'static str {
        "MOEX_ISS"
    }
    fn config_type(&self) -> &'static str {
        "MoexDataConfig"
    }

    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let (config, mut calendars) = SessionDataConfig::unwrap_config(config);
        let (config, options) =
            if let Some(scope) = config.as_any().downcast_ref::<MoexOptionDataConfig>() {
                (scope.base.as_ref(), Some(scope.options.as_slice()))
            } else {
                (config, None)
            };
        let (config, cards) =
            if let Some(scope) = config.as_any().downcast_ref::<MoexContractDataConfig>() {
                (scope.base.as_ref(), Some(scope.futures.as_slice()))
            } else {
                (config, None)
            };
        let (config, history_cache): (&dyn ClientConfig, _) = if let Some(value) =
            config.as_any().downcast_ref::<MoexCachedDataConfig>()
        {
            (&value.base, Some(value.history.clone()))
        } else if let Some(value) = config.as_any().downcast_ref::<MoexFixedCachedDataConfig>() {
            (&value.base, Some(value.history.clone()))
        } else {
            (config, None)
        };
        #[cfg(not(unix))]
        anyhow::ensure!(
            history_cache.is_none(),
            "historical disk cache requires Unix"
        );
        let config: &dyn ClientConfig =
            if let Some(value) = config.as_any().downcast_ref::<MoexCalendarDataConfig>() {
                for (bar_type, policy) in &value.calendars {
                    anyhow::ensure!(
                        calendars.insert(*bar_type, policy.clone()).is_none(),
                        "duplicate calendar policy"
                    );
                }
                &value.base
            } else {
                config
            };
        let (config, terms, units) =
            if let Some(dated) = config.as_any().downcast_ref::<MoexDatedDataConfig>() {
                anyhow::ensure!(
                    !dated.base.instruments.is_empty()
                        && dated.volume_units.len() == dated.base.instruments.len()
                        && dated
                            .base
                            .instruments
                            .iter()
                            .all(|(mapping, _)| dated.volume_units.contains_key(&mapping.bar_type)),
                    "dated ISS requires exactly one volume convention per bar type"
                );
                (
                    &dated.base,
                    Some(dated.terms.clone()),
                    dated.volume_units.clone(),
                )
            } else {
                (
                    config
                        .as_any()
                        .downcast_ref::<MoexDataConfig>()
                        .context("expected MoexDataConfig")?,
                    None,
                    HashMap::new(),
                )
            };
        anyhow::ensure!(
            (1..=1000).contains(&config.max_pages),
            "invalid ISS page budget"
        );
        let provider = Provider::Moex(MoexIssClient::new(config.timeout_secs)?, config.max_pages);
        let selections = config
            .instruments
            .iter()
            .map(|(m, s)| Selection::Moex(*m, s.clone()))
            .collect();
        let mut client =
            RussianHistoryDataClient::new(ClientId::from(name), provider, selections, None)?;
        client.historical_terms = terms;
        client.iss_volume_units = units;

        if let Some(cards) = cards {
            client.futures = MoexContractDataConfig::validate(
                cards,
                config,
                get_atomic_clock_realtime().get_time_ns(),
            )?;
        }

        if let Some(options) = options {
            client.options = MoexOptionDataConfig::validate(
                options,
                config,
                get_atomic_clock_realtime().get_time_ns(),
            )?;
        }
        client.install_calendars(calendars)?;
        client.history_cache = history_cache;
        Ok(Box::new(client))
    }
}

/// Registers a T-Bank client for historical requests and live subscriptions.
#[derive(Clone, Copy, Debug, Default)]
pub struct TBankDataClientFactory;

impl DataClientFactory for TBankDataClientFactory {
    fn name(&self) -> &'static str {
        "TBANK"
    }
    fn config_type(&self) -> &'static str {
        "TBankDataConfig"
    }

    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let monitored = config.as_any().downcast_ref::<TBankMonitoredDataConfig>();
        let config = monitored.map_or(config, |policy| policy.base.as_ref());
        let initial = config.as_any().downcast_ref::<TBankInitialQuoteConfig>();
        let config = initial.map_or(config, |policy| policy.base.as_ref());
        let policy = config.as_any().downcast_ref::<TBankBookDataConfig>();
        let config = policy.map_or(config, |policy| policy.base.as_ref());
        let (config, mut calendars) = SessionDataConfig::unwrap_config(config);
        let (config, universe, history_cache): (&dyn ClientConfig, _, _) =
            if let Some(value) = config.as_any().downcast_ref::<TBankProviderDataConfig>() {
                (&value.base, Some(value.universe.clone()), None)
            } else if let Some(value) = config
                .as_any()
                .downcast_ref::<TBankCachedMarketDataConfig>()
            {
                if value.history.offline
                    && let Some(universe) = &value.universe
                {
                    universe.validate_offline_bars(&value.base.instruments)?;
                }
                (
                    &value.base,
                    value.universe.clone(),
                    Some(value.history.clone()),
                )
            } else if let Some(value) = config.as_any().downcast_ref::<TBankCachedDataConfig>() {
                (&value.base, None, Some(value.history.clone()))
            } else {
                (config, None, None)
            };
        #[cfg(not(unix))]
        anyhow::ensure!(
            history_cache.is_none(),
            "historical disk cache requires Unix"
        );
        let config: &dyn ClientConfig =
            if let Some(value) = config.as_any().downcast_ref::<TBankCalendarDataConfig>() {
                for (bar_type, policy) in &value.calendars {
                    anyhow::ensure!(
                        calendars.insert(*bar_type, policy.clone()).is_none(),
                        "duplicate calendar policy"
                    );
                }
                &value.base
            } else {
                config
            };
        let (config, terms) =
            if let Some(dated) = config.as_any().downcast_ref::<TBankDatedDataConfig>() {
                (&dated.base, Some(dated.terms.clone()))
            } else {
                (
                    config
                        .as_any()
                        .downcast_ref::<TBankDataConfig>()
                        .context("expected TBankDataConfig")?,
                    None,
                )
            };
        let client = TBankClient::new(
            config.environment,
            config.token.clone(),
            config.timeout_secs,
        )?;
        let mut client = match policy {
            Some(policy) => client.with_max_book_age_ns(policy.max_book_age_ns),
            None => client,
        };

        client.book_diagnostics = monitored.map(|policy| policy.diagnostics.clone());

        if let Some(initial) = initial {
            anyhow::ensure!(
                !history_cache.as_ref().is_some_and(|policy| policy.offline),
                "initial quotes require an online data client"
            );
            client.initial_quote_max_age_ns = Some(initial.max_age_ns);
        }
        let terms = universe
            .as_ref()
            .and_then(TBankInstrumentUniverse::historical_terms)
            .or(terms);
        let instruments = universe.map(|u| TBankInstrumentProvider::new(client.clone(), u));
        client.snapshot_terms = terms.clone();
        let provider = Provider::TBank(client);
        let selections = config
            .instruments
            .iter()
            .map(|(m, s)| Selection::TBank(*m, s.clone()))
            .collect();
        let mut client =
            RussianHistoryDataClient::new(ClientId::from(name), provider, selections, instruments)?;
        client.historical_terms = terms;
        client.install_calendars(calendars)?;
        // Validate mappings and calendar boards above, then remove the network-backed
        // provider before connect or a definition subscription can trigger a refresh.
        if history_cache.as_ref().is_some_and(|policy| policy.offline) {
            client.instruments = None;
        }
        client.history_cache = history_cache;
        Ok(Box::new(client))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use nautilus_common::live::runner::set_data_event_sender;
    use nautilus_model::instruments::{Instrument, InstrumentAny};
    use serde_json::json;

    use super::*;
    use crate::provider::tests::listing;

    #[rstest::rstest]
    fn history_window_maps_inclusive_availability_to_broker_bounds() {
        let start = Timestamp::from_second(100).unwrap();
        let mapping = BarMapping {
            bar_type: "SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap(),
            price_precision: 2,
            size_precision: 0,
            volume_multiplier: 10.into(),
        };
        let params: Params = serde_json::from_value(json!({
            "assumed_delay_ns": 7, "update_catalog": true, "catalog_name": "moex",
            "skip_catalog_data": false
        }))
        .unwrap();
        let window = |bar| history_window(Some(&params), start, start, bar, false).unwrap();
        let (from, to, policy) = window(Some(mapping));
        assert_eq!(from.as_nanosecond(), 39_999_999_993);
        assert_eq!(to.as_nanosecond(), 99_999_999_993);
        assert!(matches!(policy, ReplayAvailability::AssumedDelayNs(7)));
        let (first, last, _) = window(None);
        assert_eq!((first, last), (to, to));
        assert!(history_window(Some(&params), start, start, None, true).is_err());
        assert!(history_window(Some(&params), Timestamp::UNIX_EPOCH, start, None, false).is_err());
        let (from, to, policy) = history_window(None, start, start, None, false).unwrap();
        assert_eq!((from, to), (start, start));
        assert!(matches!(policy, ReplayAvailability::Observed));
    }

    #[rstest::rstest]
    fn history_window_rejects_ambiguous_clocks_and_invalid_params() {
        let at = Timestamp::from_second(100).unwrap();
        for input in [
            json!({"update_catalog": true}),
            json!({"assumed_delay_ns": -1}),
            json!({"assumed_delay_ns": 0.1}),
            json!({"update_catalog": "true"}),
            json!({"skip_catalog_data": 1}),
            json!({"catalog_name": ""}),
            json!({"unknown": true}),
        ] {
            let params = serde_json::from_value(input).unwrap();
            assert!(history_window(Some(&params), at, at, None, false).is_err());
        }
    }

    #[rstest::rstest]
    fn limited_history_completes_without_certifying_catalog_coverage() {
        let request_id = UUID4::new();
        let response = DataResponse::Bars(BarsResponse::new(
            request_id,
            ClientId::from("TBANK"),
            "SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap(),
            vec![],
            None,
            None,
            20_u64.into(),
            None,
        ));
        let DataEvent::Response(rows) =
            history_response(response.clone(), std::num::NonZeroUsize::new(1))
        else {
            panic!("limited history must not certify coverage");
        };
        assert_eq!(rows.correlation_id(), &request_id);
        let DataEvent::ResponseEnvelope(full) = history_response(response, None) else {
            panic!("full history must certify coverage");
        };
        assert!(full.completed());
        assert_eq!(full.correlation_id(), &request_id);
    }

    fn history_client() -> (
        RussianHistoryDataClient,
        tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        set_data_event_sender(tx);
        let (universe, _) =
            TBankInstrumentUniverse::from_shares(vec![listing()], 20_u64.into()).unwrap();
        let transport =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();
        let mut client = RussianHistoryDataClient::new(
            ClientId::from("TBANK"),
            Provider::TBank(transport.clone()),
            vec![],
            Some(TBankInstrumentProvider::new(transport, universe)),
        )
        .unwrap();
        client.connected = true;
        (client, rx)
    }

    #[tokio::test]
    async fn history_admission_bounds_work_and_cancels_waiters_on_shutdown() {
        let (client, _events) = history_client();
        let held = client.request_slots.try_acquire().unwrap();
        let (started, mut receiver) = tokio::sync::mpsc::unbounded_channel();

        let release = tokio_util::sync::CancellationToken::new();

        for _ in 0..64 {
            let tx = started.clone();
            let cancel = release.clone();
            client
                .spawn_history(async move {
                    tx.send(()).unwrap();
                    cancel.cancelled().await;
                })
                .unwrap();
        }
        assert!(client.spawn_history(async {}).is_err());

        for _ in 0..3 {
            tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(client.request_slots.available_permits(), 0);
        assert!(receiver.try_recv().is_err());
        drop(held);
        tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(client.request_slots.try_acquire().is_err());

        client.tasks.begin_shutdown();
        release.cancel();
        client
            .tasks
            .finish_shutdown(Duration::from_secs(1), Duration::from_secs(2))
            .await
            .unwrap();
        assert!(receiver.try_recv().is_err());
        assert_eq!(client.request_slots.available_permits(), 4);
    }

    #[tokio::test]
    async fn disconnect_fails_queued_bars_and_trades_once() {
        let (mut client, mut events) = history_client();
        let held = Arc::clone(&client.request_slots)
            .try_acquire_many_owned(4)
            .unwrap();
        let kind: BarType = "SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap();
        let from = Some(Timestamp::from_second(600).unwrap());
        let to = Some(Timestamp::from_second(720).unwrap());
        let bars = UUID4::new();
        let trades = UUID4::new();
        client
            .request_bars(RequestBars::new(
                kind,
                from,
                to,
                None,
                None,
                bars,
                1.into(),
                None,
            ))
            .unwrap();
        client
            .request_trades(RequestTrades::new(
                kind.instrument_id(),
                from,
                to,
                None,
                None,
                trades,
                1.into(),
                None,
            ))
            .unwrap();
        client.disconnect().await.unwrap();
        drop(held);
        let mut missing = vec![bars, trades];

        for _ in 0..2 {
            let DataEvent::RequestFailed(failure) = events.try_recv().unwrap() else {
                panic!("cancelled history cannot certify catalog coverage");
            };
            assert!(failure.response.is_none());
            assert!(failure.reason.contains("terminated"));
            let index = missing
                .iter()
                .position(|id| *id == failure.request_id)
                .unwrap();
            missing.swap_remove(index);
        }
        assert!(events.try_recv().is_err());
        assert_eq!(client.request_slots.available_permits(), 4);
    }

    #[tokio::test]
    async fn abort_completes_only_admitted_history_requests() {
        let (mut client, mut events) = history_client();
        let held = Arc::clone(&client.request_slots)
            .try_acquire_many_owned(4)
            .unwrap();
        let kind: BarType = "SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap();
        let request = |id| {
            RequestBars::new(
                kind,
                Some(Timestamp::from_second(600).unwrap()),
                Some(Timestamp::from_second(720).unwrap()),
                None,
                None,
                id,
                1.into(),
                None,
            )
        };
        let mut admitted = HashSet::new();

        for _ in 0..64 {
            let id = UUID4::new();
            client.request_bars(request(id)).unwrap();
            admitted.insert(id);
        }
        let rejected = client.request_bars(request(UUID4::new())).unwrap_err();
        assert_eq!(
            rejected.downcast_ref::<RequestCapacityError>(),
            Some(&RequestCapacityError::Historical)
        );
        assert_eq!(
            rejected.to_string(),
            "historical request admission exhausted"
        );
        // No yield between admission and abort on the current-thread runtime.
        client.stop().unwrap();
        client.disconnect().await.unwrap();
        drop(held);

        while let Ok(event) = events.try_recv() {
            let DataEvent::RequestFailed(failure) = event else {
                panic!("unexpected response to cancelled history");
            };
            assert!(admitted.remove(&failure.request_id));
        }
        assert!(admitted.is_empty());
        assert_eq!(client.request_slots.available_permits(), 4);
    }

    #[tokio::test]
    async fn stopped_snapshot_terminates_without_replaying_into_reconnect() {
        let (mut client, mut events) = history_client();
        let cancelled = UUID4::new();
        let (started, waiting) = tokio::sync::oneshot::channel();
        client
            .spawn_request(cancelled, Some("snapshot"), |reply| async move {
                started.send(()).unwrap();
                std::future::pending::<()>().await;
                drop(reply);
            })
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .unwrap()
            .unwrap();
        client.stop().unwrap();
        assert!(
            client
                .spawn_request(UUID4::new(), Some("rejected"), |reply| async move {
                    drop(reply);
                })
                .is_err()
        );
        // A mapping-only connection can restart without network discovery.
        client.instruments = None;
        client.connect().await.unwrap();
        let DataEvent::RequestFailed(failure) = events.try_recv().unwrap() else {
            panic!("expected terminal cancellation");
        };
        assert_eq!(failure.request_id, cancelled);
        assert!(events.try_recv().is_err());

        let next = UUID4::new();
        let kind: BarType = "SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap();
        client
            .spawn_request(next, None, |reply| async move {
                let response = DataResponse::Bars(BarsResponse::new(
                    next,
                    ClientId::from("TBANK"),
                    kind,
                    vec![],
                    None,
                    None,
                    1.into(),
                    None,
                ));
                reply.send(completed_history(response)).unwrap();
            })
            .unwrap();
        let event = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        let DataEvent::ResponseEnvelope(envelope) = event else {
            panic!("expected response after reconnect");
        };
        assert_eq!(envelope.correlation_id(), &next);
        client.disconnect().await.unwrap();
        assert!(events.try_recv().is_err());
    }

    #[rstest::rstest]
    fn historical_requests_reject_another_client_before_provider_access() {
        let (client, mut rx) = history_client();
        let other = Some(ClientId::from("OTHER"));
        let minute: BarType = "SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap();
        let bars = RequestBars::new(
            minute,
            None,
            None,
            None,
            other,
            UUID4::new(),
            20_u64.into(),
            None,
        );
        let trades = RequestTrades::new(
            minute.instrument_id(),
            None,
            None,
            None,
            other,
            UUID4::new(),
            20_u64.into(),
            None,
        );

        for err in [
            client.request_bars(bars).unwrap_err(),
            client.request_trades(trades).unwrap_err(),
        ] {
            assert_eq!(err.to_string(), "invalid historical request routing");
        }
        assert!(rx.try_recv().is_err());
    }

    #[rstest::rstest]
    fn provider_candles_respect_explicit_selection_and_grid() {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        set_data_event_sender(tx);
        let (universe, _) =
            TBankInstrumentUniverse::from_shares(vec![listing()], 20_u64.into()).unwrap();
        let market = universe.mappings().next().unwrap().clone();
        let transport =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();
        let client = |selections| {
            RussianHistoryDataClient::new(
                ClientId::from("TBANK"),
                Provider::TBank(transport.clone()),
                selections,
                Some(TBankInstrumentProvider::new(
                    transport.clone(),
                    universe.clone(),
                )),
            )
            .unwrap()
        };
        let automatic = client(vec![]);
        let minute = "SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap();
        let hour = "SBER-TQBR.MOEX-4-HOUR-LAST-EXTERNAL".parse().unwrap();
        let selected = automatic.bar_selection(minute).unwrap();
        let explicit = client(vec![selected]);
        assert!(explicit.bar_selection(hour).is_err());

        for selection in [
            explicit.bar_selection(minute),
            automatic.bar_selection(hour),
        ] {
            let Selection::TBank(mapping, uid) = selection.unwrap() else {
                panic!("expected T-Bank candles");
            };
            assert_eq!(MarketMapping::from_bar(mapping, &uid).unwrap(), market);
        }
    }

    #[rstest::rstest]
    fn provider_calendar_requires_the_verified_class_code(#[values(true, false)] explicit: bool) {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        set_data_event_sender(tx);
        let (universe, _) =
            TBankInstrumentUniverse::from_shares(vec![listing()], 20_u64.into()).unwrap();
        let market = universe.mappings().next().unwrap().clone();
        let bar_type = "SBER-TQBR.MOEX-1-MINUTE-LAST-EXTERNAL"
            .parse::<BarType>()
            .unwrap();
        let mapping = BarMapping {
            bar_type,
            price_precision: market.price_precision,
            size_precision: market.size_precision,
            volume_multiplier: market.lot_size.into(),
        };
        let transport =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();
        let provider = TBankInstrumentProvider::new(transport.clone(), universe);
        let mut client = RussianHistoryDataClient::new(
            ClientId::from("TBANK"),
            Provider::TBank(transport),
            if explicit {
                vec![Selection::TBank(mapping, market.uid)]
            } else {
                vec![]
            },
            Some(provider),
        )
        .unwrap();
        let policy = |board: &str| {
            HashMap::from([(
                bar_type,
                CalendarPolicy {
                    calendar: crate::calendar::HistoricalCalendar {
                        instrument: market.instrument,
                        board: board.into(),
                        from: 1_u64.into(),
                        to: 2_u64.into(),
                        sessions: vec![],
                    },
                    reject_missing_slots: false,
                    reject_outside_session: true,
                },
            )])
        };
        client.install_calendars(policy("TQBR")).unwrap();
        assert!(client.install_calendars(policy("TQTF")).is_err());
        assert_eq!(client.calendars[&bar_type].calendar.board, "TQBR");
    }

    #[rstest::rstest]
    fn book_delta_subscriptions_reject_invalid_or_offline_streams() {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        set_data_event_sender(tx);
        let (universe, _) =
            TBankInstrumentUniverse::from_shares(vec![listing()], 20_u64.into()).unwrap();
        let id = universe.mappings().next().unwrap().instrument;
        let transport =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();
        let source = TBankInstrumentProvider::new(transport.clone(), universe);
        let client_id = ClientId::from("TBANK");
        let mut client = RussianHistoryDataClient::new(
            client_id,
            Provider::TBank(transport),
            vec![],
            Some(source),
        )
        .unwrap();
        let command = SubscribeBookDeltas::new(
            id,
            BookType::L2_MBP,
            Some(client_id),
            Some(id.venue),
            UUID4::new(),
            25_u64.into(),
            None,
            true,
            None,
            None,
        );
        assert!(client.subscribe_book_deltas(command.clone()).is_err());
        client.connected = true;

        for kind in [BookType::L1_MBP, BookType::L3_MBO] {
            let mut invalid = command.clone();
            invalid.book_type = kind;
            assert!(client.subscribe_book_deltas(invalid).is_err());
        }
        let mut invalid = command.clone();
        invalid.depth = std::num::NonZeroUsize::new(5);
        assert!(client.subscribe_book_deltas(invalid).is_err());
        let mut invalid = command.clone();
        invalid.params = Some(Params::new(
            [("start_ns".to_owned(), json!(1))].into_iter().collect(),
        ));
        assert!(client.subscribe_book_deltas(invalid).is_err());
        let dir = tempfile::tempdir().unwrap();
        client.history_cache = Some(HistoricalCachePolicy {
            cache: crate::history_cache::HistoryCache::new(dir.path().to_owned()).unwrap(),
            offline: true,
        });
        assert!(client.subscribe_book_deltas(command).is_err());
    }

    #[rstest::rstest]
    fn current_instrument_requests_preserve_correlation_and_scope() {
        let completed = |event| {
            let DataEvent::ResponseEnvelope(envelope) = event else {
                panic!("expected an explicit instrument response envelope");
            };
            assert!(envelope.completed());
            assert!(envelope.failure_reason().is_none());
            let response = envelope.response().unwrap();
            assert_eq!(envelope.correlation_id(), response.correlation_id());
            response.clone()
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<DataEvent>();
        set_data_event_sender(tx);
        let (universe, mut equities) =
            TBankInstrumentUniverse::from_shares(vec![listing()], 20_u64.into()).unwrap();
        let item = equities.remove(0);
        let id = item.id;
        let transport =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();
        let mut source = TBankInstrumentProvider::new(transport.clone(), universe);
        source.store_mut().add(InstrumentAny::Equity(item));
        source.store_mut().set_initialized();
        let client_id = ClientId::from("TBANK");
        let mut client = RussianHistoryDataClient::new(
            client_id,
            Provider::TBank(transport),
            vec![],
            Some(source),
        )
        .unwrap();
        let mut single = RequestInstrument::new(
            id,
            None,
            None,
            Some(client_id),
            UUID4::new(),
            25_u64.into(),
            None,
        );
        assert!(client.request_instrument(single.clone()).is_err());
        client.connected = true;
        assert_eq!(client.market_mapping(id).unwrap().uid, "uid");
        let held = Arc::clone(&client.request_slots)
            .try_acquire_many_owned(4)
            .unwrap();
        let mut refresh = single.clone();
        refresh.params =
            Some(serde_json::from_value(json!({"refresh_instruments": true})).unwrap());
        let err = client.request_instrument(refresh).unwrap_err();
        assert_eq!(
            err.downcast_ref::<RequestCapacityError>(),
            Some(&RequestCapacityError::Instrument)
        );
        let quote = RequestQuotes::new(id, None, None, None, None, UUID4::new(), 10.into(), None);
        let mut invalid = quote.clone();
        invalid.start = Some(Timestamp::from_second(60).unwrap());
        let err = client.request_quotes(invalid).unwrap_err();
        assert!(!err.is::<RequestCapacityError>());
        let err = client.request_quotes(quote).unwrap_err();
        assert_eq!(
            err.downcast_ref::<RequestCapacityError>(),
            Some(&RequestCapacityError::Market)
        );
        assert!(rx.try_recv().is_err());
        // A cached definition requires no broker slot.
        client.request_instrument(single.clone()).unwrap();
        drop(held);
        let DataResponse::Instrument(response) = completed(rx.try_recv().unwrap()) else {
            panic!("expected single definition");
        };
        assert_eq!(response.instrument_id, id);
        assert_eq!(response.correlation_id, single.request_id);
        let filters = |board: &str| {
            Params::new(
                [
                    ("force_instrument_update".to_owned(), json!(true)),
                    ("update_catalog".to_owned(), json!(true)),
                    ("catalog_name".to_owned(), json!("moex")),
                    ("family".to_owned(), json!("share")),
                    ("class_code".to_owned(), json!(board)),
                ]
                .into_iter()
                .collect(),
            )
        };
        let mut filtered = single.clone();
        filtered.params = Some(filters("TQTF"));
        assert!(client.request_instrument(filtered.clone()).is_err());
        filtered.params = Some(filters("TQBR"));
        client.request_instrument(filtered.clone()).unwrap();
        let DataResponse::Instrument(response) = completed(rx.try_recv().unwrap()) else {
            panic!("expected filtered definition");
        };
        assert_eq!(response.instrument_id, id);
        assert_eq!(response.params, filtered.params);

        for (uid, expected) in [("uid", true), ("position", false)] {
            let mut query = single.clone();
            query.params = Some(Params::new(
                [
                    ("uid".to_owned(), json!(uid)),
                    ("position_uid".to_owned(), json!("position")),
                    ("isin".to_owned(), json!("RU0009029540")),
                ]
                .into_iter()
                .collect(),
            ));
            assert_eq!(client.request_instrument(query.clone()).is_ok(), expected);
            if expected {
                let DataResponse::Instrument(response) = completed(rx.try_recv().unwrap()) else {
                    panic!("expected a matching identity");
                };
                assert_eq!(response.instrument_id, id);
                assert_eq!(response.params, query.params);
            } else {
                assert!(rx.try_recv().is_err());
            }
        }
        single.client_id = Some(ClientId::from("OTHER"));
        assert!(client.request_instrument(single).is_err());
        let mut all = RequestInstruments::new(
            None,
            None,
            Some(client_id),
            Some(id.venue),
            UUID4::new(),
            25_u64.into(),
            None,
        );
        client.request_instruments(all.clone()).unwrap();
        let DataResponse::Instruments(response) = completed(rx.try_recv().unwrap()) else {
            panic!("expected instrument collection");
        };
        assert_eq!(response.data.len(), 1);
        assert_eq!(response.data[0].id(), id);
        assert_eq!(response.correlation_id, all.request_id);
        for (board, expected) in [("TQTF", 0), ("TQBR", 1)] {
            let mut query = all.clone();
            query.params = Some(filters(board));
            client.request_instruments(query.clone()).unwrap();
            let DataResponse::Instruments(response) = completed(rx.try_recv().unwrap()) else {
                panic!("expected filtered definitions");
            };
            assert_eq!(response.correlation_id, query.request_id);
            assert_eq!(response.params, query.params);
            assert_eq!(response.data.len(), expected);
        }

        let mut write = all.clone();
        write.params = Some(serde_json::from_value(json!({"update_catalog": true})).unwrap());
        client.request_instruments(write.clone()).unwrap();
        let DataResponse::Instruments(response) = completed(rx.try_recv().unwrap()) else {
            panic!("expected unfiltered definitions for catalog");
        };
        assert_eq!(response.params, write.params);
        assert_eq!(response.data.len(), 1);
        assert_eq!(response.data[0].id(), id);

        for (key, value) in [
            ("ticker", json!(1)),
            ("unknown", json!("x")),
            ("force_instrument_update", json!("true")),
            ("update_catalog", json!(1)),
            ("catalog_name", json!(false)),
            ("catalog_name", json!("  ")),
        ] {
            let mut query = all.clone();
            query.params = Some(Params::new([(key.to_owned(), value)].into_iter().collect()));
            assert!(client.request_instruments(query).is_err());
        }
        all.venue = Some(Venue::from("OTHER"));
        assert!(client.request_instruments(all.clone()).is_err());
        all.venue = None;
        all.start = Some(Timestamp::UNIX_EPOCH);
        assert!(client.request_instruments(all).is_err());
        let unknown = InstrumentId::from("OTHER.MOEX");
        let subscribe = SubscribeInstrument::new(
            vec![id, unknown],
            Some(client_id),
            Some(id.venue),
            UUID4::new(),
            26_u64.into(),
            None,
            None,
        );
        assert!(client.subscribe_instrument(subscribe).is_err());
        let mut venue = SubscribeInstruments::new(
            Some(client_id),
            Venue::from("OTHER"),
            UUID4::new(),
            26_u64.into(),
            None,
            None,
        );
        assert!(client.subscribe_instruments(venue.clone()).is_err());
        venue.venue = id.venue;
        venue.client_id = Some(ClientId::from("OTHER"));
        assert!(client.subscribe_instruments(venue.clone()).is_err());
        venue.client_id = Some(client_id);
        venue.params = Some(Params::new(
            [("start_ns".to_owned(), json!(25))].into_iter().collect(),
        ));
        assert!(client.subscribe_instruments(venue).is_err());
        assert!(rx.try_recv().is_err());
    }

    #[rstest::rstest]
    fn current_quote_requests_reject_history_and_catalog_writes() {
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let mut request =
            RequestQuotes::new(id, None, None, None, None, UUID4::new(), 10.into(), None);
        validate_quote_request(&request).unwrap();
        request.params = Some(serde_json::from_value(json!({"schema":"bbo"})).unwrap());
        request.limit = std::num::NonZeroUsize::new(1);
        validate_quote_request(&request).unwrap();
        request.limit = std::num::NonZeroUsize::new(2);
        assert!(validate_quote_request(&request).is_err());
        request.limit = std::num::NonZeroUsize::new(1);
        request
            .instrument_ids
            .push(InstrumentId::from("GAZP-TQBR.MOEX"));
        assert!(validate_quote_request(&request).is_err());
        request.limit = None;
        validate_quote_request(&request).unwrap();
        request.start = Some(Timestamp::UNIX_EPOCH);
        assert!(validate_quote_request(&request).is_err());
        request.end = request.start.take();
        assert!(validate_quote_request(&request).is_err());
        request.end = None;
        for params in [
            json!({"schema":"trades"}),
            json!({"update_catalog":true}),
            json!({"schema":"bbo", "unknown":true}),
            json!({"schema":1}),
        ] {
            request.params = Some(serde_json::from_value(params).unwrap());
            assert!(validate_quote_request(&request).is_err());
        }
    }

    #[rstest::rstest]
    fn native_live_subscriptions_accept_an_unset_engine_start_offset() {
        assert!(is_live_subscription(None));
        let params =
            |key: &str, value| Params::new([(key.to_owned(), value)].into_iter().collect());
        assert!(is_live_subscription(Some(&params("start_ns", json!(null)))));
        assert!(!is_live_subscription(Some(&params("start_ns", json!(42)))));
        assert!(!is_live_subscription(Some(&params(
            "provider",
            json!(null)
        ))));
    }
}
